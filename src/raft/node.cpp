#include "node.hpp"
#include "message.hpp"
#include "types.hpp"
#include <chrono>
#include <optional>
#include <random>
#include <utility>
#include <algorithm>
#include <cassert>

namespace Raft {

constexpr auto heartbeatLowerBoundMS = 50;
constexpr auto electionLowerBoundMS = 250;
constexpr auto electionUpperBoundMS = 500;


Node::Node(size_t clusterSize)
    :   clusterSize(clusterSize),
        sentLength(clusterSize, 0),
        ackedLength(clusterSize, 0) {

}

void Node::run(){
    while (true){
        if ((role == Role::Follower || role == Role::Candidate)
            && is_election_timeout()
        ){
            handle_election_timeout();
        }else if (role == Role::Leader && is_heartbeat_timeout()){
            handle_heartbeat_timeout();
        }

        if (!incomingMessages.empty()){
            Message message = std::move(incomingMessages.front());
            incomingMessages.pop();

            std::visit([this](auto message){
                handle_message(message);
            }, std::move(message));
        }

        apply_committed_entries();
    }
}

void Node::recover(){
    role = Role::Follower;
    currentLeader = std::nullopt;
    votesReceived.clear();
    std::fill(sentLength.begin(), sentLength.end(), 0);
    std::fill(ackedLength.begin(), ackedLength.end(), 0);
}

void Node::enter_new_term(Term newTerm){
    currentTerm = newTerm;
    role = Role::Follower;
    votedFor = std::nullopt;
    currentLeader = std::nullopt;
    reset_election_deadline();
}

bool Node::is_election_timeout(){
    return Clock::now() > electionDeadline;
}

void Node::reset_election_deadline(){
    electionDeadline = Clock::now() + random_election_timeout();
}

void Node::handle_election_timeout(){
    start_election();
    Message voteRequestMessage = construct_vote_request_message();
    for (NodeId nodeId = 0; nodeId < clusterSize; nodeId++){
        if (nodeId != this->id) send_message(nodeId, std::move(voteRequestMessage));
    }
    reset_election_deadline();
}

void Node::start_election(){
    currentTerm++;
    currentLeader = std::nullopt;
    role = Role::Candidate;
    votedFor = id;
    votesReceived = {id};
}

VoteRequest Node::construct_vote_request_message(){
    Term lastTerm = 0;
    if (log.size() > 0){
        lastTerm = log.back().term;
    }

    VoteRequest message = {
        .candidateId = this->id,
        .term = currentTerm,
        .logLength = log.size(),
        .logTerm = lastTerm
    };

    return message;
}

std::chrono::milliseconds Node::random_election_timeout(){
    std::uniform_int_distribution<> distrib(
        electionLowerBoundMS,
        electionUpperBoundMS
    );
    return static_cast<std::chrono::milliseconds>(distrib(randomGen));
}

bool Node::is_heartbeat_timeout(){
    return Clock::now() > heartbeatDeadline;
}

void Node::handle_heartbeat_timeout(){
    for (NodeId nodeId = 0; nodeId < clusterSize; nodeId++){
        if (nodeId == this->id) continue;
        replicate_log(nodeId);
    }
    reset_heartbeat_deadline();
}

void Node::reset_heartbeat_deadline(){
    heartbeatDeadline = Clock::now() +
        static_cast<std::chrono::milliseconds>(heartbeatLowerBoundMS);
}

// void Node::send_message(NodeId destId, Message message){

// }

void Node::handle_message(ClientRequest message){
    const auto& [
        _,
        command
    ] = message;

    if (role == Role::Leader){
        log.push_back({.command=command, .term=currentTerm});
        ackedLength[this->id] = log.size();

        for (NodeId nodeId = 0; nodeId < clusterSize; nodeId++){
            if (nodeId == id) continue;
            replicate_log(nodeId);
        }
    }else{
        if (currentLeader.has_value()){
            send_message(currentLeader.value(), message);
        }else{
            // drop message
        }
    }
}

void Node::handle_message(VoteRequest message){
    const auto& [
        candidateId,
        candidateTerm,
        candidateLogLength,
        candidateLogTerm
    ] = message;

    if (candidateTerm > currentTerm){
        enter_new_term(candidateTerm);
    }

    Term lastTerm = 0;
    if (log.size() > 0){
        lastTerm = log.back().term;
    }

    bool logOk =
        (candidateLogTerm > lastTerm) ||
        (candidateLogTerm == lastTerm && candidateLogLength >= log.size());

    VoteResponse responseMessage {
        .nodeId = id,
        .currentTerm = currentTerm,
        .voteGranted = false
    };

    if (candidateTerm == currentTerm && logOk && (!votedFor || votedFor == candidateId)){
        votedFor = candidateId;
        responseMessage.voteGranted = true;
        reset_election_deadline();
    }

    send_message(candidateId, std::move(responseMessage));
}

void Node::handle_message(VoteResponse message){
    const auto& [
        senderId,
        senderTerm,
        voteGranted
    ] = message;

    if (role == Role::Candidate
        && senderTerm == currentTerm
        && voteGranted
    ){
        votesReceived.insert(senderId);
        if (votesReceived.size() >= clusterSize / 2 + 1){
            // become leader
            role = Role::Leader;
            currentLeader = this->id;

            // assert leadership to other nodes
            for (NodeId nodeId = 0; nodeId < clusterSize; nodeId++){
                if (nodeId == id) continue;
                sentLength[nodeId] = log.size();
                ackedLength[nodeId] = 0;
                replicate_log(nodeId);
            }
            reset_heartbeat_deadline();
        }
    }else if (senderTerm > currentTerm){
        enter_new_term(senderTerm);
    }
}

void Node::handle_message(LogRequest message){
    const auto& [
        leaderId,
        leaderTerm,
        leaderCommitLength,
        prefixLength,
        prefixTerm,
        suffix
    ] = message;

    if (leaderTerm > currentTerm){
        enter_new_term(leaderTerm);
    }

    if (leaderTerm == currentTerm){
        role = Role::Follower;
        currentLeader = leaderId;
    }

    bool logOk = (log.size() >= prefixLength)
        && (prefixLength == 0 || log[prefixLength -1].term == prefixTerm);

    LogResponse logResponseMessage {
        .nodeId = this->id,
        .currentTerm = currentTerm,
        .ackedLength = 0,
        .success = false
    };


    if (leaderTerm == currentTerm)
        reset_election_deadline();

    if (leaderTerm == currentTerm && logOk){
        append_entries(prefixLength, leaderCommitLength, suffix);
        logResponseMessage.ackedLength = prefixLength + suffix.size();
        logResponseMessage.success = true;
    }

    send_message(leaderId, logResponseMessage);
}

void Node::handle_message(LogResponse message){
    const auto& [
        senderId,
        senderTerm,
        senderAckedLength,
        success
    ] = message;

    if (senderTerm == currentTerm && role == Role::Leader){
        if (success && senderAckedLength >=ackedLength[senderId]){
            LogLength newAckedLength = std::max(ackedLength[senderId], senderAckedLength);
            sentLength[senderId] = newAckedLength;
            ackedLength[senderId] = newAckedLength;
            commit_log_entries();
        }else if (!success && sentLength[senderId] > 0){
            sentLength[senderId] = sentLength[senderId] - 1;
            replicate_log(senderId);
        }
    }else if (senderTerm > currentTerm){
        enter_new_term(senderTerm);
    }
}

void Node::append_entries(
    LogLength prefixLength,
    LogLength leaderCommitLength,
    std::vector<LogEntry> suffix
){
    if (suffix.size() > 0 && log.size() > prefixLength){
        size_t idx = std::min(log.size(), (size_t) prefixLength + suffix.size()) - 1;

        // The log is cut only when there's inconsistency between last entry of suffix
        // and last entry of node's log. This is sufficient because of Log Matching Property.
        if (log[idx].term != suffix[idx - prefixLength].term){
            log.resize(prefixLength);
        }
    }
    if (prefixLength + suffix.size() > log.size()){
        for (size_t i = log.size() - prefixLength; i < suffix.size(); i++){
            log.push_back(std::move(suffix[i]));
        }
    }
    if (leaderCommitLength > commitLength){
        commitLength = leaderCommitLength;
    }
}

bool Node::is_quorum_acked(LogLength newCommitLength){
    size_t acked_num = 0;
    for (NodeId nodeId = 0; nodeId < clusterSize; nodeId++){
        if (ackedLength[nodeId] >= newCommitLength){
            acked_num++;
        }
    }
    return acked_num >= clusterSize / 2 + 1;
}

void Node::commit_log_entries(){
    // TODO: optimise with binary search (it's monotonic).
    LogLength newCommitLength = commitLength + 1;
    while (newCommitLength <= log.size()){
        if (!is_quorum_acked(newCommitLength)) break;
        newCommitLength++;
    }
    newCommitLength--;

    // the second condition is subtle and needed to maintain
    // leader completeness property and state machine safety.
    if (newCommitLength > commitLength
        && log[newCommitLength - 1].term == currentTerm
    ){
        commitLength = newCommitLength;
    }
}

void Node::apply_committed_entries(){
    while (appliedLength < commitLength){
        // do something then update commitlength
        appliedLength++;
    }
}

LogRequest Node::construct_log_request(NodeId followerId){
    LogLength prefixLength = sentLength[followerId];
    std::vector<LogEntry> suffix;
    for (LogLength i = prefixLength; i < log.size(); i++){
        suffix.push_back(log[i]);
    }

    Term prefixTerm = 0;
    if (prefixLength > 0){
        prefixTerm = log[prefixLength - 1].term;
    }
    LogRequest logRequestMessage = {
        .leaderId = id,
        .leaderTerm = currentTerm,
        .leaderCommitLength = commitLength,
        .prefixLength = prefixLength,
        .prefixTerm = prefixTerm,
        .suffix = std::move(suffix)
    };
    return logRequestMessage;
}

void Node::replicate_log(NodeId followerId){
    LogRequest logRequestMessage = construct_log_request(followerId);
    send_message(followerId, logRequestMessage);
}
};
