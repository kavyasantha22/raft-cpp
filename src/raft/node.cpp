#include "node.hpp"
#include "message.hpp"
#include "types.hpp"
#include <chrono>
#include <random>
#include <utility>
#include <algorithm>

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
    electionDeadline = Clock::now() + random_election_timeout();
}

bool Node::is_election_timeout(){
    return Clock::now() > electionDeadline;
}

void Node::handle_election_timeout(){
    start_election();
    Message voteRequestMessage = construct_vote_request_message();
    for (NodeId nodeId = 0; nodeId < clusterSize; nodeId++){
        if (nodeId != id) send_message(nodeId, std::move(voteRequestMessage));
    }
    electionDeadline = electionDeadline + random_election_timeout();
}

void Node::start_election(){
    currentTerm++;
    role = Role::Candidate;
    votedFor = id;
    votesReceived.insert(id);
}

Message Node::construct_vote_request_message(){
    Term lastTerm = 0;
    if (log.size() > 0){
        lastTerm = log.back().term;
    }

    VoteRequest message = {
        .candidateId = id,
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

}

void Node::send_message(NodeId destId, Message message){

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
        (candidateTerm == lastTerm && candidateLogLength > log.size());

    VoteResponse response_message {
        .nodeId = id,
        .currentTerm = currentTerm
    };

    if (candidateTerm > currentTerm && logOk){
        votedFor = candidateId;
        response_message.voteGranted = true;
    }else{
        response_message.voteGranted = false;
    }

    send_message(candidateId, std::move(response_message));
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
            currentLeader = id;

            // assert leadership to other nodes
            for (NodeId nodeId = 0; nodeId < clusterSize; nodeId++){
                if (nodeId == id) continue;
                sentLength[nodeId] = log.size();
                ackedLength[nodeId] = 0;
                replicate_log(nodeId);
            }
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
        currentTerm = leaderTerm;
        votedFor = std::nullopt;
        electionDeadline = Clock::now() + random_election_timeout();
    }
    if (leaderTerm == currentTerm){
        role = Role::Follower;
        currentLeader = leaderId;
    }
    bool logOk =
        (log.size() >= prefixLength)
        && (prefixLength == 0 || log[prefixLength -1].term == prefixTerm);

    LogResponse logResponseMessage {
        .nodeId = id,
        .currentTerm = currentTerm
    };
    if (leaderTerm == currentTerm && logOk){
        append_entries(prefixLength, leaderCommitLength, suffix);
        logResponseMessage.ackedLength = prefixLength + suffix.size();
        logResponseMessage.success = true;
    }else {
        logResponseMessage.ackedLength = 0;
        logResponseMessage.success = false;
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
            sentLength[senderId] = senderAckedLength;
            ackedLength[senderId] = senderAckedLength;
            commit_log_entries();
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

}

void Node::commit_log_entries(){

}

void Node::apply_committed_entries(){

}

void Node::replicate_log(NodeId followerId){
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
        .prefixLength = prefixLength,
        .prefixTerm = prefixTerm,
        .suffix = std::move(suffix)
    };
    send_message(followerId, logRequestMessage);

    // set heartbeat deadline
    heartbeatDeadline = Clock::now() + static_cast<std::chrono::milliseconds>(heartbeatLowerBoundMS);
}
};
