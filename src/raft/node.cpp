#include "node.hpp"
#include <chrono>
#include <random>
#include <utility>
#include <algorithm>

namespace Raft {

constexpr auto heartbeatLowerBoundMS = 50;
constexpr auto electionLowerBoundMS = 250;
constexpr auto electionUpperBoundMS = 500;


Node::Node(std::vector<Node*> clusterNodes)
    :   nodes(std::move(clusterNodes)),
        sentLength(nodes.size(), 0),
        ackedLength(nodes.size(), 0) {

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

            handle_message(std::move(message));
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


bool Node::is_election_timeout(){
    return Clock::now() > electionDeadline;
}

void Node::handle_election_timeout(){
    start_election();
    Message voteRequestMessage = construct_vote_request_message();
    for (Node* node: nodes){
        if (node != this) send_message(std::move(voteRequestMessage));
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

void Node::send_message(Message message){

}


void Node::handle_message(Message message){

}

void Node::apply_committed_entries(){

}
};
