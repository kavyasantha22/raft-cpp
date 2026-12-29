#pragma once

#include <chrono>
#include <optional>
#include <unordered_set>
#include <vector>
#include <queue>
#include <random>

#include "types.hpp"
#include "message.hpp"

namespace Raft {

using Clock = std::chrono::steady_clock;

enum class Role {
    Follower,
    Candidate,
    Leader
};

class Node {
public:
    Node(std::vector<Node*> nodes);

    void run();
    void recover();

private:
    // Node configuration
    NodeId id;
    std::vector<Node*> nodes;

    // Persistent state
    Term currentTerm = 0;
    std::optional<NodeId> votedFor;
    std::vector<LogEntry> log;

    // Volatile state
    Role role = Role::Follower;
    std::optional<NodeId> currentLeader;
    uint32_t commitLength = 0;
    uint32_t appliedLength = 0;

    // Election state
    std::unordered_set<NodeId> votesReceived;

    // Replication state
    std::vector<LogIndex> sentLength;
    std::vector<LogIndex> ackedLength;

    // Timers
    Clock::time_point electionDeadline;
    Clock::time_point heartbeatDeadline;
    std::mt19937 randomGen{std::random_device{}()};

    // Communication
    std::queue<Message> incomingMessages;

    // Election
    void start_election();
    Message construct_vote_request_message();

    // Timers
    std::chrono::milliseconds random_election_timeout();
    bool is_election_timeout();
    bool is_heartbeat_timeout();
    void handle_election_timeout();
    void handle_heartbeat_timeout();

    // Communication
    void send_message(Message message);
    void handle_message(Message message);

    // State machine
    void apply_committed_entries();
};

}
