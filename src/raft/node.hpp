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
    Node(size_t clusterSize);

    void run();
    void recover();

private:
    // Node configuration
    NodeId id;
    std::size_t clusterSize;

    // Persistent state
    Term currentTerm = 0;
    std::optional<NodeId> votedFor;
    std::vector<LogEntry> log;

    // Volatile state
    Role role = Role::Follower;
    std::optional<NodeId> currentLeader;
    LogLength commitLength = 0;
    LogLength appliedLength = 0;

    // Election state
    std::unordered_set<NodeId> votesReceived;

    // Replication state
    std::vector<LogLength> sentLength;
    std::vector<LogLength> ackedLength;

    // Timers
    Clock::time_point electionDeadline;
    Clock::time_point heartbeatDeadline;
    std::mt19937 randomGen{std::random_device{}()};

    // Communication
    std::queue<Message> incomingMessages;

    // State transitions
    void enter_new_term(Term newTerm);
    void reset_heartbeat_deadline();

    // Election
    void start_election();
    VoteRequest construct_vote_request_message();

    // Timers
    std::chrono::milliseconds random_election_timeout();
    bool is_election_timeout();
    bool is_heartbeat_timeout();
    void handle_election_timeout();
    void handle_heartbeat_timeout();
    void reset_election_deadline();

    // Communication
    void send_message(NodeId destId, Message message);
    void handle_message(ClientRequest message);
    void handle_message(VoteRequest message);
    void handle_message(VoteResponse message);
    void handle_message(LogRequest message);
    void handle_message(LogResponse message);
    void replicate_log(NodeId followerId);
    LogRequest construct_log_request(NodeId followerId);

    // Logs
    void append_entries(
        LogLength prefixLength,
        LogLength leaderCommit,
        std::vector<LogEntry> suffix
    );
    void commit_log_entries();
    bool is_quorum_acked(LogLength newCommitLength);

    // State machine
    void apply_committed_entries();
};

}
