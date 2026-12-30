#pragma once

#include "types.hpp"
#include <variant>
#include <vector>

namespace Raft {

struct ClientRequest {
    int clientId;
    std::string command;
};

struct VoteRequest {
    NodeId candidateId;
    Term term;
    std::size_t logLength;
    Term logTerm;
};

struct VoteResponse {
    NodeId nodeId;
    Term currentTerm;
    bool voteGranted;
};

struct LogRequest {
    NodeId leaderId;
    Term leaderTerm;
    LogLength leaderCommitLength;
    LogLength prefixLength;
    Term prefixTerm;
    std::vector<LogEntry> suffix;
};


struct LogResponse {
    NodeId nodeId;
    Term currentTerm;
    LogLength ackedLength;
    bool success;
};

using Message = std::variant<
    ClientRequest,
    VoteRequest,
    VoteResponse,
    LogRequest,
    LogResponse
>;
}
