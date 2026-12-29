#pragma once

#include "types.hpp"
#include <variant>
#include <vector>

namespace Raft {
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
    LogLength prefixLength;
    Term prefixTerm;
    std::vector<LogEntry> suffix;
};


struct LogResponse {

};

using Message = std::variant<
    VoteRequest,
    VoteResponse,
    LogRequest,
    LogResponse
>;
}
