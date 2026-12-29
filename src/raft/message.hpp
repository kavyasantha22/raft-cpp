#pragma once

#include <variant>
#include "types.hpp"

namespace Raft {
struct VoteRequest {
    NodeId candidateId;
    Term term;
    std::size_t logLength;
    Term logTerm;
};

struct VoteResponse {

};

struct LogRequest {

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
