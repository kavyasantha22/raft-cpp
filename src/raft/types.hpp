#pragma once

#include <cstdint>
#include <cstddef>
#include <string>

namespace Raft {

using NodeId = std::uint8_t;
using Term = std::uint64_t;
using LogLength = std::uint64_t;

struct LogEntry {
    std::string command;
    Term term;
};

}
