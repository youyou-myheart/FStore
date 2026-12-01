#pragma once
#include <cstdint>
#include <string_view>

namespace chunkstore {
// The first close operation determines the state of this file version.
enum class State { Open, Frozen, Sealed };
constexpr bool is_closed(State state) { return state == State::Frozen || state == State::Sealed; }
constexpr std::string_view state_name(State state) {
    switch (state) {
    case State::Open: return "open";
    case State::Frozen: return "frozen";
    case State::Sealed: return "sealed";
    }
    return "invalid";
}

struct AppendResult {
    std::uint64_t offset;
    std::uint64_t length;
};
}
