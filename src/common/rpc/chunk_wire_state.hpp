#pragma once
#include "chunk.pb.h"
#include "common/chunk_types.hpp"
#include <stdexcept>

namespace chunkstore::detail {
inline rpc::v1::CloseReason close_reason(State state) {
    switch (state) {
    case State::Open: return rpc::v1::NOT_CLOSED;
    case State::Frozen: return rpc::v1::USER_FREEZE;
    case State::Sealed: return rpc::v1::PG_REPAIR;
    }
    throw std::invalid_argument("invalid chunk state");
}
template<class Message> void set_wire_state(Message& message, State state) {
    message.set_close_reason(close_reason(state));
}
template<class Message> State wire_state(const Message& message) {
    if (!message.has_close_reason()) throw std::invalid_argument("missing chunk close reason");
    switch (message.close_reason()) {
    case rpc::v1::NOT_CLOSED: return State::Open;
    case rpc::v1::USER_FREEZE: return State::Frozen;
    case rpc::v1::PG_REPAIR: return State::Sealed;
    default: throw std::invalid_argument("unknown chunk close reason");
    }
}
}
