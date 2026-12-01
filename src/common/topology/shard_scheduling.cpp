#include "common/topology/shard_scheduling.hpp"
#include <stdexcept>

namespace chunkstore::master::scheduling {
void validate(const wire::Topology& t) {
    const auto& c = t.scheduling();
    if (replicas(c) < 1 || replicas(c) > 256 || grace(c) > 86400000 || cooldown(c) > 3600000 ||
        timeout(c) < 1000 || timeout(c) > 86400000) throw std::invalid_argument("invalid shard scheduling limits");
    if (c.enabled() && !t.has_metadata()) throw std::invalid_argument("shard scheduling requires a metadata layout");
    const auto& state = t.schedule_state();
    if (!state.has_active()) return;
    const auto& op = state.active();
    if (!op.id() || op.id() > state.sequence() || !wire::ShardOperatorKind_IsValid(op.kind()) ||
        op.source() == op.target() || op.expected_hosts_size() > 256 ||
        (op.kind() != wire::REMOVE_HOST && op.target().empty()) ||
        (op.kind() != wire::ADD_HOST && op.source().empty())) throw std::invalid_argument("invalid shard scheduling operator");
}

}
