#pragma once
#include "fmaster.pb.h"

namespace chunkstore::master::scheduling {
namespace wire = ::fstore::master::v1;
inline std::uint32_t replicas(const wire::ShardScheduling& c) { return c.has_replicas() ? c.replicas() : 2; }
inline std::uint64_t grace(const wire::ShardScheduling& c) { return c.has_failure_grace_ms() ? c.failure_grace_ms() : 60000; }
inline std::uint64_t cooldown(const wire::ShardScheduling& c) { return c.has_cooldown_ms() ? c.cooldown_ms() : 5000; }
inline std::uint64_t timeout(const wire::ShardScheduling& c) { return c.has_operator_timeout_ms() ? c.operator_timeout_ms() : 120000; }
void validate(const wire::Topology&);
}
