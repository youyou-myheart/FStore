#pragma once
#include "fmaster.pb.h"
#include <optional>
#include <string>

namespace chunkstore::master::scheduling {
namespace wire = ::fstore::master::v1;
// Pure, deterministic policy: no IO, clocks or mutations of the input.
struct Decision {
    wire::Topology topology;
    // Execute only AFTER the topology/operator update is committed and fenced
    // by a fresh FMaster quorum barrier. Campaign performs Paxos takeover.
    std::string campaign_target;
    std::uint32_t shard_id = 0;
};
void validate(const wire::Topology&);
std::optional<Decision> next(const wire::ListResponse&, std::uint64_t now_ms);
} // namespace chunkstore::master::scheduling
