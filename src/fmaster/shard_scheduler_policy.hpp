#pragma once
#include "common/topology/shard_scheduling.hpp"
#include <optional>
#include <string>

namespace chunkstore::master::scheduling {
namespace wire = ::fstore::master::v1;
// Pure, deterministic policy: no IO, clocks or mutations of the input.
struct Decision {
    wire::Topology topology;
    // Execute only AFTER the topology/operator update is committed and fenced
    // by a valid FMaster leader read lease. The source publishes a Manifest
    // intent; only the named follower performs the fenced Paxos takeover.
    std::string campaign_target;
    std::string transfer_source, transfer_manifest;
    std::uint32_t shard_id = 0;
};
std::optional<Decision> next(const wire::ListResponse&, std::uint64_t now_ms);
} // namespace chunkstore::master::scheduling
