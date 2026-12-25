#pragma once

#include "fmaster.pb.h"

#include <cstdint>
#include <optional>
#include <string>

namespace chunkstore::master::pool_elastic {
namespace wire = ::fstore::master::v1;

enum class ActionKind { Split, Merge };

struct Action {
    ActionKind kind = ActionKind::Split;
    std::string pool_name;
    std::uint32_t shard_id = 0;       // Split: parent_shard_id; Merge: left_shard_id
    std::uint32_t right_shard_id = 0; // Merge only: right_shard_id
};

// Pure, deterministic policy deciding the next elastic Split or Merge action
// across all elastic virtual-bucket Pools based on observed leader KV sizes.
//
// Rules:
// - Split: shard owns >= 2 virtual buckets AND observed leader kv_logical_bytes >= split_threshold_bytes.
// - Merge: pool active shards > min_shards, merge_threshold_bytes > 0, and two adjacent
//   buddy shards (left.bucket_end == right.bucket_begin) have both leaders observed with
//   bytes(left) + bytes(right) <= merge_threshold_bytes.
// - Pools with in-flight provisioning shards are skipped.
std::optional<Action> next_action(const wire::ListResponse& observed, const wire::ListPoolsResponse& pools);

} // namespace chunkstore::master::pool_elastic
