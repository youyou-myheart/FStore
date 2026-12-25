#include "fmaster/pool_elastic_policy.hpp"

#include <map>
#include <set>

namespace chunkstore::master::pool_elastic {

std::optional<Action> next_action(const wire::ListResponse& observed, const wire::ListPoolsResponse& pools) {
    // Collect observed leader logical KV bytes per shard_id.
    struct ShardObs {
        std::uint64_t bytes = 0;
        std::uint64_t slot = 0;
    };
    std::map<std::uint32_t, ShardObs> leaders;
    std::set<std::uint32_t> provisioning;
    for (const auto& shard : observed.topology().metadata().shards()) {
        if (shard.provisioning()) provisioning.insert(shard.id());
    }
    for (const auto& meta : observed.fmetas()) {
        if (!meta.online() || !meta.ready()) continue;
        for (const auto& st : meta.shards()) {
            if (!st.leader() || !st.error().empty() || st.manifest_id().empty()) continue;
            auto it = leaders.find(st.shard_id());
            if (it == leaders.end() || st.slot() > it->second.slot) {
                leaders[st.shard_id()] = ShardObs{st.kv_logical_bytes(), st.slot()};
            }
        }
    }

    // 1. Prioritize Split before Merge to relieve capacity/hotspot pressure first.
    for (const auto& pool : pools.pools()) {
        if (pool.max_shards() == 0 || pool.split_threshold_bytes() == 0) continue;
        if (!pool.provisioning_shard_ids().empty()) continue;
        for (const auto& bs : pool.bucket_shards()) {
            if (provisioning.contains(bs.shard_id())) continue;
            if (bs.bucket_end() - bs.bucket_begin() < 2) continue;
            const auto it = leaders.find(bs.shard_id());
            if (it == leaders.end()) continue;
            if (it->second.bytes >= pool.split_threshold_bytes()) {
                return Action{ActionKind::Split, pool.name(), bs.shard_id(), 0};
            }
        }
    }

    // 2. Check Merge for adjacent buddy pairs below merge_threshold_bytes.
    for (const auto& pool : pools.pools()) {
        if (pool.max_shards() == 0 || pool.merge_threshold_bytes() == 0) continue;
        if (!pool.provisioning_shard_ids().empty()) continue;
        if (pool.bucket_shards_size() <= static_cast<int>(pool.min_shards())) continue;
        for (int i = 0; i + 1 < pool.bucket_shards_size(); ++i) {
            const auto& left = pool.bucket_shards(i);
            const auto& right = pool.bucket_shards(i + 1);
            if (left.bucket_end() != right.bucket_begin()) continue;
            if (provisioning.contains(left.shard_id()) || provisioning.contains(right.shard_id())) continue;
            const auto it_l = leaders.find(left.shard_id());
            const auto it_r = leaders.find(right.shard_id());
            if (it_l == leaders.end() || it_r == leaders.end()) continue;
            if (it_l->second.bytes + it_r->second.bytes <= pool.merge_threshold_bytes()) {
                return Action{ActionKind::Merge, pool.name(), left.shard_id(), right.shard_id()};
            }
        }
    }
    return std::nullopt;
}

} // namespace chunkstore::master::pool_elastic
