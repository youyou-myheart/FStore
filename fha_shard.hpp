#pragma once

#include "fha_manifest.hpp"
#include "fha_paxos.hpp"
#include "fha_fsm.hpp"

namespace chunkstore::fha {

struct ShardStatus {
    // Diagnostic local belief, not a lease or authorization for local reads.
    bool leader = false;
    std::uint64_t slot = 0;
    std::uint64_t last_lsn = 0;
    std::string manifest_id;
    std::uint64_t last_applied = 0;
    bool fsm_enabled = false;
};

struct CampaignResult {
    RootEntry root;
    Recovery recovery;
};

// Monotonic progress within one root/manifest generation. Length alone is not
// comparable across rolled LogChunks; log_sequence identifies their ordering.
struct Progress {
    std::uint64_t slot = 0;
    std::string manifest_id;
    std::uint64_t log_sequence = 0;
    std::string log_id;
    std::uint64_t length = 0;
    bool sealed = false;
};

// Construct, invoke and destroy on one fixed shard owner thread. Network
// callbacks must dispatch to that owner. With an FSM, campaign restores and
// applies recovery before permitting proposals. Without an FSM this is the
// legacy opaque journal API, whose caller owns application recovery.
class Shard {
public:
    Shard(std::vector<std::shared_ptr<Replica>> replicas, std::string root_id,
          std::string node_id, std::uint64_t capacity = max_chunk_bytes,
          std::unique_ptr<Fsm> fsm = nullptr);
    ~Shard();
    Shard(const Shard&) = delete;
    Shard& operator=(const Shard&) = delete;

    // Explicit initial provisioning; never call this to replace a lost voter.
    void bootstrap();
    CampaignResult campaign();
    Progress heartbeat();
    // Non-mutating quorum observation for failure detection, not a read lease.
    std::optional<Progress> observe();
    // Read-only quorum tail and ordered apply on this shard's owner thread.
    std::optional<Progress> catch_up();
    // Acknowledges only after quorum-durable append AND successful FSM apply.
    std::uint64_t propose(std::string_view command);
    // Local KV view, possibly stale; does not establish a read barrier.
    std::optional<std::string> get(std::string_view key) const;
    std::vector<SetEntry> scan(std::string_view prefix, std::optional<std::string_view> start_after,
                               std::size_t limit) const;
    // Persists the current FSM snapshot and its exact applied LSN.
    void snapshot();
    // Legacy opaque operations are rejected when an FSM is attached.
    std::uint64_t append(std::string_view data);
    void checkpoint(std::string_view data);
    ShardStatus status() const;

private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

} // namespace chunkstore::fha
