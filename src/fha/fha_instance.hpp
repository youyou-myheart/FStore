#pragma once

#include "fha/fha_manifest.hpp"
#include "fha/fha_paxos.hpp"
#include "fha/fha_fsm.hpp"
#include "fha/fha_lease.hpp"
#include <functional>
#include "common/resource_exhausted.hpp"

namespace chunkstore::fha {

struct CapacityLimits {
    std::uint64_t fsm_bytes = 0; // Zero disables the estimated live KV budget.
    std::uint64_t proposal_bytes = 64ULL * 1024 * 1024;
};
enum class RecoveryPhase : unsigned { Idle, Electing, CopyingCheckpoint, RestoringCheckpoint, ReplayingLog, Complete, Failed };
struct RecoveryProgress {
    RecoveryPhase phase = RecoveryPhase::Idle;
    std::uint64_t attempts = 0, checkpoint_bytes = 0, checkpoint_processed = 0;
    std::uint64_t replayed_entries = 0, applied_lsn = 0, target_lsn = 0;
    std::array<char, 1024> last_error{}; // Fixed storage; observer never transfers heap ownership.
    std::uint64_t started_ms = 0, updated_ms = 0; // Monotonic process clock; durations only.
};
struct InstanceStatus {
    JournalStatus journal;
    std::uint64_t ingress_bytes = 0, ingress_rejections = 0; // Set by the RPC owner.
    KvFsm::Capacity kv;
    CapacityLimits limits;
    std::uint64_t pending_proposals = 0, pending_proposal_bytes = 0, reserved_fsm_bytes = 0;
    std::uint64_t capacity_rejections = 0, recovery_checkpoint_bytes = 0;

    // Diagnostic local belief, not a lease or authorization for local reads.
    bool leader = false;
    std::uint64_t slot = 0;
    std::uint64_t last_lsn = 0;
    std::string manifest_id;
    std::uint64_t last_applied = 0;
    bool fsm_enabled = false;
    std::string root_id;
    std::uint64_t config_epoch = 0;
    std::array<std::string, 5> members;
    std::uint64_t local_checkpoint_lsn = 0, local_checkpoint_bytes = 0, control_commands_executed = 0;
    std::uint32_t local_checkpoint_crc = 0;
    std::string local_checkpoint_id;
};

struct CampaignResult {
    RootEntry root;
    Recovery recovery;
};

// Compare config_epoch before slot, then log_sequence and length. Length alone
// is not comparable across rolled LogChunks or transferred roots.
struct Progress {
    std::uint64_t slot = 0;
    std::string manifest_id;
    std::uint64_t log_sequence = 0;
    std::string log_id;
    std::uint64_t length = 0;
    bool sealed = false;
    std::uint64_t config_epoch = 0;
    std::uint64_t activation_bytes = 0;
};

// FHA consistency instance below KV; owns LOG/manifest and FSM. It is not
// the business Shard. Construct, invoke and destroy on its fixed owner thread. Network
// callbacks must dispatch to that owner. With an FSM, campaign restores and
// applies recovery before permitting proposals. Without an FSM this is the
// legacy opaque journal API, whose caller owns application recovery.
class Instance {
public:
    Instance(std::vector<std::shared_ptr<Replica>> replicas, std::string root_id,
          std::string node_id, std::uint64_t capacity = max_chunk_bytes,
          std::unique_ptr<Fsm> fsm = nullptr, LeaseClock* clock = nullptr);
    ~Instance();
    Instance(const Instance&) = delete;
    Instance& operator=(const Instance&) = delete;

    // Explicit initial provisioning; never call this to replace a lost voter.
    using ReplicaFactory = std::function<std::shared_ptr<Replica>(const std::string&)>;
    void configure_capacity(CapacityLimits limits);
    // Owner invokes this diagnostics-only observer with scalar snapshots.
    // Exceptions from observers are ignored and never affect consensus.
    void configure_recovery_observer(std::function<void(const RecoveryProgress&)> observer);
    void configure_journals(std::vector<std::shared_ptr<Replica>> replicas);
    void configure_membership(std::array<std::string, 5> members, ReplicaFactory factory);
    // The same immutable descriptor is used for retries. Success confirms the
    // transfer and initialized new root; role is reported separately by status.
    // A follower helping/retrying a transfer never campaigns as a side effect.
    void change_member(const MembershipChange& change);
    void bootstrap();
    CampaignResult campaign();
    Progress heartbeat();
    Progress renew_lease_if_due(std::chrono::milliseconds interval);
    // Local-only checks: Blob reads use check_read_lease once; KV checks the
    // returned term again after reading. Neither method performs storage IO.
    ReadTerm check_read_lease() const;
    // Owner only. Invalidate any exported window before the next mutation.
    ReadLeaseWindow read_lease_window() const;
    void validate_read_lease(ReadTerm term) const;
    // Stop serving writes, then persist a terminal FHA control record. Even
    // failure leaves this instance a follower. A new election is required to
    // write again; the record is not delivered to the application FSM.
    void step_down();
    void transfer_leader(const std::string& command_id, const std::string& target, const std::string& expected_manifest);
    void configure_local_checkpoints(std::filesystem::path directory);
    // Non-mutating quorum observation for failure detection, not a read lease.
    std::optional<Progress> observe();
    // Normal Log tail reads one replica; discovery/recovery retains quorum.
    // A durable membership intent/redirect
    // triggers helper completion; a targeted transfer intent triggers campaign.
    // Checkpoint controls generate local artifacts at the exact apply boundary.
    std::optional<Progress> catch_up();
    // Acknowledges only after quorum-durable append AND successful FSM apply.
    std::uint64_t propose(std::string_view command);
    async::Task<std::uint64_t> propose_async(std::string command);
    // Encode receipts using the assigned user LSN before queueing the proposal.
    async::Task<std::uint64_t> propose_stamped_async(std::function<std::string(std::uint64_t)> encode);
    // Local KV view, possibly stale; does not establish a read barrier.
    std::optional<std::string> get(std::string_view key) const;
    async::Task<std::optional<std::string>> get_async(std::string key) const;
    struct ScanResult { std::vector<SetEntry> entries; bool has_more; };
    async::Task<ScanResult> scan_async(std::string prefix, std::optional<std::string> start_after,
                                      std::size_t limit, std::size_t max_bytes = SIZE_MAX,
                                      std::optional<std::string> start = {}, std::optional<std::string> end = {}, bool reverse = false) const;
    std::vector<SetEntry> scan(std::string_view prefix, std::optional<std::string_view> start_after,
                               std::size_t limit, std::size_t max_bytes = SIZE_MAX, bool* has_more = nullptr) const;
    // Persists the current FSM snapshot and its exact applied LSN.
    void snapshot();
    async::Task<void> snapshot_async();
    // Owner-loop bounded reclamation and follower completion polling.
    bool maintain_checkpoint();
    bool checkpoint_pending() const;
    unsigned collect_garbage(unsigned budget = 1);
    bool checkpoint_due() const;
    // Legacy opaque operations are rejected when an FSM is attached.
    std::uint64_t append(std::string_view data);
    async::Task<std::uint64_t> append_async(std::string data);
    void checkpoint(std::string_view data);
    InstanceStatus status() const;
    bool has_kv_fsm() const;

private:
    void snapshot_legacy();
    void rotate_if_needed();
    std::unique_ptr<PaxosRoot> prepare_destination(const MembershipChange& change);
    void finish_change(const MembershipChange& change, std::unique_ptr<PaxosRoot> next = nullptr);
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

} // namespace chunkstore::fha
