#pragma once
#include "fha/fha_snapshot.hpp"

#include "fha/fha_storage.hpp"
#include "fha/fha_membership.hpp"

#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace chunkstore::fha {

inline constexpr std::uint64_t journal_rollover_bytes = 4ULL * 1024 * 1024;

// FJM1 outer operation namespace. UserCommand payloads are opaque to FHA and
// must reach Fsm::apply after commitment. All other kinds belong to FHA. Never
// reuse a number: older readers reject unknown operations instead of skipping.
enum class JournalOperation : std::uint8_t {
    Header = 1, LogRef = 2, CheckpointRef = 3, UserCommand = 4,
    Checkpoint = 5, Heartbeat = 6, BaseCheckpointRef = 7,
    Activation = 8, Ready = 9, HeaderV2 = 10,
    CheckpointBarrier = 11, StepDown = 12, ChangeMember = 13,
    CheckpointSet = 15, BaseCheckpointSet = 16, StagingRef = 17,
    HeaderV3 = 14, // Requires the bounded read-lease takeover protocol.
    Control = 18, ControlCommitted = 19, CheckpointDigest = 20,
    HeaderV4 = 21, // Manifest controls and exact apply barriers.
    HeaderV5 = 22, // Explicit commit watermark; concurrent journal appends.
    UserCommandV2 = 23, HeartbeatV2 = 24,
    LogBoundary = 25, // Sealed predecessor's authoritative committed prefix.
    HeaderV6 = 26, // Failed appends may be replayed into a successor LogChunk.
};

// A newly elected V2/V3 generation is still publishing its copied baseline. A
// standby may observe its quorum progress for failure detection, but must not
// initialize, reset, or apply the FSM from its incomplete recovery contents.
class ActivationPending : public Unavailable {
public:
    using Unavailable::Unavailable;
};

enum class ControlType : std::uint8_t { Checkpoint = 1, StepDown = 2, TransferLeader = 3, ChangeMember = 4 };
struct SnapshotDigest {
    std::uint64_t bytes = 0;
    std::uint32_t crc = 0;
    bool operator==(const SnapshotDigest&) const = default;
};
struct ControlCommand {
    ControlType type = ControlType::Checkpoint;
    std::string id;
    std::optional<std::uint64_t> at_lsn;
    std::string target, payload;
    // Set by the reader, not supplied by the caller. IDs are scoped to this
    // immutable generation; stale leadership actions are never replayed in a successor.
    std::string manifest;
    std::optional<SnapshotDigest> digest;
    bool operator==(const ControlCommand&) const = default;
};
std::string encode_control(const ControlCommand&);
ControlCommand decode_control(std::string_view);

struct LogEntry {
    std::uint64_t lsn = 0;
    std::string data;
};

struct Recovery {
    // Checkpoint represents all operations through checkpoint_lsn; entries
    // contains the contiguous suffix after it. Initial empty state is LSN 0.
    std::uint64_t checkpoint_lsn = 0;
    std::string checkpoint_data;
    // Large checkpoints can be replayed part by part instead of retained as
    // one string. Sources refer only to immutable, published checkpoint parts.
    SnapshotSource checkpoint_source;
    std::uint64_t streamed_checkpoint_bytes = 0;
    std::uint64_t checkpoint_bytes() const { return checkpoint_source ? streamed_checkpoint_bytes : checkpoint_data.size(); }
    void stream_checkpoint(const SnapshotSink& sink) const {
        if (checkpoint_source) checkpoint_source(sink);
        else {
            std::string_view remaining(checkpoint_data);
            while (!remaining.empty()) {
                const auto part = remaining.substr(0, 64 * 1024); sink(part); remaining.remove_prefix(part.size());
            }
        }
    }
    bool has_checkpoint = false;
    std::vector<LogEntry> entries;
    std::uint64_t last_lsn = 0;
    // Internal control state, never delivered to the user FSM as a command.
    std::optional<MembershipChange> transfer;
    std::vector<ControlCommand> controls;
};

class MembershipPending : public Conflict {
public:
    explicit MembershipPending(MembershipChange value) : Conflict("pending membership transfer"), change(std::move(value)) {}
    MembershipChange change;
};

struct Tail {
    std::string log_id;
    std::uint64_t log_sequence = 0; // 1-based LogRef ordinal, independent of business LSN.
    std::uint64_t length = 0;       // Certified committed byte prefix; never raw uncommitted file length.
    bool sealed = false;
    // Quorum-confirmed StagingRef publication while a candidate copies its
    // baseline, before it can publish the first LogRef. Failure detection only.
    std::uint64_t activation_bytes = 0;
};

// Owner-local applied positions plus validated, received-but-uncommitted bytes.
// Next reads skip buffered bytes; apply advances only to a certified prefix.
struct TailCursor {
    struct Log {
        std::uint64_t offset = 0, lsn = 0;
        bool terminal = false;
        std::string pending;
        unsigned replica = 0, idle = 0;
        std::chrono::steady_clock::time_point last_growth{};
        std::uint64_t transport_lsn = 0, committed_transport_lsn = 0;
    };
    unsigned preferred_replica = 0;
    std::optional<std::chrono::steady_clock::time_point> observation_time;
    bool quorum_read = false; // Explicit diagnostic compatibility path; normal followers leave false.
    std::string manifest, manifest_prefix;
    std::map<std::string, Log> logs;
    std::optional<MembershipChange> transfer;
    std::uint64_t expected_applied = 0;
    std::size_t loaded_checkpoint = 0;
};

struct JournalStatus {
    std::uint64_t checkpoint_lsn = 0, checkpoint_bytes = 0, checkpoint_parts = 0;
    std::uint64_t bytes_since_checkpoint = 0, live_chunks = 0, gc_pending = 0;
    std::uint64_t gc_attempts = 0, gc_retired = 0, gc_retries = 0;
    bool gc_ancestry_pending = false;
};

// One writer per manifest generation. A failed mutation poisons this instance;
// recover through a NEW election/manifest instead of trying a different value
// at the uncertain offset. Data batches may overlap on the same shard owner;
// controls and checkpoints require all batches to have completed.
class ShardJournal {
public:
    ShardJournal(std::vector<std::shared_ptr<Replica>> replicas, std::string manifest_id,
                 std::uint64_t capacity = max_chunk_bytes);
    ~ShardJournal();
    ShardJournal(const ShardJournal&) = delete;
    ShardJournal& operator=(const ShardJournal&) = delete;

    // BEFORE proposing this manifest ID in Paxos, persist a header referencing
    // the preceding manifest. The ID must be unique to this candidate.
    void prepare(const std::string& parent_manifest_id = {});
    // AFTER winning the Paxos root slot, fence/recover the parent, then publish
    // this generation's first LogChunk reference before permitting appends.
    // Apply returned recovery to the state machine before serving requests.
    Recovery activate(std::string_view consumed_change = {}, bool stream_checkpoint = false,
                      const std::function<void(std::uint64_t, std::uint64_t)>& checkpoint_progress = {});
    void change_member(const MembershipChange& change);
    void transfer_leader(std::string id, std::string target);
    void append(std::uint64_t lsn, std::string_view data);
    async::Task<void> append_async(std::uint64_t lsn, std::string data);
    async::Task<void> append_batch_async(std::vector<LogEntry> entries);
    // Durable liveness record, retaining the current business LSN.
    void heartbeat();
    // Terminal record for this generation. Does not consume a user LSN. A
    // failed/ambiguous step-down still prohibits all subsequent local writes.
    void step_down();
    // Seal the old log, publish an exact-LSN Manifest command and continuation
    // LogRef, then publish sealed snapshot parts. Followers execute the command
    // at the same apply boundary; only the leader publishes shared references.
    void checkpoint(std::uint64_t lsn, std::string_view data);
    using SnapshotSink = fha::SnapshotSink;
    void checkpoint_stream(std::uint64_t lsn, const std::function<void(const SnapshotSink&)>& producer,
                           const std::function<void()>& maintenance = {},
                           const std::function<void(const ControlCommand&)>& started = {});

    struct CheckpointPlan {
        ControlCommand command;
        std::uint64_t capacity = 0, bytes = 0, covered_log_bytes = 0;
        std::vector<std::string> parts, obsolete;
        std::vector<Replica::BackgroundFactory> factories;
    };
    // Owner prepares durable staging references; the worker only writes immutable
    // parts. Publication is owner-only after revalidating the leader generation.
    CheckpointPlan prepare_checkpoint(std::uint64_t lsn, std::uint64_t bytes);
    static void write_checkpoint(const CheckpointPlan&, const SnapshotSource&, const std::function<void()>& cancelled = {});
    void publish_checkpoint(const CheckpointPlan&, SnapshotDigest);

    // Bounded owner-thread maintenance. Retries incomplete retirement on all
    // five current PG positions; no foreground append depends on GC success.
    unsigned collect_garbage(unsigned budget = 1, const std::function<void()>& maintenance = {});
    JournalStatus status() const;
    bool checkpoint_due() const;
    const std::string& manifest_id() const noexcept;
    std::uint64_t last_lsn() const noexcept;
    // Partial replica failures exclude that position only for that Chunk.
    // Logs roll at 4 MiB within the same Manifest; only Manifest capacity
    // pressure requires a new generation/election. Quorum remains three.
    bool rotation_required() const noexcept;
    // Local progress after a successful quorum append; performs no RPC.
    // Invalid for inactive or uncertain/failed generations.
    Tail current_tail() const;
    // Destructive fencing operation for takeover, NOT an ordinary read API.
    // With stream_checkpoint, large snapshot parts are validated when the
    // returned source is consumed. Keep them retained until consumption ends.
    static Recovery recover(const std::vector<std::shared_ptr<Replica>>& replicas,
                            const std::string& manifest_id, bool stream_checkpoint = false);
    // Non-mutating standby observation. No sealing, creation, or log writes.
    // Missing quorum throws; prepared headers return an empty log_id. Repeated
    // empty tails or one advanced replica are not continuing liveness progress.
    // Read-only committed state. No sealing, creation, repair, or log writes.
    // Uses quorum-visible entries or writer-issued committed-LSN certificates;
    // never exposes a bare minority suffix. Prepared generations are unavailable.
    static Recovery tail(const std::vector<std::shared_ptr<Replica>>& replicas,
                         const std::string& manifest_id, Tail* progress = nullptr, bool stream_checkpoint = false);
    // Reads only durable control history, including after referenced WAL is GC'd.
    static std::vector<ControlCommand> controls(const std::vector<std::shared_ptr<Replica>>&, const std::string& manifest);
    // A matching immediate control returns before Log IO. That result carries
    // controls only: dispatch it instead of treating it as complete FSM recovery.
    static Recovery tail_incremental(const std::vector<std::shared_ptr<Replica>>&, const std::string& manifest,
                                     TailCursor&, std::uint64_t applied, Tail* progress = nullptr,
                                     const std::function<bool(const ControlCommand&)>& interrupt_for_control = {},
                                     bool stream_checkpoint = false);
    static Tail observe_tail(const std::vector<std::shared_ptr<Replica>>& replicas,
                             const std::string& manifest_id);

private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

} // namespace chunkstore::fha
