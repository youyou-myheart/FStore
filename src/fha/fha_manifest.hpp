#pragma once

#include "fha/fha_storage.hpp"

#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace chunkstore::fha {

// FJM1 outer operation namespace. UserCommand payloads are opaque to FHA and
// must reach Fsm::apply after commitment. All other kinds belong to FHA. Never
// reuse a number: older readers reject unknown operations instead of skipping.
enum class JournalOperation : std::uint8_t {
    Header = 1, LogRef = 2, CheckpointRef = 3, UserCommand = 4,
    Checkpoint = 5, Heartbeat = 6, BaseCheckpointRef = 7,
    Activation = 8, Ready = 9, HeaderV2 = 10,
    CheckpointBarrier = 11, StepDown = 12,
};

// A newly elected V2 generation is still publishing its copied baseline. A
// standby may observe its quorum progress for failure detection, but must not
// initialize, reset, or apply the FSM from its incomplete recovery contents.
class ActivationPending : public Unavailable {
public:
    using Unavailable::Unavailable;
};

struct LogEntry {
    std::uint64_t lsn = 0;
    std::string data;
};

struct Recovery {
    // Checkpoint represents all operations through checkpoint_lsn; entries
    // contains the contiguous suffix after it. Initial empty state is LSN 0.
    std::uint64_t checkpoint_lsn = 0;
    std::string checkpoint_data;
    bool has_checkpoint = false;
    std::vector<LogEntry> entries;
    std::uint64_t last_lsn = 0;
};

struct Tail {
    std::string log_id;
    std::uint64_t log_sequence = 0; // 1-based LogRef ordinal, independent of business LSN.
    std::uint64_t length = 0;       // Prefix present on at least three replicas.
    bool sealed = false;
};

// One writer per manifest generation. A failed mutation poisons this instance;
// recover through a NEW election/manifest instead of trying a different value
// at the uncertain offset. Calls must be serialized by the shard owner.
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
    Recovery activate();
    void append(std::uint64_t lsn, std::string_view data);
    // Durable liveness record, retaining the current business LSN.
    void heartbeat();
    // Terminal record for this generation. Does not consume a user LSN. A
    // failed/ambiguous step-down still prohibits all subsequent local writes.
    void step_down();
    // Emits CheckpointBarrier before publishing the sealed snapshot/reference.
    // A barrier alone does not mean checkpoint completion and is never applied
    // as a user command, nor re-executed by a follower.
    void checkpoint(std::uint64_t lsn, std::string_view data);

    const std::string& manifest_id() const noexcept;
    std::uint64_t last_lsn() const noexcept;
    // Local progress after a successful quorum append; performs no RPC.
    // Invalid for inactive or uncertain/failed generations.
    Tail current_tail() const;
    // Destructive fencing operation for takeover, NOT an ordinary read API.
    static Recovery recover(const std::vector<std::shared_ptr<Replica>>& replicas,
                            const std::string& manifest_id);
    // Non-mutating standby observation. No sealing, creation, or log writes.
    // Missing quorum throws; prepared headers return an empty log_id. Repeated
    // empty tails or one advanced replica are not continuing liveness progress.
    // Read-only committed state. No sealing, creation, repair, or log writes.
    // Uses quorum-visible entries or writer-issued committed-LSN certificates;
    // never exposes a bare minority suffix. Prepared generations are unavailable.
    static Recovery tail(const std::vector<std::shared_ptr<Replica>>& replicas,
                         const std::string& manifest_id, Tail* progress = nullptr);
    static Tail observe_tail(const std::vector<std::shared_ptr<Replica>>& replicas,
                             const std::string& manifest_id);

private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

} // namespace chunkstore::fha
