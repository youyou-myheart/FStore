#pragma once

#include "fha/fha_storage.hpp"
#include "fha/fha_snapshot.hpp"
#include "fha/fha_sst.hpp"

#include <atomic>
#include <condition_variable>
#include <filesystem>
#include <map>
#include <mutex>
#include <deque>
#include <array>
#include <optional>
#include <set>
#include <thread>
#include <vector>

namespace chunkstore::fha {

// State machines execute on the shard's fixed OS owner thread. apply() must
// either complete the operation or leave the state unchanged. A failed apply
// after a durable append requires recovery before serving further requests.
class Fsm {
public:
    virtual ~Fsm() = default;
    virtual void validate(std::string_view command) const = 0;
    virtual void apply(std::uint64_t lsn, std::string_view command) = 0;
    using SnapshotSink = fha::SnapshotSink;
    virtual std::string snapshot() const = 0;
    virtual void snapshot_to(const SnapshotSink& sink) const { const auto bytes = snapshot(); sink(bytes); }
    virtual void restore(std::uint64_t lsn, std::string_view snapshot) = 0;
    // Compatibility fallback for custom FSMs. KvFsm consumes fragments without
    // allocating a full serialized image and publishes only after validation.
    virtual void restore_from(std::uint64_t lsn, std::uint64_t bytes, const SnapshotSource& source);
    virtual std::uint64_t last_applied() const = 0;
};

// Versioned, checksummed Set command. Keys and values are arbitrary byte
// strings, including empty strings. Validate before appending to the journal.
std::string encode_set(std::string_view key, std::string_view value);
struct SetEntry {
    std::string key;
    std::string value;
    bool operator==(const SetEntry&) const = default;
};
inline constexpr std::size_t max_set_batch_entries = 4096;
// One atomic FSM operation and one LSN. Empty batches and duplicate keys are
// rejected. The complete encoded batch must fit the same journal payload cap.
std::string encode_set_batch(const std::vector<SetEntry>& entries);
enum class KvOperation : std::uint8_t { Put = 1, Delete = 2 };
struct KvMutation {
    KvOperation operation;
    std::string key;
    std::string value;
};
// Atomic ordered Put/Delete batch. Repeated keys use the last operation.
// All batches include an operation byte per key, including Put-only batches.
std::string encode_write_batch(const std::vector<KvMutation>& entries);
// Validates Set/Set batch and ordered Put/Delete batch commands.
void validate_set(std::string_view command);
// A watched KV command commits its changes and bounded replay history together.
// Hidden keys are included in ordinary checkpoints.
inline constexpr std::string_view watch_root = "\x01" "fstore/watch/";
struct WatchPolicy {
    std::vector<std::string> prefixes;
    std::uint32_t max_batches = 4096;
    std::uint64_t max_bytes = 64ULL * 1024 * 1024;
};
std::string encode_watched(std::string_view command, const WatchPolicy& policy);
std::vector<KvMutation> decode_mutations(std::string_view command);
std::string watch_number(std::uint64_t value);
std::uint64_t watch_number(std::string_view value);
std::string watch_key(std::uint64_t revision);


enum class FsmMode {
    Memory, // Pure in-memory 64-bucket std::map (default, zero disk/chunk IO on reads)
    Tiered, // Multi-tier Memory (MemTable + LRU Block Cache) + Chunk FSST1 SST LSM-Tree
};

enum class BackpressureState { None, Soft, Hard };

struct KvFsmOptions {
    FsmMode mode = FsmMode::Memory;
    std::uint64_t memtable_flush_bytes = 64ULL * 1024 * 1024;
    std::uint64_t block_cache_bytes = 256ULL * 1024 * 1024;
    std::filesystem::path sst_dir;
    unsigned l0_compaction_trigger = 4;
    std::uint64_t l1_target_file_bytes = 8ULL * 1024 * 1024;
    std::uint64_t l1_max_bytes = 256ULL * 1024 * 1024;
    unsigned level_multiplier = 10;
    bool async_flush = true;
    bool async_compaction = true;
    unsigned max_imm_tables = 4;
    unsigned l0_slowdown_trigger = 8;
    unsigned l0_stop_trigger = 12;
    std::shared_ptr<SstChunkStore> custom_sst_store;
};

class KvFsm final : public Fsm {
public:
    struct Capacity {
        std::uint64_t keys = 0, key_bytes = 0, value_bytes = 0;
        std::uint64_t dedup_keys = 0, dedup_bytes = 0;
        std::uint64_t estimated_bytes = 0, retry_identity_bytes = 0;
        std::uint64_t watch_bytes = 0;
    };
    // An admission estimate, not allocator RSS: payload plus 128 bytes/key.
    static constexpr std::uint64_t estimated_entry_overhead = 128;
    Capacity capacity() const;
    // Atomic net growth, without credits for other pending deletes. When proposals overlap, reserve the
    // entire Put footprint so an earlier delete cannot cause over-admission.
    std::uint64_t reservation(std::string_view command, bool pending) const;
    // In-memory partitioning; not an FHA shard or a persisted routing choice.
    static constexpr std::size_t bucket_count = 64;
    static std::size_t bucket_index(std::string_view key) noexcept;
    KvFsm();
    explicit KvFsm(KvFsmOptions options);
    ~KvFsm() override;
    KvFsm(const KvFsm&) = delete;
    KvFsm& operator=(const KvFsm&) = delete;

    FsmMode mode() const noexcept { return options_.mode; }
    BackpressureState backpressure_state() const;
    TieredStats tiered_stats() const;
    void flush_memtable();
    void compact_ssts();
    void wait_for_background();

    void validate(std::string_view command) const override;
    void apply(std::uint64_t lsn, std::string_view command) override;
    std::string snapshot() const override;
    void snapshot_to(const SnapshotSink&) const override;
    // restore(0, {}) resets the initial empty state. Every other restore must
    // supply a complete snapshot whose embedded LSN matches the argument.
    void restore(std::uint64_t lsn, std::string_view snapshot) override;
    void restore_from(std::uint64_t lsn, std::uint64_t bytes, const SnapshotSource& source) override;
    std::uint64_t last_applied() const override;
    std::optional<std::string> get(std::string_view key) const;
    // Byte-ordered prefix scan. nullopt starts at the first matching key;
    // a present cursor is exclusive, including a present empty-string cursor.
    // Zero limit returns no rows. Limits above max_set_batch_entries reject.
    // A nonzero byte budget admits at least one row to guarantee progress;
    // has_more reports whether another matching row remains without copying it.
    std::vector<SetEntry> scan(std::string_view prefix, std::optional<std::string_view> start_after,
                               std::size_t limit, std::size_t max_bytes = SIZE_MAX, bool* has_more = nullptr,
                               std::optional<std::string_view> start = {}, std::optional<std::string_view> end = {}, bool reverse = false) const;
    // Borrowed immutable view, valid until finish_snapshot(). Serialization may
    // run on a background OS thread; all nodes remain owned by this FSM owner.
    SnapshotSource freeze_snapshot();
    std::uint64_t snapshot_bytes() const;
    void finish_snapshot();
    bool merge_snapshot(std::size_t budget = 128);
    bool snapshot_pending() const;
    std::size_t size() const;
    std::array<std::size_t, bucket_count> bucket_sizes() const;

private:
    using Values = std::map<std::string, std::string, std::less<>>;
    using Buckets = std::array<Values, bucket_count>;
    struct OrderedCursor;
    struct MergedCursor;
    void snapshot_unchecked(const SnapshotSink&) const;
    const std::string* lookup(std::string_view key) const;
    std::optional<std::string> lookup_below_active(std::string_view key) const;
    bool exists_below_active(std::string_view key) const;
    void maybe_flush_memtable();
    void account_remove(std::string_view key, std::string_view value);
    void account_add(std::string_view key, std::string_view value);
    using Tombstones = std::array<std::set<std::string, std::less<>>, bucket_count>;
    struct ImmMemTable {
        Buckets buckets;
        Tombstones tombstones;
        std::uint64_t bytes = 0;
    };
    using ImmPtr = std::shared_ptr<const ImmMemTable>;
    std::vector<ImmPtr> snapshot_imms() const;
    void flush_loop();
    void stop_background();
    void check_owner() const;
    const std::thread::id owner_;
    KvFsmOptions options_;
    Buckets buckets_;
    std::size_t size_ = 0;
    std::uint64_t key_bytes_ = 0, value_bytes_ = 0, dedup_keys_ = 0, dedup_bytes_ = 0;
    std::uint64_t last_applied_ = 0;
    std::string last_command_;
    bool watch_loaded_ = false;
    std::deque<std::pair<std::uint64_t, std::uint64_t>> watch_index_;
    std::uint64_t watch_bytes_ = 0;
    void load_watch_index();
    // Keep the ordinary owner/bucket layout together; checkpoint-only state
    // should not displace the first hot bucket by another array of 64 trees.
    std::unique_ptr<KvFsm> frozen_;
    std::uint64_t physical_bytes_ = 0;
    bool frozen_reading_ = false;
    std::size_t merge_bucket_ = 0;
    Tombstones tombstones_;
    std::unique_ptr<TieredSstEngine> tiered_;
    std::shared_ptr<const SstSnapshot> tiered_snapshot_;
    std::vector<ImmPtr> frozen_imms_;
    mutable std::mutex imm_mu_;
    std::condition_variable imm_cv_;
    std::deque<ImmPtr> imm_queue_; // front = oldest (flushing), back = newest
    std::atomic<std::size_t> imm_count_{0};
    std::atomic<std::uint64_t> imm_bytes_{0};
    bool flush_stop_ = false;
    bool flush_active_ = false;
    std::thread flush_thread_;
};

} // namespace chunkstore::fha
