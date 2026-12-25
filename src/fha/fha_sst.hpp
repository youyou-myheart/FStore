#pragma once

#include <array>
#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <list>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

namespace chunkstore::fha {

// A single logical KV record written into an immutable FSST1 SST Chunk.
struct SstRecord {
    std::string key;
    std::string value;
    bool deleted = false;
};

// Zero-copy decoded data block: takes ownership of the single pread() buffer
// and stores compact byte offsets per entry (1 buffer + 1 vector allocation
// instead of 2*N std::string allocations).
struct DecodedBlock {
    struct Entry {
        std::uint32_t key_off = 0;
        std::uint32_t key_len = 0;
        std::uint32_t val_off = 0;
        std::uint32_t val_len = 0;
        bool deleted = false;
    };
    std::string raw;
    std::vector<Entry> entries;

    std::size_t size() const noexcept { return entries.size(); }
    bool empty() const noexcept { return entries.empty(); }
    std::string_view key_at(std::size_t i) const noexcept {
        const auto& e = entries[i];
        return std::string_view(raw.data() + e.key_off, e.key_len);
    }
    std::string_view value_at(std::size_t i) const noexcept {
        const auto& e = entries[i];
        return std::string_view(raw.data() + e.val_off, e.val_len);
    }
    bool deleted_at(std::size_t i) const noexcept { return entries[i].deleted; }
};

using DecodedBlockPtr = std::shared_ptr<const DecodedBlock>;

enum class SstLookupStatus { NotFound, Found, Deleted };

struct SstLookupResult {
    SstLookupStatus status = SstLookupStatus::NotFound;
    std::string value;
};

// Abstract Chunk storage backend for immutable FSST1 SST Chunks.
class SstChunkStore {
public:
    virtual ~SstChunkStore() = default;
    virtual std::string write_chunk(std::uint64_t file_id, std::string_view data) = 0;
    virtual std::string read_range(std::string_view chunk_id, std::uint64_t offset, std::size_t length) const = 0;
    virtual std::uint64_t chunk_size(std::string_view chunk_id) const = 0;
    virtual void delete_chunk(std::string_view chunk_id) noexcept = 0;
};

// Local filesystem Chunk backend with atomic write-temp + rename and fd caching.
class DirectorySstChunkStore final : public SstChunkStore {
public:
    explicit DirectorySstChunkStore(std::filesystem::path dir);
    ~DirectorySstChunkStore() override;
    std::string write_chunk(std::uint64_t file_id, std::string_view data) override;
    std::string read_range(std::string_view chunk_id, std::uint64_t offset, std::size_t length) const override;
    std::uint64_t chunk_size(std::string_view chunk_id) const override;
    void delete_chunk(std::string_view chunk_id) noexcept override;
    const std::filesystem::path& directory() const noexcept { return dir_; }

private:
    std::filesystem::path path_for(std::string_view chunk_id) const;
    int acquire_fd(std::string_view chunk_id) const;
    void evict_fd(std::string_view chunk_id) const noexcept;
    std::filesystem::path dir_;
    mutable std::mutex fd_mu_;
    mutable std::unordered_map<std::string, int> fds_;
};

// Thread-safe LRU cache for already-decoded FSST1 Data Blocks.
class LruBlockCache {
public:
    explicit LruBlockCache(std::uint64_t max_bytes);

    DecodedBlockPtr get(std::uint64_t file_id, std::uint64_t block_offset);
    void put(std::uint64_t file_id, std::uint64_t block_offset, DecodedBlockPtr block, std::uint64_t byte_size);
    void clear();

    std::uint64_t hits() const noexcept;
    std::uint64_t misses() const noexcept;
    std::uint64_t bytes_used() const noexcept;
    std::uint64_t capacity_bytes() const noexcept { return max_bytes_; }

private:
    struct Key {
        std::uint64_t file_id = 0;
        std::uint64_t offset = 0;
        bool operator==(const Key&) const = default;
    };
    struct KeyHash {
        std::size_t operator()(const Key& k) const noexcept;
    };
    struct Entry {
        Key key;
        DecodedBlockPtr data;
        std::uint64_t bytes = 0;
    };

    const std::uint64_t max_bytes_;
    mutable std::mutex mutex_;
    std::list<Entry> lru_;
    std::unordered_map<Key, std::list<Entry>::iterator, KeyHash> index_;
    std::uint64_t used_bytes_ = 0;
    std::uint64_t hits_ = 0;
    std::uint64_t misses_ = 0;
};

// Immutable FSST1 SST Chunk handle. Ref-counted via shared_ptr so readers,
// background checkpoints, and concurrent compactions never race on file unlink.
class SstTable {
public:
    static constexpr std::size_t kDefaultBlockSize = 4 * 1024;
    static constexpr std::string_view kMagic = "FSST1\0\0\0"; // 8 bytes

    struct BlockMeta {
        std::string first_key;
        std::uint64_t offset = 0;
        std::uint32_t size = 0;
    };

    static std::shared_ptr<SstTable> create(
        std::uint64_t file_id,
        unsigned level,
        const std::vector<SstRecord>& sorted_records,
        std::shared_ptr<SstChunkStore> store,
        std::shared_ptr<LruBlockCache> cache);

    ~SstTable();
    SstTable(const SstTable&) = delete;
    SstTable& operator=(const SstTable&) = delete;

    SstLookupResult get(std::string_view key) const;
    DecodedBlockPtr read_block(std::size_t block_idx) const;

    std::uint64_t file_id() const noexcept { return file_id_; }
    unsigned level() const noexcept { return level_; }
    const std::string& chunk_id() const noexcept { return chunk_id_; }
    std::uint64_t file_bytes() const noexcept { return file_bytes_; }
    std::uint64_t entry_count() const noexcept { return entry_count_; }
    const std::string& min_key() const noexcept { return min_key_; }
    const std::string& max_key() const noexcept { return max_key_; }
    std::size_t block_count() const noexcept { return blocks_.size(); }
    const BlockMeta& block_meta(std::size_t i) const noexcept { return blocks_[i]; }

    void mark_retired() const noexcept;

private:
    SstTable() = default;
    bool bloom_may_contain(std::string_view key) const noexcept;
    std::size_t find_block_for_key(std::string_view key) const noexcept;

    std::uint64_t file_id_ = 0;
    unsigned level_ = 0;
    std::string chunk_id_;
    std::uint64_t file_bytes_ = 0;
    std::uint64_t entry_count_ = 0;
    std::string min_key_;
    std::string max_key_;
    std::vector<BlockMeta> blocks_;
    std::vector<std::uint8_t> bloom_;
    std::uint32_t bloom_bits_ = 0;
    std::uint32_t bloom_probes_ = 7;
    std::shared_ptr<SstChunkStore> store_;
    std::shared_ptr<LruBlockCache> cache_;
    mutable std::mutex retire_mu_;
    mutable bool retired_ = false;
};

inline constexpr unsigned kMaxSstLevels = 5; // L0..L4

struct TieredStats {
    std::uint64_t sst_count = 0;
    std::uint64_t l0_count = 0;
    std::uint64_t l1_count = 0;
    std::array<std::uint64_t, kMaxSstLevels> level_counts{};
    std::array<std::uint64_t, kMaxSstLevels> level_bytes{};
    std::uint64_t sst_bytes = 0;
    std::uint64_t flushes_total = 0;
    std::uint64_t compactions_total = 0;
    std::uint64_t block_cache_hits = 0;
    std::uint64_t block_cache_misses = 0;
    std::uint64_t block_cache_bytes = 0;
};

// Immutable point-in-time RCU view of all L0..L4 SSTs.
struct SstSnapshot {
    std::uint64_t version_id = 0;
    // level 0: newest first (may overlap)
    // levels 1..kMaxSstLevels-1: strictly non-overlapping, sorted by min_key
    std::array<std::vector<std::shared_ptr<const SstTable>>, kMaxSstLevels> levels;

    bool empty() const noexcept {
        for (const auto& lv : levels) {
            if (!lv.empty()) return false;
        }
        return true;
    }
};

// Multi-tier Leveled LSM-Tree SST engine (L0..L4) with RCU SstSnapshot and
// optional background asynchronous Compaction worker thread.
class TieredSstEngine {
public:
    struct Options {
        std::filesystem::path sst_dir;
        std::uint64_t block_cache_bytes = 256ULL * 1024 * 1024;
        unsigned l0_compaction_trigger = 4;
        std::uint64_t l1_target_file_bytes = 8ULL * 1024 * 1024;
        std::uint64_t l1_max_bytes = 256ULL * 1024 * 1024;
        unsigned level_multiplier = 10;
        bool async_compaction = true;
        std::shared_ptr<SstChunkStore> custom_store;
    };

    // Forward or reverse zero-copy merged iterator across an SstSnapshot.
    class Iterator {
    public:
        Iterator(std::shared_ptr<const SstSnapshot> snapshot,
                 std::string_view prefix = {},
                 std::optional<std::string_view> start_after = {},
                 std::optional<std::string_view> start = {},
                 std::optional<std::string_view> end = {},
                 bool reverse = false,
                 bool include_tombstones = false);

        bool empty() const noexcept { return !current_block_; }
        std::pair<std::string_view, std::string_view> front() const noexcept {
            return {current_block_->key_at(current_rec_idx_), current_block_->value_at(current_rec_idx_)};
        }
        bool front_deleted() const noexcept {
            return current_block_->deleted_at(current_rec_idx_);
        }
        void advance();

    private:
        struct TableCursor {
            std::shared_ptr<const SstTable> table;
            std::size_t block_idx = 0;
            std::size_t rec_idx = 0;
            DecodedBlockPtr block;
            bool valid = false;
            bool reverse = false;

            void seek_forward(std::string_view lower, bool exclusive_after, std::string_view after_key);
            void seek_reverse(std::optional<std::string_view> upper_bound, bool has_after, std::string_view after_key);
            void step();
            std::string_view current_key() const noexcept { return block->key_at(rec_idx); }
            bool current_deleted() const noexcept { return block->deleted_at(rec_idx); }
        };

        bool key_in_bounds(std::string_view key) const noexcept;
        void refill();

        std::shared_ptr<const SstSnapshot> snapshot_;
        std::string prefix_;
        std::string lower_;
        std::optional<std::string> upper_;
        bool reverse_ = false;
        bool include_tombstones_ = false;
        std::vector<TableCursor> cursors_;
        DecodedBlockPtr current_block_;
        std::size_t current_rec_idx_ = 0;
    };

    explicit TieredSstEngine(Options opts);
    ~TieredSstEngine();

    // Flush sorted records (including tombstones) into a new L0 FSST1 SST Chunk.
    // Triggers background (or synchronous if !async_compaction) leveled compaction.
    void flush(const std::vector<SstRecord>& sorted_records);

    // Run leveled compaction synchronously until all level scores < 1.0 (or force L0->L1).
    void compact_l0_to_l1();
    void compact_all();

    // Wait for any in-flight background compaction to finish.
    void wait_for_compaction();

    // Point lookup across L0 (newest->oldest) then L1..L4 (binary search per level).
    SstLookupResult get(std::string_view key) const;
    static SstLookupResult get_from_snapshot(const SstSnapshot& snap, std::string_view key);

    // Create a staging L1 SST (not yet published) for streaming snapshot restore.
    std::shared_ptr<SstTable> build_staged_l1(const std::vector<SstRecord>& sorted_records);

    // Atomically replace all SSTs with a staged L1 set (used by restore_from).
    void replace_all_with_l1(std::vector<std::shared_ptr<SstTable>> new_l1);

    // Clear all SSTs and retire their chunks.
    void clear();

    // Capture a ref-counted immutable RCU snapshot (O(1), zero copy).
    std::shared_ptr<const SstSnapshot> capture_snapshot() const;

    TieredStats stats() const;
    std::size_t l0_count() const;
    std::size_t l1_count() const;
    bool empty() const;

private:
    struct CompactionPlan {
        unsigned src_level = 0;
        unsigned dst_level = 1;
        std::uint64_t generation = 0;
        std::vector<std::shared_ptr<const SstTable>> src_files;
        std::vector<std::shared_ptr<const SstTable>> dst_files;
        bool drop_tombstones = true;
    };

    std::uint64_t level_max_bytes(unsigned level) const noexcept;
    std::uint64_t target_file_bytes(unsigned level) const noexcept;
    std::optional<CompactionPlan> pick_compaction_locked(bool force_l0) const;
    bool run_one_compaction(bool force_l0);
    void schedule_compaction();
    void compaction_loop();

    Options opts_;
    std::shared_ptr<SstChunkStore> store_;
    std::shared_ptr<LruBlockCache> cache_;

    mutable std::mutex version_mu_;
    std::shared_ptr<const SstSnapshot> version_;
    std::uint64_t generation_ = 1;
    std::uint64_t next_file_id_ = 1;
    std::uint64_t flushes_total_ = 0;
    std::uint64_t compactions_total_ = 0;

    std::mutex bg_mu_;
    std::condition_variable bg_cv_;
    bool bg_stop_ = false;
    bool bg_wake_ = false;
    bool bg_running_ = false;
    std::thread bg_thread_;
};

} // namespace chunkstore::fha
