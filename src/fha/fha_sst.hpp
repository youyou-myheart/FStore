#pragma once

#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <list>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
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
// Default implementation stores immutable SST chunks in a local directory
// (e.g. NVMe/local disk); callers can also plug in a remote FStore Chunk
// backend (e.g. over Replica / ChunkClient) for shared-storage deployment.
class SstChunkStore {
public:
    virtual ~SstChunkStore() = default;
    // Atomically persist an immutable SST chunk and return its chunk ID.
    virtual std::string write_chunk(std::uint64_t file_id, std::string_view data) = 0;
    // Read a byte range [offset, offset + length) from an immutable SST chunk.
    virtual std::string read_range(std::string_view chunk_id, std::uint64_t offset, std::size_t length) const = 0;
    // Return total size in bytes of an SST chunk.
    virtual std::uint64_t chunk_size(std::string_view chunk_id) const = 0;
    // Best-effort deletion of an unreferenced SST chunk after compaction/reset.
    virtual void delete_chunk(std::string_view chunk_id) noexcept = 0;
};

// Local filesystem Chunk backend: writes atomic immutable .sst chunk files
// with write-temp + rename, caches read-only fds for fast pread() range reads,
// and unlinks obsolete chunks on compaction.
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

// Thread-safe LRU cache for already-decoded FSST1 Data Blocks (zero CRC32 and
// zero deserialization on cache hits).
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

// Immutable FSST1 SST Chunk handle. Ref-counted via shared_ptr so background
// checkpoint readers can safely iterate a frozen SST set while foreground
// compactions retire obsolete SSTs; the underlying chunk is deleted when the
// last reference drops if marked retired.
class SstTable {
public:
    static constexpr std::size_t kDefaultBlockSize = 4 * 1024;
    static constexpr std::string_view kMagic = "FSST1\0\0\0"; // 8 bytes

    struct BlockMeta {
        std::string first_key;
        std::uint64_t offset = 0;
        std::uint32_t size = 0;
    };

    // Build and persist a new immutable FSST1 SST chunk from strictly sorted records.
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

    // Mark this SST as superseded by compaction/reset so its chunk is deleted
    // once all snapshot readers release their shared_ptr.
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

struct TieredStats {
    std::uint64_t sst_count = 0;
    std::uint64_t l0_count = 0;
    std::uint64_t l1_count = 0;
    std::uint64_t sst_bytes = 0;
    std::uint64_t flushes_total = 0;
    std::uint64_t compactions_total = 0;
    std::uint64_t block_cache_hits = 0;
    std::uint64_t block_cache_misses = 0;
    std::uint64_t block_cache_bytes = 0;
};

// Immutable point-in-time view of all L0 + L1 SSTs (newest-first precedence).
struct SstSnapshot {
    std::vector<std::shared_ptr<const SstTable>> l0; // newest first
    std::vector<std::shared_ptr<const SstTable>> l1; // non-overlapping, sorted by min_key
};

// Multi-tier LSM-Tree SST engine (L0 + L1) backed by SstChunkStore + LruBlockCache.
class TieredSstEngine {
public:
    struct Options {
        std::filesystem::path sst_dir;
        std::uint64_t block_cache_bytes = 256ULL * 1024 * 1024;
        unsigned l0_compaction_trigger = 4;
        std::uint64_t l1_target_file_bytes = 8ULL * 1024 * 1024;
        std::shared_ptr<SstChunkStore> custom_store;
    };

    // Forward or reverse merged iterator across an SstSnapshot (yields only
    // live non-deleted entries, with newer L0 overriding older L0 and L1).
    class Iterator {
    public:
        Iterator(std::shared_ptr<const SstSnapshot> snapshot,
                 std::string_view prefix = {},
                 std::optional<std::string_view> start_after = {},
                 std::optional<std::string_view> start = {},
                 std::optional<std::string_view> end = {},
                 bool reverse = false);

        bool empty() const noexcept { return !current_block_; }
        std::pair<std::string_view, std::string_view> front() const noexcept {
            return {current_block_->key_at(current_rec_idx_), current_block_->value_at(current_rec_idx_)};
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
        // Ordered by precedence: index 0 is newest L0, followed by older L0, then L1.
        std::vector<TableCursor> cursors_;
        DecodedBlockPtr current_block_;
        std::size_t current_rec_idx_ = 0;
    };

    explicit TieredSstEngine(Options opts);
    ~TieredSstEngine();

    // Flush sorted records (including tombstones) into a new L0 FSST1 SST Chunk.
    // Automatically triggers L0->L1 compaction when l0_count >= l0_compaction_trigger.
    void flush(const std::vector<SstRecord>& sorted_records);

    // Compact all L0 + L1 SSTs into fresh non-overlapping L1 SSTs, purging tombstones.
    void compact_l0_to_l1();

    // Point lookup across L0 (newest->oldest) then L1 (binary search).
    SstLookupResult get(std::string_view key) const;

    // Create a staging L1 SST (not yet published) for streaming snapshot restore.
    std::shared_ptr<SstTable> build_staged_l1(const std::vector<SstRecord>& sorted_records);

    // Atomically replace all SSTs with a staged L1 set (used by restore_from).
    void replace_all_with_l1(std::vector<std::shared_ptr<SstTable>> new_l1);

    // Clear all SSTs and retire their chunks.
    void clear();

    // Capture a ref-counted immutable snapshot for background checkpointing / scanning.
    std::shared_ptr<const SstSnapshot> capture_snapshot() const;

    TieredStats stats() const;
    std::size_t l0_count() const noexcept { return l0_.size(); }
    std::size_t l1_count() const noexcept { return l1_.size(); }
    bool empty() const noexcept { return l0_.empty() && l1_.empty(); }

private:
    Options opts_;
    std::shared_ptr<SstChunkStore> store_;
    std::shared_ptr<LruBlockCache> cache_;
    std::uint64_t next_file_id_ = 1;
    std::vector<std::shared_ptr<SstTable>> l0_; // newest first
    std::vector<std::shared_ptr<SstTable>> l1_; // sorted, non-overlapping
    std::uint64_t flushes_total_ = 0;
    std::uint64_t compactions_total_ = 0;
};

} // namespace chunkstore::fha
