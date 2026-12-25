#include "fha/fha_sst.hpp"
#include "fha/fha_storage.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <cerrno>
#include <cstring>
#include <fcntl.h>
#include <fstream>
#include <stdexcept>
#include <unistd.h>

namespace chunkstore::fha {
namespace {

// Slice-by-8 IEEE CRC32 table (bit-exact with standard 0xedb88320 CRC32, ~8x faster).
constexpr auto kCrcSliceTable = [] {
    std::array<std::array<std::uint32_t, 256>, 8> t{};
    for (unsigned i = 0; i < 256; ++i) {
        auto v = i;
        for (unsigned b = 0; b < 8; ++b) {
            v = (v >> 1) ^ (0xedb88320U & (0U - (v & 1U)));
        }
        t[0][i] = v;
    }
    for (unsigned s = 1; s < 8; ++s) {
        for (unsigned i = 0; i < 256; ++i) {
            t[s][i] = (t[s - 1][i] >> 8) ^ t[0][t[s - 1][i] & 255U];
        }
    }
    return t;
}();

std::uint32_t crc32_bytes(std::string_view data) noexcept {
    std::uint32_t crc = ~0U;
    const auto* p = reinterpret_cast<const unsigned char*>(data.data());
    std::size_t len = data.size();
    while (len >= 8) {
        std::uint32_t lo = 0, hi = 0;
        std::memcpy(&lo, p, 4);
        std::memcpy(&hi, p + 4, 4);
        lo ^= crc;
        crc = kCrcSliceTable[7][lo & 255U] ^
              kCrcSliceTable[6][(lo >> 8) & 255U] ^
              kCrcSliceTable[5][(lo >> 16) & 255U] ^
              kCrcSliceTable[4][(lo >> 24) & 255U] ^
              kCrcSliceTable[3][hi & 255U] ^
              kCrcSliceTable[2][(hi >> 8) & 255U] ^
              kCrcSliceTable[1][(hi >> 16) & 255U] ^
              kCrcSliceTable[0][(hi >> 24) & 255U];
        p += 8;
        len -= 8;
    }
    while (len--) {
        crc = kCrcSliceTable[0][(crc ^ *p++) & 255U] ^ (crc >> 8);
    }
    return ~crc;
}

void put32(std::string& out, std::uint32_t v) {
    for (int s = 24; s >= 0; s -= 8) out.push_back(static_cast<char>(v >> s));
}

void put64(std::string& out, std::uint64_t v) {
    for (int s = 56; s >= 0; s -= 8) out.push_back(static_cast<char>(v >> s));
}

std::uint32_t take32(std::string_view& in) {
    if (in.size() < 4) throw Corrupt("FSST1: short uint32");
    std::uint32_t v = 0;
    for (unsigned i = 0; i < 4; ++i) v = (v << 8) | static_cast<unsigned char>(in[i]);
    in.remove_prefix(4);
    return v;
}

std::string_view take_slice(std::string_view& in, std::size_t n) {
    if (n > in.size()) throw Corrupt("FSST1: short slice");
    auto s = in.substr(0, n);
    in.remove_prefix(n);
    return s;
}

std::pair<std::uint64_t, std::uint64_t> bloom_hashes(std::string_view key) noexcept {
    std::uint64_t h1 = 14695981039346656037ULL;
    for (unsigned char c : key) {
        h1 ^= c;
        h1 *= 1099511628211ULL;
    }
    std::uint64_t h2 = h1 ^ 0x9e3779b97f4a7c15ULL;
    h2 ^= h2 >> 30;
    h2 *= 0xbf58476d1ce4e5b9ULL;
    h2 ^= h2 >> 27;
    h2 *= 0x94d049bb133111ebULL;
    h2 ^= h2 >> 31;
    if ((h2 & 1ULL) == 0) h2 |= 1ULL;
    return {h1, h2};
}

std::string encode_data_block(const std::vector<SstRecord>& records, std::size_t begin, std::size_t end) {
    std::string block;
    put32(block, static_cast<std::uint32_t>(end - begin));
    for (std::size_t i = begin; i < end; ++i) {
        const auto& rec = records[i];
        block.push_back(rec.deleted ? 1 : 0);
        put32(block, static_cast<std::uint32_t>(rec.key.size()));
        put32(block, static_cast<std::uint32_t>(rec.value.size()));
        block.append(rec.key);
        block.append(rec.value);
    }
    put32(block, crc32_bytes(block));
    return block;
}

DecodedBlock decode_data_block(std::string raw) {
    if (raw.size() < 8) throw Corrupt("FSST1: data block too small");
    const std::string_view all(raw);
    const auto payload = all.substr(0, all.size() - 4);
    auto trailer = all.substr(all.size() - 4);
    const auto expected_crc = take32(trailer);
    if (crc32_bytes(payload) != expected_crc) {
        throw Corrupt("FSST1: data block CRC32 mismatch");
    }
    std::string_view in = payload;
    const auto count = take32(in);
    DecodedBlock out;
    out.entries.reserve(count);
    const char* const base = raw.data();
    for (std::uint32_t i = 0; i < count; ++i) {
        if (in.empty()) throw Corrupt("FSST1: truncated record flags");
        const bool deleted = static_cast<unsigned char>(in.front()) != 0;
        in.remove_prefix(1);
        const auto klen = take32(in);
        const auto vlen = take32(in);
        const auto key = take_slice(in, klen);
        const auto val = take_slice(in, vlen);
        out.entries.push_back(DecodedBlock::Entry{
            static_cast<std::uint32_t>(key.data() - base),
            klen,
            static_cast<std::uint32_t>(val.data() - base),
            vlen,
            deleted,
        });
    }
    if (!in.empty()) throw Corrupt("FSST1: trailing bytes in data block");
    out.raw = std::move(raw);
    return out;
}

std::filesystem::path default_temp_sst_dir() {
    static std::atomic<std::uint64_t> counter{1};
    auto base = std::filesystem::temp_directory_path() /
                ("fstore-tiered-sst-" + std::to_string(::getpid()) + "-" +
                 std::to_string(counter.fetch_add(1, std::memory_order_relaxed)));
    std::filesystem::create_directories(base);
    return base;
}

} // namespace

// ---------------------------------------------------------------------------
// DirectorySstChunkStore
// ---------------------------------------------------------------------------

DirectorySstChunkStore::DirectorySstChunkStore(std::filesystem::path dir)
    : dir_(dir.empty() ? default_temp_sst_dir() : std::move(dir)) {
    std::filesystem::create_directories(dir_);
}

DirectorySstChunkStore::~DirectorySstChunkStore() {
    std::lock_guard lock(fd_mu_);
    for (auto& [_, fd] : fds_) {
        if (fd >= 0) ::close(fd);
    }
    fds_.clear();
}

std::filesystem::path DirectorySstChunkStore::path_for(std::string_view chunk_id) const {
    return dir_ / std::string(chunk_id);
}

int DirectorySstChunkStore::acquire_fd(std::string_view chunk_id) const {
    const std::string key(chunk_id);
    {
        std::lock_guard lock(fd_mu_);
        if (const auto it = fds_.find(key); it != fds_.end()) {
            return it->second;
        }
    }
    const auto path = path_for(chunk_id);
    const int fd = ::open(path.c_str(), O_RDONLY);
    if (fd < 0) {
        throw Unavailable("FSST1: failed to open SST chunk for read: " + path.string());
    }
    std::lock_guard lock(fd_mu_);
    if (const auto it = fds_.find(key); it != fds_.end()) {
        ::close(fd);
        return it->second;
    }
    constexpr std::size_t kMaxCachedFds = 256;
    if (fds_.size() >= kMaxCachedFds) {
        auto victim = fds_.begin();
        ::close(victim->second);
        fds_.erase(victim);
    }
    fds_.emplace(key, fd);
    return fd;
}

void DirectorySstChunkStore::evict_fd(std::string_view chunk_id) const noexcept {
    std::lock_guard lock(fd_mu_);
    const auto it = fds_.find(std::string(chunk_id));
    if (it != fds_.end()) {
        ::close(it->second);
        fds_.erase(it);
    }
}

std::string DirectorySstChunkStore::write_chunk(std::uint64_t file_id, std::string_view data) {
    const std::string chunk_id = "sst-" + std::to_string(file_id) + ".fsst";
    const auto final_path = path_for(chunk_id);
    const auto tmp_path = dir_ / (chunk_id + ".tmp");
    {
        std::ofstream out(tmp_path, std::ios::binary | std::ios::trunc);
        if (!out) throw Unavailable("FSST1: failed to open temp SST file for write");
        out.write(data.data(), static_cast<std::streamsize>(data.size()));
        out.flush();
        if (!out) throw Unavailable("FSST1: failed to write SST chunk");
    }
    std::filesystem::rename(tmp_path, final_path);
    return chunk_id;
}

std::string DirectorySstChunkStore::read_range(std::string_view chunk_id, std::uint64_t offset, std::size_t length) const {
    const int fd = acquire_fd(chunk_id);
    std::string buf(length, '\0');
    std::size_t done = 0;
    while (done < length) {
        const ssize_t n = ::pread(fd, buf.data() + done, length - done, static_cast<off_t>(offset + done));
        if (n < 0) {
            if (errno == EINTR) continue;
            evict_fd(chunk_id);
            throw Unavailable("FSST1: pread failed on SST chunk");
        }
        if (n == 0) {
            evict_fd(chunk_id);
            throw Corrupt("FSST1: unexpected EOF reading SST chunk");
        }
        done += static_cast<std::size_t>(n);
    }
    return buf;
}

std::uint64_t DirectorySstChunkStore::chunk_size(std::string_view chunk_id) const {
    return std::filesystem::file_size(path_for(chunk_id));
}

void DirectorySstChunkStore::delete_chunk(std::string_view chunk_id) noexcept {
    evict_fd(chunk_id);
    std::error_code ec;
    std::filesystem::remove(path_for(chunk_id), ec);
}

// ---------------------------------------------------------------------------
// LruBlockCache
// ---------------------------------------------------------------------------

std::size_t LruBlockCache::KeyHash::operator()(const Key& k) const noexcept {
    std::uint64_t h = k.file_id * 0x9e3779b97f4a7c15ULL;
    h ^= k.offset + 0x9e3779b97f4a7c15ULL + (h << 6) + (h >> 2);
    return static_cast<std::size_t>(h);
}

LruBlockCache::LruBlockCache(std::uint64_t max_bytes) : max_bytes_(max_bytes) {}

DecodedBlockPtr LruBlockCache::get(std::uint64_t file_id, std::uint64_t block_offset) {
    if (max_bytes_ == 0) {
        std::lock_guard lock(mutex_);
        ++misses_;
        return nullptr;
    }
    std::lock_guard lock(mutex_);
    const auto it = index_.find(Key{file_id, block_offset});
    if (it == index_.end()) {
        ++misses_;
        return nullptr;
    }
    ++hits_;
    lru_.splice(lru_.begin(), lru_, it->second);
    return it->second->data;
}

void LruBlockCache::put(std::uint64_t file_id, std::uint64_t block_offset, DecodedBlockPtr block, std::uint64_t byte_size) {
    if (max_bytes_ == 0 || !block || byte_size > max_bytes_) return;
    std::lock_guard lock(mutex_);
    const Key key{file_id, block_offset};
    const auto existing = index_.find(key);
    if (existing != index_.end()) {
        used_bytes_ -= existing->second->bytes;
        existing->second->data = std::move(block);
        existing->second->bytes = byte_size;
        used_bytes_ += byte_size;
        lru_.splice(lru_.begin(), lru_, existing->second);
    } else {
        lru_.push_front(Entry{key, std::move(block), byte_size});
        index_[key] = lru_.begin();
        used_bytes_ += byte_size;
    }
    while (used_bytes_ > max_bytes_ && !lru_.empty()) {
        const auto& victim = lru_.back();
        used_bytes_ -= victim.bytes;
        index_.erase(victim.key);
        lru_.pop_back();
    }
}

void LruBlockCache::clear() {
    std::lock_guard lock(mutex_);
    lru_.clear();
    index_.clear();
    used_bytes_ = 0;
}

std::uint64_t LruBlockCache::hits() const noexcept {
    std::lock_guard lock(mutex_);
    return hits_;
}

std::uint64_t LruBlockCache::misses() const noexcept {
    std::lock_guard lock(mutex_);
    return misses_;
}

std::uint64_t LruBlockCache::bytes_used() const noexcept {
    std::lock_guard lock(mutex_);
    return used_bytes_;
}

// ---------------------------------------------------------------------------
// SstTable (FSST1)
// ---------------------------------------------------------------------------

std::shared_ptr<SstTable> SstTable::create(
    std::uint64_t file_id,
    unsigned level,
    const std::vector<SstRecord>& sorted_records,
    std::shared_ptr<SstChunkStore> store,
    std::shared_ptr<LruBlockCache> cache) {
    if (sorted_records.empty()) {
        throw std::invalid_argument("FSST1: cannot build empty SST");
    }
    auto table = std::shared_ptr<SstTable>(new SstTable());
    table->file_id_ = file_id;
    table->level_ = level;
    table->store_ = std::move(store);
    table->cache_ = std::move(cache);
    table->entry_count_ = sorted_records.size();
    table->min_key_ = sorted_records.front().key;
    table->max_key_ = sorted_records.back().key;

    // Build 10-bit/key Bloom filter (minimum 512 bits).
    const std::uint32_t bits = std::max<std::uint32_t>(512U, static_cast<std::uint32_t>(sorted_records.size() * 10U));
    const std::size_t bloom_bytes = (bits + 7U) / 8U;
    table->bloom_bits_ = static_cast<std::uint32_t>(bloom_bytes * 8U);
    table->bloom_probes_ = 7U;
    table->bloom_.assign(bloom_bytes, 0);
    for (const auto& rec : sorted_records) {
        const auto [h1, h2] = bloom_hashes(rec.key);
        for (std::uint32_t p = 0; p < table->bloom_probes_; ++p) {
            const std::uint32_t bit = static_cast<std::uint32_t>((h1 + p * h2) % table->bloom_bits_);
            table->bloom_[bit >> 3] |= static_cast<std::uint8_t>(1U << (bit & 7U));
        }
    }

    // Serialize Data Blocks (target ~16 KiB each).
    std::string image;
    std::size_t i = 0;
    while (i < sorted_records.size()) {
        const std::size_t begin = i;
        std::size_t est = 8;
        while (i < sorted_records.size()) {
            const std::size_t rec_sz = 9 + sorted_records[i].key.size() + sorted_records[i].value.size();
            if (i > begin && est + rec_sz > kDefaultBlockSize) break;
            est += rec_sz;
            ++i;
        }
        const std::uint64_t offset = image.size();
        const std::string encoded = encode_data_block(sorted_records, begin, i);
        table->blocks_.push_back(BlockMeta{
            sorted_records[begin].key,
            offset,
            static_cast<std::uint32_t>(encoded.size()),
        });
        image.append(encoded);
    }

    // Append Bloom Filter section.
    const std::uint64_t bloom_offset = image.size();
    image.append(reinterpret_cast<const char*>(table->bloom_.data()), table->bloom_.size());
    const std::uint32_t bloom_size = static_cast<std::uint32_t>(table->bloom_.size());

    // Append Sparse Index section.
    const std::uint64_t index_offset = image.size();
    std::string index_buf;
    put32(index_buf, static_cast<std::uint32_t>(table->blocks_.size()));
    for (const auto& bm : table->blocks_) {
        put32(index_buf, static_cast<std::uint32_t>(bm.first_key.size()));
        index_buf.append(bm.first_key);
        put64(index_buf, bm.offset);
        put32(index_buf, bm.size);
    }
    const std::uint32_t index_size = static_cast<std::uint32_t>(index_buf.size());
    image.append(index_buf);

    // Append Fixed 52-byte Footer:
    // [bloom_offset:8][bloom_size:4][index_offset:8][index_size:4][entry_count:8][file_id:8][magic:8][footer_crc:4]
    std::string footer;
    footer.reserve(52);
    put64(footer, bloom_offset);
    put32(footer, bloom_size);
    put64(footer, index_offset);
    put32(footer, index_size);
    put64(footer, table->entry_count_);
    put64(footer, table->file_id_);
    footer.append(kMagic);
    put32(footer, crc32_bytes(footer));
    image.append(footer);

    table->file_bytes_ = image.size();
    table->chunk_id_ = table->store_->write_chunk(file_id, image);
    return table;
}

SstTable::~SstTable() {
    bool should_delete = false;
    {
        std::lock_guard lock(retire_mu_);
        should_delete = retired_;
    }
    if (should_delete && store_ && !chunk_id_.empty()) {
        store_->delete_chunk(chunk_id_);
    }
}

void SstTable::mark_retired() const noexcept {
    std::lock_guard lock(retire_mu_);
    retired_ = true;
}

bool SstTable::bloom_may_contain(std::string_view key) const noexcept {
    if (bloom_.empty() || bloom_bits_ == 0) return true;
    const auto [h1, h2] = bloom_hashes(key);
    for (std::uint32_t p = 0; p < bloom_probes_; ++p) {
        const std::uint32_t bit = static_cast<std::uint32_t>((h1 + p * h2) % bloom_bits_);
        if ((bloom_[bit >> 3] & static_cast<std::uint8_t>(1U << (bit & 7U))) == 0) {
            return false;
        }
    }
    return true;
}

std::size_t SstTable::find_block_for_key(std::string_view key) const noexcept {
    // Find last block whose first_key <= key.
    auto it = std::upper_bound(blocks_.begin(), blocks_.end(), key,
        [](std::string_view k, const BlockMeta& bm) { return k < bm.first_key; });
    if (it == blocks_.begin()) return blocks_.size();
    return static_cast<std::size_t>((it - blocks_.begin()) - 1);
}

DecodedBlockPtr SstTable::read_block(std::size_t block_idx) const {
    const auto& bm = blocks_.at(block_idx);
    if (cache_) {
        if (auto cached = cache_->get(file_id_, bm.offset)) {
            return cached;
        }
    }
    std::string raw = store_->read_range(chunk_id_, bm.offset, bm.size);
    auto decoded = std::make_shared<DecodedBlock>(decode_data_block(std::move(raw)));
    if (cache_) {
        cache_->put(file_id_, bm.offset, decoded, bm.size);
    }
    return decoded;
}

SstLookupResult SstTable::get(std::string_view key) const {
    if (key < min_key_ || key > max_key_) return {};
    if (!bloom_may_contain(key)) return {};
    const std::size_t idx = find_block_for_key(key);
    if (idx >= blocks_.size()) return {};
    const auto blk = read_block(idx);
    std::size_t lo = 0, hi = blk->size();
    while (lo < hi) {
        const std::size_t mid = lo + (hi - lo) / 2;
        if (blk->key_at(mid) < key) lo = mid + 1;
        else hi = mid;
    }
    if (lo >= blk->size() || blk->key_at(lo) != key) return {};
    if (blk->deleted_at(lo)) return {SstLookupStatus::Deleted, {}};
    return {SstLookupStatus::Found, std::string(blk->value_at(lo))};
}

// ---------------------------------------------------------------------------
// TieredSstEngine::Iterator
// ---------------------------------------------------------------------------

void TieredSstEngine::Iterator::TableCursor::seek_forward(
    std::string_view lower, bool exclusive_after, std::string_view after_key) {
    reverse = false;
    valid = false;
    if (!table || table->block_count() == 0) return;
    const bool use_after = exclusive_after && after_key >= lower;
    const std::string_view target = use_after ? after_key : lower;
    if (target > table->max_key() || (use_after && target == table->max_key())) return;

    std::size_t bidx = 0;
    if (target > table->min_key()) {
        std::size_t lo = 0, hi = table->block_count();
        while (lo < hi) {
            const std::size_t mid = lo + (hi - lo) / 2;
            if (table->block_meta(mid).first_key <= target) lo = mid + 1;
            else hi = mid;
        }
        bidx = (lo == 0) ? 0 : (lo - 1);
    }

    while (bidx < table->block_count()) {
        block_idx = bidx;
        block = table->read_block(block_idx);
        std::size_t lo = 0, hi = block->size();
        if (use_after) {
            while (lo < hi) {
                const std::size_t mid = lo + (hi - lo) / 2;
                if (block->key_at(mid) <= after_key) lo = mid + 1;
                else hi = mid;
            }
        } else {
            while (lo < hi) {
                const std::size_t mid = lo + (hi - lo) / 2;
                if (block->key_at(mid) < lower) lo = mid + 1;
                else hi = mid;
            }
        }
        if (lo < block->size()) {
            rec_idx = lo;
            valid = true;
            return;
        }
        ++bidx;
    }
}

void TieredSstEngine::Iterator::TableCursor::seek_reverse(
    std::optional<std::string_view> upper_bound, bool has_after, std::string_view after_key) {
    reverse = true;
    valid = false;
    if (!table || table->block_count() == 0) return;

    std::optional<std::string_view> excl_upper = upper_bound;
    if (has_after && (!excl_upper || after_key < *excl_upper)) {
        excl_upper = after_key;
    }

    std::size_t bidx = table->block_count() - 1;
    if (excl_upper) {
        if (*excl_upper <= table->min_key()) return;
        // Last block whose first_key < *excl_upper.
        std::size_t lo = 0, hi = table->block_count();
        while (lo < hi) {
            const std::size_t mid = lo + (hi - lo) / 2;
            if (table->block_meta(mid).first_key < *excl_upper) lo = mid + 1;
            else hi = mid;
        }
        if (lo == 0) return;
        bidx = lo - 1;
    }

    for (;;) {
        block_idx = bidx;
        block = table->read_block(block_idx);
        std::size_t pos = block->size();
        if (excl_upper) {
            std::size_t lo = 0, hi = block->size();
            while (lo < hi) {
                const std::size_t mid = lo + (hi - lo) / 2;
                if (block->key_at(mid) < *excl_upper) lo = mid + 1;
                else hi = mid;
            }
            pos = lo;
        }
        if (pos > 0) {
            rec_idx = pos - 1;
            valid = true;
            return;
        }
        if (bidx == 0) return;
        --bidx;
    }
}

void TieredSstEngine::Iterator::TableCursor::step() {
    if (!valid) return;
    if (!reverse) {
        ++rec_idx;
        if (rec_idx < block->size()) return;
        ++block_idx;
        if (block_idx >= table->block_count()) {
            valid = false;
            block.reset();
            return;
        }
        block = table->read_block(block_idx);
        rec_idx = 0;
        valid = block && !block->empty();
    } else {
        if (rec_idx > 0) {
            --rec_idx;
            return;
        }
        if (block_idx == 0) {
            valid = false;
            block.reset();
            return;
        }
        --block_idx;
        block = table->read_block(block_idx);
        if (!block || block->empty()) {
            valid = false;
            return;
        }
        rec_idx = block->size() - 1;
    }
}

TieredSstEngine::Iterator::Iterator(
    std::shared_ptr<const SstSnapshot> snapshot,
    std::string_view prefix,
    std::optional<std::string_view> start_after,
    std::optional<std::string_view> start,
    std::optional<std::string_view> end,
    bool reverse)
    : snapshot_(std::move(snapshot)),
      prefix_(prefix),
      lower_(start && *start > prefix ? std::string(*start) : std::string(prefix)),
      upper_(end ? std::optional<std::string>(*end) : std::nullopt),
      reverse_(reverse) {
    // Compute exclusive prefix upper bound, handling trailing 0xff bytes.
    std::string prefix_end(prefix);
    while (!prefix_end.empty() && static_cast<unsigned char>(prefix_end.back()) == 255U) {
        prefix_end.pop_back();
    }
    if (!prefix_end.empty()) {
        prefix_end.back() = static_cast<char>(static_cast<unsigned char>(prefix_end.back()) + 1U);
        if (!upper_ || prefix_end < *upper_) {
            upper_ = std::move(prefix_end);
        }
    }
    if (!snapshot_) return;

    // Effective bounds incorporating start_after for early SST pruning.
    const bool fwd_use_after = !reverse_ && start_after.has_value() && *start_after >= lower_;
    const std::string_view eff_lower = fwd_use_after ? *start_after : std::string_view(lower_);
    std::optional<std::string_view> eff_upper = upper_ ? std::optional<std::string_view>(*upper_) : std::nullopt;
    if (reverse_ && start_after.has_value() && (!eff_upper || *start_after < *eff_upper)) {
        eff_upper = *start_after;
    }

    auto add_table = [&](const std::shared_ptr<const SstTable>& t) {
        if (!t || t->block_count() == 0) return;
        if (t->max_key() < eff_lower || (fwd_use_after && t->max_key() == eff_lower)) return;
        if (eff_upper && t->min_key() >= *eff_upper) return;
        TableCursor tc;
        tc.table = t;
        if (reverse_) {
            tc.seek_reverse(
                upper_ ? std::optional<std::string_view>(*upper_) : std::nullopt,
                start_after.has_value(),
                start_after.value_or(std::string_view{}));
        } else {
            tc.seek_forward(
                lower_,
                start_after.has_value(),
                start_after.value_or(std::string_view{}));
        }
        if (tc.valid && key_in_bounds(tc.current_key())) {
            cursors_.push_back(std::move(tc));
        }
    };

    // Precedence order: newest L0 -> oldest L0 -> L1.
    for (const auto& t : snapshot_->l0) add_table(t);
    for (const auto& t : snapshot_->l1) add_table(t);

    refill();
}

bool TieredSstEngine::Iterator::key_in_bounds(std::string_view key) const noexcept {
    if (key < lower_) return false;
    if (upper_ && key >= *upper_) return false;
    return key.starts_with(prefix_);
}

void TieredSstEngine::Iterator::refill() {
    current_block_.reset();
    current_rec_idx_ = 0;
    while (true) {
        std::size_t best = cursors_.size();
        std::string_view best_key;
        for (std::size_t i = 0; i < cursors_.size(); ++i) {
            if (!cursors_[i].valid) continue;
            const std::string_view cur_k = cursors_[i].current_key();
            if (!key_in_bounds(cur_k)) {
                cursors_[i].valid = false;
                continue;
            }
            if (best == cursors_.size() || (reverse_ ? (cur_k > best_key) : (cur_k < best_key))) {
                best = i;
                best_key = cur_k;
            }
        }
        if (best == cursors_.size()) return;

        // Retain zero-copy reference to the winning block + entry index before stepping cursors.
        DecodedBlockPtr win_block = cursors_[best].block;
        const std::size_t win_idx = cursors_[best].rec_idx;
        const bool chosen_deleted = win_block->deleted_at(win_idx);
        const std::string_view chosen_key = win_block->key_at(win_idx);

        // Advance every cursor positioned on chosen_key.
        for (auto& tc : cursors_) {
            if (tc.valid && tc.current_key() == chosen_key) {
                tc.step();
                if (tc.valid && !key_in_bounds(tc.current_key())) {
                    tc.valid = false;
                }
            }
        }

        if (!chosen_deleted) {
            current_block_ = std::move(win_block);
            current_rec_idx_ = win_idx;
            return;
        }
    }
}

void TieredSstEngine::Iterator::advance() {
    refill();
}

// ---------------------------------------------------------------------------
// TieredSstEngine
// ---------------------------------------------------------------------------

TieredSstEngine::TieredSstEngine(Options opts)
    : opts_(std::move(opts)),
      store_(opts_.custom_store ? opts_.custom_store : std::make_shared<DirectorySstChunkStore>(opts_.sst_dir)),
      cache_(std::make_shared<LruBlockCache>(opts_.block_cache_bytes)) {}

TieredSstEngine::~TieredSstEngine() {
    clear();
}

void TieredSstEngine::flush(const std::vector<SstRecord>& sorted_records) {
    if (sorted_records.empty()) return;
    auto sst = SstTable::create(next_file_id_++, 0, sorted_records, store_, cache_);
    l0_.insert(l0_.begin(), std::move(sst)); // newest first
    ++flushes_total_;
    if (opts_.l0_compaction_trigger > 0 && l0_.size() >= opts_.l0_compaction_trigger) {
        compact_l0_to_l1();
    }
}

void TieredSstEngine::compact_l0_to_l1() {
    if (l0_.empty()) return;

    // Range-aware partial L0 -> L1 compaction: only merge L1 tables whose key
    // range overlaps [l0_min, l0_max]. Non-overlapping left/right L1 tables are
    // preserved untouched with zero IO!
    std::string l0_min = l0_.front()->min_key();
    std::string l0_max = l0_.front()->max_key();
    for (const auto& t : l0_) {
        if (t->min_key() < l0_min) l0_min = t->min_key();
        if (t->max_key() > l0_max) l0_max = t->max_key();
    }

    std::vector<std::shared_ptr<SstTable>> l1_left, l1_overlap, l1_right;
    for (const auto& t : l1_) {
        if (t->max_key() < l0_min) l1_left.push_back(t);
        else if (t->min_key() > l0_max) l1_right.push_back(t);
        else l1_overlap.push_back(t);
    }

    auto sub_snap = std::make_shared<SstSnapshot>();
    sub_snap->l0.reserve(l0_.size());
    for (const auto& t : l0_) sub_snap->l0.push_back(t);
    sub_snap->l1.reserve(l1_overlap.size());
    for (const auto& t : l1_overlap) sub_snap->l1.push_back(t);

    Iterator it(sub_snap);
    std::vector<std::shared_ptr<SstTable>> new_mid;
    std::vector<SstRecord> batch;
    std::uint64_t batch_bytes = 0;
    const std::uint64_t target_bytes = std::max<std::uint64_t>(64 * 1024, opts_.l1_target_file_bytes);

    auto emit_batch = [&] {
        if (batch.empty()) return;
        new_mid.push_back(SstTable::create(next_file_id_++, 1, batch, store_, cache_));
        batch.clear();
        batch_bytes = 0;
    };

    while (!it.empty()) {
        const auto [k, v] = it.front();
        batch_bytes += 9 + k.size() + v.size();
        batch.push_back({std::string(k), std::string(v), false});
        it.advance();
        if (batch_bytes >= target_bytes) emit_batch();
    }
    emit_batch();

    // Retire only L0 and overlapping L1 tables.
    for (const auto& t : l0_) t->mark_retired();
    for (const auto& t : l1_overlap) t->mark_retired();
    l0_.clear();

    std::vector<std::shared_ptr<SstTable>> merged_l1;
    merged_l1.reserve(l1_left.size() + new_mid.size() + l1_right.size());
    for (auto& t : l1_left) merged_l1.push_back(std::move(t));
    for (auto& t : new_mid) merged_l1.push_back(std::move(t));
    for (auto& t : l1_right) merged_l1.push_back(std::move(t));
    l1_ = std::move(merged_l1);
    ++compactions_total_;
}

SstLookupResult TieredSstEngine::get(std::string_view key) const {
    // L0 is searched newest -> oldest.
    for (const auto& t : l0_) {
        auto res = t->get(key);
        if (res.status != SstLookupStatus::NotFound) return res;
    }
    // L1 is strictly non-overlapping and sorted by min_key.
    if (!l1_.empty()) {
        auto it = std::upper_bound(l1_.begin(), l1_.end(), key,
            [](std::string_view k, const std::shared_ptr<SstTable>& t) { return k < t->min_key(); });
        if (it != l1_.begin()) {
            --it;
            if (key <= (*it)->max_key()) {
                return (*it)->get(key);
            }
        }
    }
    return {};
}

std::shared_ptr<SstTable> TieredSstEngine::build_staged_l1(const std::vector<SstRecord>& sorted_records) {
    return SstTable::create(next_file_id_++, 1, sorted_records, store_, cache_);
}

void TieredSstEngine::replace_all_with_l1(std::vector<std::shared_ptr<SstTable>> new_l1) {
    for (const auto& t : l0_) t->mark_retired();
    for (const auto& t : l1_) t->mark_retired();
    l0_.clear();
    l1_ = std::move(new_l1);
}

void TieredSstEngine::clear() {
    for (const auto& t : l0_) t->mark_retired();
    for (const auto& t : l1_) t->mark_retired();
    l0_.clear();
    l1_.clear();
    if (cache_) cache_->clear();
}

std::shared_ptr<const SstSnapshot> TieredSstEngine::capture_snapshot() const {
    auto snap = std::make_shared<SstSnapshot>();
    snap->l0.reserve(l0_.size());
    for (const auto& t : l0_) snap->l0.push_back(t);
    snap->l1.reserve(l1_.size());
    for (const auto& t : l1_) snap->l1.push_back(t);
    return snap;
}

TieredStats TieredSstEngine::stats() const {
    TieredStats s;
    s.l0_count = l0_.size();
    s.l1_count = l1_.size();
    s.sst_count = s.l0_count + s.l1_count;
    for (const auto& t : l0_) s.sst_bytes += t->file_bytes();
    for (const auto& t : l1_) s.sst_bytes += t->file_bytes();
    s.flushes_total = flushes_total_;
    s.compactions_total = compactions_total_;
    if (cache_) {
        s.block_cache_hits = cache_->hits();
        s.block_cache_misses = cache_->misses();
        s.block_cache_bytes = cache_->bytes_used();
    }
    return s;
}

} // namespace chunkstore::fha
