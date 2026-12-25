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

constexpr auto kCrcTable = [] {
    std::array<std::uint32_t, 256> table{};
    for (unsigned i = 0; i < table.size(); ++i) {
        auto v = i;
        for (unsigned b = 0; b < 8; ++b) {
            v = (v >> 1) ^ (0xedb88320U & (0U - (v & 1U)));
        }
        table[i] = v;
    }
    return table;
}();

std::uint32_t crc32_bytes(std::string_view data) noexcept {
    std::uint32_t v = ~0U;
    for (unsigned char byte : data) {
        v = kCrcTable[(v ^ byte) & 255U] ^ (v >> 8);
    }
    return ~v;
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

std::vector<SstRecord> decode_data_block(std::string_view raw) {
    if (raw.size() < 8) throw Corrupt("FSST1: data block too small");
    const auto payload = raw.substr(0, raw.size() - 4);
    auto trailer = raw.substr(raw.size() - 4);
    const auto expected_crc = take32(trailer);
    if (crc32_bytes(payload) != expected_crc) {
        throw Corrupt("FSST1: data block CRC32 mismatch");
    }
    std::string_view in = payload;
    const auto count = take32(in);
    std::vector<SstRecord> out;
    out.reserve(count);
    for (std::uint32_t i = 0; i < count; ++i) {
        if (in.empty()) throw Corrupt("FSST1: truncated record flags");
        const bool deleted = static_cast<unsigned char>(in.front()) != 0;
        in.remove_prefix(1);
        const auto klen = take32(in);
        const auto vlen = take32(in);
        const auto key = take_slice(in, klen);
        const auto val = take_slice(in, vlen);
        out.push_back({std::string(key), std::string(val), deleted});
    }
    if (!in.empty()) throw Corrupt("FSST1: trailing bytes in data block");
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
    const std::string raw = store_->read_range(chunk_id_, bm.offset, bm.size);
    auto decoded = std::make_shared<DecodedBlock>(decode_data_block(raw));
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
    const auto recs = read_block(idx);
    const auto it = std::lower_bound(recs->begin(), recs->end(), key,
        [](const SstRecord& r, std::string_view k) { return r.key < k; });
    if (it == recs->end() || it->key != key) return {};
    if (it->deleted) return {SstLookupStatus::Deleted, {}};
    return {SstLookupStatus::Found, it->value};
}

// ---------------------------------------------------------------------------
// TieredSstEngine::Iterator
// ---------------------------------------------------------------------------

void TieredSstEngine::Iterator::TableCursor::seek_forward(
    std::string_view lower, bool exclusive_after, std::string_view after_key) {
    reverse = false;
    valid = false;
    if (!table || table->block_count() == 0) return;
    const std::string_view target = (exclusive_after && after_key >= lower) ? after_key : lower;
    if (target > table->max_key() || (exclusive_after && target == table->max_key())) return;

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
        auto it = (exclusive_after && after_key >= lower)
            ? std::upper_bound(block->begin(), block->end(), after_key,
                [](std::string_view k, const SstRecord& r) { return k < r.key; })
            : std::lower_bound(block->begin(), block->end(), lower,
                [](const SstRecord& r, std::string_view k) { return r.key < k; });
        if (it != block->end()) {
            rec_idx = static_cast<std::size_t>(it - block->begin());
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
        auto it = excl_upper
            ? std::lower_bound(block->begin(), block->end(), *excl_upper,
                [](const SstRecord& r, std::string_view k) { return r.key < k; })
            : block->end();
        if (it != block->begin()) {
            --it;
            rec_idx = static_cast<std::size_t>(it - block->begin());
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

    auto add_table = [&](const std::shared_ptr<const SstTable>& t) {
        if (!t || t->block_count() == 0) return;
        if (t->max_key() < lower_) return;
        if (upper_ && t->min_key() >= *upper_) return;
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
        if (tc.valid && key_in_bounds(tc.current().key)) {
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
    current_.reset();
    while (true) {
        std::size_t best = cursors_.size();
        for (std::size_t i = 0; i < cursors_.size(); ++i) {
            if (!cursors_[i].valid) continue;
            if (!key_in_bounds(cursors_[i].current().key)) {
                cursors_[i].valid = false;
                continue;
            }
            if (best == cursors_.size()) {
                best = i;
            } else {
                const auto& cur_k = cursors_[i].current().key;
                const auto& best_k = cursors_[best].current().key;
                // Strictly better key wins; ties keep the lower index (higher precedence).
                if (reverse_ ? (cur_k > best_k) : (cur_k < best_k)) {
                    best = i;
                }
            }
        }
        if (best == cursors_.size()) return;

        const std::string chosen_key = cursors_[best].current().key;
        const bool chosen_deleted = cursors_[best].current().deleted;
        std::string chosen_value = chosen_deleted ? std::string{} : cursors_[best].current().value;

        // Advance every cursor positioned on chosen_key.
        for (auto& tc : cursors_) {
            if (tc.valid && tc.current().key == chosen_key) {
                tc.step();
                if (tc.valid && !key_in_bounds(tc.current().key)) {
                    tc.valid = false;
                }
            }
        }

        if (!chosen_deleted) {
            current_.emplace(std::move(chosen_key), std::move(chosen_value));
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
    auto snap = capture_snapshot();
    Iterator it(snap);

    std::vector<std::shared_ptr<SstTable>> new_l1;
    std::vector<SstRecord> batch;
    std::uint64_t batch_bytes = 0;
    const std::uint64_t target_bytes = std::max<std::uint64_t>(64 * 1024, opts_.l1_target_file_bytes);

    auto emit_batch = [&] {
        if (batch.empty()) return;
        new_l1.push_back(SstTable::create(next_file_id_++, 1, batch, store_, cache_));
        batch.clear();
        batch_bytes = 0;
    };

    while (!it.empty()) {
        const auto& [k, v] = it.front();
        batch_bytes += 9 + k.size() + v.size();
        batch.push_back({k, v, false});
        it.advance();
        if (batch_bytes >= target_bytes) emit_batch();
    }
    emit_batch();

    // Retire old SSTs (their chunks will be unlinked once all snapshot readers release them).
    for (const auto& t : l0_) t->mark_retired();
    for (const auto& t : l1_) t->mark_retired();
    l0_.clear();
    l1_ = std::move(new_l1);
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
