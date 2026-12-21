#include <set>
#include "fserver/pg_inventory.hpp"
#include "common/chunk_id.hpp"
#include "fserver/chunk_store.hpp"

#include <algorithm>
#include <atomic>
#include <array>
#include <charconv>
#include <chrono>
#include <cstring>
#include <fcntl.h>
#include <fstream>
#include <map>
#include <mutex>
#include <sstream>
#include <system_error>
#include <unistd.h>

namespace chunkstore {
namespace fs = std::filesystem;
namespace {
std::atomic<std::uint64_t> inventory_instances{0};
constexpr std::size_t tombstone_header_size = 8;
constexpr std::size_t tombstone_frame_size = 52;
constexpr std::string_view tombstone_log_magic = "FTMB0001";
constexpr std::string_view tombstone_frame_magic = "FTB1";
constexpr std::uint8_t tombstone_op_add = 1;
constexpr std::uint8_t tombstone_op_purge = 2;

std::uint64_t now_unix_ms() noexcept {
    return static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count());
}

std::uint32_t crc32c_bytes(const void* data, std::size_t size) noexcept {
    const auto* p = static_cast<const unsigned char*>(data);
    std::uint32_t crc = 0xFFFFFFFFu;
    for (std::size_t i = 0; i < size; ++i) {
        crc ^= p[i];
        for (int b = 0; b < 8; ++b) {
            crc = (crc >> 1) ^ (0x82F63B78u & (0u - (crc & 1u)));
        }
    }
    return ~crc;
}

void put_le32(unsigned char* out, std::uint32_t v) noexcept {
    for (int i = 0; i < 4; ++i) out[i] = static_cast<unsigned char>((v >> (i * 8)) & 0xFFu);
}
void put_le64(unsigned char* out, std::uint64_t v) noexcept {
    for (int i = 0; i < 8; ++i) out[i] = static_cast<unsigned char>((v >> (i * 8)) & 0xFFu);
}
std::uint32_t get_le32(const unsigned char* in) noexcept {
    std::uint32_t v = 0;
    for (int i = 0; i < 4; ++i) v |= static_cast<std::uint32_t>(in[i]) << (i * 8);
    return v;
}
std::uint64_t get_le64(const unsigned char* in) noexcept {
    std::uint64_t v = 0;
    for (int i = 0; i < 8; ++i) v |= static_cast<std::uint64_t>(in[i]) << (i * 8);
    return v;
}

void write_all_fd(int fd, const void* data, std::size_t size, const char* op) {
    const auto* p = static_cast<const char*>(data);
    while (size > 0) {
        const auto n = ::write(fd, p, size);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) throw std::system_error(n < 0 ? errno : EIO, std::generic_category(), op);
        p += n;
        size -= static_cast<std::size_t>(n);
    }
}

std::array<unsigned char, tombstone_frame_size> encode_tombstone_frame(
    std::uint8_t op, std::uint64_t ts_ms, std::string_view id) noexcept {
    std::array<unsigned char, tombstone_frame_size> buf{};
    std::memcpy(buf.data(), tombstone_frame_magic.data(), 4);
    buf[4] = op;
    put_le64(buf.data() + 8, ts_ms);
    std::memcpy(buf.data() + 16, id.data(), 32);
    put_le32(buf.data() + 48, crc32c_bytes(buf.data(), 48));
    return buf;
}

// 64 KiB lock-free Bloom filter (524,288 bits, 4 probes) for O(1) negative
// tombstone lookups on the hot PGInventory::guard() path.
struct TombstoneBloom {
    static constexpr std::size_t words = 8192;
    static constexpr std::size_t bits = words * 64;
    std::array<std::atomic<std::uint64_t>, words> table{};

    static std::pair<std::uint64_t, std::uint64_t> hashes(std::string_view id) noexcept {
        std::uint64_t h1 = 14695981039346656037ULL;
        std::uint64_t h2 = 0x9E3779B97F4A7C15ULL;
        for (const unsigned char c : id) {
            h1 = (h1 ^ c) * 1099511628211ULL;
            h2 = (h2 ^ (c + 0x9E3779B9u + (h2 << 6) + (h2 >> 2)));
        }
        h2 |= 1ULL;
        return {h1, h2};
    }

    void add(std::string_view id) noexcept {
        const auto [h1, h2] = hashes(id);
        for (std::uint64_t k = 0; k < 4; ++k) {
            const auto bit = (h1 + k * h2) & (bits - 1);
            table[bit >> 6].fetch_or(1ULL << (bit & 63), std::memory_order_release);
        }
    }

    bool might_contain(std::string_view id) const noexcept {
        const auto [h1, h2] = hashes(id);
        for (std::uint64_t k = 0; k < 4; ++k) {
            const auto bit = (h1 + k * h2) & (bits - 1);
            if ((table[bit >> 6].load(std::memory_order_acquire) & (1ULL << (bit & 63))) == 0) {
                return false;
            }
        }
        return true;
    }
};

void sync_dir(const fs::path& path) {
    const int fd = ::open(path.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
    if (fd < 0) throw std::system_error(errno, std::generic_category(), "open PG directory");
    const int result = ::fsync(fd), error = errno; ::close(fd);
    if (result < 0) throw std::system_error(error, std::generic_category(), "sync PG directory");
}
std::uint64_t checksum(std::string_view text) {
    std::uint64_t h = 14695981039346656037ULL;
    for (const unsigned char c : text) h = (h ^ c) * 1099511628211ULL;
    return h;
}
void valid_pg(std::uint32_t pg) {
    if (pg >= global_pg_count) throw std::invalid_argument("PG ID exceeds global pool");
}
}
struct PGInventory::Group {
    mutable std::shared_mutex gate;
    // Membership changes share this gate; only inventory snapshots exclude
    // them. Per-Chunk bucket locks serialize actual map mutations.
    mutable std::shared_mutex members;
    mutable std::atomic<unsigned> snapshots{0};
    std::atomic<std::uint64_t> count{0}, open{0}, generation{0};
    std::uint64_t token = 0, epoch = 0;
    PGMode mode = PGMode::Active;
    std::map<std::string, std::uint64_t, std::less<>> deleted; // chunk_id -> recorded_unix_ms, protected by PG gate.
    struct Change {
        std::shared_lock<std::shared_mutex> lock;
        explicit Change(const Group& g) : lock(g.members, std::defer_lock) {
            for (;;) {
                const auto waiting = g.snapshots.load(std::memory_order_acquire);
                if (waiting) { g.snapshots.wait(waiting, std::memory_order_acquire); continue; }
                lock.lock();
                if (!g.snapshots.load(std::memory_order_acquire)) break;
                lock.unlock();
            }
        }
    };
    struct Snapshot {
        struct Intent {
            const Group& group;
            explicit Intent(const Group& g) : group(g) { group.snapshots.fetch_add(1, std::memory_order_acq_rel); }
            ~Intent() {
                if (group.snapshots.fetch_sub(1, std::memory_order_acq_rel) == 1) group.snapshots.notify_all();
            }
        } intent;
        std::unique_lock<std::shared_mutex> lock;
        explicit Snapshot(const Group& g) : intent(g), lock(g.members) {}
    };
};
struct PGInventory::Impl {
    const std::uint64_t instance = ++inventory_instances;
    struct alignas(64) DirectoryBucket {
        mutable std::shared_mutex mutex;
        std::map<std::uint32_t, std::shared_ptr<Group>> groups;
    };
    struct alignas(64) ChunkBucket {
        mutable std::shared_mutex mutex;
        // Allocate only occupied PG/bucket pairs, not 64 maps/locks per PG.
        std::map<std::uint32_t, std::map<std::string, State, std::less<>>> groups;
    };
    std::array<DirectoryBucket, bucket_count> directory;
    std::array<ChunkBucket, bucket_count> index;
    std::atomic<bool> failed{false};
    std::atomic<std::uint64_t> chunks{0};
    std::mutex tombstone_log_mutex;
    int tombstone_fd = -1;
    std::uint64_t tombstone_log_bytes = 0;
    std::uint64_t tombstone_log_records = 0;
    std::atomic<std::uint64_t> tombstone_active{0};
    // Published atomically via RCU-style swap during compaction; never cleared in place.
    std::atomic<std::shared_ptr<TombstoneBloom>> tombstone_bloom{std::make_shared<TombstoneBloom>()};
    ~Impl() {
        if (tombstone_fd >= 0) ::close(tombstone_fd);
    }
};
std::size_t PGInventory::chunk_bucket(std::string_view id) noexcept {
    return std::hash<std::string_view>{}(id) % bucket_count;
}
std::shared_ptr<PGInventory::Group> PGInventory::group(std::uint32_t pg) const {
    valid_pg(pg);
    if (impl_->failed.load()) throw WriteUnavailable("PG inventory failed; restart required");
    // Hot chunk I/O avoids the directory lock; groups live until store shutdown.
    struct Cached { std::uint64_t owner = 0; std::uint32_t pg = 0; std::weak_ptr<Group> group; };
    thread_local std::array<Cached, 64> cache;
    auto& cached = cache[pg % cache.size()];
    if (cached.owner == impl_->instance && cached.pg == pg) if (auto value = cached.group.lock()) return value;
    auto remember = [&](const std::shared_ptr<Group>& value) {
        cached = {impl_->instance, pg, value}; return value;
    };
    auto& bucket = impl_->directory[hash_chunk_index(pg) % bucket_count];
    { std::shared_lock lock(bucket.mutex); const auto it = bucket.groups.find(pg); if (it != bucket.groups.end()) return remember(it->second); }
    std::unique_lock lock(bucket.mutex);
    auto [it, inserted] = bucket.groups.try_emplace(pg);
    if (inserted) {
        try { it->second = std::make_shared<Group>(); }
        catch (...) { bucket.groups.erase(it); throw; }
    }
    return remember(it->second);
}
PGInventory::PGInventory(const fs::path& root) : impl_(std::make_shared<Impl>()), root_(root) {
    const auto control = root_ / ".pg_control";
    fs::create_directory(control);
    if (!fs::is_directory(fs::symlink_status(control))) throw std::runtime_error("invalid PG control directory");
    sync_dir(root_);
    for (const auto& entry : fs::directory_iterator(control)) {
        const auto name = entry.path().filename().string();
        if (name.ends_with(".tmp")) continue;
        std::uint32_t pg = 0;
        const auto parsed = std::from_chars(name.data(), name.data() + name.size(), pg);
        if (parsed.ec != std::errc{} || parsed.ptr != name.data() + name.size() || name != std::to_string(pg) || !fs::is_regular_file(entry.symlink_status())) {
            throw std::runtime_error("invalid PG fence file");
        }
        std::ifstream input(entry.path());
        std::string line, hash, extra;
        std::getline(input, line); std::getline(input, hash);
        if (!input || std::getline(input, extra) || hash != std::to_string(checksum(line))) throw std::runtime_error("PG fence checksum mismatch");
        std::istringstream fields(line); std::string magic; unsigned mode; std::uint64_t token, epoch;
        if (!(fields >> magic >> token >> epoch >> mode) || magic != "FPG1" || !token || mode > 3 || (fields >> extra)) {
            throw std::runtime_error("invalid PG fence metadata");
        }
        auto g = group(pg); g->token = token; g->epoch = epoch; g->mode = static_cast<PGMode>(mode);
        if ((g->mode == PGMode::Active || g->mode == PGMode::Retired) ? epoch != token : epoch >= token) {
            throw std::runtime_error("invalid PG fence epoch");
        }
    }
    // Open or initialize the compact CRC32C append-only tombstone ledger.
    const auto log_path = root_ / ".chunk_deletions.log";
    const auto tmp_log_path = root_ / ".chunk_deletions.log.tmp";
    if (fs::exists(fs::symlink_status(tmp_log_path))) {
        std::error_code ec;
        fs::remove(tmp_log_path, ec);
    }
    const bool log_existed = fs::exists(fs::symlink_status(log_path));
    if (log_existed && !fs::is_regular_file(fs::symlink_status(log_path))) {
        throw std::runtime_error("invalid tombstone log path");
    }
    impl_->tombstone_fd = ::open(log_path.c_str(), O_RDWR | O_CREAT | O_CLOEXEC | O_NOFOLLOW, 0600);
    if (impl_->tombstone_fd < 0) {
        throw std::system_error(errno, std::generic_category(), "open tombstone log");
    }
    struct stat log_st{};
    if (::fstat(impl_->tombstone_fd, &log_st) < 0) {
        throw std::system_error(errno, std::generic_category(), "stat tombstone log");
    }
    auto log_size = static_cast<std::uint64_t>(log_st.st_size);
    if (log_size == 0) {
        write_all_fd(impl_->tombstone_fd, tombstone_log_magic.data(), tombstone_header_size, "write tombstone log header");
        if (::fsync(impl_->tombstone_fd) < 0) throw std::system_error(errno, std::generic_category(), "sync tombstone log header");
        sync_dir(root_);
        log_size = tombstone_header_size;
    } else {
        if (log_size < tombstone_header_size) throw std::runtime_error("truncated tombstone log header");
        std::array<char, tombstone_header_size> hdr{};
        std::size_t got = 0;
        while (got < tombstone_header_size) {
            const auto n = ::pread(impl_->tombstone_fd, hdr.data() + got, tombstone_header_size - got, static_cast<off_t>(got));
            if (n < 0 && errno == EINTR) continue;
            if (n <= 0) throw std::system_error(n < 0 ? errno : EIO, std::generic_category(), "read tombstone log header");
            got += static_cast<std::size_t>(n);
        }
        if (std::string_view(hdr.data(), tombstone_header_size) != tombstone_log_magic) {
            throw std::runtime_error("invalid tombstone log magic");
        }
        std::uint64_t pos = tombstone_header_size;
        std::array<unsigned char, tombstone_frame_size> frame{};
        while (pos + tombstone_frame_size <= log_size) {
            std::size_t read_n = 0;
            while (read_n < tombstone_frame_size) {
                const auto n = ::pread(impl_->tombstone_fd, frame.data() + read_n, tombstone_frame_size - read_n, static_cast<off_t>(pos + read_n));
                if (n < 0 && errno == EINTR) continue;
                if (n <= 0) throw std::system_error(n < 0 ? errno : EIO, std::generic_category(), "read tombstone frame");
                read_n += static_cast<std::size_t>(n);
            }
            if (std::string_view(reinterpret_cast<const char*>(frame.data()), 4) != tombstone_frame_magic ||
                get_le32(frame.data() + 48) != crc32c_bytes(frame.data(), 48)) {
                throw std::runtime_error("corrupt tombstone log frame");
            }
            const auto op = frame[4];
            const auto ts_ms = get_le64(frame.data() + 8);
            const std::string id(reinterpret_cast<const char*>(frame.data() + 16), 32);
            if (!valid_storage_chunk_id(id) || ChunkId::parse(id).space_id == 255) {
                throw std::runtime_error("invalid chunk ID in tombstone log");
            }
            auto g = group(ChunkId::parse(id).pg());
            if (op == tombstone_op_add) {
                if (g->deleted.emplace(id, ts_ms).second) {
                    impl_->tombstone_active.fetch_add(1, std::memory_order_relaxed);
                }
                impl_->tombstone_bloom.load(std::memory_order_acquire)->add(id);
            } else if (op == tombstone_op_purge) {
                if (g->deleted.erase(id) > 0) {
                    impl_->tombstone_active.fetch_sub(1, std::memory_order_relaxed);
                }
            } else {
                throw std::runtime_error("unknown tombstone log operation");
            }
            pos += tombstone_frame_size;
            ++impl_->tombstone_log_records;
        }
        if (pos < log_size) {
            // Truncate incomplete tail frame left by a power loss mid-write.
            if (::ftruncate(impl_->tombstone_fd, static_cast<off_t>(pos)) < 0) {
                throw std::system_error(errno, std::generic_category(), "truncate incomplete tombstone tail");
            }
            if (::fsync(impl_->tombstone_fd) < 0) {
                throw std::system_error(errno, std::generic_category(), "sync truncated tombstone log");
            }
            log_size = pos;
        }
    }
    if (::lseek(impl_->tombstone_fd, static_cast<off_t>(log_size), SEEK_SET) < 0) {
        throw std::system_error(errno, std::generic_category(), "seek tombstone log");
    }
    impl_->tombstone_log_bytes = log_size;

    // Migrate any legacy per-chunk 0-byte tombstones from .chunk_deletions/<xx>/<id>
    // into the compact log without losing anti-resurrection guarantees.
    const auto deletions = root_ / ".chunk_deletions";
    if (fs::exists(fs::symlink_status(deletions))) {
        if (!fs::is_directory(fs::symlink_status(deletions))) throw std::runtime_error("invalid deletion directory");
        std::vector<fs::path> migrated_files;
        std::vector<fs::path> legacy_buckets;
        const auto migrated_ts = now_unix_ms();
        for (const auto& bucket : fs::directory_iterator(deletions)) {
            const auto prefix = bucket.path().filename().string();
            if (prefix.size() != 2 || prefix.find_first_not_of(chunk_id_hex) != prefix.npos || !fs::is_directory(bucket.symlink_status()))
                throw std::runtime_error("invalid deletion bucket");
            legacy_buckets.push_back(bucket.path());
            for (const auto& entry : fs::directory_iterator(bucket)) {
                const auto id = entry.path().filename().string();
                if (!valid_storage_chunk_id(id) || !id.starts_with(prefix) ||
                    !fs::is_regular_file(entry.symlink_status()) || fs::file_size(entry.path()) != 0 || ChunkId::parse(id).space_id == 255)
                    throw std::runtime_error("invalid permanent Chunk tombstone");
                auto g = group(ChunkId::parse(id).pg());
                if (g->deleted.emplace(id, migrated_ts).second) {
                    const auto frame = encode_tombstone_frame(tombstone_op_add, migrated_ts, id);
                    write_all_fd(impl_->tombstone_fd, frame.data(), frame.size(), "migrate legacy tombstone");
                    impl_->tombstone_log_bytes += frame.size();
                    ++impl_->tombstone_log_records;
                    impl_->tombstone_active.fetch_add(1, std::memory_order_relaxed);
                    impl_->tombstone_bloom.load(std::memory_order_acquire)->add(id);
                }
                migrated_files.push_back(entry.path());
            }
        }
        if (!migrated_files.empty()) {
            if (::fdatasync(impl_->tombstone_fd) < 0) {
                throw std::system_error(errno, std::generic_category(), "sync migrated tombstones");
            }
            for (const auto& file : migrated_files) {
                std::error_code ec;
                fs::remove(file, ec);
            }
            for (const auto& bucket : legacy_buckets) {
                std::error_code ec;
                fs::remove(bucket, ec);
            }
            sync_dir(deletions);
        }
    }
    for (const auto& shard : fs::directory_iterator(root_)) {
        const auto name = shard.path().filename().string();
        if (name.size() != 2 || name.find_first_not_of(chunk_id_hex) != name.npos) continue;
        if (!fs::is_directory(shard.symlink_status())) throw std::runtime_error("invalid Chunk shard");
        for (const auto& entry : fs::directory_iterator(shard)) {
            const auto ext = entry.path().extension().string();
            if (ext != ".open" && ext != ".frozen") continue;
            const auto id = entry.path().stem().string();
            if (!valid_storage_chunk_id(id) || !id.starts_with(name) || !fs::is_regular_file(entry.symlink_status())) {
                throw std::runtime_error("invalid active Chunk path during PG scan");
            }
            const auto parsed = ChunkId::parse(id);
            if (parsed.space_id == 255) throw std::runtime_error("metaspace file in ordinary Chunk directory");
            const auto pg = parsed.pg();
            auto& groups = impl_->index[chunk_bucket(id)].groups;
            const auto found = groups.find(pg);
            if (found != groups.end() && found->second.contains(id)) throw std::runtime_error("conflicting active Chunk files during PG scan");
            if (deleted(id)) continue;
            update(id, ext == ".frozen" ? load_closed_state(entry.path()) : State::Open);
        }
    }
    sync_dir(control);
}
PGInventory::Guard PGInventory::guard(std::string_view id, std::uint64_t epoch, PGAccess access, std::uint64_t token) {
    Guard result;
    if (access == PGAccess::Seal && !token) throw WriteUnavailable("SealChunk requires a PG recovery token");
    const auto parsed = ChunkId::parse(id);
    if (parsed.space_id == 255) throw std::invalid_argument("metaspace requires FHA storage");
    result.group_ = group(parsed.pg());
    auto& g = *result.group_;
    result.lock_ = std::shared_lock(g.gate);
    if (access == PGAccess::Purge) return result;
    const auto bloom = impl_->tombstone_bloom.load(std::memory_order_acquire);
    if (bloom->might_contain(id) && !g.deleted.empty() && g.deleted.contains(id)) {
        throw ChunkDeleted("Chunk has a permanent deletion tombstone");
    }
    if (token) {
        const auto expected = access == PGAccess::Retire ? PGMode::Retired : access == PGAccess::Repair ? PGMode::Target : PGMode::Source;
        if ((access != PGAccess::Retire && access != PGAccess::Repair && access != PGAccess::Snapshot && access != PGAccess::Seal) || g.token != token || g.mode != expected) {
            throw WriteUnavailable("recovery token or PG role mismatch");
        }
    } else if (g.epoch != epoch || g.mode == PGMode::Target || g.mode == PGMode::Retired ||
               (g.mode == PGMode::Source && (access == PGAccess::Append || access == PGAccess::Namespace || access == PGAccess::Repair || access == PGAccess::Snapshot || access == PGAccess::ScrubSeal))) {
        throw WriteUnavailable("stale PG epoch or PG recovery fence; refresh the route");
    }
    return result;
}
bool PGInventory::deleted(std::string_view id) const {
    const auto bloom = impl_->tombstone_bloom.load(std::memory_order_acquire);
    if (!bloom->might_contain(id)) return false;
    const auto g = group(ChunkId::parse(id).pg());
    std::shared_lock lock(g->gate);
    return g->deleted.contains(id);
}
void PGInventory::tombstone(std::string_view id) {
    if (!valid_storage_chunk_id(id) || ChunkId::parse(id).space_id == 255)
        throw std::invalid_argument("permanent deletion requires a user Blob Chunk ID");
    auto g = group(ChunkId::parse(id).pg());
    // Follow the same lock hierarchy as compact_tombstones(): tombstone_log_mutex -> g->gate.
    {
        std::lock_guard log_lock(impl_->tombstone_log_mutex);
        std::unique_lock lock(g->gate);
        if (g->deleted.contains(id)) return;
        try {
            const auto ts_ms = now_unix_ms();
            const auto frame = encode_tombstone_frame(tombstone_op_add, ts_ms, id);
            write_all_fd(impl_->tombstone_fd, frame.data(), frame.size(), "append Chunk tombstone");
            if (::fdatasync(impl_->tombstone_fd) < 0) {
                throw std::system_error(errno, std::generic_category(), "sync Chunk tombstone");
            }
            impl_->tombstone_log_bytes += frame.size();
            ++impl_->tombstone_log_records;
            g->deleted.emplace(std::string(id), ts_ms);
            impl_->tombstone_bloom.load(std::memory_order_acquire)->add(id);
            impl_->tombstone_active.fetch_add(1, std::memory_order_relaxed);
        } catch (...) {
            impl_->failed.store(true);
            throw;
        }
    }
    // Startup and subsequent inventories exclude deleted data immediately,
    // including a crash between tombstone persistence and the trash rename.
    remove(id);
}
std::size_t PGInventory::compact_tombstones(std::uint64_t cutoff_unix_ms) {
    if (impl_->failed.load()) throw WriteUnavailable("PG inventory failed");
    std::size_t purged = 0;
    std::vector<std::pair<std::string, std::uint64_t>> live;
    std::lock_guard log_lock(impl_->tombstone_log_mutex);
    for (auto& dir_bucket : impl_->directory) {
        std::shared_lock dir_lock(dir_bucket.mutex);
        for (auto& [pg, grp] : dir_bucket.groups) {
            (void)pg;
            std::unique_lock gate(grp->gate);
            for (auto it = grp->deleted.begin(); it != grp->deleted.end();) {
                bool can_purge = cutoff_unix_ms > 0 && it->second < cutoff_unix_ms;
                if (can_purge) {
                    const auto shard_dir = root_ / it->first.substr(0, 2);
                    std::error_code ec;
                    if (fs::exists(shard_dir / (it->first + ".open"), ec) ||
                        fs::exists(shard_dir / (it->first + ".frozen"), ec)) {
                        can_purge = false;
                    }
                }
                if (can_purge) {
                    it = grp->deleted.erase(it);
                    ++purged;
                } else {
                    live.emplace_back(it->first, it->second);
                    ++it;
                }
            }
        }
    }
    const auto log_path = root_ / ".chunk_deletions.log";
    const auto tmp_path = root_ / ".chunk_deletions.log.tmp";
    int tmp_fd = ::open(tmp_path.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC | O_NOFOLLOW, 0600);
    if (tmp_fd < 0) throw std::system_error(errno, std::generic_category(), "create compacted tombstone log");
    try {
        write_all_fd(tmp_fd, tombstone_log_magic.data(), tombstone_header_size, "write compacted tombstone header");
        for (const auto& [id, ts_ms] : live) {
            const auto frame = encode_tombstone_frame(tombstone_op_add, ts_ms, id);
            write_all_fd(tmp_fd, frame.data(), frame.size(), "write compacted tombstone frame");
        }
        if (::fsync(tmp_fd) < 0) throw std::system_error(errno, std::generic_category(), "sync compacted tombstone log");
        ::close(tmp_fd);
        tmp_fd = -1;
        if (::rename(tmp_path.c_str(), log_path.c_str()) < 0) {
            throw std::system_error(errno, std::generic_category(), "publish compacted tombstone log");
        }
        sync_dir(root_);
        const int next_fd = ::open(log_path.c_str(), O_RDWR | O_CLOEXEC | O_NOFOLLOW, 0600);
        if (next_fd < 0) throw std::system_error(errno, std::generic_category(), "reopen compacted tombstone log");
        const auto new_size = tombstone_header_size + live.size() * tombstone_frame_size;
        if (::lseek(next_fd, static_cast<off_t>(new_size), SEEK_SET) < 0) {
            ::close(next_fd);
            throw std::system_error(errno, std::generic_category(), "seek compacted tombstone log");
        }
        if (impl_->tombstone_fd >= 0) ::close(impl_->tombstone_fd);
        impl_->tombstone_fd = next_fd;
        impl_->tombstone_log_bytes = new_size;
        impl_->tombstone_log_records = live.size();
        impl_->tombstone_active.store(live.size(), std::memory_order_relaxed);
        // Build the compacted Bloom filter off-line and publish atomically so
        // concurrent guard()/deleted() callers never observe a cleared filter.
        auto next_bloom = std::make_shared<TombstoneBloom>();
        for (const auto& [id, _] : live) next_bloom->add(id);
        impl_->tombstone_bloom.store(std::move(next_bloom), std::memory_order_release);
    } catch (...) {
        if (tmp_fd >= 0) ::close(tmp_fd);
        impl_->failed.store(true);
        throw;
    }
    return purged;
}
std::size_t PGInventory::tombstone_count() const {
    return impl_->tombstone_active.load(std::memory_order_relaxed);
}
std::uint64_t PGInventory::tombstone_log_bytes() const {
    std::lock_guard log_lock(impl_->tombstone_log_mutex);
    return impl_->tombstone_log_bytes;
}
void PGInventory::update(std::string_view id, State state) {
    try {
        const auto pg = ChunkId::parse(id).pg();
        auto g = group(pg); Group::Change change(*g);
        auto& bucket = impl_->index[chunk_bucket(id)]; std::unique_lock lock(bucket.mutex);
        auto& chunks = bucket.groups[pg];
        auto it = chunks.find(id);
        const bool added = it == chunks.end();
        if (added) it = chunks.emplace(std::string(id), state).first;
        if (added) {
            if (!is_closed(state)) g->open.fetch_add(1, std::memory_order_relaxed);
            g->count.fetch_add(1, std::memory_order_relaxed);
            g->generation.fetch_add(1, std::memory_order_relaxed);
            impl_->chunks.fetch_add(1, std::memory_order_relaxed);
        } else if (it->second != state) {
            if (!is_closed(it->second)) g->open.fetch_sub(1, std::memory_order_relaxed);
            if (!is_closed(state)) g->open.fetch_add(1, std::memory_order_relaxed);
            it->second = state; g->generation.fetch_add(1, std::memory_order_relaxed);
        }
    } catch (...) { impl_->failed.store(true); throw; }
}
void PGInventory::remove(std::string_view id) {
    const auto pg = ChunkId::parse(id).pg();
    auto g = group(pg); Group::Change change(*g);
    auto& bucket = impl_->index[chunk_bucket(id)]; std::unique_lock lock(bucket.mutex);
    const auto found = bucket.groups.find(pg);
    if (found == bucket.groups.end()) return;
    auto& chunks = found->second; const auto it = chunks.find(id);
    if (it != chunks.end()) {
        if (!is_closed(it->second)) g->open.fetch_sub(1, std::memory_order_relaxed);
        chunks.erase(it); g->count.fetch_sub(1, std::memory_order_relaxed);
        g->generation.fetch_add(1, std::memory_order_relaxed);
        impl_->chunks.fetch_sub(1, std::memory_order_relaxed);
        if (chunks.empty()) bucket.groups.erase(found);
    }
}
PGPage PGInventory::page(std::uint32_t pg, std::string_view after, std::uint32_t limit) const {
    if (!limit || limit > 1024) throw std::invalid_argument("PG inventory page must have 1..1024 entries");
    auto g = group(pg); std::shared_lock gate(g->gate); Group::Snapshot snapshot(*g);
    PGPage page;
    page.count = g->count.load(std::memory_order_relaxed); page.open_count = g->open.load(std::memory_order_relaxed);
    page.generation = g->generation.load(std::memory_order_relaxed);
    page.token = g->token; page.epoch = g->epoch; page.mode = g->mode;
    // Hold the PG snapshot gate throughout the merge, so entries and counters
    // describe one consistent membership view. Other PGs remain writable.
    std::map<std::string, State, std::less<>> merged;
    const auto wanted = static_cast<std::size_t>(limit) + 1;
    for (const auto& bucket : impl_->index) {
        std::shared_lock lock(bucket.mutex);
        const auto found = bucket.groups.find(pg); if (found == bucket.groups.end()) continue;
        for (auto it = found->second.upper_bound(after); it != found->second.end(); ++it) {
            if (merged.size() == wanted && it->first >= merged.rbegin()->first) break;
            merged.insert(*it);
            if (merged.size() > wanted) merged.erase(std::prev(merged.end()));
        }
    }
    page.chunks.reserve(std::min<std::size_t>(limit, merged.size()));
    for (const auto& [id, state] : merged) {
        if (page.chunks.size() == limit) { page.next = page.chunks.back().id; break; }
        page.chunks.push_back({id, state});
    }
    if (impl_->failed.load()) throw WriteUnavailable("PG inventory failed; restart required");
    return page;
}
std::vector<PGSummary> PGInventory::list(std::uint32_t start, std::uint32_t limit) const {
    if (start > global_pg_count || !limit || limit > 1024) throw std::invalid_argument("invalid inventory page");
    if (impl_->failed.load()) throw WriteUnavailable("PG inventory failed");
    std::map<std::uint32_t, PGSummary> merged;
    for (const auto& bucket : impl_->directory) {
        std::shared_lock lock(bucket.mutex);
        for (auto it = bucket.groups.lower_bound(start); it != bucket.groups.end(); ++it) {
            if (merged.size() == limit && it->first >= merged.rbegin()->first) break;
            auto& g = *it->second;
            if (!g.count.load(std::memory_order_relaxed)) continue;
            Group::Snapshot snapshot(g);
            const auto count = g.count.load(std::memory_order_relaxed);
            if (count) merged.emplace(it->first, PGSummary{it->first, count, g.open.load(std::memory_order_relaxed)});
            if (merged.size() > limit) merged.erase(std::prev(merged.end()));
        }
    }
    if (impl_->failed.load()) throw WriteUnavailable("PG inventory failed");
    std::vector<PGSummary> result; result.reserve(merged.size());
    for (const auto& [id, summary] : merged) { (void)id; result.push_back(summary); }
    return result;
}
std::uint64_t PGInventory::chunk_count() const {
    if (impl_->failed.load()) throw WriteUnavailable("PG inventory failed");
    return impl_->chunks.load(std::memory_order_relaxed);
}
void PGInventory::persist(std::uint32_t pg, std::uint64_t token, std::uint64_t epoch, PGMode mode) {
    const auto directory = root_ / ".pg_control";
    const auto target = directory / std::to_string(pg), temporary = directory / (std::to_string(pg) + ".tmp");
    const auto payload = "FPG1 " + std::to_string(token) + " " + std::to_string(epoch) + " " + std::to_string(static_cast<unsigned>(mode));
    const auto contents = payload + "\n" + std::to_string(checksum(payload)) + "\n";
    const int fd = ::open(temporary.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC | O_NOFOLLOW, 0600);
    if (fd < 0) throw std::system_error(errno, std::generic_category(), "open PG fence");
    try {
        std::size_t done = 0;
        while (done < contents.size()) {
            const auto n = ::write(fd, contents.data() + done, contents.size() - done);
            if (n < 0 && errno == EINTR) continue;
            if (n <= 0) throw std::system_error(n < 0 ? errno : EIO, std::generic_category(), "write PG fence");
            done += n;
        }
        if (::fsync(fd) < 0) throw std::system_error(errno, std::generic_category(), "sync PG fence");
        if (::rename(temporary.c_str(), target.c_str()) < 0) throw std::system_error(errno, std::generic_category(), "publish PG fence");
        sync_dir(directory);
    } catch (...) { ::close(fd); impl_->failed.store(true); throw; }
    ::close(fd);
}
void PGInventory::fence(std::uint32_t pg, std::uint64_t token, std::uint64_t expected_epoch, PGMode mode) {
    if (!token || static_cast<unsigned>(mode) > 3) throw std::invalid_argument("invalid PG recovery fence");
    auto g = group(pg); std::unique_lock gate(g->gate);
    if (token < g->token) {
        if (mode == PGMode::Retired) return;
        throw WriteUnavailable("stale recovery token");
    }
    if (token == g->token && mode == g->mode) return;
    if (mode == PGMode::Active) {
        if (token != g->token || (g->mode != PGMode::Source && g->mode != PGMode::Target)) throw WriteUnavailable("PG not prepared for activation");
        expected_epoch = token;
    } else if (mode == PGMode::Retired) {
        expected_epoch = token;
    } else if (token <= g->token || expected_epoch != g->epoch || token <= expected_epoch) {
        throw WriteUnavailable("PG epoch changed or recovery already completed");
    }
    persist(pg, token, expected_epoch, mode);
    g->token = token; g->epoch = expected_epoch; g->mode = mode;
}
}
