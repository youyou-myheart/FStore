#include "fha/fha_storage.hpp"
#include "common/metaspace.hpp"
#include "fha_storage.pb.h"
#include <butil/crc32c.h>
#include <set>
#include <optional>
#include <chrono>

#include <algorithm>
#include <array>
#include <cerrno>
#include <cstring>
#include <fcntl.h>
#include <mutex>
#include <shared_mutex>
#include <map>
#include <sys/file.h>
#include <sys/stat.h>
#include <sys/xattr.h>
#include <sys/uio.h>
#include <unistd.h>

namespace chunkstore::fha {
namespace {
namespace fs = std::filesystem;
constexpr std::size_t file_header_size = 24;
constexpr std::size_t frame_header_size = 32;
constexpr std::size_t frame_trailer_size = 8;
constexpr std::string_view file_magic = "FMETA001";
constexpr std::string_view frame_magic = "FMWR0001";

[[noreturn]] void io_error(const char* operation) {
    const auto error = errno;
    throw Unavailable(std::string(operation) + ": " + std::strerror(error));
}
struct File {
    int fd = -1;
    File() = default;
    explicit File(int descriptor) : fd(descriptor) {}
    ~File() { if (fd >= 0) ::close(fd); }
    File(const File&) = delete;
    File& operator=(const File&) = delete;
};
void valid_id(const std::string& id) {
    if (!metaspace::valid_chunk_id(id)) {
        throw std::invalid_argument("metadata Chunk ID must be 1..128 safe ASCII characters");
    }
}
void valid_capacity(std::uint64_t capacity) {
    if (!capacity || capacity > max_chunk_bytes) throw std::invalid_argument("metadata Chunk capacity must be 1..8 MiB");
}
void regular(int fd) {
    struct stat info{};
    if (::fstat(fd, &info) < 0) io_error("stat metadata file");
    if (!S_ISREG(info.st_mode) || info.st_nlink != 1) throw Corrupt("metadata path must be a regular file without hard links");
}
void sync(int fd) {
    int result;
    do { result = ::fsync(fd); } while (result < 0 && errno == EINTR);
    if (result < 0) io_error("sync metadata file");
}
// A frame (including its seal flag) is file data. fdatasync also persists
// retrieval metadata such as the extended file length. Namespace publication,
// xattr kind markers and retirement/fence metadata continue to use full fsync.
void data_sync(int fd) {
    int result;
    do { result = ::fdatasync(fd); } while (result < 0 && errno == EINTR);
    if (result < 0) io_error("sync metadata record data");
}
bool kind_mark(int fd, const char* attribute) {
    char value = 0;
    const auto n = ::fgetxattr(fd, attribute, &value, 1);
    if (n < 0 && errno == ENODATA) return false;
    if (n < 0) io_error("read journal kind");
    if (n != 1 || value != '1') throw Corrupt("invalid journal kind");
    return true;
}
bool journal_mark(int fd) { return kind_mark(fd, "user.fha.journal"); }

void write_all(int fd, std::uint64_t offset, std::string_view bytes) {
    while (!bytes.empty()) {
        const auto count = ::pwrite(fd, bytes.data(), bytes.size(), static_cast<off_t>(offset));
        if (count < 0 && errno == EINTR) continue;
        if (count < 0) io_error("write metadata frame");
        if (!count) throw Unavailable("metadata write made no progress");
        bytes.remove_prefix(static_cast<std::size_t>(count)); offset += count;
    }
}
void write_vectors(int fd, std::uint64_t offset, std::span<iovec> parts) {
    while (!parts.empty()) {
        const auto written = ::pwritev(fd, parts.data(), static_cast<int>(parts.size()), static_cast<off_t>(offset));
        if (written < 0 && errno == EINTR) continue;
        if (written < 0) io_error("write metadata vectors");
        if (!written) throw Unavailable("metadata vector write made no progress");
        offset += written;
        auto remaining = static_cast<std::size_t>(written);
        while (!parts.empty() && remaining >= parts.front().iov_len) {
            remaining -= parts.front().iov_len; parts = parts.subspan(1);
        }
        if (remaining) {
            parts.front().iov_base = static_cast<char*>(parts.front().iov_base) + remaining;
            parts.front().iov_len -= remaining;
        }
    }
}
void read_all(int fd, std::uint64_t offset, char* data, std::size_t size) {
    while (size) {
        const auto count = ::pread(fd, data, size, static_cast<off_t>(offset));
        if (count < 0 && errno == EINTR) continue;
        if (count < 0) io_error("read metadata frame");
        if (!count) throw Corrupt("unexpected metadata EOF");
        data += count; size -= static_cast<std::size_t>(count); offset += count;
    }
}
void put32(char* output, std::uint32_t value) {
    for (int i = 3; i >= 0; --i) { output[i] = static_cast<char>(value & 255); value >>= 8; }
}
void put64(char* output, std::uint64_t value) {
    for (int i = 7; i >= 0; --i) { output[i] = static_cast<char>(value & 255); value >>= 8; }
}
std::uint32_t get32(const char* input) {
    std::uint32_t value = 0;
    for (int i = 0; i < 4; ++i) value = (value << 8) | static_cast<unsigned char>(input[i]);
    return value;
}
std::uint64_t get64(const char* input) {
    std::uint64_t value = 0;
    for (int i = 0; i < 8; ++i) value = (value << 8) | static_cast<unsigned char>(input[i]);
    return value;
}
std::uint32_t crc32c(std::string_view bytes, std::uint32_t previous = 0) {
    // Same Castagnoli polynomial/extension semantics as the persisted format;
    // butil dispatches to hardware CRC when supported, with a portable fallback.
    return butil::crc32c::Extend(previous, bytes.data(), bytes.size());
}
std::string_view view(const auto& bytes) { return {bytes.data(), bytes.size()}; }

struct Match {
    std::uint64_t offset;
    std::string_view data;
    bool seal;
};
// Fixed storage, allocated with the replica and never resized by RPC threads.
// Anchors locate the first physical frame covering each 64 KiB logical boundary.
struct Anchor { std::uint64_t logical = 0, physical = file_header_size; };
constexpr std::uint64_t anchor_stride = 64 * 1024;
using Anchors = std::array<Anchor, max_chunk_bytes / anchor_stride + 1>;
void index_frame(Anchors& index, std::uint64_t offset, std::uint64_t size, std::uint64_t physical) {
    if (!size) return;
    const auto first = (offset + anchor_stride - 1) / anchor_stride;
    for (auto i = first; i <= (offset + size - 1) / anchor_stride; ++i) index[i] = {offset, physical};
}
struct Scanned {
    View view;
    std::uint64_t logical_length = 0;
    std::uint64_t disk_end = file_header_size;
    bool exact_retry = false;
};
Scanned scan(int fd, const Match* match = nullptr, bool head_only = false, Anchors* anchors = nullptr) {
    struct stat info{};
    if (::fstat(fd, &info) < 0) io_error("stat metadata Chunk");
    if (!S_ISREG(info.st_mode) || info.st_nlink != 1 || info.st_size < static_cast<off_t>(file_header_size)) {
        throw Corrupt("invalid metadata Chunk file");
    }
    const auto end = static_cast<std::uint64_t>(info.st_size);
    std::array<char, file_header_size> file_header{};
    read_all(fd, 0, file_header.data(), file_header.size());
    if (std::string_view(file_header.data(), 8) != file_magic || get32(file_header.data() + 20) != 0 ||
        get32(file_header.data() + 16) != crc32c(std::string_view(file_header.data(), 16))) {
        throw Corrupt("invalid metadata Chunk header checksum");
    }
    Scanned result;
    result.view.capacity = get64(file_header.data() + 8);
    if (!result.view.capacity || result.view.capacity > max_chunk_bytes) throw Corrupt("invalid metadata Chunk capacity");
    // The directory is exclusively locked and every operation is serialized.
    // Only a physically incomplete final frame is discardable, never a bad CRC.
    while (result.disk_end < end) {
        if (end - result.disk_end < frame_header_size) break;
        std::array<char, frame_header_size> header{};
        read_all(fd, result.disk_end, header.data(), header.size());
        if (std::string_view(header.data(), 8) != frame_magic ||
            get32(header.data() + 28) != crc32c(std::string_view(header.data(), 28))) {
            throw Corrupt("invalid metadata frame header checksum");
        }
        const auto offset = get64(header.data() + 8), length = get64(header.data() + 16);
        const auto flags = get32(header.data() + 24);
        if (result.view.sealed || flags > 1 || offset != result.logical_length ||
            length > result.view.capacity - offset || (!length && !flags)) {
            throw Corrupt("invalid metadata frame offset, length or seal");
        }
        const auto frame_size = frame_header_size + length + frame_trailer_size;
        if (end - result.disk_end < frame_size) break;
        auto crc = crc32c(std::string_view(header.data(), 28));
        if (head_only) {
            // Validate all persisted records without allocating/transferring
            // the complete payload. This still scans the file; it is not a
            // cached constant-time metadata lookup.
            std::array<char, 64 * 1024> buffer;
            for (std::uint64_t position = 0; position < length;) {
                const auto count = static_cast<std::size_t>(std::min<std::uint64_t>(buffer.size(), length - position));
                read_all(fd, result.disk_end + frame_header_size + position, buffer.data(), count);
                crc = crc32c(std::string_view(buffer.data(), count), crc);
                position += count;
            }
        } else {
            result.view.data.resize(static_cast<std::size_t>(offset + length));
            read_all(fd, result.disk_end + frame_header_size, result.view.data.data() + offset, static_cast<std::size_t>(length));
            crc = crc32c(std::string_view(result.view.data).substr(offset, length), crc);
        }
        std::array<char, frame_trailer_size> trailer{};
        read_all(fd, result.disk_end + frame_header_size + length, trailer.data(), trailer.size());
        if (std::string_view(trailer.data() + 4, 4) != "DONE" || get32(trailer.data()) != crc) {
            throw Corrupt("invalid metadata frame content checksum");
        }
        if (anchors) index_frame(*anchors, offset, length, result.disk_end);
        result.view.sealed = flags != 0;
        result.logical_length = offset + length;
        if (match && !head_only && offset == match->offset && length == match->data.size() &&
            std::string_view(result.view.data).substr(offset, length) == match->data &&
            (!match->seal || result.view.sealed)) result.exact_retry = true;
        result.disk_end += frame_size;
    }
    if (result.disk_end != end) {
        if (::ftruncate(fd, static_cast<off_t>(result.disk_end)) < 0) io_error("truncate incomplete metadata frame");
        sync(fd);
    }
    return result;
}

void prepare_directory(const fs::path& directory) {
    // Refuse symlink components rather than allowing a metadata namespace to
    // escape into another directory through path resolution.
    const auto absolute = fs::absolute(directory).lexically_normal();
    fs::path current;
    for (const auto& component : absolute) {
        current /= component;
        std::error_code error;
        const auto status = fs::symlink_status(current, error);
        if (error && error != std::errc::no_such_file_or_directory) throw Unavailable("inspect metadata directory: " + error.message());
        if (fs::is_symlink(status)) throw Corrupt("metadata directory cannot contain symlinks");
        if (!fs::exists(status)) {
            if (::mkdir(current.c_str(), 0700) < 0 && errno != EEXIST) io_error("create metadata directory");
            File parent(::open(current.parent_path().c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW));
            if (parent.fd < 0) io_error("open metadata parent directory");
            sync(parent.fd);
        } else if (!fs::is_directory(status)) {
            throw Corrupt("metadata parent is not a directory");
        }
    }
}
} // namespace

struct FileReplica::Impl {
    fs::path directory;
    File directory_fd;
    File lock_fd;
    std::atomic<bool> failed{false};
    const bool pg_layout;
    // Only retirement ledger appends share this lock; foreground IO never does.
    std::mutex retirement_mutex;
    File retirement_log;
    std::uint64_t retirement_end = 0;
    std::mutex collector_mutex;
    std::size_t trash_bucket = 0;
    struct Cached {
        std::array<char, 129> id{};
        File file;
        Head head;
        std::uint64_t disk_end = file_header_size;
        std::array<char, 4> magic{};
        Anchors anchors{};
        struct stat stamp{};
        std::uint64_t used = 0;
        // A bounded, already checksummed small range. Inline storage belongs
        // to the same lifetime as the startup-allocated descriptor array.
        std::array<char, 4096> range{};
        std::uint64_t range_offset = 0;
        std::size_t range_size = 0;
    };
    struct alignas(64) Bucket {
        std::recursive_mutex mutex;
        std::map<std::uint32_t, std::map<std::string, Head, std::less<>>> journals, roots;
        std::map<std::uint32_t, std::map<std::string, std::uint64_t, std::less<>>> retired;
        std::array<Cached, 4> cache{};
        std::uint64_t cache_tick = 0;
        std::uint32_t trash_pg = metaspace::pg_begin;
        std::string trash_cursor;
    };
    std::array<Bucket, metadata_bucket_count> buckets;
    struct PGSlot {
        std::shared_mutex gate;
        std::atomic<unsigned> fence_waiters{0};
        std::once_flag directory_once;
        File directory;
        PGState state;
    };
    std::array<PGSlot, metaspace::pg_count> pgs;
    std::shared_ptr<DiskCapacity> capacity; // Cold control state; preserve the public hot object layout.
    Bucket& bucket(const std::string& id) { return buckets[metadata_bucket(id)]; }
    PGSlot& pg_slot(std::uint32_t pg) { return pgs.at(pg - metaspace::pg_begin); }
    // std::shared_mutex is not recursive. Keep a stack-only TLS chain so RPC
    // access -> write/head/pg_state can reuse its PG gate even with a queued fence.
    struct PGRead {
        PGSlot* slot;
        PGRead* previous;
        std::optional<std::shared_lock<std::shared_mutex>> lock;
        inline static thread_local PGRead* top = nullptr;
        static bool holds(PGSlot* slot) {
            for (auto* frame = top; frame; frame = frame->previous) if (frame->slot == slot) return true;
            return false;
        }
        explicit PGRead(PGSlot& value) : slot(&value), previous(top) {
            if (!holds(slot)) for (;;) {
                const auto pending = value.fence_waiters.load(std::memory_order_acquire);
                if (pending) { value.fence_waiters.wait(pending, std::memory_order_acquire); continue; }
                lock.emplace(value.gate);
                if (!value.fence_waiters.load(std::memory_order_acquire)) break;
                lock.reset();
            }
            top = this;
        }
        ~PGRead() { top = previous; }
        PGRead(const PGRead&) = delete;
        PGRead& operator=(const PGRead&) = delete;
    };
    struct PGWrite {
        struct Intent {
            PGSlot& slot;
            explicit Intent(PGSlot& value) : slot(value) { slot.fence_waiters.fetch_add(1, std::memory_order_acq_rel); }
            ~Intent() {
                if (slot.fence_waiters.fetch_sub(1, std::memory_order_acq_rel) == 1) slot.fence_waiters.notify_all();
            }
        } intent;
        std::unique_lock<std::shared_mutex> lock;
        // Announce before locking, so a steady stream of new reads/writes
        // cannot starve the fence. Nested operations reuse their existing gate.
        explicit PGWrite(PGSlot& value) : intent(value), lock(value.gate) {}
    };
    struct ChunkGuard {
        PGRead pg;
        std::lock_guard<std::recursive_mutex> lock;
        ChunkGuard(Impl& impl, const std::string& id)
            : pg(impl.pg_slot(metaspace::pg(id))), lock(impl.bucket(id).mutex) {}
    };
    // A concurrent successful operation must never clear another bucket's IO
    // failure. Latch only failed mutations, and only reset by reopening storage.
    struct Mutation {
        Impl& impl;
        bool completed = false;
        explicit Mutation(Impl& value) : impl(value) { impl.available(); }
        ~Mutation() { if (!completed) impl.failed.store(true, std::memory_order_release); }
        void commit() { impl.available(); completed = true; }
    };
    bool is_retired(const std::string& id) {
        const auto& retired = bucket(id).retired;
        const auto pg = retired.find(metaspace::pg(id));
        return pg != retired.end() && pg->second.contains(id);
    }
    void load_retirements() {
        retirement_log.fd = ::openat(directory_fd.fd, "retirements", O_RDWR | O_CREAT | O_CLOEXEC | O_NOFOLLOW, 0600);
        if (retirement_log.fd < 0) io_error("open metadata retirements");
        regular(retirement_log.fd); struct stat st{};
        if (::fstat(retirement_log.fd, &st) < 0) io_error("stat retirements");
        while (retirement_end < static_cast<std::uint64_t>(st.st_size)) {
            if (st.st_size - retirement_end < 16) break;
            std::array<char, 16> header{}; read_all(retirement_log.fd, retirement_end, header.data(), header.size());
            if (std::string_view(header.data(), 4) != "FGC1") throw Corrupt("invalid retirement ledger");
            const auto n = get32(header.data() + 4); const auto stamp = get64(header.data() + 8);
            if (!n || n > 128 || !stamp) throw Corrupt("invalid retirement entry");
            if (st.st_size - retirement_end < 20 + n) break;
            std::string bytes(n + 4, '\0'); read_all(retirement_log.fd, retirement_end + 16, bytes.data(), bytes.size());
            if (get32(bytes.data() + n) != crc32c(std::string_view(bytes.data(), n), crc32c(view(header)))) throw Corrupt("retirement checksum mismatch");
            const auto id = bytes.substr(0, n); valid_id(id); bucket(id).retired[metaspace::pg(id)].emplace(id, stamp);
            retirement_end += 20 + n;
        }
        if (::ftruncate(retirement_log.fd, retirement_end) < 0) io_error("recover retirement tail");
        sync(retirement_log.fd); sync(directory_fd.fd);
    }
    void trash(const std::string& id, int directory = -1) {
        if (directory < 0) directory = chunk_directory(id);
        if (::renameat(directory, (id + ".meta").c_str(), directory, (id + ".trash").c_str()) < 0 && errno != ENOENT)
            io_error("move retired journal to trash");
        sync(directory);
        for (auto& item : bucket(id).cache) if (id == item.id.data()) {
            if (item.file.fd >= 0) ::close(item.file.fd);
            item.file.fd = -1; item.id[0] = 0; item.used = 0;
        }
    }
    Cached& cached(const std::string& id) {
        auto& owner = bucket(id);
        auto& cache = owner.cache;
        auto& cache_tick = owner.cache_tick;
        if (is_retired(id)) throw NotFound("metadata journal retired");
        struct stat st{};
        if (::fstatat(chunk_directory(id), (id + ".meta").c_str(), &st, AT_SYMLINK_NOFOLLOW) < 0) {
            if (errno == ENOENT) throw NotFound("metadata Chunk does not exist: " + id);
            io_error("stat cached metadata path");
        }
        if (!S_ISREG(st.st_mode) || st.st_nlink != 1) throw Corrupt("invalid cached metadata path");
        Cached* item = nullptr;
        for (auto& entry : cache) if (id == entry.id.data()) { item = &entry; break; }
        if (item && item->file.fd >= 0 && item->stamp.st_ino == st.st_ino && item->stamp.st_dev == st.st_dev &&
            item->stamp.st_size == st.st_size && item->stamp.st_mtim.tv_sec == st.st_mtim.tv_sec &&
            item->stamp.st_mtim.tv_nsec == st.st_mtim.tv_nsec && item->stamp.st_ctim.tv_sec == st.st_ctim.tv_sec &&
            item->stamp.st_ctim.tv_nsec == st.st_ctim.tv_nsec) { item->used = ++cache_tick; return *item; }
        if (!item) item = &*std::min_element(cache.begin(), cache.end(), [](const auto& a, const auto& b) { return a.used < b.used; });
        item->id[0] = 0; item->range_size = 0;
        if (item->file.fd >= 0) ::close(item->file.fd);
        item->file.fd = -1;
        item->file.fd = open(id); item->anchors = {}; item->magic = {};
        try {
            const auto state = scan(item->file.fd, nullptr, true, &item->anchors);
            item->head = {state.view.capacity, state.view.sealed, state.logical_length}; item->disk_end = state.disk_end;
            if (state.logical_length >= 4) read_all(item->file.fd, file_header_size + frame_header_size, item->magic.data(), 4);
            if (::fstat(item->file.fd, &item->stamp) < 0) io_error("stat metadata cache");
        } catch (...) { failed = true; throw; }
        std::copy(id.begin(), id.end(), item->id.begin()); item->id[id.size()] = 0; item->used = ++cache_tick;
        return *item;
    }


    void index(const std::string& id, const View& value, bool marked = false) {
        // Paxos has a different framing magic (FHP1). Unknown and empty files
        // are never promoted to ordinary repairable metadata by name alone.
        if (value.data.starts_with("FHP1")) bucket(id).roots[metaspace::pg(id)][id] = {value.capacity, value.sealed, value.data.size()};
        if (value.data.starts_with("FJM1") || (marked && value.data.empty()))
            bucket(id).journals[metaspace::pg(id)][id] = {value.capacity, value.sealed, value.data.size()};
    }

    explicit Impl(const fs::path& path, bool layout) : directory(fs::absolute(path).lexically_normal()), directory_fd(-1), lock_fd(-1), pg_layout(layout) {
        if (path.empty()) throw std::invalid_argument("metadata directory must not be empty");
        prepare_directory(directory);
        directory_fd.fd = ::open(directory.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
        if (directory_fd.fd < 0) io_error("open metadata directory");
        lock_fd.fd = ::openat(directory_fd.fd, ".lock", O_WRONLY | O_CREAT | O_CLOEXEC | O_NOFOLLOW, 0600);
        if (lock_fd.fd < 0) io_error("open metadata lock");
        regular(lock_fd.fd);
        if (::flock(lock_fd.fd, LOCK_EX | LOCK_NB) < 0) io_error("lock metadata directory");
        load_retirements();
        // Recover both layouts first. A process crash during migration leaves
        // a mixture of flat files and PG directories, which is safe to resume.
        for (const auto& entry : fs::directory_iterator(directory)) {
            const auto name = entry.path().filename().string();
            if (name == ".lock" || name == "retirements") continue;
            if (name.starts_with("fence-")) {
                if (name.ends_with(".tmp")) { fs::remove(entry.path()); continue; }
                std::uint32_t pg = 0;
                const auto [end, error] = std::from_chars(name.data() + 6, name.data() + name.size(), pg);
                if (error != std::errc{} || end != name.data() + name.size() || !metaspace::contains(pg)) throw Corrupt("invalid metadata fence name");
                File f(::openat(directory_fd.fd, name.c_str(), O_RDONLY | O_CLOEXEC | O_NOFOLLOW));
                if (f.fd < 0) io_error("read metadata fence");
                regular(f.fd); struct stat st{}; if (::fstat(f.fd, &st) < 0) io_error("stat metadata fence");
                if (st.st_size < 16 || st.st_size > 1024 * 1024) throw Corrupt("invalid metadata fence size");
                std::string bytes(st.st_size, '\0'); read_all(f.fd, 0, bytes.data(), bytes.size());
                PGState state;
                if (bytes.starts_with("FMETAPG1")) {
                    if (bytes.size() != 32 || crc32c(std::string_view(bytes.data(), 28)) != get32(bytes.data() + 28)) throw Corrupt("invalid metadata fence");
                    state.epoch = get64(bytes.data() + 8); state.token = get64(bytes.data() + 16); state.mode = get32(bytes.data() + 24);
                } else {
                    ::fstore::fha::v1::PGState message;
                    if (!bytes.starts_with("FMETAPG2") || get32(bytes.data() + 8) != bytes.size() - 16 ||
                        get32(bytes.data() + 12) != crc32c(std::string_view(bytes).substr(16)) || !message.ParseFromArray(bytes.data() + 16, bytes.size() - 16)) throw Corrupt("invalid metadata route fence");
                    state.epoch = message.epoch(); state.token = message.token(); state.mode = message.mode();
                    state.endpoints.assign(message.endpoints().begin(), message.endpoints().end());
                    for (const auto& alias : message.aliases()) state.moved.emplace(alias.from(), alias.to());
                }
                if (state.mode > 4 || (!state.endpoints.empty() && (state.endpoints.size() != 5 || std::set<std::string>(state.endpoints.begin(), state.endpoints.end()).size() != 5))) throw Corrupt("invalid persisted metadata route");
                pg_slot(pg).state = std::move(state);
                continue;
            }
            if (pg_layout && name.starts_with("pg-") && fs::is_directory(entry.symlink_status())) {
                std::uint32_t pg = 0;
                const auto [end, error] = std::from_chars(name.data() + 3, name.data() + name.size(), pg);
                if (error != std::errc{} || end != name.data() + name.size() || !metaspace::contains(pg) ||
                    name != "pg-" + std::to_string(pg)) throw Corrupt("invalid metaspace PG directory");
                const auto fd = pg_directory(pg);
                for (const auto& child : fs::directory_iterator(entry.path())) recover(fd, child.path().filename().string(), pg);
                sync(fd);
            } else recover(directory_fd.fd, name, std::nullopt);
        }
        sync(directory_fd.fd);
    }
    int pg_directory(std::uint32_t pg) {
        auto& slot = pg_slot(pg);
        std::call_once(slot.directory_once, [&] {
            Mutation mutation(*this);
            const auto name = "pg-" + std::to_string(pg);
            if (::mkdirat(directory_fd.fd, name.c_str(), 0700) < 0 && errno != EEXIST) io_error("create metaspace PG directory");
            File file(::openat(directory_fd.fd, name.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW));
            if (file.fd < 0) io_error("open metaspace PG directory");
            sync(directory_fd.fd);
            mutation.commit(); slot.directory.fd = file.fd; file.fd = -1;
        });
        return slot.directory.fd;
    }
    int chunk_directory(const std::string& id) { return pg_layout ? pg_directory(metaspace::pg(id)) : directory_fd.fd; }
    void mark_paxos(const std::string& id, int directory = -1) {
        if (directory < 0) directory = chunk_directory(id);
        File marker(::openat(directory, (id + ".paxos").c_str(), O_WRONLY | O_CREAT | O_CLOEXEC | O_NOFOLLOW, 0600));
        if (marker.fd < 0) io_error("create Paxos history guard");
        regular(marker.fd); sync(marker.fd); sync(directory);
    }
    bool paxos_guard(const std::string& id) {
        struct stat info{};
        if (::fstatat(chunk_directory(id), (id + ".paxos").c_str(), &info, AT_SYMLINK_NOFOLLOW) == 0) return true;
        if (errno != ENOENT) io_error("inspect Paxos guard");
        return false;
    }
    bool journal_present(const std::string& id) {
        if (is_retired(id)) return false;
        struct stat info{};
        if (::fstatat(chunk_directory(id), (id + ".meta").c_str(), &info, AT_SYMLINK_NOFOLLOW) < 0) {
            if (errno == ENOENT) return false;
            io_error("inspect journal inventory file");
        }
        if (!S_ISREG(info.st_mode)) throw Corrupt("journal inventory path is not a regular file");
        return true;
    }
    void recover(int directory, const std::string& name, std::optional<std::uint32_t> pg) {
        if (name.ends_with(".trash")) {
            const auto id = name.substr(0, name.size() - 6); valid_id(id);
            if (!is_retired(id) || (pg && metaspace::pg(id) != *pg)) throw Corrupt("untracked metadata trash");
            File file(::openat(directory, name.c_str(), O_RDONLY | O_CLOEXEC | O_NOFOLLOW));
            if (file.fd < 0) io_error("inspect metadata trash");
            regular(file.fd); return;
        }
        if (name.ends_with(".meta")) {
            const auto id = name.substr(0, name.size() - 5);
            if (is_retired(id)) { trash(id, directory); return; }
        }
        if (name.ends_with(".paxos")) {
            valid_id(name.substr(0, name.size() - 6));
            File marker(::openat(directory, name.c_str(), O_RDONLY | O_CLOEXEC | O_NOFOLLOW));
            if (marker.fd < 0) io_error("open Paxos creation guard");
            regular(marker.fd);
            if (pg_layout && !pg) {
                const auto target = chunk_directory(name.substr(0, name.size() - 6));
                if (::renameat(directory, name.c_str(), target, name.c_str()) < 0) io_error("migrate Paxos creation guard");
                sync(target); sync(directory);
            }
            return;
        }
        const bool temporary = name.ends_with(".creating");
        if (!temporary && !name.ends_with(".meta")) throw Corrupt("unexpected file in metadata directory");
        const auto id = name.substr(0, name.size() - (temporary ? 9 : 5)); valid_id(id);
        if (pg && metaspace::pg(id) != *pg) throw Corrupt("metadata Chunk stored in the wrong PG");
        File file(::openat(directory, name.c_str(), O_RDWR | O_CLOEXEC | O_NOFOLLOW));
        if (file.fd < 0) io_error("open metadata recovery file");
        regular(file.fd);
        if (temporary) {
            if (::unlinkat(directory, name.c_str(), 0) < 0) io_error("remove incomplete metadata create");
        } else {
            const auto recovered = scan(file.fd); sync(file.fd);
            const bool paxos = kind_mark(file.fd, "user.fha.paxos");
            if (paxos) {
                if (journal_mark(file.fd) || (!recovered.view.data.empty() && !recovered.view.data.starts_with("FHP1")))
                    throw Corrupt("invalid typed Paxos file");
                // Creation could crash after publishing the typed empty file,
                // before its guard was synced. Repair before exposing any IO.
                mark_paxos(id);
            }
            index(id, recovered.view, journal_mark(file.fd));
            if (paxos) bucket(id).roots[metaspace::pg(id)][id] = {recovered.view.capacity, recovered.view.sealed, recovered.view.data.size()};
            if (pg_layout && !pg) {
                const auto target = chunk_directory(id);
                struct stat info{};
                if (::fstatat(target, name.c_str(), &info, AT_SYMLINK_NOFOLLOW) == 0) throw Corrupt("duplicate metadata Chunk during PG migration");
                if (errno != ENOENT) io_error("inspect metadata migration target");
                if (::renameat(directory, name.c_str(), target, name.c_str()) < 0) io_error("migrate metadata Chunk to PG");
                sync(target); sync(directory);
            }
        }
    }
    void available() const {
        if (failed.load(std::memory_order_acquire)) throw Unavailable("metadata persistence failed; restart before serving requests");
    }
    int open(const std::string& id) {
        if (is_retired(id)) throw NotFound("metadata journal retired");
        const auto name = id + ".meta";
        const int fd = ::openat(chunk_directory(id), name.c_str(), O_RDWR | O_CLOEXEC | O_NOFOLLOW);
        if (fd < 0 && errno == ENOENT) throw NotFound("metadata Chunk does not exist: " + id);
        if (fd < 0) { failed = true; io_error("open metadata Chunk"); }
        return fd;
    }
    Scanned load(int fd, const Match* match = nullptr, bool head_only = false) {
        try { return scan(fd, match, head_only); }
        catch (const Corrupt&) { failed = true; throw; }
        catch (const Unavailable&) { failed = true; throw; }
    }
};

std::size_t FileReplica::metadata_bucket(std::string_view id) noexcept {
    std::uint64_t hash = 14695981039346656037ULL;
    for (unsigned char byte : id) hash = (hash ^ byte) * 1099511628211ULL;
    // Independent mixing avoids coupling bucket low bits to PG modulo 200.
    return hash_chunk_index(hash ^ 0x9e3779b97f4a7c15ULL) & (metadata_bucket_count - 1);
}

FileReplica::FileReplica(const fs::path& directory, bool pg_layout) : impl_(std::make_unique<Impl>(directory, pg_layout)) {}
FileReplica::~FileReplica() = default;
void FileReplica::configure_capacity(std::shared_ptr<DiskCapacity> capacity) { impl_->capacity = std::move(capacity); }
DiskCapacity::Status FileReplica::capacity_status() const { return impl_->capacity ? impl_->capacity->status() : DiskCapacity::Status{}; }
DiskCapacity::Reservation FileReplica::reserve_disk(std::uint64_t bytes) {
    return impl_->capacity ? impl_->capacity->reserve(bytes) : DiskCapacity::Reservation{};
}

void FileReplica::create(const std::string& id, std::uint64_t capacity) { create_impl(id, capacity, false); }
void FileReplica::create_paxos(const std::string& id, std::uint64_t capacity) { create_impl(id, capacity, true); }

void FileReplica::create_impl(const std::string& id, std::uint64_t capacity, bool paxos) {
    if (off_owner(id)) [[unlikely]] return on_owner(id, [&] { return create_impl(id, capacity, paxos); });
    valid_id(id); valid_capacity(capacity);
    Impl::ChunkGuard lock(*impl_, id); impl_->available();
    if (impl_->is_retired(id)) throw Conflict("retired journal cannot be recreated");
    try {
        File existing(impl_->open(id));
        const auto value = impl_->load(existing.fd, nullptr, !paxos).view;
        if (value.capacity != capacity) throw Conflict("metadata Chunk capacity differs");
        if (paxos) {
            if (journal_mark(existing.fd) || (!value.data.empty() && !value.data.starts_with("FHP1"))) throw Conflict("cannot register journal as Paxos root");
            Impl::Mutation mutation(*impl_);
            if (::fsetxattr(existing.fd, "user.fha.paxos", "1", 1, 0) < 0) io_error("persist Paxos kind");
            sync(existing.fd); impl_->mark_paxos(id); mutation.commit();
        }
        return;
    } catch (const NotFound&) {}
    const auto directory = impl_->chunk_directory(id);
    if (impl_->paxos_guard(id)) throw Conflict("lost Paxos history cannot be recreated; allocate a new root");
    auto space = reserve_disk(4096);
    const auto temporary = id + ".creating", destination = id + ".meta";
    std::array<char, file_header_size> header{};
    std::memcpy(header.data(), file_magic.data(), file_magic.size());
    put64(header.data() + 8, capacity); put32(header.data() + 16, crc32c(std::string_view(header.data(), 16)));
    Impl::Mutation mutation(*impl_);
    File file(::openat(directory, temporary.c_str(), O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC | O_NOFOLLOW, 0600));
    if (file.fd < 0) io_error("create metadata temporary file");
    if (paxos && ::fsetxattr(file.fd, "user.fha.paxos", "1", 1, 0) < 0) io_error("persist Paxos kind");
    write_all(file.fd, 0, view(header)); sync(file.fd);
    if (::renameat(directory, temporary.c_str(), directory, destination.c_str()) < 0) io_error("publish metadata Chunk");
    sync(directory);
    if (paxos) { impl_->mark_paxos(id); impl_->bucket(id).roots[metaspace::pg(id)][id] = {capacity, false, 0}; }
    mutation.commit();
}

View FileReplica::read(const std::string& id) {
    if (off_owner(id)) [[unlikely]] return on_owner(id, [&] { return read(id); });
    valid_id(id); Impl::ChunkGuard lock(*impl_, id); impl_->available();
    File file(impl_->open(id));
    return impl_->load(file.fd).view;
}

void FileReplica::create_journal(const std::string& id, std::uint64_t capacity) {
    if (off_owner(id)) [[unlikely]] return on_owner(id, [&] { return create_journal(id, capacity); });
    valid_id(id); Impl::ChunkGuard lock(*impl_, id); impl_->available();
    create(id, capacity);
    if (impl_->paxos_guard(id)) throw Conflict("Paxos root cannot be registered as a journal");
    File file(impl_->open(id)); const auto value = impl_->load(file.fd).view;
    if (!value.data.empty() && !value.data.starts_with("FJM1")) throw Conflict("cannot register Paxos or unknown history as a journal");
    Impl::Mutation mutation(*impl_);
    if (!journal_mark(file.fd)) {
        if (::fsetxattr(file.fd, "user.fha.journal", "1", 1, 0) < 0) io_error("persist journal kind");
        sync(file.fd);
    }
    impl_->index(id, value, true);
    mutation.commit();
}

Head FileReplica::head(const std::string& id) {
    if (off_owner(id)) [[unlikely]] return on_owner(id, [&] { return head(id); });
    valid_id(id); Impl::ChunkGuard lock(*impl_, id); impl_->available();
    return impl_->cached(id).head;
}

RangeView FileReplica::read_range(const std::string& id, std::uint64_t offset, std::uint64_t length) {
    if (off_owner(id)) [[unlikely]] return on_owner(id, [&] { return read_range(id, offset, length); });
    valid_id(id); Impl::ChunkGuard lock(*impl_, id); impl_->available();
    auto& cached = impl_->cached(id);
    if (offset > max_chunk_bytes) throw std::invalid_argument("metadata range offset too large");
    const auto count = offset < cached.head.length ? std::min(length, cached.head.length - offset) : 0;
    RangeView result{cached.head.capacity, cached.head.length, offset, cached.head.sealed, {}};
    result.data.resize(count);
    if (!count) return result;
    if (offset >= cached.range_offset && offset - cached.range_offset <= cached.range_size &&
        count <= cached.range_size - (offset - cached.range_offset)) {
        // cached() has just checked inode, size, mtime and ctime. Append-only
        // mutations retain this immutable prefix; replacement reloads clear it.
        std::memcpy(result.data.data(), cached.range.data() + offset - cached.range_offset, count);
        return result;
    }
    auto position = cached.anchors[offset / anchor_stride].physical;
    // Read adjacent frame header/payload/trailer in one bounded syscall. The
    // entire intersecting frame is still checksummed, including unrequested
    // payload bytes. Only a fully validated small range may enter the cache.
    struct Reader {
        int fd;
        std::uint64_t end, begin = 0, loaded = 0;
        std::array<char, 64 * 1024> buffer;
        Reader(int file, std::uint64_t length) : fd(file), end(length) {}
        std::string_view at(std::uint64_t offset, std::size_t size) {
            if (offset > end || size > end - offset || size > buffer.size()) throw Corrupt("invalid range read window");
            if (offset < begin || offset - begin > loaded || size > loaded - (offset - begin)) {
                begin = offset; loaded = std::min<std::uint64_t>(buffer.size(), end - offset);
                read_all(fd, offset, buffer.data(), loaded);
            }
            return {buffer.data() + offset - begin, size};
        }
    } reader{cached.file.fd, cached.disk_end};
    try {
        while (position < cached.disk_end) {
            const auto header = reader.at(position, frame_header_size);
            if (std::string_view(header.data(), 8) != frame_magic || get32(header.data() + 28) != crc32c(std::string_view(header.data(), 28)))
                throw Corrupt("invalid range frame header");
            const auto at = get64(header.data() + 8), size = get64(header.data() + 16);
            if (at > cached.head.length || size > cached.head.length - at || size > cached.disk_end - position - frame_header_size - frame_trailer_size)
                throw Corrupt("invalid range frame length");
            if (at >= offset + count) break;
            if (at + size > offset) {
                auto crc = crc32c(std::string_view(header.data(), 28));
                for (std::uint64_t copied = 0; copied < size;) {
                    const auto n = std::min<std::uint64_t>(reader.buffer.size(), size - copied);
                    const auto payload = reader.at(position + frame_header_size + copied, n);
                    crc = crc32c(payload, crc);
                    const auto begin = std::max(offset, at + copied), end = std::min(offset + count, at + copied + n);
                    if (begin < end) std::memcpy(result.data.data() + begin - offset, payload.data() + begin - at - copied, end - begin);
                    copied += n;
                }
                const auto trailer = reader.at(position + frame_header_size + size, frame_trailer_size);
                if (get32(trailer.data()) != crc || std::string_view(trailer.data() + 4, 4) != "DONE") throw Corrupt("invalid range frame checksum");
            }
            position += frame_header_size + size + frame_trailer_size;
        }
    } catch (...) { impl_->failed = true; throw; }
    if (count <= cached.range.size()) {
        std::memcpy(cached.range.data(), result.data.data(), count);
        cached.range_offset = offset; cached.range_size = count;
    }
    return result;
}

void FileReplica::write(const std::string& id, std::uint64_t offset, std::string_view data, bool seal) {
    if (off_owner(id)) [[unlikely]] return on_owner(id, [&] { return write(id, offset, data, seal); });
    valid_id(id);
    if (offset > max_chunk_bytes || data.size() > max_chunk_bytes || (!seal && data.empty())) {
        throw std::invalid_argument("invalid metadata write offset or length");
    }
    Impl::ChunkGuard lock(*impl_, id); impl_->available();
    auto& cached = impl_->cached(id);
    const auto state = cached.head;
    if (offset < state.length || state.sealed) {
        // Historical retries validate record boundaries and bytes. This cold
        // path may scan; normal conditional appends never read the old prefix.
        const Match match{offset, data, seal};
        if (impl_->load(cached.file.fd, &match).exact_retry) return;
        if (state.sealed && seal && data.empty() && offset == state.length) return;
        throw Conflict("metadata Chunk tail changed or sealed");
    }
    if (offset != state.length) throw Conflict("metadata Chunk tail changed");
    if (data.size() > state.capacity - offset) throw Conflict("metadata write exceeds Chunk capacity");
    std::array<char, frame_header_size> header{};
    std::memcpy(header.data(), frame_magic.data(), frame_magic.size());
    put64(header.data() + 8, offset); put64(header.data() + 16, data.size()); put32(header.data() + 24, seal ? 1 : 0);
    put32(header.data() + 28, crc32c(std::string_view(header.data(), 28)));
    std::array<char, frame_trailer_size> trailer{};
    put32(trailer.data(), crc32c(data, crc32c(std::string_view(header.data(), 28))));
    std::memcpy(trailer.data() + 4, "DONE", 4);
    auto space = reserve_disk(data.empty() ? 0 : data.size() + frame_header_size + frame_trailer_size);
    Impl::Mutation mutation(*impl_);
    // Preserve the frame and retry boundaries, while writing the complete
    // header/payload/trailer with one syscall in the normal (non-short) case.
    std::array<iovec, 3> vectors{{
        {header.data(), header.size()},
        {const_cast<char*>(data.data()), data.size()},
        {trailer.data(), trailer.size()}}};
    write_vectors(cached.file.fd, cached.disk_end, vectors);
    data_sync(cached.file.fd);
    // Publish only after durability. A failed syscall keeps the entire store
    // latched until restart, including all cached logical lengths.
    index_frame(cached.anchors, offset, data.size(), cached.disk_end);
    cached.disk_end += header.size() + data.size() + trailer.size();
    cached.head.length = offset + data.size(); cached.head.sealed = seal;
    if (offset == 0 && data.size() >= 4) std::copy_n(data.begin(), 4, cached.magic.begin());
    if (::fstat(cached.file.fd, &cached.stamp) < 0) io_error("stat durable metadata append");
    const auto magic = std::string_view(cached.magic.data(), cached.magic.size());
    if (magic == "FJM1" || (offset == 0 && data.empty() && journal_mark(cached.file.fd)))
        impl_->bucket(id).journals[metaspace::pg(id)][id] = cached.head;
    if (magic == "FHP1") impl_->bucket(id).roots[metaspace::pg(id)][id] = cached.head;
    mutation.commit();
}

void FileReplica::append_batch(const std::string& id, std::span<const Append> requests) {
    if (off_owner(id)) [[unlikely]] return on_owner(id, [&] { append_batch(id, requests); });
    valid_id(id);
    if (requests.empty() || requests.size() > 128) throw std::invalid_argument("journal group requires 1..128 requests");
    Impl::ChunkGuard lock(*impl_, id); impl_->available();
    auto& cached = impl_->cached(id);
    if (cached.head.sealed ||
        (std::string_view(cached.magic.data(), cached.magic.size()) != "FJM1" && !journal_mark(cached.file.fd)) || impl_->paxos_guard(id))
        throw Conflict("group append requires an open registered journal");
    auto end = cached.head.length;
    for (const auto& request : requests) {
        if (request.offset != end || request.data.empty() || request.data.size() > cached.head.capacity - end)
            throw Conflict("group append must be continuous and within capacity");
        end += request.data.size();
    }
    std::array<std::array<char, frame_header_size>, 128> headers{};
    std::array<std::array<char, frame_trailer_size>, 128> trailers{};
    std::array<iovec, 384> vectors;
    for (std::size_t i = 0; i < requests.size(); ++i) {
        const auto& r = requests[i]; auto& header = headers[i]; auto& trailer = trailers[i];
        std::memcpy(header.data(), frame_magic.data(), frame_magic.size());
        put64(header.data() + 8, r.offset); put64(header.data() + 16, r.data.size());
        put32(header.data() + 28, crc32c(std::string_view(header.data(), 28)));
        put32(trailer.data(), crc32c(r.data, crc32c(std::string_view(header.data(), 28))));
        std::memcpy(trailer.data() + 4, "DONE", 4);
        vectors[3 * i] = {header.data(), header.size()};
        vectors[3 * i + 1] = {const_cast<char*>(r.data.data()), r.data.size()};
        vectors[3 * i + 2] = {trailer.data(), trailer.size()};
    }
    auto space = reserve_disk(end - cached.head.length + requests.size() * (frame_header_size + frame_trailer_size));
    Impl::Mutation mutation(*impl_);
    write_vectors(cached.file.fd, cached.disk_end, std::span(vectors).first(requests.size() * 3));
    data_sync(cached.file.fd);
    for (const auto& r : requests) {
        index_frame(cached.anchors, r.offset, r.data.size(), cached.disk_end);
        cached.disk_end += frame_header_size + r.data.size() + frame_trailer_size;
    }
    if (!cached.head.length && requests.front().data.size() >= 4) std::copy_n(requests.front().data.begin(), 4, cached.magic.begin());
    cached.head.length = end;
    if (::fstat(cached.file.fd, &cached.stamp) < 0) io_error("stat durable journal group");
    impl_->bucket(id).journals[metaspace::pg(id)][id] = cached.head;
    mutation.commit();
}

std::vector<std::pair<std::string, Head>> FileReplica::journals(std::uint32_t pg, const std::string& after, unsigned limit) {
    if (!metaspace::contains(pg) || !limit || limit > 1024) throw std::invalid_argument("invalid journal inventory page");
    impl_->available();
    std::map<std::string, Head> merged;
    for (auto& bucket : impl_->buckets) {
        std::string owner_id;
        {
            std::lock_guard lock(bucket.mutex);
            const auto found = bucket.journals.find(pg);
            if (found == bucket.journals.end() || found->second.empty()) continue;
            owner_id = found->second.begin()->first;
        }
        on_owner(owner_id, [&] {
            Impl::PGRead gate(impl_->pg_slot(pg));
            std::lock_guard lock(bucket.mutex); impl_->available();
            const auto found = bucket.journals.find(pg);
            if (found == bucket.journals.end()) return;
            for (auto it = found->second.upper_bound(after); it != found->second.end(); ++it) {
                if (merged.size() == limit && it->first >= merged.rbegin()->first) break;
                if (impl_->journal_present(it->first)) merged.insert(*it);
                if (merged.size() > limit) merged.erase(std::prev(merged.end()));
            }
        });
    }
    impl_->available();
    return {merged.begin(), merged.end()};
}

View FileReplica::journal_snapshot(const std::string& id) {
    if (off_owner(id)) [[unlikely]] return on_owner(id, [&] { return journal_snapshot(id); });
    valid_id(id); Impl::ChunkGuard lock(*impl_, id); impl_->available();
    auto value = read(id);
    if (!value.sealed || (!value.data.starts_with("FJM1") && (!value.data.empty() || !journal_head(id)))) throw Conflict("repair source must be a sealed FHA journal, never a Paxos root");
    return value;
}

std::uint64_t FileReplica::seal_journal(const std::string& id) {
    if (off_owner(id)) [[unlikely]] return on_owner(id, [&] { return seal_journal(id); });
    valid_id(id); Impl::ChunkGuard lock(*impl_, id); impl_->available();
    // Conditional append fences a concurrent writer. Retry from inventory on
    // conflict; never guess a length and never close an untyped/Paxos Chunk.
    const auto value = journal_head(id);
    if (!value) throw NotFound("not a repairable FHA journal");
    write(id, value->length, {}, true);
    return value->length;
}

std::optional<Head> FileReplica::journal_head(const std::string& id) {
    if (off_owner(id)) [[unlikely]] return on_owner(id, [&] { return journal_head(id); });
    valid_id(id); Impl::ChunkGuard lock(*impl_, id); impl_->available();
    const auto pg = impl_->bucket(id).journals.find(metaspace::pg(id));
    if (pg == impl_->bucket(id).journals.end()) return std::nullopt;
    const auto item = pg->second.find(id);
    if (item == pg->second.end() || !impl_->journal_present(id)) return std::nullopt;
    return item->second;
}

void FileReplica::install_journal(const std::string& id, std::uint64_t capacity, std::string_view bytes) {
    install_closed(id, capacity, bytes, false);
}
void FileReplica::install_terminal(const std::string& id, std::uint64_t capacity, std::string_view bytes) {
    install_closed(id, capacity, bytes, true);
}
void FileReplica::install_closed(const std::string& id, std::uint64_t capacity, std::string_view bytes, bool terminal) {
    if (off_owner(id)) [[unlikely]] return on_owner(id, [&] { return install_closed(id, capacity, bytes, terminal); });
    valid_id(id); valid_capacity(capacity);
    if ((terminal ? !bytes.starts_with("FHP1") : (!bytes.empty() && !bytes.starts_with("FJM1"))) || bytes.size() > capacity) throw Conflict("repair payload is not an FHA journal");
    Impl::ChunkGuard lock(*impl_, id); impl_->available();
    if (impl_->is_retired(id)) throw Conflict("retired journal cannot be repaired");
    if (!terminal && impl_->paxos_guard(id)) throw Conflict("journal repair cannot replace a Paxos root");
    try {
        File old(impl_->open(id));
        const auto existing = impl_->load(old.fd).view;
        if (terminal) {
            if (journal_mark(old.fd) || (!existing.data.empty() && !existing.data.starts_with("FHP1")) || existing.capacity != capacity)
                throw Conflict("terminal repair conflicts with another Chunk type");
        } else if (!existing.sealed || (!existing.data.starts_with("FJM1") && (!existing.data.empty() || !journal_mark(old.fd))) || existing.capacity != capacity ||
            !bytes.starts_with(existing.data)) throw Conflict("journal repair would replace open, Paxos, longer or divergent history");
        if (existing.data == bytes && existing.sealed) {
            if (terminal) {
                Impl::Mutation mutation(*impl_);
                if (::fsetxattr(old.fd, "user.fha.paxos", "1", 1, 0) < 0) io_error("restore terminal Root kind");
                sync(old.fd); impl_->mark_paxos(id);
                impl_->bucket(id).roots[metaspace::pg(id)][id] = {capacity, true, bytes.size()};
                mutation.commit();
            }
            return;
        }
    } catch (const NotFound&) {}
    const auto directory = impl_->chunk_directory(id);
    const auto temporary = id + ".creating", destination = id + ".meta";
    auto space = reserve_disk(bytes.size() + 4096);
    // Reuse the crash-recoverable create staging suffix. Publication is atomic;
    // no partially installed logical stream is ever visible to FHA readers.
    Impl::Mutation mutation(*impl_);
    if (::unlinkat(directory, temporary.c_str(), 0) < 0 && errno != ENOENT) io_error("remove interrupted journal repair");
    File file(::openat(directory, temporary.c_str(), O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC | O_NOFOLLOW, 0600));
    if (file.fd < 0) io_error("create journal repair");
    if (::fsetxattr(file.fd, terminal ? "user.fha.paxos" : "user.fha.journal", "1", 1, 0) < 0) io_error("mark repaired metadata");
    std::array<char, file_header_size> header{};
    std::memcpy(header.data(), file_magic.data(), 8); put64(header.data() + 8, capacity);
    put32(header.data() + 16, crc32c(std::string_view(header.data(), 16)));
    std::array<char, frame_header_size> record{};
    std::memcpy(record.data(), frame_magic.data(), 8); put64(record.data() + 16, bytes.size()); put32(record.data() + 24, 1);
    put32(record.data() + 28, crc32c(std::string_view(record.data(), 28)));
    std::array<char, frame_trailer_size> trailer{};
    put32(trailer.data(), crc32c(bytes, crc32c(std::string_view(record.data(), 28)))); std::memcpy(trailer.data() + 4, "DONE", 4);
    write_all(file.fd, 0, view(header)); write_all(file.fd, header.size(), view(record));
    write_all(file.fd, header.size() + record.size(), bytes);
    write_all(file.fd, header.size() + record.size() + bytes.size(), view(trailer)); sync(file.fd);
    if (::renameat(directory, temporary.c_str(), directory, destination.c_str()) < 0) io_error("publish repaired journal");
    sync(directory);
    (terminal ? impl_->bucket(id).roots : impl_->bucket(id).journals)[metaspace::pg(id)][id] = {capacity, true, bytes.size()};
    if (terminal) impl_->mark_paxos(id);
    mutation.commit();
}
PGState FileReplica::pg_state(std::uint32_t pg) {
    if (!metaspace::contains(pg)) throw std::invalid_argument("invalid metadata PG");
    Impl::PGRead gate(impl_->pg_slot(pg)); impl_->available(); return impl_->pg_slot(pg).state;
}
void FileReplica::fence_pg(std::uint32_t pg, std::uint64_t expected, std::uint64_t token, unsigned mode, const std::vector<std::string>& endpoints, const std::map<std::string, std::string>& moved) {
    if (!metaspace::contains(pg) || !token || mode > 4) throw std::invalid_argument("invalid metadata PG fence");
    auto& slot = impl_->pg_slot(pg);
    if (Impl::PGRead::holds(&slot)) throw Conflict("cannot upgrade an in-flight Chunk operation to a PG fence");
    Impl::PGWrite gate(slot); impl_->available();
    auto& old = slot.state;
    if (!endpoints.empty() && (endpoints.size() != 5 || std::set<std::string>(endpoints.begin(), endpoints.end()).size() != 5)) throw std::invalid_argument("invalid metadata destination route");
    if (old.token == token && !endpoints.empty() && (old.endpoints != endpoints || old.moved != moved)) throw Conflict("PG recovery route changed for same token");
    if (old.token == token && old.mode == mode) return;
    if (token == old.token && !((old.mode == 4 && mode == 1) || ((old.mode == 1 || old.mode == 2) && mode == 0)))
        throw Conflict("invalid metadata PG fence transition");
    if (token > old.token && (mode == 0 || (old.mode != 0 && old.mode != 3)))
        throw Conflict("cannot supersede unfinished metadata PG recovery");
    if (old.epoch != expected || token < old.token || (token == old.token && old.mode == 0) ||
        (mode == 0 && (old.token != token || (old.mode != 1 && old.mode != 2)))) throw Conflict("stale metadata PG fence");
    const PGState next{mode == 0 ? token : old.epoch, token, mode, endpoints.empty() ? old.endpoints : endpoints, endpoints.empty() ? old.moved : moved};
    const auto name = "fence-" + std::to_string(pg), tmp = name + ".tmp";
    ::fstore::fha::v1::PGState message; message.set_epoch(next.epoch); message.set_token(next.token); message.set_mode(next.mode);
    for (const auto& endpoint : next.endpoints) message.add_endpoints(endpoint);
    for (const auto& [from, to] : next.moved) { auto* alias = message.add_aliases(); alias->set_from(from); alias->set_to(to); }
    const auto payload = message.SerializeAsString();
    if (payload.size() > 1024 * 1024 - 16) throw Conflict("metadata route history exceeds fence capacity");
    std::string bytes(16, '\0'); std::memcpy(bytes.data(), "FMETAPG2", 8);
    put32(bytes.data() + 8, payload.size()); put32(bytes.data() + 12, crc32c(payload)); bytes += payload;
    Impl::Mutation mutation(*impl_);
    File f(::openat(impl_->directory_fd.fd, tmp.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC | O_NOFOLLOW, 0600));
    if (f.fd < 0) io_error("write metadata fence");
    write_all(f.fd, 0, bytes); sync(f.fd);
    if (::renameat(impl_->directory_fd.fd, tmp.c_str(), impl_->directory_fd.fd, name.c_str()) < 0) io_error("publish metadata fence");
    sync(impl_->directory_fd.fd); old = next; mutation.commit();
}
void FileReplica::access(const std::string& id, std::uint64_t epoch, bool mutation, const std::function<void()>& operation, bool allocation) {
    if (off_owner(id)) [[unlikely]] return on_owner(id, [&] { return access(id, epoch, mutation, operation, allocation); });
    valid_id(id); Impl::ChunkGuard lock(*impl_, id); impl_->available();
    const auto& state = impl_->pg_slot(metaspace::pg(id)).state;
    if (state.epoch != epoch || state.mode == 3 || (mutation && state.mode != 0 && state.mode != 4)) throw Conflict("metadata PG route is stale or fenced");
    if (allocation && state.mode == 4 && !impl_->journal_present(id)) throw Conflict("metadata PG is draining new allocations");
    operation();
}
void FileReplica::recovery_access(const std::string& id, std::uint64_t token, const std::function<void()>& operation) {
    if (off_owner(id)) [[unlikely]] return on_owner(id, [&] { return recovery_access(id, token, operation); });
    valid_id(id); Impl::ChunkGuard lock(*impl_, id); impl_->available();
    const auto& state = impl_->pg_slot(metaspace::pg(id)).state;
    if (!token || state.token != token || (state.mode != 1 && state.mode != 2)) throw Conflict("metadata repair fence changed");
    operation();
}
std::vector<InventoryEntry> FileReplica::inventory(std::uint32_t pg, const std::string& after, unsigned limit) {
    if (!metaspace::contains(pg) || !limit || limit > 1024) throw std::invalid_argument("invalid metadata inventory");
    impl_->available();
    std::map<std::string, InventoryEntry> merged;
    for (auto& bucket : impl_->buckets) {
        std::string owner_id;
        {
            std::lock_guard lock(bucket.mutex);
            for (const auto* index : {&bucket.journals, &bucket.roots}) {
                const auto found = index->find(pg);
                if (found != index->end() && !found->second.empty()) { owner_id = found->second.begin()->first; break; }
            }
            if (owner_id.empty()) {
                const auto found = bucket.retired.find(pg);
                if (found != bucket.retired.end() && !found->second.empty()) owner_id = found->second.begin()->first;
            }
        }
        if (owner_id.empty()) continue;
        on_owner(owner_id, [&] {
            Impl::PGRead gate(impl_->pg_slot(pg));
            std::lock_guard lock(bucket.mutex); impl_->available();
            for (const auto* index : {&bucket.journals, &bucket.roots}) {
                auto found = index->find(pg); if (found == index->end()) continue;
                for (auto it = found->second.upper_bound(after); it != found->second.end(); ++it) {
                    if (merged.size() == limit && it->first >= merged.rbegin()->first) break;
                    if (impl_->journal_present(it->first)) merged.emplace(it->first, InventoryEntry{it->first, it->second.capacity, it->second.length, it->second.sealed, index == &bucket.roots});
                    if (merged.size() > limit) merged.erase(std::prev(merged.end()));
                }
            }
            const auto found = bucket.retired.find(pg);
            if (found == bucket.retired.end()) return;
            for (auto it = found->second.upper_bound(after); it != found->second.end(); ++it) {
                if (merged.size() == limit && it->first >= merged.rbegin()->first) break;
                merged[it->first] = {it->first, 0, 0, true, false, true};
                if (merged.size() > limit) merged.erase(std::prev(merged.end()));
            }
        });
    }
    impl_->available();
    std::vector<InventoryEntry> result; result.reserve(merged.size());
    for (auto& [id, value] : merged) { (void)id; result.push_back(std::move(value)); } return result;
}

bool FileReplica::journal_retired(const std::string& id) {
    if (off_owner(id)) [[unlikely]] return on_owner(id, [&] { return journal_retired(id); });
    valid_id(id); Impl::ChunkGuard lock(*impl_, id); impl_->available(); return impl_->is_retired(id);
}
void FileReplica::retire_journal(const std::string& id) {
    if (off_owner(id)) [[unlikely]] return on_owner(id, [&] { return retire_journal(id); });
    valid_id(id); Impl::ChunkGuard lock(*impl_, id); impl_->available();
    if (impl_->is_retired(id)) return;
    if (impl_->paxos_guard(id)) throw Conflict("Paxos history cannot be garbage collected");
    try {
        File file(impl_->open(id));
        const auto head = impl_->load(file.fd, nullptr, true);
        std::array<char, 4> magic{};
        if (head.logical_length >= 4) read_all(file.fd, file_header_size + frame_header_size, magic.data(), 4);
        if (!journal_mark(file.fd) && std::string_view(magic.data(), 4) != "FJM1") throw Conflict("only FHA journals may be retired");
        if (kind_mark(file.fd, "user.fha.paxos")) throw Conflict("Paxos history cannot be retired");
    } catch (const NotFound&) {} // Persist absence too, preventing late recreation/repair.
    const auto stamp = std::max<std::uint64_t>(1, std::chrono::duration_cast<std::chrono::seconds>(std::chrono::system_clock::now().time_since_epoch()).count());
    std::array<char, 16> header{}; std::memcpy(header.data(), "FGC1", 4); put32(header.data() + 4, id.size()); put64(header.data() + 8, stamp);
    std::array<char, 4> crc{}; put32(crc.data(), crc32c(id, crc32c(view(header))));
    Impl::Mutation mutation(*impl_);
    {
        std::lock_guard ledger(impl_->retirement_mutex); impl_->available();
        Impl::Mutation ledger_mutation(*impl_);
        write_all(impl_->retirement_log.fd, impl_->retirement_end, view(header));
        write_all(impl_->retirement_log.fd, impl_->retirement_end + header.size(), id);
        write_all(impl_->retirement_log.fd, impl_->retirement_end + header.size() + id.size(), view(crc));
        sync(impl_->retirement_log.fd); impl_->retirement_end += 20 + id.size();
        ledger_mutation.commit();
    }
    impl_->bucket(id).retired[metaspace::pg(id)].emplace(id, stamp); impl_->trash(id);
    impl_->bucket(id).journals[metaspace::pg(id)].erase(id); mutation.commit();
}
unsigned FileReplica::collect_trash(std::uint64_t now, unsigned budget, const std::function<bool(std::uint64_t)>& admit) {
    if (!budget || budget > 1024) throw std::invalid_argument("invalid trash batch");
    std::lock_guard collector(impl_->collector_mutex);
    unsigned removed = 0, work = 0, visited = 0;
    // Bounded cursor over buckets and PGs. No foreground lock is held while
    // waiting for background traffic admission; empty buckets consume no budget.
    while (work < budget && visited < metadata_bucket_count) {
        auto& bucket = impl_->buckets[impl_->trash_bucket];
        std::string id; std::uint64_t stamp = 0, size = 0;
        {
            std::lock_guard lock(bucket.mutex); impl_->available();
            auto pg = bucket.retired.lower_bound(bucket.trash_pg);
            while (pg != bucket.retired.end()) {
                auto it = pg->first == bucket.trash_pg ? pg->second.upper_bound(bucket.trash_cursor) : pg->second.begin();
                if (it != pg->second.end()) {
                    bucket.trash_pg = pg->first; bucket.trash_cursor = it->first;
                    id = it->first; stamp = it->second; break;
                }
                ++pg;
            }
            if (id.empty()) {
                bucket.trash_pg = metaspace::pg_begin; bucket.trash_cursor.clear();
                impl_->trash_bucket = (impl_->trash_bucket + 1) % metadata_bucket_count; ++visited;
                continue;
            }
            ++work;
        }
        if (now < stamp || now - stamp < 24 * 3600) continue;
        const bool present = on_owner(id, [&] {
            Impl::ChunkGuard lock(*impl_, id); impl_->available();
            struct stat st{};
            if (::fstatat(impl_->chunk_directory(id), (id + ".trash").c_str(), &st, AT_SYMLINK_NOFOLLOW) < 0) {
                if (errno == ENOENT) return false;
                io_error("stat retired journal");
            }
            if (!S_ISREG(st.st_mode) || st.st_nlink != 1) throw Corrupt("invalid metadata trash file");
            size = st.st_size;
            return true;
        });
        if (!present) continue;
        if (admit && !admit(size)) {
            // Retry this entry on the next sweep, rather than losing admission.
            std::lock_guard lock(bucket.mutex);
            bucket.trash_cursor.clear(); break;
        }
        on_owner(id, [&] {
            Impl::ChunkGuard lock(*impl_, id); impl_->available();
            const auto directory = impl_->chunk_directory(id);
            Impl::Mutation mutation(*impl_);
            if (::unlinkat(directory, (id + ".trash").c_str(), 0) < 0 && errno != ENOENT) io_error("delete metadata trash");
            sync(directory); mutation.commit(); ++removed;
        });
    }
    return removed;
}

View FileReplica::repair_snapshot(const std::string& id, bool terminal) {
    if (off_owner(id)) [[unlikely]] return on_owner(id, [&] { return repair_snapshot(id, terminal); });
    if (!terminal) return journal_snapshot(id);
    const auto value = read(id);
    if (!value.sealed || !value.data.starts_with("FHP1")) throw Conflict("Paxos repair requires terminal archive");
    return value;
}
} // namespace chunkstore::fha
