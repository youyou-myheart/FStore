#include "fserver/chunk_store.hpp"
#include "common/metaspace.hpp"
#include "common/chunk_id.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <cerrno>
#include <charconv>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <climits>
#include <fcntl.h>
#include <limits>
#include <mutex>
#include <shared_mutex>
#include <sys/file.h>
#include <sys/stat.h>
#include <sys/uio.h>
#include <sys/xattr.h>
#include <system_error>
#include <thread>
#include <unistd.h>
#include <unordered_map>
#include <vector>

namespace chunkstore {
namespace {

namespace fs = std::filesystem;

[[noreturn]] void system_failure(const char* operation, int error = errno) {
    throw std::system_error(error, std::generic_category(), operation);
}

class File {
public:
    File() = default;
    explicit File(int fd) : fd_(fd) {}
    ~File() {
        if (fd_ >= 0) {
            ::close(fd_);
        }
    }
    File(const File&) = delete;
    File& operator=(const File&) = delete;

    int get() const { return fd_; }
    void swap(File& other) noexcept { std::swap(fd_, other.fd_); }

    void open(const fs::path& path, int flags) {
        do {
            fd_ = ::open(path.c_str(), flags | O_CLOEXEC | O_NOFOLLOW, 0600);
        } while (fd_ < 0 && errno == EINTR);
        if (fd_ < 0) {
            system_failure("open");
        }
    }

private:
    int fd_ = -1;
};

void sync_file(int fd, bool data_only) {
    int result;
    do {
        result = data_only ? ::fdatasync(fd) : ::fsync(fd);
    } while (result < 0 && errno == EINTR);
    if (result < 0) {
        system_failure(data_only ? "fdatasync" : "fsync");
    }
}

void sync_directory(const fs::path& path) {
    File directory;
    directory.open(path, O_RDONLY | O_DIRECTORY);
    sync_file(directory.get(), false);
}

constexpr std::string_view hex = "0123456789abcdef";
constexpr auto max_offset = static_cast<std::uint64_t>(std::numeric_limits<off_t>::max());
constexpr char capacity_attribute[] = "user.chunkstore.capacity";

using namespace std::chrono_literals;

std::uint64_t unix_nanoseconds() {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
}

constexpr auto retention_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(24h).count();

bool expired(std::uint64_t timestamp, std::uint64_t now) {
    return now >= timestamp && now - timestamp >= retention_ns;
}

bool expired_entry(std::string_view name, std::string_view shard, std::uint64_t now) {
    const auto suffix = name.rfind('.');
    const auto separator = name.find('.');
    if (suffix == name.npos || (name.substr(suffix) != ".open" && name.substr(suffix) != ".frozen") ||
        separator == name.npos || suffix <= separator + 1 || !name.starts_with(shard) ||
        !valid_storage_chunk_id(name.substr(0, separator))) {
        return false;
    }
    std::uint64_t timestamp = 0;
    const char* end = name.data() + suffix;
    const auto parsed = std::from_chars(name.data() + separator + 1, end, timestamp);
    return parsed.ec == std::errc{} && parsed.ptr == end && timestamp != 0 && expired(timestamp, now);
}

void purge_shard(const fs::path& directory, std::string_view shard, std::uint64_t now,
                 std::stop_token stop, TrafficLimiter& traffic, OwnerBound& owner) {
    const auto trash = directory / ".trash";
    if (!fs::is_directory(fs::symlink_status(trash))) {
        return;
    }
    for (const auto& entry : fs::directory_iterator(trash)) {
        if (stop.stop_requested()) break;
        const auto name = entry.path().filename().native();
        if (!expired_entry(name, shard, now)) continue;
        const std::string_view id(name.data(), name.find('.'));
        const auto size = owner.on_owner(id, [&]() -> std::optional<std::uint64_t> {
            struct stat info{};
            if (::lstat(entry.path().c_str(), &info) < 0) {
                if (errno != ENOENT) std::perror("stat expired chunk");
                return std::nullopt;
            }
            if (!S_ISREG(info.st_mode)) return std::nullopt;
            return info.st_size;
        });
        if (!size) continue;
        if (!traffic.acquire(TrafficLane::Trash, *size, stop)) break;
        owner.on_owner(id, [&] {
            if (::unlink(entry.path().c_str()) == 0) sync_directory(trash);
            else if (errno != ENOENT) std::perror("unlink expired chunk");
        });
    }
}

std::uint64_t load_capacity(int fd) {
    std::array<char, 20> value;
    const auto count = ::fgetxattr(fd, capacity_attribute, value.data(), value.size());
    if (count < 0) {
        if (errno == ENODATA) {
            return 0; // Legacy chunk awaiting an explicit capacity.
        }
        system_failure("read chunk capacity");
    }
    std::uint64_t capacity = 0;
    const auto end = value.data() + count;
    const auto result = std::from_chars(value.data(), end, capacity);
    if (result.ec != std::errc{} || result.ptr != end || capacity == 0 || capacity > max_offset) {
        system_failure("invalid chunk capacity", EIO);
    }
    return capacity;
}

void save_capacity(int fd, std::uint64_t capacity) {
    const auto value = std::to_string(capacity);
    if (::fsetxattr(fd, capacity_attribute, value.data(), value.size(), XATTR_CREATE) != 0) {
        system_failure("write chunk capacity");
    }
}

// A read pins one inode and a length published after data sync. Retirement
// invalidates cached weak handles without closing an fd beneath an active pread.
struct ReadVersion {
    static constexpr auto retired = UINT64_MAX;
    File file;
    std::atomic<std::uint64_t> length{0};
    std::atomic<State> state{State::Open};
};

struct Chunk {
    Chunk(const fs::path& root, std::string_view id)
        : directory(root / id.substr(0, 2)),
          open_path(directory / (std::string(id) + ".open")),
          frozen_path(directory / (std::string(id) + ".frozen")) {}

    bool load() {
        struct stat open_info{}, frozen_info{};
        const bool open_exists = inspect(open_path, open_info);
        const bool frozen_exists = inspect(frozen_path, frozen_info);
        if (open_exists && frozen_exists) {
            system_failure("conflicting chunk files", EIO);
        }
        if (!open_exists && !frozen_exists) {
            return false;
        }

        state = frozen_exists ? State::Frozen : State::Open;
        auto next = std::make_shared<ReadVersion>();
        auto& file = next->file;
        file.open(frozen_exists ? frozen_path : open_path, frozen_exists ? O_RDONLY : O_RDWR);
        if (frozen_exists) state = load_closed_state(file.get());
        capacity = load_capacity(file.get());
        const auto size = static_cast<std::uint64_t>(frozen_exists ? frozen_info.st_size : open_info.st_size);
        if (capacity != 0 && size > capacity) {
            system_failure("chunk length exceeds stored capacity", EIO);
        }
        if (open_exists || capacity != 0) {
            // A process restart can leave an earlier failed append in page cache.
            // Sync the capacity too if a legacy registration was interrupted.
            sync_file(file.get(), false);
        }
        publish(std::move(next), size);
        return true;
    }

    void retire() {
        if (version) version->length.store(ReadVersion::retired, std::memory_order_release);
        version.reset();
    }

    void publish(std::shared_ptr<ReadVersion> next, std::uint64_t length) {
        next->state.store(state, std::memory_order_relaxed);
        next->length.store(length, std::memory_order_release);
        version = std::move(next);
    }

    void check_writable() const {
        if (write_failed) {
            throw WriteUnavailable("reopen the store after a chunk write or sync failure");
        }
    }

    void check_repair_target() const {
        // A new index entry also starts in Open state, before it owns a file.
        if (state == State::Open && (version || write_failed)) {
            throw RepairConflict("cannot repair an open destination chunk");
        }
    }

    void check_appendable() const {
        check_writable();
        if (!version) {
            system_failure("chunk not found", ENOENT);
        }
        if (state == State::Frozen) {
            throw ChunkFrozen("chunk is frozen");
        }
        if (state == State::Sealed) {
            throw ChunkSealed("chunk was sealed for PG repair");
        }
        if (capacity == 0) {
            throw WriteUnavailable("register a capacity with create_chunk before appending");
        }
    }

    fs::path directory;
    fs::path open_path;
    fs::path frozen_path;
    std::shared_ptr<ReadVersion> version; // accessed under writer after cold loading
    std::mutex writer;
    State state = State::Open;
    bool write_failed = false;
    std::uint64_t capacity = 0;

private:
    static bool inspect(const fs::path& path, struct stat& info) {
        if (::lstat(path.c_str(), &info) == 0) {
            if (!S_ISREG(info.st_mode)) {
                system_failure("chunk path is not a regular file", EIO);
            }
            return true;
        }
        if (errno != ENOENT) {
            system_failure("lstat");
        }
        return false;
    }
};

std::size_t checked_read(std::uint64_t length, std::uint64_t offset, std::size_t size) {
    if (offset > length || size > length - offset) {
        throw std::out_of_range("read range exceeds published chunk length");
    }
    return size;
}

void read_exact(int fd, std::uint64_t offset, std::span<char> output) {
    while (!output.empty()) {
        const auto count = ::pread(fd, output.data(),
                                   std::min(output.size(), static_cast<std::size_t>(SSIZE_MAX)),
                                   static_cast<off_t>(offset));
        if (count < 0 && errno == EINTR) {
            continue;
        }
        if (count < 0) {
            system_failure("pread");
        }
        if (count == 0) {
            system_failure("unexpected end of chunk", EIO);
        }
        output = output.subspan(count);
        offset += count;
    }
}

} // namespace

struct ChunkStore::Impl {
    Impl(const fs::path& directory, std::uint64_t rate, AppendSync sync, std::shared_ptr<TrafficLimiter> shared)
        : root(fs::canonical(directory)), append_sync(sync), traffic(shared ? std::move(shared) : std::make_shared<TrafficLimiter>(rate)) {
        if (sync != AppendSync::Always && sync != AppendSync::None) {
            throw std::invalid_argument("invalid append sync policy");
        }
        root_file.open(root, O_RDONLY | O_DIRECTORY);
        if (::flock(root_file.get(), LOCK_EX | LOCK_NB) < 0) {
            system_failure("lock storage directory");
        }
        inventory = std::make_unique<PGInventory>(root);
        // Persist a rename or directory creation left visible after a sync error.
        for (const auto& entry : fs::directory_iterator(root)) {
            const auto name = entry.path().filename().native();
            if (name.size() == 2 && name.find_first_not_of(hex) == std::string::npos) {
                const auto trash = entry.path() / ".trash";
                if (fs::is_directory(fs::symlink_status(trash))) {
                    sync_directory(trash);
                }
                sync_directory(entry.path());
            }
        }
        sync_file(root_file.get(), false);
    }

    void start_cleaner(ChunkStore& owner) {
        cleaner = std::jthread([&owner](std::stop_token stop) {
            std::mutex mutex;
            std::condition_variable_any timer;
            std::unique_lock lock(mutex);
            while (!stop.stop_requested()) {
                try { owner.collect_trash(unix_nanoseconds(), stop); }
                catch (const std::system_error& e) { std::fprintf(stderr, "trash scan: %s\n", e.what()); }
                timer.wait_for(lock, stop, 1min, [] { return false; });
            }
        });
    }

    std::shared_ptr<Chunk> find(std::string_view id, bool create = false, bool repair = false) {
        if (!valid_storage_chunk_id(id)) {
            throw std::invalid_argument("chunk ID must be 30 lowercase hex digits (legacy 24/32-digit IDs are also accepted)");
        }
        if (id.size() == 30 && ChunkId::parse(id).space_id == metaspace::space_id)
            throw std::invalid_argument("metaspace is reserved for FHA storage RPCs");
        auto& index = index_for(id);
        {
            std::shared_lock lock(index.mutex);
            const auto found = index.chunks.find(id);
            if (found != index.chunks.end()) {
                return found->second;
            }
        }

        // Directory prefixes are sequence high bits: most early IDs start
        // with 00. Stripe cold loads by the entire ID, not that disk prefix.
        std::lock_guard loading(load_mutexes[Hash{}(id) % load_mutexes.size()]);
        {
            std::shared_lock lock(index.mutex);
            const auto found = index.chunks.find(id);
            if (found != index.chunks.end()) {
                return found->second;
            }
        }
        auto chunk = std::make_shared<Chunk>(root, id);
        try {
            if (!chunk->load() && !create) {
                system_failure("chunk not found", ENOENT);
            }
        } catch (const std::system_error&) {
            if (!repair || fs::exists(chunk->open_path) ||
                !fs::is_regular_file(fs::symlink_status(chunk->frozen_path))) {
                throw;
            }
            // Keep a damaged frozen file inaccessible until replacement is complete.
            chunk->state = State::Frozen;
            chunk->write_failed = true;
        }
        std::unique_lock lock(index.mutex);
        return index.chunks.emplace(std::string(id), std::move(chunk)).first->second;
    }

    void ensure_shard(std::string_view id, const fs::path& directory) {
        auto& initialized = shards[hex.find(id[0]) * 16 + hex.find(id[1])];
        std::call_once(initialized, [&] {
            fs::create_directory(directory);
            sync_file(root_file.get(), false);
        });
    }

    struct Hash {
        using is_transparent = void;
        std::size_t operator()(std::string_view id) const {
            return std::hash<std::string_view>{}(id);
        }
    };

    fs::path root;
    const AppendSync append_sync;
    std::unique_ptr<PGInventory> inventory;
    File root_file;
    std::array<std::once_flag, 256> shards;
    std::array<std::mutex, 256> load_mutexes;
    struct alignas(64) Index {
        std::shared_mutex mutex;
        std::unordered_map<std::string, std::shared_ptr<Chunk>, Hash, std::equal_to<>> chunks;
    };
    std::array<Index, 64> indices;
    Index& index_for(std::string_view id) { return indices[Hash{}(id) % indices.size()]; }

    struct PinnedRead {
        std::shared_ptr<ReadVersion> version;
        std::uint64_t length;
        State state;
    };

    PinnedRead pin_read(std::string_view id) {
        struct CacheEntry {
            const Impl* owner = nullptr;
            std::string id;
            std::weak_ptr<ReadVersion> version;
        };
        thread_local std::array<CacheEntry, 8> cache;
        auto& entry = cache[Hash{}(id) % cache.size()];
        if (entry.owner == this && entry.id == id) {
            if (auto version = entry.version.lock()) {
                const auto state = version->state.load(std::memory_order_acquire);
                auto length = version->length.load(std::memory_order_acquire);
                if (length != ReadVersion::retired) return {std::move(version), length, state};
            }
        }
        auto chunk = find(id);
        std::lock_guard lock(chunk->writer);
        if (!chunk->version) system_failure("chunk not found", ENOENT);
        entry.id = id;
        entry.owner = this;
        entry.version = chunk->version;
        return {chunk->version, chunk->version->length.load(std::memory_order_relaxed),
                chunk->version->state.load(std::memory_order_acquire)};
    }
    std::shared_ptr<TrafficLimiter> traffic;
    std::mutex collector_mutex;
    std::jthread cleaner;
};

ChunkStore::ChunkStore(const fs::path& directory, std::uint64_t rate, AppendSync append_sync, std::shared_ptr<TrafficLimiter> shared)
    : impl_(std::make_unique<Impl>(directory, rate, append_sync, std::move(shared))) { impl_->start_cleaner(*this); }

TrafficLimiter& ChunkStore::traffic() { return *impl_->traffic; }
PGInventory& ChunkStore::inventory() { return *impl_->inventory; }
ChunkStore::~ChunkStore() { stop_background(); }
void ChunkStore::stop_background() {
    impl_->cleaner.request_stop();
    if (impl_->cleaner.joinable()) impl_->cleaner.join();
}
void ChunkStore::bind_owner(ChunkOwner* owner) {
    stop_background();
    OwnerBound::bind_owner(owner);
    if (owner) impl_->start_cleaner(*this);
}

void ChunkStore::collect_trash(std::uint64_t now_ns, std::stop_token stop) {
    std::lock_guard collector(impl_->collector_mutex);
    for (const auto& entry : fs::directory_iterator(impl_->root)) {
        if (stop.stop_requested()) break;
        const auto shard = entry.path().filename().native();
        if (shard.size() == 2 && shard.find_first_not_of(hex) == shard.npos &&
            fs::is_directory(entry.symlink_status())) {
            try { purge_shard(entry.path(), shard, now_ns, stop, *impl_->traffic, *this); }
            catch (const std::system_error& e) { std::fprintf(stderr, "trash cleanup: %s\n", e.what()); }
        }
    }
}

ReplicaInfo ChunkStore::inspect_chunk(std::string_view id, std::uint64_t epoch) {
    if (off_owner(id)) [[unlikely]] return on_owner(id, [&] { return inspect_chunk(id, epoch); });
    auto guard = impl_->inventory->guard(id, epoch, PGAccess::Read);
    const auto base = impl_->root / id.substr(0, 2) / std::string(id);
    // Inventory probes must not populate the permanently open Chunk cache.
    int fd = ::open((base.string() + ".frozen").c_str(), O_RDONLY | O_CLOEXEC | O_NOFOLLOW);
    bool closed = fd >= 0;
    if (fd < 0 && errno == ENOENT) fd = ::open((base.string() + ".open").c_str(), O_RDONLY | O_CLOEXEC | O_NOFOLLOW);
    if (fd < 0) system_failure("inspect Chunk");
    File inspected(fd);
    struct stat info{};
    if (::fstat(fd, &info) < 0) system_failure("stat Chunk");
    if (!S_ISREG(info.st_mode)) throw RepairConflict("inventory path is not a regular file");
    return {static_cast<std::uint64_t>(info.st_size), load_capacity(fd), closed ? load_closed_state(fd) : State::Open};
}

int ChunkStore::open_snapshot(std::string_view id, ReplicaInfo& info, std::uint64_t epoch, std::uint64_t recovery_token, bool require_closed) {
    if (off_owner(id)) [[unlikely]] return on_owner(id, [&] { return open_snapshot(id, info, epoch, recovery_token, require_closed); });
    if (!require_closed && !recovery_token) throw RepairConflict("open snapshot requires a PG recovery fence");
    auto pg_guard = impl_->inventory->guard(id, epoch, PGAccess::Snapshot, recovery_token);
    const auto handle = impl_->find(id);
    auto& chunk = *handle;
    std::lock_guard lock(chunk.writer);
    chunk.check_writable();
    if (!chunk.version) {
        system_failure("chunk not found", ENOENT);
    }
    if (require_closed && !is_closed(chunk.state)) {
        throw RepairConflict("source chunk must be frozen or sealed before repair");
    }
    if (chunk.capacity == 0) {
        throw RepairConflict("register source capacity before repair");
    }
    info = {chunk.version->length.load(), chunk.capacity, chunk.state};
    const int fd = ::fcntl(chunk.version->file.get(), F_DUPFD_CLOEXEC, 0);
    if (fd < 0) {
        system_failure("duplicate snapshot file");
    }
    return fd;
}

int ChunkStore::open_repair_file(std::string_view id, std::uint64_t epoch, std::uint64_t recovery_token) {
    if (off_owner(id)) [[unlikely]] return on_owner(id, [&] { return open_repair_file(id, epoch, recovery_token); });
    auto pg_guard = impl_->inventory->guard(id, epoch, PGAccess::Repair, recovery_token);
    const auto handle = impl_->find(id, true, true);
    auto& chunk = *handle;
    {
        std::lock_guard lock(chunk.writer);
        chunk.check_repair_target();
    }
    const auto shard = impl_->root / id.substr(0, 2);
    impl_->ensure_shard(id, shard);
    const int fd = ::open(shard.c_str(), O_TMPFILE | O_RDWR | O_CLOEXEC, 0600);
    if (fd < 0) {
        system_failure("open unnamed repair file");
    }
    return fd;
}

void ChunkStore::install_replica(std::string_view id, int fd, const ReplicaInfo& info, std::uint64_t epoch, std::uint64_t recovery_token, bool extend_only) {
    if (off_owner(id)) [[unlikely]] return on_owner(id, [&] { return install_replica(id, fd, info, epoch, recovery_token, extend_only); });
    auto pg_guard = impl_->inventory->guard(id, epoch, PGAccess::Repair, recovery_token);
    if (!is_closed(info.state)) {
        throw RepairConflict("only frozen or sealed replicas can be installed");
    }
    struct stat statbuf{};
    if (::fstat(fd, &statbuf) < 0) {
        system_failure("stat repair file");
    }
    if (info.capacity == 0 || info.capacity > max_offset || info.length > info.capacity ||
        info.length != static_cast<std::uint64_t>(statbuf.st_size)) {
        throw std::invalid_argument("invalid repair file size or capacity");
    }
    save_capacity(fd, info.capacity);
    save_closed_state(fd, info.state);
    sync_file(fd, false);
    const auto handle = impl_->find(id, true, true);
    auto& chunk = *handle;
    std::lock_guard lock(chunk.writer);
    // CreateChunk may have published an OPEN file while blocks were in flight.
    chunk.check_repair_target();

    if (extend_only) {
        if (chunk.version) {
            const auto length = chunk.version->length.load();
            if (chunk.capacity != info.capacity || length > info.length) throw RepairConflict("automatic repair would truncate a replica or change its capacity");
            std::array<char, 65536> before{}, after{};
            for (std::uint64_t offset = 0; offset < length;) {
                const auto size = std::min<std::uint64_t>(before.size(), length - offset);
                auto read_exact = [&](int source, char* out) {
                    std::size_t done = 0;
                    while (done < size) {
                        const auto n = ::pread(source, out + done, size - done, offset + done);
                        if (n < 0 && errno == EINTR) continue;
                        if (n <= 0) system_failure("compare repair prefix", n == 0 ? EIO : errno);
                        done += n;
                    }
                };
                read_exact(chunk.version->file.get(), before.data()); read_exact(fd, after.data());
                if (!std::equal(before.begin(), before.begin() + size, after.begin())) throw RepairConflict("automatic repair found divergent prefixes");
                offset += size;
            }
        } else {
            const auto trash = chunk.directory / ".trash";
            if (fs::exists(trash)) for (const auto& entry : fs::directory_iterator(trash)) {
                if (entry.path().filename().string().starts_with(std::string(id) + "."))
                    throw RepairConflict("automatic repair must not resurrect a deleted Chunk");
            }
        }
    }

    auto next = std::make_shared<ReadVersion>();
    File replacement(::fcntl(fd, F_DUPFD_CLOEXEC, 0));
    if (replacement.get() < 0) {
        system_failure("duplicate repair file");
    }
    auto staging = chunk.open_path;
    staging.replace_extension(".installing");
    const auto source = "/proc/self/fd/" + std::to_string(fd);
    if (::unlink(staging.c_str()) < 0 && errno != ENOENT) {
        system_failure("remove interrupted replica installation");
    }
    if (::linkat(AT_FDCWD, source.c_str(), AT_FDCWD, staging.c_str(), AT_SYMLINK_FOLLOW) < 0) {
        system_failure("link staged replica");
    }
    if (::rename(staging.c_str(), chunk.frozen_path.c_str()) < 0) {
        const int error = errno;
        ::unlink(staging.c_str());
        system_failure("publish replica", error);
    }
    impl_->inventory->update(id, info.state);
    next->file.swap(replacement);
    chunk.retire();
    chunk.capacity = info.capacity;
    chunk.state = info.state;
    chunk.write_failed = true;
    sync_directory(chunk.directory);
    chunk.write_failed = false;
    chunk.publish(std::move(next), info.length);
}

State ChunkStore::create_chunk(std::string_view id, std::uint64_t capacity, std::uint64_t epoch) {
    if (off_owner(id)) [[unlikely]] return on_owner(id, [&] { return create_chunk(id, capacity, epoch); });
    auto pg_guard = impl_->inventory->guard(id, epoch, PGAccess::Namespace);
    if (capacity == 0 || capacity > max_offset) {
        throw std::invalid_argument("capacity must be between 1 and the maximum file offset");
    }
    const auto handle = impl_->find(id, true);
    auto& chunk = *handle;
    std::lock_guard lock(chunk.writer);
    chunk.check_writable();
    if (chunk.version) {
        if (chunk.capacity != 0) {
            if (chunk.capacity != capacity) {
                throw CapacityMismatch("chunk already has a different capacity");
            }
            return chunk.state;
        }
        if (capacity < chunk.version->length.load(std::memory_order_relaxed)) {
            throw CapacityMismatch("capacity is smaller than the existing chunk length");
        }
        chunk.write_failed = true;
        save_capacity(chunk.version->file.get(), capacity);
        sync_file(chunk.version->file.get(), false);
        chunk.capacity = capacity;
        chunk.write_failed = false;
        return chunk.state;
    }

    auto space = reserve_disk(4096);
    impl_->ensure_shard(id, chunk.directory);
    auto staging = chunk.open_path;
    staging.replace_extension(".creating");
    if (::unlink(staging.c_str()) != 0 && errno != ENOENT) {
        system_failure("remove interrupted chunk creation");
    }
    auto next = std::make_shared<ReadVersion>();
    auto& file = next->file;
    file.open(staging, O_CREAT | O_EXCL | O_RDWR);
    try {
        save_capacity(file.get(), capacity);
        sync_file(file.get(), false);
        if (::rename(staging.c_str(), chunk.open_path.c_str()) != 0) {
            system_failure("publish chunk");
        }
    } catch (...) {
        ::unlink(staging.c_str());
        throw;
    }
    impl_->inventory->update(id, State::Open);
    chunk.capacity = capacity;
    chunk.write_failed = true;
    sync_directory(chunk.directory);
    chunk.write_failed = false;
    chunk.publish(std::move(next), 0);
    return State::Open;
}

AppendResult ChunkStore::append(std::string_view id, std::string_view data, std::uint64_t epoch) {
    if (off_owner(id)) [[unlikely]] return on_owner(id, [&] { return append(id, data, epoch); });
    return append_batch(id, std::span(&data, 1), epoch);
}

AppendResult ChunkStore::append_batch(std::string_view id,
                                     std::span<const std::string_view> buffers, std::uint64_t epoch) {
    if (off_owner(id)) [[unlikely]] return on_owner(id, [&] { return append_batch(id, buffers, epoch); });
    AppendGroupItem request{buffers, std::nullopt};
    append_group(id, std::span(&request, 1), epoch);
    if (!request.result) {
        throw ChunkFull("append exceeds chunk capacity");
    }
    return *request.result;
}

AppendWindow ChunkStore::append_window(std::string_view id, std::uint64_t epoch) {
    if (off_owner(id)) [[unlikely]] return on_owner(id, [&] { return append_window(id, epoch); });
    auto pg_guard = impl_->inventory->guard(id, epoch, PGAccess::Append);
    const auto handle = impl_->find(id);
    auto& chunk = *handle;
    std::lock_guard lock(chunk.writer);
    chunk.check_appendable();
    return {chunk.version->length.load(std::memory_order_relaxed), chunk.capacity};
}

void ChunkStore::append_group(std::string_view id, std::span<AppendGroupItem> requests, std::uint64_t epoch) {
    if (off_owner(id)) [[unlikely]] return on_owner(id, [&] { return append_group(id, requests, epoch); });
    auto pg_guard = impl_->inventory->guard(id, epoch, PGAccess::Append);
    const auto handle = impl_->find(id);
    auto& chunk = *handle;
    std::lock_guard lock(chunk.writer);
    chunk.check_appendable();
    const auto offset = chunk.version->length.load(std::memory_order_relaxed);
    auto end = offset;
    for (auto& request : requests) {
        auto next = end;
        request.result.reset();
        // Validate a whole request before advancing the shared offset.
        std::size_t checked = 0;
        for (const auto buffer : request.buffers) {
            if (buffer.size() > chunk.capacity - next) {
                break;
            }
            next += buffer.size();
            ++checked;
        }
        if (checked == request.buffers.size()) {
            request.result = AppendResult{end, next - end};
            end = next;
        }
    }
    if (end == offset) {
        return;
    }

    auto space = reserve_disk(end - offset);
    // Build bounded vectors on the stack, preserving progress across short writes.
    std::array<iovec, 64> vectors;
    std::span<const std::string_view> buffers;
    auto next_request = requests.begin();
    auto position = offset;
    chunk.write_failed = true;
    while (position < end) {
        std::size_t count = 0;
        while (count < vectors.size()) {
            if (buffers.empty()) {
                if (next_request == requests.end()) {
                    break;
                }
                const auto& request = *next_request++;
                if (request.result) {
                    buffers = request.buffers;
                }
                continue;
            }
            const auto buffer = buffers.front();
            buffers = buffers.subspan(1);
            if (!buffer.empty()) {
                vectors[count++] = {const_cast<char*>(buffer.data()), buffer.size()};
            }
        }

        std::size_t first = 0;
        while (first < count) {
            const auto written = ::pwritev(chunk.version->file.get(), vectors.data() + first,
                                          static_cast<int>(count - first),
                                          static_cast<off_t>(position));
            if (written < 0 && errno == EINTR) {
                continue;
            }
            if (written < 0) {
                system_failure("pwritev");
            }
            if (written == 0) {
                system_failure("pwritev made no progress", EIO);
            }
            position += written;
            auto remaining = static_cast<std::size_t>(written);
            while (first < count && remaining >= vectors[first].iov_len) {
                remaining -= vectors[first++].iov_len;
            }
            if (remaining != 0) {
                auto& vector = vectors[first];
                vector.iov_base = static_cast<char*>(vector.iov_base) + remaining;
                vector.iov_len -= remaining;
            }
        }
    }
    if (impl_->append_sync == AppendSync::Always) sync_file(chunk.version->file.get(), true);
    chunk.version->length.store(end, std::memory_order_release);
    chunk.write_failed = false;
}

std::uint64_t ChunkStore::sync_chunk(std::string_view id, std::optional<std::uint64_t> expected_length,
                                    std::uint64_t epoch) {
    if (off_owner(id)) [[unlikely]] return on_owner(id, [&] { return sync_chunk(id, expected_length, epoch); });
    auto pg_guard = impl_->inventory->guard(id, epoch, PGAccess::Sync);
    const auto handle = impl_->find(id);
    auto& chunk = *handle;
    std::lock_guard lock(chunk.writer);
    chunk.check_writable();
    if (!chunk.version) system_failure("chunk not found", ENOENT);
    const auto length = chunk.version->length.load(std::memory_order_relaxed);
    if (expected_length && length != *expected_length) {
        throw LengthMismatch("expected length " + std::to_string(*expected_length) +
                             ", stored length " + std::to_string(length));
    }
    // Do not turn a previous failed write/sync into a successful acknowledgement.
    chunk.write_failed = true;
    sync_file(chunk.version->file.get(), true);
    chunk.write_failed = false;
    return length;
}

State ChunkStore::read_chunk(std::string_view id, std::uint64_t offset,
                             std::span<char> output, std::uint64_t epoch) {
    if (off_owner(id)) [[unlikely]] return on_owner(id, [&] { return read_chunk(id, offset, output, epoch); });
    auto pg_guard = impl_->inventory->guard(id, epoch, PGAccess::Read);
    auto read = impl_->pin_read(id);
    checked_read(read.length, offset, output.size());
    read_exact(read.version->file.get(), offset, output);
    return read.state;
}

std::string ChunkStore::read_chunk(std::string_view id, std::uint64_t offset,
                                   std::size_t length, std::uint64_t epoch) {
    if (off_owner(id)) [[unlikely]] return on_owner(id, [&] { return read_chunk(id, offset, length, epoch); });
    auto pg_guard = impl_->inventory->guard(id, epoch, PGAccess::Read);
    auto read = impl_->pin_read(id);
    std::string output(checked_read(read.length, offset, length), '\0');
    read_exact(read.version->file.get(), offset, output);
    return output;
}

std::uint64_t ChunkStore::delete_chunk(std::string_view id, std::uint64_t epoch, bool permanent) {
    if(off_owner(id)) [[unlikely]]return on_owner(id,[&]{return delete_chunk(id,epoch,permanent);});
    if(permanent)impl_->inventory->tombstone(id);
    try {return trash_chunk(id,epoch,false,permanent);}
    catch(const std::system_error& e) {
        if(permanent && e.code()==std::errc::no_such_file_or_directory)return 0;
        throw;
    }
}
void ChunkStore::retire_pg_chunks(std::uint32_t pg, std::uint64_t token, unsigned limit) {
    if (!token || !limit || limit > 128) throw std::invalid_argument("invalid retired PG collection budget");
    const auto page = inventory().page(pg, {}, limit);
    if (page.mode != PGMode::Retired || page.token != token) return;
    for (const auto& chunk : page.chunks) trash_chunk(chunk.id, token, true);
}
std::uint64_t ChunkStore::trash_chunk(std::string_view id, std::uint64_t epoch, bool retired, bool permanent) {
    if (off_owner(id)) [[unlikely]] return on_owner(id, [&] { return trash_chunk(id, epoch, retired, permanent); });
    auto pg_guard = impl_->inventory->guard(id, epoch, permanent ? PGAccess::Purge : retired ? PGAccess::Retire : PGAccess::Namespace, retired ? epoch : 0);
    const auto handle = impl_->find(id);
    auto& chunk = *handle;
    std::lock_guard lock(chunk.writer);
    if (!permanent) chunk.check_writable();
    if (!chunk.version) {
        system_failure("chunk not found", ENOENT);
    }
    const auto trash = chunk.directory / ".trash";
    fs::create_directory(trash);
    if (!fs::is_directory(fs::symlink_status(trash))) {
        system_failure("invalid trash directory", ENOTDIR);
    }
    const auto& source = is_closed(chunk.state) ? chunk.frozen_path : chunk.open_path;
    const auto suffix = source.extension().native();
    const auto other_suffix = is_closed(chunk.state) ? ".open" : ".frozen";
    auto timestamp = unix_nanoseconds();
    for (;;) {
        const auto base = std::string(id) + "." + std::to_string(timestamp);
        if (fs::exists(fs::symlink_status(trash / (base + other_suffix)))) {
            ++timestamp;
            continue;
        }
        const auto destination = trash / (base + suffix);
        if (::renameat2(AT_FDCWD, source.c_str(), AT_FDCWD, destination.c_str(), RENAME_NOREPLACE) == 0) {
            break;
        }
        if (errno != EEXIST) {
            system_failure("move chunk to trash");
        }
        ++timestamp;
    }
    impl_->inventory->remove(id);
    chunk.retire();
    chunk.capacity = 0;
    chunk.state = State::Open;
    chunk.write_failed = true;
    sync_directory(trash);
    sync_directory(chunk.directory);
    chunk.write_failed = false;

    auto& index = impl_->index_for(id);
    std::unique_lock index_lock(index.mutex);
    if (handle.use_count() == 2) {
        index.chunks.erase(std::string(id));
    }
    return timestamp;
}

State ChunkStore::restore_chunk(std::string_view id, std::uint64_t timestamp, std::uint64_t epoch) {
    if (off_owner(id)) [[unlikely]] return on_owner(id, [&] { return restore_chunk(id, timestamp, epoch); });
    auto pg_guard = impl_->inventory->guard(id, epoch, PGAccess::Namespace);
    if (!valid_storage_chunk_id(id) || timestamp == 0) {
        throw std::invalid_argument("invalid chunk ID or deletion timestamp");
    }
    if (expired(timestamp, unix_nanoseconds())) {
        system_failure("recycled chunk has expired", ENOENT);
    }
    const auto shard = impl_->root / id.substr(0, 2);
    const auto trash = shard / ".trash";
    if (!fs::is_directory(fs::symlink_status(trash))) {
        system_failure("trash directory not found", ENOENT);
    }
    const auto base = std::string(id) + "." + std::to_string(timestamp);
    auto source = trash / (base + ".open");
    State state = State::Open;
    if (!fs::is_regular_file(fs::symlink_status(source))) {
        source = trash / (base + ".frozen");
        state = State::Frozen;
        if (!fs::is_regular_file(fs::symlink_status(source))) {
            system_failure("recycled chunk not found", ENOENT);
        }
    }
    auto next = std::make_shared<ReadVersion>();
    auto& file = next->file;
    file.open(source, state == State::Open ? O_RDWR : O_RDONLY);
    if (is_closed(state)) state = load_closed_state(file.get());
    const auto capacity = load_capacity(file.get());
    struct stat info{};
    if (::fstat(file.get(), &info) < 0) {
        system_failure("stat recycled chunk");
    }
    const auto length = static_cast<std::uint64_t>(info.st_size);
    if (!S_ISREG(info.st_mode) || (capacity && length > capacity)) {
        system_failure("invalid recycled chunk", EIO);
    }
    const auto handle = impl_->find(id, true);
    auto& chunk = *handle;
    std::lock_guard lock(chunk.writer);
    chunk.check_writable();
    if (chunk.version) {
        throw RestoreConflict("chunk ID is already active");
    }
    if (expired(timestamp, unix_nanoseconds())) {
        system_failure("recycled chunk has expired", ENOENT);
    }
    const auto& target = state == State::Open ? chunk.open_path : chunk.frozen_path;
    if (::renameat2(AT_FDCWD, source.c_str(), AT_FDCWD, target.c_str(), RENAME_NOREPLACE) < 0) {
        system_failure("restore chunk from trash");
    }
    chunk.capacity = capacity;
    impl_->inventory->update(id, state);
    chunk.state = state;
    chunk.write_failed = true;
    sync_directory(shard);
    sync_directory(trash);
    chunk.write_failed = false;
    chunk.publish(std::move(next), length);
    return state;
}

std::uint64_t ChunkStore::freeze_chunk(std::string_view id) {
    return freeze_chunk(id, std::nullopt);
}

std::uint64_t ChunkStore::freeze_chunk(std::string_view id, std::optional<std::uint64_t> expected_length, std::uint64_t epoch) {
    return close_chunk(id, expected_length, epoch, 0, State::Frozen);
}

std::uint64_t ChunkStore::seal_chunk(std::string_view id, std::uint64_t recovery_token, std::optional<std::uint64_t> expected_length) {
    return close_chunk(id, expected_length, 0, recovery_token, State::Sealed);
}

std::uint64_t ChunkStore::seal_for_repair(std::string_view id, std::uint64_t epoch) {
    return close_chunk(id, std::nullopt, epoch, 0, State::Sealed, true);
}

std::uint64_t ChunkStore::close_chunk(std::string_view id, std::optional<std::uint64_t> expected_length,
                                     std::uint64_t epoch, std::uint64_t recovery_token, State state, bool online_repair) {
    if (off_owner(id)) [[unlikely]] return on_owner(id, [&] { return close_chunk(id, expected_length, epoch, recovery_token, state, online_repair); });
    auto pg_guard = impl_->inventory->guard(id, epoch, online_repair ? PGAccess::ScrubSeal :
        (state == State::Frozen ? PGAccess::Freeze : PGAccess::Seal), recovery_token);
    const auto handle = impl_->find(id);
    auto& chunk = *handle;
    std::lock_guard lock(chunk.writer);
    chunk.check_writable();
    if (!chunk.version) {
        system_failure("chunk not found", ENOENT);
    }
    const auto length = chunk.version->length.load(std::memory_order_relaxed);
    if (expected_length && length != *expected_length) {
        throw LengthMismatch("expected length " + std::to_string(*expected_length) +
                             ", stored length " + std::to_string(length));
    }
    if (chunk.state == State::Open) {
        chunk.write_failed = true;
        // The reason and selected bytes become durable before the rename.
        // A crash before rename leaves an OPEN file; its stale reason is ignored.
        save_closed_state(chunk.version->file.get(), state);
        sync_file(chunk.version->file.get(), false);
        if (::rename(chunk.open_path.c_str(), chunk.frozen_path.c_str()) < 0) {
            system_failure("rename");
        }
        impl_->inventory->update(id, state);
        chunk.state = state;
        sync_directory(chunk.directory);
        chunk.write_failed = false;
        chunk.version->state.store(state, std::memory_order_release);
    }
    return length;
}

} // namespace chunkstore
