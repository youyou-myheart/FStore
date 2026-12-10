#include <set>
#include "fserver/pg_inventory.hpp"
#include "common/chunk_id.hpp"
#include "fserver/chunk_store.hpp"

#include <algorithm>
#include <atomic>
#include <array>
#include <charconv>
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
    std::set<std::string,std::less<>> deleted; // Protected by the existing PG gate.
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
    const auto deletions=root_/".chunk_deletions";
    fs::create_directory(deletions);
    if(!fs::is_directory(fs::symlink_status(deletions)))throw std::runtime_error("invalid deletion directory");
    sync_dir(root_);
    for(const auto& bucket:fs::directory_iterator(deletions)) {
        const auto prefix=bucket.path().filename().string();
        if(prefix.size()!=2 || prefix.find_first_not_of(chunk_id_hex)!=prefix.npos || !fs::is_directory(bucket.symlink_status()))
            throw std::runtime_error("invalid deletion bucket");
        for(const auto& entry:fs::directory_iterator(bucket)) {
            const auto id=entry.path().filename().string();
            if(id.size()!=30 || !valid_storage_chunk_id(id) || !id.starts_with(prefix) ||
               !fs::is_regular_file(entry.symlink_status()) || fs::file_size(entry.path())!=0 || ChunkId::parse(id).space_id==255)
                throw std::runtime_error("invalid permanent Chunk tombstone");
            group(ChunkId::parse(id).pg())->deleted.insert(id);
        }
        sync_dir(bucket.path());
    }
    sync_dir(deletions);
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
            if (id.size() != 30) { ++legacy_; continue; }
            const auto pg = ChunkId::parse(id).pg();
            auto& groups = impl_->index[chunk_bucket(id)].groups;
            const auto found = groups.find(pg);
            if (found != groups.end() && found->second.contains(id)) throw std::runtime_error("conflicting active Chunk files during PG scan");
            if(deleted(id))continue;
            update(id, ext == ".frozen" ? load_closed_state(entry.path()) : State::Open);
        }
    }
    sync_dir(control);
}
PGInventory::Guard PGInventory::guard(std::string_view id, std::uint64_t epoch, PGAccess access, std::uint64_t token) {
    Guard result;
    if (access == PGAccess::Seal && !token) throw WriteUnavailable("SealChunk requires a PG recovery token");
    if (!valid_storage_chunk_id(id)) throw std::invalid_argument("invalid Chunk ID");
    if (id.size() != 30) {
        if (epoch || token) throw WriteUnavailable("legacy Chunk has no PG epoch");
        return result;
    }
    result.group_ = group(ChunkId::parse(id).pg());
    auto& g = *result.group_;
    result.lock_ = std::shared_lock(g.gate);
    if(access==PGAccess::Purge)return result;
    if(!g.deleted.empty() && g.deleted.contains(id))throw ChunkDeleted("Chunk has a permanent deletion tombstone");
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
    if(id.size()!=30)return false;
    const auto g=group(ChunkId::parse(id).pg());std::shared_lock lock(g->gate);
    return g->deleted.contains(id);
}
void PGInventory::tombstone(std::string_view id) {
    if(id.size()!=30 || !valid_storage_chunk_id(id) || ChunkId::parse(id).space_id==255)
        throw std::invalid_argument("permanent deletion requires a user Blob Chunk ID");
    auto g=group(ChunkId::parse(id).pg());std::unique_lock lock(g->gate);
    if(g->deleted.contains(id))return;
    try {
        const auto root=root_/".chunk_deletions",directory=root/id.substr(0,2);
        fs::create_directory(directory);
        if(!fs::is_directory(fs::symlink_status(directory)))throw std::runtime_error("invalid deletion bucket");
        sync_dir(root);
        const int fd=::open((directory/std::string(id)).c_str(),O_CREAT|O_WRONLY|O_CLOEXEC|O_NOFOLLOW,0600);
        if(fd<0)throw std::system_error(errno,std::generic_category(),"create Chunk tombstone");
        const int rc=::fsync(fd),error=errno;::close(fd);
        if(rc<0)throw std::system_error(error,std::generic_category(),"sync Chunk tombstone");
        sync_dir(directory);g->deleted.emplace(id);
    } catch(...) {impl_->failed.store(true);throw;}
    // Startup and subsequent inventories exclude deleted data immediately,
    // including a crash between tombstone persistence and the trash rename.
    remove(id);
}
void PGInventory::update(std::string_view id, State state) {
    if (id.size() != 30) return;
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
    if (id.size() != 30) return;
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
