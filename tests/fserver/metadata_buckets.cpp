#include "fserver/chunk_store.hpp"
#include "common/chunk_id.hpp"
#include "support/unit.hpp"
#include <algorithm>
#include <array>
#include <atomic>
#include <barrier>
#include <cerrno>
#include <condition_variable>
#include <cstdlib>
#include <future>
#include <new>
#include <numeric>
#include <thread>
#include <unistd.h>

using namespace chunkstore;
using unit::check;
using namespace std::chrono_literals;
namespace fs = std::filesystem;
namespace hooks {
struct Gate {
    std::mutex mutex; std::condition_variable cv;
    bool entered = false, released = false;
    bool pause() {
        std::unique_lock lock(mutex); entered = true; cv.notify_all();
        return cv.wait_for(lock, 5s, [&] { return released; });
    }
    void wait() {
        std::unique_lock lock(mutex);
        check(cv.wait_for(lock, 3s, [&] { return entered; }), "test did not reach the controlled boundary");
    }
    void release() { std::lock_guard lock(mutex); released = true; cv.notify_all(); }
};
thread_local Gate* allocation = nullptr;
thread_local Gate* sync = nullptr;
}
// Pause at a real allocation/IO boundary to test progress and exclusion, not
// to simulate disk performance. Healthy syscalls still execute normally.
[[gnu::noinline]] void* operator new(std::size_t size) {
    if (auto* gate = hooks::allocation) {
        hooks::allocation = nullptr;
        if (!gate->pause()) throw std::bad_alloc();
    }
    if (auto* memory = std::malloc(size ? size : 1)) return memory;
    throw std::bad_alloc();
}
[[gnu::noinline]] void operator delete(void* p) noexcept { std::free(p); }
[[gnu::noinline]] void operator delete(void* p, std::size_t) noexcept { std::free(p); }
[[gnu::noinline]] void* operator new[](std::size_t size) { return ::operator new(size); }
[[gnu::noinline]] void operator delete[](void* p) noexcept { std::free(p); }
[[gnu::noinline]] void operator delete[](void* p, std::size_t) noexcept { std::free(p); }
extern "C" int __real_fsync(int);
extern "C" int __wrap_fsync(int fd) {
    if (auto* gate = hooks::sync) {
        hooks::sync = nullptr;
        if (!gate->pause()) { errno = ETIMEDOUT; return -1; }
    }
    return __real_fsync(fd);
}
namespace {
struct Directory {
    fs::path path;
    Directory() { char name[] = "/tmp/fserver-buckets-XXXXXX"; if (!mkdtemp(name)) throw std::runtime_error("mkdtemp"); path = name; }
    ~Directory() { std::error_code ignored; fs::remove_all(path, ignored); }
};
std::string id(unsigned sequence, unsigned pg = 37) { return ChunkId{sequence, 1, unhash_chunk_index(pg)}.str(); }
std::string other_bucket(const std::string& a, bool same) {
    for (unsigned sequence = 1; sequence < 10000; ++sequence) {
        const auto b = id(sequence);
        if (a != b && (PGInventory::chunk_bucket(a) == PGInventory::chunk_bucket(b)) == same) return b;
    }
    throw std::runtime_error("missing fixture bucket");
}
void same_pg_updates_are_independent_but_pages_are_consistent() {
    Directory root; PGInventory inventory(root.path);
    const auto a = id(1), b = other_bucket(a, false), collision = other_bucket(a, true);
    { auto guard = inventory.guard(a, 0, PGAccess::Namespace); }
    hooks::Gate gate;
    auto first = std::async(std::launch::async, [&] {
        hooks::allocation = &gate; inventory.update(a, State::Open);
    });
    gate.wait();
    auto parallel = std::async(std::launch::async, [&] { inventory.update(b, State::Frozen); });
    const bool progressed = parallel.wait_for(2s) == std::future_status::ready;
    auto colliding = std::async(std::launch::async, [&] { inventory.update(collision, State::Sealed); });
    const bool serialized = colliding.wait_for(30ms) == std::future_status::timeout;
    auto page = std::async(std::launch::async, [&] { return inventory.page(37, "", 1024); });
    const bool snapshot_waited = page.wait_for(30ms) == std::future_status::timeout;
    gate.release(); first.get(); parallel.get(); colliding.get();
    const auto snapshot = page.get();
    check(progressed && serialized && snapshot_waited, "bucket concurrency or coherent PG snapshot broken");
    check(snapshot.count == snapshot.chunks.size() && snapshot.open_count == 1 && snapshot.generation == snapshot.count,
          "snapshot counters and records came from different membership versions");
    const auto final = inventory.page(37, "", 1024);
    check(final.count == 3 && final.open_count == 1 && final.generation == 3, "updates were lost");
}
void pg_directory_is_partitioned() {
    Directory root; PGInventory inventory(root.path);
    const unsigned first_pg = 700;
    unsigned parallel_pg = first_pg + 1, colliding_pg = first_pg + 1;
    const auto bucket = hash_chunk_index(first_pg) % PGInventory::bucket_count;
    while (hash_chunk_index(parallel_pg) % PGInventory::bucket_count == bucket) ++parallel_pg;
    while (hash_chunk_index(colliding_pg) % PGInventory::bucket_count != bucket) ++colliding_pg;
    const auto a = id(1, first_pg), b = id(2, parallel_pg), c = id(3, colliding_pg);
    hooks::Gate gate;
    auto first = std::async(std::launch::async, [&] { hooks::allocation = &gate; auto guard = inventory.guard(a, 0, PGAccess::Read); });
    gate.wait();
    auto parallel = std::async(std::launch::async, [&] { auto guard = inventory.guard(b, 0, PGAccess::Read); });
    const bool progressed = parallel.wait_for(2s) == std::future_status::ready;
    auto collision = std::async(std::launch::async, [&] { auto guard = inventory.guard(c, 0, PGAccess::Read); });
    const bool serialized = collision.wait_for(30ms) == std::future_status::timeout;
    gate.release(); first.get(); parallel.get(); collision.get();
    check(progressed && serialized, "PG directory creation still uses one global lock");
}
void cold_loads_with_the_same_file_prefix_progress_independently() {
    Directory root; const auto a = id(1);
    auto b = id(2);
    for (unsigned n = 2; std::hash<std::string_view>{}(a) % 256 == std::hash<std::string_view>{}(b) % 256; ++n) b = id(n + 1);
    check(a.substr(0, 2) == b.substr(0, 2), "cold load fixture must share one directory");
    {
        ChunkStore store(root.path);
        for (const auto& name : {a, b}) { store.create_chunk(name, 4096); store.append(name, "data"); }
    }
    ChunkStore reopened(root.path); hooks::Gate gate;
    auto first = std::async(std::launch::async, [&] { hooks::sync = &gate; return reopened.read_chunk(a, 0, 4); });
    gate.wait();
    auto parallel = std::async(std::launch::async, [&] { return reopened.read_chunk(b, 0, 4); });
    auto same_chunk = std::async(std::launch::async, [&] { return reopened.read_chunk(a, 0, 4); });
    const bool progressed = parallel.wait_for(2s) == std::future_status::ready;
    const bool coalesced = same_chunk.wait_for(30ms) == std::future_status::timeout;
    gate.release();
    check(first.get() == "data" && parallel.get() == "data" && same_chunk.get() == "data", "cold load lost data");
    check(progressed && coalesced, "cold load still serializes a whole file directory or races one Chunk");
}
void concurrent_snapshots_match_exact_counts_and_generation() {
    Directory root; PGInventory inventory(root.path);
    constexpr unsigned workers = 8, per_worker = 16, iterations = 200;
    std::vector<std::string> ids;
    for (unsigned i = 0; i < workers * per_worker; ++i) { ids.push_back(id(i + 1)); inventory.update(ids.back(), State::Open); }
    std::barrier start(workers + 1); std::vector<std::future<void>> tasks;
    for (unsigned worker = 0; worker < workers; ++worker) tasks.push_back(std::async(std::launch::async, [&, worker] {
        start.arrive_and_wait();
        for (unsigned n = 0; n < iterations; ++n) for (unsigned i = 0; i < per_worker; ++i)
            inventory.update(ids[worker * per_worker + i], n % 2 ? State::Open : State::Frozen);
    }));
    start.arrive_and_wait(); std::uint64_t generation = 0;
    for (unsigned n = 0; n < 40; ++n) {
        const auto page = inventory.page(37, "", 1024);
        const auto open = std::count_if(page.chunks.begin(), page.chunks.end(), [](const auto& entry) { return !is_closed(entry.state); });
        check(page.count == ids.size() && page.chunks.size() == ids.size() && page.open_count == static_cast<std::uint64_t>(open),
              "concurrent inventory snapshot mixed counts with another version");
        check(page.generation >= generation, "inventory generation went backwards"); generation = page.generation;
    }
    for (auto& task : tasks) task.get();
    const auto page = inventory.page(37, "", 1024);
    check(page.open_count == ids.size() && page.generation == ids.size() * (iterations + 1), "atomic counters lost concurrent changes");
    for (const auto& name : ids) { inventory.update(name, State::Open); inventory.remove(name); inventory.remove(name); }
    const auto empty = inventory.page(37, "", 1);
    check(empty.count == 0 && empty.open_count == 0 && inventory.chunk_count() == 0 && empty.generation == ids.size() * (iterations + 2),
          "idempotent updates/deletes changed counts or generation");
}
void pagination_remains_ordered_across_buckets() {
    Directory root; PGInventory inventory(root.path); std::vector<std::string> expected;
    std::array<unsigned, PGInventory::bucket_count> distribution{};
    for (unsigned i = 1; i <= 256; ++i) {
        const auto name = id(i); expected.push_back(name); ++distribution[PGInventory::chunk_bucket(name)];
        inventory.update(name, i % 2 ? State::Open : State::Sealed);
    }
    check(std::count_if(distribution.begin(), distribution.end(), [](unsigned n) { return n != 0; }) > 50,
          "same-PG/common-prefix Chunk IDs collapsed into a few buckets");
    std::vector<std::string> seen; std::string cursor;
    for (;;) {
        const auto page = inventory.page(37, cursor, 7);
        check(page.count == 256 && page.open_count == 128 && page.generation == 256, "paged counters changed without a mutation");
        for (const auto& entry : page.chunks) seen.push_back(entry.id);
        if (!page.next) break;
        cursor = *page.next;
    }
    check(seen == expected, "cross-bucket pages skipped, duplicated or reordered Chunks");
    check(inventory.page(37, expected.back(), 1).chunks.empty(), "exclusive cursor repeated the last Chunk");
    std::vector<unsigned> pgs{37};
    for (unsigned pg = 101; pg < 170; ++pg) {
        const auto name = id(1, pg); inventory.update(name, State::Open);
        if (pg % 3 == 0) inventory.remove(name); else pgs.push_back(pg);
    }
    std::vector<unsigned> listed; unsigned start = 0;
    for (;;) {
        const auto page = inventory.list(start, 3); if (page.empty()) break;
        for (const auto& group : page) { check(group.count > 0 && group.open_count <= group.count, "invalid PG summary"); listed.push_back(group.id); }
        start = page.back().id + 1;
    }
    check(listed == pgs, "striped PG directory pagination lost entries or included empty PGs");
}
void parallel_lifecycle_and_restart() {
    Directory root; constexpr unsigned count = 32;
    {
        ChunkStore store(root.path); std::vector<std::future<void>> tasks;
        for (unsigned i = 1; i <= count; ++i) tasks.push_back(std::async(std::launch::async, [&, i] {
            const auto name = id(i); store.create_chunk(name, 4096); store.append(name, "payload"); store.freeze_chunk(name);
            if (i % 2 == 0) { const auto deleted = store.delete_chunk(name); store.restore_chunk(name, deleted); }
        }));
        for (auto& task : tasks) task.get();
        const auto page = store.inventory().page(37, "", 1024);
        check(page.count == count && page.open_count == 0 && page.generation == count * 3, "parallel lifecycle lost inventory state");
    }
    ChunkStore store(root.path); const auto page = store.inventory().page(37, "", 1024);
    check(page.count == count && page.open_count == 0, "startup scan did not rebuild all buckets");
    store.inventory().fence(37, 3, 0, PGMode::Source);
    for (unsigned i = 1; i <= count; ++i) {
        check(store.read_chunk(id(i), 0, 7) == "payload", "parallel lifecycle lost payload");
        unit::expect<WriteUnavailable>([&] { store.delete_chunk(id(i)); });
    }
    store.inventory().fence(37, 3, 0, PGMode::Active);
    unit::expect<WriteUnavailable>([&] { store.read_chunk(id(1), 0, 7); });
    check(store.read_chunk(id(1), 0, 7, 3) == "payload", "new epoch cannot read rebuilt metadata");
}
}
int main() {
    return unit::run({
        {"same PG bucket concurrency and coherent snapshots", same_pg_updates_are_independent_but_pages_are_consistent},
        {"PG directory buckets progress independently", pg_directory_is_partitioned},
        {"same prefix cold loads progress independently", cold_loads_with_the_same_file_prefix_progress_independently},
        {"concurrent counters and generation remain exact", concurrent_snapshots_match_exact_counts_and_generation},
        {"Chunk and PG pagination remain ordered", pagination_remains_ordered_across_buckets},
        {"parallel lifecycle restart and fencing", parallel_lifecycle_and_restart},
    });
}
