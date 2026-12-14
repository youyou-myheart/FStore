#include "support/chunk_ids.hpp"
#include "fha/fha_storage.hpp"
#include "common/metaspace.hpp"
#include "support/unit.hpp"

#include <algorithm>
#include <barrier>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <filesystem>
#include <future>
#include <limits>
#include <mutex>
#include <set>
#include <thread>
#include <unistd.h>

namespace fha = chunkstore::fha;
namespace meta = chunkstore::metaspace;
namespace fs = std::filesystem;
using namespace std::chrono_literals;
using unit::check;
namespace {
struct Directory {
    fs::path path;
    Directory() {
        char name[] = "/tmp/fha-storage-concurrency-XXXXXX";
        if (!mkdtemp(name)) throw std::runtime_error("mkdtemp failed");
        path = name;
    }
    ~Directory() { std::error_code ignored; fs::remove_all(path, ignored); }
};
// Deterministically pause a real IO boundary. This tests synchronization, not
// disk write granularity or simulated performance. Every healthy fsync is real.
struct SyncGate {
    std::mutex mutex;
    std::condition_variable changed;
    bool entered = false, released = false;
    bool enter() {
        std::unique_lock lock(mutex); entered = true; changed.notify_all();
        return changed.wait_for(lock, 5s, [&] { return released; });
    }
    void wait() {
        std::unique_lock lock(mutex);
        check(changed.wait_for(lock, 3s, [&] { return entered; }), "operation never reached fsync");
    }
    void release() { std::lock_guard lock(mutex); released = true; changed.notify_all(); }
};
thread_local SyncGate* sync_gate = nullptr;
thread_local bool fail_sync = false;
struct Injection {
    explicit Injection(SyncGate* gate = nullptr, bool fail = false) { sync_gate = gate; fail_sync = fail; }
    ~Injection() { sync_gate = nullptr; fail_sync = false; }
};
std::string find_id(const std::function<bool(const std::string&)>& predicate) {
    for (unsigned i = 0; i < 1000000; ++i) {
        auto id = test::part("stripe", i);
        if (predicate(id)) return id;
    }
    throw std::runtime_error("cannot find fixture Chunk ID");
}
std::string different(const std::string& id, bool same_pg) {
    return find_id([&](const auto& candidate) {
        return fha::FileReplica::metadata_bucket(candidate) != fha::FileReplica::metadata_bucket(id) &&
            (meta::pg(candidate) == meta::pg(id)) == same_pg;
    });
}
void independent_chunks_progress_during_sync() {
    Directory root; fha::FileReplica store(root.path, true);
    const auto a = test::part("blocked");
    const auto b = different(a, true);
    const auto c = find_id([&](const auto& id) { return id != a && fha::FileReplica::metadata_bucket(id) == fha::FileReplica::metadata_bucket(a); });
    for (const auto& id : {a, b, c}) { store.create_journal(id, 8192); store.head(id); }
    SyncGate gate;
    auto first = std::async(std::launch::async, [&] { Injection inject(&gate); store.write(a, 0, "FJM1-a"); });
    gate.wait();
    std::promise<void> attempted;
    auto collision = std::async(std::launch::async, [&] { attempted.set_value(); return store.head(c); });
    attempted.get_future().wait();
    auto independent = std::async(std::launch::async, [&] {
        store.access(b, 0, true, [&] { store.write(b, 0, "FJM1-b"); });
        check(store.read_range(b, 0, 64).data == "FJM1-b", "other bucket's append is not readable");
    });
    const bool progressed = independent.wait_for(2s) == std::future_status::ready;
    const bool serialized = collision.wait_for(30ms) == std::future_status::timeout;
    gate.release(); first.get(); independent.get(); collision.get();
    check(progressed, "another bucket in the same PG waited for unrelated fsync");
    check(serialized, "bucket collision escaped its lock");
}
void pg_fence_waits_and_nested_access_completes() {
    Directory root; fha::FileReplica store(root.path, true);
    const auto a = test::part("fenced"); const auto b = different(a, false);
    store.create_journal(a, 8192); store.create_journal(b, 8192);
    SyncGate gate;
    auto write = std::async(std::launch::async, [&] {
        store.access(a, 0, true, [&] {
            { Injection inject(&gate); store.write(a, 0, "FJM1-a"); }
            check(store.pg_state(meta::pg(a)).mode == 0, "fence crossed an in-flight access callback");
            store.write(a, store.head(a).length, "tail");
            unit::expect<fha::Conflict>([&] { store.fence_pg(meta::pg(a), 0, 7, 1); });
        });
    });
    gate.wait(); std::promise<void> attempted;
    auto fence = std::async(std::launch::async, [&] { attempted.set_value(); store.fence_pg(meta::pg(a), 0, 7, 1); });
    attempted.get_future().wait();
    auto other = std::async(std::launch::async, [&] { store.access(b, 0, true, [&] { store.write(b, 0, "FJM1-b"); }); });
    const bool progressed = other.wait_for(2s) == std::future_status::ready;
    const bool waited = fence.wait_for(30ms) == std::future_status::timeout;
    gate.release(); write.get(); fence.get(); other.get();
    check(progressed && waited, "PG fence either blocked another PG or crossed an in-flight write");
    unit::expect<fha::Conflict>([&] { store.access(a, 0, true, [&] { store.write(a, 10, "bad"); }); });
    store.recovery_access(a, 7, [&] { check(store.seal_journal(a) == 10, "fence missed accepted tail"); });
    store.fence_pg(meta::pg(a), 0, 7, 0);
    unit::expect<fha::Conflict>([&] { store.access(a, 0, false, [] {}); });
    store.access(a, 7, false, [&] { check(store.head(a).sealed, "recovered epoch lost seal"); });
}
void publishing_fence_blocks_new_pg_access_only() {
    Directory root; fha::FileReplica store(root.path, true);
    const auto a = test::part("publishing");
    const auto b = different(a, true), c = different(a, false);
    store.create_journal(b, 8192); store.create_journal(c, 8192);
    SyncGate gate;
    auto fence = std::async(std::launch::async, [&] {
        Injection inject(&gate); store.fence_pg(meta::pg(a), 0, 9, 1);
    });
    gate.wait();
    auto blocked = std::async(std::launch::async, [&] {
        unit::expect<fha::Conflict>([&] { store.access(b, 0, true, [&] { store.write(b, 0, "FJM1-stale"); }); });
    });
    auto live = std::async(std::launch::async, [&] { store.access(c, 0, true, [&] { store.write(c, 0, "FJM1-live"); }); });
    const bool progressed = live.wait_for(2s) == std::future_status::ready;
    const bool waited = blocked.wait_for(30ms) == std::future_status::timeout;
    gate.release(); fence.get(); blocked.get(); live.get();
    check(progressed && waited, "publishing fence did not isolate only its PG");
    check(store.head(b).length == 0, "old-epoch write crossed a publishing fence");
}
void concurrent_cas_and_idempotence() {
    Directory root; fha::FileReplica store(root.path); store.create_journal(test::part("cas"), 8192);
    std::barrier start(12); std::atomic<unsigned> accepted{0};
    std::vector<std::future<void>> tasks;
    for (unsigned i = 0; i < 12; ++i) tasks.push_back(std::async(std::launch::async, [&, i] {
        const auto bytes = "FJM1-" + std::to_string(i); start.arrive_and_wait();
        try { store.write(test::part("cas"), 0, bytes); ++accepted; } catch (const fha::Conflict&) {}
    }));
    for (auto& task : tasks) task.get();
    check(accepted == 1, "multiple distinct same-offset CAS writes succeeded");
    const auto chosen = store.read(test::part("cas")).data;
    tasks.clear();
    for (unsigned i = 0; i < 12; ++i) tasks.push_back(std::async(std::launch::async, [&] { store.write(test::part("cas"), 0, chosen); }));
    for (auto& task : tasks) task.get();
    check(store.head(test::part("cas")).length == chosen.size(), "concurrent exact retries duplicated data");
}
void failure_cannot_be_cleared_by_another_bucket() {
    Directory root; const auto a = test::part("healthy"); const auto b = different(a, true);
    {
        fha::FileReplica store(root.path, true);
        for (const auto& id : {a, b}) { store.create_journal(id, 8192); store.write(id, 0, "FJM1-safe"); }
        SyncGate gate;
        auto healthy = std::async(std::launch::async, [&] {
            Injection inject(&gate); unit::expect<fha::Unavailable>([&] { store.write(a, 9, "tail"); });
        });
        gate.wait();
        auto failing = std::async(std::launch::async, [&] {
            Injection inject(nullptr, true); unit::expect<fha::Unavailable>([&] { store.write(b, 9, "uncertain"); });
        });
        const bool completed = failing.wait_for(2s) == std::future_status::ready;
        gate.release(); failing.get(); healthy.get();
        check(completed, "failure injection serialized behind another bucket");
        for (const auto& id : {a, b}) {
            unit::expect<fha::Unavailable>([&] { store.head(id); });
            unit::expect<fha::Unavailable>([&] { store.write(id, 9, "blocked"); });
        }
    }
    fha::FileReplica reopened(root.path, true);
    check(reopened.read(a).data == "FJM1-safetail", "restart lost completed durable data");
    check(reopened.read(b).data.starts_with("FJM1-safe"), "restart lost acknowledged prefix");
}
void inventories_gc_and_restart_across_buckets() {
    Directory root; const auto pg = meta::pg(test::part("inventory"));
    std::vector<std::string> ids;
    std::set<std::size_t> buckets;
    for (unsigned i = 0; buckets.size() < 32; ++i) {
        const auto shard = static_cast<unsigned>(ids.size()) + 1;
        const auto seq = chunkstore::ChunkId::sequence(shard, ids.size() % 3 == 1 ? 0 : 1);
        const auto id = chunkstore::ChunkId{seq, 255, i}.str();
        if (meta::pg(id) == pg && buckets.insert(fha::FileReplica::metadata_bucket(id)).second) ids.push_back(std::move(id));
    }
    std::sort(ids.begin(), ids.end());
    const auto verify = [&](fha::FileReplica& store) {
        std::vector<std::string> observed, journals; std::string cursor;
        for (;;) {
            const auto page = store.inventory(pg, cursor, 3); if (page.empty()) break;
            for (const auto& entry : page) {
                const auto index = std::lower_bound(ids.begin(), ids.end(), entry.id) - ids.begin();
                check(entry.retired == (index % 3 == 0), "inventory lost retirement state");
                check(entry.paxos == (index % 3 == 1), "inventory lost Paxos kind");
                observed.push_back(entry.id);
            }
            cursor = page.back().id;
        }
        check(observed == ids, "cross-bucket inventory pagination skipped, duplicated or reordered IDs");
        cursor.clear();
        for (;;) {
            const auto page = store.journals(pg, cursor, 2); if (page.empty()) break;
            for (const auto& entry : page) journals.push_back(entry.first);
            cursor = page.back().first;
        }
        std::vector<std::string> expected;
        for (unsigned i = 0; i < ids.size(); ++i) if (i % 3 == 2) expected.push_back(ids[i]);
        check(journals == expected, "journal scan included Paxos roots/retired chunks or lost pages");
    };
    {
        fha::FileReplica store(root.path, true); std::vector<std::future<void>> tasks;
        for (unsigned i = 0; i < ids.size(); ++i) tasks.push_back(std::async(std::launch::async, [&, i] {
            const auto& id = ids[i];
            if (i % 3 == 1) { store.create_paxos(id, 8192); store.write(id, 0, "FHP1-root"); }
            else {
                store.create_journal(id, 8192); store.write(id, 0, "FJM1-journal");
                if (i % 3 == 0) store.retire_journal(id);
            }
        }));
        for (auto& task : tasks) task.get();
        verify(store); check(store.collect_trash(0, 1024) == 0, "trash was deleted before 24h");
    }
    {
        fha::FileReplica reopened(root.path, true); verify(reopened);
        check(reopened.collect_trash(std::numeric_limits<std::uint64_t>::max(), 1024) == 11, "GC did not traverse all buckets");
        for (unsigned i = 0; i < ids.size(); i += 3) {
            unit::expect<fha::Conflict>([&] { reopened.create_journal(ids[i], 8192); });
            unit::expect<fha::Conflict>([&] { reopened.install_journal(ids[i], 8192, "FJM1-journal"); });
        }
    }
    fha::FileReplica reopened(root.path, true); verify(reopened);
}
void retirement_sync_does_not_block_foreground() {
    Directory root; fha::FileReplica store(root.path);
    const auto a = test::part("retiring"); const auto b = different(a, true);
    for (const auto& id : {a, b}) store.create_journal(id, 8192);
    SyncGate gate;
    auto retire = std::async(std::launch::async, [&] { Injection inject(&gate); store.retire_journal(a); });
    gate.wait();
    auto foreground = std::async(std::launch::async, [&] { store.write(b, 0, "FJM1-live"); });
    const bool progressed = foreground.wait_for(2s) == std::future_status::ready;
    gate.release(); retire.get(); foreground.get();
    check(progressed, "retirement ledger sync blocked foreground in another bucket");
}
void range_cache_eviction_is_bucket_local() {
    Directory root; fha::FileReplica store(root.path);
    std::vector<std::string> ids;
    for (unsigned i = 0; ids.size() < 12; ++i) {
        auto id = test::part("cache", i);
        if (ids.empty() || fha::FileReplica::metadata_bucket(id) == fha::FileReplica::metadata_bucket(ids[0])) ids.push_back(id);
    }
    for (const auto& id : ids) { store.create_journal(id, 8192); store.write(id, 0, "FJM1-" + id); }
    std::vector<std::future<void>> tasks;
    for (const auto& id : ids) tasks.push_back(std::async(std::launch::async, [&, id] {
        for (unsigned n = 0; n < 8; ++n) {
            check(store.read_range(id, 5, 128).data == id, "bucket cache evicted the wrong file");
            check(store.head(id).length == 5 + id.size(), "bucket cache reused another tail");
        }
    }));
    for (auto& task : tasks) task.get();
}
} // namespace
extern "C" int __real_fsync(int);
extern "C" int __real_fdatasync(int);
static int intercepted_sync(int fd, int (*real)(int)) {
    if (sync_gate) {
        auto* gate = sync_gate; sync_gate = nullptr;
        if (!gate->enter()) { errno = ETIMEDOUT; return -1; }
    }
    if (fail_sync) { errno = EIO; return -1; }
    return real(fd);
}
extern "C" int __wrap_fsync(int fd) { return intercepted_sync(fd, __real_fsync); }
extern "C" int __wrap_fdatasync(int fd) { return intercepted_sync(fd, __real_fdatasync); }
int main() {
    return unit::run({
        {"independent chunks progress during fsync", independent_chunks_progress_during_sync},
        {"PG fence waits and nested access completes", pg_fence_waits_and_nested_access_completes},
        {"publishing fence isolates its PG", publishing_fence_blocks_new_pg_access_only},
        {"concurrent CAS and exact retry", concurrent_cas_and_idempotence},
        {"IO failure cannot be cleared by another bucket", failure_cannot_be_cleared_by_another_bucket},
        {"inventory GC and restart across buckets", inventories_gc_and_restart_across_buckets},
        {"retirement sync leaves foreground live", retirement_sync_does_not_block_foreground},
        {"range cache eviction stays bucket local", range_cache_eviction_is_bucket_local},
    });
}
