#include "fserver/chunk_store.hpp"
#include "common/chunk_id.hpp"
#include "support/unit.hpp"
#include <atomic>
#include <filesystem>
#include <fstream>
#include <chrono>
#include <thread>
#include <unistd.h>
using namespace chunkstore;
using unit::check;
namespace {
struct Directory {
    std::filesystem::path path;
    Directory(){char p[]="/tmp/fstore-delete-XXXXXX";if(!mkdtemp(p))throw std::runtime_error("mkdtemp");path=p;}
    ~Directory(){std::filesystem::remove_all(path);}
};
const std::string id=ChunkId{1,2,3}.str();
void permanent_rejects_all_recreation_paths() {
    Directory dir;ChunkStore store(dir.path);store.create_chunk(id,64);store.append(id,"committed");
    const int staged=store.open_repair_file(ChunkId{2,2,3}.str());
    const auto timestamp=store.delete_chunk(id,0,true);check(timestamp>0,"existing file did not enter trash");
    check(store.delete_chunk(id,999,true)==0 && store.inventory().deleted(id),"permanent retry is not idempotent across PG epochs");
    check(std::filesystem::is_regular_file(dir.path/".chunk_deletions.log"),"compact tombstone log not created");
    check(!std::filesystem::exists(dir.path/".chunk_deletions"/id.substr(0,2)/id),"legacy per-chunk tombstone file should not be created");
    unit::expect<ChunkDeleted>([&]{store.create_chunk(id,64);});unit::expect<ChunkDeleted>([&]{store.read_chunk(id,0,1);});
    unit::expect<ChunkDeleted>([&]{store.restore_chunk(id,timestamp);});unit::expect<ChunkDeleted>([&]{store.open_repair_file(id);});
    unit::expect<ChunkDeleted>([&]{store.install_replica(id,staged,{0,64,State::Frozen});});::close(staged);
    const auto later=static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::system_clock::now().time_since_epoch()).count())+25ULL*3600*1000000000;
    store.collect_trash(later);unit::expect<ChunkDeleted>([&]{store.create_chunk(id,64);});
}
void restart_between_tombstone_and_trash() {
    Directory dir;
    {ChunkStore store(dir.path);store.create_chunk(id,64);store.append(id,"payload");store.inventory().tombstone(id);check(store.inventory().chunk_count()==0,"tombstoned Chunk still in repair inventory");}
    {ChunkStore restarted(dir.path);check(restarted.inventory().chunk_count()==0 && restarted.inventory().deleted(id),"restart scanned deleted active file back into inventory");unit::expect<ChunkDeleted>([&]{restarted.inspect_chunk(id);});check(restarted.delete_chunk(id,0,true)>0,"resumed GC did not trash leftover file");}
    {ChunkStore restarted(dir.path);unit::expect<ChunkDeleted>([&]{restarted.create_chunk(id,64);});}
}
void missing_chunk_stays_deleted_and_metadata_is_protected() {
    Directory dir;{ChunkStore store(dir.path);check(store.delete_chunk(id,0,true)==0,"missing deletion was not acknowledged");unit::expect<std::invalid_argument>([&]{store.delete_chunk(ChunkId{1,255,1}.str(),0,true);});}
    ChunkStore store(dir.path);unit::expect<ChunkDeleted>([&]{store.create_chunk(id,64);});
}
void legacy_migration_tail_recovery_and_watermark_gc() {
    Directory dir;
    const std::string legacy_id = ChunkId{10, 2, 7}.str();
    const std::string live_id = ChunkId{11, 2, 8}.str();
    // Seed a legacy 0-byte per-chunk tombstone file before opening ChunkStore.
    std::filesystem::create_directories(dir.path / ".chunk_deletions" / legacy_id.substr(0, 2));
    { std::ofstream f(dir.path / ".chunk_deletions" / legacy_id.substr(0, 2) / legacy_id); }
    {
        ChunkStore store(dir.path);
        check(store.inventory().deleted(legacy_id), "legacy tombstone was not migrated");
        check(!std::filesystem::exists(dir.path / ".chunk_deletions" / legacy_id.substr(0, 2) / legacy_id),
              "legacy tombstone file was not removed after migration");
        check(store.inventory().tombstone_count() == 1, "expected 1 migrated tombstone");
        store.create_chunk(live_id, 64);
        store.delete_chunk(live_id, 0, true);
        check(store.inventory().tombstone_count() == 2, "expected 2 active tombstones");
    }
    // Append an incomplete 13-byte crash tail and verify clean truncation on restart.
    {
        std::ofstream tail(dir.path / ".chunk_deletions.log", std::ios::binary | std::ios::app);
        tail.write("FTB1partial!!", 13);
    }
    {
        ChunkStore store(dir.path);
        check(store.inventory().deleted(legacy_id) && store.inventory().deleted(live_id),
              "truncated tail recovery lost valid tombstones");
        // Compact without watermark (cutoff=0): preserves all tombstones.
        check(store.inventory().compact_tombstones(0) == 0, "compact(0) unexpectedly purged tombstones");
        check(store.inventory().tombstone_count() == 2, "compact(0) changed active count");
        // Watermark GC with future timestamp purges both tombstones and rebuilds Bloom filter.
        const auto future_ms = static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch()).count()) + 60000ULL;
        check(store.inventory().compact_tombstones(future_ms) == 2, "watermark GC did not purge expired tombstones");
        check(store.inventory().tombstone_count() == 0, "remaining tombstones after full GC");
        check(!store.inventory().deleted(legacy_id) && !store.inventory().deleted(live_id),
              "Bloom or map still reports purged tombstones as deleted");
        // Purged IDs can now be safely recreated after watermark GC.
        store.create_chunk(live_id, 64);
    }
    {
        ChunkStore reopened(dir.path);
        check(reopened.inventory().tombstone_count() == 0, "compacted empty log did not persist across restart");
    }
}
void concurrent_compaction_never_resurrects_tombstones() {
    Directory dir;
    ChunkStore store(dir.path);
    std::vector<std::string> ids;
    for (int i = 0; i < 64; ++i) {
        const auto cid = ChunkId{900 + static_cast<std::uint64_t>(i), 1, static_cast<std::uint64_t>(i + 1)}.str();
        store.inventory().tombstone(cid);
        ids.push_back(cid);
    }
    std::atomic<bool> stop{false};
    std::atomic<std::uint64_t> missed{0};
    std::vector<std::thread> readers;
    for (int t = 0; t < 4; ++t) {
        readers.emplace_back([&, t] {
            std::size_t idx = static_cast<std::size_t>(t);
            while (!stop.load(std::memory_order_acquire)) {
                const auto& cid = ids[idx % ids.size()];
                if (!store.inventory().deleted(cid)) {
                    missed.fetch_add(1, std::memory_order_relaxed);
                }
                bool rejected = false;
                try {
                    (void)store.inventory().guard(cid, 0, PGAccess::Namespace);
                } catch (const ChunkDeleted&) {
                    rejected = true;
                }
                if (!rejected) missed.fetch_add(1, std::memory_order_relaxed);
                ++idx;
            }
        });
    }
    std::thread adder([&] {
        for (int i = 0; i < 16; ++i) {
            const auto cid = ChunkId{2000 + static_cast<std::uint64_t>(i), 1, static_cast<std::uint64_t>(i + 1)}.str();
            store.inventory().tombstone(cid);
        }
    });
    for (int round = 0; round < 30; ++round) {
        check(store.inventory().compact_tombstones(0) == 0, "compact(0) unexpectedly purged live tombstone");
    }
    adder.join();
    stop.store(true, std::memory_order_release);
    for (auto& r : readers) r.join();
    check(missed.load() == 0, "concurrent compaction caused Bloom filter false negative / Chunk resurrection");
    check(store.inventory().tombstone_count() == 80, "expected 80 total tombstones after concurrent add + compact");
}
}
int main(){return unit::run({
    {"permanent tombstone survives 24-hour trash GC",permanent_rejects_all_recreation_paths},
    {"restart after tombstone before trash rename",restart_between_tombstone_and_trash},
    {"missing replica tombstone and metaspace isolation",missing_chunk_stays_deleted_and_metadata_is_protected},
    {"legacy tombstone migration, tail recovery and watermark GC",legacy_migration_tail_recovery_and_watermark_gc},
    {"concurrent compaction never resurrects tombstones",concurrent_compaction_never_resurrects_tombstones}
});}
