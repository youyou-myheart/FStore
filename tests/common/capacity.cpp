#include "support/chunk_ids.hpp"
#include "common/disk_capacity.hpp"
#include "fserver/chunk_store.hpp"
#include "fha/fha_instance.hpp"
#include "support/paused_replica.hpp"
#include "support/lease_clock.hpp"
#include "support/unit.hpp"
#include <map>
#include <fstream>
#include <filesystem>
#include <unistd.h>
using namespace chunkstore;
using namespace chunkstore::fha;
using unit::check;
namespace {
struct Directory {
    std::filesystem::path path;
    Directory() { char name[] = "/tmp/fstore-capacity-XXXXXX"; if (!mkdtemp(name)) throw std::runtime_error("mkdtemp"); path = name; }
    ~Directory() { std::error_code ec; std::filesystem::remove_all(path, ec); }
};
void incremental_fsm_accounting() {
    KvFsm fsm;
    std::map<std::string, std::string> reference;
    std::string command;
    for (unsigned i = 1; i <= 600; ++i) {
        std::vector<KvMutation> batch;
        for (unsigned j = 0; j < 5; ++j) {
            const auto key = "k" + std::to_string((i * 7 + j) % 41);
            const auto op = i % 3 ? KvOperation::Put : KvOperation::Delete;
            const std::string value(i % 100, 'v');
            batch.push_back({op, key, op == KvOperation::Put ? value : ""});
            if (op == KvOperation::Put) reference[key] = value; else reference.erase(key);
        }
        command = encode_write_batch(batch); fsm.apply(i, command);
        std::uint64_t keys = 0, values = 0;
        for (const auto& [k,v] : reference) { keys += k.size(); values += v.size(); }
        const auto status = fsm.capacity();
        check(status.keys == reference.size() && status.key_bytes == keys && status.value_bytes == values, "incremental counters diverged");
        check(status.estimated_bytes == keys + values + reference.size() * 128, "memory estimate mismatch");
        fsm.apply(i, command);
        check(fsm.capacity().value_bytes == values, "identical apply retry double counted");
    }
    const auto image = fsm.snapshot();
    KvFsm restored; restored.restore(600, image);
    check(restored.capacity().estimated_bytes == fsm.capacity().estimated_bytes, "restore lost capacity counters");
    auto broken = image; broken.back() ^= 1;
    unit::expect<Corrupt>([&] { restored.restore(600, broken); });
    check(restored.capacity().keys == reference.size(), "failed restore changed counters");
    restored.apply(601, encode_set("fmaster/request/test", "receipt"));
    check(restored.capacity().dedup_keys == 1 && restored.capacity().dedup_bytes == 27, "dedup receipt accounting wrong");
    restored.apply(602, encode_write_batch({{KvOperation::Delete, "fmaster/request/test", ""}}));
    check(restored.capacity().dedup_keys == 0, "dedup delete did not release accounting");
    restored.restore(0, {}); check(restored.capacity().estimated_bytes == 0, "empty restore retained counters");
    restored.apply(1, encode_set_batch({{"fuser/pool/0000000000000001/request/id", "receipt"},
                                      {"fuser/pool/0000000000000001/data/key/request/id", "value"}}));
    check(restored.capacity().dedup_keys == 1, "user key suffix was mistaken for a receipt namespace");
}
struct Cluster {
    Directory directory; test::LeaseClock clock;
    std::vector<std::shared_ptr<Replica>> replicas;
    Cluster() { for (unsigned i = 0; i < 5; ++i) replicas.push_back(std::make_shared<paused_test::Peer>(directory.path / std::to_string(i))); }
    paused_test::Peer& peer(unsigned i) { return static_cast<paused_test::Peer&>(*replicas[i]); }
    void pause() { for (unsigned i = 0; i < 5; ++i) peer(i).paused = true; }
    void release() { for (unsigned i = 0; i < 5; ++i) { peer(i).paused = false; for (auto* call : peer(i).calls) if (!call->done) call->release(false); } }
};
void pending_reservations_and_lsn() {
    Cluster c; Instance leader(c.replicas, chunkstore::metaspace::root(1), "leader", max_chunk_bytes, std::make_unique<KvFsm>(), &c.clock);
    leader.configure_capacity({260, 1 << 20}); leader.bootstrap(); leader.campaign(); c.pause();
    auto a = leader.propose_async(encode_set("a", "v"));
    auto b = leader.propose_async(encode_set("b", "v"));
    struct Drain { Cluster& c; ~Drain() { c.release(); } } drain{c};
    unit::expect<ResourceExhausted>([&] { leader.propose(encode_set("c", "v")); });
    auto status = leader.status();
    check(status.pending_proposals == 2 && status.reserved_fsm_bytes == 260 && status.kv.keys == 0, "pending writes oversold FSM budget");
    async::poll(); c.release();
    check(a.get() == 1 && b.get() == 2, "rejection consumed an LSN");
    check(leader.status().reserved_fsm_bytes == 0 && leader.status().pending_proposal_bytes == 0, "completed writes leaked reservation");
    unit::expect<ResourceExhausted>([&] { leader.propose(encode_set("c", "v")); });
    leader.propose(encode_write_batch({{KvOperation::Delete, "a", ""}}));
    check(leader.propose(encode_set("c", "v")) == 4, "delete failed to free budget");
    check(leader.status().capacity_rejections == 2, "capacity rejection counter wrong");
}
void overlapping_delete_cannot_lend_space() {
    Cluster c; Instance leader(c.replicas, chunkstore::metaspace::root(1), "leader", max_chunk_bytes, std::make_unique<KvFsm>(), &c.clock);
    leader.bootstrap(); leader.campaign(); leader.propose(encode_set("k", "v")); leader.configure_capacity({130, 1 << 20}); c.pause();
    auto removal = leader.propose_async(encode_write_batch({{KvOperation::Delete, "k", ""}}));
    struct Drain { Cluster& c; ~Drain() { c.release(); } } drain{c};
    unit::expect<ResourceExhausted>([&] { leader.propose(encode_set("k", "v")); });
    async::poll(); c.release(); removal.get();
    leader.propose(encode_set("k", "v")); check(leader.status().kv.estimated_bytes == 130, "released delete did not permit Put");
}
void recovery_bypasses_user_budget() {
    Cluster c; Instance leader(c.replicas, chunkstore::metaspace::root(1), "a", max_chunk_bytes, std::make_unique<KvFsm>(), &c.clock);
    leader.bootstrap(); leader.campaign(); leader.propose(encode_set("persisted", std::string(1000, 'x'))); leader.snapshot(); leader.step_down();
    Instance next(c.replicas, chunkstore::metaspace::root(1), "b", max_chunk_bytes, std::make_unique<KvFsm>(), &c.clock);
    next.configure_capacity({1, 1 << 20}); next.campaign();
    check(next.get("persisted") == std::string(1000, 'x'), "capacity limit blocked committed recovery");
    check(next.status().recovery_checkpoint_bytes > 1000, "checkpoint restore size not observable");
    unit::expect<ResourceExhausted>([&] { next.propose(encode_set("new", "value")); });
    next.propose(encode_write_batch({{KvOperation::Delete, "persisted", ""}}));
    check(next.status().kv.keys == 0, "over-budget recovered shard cannot delete");
    next.configure_capacity({0, 1});
    const auto before = next.status().last_applied;
    unit::expect<ResourceExhausted>([&] { next.propose(encode_set("x", "y")); });
    check(next.status().last_applied == before && next.status().pending_proposals == 0, "byte rejection mutated shard");
}
void atomic_delete_can_record_a_receipt_at_limit() {
    Cluster c; Instance leader(c.replicas, chunkstore::metaspace::root(1), "leader", max_chunk_bytes, std::make_unique<KvFsm>(), &c.clock);
    leader.bootstrap(); leader.campaign(); leader.propose(encode_set("large", std::string(1000, 'x')));
    leader.configure_capacity({leader.status().kv.estimated_bytes, 1 << 20});
    leader.propose(encode_write_batch({{KvOperation::Delete,"large",""},
        {KvOperation::Put,"fmaster/request/deletion","receipt"}}));
    check(!leader.get("large") && leader.get("fmaster/request/deletion") == "receipt", "delete receipt prevented capacity reclamation");
}
void minority_full_disks_preserve_quorum() {
    Cluster c; Instance leader(c.replicas, chunkstore::metaspace::root(1), "leader", max_chunk_bytes, std::make_unique<KvFsm>(), &c.clock);
    leader.bootstrap(); leader.campaign();
    auto full = std::make_shared<DiskCapacity>("unused", DiskCapacity::Options{10000,0,0},
        [] { return DiskCapacity::Sample{100000,1000,true}; }, false);
    c.peer(0).disk.configure_capacity(full); c.peer(1).disk.configure_capacity(full);
    check(leader.propose(encode_set("survived", "quorum")) == 1, "two full disks aborted a healthy three-replica quorum");
    check(leader.get("survived") == "quorum", "quorum-durable capacity-degraded write did not apply");
    check(full->status().rejections >= 2, "test did not exercise replica disk admission");
}
void disk_budget_races_and_hysteresis() {
    DiskCapacity::Sample sample{100000, 30000, true};
    std::function<void()> during_probe;
    DiskCapacity disk("unused", {10000, 5000, 0}, [&] { auto value = sample; if (during_probe) during_probe(); return value; }, false);
    std::optional<DiskCapacity::Reservation> first;
    first.emplace(disk.reserve(12000));
    check(disk.status().pending_bytes == 12288, "allocation rounding missing");
    unit::expect<ResourceExhausted>([&] { disk.reserve(8000); });
    during_probe = [&] { first.reset(); };
    disk.refresh(); during_probe = {};
    check(disk.status().spent_bytes == 12288, "sample race refunded just-completed IO");
    unit::expect<ResourceExhausted>([&] { disk.reserve(8000); });
    sample.available = 10000; disk.refresh(); check(!disk.status().write_allowed, "floor did not block writes");
    sample.available = 14000; disk.refresh(); check(!disk.status().write_allowed, "resume hysteresis ignored");
    sample.available = 17000; disk.refresh(); check(disk.status().write_allowed, "capacity recovery did not resume");
    sample.healthy = false; disk.refresh(); unit::expect<ResourceExhausted>([&] { disk.reserve(1); });
    DiskCapacity unlimited("unused", {}, [] { return DiskCapacity::Sample{}; }, false);
    auto no_limit = unlimited.reserve(UINT64_MAX); check(!unlimited.status().enabled, "default unexpectedly enabled admission");
}
void background_inventory_categories_and_shutdown() {
    Directory d; const auto root = d.path / "archive.trash";
    const auto put = [&](const char* name, const char* data) {
        const auto path = root / name; std::filesystem::create_directories(path.parent_path());
        std::ofstream(path) << data;
    };
    put("aa/plain.open", "1234"); put("aa/.trash/held.open", "123");
    put(".meta_space/pg-1/retired.trash", "12"); put(".meta_space/pg-1/live.meta", "1");
    put("aa/staged.creating", "12345");
    DiskCapacity capacity(root, {});
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (!capacity.status().scan_unix_ms && std::chrono::steady_clock::now() < deadline)
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    const auto state = capacity.status();
    check(state.files == 5 && state.file_bytes == 15 && state.scan_errors == 0, "background inventory incomplete");
    check(state.trash_bytes == 5 && state.meta_bytes == 3 && state.repair_bytes == 5,
          "root name or category overlap corrupted file statistics");
}
void online_policy_preserves_reservations() {
    DiskCapacity disk("unused", {4096, 0, 0}, [] { return DiskCapacity::Sample{65536,32768,true}; }, false);
    auto held = disk.reserve(8192);
    disk.configure({30000, 0, 0, 0, 1});
    check(disk.status().pending_bytes == 8192 && disk.status().scan_entries_per_second == 0, "reconfigure refunded pending IO");
    unit::expect<ResourceExhausted>([&] { disk.reserve(1); });
    disk.configure({4096, 0, 0, 100, 2});
    auto resumed = disk.reserve(4096);
    check(disk.status().pending_bytes == 12288 && disk.status().scan_budget_ms == 2, "online resume lost accounting");
    unit::expect<std::invalid_argument>([&] { disk.configure({0,0,100}); });
    check(disk.status().floor_bytes == 4096, "invalid configuration partially applied");
}
void storage_rejects_before_mutating() {
    Directory d;
    DiskCapacity::Sample sample{1000000, 900000, true};
    auto disk = std::make_shared<DiskCapacity>(d.path, DiskCapacity::Options{100000,0,0}, [&] { return sample; }, false);
    ChunkStore chunks(d.path); chunks.configure_capacity(disk);
    const std::string id(32, '1'); chunks.create_chunk(id, 10000); chunks.append(id, "data");
    FileReplica metadata(d.path / "meta"); metadata.configure_capacity(disk); metadata.create(test::part("m"), 1024); metadata.write(test::part("m"), 0, "hello");
    sample.available = 100000; disk->refresh();
    unit::expect<ResourceExhausted>([&] { chunks.append(id, "more"); });
    check(chunks.read_chunk(id, 0, 4) == "data", "capacity rejection poisoned normal reads");
    unit::expect<ResourceExhausted>([&] { chunks.create_chunk(std::string(32, '2'), 10000); });
    unit::expect<ResourceExhausted>([&] { metadata.write(test::part("m"), 5, "more"); });
    check(metadata.read(test::part("m")).data == "hello", "capacity rejection latched metadata store");
    metadata.write(test::part("m"), 0, "hello"); // Idempotent retries do not consume space.
    metadata.write(test::part("m"), 5, {}, true); chunks.freeze_chunk(id);
    chunks.delete_chunk(id); // Trash retention is unaffected.
    sample.available = 900000; disk->refresh();
    metadata.create(test::part("next"), 1024); metadata.write(test::part("next"), 0, "resumed");
    check(metadata.read(test::part("next")).data == "resumed", "disk budget recovery failed");
}
}
int main() { return unit::run({
    {"online policy retains reservations", online_policy_preserves_reservations},
    {"incremental FSM counters and restore", incremental_fsm_accounting},
    {"pending growth reservation and no LSN holes", pending_reservations_and_lsn},
    {"pending delete cannot lend capacity", overlapping_delete_cannot_lend_space},
    {"recovery exceeds admission budget safely", recovery_bypasses_user_budget},
    {"atomic delete retains receipt at limit", atomic_delete_can_record_a_receipt_at_limit},
    {"two full replicas preserve quorum writes", minority_full_disks_preserve_quorum},
    {"disk reservations race and hysteresis", disk_budget_races_and_hysteresis},
    {"background file categories and monitor shutdown", background_inventory_categories_and_shutdown},
    {"storage rejects before mutation and permits reads/deletes", storage_rejects_before_mutating}
}); }
