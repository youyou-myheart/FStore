#include "fha/fha_fsm.hpp"
#include "fha/fha_instance.hpp"
#include "support/chunk_ids.hpp"
#include "support/lease_clock.hpp"
#include "support/unit.hpp"

#include <cstdlib>
#include <filesystem>
#include <iostream>
#include <string>
#include <unistd.h>
#include <vector>

using namespace chunkstore::fha;
using unit::check;

namespace {

struct TempDir {
    std::filesystem::path path;
    explicit TempDir(const char* prefix) {
        std::string tmpl = std::string("/tmp/") + prefix + "-XXXXXX";
        std::vector<char> buf(tmpl.begin(), tmpl.end());
        buf.push_back('\0');
        if (!::mkdtemp(buf.data())) throw std::runtime_error("mkdtemp failed");
        path = buf.data();
    }
    ~TempDir() {
        std::error_code ec;
        std::filesystem::remove_all(path, ec);
    }
};

struct Cluster {
    test::LeaseClock clock;
    TempDir dir{"fha-tiered-int"};
    std::vector<std::shared_ptr<Replica>> replicas;

    Cluster() {
        for (int i = 0; i < 5; ++i) {
            replicas.push_back(std::make_shared<FileReplica>(dir.path / ("replica-" + std::to_string(i))));
        }
    }

    std::unique_ptr<KvFsm> make_tiered_fsm(const std::string& name, std::uint64_t flush_bytes = 16 * 1024) {
        KvFsmOptions opts;
        opts.mode = FsmMode::Tiered;
        opts.memtable_flush_bytes = flush_bytes;
        opts.block_cache_bytes = 64 * 1024;
        opts.l0_compaction_trigger = 3;
        opts.l1_target_file_bytes = 64 * 1024;
        opts.sst_dir = dir.path / ("sst-" + name);
        return std::make_unique<KvFsm>(std::move(opts));
    }
};

// 1. Real 5-replica FHA Instance with Tiered KvFsm:
//    Leader writes -> multiple MemTable flushes + L0->L1 compactions -> Follower incremental catch_up ->
//    Leader shared FKV1 checkpoint -> post-checkpoint writes -> step_down ->
//    Fresh 3rd node campaigns and recovers from shared checkpoint + WAL into Tiered L1 SSTs!
void test_replicated_tiered_checkpoint_and_failover() {
    Cluster c;
    auto primary_fsm = c.make_tiered_fsm("node-a");
    auto* primary_kv = primary_fsm.get();
    Instance primary(c.replicas, chunkstore::metaspace::root(1), "node-a", max_chunk_bytes, std::move(primary_fsm), &c.clock);
    primary.bootstrap();
    primary.campaign();

    // Write 300 keys (~150 KiB) + batch overwrites/deletes to trigger flushes & compactions.
    const std::string val(400, 'T');
    for (int i = 0; i < 300; ++i) {
        primary.propose(encode_set("obj/" + std::to_string(10000 + i), val));
    }
    primary.propose(encode_write_batch({
        {KvOperation::Delete, "obj/10010", {}},
        {KvOperation::Delete, "obj/10020", {}},
        {KvOperation::Put, "obj/10030", "overwritten-before-ckpt"},
    }));

    primary_kv->wait_for_background();
    check(primary_kv->tiered_stats().flushes_total >= 5, "primary should have flushed multiple L0 SSTs");
    check(primary_kv->tiered_stats().compactions_total >= 1, "primary should have compacted L0->L1");
    check(primary_kv->capacity().estimated_bytes < 32 * 1024, "primary hot RAM should remain bounded");

    // Follower with Tiered KvFsm catches up incrementally.
    auto follower_fsm = c.make_tiered_fsm("node-b");
    auto* follower_kv = follower_fsm.get();
    Instance follower(c.replicas, chunkstore::metaspace::root(1), "node-b", max_chunk_bytes, std::move(follower_fsm), &c.clock);
    primary.heartbeat();
    follower.catch_up();
    follower_kv->wait_for_background();

    check(follower.status().last_applied == primary.status().last_applied, "follower LSN behind primary");
    check(follower.get("obj/10005") == val, "follower missing flushed key");
    check(!follower.get("obj/10010").has_value(), "follower missing tombstone delete");
    check(follower.get("obj/10030") == "overwritten-before-ckpt", "follower missing overwrite");
    check(follower_kv->tiered_stats().flushes_total >= 5, "follower should also spill to SSTs");

    // Publish shared FKV1 checkpoint from Tiered primary, then write more post-checkpoint WAL entries.
    primary.snapshot();
    for (int i = 0; i < 40; ++i) {
        primary.propose(encode_set("post/" + std::to_string(100 + i), "after-ckpt-" + std::to_string(i)));
    }
    primary.propose(encode_write_batch({
        {KvOperation::Delete, "obj/10050", {}},
        {KvOperation::Put, "obj/10000", "updated-after-ckpt"},
    }));
    const auto expected_scan = primary.scan("", std::nullopt, 4096);
    const auto expected_lsn = primary.status().last_applied;

    // Leader steps down; brand-new 3rd Tiered node campaigns and recovers from checkpoint + WAL!
    primary.step_down();
    auto recovery_fsm = c.make_tiered_fsm("node-c");
    auto* recovery_kv = recovery_fsm.get();
    Instance standby(c.replicas, chunkstore::metaspace::root(1), "node-c", max_chunk_bytes, std::move(recovery_fsm), &c.clock);
    standby.campaign();

    check(standby.status().leader, "new tiered node failed to become leader");
    check(standby.status().last_applied == expected_lsn, "recovered tiered leader LSN mismatch");
    check(standby.scan("", std::nullopt, 4096) == expected_scan, "recovered tiered leader full scan mismatch");
    check(recovery_kv->tiered_stats().l1_count >= 1, "streaming checkpoint recovery should populate L1 SSTs");
    check(recovery_kv->capacity().estimated_bytes < 48 * 1024, "recovered tiered leader hot RAM exceeded bound");

    // New leader continues accepting writes cleanly.
    standby.propose(encode_set("new-leader/k1", "ok"));
    check(standby.get("new-leader/k1") == "ok", "new tiered leader write failed");
    std::cout << "[PASS] test_replicated_tiered_checkpoint_and_failover\n";
}

// 2. Rolling upgrade / cross-mode failover: Memory Leader -> Tiered Leader -> Memory Leader.
void test_cross_mode_rolling_failover() {
    Cluster c;

    // Phase 1: Pure Memory Leader writes 200 keys + checkpoint + post-checkpoint writes.
    Instance mem_leader(c.replicas, chunkstore::metaspace::root(2), "mem-1", max_chunk_bytes, std::make_unique<KvFsm>(), &c.clock);
    mem_leader.bootstrap();
    mem_leader.campaign();
    for (int i = 0; i < 200; ++i) {
        mem_leader.propose(encode_set("m/" + std::to_string(1000 + i), std::string(300, 'M')));
    }
    mem_leader.snapshot();
    mem_leader.propose(encode_set("m/tail-1", "from-memory"));
    const auto snap_after_p1 = mem_leader.scan("", std::nullopt, 4096);
    mem_leader.step_down();

    // Phase 2: Tiered node takes over from Memory Leader's checkpoint + WAL.
    auto tiered_fsm = c.make_tiered_fsm("tiered-2", 12 * 1024);
    auto* tiered_kv = tiered_fsm.get();
    Instance tiered_leader(c.replicas, chunkstore::metaspace::root(2), "tiered-2", max_chunk_bytes, std::move(tiered_fsm), &c.clock);
    tiered_leader.campaign();
    check(tiered_leader.scan("", std::nullopt, 4096) == snap_after_p1, "Memory -> Tiered failover data mismatch");
    check(tiered_kv->tiered_stats().l1_count >= 1, "Tiered takeover should spill Memory checkpoint into L1 SSTs");

    // Tiered Leader mutates + checkpoints + steps down.
    for (int i = 0; i < 150; ++i) {
        tiered_leader.propose(encode_set("t/" + std::to_string(1000 + i), std::string(300, 'T')));
    }
    tiered_leader.propose(encode_write_batch({{KvOperation::Delete, "m/1000", {}}, {KvOperation::Put, "m/1001", "edited-by-tiered"}}));
    tiered_leader.snapshot();
    tiered_leader.propose(encode_set("t/tail-2", "from-tiered"));
    const auto snap_after_p2 = tiered_leader.scan("", std::nullopt, 4096);
    tiered_leader.step_down();

    // Phase 3: Pure Memory node takes over from Tiered Leader's checkpoint + WAL.
    Instance mem_leader2(c.replicas, chunkstore::metaspace::root(2), "mem-3", max_chunk_bytes, std::make_unique<KvFsm>(), &c.clock);
    mem_leader2.campaign();
    check(mem_leader2.scan("", std::nullopt, 4096) == snap_after_p2, "Tiered -> Memory failover data mismatch");
    check(!mem_leader2.get("m/1000").has_value(), "delete by Tiered leader lost on Memory takeover");
    check(mem_leader2.get("m/1001") == "edited-by-tiered", "overwrite by Tiered leader lost on Memory takeover");
    check(mem_leader2.get("t/tail-2") == "from-tiered", "post-checkpoint WAL lost on Memory takeover");

    std::cout << "[PASS] test_cross_mode_rolling_failover\n";
}

} // namespace

int main() {
    test_replicated_tiered_checkpoint_and_failover();
    test_cross_mode_rolling_failover();
    return 0;
}
