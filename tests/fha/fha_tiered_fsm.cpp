#include "fha/fha_fsm.hpp"
#include "fha/fha_routing.hpp"
#include "shard/shard_service.hpp"

#include <cassert>
#include <filesystem>
#include <iostream>
#include <random>
#include <string>
#include <thread>
#include <unistd.h>
#include <vector>

using namespace chunkstore;
using namespace chunkstore::fha;

namespace {

void require(bool cond, const char* msg) {
    if (!cond) {
        std::cerr << "FAIL: " << msg << "\n";
        std::abort();
    }
}

std::filesystem::path make_temp_dir(const std::string& suffix) {
    auto p = std::filesystem::temp_directory_path() / ("fha-tiered-test-" + suffix + "-" + std::to_string(::getpid()));
    std::error_code ec;
    std::filesystem::remove_all(p, ec);
    std::filesystem::create_directories(p);
    return p;
}

void assert_equal_state(const KvFsm& mem, const KvFsm& tiered, const std::vector<std::string>& probe_keys) {
    require(mem.last_applied() == tiered.last_applied(), "last_applied mismatch");
    require(mem.size() == tiered.size(), "size mismatch");
    const auto mc = mem.capacity();
    const auto tc = tiered.capacity();
    require(mc.keys == tc.keys, "capacity.keys mismatch");
    require(mc.key_bytes == tc.key_bytes, "capacity.key_bytes mismatch");
    require(mc.value_bytes == tc.value_bytes, "capacity.value_bytes mismatch");
    require(mc.dedup_keys == tc.dedup_keys, "capacity.dedup_keys mismatch");
    require(mc.dedup_bytes == tc.dedup_bytes, "capacity.dedup_bytes mismatch");

    for (const auto& k : probe_keys) {
        const auto mv = mem.get(k);
        const auto tv = tiered.get(k);
        require(mv == tv, ("get() mismatch for key " + k).c_str());
    }

    // Forward full scan
    bool m_more = false, t_more = false;
    const auto m_fwd = mem.scan("", std::nullopt, 4096, SIZE_MAX, &m_more);
    const auto t_fwd = tiered.scan("", std::nullopt, 4096, SIZE_MAX, &t_more);
    require(m_more == t_more && m_fwd == t_fwd, "forward full scan mismatch");

    // Reverse full scan
    const auto m_rev = mem.scan("", std::nullopt, 4096, SIZE_MAX, &m_more, std::nullopt, std::nullopt, true);
    const auto t_rev = tiered.scan("", std::nullopt, 4096, SIZE_MAX, &t_more, std::nullopt, std::nullopt, true);
    require(m_more == t_more && m_rev == t_rev, "reverse full scan mismatch");

    // Prefix + pagination + range scan
    for (const char* prefix : {"k/", "fmaster/request/", "z/"}) {
        const auto m_p = mem.scan(prefix, std::nullopt, 17, SIZE_MAX, &m_more);
        const auto t_p = tiered.scan(prefix, std::nullopt, 17, SIZE_MAX, &t_more);
        require(m_more == t_more && m_p == t_p, "prefix scan page 1 mismatch");
        if (!m_p.empty()) {
            const auto m_p2 = mem.scan(prefix, m_p.back().key, 17, SIZE_MAX, &m_more);
            const auto t_p2 = tiered.scan(prefix, t_p.back().key, 17, SIZE_MAX, &t_more);
            require(m_more == t_more && m_p2 == t_p2, "prefix scan page 2 mismatch");
        }
        const auto m_rp = mem.scan(prefix, std::nullopt, 17, SIZE_MAX, &m_more, std::nullopt, std::nullopt, true);
        const auto t_rp = tiered.scan(prefix, std::nullopt, 17, SIZE_MAX, &t_more, std::nullopt, std::nullopt, true);
        require(m_more == t_more && m_rp == t_rp, "reverse prefix scan page 1 mismatch");
        if (!m_rp.empty()) {
            const auto m_rp2 = mem.scan(prefix, m_rp.back().key, 17, SIZE_MAX, &m_more, std::nullopt, std::nullopt, true);
            const auto t_rp2 = tiered.scan(prefix, t_rp.back().key, 17, SIZE_MAX, &t_more, std::nullopt, std::nullopt, true);
            require(m_more == t_more && m_rp2 == t_rp2, "reverse prefix scan page 2 mismatch");
        }
    }

    // Byte-for-byte identical FKV1 snapshot!
    require(mem.snapshot() == tiered.snapshot(), "FKV1 snapshot bytes mismatch");
}

void test_differential_memory_vs_tiered() {
    const auto dir = make_temp_dir("diff");
    KvFsm mem;
    KvFsmOptions opts;
    opts.mode = FsmMode::Tiered;
    opts.memtable_flush_bytes = 8 * 1024;
    opts.block_cache_bytes = 32 * 1024;
    opts.l0_compaction_trigger = 3;
    opts.l1_target_file_bytes = 64 * 1024;
    opts.sst_dir = dir;
    KvFsm tiered(opts);

    require(mem.mode() == FsmMode::Memory, "default mode should be Memory");
    require(tiered.mode() == FsmMode::Tiered, "tiered mode should be Tiered");

    std::vector<std::string> keys;
    std::uint64_t lsn = 0;

    // 1. Insert 300 keys (including dedup keys & empty values) to trigger multiple flushes + compactions.
    for (int i = 0; i < 300; ++i) {
        std::string k = (i % 5 == 0)
            ? ("fmaster/request/req-" + std::to_string(1000 + i))
            : ("k/" + std::to_string(1000 + i));
        std::string v = (i % 11 == 0) ? std::string{} : std::string(120 + (i % 64), static_cast<char>('a' + (i % 26)));
        keys.push_back(k);
        const auto cmd = encode_set(k, v);
        ++lsn;
        mem.apply(lsn, cmd);
        tiered.apply(lsn, cmd);
    }
    keys.push_back("k/nonexistent");
    keys.push_back("z/missing");

    assert_equal_state(mem, tiered, keys);
    tiered.wait_for_background();
    const auto st1 = tiered.tiered_stats();
    require(st1.flushes_total >= 4, "expected multiple MemTable flushes");
    require(st1.compactions_total >= 1, "expected at least one L0->L1 compaction");
    require(st1.sst_bytes > 0, "expected non-zero SST bytes");

    // 2. Overwrite, delete (across L0/L1), and resurrect keys in write batches.
    for (int round = 0; round < 6; ++round) {
        std::vector<KvMutation> batch;
        for (int j = 0; j < 25; ++j) {
            const int idx = (round * 25 + j) % 300;
            const auto& k = keys[idx];
            if (j % 3 == 0) {
                batch.push_back({KvOperation::Delete, k, {}});
            } else {
                batch.push_back({KvOperation::Put, k, "updated-r" + std::to_string(round) + "-" + std::string(90, 'X')});
            }
        }
        const auto cmd = encode_write_batch(batch);
        ++lsn;
        mem.apply(lsn, cmd);
        tiered.apply(lsn, cmd);
    }

    // Resurrect previously deleted keys
    {
        std::vector<KvMutation> batch;
        for (int j = 0; j < 30; j += 3) {
            batch.push_back({KvOperation::Put, keys[j], "resurrected-val"});
        }
        const auto cmd = encode_write_batch(batch);
        ++lsn;
        mem.apply(lsn, cmd);
        tiered.apply(lsn, cmd);
    }

    // Watched write command
    {
        WatchPolicy policy;
        policy.prefixes = {"k/"};
        const auto cmd = encode_watched(encode_set("k/watched-1", "watch-value"), policy);
        ++lsn;
        mem.apply(lsn, cmd);
        tiered.apply(lsn, cmd);
        keys.push_back("k/watched-1");
    }

    assert_equal_state(mem, tiered, keys);
    std::filesystem::remove_all(dir);
    std::cout << "[PASS] test_differential_memory_vs_tiered\n";
}

void test_ram_bounding_cache_and_gc() {
    const auto dir = make_temp_dir("ram");
    KvFsmOptions opts;
    opts.mode = FsmMode::Tiered;
    opts.memtable_flush_bytes = 16 * 1024;
    opts.block_cache_bytes = 64 * 1024;
    opts.l0_compaction_trigger = 3;
    opts.l1_target_file_bytes = 64 * 1024;
    opts.sst_dir = dir;
    KvFsm tiered(opts);

    // Write ~400 KiB of KV payload.
    const std::string payload(512, 'V');
    for (std::uint64_t i = 1; i <= 800; ++i) {
        tiered.apply(i, encode_set("blob/" + std::to_string(100000 + i), payload));
    }
    tiered.wait_for_background();

    const auto cap = tiered.capacity();
    require(cap.keys == 800, "expected 800 logical keys");
    require(cap.value_bytes == 800ULL * 512ULL, "expected 400 KiB logical value bytes");
    // Hot RAM footprint (estimated_bytes) must stay far below total logical payload!
    require(cap.estimated_bytes < 32 * 1024, "hot RAM exceeded MemTable bound");

    // Repeated reads of hot keys should hit the LRU Block Cache.
    for (int r = 0; r < 5; ++r) {
        for (int i = 10; i <= 30; ++i) {
            auto v = tiered.get("blob/" + std::to_string(100000 + i));
            require(v.has_value() && *v == payload, "hot read value mismatch");
        }
    }
    const auto st = tiered.tiered_stats();
    require(st.flushes_total >= 15, "expected >= 15 flushes");
    require(st.compactions_total >= 4, "expected >= 4 compactions");
    require(st.block_cache_hits > 50, "expected LRU block cache hits");

    // Verify retired SST files were cleaned up from disk.
    tiered.compact_ssts();
    const auto st_after = tiered.tiered_stats();
    std::size_t files_on_disk = 0;
    for (const auto& entry : std::filesystem::directory_iterator(dir)) {
        if (entry.is_regular_file()) ++files_on_disk;
    }
    require(files_on_disk == st_after.sst_count, "retired SST files should be unlinked from disk");

    std::filesystem::remove_all(dir);
    std::cout << "[PASS] test_ram_bounding_cache_and_gc (flushes=" << st.flushes_total
              << ", compactions=" << st.compactions_total
              << ", cache_hits=" << st.block_cache_hits
              << ", hot_ram=" << cap.estimated_bytes << "B vs logical=" << cap.value_bytes << "B)\n";
}

void test_background_freeze_snapshot_and_cross_mode_restore() {
    const auto dir1 = make_temp_dir("snap1");
    const auto dir2 = make_temp_dir("snap2");
    KvFsmOptions opts;
    opts.mode = FsmMode::Tiered;
    opts.memtable_flush_bytes = 8 * 1024;
    opts.block_cache_bytes = 32 * 1024;
    opts.l0_compaction_trigger = 3;
    opts.sst_dir = dir1;
    KvFsm tiered(opts);

    std::uint64_t lsn = 0;
    for (int i = 0; i < 150; ++i) {
        tiered.apply(++lsn, encode_set("item/" + std::to_string(1000 + i), std::string(150, static_cast<char>('A' + (i % 26)))));
    }
    const std::string expected_snap = tiered.snapshot();
    const std::uint64_t snap_lsn = tiered.last_applied();

    // Freeze snapshot and serialize on a background thread while owner continues writing/deleting.
    auto source = tiered.freeze_snapshot();
    std::string bg_snap;
    std::thread bg([&] {
        source([&](std::string_view part) { bg_snap.append(part); });
    });

    // Apply concurrent mutations on owner thread while background snapshot runs.
    for (int i = 0; i < 40; ++i) {
        tiered.apply(++lsn, encode_set("item/" + std::to_string(1000 + i), "post-freeze-" + std::to_string(i)));
    }
    tiered.apply(++lsn, encode_write_batch({
        {KvOperation::Delete, "item/1050", {}},
        {KvOperation::Delete, "item/1051", {}},
        {KvOperation::Put, "item/9999", "new-after-freeze"},
    }));

    bg.join();
    tiered.finish_snapshot();
    while (!tiered.merge_snapshot(16)) {}

    require(bg_snap == expected_snap, "background frozen snapshot must match pre-freeze state exactly");
    require(tiered.get("item/1000") == "post-freeze-0", "post-freeze overwrite lost");
    require(!tiered.get("item/1050").has_value(), "post-freeze delete lost");
    require(tiered.get("item/9999") == "new-after-freeze", "post-freeze insert lost");

    // Cross-mode restore: Tiered FKV1 snapshot -> Memory KvFsm.
    KvFsm mem_restored;
    mem_restored.restore(snap_lsn, bg_snap);
    require(mem_restored.size() == 150, "Memory restore size mismatch");
    require(mem_restored.snapshot() == expected_snap, "Memory restore snapshot mismatch");

    // Cross-mode restore: Memory FKV1 snapshot -> fresh Tiered KvFsm (streaming into L1 SSTs).
    KvFsmOptions opts2 = opts;
    opts2.sst_dir = dir2;
    KvFsm tiered_restored(opts2);
    tiered_restored.restore(snap_lsn, mem_restored.snapshot());
    require(tiered_restored.size() == 150, "Tiered restore size mismatch");
    require(tiered_restored.tiered_stats().l1_count >= 1, "Tiered streaming restore should spill into L1 SSTs");
    require(tiered_restored.capacity().estimated_bytes < 16 * 1024, "Tiered streaming restore should bound hot RAM");
    require(tiered_restored.snapshot() == expected_snap, "Tiered restore snapshot mismatch");

    std::filesystem::remove_all(dir1);
    std::filesystem::remove_all(dir2);
    std::cout << "[PASS] test_background_freeze_snapshot_and_cross_mode_restore\n";
}

void test_config_validation() {
    auto make_base = [] {
        ::fstore::fha::control::v1::Config cfg;
        cfg.set_node_id("node-1");
        cfg.set_bucket_count(16);
        for (int i = 1; i <= 5; ++i) cfg.add_meta_endpoints("127.0.0.1:" + std::to_string(9000 + i));
        auto* shard = cfg.add_shards();
        shard->set_id(1);
        shard->set_root_chunk_id(metaspace::root(1));
        auto* b = shard->add_buckets();
        b->set_begin(0);
        b->set_end(16);
        return cfg;
    };

    // Default -> memory
    auto c1 = validate_control_config(make_base());
    require(c1.fsm_mode() == "memory", "default fsm_mode must be memory");

    // Explicit tiered
    auto c2 = make_base();
    c2.set_fsm_mode("tiered");
    c2.set_fsm_memtable_bytes(16ULL << 20);
    c2.set_fsm_block_cache_bytes(64ULL << 20);
    auto v2 = validate_control_config(c2);
    require(v2.fsm_mode() == "tiered", "explicit tiered mode failed");

    // Invalid mode rejected
    bool threw = false;
    try {
        auto c3 = make_base();
        c3.set_fsm_mode("rocksdb");
        (void)validate_control_config(c3);
    } catch (const std::invalid_argument&) {
        threw = true;
    }
    require(threw, "invalid fsm_mode should be rejected");

    // tiered with kv_fsm=false rejected
    threw = false;
    try {
        auto c4 = make_base();
        c4.set_kv_fsm(false);
        c4.set_fsm_mode("tiered");
        (void)validate_control_config(c4);
    } catch (const std::invalid_argument&) {
        threw = true;
    }
    require(threw, "tiered mode with kv_fsm=false should be rejected");

    std::cout << "[PASS] test_config_validation\n";
}

class CountingChunkStore final : public SstChunkStore {
public:
    explicit CountingChunkStore(std::filesystem::path dir) : inner_(std::move(dir)) {}
    std::string write_chunk(std::uint64_t file_id, std::string_view data) override {
        ++writes;
        return inner_.write_chunk(file_id, data);
    }
    std::string read_range(std::string_view chunk_id, std::uint64_t offset, std::size_t length) const override {
        ++reads;
        return inner_.read_range(chunk_id, offset, length);
    }
    std::uint64_t chunk_size(std::string_view chunk_id) const override {
        return inner_.chunk_size(chunk_id);
    }
    void delete_chunk(std::string_view chunk_id) noexcept override {
        ++deletes;
        inner_.delete_chunk(chunk_id);
    }
    mutable std::uint64_t writes = 0, reads = 0, deletes = 0;
private:
    DirectorySstChunkStore inner_;
};

void test_binary_keys_empty_values_and_0xff_prefix() {
    const auto dir = make_temp_dir("binary");
    KvFsm mem;
    KvFsmOptions opts;
    opts.mode = FsmMode::Tiered;
    opts.memtable_flush_bytes = 2048;
    opts.block_cache_bytes = 8192;
    opts.l0_compaction_trigger = 2;
    opts.sst_dir = dir;
    KvFsm tiered(opts);

    std::vector<std::pair<std::string, std::string>> pairs = {
        {"", "empty-key-val"},
        {std::string("\x00", 1), "null-byte"},
        {std::string("\x00\x00", 2), ""},
        {std::string("\x00\xff", 2), "mid-binary"},
        {std::string("\xfe\xff", 2), "before-ff"},
        {std::string("\xff", 1), "single-ff"},
        {std::string("\xff\x00", 2), "ff-zero"},
        {std::string("\xff\xff", 2), "double-ff"},
        {std::string("\xff\xff\x01", 3), "double-ff-one"},
        {std::string("\xff\xff\xff", 3), "triple-ff"},
    };
    std::vector<std::string> probe_keys;
    std::uint64_t lsn = 0;
    for (int i = 0; i < 40; ++i) {
        std::string k = std::string("\xff\xff", 2) + "/k-" + std::to_string(100 + i);
        pairs.emplace_back(k, std::string(128, static_cast<char>(i & 0xff)));
    }
    for (const auto& [k, v] : pairs) {
        probe_keys.push_back(k);
        const auto cmd = encode_set(k, v);
        ++lsn;
        mem.apply(lsn, cmd);
        tiered.apply(lsn, cmd);
    }
    assert_equal_state(mem, tiered, probe_keys);

    // Explicit 0xff prefix forward & reverse scan
    const std::string ff_prefix("\xff\xff", 2);
    bool m_more = false, t_more = false;
    require(mem.scan(ff_prefix, std::nullopt, 100, SIZE_MAX, &m_more) ==
            tiered.scan(ff_prefix, std::nullopt, 100, SIZE_MAX, &t_more) && m_more == t_more,
            "0xff prefix forward scan mismatch");
    require(mem.scan(ff_prefix, std::nullopt, 100, SIZE_MAX, &m_more, std::nullopt, std::nullopt, true) ==
            tiered.scan(ff_prefix, std::nullopt, 100, SIZE_MAX, &t_more, std::nullopt, std::nullopt, true) && m_more == t_more,
            "0xff prefix reverse scan mismatch");

    tiered.wait_for_background();
    std::error_code ec;
    std::filesystem::remove_all(dir, ec);
    std::cout << "[PASS] test_binary_keys_empty_values_and_0xff_prefix\n";
}

void test_lru_cache_eviction_and_bloom_skip() {
    const auto dir = make_temp_dir("bloom");
    auto counting = std::make_shared<CountingChunkStore>(dir);
    KvFsmOptions opts;
    opts.mode = FsmMode::Tiered;
    opts.memtable_flush_bytes = 8 * 1024;
    opts.block_cache_bytes = 20 * 1024; // Small cache to force eviction
    opts.l0_compaction_trigger = 3;
    opts.custom_sst_store = counting;
    KvFsm tiered(opts);

    const std::string val(256, 'B');
    for (std::uint64_t i = 1; i <= 300; ++i) {
        tiered.apply(i, encode_set("key-" + std::to_string(10000 + i), val));
    }
    tiered.compact_ssts();

    // Query 200 non-existent keys inside [min_key, max_key]: Bloom filter should skip almost all disk reads!
    const std::uint64_t reads_before_misses = counting->reads;
    for (int i = 0; i < 200; ++i) {
        auto v = tiered.get("key-10" + std::to_string(100 + i) + "-missing");
        require(!v.has_value(), "missing key unexpectedly found");
    }
    const std::uint64_t reads_for_misses = counting->reads - reads_before_misses;
    // With 10-bit/key Bloom (~0.8% FPR), expect << 20 disk reads out of 200 misses.
    require(reads_for_misses < 25, "Bloom filter failed to skip non-existent SST lookups");

    // Read all 300 keys to exercise LRU eviction and verify cache stays within budget.
    for (int i = 1; i <= 300; ++i) {
        auto v = tiered.get("key-" + std::to_string(10000 + i));
        require(v.has_value() && *v == val, "key read failed during cache eviction");
    }
    const auto st = tiered.tiered_stats();
    require(st.block_cache_bytes <= opts.block_cache_bytes, "LRU block cache exceeded configured byte budget");
    require(counting->deletes > 0, "expected retired SST chunks to be deleted");

    std::filesystem::remove_all(dir);
    std::cout << "[PASS] test_lru_cache_eviction_and_bloom_skip (bloom_miss_reads=" << reads_for_misses
              << "/200, cache_bytes=" << st.block_cache_bytes << "/" << opts.block_cache_bytes << ")\n";
}

void test_owner_thread_enforcement() {
    const auto dir = make_temp_dir("owner");
    KvFsmOptions opts;
    opts.mode = FsmMode::Tiered;
    opts.sst_dir = dir;
    KvFsm tiered(opts);
    tiered.apply(1, encode_set("k", "v"));

    bool threw_get = false, threw_flush = false;
    std::thread other([&] {
        try { (void)tiered.get("k"); } catch (const Conflict&) { threw_get = true; }
        try { tiered.flush_memtable(); } catch (const Conflict&) { threw_flush = true; }
    });
    other.join();
    require(threw_get && threw_flush, "non-owner thread access must throw Conflict");
    std::filesystem::remove_all(dir);
    std::cout << "[PASS] test_owner_thread_enforcement\n";
}

// Phase 1 + Phase 2: Multi-level L0->L1->L2->L3 Leveled Compaction + Tombstone
// safety across deep levels (deleted keys stored in L2/L3 must NEVER resurrect
// during L0->L1 compaction!).
void test_multilevel_leveled_compaction_and_tombstone_safety() {
    const auto dir = make_temp_dir("multilevel");
    KvFsm mem;
    KvFsmOptions opts;
    opts.mode = FsmMode::Tiered;
    opts.memtable_flush_bytes = 8 * 1024;
    opts.block_cache_bytes = 64 * 1024;
    opts.l0_compaction_trigger = 2;
    opts.l1_target_file_bytes = 32 * 1024;
    opts.l1_max_bytes = 64 * 1024;     // Small L1 cap to force L1 -> L2 -> L3!
    opts.level_multiplier = 2;          // L1=64KiB, L2=128KiB, L3=256KiB
    opts.async_flush = true;
    opts.async_compaction = true;
    opts.sst_dir = dir;
    KvFsm tiered(opts);

    std::vector<std::string> keys;
    std::uint64_t lsn = 0;
    const std::string val_v1(512, '1');
    const std::string val_v2(512, '2');

    // Step 1: Write 900 keys (~450 KiB) -> forces spills all the way into L2 and L3!
    for (int i = 0; i < 900; ++i) {
        std::string k = "ml/" + std::to_string(100000 + i);
        keys.push_back(k);
        const auto cmd = encode_set(k, val_v1);
        ++lsn;
        mem.apply(lsn, cmd);
        tiered.apply(lsn, cmd);
    }
    tiered.wait_for_background();
    const auto st_deep = tiered.tiered_stats();
    require(st_deep.level_counts[2] > 0 || st_deep.level_counts[3] > 0,
            "expected leveled compaction to push SSTs into L2/L3");

    // Step 2: Delete 150 keys that now reside in L2/L3 and overwrite 150 keys,
    // triggering L0->L1 compaction while older versions still live in L2/L3!
    for (int i = 0; i < 150; ++i) {
        const auto del_cmd = encode_write_batch({
            {KvOperation::Delete, keys[i * 5], {}},
            {KvOperation::Put, keys[i * 5 + 1], val_v2},
        });
        ++lsn;
        mem.apply(lsn, del_cmd);
        tiered.apply(lsn, del_cmd);
    }
    // Write a few more keys to trigger additional L0->L1 compactions over the tombstones.
    for (int i = 0; i < 60; ++i) {
        std::string k = "ml/extra-" + std::to_string(1000 + i);
        keys.push_back(k);
        const auto cmd = encode_set(k, val_v2);
        ++lsn;
        mem.apply(lsn, cmd);
        tiered.apply(lsn, cmd);
    }
    tiered.wait_for_background();

    // Verify zero resurrection and 100% byte-for-byte parity with Memory KvFsm!
    assert_equal_state(mem, tiered, keys);
    for (int i = 0; i < 150; ++i) {
        require(!tiered.get(keys[i * 5]).has_value(), "deleted key in L2/L3 resurrected!");
        require(tiered.get(keys[i * 5 + 1]) == val_v2, "overwritten key in L2/L3 reverted!");
    }

    const auto st_final = tiered.tiered_stats();
    std::filesystem::remove_all(dir);
    std::cout << "[PASS] test_multilevel_leveled_compaction_and_tombstone_safety "
              << "(L0=" << st_final.level_counts[0]
              << ", L1=" << st_final.level_counts[1]
              << ", L2=" << st_final.level_counts[2]
              << ", L3=" << st_final.level_counts[3]
              << ", compactions=" << st_final.compactions_total << ")\n";
}

// Verify backpressure_state() transitions to Hard when L0 exceeds l0_stop_trigger.
void test_backpressure_triggers() {
    const auto dir = make_temp_dir("bp");
    KvFsmOptions opts;
    opts.mode = FsmMode::Tiered;
    opts.memtable_flush_bytes = 2048;
    opts.l0_compaction_trigger = 100; // Disable auto compaction so L0 accumulates
    opts.l0_slowdown_trigger = 2;
    opts.l0_stop_trigger = 4;
    opts.async_flush = false;
    opts.async_compaction = false;
    opts.sst_dir = dir;
    KvFsm tiered(opts);

    require(tiered.backpressure_state() == BackpressureState::None, "initial backpressure must be None");
    std::uint64_t lsn = 0;
    for (int f = 0; f < 4; ++f) {
        for (int i = 0; i < 6; ++i) {
            tiered.apply(++lsn, encode_set("bp/" + std::to_string(f * 100 + i), std::string(400, 'P')));
        }
        tiered.flush_memtable();
    }
    require(tiered.backpressure_state() == BackpressureState::Hard, "expected Hard backpressure at L0 >= 4");
    tiered.compact_ssts();
    require(tiered.backpressure_state() == BackpressureState::None, "expected None backpressure after compaction");

    std::filesystem::remove_all(dir);
    std::cout << "[PASS] test_backpressure_triggers\n";
}

} // namespace

int main() {
    test_differential_memory_vs_tiered();
    test_ram_bounding_cache_and_gc();
    test_background_freeze_snapshot_and_cross_mode_restore();
    test_config_validation();
    test_binary_keys_empty_values_and_0xff_prefix();
    test_lru_cache_eviction_and_bloom_skip();
    test_owner_thread_enforcement();
    test_multilevel_leveled_compaction_and_tombstone_safety();
    test_backpressure_triggers();
    return 0;
}
