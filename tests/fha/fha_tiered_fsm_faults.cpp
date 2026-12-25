#include "fha/fha_fsm.hpp"
#include "fha/fha_storage.hpp"

#include <atomic>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <string>
#include <unistd.h>
#include <vector>

using namespace chunkstore::fha;

namespace {

void require(bool cond, const char* msg) {
    if (!cond) {
        std::cerr << "FAIL: " << msg << "\n";
        std::abort();
    }
}

std::filesystem::path make_temp_dir(const std::string& suffix) {
    auto p = std::filesystem::temp_directory_path() /
             ("fha-tiered-fault-" + suffix + "-" + std::to_string(::getpid()));
    std::error_code ec;
    std::filesystem::remove_all(p, ec);
    std::filesystem::create_directories(p);
    return p;
}

class FaultyChunkStore final : public SstChunkStore {
public:
    explicit FaultyChunkStore(std::filesystem::path dir) : inner_(std::move(dir)) {}

    std::string write_chunk(std::uint64_t file_id, std::string_view data) override {
        if (fail_writes.load()) throw Unavailable("injected SST write failure");
        return inner_.write_chunk(file_id, data);
    }
    std::string read_range(std::string_view chunk_id, std::uint64_t offset, std::size_t length) const override {
        if (fail_reads.load()) throw Unavailable("injected SST read failure");
        return inner_.read_range(chunk_id, offset, length);
    }
    std::uint64_t chunk_size(std::string_view chunk_id) const override {
        return inner_.chunk_size(chunk_id);
    }
    void delete_chunk(std::string_view chunk_id) noexcept override {
        inner_.delete_chunk(chunk_id);
    }

    std::atomic<bool> fail_writes{false};
    std::atomic<bool> fail_reads{false};

private:
    DirectorySstChunkStore inner_;
};

// 1. Write fault during flush_memtable() must preserve MemTable atomically with zero data loss.
void test_write_chunk_failure_preserves_memtable() {
    const auto dir = make_temp_dir("write-fail");
    auto store = std::make_shared<FaultyChunkStore>(dir);

    KvFsmOptions opts;
    opts.mode = FsmMode::Tiered;
    opts.memtable_flush_bytes = 1024 * 1024; // Manual flush control
    opts.block_cache_bytes = 0;
    opts.custom_sst_store = store;
    KvFsm fsm(opts);

    for (std::uint64_t i = 1; i <= 50; ++i) {
        fsm.apply(i, encode_set("k/" + std::to_string(i), "val-" + std::to_string(i)));
    }

    // Inject write fault and attempt flush
    store->fail_writes.store(true);
    bool threw = false;
    try {
        fsm.flush_memtable();
    } catch (const Unavailable&) {
        threw = true;
    }
    require(threw, "flush_memtable should throw on injected write failure");
    require(fsm.tiered_stats().sst_count == 0, "no SST should be registered after failed flush");
    require(fsm.size() == 50, "logical size must remain intact after failed flush");
    for (int i = 1; i <= 50; ++i) {
        auto v = fsm.get("k/" + std::to_string(i));
        require(v && *v == "val-" + std::to_string(i), "MemTable data lost after failed flush");
    }

    // Clear fault and verify retry flush succeeds cleanly
    store->fail_writes.store(false);
    fsm.flush_memtable();
    require(fsm.tiered_stats().sst_count == 1, "retry flush should create 1 SST");
    require(fsm.capacity().estimated_bytes == 0, "MemTable RAM should drop to 0 after successful flush");
    for (int i = 1; i <= 50; ++i) {
        auto v = fsm.get("k/" + std::to_string(i));
        require(v && *v == "val-" + std::to_string(i), "data mismatch after retry flush");
    }

    std::filesystem::remove_all(dir);
    std::cout << "[PASS] test_write_chunk_failure_preserves_memtable\n";
}

// 2. Bit-flip corruption inside an SST Data Block must be caught by CRC32.
void test_corrupted_sst_block_crc_detected() {
    const auto dir = make_temp_dir("crc-corrupt");
    KvFsmOptions opts;
    opts.mode = FsmMode::Tiered;
    opts.memtable_flush_bytes = 4 * 1024;
    opts.block_cache_bytes = 0; // Disable cache to force disk reads
    opts.sst_dir = dir;
    KvFsm fsm(opts);

    for (std::uint64_t i = 1; i <= 40; ++i) {
        fsm.apply(i, encode_set("rec/" + std::to_string(100 + i), std::string(200, 'Z')));
    }
    fsm.flush_memtable();
    require(fsm.tiered_stats().sst_count >= 1, "expected at least 1 SST file");

    // Flip a byte in the first .fsst file's data block
    std::filesystem::path target;
    for (const auto& entry : std::filesystem::directory_iterator(dir)) {
        if (entry.path().extension() == ".fsst") {
            target = entry.path();
            break;
        }
    }
    require(!target.empty(), "could not find .fsst file to corrupt");
    {
        std::fstream f(target, std::ios::in | std::ios::out | std::ios::binary);
        f.seekg(16);
        char c = 0;
        f.read(&c, 1);
        c ^= 0x55;
        f.seekp(16);
        f.write(&c, 1);
        f.flush();
    }

    bool caught_get = false;
    try {
        for (int i = 1; i <= 40; ++i) (void)fsm.get("rec/" + std::to_string(100 + i));
    } catch (const Corrupt&) {
        caught_get = true;
    }
    require(caught_get, "corrupted SST data block must throw Corrupt on get()");

    bool caught_scan = false;
    try {
        (void)fsm.scan("rec/", std::nullopt, 100);
    } catch (const Corrupt&) {
        caught_scan = true;
    }
    require(caught_scan, "corrupted SST data block must throw Corrupt on scan()");

    std::filesystem::remove_all(dir);
    std::cout << "[PASS] test_corrupted_sst_block_crc_detected\n";
}

// 3. Missing or truncated SST chunk file must throw Unavailable / Corrupt.
void test_missing_and_truncated_sst_chunk_detected() {
    const auto dir = make_temp_dir("missing-sst");
    KvFsmOptions opts;
    opts.mode = FsmMode::Tiered;
    opts.memtable_flush_bytes = 64 * 1024;
    opts.block_cache_bytes = 0;
    opts.sst_dir = dir;
    KvFsm fsm(opts);

    for (std::uint64_t i = 1; i <= 20; ++i) {
        fsm.apply(i, encode_set("k/" + std::to_string(100 + i), std::string(128, 'A')));
    }
    fsm.flush_memtable();

    std::filesystem::path target;
    for (const auto& entry : std::filesystem::directory_iterator(dir)) {
        if (entry.path().extension() == ".fsst") {
            target = entry.path();
            break;
        }
    }
    require(!target.empty(), "expected .fsst file");

    // Truncate file to 10 bytes -> unexpected EOF -> Corrupt
    std::filesystem::resize_file(target, 10);
    bool caught_trunc = false;
    try {
        (void)fsm.get("k/101");
    } catch (const Corrupt&) {
        caught_trunc = true;
    }
    require(caught_trunc, "truncated SST chunk must throw Corrupt");

    // Remove file completely -> open fails -> Unavailable
    std::filesystem::remove(target);
    bool caught_missing = false;
    try {
        (void)fsm.get("k/101");
    } catch (const Unavailable&) {
        caught_missing = true;
    }
    require(caught_missing, "missing SST chunk must throw Unavailable");

    std::filesystem::remove_all(dir);
    std::cout << "[PASS] test_missing_and_truncated_sst_chunk_detected\n";
}

// 4. Corrupt streaming restore_from() must roll back atomically and clean up staged SSTs.
void test_restore_from_corrupt_rollback_and_no_sst_leak() {
    const auto dir = make_temp_dir("restore-rollback");
    KvFsmOptions opts;
    opts.mode = FsmMode::Tiered;
    opts.memtable_flush_bytes = 4 * 1024;
    opts.block_cache_bytes = 16 * 1024;
    opts.sst_dir = dir;
    KvFsm fsm(opts);

    // Populate live state
    for (std::uint64_t i = 1; i <= 30; ++i) {
        fsm.apply(i, encode_set("live/" + std::to_string(100 + i), "live-val-" + std::to_string(i)));
    }
    const std::string live_snap = fsm.snapshot();

    // Build a larger valid snapshot from another FSM (so streaming restore will spill staged L1 SSTs!)
    KvFsm donor;
    for (std::uint64_t i = 1; i <= 120; ++i) {
        donor.apply(i, encode_set("donor/" + std::to_string(1000 + i), std::string(120, 'D')));
    }
    std::string bad_crc_snap = donor.snapshot();
    bad_crc_snap.back() ^= 0xFF; // Corrupt trailer CRC32 after all rows have been streamed to staged L1 SSTs!

    auto count_files = [&] {
        std::size_t n = 0;
        for (const auto& entry : std::filesystem::directory_iterator(dir)) {
            if (entry.is_regular_file()) ++n;
        }
        return n;
    };
    const std::size_t files_before = count_files();

    bool caught = false;
    try {
        fsm.restore(donor.last_applied(), bad_crc_snap);
    } catch (const Corrupt&) {
        caught = true;
    }
    require(caught, "corrupt CRC snapshot must throw Corrupt");
    require(fsm.snapshot() == live_snap, "failed restore must leave live FSM state completely unchanged");
    require(count_files() == files_before, "failed streaming restore must clean up all staged SST files");

    // Also test truncated snapshot
    std::string trunc_snap = donor.snapshot().substr(0, 500);
    caught = false;
    try {
        fsm.restore(donor.last_applied(), trunc_snap);
    } catch (const Corrupt&) {
        caught = true;
    }
    require(caught, "truncated snapshot must throw Corrupt");
    require(fsm.snapshot() == live_snap, "truncated restore must leave live state unchanged");
    require(count_files() == files_before, "truncated restore must not leak staged SST files");

    std::filesystem::remove_all(dir);
    std::cout << "[PASS] test_restore_from_corrupt_rollback_and_no_sst_leak\n";
}

// 5. Concurrent freeze_snapshot / restore_from conflict guards.
void test_freeze_and_restore_conflict_guards() {
    const auto dir = make_temp_dir("freeze-conflict");
    KvFsmOptions opts;
    opts.mode = FsmMode::Tiered;
    opts.memtable_flush_bytes = 4 * 1024;
    opts.sst_dir = dir;
    KvFsm fsm(opts);
    fsm.apply(1, encode_set("a", "1"));

    auto src = fsm.freeze_snapshot();
    bool threw_double_freeze = false;
    try {
        (void)fsm.freeze_snapshot();
    } catch (const Conflict&) {
        threw_double_freeze = true;
    }
    require(threw_double_freeze, "second freeze_snapshot while pending must throw Conflict");

    bool threw_restore = false;
    try {
        fsm.restore(0, {});
    } catch (const Conflict&) {
        threw_restore = true;
    }
    require(threw_restore, "restore_from while frozen_reading_ is active must throw Conflict");

    fsm.finish_snapshot();
    while (!fsm.merge_snapshot(64)) {}
    fsm.restore(0, {});
    require(fsm.size() == 0 && fsm.last_applied() == 0, "reset restore(0) failed after snapshot finish");

    std::filesystem::remove_all(dir);
    std::cout << "[PASS] test_freeze_and_restore_conflict_guards\n";
}

} // namespace

int main() {
    test_write_chunk_failure_preserves_memtable();
    test_corrupted_sst_block_crc_detected();
    test_missing_and_truncated_sst_chunk_detected();
    test_restore_from_corrupt_rollback_and_no_sst_leak();
    test_freeze_and_restore_conflict_guards();
    return 0;
}
