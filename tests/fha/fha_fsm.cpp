#include "fha/fha_fsm.hpp"
#include "support/unit.hpp"
#include "common/routing/space_shard.hpp"

#include <algorithm>
#include <numeric>
#include <atomic>
#include <cstdlib>
#include <new>
#include <thread>

namespace allocation_failure {
thread_local std::ptrdiff_t remaining = -1;
}
// Sweep allocation failures inside apply(), including after preparing some
// replacement nodes. The budget is disabled around assertions and fixtures.
[[gnu::noinline]] void* operator new(std::size_t size) {
    if (allocation_failure::remaining == 0) throw std::bad_alloc();
    if (allocation_failure::remaining > 0) --allocation_failure::remaining;
    if (auto* memory = std::malloc(size ? size : 1)) return memory;
    throw std::bad_alloc();
}
[[gnu::noinline]] void operator delete(void* memory) noexcept { std::free(memory); }
[[gnu::noinline]] void operator delete(void* memory, std::size_t) noexcept { std::free(memory); }
[[gnu::noinline]] void* operator new[](std::size_t size) { return ::operator new(size); }
[[gnu::noinline]] void operator delete[](void* memory) noexcept { std::free(memory); }
[[gnu::noinline]] void operator delete[](void* memory, std::size_t) noexcept { std::free(memory); }

using namespace chunkstore::fha;
using unit::check;

namespace {
std::uint32_t crc32(std::string_view bytes) {
    std::uint32_t value = ~0U;
    for (const unsigned char byte : bytes) {
        value ^= byte;
        for (int bit = 0; bit != 8; ++bit) value = (value >> 1) ^ (0xedb88320U & (0U - (value & 1U)));
    }
    return ~value;
}
void replace32(std::string& bytes, std::size_t offset, std::uint32_t value) {
    for (unsigned i = 0; i != 4; ++i) bytes.at(offset + i) = static_cast<char>(value >> (24 - i * 8));
}
void checksum(std::string& bytes) {
    replace32(bytes, bytes.size() - 4, crc32(std::string_view(bytes).substr(0, bytes.size() - 4)));
}

void set_binary_and_overwrite() {
    KvFsm fsm;
    check(fsm.last_applied() == 0 && fsm.size() == 0 && !fsm.get("missing"), "initial FSM is not empty");
    const std::string key("a\0\xff", 3), value("\0\xff\0z", 4);
    const auto first = encode_set(key, value);
    fsm.validate(first);
    fsm.apply(1, first);
    check(fsm.get(key) == value && fsm.last_applied() == 1, "binary Set payload changed");
    fsm.apply(2, encode_set(key, "new"));
    fsm.apply(3, encode_set("", ""));
    check(fsm.get(key) == "new" && fsm.get("") == "" && fsm.size() == 2, "overwrite or empty Set failed");
    check(!fsm.get(std::string_view(key).substr(0, 1)), "binary key was truncated");
}

void contiguous_apply_and_last_retry() {
    KvFsm fsm;
    const auto first = encode_set("k", "first"), second = encode_set("k", "second");
    unit::expect<Conflict>([&] { fsm.apply(0, first); });
    unit::expect<Conflict>([&] { fsm.apply(2, first); });
    fsm.apply(1, first);
    fsm.apply(1, first);
    unit::expect<Conflict>([&] { fsm.apply(1, second); });
    unit::expect<Conflict>([&] { fsm.apply(3, second); });
    fsm.apply(2, second);
    unit::expect<Conflict>([&] { fsm.apply(1, first); });
    check(fsm.get("k") == "second" && fsm.last_applied() == 2, "rejected replay changed state");
}

void invalid_commands_leave_state_unchanged() {
    KvFsm fsm;
    const auto valid = encode_set("key", "value");
    fsm.apply(1, valid);
    for (std::size_t size = 0; size < valid.size(); ++size) {
        unit::expect<Corrupt>([&] { fsm.apply(2, std::string_view(valid).substr(0, size)); });
    }
    auto bad = valid;
    bad[13] ^= 1;
    unit::expect<Corrupt>([&] { fsm.apply(2, bad); });
    bad = valid;
    bad[4] = 2;
    checksum(bad);
    unit::expect<Corrupt>([&] { fsm.validate(bad); });
    bad = valid;
    replace32(bad, 5, UINT32_MAX);
    checksum(bad);
    unit::expect<Corrupt>([&] { fsm.apply(2, bad); });
    bad = valid;
    bad.insert(bad.size() - 4, 1, 'x');
    checksum(bad);
    unit::expect<Corrupt>([&] { fsm.apply(2, bad); });
    check(fsm.get("key") == "value" && fsm.last_applied() == 1 && fsm.size() == 1, "corrupt command mutated state");
    const std::string large(max_chunk_bytes, 'x');
    unit::expect<std::invalid_argument>([&] { (void)encode_set("", large); });
    unit::expect<std::invalid_argument>([&] { (void)encode_set(large, ""); });
}

void snapshot_roundtrip_and_replay() {
    KvFsm source;
    source.apply(1, encode_set("z", "last in map"));
    source.apply(2, encode_set(std::string("\0\xff", 2), std::string("x\0y", 3)));
    const auto last = encode_set("a", "first in map");
    source.apply(3, last);
    const auto image = source.snapshot();
    check(image == source.snapshot(), "snapshot serialization is nondeterministic");
    KvFsm restored;
    restored.restore(3, image);
    check(restored.snapshot() == image && restored.size() == 3 && restored.last_applied() == 3, "snapshot round trip changed state");
    restored.apply(3, last);
    restored.apply(4, encode_set("a", "updated"));
    check(restored.get("a") == "updated" && source.get("a") == "first in map", "restore shares mutable storage");
    restored.restore(0, {});
    check(restored.size() == 0 && restored.last_applied() == 0, "initial restore did not clear state");
    KvFsm empty;
    restored.restore(0, empty.snapshot());
    restored.apply(1, encode_set("new", "state"));
    check(restored.get("new") == "state", "apply after empty snapshot failed");
}

void invalid_snapshots_restore_atomically() {
    KvFsm source;
    source.apply(1, encode_set("a", "source"));
    const auto image = source.snapshot();
    KvFsm target;
    target.apply(1, encode_set("keep", "unchanged"));
    const auto before = target.snapshot();
    const auto rejected = [&](std::uint64_t lsn, std::string_view bytes) {
        unit::expect<Corrupt>([&] { target.restore(lsn, bytes); });
        check(target.snapshot() == before, "failed restore partially changed state");
    };
    for (std::size_t size = 0; size < image.size(); ++size) rejected(1, std::string_view(image).substr(0, size));
    rejected(2, image);
    auto bad = image;
    bad[bad.size() - 5] ^= 1;
    rejected(1, bad);
    // A valid checksum cannot hide malformed sizes or mismatched Set contents.
    bad = image;
    replace32(bad, 20, UINT32_MAX);
    checksum(bad);
    rejected(1, bad);
    bad = image;
    bad[bad.size() - 5] ^= 1;
    checksum(bad);
    rejected(1, bad);
    bad = image;
    bad.insert(bad.size() - 4, 1, 'x');
    checksum(bad);
    rejected(1, bad);
    // Force an impossible map count after recomputing the checksum.
    bad = image;
    replace32(bad, 16, 2);
    checksum(bad);
    rejected(1, bad);
}

void snapshot_order_and_size_checks() {
    KvFsm source;
    source.apply(1, encode_set("a", "1"));
    source.apply(2, encode_set("b", "2"));
    auto image = source.snapshot();
    const auto command_length = encode_set("b", "2").size();
    const auto entries_start = 24 + command_length;
    // Each entry is eight length bytes, one key byte, one value byte.
    image.at(entries_start + 8) = 'b';
    checksum(image);
    KvFsm target;
    unit::expect<Corrupt>([&] { target.restore(2, image); });
    check(target.size() == 0 && target.last_applied() == 0, "duplicate snapshot keys were partially applied");
    const std::string large(max_chunk_bytes / 2, 'v');
    source.apply(3, encode_set("large", large));
    const auto big = source.snapshot();
    check(big.size() > max_chunk_bytes, "test must exceed a single Chunk");
    target.restore(3, big);
    check(target.get("large") == large && target.last_applied() == 3, "large snapshot did not restore");
    check(source.get("large") == large && source.last_applied() == 3, "oversize snapshot changed live state");
}

void atomic_batch_mixes_insert_overwrite_and_legacy_set() {
    KvFsm fsm;
    fsm.apply(1, encode_set("existing", "old"));
    const std::string binary_key("a\0\xff", 3), binary_value("\xff\0z", 3);
    const auto command = encode_set_batch({{"new", "value"}, {"existing", "updated"}, {binary_key, binary_value}, {"", ""}});
    fsm.validate(command);
    fsm.apply(2, command);
    check(fsm.size() == 4 && fsm.last_applied() == 2 && fsm.get("existing") == "updated" &&
          fsm.get("new") == "value" && fsm.get(binary_key) == binary_value && fsm.get("") == "",
          "batch did not apply all inserted and overwritten keys at one LSN");
    const auto snapshot = fsm.snapshot();
    fsm.apply(2, command);
    check(fsm.snapshot() == snapshot, "identical batch retry changed state");
    unit::expect<Conflict>([&] { fsm.apply(2, encode_set_batch({{"new", "different"}})); });
    fsm.apply(3, encode_set("new", "legacy after batch"));
    check(fsm.get("new") == "legacy after batch" && fsm.get("existing") == "updated",
          "legacy Set did not interoperate with batch state");
}

void malformed_batches_never_partially_apply() {
    KvFsm fsm;
    fsm.apply(1, encode_set("preserve", "old"));
    const auto before = fsm.snapshot();
    const auto valid = encode_set_batch({{"a", "1"}, {"b", "2"}});
    const auto rejected = [&](std::string_view bytes) {
        unit::expect<Corrupt>([&] { fsm.apply(2, bytes); });
        check(fsm.snapshot() == before, "invalid batch partially mutated the state machine");
    };
    for (std::size_t size = 0; size < valid.size(); ++size) rejected(std::string_view(valid).substr(0, size));
    auto bad = valid;
    bad.at(27) = 'a'; // Second key duplicates the first, with a valid checksum.
    checksum(bad); rejected(bad);
    bad = valid;
    replace32(bad, 5, 0); checksum(bad); rejected(bad);
    bad = valid;
    replace32(bad, 5, static_cast<std::uint32_t>(max_set_batch_entries + 1)); checksum(bad); rejected(bad);
    bad = valid;
    replace32(bad, 9, UINT32_MAX); checksum(bad); rejected(bad);
    bad = valid;
    bad.at(18) ^= 1; rejected(bad);
    bad = valid;
    bad.insert(bad.size() - 4, 1, 'x'); checksum(bad); rejected(bad);
    unit::expect<std::invalid_argument>([] { (void)encode_set_batch({}); });
    unit::expect<std::invalid_argument>([] { (void)encode_set_batch({{"a", "1"}, {"a", "2"}}); });
    unit::expect<std::invalid_argument>([] { (void)encode_set_batch({{"", "1"}, {"", "2"}}); });
    check(fsm.snapshot() == before, "encoder rejection changed live state");
}

void batch_checkpoint_roundtrip_and_last_command_validation() {
    KvFsm source;
    const auto command = encode_set_batch({{"a", "1"}, {"b", "2"}, {"c", "3"}});
    source.apply(1, command);
    const auto snapshot = source.snapshot();
    KvFsm restored;
    restored.restore(1, snapshot);
    restored.apply(1, command);
    check(restored.snapshot() == snapshot && restored.last_applied() == 1 && restored.size() == 3,
          "batch snapshot lost keys or exact retry identity");
    for (const auto& key : {"a", "b", "c"}) {
        auto forged = snapshot;
        std::vector<SetEntry> wrong{{"a", "1"}, {"b", "2"}, {"c", "3"}};
        for (auto& entry : wrong) if (entry.key == key) entry.value = "mismatched";
        const auto replacement = encode_set_batch(wrong);
        forged.replace(24, command.size(), replacement);
        replace32(forged, 20, static_cast<std::uint32_t>(replacement.size()));
        checksum(forged);
        unit::expect<Corrupt>([&] { restored.restore(1, forged); });
        check(restored.snapshot() == snapshot, "snapshot accepted one mismatched last-batch entry");
    }
    restored.apply(2, encode_set("a", "single"));
    source.restore(2, restored.snapshot());
    check(source.get("a") == "single" && source.get("b") == "2" && source.size() == 3,
          "single-command snapshot after batch failed to restore");
}

void allocation_failure_cannot_partially_commit_batch() {
    const std::string existing_key(40, 'e'), second_key(40, 's');
    const auto batch = encode_set_batch({{existing_key, std::string(80, 'n')}, {std::string(40, 'a'), "inserted-a"},
                                       {second_key, std::string(80, 'r')}, {std::string(40, 'z'), "inserted-z"}});
    unsigned failures = 0;
    bool completed = false;
    for (std::ptrdiff_t allocation = 0; allocation != 128; ++allocation) {
        KvFsm fsm;
        fsm.apply(1, encode_set(existing_key, "old-e"));
        fsm.apply(2, encode_set(second_key, "old-s"));
        const auto before = fsm.snapshot();
        allocation_failure::remaining = allocation;
        try {
            fsm.apply(3, batch);
            allocation_failure::remaining = -1;
            completed = true;
        } catch (const std::bad_alloc&) {
            allocation_failure::remaining = -1;
            ++failures;
        } catch (...) {
            allocation_failure::remaining = -1;
            throw;
        }
        if (!completed) {
            check(fsm.snapshot() == before && fsm.last_applied() == 2,
                  "allocation failure exposed some batch updates or advanced LSN");
        } else {
            check(fsm.last_applied() == 3 && fsm.size() == 4 && fsm.get(existing_key) == std::string(80, 'n') &&
                  fsm.get(second_key) == std::string(80, 'r') && fsm.get(std::string(40, 'a')) == "inserted-a" &&
                  fsm.get(std::string(40, 'z')) == "inserted-z", "successful allocation sweep did not commit every batch entry");
            break;
        }
    }
    check(completed && failures > 5, "allocation sweep did not cover replacement-node preparation failures");
}

void maximum_batch_entry_count_and_payload_bounds() {
    std::vector<SetEntry> entries;
    for (std::size_t i = 0; i != max_set_batch_entries; ++i) entries.push_back({std::to_string(i), "value"});
    const auto command = encode_set_batch(entries);
    KvFsm fsm;
    fsm.apply(1, command);
    KvFsm restored;
    restored.restore(1, fsm.snapshot());
    check(restored.size() == max_set_batch_entries && restored.last_applied() == 1 && restored.get("4095") == "value",
          "maximum-sized batch or snapshot rejected its valid key count");
    entries.push_back({"extra", "value"});
    unit::expect<std::invalid_argument>([&] { (void)encode_set_batch(entries); });
    const std::string large(max_chunk_bytes / 2, 'v');
    unit::expect<std::invalid_argument>([&] { (void)encode_set_batch({{"a", large}, {"b", large}}); });
}

void prefix_scan_orders_binary_keys_and_paginates_exclusively() {
    KvFsm fsm;
    const std::string binary_prefix("a\0", 2), binary_first("a\0\0", 3), binary_second("a\0\xff", 3);
    fsm.apply(1, encode_set_batch({{"", "empty"}, {"a", "a"}, {binary_first, "zero"}, {binary_second, "ff"},
                                 {"a1", "one"}, {"a2", "two"}, {"b", "b"}}));
    const auto all = fsm.scan("", std::nullopt, 100);
    check(all.size() == 7 && all.front().key.empty() && all.back().key == "b", "full scan did not use byte-key order");
    const auto after_empty = fsm.scan("", std::string_view{}, 100);
    check(after_empty.size() == 6 && after_empty.front().key == "a", "present empty cursor restarted instead of skipping empty key");
    const auto first = fsm.scan(binary_prefix, std::nullopt, 1);
    check(first == std::vector<SetEntry>{{binary_first, "zero"}}, "binary prefix first page is wrong");
    const auto second = fsm.scan(binary_prefix, std::string_view(first.back().key), 1);
    check(second == std::vector<SetEntry>{{binary_second, "ff"}}, "binary prefix cursor was inclusive or truncated");
    check(fsm.scan(binary_prefix, std::string_view(second.back().key), 1).empty(), "scan escaped its binary prefix");
    check(fsm.scan("a", std::string_view("0"), 100).size() == 5, "cursor before prefix skipped matching keys");
    check(fsm.scan("a", std::string_view("z"), 100).empty(), "cursor beyond prefix returned matching rows");
    check(fsm.scan("missing", std::nullopt, 10).empty() && fsm.scan("", std::nullopt, 0).empty(),
          "empty prefix result or zero limit returned rows");
    unit::expect<std::invalid_argument>([&] { (void)fsm.scan("", std::nullopt, max_set_batch_entries + 1); });
    check(fsm.last_applied() == 1, "read-only scan changed applied LSN");
}


void ordered_put_delete_batches_and_snapshot() {
    KvFsm fsm;
    fsm.apply(1, encode_set_batch({{"old", "v"}, {"keep", "original"}}));
    const std::string binary("k\0z", 3);
    const auto command = encode_write_batch({
        {KvOperation::Delete, "old", ""}, {KvOperation::Put, "keep", "new"},
        {KvOperation::Put, binary, "first"}, {KvOperation::Delete, binary, ""},
        {KvOperation::Put, binary, "last"}, {KvOperation::Put, "temporary", "gone"},
        {KvOperation::Delete, "temporary", ""}, {KvOperation::Delete, "absent", ""}});
    check(command[4] == 3, "mixed batch did not use ordered format");
    fsm.apply(2, command);
    check(fsm.size() == 2 && !fsm.get("old") && !fsm.get("temporary") &&
          fsm.get(binary) == "last" && fsm.get("keep") == "new", "ordered Put/Delete state incorrect");
    const auto image = fsm.snapshot();
    fsm.apply(2, command);
    check(image == fsm.snapshot(), "mixed batch retry applied twice");
    KvFsm restored; restored.restore(2, image);
    check(restored.snapshot() == image, "mixed batch snapshot lost deletes or retry identity");
    const auto erase = encode_write_batch({{KvOperation::Delete, "keep", ""}, {KvOperation::Delete, binary, ""}});
    restored.apply(3, erase);
    check(restored.size() == 0, "delete all keys failed");
    fsm.restore(3, restored.snapshot()); fsm.apply(3, erase);
    check(fsm.size() == 0 && fsm.last_applied() == 3, "empty map with nonzero LSN failed restore");
    check(encode_write_batch({{KvOperation::Put, "a", "1"}, {KvOperation::Put, "b", "2"}}) ==
          encode_set_batch({{"a", "1"}, {"b", "2"}}), "Put-only encoding changed legacy wire bytes");
}

void malformed_ordered_commands_and_deleted_snapshot_keys() {
    KvFsm fsm; fsm.apply(1, encode_set("keep", "original"));
    const auto before = fsm.snapshot();
    const auto command = encode_write_batch({{KvOperation::Delete, "keep", ""}, {KvOperation::Put, "new", "v"}});
    auto rejected = [&](const std::string& bad) {
        unit::expect<Corrupt>([&] { fsm.apply(2, bad); });
        check(fsm.snapshot() == before, "invalid mixed command mutated FSM");
    };
    for (std::size_t size = 0; size < command.size(); ++size) rejected(command.substr(0, size));
    auto bad = command; bad[9] = 9; checksum(bad); rejected(bad);
    bad = command; replace32(bad, 5, 0); checksum(bad); rejected(bad);
    bad = command; replace32(bad, 10, UINT32_MAX); checksum(bad); rejected(bad);
    bad = encode_write_batch({{KvOperation::Put, "key", "v"}, {KvOperation::Put, "key", "last"}});
    bad[9] = 2; checksum(bad); rejected(bad); // Delete with a nonempty value.
    unit::expect<std::invalid_argument>([] { (void)encode_write_batch({}); });
    unit::expect<std::invalid_argument>([] { (void)encode_write_batch({{KvOperation::Delete, "x", "v"}}); });
    unit::expect<std::invalid_argument>([] { (void)encode_write_batch({{static_cast<KvOperation>(42), "x", ""}}); });
    // Replace the last command in a valid snapshot with Delete(keep), leaving
    // the key present in the map: checksum alone must not authorize resurrection.
    auto image = before;
    const auto deletion = encode_write_batch({{KvOperation::Delete, "keep", ""}});
    image.replace(24, encode_set("keep", "original").size(), deletion);
    replace32(image, 20, static_cast<std::uint32_t>(deletion.size())); checksum(image);
    unit::expect<Corrupt>([&] { fsm.restore(1, image); });
    check(fsm.snapshot() == before, "failed deleted-key validation replaced live state");
}

void allocation_failure_never_exposes_deletes_before_puts() {
    const std::string victim(60, 'v'), inserted(60, 'i');
    const auto command = encode_write_batch({{KvOperation::Delete, victim, ""},
        {KvOperation::Put, inserted, std::string(90, 'n')}, {KvOperation::Put, "keep", std::string(90, 'k')}});
    unsigned failures = 0;
    bool completed = false;
    for (std::ptrdiff_t budget = 0; budget < 128; ++budget) {
        KvFsm fsm; fsm.apply(1, encode_set_batch({{victim, "old"}, {"keep", "old"}}));
        const auto before = fsm.snapshot();
        allocation_failure::remaining = budget;
        try { fsm.apply(2, command); allocation_failure::remaining = -1; completed = true; }
        catch (const std::bad_alloc&) { allocation_failure::remaining = -1; ++failures; }
        catch (...) { allocation_failure::remaining = -1; throw; }
        if (completed) {
            check(!fsm.get(victim) && fsm.get(inserted) == std::string(90, 'n') &&
                  fsm.get("keep") == std::string(90, 'k') && fsm.last_applied() == 2, "mixed batch partially committed");
            break;
        }
        check(fsm.snapshot() == before && fsm.last_applied() == 1, "allocation failure exposed Delete before Put");
    }
    check(completed && failures > 5, "mixed allocation failure sweep was incomplete");
}

std::array<std::string, KvFsm::bucket_count> bucket_keys() {
    std::array<std::string, KvFsm::bucket_count> result;
    std::size_t filled = 0;
    for (unsigned i = 0; filled < result.size(); ++i) {
        auto key = std::string(40, 'k') + std::to_string(i);
        auto& entry = result[KvFsm::bucket_index(key)];
        if (entry.empty()) { entry = std::move(key); ++filled; }
    }
    return result;
}
void append_integer(std::string& output, std::uint64_t value, unsigned bytes) {
    for (int shift = (bytes - 1) * 8; shift >= 0; shift -= 8) output.push_back(static_cast<char>(value >> shift));
}
std::string legacy_image(std::uint64_t lsn, const std::string& command, const std::vector<SetEntry>& ordered) {
    // Encode the pre-bucket FKV1 format independently from KvFsm::snapshot().
    std::string bytes = "FKV1";
    append_integer(bytes, lsn, 8); append_integer(bytes, ordered.size(), 8);
    append_integer(bytes, command.size(), 4); bytes += command;
    for (const auto& entry : ordered) {
        append_integer(bytes, entry.key.size(), 4); append_integer(bytes, entry.value.size(), 4);
        bytes += entry.key; bytes += entry.value;
    }
    append_integer(bytes, crc32(bytes), 4); return bytes;
}
void keys_are_partitioned_and_counts_survive_deletes() {
    KvFsm fsm;
    std::uint64_t lsn = 0;
    std::array<std::size_t, KvFsm::bucket_count> expected{};
    for (unsigned begin = 0; begin < 8192; begin += 256) {
        std::vector<SetEntry> entries;
        for (unsigned i = begin; i < begin + 256; ++i) {
            auto key = "common-prefix/" + std::to_string(i);
            ++expected[KvFsm::bucket_index(key)]; entries.push_back({std::move(key), "value"});
        }
        fsm.apply(++lsn, encode_set_batch(entries));
    }
    check(fsm.size() == 8192 && fsm.bucket_sizes() == expected, "FSM did not store keys in their hash buckets");
    check(*std::min_element(expected.begin(), expected.end()) >= 64 &&
          *std::max_element(expected.begin(), expected.end()) <= 192, "common-prefix keys are heavily skewed across buckets");
    std::vector<KvMutation> changes;
    for (unsigned i = 0; i < 256; ++i) {
        const auto key = "common-prefix/" + std::to_string(i);
        changes.push_back({KvOperation::Delete, key, ""});
        changes.push_back({KvOperation::Delete, key, ""}); // Last-op collapse must count once.
        --expected[KvFsm::bucket_index(key)];
    }
    changes.push_back({KvOperation::Put, "common-prefix/256", "updated"});
    changes.push_back({KvOperation::Delete, "never-present", ""});
    fsm.apply(++lsn, encode_write_batch(changes));
    check(fsm.size() == 7936 && fsm.bucket_sizes() == expected && fsm.get("common-prefix/256") == "updated",
          "delete, overwrite or duplicate operation changed bucket counts incorrectly");
    KvFsm restored; restored.restore(lsn, fsm.snapshot());
    check(restored.bucket_sizes() == expected && restored.size() == fsm.size(), "restore changed bucket placement/counts");
    restored.restore(0, {});
    check(restored.bucket_sizes() == std::array<std::size_t, KvFsm::bucket_count>{} && restored.size() == 0,
          "reset retained entries in some buckets");
}
void shard_routing_does_not_collapse_fsm_buckets() {
    KvFsm fsm; std::vector<SetEntry> entries;
    for (unsigned i = 0; entries.size() < 2048; ++i) {
        auto key = "routed/" + std::to_string(i);
        if (chunkstore::meta::hash_name(key) % 64 == 7) entries.push_back({key, "value"});
    }
    fsm.apply(1, encode_set_batch(entries));
    const auto sizes = fsm.bucket_sizes();
    check(*std::min_element(sizes.begin(), sizes.end()) >= 8 && *std::max_element(sizes.begin(), sizes.end()) <= 64,
          "one upstream shard collapsed into too few FSM buckets");
}
void collisions_and_binary_keys_remain_distinct() {
    KvFsm fsm; std::vector<SetEntry> entries{{"", "empty"}};
    const auto bucket = KvFsm::bucket_index("");
    for (unsigned i = 0; entries.size() < 32; ++i) {
        auto key = std::string("\0\xff", 2) + std::to_string(i);
        if (KvFsm::bucket_index(key) == bucket) entries.push_back({key, std::string("v\0", 2) + key});
    }
    fsm.apply(1, encode_set_batch(entries));
    auto sizes = fsm.bucket_sizes();
    check(sizes[bucket] == entries.size() && std::accumulate(sizes.begin(), sizes.end(), std::size_t{0}) == entries.size(),
          "collision fixture did not land in one bucket");
    for (const auto& entry : entries) check(fsm.get(entry.key) == entry.value, "colliding or binary key aliased another key");
    std::sort(entries.begin(), entries.end(), [](const auto& a, const auto& b) { return a.key < b.key; });
    check(fsm.scan("", std::nullopt, 64) == entries, "collision bucket lost byte ordering");
    KvFsm restored; restored.restore(1, fsm.snapshot());
    check(restored.scan("", std::nullopt, 64) == entries, "collision bucket did not survive restore");
}
void bounded_reverse_scan_matches_reference() {
    KvFsm fsm;std::map<std::string,std::string,std::less<>> reference;
    reference.emplace("","empty");
    for(unsigned i=0;i<256;++i)for(unsigned j=0;j<3;++j)reference.emplace(std::string(1,static_cast<char>(i))+std::string(j,static_cast<char>(255-i)),std::string(j+1,'v'));
    std::vector<SetEntry> all;for(const auto& [k,v]:reference)all.push_back({k,v});fsm.apply(1,encode_set_batch(all));
    const std::vector<std::string> values{"",std::string(1,'\0'),"a","b",std::string(1,'\xff'),std::string(2,'\xff')};
    for(const auto& prefix:values)for(int lower=-1;lower<6;++lower)for(int upper=-1;upper<6;++upper)for(int after=-1;after<6;++after)for(bool reverse:{false,true}) {
        std::optional<std::string_view> start,end,cursor;if(lower>=0)start=values[lower];if(upper>=0)end=values[upper];if(after>=0)cursor=values[after];
        std::vector<SetEntry> expected;for(const auto& [k,v]:reference)if(k.starts_with(prefix)&&(!start||k>=*start)&&(!end||k<*end)&&(!cursor||(reverse?k<*cursor:k>*cursor)))expected.push_back({k,v});
        if(reverse)std::reverse(expected.begin(),expected.end());
        for(const auto budget:{1U,120U,100000U}){
            std::vector<SetEntry> page;size_t used=0;for(const auto& e:expected){const auto bytes=e.key.size()+e.value.size()+16;if(page.size()==7||(!page.empty()&&(used>=budget||bytes>budget-used)))break;page.push_back(e);used+=bytes;}
            bool more=false;const auto actual=fsm.scan(prefix,cursor,7,budget,&more,start,end,reverse);
            check(actual==page&&more==(page.size()<expected.size()),"bounded forward/reverse tournament differs from ordered reference");
        }
    }
}

void cross_bucket_scans_match_ordered_reference() {
    KvFsm fsm; std::map<std::string, std::string, std::less<>> reference;
    reference.emplace("", "empty"); reference.emplace(std::string("\xff", 1), "high-byte");
    for (unsigned i = 0; i < 1024; ++i) {
        auto key = std::string(1, static_cast<char>(i % 256)) + "prefix/" + std::to_string(i);
        reference.emplace(std::move(key), std::string(i % 70, 'v'));
    }
    std::vector<SetEntry> entries; for (const auto& [k, v] : reference) entries.push_back({k, v});
    fsm.apply(1, encode_set_batch(entries));
    const auto verify = [&](const std::string& prefix, std::optional<std::string_view> after, std::size_t limit, std::size_t budget) {
        bool more = false; const auto actual = fsm.scan(prefix, after, limit, budget, &more);
        std::vector<SetEntry> expected; bool expected_more = false;
        if (limit && budget) {
            auto it = after && *after >= prefix ? reference.upper_bound(*after) : reference.lower_bound(prefix);
            std::size_t used = 0;
            while (it != reference.end() && std::string_view(it->first).starts_with(prefix) && expected.size() < limit) {
                const auto bytes = it->first.size() + it->second.size() + 16;
                if (!expected.empty() && (used >= budget || bytes > budget - used)) break;
                expected.push_back({it->first, it->second}); used += bytes; ++it;
            }
            expected_more = it != reference.end() && std::string_view(it->first).starts_with(prefix);
        }
        check(actual == expected && more == expected_more, "cross-bucket Scan changed order, cursor, byte budget or has_more");
    };
    const std::vector<std::string> prefixes{"", std::string("\0", 1), "a", std::string("\xff", 1), "no-such-prefix/"};
    const std::vector<std::string> cursors{"", std::string("\0prefix/0", 9), "aprefix/97", "z", std::string("\xff\xff", 2)};
    for (const auto& prefix : prefixes) for (const auto limit : {0U, 1U, 7U, 4096U}) for (const auto budget : {0U, 1U, 150U, 1000000U}) {
        verify(prefix, std::nullopt, limit, budget);
        for (const auto& after : cursors) verify(prefix, after, limit, budget);
    }
    std::vector<SetEntry> paginated; std::optional<std::string> after;
    for (;;) {
        bool more;
        const auto page = fsm.scan("", after ? std::optional<std::string_view>(*after) : std::nullopt, 7, 150, &more);
        paginated.insert(paginated.end(), page.begin(), page.end());
        if (!more) break;
        check(!page.empty(), "bounded scan did not make progress"); after = page.back().key;
    }
    check(paginated == entries, "pagination lost or duplicated keys across buckets");
}
void bucket_snapshots_are_legacy_compatible_and_globally_ordered() {
    auto keys = bucket_keys(); std::vector<SetEntry> entries;
    for (const auto& key : keys) entries.push_back({key, "value"});
    const auto command = encode_set_batch(entries);
    std::sort(entries.begin(), entries.end(), [](const auto& a, const auto& b) { return a.key < b.key; });
    const auto image = legacy_image(1, command, entries);
    KvFsm fsm; fsm.restore(1, image);
    check(fsm.snapshot() == image, "bucket snapshot changed legacy FKV1 bytes");
    KvFsm applied; applied.apply(1, command);
    check(applied.snapshot() == image, "snapshot depends on bucket iteration or insertion order");
    std::string streamed;
    fsm.snapshot_to([&](std::string_view part) { check(part.size() <= 64 * 1024, "snapshot part exceeds stream bound"); streamed += part; });
    check(streamed == image, "streaming snapshot differs from canonical FKV1");
    // All these keys belong to different buckets. Per-bucket order validation
    // alone must not accept a globally reordered legacy checkpoint.
    std::swap(entries[0], entries[1]);
    unit::expect<Corrupt>([&] { fsm.restore(1, legacy_image(1, command, entries)); });
    check(fsm.snapshot() == image, "failed global-order validation changed buckets");
    unsigned emitted = 0;
    unit::expect<std::runtime_error>([&] { fsm.snapshot_to([&](std::string_view) { if (++emitted == 10) throw std::runtime_error("sink failed"); }); });
    check(fsm.snapshot() == image, "failed checkpoint sink mutated FSM buckets");
}
void cross_bucket_batch_allocation_failure_is_atomic() {
    const auto keys = bucket_keys(); std::vector<SetEntry> initial; std::vector<KvMutation> mutations;
    for (std::size_t i = 0; i < keys.size(); ++i) {
        initial.push_back({keys[i], std::string(80, 'o')});
        mutations.push_back({i % 2 ? KvOperation::Put : KvOperation::Delete, keys[i], i % 2 ? std::string(90, 'n') : ""});
    }
    const auto first = encode_set_batch(initial), command = encode_write_batch(mutations);
    unsigned failures = 0; bool completed = false;
    for (std::ptrdiff_t budget = 0; budget < 512; ++budget) {
        KvFsm fsm; fsm.apply(1, first); const auto before = fsm.snapshot(); const auto sizes = fsm.bucket_sizes();
        allocation_failure::remaining = budget;
        try { fsm.apply(2, command); allocation_failure::remaining = -1; completed = true; }
        catch (const std::bad_alloc&) { allocation_failure::remaining = -1; ++failures; }
        catch (...) { allocation_failure::remaining = -1; throw; }
        if (!completed) {
            check(fsm.snapshot() == before && fsm.bucket_sizes() == sizes && fsm.size() == 64 && fsm.last_applied() == 1,
                  "allocation failure committed only some buckets");
        } else {
            check(fsm.size() == 32 && fsm.last_applied() == 2, "cross-bucket batch did not commit once");
            for (std::size_t i = 0; i < keys.size(); ++i)
                check(i % 2 ? fsm.get(keys[i]) == std::string(90, 'n') : !fsm.get(keys[i]), "cross-bucket batch lost a mutation");
            const auto after = fsm.snapshot(); fsm.apply(2, command); check(fsm.snapshot() == after, "batch retry changed buckets");
            break;
        }
    }
    check(completed && failures > 64, "cross-bucket allocation sweep did not reach staged replacements");
}
void restore_allocation_failure_keeps_all_live_buckets() {
    const auto keys = bucket_keys(); std::vector<SetEntry> initial, incoming;
    for (const auto& key : keys) { initial.push_back({key, "keep"}); incoming.push_back({key, std::string(80, 'r')}); }
    const auto command = encode_set_batch(incoming);
    std::sort(incoming.begin(), incoming.end(), [](const auto& a, const auto& b) { return a.key < b.key; });
    const auto image = legacy_image(2, command, incoming);
    unsigned failures = 0; bool completed = false;
    KvFsm target; target.apply(1, encode_set_batch(initial)); const auto before = target.snapshot();
    for (std::ptrdiff_t budget = 0; budget < 512; ++budget) {
        allocation_failure::remaining = budget;
        try { target.restore(2, image); allocation_failure::remaining = -1; completed = true; }
        catch (const std::bad_alloc&) { allocation_failure::remaining = -1; ++failures; }
        catch (...) { allocation_failure::remaining = -1; throw; }
        if (!completed) check(target.snapshot() == before && target.size() == 64 && target.last_applied() == 1,
                              "failed restore replaced some live buckets or retry identity");
        else {
            check(target.snapshot() == image && target.size() == 64 && target.last_applied() == 2, "restore did not publish all buckets");
            target.apply(2, command); check(target.snapshot() == image, "restore lost last-command retry identity"); break;
        }
    }
    check(completed && failures > 128, "restore allocation sweep did not reach all staging buckets");
}

void snapshot_generations_tombstones_and_bounded_merge() {
    KvFsm fsm, reference;
    std::vector<SetEntry> initial;
    for (unsigned i = 0; i < 512; ++i) initial.push_back({"key/"+std::to_string(i), std::string(32, 'a')});
    const auto command = encode_set_batch(initial); fsm.apply(1, command); reference.apply(1, command);
    const auto before = fsm.snapshot(); const auto bytes = fsm.capacity().estimated_bytes;
    auto frozen = fsm.freeze_snapshot();
    check(fsm.snapshot_bytes() == before.size(), "frozen serialization length differs");
    unit::expect<Conflict>([&] { fsm.freeze_snapshot(); });
    unit::expect<Conflict>([&] { fsm.restore(0, {}); });
    std::atomic<bool> reading{false}, release{false}, captured{false};
    std::thread reader([&] {
        std::string image;
        frozen([&](std::string_view part) {
            reading.store(true); while (!release.load()) std::this_thread::yield(); image.append(part);
        });
        captured.store(image == before); // Buffer is freed by the reader itself.
    });
    while (!reading.load()) std::this_thread::yield();
    auto apply = [&](std::uint64_t lsn, const std::string& op) { fsm.apply(lsn, op); reference.apply(lsn, op); };
    apply(2, encode_write_batch({{KvOperation::Delete, "key/1", {}}, {KvOperation::Put, "key/2", ""},
                                {KvOperation::Put, "new", "value"}, {KvOperation::Delete, "absent", {}}}));
    apply(3, encode_set("key/3", "replacement"));
    check(!fsm.get("key/1") && fsm.get("key/2") == "" && fsm.get("key/4") == std::string(32, 'a'), "layer/tombstone read semantics");
    check(!fsm.merge_snapshot(128), "merged while background reader still borrowed old layer");
    check(fsm.capacity().estimated_bytes > bytes, "capacity omitted retained versions/tombstones");
    check(fsm.snapshot() == reference.snapshot(), "logical snapshot disagrees across generations");
    check(fsm.scan("", {}, 4096) == reference.scan("", {}, 4096), "ordered scan duplicated old values");
    check(fsm.scan("key/", {}, 4096, SIZE_MAX, nullptr, {}, {}, true) == reference.scan("key/", {}, 4096, SIZE_MAX, nullptr, {}, {}, true), "reverse scan lost shadowing");
    release.store(true); reader.join(); check(captured.load(), "concurrent mutations changed frozen snapshot");
    fsm.finish_snapshot();
    check(!fsm.merge_snapshot(1), "merge ignored node budget");
    apply(4, encode_write_batch({{KvOperation::Put, "key/1", "revived"}, {KvOperation::Delete, "key/3", {}}}));
    while (!fsm.merge_snapshot(7)) check(fsm.snapshot() == reference.snapshot(), "partial merge changed logical state");
    check(fsm.snapshot() == reference.snapshot() && fsm.bucket_sizes() == reference.bucket_sizes(), "merge lost values/counts");
    check(fsm.capacity().estimated_bytes == reference.capacity().estimated_bytes, "merge leaked retained versions/tombstones");
    auto again = fsm.freeze_snapshot(); std::string image; again([&](auto bytes) { image.append(bytes); });
    check(image == reference.snapshot(), "second generation captured stale old values");
    fsm.finish_snapshot(); while (!fsm.merge_snapshot(128)) {}
}
void layered_batch_allocation_failure_is_atomic() {
    KvFsm fsm; fsm.apply(1, encode_set_batch({{"a", "old"}, {"b", "old"}}));
    auto frozen = fsm.freeze_snapshot(); const auto before = fsm.snapshot();
    const auto command = encode_write_batch({{KvOperation::Delete,"a",{}},{KvOperation::Put,"b","new"},{KvOperation::Put,"c","new"}});
    bool completed = false; unsigned failures = 0;
    for (std::ptrdiff_t budget = 0; budget < 100; ++budget) {
        allocation_failure::remaining = budget;
        try { fsm.apply(2, command); allocation_failure::remaining = -1; completed = true; }
        catch (const std::bad_alloc&) { allocation_failure::remaining = -1; ++failures; }
        catch (...) { allocation_failure::remaining = -1; fsm.finish_snapshot(); throw; }
        if (completed) break;
        check(fsm.snapshot() == before && fsm.last_applied() == 1, "failed layered batch partially changed FSM");
    }
    fsm.finish_snapshot(); while (!fsm.merge_snapshot(1)) {}
    check(completed && failures >= 4 && !fsm.get("a") && fsm.get("b") == "new" && fsm.get("c") == "new", "layered allocation sweep failed");
}

void watched_history_prunes_through_tombstones() {
    KvFsm fsm, reference;
    WatchPolicy policy; policy.prefixes = {"user/"}; policy.max_batches = 1;
    const auto first = encode_watched(encode_set("user/a", "first"), policy);
    fsm.apply(1, first); const auto image = fsm.snapshot(); fsm.restore(1, image); reference.restore(1, image);
    auto frozen = fsm.freeze_snapshot();
    const auto second = encode_watched(encode_write_batch({{KvOperation::Delete, "user/a", {}}, {KvOperation::Put, "user/b", ""}}), policy);
    fsm.apply(2, second); reference.apply(2, second);
    check(!fsm.get(watch_key(1)) && fsm.get(watch_key(2)) && fsm.get("user/b") == "", "watch prune resurrected old history");
    check(fsm.snapshot() == reference.snapshot(), "watch state differs across checkpoint layers");
    fsm.finish_snapshot(); while (!fsm.merge_snapshot(1)) {}
    check(fsm.snapshot() == reference.snapshot(), "watch history changed after merge");
}

void owner_thread_is_enforced() {
    KvFsm fsm;
    fsm.apply(1, encode_set("k", "v"));
    std::atomic<unsigned> rejected = 0;
    std::thread other([&] {
        const auto run = [&](auto operation) { try { operation(); } catch (const Conflict&) { ++rejected; } };
        run([&] { (void)fsm.get("k"); });
        run([&] { (void)fsm.last_applied(); });
        run([&] { (void)fsm.size(); });
        run([&] { (void)fsm.bucket_sizes(); });
        run([&] { (void)fsm.snapshot(); });
        run([&] { fsm.validate(encode_set("k", "bad")); });
        run([&] { fsm.apply(2, encode_set("k", "bad")); });
        run([&] { fsm.restore(0, {}); });
        run([&] { (void)fsm.scan("", std::nullopt, 1); });
    });
    other.join();
    check(rejected == 9 && fsm.get("k") == "v" && fsm.last_applied() == 1, "cross-thread FSM operation was allowed");
}
}

int main() {
    return unit::run({{"set_binary_and_overwrite", set_binary_and_overwrite},
        {"contiguous_apply_and_last_retry", contiguous_apply_and_last_retry},
        {"invalid_commands_leave_state_unchanged", invalid_commands_leave_state_unchanged},
        {"snapshot_roundtrip_and_replay", snapshot_roundtrip_and_replay},
        {"invalid_snapshots_restore_atomically", invalid_snapshots_restore_atomically},
        {"snapshot_order_and_size_checks", snapshot_order_and_size_checks},
        {"atomic_batch_mixes_insert_overwrite_and_legacy_set", atomic_batch_mixes_insert_overwrite_and_legacy_set},
        {"malformed_batches_never_partially_apply", malformed_batches_never_partially_apply},
        {"batch_checkpoint_roundtrip_and_last_command_validation", batch_checkpoint_roundtrip_and_last_command_validation},
        {"allocation_failure_cannot_partially_commit_batch", allocation_failure_cannot_partially_commit_batch},
        {"maximum_batch_entry_count_and_payload_bounds", maximum_batch_entry_count_and_payload_bounds},
        {"prefix_scan_orders_binary_keys_and_paginates_exclusively", prefix_scan_orders_binary_keys_and_paginates_exclusively},
        {"ordered_put_delete_batches_and_snapshot", ordered_put_delete_batches_and_snapshot},
        {"malformed_ordered_commands_and_deleted_snapshot_keys", malformed_ordered_commands_and_deleted_snapshot_keys},
        {"allocation_failure_never_exposes_deletes_before_puts", allocation_failure_never_exposes_deletes_before_puts},
        {"keys_are_partitioned_and_counts_survive_deletes", keys_are_partitioned_and_counts_survive_deletes},
        {"shard_routing_does_not_collapse_fsm_buckets", shard_routing_does_not_collapse_fsm_buckets},
        {"collisions_and_binary_keys_remain_distinct", collisions_and_binary_keys_remain_distinct},
        {"cross_bucket_scans_match_ordered_reference", cross_bucket_scans_match_ordered_reference},
        {"bounded_reverse_scan_matches_reference",bounded_reverse_scan_matches_reference},
        {"bucket_snapshots_are_legacy_compatible_and_globally_ordered", bucket_snapshots_are_legacy_compatible_and_globally_ordered},
        {"cross_bucket_batch_allocation_failure_is_atomic", cross_bucket_batch_allocation_failure_is_atomic},
        {"restore_allocation_failure_keeps_all_live_buckets", restore_allocation_failure_keeps_all_live_buckets},
        {"snapshot_generations_tombstones_and_bounded_merge", snapshot_generations_tombstones_and_bounded_merge},
        {"layered_batch_allocation_failure_is_atomic", layered_batch_allocation_failure_is_atomic},
        {"watched_history_prunes_through_tombstones", watched_history_prunes_through_tombstones},
        {"owner_thread_is_enforced", owner_thread_is_enforced}});
}
