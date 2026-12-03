#include "fha/fha_fsm.hpp"
#include "support/unit.hpp"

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

void owner_thread_is_enforced() {
    KvFsm fsm;
    fsm.apply(1, encode_set("k", "v"));
    std::atomic<unsigned> rejected = 0;
    std::thread other([&] {
        const auto run = [&](auto operation) { try { operation(); } catch (const Conflict&) { ++rejected; } };
        run([&] { (void)fsm.get("k"); });
        run([&] { (void)fsm.last_applied(); });
        run([&] { (void)fsm.size(); });
        run([&] { (void)fsm.snapshot(); });
        run([&] { fsm.validate(encode_set("k", "bad")); });
        run([&] { fsm.apply(2, encode_set("k", "bad")); });
        run([&] { fsm.restore(0, {}); });
        run([&] { (void)fsm.scan("", std::nullopt, 1); });
    });
    other.join();
    check(rejected == 8 && fsm.get("k") == "v" && fsm.last_applied() == 1, "cross-thread FSM operation was allowed");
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
        {"owner_thread_is_enforced", owner_thread_is_enforced}});
}
