#include "fha/fha_storage.hpp"
#include "common/metaspace.hpp"
#include "support/unit.hpp"

#include <barrier>
#include <filesystem>
#include <fstream>
#include <future>
#include <limits>
#include <vector>
#include <unistd.h>

namespace fha = chunkstore::fha;
namespace fs = std::filesystem;
using unit::check;
namespace {
struct Directory {
    fs::path path;
    Directory() {
        char pattern[] = "/tmp/fstore-fha-storage-XXXXXX";
        if (!::mkdtemp(pattern)) throw std::runtime_error("mkdtemp failed");
        path = pattern;
    }
    ~Directory() { std::error_code ignored; fs::remove_all(path, ignored); }
};
std::string bytes(const fs::path& file) {
    std::ifstream input(file, std::ios::binary);
    if (!input) throw std::runtime_error("fixture read failed");
    return {(std::istreambuf_iterator<char>(input)), {}};
}
void save(const fs::path& file, std::string_view content) {
    std::ofstream output(file, std::ios::binary | std::ios::trunc);
    output.write(content.data(), static_cast<std::streamsize>(content.size()));
    if (!output) throw std::runtime_error("fixture write failed");
}
void identifier_alphabet_is_unchanged() {
    using chunkstore::metaspace::valid_chunk_id;
    const std::string_view alphabet = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_.-";
    for (unsigned byte = 0; byte < 256; ++byte) {
        std::string id = "log-"; id.push_back(static_cast<char>(byte));
        check(valid_chunk_id(id) == (alphabet.find(static_cast<char>(byte)) != alphabet.npos),
              "metadata ID validation changed a byte, including NUL/high-bit bytes");
    }
    for (const auto id : {"", ".", "..", "../log", "log/path", "log\\path"})
        check(!valid_chunk_id(id), "unsafe metadata ID accepted");
    check(valid_chunk_id(std::string(128, 'x')) && !valid_chunk_id(std::string(129, 'x')),
          "metadata ID length boundary changed");
}

void grouped_append_preserves_retry_boundaries_and_restart() {
    Directory directory;
    const std::array<fha::FileReplica::Append, 3> requests{{{0, "FJM1"}, {4, "aaaa"}, {8, "bbbb"}}};
    {
        fha::FileReplica store(directory.path); store.create_journal("group", 128);
        store.append_batch("group", requests);
        check(store.read("group").data == "FJM1aaaabbbb", "group changed payload order");
        for (const auto& r : requests) store.write("group", r.offset, r.data);
        const std::array<fha::FileReplica::Append, 2> gap{{{12, "cccc"}, {20, "gap"}}};
        unit::expect<fha::Conflict>([&] { store.append_batch("group", gap); });
        const std::string too_large(200, 'x');
        const std::array<fha::FileReplica::Append, 1> overflow{{{12, too_large}}};
        unit::expect<fha::Conflict>([&] { store.append_batch("group", overflow); });
        unit::expect<std::invalid_argument>([&] { store.append_batch("group", {}); });
        check(store.head("group").length == 12, "invalid group partially wrote its valid first request");
        store.create_paxos("root-group", 128);
        unit::expect<fha::Conflict>([&] { store.append_batch("root-group", requests); });
        check(store.head("root-group").length == 0, "group path changed Paxos history");
        store.write("group", 12, {}, true);
        unit::expect<fha::Conflict>([&] { store.append_batch("group", overflow); });
        // Older journals were identified by FJM1 before the explicit xattr.
        store.create("legacy-group", 128); store.write("legacy-group", 0, "FJM1");
        store.append_batch("legacy-group", std::span(requests).subspan(1));
        check(store.read("legacy-group").data == "FJM1aaaabbbb", "group rejected a recognized legacy journal");
    }
    fha::FileReplica reopened(directory.path);
    check(reopened.head("group").sealed && reopened.read("group").data == "FJM1aaaabbbb", "restart lost grouped records or seal");
    for (const auto& r : requests) reopened.write("group", r.offset, r.data);
}
void legacy_crc_format_is_unchanged() {
    // Golden bytes produced by the pre-optimization bitwise CRC implementation,
    // independent of the writer under test. Includes a NUL and a high-bit byte.
    const auto unhex = [](std::string_view hex) {
        std::string result;
        const auto digit = [](char c) { return c <= '9' ? c - '0' : c - 'a' + 10; };
        for (std::size_t i = 0; i < hex.size(); i += 2) result.push_back(static_cast<char>((digit(hex[i]) << 4) | digit(hex[i + 1])));
        return result;
    };
    const auto prefix = unhex("464d45544130303100000000000000802dce51a400000000464d5752303030310000000000000000000000000000000f0000000052d3eb7b464a4d3131323334353637383900ff2f74a218444f4e45");
    const auto suffix = unhex("464d575230303031000000000000000f000000000000000400000000cec44cfc6d6f7265cc0c05cf444f4e45");
    const std::string payload("FJM1123456789\0\xff", 15);
    Directory legacy; save(legacy.path / "legacy.meta", prefix);
    {
        fha::FileReplica replica(legacy.path);
        check(replica.read_range("legacy", 0, 15).data == payload, "optimized CRC cannot read legacy frame");
        replica.write("legacy", 15, "more");
        check(bytes(legacy.path / "legacy.meta") == prefix + suffix, "optimized CRC changed persisted bytes");
    }
    Directory fresh;
    fha::FileReplica replica(fresh.path); replica.create("new", 128); replica.write("new", 0, payload);
    check(bytes(fresh.path / "new.meta") == prefix, "new file/frame header CRC differs from legacy encoding");
}
void conditional_append_and_retry() {
    Directory root; fha::FileReplica replica(root.path);
    replica.create("paxos.1", 16); replica.create("paxos.1", 16);
    unit::expect<fha::Conflict>([&] { replica.create("paxos.1", 15); });
    replica.write("paxos.1", 0, "abc"); replica.write("paxos.1", 3, "def");
    replica.write("paxos.1", 0, "abc"); // An exact retried record, even after a later append.
    check(replica.read("paxos.1").data == "abcdef", "retry duplicated data");
    unit::expect<fha::Conflict>([&] { replica.write("paxos.1", 0, "xyz"); });
    unit::expect<fha::Conflict>([&] { replica.write("paxos.1", 0, "ab"); });
    unit::expect<fha::Conflict>([&] { replica.write("paxos.1", 7, "g"); });
    unit::expect<fha::Conflict>([&] { replica.write("paxos.1", 3, "defg"); });
    unit::expect<fha::Conflict>([&] { replica.write("paxos.1", 6, "01234567890"); });
    check(replica.read("paxos.1").data == "abcdef", "conflict changed the Chunk");
    unit::expect<fha::NotFound>([&] { replica.read("missing"); });
    unit::expect<std::invalid_argument>([&] { replica.create("../outside", 1); });
    unit::expect<std::invalid_argument>([&] { replica.create("empty", 0); });
    unit::expect<std::invalid_argument>([&] { replica.create("large", fha::max_chunk_bytes + 1); });
    unit::expect<std::invalid_argument>([&] { replica.write("paxos.1", 6, ""); });
}
void cached_ranges_retry_eviction_and_replacement() {
    Directory root; fha::FileReplica replica(root.path); replica.create("log", 256 * 1024);
    const std::string a(65533, 'a'), b(70000, 'b'); replica.write("log", 0, a); replica.write("log", a.size(), b);
    const auto all = a + b;
    for (const auto offset : {0u, 65530u, 65536u, 130000u}) {
        const auto part = replica.read_range("log", offset, 1234);
        check(part.length == all.size() && part.offset == offset && part.data == all.substr(offset, 1234), "cached range crossed frame/anchor incorrectly");
        check(replica.read_range("log", offset, 1234).data == part.data &&
              replica.read_range("log", offset + 7, 11).data == all.substr(offset + 7, 11),
              "repeated or contained small range differs");
    }
    replica.write("log", 0, a); unit::expect<fha::Conflict>([&] { replica.write("log", 0, a.substr(1)); });
    replica.write("log", all.size(), {}, true);
    for (unsigned i = 0; i < 140; ++i) { const auto id = "evict-" + std::to_string(i); replica.create(id, 16); replica.write(id, 0, "x"); }
    check(replica.head("log").sealed && replica.read_range("log", 65530, 25).data == all.substr(65530, 25), "cache eviction lost durable state");
    fs::remove(root.path / "log.meta");
    unit::expect<fha::NotFound>([&] { (void)replica.head("log"); });
    replica.create("log", 16); replica.write("log", 0, "new");
    check(replica.read_range("log", 0, 16).data == "new", "cache retained an unlinked/replaced inode");
}
void cached_range_tracks_append_seal_and_external_replacement() {
    Directory root, replacement;
    fha::FileReplica replica(root.path); replica.create("log", 16384); replica.write("log", 0, "first");
    check(replica.read_range("log", 0, 4096).data == "first", "initial short range");
    replica.write("log", 5, "second");
    check(replica.read_range("log", 0, 4096).data == "firstsecond", "cached EOF hid a committed append");
    replica.write("log", 11, {}, true);
    const auto sealed = replica.read_range("log", 0, 4096);
    check(sealed.sealed && sealed.length == 11 && sealed.data == "firstsecond", "cached data hid seal or length");
    {
        fha::FileReplica other(replacement.path); other.create("log", 16384); other.write("log", 0, "replacement", true);
    }
    const auto file = root.path / "log.meta";
    const auto saved = fs::last_write_time(file);
    save(file, bytes(replacement.path / "log.meta")); fs::last_write_time(file, saved + std::chrono::seconds(1));
    check(replica.read_range("log", 0, 4096).data == "replacement", "same-inode replacement retained cached payload");
    auto damaged = bytes(file); damaged.back() ^= 1; save(file, damaged);
    fs::last_write_time(file, saved + std::chrono::seconds(2));
    unit::expect<fha::Corrupt>([&] { (void)replica.read_range("log", 0, 4096); });
}
void head_length_and_default_compatibility() {
    struct ReadOnly final : fha::Replica {
        unsigned reads = 0;
        void create(const std::string&, std::uint64_t) override {}
        fha::View read(const std::string&) override { ++reads; return {32, true, "abc"}; }
        void write(const std::string&, std::uint64_t, std::string_view, bool) override {}
    } fallback;
    const auto compatible = fallback.head("fake");
    check(compatible.capacity == 32 && compatible.sealed && compatible.length == 3 && fallback.reads == 1,
          "default head broke existing replica implementations");
    Directory root;
    const std::string payload(128 * 1024 + 11, '\0'); // Cross CRC streaming-buffer boundaries.
    {
        fha::FileReplica replica(root.path); replica.create("log", 256 * 1024);
        const auto empty = replica.head("log");
        check(empty.capacity == 256 * 1024 && !empty.sealed && empty.length == 0, "incorrect empty head");
        replica.write("log", 0, payload);
        const auto filled = replica.head("log");
        check(filled.capacity == 256 * 1024 && !filled.sealed && filled.length == payload.size(), "head lost logical byte length");
        replica.write("log", payload.size(), "", true);
        const auto sealed = replica.head("log");
        check(sealed.sealed && sealed.length == payload.size(), "seal changed logical length");
        unit::expect<fha::NotFound>([&] { replica.head("missing"); });
    }
    fha::FileReplica restarted(root.path);
    const auto head = restarted.head("log");
    check(head.sealed && head.length == payload.size() && restarted.read("log").data == payload,
          "head and full read disagree after restart");
}
void concurrent_cas() {
    Directory root; fha::FileReplica replica(root.path); replica.create("manifest", 16);
    std::barrier start(2);
    auto contender = [&](const std::string& value) {
        start.arrive_and_wait();
        try { replica.write("manifest", 0, value); return true; }
        catch (const fha::Conflict&) { return false; }
    };
    auto a = std::async(std::launch::async, contender, "first");
    auto b = std::async(std::launch::async, contender, "other");
    const bool first = a.get(), other = b.get();
    check(first != other, "two conflicting CAS operations succeeded");
    check(replica.read("manifest").data == (first ? "first" : "other"), "CAS winner was not stored");
}
void seal_and_restart() {
    Directory root;
    {
        fha::FileReplica replica(root.path);
        replica.create("log", 1024); replica.write("log", 0, "hello", true);
        replica.write("log", 0, "hello", true); replica.write("log", 0, "hello");
        replica.write("log", 5, "", true);
        check(replica.read("log").sealed, "seal was not visible");
        unit::expect<fha::Conflict>([&] { replica.write("log", 5, "!"); });
        replica.create("empty-log", 1024); replica.write("empty-log", 0, "", true);
    }
    fha::FileReplica restarted(root.path);
    const auto log = restarted.read("log");
    check(log.data == "hello" && log.capacity == 1024 && log.sealed, "restart lost durable append or seal");
    unit::expect<fha::Conflict>([&] { restarted.write("log", 5, "!"); });
    restarted.write("empty-log", 0, "", true);
    check(restarted.read("empty-log").sealed && restarted.read("empty-log").data.empty(), "empty seal was lost");
}
void incomplete_tail_recovery() {
    Directory root; std::uintmax_t complete_prefix;
    {
        fha::FileReplica replica(root.path); replica.create("log", 1024); replica.write("log", 0, "first");
        complete_prefix = fs::file_size(root.path / "log.meta");
        replica.write("log", 5, "second-record");
    }
    const auto complete = bytes(root.path / "log.meta");
    // Fault-injected crash images: partial frame header, partial payload, and
    // partial checksum trailer. No incomplete record may become visible.
    for (const auto kept : {std::size_t(1), std::size_t(31), std::size_t(35), complete.size() - complete_prefix - 1}) {
        save(root.path / "log.meta", std::string_view(complete).substr(0, complete_prefix + kept));
        fha::FileReplica recovered(root.path);
        check(recovered.read("log").data == "first", "recovery exposed an incomplete frame");
        check(recovered.head("log").length == 5, "head included an incomplete frame");
        check(fs::file_size(root.path / "log.meta") == complete_prefix, "recovery did not truncate incomplete tail");
        recovered.write("log", 5, "replacement");
        check(recovered.read("log").data == "firstreplacement", "recovered tail cannot be appended");
    }
    save(root.path / "log.meta", complete);
    fha::FileReplica recovered(root.path);
    check(recovered.read("log").data == "firstsecond-record", "complete unacknowledged frame was discarded");
}
void corruption_fails_closed() {
    Directory root;
    {
        fha::FileReplica replica(root.path); replica.create("log", 1024); replica.write("log", 0, "payload");
    }
    const auto original = bytes(root.path / "log.meta");
    for (const auto offset : {std::size_t(8), std::size_t(24 + 8), std::size_t(24 + 32), original.size() - 1}) {
        auto damaged = original; damaged[offset] ^= 1; save(root.path / "log.meta", damaged);
        unit::expect<fha::Corrupt>([&] { fha::FileReplica bad(root.path); });
        check(bytes(root.path / "log.meta") == damaged, "corruption was silently truncated");
    }
    save(root.path / "log.meta", original);
    fha::FileReplica good(root.path); check(good.read("log").data == "payload", "valid fixture was damaged");
}
void directory_lock_and_symlinks() {
    Directory root;
    {
        fha::FileReplica first(root.path / "metadata");
        unit::expect<fha::Unavailable>([&] { fha::FileReplica second(root.path / "metadata"); });
        first.create("log", 16);
        fs::create_symlink(root.path / "metadata" / "log.meta", root.path / "metadata" / "alias.meta");
        unit::expect<fha::Unavailable>([&] { first.read("alias"); });
        fs::remove(root.path / "metadata" / "alias.meta");
    }
    fs::create_directory_symlink(root.path / "metadata", root.path / "alias");
    unit::expect<fha::Corrupt>([&] { fha::FileReplica escaped(root.path / "alias"); });
    save(root.path / "metadata" / "abandoned.creating", "incomplete create");
    fha::FileReplica recovered(root.path / "metadata");
    check(!fs::exists(root.path / "metadata" / "abandoned.creating"), "abandoned create was retained");
}
void runtime_corruption_latches_failure() {
    Directory root; fha::FileReplica replica(root.path);
    replica.create("good", 16); replica.create("bad", 16); replica.write("bad", 0, "payload");
    auto damaged = bytes(root.path / "bad.meta"); damaged[24 + 32] ^= 1;
    save(root.path / "bad.meta", damaged);
    unit::expect<fha::Corrupt>([&] { replica.read("bad"); });
    unit::expect<fha::Unavailable>([&] { replica.read("good"); });
    unit::expect<fha::Unavailable>([&] { replica.write("good", 0, "new"); });
}
void head_validates_payload_crc() {
    Directory root; fha::FileReplica replica(root.path);
    replica.create("log", 256 * 1024); replica.write("log", 0, std::string(128 * 1024 + 11, 'x'));
    auto damaged = bytes(root.path / "log.meta"); damaged[24 + 32 + 64 * 1024 + 1] ^= 1;
    save(root.path / "log.meta", damaged);
    unit::expect<fha::Corrupt>([&] { replica.head("log"); });
    unit::expect<fha::Unavailable>([&] { replica.read("log"); });
}

void binary_exact_capacity_and_offset_boundaries() {
    Directory root;
    const std::string first("\0\xff\0A", 4), second("B\0\x80\xff", 4);
    {
        fha::FileReplica replica(root.path);
        replica.create("binary", first.size() + second.size());
        replica.write("binary", 0, first);
        replica.write("binary", first.size(), second);
        replica.write("binary", 0, first);
        const auto full = replica.read("binary");
        check(full.capacity == 8 && full.data == first + second && !full.sealed,
              "binary payload or exact-capacity append was changed");
        const auto image = bytes(root.path / "binary.meta");
        for (const auto offset : {std::uint64_t(7), std::uint64_t(8), fha::max_chunk_bytes}) {
            unit::expect<fha::Conflict>([&] { replica.write("binary", offset, "x"); });
        }
        for (const auto offset : {fha::max_chunk_bytes + 1, std::numeric_limits<std::uint64_t>::max()}) {
            unit::expect<std::invalid_argument>([&] { replica.write("binary", offset, "x"); });
        }
        const std::string oversized(fha::max_chunk_bytes + 1, '\0');
        unit::expect<std::invalid_argument>([&] { replica.write("binary", 0, oversized); });
        check(bytes(root.path / "binary.meta") == image, "rejected bounds mutated physical data");
        replica.write("binary", 8, {}, true);
        replica.create("minimum", 1); replica.write("minimum", 0, std::string(1, '\0'), true);
        replica.create("maximum", fha::max_chunk_bytes);
        check(replica.head("maximum").capacity == fha::max_chunk_bytes, "maximum legal capacity rejected");
    }
    fha::FileReplica restarted(root.path);
    check(restarted.read("binary").data == first + second && restarted.head("binary").sealed,
          "restart lost binary data or full-capacity seal");
    check(restarted.read("minimum").data == std::string(1, '\0'), "one-byte zero payload was lost");
}

void identifier_validation_and_missing_operations() {
    Directory root; fha::FileReplica replica(root.path);
    const std::string longest(128, 'a');
    replica.create(longest, 1); replica.write(longest, 0, "x", true);
    const auto original = bytes(root.path / (longest + ".meta"));
    const std::vector<std::string> invalid{"", ".", "..", "a/b", "a\\b", "a b", "a\n", "\xc3\xa9",
        std::string("a\0b", 3), std::string(129, 'a')};
    for (const auto& id : invalid) {
        unit::expect<std::invalid_argument>([&] { replica.create(id, 1); });
        unit::expect<std::invalid_argument>([&] { replica.read(id); });
        unit::expect<std::invalid_argument>([&] { replica.head(id); });
        unit::expect<std::invalid_argument>([&] { replica.write(id, 0, "x"); });
    }
    unit::expect<fha::NotFound>([&] { replica.read("absent"); });
    unit::expect<fha::NotFound>([&] { replica.head("absent"); });
    unit::expect<fha::NotFound>([&] { replica.write("absent", 0, "x"); });
    unit::expect<fha::NotFound>([&] { replica.write("absent", 0, {}, true); });
    replica.create(longest, 1);
    unit::expect<fha::Conflict>([&] { replica.create(longest, 2); });
    check(bytes(root.path / (longest + ".meta")) == original && replica.read(longest).sealed,
          "validation failure or create retry changed a sealed Chunk");
    replica.create("after-errors", 1); replica.write("after-errors", 0, "y");
    check(replica.read("after-errors").data == "y", "ordinary input errors poisoned the replica");
}

void every_second_frame_truncation_boundary() {
    Directory root;
    const std::string first("safe\0prefix", 11), second("second\0frame\xff", 13);
    std::size_t prefix_size;
    {
        fha::FileReplica replica(root.path); replica.create("log", 128);
        replica.write("log", 0, first);
        prefix_size = bytes(root.path / "log.meta").size();
        replica.write("log", first.size(), second);
    }
    const auto complete = bytes(root.path / "log.meta");
    // Exhaustive metadata-framing crash images, not an assertion about the
    // physical write granularity of a client data append or of any filesystem.
    for (std::size_t end = prefix_size; end <= complete.size(); ++end) {
        save(root.path / "log.meta", std::string_view(complete).substr(0, end));
        const bool whole = end == complete.size();
        const auto expected = whole ? first + second : first;
        {
            fha::FileReplica recovered(root.path);
            check(recovered.read("log").data == expected && recovered.head("log").length == expected.size(),
                  "a cut second frame exposed partial logical data or lost the accepted first record");
            check(fs::file_size(root.path / "log.meta") == (whole ? complete.size() : prefix_size),
                  "recovery did not retain exactly the complete physical prefix");
        }
        // Recovery's truncation must itself survive another restart, and the
        // repaired tail must remain writable at its logical length.
        fha::FileReplica restarted(root.path);
        check(restarted.read("log").data == expected, "second recovery changed the repaired prefix");
        restarted.write("log", expected.size(), "!");
        check(restarted.read("log").data == expected + "!", "repaired tail rejected a contiguous append");
    }
}

void every_seal_frame_truncation_boundary() {
    for (const auto& payload : {std::string{}, std::string("tail\0sealed", 11)}) {
        Directory root;
        std::size_t prefix_size;
        {
            fha::FileReplica replica(root.path); replica.create("log", 128); replica.write("log", 0, "safe");
            prefix_size = bytes(root.path / "log.meta").size();
            replica.write("log", 4, payload, true);
        }
        const auto complete = bytes(root.path / "log.meta");
        for (std::size_t end = prefix_size; end <= complete.size(); ++end) {
            save(root.path / "log.meta", std::string_view(complete).substr(0, end));
            fha::FileReplica recovered(root.path);
            const auto result = recovered.read("log");
            const bool whole = end == complete.size();
            check(result.sealed == whole && result.data == (whole ? "safe" + payload : "safe"),
                  "partial seal frame changed seal state or published partial payload");
            if (whole) {
                recovered.write("log", 4, payload, true);
                recovered.write("log", result.data.size(), {}, true);
                unit::expect<fha::Conflict>([&] { recovered.write("log", result.data.size(), "x"); });
            } else {
                recovered.write("log", 4, "replacement", true);
                check(recovered.read("log").data == "safereplacement" && recovered.head("log").sealed,
                      "discarded partial seal prevented a replacement sealed append");
            }
        }
    }
}

void every_complete_tail_corruption_fails_closed() {
    Directory root;
    std::size_t prefix_size;
    {
        fha::FileReplica replica(root.path); replica.create("log", 128); replica.write("log", 0, "accepted");
        prefix_size = bytes(root.path / "log.meta").size();
        replica.write("log", 8, "complete-tail", true);
    }
    const auto complete = bytes(root.path / "log.meta");
    for (std::size_t position = prefix_size; position < complete.size(); ++position) {
        auto damaged = complete; damaged[position] ^= 1; save(root.path / "log.meta", damaged);
        for (int restart = 0; restart != 2; ++restart) {
            unit::expect<fha::Corrupt>([&] { fha::FileReplica replica(root.path); });
            check(bytes(root.path / "log.meta") == damaged,
                  "complete corrupt record was treated as a discardable crash tail");
        }
    }
    save(root.path / "log.meta", complete);
    fha::FileReplica recovered(root.path);
    check(recovered.read("log").data == "acceptedcomplete-tail" && recovered.head("log").sealed,
          "valid complete fixture failed after corrupt restart attempts");
}

void failure_latch_requires_restart_even_after_repair() {
    Directory root;
    {
        fha::FileReplica replica(root.path); replica.create("log", 16); replica.write("log", 0, "payload");
        const auto complete = bytes(root.path / "log.meta");
        auto damaged = complete; damaged.back() ^= 1; save(root.path / "log.meta", damaged);
        unit::expect<fha::Corrupt>([&] { replica.head("log"); });
        save(root.path / "log.meta", complete);
        unit::expect<fha::Unavailable>([&] { replica.create("new", 16); });
        unit::expect<fha::Unavailable>([&] { replica.read("log"); });
        unit::expect<fha::Unavailable>([&] { replica.head("log"); });
        unit::expect<fha::Unavailable>([&] { replica.write("log", 7, "!"); });
        check(bytes(root.path / "log.meta") == complete && !fs::exists(root.path / "new.meta"),
              "failed replica accepted a mutation after external fixture repair");
    }
    fha::FileReplica restarted(root.path); restarted.write("log", 7, "!");
    check(restarted.read("log").data == "payload!", "restart did not clear a repaired persistence failure");
}
void metaspace_pg_migration_and_restart() {
    Directory root;
    { fha::FileReplica old(root.path); old.create("log", 128); old.write("log", 0, "durable"); }
    const auto original = bytes(root.path / "log.meta");
    const auto pg = chunkstore::metaspace::pg("log");
    const auto path = root.path / ("pg-" + std::to_string(pg)) / "log.meta";
    {
        fha::FileReplica migrated(root.path, true);
        check(!fs::exists(root.path / "log.meta") && bytes(path) == original, "PG migration rewrote committed records");
        check(migrated.read("log").data == "durable", "migration lost log");
        migrated.write("log", 7, "-next");
        // A valid opaque ID can itself start with pg-.
        migrated.create("pg-123", 128); migrated.write("pg-123", 0, "other", true);
    }
    // Simulate a mixed-layout restart after only some files were migrated.
    fs::rename(path, root.path / "log.meta");
    {
        fha::FileReplica restarted(root.path, true);
        check(restarted.read("log").data == "durable-next" && restarted.read("pg-123").sealed, "mixed-layout restart lost state");
    }
    const auto wrong = root.path / ("pg-" + std::to_string(pg == 9999999 ? 9999800 : pg + 1));
    fs::create_directories(wrong); fs::rename(path, wrong / "log.meta");
    unit::expect<fha::Corrupt>([&] { fha::FileReplica bad(root.path, true); });
    fs::rename(wrong / "log.meta", path);
    // Conflicting old/new copies must never silently overwrite either copy.
    save(root.path / "log.meta", original);
    unit::expect<fha::Corrupt>([&] { fha::FileReplica bad(root.path, true); });
    check(bytes(root.path / "log.meta") == original && bytes(path).size() > original.size(), "migration overwrote a collision");
    fs::remove(root.path / "log.meta");
    save(path, std::string_view(bytes(path)).substr(0, original.size() + 3));
    fha::FileReplica recovered(root.path, true);
    check(recovered.read("log").data == "durable" && bytes(path) == original, "PG layout did not truncate incomplete tail");
}

}
int main() {
    return unit::run({{"group append, validation and restart", grouped_append_preserves_retry_boundaries_and_restart}, {"cached range, eviction and replaced inode", cached_ranges_retry_eviction_and_replacement}, {"cached payload tracks append, seal and replacement", cached_range_tracks_append_seal_and_external_replacement},{"metaspace PG migration and restart", metaspace_pg_migration_and_restart}, {"conditional_append_and_retry", conditional_append_and_retry},
        {"legacy CRC format is unchanged", legacy_crc_format_is_unchanged},
        {"metadata identifier alphabet is unchanged", identifier_alphabet_is_unchanged},
        {"head_length_and_default_compatibility", head_length_and_default_compatibility}, {"concurrent_cas", concurrent_cas},
        {"seal_and_restart", seal_and_restart}, {"incomplete_tail_recovery", incomplete_tail_recovery},
        {"corruption_fails_closed", corruption_fails_closed}, {"directory_lock_and_symlinks", directory_lock_and_symlinks},
        {"runtime_corruption_latches_failure", runtime_corruption_latches_failure}, {"head_validates_payload_crc", head_validates_payload_crc},
        {"binary_exact_capacity_and_offset_boundaries", binary_exact_capacity_and_offset_boundaries},
        {"identifier_validation_and_missing_operations", identifier_validation_and_missing_operations},
        {"every_second_frame_truncation_boundary", every_second_frame_truncation_boundary},
        {"every_seal_frame_truncation_boundary", every_seal_frame_truncation_boundary},
        {"every_complete_tail_corruption_fails_closed", every_complete_tail_corruption_fails_closed},
        {"failure_latch_requires_restart_even_after_repair", failure_latch_requires_restart_even_after_repair}});
}
