#include "support/chunk_ids.hpp"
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
void typed_identifier_validation() {
    using chunkstore::metaspace::valid_chunk_id;
    auto id = test::part("valid");
    check(valid_chunk_id(id), "valid ID rejected");
    for (unsigned byte = 0; byte < 256; ++byte) {
        id.back() = static_cast<char>(byte);
        check(valid_chunk_id(id) == (std::string_view("0123456789abcdef").find(id.back()) != std::string_view::npos),
              "metadata ID accepts non-canonical hex");
    }
    for (const auto text : {"", ".", "../log", "log", "00000000000000000000000000000000"})
        check(!valid_chunk_id(text), "unsafe metadata ID accepted");
}

void grouped_append_preserves_retry_boundaries_and_restart() {
    Directory directory;
    const std::array<fha::FileReplica::Append, 3> requests{{{0, "FJM1"}, {4, "aaaa"}, {8, "bbbb"}}};
    {
        fha::FileReplica store(directory.path); store.create_journal(test::part("group"), 128);
        store.append_batch(test::part("group"), requests);
        check(store.read(test::part("group")).data == "FJM1aaaabbbb", "group changed payload order");
        for (const auto& r : requests) store.write(test::part("group"), r.offset, r.data);
        const std::array<fha::FileReplica::Append, 2> gap{{{12, "cccc"}, {20, "gap"}}};
        unit::expect<fha::Conflict>([&] { store.append_batch(test::part("group"), gap); });
        const std::string too_large(200, 'x');
        const std::array<fha::FileReplica::Append, 1> overflow{{{12, too_large}}};
        unit::expect<fha::Conflict>([&] { store.append_batch(test::part("group"), overflow); });
        unit::expect<std::invalid_argument>([&] { store.append_batch(test::part("group"), {}); });
        check(store.head(test::part("group")).length == 12, "invalid group partially wrote its valid first request");
        store.create_paxos(chunkstore::metaspace::root(1), 128);
        unit::expect<fha::Conflict>([&] { store.append_batch(chunkstore::metaspace::root(1), requests); });
        check(store.head(chunkstore::metaspace::root(1)).length == 0, "group path changed Paxos history");
        store.write(test::part("group"), 12, {}, true);
        unit::expect<fha::Conflict>([&] { store.append_batch(test::part("group"), overflow); });
        const auto raw = test::part("raw");
        store.create(raw, 128); store.write(raw, 0, "FJM1");
        unit::expect<fha::Conflict>([&] { store.append_batch(raw, std::span(requests).subspan(1)); });
        unit::expect<fha::Conflict>([&] { store.create_journal(raw, 128); });
        check(!store.journal_head(raw), "raw magic alone registered a journal");
    }
    fha::FileReplica reopened(directory.path);
    check(reopened.head(test::part("group")).sealed && reopened.read(test::part("group")).data == "FJM1aaaabbbb", "restart lost grouped records or seal");
    for (const auto& r : requests) reopened.write(test::part("group"), r.offset, r.data);
}
void golden_crc_format_is_unchanged() {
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
    Directory golden; save(golden.path / (test::part("golden") + ".meta"), prefix);
    {
        fha::FileReplica replica(golden.path);
        check(replica.read_range(test::part("golden"), 0, 15).data == payload, "optimized CRC cannot read golden frame");
        replica.write(test::part("golden"), 15, "more");
        check(bytes(golden.path / (test::part("golden") + ".meta")) == prefix + suffix, "optimized CRC changed persisted bytes");
    }
    Directory fresh;
    fha::FileReplica replica(fresh.path); replica.create(test::part("new"), 128); replica.write(test::part("new"), 0, payload);
    check(bytes(fresh.path / (test::part("new") + ".meta")) == prefix, "new file/frame header CRC differs from golden encoding");
}
void conditional_append_and_retry() {
    Directory root; fha::FileReplica replica(root.path);
    replica.create(test::part("paxos.1"), 16); replica.create(test::part("paxos.1"), 16);
    unit::expect<fha::Conflict>([&] { replica.create(test::part("paxos.1"), 15); });
    replica.write(test::part("paxos.1"), 0, "abc"); replica.write(test::part("paxos.1"), 3, "def");
    replica.write(test::part("paxos.1"), 0, "abc"); // An exact retried record, even after a later append.
    check(replica.read(test::part("paxos.1")).data == "abcdef", "retry duplicated data");
    unit::expect<fha::Conflict>([&] { replica.write(test::part("paxos.1"), 0, "xyz"); });
    unit::expect<fha::Conflict>([&] { replica.write(test::part("paxos.1"), 0, "ab"); });
    unit::expect<fha::Conflict>([&] { replica.write(test::part("paxos.1"), 7, "g"); });
    unit::expect<fha::Conflict>([&] { replica.write(test::part("paxos.1"), 3, "defg"); });
    unit::expect<fha::Conflict>([&] { replica.write(test::part("paxos.1"), 6, "01234567890"); });
    check(replica.read(test::part("paxos.1")).data == "abcdef", "conflict changed the Chunk");
    unit::expect<fha::NotFound>([&] { replica.read(test::part("missing")); });
    unit::expect<std::invalid_argument>([&] { replica.create("../outside", 1); });
    unit::expect<std::invalid_argument>([&] { replica.create(test::part("empty"), 0); });
    unit::expect<std::invalid_argument>([&] { replica.create(test::part("large"), fha::max_chunk_bytes + 1); });
    unit::expect<std::invalid_argument>([&] { replica.write(test::part("paxos.1"), 6, ""); });
}
void cached_ranges_retry_eviction_and_replacement() {
    Directory root; fha::FileReplica replica(root.path); replica.create(test::part("log"), 256 * 1024);
    const std::string a(65533, 'a'), b(70000, 'b'); replica.write(test::part("log"), 0, a); replica.write(test::part("log"), a.size(), b);
    const auto all = a + b;
    for (const auto offset : {0u, 65530u, 65536u, 130000u}) {
        const auto part = replica.read_range(test::part("log"), offset, 1234);
        check(part.length == all.size() && part.offset == offset && part.data == all.substr(offset, 1234), "cached range crossed frame/anchor incorrectly");
        check(replica.read_range(test::part("log"), offset, 1234).data == part.data &&
              replica.read_range(test::part("log"), offset + 7, 11).data == all.substr(offset + 7, 11),
              "repeated or contained small range differs");
    }
    replica.write(test::part("log"), 0, a); unit::expect<fha::Conflict>([&] { replica.write(test::part("log"), 0, a.substr(1)); });
    replica.write(test::part("log"), all.size(), {}, true);
    for (unsigned i = 0; i < 140; ++i) { const auto id = test::part("evict", i); replica.create(id, 16); replica.write(id, 0, "x"); }
    check(replica.head(test::part("log")).sealed && replica.read_range(test::part("log"), 65530, 25).data == all.substr(65530, 25), "cache eviction lost durable state");
    fs::remove(root.path / (test::part("log") + ".meta"));
    unit::expect<fha::NotFound>([&] { (void)replica.head(test::part("log")); });
    replica.create(test::part("log"), 16); replica.write(test::part("log"), 0, "new");
    check(replica.read_range(test::part("log"), 0, 16).data == "new", "cache retained an unlinked/replaced inode");
}
void cached_range_tracks_append_seal_and_external_replacement() {
    Directory root, replacement;
    fha::FileReplica replica(root.path); replica.create(test::part("log"), 16384); replica.write(test::part("log"), 0, "first");
    check(replica.read_range(test::part("log"), 0, 4096).data == "first", "initial short range");
    replica.write(test::part("log"), 5, "second");
    check(replica.read_range(test::part("log"), 0, 4096).data == "firstsecond", "cached EOF hid a committed append");
    replica.write(test::part("log"), 11, {}, true);
    const auto sealed = replica.read_range(test::part("log"), 0, 4096);
    check(sealed.sealed && sealed.length == 11 && sealed.data == "firstsecond", "cached data hid seal or length");
    {
        fha::FileReplica other(replacement.path); other.create(test::part("log"), 16384); other.write(test::part("log"), 0, "replacement", true);
    }
    const auto file = root.path / (test::part("log") + ".meta");
    const auto saved = fs::last_write_time(file);
    save(file, bytes(replacement.path / (test::part("log") + ".meta"))); fs::last_write_time(file, saved + std::chrono::seconds(1));
    check(replica.read_range(test::part("log"), 0, 4096).data == "replacement", "same-inode replacement retained cached payload");
    auto damaged = bytes(file); damaged.back() ^= 1; save(file, damaged);
    fs::last_write_time(file, saved + std::chrono::seconds(2));
    unit::expect<fha::Corrupt>([&] { (void)replica.read_range(test::part("log"), 0, 4096); });
}
void head_length_and_default_compatibility() {
    struct ReadOnly final : fha::Replica {
        unsigned reads = 0;
        void create(const std::string&, std::uint64_t) override {}
        fha::View read(const std::string&) override { ++reads; return {32, true, "abc"}; }
        void write(const std::string&, std::uint64_t, std::string_view, bool) override {}
    } fallback;
    const auto compatible = fallback.head(test::part("fake"));
    check(compatible.capacity == 32 && compatible.sealed && compatible.length == 3 && fallback.reads == 1,
          "default head broke existing replica implementations");
    Directory root;
    const std::string payload(128 * 1024 + 11, '\0'); // Cross CRC streaming-buffer boundaries.
    {
        fha::FileReplica replica(root.path); replica.create(test::part("log"), 256 * 1024);
        const auto empty = replica.head(test::part("log"));
        check(empty.capacity == 256 * 1024 && !empty.sealed && empty.length == 0, "incorrect empty head");
        replica.write(test::part("log"), 0, payload);
        const auto filled = replica.head(test::part("log"));
        check(filled.capacity == 256 * 1024 && !filled.sealed && filled.length == payload.size(), "head lost logical byte length");
        replica.write(test::part("log"), payload.size(), "", true);
        const auto sealed = replica.head(test::part("log"));
        check(sealed.sealed && sealed.length == payload.size(), "seal changed logical length");
        unit::expect<fha::NotFound>([&] { replica.head(test::part("missing")); });
    }
    fha::FileReplica restarted(root.path);
    const auto head = restarted.head(test::part("log"));
    check(head.sealed && head.length == payload.size() && restarted.read(test::part("log")).data == payload,
          "head and full read disagree after restart");
}
void concurrent_cas() {
    Directory root; fha::FileReplica replica(root.path); replica.create(test::part("manifest"), 16);
    std::barrier start(2);
    auto contender = [&](const std::string& value) {
        start.arrive_and_wait();
        try { replica.write(test::part("manifest"), 0, value); return true; }
        catch (const fha::Conflict&) { return false; }
    };
    auto a = std::async(std::launch::async, contender, "first");
    auto b = std::async(std::launch::async, contender, "other");
    const bool first = a.get(), other = b.get();
    check(first != other, "two conflicting CAS operations succeeded");
    check(replica.read(test::part("manifest")).data == (first ? "first" : "other"), "CAS winner was not stored");
}
void seal_and_restart() {
    Directory root;
    {
        fha::FileReplica replica(root.path);
        replica.create(test::part("log"), 1024); replica.write(test::part("log"), 0, "hello", true);
        replica.write(test::part("log"), 0, "hello", true); replica.write(test::part("log"), 0, "hello");
        replica.write(test::part("log"), 5, "", true);
        check(replica.read(test::part("log")).sealed, "seal was not visible");
        unit::expect<fha::Conflict>([&] { replica.write(test::part("log"), 5, "!"); });
        replica.create(test::part("empty-log"), 1024); replica.write(test::part("empty-log"), 0, "", true);
    }
    fha::FileReplica restarted(root.path);
    const auto log = restarted.read(test::part("log"));
    check(log.data == "hello" && log.capacity == 1024 && log.sealed, "restart lost durable append or seal");
    unit::expect<fha::Conflict>([&] { restarted.write(test::part("log"), 5, "!"); });
    restarted.write(test::part("empty-log"), 0, "", true);
    check(restarted.read(test::part("empty-log")).sealed && restarted.read(test::part("empty-log")).data.empty(), "empty seal was lost");
}
void incomplete_tail_recovery() {
    Directory root; std::uintmax_t complete_prefix;
    {
        fha::FileReplica replica(root.path); replica.create(test::part("log"), 1024); replica.write(test::part("log"), 0, "first");
        complete_prefix = fs::file_size(root.path / (test::part("log") + ".meta"));
        replica.write(test::part("log"), 5, "second-record");
    }
    const auto complete = bytes(root.path / (test::part("log") + ".meta"));
    // Fault-injected crash images: partial frame header, partial payload, and
    // partial checksum trailer. No incomplete record may become visible.
    for (const auto kept : {std::size_t(1), std::size_t(31), std::size_t(35), complete.size() - complete_prefix - 1}) {
        save(root.path / (test::part("log") + ".meta"), std::string_view(complete).substr(0, complete_prefix + kept));
        fha::FileReplica recovered(root.path);
        check(recovered.read(test::part("log")).data == "first", "recovery exposed an incomplete frame");
        check(recovered.head(test::part("log")).length == 5, "head included an incomplete frame");
        check(fs::file_size(root.path / (test::part("log") + ".meta")) == complete_prefix, "recovery did not truncate incomplete tail");
        recovered.write(test::part("log"), 5, "replacement");
        check(recovered.read(test::part("log")).data == "firstreplacement", "recovered tail cannot be appended");
    }
    save(root.path / (test::part("log") + ".meta"), complete);
    fha::FileReplica recovered(root.path);
    check(recovered.read(test::part("log")).data == "firstsecond-record", "complete unacknowledged frame was discarded");
}
void corruption_fails_closed() {
    Directory root;
    {
        fha::FileReplica replica(root.path); replica.create(test::part("log"), 1024); replica.write(test::part("log"), 0, "payload");
    }
    const auto original = bytes(root.path / (test::part("log") + ".meta"));
    for (const auto offset : {std::size_t(8), std::size_t(24 + 8), std::size_t(24 + 32), original.size() - 1}) {
        auto damaged = original; damaged[offset] ^= 1; save(root.path / (test::part("log") + ".meta"), damaged);
        unit::expect<fha::Corrupt>([&] { fha::FileReplica bad(root.path); });
        check(bytes(root.path / (test::part("log") + ".meta")) == damaged, "corruption was silently truncated");
    }
    save(root.path / (test::part("log") + ".meta"), original);
    fha::FileReplica good(root.path); check(good.read(test::part("log")).data == "payload", "valid fixture was damaged");
}
void directory_lock_and_symlinks() {
    Directory root;
    {
        fha::FileReplica first(root.path / "metadata");
        unit::expect<fha::Unavailable>([&] { fha::FileReplica second(root.path / "metadata"); });
        first.create(test::part("log"), 16);
        fs::create_symlink(root.path / "metadata" / (test::part("log") + ".meta"), root.path / "metadata" / (test::part("alias") + ".meta"));
        unit::expect<fha::Unavailable>([&] { first.read(test::part("alias")); });
        fs::remove(root.path / "metadata" / (test::part("alias") + ".meta"));
    }
    fs::create_directory_symlink(root.path / "metadata", root.path / test::part("alias"));
    unit::expect<fha::Corrupt>([&] { fha::FileReplica escaped(root.path / test::part("alias")); });
    save(root.path / "metadata" / (test::part("abandoned") + ".creating"), "incomplete create");
    fha::FileReplica recovered(root.path / "metadata");
    check(!fs::exists(root.path / "metadata" / (test::part("abandoned") + ".creating")), "abandoned create was retained");
}
void runtime_corruption_latches_failure() {
    Directory root; fha::FileReplica replica(root.path);
    replica.create(test::part("good"), 16); replica.create(test::part("bad"), 16); replica.write(test::part("bad"), 0, "payload");
    auto damaged = bytes(root.path / (test::part("bad") + ".meta")); damaged[24 + 32] ^= 1;
    save(root.path / (test::part("bad") + ".meta"), damaged);
    unit::expect<fha::Corrupt>([&] { replica.read(test::part("bad")); });
    unit::expect<fha::Unavailable>([&] { replica.read(test::part("good")); });
    unit::expect<fha::Unavailable>([&] { replica.write(test::part("good"), 0, test::part("new")); });
}
void head_validates_payload_crc() {
    Directory root; fha::FileReplica replica(root.path);
    replica.create(test::part("log"), 256 * 1024); replica.write(test::part("log"), 0, std::string(128 * 1024 + 11, 'x'));
    auto damaged = bytes(root.path / (test::part("log") + ".meta")); damaged[24 + 32 + 64 * 1024 + 1] ^= 1;
    save(root.path / (test::part("log") + ".meta"), damaged);
    unit::expect<fha::Corrupt>([&] { replica.head(test::part("log")); });
    unit::expect<fha::Unavailable>([&] { replica.read(test::part("log")); });
}

void binary_exact_capacity_and_offset_boundaries() {
    Directory root;
    const std::string first("\0\xff\0A", 4), second("B\0\x80\xff", 4);
    {
        fha::FileReplica replica(root.path);
        replica.create(test::part("binary"), first.size() + second.size());
        replica.write(test::part("binary"), 0, first);
        replica.write(test::part("binary"), first.size(), second);
        replica.write(test::part("binary"), 0, first);
        const auto full = replica.read(test::part("binary"));
        check(full.capacity == 8 && full.data == first + second && !full.sealed,
              "binary payload or exact-capacity append was changed");
        const auto image = bytes(root.path / (test::part("binary") + ".meta"));
        for (const auto offset : {std::uint64_t(7), std::uint64_t(8), fha::max_chunk_bytes}) {
            unit::expect<fha::Conflict>([&] { replica.write(test::part("binary"), offset, "x"); });
        }
        for (const auto offset : {fha::max_chunk_bytes + 1, std::numeric_limits<std::uint64_t>::max()}) {
            unit::expect<std::invalid_argument>([&] { replica.write(test::part("binary"), offset, "x"); });
        }
        const std::string oversized(fha::max_chunk_bytes + 1, '\0');
        unit::expect<std::invalid_argument>([&] { replica.write(test::part("binary"), 0, oversized); });
        check(bytes(root.path / (test::part("binary") + ".meta")) == image, "rejected bounds mutated physical data");
        replica.write(test::part("binary"), 8, {}, true);
        replica.create(test::part("minimum"), 1); replica.write(test::part("minimum"), 0, std::string(1, '\0'), true);
        replica.create(test::part("maximum"), fha::max_chunk_bytes);
        check(replica.head(test::part("maximum")).capacity == fha::max_chunk_bytes, "maximum legal capacity rejected");
    }
    fha::FileReplica restarted(root.path);
    check(restarted.read(test::part("binary")).data == first + second && restarted.head(test::part("binary")).sealed,
          "restart lost binary data or full-capacity seal");
    check(restarted.read(test::part("minimum")).data == std::string(1, '\0'), "one-byte zero payload was lost");
}

void identifier_validation_and_missing_operations() {
    Directory root; fha::FileReplica replica(root.path);
    const auto longest = test::part("boundary");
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
    unit::expect<fha::NotFound>([&] { replica.read(test::part("absent")); });
    unit::expect<fha::NotFound>([&] { replica.head(test::part("absent")); });
    unit::expect<fha::NotFound>([&] { replica.write(test::part("absent"), 0, "x"); });
    unit::expect<fha::NotFound>([&] { replica.write(test::part("absent"), 0, {}, true); });
    replica.create(longest, 1);
    unit::expect<fha::Conflict>([&] { replica.create(longest, 2); });
    check(bytes(root.path / (longest + ".meta")) == original && replica.read(longest).sealed,
          "validation failure or create retry changed a sealed Chunk");
    replica.create(test::part("after-errors"), 1); replica.write(test::part("after-errors"), 0, "y");
    check(replica.read(test::part("after-errors")).data == "y", "ordinary input errors poisoned the replica");
}

void every_second_frame_truncation_boundary() {
    Directory root;
    const std::string first("safe\0prefix", 11), second("second\0frame\xff", 13);
    std::size_t prefix_size;
    {
        fha::FileReplica replica(root.path); replica.create(test::part("log"), 128);
        replica.write(test::part("log"), 0, first);
        prefix_size = bytes(root.path / (test::part("log") + ".meta")).size();
        replica.write(test::part("log"), first.size(), second);
    }
    const auto complete = bytes(root.path / (test::part("log") + ".meta"));
    // Exhaustive metadata-framing crash images, not an assertion about the
    // physical write granularity of a client data append or of any filesystem.
    for (std::size_t end = prefix_size; end <= complete.size(); ++end) {
        save(root.path / (test::part("log") + ".meta"), std::string_view(complete).substr(0, end));
        const bool whole = end == complete.size();
        const auto expected = whole ? first + second : first;
        {
            fha::FileReplica recovered(root.path);
            check(recovered.read(test::part("log")).data == expected && recovered.head(test::part("log")).length == expected.size(),
                  "a cut second frame exposed partial logical data or lost the accepted first record");
            check(fs::file_size(root.path / (test::part("log") + ".meta")) == (whole ? complete.size() : prefix_size),
                  "recovery did not retain exactly the complete physical prefix");
        }
        // Recovery's truncation must itself survive another restart, and the
        // repaired tail must remain writable at its logical length.
        fha::FileReplica restarted(root.path);
        check(restarted.read(test::part("log")).data == expected, "second recovery changed the repaired prefix");
        restarted.write(test::part("log"), expected.size(), "!");
        check(restarted.read(test::part("log")).data == expected + "!", "repaired tail rejected a contiguous append");
    }
}

void every_seal_frame_truncation_boundary() {
    for (const auto& payload : {std::string{}, std::string("tail\0sealed", 11)}) {
        Directory root;
        std::size_t prefix_size;
        {
            fha::FileReplica replica(root.path); replica.create(test::part("log"), 128); replica.write(test::part("log"), 0, "safe");
            prefix_size = bytes(root.path / (test::part("log") + ".meta")).size();
            replica.write(test::part("log"), 4, payload, true);
        }
        const auto complete = bytes(root.path / (test::part("log") + ".meta"));
        for (std::size_t end = prefix_size; end <= complete.size(); ++end) {
            save(root.path / (test::part("log") + ".meta"), std::string_view(complete).substr(0, end));
            fha::FileReplica recovered(root.path);
            const auto result = recovered.read(test::part("log"));
            const bool whole = end == complete.size();
            check(result.sealed == whole && result.data == (whole ? "safe" + payload : "safe"),
                  "partial seal frame changed seal state or published partial payload");
            if (whole) {
                recovered.write(test::part("log"), 4, payload, true);
                recovered.write(test::part("log"), result.data.size(), {}, true);
                unit::expect<fha::Conflict>([&] { recovered.write(test::part("log"), result.data.size(), "x"); });
            } else {
                recovered.write(test::part("log"), 4, "replacement", true);
                check(recovered.read(test::part("log")).data == "safereplacement" && recovered.head(test::part("log")).sealed,
                      "discarded partial seal prevented a replacement sealed append");
            }
        }
    }
}

void every_complete_tail_corruption_fails_closed() {
    Directory root;
    std::size_t prefix_size;
    {
        fha::FileReplica replica(root.path); replica.create(test::part("log"), 128); replica.write(test::part("log"), 0, "accepted");
        prefix_size = bytes(root.path / (test::part("log") + ".meta")).size();
        replica.write(test::part("log"), 8, "complete-tail", true);
    }
    const auto complete = bytes(root.path / (test::part("log") + ".meta"));
    for (std::size_t position = prefix_size; position < complete.size(); ++position) {
        auto damaged = complete; damaged[position] ^= 1; save(root.path / (test::part("log") + ".meta"), damaged);
        for (int restart = 0; restart != 2; ++restart) {
            unit::expect<fha::Corrupt>([&] { fha::FileReplica replica(root.path); });
            check(bytes(root.path / (test::part("log") + ".meta")) == damaged,
                  "complete corrupt record was treated as a discardable crash tail");
        }
    }
    save(root.path / (test::part("log") + ".meta"), complete);
    fha::FileReplica recovered(root.path);
    check(recovered.read(test::part("log")).data == "acceptedcomplete-tail" && recovered.head(test::part("log")).sealed,
          "valid complete fixture failed after corrupt restart attempts");
}

void failure_latch_requires_restart_even_after_repair() {
    Directory root;
    {
        fha::FileReplica replica(root.path); replica.create(test::part("log"), 16); replica.write(test::part("log"), 0, "payload");
        const auto file = root.path / (test::part("log") + ".meta");
        const auto saved = fs::last_write_time(file);
        const auto complete = bytes(file);
        auto damaged = complete; damaged.back() ^= 1; save(file, damaged);
        fs::last_write_time(file, saved + std::chrono::seconds(1));
        unit::expect<fha::Corrupt>([&] { replica.head(test::part("log")); });
        save(file, complete);
        fs::last_write_time(file, saved + std::chrono::seconds(2));
        unit::expect<fha::Unavailable>([&] { replica.create(test::part("new"), 16); });
        unit::expect<fha::Unavailable>([&] { replica.read(test::part("log")); });
        unit::expect<fha::Unavailable>([&] { replica.head(test::part("log")); });
        unit::expect<fha::Unavailable>([&] { replica.write(test::part("log"), 7, "!"); });
        check(bytes(root.path / (test::part("log") + ".meta")) == complete && !fs::exists(root.path / (test::part("new") + ".meta")),
              "failed replica accepted a mutation after external fixture repair");
    }
    fha::FileReplica restarted(root.path); restarted.write(test::part("log"), 7, "!");
    check(restarted.read(test::part("log")).data == "payload!", "restart did not clear a repaired persistence failure");
}
void metaspace_pg_migration_and_restart() {
    Directory root;
    { fha::FileReplica store(root.path, true); store.create(test::part("log"), 128); store.write(test::part("log"), 0, "durable"); }
    const auto pg = chunkstore::metaspace::pg(test::part("log"));
    const auto path = root.path / ("pg-" + std::to_string(pg)) / (test::part("log") + ".meta");
    const auto original = bytes(path);
    {
        fha::FileReplica reopened(root.path, true);
        check(reopened.read(test::part("log")).data == "durable", "restart lost log");
        reopened.write(test::part("log"), 7, "-next");
        reopened.create(test::part("pg-123"), 128); reopened.write(test::part("pg-123"), 0, "other", true);
    }
    {
        fha::FileReplica restarted(root.path, true);
        check(restarted.read(test::part("log")).data == "durable-next" && restarted.read(test::part("pg-123")).sealed, "mixed-layout restart lost state");
    }
    const auto wrong = root.path / ("pg-" + std::to_string(pg == 9999999 ? 9999800 : pg + 1));
    fs::create_directories(wrong); fs::rename(path, wrong / (test::part("log") + ".meta"));
    unit::expect<fha::Corrupt>([&] { fha::FileReplica bad(root.path, true); });
    fs::rename(wrong / (test::part("log") + ".meta"), path);
    // Conflicting old/new copies must never silently overwrite either copy.
    save(root.path / (test::part("log") + ".meta"), original);
    unit::expect<fha::Corrupt>([&] { fha::FileReplica bad(root.path, true); });
    check(bytes(root.path / (test::part("log") + ".meta")) == original && bytes(path).size() > original.size(), "migration overwrote a collision");
    fs::remove(root.path / (test::part("log") + ".meta"));
    save(path, std::string_view(bytes(path)).substr(0, original.size() + 3));
    fha::FileReplica recovered(root.path, true);
    check(recovered.read(test::part("log")).data == "durable" && bytes(path) == original, "PG layout did not truncate incomplete tail");
}

}
int main() {
    return unit::run({{"group append, validation and restart", grouped_append_preserves_retry_boundaries_and_restart}, {"cached range, eviction and replaced inode", cached_ranges_retry_eviction_and_replacement}, {"cached payload tracks append, seal and replacement", cached_range_tracks_append_seal_and_external_replacement},{"metaspace PG migration and restart", metaspace_pg_migration_and_restart}, {"conditional_append_and_retry", conditional_append_and_retry},
        {"golden CRC format is unchanged", golden_crc_format_is_unchanged},
        {"metadata identifier alphabet is unchanged", typed_identifier_validation},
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
