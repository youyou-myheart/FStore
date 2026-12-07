#include "fha/fha_instance.hpp"
#include "common/metaspace.hpp"
#include "support/unit.hpp"
#include "support/lease_clock.hpp"
#include <filesystem>
#include <functional>
#include <unistd.h>
using namespace chunkstore::fha;
using unit::check;
namespace {
struct Directory {
    std::filesystem::path path;
    Directory() { char p[] = "/tmp/fha-checkpoint-gc-XXXXXX"; if (!mkdtemp(p)) throw std::runtime_error("mkdtemp"); path = p; }
    ~Directory() { std::filesystem::remove_all(path); }
};
struct Peer : Replica {
    FileReplica file; bool online = true;
    std::function<void(const std::string&, std::string_view)> on_write;
    explicit Peer(const std::filesystem::path& p) : file(p) {}
    void available() { if (!online) throw Unavailable("offline"); }
    void create(const std::string& id, std::uint64_t n) override { available(); file.create(id, n); }
    void create_journal(const std::string& id, std::uint64_t n) override { available(); file.create_journal(id, n); }
    void create_paxos(const std::string& id, std::uint64_t n) override { available(); file.create_paxos(id, n); }
    View read(const std::string& id) override { available(); return file.read(id); }
    Head head(const std::string& id) override { available(); return file.head(id); }
    RangeView read_range(const std::string& id, std::uint64_t o, std::uint64_t n) override { available(); return file.read_range(id, o, n); }
    void write(const std::string& id, std::uint64_t o, std::string_view b, bool seal) override {
        available(); if (on_write) on_write(id, b); file.write(id, o, b, seal);
    }
    void retire_journal(const std::string& id) override { available(); file.retire_journal(id); }
};
struct Cluster {
    Directory directory; test::LeaseClock clock;
    std::vector<std::shared_ptr<Replica>> nodes;
    Cluster() { for (int i = 0; i < 5; ++i) nodes.push_back(std::make_shared<Peer>(directory.path / std::to_string(i))); }
    Peer& peer(unsigned n) { return static_cast<Peer&>(*nodes.at(n)); }
};
void large_checkpoint_cold_tail_takeover_and_gc() {
    Cluster c; Instance leader(c.nodes, "root", "a", max_chunk_bytes, std::make_unique<KvFsm>(), &c.clock);
    leader.bootstrap(); leader.campaign();
    Instance follower(c.nodes, "root", "b", max_chunk_bytes, std::make_unique<KvFsm>(), &c.clock);
    leader.propose(encode_set("early", "durable")); leader.heartbeat(); follower.catch_up();
    const auto old = leader.observe()->log_id;
    for (unsigned i = 0; i < 10; ++i) leader.propose(encode_set("key" + std::to_string(i), std::string(1 << 20, 'a' + i)));
    leader.snapshot(); leader.propose(encode_set("late", "tail")); leader.heartbeat();
    for (unsigned i = 0; i < 64; ++i) leader.collect_garbage(16);
    for (const auto& n : c.nodes) unit::expect<NotFound>([&] { n->read(old); });
    follower.catch_up(); check(follower.status().last_applied == 12 && follower.get("late") == "tail", "lagging follower could not cross collected WAL");
    for (unsigned i = 0; i < 10; ++i) check(follower.get("key" + std::to_string(i)) == std::string(1 << 20, 'a' + i), "segmented restore lost a value");
    auto next = follower.campaign(); check(next.recovery.checkpoint_data.size() > max_chunk_bytes, "test did not restore a large checkpoint");
    follower.propose(encode_set("new", "term")); follower.heartbeat();
    for (unsigned i = 0; i < 128; ++i) follower.collect_garbage(16);
    Instance cold(c.nodes, "root", "c", max_chunk_bytes, std::make_unique<KvFsm>(), &c.clock);
    cold.catch_up(); check(cold.get("early") == "durable" && cold.get("new") == "term", "generation GC broke cold recovery");
    cold.campaign(); check(cold.get("key9") == std::string(1 << 20, 'j'), "takeover after GC lost checkpoint");
}
void failed_publication_keeps_committed_wal() {
    Cluster c; Instance leader(c.nodes, "root", "a", 65536, std::make_unique<KvFsm>(), &c.clock);
    leader.bootstrap(); leader.campaign();
    for (unsigned i = 0; i < 5; ++i) leader.propose(encode_set(std::to_string(i), std::string(30000, 'x')));
    const auto old = leader.observe()->log_id;
    for (unsigned i = 0; i < 3; ++i) c.peer(i).on_write = [](const auto&, std::string_view b) {
        if (b.size() >= 5 && b.substr(0, 4) == "FJM1" && static_cast<unsigned char>(b[4]) == 15) throw Unavailable("publication failure");
    };
    unit::expect<Unavailable>([&] { leader.snapshot(); });
    for (unsigned i = 0; i < 5; ++i) { c.peer(i).on_write = {}; check(!c.peer(i).read(old).data.empty(), "unpublished snapshot collected WAL"); }
    Instance next(c.nodes, "root", "b", 65536, std::make_unique<KvFsm>(), &c.clock);
    next.campaign(); check(next.status().last_applied == 5 && next.get("4") == std::string(30000, 'x'), "failed checkpoint lost committed data");
    for (unsigned i = 0; i < 64; ++i) next.collect_garbage(16);
}
void checkpoint_stream_renews_lease_between_parts() {
    Cluster c; Instance leader(c.nodes, "root", "a", 65536, std::make_unique<KvFsm>(), &c.clock);
    leader.bootstrap(); leader.campaign();
    for (unsigned i = 0; i < 12; ++i) leader.propose(encode_set(std::to_string(i), std::string(16000, 'z')));
    unsigned heartbeats = 0, parts = 0;
    c.peer(0).on_write = [&](const auto&, std::string_view bytes) {
        if (bytes.size() < 5 || bytes.substr(0, 4) != "FJM1") return;
        if (static_cast<unsigned char>(bytes[4]) == 5) { ++parts; c.clock.advance(std::chrono::milliseconds(120)); }
        if (static_cast<unsigned char>(bytes[4]) == static_cast<unsigned>(JournalOperation::HeartbeatV2)) ++heartbeats;
    };
    leader.snapshot(); c.peer(0).on_write = {};
    check(parts >= 3 && heartbeats >= parts, "long checkpoint starved heartbeat renewal");
    (void)leader.check_read_lease();
    Instance follower(c.nodes, "root", "b", 65536, std::make_unique<KvFsm>(), &c.clock);
    follower.catch_up(); check(follower.get("11") == std::string(16000, 'z'), "maintenance heartbeat changed snapshot state");
}

void empty_checkpoint_and_retirement_restart() {
    Cluster c; Instance leader(c.nodes, "root", "a", 4096, std::make_unique<KvFsm>(), &c.clock);
    leader.bootstrap(); leader.campaign();
    check(!leader.checkpoint_due(), "idle empty generation requested unnecessary checkpoints");
    leader.snapshot(); check(!leader.checkpoint_due(), "checkpoint did not reset its maintenance watermark");
    Instance next(c.nodes, "root", "b", 4096, std::make_unique<KvFsm>(), &c.clock);
    next.catch_up(); next.campaign(); check(next.status().last_applied == 0, "LSN0 checkpoint restore");
    Directory d; const std::string id = "old-log";
    {
        FileReplica file(d.path); file.create_journal(id, 1024); file.write(id, 0, "FJM1payload"); file.retire_journal(id);
        unit::expect<NotFound>([&] { file.head(id); });
        unit::expect<Conflict>([&] { file.create_journal(id, 1024); });
        check(file.collect_trash(0, 16) == 0 && std::filesystem::exists(d.path / (id + ".trash")), "trash deleted before 24h");
    }
    {
        FileReplica file(d.path); const auto items = file.inventory(chunkstore::metaspace::pg(id), "", 16);
        check(items.size() == 1 && items.front().retired, "retirement missing after restart");
        unit::expect<Conflict>([&] { file.install_journal(id, 1024, "FJM1payload"); });
        check(file.collect_trash(UINT64_MAX, 16) == 1 && !std::filesystem::exists(d.path / (id + ".trash")), "expired trash not removed");
        file.create_paxos("root", 1024); unit::expect<Conflict>([&] { file.retire_journal("root"); });
    }
    FileReplica file(d.path); unit::expect<Conflict>([&] { file.create(id, 1024); });
}
}
int main() { return unit::run({{"large checkpoint cold tail takeover GC", large_checkpoint_cold_tail_takeover_and_gc},
    {"failed publication preserves WAL", failed_publication_keeps_committed_wal},
    {"checkpoint stream lease maintenance", checkpoint_stream_renews_lease_between_parts},
    {"empty checkpoint and retirement restart", empty_checkpoint_and_retirement_restart}}); }
