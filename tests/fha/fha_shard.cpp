#include "support/chunk_ids.hpp"
#include "fha/fha_shard.hpp"
#include "common/metaspace.hpp"
#include "fha/fha_manifest.hpp"
#include <set>
#include "support/unit.hpp"

#include <filesystem>
#include <future>
#include <unistd.h>

using namespace chunkstore::fha;
using unit::check;
namespace {
struct Directory {
    std::filesystem::path path;
    Directory() { char name[] = "/tmp/fha-shard-XXXXXX"; if (!::mkdtemp(name)) throw std::runtime_error("mkdtemp"); path = name; }
    ~Directory() { std::error_code ignored; std::filesystem::remove_all(path, ignored); }
};
class Peer final : public Replica {
public:
    bool available = true;
    std::set<std::string> created;
    explicit Peer(const std::filesystem::path& path) : storage_(path) {}
    void create(const std::string& id, std::uint64_t size) override { online(); storage_.create(id, size); created.insert(id); }
    View read(const std::string& id) override { online(); return storage_.read(id); }
    void write(const std::string& id, std::uint64_t offset, std::string_view data, bool seal) override {
        online(); storage_.write(id, offset, data, seal);
    }
private:
    FileReplica storage_;
    void online() const { if (!available) throw Unavailable("peer offline"); }
};
struct Cluster {
    Directory directory;
    std::vector<std::shared_ptr<Replica>> replicas;
    Cluster() { for (int i = 0; i < 5; ++i) replicas.push_back(std::make_shared<Peer>(directory.path / std::to_string(i))); }
    void online(unsigned i, bool available) { static_cast<Peer&>(*replicas.at(i)).available = available; }
};

void managed_chunk_generations() {
    using chunkstore::ChunkId;
    namespace ms = chunkstore::metaspace;
    Cluster c;
    const auto root = ms::root(ChunkId::max_shard);
    const auto next = ms::transfer_root(root, 1, ms::pg_begin + 42);
    check(root != next && ChunkId::parse(next).shard_id() == ChunkId::max_shard &&
          ms::pg(next) == ms::pg_begin + 42 && ms::transfer_root(next, 2, ms::pg(next)) != next, "Root relocation");
    Shard a(c.replicas, root, "a"), b(c.replicas, root, "b");
    a.bootstrap();
    const auto first = a.campaign();
    check(ChunkId::parse(first.root.manifest_id).local_sequence() == 1, "initial Manifest sequence");
    a.append("one"); a.checkpoint("snap"); a.append("two");
    const auto takeover = b.campaign();
    check(takeover.recovery.checkpoint_data == "snap" && takeover.recovery.last_lsn == 2 &&
          ChunkId::parse(takeover.root.manifest_id).local_sequence() == 2, "managed takeover");
    check(b.append("three") == 3, "managed journal replay");
    const auto& files = static_cast<Peer&>(*c.replicas.front()).created;
    check(files.size() >= 6, "missing managed files");
    for (const auto& file : files) {
        const auto id = ChunkId::parse(file);
        check(ms::encoded(file) && id.shard_id() == ChunkId::max_shard && ms::contains(id.pg()) &&
              ms::pg(file) == id.pg() && id.local_sequence() <= 2, "misplaced FHA file");
    }
    // Same candidate ID must not allow a second proposer to mistake its
    // append for an idempotent retry on an already prepared Manifest.
    const auto duplicate = ChunkId{ChunkId::sequence(7, 1), 255, ms::manifest_bit}.str();
    ShardJournal x(c.replicas, duplicate), y(c.replicas, duplicate);
    x.prepare(""); unit::expect<Error>([&] { y.prepare(""); });
}

void takeover_and_interrupted_activation() {
    Cluster c;
    Shard a(c.replicas, chunkstore::metaspace::root(1), "node-a"), b(c.replicas, chunkstore::metaspace::root(1), "node-b");
    a.bootstrap();
    const auto initial = a.campaign();
    check(initial.root.slot == 0 && initial.recovery.last_lsn == 0, "initial election failed");
    check(a.append("one") == 1 && a.append("two") == 2, "initial LSNs incorrect");
    a.checkpoint("snapshot-at-two");
    check(a.append("three") == 3, "checkpoint changed log sequence");
    const auto takeover = b.campaign();
    check(takeover.root.slot == 1 && takeover.recovery.has_checkpoint && takeover.recovery.checkpoint_lsn == 2 &&
          takeover.recovery.checkpoint_data == "snapshot-at-two" && takeover.recovery.entries.size() == 1 &&
          takeover.recovery.entries.front().lsn == 3 && takeover.recovery.entries.front().data == "three", "takeover lost committed data");
    unit::expect<Error>([&] { a.append("stale-primary"); });
    check(!a.status().leader && b.append("four") == 4, "old primary not fenced or new primary failed");

    // Simulate a winner crashing after publishing its root, before activation.
    PaxosRoot interrupted(c.replicas, chunkstore::metaspace::root(1), "node-c");
    ShardJournal pending(c.replicas, test::manifest("pending-manifest"));
    pending.prepare(takeover.root.manifest_id);
    check(interrupted.propose(2, pending.manifest_id()).manifest_id == pending.manifest_id(), "interrupted election lost");
    // B can still finish before the successor's fence; that success must survive.
    check(b.append("five-before-fence") == 5, "pre-fence append unexpectedly failed");
    Shard d(c.replicas, chunkstore::metaspace::root(1), "node-d");
    const auto recovered = d.campaign();
    check(recovered.root.slot == 3 && recovered.recovery.last_lsn == 5 && recovered.recovery.entries.size() == 3,
          "takeover during takeover dropped predecessor log");
    check(recovered.recovery.entries.back().data == "five-before-fence", "acknowledged pre-fence append was lost");
    unit::expect<Error>([&] { b.append("stale-after-takeover"); });
    check(d.append("six") == 6, "recovered writer did not continue LSN");
}

void quorum_and_owner_thread() {
    Cluster c; Shard a(c.replicas, chunkstore::metaspace::root(1), "node-a");
    a.bootstrap();
    a.campaign(); a.append("before-failure");
    c.online(0, false); c.online(1, false);
    check(a.append("three-voters") == 2, "two failed voters stopped quorum writes");
    Shard b(c.replicas, chunkstore::metaspace::root(1), "node-b");
    check(b.campaign().recovery.last_lsn == 2 && b.append("after-takeover") == 3, "three-voter takeover failed");
    auto foreign = std::async(std::launch::async, [&] { unit::expect<Conflict>([&] { b.status(); }); });
    foreign.get();
    c.online(2, false);
    unit::expect<Error>([&] { b.append("no-quorum"); });
    check(!b.status().leader, "failed quorum kept serving generation");
    c.online(0, true); c.online(1, true); c.online(2, true);
    Shard recovered(c.replicas, chunkstore::metaspace::root(1), "node-c");
    const auto replay = recovered.campaign().recovery;
    check(replay.last_lsn >= 3 && replay.entries.at(2).data == "after-takeover", "rejoining replicas lost committed suffix");
    check(recovered.append("next") == replay.last_lsn + 1, "recovered uncertain append reused LSN");
}

void heartbeat_and_read_only_observation() {
    Cluster c;
    Shard leader(c.replicas, chunkstore::metaspace::root(1), "leader", 1024);
    Shard follower(c.replicas, chunkstore::metaspace::root(1), "follower", 1024);
    leader.bootstrap();
    check(!follower.observe(), "empty root invented progress");
    leader.campaign();
    const auto initial = follower.observe();
    check(initial && !initial->sealed && !initial->log_id.empty(), "missing active LogChunk progress");
    const auto root_before = c.replicas[0]->read(chunkstore::metaspace::root(1)).data;
    for (int i = 0; i < 120; ++i) leader.heartbeat();
    const auto rolled = follower.observe();
    check(rolled && rolled->slot == initial->slot && rolled->manifest_id == initial->manifest_id &&
          rolled->log_sequence > initial->log_sequence && rolled->log_id != initial->log_id,
          "heartbeat rollover did not expose monotonic log identity");
    check(leader.status().last_lsn == 0 && c.replicas[0]->read(chunkstore::metaspace::root(1)).data == root_before,
          "heartbeats changed business LSN or rewrote Paxos root");
    const auto log_before = c.replicas[0]->head(rolled->log_id).length;
    for (int i = 0; i < 5; ++i) follower.observe();
    check(c.replicas[0]->head(rolled->log_id).length == log_before, "follower observation wrote log data");
    leader.append("business");
    const auto next = follower.campaign();
    check(next.recovery.last_lsn == 1 && next.recovery.entries.size() == 1 && next.recovery.entries[0].data == "business",
          "heartbeat records leaked into application replay");
    unit::expect<Error>([&] { leader.heartbeat(); });
    check(!leader.status().leader, "fenced heartbeat retained primary role");
    const auto progress = follower.observe();
    check(progress && progress->slot > initial->slot && progress->manifest_id != initial->manifest_id,
          "new election reused manifest identity");
}
}
int main() {
    return unit::run({{"managed_chunk_generations", managed_chunk_generations},
                      {"takeover_and_interrupted_activation", takeover_and_interrupted_activation},
                      {"quorum_and_owner_thread", quorum_and_owner_thread},
                      {"heartbeat_and_read_only_observation", heartbeat_and_read_only_observation}});
}
