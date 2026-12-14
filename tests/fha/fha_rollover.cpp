#include "support/chunk_ids.hpp"
#include "support/lease_clock.hpp"
#include "fha/fha_instance.hpp"
#include "common/metaspace.hpp"
#include "support/unit.hpp"
#include <unistd.h>
#include <map>
using namespace chunkstore::fha;
namespace {
struct Directory {
    std::filesystem::path path;
    Directory() { char p[] = "/tmp/fha-rollover-XXXXXX"; if (!mkdtemp(p)) throw std::runtime_error("mkdtemp"); path = p; }
    ~Directory() { std::filesystem::remove_all(path); }
};
struct Peer : Replica {
    FileReplica file;
    std::string fail_id;
    bool lose_reply = false, offline = false;
    std::map<std::string, unsigned> writes;
    void available() { if (offline) throw Unavailable("offline"); }
    explicit Peer(const std::filesystem::path& path) : file(path) {}
    void create(const std::string& id, std::uint64_t n) override { available(); file.create(id, n); }
    void create_journal(const std::string& id, std::uint64_t n) override { available(); file.create_journal(id, n); }
    View read(const std::string& id) override { available(); return file.read(id); }
    void write(const std::string& id, std::uint64_t offset, std::string_view bytes, bool seal = false) override {
        ++writes[id]; available();
        if (id == fail_id && !seal) {
            fail_id.clear();
            if (lose_reply) file.write(id, offset, bytes, seal);
            throw Unavailable("one Chunk write failed while the FServer stayed reachable");
        }
        file.write(id, offset, bytes, seal);
    }
};
struct Cluster {
    test::LeaseClock clock;
    Directory dir;
    std::vector<std::shared_ptr<Replica>> replicas;
    std::vector<std::shared_ptr<Peer>> peers;
    Cluster() {
        for (int n = 0; n != 5; ++n) { auto p = std::make_shared<Peer>(dir.path / std::to_string(n)); peers.push_back(p); replicas.push_back(p); }
    }
};
void quorum_rollover() {
    for (const bool lost_reply : {false, true}) {
        Cluster c;
        Instance leader(c.replicas, chunkstore::metaspace::root(1), "leader", 8192, std::make_unique<KvFsm>(), &c.clock);
        leader.bootstrap(); leader.campaign(); const auto old = *leader.observe();
        const auto root = c.peers[0]->file.read(chunkstore::metaspace::root(1)).data;
        for (int n : {3, 4}) { c.peers[n]->fail_id = old.log_id; c.peers[n]->lose_reply = lost_reply; }
        unit::check(leader.propose(encode_set("committed", "retained")) == 1, "quorum success was discarded");
        const auto attempts = c.peers[4]->writes[old.log_id];
        unit::check(leader.propose(encode_set("next", "same-chunk")) == 2, "continuation changed the LSN");
        leader.heartbeat();
        unit::check(leader.observe()->log_id == old.log_id && leader.status().manifest_id == old.manifest_id,
                    "quorum write rolled before reaching size target");
        unit::check(c.peers[4]->writes[old.log_id] == attempts, "failed position was retried on current Chunk");
        std::uint64_t lsn = 2;
        while (leader.observe()->log_id == old.log_id) {
            unit::check(leader.propose(encode_set("fill", std::string(1000, 'x'))) == ++lsn, "rollover LSN gap");
        }
        const auto current = *leader.observe();
        unit::check(current.manifest_id == old.manifest_id && c.peers[0]->file.read(chunkstore::metaspace::root(1)).data == root,
                    "LogChunk rollover caused a Paxos election");
        for (auto& p : c.peers) unit::check(p->file.head(old.log_id).sealed, "old log was not sealed at rollover");
        unit::check(c.peers[4]->file.head(current.log_id).length == c.peers[0]->file.head(current.log_id).length,
                    "new Chunk did not retry previously failed position");
        Instance follower(c.replicas, chunkstore::metaspace::root(1), "follower", 8192, std::make_unique<KvFsm>(), &c.clock);
        follower.catch_up(); unit::check(follower.get("committed") == "retained" && follower.get("next") == "same-chunk",
                                       "follower lost acknowledged data across rollover");
        const auto source = c.peers[0]->file.journal_snapshot(old.log_id);
        for (int n : {3, 4}) c.peers[n]->file.install_journal(old.log_id, source.capacity, source.data);
        for (auto& p : c.peers) unit::check(p->file.read(old.log_id).data == source.data, "old log replica not repaired");
        unit::expect<Conflict>([&] { c.peers[0]->file.journal_snapshot(chunkstore::metaspace::root(1)); });
        unit::expect<NotFound>([&] { c.peers[0]->file.seal_journal(chunkstore::metaspace::root(1)); });
        unit::expect<Conflict>([&] { c.peers[0]->file.install_journal(chunkstore::metaspace::root(1), 8192, source.data); });
        unit::check(!c.peers[0]->file.journal_head(chunkstore::metaspace::root(1)), "Paxos root entered ordinary inventory");
    }
}
void offline_heartbeat_does_not_consume_root() {
    Cluster c; Instance leader(c.replicas, chunkstore::metaspace::root(1), "leader", 8192, std::make_unique<KvFsm>(), &c.clock);
    leader.bootstrap(); leader.campaign(); const auto before = *leader.observe();
    const auto root = c.peers[0]->file.read(chunkstore::metaspace::root(1)).data;
    c.peers[4]->offline = true;
    for (unsigned i = 0; i < 500; ++i) leader.heartbeat();
    unit::check(leader.status().leader && leader.status().manifest_id == before.manifest_id &&
                c.peers[0]->file.read(chunkstore::metaspace::root(1)).data == root, "offline voter caused heartbeat elections");
    unit::check(leader.observe()->log_id != before.log_id, "small configured capacity was overrun");
    c.peers[4]->offline = false;
    Instance follower(c.replicas, chunkstore::metaspace::root(1), "follower", 8192, std::make_unique<KvFsm>(), &c.clock);
    follower.campaign();
    unit::check(follower.propose(encode_set("after", "recovered")) == 1, "heartbeat rollover prevented takeover");
}
void four_mebibytes_and_whole_entry_boundary() {
    Cluster c; ShardJournal journal(c.replicas, test::manifest("manifest")); journal.prepare(); journal.activate();
    const auto original = journal.current_tail();
    c.peers[4]->fail_id = original.log_id;
    const std::string entry(journal_rollover_bytes / 4 - 45, 'x');
    for (unsigned i = 1; i <= 4; ++i) journal.append(i, entry);
    unit::check(journal.current_tail().length == journal_rollover_bytes && journal.current_tail().log_id == original.log_id,
                "did not fill complete entries to exactly 4 MiB");
    journal.heartbeat();
    unit::check(journal.current_tail().log_id != original.log_id && journal.current_tail().length == 45,
                "4 MiB rollover did not put whole heartbeat in new log");
    unit::check(c.peers[0]->file.head(original.log_id).sealed, "full log not sealed");
    unit::check(c.peers[4]->file.head(journal.current_tail().log_id).length == 45, "fresh Chunk kept failed position excluded");
    // An oversized single entry retains the existing capacity contract and is
    // kept whole in its own Chunk. The following append must roll again.
    const std::string oversized(journal_rollover_bytes + 1, 'y');
    journal.append(5, oversized); const auto big = journal.current_tail();
    unit::check(big.length == oversized.size() + 45 && big.log_id != original.log_id, "oversized entry was split or combined");
    journal.append(6, "after");
    unit::check(journal.current_tail().log_id != big.log_id && c.peers[0]->file.head(big.log_id).sealed,
                "oversized standalone entry did not roll on next append");
    const auto recovery = ShardJournal::tail(c.replicas, test::manifest("manifest"));
    unit::check(recovery.last_lsn == 6 && recovery.entries[4].data == oversized, "entry boundary rollover lost data");
}
void reduced_set_still_needs_three_and_recovers() {
    Cluster c; Instance leader(c.replicas, chunkstore::metaspace::root(1), "leader", 8192, std::make_unique<KvFsm>(), &c.clock);
    leader.bootstrap(); leader.campaign(); const auto log = leader.observe()->log_id;
    c.peers[3]->fail_id = log; c.peers[4]->fail_id = log;
    leader.propose(encode_set("committed", "before"));
    // A one-shot write failure now rolls and retries on all five positions.
    // Keep a majority unavailable to exercise genuine loss of quorum.
    c.peers[2]->offline = c.peers[3]->offline = c.peers[4]->offline = true;
    unit::expect<Unavailable>([&] { leader.propose(encode_set("uncertain", "maybe")); });
    unit::check(!leader.status().leader && leader.get("committed") == "before" && !leader.get("uncertain"),
                "2/3 reduced set was treated as quorum or applied prematurely");
    unit::expect<Conflict>([&] { leader.propose(encode_set("forbidden", "write")); });
    for (auto& peer : c.peers) peer->offline = false;
    Instance follower(c.replicas, chunkstore::metaspace::root(1), "follower", 8192, std::make_unique<KvFsm>(), &c.clock);
    follower.campaign();
    unit::check(follower.get("committed") == "before", "takeover lost committed prefix");
}
void repair_guards_and_restart() {
    Directory dir;
    {
        FileReplica file(dir.path);
        file.create_journal(test::part("journal"), 100); file.write(test::part("journal"), 0, "FJM1prefix");
        unit::expect<Conflict>([&] { file.install_journal(test::part("journal"), 100, "FJM1prefix-extra"); });
        unit::check(file.seal_journal(test::part("journal")) == 10 && file.seal_journal(test::part("journal")) == 10, "online journal Seal was not idempotent");
        unit::expect<Conflict>([&] { file.install_journal(test::part("journal"), 100, "FJM1other"); });
        unit::expect<Conflict>([&] { file.install_journal(test::part("journal"), 100, "FJM1"); });
        file.install_journal(test::part("journal"), 100, "FJM1prefix-extra");
        file.create_journal(test::part("empty", 1), 100);
        unit::check(file.seal_journal(test::part("empty", 1)) == 0, "empty typed journal cannot be sealed");
        file.create(test::part("unknown-empty", 2), 100); file.write(test::part("unknown-empty", 2), 0, {}, true);
        unit::expect<Conflict>([&] { file.install_journal(test::part("unknown-empty", 2), 100, "FJM1payload"); });
    }
    FileReplica restarted(dir.path);
    unit::check(restarted.read(test::part("journal")).data == "FJM1prefix-extra" && restarted.head(test::part("journal")).sealed, "journal repair not crash durable");
    const auto page = restarted.journals(chunkstore::metaspace::pg(test::part("journal")), "", 1);
    unit::check(page.size() == 1 && page[0].second.length == 16, "journal inventory not rebuilt on restart");
    unit::check(restarted.journal_head(test::part("empty", 1)).has_value() && restarted.journal_snapshot(test::part("empty", 1)).data.empty(), "empty journal kind was lost on restart");
    unit::check(!restarted.journal_head(test::part("unknown-empty", 2)), "unknown empty acceptor was exposed for repair");
    std::filesystem::remove(dir.path / (test::part("journal") + ".meta"));
    unit::check(!restarted.journal_head(test::part("journal")) && restarted.journals(chunkstore::metaspace::pg(test::part("journal")), "", 1).empty(),
                "live inventory hid a missing journal file behind cached length");
    restarted.install_journal(test::part("journal"), 100, "FJM1prefix-extra");
    unit::check(restarted.journal_snapshot(test::part("journal")).data == "FJM1prefix-extra", "missing journal could not be reinstalled");
}
}
int main() { return unit::run({{"quorum success, lost replies, rollover and repair", quorum_rollover},
    {"offline heartbeat preserves Root", offline_heartbeat_does_not_consume_root},
    {"4 MiB and whole-entry boundaries", four_mebibytes_and_whole_entry_boundary},
    {"reduced set still requires three ACKs", reduced_set_still_needs_three_and_recovers},
    {"immutable prefix guards and restart", repair_guards_and_restart}}); }
