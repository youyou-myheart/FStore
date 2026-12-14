#include "support/chunk_ids.hpp"
#include "fha/fha_instance.hpp"
#include "kv/replicated_kv.hpp"
#include "support/lease_clock.hpp"
#include "support/unit.hpp"
#include "support/paused_replica.hpp"
#include <filesystem>
#include <unistd.h>

using namespace chunkstore;
using namespace chunkstore::fha;
using unit::check;
namespace {
struct Directory {
    std::filesystem::path path;
    Directory() { char p[] = "/tmp/fstore-fha-async-XXXXXX"; if (!mkdtemp(p)) throw std::runtime_error("mkdtemp"); path = p; }
    ~Directory() { std::error_code error; std::filesystem::remove_all(path, error); }
};
using paused_test::Peer;
void quorum_then_apply_on_owner_and_exclusive_mutations() {
    Directory directory; test::LeaseClock clock;
    std::vector<std::shared_ptr<Replica>> replicas;
    for (unsigned i = 0; i < 5; ++i) replicas.push_back(std::make_shared<Peer>(directory.path / std::to_string(i)));
    auto peer = [&](unsigned i) -> Peer& { return static_cast<Peer&>(*replicas[i]); };
    Instance leader(replicas, chunkstore::metaspace::root(1), "leader", max_chunk_bytes, std::make_unique<KvFsm>(), &clock);
    leader.bootstrap(); leader.campaign(); kv::DB db(leader);
    for (unsigned i = 0; i < 5; ++i) peer(i).paused = true;
    auto write = db.PutAsync(std::string("key"), std::string("value"));
    check(!write.ready() && leader.status().last_applied == 0 && !db.GetAsync("key").get(), "write applied before quorum");
    auto other = db.PutAsync("other", "queued");
    check(!other.ready(), "different-row write did not wait asynchronously for its submission turn");
    unit::expect<Conflict>([&] { leader.campaign(); });
    async::poll();
    for (unsigned i = 0; i < 5; ++i) check(peer(i).calls.size() == 1, "ready requests were not grouped into one append");
    peer(0).pending->release(false); peer(1).pending->release(false); async::poll();
    check(!write.ready() && !leader.get_async("key").get(), "minority write became visible");
    peer(2).pending->release(false);
    check(write.get() == 1 && db.GetAsync("key").get() == "value", "quorum success did not apply before completion");
    peer(3).pending->release(false); peer(4).pending->release(false);
    async::poll();
    check(other.get() == 2 && leader.get("other") == "queued", "queued proposal lost LSN order");
    auto failed = db.PutAsync("failed", "not-committed");
    auto same_failed = db.PutAsync("failed", "queued");
    auto other_failed = db.PutAsync("elsewhere", "queued");
    async::poll();
    peer(0).pending->release(false); peer(1).pending->release(false);
    for (unsigned i = 2; i < 5; ++i) { peer(i).pending->release(true); peer(i).unavailable = true; }
    unit::expect<Unavailable>([&] { failed.get(); });
    unit::expect<Conflict>([&] { same_failed.get(); });
    unit::expect<Unavailable>([&] { other_failed.get(); });
    check(!leader.status().leader && leader.status().last_applied == 2 && !leader.get_async("failed").get(), "failed quorum applied or retained primary");
    check(leader.scan_async("", std::nullopt, 10).get().entries.size() == 2, "async scan lost committed FSM");
    for (unsigned i = 0; i < 5; ++i) { peer(i).paused = false; peer(i).unavailable = false; }
    leader.campaign();
    check(db.PutAsync("failed", "recovered").get() >= 3 && leader.get("failed") == "recovered",
          "failed proposal left row/submission lock held after campaign");
}

void sixteen_batches_single_tail_waits_for_explicit_commit() {
    Directory directory; test::LeaseClock clock;
    std::vector<std::shared_ptr<Replica>> replicas;
    for (unsigned i = 0; i < 5; ++i) replicas.push_back(std::make_shared<Peer>(directory.path / std::to_string(i)));
    auto peer = [&](unsigned i) -> Peer& { return static_cast<Peer&>(*replicas[i]); };
    Instance leader(replicas, chunkstore::metaspace::root(1), "leader", max_chunk_bytes, std::make_unique<KvFsm>(), &clock);
    leader.bootstrap(); leader.campaign(); kv::DB db(leader);
    for (unsigned i = 0; i < 5; ++i) peer(i).paused = true;
    std::vector<async::Task<std::uint64_t>> writes; writes.reserve(2048);
    for (unsigned i = 0; i < 2048; ++i) writes.push_back(db.PutAsync("key-" + std::to_string(i), "value"));
    struct Drain {
        std::vector<std::shared_ptr<Replica>>& replicas;
        ~Drain() {
            for (auto& replica : replicas) {
                auto& p = static_cast<Peer&>(*replica); p.paused = false;
                for (auto* c : p.calls) if (!c->done) c->release(false);
            }
        }
    } drain{replicas};
    async::poll();
    const auto manifest = leader.status().manifest_id;
    const auto log = peer(0).calls.front()->id;
    for (unsigned i = 0; i < 5; ++i) {
        check(peer(i).calls.size() == 16, "did not launch 16 batches before any completion");
        std::uint64_t offset = peer(i).disk.head(log).length;
        for (const auto* c : peer(i).calls) {
            check(c->offset == offset, "pipeline reserved overlapping or discontinuous offsets");
            offset += c->data.size();
            std::size_t at = 0; unsigned records = 0;
            while (at < c->data.size()) {
                check(c->data.compare(at, 4, "FJM1") == 0, "batch lost record framing");
                std::uint32_t size = 0;
                for (unsigned b = 0; b < 4; ++b) size = (size << 8) | static_cast<unsigned char>(c->data[at + 5 + b]);
                at += 13 + size; ++records;
            }
            check(at == c->data.size() && records == 128, "batch did not contain exactly 128 queued commands");
        }
    }
    // Persist all replicas but withhold ACK delivery: a single reader must not
    // infer commitment from a long file, the next LSN, or a complete batch.
    for (unsigned i = 0; i < 5; ++i) for (auto* c : peer(i).calls) c->release(false, false);
    TailCursor cursor; Tail progress;
    unit::expect<std::invalid_argument>([&] {
        ShardJournal::tail_incremental({replicas[0], replicas[0], replicas[0]}, manifest, cursor, 0);
    });
    auto pending = ShardJournal::tail_incremental(replicas, manifest, cursor, 0, &progress);
    check(pending.entries.empty() && pending.last_lsn == 0, "single-replica tail applied unadvertised writes");
    check(!cursor.logs.at(log).pending.empty(), "uncommitted records were not buffered");
    for (unsigned i = 0; i < 5; ++i) check(peer(i).range_reads[log] == (i == 0 ? 1U : 0U), "normal tail read more than one log replica");
    for (int batch = 15; batch >= 0; --batch) for (unsigned i = 0; i < 5; ++i) peer(i).calls[batch]->signal.notify();
    async::poll();
    for (unsigned i = 0; i < writes.size(); ++i) check(writes[i].get() == i + 1, "out-of-order ACKs changed apply order");
    check(leader.status().last_applied == 2048, "leader did not apply the full quorum prefix");
    pending = ShardJournal::tail_incremental(replicas, manifest, cursor, 0, &progress);
    check(pending.entries.empty(), "follower committed without a published watermark");
    peer(0).paused = false;
    auto uncertain = db.PutAsync("uncertain", "minority-only"); Drain uncertain_drain{replicas}; async::poll();
    const auto committed = ShardJournal::tail_incremental(replicas, manifest, cursor, 0, &progress);
    check(committed.last_lsn == 2048 && committed.entries.size() == 2048, "commit watermark did not release the buffered prefix");
    check(cursor.logs.at(log).pending.size() == 45 + encode_set("uncertain", "minority-only").size(),
          "buffer did not retain only the uncommitted watermark carrier");
    for (unsigned i = 1; i < 5; ++i) { peer(i).pending->release(true); peer(i).unavailable = true; }
    unit::expect<Unavailable>([&] { uncertain.get(); });
    check(!leader.get("uncertain") && leader.status().last_applied == 2048, "minority carrier reached the FSM");
    for (unsigned i = 0; i < 5; ++i) check(peer(i).range_reads[log] == (i == 0 ? 3U : 0U), "healthy tail unnecessarily changed log replicas");
}

void queued_batch_owns_input_and_releases_on_encoding_error() {
    Directory directory; test::LeaseClock clock;
    std::vector<std::shared_ptr<Replica>> replicas;
    for (unsigned i = 0; i < 5; ++i) replicas.push_back(std::make_shared<Peer>(directory.path / std::to_string(i)));
    Instance leader(replicas, chunkstore::metaspace::root(1), "leader", max_chunk_bytes, std::make_unique<KvFsm>(), &clock);
    leader.bootstrap(); leader.campaign(); kv::DB db(leader);
    for (auto& p : replicas) static_cast<Peer&>(*p).paused = true;
    auto first = db.PutAsync("a", "first");
    kv::WriteBatch batch; batch.Put("b", "second"); batch.Put("a", "second");
    auto second = db.WriteAsync(batch);
    batch.Clear(); batch.Put("a", "wrong"); // Caller may reuse or destroy it immediately.
    auto removed = db.DeleteAsync("a");
    kv::WriteBatch bad; bad.Put("a", "placeholder");
    auto failed = db.WriteStampedAsync(bad, "a", [](std::uint64_t) -> std::string { throw std::invalid_argument("encoder failure"); });
    auto last = db.PutAsync("a", "last");
    unsigned rounds = 0;
    while (!last.ready()) {
        check(++rounds < 30, "queued batch stalled");
        for (auto& p : replicas) { auto* call = static_cast<Peer&>(*p).pending; if (call && !call->done) call->release(false); }
        async::poll();
    }
    check(first.get() == 1 && second.get() == 2 && removed.get() == 3 && last.get() == 4, "same-row batches lost FIFO order");
    unit::expect<std::invalid_argument>([&] { failed.get(); });
    check(db.Get("a") == "last" && db.Get("b") == "second", "queued batch borrowed caller input or failed operation mutated FSM");
}
void journal_controls_require_drained_pipeline() {
    Directory directory;
    std::vector<std::shared_ptr<Replica>> replicas;
    for (unsigned i = 0; i < 5; ++i) replicas.push_back(std::make_shared<Peer>(directory.path / std::to_string(i)));
    ShardJournal journal(replicas, test::manifest("controls")); journal.prepare(); journal.activate();
    for (auto& p : replicas) static_cast<Peer&>(*p).paused = true;
    auto write = journal.append_async(1, "pending");
    struct Drain {
        std::vector<std::shared_ptr<Replica>>& replicas;
        ~Drain() { for (auto& r : replicas) {
            auto& p = static_cast<Peer&>(*r); p.paused = false;
            for (auto* c : p.calls) if (!c->done) c->release(false);
        } }
    } drain{replicas};
    unit::expect<Conflict>([&] { journal.heartbeat(); });
    unit::expect<Conflict>([&] { journal.checkpoint(0, "snapshot"); });
    for (auto& r : replicas) {
        auto& p = static_cast<Peer&>(*r); p.paused = false;
        for (auto* c : p.calls) if (!c->done) c->release(false);
    }
    write.get(); journal.heartbeat(); journal.append(2, "next"); journal.heartbeat();
    TailCursor cursor;
    const auto result = ShardJournal::tail_incremental(replicas, test::manifest("controls"), cursor, 0);
    check(result.last_lsn == 2 && result.entries.size() == 2,
          "rejected overlapping control poisoned the pipeline or lost a write");
}

void failed_pipeline_replays_same_lsn_once_in_successor() {
    for (const unsigned failed_batch : {0u, 8u}) {
    Directory directory; test::LeaseClock clock;
    std::vector<std::shared_ptr<Replica>> replicas;
    for (unsigned i = 0; i < 5; ++i) replicas.push_back(std::make_shared<Peer>(directory.path / std::to_string(i)));
    auto peer = [&](unsigned i) -> Peer& { return static_cast<Peer&>(*replicas[i]); };
    Instance leader(replicas, chunkstore::metaspace::root(1), "leader", max_chunk_bytes, std::make_unique<KvFsm>(), &clock);
    leader.bootstrap(); leader.campaign(); kv::DB db(leader); db.Put("before", "durable");
    const auto manifest = leader.status().manifest_id;
    for (unsigned i = 0; i < 5; ++i) peer(i).paused = true;
    std::vector<async::Task<std::uint64_t>> writes;
    for (unsigned i = 0; i < 2048; ++i) writes.push_back(db.PutAsync("retry-" + std::to_string(i), "value"));
    struct Drain {
        std::vector<std::shared_ptr<Replica>>& replicas;
        ~Drain() { for (auto& r : replicas) {
            auto& p = static_cast<Peer&>(*r); p.paused = false;
            for (auto* call : p.calls) if (!call->done) call->release(false);
        } }
    } drain{replicas};
    async::poll();
    const auto old_log = peer(0).calls.front()->id;
    for (unsigned i = 0; i < 5; ++i) {
        check(peer(i).calls.size() == 16, "retry fixture did not fill the pipeline");
        for (auto* call : peer(i).calls) call->release(false, false);
        // Data is actually durable, but three ACKs for the selected batch are
        // lost. Later batches have succeeded out of order on every replica.
        if (i >= 2) peer(i).calls[failed_batch]->failed = true;
    }
    TailCursor cursor;
    auto result = ShardJournal::tail_incremental(replicas, manifest, cursor, 1);
    check(result.entries.empty() && !cursor.logs.at(old_log).pending.empty(), "follower prematurely applied uncertain old tail");
    for (unsigned i = 0; i < 5; ++i) {
        peer(i).paused = false;
        for (auto it = peer(i).calls.rbegin(); it != peer(i).calls.rend(); ++it) (*it)->signal.notify();
    }
    check(writes.front().get() == 2, "first batch changed its user LSN");
    auto during_replay = db.PutAsync("during-replay", "new");
    for (unsigned i = 1; i < writes.size(); ++i) check(writes[i].get() == i + 2, "retry lost or duplicated an assigned LSN");
    check(during_replay.get() == 2050, "new admission overtook the replayed prefix");
    check(leader.status().leader && leader.status().manifest_id == manifest && leader.status().last_applied == 2050,
          "ordinary log failure unnecessarily changed leader or skipped apply");
    for (unsigned i = 0; i < 5; ++i) check(peer(i).disk.head(old_log).sealed, "failed log remained writable");
    leader.heartbeat();
    result = ShardJournal::tail_incremental(replicas, manifest, cursor, 1);
    check(result.last_lsn == 2050 && result.entries.size() == 2049, "follower applied old uncertain bytes twice or lost replay");
    const auto recovered = ShardJournal::recover(replicas, manifest);
    check(recovered.last_lsn == 2050 && recovered.entries.size() == 2050, "restart duplicated old and replayed records");
    for (unsigned i = 0; i < recovered.entries.size(); ++i) check(recovered.entries[i].lsn == i + 1, "recovered sequence has a hole");
    }
}
}
int main() { return unit::run({{"quorum_then_apply_on_owner_and_exclusive_mutations", quorum_then_apply_on_owner_and_exclusive_mutations},
    {"16 batches, reordered ACKs and one-replica commit tail", sixteen_batches_single_tail_waits_for_explicit_commit},
    {"journal controls drain pipeline", journal_controls_require_drained_pipeline},
    {"failed 16-batch pipeline replays once", failed_pipeline_replays_same_lsn_once_in_successor},
    {"queued batch input, delete and encoding failure", queued_batch_owns_input_and_releases_on_encoding_error}}); }
