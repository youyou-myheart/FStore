#include "support/chunk_ids.hpp"
#include "fha/fha_instance.hpp"
#include "fha/fha_checkpoint_io.hpp"
#include "common/metaspace.hpp"
#include "support/unit.hpp"
#include "support/lease_clock.hpp"
#include <filesystem>
#include <functional>
#include <unistd.h>
#include <thread>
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
    std::function<void(const std::string&)> on_read;
    std::function<std::unique_ptr<PendingWrite>(const std::string&, std::uint64_t, std::string_view)> checkpoint_write;
    explicit Peer(const std::filesystem::path& p) : file(p) {}
    void available() { if (!online) throw Unavailable("offline"); }
    void create(const std::string& id, std::uint64_t n) override { available(); file.create(id, n); }
    void create_journal(const std::string& id, std::uint64_t n) override { available(); file.create_journal(id, n); }
    void create_paxos(const std::string& id, std::uint64_t n) override { available(); file.create_paxos(id, n); }
    View read(const std::string& id) override { available(); if (on_read) on_read(id); return file.read(id); }
    Head head(const std::string& id) override { available(); return file.head(id); }
    RangeView read_range(const std::string& id, std::uint64_t o, std::uint64_t n) override { available(); return file.read_range(id, o, n); }
    void write(const std::string& id, std::uint64_t o, std::string_view b, bool seal) override {
        available(); if (on_write) on_write(id, b); file.write(id, o, b, seal);
    }
    void retire_journal(const std::string& id) override { available(); file.retire_journal(id); }
    std::unique_ptr<PendingWrite> begin_checkpoint_write(const std::string& id, std::uint64_t offset,
                                                       std::string_view bytes, CompletionSignal& signal) override {
        if (checkpoint_write) return checkpoint_write(id, offset, bytes);
        return Replica::begin_checkpoint_write(id, offset, bytes, signal);
    }
};
struct Cluster {
    Directory directory; test::LeaseClock clock;
    std::vector<std::shared_ptr<Replica>> nodes;
    Cluster() { for (int i = 0; i < 5; ++i) nodes.push_back(std::make_shared<Peer>(directory.path / std::to_string(i))); }
    Peer& peer(unsigned n) { return static_cast<Peer&>(*nodes.at(n)); }
};
void recovery_failure_diagnostics() {
    Cluster c; Instance node(c.nodes, chunkstore::metaspace::root(1), "node", max_chunk_bytes, std::make_unique<KvFsm>(), &c.clock);
    node.bootstrap(); RecoveryProgress observed;
    node.configure_recovery_observer([&](const auto& value) { observed = value; });
    for (unsigned i = 0; i < 5; ++i) c.peer(i).online = false;
    unit::expect<Unavailable>([&] { node.campaign(); });
    check(observed.phase == RecoveryPhase::Failed && observed.attempts == 1 && observed.last_error[0], "failed recovery lacks an independent diagnostic");
    for (unsigned i = 0; i < 5; ++i) c.peer(i).online = true;
    node.campaign();
    check(observed.phase == RecoveryPhase::Complete && observed.attempts == 2 && !observed.last_error[0], "successful retry retained stale failure");
}
void large_checkpoint_cold_tail_takeover_and_gc() {
    Cluster c; Instance leader(c.nodes, chunkstore::metaspace::root(1), "a", max_chunk_bytes, std::make_unique<KvFsm>(), &c.clock);
    leader.bootstrap(); leader.campaign();
    Instance follower(c.nodes, chunkstore::metaspace::root(1), "b", max_chunk_bytes, std::make_unique<KvFsm>(), &c.clock);
    leader.propose(encode_set("early", "durable")); leader.heartbeat(); follower.catch_up();
    const auto old = leader.observe()->log_id;
    for (unsigned i = 0; i < 10; ++i) leader.propose(encode_set("key" + std::to_string(i), std::string(1 << 20, 'a' + i)));
    leader.snapshot(); leader.propose(encode_set("late", "tail")); leader.heartbeat();
    for (unsigned i = 0; i < 64; ++i) leader.collect_garbage(16);
    for (const auto& n : c.nodes) unit::expect<NotFound>([&] { n->read(old); });
    follower.catch_up(); check(follower.status().last_applied == 12 && follower.get("late") == "tail", "lagging follower could not cross collected WAL");
    for (unsigned i = 0; i < 10; ++i) check(follower.get("key" + std::to_string(i)) == std::string(1 << 20, 'a' + i), "segmented restore lost a value");
    const auto tail = ShardJournal::tail(c.nodes, leader.status().manifest_id, nullptr, true);
    check(tail.checkpoint_data.empty() && tail.checkpoint_source && tail.last_lsn == 12,
          "membership helper tail buffered the entire checkpoint");
    auto next = follower.campaign();
    check(next.recovery.checkpoint_bytes() > max_chunk_bytes && next.recovery.checkpoint_data.empty() &&
          bool(next.recovery.checkpoint_source), "large takeover materialized the serialized checkpoint");
    follower.propose(encode_set("new", "term")); follower.heartbeat();
    for (unsigned i = 0; i < 128; ++i) follower.collect_garbage(16);
    Instance cold(c.nodes, chunkstore::metaspace::root(1), "c", max_chunk_bytes, std::make_unique<KvFsm>(), &c.clock);
    cold.catch_up(); check(cold.get("early") == "durable" && cold.get("new") == "term", "generation GC broke cold recovery");
    cold.campaign(); check(cold.get("key9") == std::string(1 << 20, 'j'), "takeover after GC lost checkpoint");
    const auto fenced = ShardJournal::recover(c.nodes, cold.status().manifest_id, true);
    check(fenced.checkpoint_data.empty() && fenced.checkpoint_source && fenced.last_lsn == 13,
          "membership helper recovery buffered the entire checkpoint");
}
void failed_publication_keeps_committed_wal() {
    Cluster c; Instance leader(c.nodes, chunkstore::metaspace::root(1), "a", 65536, std::make_unique<KvFsm>(), &c.clock);
    leader.bootstrap(); leader.campaign();
    for (unsigned i = 0; i < 5; ++i) leader.propose(encode_set(std::to_string(i), std::string(30000, 'x')));
    const auto old = leader.observe()->log_id;
    for (unsigned i = 0; i < 3; ++i) c.peer(i).on_write = [](const auto&, std::string_view b) {
        if (b.size() >= 5 && b.substr(0, 4) == "FJM1" && static_cast<unsigned char>(b[4]) == 15) throw Unavailable("publication failure");
    };
    unit::expect<Unavailable>([&] { leader.snapshot(); });
    for (unsigned i = 0; i < 5; ++i) { c.peer(i).on_write = {}; check(!c.peer(i).read(old).data.empty(), "unpublished snapshot collected WAL"); }
    Instance next(c.nodes, chunkstore::metaspace::root(1), "b", 65536, std::make_unique<KvFsm>(), &c.clock);
    next.campaign(); check(next.status().last_applied == 5 && next.get("4") == std::string(30000, 'x'), "failed checkpoint lost committed data");
    for (unsigned i = 0; i < 64; ++i) next.collect_garbage(16);
}
void checkpoint_stream_renews_lease_between_parts() {
    Cluster c; Instance leader(c.nodes, chunkstore::metaspace::root(1), "a", 65536, std::make_unique<KvFsm>(), &c.clock);
    leader.bootstrap(); leader.campaign();
    for (unsigned i = 0; i < 12; ++i) leader.propose(encode_set(std::to_string(i), std::string(16000, 'z')));
    unsigned heartbeats = 0, parts = 0;
    c.peer(0).on_write = [&](const auto&, std::string_view bytes) {
        if (bytes.size() < 5 || bytes.substr(0, 4) != "FJM1") return;
        if (static_cast<unsigned char>(bytes[4]) == 5) { ++parts; c.clock.advance(std::chrono::milliseconds(120)); }
        if (static_cast<unsigned char>(bytes[4]) == static_cast<unsigned>(JournalOperation::Heartbeat)) ++heartbeats;
    };
    leader.snapshot(); c.peer(0).on_write = {};
    check(parts >= 3 && heartbeats >= parts, "long checkpoint starved heartbeat renewal");
    (void)leader.check_read_lease();
    Instance follower(c.nodes, chunkstore::metaspace::root(1), "b", 65536, std::make_unique<KvFsm>(), &c.clock);
    follower.catch_up(); check(follower.get("11") == std::string(16000, 'z'), "maintenance heartbeat changed snapshot state");
}

void takeover_progress_and_replay_heartbeats() {
    Cluster c; Instance first(c.nodes, chunkstore::metaspace::root(1), "a", 65536, std::make_unique<KvFsm>(), &c.clock);
    first.bootstrap(); first.campaign();
    for (unsigned i = 0; i < 16; ++i) first.propose(encode_set(std::to_string(i), std::string(16000, 'x')));
    first.snapshot();
    bool restoring = false; unsigned heartbeats = 0, copy_events = 0; std::uint64_t activation = 0;
    RecoveryProgress observed;
    Instance next(c.nodes, chunkstore::metaspace::root(1), "b", 65536, std::make_unique<KvFsm>(), &c.clock);
    c.peer(0).on_write = [&](const auto&, std::string_view bytes) {
        if (bytes.size() < 5 || !bytes.starts_with("FJM1")) return;
        if (restoring && static_cast<unsigned char>(bytes[4]) == static_cast<unsigned>(JournalOperation::Heartbeat)) ++heartbeats;
    };
    c.peer(4).on_write = [&](const auto&, std::string_view bytes) {
        if (bytes.size() < 5 || !bytes.starts_with("FJM1") || static_cast<unsigned char>(bytes[4]) != 5) return;
        PaxosRoot root(c.nodes, chunkstore::metaspace::root(1), "observer", 65536); const auto elected = root.observe();
        const auto tail = ShardJournal::observe_tail(c.nodes, elected->manifest_id);
        check(tail.activation_bytes > activation && tail.log_id.empty(), "checkpoint copy did not expose quorum activation progress");
        activation = tail.activation_bytes;
    };
    // Each FSM restore fragment represents substantial reconstruction work.
    next.configure_recovery_observer([&](const RecoveryProgress& progress) {
        observed = progress; restoring = progress.phase == RecoveryPhase::RestoringCheckpoint;
        if (progress.phase == RecoveryPhase::CopyingCheckpoint) ++copy_events;
        if (restoring || progress.phase == RecoveryPhase::CopyingCheckpoint) c.clock.advance(std::chrono::milliseconds(120));
    });
    next.campaign(); c.peer(0).on_write = {}; c.peer(4).on_write = {};
    check(activation && copy_events && heartbeats >= 2 && observed.phase == RecoveryPhase::Complete,
          "slow checkpoint takeover starved progress or recovery heartbeats");
    check(observed.applied_lsn == 16 && observed.checkpoint_bytes == observed.checkpoint_processed,
          "recovery counters did not reach checkpoint boundary");
    (void)next.check_read_lease(); check(next.get("15") == std::string(16000, 'x'), "takeover skipped FSM restore");
    next.configure_recovery_observer([](const auto&) { throw std::runtime_error("broken diagnostics consumer"); });
    next.campaign(); check(next.get("0").has_value(), "diagnostics failure changed consensus result");
}

void gc_counts_incomplete_retirement_and_retry() {
    Cluster c; Instance leader(c.nodes, chunkstore::metaspace::root(1), "a", 4096, std::make_unique<KvFsm>(), &c.clock);
    leader.bootstrap(); leader.campaign(); leader.propose(encode_set("key", "kept")); leader.snapshot();
    c.peer(4).online = false;
    leader.collect_garbage(16);
    const auto waiting = leader.status().journal;
    check(waiting.gc_pending && waiting.gc_retries && !waiting.gc_retired, "partial retirement was counted complete");
    c.peer(4).online = true;
    for (unsigned i = 0; i < 16; ++i) leader.collect_garbage(16);
    const auto done = leader.status().journal;
    check(!done.gc_pending && done.gc_retired && done.gc_attempts > waiting.gc_attempts, "GC did not retry the returning position");
    check(leader.get("key") == "kept", "GC retired current checkpoint data");
}

void recovery_progress_coalesces_replay_updates() {
    Cluster c; Instance leader(c.nodes, chunkstore::metaspace::root(1), "a", 65536, std::make_unique<KvFsm>(), &c.clock);
    leader.bootstrap(); leader.campaign();
    for (unsigned i = 0; i < 128; ++i) leader.propose(encode_set(std::to_string(i), "value"));
    leader.heartbeat();
    Instance follower(c.nodes, chunkstore::metaspace::root(1), "b", 65536, std::make_unique<KvFsm>(), &c.clock);
    unsigned notifications = 0; RecoveryProgress observed;
    follower.configure_recovery_observer([&](const RecoveryProgress& progress) { ++notifications; observed = progress; });
    follower.catch_up();
    check(notifications <= 4, "fast replay took a diagnostics lock for every entry");
    check(observed.phase == RecoveryPhase::Complete && observed.replayed_entries == 128 && observed.applied_lsn == 128,
          "coalescing lost final recovery counters");
}

void empty_checkpoint_and_retirement_restart() {
    Cluster c; Instance leader(c.nodes, chunkstore::metaspace::root(1), "a", 4096, std::make_unique<KvFsm>(), &c.clock);
    leader.bootstrap(); leader.campaign();
    check(!leader.checkpoint_due(), "idle empty generation requested unnecessary checkpoints");
    leader.snapshot(); check(!leader.checkpoint_due(), "checkpoint did not reset its maintenance watermark");
    Instance next(c.nodes, chunkstore::metaspace::root(1), "b", 4096, std::make_unique<KvFsm>(), &c.clock);
    next.catch_up(); next.campaign(); check(next.status().last_applied == 0, "LSN0 checkpoint restore");
    Directory d; const auto id = test::part("old-log");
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
        file.create_paxos(chunkstore::metaspace::root(1), 1024); unit::expect<Conflict>([&] { file.retire_journal(chunkstore::metaspace::root(1)); });
    }
    FileReplica file(d.path); unit::expect<Conflict>([&] { file.create(id, 1024); });
}

void bounded_checkpoint_writes_and_partial_failure() {
    Cluster c; Instance leader(c.nodes, chunkstore::metaspace::root(1), "a", max_chunk_bytes, std::make_unique<KvFsm>(), &c.clock);
    leader.bootstrap(); leader.campaign();
    const std::string value(600000, 'x');
    leader.propose(encode_set("large", value));
    unsigned active = 0, peak = 0, writes = 0, heartbeats = 0;
    bool fail = false;
    const auto owner = std::this_thread::get_id();
    // Controlled delayed completion, not a disk latency benchmark. This
    // checks borrowed payload ownership, bounded fanout, lease work and
    // failure after earlier fragments have already reached every replica.
    struct Pending final : PendingWrite {
        std::function<void()> finish_write;
        unsigned& active;
        const std::thread::id owner;
        mutable unsigned polls = 0;
        Pending(std::function<void()> f, unsigned& a, std::thread::id o) : finish_write(std::move(f)), active(a), owner(o) { ++active; }
        ~Pending() override { if (std::this_thread::get_id() != owner) std::terminate(); --active; }
        bool ready() const override { return ++polls >= 3; }
        void finish() override { finish_write(); }
    };
    c.peer(0).on_write = [&](const auto&, std::string_view bytes) {
        if (bytes.size() > 4 && bytes.substr(0, 4) == "FJM1" &&
            static_cast<unsigned char>(bytes[4]) == static_cast<unsigned>(JournalOperation::Heartbeat)) ++heartbeats;
    };
    for (unsigned i = 0; i < 5; ++i) c.peer(i).checkpoint_write = [&, i](const auto& id, auto offset, std::string_view bytes) {
        check(bytes.size() <= CheckpointIo::write_bytes, "snapshot emitted an unbounded write"); ++writes;
        auto pending = std::make_unique<Pending>([&, i, id, offset, bytes] {
            c.clock.advance(std::chrono::milliseconds(30));
            if (fail && offset >= CheckpointIo::write_bytes && i < 3) throw Unavailable("partial snapshot fault");
            c.peer(i).write(id, offset, bytes, false);
        }, active, owner);
        peak = std::max(peak, active); return pending;
    };
    leader.snapshot();
    check(active == 0 && peak == 2 && writes > 5 && heartbeats >= 3, "snapshot failed to drain, bound concurrency or maintain lease");
    leader.propose(encode_set("after", "committed"));
    fail = true;
    unit::expect<Unavailable>([&] { leader.snapshot(); });
    check(active == 0, "failed checkpoint leaked transport or admission ownership");
    for (unsigned i = 0; i < 5; ++i) c.peer(i).checkpoint_write = {};
    Instance recovered(c.nodes, chunkstore::metaspace::root(1), "b", max_chunk_bytes, std::make_unique<KvFsm>(), &c.clock);
    recovered.campaign();
    check(recovered.get("large") == value && recovered.get("after") == "committed", "partial checkpoint replaced committed state");
    recovered.snapshot(); // All admission credits must remain reusable.
}
}
int main() { return unit::run({{"recovery failure and retry diagnostics", recovery_failure_diagnostics}, {"takeover progress and replay heartbeats", takeover_progress_and_replay_heartbeats},
    {"bounded snapshot writes and partial failure", bounded_checkpoint_writes_and_partial_failure},
    {"recovery progress coalesces replay updates", recovery_progress_coalesces_replay_updates},
    {"GC partial retirement and retry counters", gc_counts_incomplete_retirement_and_retry},
    {"large checkpoint cold tail takeover GC", large_checkpoint_cold_tail_takeover_and_gc},
    {"failed publication preserves WAL", failed_publication_keeps_committed_wal},
    {"checkpoint stream lease maintenance", checkpoint_stream_renews_lease_between_parts},
    {"empty checkpoint and retirement restart", empty_checkpoint_and_retirement_restart}}); }
