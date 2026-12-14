#include "support/chunk_ids.hpp"
#include "fha/fha_instance.hpp"
#include "fha/fha_local_checkpoint.hpp"
#include "support/unit.hpp"
#include "support/lease_clock.hpp"
#include <butil/crc32c.h>
#include <filesystem>
#include <fstream>
#include <functional>
#include <map>
#include <unistd.h>

using namespace chunkstore::fha;
using unit::check;
namespace {
unsigned kind(std::string_view b) { return b.size() >= 13 && b.starts_with("FJM1") ? static_cast<unsigned char>(b[4]) : 0; }
unsigned number(JournalOperation op) { return static_cast<unsigned>(op); }
struct Peer : Replica {
    bool online = true;
    std::map<std::string, View> chunks;
    std::function<void(const std::string&, std::string_view)> before_write;
    std::function<void(const std::string&, View&)> on_read;
    void available() { if (!online) throw Unavailable("offline"); }
    void create(const std::string& id, std::uint64_t n) override {
        available(); const auto [it, added] = chunks.emplace(id, View{n, false, {}});
        if (!added && it->second.capacity != n) throw Conflict("capacity");
    }
    View read(const std::string& id) override {
        available(); if (!chunks.contains(id)) throw NotFound("missing");
        auto v = chunks.at(id); if (on_read) on_read(id, v); return v;
    }
    Head head(const std::string& id) override { auto v = read(id); return {v.capacity, v.sealed, v.data.size()}; }
    void write(const std::string& id, std::uint64_t offset, std::string_view b, bool seal) override {
        available(); if (before_write) before_write(id, b);
        auto& v = chunks.at(id);
        if (offset < v.data.size() && std::string_view(v.data).substr(offset, b.size()) == b && (!seal || v.sealed)) return;
        if (v.sealed || offset != v.data.size() || b.size() > v.capacity - offset) throw Conflict("CAS");
        v.data += b; v.sealed = seal;
    }
};
struct Cluster {
    test::LeaseClock clock;
    std::vector<std::shared_ptr<Replica>> nodes;
    Cluster() { for (int i = 0; i < 5; ++i) nodes.push_back(std::make_shared<Peer>()); }
    Peer& peer(unsigned i) { return static_cast<Peer&>(*nodes.at(i)); }
};
struct Spy : Fsm {
    KvFsm kv;
    mutable std::vector<std::uint64_t> snapshots;
    std::function<void()> on_snapshot;
    bool corrupt = false;
    void validate(std::string_view b) const override { kv.validate(b); }
    void apply(std::uint64_t n, std::string_view b) override { kv.apply(n, b); }
    void restore(std::uint64_t n, std::string_view b) override { kv.restore(n, b); }
    std::uint64_t last_applied() const override { return kv.last_applied(); }
    std::string snapshot() const override {
        snapshots.push_back(kv.last_applied()); if (on_snapshot) on_snapshot();
        auto b = kv.snapshot(); if (corrupt) b.back() ^= 1; return b;
    }
};
struct Directory {
    std::filesystem::path path;
    Directory() { char p[] = "/tmp/fha-control-XXXXXX"; if (!mkdtemp(p)) throw std::runtime_error("mkdtemp"); path = p; }
    ~Directory() { std::error_code ec; std::filesystem::remove_all(path, ec); }
};
std::string contents(const std::filesystem::path& p) { std::ifstream in(p, std::ios::binary); return {std::istreambuf_iterator<char>(in), {}}; }
std::size_t before_kind(std::string_view b, JournalOperation wanted) {
    for (std::size_t at = 0; at < b.size();) {
        if (kind(b.substr(at)) == number(wanted)) return at;
        std::uint32_t n = 0; for (unsigned i = 5; i < 9; ++i) n = n * 256 + static_cast<unsigned char>(b.at(at + i));
        at += 13 + n;
    }
    throw std::runtime_error("missing record");
}
void format_roundtrip_and_rejection() {
    ControlCommand c; c.id = "checkpoint-zero"; c.at_lsn = 0;
    check(decode_control(encode_control(c)) == c, "LSN zero was confused with immediate");
    c.type = ControlType::TransferLeader; c.at_lsn.reset(); c.target = "node-b";
    check(decode_control(encode_control(c)) == c, "immediate transfer round trip");
    auto b = encode_control(c); b[5] = 2; unit::expect<Corrupt>([&] { decode_control(b); });
    b = encode_control(c); b[4] = 99; unit::expect<Corrupt>([&] { decode_control(b); });
    b = encode_control(c); b.pop_back(); unit::expect<Corrupt>([&] { decode_control(b); });
    b = encode_control(c) + "extra"; unit::expect<Corrupt>([&] { decode_control(b); });
    c.at_lsn = 1; unit::expect<std::invalid_argument>([&] { encode_control(c); });
}
void exact_boundary_and_local_snapshots() {
    Cluster c; Directory d;
    auto a = std::make_unique<Spy>(), b = std::make_unique<Spy>(); auto* first = a.get(); auto* second = b.get();
    Instance leader(c.nodes, chunkstore::metaspace::root(1), "a", 65536, std::move(a), &c.clock);
    Instance follower(c.nodes, chunkstore::metaspace::root(1), "b", 65536, std::move(b), &c.clock);
    leader.configure_local_checkpoints(d.path / "a"); follower.configure_local_checkpoints(d.path / "b");
    leader.bootstrap(); leader.campaign(); leader.propose(encode_set("key", "one")); leader.heartbeat(); follower.catch_up();
    leader.propose(encode_set("key", "two"));
    const auto manifest = leader.status().manifest_id;
    // Fetch the control before the leader's snapshot publication. This exercises
    // follower snapshot generation from its own applied commands, not a restore.
    first->on_snapshot = [&] { follower.catch_up(); check(follower.status().local_checkpoint_lsn == 2, "pending command did not execute at N"); };
    leader.snapshot(); first->on_snapshot = {};
    leader.propose(encode_set("key", "three")); leader.heartbeat(); follower.catch_up();
    check(first->snapshots == std::vector<std::uint64_t>{2} && second->snapshots == std::vector<std::uint64_t>{2}, "snapshot crossed apply boundary or ran twice");
    check(first->kv.get("key") == "three" && second->kv.get("key") == "three", "post-checkpoint apply lost data");
    check(leader.status().local_checkpoint_crc == follower.status().local_checkpoint_crc &&
          leader.status().local_checkpoint_bytes == follower.status().local_checkpoint_bytes, "same-LSN digests differ");
    check(contents(d.path / "a/checkpoint.current") == contents(d.path / "b/checkpoint.current"), "local checkpoint files differ");
    const auto commands = ShardJournal::controls(c.nodes, manifest);
    check(commands.size() == 1 && commands[0].at_lsn == 2 && commands[0].digest, "Manifest omitted control or result digest");
    follower.catch_up(); check(second->snapshots.size() == 1, "poll repeated control");
    auto restart_fsm = std::make_unique<Spy>(); auto* restarted = restart_fsm.get();
    Instance restart(c.nodes, chunkstore::metaspace::root(1), "c", 65536, std::move(restart_fsm), &c.clock);
    restart.configure_local_checkpoints(d.path / "b"); restart.catch_up();
    check(restarted->snapshots == std::vector<std::uint64_t>{2} && restarted->kv.get("key") == "three", "restart did not reconstruct control boundary");
    leader.step_down(); leader.catch_up();
    check(first->snapshots == std::vector<std::uint64_t>{2} && first->last_applied() == 3,
          "demoted leader forgot its completed checkpoint and crossed an old barrier");
}
void batch_tail_stops_before_next_apply() {
    Cluster c; auto b = std::make_unique<Spy>(); auto* spy = b.get();
    Instance leader(c.nodes, chunkstore::metaspace::root(1), "a", 65536, std::make_unique<KvFsm>(), &c.clock);
    Instance follower(c.nodes, chunkstore::metaspace::root(1), "b", 65536, std::move(b), &c.clock);
    leader.bootstrap(); leader.campaign(); leader.propose(encode_set("key", "one")); leader.heartbeat(); follower.catch_up();
    leader.propose(encode_set("key", "two")); leader.snapshot(); leader.propose(encode_set("key", "three")); leader.heartbeat();
    const auto manifest = leader.status().manifest_id;
    // A reader sampled Manifest while the snapshot was being generated, then
    // reads Log after the writer resumed. It must execute N before apply N+1.
    const auto boundary = before_kind(c.peer(0).chunks.at(manifest).data, JournalOperation::StagingRef);
    for (unsigned i = 0; i < 5; ++i) c.peer(i).on_read = [=](const auto& id, View& v) { if (id == manifest) v.data.resize(boundary); };
    follower.catch_up();
    check(spy->snapshots == std::vector<std::uint64_t>{2} && spy->last_applied() == 3, "batch apply skipped exact-LSN command");
    for (unsigned i = 0; i < 5; ++i) c.peer(i).on_read = {};
    follower.catch_up(); check(spy->snapshots.size() == 1, "digest publication repeated snapshot");
}
void checkpoint_checksum_mismatch_fails_closed() {
    Cluster c; auto a = std::make_unique<Spy>(), b = std::make_unique<Spy>(); auto* primary = a.get(); auto* standby = b.get();
    Instance leader(c.nodes, chunkstore::metaspace::root(1), "a", 65536, std::move(a), &c.clock);
    Instance follower(c.nodes, chunkstore::metaspace::root(1), "b", 65536, std::move(b), &c.clock);
    leader.bootstrap(); leader.campaign(); leader.propose(encode_set("key", "v")); follower.catch_up();
    standby->corrupt = true;
    primary->on_snapshot = [&] { follower.catch_up(); };
    leader.snapshot(); primary->on_snapshot = {};
    unit::expect<Corrupt>([&] { follower.catch_up(); });
    unit::expect<Unavailable>([&] { follower.get("key"); });
    standby->corrupt = false;
    // An already recorded mismatching snapshot requires a fresh instance: do
    // not silently replace the diagnostic evidence with the leader's bytes.
    unit::expect<Corrupt>([&] { follower.catch_up(); });
}
void interrupted_checkpoint_replays_request() {
    Cluster c; auto a = std::make_unique<Spy>(); auto* primary = a.get();
    Instance leader(c.nodes, chunkstore::metaspace::root(1), "a", 65536, std::move(a), &c.clock);
    leader.bootstrap(); leader.campaign(); leader.propose(encode_set("keep", "committed"));
    primary->on_snapshot = [] { throw Unavailable("snapshot producer crashed"); };
    unit::expect<Unavailable>([&] { leader.snapshot(); }); check(!leader.status().leader, "failed snapshot retained writer");
    auto b = std::make_unique<Spy>(); auto* spy = b.get();
    Instance follower(c.nodes, chunkstore::metaspace::root(1), "b", 65536, std::move(b), &c.clock);
    follower.catch_up(); check(spy->snapshots == std::vector<std::uint64_t>{1} && spy->kv.get("keep") == "committed", "unfinished checkpoint command disappeared");
    follower.campaign(); check(follower.propose(encode_set("after", "v")) == 2, "snapshot failure blocked takeover");
    auto cold_fsm = std::make_unique<Spy>(); auto* cold = cold_fsm.get();
    Instance restart(c.nodes, chunkstore::metaspace::root(1), "c", 65536, std::move(cold_fsm), &c.clock);
    follower.heartbeat(); restart.catch_up();
    check(cold->snapshots == std::vector<std::uint64_t>{1} && cold->last_applied() == 2,
          "new generation lost unfinished checkpoint before its cold follower applied N+1");
    follower.campaign(); restart.catch_up();
    check(cold->snapshots == std::vector<std::uint64_t>{1} && cold->last_applied() == 2,
          "warm follower lost its completed checkpoint receipt across a second generation");
}
void minority_control_and_changed_quorum_certificate() {
    for (const auto rejected : {JournalOperation::Control, JournalOperation::ControlCommitted}) {
        Cluster c; Instance leader(c.nodes, chunkstore::metaspace::root(1), "a", 65536, std::make_unique<KvFsm>(), &c.clock);
        leader.bootstrap(); leader.campaign(); leader.propose(encode_set("key", "v"));
        const auto manifest = leader.status().manifest_id;
        for (unsigned i = 0; i < 3; ++i) c.peer(i).before_write = [=](const auto&, std::string_view b) {
            if (kind(b) == number(rejected)) throw Unavailable("control publication failure");
        };
        unit::expect<Unavailable>([&] { leader.transfer_leader("handoff", "b", manifest); });
        auto commands = ShardJournal::controls(c.nodes, manifest);
        check(commands.size() == (rejected == JournalOperation::Control ? 0U : 1U), "minority request executed or committed request hidden");
    }
    Cluster c; Instance leader(c.nodes, chunkstore::metaspace::root(1), "a", 65536, std::make_unique<KvFsm>(), &c.clock);
    leader.bootstrap(); leader.campaign(); const auto manifest = leader.status().manifest_id;
    c.peer(3).online = c.peer(4).online = false;
    leader.transfer_leader("handoff", "b", manifest);
    c.peer(0).online = c.peer(1).online = false; c.peer(3).online = c.peer(4).online = true;
    const auto commands = ShardJournal::controls(c.nodes, manifest);
    check(commands.size() == 1 && commands[0].target == "b", "changed quorum lost writer-issued control certificate");
}
void targeted_transfer_idempotency_and_stale_generation() {
    Cluster c;
    Instance leader(c.nodes, chunkstore::metaspace::root(1), "a", 65536, std::make_unique<KvFsm>(), &c.clock);
    Instance target(c.nodes, chunkstore::metaspace::root(1), "b", 65536, std::make_unique<KvFsm>(), &c.clock);
    Instance observer(c.nodes, chunkstore::metaspace::root(1), "c", 65536, std::make_unique<KvFsm>(), &c.clock);
    leader.bootstrap(); leader.campaign(); leader.propose(encode_set("keep", "v"));
    const auto manifest = leader.status().manifest_id;
    leader.transfer_leader("transfer-1", "b", manifest);
    check(!leader.status().leader, "source continued writing");
    unit::expect<Conflict>([&] { leader.propose(encode_set("bad", "v")); });
    leader.transfer_leader("transfer-1", "b", manifest);
    unit::expect<Conflict>([&] { leader.transfer_leader("transfer-1", "c", manifest); });
    observer.catch_up(); check(!observer.status().leader, "non-target follower campaigned");
    // An immediate control can be discovered without fetching any Log body.
    for (unsigned i = 0; i < 5; ++i) c.peer(i).on_read = [&](const auto& id, View&) {
        if (test::journal_data(id)) throw Unavailable("log read blocked");
    };
    TailCursor cursor;
    const auto control_only = ShardJournal::tail_incremental(c.nodes, manifest, cursor, 0, nullptr,
        [](const auto& command) { return command.type == ControlType::TransferLeader; });
    check(control_only.controls.size() == 1 && control_only.entries.empty(), "immediate intent waited for Log IO");
    for (unsigned i = 0; i < 5; ++i) c.peer(i).on_read = {};
    target.catch_up(); check(target.status().leader && target.get("keep") == "v", "target failed to recover and campaign");
    const auto slot = target.status().slot; target.catch_up(); check(target.status().slot == slot, "intent executed twice");
    target.propose(encode_set("new", "leader")); target.heartbeat(); leader.catch_up();
    // Retrying after referenced WAL reclamation needs only Manifest history.
    for (unsigned i = 0; i < 5; ++i) std::erase_if(c.peer(i).chunks, [&](const auto& p) { return test::journal_data(p.first) && p.first.substr(0, 16) == manifest.substr(0, 16); });
    leader.transfer_leader("transfer-1", "b", manifest);
    Instance restarted(c.nodes, chunkstore::metaspace::root(1), "b", 65536, std::make_unique<KvFsm>(), &c.clock);
    restarted.catch_up(); check(!restarted.status().leader && restarted.status().slot == slot, "old target replayed ancestor transfer");
}
void checkpoint_control_certifies_last_business_entry() {
    Cluster c;
    Instance leader(c.nodes, chunkstore::metaspace::root(1), "a", 65536, std::make_unique<KvFsm>(), &c.clock);
    leader.bootstrap(); leader.campaign(); const auto manifest = leader.status().manifest_id;
    c.peer(3).online = c.peer(4).online = false;
    leader.propose(encode_set("key", "committed"));
    for (unsigned i = 0; i < 3; ++i) c.peer(i).before_write = [](const auto&, std::string_view b) {
        if (kind(b) == number(JournalOperation::LogRef)) throw Unavailable("crashed before continuation publication");
    };
    unit::expect<Unavailable>([&] { leader.snapshot(); });
    c.peer(0).online = c.peer(1).online = false; c.peer(3).online = c.peer(4).online = true;
    auto machine = std::make_unique<Spy>(); auto* spy = machine.get();
    Instance follower(c.nodes, chunkstore::metaspace::root(1), "b", 65536, std::move(machine), &c.clock);
    follower.catch_up();
    check(spy->kv.get("key") == "committed" && spy->snapshots == std::vector<std::uint64_t>{1},
          "confirmed checkpoint failed to certify its preceding business entry");
}
void local_snapshot_failure_preserves_previous() {
    Directory d; LocalCheckpoint local; local.directory(d.path);
    ControlCommand c; c.id = "one"; c.at_lsn = 0; c.manifest = "manifest";
    const auto digest = local.capture(c, [](const auto& sink) { sink("good"); });
    const auto old = contents(d.path / "checkpoint.current");
    c.id = "two"; c.digest = digest;
    unit::expect<Corrupt>([&] { local.capture(c, [](const auto& sink) { sink("bad"); }); });
    check(contents(d.path / "checkpoint.current") == old, "mismatching snapshot replaced valid local checkpoint");
    c.digest.reset();
    unit::expect<Unavailable>([&] { local.capture(c, [](const auto& sink) { sink("partial"); throw Unavailable("crash"); }); });
    check(contents(d.path / "checkpoint.current") == old, "partial snapshot replaced valid checkpoint");
    local.capture(c, [](const auto& sink) { sink("new"); });
    check(contents(d.path / "checkpoint.current") != old && !std::filesystem::exists(d.path / "checkpoint.tmp"), "retry failed atomic replacement");
}
void duplicate_control_id_is_rejected_before_append() {
    Cluster c; Instance leader(c.nodes, chunkstore::metaspace::root(1), "a", 65536, std::make_unique<KvFsm>(), &c.clock);
    leader.bootstrap(); leader.campaign(); leader.propose(encode_set("key", "kept")); leader.snapshot();
    const auto manifest = leader.status().manifest_id;
    const auto command = ShardJournal::controls(c.nodes, manifest).front();
    const auto bytes = c.peer(0).chunks.at(manifest).data;
    unit::expect<Conflict>([&] { leader.transfer_leader(command.id, "b", manifest); });
    check(c.peer(0).chunks.at(manifest).data == bytes, "duplicate ID poisoned durable Manifest");
    Instance next(c.nodes, chunkstore::metaspace::root(1), "b", 65536, std::make_unique<KvFsm>(), &c.clock);
    next.campaign(); check(next.get("key") == "kept", "invalid control request broke takeover");
}
}
int main() { return unit::run({
    {"control format and LSN presence", format_roundtrip_and_rejection},
    {"same-LSN local snapshots and restart", exact_boundary_and_local_snapshots},
    {"batch tail executes control before next apply", batch_tail_stops_before_next_apply},
    {"checkpoint mismatch isolates follower", checkpoint_checksum_mismatch_fails_closed},
    {"interrupted checkpoint request replay", interrupted_checkpoint_replays_request},
    {"minority controls and changing quorum", minority_control_and_changed_quorum_certificate},
    {"targeted transfer, retries and stale generations", targeted_transfer_idempotency_and_stale_generation},
    {"checkpoint control carries committed LSN", checkpoint_control_certifies_last_business_entry},
    {"duplicate control rejected before persistence", duplicate_control_id_is_rejected_before_append},
    {"local checkpoint atomic publication", local_snapshot_failure_preserves_previous}}); }
