#include "support/chunk_ids.hpp"
#include "fha/fha_instance.hpp"
#include "fha/fha_checkpoint_worker.hpp"
#include "fha/fha_storage_rpc.hpp"
#include "support/unit.hpp"
#include "support/lease_clock.hpp"
#include <brpc/server.h>
#include <butil/endpoint.h>
#include <condition_variable>
#include <filesystem>
#include <deque>
#include <mutex>
#include <unistd.h>

using namespace chunkstore;
using namespace chunkstore::fha;
using unit::check;
using namespace std::chrono_literals;
namespace {
struct Directory {
    std::filesystem::path path;
    Directory() { char name[] = "/tmp/fha-checkpoint-async-XXXXXX"; if (!mkdtemp(name)) throw std::runtime_error("mkdtemp"); path = name; }
    ~Directory() { std::error_code ignored; std::filesystem::remove_all(path, ignored); }
};
// Controlled scheduling gate, not a disk performance simulation. Only the
// background clone is paused; foreground RPCs still use real durable storage.
struct Gate {
    std::atomic<bool> entered{false}, released{false}, fail{false}, release_on_heartbeat{false};
    void wait() {
        entered.store(true);
        const auto deadline = std::chrono::steady_clock::now() + 10s;
        while (!released.load() && std::chrono::steady_clock::now() < deadline) std::this_thread::yield();
        if (!released.load()) throw Unavailable("test checkpoint gate timed out");
        if (fail.load()) throw Unavailable("injected checkpoint failure");
    }
};
class Peer final : public Replica {
    std::string endpoint_;
    Gate* gate_;
    bool background_;
    RpcReplica rpc_;
public:
    Peer(std::string endpoint, Gate* gate, bool background = false)
        : endpoint_(std::move(endpoint)), gate_(gate), background_(background), rpc_(endpoint_, 1000) {}
    BackgroundFactory background_factory() const override {
        return [endpoint = endpoint_, gate = gate_] { return std::make_shared<Peer>(endpoint, gate, true); };
    }
    void create(const std::string& id, std::uint64_t capacity) override { rpc_.create(id, capacity); }
    void create_paxos(const std::string& id, std::uint64_t capacity) override { rpc_.create_paxos(id, capacity); }
    void create_journal(const std::string& id, std::uint64_t capacity) override {
        if (background_ && gate_) gate_->wait(); rpc_.create_journal(id, capacity);
    }
    View read(const std::string& id) override { return rpc_.read(id); }
    Head head(const std::string& id) override { return rpc_.head(id); }
    RangeView read_range(const std::string& id, std::uint64_t offset, std::uint64_t n) override { return rpc_.read_range(id, offset, n); }
    void write(const std::string& id, std::uint64_t offset, std::string_view bytes, bool seal) override { rpc_.write(id, offset, bytes, seal); }
    void retire_journal(const std::string& id) override { rpc_.retire_journal(id); }
    std::unique_ptr<PendingWrite> begin_write(const std::string& id, std::uint64_t offset, std::string_view bytes, bool seal, CompletionSignal& done) override { return rpc_.begin_write(id, offset, bytes, seal, done); }
    std::unique_ptr<PendingWrite> begin_append(const std::string& id, std::uint64_t offset, std::string_view bytes, CompletionSignal& done) override {
        if (!background_ && gate_ && gate_->release_on_heartbeat.exchange(false)) {
            gate_->released.store(true);
            // Controlled owner reentry while heartbeat is between begin/ACK.
            // Let the real background snapshot deliver its completion here.
            const auto deadline = std::chrono::steady_clock::now() + 100ms;
            while (std::chrono::steady_clock::now() < deadline) async::Loop::current().run_one_until(deadline);
        }
        return rpc_.begin_append(id, offset, bytes, done);
    }
    std::unique_ptr<PendingWrite> begin_checkpoint_write(const std::string& id, std::uint64_t offset, std::string_view bytes, CompletionSignal& done) override { return rpc_.begin_checkpoint_write(id, offset, bytes, done); }
};
struct Node {
    MetaService service;
    brpc::Server server;
    std::string endpoint;
    explicit Node(const std::filesystem::path& path) : service(path, {}, MetaIoOptions{.workers = 2, .idle_poll_us = 0}) {
        check(server.AddService(&service, brpc::SERVER_DOESNT_OWN_SERVICE) == 0, "AddService");
        brpc::ServerOptions options; options.num_threads = 4;
        check(server.Start("127.0.0.1:0", &options) == 0, "start RPC node");
        endpoint = butil::endpoint2str(server.listen_address()).c_str();
    }
    ~Node() { server.Stop(0); server.Join(); }
};
struct Cluster {
    Directory directory;
    Gate gate;
    test::LeaseClock clock;
    std::vector<std::unique_ptr<Node>> nodes;
    std::vector<std::shared_ptr<Replica>> peers;
    Cluster() {
        for (unsigned i = 0; i < 5; ++i) {
            nodes.push_back(std::make_unique<Node>(directory.path / std::to_string(i)));
            peers.push_back(std::make_shared<Peer>(nodes.back()->endpoint, i == 0 ? &gate : nullptr));
        }
    }
    ~Cluster() { gate.released.store(true); }
};
void pump_until(const std::function<bool()>& ready) {
    const auto deadline = std::chrono::steady_clock::now() + 10s;
    while (!ready()) {
        check(std::chrono::steady_clock::now() < deadline, "checkpoint did not complete");
        async::Loop::current().run_one_until(std::chrono::steady_clock::now() + 1ms);
    }
}
void concurrent_checkpoint_rollover_gc_and_follower() {
    Cluster c;
    Instance leader(c.peers, chunkstore::metaspace::root(1), "a", 32768, std::make_unique<KvFsm>(), &c.clock);
    leader.configure_local_checkpoints(c.directory.path / "leader"); leader.bootstrap(); leader.campaign();
    for (unsigned i = 0; i < 128; ++i) leader.propose(encode_set("before/"+std::to_string(i), std::string(1024, 'a')));
    leader.heartbeat();
    Instance follower(c.peers, chunkstore::metaspace::root(1), "b", 32768, std::make_unique<KvFsm>(), &c.clock);
    follower.configure_local_checkpoints(c.directory.path / "follower"); follower.catch_up();
    auto snapshot = leader.snapshot_async();
    pump_until([&] { return c.gate.entered.load(); });
    check(!snapshot.ready(), "checkpoint did not suspend");
    const auto baseline_log = leader.status().journal.live_chunks;
    for (unsigned i = 0; i < 100; ++i) leader.propose(encode_set("after/"+std::to_string(i), std::string(1024, 'b')));
    leader.propose(encode_write_batch({{KvOperation::Delete, "before/1", {}}, {KvOperation::Put, "before/2", ""}}));
    check(!leader.get("before/1") && leader.get("before/2") == "" && leader.get("after/99")->size() == 1024, "online read/write blocked or stale");
    check(leader.status().journal.live_chunks >= baseline_log + 3, "test did not roll multiple logs during checkpoint");
    leader.heartbeat(); follower.catch_up();
    check(follower.get("after/99") == leader.get("after/99"), "follower stopped applying at checkpoint");
    c.gate.released.store(true);
    std::deque<async::Task<std::uint64_t>> inflight; unsigned sent = 0;
    const auto submit = [&] { const auto n = sent++; inflight.push_back(leader.propose_async(encode_set("pipeline/"+std::to_string(n%64), std::to_string(n)))); };
    for (unsigned i = 0; i < 16; ++i) submit();
    while (!snapshot.ready() && sent < 10000) { inflight.front().get(); inflight.pop_front(); submit(); }
    check(snapshot.ready(), "continuous proposals starved checkpoint publication");
    for (auto& call : inflight) call.get();
    snapshot.get();
    while (leader.checkpoint_pending()) leader.maintain_checkpoint();
    pump_until([&] { follower.maintain_checkpoint(); return !follower.checkpoint_pending(); });
    auto a = leader.status(), b = follower.status();
    check(a.local_checkpoint_lsn == 128 && b.local_checkpoint_lsn == 128 && a.local_checkpoint_crc == b.local_checkpoint_crc && a.local_checkpoint_bytes == b.local_checkpoint_bytes, "same-LSN leader/follower snapshots differ");
    check(a.journal.bytes_since_checkpoint > 100 * 1024, "publication reset concurrent WAL accounting");
    while (leader.status().journal.gc_pending) leader.collect_garbage(64);
    leader.step_down();
    Instance recovered(c.peers, chunkstore::metaspace::root(1), "c", 32768, std::make_unique<KvFsm>(), &c.clock);
    recovered.campaign();
    check(!recovered.get("before/1") && recovered.get("before/2") == "" && recovered.get("after/99")->size() == 1024, "checkpoint/GC lost later rolled logs");
    check(recovered.scan("", {}, 4096) == leader.scan("", {}, 4096), "recovery differs from all acknowledged KV");
    recovered.propose(encode_set("recovered", "writable"));
}
void failed_checkpoint_preserves_commits_and_retries() {
    Cluster c; c.gate.released.store(true); c.gate.fail.store(true);
    // Fail three background positions so a shared snapshot cannot reach quorum.
    c.peers.clear();
    for (unsigned i = 0; i < 5; ++i) c.peers.push_back(std::make_shared<Peer>(c.nodes[i]->endpoint, i < 3 ? &c.gate : nullptr));
    Instance leader(c.peers, chunkstore::metaspace::root(1), "a", 32768, std::make_unique<KvFsm>(), &c.clock); leader.bootstrap(); leader.campaign();
    leader.propose(encode_set("old", "value"));
    auto snapshot = leader.snapshot_async(); leader.propose(encode_set("new", "committed"));
    pump_until([&] { return snapshot.ready(); }); unit::expect<Unavailable>([&] { snapshot.get(); });
    while (leader.checkpoint_pending()) leader.maintain_checkpoint();
    check(leader.status().leader && leader.get("new") == "committed" && leader.status().journal.checkpoint_lsn == 0, "failed background snapshot damaged foreground state");
    c.gate.fail.store(false); leader.snapshot();
    check(leader.status().journal.checkpoint_lsn == 2, "checkpoint retry failed");
    leader.step_down(); Instance recovered(c.peers, chunkstore::metaspace::root(1), "b", 32768, std::make_unique<KvFsm>(), &c.clock); recovered.campaign();
    check(recovered.get("old") == "value" && recovered.get("new") == "committed", "failed snapshot GC lost committed state");
}
void background_corruption_preserves_error_kind() {
    CheckpointWorker worker;
    auto corrupt = worker.run([] { throw Corrupt("snapshot checksum mismatch"); });
    pump_until([&] { return corrupt.ready(); });
    unit::expect<Corrupt>([&] { corrupt.get(); });
    auto io = worker.run([] { throw Unavailable("disk offline"); });
    pump_until([&] { return io.ready(); }); unit::expect<Unavailable>([&] { io.get(); });
    auto next = worker.run([] {}); next.get();
}

void completion_during_heartbeat_waits_for_control_admission() {
    Cluster c;
    Instance leader(c.peers, chunkstore::metaspace::root(1), "a", 32768, std::make_unique<KvFsm>(), &c.clock); leader.bootstrap(); leader.campaign();
    leader.propose(encode_set("k", "value")); auto snapshot = leader.snapshot_async();
    pump_until([&] { return c.gate.entered.load(); });
    c.gate.release_on_heartbeat.store(true); leader.heartbeat();
    pump_until([&] { return snapshot.ready(); }); snapshot.get();
    check(leader.status().leader && leader.status().journal.checkpoint_lsn == 1 && leader.get("k") == "value",
          "checkpoint completion raced the transient heartbeat state");
    while (leader.checkpoint_pending()) leader.maintain_checkpoint();
}

void step_down_fences_inflight_publication() {
    Cluster c;
    Instance leader(c.peers, chunkstore::metaspace::root(1), "a", 32768, std::make_unique<KvFsm>(), &c.clock); leader.bootstrap(); leader.campaign();
    leader.propose(encode_set("k", "v")); auto snapshot = leader.snapshot_async();
    pump_until([&] { return c.gate.entered.load(); }); leader.step_down(); c.gate.released.store(true);
    pump_until([&] { return snapshot.ready(); }); unit::expect<Conflict>([&] { snapshot.get(); });
    while (leader.checkpoint_pending()) leader.maintain_checkpoint();
    check(!leader.status().leader && leader.status().journal.checkpoint_lsn == 0, "old leader published after step-down");
    Instance successor(c.peers, chunkstore::metaspace::root(1), "b", 32768, std::make_unique<KvFsm>(), &c.clock); successor.campaign();
    check(successor.get("k") == "v", "interrupted checkpoint lost WAL");
}
}
int main() {
    return unit::run({{"concurrent_checkpoint_rollover_gc_and_follower", concurrent_checkpoint_rollover_gc_and_follower},
                      {"failed_checkpoint_preserves_commits_and_retries", failed_checkpoint_preserves_commits_and_retries},
                      {"background_corruption_preserves_error_kind", background_corruption_preserves_error_kind},
                      {"completion_during_heartbeat_waits_for_control_admission", completion_during_heartbeat_waits_for_control_admission},
                      {"step_down_fences_inflight_publication", step_down_fences_inflight_publication}});
}
