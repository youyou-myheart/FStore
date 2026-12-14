#include "support/chunk_ids.hpp"
#include "fha/fha_storage_rpc.hpp"
#include "fha/fha_paxos.hpp"
#include "common/metaspace.hpp"
#include "support/unit.hpp"

#include <brpc/channel.h>
#include <brpc/controller.h>
#include <brpc/server.h>
#include <bthread/bthread.h>
#include <butil/endpoint.h>
#include <array>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <filesystem>
#include <future>
#include <mutex>
#include <unistd.h>

namespace fha = chunkstore::fha;
namespace wire = fstore::fha::v1;
using namespace std::chrono_literals;
using unit::check;
namespace {
struct Directory {
    std::filesystem::path path;
    Directory() {
        char name[] = "/tmp/fha-rpc-io-XXXXXX";
        if (!mkdtemp(name)) throw std::runtime_error("mkdtemp failed");
        path = name;
    }
    ~Directory() { std::error_code ignored; std::filesystem::remove_all(path, ignored); }
};

// Only this test executable wraps fsync/fdatasync. The gate pauses an actual durability
// boundary, testing scheduling/lifetime invariants, not simulated performance.
struct SyncGate {
    std::mutex mutex;
    std::condition_variable changed;
    std::atomic<bool> armed{false};
    unsigned entered = 0;
    bool released = true;
    void arm() {
        std::lock_guard lock(mutex); entered = 0; released = false; armed.store(true);
    }
    bool enter() {
        std::unique_lock lock(mutex); ++entered; changed.notify_all();
        return changed.wait_for(lock, 10s, [&] { return released; });
    }
    void wait(unsigned count) {
        std::unique_lock lock(mutex);
        check(changed.wait_for(lock, 3s, [&] { return entered >= count; }), "disk workers never reached fsync");
    }
    void release() {
        std::lock_guard lock(mutex); armed.store(false); released = true; changed.notify_all();
    }
} gate;
std::atomic<bool> fail_group_sync{false};
struct GateScope {
    GateScope() { gate.arm(); }
    ~GateScope() { gate.release(); }
};

struct Node {
    Directory directory;
    fha::MetaService service;
    brpc::Server server;
    std::string endpoint;
    brpc::Channel channel;
    wire::MetaChunkService_Stub stub{&channel};
    explicit Node(fha::MetaIoOptions io = {}, const std::filesystem::path& storage = {})
        : service(storage.empty() ? directory.path : storage, {}, io) {
        check(server.AddService(&service, brpc::SERVER_DOESNT_OWN_SERVICE) == 0, "add service failed");
        brpc::ServerOptions options; options.num_threads = 8;
        check(server.Start("127.0.0.1:0", &options) == 0, "start server failed");
        endpoint = butil::endpoint2str(server.listen_address()).c_str();
        brpc::ChannelOptions transport; transport.protocol = brpc::PROTOCOL_BAIDU_STD;
        transport.timeout_ms = 2000; transport.max_retry = 0;
        check(channel.Init(endpoint.c_str(), &transport) == 0, "init channel failed");
    }
    ~Node() { server.Stop(0); server.Join(); }
};
struct WriteCall final : google::protobuf::Closure {
    wire::WriteRequest request;
    wire::WriteResponse response;
    brpc::Controller controller;
    std::promise<void> completion;
    std::future<void> future = completion.get_future();
    bool started = false;
    ~WriteCall() override { if (started) brpc::Join(controller.call_id()); }
    void Run() override { completion.set_value(); }
    void start(Node& node, const std::string& id, std::uint64_t offset, std::string_view data, int timeout = 3000,
               unsigned gap_timeout = 0) {
        request.set_space("metaspace"); request.set_pg_id(chunkstore::metaspace::pg(id)); request.set_chunk_id(id);
        request.set_offset(offset); request.set_length(data.size()); request.set_data(data.data(), data.size());
        request.set_wait_timeout_ms(gap_timeout);
        controller.set_timeout_ms(timeout); started = true;
        node.stub.Write(&controller, &request, &response, this);
    }
    void wait() { check(future.wait_for(2s) == std::future_status::ready, "RPC callback did not progress"); brpc::Join(controller.call_id()); }
    void status(wire::Code code) {
        wait(); check(!controller.Failed() && response.has_status() && response.status().code() == code,
            ("unexpected RPC result: " + controller.ErrorText() + " " + response.status().message()).c_str());
    }
};
void pending(Node& node, unsigned count) {
    const auto until = std::chrono::steady_clock::now() + 2s;
    while (node.service.io_stats().pending_requests != count && std::chrono::steady_clock::now() < until)
        std::this_thread::sleep_for(1ms);
    check(node.service.io_stats().pending_requests == count, "I/O admission count did not converge");
}
std::string lane_id(unsigned lane, unsigned workers) {
    for (unsigned i = 0; ; ++i) {
        auto id = test::part("blocked", i, 2);
        if (fha::FileReplica::metadata_bucket(id) % workers == lane) return id;
    }
}

void confirm_timeout_requires_exact_durable_tail() {
    Node node;
    fha::RpcReplica admin(node.endpoint, 2000);
    const auto id = test::part("confirmation", 0, 2);
    admin.create_journal(id, 8192);
    for (bool superseded : {false, true}) {
        fha::RpcReplica peer(node.endpoint, 100);
        const auto offset = admin.head(id).length;
        fha::CompletionSignal signal;
        GateScope hold;
        auto call = peer.begin_append(id, offset, "FJM1-heartbeat", signal);
        gate.wait(1);
        signal.wait(0);
        unit::expect<fha::Unavailable>([&] { call->finish(); });
        gate.release();
        pending(node, 0);
        if (superseded) admin.write(id, offset + 14, "extra");
        const auto observed = signal.generation();
        check(call->confirm_timeout(), "timeout did not allow a probe");
        signal.wait(observed);
        if (superseded) unit::expect<fha::Unavailable>([&] { call->finish(); });
        else {
            call->finish();
            check(peer.head(id).length == 14, "verified replica remained in cooldown");
        }
        check(!call->confirm_timeout(), "repeated confirmation");
        check(admin.head(id).length == offset + (superseded ? 19 : 14), "probe mutated log");
    }
}

void disk_saturation_leaves_dispatch_and_timeouts_live() {
    constexpr unsigned workers = 12, owners = 16;
    check(bthread_getconcurrency() < static_cast<int>(workers), "fixture must exceed all network workers");
    Node slow({owners, 16, 32 * 1024 * 1024}), fast;
    fha::RpcReplica peer(slow.endpoint), healthy(fast.endpoint, 500);
    healthy.create_journal(test::part("healthy"), 8192);
    std::array<std::string, workers> ids;
    std::array<WriteCall, workers> writes;
    for (unsigned i = 0; i < workers; ++i) { ids[i] = lane_id(i, owners); peer.create_journal(ids[i], 8192); }
    std::string local_read;
    for (unsigned i = 0; ; ++i) {
        local_read = test::part("independent-read", i);
        if (fha::FileReplica::metadata_bucket(local_read) % owners == workers) break;
    }
    peer.create_journal(local_read, 8192);
    GateScope hold;
    for (unsigned i = 0; i < workers; ++i) writes[i].start(slow, ids[i], 0, "FJM1-durable", 50);
    gate.wait(workers);
    // All disk workers remain stopped: success here requires the same-process
    // dispatcher and client completion workers to run independently of fsync.
    check(healthy.head(test::part("healthy")).length == 0, "unrelated server could not respond during disk saturation");
    check(peer.head(local_read).length == 0, "unrelated chunk owner stalled behind busy owners");
    for (auto& write : writes) {
        write.wait(); check(write.controller.ErrorCode() == brpc::ERPCTIMEDOUT, "write was ACKed before fsync or missed its timeout");
    }
    fha::RpcReplica deadline(slow.endpoint, 50);
    unit::expect<fha::Unavailable>([&] { deadline.head_async(ids.front()).get(); });
    check(slow.service.io_stats().pending_requests == workers + 1,
          "same-Chunk read escaped its blocked owner or timeout destroyed a live request");
    gate.release(); pending(slow, 0);
    for (const auto& id : ids) {
        check(peer.read(id).data == "FJM1-durable", "late completion lost its durable data");
        peer.write(id, 0, "FJM1-durable"); // Exact retry after an uncertain reply.
        check(peer.head(id).length == 12, "retry duplicated a late append");
    }
}

void bounded_fifo_preserves_cas_and_reclaims_credits() {
    Node node({1, 3, 64 * 1024}); fha::RpcReplica peer(node.endpoint);
    peer.create_journal(test::part("blocked-fifo", 0, 2), 8192);
    WriteCall first, second, conflicting, overload;
    GateScope hold;
    first.start(node, test::part("blocked-fifo", 0, 2), 0, "FJM1a"); gate.wait(1);
    second.start(node, test::part("blocked-fifo", 0, 2), 5, "tail"); pending(node, 2);
    conflicting.start(node, test::part("blocked-fifo", 0, 2), 5, "oops"); pending(node, 3);
    overload.start(node, test::part("blocked-fifo", 0, 2), 9, "must-not-write"); overload.status(wire::UNAVAILABLE);
    check(node.service.io_stats().rejected_requests == 1, "full queue was not accounted");
    gate.release(); first.status(wire::OK); second.status(wire::OK); conflicting.status(wire::CONFLICT);
    pending(node, 0);
    check(node.service.io_stats().pending_bytes == 0, "failed CAS leaked byte admission credits");
    // Range read reserves its bounded output; a full 8 MiB read intentionally
    // exceeds this fixture's 64 KiB budget.
    check(peer.read_range(test::part("blocked-fifo", 0, 2), 0, 64).data == "FJM1atail", "FIFO, CAS or overload changed data");
    peer.write(test::part("blocked-fifo", 0, 2), 9, "end");
    check(peer.head(test::part("blocked-fifo", 0, 2)).length == 12, "queue did not recover after draining");
}

void byte_limit_counts_executing_and_queued_requests() {
    Node node({1, 10, 12 * 1024}); fha::RpcReplica peer(node.endpoint);
    peer.create_journal(test::part("blocked-budget", 0, 2), 8192);
    WriteCall first, second, third, huge;
    GateScope hold;
    first.start(node, test::part("blocked-budget", 0, 2), 0, "FJM1a"); gate.wait(1);
    second.start(node, test::part("blocked-budget", 0, 2), 5, "tail"); pending(node, 2);
    third.start(node, test::part("blocked-budget", 0, 2), 9, "overflow"); third.status(wire::UNAVAILABLE);
    huge.start(node, test::part("blocked-budget", 0, 2), 9, std::string(16 * 1024, 'x')); huge.status(wire::UNAVAILABLE);
    const auto stats = node.service.io_stats();
    check(stats.pending_requests == 2 && stats.pending_bytes <= 12 * 1024 && stats.rejected_requests == 2,
          "byte admission did not bound outstanding requests");
    gate.release(); first.status(wire::OK); second.status(wire::OK); pending(node, 0);
    check(node.service.io_stats().pending_bytes == 0, "byte credits were not reclaimed");
    check(peer.head(test::part("blocked-budget", 0, 2)).length == 9, "rejected requests mutated data");
}

void shutdown_drains_accepted_requests() {
    Directory directory;
    {
        Node node({1, 4, 64 * 1024}, directory.path); fha::RpcReplica peer(node.endpoint);
        peer.create_journal(test::part("blocked-stop", 0, 2), 8192);
        WriteCall first, second;
        GateScope hold;
        first.start(node, test::part("blocked-stop", 0, 2), 0, "FJM1a"); gate.wait(1);
        second.start(node, test::part("blocked-stop", 0, 2), 5, "tail"); pending(node, 2);
        node.server.Stop(0);
        auto joined = std::async(std::launch::async, [&] { node.server.Join(); });
        const bool waiting = joined.wait_for(30ms) == std::future_status::timeout;
        gate.release(); joined.get(); first.wait(); second.wait(); pending(node, 0);
        check(waiting, "server shutdown released requests still borrowed by disk workers");
    }
    fha::FileReplica reopened(directory.path, true);
    check(reopened.read(test::part("blocked-stop", 0, 2)).data == "FJM1atail", "shutdown dropped an accepted queued append");
}

void coroutine_timeout_keeps_server_request_alive() {
    Node slow({1, 8, 32 * 1024 * 1024}), fast;
    fha::RpcReplica peer(slow.endpoint), deadline(slow.endpoint, 50), healthy(fast.endpoint);
    peer.create_journal_async(test::part("blocked-coroutine", 0, 2), 8192).get();
    healthy.create_journal_async(test::part("healthy-coroutine"), 8192).get();
    GateScope hold;
    auto write = deadline.write_async(test::part("blocked-coroutine", 0, 2), 0, std::string("FJM1-temporary"), false);
    check(!write.ready(), "async RPC waited before returning");
    gate.wait(1);
    auto head = healthy.head_async(test::part("healthy-coroutine"));
    check(head.get().length == 0, "unrelated completion stalled behind suspended write");
    unit::expect<fha::Unavailable>([&] { write.get(); });
    check(slow.service.io_stats().pending_requests == 1, "client timeout released server request");
    gate.release(); pending(slow, 0);
    check(peer.read_async(test::part("blocked-coroutine", 0, 2)).get().data == "FJM1-temporary", "late async write lost input lifetime");
    check(peer.read_range_async(test::part("blocked-coroutine", 0, 2), 5, 9).get().data == "temporary", "async range read differs");
    peer.retire_journal_async(test::part("blocked-coroutine", 0, 2)).get();
    unit::expect<fha::NotFound>([&] { peer.head_async(test::part("blocked-coroutine", 0, 2)).get(); });
}

void checkpoint_budget_is_independent_and_late_writes_remain_uncertain() {
    Node node({2, 8, 32 * 1024 * 1024});
    fha::RpcReplica background(node.endpoint, 100), normal(node.endpoint, 100), inspector(node.endpoint);
    const auto id = lane_id(0, 2);
    background.create_journal(id, 512 * 1024);
    const std::string bytes = "FJM1" + std::string(128 * 1024 - 4, 's');
    fha::CompletionSignal signal;
    {
        GateScope hold;
        auto write = background.begin_checkpoint_write(id, 0, bytes, signal);
        gate.wait(1);
        // A normal same-owner read still has the original 100 ms budget.
        unit::expect<fha::Unavailable>([&] { normal.head(id); });
        check(!write->ready(), "checkpoint inherited foreground timeout or acknowledged before sync");
        gate.release();
        while (!write->ready()) { const auto n = signal.generation(); if (!write->ready()) signal.wait(n); }
        write->finish();
    }
    check(inspector.read(id).data == bytes, "background append changed durable payload");
    unit::expect<std::invalid_argument>([&] { background.begin_checkpoint_write(id, bytes.size(), std::string(128 * 1024 + 1, 'x'), signal); });
    fha::RpcReplica short_budget(node.endpoint, 1000, 0, {8, 50});
    {
        GateScope hold;
        auto write = short_budget.begin_checkpoint_write(id, bytes.size(), bytes, signal);
        gate.wait(1);
        while (!write->ready()) { const auto n = signal.generation(); if (!write->ready()) signal.wait(n); }
        unit::expect<fha::Unavailable>([&] { write->finish(); });
        write.reset();
        check(node.service.io_stats().pending_requests == 1, "snapshot timeout destroyed a borrowed server request");
        gate.release(); pending(node, 0);
    }
    check(inspector.read(id).data == bytes + bytes, "late snapshot write lost its payload");
    check(short_budget.head(id).length == 2 * bytes.size(), "background timeout poisoned the foreground transport budget");
    inspector.write(id, bytes.size(), bytes);
    check(inspector.head(id).length == 2 * bytes.size(), "exact retry duplicated late snapshot data");
}

void concurrent_producers_reuse_all_descriptor_words() {
    // Cross three full bitmap words and a partially populated fourth word.
    constexpr unsigned count = 197;
    Node node({1, count, 4 * 1024 * 1024, 0, 0});
    fha::RpcReplica peer(node.endpoint);
    std::array<std::string, count> ids;
    for (unsigned i = 0; i < count; ++i) {
        ids[i] = test::part("blocked-slots", i, 2);
        peer.create_journal(ids[i], 8192);
    }
    for (unsigned round = 0; round < 3; ++round) {
        std::array<WriteCall, count> writes;
        WriteCall overloaded;
        GateScope hold;
        writes[0].start(node, ids[0], round * 12, "FJM1-durable");
        gate.wait(1);
        std::vector<std::jthread> producers;
        for (unsigned n = 0; n < 4; ++n) producers.emplace_back([&, n] {
            for (unsigned i = n + 1; i < count; i += 4)
                writes[i].start(node, ids[i], round * 12, "FJM1-durable");
        });
        producers.clear();
        pending(node, count);
        overloaded.start(node, ids[0], (round + 1) * 12, "must-not-write");
        overloaded.status(wire::UNAVAILABLE);
        gate.release();
        for (auto& write : writes) write.status(wire::OK);
        pending(node, 0);
        check(node.service.io_stats().pending_bytes == 0, "reused pool leaked byte credits");
        for (const auto& id : ids)
            check(peer.head(id).length == (round + 1) * 12, "descriptor reuse mixed up requests");
    }
}

void ordered_journal_appends_never_create_holes() {
    Node node({2, 32, 32 * 1024 * 1024}); fha::RpcReplica peer(node.endpoint);
    peer.create_journal(test::part("blocked-ordered", 0, 2), 4096);
    std::array<WriteCall, 16> calls;
    std::array<std::string, 16> data;
    std::string expected;
    for (unsigned i = 0; i < calls.size(); ++i) {
        data[i] = i ? std::string(4, static_cast<char>('a' + i)) : "FJM1";
        expected += data[i];
    }
    for (unsigned i = 15; i; --i) calls[i].start(node, test::part("blocked-ordered", 0, 2), i * 4, data[i], 3000, 2000);
    pending(node, 15);
    const auto until = std::chrono::steady_clock::now() + 2s;
    while (node.service.io_stats().ordered_waiting != 15 && std::chrono::steady_clock::now() < until) std::this_thread::sleep_for(1ms);
    check(node.service.io_stats().ordered_waiting == 15, "tails did not reach owner gap queue");
    check(peer.head(test::part("blocked-ordered", 0, 2)).length == 0, "out-of-order tail created a hole");
    for (unsigned i = 1; i < calls.size(); ++i)
        check(calls[i].future.wait_for(0ms) != std::future_status::ready, "tail completed before prefix");
    {
        GateScope sync;
        calls[0].start(node, test::part("blocked-ordered", 0, 2), 0, data[0], 3000, 2000);
        gate.wait(1);
        for (auto& call : calls) check(call.future.wait_for(0ms) != std::future_status::ready, "group replied before fsync completed");
        check(node.service.io_stats().group_commits == 0, "group published success before durability");
    }
    for (auto& call : calls) call.status(wire::OK);
    check(node.service.io_stats().group_commits == 1 && node.service.io_stats().grouped_requests == 16,
          "queued consecutive appends did not share one durable group");
    check(peer.read(test::part("blocked-ordered", 0, 2)).data == expected, "reordering lost or rearranged bytes");
    WriteCall duplicate, overlap, expired, strict, forbidden;
    duplicate.start(node, test::part("blocked-ordered", 0, 2), 0, data[0], 3000, 1000); duplicate.status(wire::OK);
    overlap.start(node, test::part("blocked-ordered", 0, 2), 1, data[0], 3000, 1000); overlap.status(wire::CONFLICT);
    expired.start(node, test::part("blocked-ordered", 0, 2), 68, "tail", 3000, 30); expired.status(wire::UNAVAILABLE);
    check(peer.head(test::part("blocked-ordered", 0, 2)).length == 64, "gap timeout published the missing region");
    peer.write(test::part("blocked-ordered", 0, 2), 64, "head");
    check(peer.head(test::part("blocked-ordered", 0, 2)).length == 68, "expired tail resurrected after prefix arrived");
    strict.start(node, test::part("blocked-ordered", 0, 2), 72, "tail"); strict.status(wire::CONFLICT);
    peer.create_paxos(chunkstore::metaspace::root(3), 4096);
    forbidden.start(node, chunkstore::metaspace::root(3), 0, "FHP1", 3000, 1000);
    forbidden.status(wire::CONFLICT);
    check(peer.head(chunkstore::metaspace::root(3)).length == 0, "ordered journal path modified Paxos");
    pending(node, 0);
}

void invalid_executor_configuration() {
    Directory directory;
    for (const auto options : {fha::MetaIoOptions{0, 1, 1}, fha::MetaIoOptions{65, 1, 1},
                               fha::MetaIoOptions{1, 0, 1}, fha::MetaIoOptions{1, 1, 0},
                               fha::MetaIoOptions{1, 1, 1, 65}, fha::MetaIoOptions{1, 1, 1, 0, 1001}})
        unit::expect<std::invalid_argument>([&] { fha::MetaService service(directory.path, {}, options); });
}
void group_sync_failure_never_acknowledges_a_member() {
    Node node({2, 32, 32 * 1024 * 1024}); fha::RpcReplica peer(node.endpoint);
    peer.create_journal(test::part("failed-group"), 4096);
    std::array<WriteCall, 4> calls;
    for (unsigned i = 3; i; --i) calls[i].start(node, test::part("failed-group"), i * 4, "data", 3000, 2000);
    const auto until = std::chrono::steady_clock::now() + 2s;
    while (node.service.io_stats().ordered_waiting != 3 && std::chrono::steady_clock::now() < until) std::this_thread::sleep_for(1ms);
    check(node.service.io_stats().ordered_waiting == 3, "failure fixture did not queue suffix");
    struct Fail { Fail() { fail_group_sync = true; } ~Fail() { fail_group_sync = false; } } fail;
    calls[0].start(node, test::part("failed-group"), 0, "FJM1", 3000, 2000);
    for (auto& call : calls) call.status(wire::UNAVAILABLE);
    check(node.service.io_stats().group_commits == 0, "failed sync counted as a committed group");
    unit::expect<fha::Unavailable>([&] { peer.head(test::part("failed-group")); });
    pending(node, 0);
}

void recovered_voter_cooldown_must_not_hide_a_live_quorum() {
    std::array<std::unique_ptr<Node>, 5> nodes;
    std::vector<std::shared_ptr<fha::Replica>> voters;
    for (auto& node : nodes) {
        node = std::make_unique<Node>(fha::MetaIoOptions{1, 16, 32 * 1024 * 1024});
        voters.push_back(std::make_shared<fha::RpcReplica>(node->endpoint, 500));
    }
    const std::string root = chunkstore::metaspace::root(1);
    fha::PaxosRoot initial(voters, root, "original", 8192);
    initial.bootstrap(); initial.propose(0, test::manifest("chosen-manifest"));
    nodes[0]->server.Stop(0); nodes[0]->server.Join();
    nodes[1]->server.Stop(0); nodes[1]->server.Join();

    auto recovering = std::make_shared<fha::RpcReplica>(nodes[2]->endpoint, 50);
    voters[2] = recovering;
    recovering->create_journal(test::part("blocked-recovered-voter", 0, 2), 8192);
    WriteCall blocked;
    {
        GateScope hold;
        blocked.start(*nodes[2], test::part("blocked-recovered-voter", 0, 2), 0, "FJM1-durable");
        gate.wait(1);
        // A real deadline expires behind another fsync on the same fixed
        // owner. No Paxos bytes are modified by this blocked operation.
        unit::expect<fha::Unavailable>([&] { recovering->head(root); });
    }
    blocked.status(wire::OK); pending(*nodes[2], 0);
    unit::expect<fha::Unavailable>([&] { recovering->head(root); }); // Still locally cooled down.
    std::array<std::uint64_t, 3> lengths;
    for (unsigned i = 2; i < 5; ++i) lengths[i - 2] = nodes[i]->service.store().head(root).length;
    fha::PaxosRoot reader(voters, root, "successor", 8192);
    const auto chosen = reader.observe();
    check(chosen && chosen->slot == 0 && chosen->manifest_id == test::manifest("chosen-manifest"),
          "a recovered third voter was excluded by stale transport cooldown");
    for (unsigned i = 2; i < 5; ++i)
        check(nodes[i]->service.store().head(root).length == lengths[i - 2], "fresh quorum observation wrote voting history");
    check(reader.propose(1, test::manifest("next-manifest")).manifest_id == test::manifest("next-manifest"), "recovered quorum could not elect");
    nodes[2]->server.Stop(0); nodes[2]->server.Join();
    unit::expect<fha::Unavailable>([&] { reader.observe(); }); // Two actual replies still cannot form quorum.
}
} // namespace

extern "C" int __real_fsync(int);
extern "C" int __real_fdatasync(int);
static int intercepted_sync(int fd, int (*real)(int)) {
    if (gate.armed.load() || fail_group_sync.load()) {
        char link[64], path[4096];
        const int size = std::snprintf(link, sizeof(link), "/proc/self/fd/%d", fd);
        const auto count = size > 0 ? ::readlink(link, path, sizeof(path)) : -1;
        if (count > 0 && fail_group_sync.load() && std::string_view(path, count).find(test::part("failed-group") + ".") != std::string_view::npos) {
            errno = EIO; return -1;
        }
        if (count > 0 && std::string_view(path, count).find("/00002") != std::string_view::npos && !gate.enter()) {
            errno = ETIMEDOUT; return -1;
        }
    }
    return real(fd);
}
extern "C" int __wrap_fsync(int fd) { return intercepted_sync(fd, __real_fsync); }
extern "C" int __wrap_fdatasync(int fd) { return intercepted_sync(fd, __real_fdatasync); }
int main() {
    if (bthread_setconcurrency(8) != 0) return 1;
    return unit::run({
        {"disk saturation leaves dispatch and timeouts live", disk_saturation_leaves_dispatch_and_timeouts_live},
        {"confirm only exact durable heartbeat tail", confirm_timeout_requires_exact_durable_tail},
        {"bounded FIFO preserves CAS and reclaims credits", bounded_fifo_preserves_cas_and_reclaims_credits},
        {"byte limit counts executing and queued requests", byte_limit_counts_executing_and_queued_requests},
        {"shutdown drains accepted requests", shutdown_drains_accepted_requests},
        {"coroutine timeout preserves live server request", coroutine_timeout_keeps_server_request_alive},
        {"independent checkpoint budget and late durability", checkpoint_budget_is_independent_and_late_writes_remain_uncertain},
        {"concurrent producers reuse all descriptor bitmap words", concurrent_producers_reuse_all_descriptor_words},
        {"ordered journal appends, gaps, expiry and Paxos separation", ordered_journal_appends_never_create_holes},
        {"group sync failure rejects every request", group_sync_failure_never_acknowledges_a_member},
        {"recovered voter cooldown cannot hide a live quorum", recovered_voter_cooldown_must_not_hide_a_live_quorum},
        {"invalid executor configuration", invalid_executor_configuration},
    });
}
