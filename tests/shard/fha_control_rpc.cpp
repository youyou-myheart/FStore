#include "support/chunk_ids.hpp"
#include "shard/fha_control.hpp"
#include "fha/fha_storage_rpc.hpp"
#include "support/fmaster_fixture.hpp"
#include "common/chunk_id.hpp"
#include "support/unit.hpp"

#include <brpc/channel.h>
#include <brpc/closure_guard.h>
#include <brpc/controller.h>
#include <brpc/details/controller_private_accessor.h>
#include <brpc/server.h>
#include <butil/endpoint.h>
#include <google/protobuf/text_format.h>

#include <chrono>
#include <condition_variable>
#include <filesystem>
#include <fstream>
#include <future>
#include <memory>
#include <mutex>
#include <thread>
#include <vector>
#include <unistd.h>

namespace fha = chunkstore::fha;
namespace control = fstore::fha::control::v1;
namespace wire = fstore::fha::v1;
namespace master = chunkstore::master;
namespace master_wire = fstore::master::v1;
using unit::check;
namespace {
struct Directory {
    std::filesystem::path path;
    Directory() {
        char pattern[] = "/tmp/fstore-fha-control-rpc-XXXXXX";
        if (!::mkdtemp(pattern)) throw std::runtime_error("mkdtemp failed");
        path = pattern;
    }
    ~Directory() { std::error_code ignored; std::filesystem::remove_all(path, ignored); }
};

// Gate only the RPC dispatch, retaining the real persistent storage path.
// This makes owner progress observable without relying on disk timing.
class WriteGate final : public wire::MetaChunkService {
    fha::MetaService& service_;
    struct Call { google::protobuf::RpcController* controller; const wire::WriteRequest* request;
                  wire::WriteResponse* response; google::protobuf::Closure* done; };
    std::mutex mutex_;
    std::condition_variable changed_;
    bool held_ = false, checkpoint_only_ = false;
    std::vector<Call> waiting_;
public:
    explicit WriteGate(fha::MetaService& service) : service_(service) {}
    void hold(bool checkpoint_only = false) { std::lock_guard lock(mutex_); held_ = true; checkpoint_only_ = checkpoint_only; }
    bool wait() {
        std::unique_lock lock(mutex_);
        return changed_.wait_for(lock, std::chrono::seconds(2), [&] { return !waiting_.empty(); });
    }
    void release() {
        std::vector<Call> calls;
        { std::lock_guard lock(mutex_); held_ = false; calls.swap(waiting_); }
        for (const auto& call : calls) service_.Write(call.controller, call.request, call.response, call.done);
    }
    void Write(google::protobuf::RpcController* c, const wire::WriteRequest* q,
               wire::WriteResponse* r, google::protobuf::Closure* d) override {
        { std::lock_guard lock(mutex_); if (held_ && (!checkpoint_only_ || q->data().starts_with("FJM1") && q->data().size() > 4 && q->data()[4] == 5)) { waiting_.push_back({c,q,r,d}); changed_.notify_all(); return; } }
        service_.Write(c,q,r,d);
    }
#define FORWARD(name, request, response) \
    void name(google::protobuf::RpcController* c, const wire::request* q, wire::response* r, google::protobuf::Closure* d) override { service_.name(c,q,r,d); }
    FORWARD(Create, CreateRequest, CreateResponse)
    FORWARD(Read, ReadRequest, ReadResponse)
    FORWARD(Fence, FenceRequest, FenceResponse)
    FORWARD(Inventory, InventoryRequest, InventoryResponse)
    FORWARD(CloseJournal, CloseRequest, WriteResponse)
    FORWARD(RetireJournal, RetireRequest, WriteResponse)
    FORWARD(InstallRoot, InstallRootRequest, WriteResponse)
#undef FORWARD
};

struct MetaNode {
    fha::MetaService service;
    WriteGate gate{service};
    brpc::Server server;
    std::string endpoint;
    explicit MetaNode(const std::filesystem::path& path) : service(path) {
        check(server.AddService(&gate, brpc::SERVER_DOESNT_OWN_SERVICE) == 0, "add metadata service failed");
        check(server.Start("127.0.0.1:0", nullptr) == 0, "start metadata service failed");
        endpoint = butil::endpoint2str(server.listen_address()).c_str();
    }
    void stop() { gate.release(); server.Stop(0); server.Join(); }
    ~MetaNode() { stop(); }
};

// Exercise the same borrowed owner dispatch from an actual bRPC handler. A
// direct C++ call from the test thread cannot expose bthread OS-worker migration.
class BlobRpc final : public master_wire::FMasterService {
public:
    explicit BlobRpc(fha::ControlService& control) : control_(control) {}
    void CreateBlob(google::protobuf::RpcController*, const master_wire::CreateBlobRequest* request,
                    master_wire::CreateBlobResponse* response, google::protobuf::Closure* done) override {
        control_.create_blob_async(*request, *response, {done});
    }
private:
    fha::ControlService& control_;
};

struct Master {
    std::unique_ptr<fha::ControlService> service;
    std::unique_ptr<BlobRpc> blob_service;
    brpc::Server server;
    brpc::Channel channel;
    control::FhaService_Stub stub{&channel};
    master_wire::FMasterService_Stub blob_stub{&channel};

    Master(const std::filesystem::path& path, const control::Config& config, master::Store* store = nullptr) {
        std::string text;
        check(google::protobuf::TextFormat::PrintToString(config, &text), "encode control config failed");
        { std::ofstream file(path); file << text; check(bool(file), "write control config failed"); }
        service = std::make_unique<fha::ControlService>(path, store);
        check(server.AddService(service.get(), brpc::SERVER_DOESNT_OWN_SERVICE) == 0, "add control service failed");
        if (store) {
            blob_service = std::make_unique<BlobRpc>(*service);
            check(server.AddService(blob_service.get(), brpc::SERVER_DOESNT_OWN_SERVICE) == 0, "add Blob service failed");
        }
        check(server.Start("127.0.0.1:0", nullptr) == 0, "start control service failed");
        brpc::ChannelOptions options;
        options.protocol = brpc::PROTOCOL_BAIDU_STD;
        options.timeout_ms = 10000; options.max_retry = 0;
        const std::string endpoint = butil::endpoint2str(server.listen_address()).c_str();
        check(channel.Init(endpoint.c_str(), &options) == 0, "control channel failed");
    }
    ~Master() { server.Stop(0); server.Join(); }

    template<class Request, class Response>
    Response call(void (control::FhaService_Stub::*method)(google::protobuf::RpcController*, const Request*,
                  Response*, google::protobuf::Closure*), const Request& request, wire::Code expected = wire::OK) {
        brpc::Controller controller;
        Response response;
        (stub.*method)(&controller, &request, &response, nullptr);
        if (controller.Failed()) throw std::runtime_error(request.GetTypeName() + " transport failed: " + controller.ErrorText());
        check(response.has_status(), "control RPC omitted status");
        if (response.status().code() != expected) {
            throw std::runtime_error(request.GetTypeName() + ": expected " + wire::Code_Name(expected) + ", got " +
                wire::Code_Name(response.status().code()) + ": " + response.status().message());
        }
        if (expected != wire::OK) check(!response.status().message().empty(), "error response omitted explanation");
        return response;
    }
    control::StatusResponse status(std::uint32_t id = 1) {
        control::ShardRequest request; request.set_shard_id(id);
        return call(&control::FhaService_Stub::Status, request);
    }
    void bootstrap(std::uint32_t id = 1) {
        control::ShardRequest request; request.set_shard_id(id);
        const auto response = call(&control::FhaService_Stub::Bootstrap, request);
        check(response.has_shard() && response.shard().shard_id() == id, "bootstrap omitted shard identity");
    }
    control::CampaignResponse campaign(std::uint32_t id = 1) {
        control::ShardRequest request; request.set_shard_id(id);
        return call(&control::FhaService_Stub::Campaign, request);
    }
    control::DataResponse set(std::string_view key, std::string_view value, std::uint32_t id = 1,
                              wire::Code expected = wire::OK) {
        control::ProposeRequest request; request.set_shard_id(id);
        request.set_key(key.data(), key.size()); request.set_value(value.data(), value.size());
        return call(&control::FhaService_Stub::Propose, request, expected);
    }
    control::LocalGetResponse get(std::string_view key, std::uint32_t id = 1, wire::Code expected = wire::OK) {
        control::LocalGetRequest request; request.set_shard_id(id); request.set_key(key.data(), key.size());
        return call(&control::FhaService_Stub::LocalGet, request, expected);
    }
    control::DataResponse snapshot(std::uint32_t id = 1, wire::Code expected = wire::OK) {
        control::ShardRequest request; request.set_shard_id(id);
        return call(&control::FhaService_Stub::Snapshot, request, expected);
    }
    master_wire::CreateBlobResponse create_rpc(const master_wire::CreateBlobRequest& request,
                                               master_wire::Code expected = master_wire::OK) {
        brpc::Controller controller;
        master_wire::CreateBlobResponse response;
        blob_stub.CreateBlob(&controller, &request, &response, nullptr);
        if (controller.Failed()) throw std::runtime_error("Blob RPC transport failed: " + controller.ErrorText());
        check(response.has_status(), "Blob RPC omitted status");
        if (response.status().code() != expected) throw std::runtime_error("unexpected Blob RPC status: " + response.status().message());
        if (expected != master_wire::OK) check(!response.status().message().empty(), "Blob RPC error omitted explanation");
        return response;
    }
};

struct Cluster {
    Directory directory;
    std::vector<std::unique_ptr<MetaNode>> nodes;
    Cluster() {
        for (unsigned i = 0; i < 5; ++i) nodes.push_back(std::make_unique<MetaNode>(directory.path / std::to_string(i)));
    }
    std::unique_ptr<Master> master(const std::string& node, bool kv = true, master::Store* store = nullptr, std::uint64_t capacity = 16384,
                                   unsigned heartbeat_ms = 100) {
        control::Config config;
        config.set_node_id(node); config.set_bucket_count(16); config.set_capacity(capacity);
        // Use the normal 1000 ms manual-election RPC budget. These cases run
        // real fsyncs and verify protocol semantics, not sub-50 ms disk latency.
        // Timeout/failure detection is exercised separately by the lease onebox.
        config.set_automatic_election(false); config.set_kv_fsm(kv); config.set_replicate_configuration(false);
        config.set_heartbeat_interval_ms(heartbeat_ms); config.set_election_timeout_ms(std::max(1000u, 3 * heartbeat_ms));
        for (const auto& voter : nodes) config.add_meta_endpoints(voter->endpoint);
        for (unsigned i = 0; i < 2; ++i) {
            auto* shard = config.add_shards(); shard->set_id(i + 1); shard->set_root_chunk_id(chunkstore::metaspace::root(shard->id()));
            auto* range = shard->add_buckets(); range->set_begin(i * 8); range->set_end((i + 1) * 8);
        }
        return std::make_unique<Master>(directory.path / (node + ".pbtxt"), config, store);
    }
};

void checkpoint_rpc_keeps_shard_business_running() {
    Cluster cluster;
    auto node = cluster.master("checkpoint-online", true, nullptr, 32768);
    node->bootstrap(); node->campaign(); node->set("old", std::string(12000, 'a'));
    for (auto& peer : cluster.nodes) peer->gate.hold(true);
    auto snapshot = std::async(std::launch::async, [&] { return node->snapshot(); });
    const bool arrived = cluster.nodes.front()->gate.wait();
    // FMaster's periodic Status used to act as a FIFO barrier behind Snapshot.
    // Exercise both the real RPC and the explicit synchronous wrapper before
    // enqueuing business work; neither may wait for the checkpoint gate.
    auto probe = std::async(std::launch::async, [&] {
        const auto remote = node->status();
        control::ShardRequest request; request.set_shard_id(1);
        control::StatusResponse local;
        brpc::Controller controller;
        brpc::ControllerPrivateAccessor(&controller).set_request_protocol(brpc::PROTOCOL_BAIDU_STD);
        node->service->Status(&controller, &request, &local, nullptr);
        return remote.shard().leader() && local.status().code() == wire::OK &&
               local.shard().leader() && remote.shard().last_applied() == 1;
    });
    const bool probe_progressed = probe.wait_for(std::chrono::milliseconds(250)) == std::future_status::ready;
    auto business = std::async(std::launch::async, [&] {
        const auto written = node->set("new", "online"); const auto value = node->get("new");
        return written.lsn() == 2 && value.found() && value.value() == "online";
    });
    const bool progressed = business.wait_for(std::chrono::milliseconds(250)) == std::future_status::ready;
    const bool pending = snapshot.wait_for(std::chrono::milliseconds(0)) != std::future_status::ready;
    for (auto& peer : cluster.nodes) peer->gate.release();
    const auto result = snapshot.get(); const auto correct = business.get(); const auto observed = probe.get();
    check(arrived && probe_progressed && observed && progressed && pending && correct && result.lsn() == 1,
          "Snapshot/Status RPC blocked same-shard online operations or captured the wrong LSN");
    check(node->status().shard().last_applied() == 2, "snapshot completion lost concurrent writes");
}

void status_async_completes_success_and_rejection_once() {
    Cluster cluster;
    auto node = cluster.master("status-callback", true);
    node->bootstrap(); node->campaign();
    struct Completion final : google::protobuf::Closure {
        std::mutex mutex;
        std::condition_variable changed;
        unsigned calls = 0;
        void Run() override { std::lock_guard lock(mutex); ++calls; changed.notify_all(); }
        void wait() {
            std::unique_lock lock(mutex);
            check(changed.wait_for(lock, std::chrono::seconds(2), [&] { return calls != 0; }),
                  "StatusAsync did not complete");
            check(calls == 1, "StatusAsync completed more than once");
        }
    };
    for (unsigned scenario = 0; scenario != 3; ++scenario) {
        brpc::Controller controller;
        if (scenario != 2)
            brpc::ControllerPrivateAccessor(&controller).set_request_protocol(brpc::PROTOCOL_BAIDU_STD);
        control::ShardRequest request; request.set_shard_id(scenario == 1 ? 999 : 1);
        control::StatusResponse response;
        Completion completion;
        node->service->StatusAsync(&controller, &request, &response, {&completion});
        completion.wait();
        if (scenario == 0)
            check(!controller.Failed() && response.status().code() == wire::OK && response.shard().leader(),
                  "StatusAsync failed to return owner state");
        else if (scenario == 1)
            check(!controller.Failed() && response.status().code() == wire::NOT_FOUND && !response.has_shard(),
                  "StatusAsync admission failure lost its error");
        else
            check(controller.Failed() && !response.has_shard(), "StatusAsync accepted unsupported protocol");
    }
}

void recovery_status_does_not_wait_for_owner_and_gc_is_safe() {
    Cluster cluster;
    auto node = cluster.master("maintenance", true, nullptr, 16384, 60000);
    node->bootstrap();
    for (auto& peer : cluster.nodes) peer->gate.hold();
    auto campaign = std::async(std::launch::async, [&] { return node->campaign(); });
    bool arrived = true;
    for (auto& peer : cluster.nodes) arrived = peer->gate.wait() && arrived;
    control::ShardRequest request; request.set_shard_id(1);
    auto progress = std::async(std::launch::async, [&] { return node->call(&control::FhaService_Stub::RecoveryStatus, request); });
    const bool available = progress.wait_for(std::chrono::milliseconds(250)) == std::future_status::ready;
    for (auto& peer : cluster.nodes) peer->gate.release(); // Never leave futures blocked on assertion failure.
    const auto observed = progress.get(); campaign.get();
    check(arrived && available && observed.phase() == control::RECOVERY_ELECTING && observed.attempts() == 1,
          "recovery diagnostics waited behind blocked owner IO");
    for (unsigned i = 0; i < 8; ++i) node->set("key" + std::to_string(i), std::string(5000, 'x'));
    node->snapshot();
    const auto before = node->status();
    check(before.shard().shared_checkpoint_lsn() == 8 && before.shard().shared_checkpoint_parts() > 1 &&
          before.shard().shared_checkpoint_bytes() > 40000, "checkpoint status is not the published checkpoint");
    control::GarbageCollectRequest gc; gc.set_shard_id(1);
    node->call(&control::FhaService_Stub::CollectGarbage, gc, wire::INVALID_ARGUMENT);
    gc.set_budget(1025); node->call(&control::FhaService_Stub::CollectGarbage, gc, wire::INVALID_ARGUMENT);
    gc.set_budget(16);
    const auto cleaned = node->call(&control::FhaService_Stub::CollectGarbage, gc);
    check(cleaned.shard().gc_retired_chunks() > 0 && cleaned.shard().last_applied() == 8,
          "manual GC did not retire history or consumed an LSN");
    check(node->get("key7").value() == std::string(5000, 'x'), "manual GC lost a live value");
    auto next = cluster.master("maintenance-next", true, nullptr, 16384, 60000);
    next->call(&control::FhaService_Stub::CollectGarbage, gc, wire::CONFLICT);
    next->campaign();
    const auto completed = next->call(&control::FhaService_Stub::RecoveryStatus, request);
    check(completed.phase() == control::RECOVERY_COMPLETE && completed.applied_lsn() == 8 &&
          completed.checkpoint_bytes() == completed.checkpoint_processed_bytes(), "recovery status did not reach the applied boundary");
    check(next->get("key0").value() == std::string(5000, 'x'), "takeover after manual GC lost checkpoint");
    request.set_shard_id(99); next->call(&control::FhaService_Stub::RecoveryStatus, request, wire::NOT_FOUND);
}

void queued_rpc_write_does_not_block_owner_read() {
    Cluster cluster;
    // Keep periodic maintenance out of this scheduling test. It deliberately
    // drains outstanding writes before acting as a control barrier.
    auto node = cluster.master("async-rows", true, nullptr, 16384, 60000);
    node->bootstrap(); node->campaign(); node->set("key", "before");
    for (auto& peer : cluster.nodes) peer->gate.hold();
    auto first = std::async(std::launch::async, [&] { return node->set("key", "first"); });
    bool arrived = true;
    for (auto& peer : cluster.nodes) arrived = peer->gate.wait() && arrived;
    auto second = std::async(std::launch::async, [&] { return node->set("key", "second"); });
    auto read = std::async(std::launch::async, [&] { return node->get("key"); });
    const bool progressed = read.wait_for(std::chrono::milliseconds(250)) == std::future_status::ready;
    const bool write_pending = first.wait_for(std::chrono::milliseconds(0)) != std::future_status::ready;
    // Always release before assertions/future destruction, including failures.
    for (auto& peer : cluster.nodes) peer->gate.release();
    const auto old = read.get(); const auto one = first.get(), two = second.get();
    check(arrived && progressed && write_pending, "waiting quorum occupied the owner or blocked independent read");
    check(old.value() == "before" && old.last_applied() == 1, "read exposed uncommitted row");
    check(one.lsn() == 2 && two.lsn() == 3 && node->get("key").value() == "second", "queued RPC writes lost same-row order");
    // Exercise descriptor reuse and queued control barrier after write drain.
    check(node->snapshot().lsn() == 3, "checkpoint did not follow queued writes");
    check(node->set("key", "after").lsn() == 4, "drained row could not accept another RPC");
}

void explicit_step_down_and_takeover() {
    Cluster cluster; auto a = cluster.master("step-primary"), b = cluster.master("step-standby");
    a->bootstrap(); a->campaign(); a->set("key", "before");
    a->snapshot();
    control::ShardRequest request; request.set_shard_id(1);
    b->call(&control::FhaService_Stub::StepDown, request, wire::CONFLICT);
    const auto stopped = a->call(&control::FhaService_Stub::StepDown, request);
    check(!stopped.shard().leader() && stopped.shard().last_applied() == 1, "StepDown RPC did not stop leader or changed FSM LSN");
    a->set("key", "forbidden", 1, wire::CONFLICT);
    a->snapshot(1, wire::CONFLICT);
    a->call(&control::FhaService_Stub::StepDown, request, wire::CONFLICT);
    const auto resumed = b->campaign();
    check(resumed.shard().leader() && resumed.shard().last_applied() == 1 && b->get("key").value() == "before",
          "standby could not recover after explicit StepDown");
    check(b->set("key", "after").lsn() == 2, "StepDown created a business LSN gap");
    for (unsigned i = 0; i < 3; ++i) cluster.nodes[i]->stop();
    b->call(&control::FhaService_Stub::StepDown, request, wire::UNAVAILABLE);
    check(!b->status().shard().leader(), "failed StepDown retained local leadership");
    b->set("key", "unsafe", 1, wire::CONFLICT);
}

void membership_rpc_redirect_and_takeover() {
    Cluster cluster; auto primary = cluster.master("member-primary"), standby = cluster.master("member-standby");
    MetaNode replacement(cluster.directory.path / "replacement");
    primary->bootstrap(); primary->campaign(); primary->set("committed", "before"); primary->snapshot();
    const auto before = primary->status().shard();
    control::ChangeMemberRequest request;
    request.set_shard_id(1); request.set_change_id("replace-voter-e"); request.set_epoch(1);
    request.set_old_root(before.root_chunk_id()); request.set_new_root(chunkstore::metaspace::transfer_root(before.root_chunk_id(), 1, 9999802));
    request.set_manifest_id(before.manifest_id()); request.set_excluded(16);
    for (unsigned i = 0; i < 5; ++i) {
        request.add_old_members(cluster.nodes[i]->endpoint);
        request.add_new_members(i == 4 ? replacement.endpoint : cluster.nodes[i]->endpoint);
    }
    standby->call(&control::FhaService_Stub::ChangeMember, request, wire::CONFLICT);
    auto invalid = request; invalid.set_excluded(31);
    primary->call(&control::FhaService_Stub::ChangeMember, invalid, wire::INVALID_ARGUMENT);
    const auto changed = primary->call(&control::FhaService_Stub::ChangeMember, request);
    check(changed.shard().root_chunk_id() == request.new_root() && changed.shard().config_epoch() == 1 &&
        changed.shard().members(4) == replacement.endpoint && changed.shard().leader(), "ChangeMember RPC omitted active configuration");
    primary->call(&control::FhaService_Stub::ChangeMember, request);
    check(primary->set("committed", "after").lsn() == 2, "member change consumed user LSN");
    const auto elected_manifest = primary->status().shard().manifest_id();
    auto restarted = cluster.master("member-restarted");
    const auto retried = restarted->call(&control::FhaService_Stub::ChangeMember, request);
    check(!retried.shard().leader() && retried.shard().manifest_id() == elected_manifest,
          "completed ChangeMember retry forced election");
    // A successful write can precede publication of its commit watermark.
    // Exercise the real idle-heartbeat/follower timers instead of assuming an
    // immediate quorum tail in the ChangeMember response.
    const auto caught_up = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (restarted->get("committed").value() != "after" && std::chrono::steady_clock::now() < caught_up)
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    check(restarted->get("committed").value() == "after", "follower missed the published commit watermark");
    check(primary->set("healthy", "leader").lsn() == 3 && primary->status().shard().manifest_id() == elected_manifest,
          "restarted follower retry fenced healthy RPC leader");
    primary.reset(); cluster.nodes[4]->stop();
    const auto takeover = standby->campaign();
    check(takeover.shard().config_epoch() == 1 && takeover.shard().root_chunk_id() == request.new_root() &&
        standby->get("committed").value() == "after", "standby did not follow old root to new members");
    check(standby->set("continued", "yes").lsn() == 4, "new root could not serve after primary exit");
    check(standby->status(2).shard().config_epoch() == 0, "member change leaked into another shard");
}

void membership_rpc_with_unavailable_retained_voter() {
    Cluster cluster; auto primary = cluster.master("degraded-primary");
    MetaNode replacement(cluster.directory.path / "replacement");
    primary->bootstrap(); primary->campaign(); primary->set("key", "committed");
    const auto before = primary->status().shard();
    control::ChangeMemberRequest request;
    request.set_shard_id(1); request.set_change_id("replace-offline-e"); request.set_epoch(1);
    request.set_old_root(before.root_chunk_id()); request.set_new_root(chunkstore::metaspace::transfer_root(before.root_chunk_id(), 1, 9999802));
    request.set_manifest_id(before.manifest_id()); request.set_excluded(16);
    for (unsigned i = 0; i < 5; ++i) {
        request.add_old_members(cluster.nodes[i]->endpoint);
        request.add_new_members(i == 4 ? replacement.endpoint : cluster.nodes[i]->endpoint);
    }
    cluster.nodes[2]->stop(); cluster.nodes[4]->stop(); // C/E down, A/B/D/F remain.
    const auto changed = primary->call(&control::FhaService_Stub::ChangeMember, request);
    check(changed.shard().leader() && changed.shard().root_chunk_id() == request.new_root() &&
          primary->get("key").value() == "committed", "degraded RPC destination failed to activate");
    check(primary->set("key", "continued").lsn() == 2, "degraded RPC transfer lost ability to write");
}

void offline_storage_heartbeats_keep_manifest() {
    Cluster cluster; auto primary = cluster.master("quorum-heartbeats");
    primary->bootstrap(); primary->campaign(); primary->set("key", "committed");
    const auto before = primary->status().shard();
    fha::RpcReplica storage(cluster.nodes[0]->endpoint, 1000);
    const auto root = storage.read(before.root_chunk_id()).data;
    cluster.nodes[4]->stop();
    // The real owner timer keeps appending heartbeats while one storage RPC
    // endpoint is down. It must not consume a new Paxos slot each interval.
    std::this_thread::sleep_for(std::chrono::milliseconds(1500));
    const auto after = primary->status().shard();
    check(after.leader() && after.slot() == before.slot() && after.manifest_id() == before.manifest_id() &&
          storage.read(before.root_chunk_id()).data == root, "offline endpoint caused heartbeat elections");
    check(primary->set("key", "continued").lsn() == 2 && primary->get("key").value() == "continued",
          "surviving quorum could not continue writing");
}

void startup_routing_and_error_contract() {
    Cluster cluster;
    auto master = cluster.master("typed");
    const auto initial = master->status();
    check(initial.has_shard() && initial.shard().shard_id() == 1 && initial.shard().node_id() == "typed" &&
          initial.shard().fsm_enabled() && !initial.shard().leader() && !initial.shard().automatic_election() &&
          initial.shard().last_applied() == 0, "initial control status is wrong");
    master->get("absent", 1, wire::UNAVAILABLE);
    master->set("key", "value", 1, wire::CONFLICT);
    master->snapshot(1, wire::CONFLICT);

    control::ShardRequest missing; missing.set_shard_id(99);
    master->call(&control::FhaService_Stub::Status, missing, wire::NOT_FOUND);
    master->call(&control::FhaService_Stub::Bootstrap, missing, wire::NOT_FOUND);
    master->call(&control::FhaService_Stub::Campaign, missing, wire::NOT_FOUND);
    master->get("key", 99, wire::NOT_FOUND); master->set("key", "value", 99, wire::NOT_FOUND);
    master->snapshot(99, wire::NOT_FOUND);
    for (const auto seq : {std::uint64_t{0}, chunkstore::ChunkId::max_local_sequence + 1, chunkstore::ChunkId::sequence(chunkstore::ChunkId::max_shard, 0)}) {
        control::RouteBlobRequest request; request.set_seq_id(seq);
        master->call(&control::FhaService_Stub::RouteBlob, request, wire::INVALID_ARGUMENT);
    }
    for (const auto seq : {std::uint64_t{1}, std::uint64_t{42}, chunkstore::ChunkId::max_local_sequence}) {
        control::RouteBlobRequest request; request.set_seq_id(seq);
        const auto response = master->call(&control::FhaService_Stub::RouteBlob, request);
        const auto bucket = chunkstore::hash_chunk_index(seq) % 16;
        check(response.seq_id() == seq && response.bucket() == bucket && response.shard_id() == (bucket < 8 ? 1 : 2),
              "route response does not match fixed bucket mapping");
    }

    master->bootstrap();
    const auto elected = master->campaign();
    check(elected.shard().leader() && elected.shard().last_applied() == 0 && elected.has_recovery() &&
          elected.recovery().last_lsn() == 0, "empty campaign did not initialize FSM");
    control::ShardRequest first; first.set_shard_id(1);
    master->call(&control::FhaService_Stub::Bootstrap, first, wire::CONFLICT);
    const auto absent = master->get("absent");
    check(!absent.found() && absent.value().empty() && absent.last_applied() == 0, "missing key differs from not-ready state");

    control::DataRequest opaque; opaque.set_shard_id(1); opaque.set_data("opaque");
    master->call(&control::FhaService_Stub::Append, opaque, wire::CONFLICT);
    master->call(&control::FhaService_Stub::Checkpoint, opaque, wire::CONFLICT);
    master->set("fmaster/blob/1", "reserved", 1, wire::INVALID_ARGUMENT);
    master->set("fuser/pool/1/data/key", "reserved", 1, wire::INVALID_ARGUMENT);
    master->set("fgroup/pool/1/group/revision", "reserved", 1, wire::INVALID_ARGUMENT);
    master->set("fcoord/pool/1/lease", "reserved", 1, wire::INVALID_ARGUMENT);
    master->set("key", std::string(16384, 'x'), 1, wire::INVALID_ARGUMENT);
    const std::string too_large(fha::max_chunk_bytes + 1, 'x');
    master->set(too_large, "", 1, wire::INVALID_ARGUMENT);
    master->get(too_large, 1, wire::INVALID_ARGUMENT);
    opaque.set_data(too_large);
    master->call(&control::FhaService_Stub::Append, opaque, wire::INVALID_ARGUMENT);
    master->call(&control::FhaService_Stub::Checkpoint, opaque, wire::INVALID_ARGUMENT);
    const auto unchanged = master->status();
    check(unchanged.shard().leader() && unchanged.shard().last_lsn() == 0 && unchanged.shard().last_applied() == 0,
          "input rejection changed leader or consumed a log sequence");
    check(master->snapshot().lsn() == 0, "empty snapshot changed business LSN");
}

void binary_kv_tail_snapshot_and_shard_isolation() {
    Cluster cluster;
    auto a = cluster.master("a");
    a->bootstrap(1); a->bootstrap(2); a->campaign(1); a->campaign(2);
    auto b = cluster.master("b");
    const std::string key("key\0suffix", 10);
    const std::string first("value\0\xff", 7), second("new\0value", 9);
    check(a->set(key, first).lsn() == 1 && a->set("", "").lsn() == 2 && a->set(key, second).lsn() == 3,
          "Set did not return contiguous committed-and-applied LSNs");
    check(a->snapshot().lsn() == 3 && a->set("after", "snapshot").lsn() == 4,
          "snapshot consumed an LSN or post-checkpoint append was lost");
    check(a->set(key, "other-shard", 2).lsn() == 1, "shard LSNs are not independent");
    const auto local = a->get(key);
    check(local.found() && local.value() == second && local.last_applied() == 4, "leader did not apply binary Set before reply");
    const auto separate = a->get(key, 2);
    check(separate.found() && separate.value() == "other-shard" && separate.last_applied() == 1,
          "same key leaked across shards");
    const auto empty = a->get("");
    check(empty.found() && empty.value().empty() && empty.last_applied() == 4, "empty value or key was treated as absent");
    b->set(key, "forbidden", 1, wire::CONFLICT);
    b->snapshot(1, wire::CONFLICT);

    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    bool caught_up = false;
    while (std::chrono::steady_clock::now() < deadline) {
        const auto state = b->status();
        if (state.shard().last_applied() >= 4) {
            const auto read = b->get(key);
            check(read.found() && read.value() == second && read.last_applied() == 4,
                  "follower applied position does not match KV contents");
            check(!state.shard().leader() && state.shard().automatic_campaign_attempts() == 0,
                  "follower performed an election to answer local read");
            caught_up = true; break;
        }
        std::this_thread::yield();
    }
    check(caught_up, "follower did not tail and apply committed log within bounded retry window");
    check(b->get("").found() && b->get("after").value() == "snapshot", "follower lost checkpoint or suffix state");
    const auto recovery = b->campaign();
    check(recovery.shard().leader() && recovery.shard().last_applied() == 4 && recovery.recovery().has_checkpoint() &&
          recovery.recovery().checkpoint_lsn() == 3 && recovery.recovery().entries_size() == 1 &&
          recovery.recovery().entries(0).lsn() == 4, "campaign reply did not expose restored checkpoint and suffix");
    check(b->set(key, "after-takeover").lsn() == 5 && b->snapshot().lsn() == 5,
          "takeover did not preserve proposal sequence");

    auto restarted = cluster.master("fresh-instance");
    const auto rebuilt = restarted->campaign();
    check(rebuilt.shard().last_applied() == 5 && rebuilt.recovery().checkpoint_lsn() == 5,
          "fresh process state did not restore snapshot before campaign returned");
    check(restarted->get(key).value() == "after-takeover" && restarted->get("after").value() == "snapshot" &&
          restarted->get("").found(), "fresh FSM does not match checkpoint contents");
    const auto missing = restarted->get("not-present");
    check(!missing.found() && missing.last_applied() == 5, "missing-key response omitted applied position");
    check(a->get(key, 2).value() == "other-shard", "shard-one takeover altered shard two");
}

void large_kv_checkpoint_has_bounded_campaign_reply() {
    Cluster cluster; auto a = cluster.master("large-a", true, nullptr, fha::max_chunk_bytes);
    a->bootstrap(); a->campaign();
    for (unsigned i = 0; i < 9; ++i) a->set("key" + std::to_string(i), std::string(1 << 20, 'a' + i));
    a->snapshot(); a.reset();
    auto b = cluster.master("large-b", true, nullptr, fha::max_chunk_bytes);
    const auto result = b->campaign();
    check(result.shard().leader() && result.shard().last_applied() == 9 && result.recovery().payload_omitted() &&
          result.recovery().checkpoint_bytes() > fha::max_chunk_bytes && result.ByteSizeLong() < 4096,
          "large KV Campaign tried to return its whole snapshot over one RPC");
    check(b->get("key8").value() == std::string(1 << 20, 'i'), "bounded Campaign reply skipped restoring the actual state");
}

void opaque_mode_and_quorum_failure_contract() {
    Cluster cluster;
    auto a = cluster.master("opaque-a", false);
    a->bootstrap(); a->campaign();
    check(!a->status().shard().fsm_enabled(), "explicit legacy mode enabled FSM");
    a->set("key", "value", 1, wire::CONFLICT);
    a->get("key", 1, wire::CONFLICT); a->snapshot(1, wire::CONFLICT);
    control::DataRequest request; request.set_shard_id(1); request.set_data("first");
    check(a->call(&control::FhaService_Stub::Append, request).lsn() == 1, "legacy append did not advance LSN");
    request.set_data("opaque-snapshot");
    check(a->call(&control::FhaService_Stub::Checkpoint, request).lsn() == 1, "legacy checkpoint changed LSN");
    request.set_data("second");
    check(a->call(&control::FhaService_Stub::Append, request).lsn() == 2, "legacy suffix append failed");
    auto b = cluster.master("opaque-b", false);
    const auto recovered = b->campaign();
    check(!recovered.shard().fsm_enabled() && recovered.shard().last_applied() == 0 && recovered.shard().last_lsn() == 2 &&
          recovered.recovery().checkpoint_data() == "opaque-snapshot" && recovered.recovery().checkpoint_lsn() == 1 &&
          recovered.recovery().entries_size() == 1 && recovered.recovery().entries(0).lsn() == 2 &&
          recovered.recovery().entries(0).data() == "second", "legacy recovery changed opaque payloads or advertised FSM apply");
    request.set_data("third");
    check(b->call(&control::FhaService_Stub::Append, request).lsn() == 3, "legacy takeover cannot append");
    for (unsigned i = 0; i < 3; ++i) cluster.nodes[i]->stop();
    request.set_data("must-not-confirm");
    brpc::Controller controller; control::DataResponse failed;
    b->stub.Append(&controller, &request, &failed, nullptr);
    check(!controller.Failed() && failed.has_status() &&
          (failed.status().code() == wire::UNAVAILABLE || failed.status().code() == wire::CONFLICT) &&
          failed.lsn() == 0 && !failed.status().message().empty(),
          "loss of majority returned successful or malformed mutation response");
    const auto after = b->status();
    check(!after.shard().leader() && after.shard().last_lsn() == 3,
          "failed quorum append remained primary or advanced confirmed LSN");
}

void blob_owner_dispatch_routing_and_catalog_guards() {
    Cluster cluster;
    master::Store store(cluster.directory.path / "blob-store");
    for (unsigned i = 1; i <= 3; ++i) fmaster_test::node(store, i, "a");
    master_wire::SpaceResponse space;
    store.create_space(fmaster_test::creation("logs", master_wire::PlacementPolicy::SINGLE_DATACENTER), space);
    auto node = cluster.master("blob-master", true, &store);
    master_wire::CreateBlobRequest create;
    create.set_space("logs"); create.set_preallocate_chunks(2);
    master_wire::CreateBlobResponse response;
    response.mutable_blob()->set_seq_id(123);
    const auto untouched = response.SerializeAsString();
    check(unit::expect<master::Error>([&] { node->service->create_blob(create, response); }).code() == master_wire::CONFLICT,
          "Blob creation without any local primary was not rejected");
    check(response.SerializeAsString() == untouched, "failed owner selection changed caller response");
    node->bootstrap(1); node->bootstrap(2); node->campaign(2);
    node->service->create_blob(create, response);
    const auto sequence = response.blob().seq_id();
    check(response.has_status() && response.status().code() == master_wire::OK && response.blob().shard_id() == 2 &&
          response.chunks_size() == 2 && chunkstore::hash_chunk_index(sequence) % 16 >= 8,
          "default selection did not use the local primary's Blob bucket range");
    const auto first_chunk = response.chunks(0).chunk_id();
    const auto shard_two_lsn = node->status(2).shard().last_applied();
    create.set_shard_id(1);
    const auto nonleader = unit::expect<master::Error>([&] { node->service->create_blob(create, response); });
    check(nonleader.code() == master_wire::CONFLICT && std::string(nonleader.what()).find("shard 1") != std::string::npos &&
          node->status(2).shard().last_applied() == shard_two_lsn,
          "explicit follower selection rerouted or omitted shard identity");
    create.set_shard_id(99);
    check(unit::expect<master::Error>([&] { node->service->create_blob(create, response); }).code() == master_wire::NOT_FOUND,
          "unknown requested shard did not return NOT_FOUND");
    create.clear_shard_id(); create.set_request_id("invalid token");
    unit::expect<std::invalid_argument>([&] { node->service->create_blob(create, response); });

    for (unsigned n = 0;; ++n) {
        const auto token = "retry-" + std::to_string(n);
        std::uint64_t hash = 14695981039346656037ULL;
        for (const unsigned char byte : token) hash = (hash ^ byte) * 1099511628211ULL;
        if (chunkstore::hash_chunk_index(hash) % 16 < 8) { create.set_request_id(token); break; }
    }
    check(unit::expect<master::Error>([&] { node->service->create_blob(create, response); }).code() == master_wire::CONFLICT,
          "request identity routing fell back to a different leader");
    node->campaign(1);
    node->service->create_blob(create, response);
    const auto deduplicated = response.SerializeAsString();
    const auto shard_one_lsn = node->status(1).shard().last_applied();
    check(response.blob().shard_id() == 1 && chunkstore::hash_chunk_index(response.blob().seq_id()) % 16 < 8,
          "request identity selected wrong owner after campaign");
    node->service->create_blob(create, response);
    check(response.SerializeAsString() == deduplicated && node->status(1).shard().last_applied() == shard_one_lsn,
          "same request identity created a second Blob or consumed a business LSN");

    master_wire::GetBlobRequest get; get.set_seq_id(sequence); get.set_space("logs");
    master_wire::GetBlobResponse found;
    node->service->get_blob(get, found);
    check(found.blob().seq_id() == sequence && found.blob().chunk_count() == 2 && found.leader(),
          "known sequence did not dispatch to its persisted owner");
    master_wire::ListBlobChunksRequest list;
    list.set_seq_id(sequence); list.set_space("logs"); list.set_limit(1);
    master_wire::ListBlobChunksResponse listed;
    node->service->list_blob_chunks(list, listed);
    check(listed.chunk_ids_size() == 1 && listed.chunk_ids(0) == first_chunk && listed.has_next_after_cursor(),
          "owner returned incorrect paginated Chunk inventory");
    list.set_after_cursor(listed.next_after_cursor());
    node->service->list_blob_chunks(list, listed);
    check(listed.chunk_ids_size() == 1 && listed.chunk_ids(0) != first_chunk,
          "exclusive pagination repeated the first Chunk");

    master_wire::AllocateChunksRequest allocate;
    allocate.set_name("logs"); allocate.set_seq_id(sequence); allocate.set_count(1);
    master_wire::AllocateChunksResponse added;
    node->service->allocate_chunks(allocate, added);
    check(added.chunks_size() == 1 && added.chunks(0).chunk_id() != first_chunk,
          "continuation allocation did not use persisted Blob cursor");
    master_wire::LocateChunkRequest locate;
    locate.set_name("logs"); locate.set_chunk_id(added.chunks(0).chunk_id());
    master_wire::LocateChunkResponse located;
    node->service->locate_chunk(locate, located);
    check(located.chunk().chunk_id() == added.chunks(0).chunk_id(), "Chunk ID did not route through its Blob's owner");
    node->service->get_blob(get, found);
    check(found.blob().chunk_count() == 3, "continuation did not update replicated Blob metadata");
    get.set_seq_id(0);
    unit::expect<std::invalid_argument>([&] { node->service->get_blob(get, found); });

    master::Store opaque_store(cluster.directory.path / "opaque-blob-store");
    auto opaque = cluster.master("opaque-blob-master", false, &opaque_store);
    create.clear_request_id(); create.clear_shard_id();
    check(unit::expect<master::Error>([&] { opaque->service->create_blob(create, response); }).code() == master_wire::CONFLICT,
          "configured opaque FHA silently fell through to local Blob allocation");
}

void bthread_error_release_keeps_serving_requests() {
    Cluster cluster;
    master::Store store(cluster.directory.path / "bthread-error-store");
    for (unsigned i = 1; i <= 3; ++i) fmaster_test::node(store, i, "a");
    master_wire::SpaceResponse space;
    store.create_space(fmaster_test::creation("logs", master_wire::PlacementPolicy::SINGLE_DATACENTER), space);
    auto node = cluster.master("bthread-errors", true, &store);
    node->bootstrap(1); node->campaign(1);
    master_wire::CreateBlobRequest original;
    original.set_space("logs"); original.set_preallocate_chunks(1);
    original.set_shard_id(1); original.set_request_id("stable-retry");
    const auto created = node->create_rpc(original);
    const auto applied = node->status(1).shard().last_applied();
    std::vector<std::future<void>> callers;
    for (unsigned i = 0; i < 4; ++i) {
        callers.push_back(std::async(std::launch::async, [&] {
            auto conflict = original;
            conflict.set_preallocate_chunks(2);
            for (unsigned attempt = 0; attempt < 16; ++attempt) {
                const auto failed = node->create_rpc(conflict, master_wire::CONFLICT);
                check(!failed.has_blob() && failed.chunks_size() == 0 &&
                      failed.status().message().find("shard 1") != std::string::npos,
                      "owner error leaked partial response or lost shard context");
                const auto retry = node->create_rpc(original);
                check(retry.blob().seq_id() == created.blob().seq_id() && retry.chunks_size() == 1 &&
                      retry.chunks(0).chunk_id() == created.chunks(0).chunk_id(),
                      "healthy retry after owner exception returned another allocation");
            }
        }));
    }
    for (auto& caller : callers) caller.get();
    const auto state = node->status(1);
    check(state.shard().leader() && state.shard().last_applied() == applied,
          "rejected requests or exact retries changed leadership or consumed LSNs");
    auto fresh = original; fresh.set_request_id("after-errors");
    const auto next = node->create_rpc(fresh);
    check(next.blob().seq_id() != created.blob().seq_id() && node->status(1).shard().last_applied() == applied + 1,
          "server could not commit a fresh operation after repeated owner errors");
}
} // namespace

int main() {
    return unit::run({{"checkpoint RPC keeps shard business running", checkpoint_rpc_keeps_shard_business_running},
        {"status async callback and rejection", status_async_completes_success_and_rejection_once},
        {"live recovery diagnostics and safe manual GC", recovery_status_does_not_wait_for_owner_and_gc_is_safe},
        {"queued RPC writes allow owner reads", queued_rpc_write_does_not_block_owner_read},
        {"membership_rpc_redirect_and_takeover", membership_rpc_redirect_and_takeover},{"explicit_step_down_and_takeover", explicit_step_down_and_takeover},
        {"membership_rpc_with_unavailable_retained_voter", membership_rpc_with_unavailable_retained_voter},
        {"offline_storage_heartbeats_keep_manifest", offline_storage_heartbeats_keep_manifest},
        {"startup_routing_and_error_contract", startup_routing_and_error_contract},
        {"binary_kv_tail_snapshot_and_shard_isolation", binary_kv_tail_snapshot_and_shard_isolation},
        {"large KV checkpoint bounded campaign reply", large_kv_checkpoint_has_bounded_campaign_reply},
        {"opaque_mode_and_quorum_failure_contract", opaque_mode_and_quorum_failure_contract},
        {"blob_owner_dispatch_routing_and_catalog_guards", blob_owner_dispatch_routing_and_catalog_guards},
        {"bthread_error_release_keeps_serving_requests", bthread_error_release_keeps_serving_requests}});
}
