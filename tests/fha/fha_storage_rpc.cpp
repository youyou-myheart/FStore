#include "support/chunk_ids.hpp"
#include "fha/fha_storage_rpc.hpp"
#include "common/metaspace.hpp"
#include "support/unit.hpp"

#include <brpc/channel.h>
#include <brpc/closure_guard.h>
#include <brpc/controller.h>
#include <brpc/server.h>
#include <butil/endpoint.h>
#include <atomic>
#include <algorithm>
#include <array>
#include <barrier>
#include <filesystem>
#include <unistd.h>

namespace fha = chunkstore::fha;
namespace wire = fstore::fha::v1;
using unit::check;
namespace {
struct Directory {
    std::filesystem::path path;
    Directory() {
        char name[] = "/tmp/fstore-fha-head-rpc-XXXXXX";
        if (!::mkdtemp(name)) throw std::runtime_error("mkdtemp failed");
        path = name;
    }
    ~Directory() { std::error_code ignored; std::filesystem::remove_all(path, ignored); }
};

void real_head_has_no_payload() {
    Directory directory;
    fha::MetaService service(directory.path);
    brpc::Server server;
    check(server.AddService(&service, brpc::SERVER_DOESNT_OWN_SERVICE) == 0, "add metadata service failed");
    check(server.Start("127.0.0.1:0", nullptr) == 0, "start metadata service failed");
    const std::string endpoint = butil::endpoint2str(server.listen_address()).c_str();
    fha::RpcReplica peer(endpoint);
    peer.create_paxos(chunkstore::metaspace::root(1), 8192);
    const auto root_dir = directory.path / ("pg-" + std::to_string(chunkstore::metaspace::pg(chunkstore::metaspace::root(1))));
    check(std::filesystem::exists(root_dir / (chunkstore::metaspace::root(1) + ".paxos")), "RPC did not persist root guard");
    std::filesystem::remove(root_dir / (chunkstore::metaspace::root(1) + ".meta"));
    unit::expect<fha::Conflict>([&] { peer.create_paxos(chunkstore::metaspace::root(1), 8192); });
    unit::expect<fha::Conflict>([&] { peer.create(chunkstore::metaspace::root(1), 8192); });
    peer.create(test::part("chunk"), 256 * 1024);
    check(peer.head(test::part("chunk")).length == 0, "empty head length is missing or invalid");
    const std::string payload(128 * 1024 + 11, '\0');
    fha::CompletionSignal completion;
    auto pending = peer.begin_write(test::part("chunk"), 0, payload, false, completion);
    while (!pending->ready()) { const auto generation = completion.generation(); if (!pending->ready()) completion.wait(generation); }
    pending->finish(); pending.reset();
    const auto head = peer.head(test::part("chunk"));
    check(head.length == payload.size() && head.capacity == 256 * 1024 && !head.sealed, "wrong head metadata");
    check(peer.read(test::part("chunk")).data == payload, "head broke full read");
    const auto range = peer.read_range(test::part("chunk"), 65530, 100);
    check(range.offset == 65530 && range.length == payload.size() && range.data == payload.substr(65530, 100), "range RPC lost logical bounds");

    brpc::Channel channel;
    brpc::ChannelOptions options;
    options.protocol = brpc::PROTOCOL_BAIDU_STD;
    options.timeout_ms = 1000; options.max_retry = 0;
    check(channel.Init(endpoint.c_str(), &options) == 0, "raw metadata channel failed");
    wire::MetaChunkService_Stub stub(&channel);
    wire::ReadRequest request;
    request.set_space("metaspace"); request.set_pg_id(chunkstore::metaspace::pg(test::part("chunk"))); request.set_chunk_id(test::part("chunk")); request.set_head_only(true);
    wire::ReadResponse response;
    brpc::Controller controller;
    stub.Read(&controller, &request, &response, nullptr);
    check(!controller.Failed() && response.has_status() && response.status().code() == wire::OK &&
          response.has_logical_length() && response.logical_length() == payload.size() &&
          response.data().empty() && response.ByteSizeLong() < 256 && controller.response_attachment().empty(),
          "head RPC transmitted the log body or omitted explicit length");

    peer.write(test::part("chunk"), payload.size(), {}, true);
    const auto sealed = peer.head(test::part("chunk"));
    check(sealed.sealed && sealed.length == payload.size(), "sealed head changed length");
    const auto full = peer.read(test::part("chunk"));
    check(full.sealed && full.data == payload, "seal lost full-read data");
    controller.Reset(); response.Clear(); request.set_head_only(false);
    stub.Read(&controller, &request, &response, nullptr);
    check(!controller.Failed() && response.status().code() == wire::OK && response.has_logical_length() &&
          response.logical_length() == response.data().size() && response.data() == payload,
          "full response length does not describe its payload");
    controller.Reset(); response.Clear(); request.set_space("meta"); request.set_head_only(true);
    stub.Read(&controller, &request, &response, nullptr);
    check(!controller.Failed() && response.status().code() == wire::INVALID_ARGUMENT &&
          response.data().empty() && !response.has_logical_length(), "head bypassed the meta namespace");
    request.set_space("metaspace"); request.set_pg_id(chunkstore::metaspace::pg(test::part("chunk")));
    controller.Reset(); response.Clear(); stub.Read(&controller, &request, &response, nullptr);
    check(response.status().code() == wire::OK && response.logical_length() == payload.size(), "canonical metaspace route failed");
    request.set_pg_id(request.pg_id() == 9999999 ? 9999800 : request.pg_id() + 1);
    controller.Reset(); response.Clear(); stub.Read(&controller, &request, &response, nullptr);
    check(response.status().code() == wire::INVALID_ARGUMENT, "wrong system PG accepted");
    request.clear_pg_id(); controller.Reset(); response.Clear(); stub.Read(&controller, &request, &response, nullptr);
    check(response.status().code() == wire::INVALID_ARGUMENT, "new metaspace client omitted PG");
    const auto path = directory.path / ("pg-" + std::to_string(chunkstore::metaspace::pg(test::part("chunk")))) / (test::part("chunk") + ".meta");
    check(std::filesystem::exists(path) && !std::filesystem::exists(directory.path / (test::part("chunk") + ".meta")), "RPC bypassed system PG storage");
    peer.create_journal(test::part("retired"), 8192); peer.write(test::part("retired"), 0, "FJM1log");
    const auto retired_pg = chunkstore::metaspace::pg(test::part("retired"));
    service.store().fence_pg(retired_pg, 0, 42, 1);
    unit::expect<fha::Conflict>([&] { peer.retire_journal(test::part("retired")); });
    wire::RetireRequest retire; retire.set_space("metaspace"); retire.set_chunk_id(test::part("retired")); retire.set_pg_id(retired_pg); retire.set_recovery_token(42);
    wire::WriteResponse retired_response; controller.Reset();
    stub.RetireJournal(&controller, &retire, &retired_response, nullptr);
    check(!controller.Failed() && retired_response.status().code() == wire::OK, "PG repair did not propagate GC tombstone");
    const auto inventory = service.store().inventory(retired_pg, "", 100);
    check(std::any_of(inventory.begin(), inventory.end(), [](const auto& e) { return e.id == test::part("retired") && e.retired; }), "retired RPC omitted inventory tombstone");
    service.store().fence_pg(retired_pg, 0, 42, 0);
    fha::RpcReplica current(endpoint, 1000, 42);
    current.retire_journal(test::part("retired"));
    unit::expect<fha::NotFound>([&] { current.read(test::part("retired")); });
    unit::expect<fha::Conflict>([&] { current.create_journal(test::part("retired"), 8192); });
    server.Stop(0); server.Join();
}

class ReplyFixture final : public wire::MetaChunkService {
public:
    std::atomic<unsigned> mode{0};
    std::array<std::atomic<unsigned>, 8> ports{};
    void Create(google::protobuf::RpcController*, const wire::CreateRequest*, wire::CreateResponse* response,
                google::protobuf::Closure* done) override {
        brpc::ClosureGuard guard(done); response->mutable_status();
        response->set_paxos_guarded(mode.load() == 10);
    }
    void Read(google::protobuf::RpcController* controller, const wire::ReadRequest* request,
              wire::ReadResponse* response, google::protobuf::Closure* done) override {
        brpc::ClosureGuard guard(done);
        const auto port = static_cast<unsigned>(static_cast<brpc::Controller*>(controller)->remote_side().port);
        for (auto& slot : ports) {
            auto observed = slot.load(std::memory_order_relaxed);
            if (observed == port) break;
            if (!observed && (slot.compare_exchange_strong(observed, port) || observed == port)) break;
        }
        response->mutable_status(); response->set_capacity(64); response->set_logical_length(3);
        if (!request->head_only()) response->set_data("abc");
        switch (mode.load()) {
        case 1: response->clear_logical_length(); break; // Old responder ignores the new option.
        case 2: response->set_logical_length(65); break;
        case 3: response->set_data("abc"); break;
        case 4: response->set_capacity(0); break;
        case 5: response->set_capacity(fha::max_chunk_bytes + 1); break;
        case 6: response->set_logical_length(4); break;
        case 7: response->clear_status(); break;
        case 8: response->mutable_status()->set_code(static_cast<wire::Code>(99)); break;
        case 9: static_cast<brpc::Controller*>(controller)->response_attachment().append("unexpected"); break;
        default: break;
        }
    }
};

void connection_lanes_bound_shared_sockets() {
    ReplyFixture fixture;
    brpc::Server server;
    check(server.AddService(&fixture, brpc::SERVER_DOESNT_OWN_SERVICE) == 0, "add lane fixture failed");
    check(server.Start("127.0.0.1:0", nullptr) == 0, "start lane fixture failed");
    const std::string endpoint = butil::endpoint2str(server.listen_address()).c_str();
    for (const unsigned lanes : {0u, 65u, ~0u}) {
        unit::expect<std::invalid_argument>([&] { fha::RpcReplica peer(endpoint, 1000, 0, {lanes}); });
    }
    for (const unsigned lanes : {1u, 2u, 3u, 4u, 64u}) {
        for (auto& port : fixture.ports) port.store(0);
        std::barrier ready(4), finished(4);
        std::array<std::exception_ptr, 4> errors{};
        std::array<std::jthread, 4> owners;
        for (unsigned i = 0; i < owners.size(); ++i) owners[i] = std::jthread([&, i] {
            std::unique_ptr<fha::RpcReplica> peer;
            try { peer = std::make_unique<fha::RpcReplica>(endpoint, 1000, 0, fha::RpcReplicaOptions{lanes}); }
            catch (...) { errors[i] = std::current_exception(); }
            ready.arrive_and_wait();
            if (peer) try {
                for (unsigned n = 0; n < 8; ++n)
                    check(peer->head_async(test::part("chunk")).get().length == 3, "lane changed async RPC result");
            } catch (...) { errors[i] = std::current_exception(); }
            // Keep every channel alive until all owners finish using it.
            finished.arrive_and_wait();
        });
        for (auto& owner : owners) owner.join();
        for (const auto& error : errors) if (error) std::rethrow_exception(error);
        const auto sockets = static_cast<unsigned>(std::count_if(fixture.ports.begin(), fixture.ports.end(),
            [](const auto& port) { return port.load() != 0; }));
        check(sockets == std::min(lanes, 4u), "fixed owners did not share the configured number of sockets");
    }
    server.Stop(0); server.Join();
}

void legacy_and_malformed_responses() {
    ReplyFixture fixture;
    brpc::Server server;
    check(server.AddService(&fixture, brpc::SERVER_DOESNT_OWN_SERVICE) == 0, "add response fixture failed");
    check(server.Start("127.0.0.1:0", nullptr) == 0, "start response fixture failed");
    fha::RpcReplica peer(butil::endpoint2str(server.listen_address()).c_str());
    unit::expect<fha::Conflict>([&] { peer.create_paxos(chunkstore::metaspace::root(1), 8192); });
    fixture.mode.store(10); peer.create_paxos(chunkstore::metaspace::root(1), 8192); fixture.mode.store(0);
    check(peer.head(test::part("chunk")).length == 3, "valid head response rejected");
    for (const unsigned mode : {1, 2, 3, 4, 5, 7, 8, 9}) {
        fixture.mode.store(mode);
        unit::expect<fha::Corrupt>([&] { peer.head(test::part("chunk")); });
    }
    fixture.mode.store(1);
    unit::expect<fha::Corrupt>([&] { peer.read(test::part("chunk")); });
    fixture.mode.store(0);
    unit::expect<fha::Corrupt>([&] { peer.read_range(test::part("chunk"), 0, 3); });
    for (const unsigned mode : {2, 4, 5, 6, 7, 8, 9}) {
        fixture.mode.store(mode);
        unit::expect<fha::Corrupt>([&] { peer.read(test::part("chunk")); });
    }
    server.Stop(0); server.Join();
}
} // namespace

int main() {
    return unit::run({{"real_head_has_no_payload", real_head_has_no_payload},
        {"connection_lanes_bound_shared_sockets", connection_lanes_bound_shared_sockets},
        {"legacy_and_malformed_responses", legacy_and_malformed_responses}});
}
