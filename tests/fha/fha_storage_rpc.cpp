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
    peer.create_paxos("root", 8192);
    const auto root_dir = directory.path / ("pg-" + std::to_string(chunkstore::metaspace::pg("root")));
    check(std::filesystem::exists(root_dir / "root.paxos"), "RPC did not persist root guard");
    std::filesystem::remove(root_dir / "root.meta");
    unit::expect<fha::Conflict>([&] { peer.create_paxos("root", 8192); });
    unit::expect<fha::Conflict>([&] { peer.create("root", 8192); });
    peer.create("chunk", 256 * 1024);
    check(peer.head("chunk").length == 0, "empty head length is missing or invalid");
    const std::string payload(128 * 1024 + 11, '\0');
    fha::CompletionSignal completion;
    auto pending = peer.begin_write("chunk", 0, payload, false, completion);
    while (!pending->ready()) { const auto generation = completion.generation(); if (!pending->ready()) completion.wait(generation); }
    pending->finish(); pending.reset();
    const auto head = peer.head("chunk");
    check(head.length == payload.size() && head.capacity == 256 * 1024 && !head.sealed, "wrong head metadata");
    check(peer.read("chunk").data == payload, "head broke full read");
    const auto range = peer.read_range("chunk", 65530, 100);
    check(range.offset == 65530 && range.length == payload.size() && range.data == payload.substr(65530, 100), "range RPC lost logical bounds");

    brpc::Channel channel;
    brpc::ChannelOptions options;
    options.protocol = brpc::PROTOCOL_BAIDU_STD;
    options.timeout_ms = 1000; options.max_retry = 0;
    check(channel.Init(endpoint.c_str(), &options) == 0, "raw metadata channel failed");
    wire::MetaChunkService_Stub stub(&channel);
    wire::ReadRequest request;
    request.set_space("meta"); request.set_chunk_id("chunk"); request.set_head_only(true);
    wire::ReadResponse response;
    brpc::Controller controller;
    stub.Read(&controller, &request, &response, nullptr);
    check(!controller.Failed() && response.has_status() && response.status().code() == wire::OK &&
          response.has_logical_length() && response.logical_length() == payload.size() &&
          response.data().empty() && response.ByteSizeLong() < 256 && controller.response_attachment().empty(),
          "head RPC transmitted the log body or omitted explicit length");

    peer.write("chunk", payload.size(), {}, true);
    const auto sealed = peer.head("chunk");
    check(sealed.sealed && sealed.length == payload.size(), "sealed head changed length");
    const auto full = peer.read("chunk");
    check(full.sealed && full.data == payload, "seal lost full-read data");
    controller.Reset(); response.Clear(); request.set_head_only(false);
    stub.Read(&controller, &request, &response, nullptr);
    check(!controller.Failed() && response.status().code() == wire::OK && response.has_logical_length() &&
          response.logical_length() == response.data().size() && response.data() == payload,
          "full response length does not describe its payload");
    controller.Reset(); response.Clear(); request.set_space("data"); request.set_head_only(true);
    stub.Read(&controller, &request, &response, nullptr);
    check(!controller.Failed() && response.status().code() == wire::INVALID_ARGUMENT &&
          response.data().empty() && !response.has_logical_length(), "head bypassed the meta namespace");
    request.set_space("metaspace"); request.set_pg_id(chunkstore::metaspace::pg("chunk"));
    controller.Reset(); response.Clear(); stub.Read(&controller, &request, &response, nullptr);
    check(response.status().code() == wire::OK && response.logical_length() == payload.size(), "canonical metaspace route failed");
    request.set_pg_id(request.pg_id() == 9999999 ? 9999800 : request.pg_id() + 1);
    controller.Reset(); response.Clear(); stub.Read(&controller, &request, &response, nullptr);
    check(response.status().code() == wire::INVALID_ARGUMENT, "wrong system PG accepted");
    request.clear_pg_id(); controller.Reset(); response.Clear(); stub.Read(&controller, &request, &response, nullptr);
    check(response.status().code() == wire::INVALID_ARGUMENT, "new metaspace client omitted PG");
    const auto path = directory.path / ("pg-" + std::to_string(chunkstore::metaspace::pg("chunk"))) / "chunk.meta";
    check(std::filesystem::exists(path) && !std::filesystem::exists(directory.path / "chunk.meta"), "RPC bypassed system PG storage");
    peer.create_journal("retired", 8192); peer.write("retired", 0, "FJM1log");
    const auto retired_pg = chunkstore::metaspace::pg("retired");
    service.store().fence_pg(retired_pg, 0, 42, 1);
    unit::expect<fha::Conflict>([&] { peer.retire_journal("retired"); });
    wire::RetireRequest retire; retire.set_space("metaspace"); retire.set_chunk_id("retired"); retire.set_pg_id(retired_pg); retire.set_recovery_token(42);
    wire::WriteResponse retired_response; controller.Reset();
    stub.RetireJournal(&controller, &retire, &retired_response, nullptr);
    check(!controller.Failed() && retired_response.status().code() == wire::OK, "PG repair did not propagate GC tombstone");
    const auto inventory = service.store().inventory(retired_pg, "", 100);
    check(std::any_of(inventory.begin(), inventory.end(), [](const auto& e) { return e.id == "retired" && e.retired; }), "retired RPC omitted inventory tombstone");
    service.store().fence_pg(retired_pg, 0, 42, 0);
    fha::RpcReplica current(endpoint, 1000, 42);
    current.retire_journal("retired");
    unit::expect<fha::NotFound>([&] { current.read("retired"); });
    unit::expect<fha::Conflict>([&] { current.create_journal("retired", 8192); });
    server.Stop(0); server.Join();
}

class ReplyFixture final : public wire::MetaChunkService {
public:
    std::atomic<unsigned> mode{0};
    void Create(google::protobuf::RpcController*, const wire::CreateRequest*, wire::CreateResponse* response,
                google::protobuf::Closure* done) override {
        brpc::ClosureGuard guard(done); response->mutable_status();
        response->set_paxos_guarded(mode.load() == 10);
    }
    void Read(google::protobuf::RpcController* controller, const wire::ReadRequest* request,
              wire::ReadResponse* response, google::protobuf::Closure* done) override {
        brpc::ClosureGuard guard(done);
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

void legacy_and_malformed_responses() {
    ReplyFixture fixture;
    brpc::Server server;
    check(server.AddService(&fixture, brpc::SERVER_DOESNT_OWN_SERVICE) == 0, "add response fixture failed");
    check(server.Start("127.0.0.1:0", nullptr) == 0, "start response fixture failed");
    fha::RpcReplica peer(butil::endpoint2str(server.listen_address()).c_str());
    unit::expect<fha::Conflict>([&] { peer.create_paxos("root", 8192); });
    fixture.mode.store(10); peer.create_paxos("root", 8192); fixture.mode.store(0);
    check(peer.head("chunk").length == 3, "valid head response rejected");
    for (const unsigned mode : {1, 2, 3, 4, 5, 7, 8, 9}) {
        fixture.mode.store(mode);
        unit::expect<fha::Corrupt>([&] { peer.head("chunk"); });
    }
    fixture.mode.store(1);
    check(peer.read("chunk").data == "abc", "legacy full read compatibility lost");
    for (const unsigned mode : {2, 4, 5, 6, 7, 8, 9}) {
        fixture.mode.store(mode);
        unit::expect<fha::Corrupt>([&] { peer.read("chunk"); });
    }
    server.Stop(0); server.Join();
}
} // namespace

int main() {
    return unit::run({{"real_head_has_no_payload", real_head_has_no_payload},
        {"legacy_and_malformed_responses", legacy_and_malformed_responses}});
}
