#include "fserver/chunk_service.hpp"
#include "fserver/chunk_store.hpp"
#include "fha/fha_storage_rpc.hpp"
#include "fmeta/blob_freezer.hpp"
#include "common/chunk_id.hpp"
#include "common/metaspace.hpp"
#include <brpc/server.h>
#include <brpc/controller.h>
#include <brpc/closure_guard.h>
#include <butil/files/scoped_file.h>
#include <mutex>
#include <thread>
#include "sdk/blob_writer.hpp"
#include "sdk/space_client.hpp"
#include "support/unit.hpp"
#include <butil/endpoint.h>
#include <map>

namespace {
using unit::check;
namespace data = fstore::master::v1;
namespace meta = fstore::meta::v1;
struct Directory {
    std::filesystem::path path;
    Directory() { char p[] = "/tmp/blob-writer-XXXXXX"; if (!mkdtemp(p)) throw std::runtime_error("mkdtemp"); path = p; }
    ~Directory() { std::filesystem::remove_all(path); }
};
struct Node {
    chunkstore::ChunkStore store;
    std::unique_ptr<chunkstore::rpc::v1::ChunkService> service;
    brpc::Server server;
    explicit Node(const std::filesystem::path& root) : store(root), service(chunkstore::make_chunk_service(store, 2, 32, {})) {
        check(server.AddService(service.get(), brpc::SERVER_DOESNT_OWN_SERVICE) == 0 && server.Start("127.0.0.1:0", nullptr) == 0, "start FServer");
    }
    ~Node() { server.Stop(0); server.Join(); }
    std::string endpoint() const { return butil::endpoint2str(server.listen_address()).c_str(); }
};
// Metadata transport fault fixture. Persistence and leader takeover of the
// real FinalizeChunk implementation are tested in fmaster_blob_catalog.
struct Catalog {
    std::mutex mutex;
    std::vector<std::string> endpoints;
    std::map<std::string, data::ChunkExtent> extents;
    std::map<std::string, data::ChunkRoute> allocations;
    std::uint64_t next = 1, capacity = 32;
    bool lose_finalize_reply = false, reject_finalize = false, lose_allocate_reply = false;
    unsigned allocation_calls = 0;
    std::string endpoint;
    data::ChunkRoute route(std::uint64_t cursor) const {
        data::ChunkRoute r;
        r.set_chunk_id(chunkstore::ChunkId(chunkstore::ChunkId::sequence(1, 1), 1, chunkstore::unhash_index56(cursor)).str());
        auto* s = r.mutable_space(); s->set_id(1); s->set_name("data"); s->set_total_pgs(chunkstore::global_pg_count); s->set_bound_pgs(200);
        s->mutable_spec()->set_replicas(endpoints.size()); s->mutable_spec()->set_chunk_size(capacity);
        r.mutable_pg()->set_id(cursor % chunkstore::global_pg_count); r.mutable_pg()->set_active(true);
        for (unsigned i = 0; i < endpoints.size(); ++i) {
            auto* target = r.mutable_pg()->add_replicas(); target->set_server_id("s" + std::to_string(i)); target->set_endpoint(endpoints[i]);
        }
        const auto extent = extents.find(r.chunk_id());
        if (extent != extents.end()) *r.mutable_closed() = extent->second;
        return r;
    }
};
struct Master : data::FMasterService {
    Catalog& catalog;
    explicit Master(Catalog& value) : catalog(value) {}
    void ListPools(google::protobuf::RpcController*, const data::ListPoolsRequest*, data::ListPoolsResponse* response, google::protobuf::Closure* done) override {
        brpc::ClosureGuard guard(done); response->mutable_status();
        auto* pool = response->add_pools(); pool->set_id(1); pool->set_name("pool"); pool->set_space("data"); pool->set_space_id(1);
        pool->set_routing_version(2); pool->add_shard_ids(1);
    }
    void List(google::protobuf::RpcController*, const data::ListRequest*, data::ListResponse* response, google::protobuf::Closure* done) override {
        brpc::ClosureGuard guard(done); response->mutable_status();
        auto* node = response->mutable_topology()->add_fmetas(); node->set_id("meta"); node->set_endpoint(catalog.endpoint);
        auto* shard = response->mutable_topology()->mutable_metadata()->add_shards();
        shard->set_id(1); shard->set_space_id(1); shard->set_pool_id(1); shard->add_fmeta_ids("meta");
    }
};
struct Metadata : meta::FMetaService {
    Catalog& catalog;
    explicit Metadata(Catalog& value) : catalog(value) {}
    void CreateBlob(google::protobuf::RpcController*, const data::CreateBlobRequest* request,
                    data::CreateBlobResponse* response, google::protobuf::Closure* done) override {
        brpc::ClosureGuard guard(done); std::lock_guard lock(catalog.mutex); response->mutable_status();
        auto* blob = response->mutable_blob(); blob->set_seq_id(chunkstore::ChunkId::sequence(1, 1)); blob->set_shard_id(1); blob->set_space_id(1); blob->set_space_name("data");
        blob->set_pool_id(1); blob->set_pool_name(request->pool()); blob->set_blob_name(request->blob_name()); blob->set_chunk_count(1);
        *response->add_chunks() = catalog.route(0); response->set_next_cursor(1);
    }
    void AllocateChunks(google::protobuf::RpcController* controller, const data::AllocateChunksRequest* request,
                        data::AllocateChunksResponse* response, google::protobuf::Closure* done) override {
        brpc::ClosureGuard guard(done); std::lock_guard lock(catalog.mutex); ++catalog.allocation_calls;
        auto [found, inserted] = catalog.allocations.try_emplace(request->request_id());
        if (inserted) found->second = catalog.route(catalog.next++);
        response->mutable_status(); *response->add_chunks() = found->second; response->set_next_cursor(catalog.next);
        if (catalog.lose_allocate_reply) { catalog.lose_allocate_reply = false; controller->SetFailed("allocation reply lost after commit"); }
    }
    void FinalizeChunk(google::protobuf::RpcController* controller, const data::FinalizeChunkRequest* request,
                       data::FinalizeChunkResponse* response, google::protobuf::Closure* done) override {
        brpc::ClosureGuard guard(done); std::lock_guard lock(catalog.mutex);
        if (catalog.reject_finalize) { response->mutable_status()->set_code(data::STORAGE_ERROR); return; }
        auto [found, inserted] = catalog.extents.try_emplace(request->chunk_id());
        if (!inserted && found->second.length() != request->length()) { response->mutable_status()->set_code(data::CONFLICT); return; }
        found->second.set_chunk_id(request->chunk_id()); found->second.set_length(request->length()); found->second.set_freeze_pending(request->freeze_pending());
        response->mutable_status(); *response->mutable_closed() = found->second;
        if (catalog.lose_finalize_reply) { catalog.lose_finalize_reply = false; controller->SetFailed("finalization reply lost after commit"); }
    }
    void LocateChunk(google::protobuf::RpcController*, const data::LocateChunkRequest* request,
                     data::LocateChunkResponse* response, google::protobuf::Closure* done) override {
        brpc::ClosureGuard guard(done); std::lock_guard lock(catalog.mutex); response->mutable_status();
        *response->mutable_chunk() = catalog.route(chunkstore::hash_index56(chunkstore::ChunkId::parse(request->chunk_id()).index));
    }
};
struct Fixture {
    Directory dir;
    std::vector<std::unique_ptr<Node>> nodes;
    Catalog catalog;
    Master master{catalog}; Metadata metadata{catalog}; brpc::Server server;
    explicit Fixture(unsigned count = 3) {
        for (unsigned i = 0; i < count; ++i) {
            auto path = dir.path / std::to_string(i); std::filesystem::create_directories(path);
            nodes.push_back(std::make_unique<Node>(path)); catalog.endpoints.push_back(nodes.back()->endpoint());
        }
        check(server.AddService(&master, brpc::SERVER_DOESNT_OWN_SERVICE) == 0 &&
              server.AddService(&metadata, brpc::SERVER_DOESNT_OWN_SERVICE) == 0 && server.Start("127.0.0.1:0", nullptr) == 0, "start metadata fixture");
        catalog.endpoint = butil::endpoint2str(server.listen_address()).c_str();
    }
    ~Fixture() { server.Stop(0); server.Join(); }
    void seal(unsigned i, const std::string& id) { nodes[i]->store.seal_for_repair(id, 0); }
    data::ChunkExtent extent(const std::string& id) { std::lock_guard lock(catalog.mutex); return catalog.extents.at(id); }
};
void partial_write_rolls_and_records_length() {
    for (bool freeze_quorum : {false, true}) {
        Fixture f;
        chunkstore::BlobWriter writer(f.catalog.endpoint, "pool", "blob", "create");
        writer.append("abc"); const auto old = writer.chunk_id();
        f.seal(2, old); if (freeze_quorum) f.seal(1, old);
        const auto appended = writer.append("def");
        check(appended.offset == 3 && appended.length == 3 && writer.length() == 6 && writer.chunk_id() != old, "failed append did not roll over once");
        const auto extent = f.extent(old);
        check(extent.length() == 3 && extent.freeze_pending() == !freeze_quorum, "old logical length or quorum Freeze result differs");
        check(f.nodes[0]->store.read_chunk(old, 0, 6) == "abcdef", "failed old append tail was discarded");
        for (auto& node : f.nodes) check(node->store.read_chunk(writer.chunk_id(), 0, 3) == "def", "replacement payload differs");
        chunkstore::meta::DistributedClient client(f.catalog.endpoint, "pool");
        check(chunkstore::read_blob_chunk(client, old, 0, 3).to_string() == "abc", "logical read lost acknowledged prefix");
        unit::expect<std::out_of_range>([&] { chunkstore::read_blob_chunk(client, old, 3, 3); });
        chunkstore::SpaceClient space(f.catalog.endpoint, f.catalog.endpoint, "data");
        const auto reopened = space.open_chunk(old);
        unit::expect<std::out_of_range>([&] { reopened.read(3, 3); });
        unit::expect<std::logic_error>([&] { reopened.append(3, "x", 0); });
        writer.close(); writer.close();
        check(f.extent(writer.chunk_id()).length() == 3 && !f.extent(writer.chunk_id()).freeze_pending(), "close did not finalize replacement");
    }
}
void metadata_failure_blocks_replacement() {
    for (bool lost_reply : {false, true}) {
        Fixture f; chunkstore::BlobWriter writer(f.catalog.endpoint, "pool", "blob", "create");
        writer.append("abc"); const auto old = writer.chunk_id(); f.seal(2, old);
        { std::lock_guard lock(f.catalog.mutex); f.catalog.reject_finalize = !lost_reply; f.catalog.lose_finalize_reply = lost_reply; }
        unit::expect<std::exception>([&] { writer.append("def"); });
        { std::lock_guard lock(f.catalog.mutex); check(f.catalog.allocation_calls == 0, "replacement allocated before boundary confirmation"); f.catalog.reject_finalize = false; }
        check(writer.chunk_id() == old && writer.length() == 3, "failed metadata transition advanced acknowledged data");
        writer.append("def");
        check(writer.chunk_id() != old && writer.length() == 6 && f.extent(old).length() == 3, "finalization retry changed length or duplicated data");
        check(f.nodes[0]->store.inspect_chunk(old).length == 6, "retry wrote the abandoned Chunk again");
        writer.close();
    }
}
void uncertain_allocation_and_capacity_rotation() {
    Fixture f; f.catalog.capacity = 4;
    chunkstore::BlobWriter writer(f.catalog.endpoint, "pool", "blob", "create");
    unit::expect<std::invalid_argument>([&] { writer.append("oversized"); });
    writer.append("abcd"); const auto old = writer.chunk_id();
    { std::lock_guard lock(f.catalog.mutex); f.catalog.lose_allocate_reply = true; }
    unit::expect<std::exception>([&] { writer.append("ef"); });
    check(writer.length() == 4 && writer.chunk_id() == old, "uncertain allocation changed writer position");
    writer.append("ef");
    { std::lock_guard lock(f.catalog.mutex); check(f.catalog.allocations.size() == 1 && f.catalog.next == 2, "allocation retry leaked another Chunk ID"); }
    writer.close(); check(writer.length() == 6 && f.extent(old).length() == 4, "capacity rotation lost a boundary");
    unit::expect<std::logic_error>([&] { writer.append("g"); });
}
void five_replica_freeze_quorum() {
    Fixture f(5); const auto id = f.catalog.route(0).chunk_id();
    for (auto& node : f.nodes) { node->store.create_chunk(id, 32); node->store.append(id, "abc"); }
    f.nodes[0]->store.append(id, "x"); f.nodes[1]->store.append(id, "x");
    chunkstore::ReplicatedChunkClient client(f.catalog.endpoints);
    check(client.freeze_chunk(id, 3) == 3, "3/5 Freeze quorum was rejected");
    unit::expect<chunkstore::ReplicaCommitError>([&] { client.freeze_chunk(id, 4); });
}
void recovery_freezer_collects_real_lengths_and_persists() {
    Fixture f;const auto route=f.catalog.route(0);const auto& id=route.chunk_id();
    for(unsigned i=0;i<2;++i) {
        f.nodes[i]->store.create_chunk(id,32);
        f.nodes[i]->store.append(id,i==0?"abc":"abcdef");
    }
    auto freezer=chunkstore::meta::make_blob_freezer();const auto lengths=freezer->Freeze(route).get();
    check(lengths.size()==3 && lengths[0]==3 && lengths[1]==6 && !lengths[2],
          "physical Freeze confused a missing replica with an empty file");
    for(unsigned i=0;i<2;++i)check(f.nodes[i]->store.inspect_chunk(id).state==chunkstore::State::Frozen,
                                 "Freeze RPC returned before publishing the frozen state");
    f.nodes[0].reset();f.nodes[0]=std::make_unique<Node>(f.dir.path/"0");
    check(f.nodes[0]->store.inspect_chunk(id).state==chunkstore::State::Frozen &&
          f.nodes[0]->store.read_chunk(id,0,3)=="abc","Freeze state/data did not survive store restart");
}
void recovery_freezer_distinguishes_empty_missing_and_offline() {
    Fixture f(5);const auto route=f.catalog.route(0);const auto& id=route.chunk_id();
    for(unsigned i=0;i<3;++i) {
        f.nodes[i]->store.create_chunk(id,32);
        if(i)f.nodes[i]->store.append(id,std::string(i,'x'));
    }
    f.nodes[4]->server.Stop(0);f.nodes[4]->server.Join();
    const auto lengths=chunkstore::meta::make_blob_freezer()->Freeze(route).get();
    check(lengths.size()==5 && lengths[0].has_value() && *lengths[0]==0 && lengths[1]==1 && lengths[2]==2 &&
          !lengths[3] && !lengths[4],"empty, missing and disconnected Freeze outcomes were conflated");
}
void recovery_freezer_rejects_duplicate_endpoints_before_io() {
    Fixture f;auto route=f.catalog.route(0);const auto& id=route.chunk_id();
    for(auto& node:f.nodes){node->store.create_chunk(id,32);node->store.append(id,"abc");}
    route.mutable_pg()->mutable_replicas(2)->set_endpoint(route.pg().replicas(0).endpoint());
    unit::expect<std::runtime_error>([&]{chunkstore::meta::make_blob_freezer()->Freeze(route).get();});
    for(auto& node:f.nodes)check(node->store.inspect_chunk(id).state==chunkstore::State::Open,
                               "invalid topology froze data before endpoint validation");
}
void recovery_freezer_carries_current_pg_epoch() {
    Fixture f;auto route=f.catalog.route(0);const auto& id=route.chunk_id();
    for(auto& node:f.nodes) {
        node->store.create_chunk(id,32);node->store.append(id,"abc");
        node->store.inventory().fence(route.pg().id(),10,0,chunkstore::PGMode::Source);
        node->store.inventory().fence(route.pg().id(),10,0,chunkstore::PGMode::Active);
    }
    auto freezer=chunkstore::meta::make_blob_freezer();
    for(const auto& length:freezer->Freeze(route).get())check(!length,"stale PG epoch was counted as a Freeze ACK");
    for(auto& node:f.nodes)check(node->store.inspect_chunk(id,10).state==chunkstore::State::Open,
                               "stale epoch physically froze a current replica");
    route.mutable_pg()->set_epoch(10);
    for(const auto& length:freezer->Freeze(route).get())check(length==3,"current PG epoch did not reach the data server");
}
}
int main() { return unit::run({
    {"partial writes, quorum Freeze and logical read bounds", partial_write_rolls_and_records_length},
    {"metadata failure and lost acknowledgement", metadata_failure_blocks_replacement},
    {"uncertain allocation and capacity rotation", uncertain_allocation_and_capacity_rotation},
    {"five-replica Freeze requires three acknowledgements", five_replica_freeze_quorum},
    {"FMeta freezer RPC collects lengths and survives restart",recovery_freezer_collects_real_lengths_and_persists},
    {"FMeta freezer RPC distinguishes empty, missing and offline",recovery_freezer_distinguishes_empty_missing_and_offline},
    {"FMeta freezer rejects duplicate endpoints before I/O",recovery_freezer_rejects_duplicate_endpoints_before_io},
    {"FMeta freezer RPC enforces current PG epoch",recovery_freezer_carries_current_pg_epoch}}); }
