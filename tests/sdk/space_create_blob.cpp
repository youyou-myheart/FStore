#include "sdk/space_client.hpp"
#include "support/unit.hpp"

#include <brpc/closure_guard.h>
#include <brpc/server.h>
#include <butil/endpoint.h>
#include <atomic>
#include <cerrno>

namespace wire = fstore::master::v1;
using unit::check;
namespace {
// Only CreateBlob is implemented: a two-RPC SDK implementation cannot pass.
class Master final : public wire::FMasterService {
public:
    std::atomic<unsigned> calls{0};
    std::atomic<bool> malformed{false};
    void CreateBlob(google::protobuf::RpcController*, const wire::CreateBlobRequest* request,
                    wire::CreateBlobResponse* response, google::protobuf::Closure* done) override {
        brpc::ClosureGuard guard(done);
        const auto sequence = calls.fetch_add(1) + 1;
        if (request->space() != "logs" || !request->has_preallocate_chunks()) {
            response->mutable_status()->set_code(wire::INVALID_ARGUMENT);
            return;
        }
        response->mutable_status();
        auto* blob = response->mutable_blob();
        blob->set_seq_id(sequence); blob->set_space_id(3); blob->set_start_cursor(10);
        for (unsigned i = 0; i < request->preallocate_chunks(); ++i) {
            const auto id = chunkstore::ChunkId(sequence, 3, chunkstore::unhash_index56(10 + i));
            auto* route = response->add_chunks(); route->set_chunk_id(id.str());
            auto* space = route->mutable_space(); space->set_name("logs"); space->set_id(3);
            space->set_total_pgs(chunkstore::global_pg_count); space->set_bound_pgs(200);
            space->mutable_spec()->set_chunk_size(65536); space->mutable_spec()->set_replicas(1);
            auto* pg = route->mutable_pg(); pg->set_id(id.pg()); pg->set_active(true); pg->set_epoch(7);
            auto* replica = pg->add_replicas(); replica->set_server_id("s1"); replica->set_endpoint("127.0.0.1:8101");
        }
        response->set_next_cursor(10 + request->preallocate_chunks());
        if (malformed.load() && response->chunks_size()) {
            response->mutable_chunks(response->chunks_size() - 1)->mutable_space()->set_name("wrong-space");
        }
    }
};
void single_rpc_and_validation_before_caching() {
    Master master; brpc::Server server;
    check(server.AddService(&master, brpc::SERVER_DOESNT_OWN_SERVICE) == 0, "add master service failed");
    check(server.Start("127.0.0.1:0", nullptr) == 0, "start master failed");
    chunkstore::SpaceClient client(butil::endpoint2str(server.listen_address()).c_str(), "logs");
    master.malformed.store(true);
    check(unit::expect<chunkstore::master::RpcError>([&] { client.create_blob(3); }).code() == EPROTO,
          "malformed last Chunk was accepted");
    check(client.replica_pool_stats().cached_clients == 0 && client.replica_pool_stats().misses == 0,
          "partial batch populated the client cache");
    master.malformed.store(false);
    auto blob = client.create_blob(3);
    check(master.calls.load() == 2 && blob.seq_id == 2 && blob.space_id == 3 && blob.start_cursor == 10 &&
          blob.next_cursor == 13 && blob.chunks.size() == 3, "CreateBlob lost metadata or issued extra RPCs");
    for (const auto& chunk : blob.chunks) {
        check(chunk.decoded_id().seq_id == blob.seq_id && chunk.route().pg().epoch() == 7, "wrong sequence or PG epoch");
    }
    check(client.allocate_chunks(2).size() == 2 && master.calls.load() == 3, "convenience batch used legacy RPCs");
    check(client.allocate_chunk().decoded_id().seq_id == 4 && master.calls.load() == 4, "single Chunk used legacy RPCs");
    check(client.create_blob().chunks.size() == 1 && master.calls.load() == 5, "default allocation failed");
    unit::expect<std::invalid_argument>([&] { client.create_blob(0); });
    unit::expect<std::invalid_argument>([&] { client.create_blob(1025); });
    check(master.calls.load() == 5, "invalid count reached master");
    server.Stop(0); server.Join();
}
}
int main() { return unit::run({{"single_rpc_and_validation_before_caching", single_rpc_and_validation_before_caching}}); }
