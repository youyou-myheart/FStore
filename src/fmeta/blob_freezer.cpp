#include "fmeta/blob_freezer.hpp"
#include "sdk/chunk_client.hpp"
#include <set>
namespace chunkstore::meta {
namespace {
class RpcBlobFreezer final : public BlobFreezer {
public:
    async::Task<bool> Delete(std::string id,std::string endpoint) override {
        ClientOptions options;options.connect_timeout_ms=100;options.timeout_ms=100;
        ChunkClient client(endpoint,options);
        try {co_await client.delete_chunk_async(std::move(id),true);co_return true;}
        catch(const RpcError&) {} catch(const RemoteChunkError&) {}
        co_return false;
    }
    async::Task<std::vector<std::optional<std::uint64_t>>> Freeze(
        const ::fstore::master::v1::ChunkRoute& route) override {
        std::vector<std::unique_ptr<ChunkClient>> clients;
        std::set<std::string> endpoints;
        ClientOptions options; options.pg_epoch=route.pg().epoch(); options.connect_timeout_ms=100; options.timeout_ms=100;
        for(const auto& replica:route.pg().replicas()) {
            if(!endpoints.insert(replica.endpoint()).second) throw std::runtime_error("duplicate Freeze replica endpoint");
            clients.push_back(std::make_unique<ChunkClient>(replica.endpoint(),options));
        }
        std::vector<async::Task<std::uint64_t>> calls;
        calls.reserve(clients.size());
        for(const auto& client:clients) calls.push_back(client->freeze_chunk_async(route.chunk_id()));
        std::vector<std::optional<std::uint64_t>> lengths(clients.size());
        for(std::size_t i=0;i<calls.size();++i) {
            try {lengths[i]=co_await calls[i];} catch(const RpcError&) {} catch(const RemoteChunkError&) {}
        }
        co_return lengths;
    }
};
}
std::shared_ptr<BlobFreezer> make_blob_freezer(){return std::make_shared<RpcBlobFreezer>();}
}
