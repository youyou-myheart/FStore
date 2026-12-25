#include "sdk/fmaster_client.hpp"

#include "common/rpc/async_rpc.hpp"
#include <brpc/channel.h>
#include <brpc/controller.h>

#include <cerrno>

namespace chunkstore::master {
namespace {
template<class Response>
void check_response(const brpc::Controller& controller, const Response& response) {
    if (controller.Failed()) throw RpcError(controller.ErrorCode(), controller.ErrorText());
    if (!response.has_status()) throw RpcError(EPROTO, "missing status in FMaster response");
    if (response.status().code() != wire::OK) {
        throw RemoteError(response.status().code(), response.status().message());
    }
}
}

struct Client::Impl {
    brpc::Channel channel;
    wire::FMasterService_Stub stub{&channel};

    Impl(const std::string& endpoint, int connect_timeout_ms, int timeout_ms) {
        if (endpoint.empty() || endpoint.find('\0') != std::string::npos) {
            throw std::invalid_argument("FMaster endpoint must be non-empty and contain no NUL bytes");
        }
        brpc::ChannelOptions options;
        options.protocol = brpc::PROTOCOL_BAIDU_STD;
        options.connection_type = brpc::CONNECTION_TYPE_SINGLE;
        options.connect_timeout_ms = connect_timeout_ms;
        options.timeout_ms = timeout_ms;
        options.max_retry = 0;
        if (channel.Init(endpoint.c_str(), &options) != 0) {
            throw std::invalid_argument("could not initialize FMaster bRPC channel for " + endpoint);
        }
    }
};

Client::Client(const std::string& endpoint, int connect_timeout_ms, int timeout_ms)
    : impl_(std::make_unique<Impl>(endpoint, connect_timeout_ms, timeout_ms)) {}
Client::~Client() = default;

std::uint64_t Client::set_shard_scheduling(const wire::SetShardSchedulingRequest& request) const {
    brpc::Controller controller; wire::MutationResponse response;
    impl_->stub.SetShardScheduling(&controller, &request, &response, nullptr); check_response(controller, response); return response.revision();
}
std::uint64_t Client::set_meta(const wire::SetMetaRequest& request) const {
    wire::MutationResponse response; brpc::Controller controller;
    impl_->stub.SetMeta(&controller, &request, &response, nullptr); check_response(controller, response); return response.revision();
}
std::uint64_t Client::remove_meta(const wire::RemoveMetaRequest& request) const {
    wire::MutationResponse response; brpc::Controller controller;
    impl_->stub.RemoveMeta(&controller, &request, &response, nullptr); check_response(controller, response); return response.revision();
}
std::uint64_t Client::set_shard_hosts(const wire::SetShardHostsRequest& request) const {
    wire::MutationResponse response; brpc::Controller controller;
    impl_->stub.SetShardHosts(&controller, &request, &response, nullptr); check_response(controller, response); return response.revision();
}
std::uint64_t Client::set_metadata_layout(const wire::SetMetadataLayoutRequest& request) const {
    wire::MutationResponse response; brpc::Controller controller;
    impl_->stub.SetMetadataLayout(&controller, &request, &response, nullptr); check_response(controller, response); return response.revision();
}

wire::ListResponse Client::list(const std::string& server_id) const { return list_async(server_id).get(); }
async::Task<wire::ListResponse> Client::list_async(std::string server_id) const {
    wire::ListRequest request;
    request.set_server_id(server_id);
    wire::ListResponse response;
    brpc::Controller controller;
    co_await async::rpc(controller, [&](google::protobuf::Closure* done) { impl_->stub.List(&controller, &request, &response, done); });
    check_response(controller, response);
    if (!response.has_topology()) throw RpcError(EPROTO, "missing topology in FMaster list response");
    co_return response;
}

std::uint64_t Client::set_server(const wire::SetServerRequest& request) const {
    wire::MutationResponse response;
    brpc::Controller controller;
    impl_->stub.SetServer(&controller, &request, &response, nullptr);
    check_response(controller, response);
    return response.revision();
}

std::uint64_t Client::set_disk(const wire::SetDiskRequest& request) const {
    wire::MutationResponse response;
    brpc::Controller controller;
    impl_->stub.SetDisk(&controller, &request, &response, nullptr);
    check_response(controller, response);
    return response.revision();
}

std::uint64_t Client::set_server_state(const wire::SetServerStateRequest& request) const {
    wire::MutationResponse response;
    brpc::Controller controller;
    impl_->stub.SetServerState(&controller, &request, &response, nullptr);
    check_response(controller, response);
    return response.revision();
}

std::uint64_t Client::set_disk_state(const wire::SetDiskStateRequest& request) const {
    wire::MutationResponse response;
    brpc::Controller controller;
    impl_->stub.SetDiskState(&controller, &request, &response, nullptr);
    check_response(controller, response);
    return response.revision();
}

std::uint64_t Client::remove_server(const wire::RemoveServerRequest& request) const {
    wire::MutationResponse response;
    brpc::Controller controller;
    impl_->stub.RemoveServer(&controller, &request, &response, nullptr);
    check_response(controller, response);
    return response.revision();
}

std::uint64_t Client::remove_disk(const wire::RemoveDiskRequest& request) const {
    wire::MutationResponse response;
    brpc::Controller controller;
    impl_->stub.RemoveDisk(&controller, &request, &response, nullptr);
    check_response(controller, response);
    return response.revision();
}

std::uint64_t Client::apply_config(const wire::ApplyConfigRequest& request) const {
    wire::MutationResponse response;
    brpc::Controller controller;
    impl_->stub.ApplyConfig(&controller, &request, &response, nullptr);
    check_response(controller, response);
    return response.revision();
}

wire::ValidateConfigResponse Client::validate_config(const wire::ValidateConfigRequest& request) const {
    wire::ValidateConfigResponse response;
    brpc::Controller controller;
    impl_->stub.ValidateConfig(&controller, &request, &response, nullptr);
    check_response(controller, response);
    if (!response.has_topology()) throw RpcError(EPROTO, "missing validated configuration");
    return response;
}

wire::ProbeNowResponse Client::probe_now(const std::string& server_id) const {
    wire::ProbeNowRequest request;
    request.set_server_id(server_id);
    wire::ProbeNowResponse response;
    brpc::Controller controller;
    impl_->stub.ProbeNow(&controller, &request, &response, nullptr);
    check_response(controller, response);
    return response;
}

wire::SpaceResponse Client::create_space(const wire::CreateSpaceRequest& request) const {
    wire::SpaceResponse response;
    brpc::Controller controller;
    impl_->stub.CreateSpace(&controller, &request, &response, nullptr);
    check_response(controller, response);
    return response;
}

wire::SpaceResponse Client::bind_pgs(const wire::BindPGsRequest& request) const {
    wire::SpaceResponse response;
    brpc::Controller controller;
    impl_->stub.BindPGs(&controller, &request, &response, nullptr);
    check_response(controller, response);
    return response;
}

wire::SpaceResponse Client::unbind_pgs(const wire::BindPGsRequest& request) const {
    wire::SpaceResponse response;
    brpc::Controller controller;
    impl_->stub.UnbindPGs(&controller, &request, &response, nullptr);
    check_response(controller, response);
    return response;
}

wire::ListRecoveriesResponse Client::list_recoveries(const wire::ListRecoveriesRequest& request) const {
    wire::ListRecoveriesResponse response;
    brpc::Controller controller;
    impl_->stub.ListRecoveries(&controller, &request, &response, nullptr);
    check_response(controller, response);
    return response;
}

wire::ListPGPoolResponse Client::list_pg_pool(const wire::ListPGPoolRequest& request) const {
    wire::ListPGPoolResponse response;
    brpc::Controller controller;
    impl_->stub.ListPGPool(&controller, &request, &response, nullptr);
    check_response(controller, response);
    return response;
}

wire::ResolveFHAResponse Client::resolve_fha(const wire::ResolveFHARequest& request) const {
    wire::ResolveFHAResponse response; brpc::Controller controller;
    impl_->stub.ResolveFHA(&controller, &request, &response, nullptr); check_response(controller, response); return response;
}
wire::PoolResponse Client::create_pool(const wire::CreatePoolRequest& request) const {
    wire::PoolResponse response; brpc::Controller controller;
    impl_->stub.CreatePool(&controller, &request, &response, nullptr); check_response(controller, response); return response;
}
wire::SplitPoolShardResponse Client::split_pool_shard(const wire::SplitPoolShardRequest& request) const {
    wire::SplitPoolShardResponse response; brpc::Controller controller;
    impl_->stub.SplitPoolShard(&controller, &request, &response, nullptr); check_response(controller, response); return response;
}
wire::MergePoolShardsResponse Client::merge_pool_shards(const wire::MergePoolShardsRequest& request) const {
    wire::MergePoolShardsResponse response; brpc::Controller controller;
    impl_->stub.MergePoolShards(&controller, &request, &response, nullptr); check_response(controller, response); return response;
}
wire::ListPoolsResponse Client::list_pools(const wire::ListPoolsRequest& request) const { return list_pools_async(request).get(); }
async::Task<wire::ListPoolsResponse> Client::list_pools_async(wire::ListPoolsRequest request) const {
    wire::ListPoolsResponse response; brpc::Controller controller;
    co_await async::rpc(controller, [&](google::protobuf::Closure* done) { impl_->stub.ListPools(&controller, &request, &response, done); }); check_response(controller, response); co_return response;
}
wire::ListSpacesResponse Client::list_spaces(const wire::ListSpacesRequest& request) const { return list_spaces_async(request).get(); }
async::Task<wire::ListSpacesResponse> Client::list_spaces_async(wire::ListSpacesRequest request) const {
    wire::ListSpacesResponse response;
    brpc::Controller controller;
    co_await async::rpc(controller, [&](google::protobuf::Closure* done) { impl_->stub.ListSpaces(&controller, &request, &response, done); });
    check_response(controller, response);
    co_return response;
}

wire::ListPGsResponse Client::list_pgs(const wire::ListPGsRequest& request) const { return list_pgs_async(request).get(); }
async::Task<wire::ListPGsResponse> Client::list_pgs_async(wire::ListPGsRequest request) const {
    wire::ListPGsResponse response;
    brpc::Controller controller;
    co_await async::rpc(controller, [&](google::protobuf::Closure* done) { impl_->stub.ListPGs(&controller, &request, &response, done); });
    check_response(controller, response);
    co_return response;
}

wire::AllocateBlobsResponse Client::allocate_blobs(const wire::AllocateBlobsRequest& request) const { return allocate_blobs_async(request).get(); }
async::Task<wire::AllocateBlobsResponse> Client::allocate_blobs_async(wire::AllocateBlobsRequest request) const {
    wire::AllocateBlobsResponse response;
    brpc::Controller controller;
    co_await async::rpc(controller, [&](google::protobuf::Closure* done) { impl_->stub.AllocateBlobs(&controller, &request, &response, done); });
    check_response(controller, response);
    co_return response;
}

wire::CreateBlobResponse Client::create_blob(const wire::CreateBlobRequest& request) const { return create_blob_async(request).get(); }
async::Task<wire::CreateBlobResponse> Client::create_blob_async(wire::CreateBlobRequest request) const {
    wire::CreateBlobResponse response;
    brpc::Controller controller;
    co_await async::rpc(controller, [&](google::protobuf::Closure* done) { impl_->stub.CreateBlob(&controller, &request, &response, done); });
    check_response(controller, response);
    co_return response;
}

wire::GetBlobResponse Client::get_blob(const wire::GetBlobRequest& request) const { return get_blob_async(request).get(); }
async::Task<wire::GetBlobResponse> Client::get_blob_async(wire::GetBlobRequest request) const {
    wire::GetBlobResponse response;
    brpc::Controller controller;
    co_await async::rpc(controller, [&](google::protobuf::Closure* done) { impl_->stub.GetBlob(&controller, &request, &response, done); });
    check_response(controller, response);
    co_return response;
}

wire::ListBlobChunksResponse Client::list_blob_chunks(const wire::ListBlobChunksRequest& request) const { return list_blob_chunks_async(request).get(); }
async::Task<wire::ListBlobChunksResponse> Client::list_blob_chunks_async(wire::ListBlobChunksRequest request) const {
    wire::ListBlobChunksResponse response;
    brpc::Controller controller;
    co_await async::rpc(controller, [&](google::protobuf::Closure* done) { impl_->stub.ListBlobChunks(&controller, &request, &response, done); });
    check_response(controller, response);
    co_return response;
}

wire::AllocateChunksResponse Client::allocate_chunks(const wire::AllocateChunksRequest& request) const { return allocate_chunks_async(request).get(); }
async::Task<wire::AllocateChunksResponse> Client::allocate_chunks_async(wire::AllocateChunksRequest request) const {
    wire::AllocateChunksResponse response;
    brpc::Controller controller;
    co_await async::rpc(controller, [&](google::protobuf::Closure* done) { impl_->stub.AllocateChunks(&controller, &request, &response, done); });
    check_response(controller, response);
    co_return response;
}

wire::LocateChunkResponse Client::locate_chunk(const wire::LocateChunkRequest& request) const { return locate_chunk_async(request).get(); }
async::Task<wire::LocateChunkResponse> Client::locate_chunk_async(wire::LocateChunkRequest request) const {
    wire::LocateChunkResponse response;
    brpc::Controller controller;
    co_await async::rpc(controller, [&](google::protobuf::Closure* done) { impl_->stub.LocateChunk(&controller, &request, &response, done); });
    check_response(controller, response);
    co_return response;
}

wire::FinalizeChunkResponse Client::finalize_chunk(const wire::FinalizeChunkRequest& request) const { return finalize_chunk_async(request).get(); }
async::Task<wire::FinalizeChunkResponse> Client::finalize_chunk_async(wire::FinalizeChunkRequest request) const {
    wire::FinalizeChunkResponse response; brpc::Controller call;
    co_await async::rpc(call, [&](google::protobuf::Closure* done) { impl_->stub.FinalizeChunk(&call, &request, &response, done); }); check_response(call, response); co_return response;
}

} // namespace chunkstore::master
