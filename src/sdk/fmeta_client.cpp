#include "sdk/fmeta_client.hpp"
#include "common/rpc/async_rpc.hpp"
#include <brpc/channel.h>
#include <brpc/controller.h>
#include <cerrno>
namespace chunkstore::meta {
namespace {
template<class Response> void check(const brpc::Controller& call, const Response& response) {
    if (call.Failed()) throw master::RpcError(call.ErrorCode(), call.ErrorText());
    if (!response.has_status()) throw master::RpcError(EPROTO, "FMeta response has no status");
    if (response.status().code() != data::OK) throw master::RemoteError(response.status().code(), response.status().message());
}
}
struct Client::Impl {
    brpc::Channel channel; wire::FMetaService_Stub stub{&channel};
    Impl(const std::string& endpoint, int connect, int timeout) {
        if (endpoint.empty() || endpoint.find('\0') != endpoint.npos) throw std::invalid_argument("invalid FMeta endpoint");
        brpc::ChannelOptions options; options.protocol = brpc::PROTOCOL_BAIDU_STD; options.connection_type = brpc::CONNECTION_TYPE_SINGLE;
        options.connect_timeout_ms = connect; options.timeout_ms = timeout; options.max_retry = 0;
        if (channel.Init(endpoint.c_str(), &options)) throw std::invalid_argument("invalid FMeta endpoint");
    }
};
Client::Client(const std::string& endpoint, int connect, int timeout) : impl_(std::make_unique<Impl>(endpoint, connect, timeout)) {}
Client::~Client() = default;
wire::MetaStatus Client::status() const {
    wire::Empty request; wire::MetaStatus response; brpc::Controller call;
    impl_->stub.Status(&call, &request, &response, nullptr); check(call, response); return response;
}
data::CreateBlobResponse Client::create_blob(const data::CreateBlobRequest& request) const { return create_blob_async(request).get(); }
async::Task<data::CreateBlobResponse> Client::create_blob_async(data::CreateBlobRequest request) const {
    data::CreateBlobResponse response; brpc::Controller call;
    co_await async::rpc(call, [&](google::protobuf::Closure* done) { impl_->stub.CreateBlob(&call, &request, &response, done); }); check(call, response); co_return response;
}
data::AllocateBlobsResponse Client::allocate_blobs(const data::AllocateBlobsRequest& request) const { return allocate_blobs_async(request).get(); }
async::Task<data::AllocateBlobsResponse> Client::allocate_blobs_async(data::AllocateBlobsRequest request) const {
    data::AllocateBlobsResponse response; brpc::Controller call;
    co_await async::rpc(call, [&](google::protobuf::Closure* done) { impl_->stub.AllocateBlobs(&call, &request, &response, done); }); check(call, response); co_return response;
}
data::AllocateChunksResponse Client::allocate_chunks(const data::AllocateChunksRequest& request) const { return allocate_chunks_async(request).get(); }
async::Task<data::AllocateChunksResponse> Client::allocate_chunks_async(data::AllocateChunksRequest request) const {
    data::AllocateChunksResponse response; brpc::Controller call;
    co_await async::rpc(call, [&](google::protobuf::Closure* done) { impl_->stub.AllocateChunks(&call, &request, &response, done); }); check(call, response); co_return response;
}
data::GetBlobResponse Client::get_blob(const data::GetBlobRequest& request) const { return get_blob_async(request).get(); }
async::Task<data::GetBlobResponse> Client::get_blob_async(data::GetBlobRequest request) const {
    data::GetBlobResponse response; brpc::Controller call;
    co_await async::rpc(call, [&](google::protobuf::Closure* done) { impl_->stub.GetBlob(&call, &request, &response, done); }); check(call, response); co_return response;
}
data::ListBlobChunksResponse Client::list_blob_chunks(const data::ListBlobChunksRequest& request) const { return list_blob_chunks_async(request).get(); }
async::Task<data::ListBlobChunksResponse> Client::list_blob_chunks_async(data::ListBlobChunksRequest request) const {
    data::ListBlobChunksResponse response; brpc::Controller call;
    co_await async::rpc(call, [&](google::protobuf::Closure* done) { impl_->stub.ListBlobChunks(&call, &request, &response, done); }); check(call, response); co_return response;
}
data::LocateChunkResponse Client::locate_chunk(const data::LocateChunkRequest& request) const { return locate_chunk_async(request).get(); }
async::Task<data::LocateChunkResponse> Client::locate_chunk_async(data::LocateChunkRequest request) const {
    data::LocateChunkResponse response; brpc::Controller call;
    co_await async::rpc(call, [&](google::protobuf::Closure* done) { impl_->stub.LocateChunk(&call, &request, &response, done); }); check(call, response); co_return response;
}
wire::KVWriteResponse Client::put_kv(const wire::KVPutRequest& request) const { return put_kv_async(request).get(); }
async::Task<wire::KVWriteResponse> Client::put_kv_async(wire::KVPutRequest request) const {
    wire::KVWriteResponse response; brpc::Controller call;
    co_await async::rpc(call, [&](google::protobuf::Closure* done) { impl_->stub.PutKV(&call, &request, &response, done); }); check(call, response); co_return response;
}
wire::KVWriteResponse Client::delete_kv(const wire::KVDeleteRequest& request) const { return delete_kv_async(request).get(); }
async::Task<wire::KVWriteResponse> Client::delete_kv_async(wire::KVDeleteRequest request) const {
    wire::KVWriteResponse response; brpc::Controller call;
    co_await async::rpc(call, [&](google::protobuf::Closure* done) { impl_->stub.DeleteKV(&call, &request, &response, done); }); check(call, response); co_return response;
}
wire::KVWriteResponse Client::write_kv(const wire::KVWriteRequest& request) const { return write_kv_async(request).get(); }
async::Task<wire::KVWriteResponse> Client::write_kv_async(wire::KVWriteRequest request) const {
    wire::KVWriteResponse response; brpc::Controller call;
    co_await async::rpc(call, [&](google::protobuf::Closure* done) { impl_->stub.WriteKV(&call, &request, &response, done); }); check(call, response); co_return response;
}
wire::KVGetResponse Client::get_kv(const wire::KVGetRequest& request) const { return get_kv_async(request).get(); }
async::Task<wire::KVGetResponse> Client::get_kv_async(wire::KVGetRequest request) const {
    wire::KVGetResponse response; brpc::Controller call;
    co_await async::rpc(call, [&](google::protobuf::Closure* done) { impl_->stub.GetKV(&call, &request, &response, done); }); check(call, response); co_return response;
}
wire::KVScanResponse Client::scan_kv(const wire::KVScanRequest& request) const { return scan_kv_async(request).get(); }
async::Task<wire::KVScanResponse> Client::scan_kv_async(wire::KVScanRequest request) const {
    wire::KVScanResponse response; brpc::Controller call;
    co_await async::rpc(call, [&](google::protobuf::Closure* done) { impl_->stub.ScanKV(&call, &request, &response, done); }); check(call, response); co_return response;
}

data::FinalizeChunkResponse Client::finalize_chunk(const data::FinalizeChunkRequest& request) const { return finalize_chunk_async(request).get(); }
async::Task<data::FinalizeChunkResponse> Client::finalize_chunk_async(data::FinalizeChunkRequest request) const {
    data::FinalizeChunkResponse response; brpc::Controller call;
    co_await async::rpc(call, [&](google::protobuf::Closure* done) { impl_->stub.FinalizeChunk(&call, &request, &response, done); }); check(call, response); co_return response;
}

}
