#include "sdk/fmeta_client.hpp"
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
data::CreateBlobResponse Client::create_blob(const data::CreateBlobRequest& request) const {
    data::CreateBlobResponse response; brpc::Controller call;
    impl_->stub.CreateBlob(&call, &request, &response, nullptr); check(call, response); return response;
}
data::AllocateBlobsResponse Client::allocate_blobs(const data::AllocateBlobsRequest& request) const {
    data::AllocateBlobsResponse response; brpc::Controller call;
    impl_->stub.AllocateBlobs(&call, &request, &response, nullptr); check(call, response); return response;
}
data::AllocateChunksResponse Client::allocate_chunks(const data::AllocateChunksRequest& request) const {
    data::AllocateChunksResponse response; brpc::Controller call;
    impl_->stub.AllocateChunks(&call, &request, &response, nullptr); check(call, response); return response;
}
data::GetBlobResponse Client::get_blob(const data::GetBlobRequest& request) const {
    data::GetBlobResponse response; brpc::Controller call;
    impl_->stub.GetBlob(&call, &request, &response, nullptr); check(call, response); return response;
}
data::ListBlobChunksResponse Client::list_blob_chunks(const data::ListBlobChunksRequest& request) const {
    data::ListBlobChunksResponse response; brpc::Controller call;
    impl_->stub.ListBlobChunks(&call, &request, &response, nullptr); check(call, response); return response;
}
data::LocateChunkResponse Client::locate_chunk(const data::LocateChunkRequest& request) const {
    data::LocateChunkResponse response; brpc::Controller call;
    impl_->stub.LocateChunk(&call, &request, &response, nullptr); check(call, response); return response;
}
wire::KVWriteResponse Client::put_kv(const wire::KVPutRequest& request) const {
    wire::KVWriteResponse response; brpc::Controller call;
    impl_->stub.PutKV(&call, &request, &response, nullptr); check(call, response); return response;
}
wire::KVWriteResponse Client::delete_kv(const wire::KVDeleteRequest& request) const {
    wire::KVWriteResponse response; brpc::Controller call;
    impl_->stub.DeleteKV(&call, &request, &response, nullptr); check(call, response); return response;
}
wire::KVWriteResponse Client::write_kv(const wire::KVWriteRequest& request) const {
    wire::KVWriteResponse response; brpc::Controller call;
    impl_->stub.WriteKV(&call, &request, &response, nullptr); check(call, response); return response;
}
wire::KVGetResponse Client::get_kv(const wire::KVGetRequest& request) const {
    wire::KVGetResponse response; brpc::Controller call;
    impl_->stub.GetKV(&call, &request, &response, nullptr); check(call, response); return response;
}
wire::KVScanResponse Client::scan_kv(const wire::KVScanRequest& request) const {
    wire::KVScanResponse response; brpc::Controller call;
    impl_->stub.ScanKV(&call, &request, &response, nullptr); check(call, response); return response;
}

data::FinalizeChunkResponse Client::finalize_chunk(const data::FinalizeChunkRequest& request) const {
    data::FinalizeChunkResponse response; brpc::Controller call;
    impl_->stub.FinalizeChunk(&call, &request, &response, nullptr); check(call, response); return response;
}

}
