#pragma once
#include "common/async.hpp"
#include "fmeta.pb.h"
#include "sdk/fmaster_client.hpp"
namespace chunkstore::meta {
namespace wire = ::fstore::meta::v1;
namespace data = ::fstore::master::v1;
// Thread-safe channel, no automatic mutation retry or cross-shard retry.
class Client {
public:
    explicit Client(const std::string& endpoint, int connect_timeout_ms = 1000, int timeout_ms = 5000);
    ~Client();
    wire::KVWriteResponse put_kv(const wire::KVPutRequest&) const;
    wire::KVWriteResponse delete_kv(const wire::KVDeleteRequest&) const;
    wire::KVWriteResponse write_kv(const wire::KVWriteRequest&) const;
    wire::ConditionalWriteKVResponse conditional_write_kv(const wire::ConditionalWriteKVRequest&) const;
    wire::KVGetResponse get_kv(const wire::KVGetRequest&) const;
    wire::KVScanResponse scan_kv(const wire::KVScanRequest&) const;
    wire::MetaStatus status() const;
    data::CreateBlobResponse create_blob(const data::CreateBlobRequest&) const;
    data::AllocateBlobsResponse allocate_blobs(const data::AllocateBlobsRequest&) const;
    data::AllocateChunksResponse allocate_chunks(const data::AllocateChunksRequest&) const;
    data::GetBlobResponse get_blob(const data::GetBlobRequest&) const;
    data::ListBlobChunksResponse list_blob_chunks(const data::ListBlobChunksRequest&) const;
    data::FinalizeChunkResponse finalize_chunk(const data::FinalizeChunkRequest&) const;
    wire::FreezeBlobChunkResponse freeze_blob_chunk(const wire::FreezeBlobChunkRequest&) const;
    wire::DeleteBlobResponse delete_blob(const wire::DeleteBlobRequest&) const;
    wire::FinalizeBlobResponse finalize_blob(const wire::DeleteBlobRequest&) const;
    wire::DeleteBlobResponse get_blob_deletion(const wire::DeleteBlobRequest&) const;
    data::LocateChunkResponse locate_chunk(const data::LocateChunkRequest&) const;

    // Async tasks and their results stay on the initiating OS thread.
    async::Task<data::CreateBlobResponse> create_blob_async(data::CreateBlobRequest request) const;
    async::Task<data::AllocateBlobsResponse> allocate_blobs_async(data::AllocateBlobsRequest request) const;
    async::Task<data::AllocateChunksResponse> allocate_chunks_async(data::AllocateChunksRequest request) const;
    async::Task<data::GetBlobResponse> get_blob_async(data::GetBlobRequest request) const;
    async::Task<data::ListBlobChunksResponse> list_blob_chunks_async(data::ListBlobChunksRequest request) const;
    async::Task<data::LocateChunkResponse> locate_chunk_async(data::LocateChunkRequest request) const;
    async::Task<wire::KVWriteResponse> put_kv_async(wire::KVPutRequest request) const;
    async::Task<wire::KVWriteResponse> delete_kv_async(wire::KVDeleteRequest request) const;
    async::Task<wire::KVWriteResponse> write_kv_async(wire::KVWriteRequest request) const;
    async::Task<wire::ConditionalWriteKVResponse> conditional_write_kv_async(wire::ConditionalWriteKVRequest request) const;
    async::Task<wire::KVGetResponse> get_kv_async(wire::KVGetRequest request) const;
    async::Task<wire::KVScanResponse> scan_kv_async(wire::KVScanRequest request) const;
    async::Task<data::FinalizeChunkResponse> finalize_chunk_async(data::FinalizeChunkRequest request) const;
    async::Task<wire::FreezeBlobChunkResponse> freeze_blob_chunk_async(wire::FreezeBlobChunkRequest request) const;
    async::Task<wire::DeleteBlobResponse> delete_blob_async(wire::DeleteBlobRequest request) const;
    async::Task<wire::FinalizeBlobResponse> finalize_blob_async(wire::DeleteBlobRequest request) const;
    async::Task<wire::DeleteBlobResponse> get_blob_deletion_async(wire::DeleteBlobRequest request) const;
    wire::WatchResponse watch(const wire::WatchRequest&) const;
    async::Task<wire::WatchResponse> watch_async(wire::WatchRequest request) const;
    wire::LeaseResponse grant_lease(const wire::GrantLeaseRequest&) const;
    async::Task<wire::LeaseResponse> grant_lease_async(wire::GrantLeaseRequest request) const;
    wire::LeaseResponse keep_alive(const wire::LeaseRequest&) const;
    async::Task<wire::LeaseResponse> keep_alive_async(wire::LeaseRequest request) const;
    wire::LeaseResponse revoke_lease(const wire::LeaseRequest&) const;
    async::Task<wire::LeaseResponse> revoke_lease_async(wire::LeaseRequest request) const;
    wire::NotifyResponse begin_notify(const wire::BeginNotifyRequest&) const;
    async::Task<wire::NotifyResponse> begin_notify_async(wire::BeginNotifyRequest request) const;
    wire::NotifyResponse ack_notify(const wire::AckNotifyRequest&) const;
    async::Task<wire::NotifyResponse> ack_notify_async(wire::AckNotifyRequest request) const;
    wire::NotifyResponse get_notify(const wire::GetNotifyRequest&) const;
    async::Task<wire::NotifyResponse> get_notify_async(wire::GetNotifyRequest request) const;
private:
    struct Impl; std::unique_ptr<Impl> impl_;
};
}
