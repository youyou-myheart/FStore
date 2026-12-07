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
    wire::KVGetResponse get_kv(const wire::KVGetRequest&) const;
    wire::KVScanResponse scan_kv(const wire::KVScanRequest&) const;
    wire::MetaStatus status() const;
    data::CreateBlobResponse create_blob(const data::CreateBlobRequest&) const;
    data::AllocateBlobsResponse allocate_blobs(const data::AllocateBlobsRequest&) const;
    data::AllocateChunksResponse allocate_chunks(const data::AllocateChunksRequest&) const;
    data::GetBlobResponse get_blob(const data::GetBlobRequest&) const;
    data::ListBlobChunksResponse list_blob_chunks(const data::ListBlobChunksRequest&) const;
    data::FinalizeChunkResponse finalize_chunk(const data::FinalizeChunkRequest&) const;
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
    async::Task<wire::KVGetResponse> get_kv_async(wire::KVGetRequest request) const;
    async::Task<wire::KVScanResponse> scan_kv_async(wire::KVScanRequest request) const;
    async::Task<data::FinalizeChunkResponse> finalize_chunk_async(data::FinalizeChunkRequest request) const;
private:
    struct Impl; std::unique_ptr<Impl> impl_;
};
}
