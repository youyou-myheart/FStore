#pragma once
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
private:
    struct Impl; std::unique_ptr<Impl> impl_;
};
}
