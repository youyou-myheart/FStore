#pragma once
#include "common/async.hpp"

#include "fmaster.pb.h"
#include "fmeta.pb.h"
#include <optional>
#include <functional>

#include <cstdint>
#include <memory>
#include <string>
#include <utility>
#include <vector>

namespace chunkstore::kv { class DB; }
namespace chunkstore::master { class Store; }
namespace chunkstore::meta {
namespace data = ::fstore::master::v1;
namespace wire = ::fstore::meta::v1;

class BlobFreezer;
struct DedupOptions {
    std::uint64_t retention_ms = 24ULL * 3600 * 1000; // 0 = permanent
    std::function<std::uint64_t()> now_ms; // Empty uses the system wall clock.
};

// Business shard above KV: Blob allocation, metadata and exact Chunk IDs.
// All durable operations go through kv::DB. Store is a read-only topology
// projection used to plan routes; this class never calls FHA, LOG or FSM.
// Construct, invoke and destroy on the shard's fixed OS owner thread.
class Shard {
public:
    Shard(kv::DB& db, const master::Store& store, std::uint32_t shard_id,
          std::uint32_t bucket_count,
          std::vector<std::pair<std::uint32_t, std::uint32_t>> owned_ranges,
          std::string layout_identity, std::uint32_t routing_version = 0,
          std::optional<std::uint32_t> space_id = std::nullopt,
          std::optional<std::uint64_t> pool_id = std::nullopt, DedupOptions dedup = {},
          std::shared_ptr<BlobFreezer> freezer = {});
    ~Shard();
    unsigned collect_expired_requests(unsigned limit = 64);
    void create_blob(const data::CreateBlobRequest&, data::CreateBlobResponse&);
    void allocate_blobs(const data::AllocateBlobsRequest&, data::AllocateBlobsResponse&);
    void allocate_chunks(const data::AllocateChunksRequest&, data::AllocateChunksResponse&);
    void get_blob(const data::GetBlobRequest&, data::GetBlobResponse&);
    void list_blob_chunks(const data::ListBlobChunksRequest&, data::ListBlobChunksResponse&);
    void finalize_chunk(const data::FinalizeChunkRequest&, data::FinalizeChunkResponse&);
    void put_kv(const wire::KVPutRequest&, wire::KVWriteResponse&);
    void delete_kv(const wire::KVDeleteRequest&, wire::KVWriteResponse&);
    void conditional_write_kv(const wire::ConditionalWriteKVRequest&, wire::ConditionalWriteKVResponse&);
    async::Task<wire::ConditionalWriteKVResponse> conditional_write_kv_async(wire::ConditionalWriteKVRequest);
    void write_kv(const wire::KVWriteRequest&, wire::KVWriteResponse&);
    void get_kv(const wire::KVGetRequest&, wire::KVGetResponse&);
    void scan_kv(const wire::KVScanRequest&, wire::KVScanResponse&);
    void locate_chunk(const data::LocateChunkRequest&, data::LocateChunkResponse&);
    async::Task<data::CreateBlobResponse> create_blob_async(data::CreateBlobRequest request);
    async::Task<data::AllocateBlobsResponse> allocate_blobs_async(data::AllocateBlobsRequest request);
    async::Task<data::AllocateChunksResponse> allocate_chunks_async(data::AllocateChunksRequest request);
    async::Task<data::GetBlobResponse> get_blob_async(data::GetBlobRequest request);
    async::Task<data::ListBlobChunksResponse> list_blob_chunks_async(data::ListBlobChunksRequest request);
    async::Task<data::LocateChunkResponse> locate_chunk_async(data::LocateChunkRequest request);
    async::Task<data::FinalizeChunkResponse> finalize_chunk_async(data::FinalizeChunkRequest request);
    async::Task<wire::KVWriteResponse> put_kv_async(wire::KVPutRequest request);
    async::Task<wire::KVWriteResponse> delete_kv_async(wire::KVDeleteRequest request);
    async::Task<wire::KVWriteResponse> write_kv_async(wire::KVWriteRequest request);
    async::Task<wire::KVGetResponse> get_kv_async(wire::KVGetRequest request);
    async::Task<wire::KVScanResponse> scan_kv_async(wire::KVScanRequest request);
    async::Task<wire::WatchResponse> watch_async(wire::WatchRequest request);
    void watch(const wire::WatchRequest& request, wire::WatchResponse& response);
    async::Task<wire::LeaseResponse> grant_lease_async(wire::GrantLeaseRequest request);
    void grant_lease(const wire::GrantLeaseRequest& request, wire::LeaseResponse& response);
    async::Task<wire::LeaseResponse> keep_alive_async(wire::LeaseRequest request);
    void keep_alive(const wire::LeaseRequest& request, wire::LeaseResponse& response);
    async::Task<wire::LeaseResponse> revoke_lease_async(wire::LeaseRequest request);
    void revoke_lease(const wire::LeaseRequest& request, wire::LeaseResponse& response);
    async::Task<wire::NotifyResponse> begin_notify_async(wire::BeginNotifyRequest request);
    void begin_notify(const wire::BeginNotifyRequest& request, wire::NotifyResponse& response);
    async::Task<wire::NotifyResponse> ack_notify_async(wire::AckNotifyRequest request);
    void ack_notify(const wire::AckNotifyRequest& request, wire::NotifyResponse& response);
    async::Task<wire::NotifyResponse> get_notify_async(wire::GetNotifyRequest request);
    void get_notify(const wire::GetNotifyRequest& request, wire::NotifyResponse& response);
    async::Task<wire::FreezeBlobChunkResponse> freeze_blob_chunk_async(wire::FreezeBlobChunkRequest);
    void freeze_blob_chunk(const wire::FreezeBlobChunkRequest&, wire::FreezeBlobChunkResponse&);
    void maintain_coordination();
    void finalize_blob(const wire::DeleteBlobRequest&,wire::FinalizeBlobResponse&);
    async::Task<wire::FinalizeBlobResponse> finalize_blob_async(wire::DeleteBlobRequest);
    void delete_blob(const wire::DeleteBlobRequest&,wire::DeleteBlobResponse&);
    void get_blob_deletion(const wire::DeleteBlobRequest&,wire::DeleteBlobResponse&);
    async::Task<wire::DeleteBlobResponse> delete_blob_async(wire::DeleteBlobRequest);
    async::Task<wire::DeleteBlobResponse> get_blob_deletion_async(wire::DeleteBlobRequest);
    async::Task<void> collect_deleted_blobs_async(unsigned budget = 8);
    // Safe retention watermark GC for completed Blob deletions. retention_ms==0 disables GC.
    async::Task<std::size_t> gc_completed_deletions_async(std::uint64_t retention_ms, unsigned budget = 32);
private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};
} // namespace chunkstore::meta
