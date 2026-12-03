#pragma once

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
          std::optional<std::uint64_t> pool_id = std::nullopt, DedupOptions dedup = {});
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
    void write_kv(const wire::KVWriteRequest&, wire::KVWriteResponse&);
    void get_kv(const wire::KVGetRequest&, wire::KVGetResponse&);
    void scan_kv(const wire::KVScanRequest&, wire::KVScanResponse&);
    void locate_chunk(const data::LocateChunkRequest&, data::LocateChunkResponse&);
private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};
} // namespace chunkstore::meta
