#pragma once

#include "fha_shard.hpp"
#include "fmaster_store.hpp"

#include <utility>
#include <vector>

namespace chunkstore::master {

// Owned and invoked only by the corresponding FHA shard OS worker. Allocation
// state, Blob metadata and exact issued IDs commit together in one KV batch.
class BlobCatalog {
public:
    BlobCatalog(fha::Shard& shard, Store& store, std::uint32_t shard_id,
                std::uint32_t bucket_count,
                std::vector<std::pair<std::uint32_t, std::uint32_t>> owned_ranges,
                std::string layout_identity);
    ~BlobCatalog();
    void create_blob(const wire::CreateBlobRequest&, wire::CreateBlobResponse&);
    void allocate_blobs(const wire::AllocateBlobsRequest&, wire::AllocateBlobsResponse&);
    void allocate_chunks(const wire::AllocateChunksRequest&, wire::AllocateChunksResponse&);
    void get_blob(const wire::GetBlobRequest&, wire::GetBlobResponse&);
    void list_blob_chunks(const wire::ListBlobChunksRequest&, wire::ListBlobChunksResponse&);
    void locate_chunk(const wire::LocateChunkRequest&, wire::LocateChunkResponse&);
private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};
} // namespace chunkstore::master
