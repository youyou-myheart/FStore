#pragma once

#include "sdk/chunk_client.hpp"
#include "common/chunk_id.hpp"
#include "sdk/fmaster_client.hpp"
#include "sdk/fmeta_client.hpp"

namespace chunkstore {

// Retain the handle for repeated I/O. Reads and writes use its reusable bRPC
// replica client directly and make no FMaster calls.
class SpaceChunk {
public:
    const std::string& id() const noexcept { return route_.chunk_id(); }
    ChunkId decoded_id() const { return ChunkId::parse(id()); }
    const master::wire::ChunkRoute& route() const noexcept { return route_; }
    State create() const { return create_async().get(); }
    AppendResult append(std::uint64_t offset, const butil::IOBuf& data, std::uint32_t wait_ms) const { return append_async(offset, data, wait_ms).get(); }
    AppendResult append(std::uint64_t offset, std::string_view data, std::uint32_t wait_ms) const { return append_async(offset, std::string(data), wait_ms).get(); }
    butil::IOBuf read(std::uint64_t offset, std::size_t length) const { return read_async(offset, length).get(); }
    std::vector<ReplicaReadResult> read_replicas(std::uint64_t offset, std::size_t length) const { return read_replicas_async(offset, length).get(); }
    std::uint64_t freeze(std::uint64_t expected_length) const { return freeze_async(expected_length).get(); }
    std::uint64_t sync(std::optional<std::uint64_t> expected_length = std::nullopt) const { return sync_async(expected_length).get(); }
    async::Task<State> create_async() const { writable(); return replicas_->create_chunk_async(id(), route_.space().spec().chunk_size()); }
    async::Task<AppendResult> append_async(std::uint64_t offset, butil::IOBuf data, std::uint32_t wait_ms) const {
        writable(); return replicas_->append_async(id(), offset, std::move(data), wait_ms);
    }
    async::Task<AppendResult> append_async(std::uint64_t offset, std::string data, std::uint32_t wait_ms) const {
        writable(); return replicas_->append_async(id(), offset, std::move(data), wait_ms);
    }
    async::Task<butil::IOBuf> read_async(std::uint64_t offset, std::size_t length) const { readable(offset, length); return replicas_->read_chunk_async(id(), offset, length); }
    async::Task<std::vector<ReplicaReadResult>> read_replicas_async(std::uint64_t offset, std::size_t length) const { readable(offset, length); return replicas_->read_replicas_async(id(), offset, length); }
    async::Task<std::uint64_t> freeze_async(std::uint64_t expected_length) const { return replicas_->freeze_chunk_async(id(), expected_length); }
    async::Task<std::uint64_t> sync_async(std::optional<std::uint64_t> expected_length = std::nullopt) const { return replicas_->sync_chunk_async(id(), expected_length); }
private:
    friend class SpaceClient;
    void writable() const {
        if (route_.has_closed()) throw std::logic_error("Chunk has a finalized Blob boundary");
    }
    void readable(std::uint64_t offset, std::size_t length) const {
        if (route_.has_closed() && (offset > route_.closed().length() || length > route_.closed().length() - offset))
            throw std::out_of_range("read exceeds logical Chunk length");
    }
    SpaceChunk(master::wire::ChunkRoute route, std::shared_ptr<ReplicatedChunkClient> replicas);
    master::wire::ChunkRoute route_;
    std::shared_ptr<ReplicatedChunkClient> replicas_;
};

class SpaceClient {
public:
    SpaceClient(const std::string& master_endpoint, std::string space, ClientOptions options = {});
    // Split deployment: Blob/Chunk metadata goes directly to this FMeta.
    SpaceClient(const std::string& master_endpoint, const std::string& meta_endpoint, std::string space, ClientOptions options = {});
    struct CreatedBlob {
        std::uint64_t seq_id;
        std::uint32_t space_id;
        std::uint64_t start_cursor;
        std::vector<SpaceChunk> chunks;
        std::optional<std::uint64_t> next_cursor;
    };
    // One CreateBlob RPC for this client's Space. Preallocates 1..1024 IDs and
    // routes; retain them before creating files with SpaceChunk::create().
    // Supply the same request_id to retry an uncertain FHA allocation. The SDK
    // does not retry mutations automatically. shard_id selects a configured FHA shard.
    CreatedBlob create_blob(std::uint32_t preallocate_chunks = 1, std::string_view request_id = {},
                            std::optional<std::uint32_t> shard_id = std::nullopt) const;
    // Allocation and creation are separate: persist/retain id() before create(),
    // so a partial replica failure can be retried with the same ID.
    SpaceChunk allocate_chunk() const;
    // Convenience: create_blob(count), returning only the initial handles.
    std::vector<SpaceChunk> allocate_chunks(std::uint32_t count) const;
    master::wire::Blob allocate_blob(std::string_view request_id = {},
                                    std::optional<std::uint32_t> shard_id = std::nullopt) const;
    std::vector<master::wire::Blob> allocate_blobs(std::uint32_t count, std::string_view request_id = {},
                                                std::optional<std::uint32_t> shard_id = std::nullopt) const;
    // FHA metadata queries describe allocated Chunk IDs, not confirmed files.
    // The default asks the primary for a read barrier; allow_stale permits local follower state.
    master::wire::GetBlobResponse get_blob(std::uint64_t seq_id, bool allow_stale = false) const;
    master::wire::ListBlobChunksResponse list_blob_chunks(std::uint64_t seq_id,
        std::optional<std::uint64_t> after_cursor = std::nullopt, std::uint32_t limit = 100,
        bool allow_stale = false) const;
    struct ChunkBatch {
        std::vector<SpaceChunk> chunks;
        std::optional<std::uint64_t> next_cursor;
    };
    struct ReplicaPoolStats {
        std::uint64_t hits = 0;
        std::uint64_t misses = 0;
        std::size_t cached_clients = 0;
    };
    // The cache is consulted only when building handles, never on handle I/O.
    ReplicaPoolStats replica_pool_stats() const;
    // FHA continues the persisted cursor; legacy mode chooses the first batch's PG.
    ChunkBatch allocate_chunks(std::uint64_t seq_id, std::uint32_t count, std::string_view request_id = {}) const;
    // Reuse seq_id for all chunks in a Blob. Retain returned IDs and next_cursor.
    ChunkBatch allocate_chunks(std::uint64_t seq_id, std::uint64_t start_cursor, std::uint32_t count,
                               std::string_view request_id = {}) const;
    SpaceChunk open_chunk(std::string_view id) const;
    master::wire::FinalizeChunkResponse finalize_chunk(std::string_view id, std::uint64_t length, bool freeze_pending) const;
    async::Task<std::vector<SpaceChunk>> allocate_chunks_async(std::uint32_t count) const;
    async::Task<CreatedBlob> create_blob_async(std::uint32_t preallocate_chunks = 1, std::string request_id = {}, std::optional<std::uint32_t> shard_id = std::nullopt) const;
    async::Task<std::vector<master::wire::Blob>> allocate_blobs_async(std::uint32_t count, std::string request_id = {}, std::optional<std::uint32_t> shard_id = std::nullopt) const;
    async::Task<master::wire::Blob> allocate_blob_async(std::string request_id = {}, std::optional<std::uint32_t> shard_id = std::nullopt) const;
    async::Task<ChunkBatch> allocate_chunks_async(std::uint64_t seq_id, std::uint64_t start_cursor, std::uint32_t count, std::string request_id = {}) const;
    async::Task<ChunkBatch> allocate_chunks_async(std::uint64_t seq_id, std::uint32_t count, std::string request_id = {}) const;
    async::Task<master::wire::GetBlobResponse> get_blob_async(std::uint64_t seq_id, bool allow_stale = false) const;
    async::Task<master::wire::ListBlobChunksResponse> list_blob_chunks_async(std::uint64_t seq_id, std::optional<std::uint64_t> after_cursor = std::nullopt, std::uint32_t limit = 100, bool allow_stale = false) const;
    async::Task<SpaceChunk> allocate_chunk_async() const;
    async::Task<SpaceChunk> open_chunk_async(std::string id) const;
    async::Task<master::wire::FinalizeChunkResponse> finalize_chunk_async(std::string id, std::uint64_t length, bool freeze_pending) const;
private:
    async::Task<ChunkBatch> allocate_chunks_impl_async(std::uint64_t seq_id, std::optional<std::uint64_t> start_cursor, std::uint32_t count, std::string request_id) const;
    struct ReplicaPool;
    SpaceChunk make_chunk(master::wire::ChunkRoute route, const std::vector<std::string>& endpoints) const;
    ChunkBatch allocate_chunks_impl(std::uint64_t seq_id, std::optional<std::uint64_t> start_cursor,
                                   std::uint32_t count, std::string_view request_id) const;
    master::Client master_;
    std::unique_ptr<meta::Client> meta_;
    std::string space_;
    ClientOptions options_;
    std::shared_ptr<ReplicaPool> pool_;
};
} // namespace chunkstore
