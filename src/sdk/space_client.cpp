#include "sdk/space_client.hpp"
#include "sdk/replica_client_pool.hpp"
#include "sdk/space_client_validation.hpp"

namespace chunkstore {
struct SpaceClient::ReplicaPool : detail::ReplicaClientPool<ReplicatedChunkClient> {};

SpaceChunk::SpaceChunk(master::wire::ChunkRoute route, std::shared_ptr<ReplicatedChunkClient> replicas)
    : route_(std::move(route)), replicas_(std::move(replicas)) {}

SpaceClient::SpaceClient(const std::string& endpoint, std::string space, ClientOptions options)
    : master_(endpoint, options.connect_timeout_ms, options.timeout_ms), space_(std::move(space)), options_(options),
      pool_(std::make_shared<ReplicaPool>()) {
    if (space_.empty()) throw std::invalid_argument("space name is required");
}

SpaceClient::SpaceClient(const std::string& master, const std::string& metadata, std::string space, ClientOptions options)
    : SpaceClient(master, std::move(space), options) {
    meta_ = std::make_unique<meta::Client>(metadata, options.connect_timeout_ms, options.timeout_ms);
}

SpaceChunk SpaceClient::make_chunk(master::wire::ChunkRoute route, const std::vector<std::string>& endpoints) const {
    auto key = endpoints;
    key.push_back("pg-epoch:" + std::to_string(route.pg().epoch()));
    auto options = options_; options.pg_epoch = route.pg().epoch();
    auto replicas = pool_->get(key, [&](const auto&) {
        return std::make_shared<ReplicatedChunkClient>(endpoints, options);
    });
    return SpaceChunk(std::move(route), std::move(replicas));
}

SpaceClient::ReplicaPoolStats SpaceClient::replica_pool_stats() const {
    const auto stats = pool_->stats();
    return {stats.hits, stats.misses, stats.cached_clients};
}

std::vector<SpaceChunk> SpaceClient::allocate_chunks(std::uint32_t count) const { return allocate_chunks_async(count).get(); }
async::Task<std::vector<SpaceChunk>> SpaceClient::allocate_chunks_async(std::uint32_t count) const {
    co_return (co_await create_blob_async(count)).chunks;
}

SpaceClient::CreatedBlob SpaceClient::create_blob(std::uint32_t preallocate_chunks, std::string_view request_id,
                                                std::optional<std::uint32_t> shard_id) const { return create_blob_async(preallocate_chunks, std::string(request_id), shard_id).get(); }
async::Task<SpaceClient::CreatedBlob> SpaceClient::create_blob_async(std::uint32_t preallocate_chunks, std::string request_id, std::optional<std::uint32_t> shard_id) const {
    if (!preallocate_chunks || preallocate_chunks > 1024) throw std::invalid_argument("preallocate_chunks must be in 1..1024");
    master::wire::CreateBlobRequest request;
    request.set_space(space_);
    request.set_preallocate_chunks(preallocate_chunks);
    request.set_request_id(std::string(request_id));
    if (shard_id) request.set_shard_id(*shard_id);
    const auto response = co_await (meta_ ? meta_->create_blob_async(request) : master_.create_blob_async(request));
    const auto validated = detail::validate_created_blob(response, space_, preallocate_chunks);
    CreatedBlob result{response.blob().seq_id(), response.blob().space_id(), response.blob().start_cursor(), {}, std::nullopt};
    if (response.has_next_cursor()) result.next_cursor = response.next_cursor();
    result.chunks.reserve(preallocate_chunks);
    for (std::uint32_t i = 0; i < preallocate_chunks; ++i) {
        result.chunks.push_back(make_chunk(response.chunks(i), validated[i].endpoints));
    }
    co_return result;
}

std::vector<master::wire::Blob> SpaceClient::allocate_blobs(std::uint32_t count, std::string_view request_id,
                                                         std::optional<std::uint32_t> shard_id) const { return allocate_blobs_async(count, std::string(request_id), shard_id).get(); }
async::Task<std::vector<master::wire::Blob>> SpaceClient::allocate_blobs_async(std::uint32_t count, std::string request_id, std::optional<std::uint32_t> shard_id) const {
    if (!count || count > 1024) throw std::invalid_argument("Blob count must be in 1..1024");
    master::wire::AllocateBlobsRequest request;
    request.set_name(space_);
    request.set_count(count);
    request.set_request_id(std::string(request_id));
    if (shard_id) request.set_shard_id(*shard_id);
    const auto response = co_await (meta_ ? meta_->allocate_blobs_async(request) : master_.allocate_blobs_async(request));
    detail::validate_blobs(response, count);
    co_return {response.blobs().begin(), response.blobs().end()};
}

master::wire::Blob SpaceClient::allocate_blob(std::string_view request_id, std::optional<std::uint32_t> shard_id) const { return allocate_blob_async(std::string(request_id), shard_id).get(); }
async::Task<master::wire::Blob> SpaceClient::allocate_blob_async(std::string request_id, std::optional<std::uint32_t> shard_id) const {
    co_return (co_await allocate_blobs_async(1, request_id, shard_id)).front();
}

SpaceClient::ChunkBatch SpaceClient::allocate_chunks(std::uint64_t seq_id, std::uint64_t start_cursor,
                                                    std::uint32_t count, std::string_view request_id) const { return allocate_chunks_async(seq_id, start_cursor, count, std::string(request_id)).get(); }
async::Task<SpaceClient::ChunkBatch> SpaceClient::allocate_chunks_async(std::uint64_t seq_id, std::uint64_t start_cursor, std::uint32_t count, std::string request_id) const {
    co_return co_await allocate_chunks_impl_async(seq_id, start_cursor, count, request_id);
}

SpaceClient::ChunkBatch SpaceClient::allocate_chunks(std::uint64_t seq_id, std::uint32_t count,
                                                    std::string_view request_id) const { return allocate_chunks_async(seq_id, count, std::string(request_id)).get(); }
async::Task<SpaceClient::ChunkBatch> SpaceClient::allocate_chunks_async(std::uint64_t seq_id, std::uint32_t count, std::string request_id) const {
    co_return co_await allocate_chunks_impl_async(seq_id, std::nullopt, count, request_id);
}

SpaceClient::ChunkBatch SpaceClient::allocate_chunks_impl(std::uint64_t seq_id, std::optional<std::uint64_t> start_cursor,
                                                        std::uint32_t count, std::string_view request_id) const { return allocate_chunks_impl_async(seq_id, start_cursor, count, std::string(request_id)).get(); }
async::Task<SpaceClient::ChunkBatch> SpaceClient::allocate_chunks_impl_async(std::uint64_t seq_id, std::optional<std::uint64_t> start_cursor, std::uint32_t count, std::string request_id) const {
    if (!count || count > 1024) throw std::invalid_argument("allocation count must be in 1..1024");
    if (!seq_id || seq_id > ChunkId::max_sequence) throw std::invalid_argument("invalid Blob sequence");
    master::wire::AllocateChunksRequest request;
    request.set_name(space_); request.set_count(count); request.set_seq_id(seq_id);
    request.set_request_id(std::string(request_id));
    if (start_cursor) request.set_start_cursor(*start_cursor);
    const auto response = co_await (meta_ ? meta_->allocate_chunks_async(request) : master_.allocate_chunks_async(request));
    // Validate the entire reply before populating the client cache or building
    // handles. A malformed later route cannot leave partially accepted state.
    const auto validated = detail::validate_chunk_batch(response, space_, seq_id, start_cursor, count);
    ChunkBatch result;
    result.chunks.reserve(count);
    if (response.has_next_cursor()) result.next_cursor = response.next_cursor();
    for (std::uint32_t i = 0; i < count; ++i) {
        result.chunks.push_back(make_chunk(response.chunks(i), validated[i].endpoints));
    }
    co_return result;
}

master::wire::GetBlobResponse SpaceClient::get_blob(std::uint64_t seq_id, bool allow_stale) const { return get_blob_async(seq_id, allow_stale).get(); }
async::Task<master::wire::GetBlobResponse> SpaceClient::get_blob_async(std::uint64_t seq_id, bool allow_stale) const {
    if (!seq_id || seq_id > ChunkId::max_sequence) throw std::invalid_argument("invalid Blob sequence");
    master::wire::GetBlobRequest request;
    request.set_space(space_); request.set_seq_id(seq_id); request.set_allow_stale(allow_stale);
    auto response = co_await (meta_ ? meta_->get_blob_async(request) : master_.get_blob_async(request));
    detail::validate_blob_response(response, space_, seq_id, allow_stale);
    co_return response;
}

master::wire::ListBlobChunksResponse SpaceClient::list_blob_chunks(std::uint64_t seq_id,
    std::optional<std::uint64_t> after_cursor, std::uint32_t limit, bool allow_stale) const { return list_blob_chunks_async(seq_id, after_cursor, limit, allow_stale).get(); }
async::Task<master::wire::ListBlobChunksResponse> SpaceClient::list_blob_chunks_async(std::uint64_t seq_id, std::optional<std::uint64_t> after_cursor, std::uint32_t limit, bool allow_stale) const {
    if (!seq_id || seq_id > ChunkId::max_sequence) throw std::invalid_argument("invalid Blob sequence");
    if (!limit || limit > 1024) throw std::invalid_argument("page limit must be in 1..1024");
    master::wire::ListBlobChunksRequest request;
    request.set_space(space_); request.set_seq_id(seq_id); request.set_limit(limit); request.set_allow_stale(allow_stale);
    if (after_cursor) request.set_after_cursor(*after_cursor);
    auto response = co_await (meta_ ? meta_->list_blob_chunks_async(request) : master_.list_blob_chunks_async(request));
    detail::validate_blob_chunks_response(response, space_, seq_id, after_cursor, limit, allow_stale);
    co_return response;
}

SpaceChunk SpaceClient::allocate_chunk() const { return allocate_chunk_async().get(); }
async::Task<SpaceChunk> SpaceClient::allocate_chunk_async() const {
    auto result = co_await allocate_chunks_async(1);
    co_return std::move(result.front());
}

SpaceChunk SpaceClient::open_chunk(std::string_view id) const { return open_chunk_async(std::string(id)).get(); }
async::Task<SpaceChunk> SpaceClient::open_chunk_async(std::string id) const {
    master::wire::LocateChunkRequest request;
    request.set_name(space_); request.set_chunk_id(std::string(id));
    const auto response = co_await (meta_ ? meta_->locate_chunk_async(request) : master_.locate_chunk_async(request));
    const auto validated = detail::validate_located_chunk(response, space_, id);
    co_return make_chunk(response.chunk(), validated.endpoints);
}
master::wire::FinalizeChunkResponse SpaceClient::finalize_chunk(std::string_view id, std::uint64_t length, bool pending) const { return finalize_chunk_async(std::string(id), length, pending).get(); }
async::Task<master::wire::FinalizeChunkResponse> SpaceClient::finalize_chunk_async(std::string id, std::uint64_t length, bool pending) const {
    master::wire::FinalizeChunkRequest request;
    request.set_space(space_); request.set_chunk_id(std::string(id)); request.set_length(length); request.set_freeze_pending(pending);
    co_return co_await (meta_ ? meta_->finalize_chunk_async(request) : master_.finalize_chunk_async(request));
}
} // namespace chunkstore
