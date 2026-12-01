#pragma once

#include "common/chunk_id.hpp"
#include "sdk/fmaster_client.hpp"
#include <optional>
#include <vector>

namespace chunkstore::detail {
struct ValidatedRoute {
    ChunkId id;
    std::vector<std::string> endpoints;
};
ValidatedRoute validate_route(const master::wire::ChunkRoute& route);
void validate_blobs(const master::wire::AllocateBlobsResponse& response, std::uint32_t count);
void validate_blob_response(const master::wire::GetBlobResponse& response,
    std::string_view space, std::uint64_t sequence, bool allow_stale);
void validate_blob_chunks_response(const master::wire::ListBlobChunksResponse& response,
    std::string_view space, std::uint64_t sequence, std::optional<std::uint64_t> after,
    std::uint32_t limit, bool allow_stale);
std::vector<ValidatedRoute> validate_created_blob(const master::wire::CreateBlobResponse& response,
    std::string_view space, std::uint32_t count);
std::vector<ValidatedRoute> validate_chunk_batch(const master::wire::AllocateChunksResponse& response,
    std::string_view space, std::uint64_t sequence, std::optional<std::uint64_t> start, std::uint32_t count);
ValidatedRoute validate_located_chunk(const master::wire::LocateChunkResponse& response,
                                    std::string_view space, std::string_view id);
} // namespace chunkstore::detail
