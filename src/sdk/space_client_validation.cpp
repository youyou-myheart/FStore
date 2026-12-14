#include "sdk/space_client_validation.hpp"

#include <algorithm>
#include <cerrno>
#include <set>

namespace chunkstore::detail {
namespace {
bool valid_identity(const master::wire::Blob& blob) {
    return ChunkId::valid_sequence(blob.seq_id()) && blob.space_id() < 255 &&
           blob.shard_id() == (blob.seq_id() >> 44);
}
bool same_space(const master::wire::Space& a, const master::wire::Space& b) {
    const auto& x = a.spec().placement_policy();
    const auto& y = b.spec().placement_policy();
    return a.id() == b.id() && a.bound_pgs() == b.bound_pgs() &&
        a.spec().replicas() == b.spec().replicas() && a.spec().chunk_size() == b.spec().chunk_size() &&
        x.mode() == y.mode() && x.min_datacenters() == y.min_datacenters() &&
        std::equal(x.datacenters().begin(), x.datacenters().end(), y.datacenters().begin(), y.datacenters().end());
}
}
ValidatedRoute validate_route(const master::wire::ChunkRoute& route) {
    if (route.has_closed() && (route.closed().chunk_id() != route.chunk_id() || route.closed().length() > route.space().spec().chunk_size()))
        throw master::RpcError(EPROTO, "invalid finalized Chunk boundary");
    if (!route.has_space() || route.space().id() >= 255 || !route.has_pg() || !route.pg().active() ||
        route.pg().replicas_size() != static_cast<int>(route.space().spec().replicas()) ||
        route.space().spec().replicas() == 0 || route.space().spec().replicas() > 16 ||
        route.space().total_pgs() != global_pg_count || route.space().spec().chunk_size() == 0 ||
        route.space().spec().chunk_size() > static_cast<std::uint64_t>(INT64_MAX) || route.pg().id() >= global_pg_count) {
        throw master::RpcError(EPROTO, "invalid space route response");
    }
    ChunkId id{};
    try { id = ChunkId::parse(route.chunk_id()); }
    catch (const std::invalid_argument&) { throw master::RpcError(EPROTO, "invalid routed chunk ID"); }
    if (!ChunkId::valid_sequence(id.seq_id) || id.space_id != route.space().id() || id.pg() != route.pg().id()) {
        throw master::RpcError(EPROTO, "chunk ID and Space/PG do not match");
    }
    std::vector<std::string> endpoints;
    std::set<std::string> servers, unique_endpoints;
    for (const auto& target : route.pg().replicas()) {
        if (target.server_id().empty() || target.endpoint().empty() ||
            !servers.insert(target.server_id()).second || !unique_endpoints.insert(target.endpoint()).second) {
            throw master::RpcError(EPROTO, "invalid duplicate replica route");
        }
        endpoints.push_back(target.endpoint());
    }
    return {id, std::move(endpoints)};
}

void validate_blobs(const master::wire::AllocateBlobsResponse& response, std::uint32_t count) {
    if (response.blobs_size() != static_cast<int>(count)) throw master::RpcError(EPROTO, "incomplete Blob allocation");
    std::set<std::uint64_t> seen;
    for (const auto& blob : response.blobs()) {
        if (!valid_identity(blob) ||
            blob.start_cursor() >= global_pg_count || blob.space_id() != response.blobs(0).space_id() ||
            !seen.insert(blob.seq_id()).second) {
            throw master::RpcError(EPROTO, "invalid Blob allocation");
        }
    }
}

namespace {
void validate_blob_metadata(const master::wire::Blob& blob, std::string_view space, std::uint64_t sequence) {
    if (!valid_identity(blob) || blob.seq_id() != sequence || blob.space_name() != space ||
        space.empty() || blob.start_cursor() >= global_pg_count || !blob.revision() ||
        !blob.has_spec() || !blob.spec().replicas() || blob.spec().replicas() > 16 || !blob.spec().chunk_size() ||
        blob.spec().chunk_size() > static_cast<std::uint64_t>(INT64_MAX) ||
        (blob.has_next_cursor() && (blob.next_cursor() > ChunkId::max_index || blob.next_cursor() < blob.start_cursor() ||
         (blob.chunk_count() && blob.next_cursor() == blob.start_cursor())))) {
        throw master::RpcError(EPROTO, "invalid persisted Blob metadata");
    }
}

std::vector<ValidatedRoute> validate_batch(const google::protobuf::RepeatedPtrField<master::wire::ChunkRoute>& chunks,
    std::optional<std::uint64_t> next, std::string_view space, std::uint64_t sequence,
    std::optional<std::uint64_t> start, std::uint32_t count) {
    if (chunks.size() != static_cast<int>(count)) throw master::RpcError(EPROTO, "incomplete chunk allocation");
    std::vector<ValidatedRoute> result;
    result.reserve(count);
    std::uint64_t previous = start.value_or(0);
    bool exhausted = false;
    for (const auto& route : chunks) {
        if (route.space().name() != space) throw master::RpcError(EPROTO, "unexpected space in allocation");
        if (route.pg().recovering()) throw master::RpcError(EPROTO, "allocation targets a recovering PG");
        auto validated = validate_route(route);
        if (!same_space(route.space(), chunks.Get(0).space())) {
            throw master::RpcError(EPROTO, "inconsistent Space specification in allocation");
        }
        const auto cursor = validated.id.cursor();
        if (exhausted || validated.id.seq_id != sequence || cursor < previous) {
            throw master::RpcError(EPROTO, "unexpected Blob sequence or index");
        }
        exhausted = cursor == ChunkId::max_index;
        previous = exhausted ? cursor : cursor + 1;
        result.push_back(std::move(validated));
    }
    if (next && (exhausted || *next < previous || *next > ChunkId::max_index)) {
        throw master::RpcError(EPROTO, "invalid next allocation cursor");
    }
    return result;
}

} // namespace

void validate_blob_response(const master::wire::GetBlobResponse& response,
    std::string_view space, std::uint64_t sequence, bool allow_stale) {
    if (!response.has_blob() || !response.applied_lsn() || (!allow_stale && !response.leader())) {
        throw master::RpcError(EPROTO, "invalid Blob lookup response or missing primary read barrier");
    }
    validate_blob_metadata(response.blob(), space, sequence);
}

void validate_blob_chunks_response(const master::wire::ListBlobChunksResponse& response,
    std::string_view space, std::uint64_t sequence, std::optional<std::uint64_t> after,
    std::uint32_t limit, bool allow_stale) {
    if (!response.has_blob() || !response.applied_lsn() || (!allow_stale && !response.leader()) ||
        !limit || limit > 1024 || response.chunk_ids_size() > static_cast<int>(limit) ||
        static_cast<std::uint64_t>(response.chunk_ids_size()) > response.blob().chunk_count()) {
        throw master::RpcError(EPROTO, "invalid Blob Chunk page");
    }
    const auto& blob = response.blob();
    validate_blob_metadata(blob, space, sequence);
    std::set<std::string> boundaries;
    for (const auto& extent : response.closed_chunks()) {
        if (extent.length() > blob.spec().chunk_size() || !boundaries.insert(extent.chunk_id()).second ||
            std::find(response.chunk_ids().begin(), response.chunk_ids().end(), extent.chunk_id()) == response.chunk_ids().end())
            throw master::RpcError(EPROTO, "invalid finalized boundary in Blob Chunk page");
    }
    auto previous = after;
    for (const auto& text : response.chunk_ids()) {
        ChunkId id{};
        try { id = ChunkId::parse(text); }
        catch (const std::invalid_argument&) { throw master::RpcError(EPROTO, "invalid persisted Chunk ID"); }
        const auto cursor = id.cursor();
        if (id.seq_id != sequence || id.space_id != blob.space_id() || cursor < blob.start_cursor() ||
            (previous && cursor <= *previous) || (blob.has_next_cursor() && cursor >= blob.next_cursor())) {
            throw master::RpcError(EPROTO, "unexpected Blob or cursor in Chunk page");
        }
        previous = cursor;
    }
    if (response.has_next_after_cursor() && (response.chunk_ids().empty() || !previous ||
        response.next_after_cursor() != *previous || *previous == ChunkId::max_index ||
        blob.chunk_count() <= static_cast<std::uint64_t>(response.chunk_ids_size()))) {
        throw master::RpcError(EPROTO, "invalid Blob Chunk continuation cursor");
    }
    if (!after) {
        const auto expected = std::min<std::uint64_t>(limit, blob.chunk_count());
        if (static_cast<std::uint64_t>(response.chunk_ids_size()) != expected ||
            response.has_next_after_cursor() != (expected < blob.chunk_count()) ||
            (!response.chunk_ids().empty() && ChunkId::parse(response.chunk_ids(0)).cursor() != blob.start_cursor())) {
            throw master::RpcError(EPROTO, "incomplete first Blob Chunk page");
        }
    }
}

std::vector<ValidatedRoute> validate_chunk_batch(const master::wire::AllocateChunksResponse& response,
    std::string_view space, std::uint64_t sequence, std::optional<std::uint64_t> start, std::uint32_t count) {
    return validate_batch(response.chunks(), response.has_next_cursor() ? std::optional(response.next_cursor()) : std::nullopt,
                          space, sequence, start, count);
}

std::vector<ValidatedRoute> validate_created_blob(const master::wire::CreateBlobResponse& response,
    std::string_view space, std::uint32_t count) {
    const auto& blob = response.blob();
    if (!response.has_blob() || !valid_identity(blob) || blob.start_cursor() >= global_pg_count || !count || count > 1024) {
        throw master::RpcError(EPROTO, "invalid created Blob");
    }
    auto result = validate_batch(response.chunks(), response.has_next_cursor() ? std::optional(response.next_cursor()) : std::nullopt,
                                space, blob.seq_id(), blob.start_cursor(), count);
    if (result.front().id.space_id != blob.space_id() || result.front().id.cursor() != blob.start_cursor()) {
        throw master::RpcError(EPROTO, "created Blob and initial Chunk routes do not match");
    }
    return result;
}

ValidatedRoute validate_located_chunk(const master::wire::LocateChunkResponse& response,
                                    std::string_view space, std::string_view id) {
    if (!response.has_chunk() || response.chunk().chunk_id() != id || response.chunk().space().name() != space) {
        throw master::RpcError(EPROTO, "unexpected chunk route response");
    }
    return validate_route(response.chunk());
}
} // namespace chunkstore::detail
