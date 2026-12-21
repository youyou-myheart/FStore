#pragma once

#include "common/erasure.hpp"
#include "sdk/chunk_client.hpp"
#include "sdk/space_client.hpp"

#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace chunkstore::tier {

struct EcPolicy {
    unsigned data_shards = 4;
    unsigned parity_shards = 2;
    std::uint64_t min_blob_bytes = 16ULL << 20; // Default 16 MiB threshold for EC tiering
    std::size_t stripe_bytes = 4ULL << 20;      // Default 4 MiB logical stripe (1 MiB per shard for 4+2)
    std::uint32_t sub_block_bytes = 64u << 10;  // 64 KiB sub-block CRC granularity for fast-path bit-rot detection
};

struct EcStripe {
    std::uint64_t logical_offset = 0;
    std::uint64_t logical_length = 0;
    std::uint64_t shard_bytes = 0;
    std::uint32_t sub_block_bytes = 64u << 10;
    // Standalone mode: k+m distinct chunk_ids & endpoints.
    // Managed mode: single FMaster-allocated chunk_id (all k+m PG replicas hold
    // their respective shard i under this chunk_id); endpoints resolved live from FMaster.
    std::vector<std::string> chunk_ids;
    std::vector<std::string> endpoints;
    std::vector<std::uint32_t> crc32c;
    // Per-shard sub-block CRC32C table: sub_block_crc32c[shard_idx][block_idx].
    std::vector<std::vector<std::uint32_t>> sub_block_crc32c;
};

struct EcBlobManifest {
    std::uint64_t seq_id = 0;
    unsigned data_shards = 4;
    unsigned parity_shards = 2;
    std::uint64_t logical_length = 0;
    bool managed = false; // True when backed by a native FMaster EC Space/PG.
    std::vector<EcStripe> stripes;
};

// Streaming payload source: fills dst[0..max_bytes) and returns bytes produced (0 = EOF).
using EcStreamReader = std::function<std::size_t(char* dst, std::size_t max_bytes)>;

// Encodes finalized read-only Blob payloads into k+m Reed-Solomon stripes
// spread across distinct chunk_servers (reducing storage overhead from 3.0x to
// 1.5x for 4+2) and transparently reads/reconstructs across up to m node losses.
//
// Supports two modes:
// 1. Native FMaster-managed EC Space (*_managed methods): allocates ChunkRoutes
//    via SpaceClient (binding to legal Space/PGs with pg_epoch fencing, FMeta
//    catalog tracking for DeleteBlob GC, live topology resolution on read, and
//    RS-based stripe self-healing via repair_ec_stripe).
// 2. Standalone endpoint mode: direct k+m endpoints for unit/local tests.
class EcBlobTier {
public:
    explicit EcBlobTier(ClientOptions options = {});

    // Native FMaster-managed EC Space streaming write (O(stripe_bytes) RAM).
    // Uses SpaceSpec.ec (data_shards, parity_shards, stripe_bytes) and FMaster PG placement.
    EcBlobManifest write_ec_blob_managed(const SpaceClient& space,
                                         const EcStreamReader& reader,
                                         std::string_view request_id = {}) const;

    EcBlobManifest write_ec_blob_managed(const SpaceClient& space,
                                         std::string_view payload,
                                         std::string_view request_id = {}) const;

    // Reads [offset, offset + length) from a managed EC manifest, resolving live
    // PG replicas & pg_epoch from FMaster via SpaceClient (handles PG migration).
    std::string read_ec_blob_managed(const SpaceClient& space,
                                     const EcBlobManifest& manifest,
                                     std::uint64_t offset,
                                     std::size_t length) const;

    // Self-heals missing or corrupt shards in a managed EC stripe onto the current
    // FMaster PG targets via GF(2^8) Reed-Solomon reconstruction.
    // Returns the number of repaired shards.
    unsigned repair_ec_stripe(const SpaceClient& space,
                              const EcStripe& stripe,
                              unsigned data_shards,
                              unsigned parity_shards) const;

    // Standalone streaming write (O(stripe_bytes) RAM) to explicit endpoints.
    EcBlobManifest write_ec_blob_stream(std::uint64_t seq_id,
                                        std::uint32_t space_id,
                                        const EcStreamReader& reader,
                                        const std::vector<std::string>& target_endpoints,
                                        const EcPolicy& policy = {}) const;

    // Standalone convenience overload for in-memory payloads.
    EcBlobManifest write_ec_blob(std::uint64_t seq_id,
                                 std::uint32_t space_id,
                                 std::string_view payload,
                                 const std::vector<std::string>& target_endpoints,
                                 const EcPolicy& policy = {}) const;

    // Standalone read from an explicit-endpoint EC manifest.
    std::string read_ec_blob(const EcBlobManifest& manifest,
                             std::uint64_t offset,
                             std::size_t length) const;

    // Best-effort deletion of all chunks referenced by a standalone manifest.
    void delete_ec_blob(const EcBlobManifest& manifest, bool permanent = false) const;

    // Number of cached (endpoint, pg_epoch) connections currently held in the pool.
    std::size_t pooled_connections() const;
    // Number of cached managed PG routes (avoids per-stripe FMeta LocateChunk RPCs).
    std::size_t cached_pg_routes() const;

    static std::string serialize_manifest(const EcBlobManifest& manifest);
    static EcBlobManifest parse_manifest(std::string_view data);

private:
    struct CachedPgRoute {
        std::uint64_t epoch = 0;
        std::vector<std::string> endpoints;
    };

    std::shared_ptr<ChunkClient> client_for(const std::string& endpoint,
                                            std::uint64_t pg_epoch = 0) const;
    CachedPgRoute resolve_managed_pg(const SpaceClient& space,
                                     const std::string& cid,
                                     bool force_refresh = false) const;

    ClientOptions options_;
    mutable std::mutex pool_mu_;
    mutable std::unordered_map<std::string, std::shared_ptr<ChunkClient>> client_pool_;
    mutable std::mutex pg_cache_mu_;
    mutable std::unordered_map<std::uint32_t, CachedPgRoute> pg_route_cache_;
};

} // namespace chunkstore::tier
