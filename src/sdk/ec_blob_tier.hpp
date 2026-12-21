#pragma once

#include "common/erasure.hpp"
#include "sdk/chunk_client.hpp"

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
};

struct EcStripe {
    std::uint64_t logical_offset = 0;
    std::uint64_t logical_length = 0;
    std::uint64_t shard_bytes = 0;
    std::vector<std::string> chunk_ids;
    std::vector<std::string> endpoints;
    std::vector<std::uint32_t> crc32c;
};

struct EcBlobManifest {
    std::uint64_t seq_id = 0;
    unsigned data_shards = 4;
    unsigned parity_shards = 2;
    std::uint64_t logical_length = 0;
    std::vector<EcStripe> stripes;
};

// Streaming payload source: fills dst[0..max_bytes) and returns bytes produced (0 = EOF).
using EcStreamReader = std::function<std::size_t(char* dst, std::size_t max_bytes)>;

// Encodes finalized read-only Blob payloads into k+m Reed-Solomon stripes
// spread across distinct chunk_servers (reducing storage overhead from 3.0x to
// 1.5x for 4+2) and transparently reads/reconstructs across up to m node losses.
//
// Features:
// - Persistent ChunkClient connection pool (reuses bRPC channels across stripes).
// - Parallel async shard writes & reads per stripe via ChunkClient async tasks.
// - Best-effort orphan chunk cleanup if any shard write fails mid-stripe.
// - Streaming write (O(stripe_bytes) RAM) for multi-GB checkpoints.
// - Sub-range fast-path reads (fetches only overlapping byte slices from target
//   data shards; falls back to full-stripe parity reconstruction on erasure).
class EcBlobTier {
public:
    explicit EcBlobTier(ClientOptions options = {});

    // Streams payload one stripe at a time (O(stripe_bytes) RAM) into EC stripes
    // written & frozen in parallel across target_endpoints.
    EcBlobManifest write_ec_blob_stream(std::uint64_t seq_id,
                                        std::uint32_t space_id,
                                        const EcStreamReader& reader,
                                        const std::vector<std::string>& target_endpoints,
                                        const EcPolicy& policy = {}) const;

    // Convenience overload for in-memory payloads (delegates to write_ec_blob_stream).
    EcBlobManifest write_ec_blob(std::uint64_t seq_id,
                                 std::uint32_t space_id,
                                 std::string_view payload,
                                 const std::vector<std::string>& target_endpoints,
                                 const EcPolicy& policy = {}) const;

    // Reads [offset, offset + length) transparently from an EC manifest.
    // Fast path: fetches only the exact overlapping byte sub-ranges from the
    // needed data shards in parallel (1x read amplification).
    // Degraded path: if any needed data shard fails or returns short data, fetches
    // full surviving data + parity shards in parallel, verifies CRC32C, and
    // reconstructs in-flight via GF(2^8) Reed-Solomon.
    std::string read_ec_blob(const EcBlobManifest& manifest,
                             std::uint64_t offset,
                             std::size_t length) const;

    // Best-effort deletion of all chunks referenced by a manifest.
    void delete_ec_blob(const EcBlobManifest& manifest, bool permanent = false) const;

    // Number of cached endpoint connections currently held in the pool.
    std::size_t pooled_connections() const;

    static std::string serialize_manifest(const EcBlobManifest& manifest);
    static EcBlobManifest parse_manifest(std::string_view data);

private:
    std::shared_ptr<ChunkClient> client_for(const std::string& endpoint) const;

    ClientOptions options_;
    mutable std::mutex pool_mu_;
    mutable std::unordered_map<std::string, std::shared_ptr<ChunkClient>> client_pool_;
};

} // namespace chunkstore::tier
