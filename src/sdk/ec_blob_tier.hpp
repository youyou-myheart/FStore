#pragma once

#include "common/erasure.hpp"
#include "sdk/chunk_client.hpp"

#include <cstdint>
#include <string>
#include <string_view>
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

// Encodes finalized read-only Blob payloads into k+m Reed-Solomon stripes
// spread across distinct chunk_servers (reducing storage overhead from 3.0x to
// 1.5x for 4+2) and transparently reads/reconstructs across up to m node losses.
class EcBlobTier {
public:
    explicit EcBlobTier(ClientOptions options = {});

    // Encodes a finalized payload into EC stripes written & frozen onto
    // target_endpoints (size >= policy.data_shards + policy.parity_shards).
    EcBlobManifest write_ec_blob(std::uint64_t seq_id,
                                 std::uint32_t space_id,
                                 std::string_view payload,
                                 const std::vector<std::string>& target_endpoints,
                                 const EcPolicy& policy = {}) const;

    // Reads [offset, offset + length) transparently from an EC manifest.
    // Reads data shards first; on any missing/corrupt/timed-out shard, fetches
    // parity shards and reconstructs in-flight via GF(2^8) Reed-Solomon.
    std::string read_ec_blob(const EcBlobManifest& manifest,
                             std::uint64_t offset,
                             std::size_t length) const;

    static std::string serialize_manifest(const EcBlobManifest& manifest);
    static EcBlobManifest parse_manifest(std::string_view data);

private:
    ClientOptions options_;
};

} // namespace chunkstore::tier
