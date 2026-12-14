#pragma once

#include "common/metaspace.hpp"

// Deterministic identifiers for fixtures that use several independent journals
// on the same five test replicas. Production IDs come from the Shard allocator.
namespace test {
inline std::string manifest(std::string_view label, unsigned shard = 1) {
    std::uint64_t n = 0;
    for (unsigned char c : label) n = n * 131 + c;
    const auto seq = 1 + chunkstore::hash_chunk_index(n) % (chunkstore::ChunkId::max_local_sequence - 1);
    return chunkstore::ChunkId{chunkstore::ChunkId::sequence(shard, seq), 255, chunkstore::metaspace::manifest_bit}.str();
}
inline std::string part(std::string_view label, std::uint64_t index = 0, unsigned shard = 1) {
    auto id = chunkstore::ChunkId::parse(manifest(label, shard));
    id.index = index;
    return id.str();
}
inline bool journal_data(std::string_view text) {
    if (!chunkstore::metaspace::encoded(text)) return false;
    auto id = chunkstore::ChunkId::parse(text);
    return id.local_sequence() && id.index < chunkstore::metaspace::manifest_bit;
}
} // namespace test
