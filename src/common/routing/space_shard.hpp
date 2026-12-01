#pragma once
#include "fmaster.pb.h"
#include "common/chunk_id.hpp"
#include <algorithm>
#include <stdexcept>
#include <string_view>

namespace chunkstore::meta {
// Persisted algorithm version 2: FNV-1a over exact key bytes, then the existing
// bijective 64-bit mixer. Never use std::hash for durable routing.
inline std::uint64_t hash_name(std::string_view name) {
    std::uint64_t value = 14695981039346656037ULL;
    for (unsigned char c : name) value = (value ^ c) * 1099511628211ULL;
    return hash_chunk_index(value);
}
template<class Scope>
inline std::uint32_t name_shard(const Scope& scope, std::string_view name) {
    if (scope.routing_version() != 2 || scope.shard_ids().empty()) throw std::invalid_argument("namespace has no named Shard layout");
    return scope.shard_ids(static_cast<int>(hash_name(name) % scope.shard_ids_size()));
}
// Named-layout-only sequence namespace: 40-bit local counter + 8-bit shard-1.
// Legacy hash-sequence layouts cannot be mixed with this version.
inline std::uint32_t sequence_shard(std::uint64_t sequence) {
    if (sequence < 256 || sequence > ChunkId::max_sequence) throw std::invalid_argument("invalid named Blob sequence");
    return static_cast<std::uint32_t>(sequence & 255) + 1;
}
inline void validate_blob_name(std::string_view name) {
    if (name.empty() || name.size() > 1024 || name.find('\0') != name.npos) throw std::invalid_argument("blob_name must contain 1..1024 bytes without NUL");
}
}
