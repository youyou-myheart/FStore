#pragma once

#include "common/chunk_id.hpp"
#include <array>

namespace chunkstore::metaspace {
inline constexpr std::string_view name = "metaspace";
inline constexpr std::uint32_t space_id = 255;
inline constexpr std::uint32_t replicas = 5;
inline constexpr std::uint32_t pg_count = 200;
inline constexpr std::uint32_t pg_begin = global_pg_count - pg_count;
inline constexpr std::uint64_t chunk_bytes = 8ULL * 1024 * 1024;

// Shared by the RPC boundary and storage entry points. One table lookup per
// byte avoids repeatedly searching the whole alphabet on every Chunk access.
inline constexpr auto chunk_id_alphabet = [] {
    std::array<bool, 256> bytes{};
    for (unsigned char byte : std::string_view("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_.-"))
        bytes[byte] = true;
    return bytes;
}();
inline constexpr bool valid_chunk_id(std::string_view id) noexcept {
    if (id.empty() || id.size() > 128 || id == "." || id == "..") return false;
    for (unsigned char byte : id) if (!chunk_id_alphabet[byte]) return false;
    return true;
}

// Version 1: FHA IDs are opaque strings, independent of user Blob/Chunk IDs.
// The reserved interval and hash are persisted storage layout, never std::hash.
inline std::uint32_t pg(std::string_view id) {
    std::uint64_t hash = 14695981039346656037ULL;
    for (unsigned char byte : id) hash = (hash ^ byte) * 1099511628211ULL;
    return pg_begin + static_cast<std::uint32_t>(hash_chunk_index(hash) % pg_count);
}
inline bool contains(std::uint32_t id) { return id >= pg_begin && id < global_pg_count; }
} // namespace chunkstore::metaspace
