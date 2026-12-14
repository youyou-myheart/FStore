#pragma once

#include "common/chunk_id.hpp"
#include <array>
#include <cstring>

namespace chunkstore::metaspace {
inline constexpr std::string_view name = "metaspace";
inline constexpr std::uint32_t space_id = 255;
inline constexpr std::uint32_t replicas = 5;
inline constexpr std::uint32_t pg_count = metadata_pg_count;
inline constexpr std::uint32_t pg_begin = global_pg_count - pg_count;
inline constexpr std::uint64_t chunk_bytes = 8ULL * 1024 * 1024;

// Node and application names are not Chunk IDs.
inline constexpr auto name_alphabet = [] {
    std::array<bool, 256> bytes{};
    for (unsigned char byte : std::string_view("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_.-"))
        bytes[byte] = true;
    return bytes;
}();
inline constexpr bool valid_name(std::string_view id) noexcept {
    if (id.empty() || id.size() > 128 || id == "." || id == "..") return false;
    for (unsigned char byte : id) if (!name_alphabet[byte]) return false;
    return true;
}

// The initial Root has sequence zero. A migration chooses a different index
// in the same namespace. Ordinary data can never use this reserved Space.
inline bool encoded(std::string_view id) noexcept {
    return id.size() == 32 && id.substr(16, 2) == "ff" && valid_storage_chunk_id(id);
}
inline constexpr std::uint64_t manifest_bit = 1ULL << 55;
inline bool is_root(std::string_view id) noexcept {
    return encoded(id) && id.substr(5, 11) == "00000000000";
}
inline bool is_manifest(std::string_view id) noexcept {
    return encoded(id) && !is_root(id) && id[18] >= '8';
}
inline bool is_part(std::string_view id) noexcept {
    return encoded(id) && !is_root(id) && id[18] < '8';
}
inline std::string root(std::uint32_t shard) {
    return ChunkId{ChunkId::sequence(shard, 0), space_id, shard}.str();
}
// An epoch gets one complete cycle of PGs. Skip the cycle containing
// the initial Root so a transfer can never re-use the bootstrap file.
inline std::string transfer_root(std::string_view current, std::uint64_t epoch, std::uint32_t pg) {
    if (!encoded(current) || !epoch || pg < pg_begin || pg >= global_pg_count)
        throw std::invalid_argument("invalid Root transfer identity");
    const auto id = ChunkId::parse(current);
    if (id.local_sequence() || epoch >= ChunkId::max_index / pg_count)
        throw std::invalid_argument("invalid or exhausted Root epoch");
    auto cycle = epoch - 1;
    if (cycle >= hash_index56(id.shard_id()) / pg_count) ++cycle;
    return ChunkId{id.seq_id, space_id, unhash_index56(cycle * pg_count + pg - pg_begin)}.str();
}
// All stored FHA IDs are 128-bit IDs in Space 255.
inline bool valid_chunk_id(std::string_view id) noexcept { return encoded(id); }
inline std::uint32_t pg(std::string_view id) {
    // The RPC and nested FileReplica gates run on the same owner. Reuse only
    // the immutable ID -> PG calculation, never a pointer, epoch or PG state.
    struct LastRoute { std::array<char, 32> key; std::uint32_t pg; };
    static thread_local LastRoute last{};
    if (id.size() == last.key.size() && last.pg && !std::memcmp(last.key.data(), id.data(), last.key.size()))
        return last.pg;
    ChunkId decoded;
    if (!ChunkId::try_parse(id, decoded) || decoded.space_id != space_id)
        throw std::invalid_argument("expected a 128-bit metaspace ID");
    std::memcpy(last.key.data(), id.data(), last.key.size());
    last.pg = decoded.pg();
    return last.pg;
}
inline bool contains(std::uint32_t id) { return id >= pg_begin && id < global_pg_count; }
} // namespace chunkstore::metaspace
