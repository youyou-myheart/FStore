#pragma once

#include <array>
#include <cstdint>
#include <stdexcept>
#include <string>
#include <string_view>

namespace chunkstore {
inline constexpr std::string_view chunk_id_hex = "0123456789abcdef";
inline constexpr auto chunk_id_digits = [] {
    std::array<std::uint8_t, 256> digits{};
    digits.fill(0xff);
    for (unsigned i = 0; i < chunk_id_hex.size(); ++i)
        digits[static_cast<unsigned char>(chunk_id_hex[i])] = i;
    return digits;
}();
inline constexpr std::uint32_t global_pg_count = 10000000;

// Full-width mixer for names, bucket selection and seeds.
inline std::uint64_t hash_chunk_index(std::uint64_t index) {
    index = (index ^ (index >> 30)) * 0xbf58476d1ce4e5b9ULL;
    index = (index ^ (index >> 27)) * 0x94d049bb133111ebULL;
    return index ^ (index >> 31);
}
// The Chunk index uses the same odd multipliers in Z/(2^56). Mask after each
// multiplication, *before* the next right shift. Truncating the 64-bit
// permutation at the end would lose information and create collisions.
inline constexpr std::uint64_t index_mask = (1ULL << 56) - 1;
inline std::uint64_t hash_index56(std::uint64_t v) {
    if (v > index_mask) throw std::invalid_argument("index exceeds 56 bits");
    v = ((v ^ (v >> 30)) * 0xbf58476d1ce4e5b9ULL) & index_mask;
    v = ((v ^ (v >> 27)) * 0x94d049bb133111ebULL) & index_mask;
    return v ^ (v >> 31);
}
inline std::uint64_t unhash_index56(std::uint64_t v) {
    if (v > index_mask) throw std::invalid_argument("cursor exceeds 56 bits");
    v = ((v ^ (v >> 31)) * 0x319642b2d24d8ec3ULL) & index_mask;
    v ^= v >> 27; v ^= v >> 54;
    v = (v * 0x96de1b173f119089ULL) & index_mask;
    return v ^ (v >> 30);
}

inline constexpr std::uint32_t metadata_pg_count = 200;
inline constexpr std::uint32_t metadata_pg_begin = global_pg_count - metadata_pg_count;

// Wire order, independent of native structure padding and byte order.
// shard:20 | local sequence:44 | space:8 | index:56.
struct ChunkId {
    static constexpr std::uint32_t max_shard = (1u << 20) - 1;
    static constexpr std::uint64_t max_local_sequence = (1ULL << 44) - 1;
    static constexpr std::uint64_t max_index = index_mask;
    std::uint64_t seq_id;
    std::uint8_t space_id;
    std::uint64_t index;

    static std::uint64_t sequence(std::uint32_t shard, std::uint64_t seq) {
        if (shard > max_shard || seq > max_local_sequence)
            throw std::invalid_argument("Shard or local sequence exceeds 20/44 bits");
        return (std::uint64_t{shard} << 44) | seq;
    }
    std::uint32_t shard_id() const { return static_cast<std::uint32_t>(seq_id >> 44); }
    std::uint64_t local_sequence() const { return seq_id & max_local_sequence; }
    static bool valid_sequence(std::uint64_t id) { return (id & max_local_sequence) != 0; }
    std::string str() const {
        if (index > max_index) throw std::invalid_argument("Chunk index exceeds 56 bits");
        std::string result(32, '0');
        auto high = seq_id;
        auto low = (std::uint64_t{space_id} << 56) | index;
        for (unsigned i = 0; i < 16; ++i) {
            result[15 - i] = chunk_id_hex[high & 15];
            result[31 - i] = chunk_id_hex[low & 15];
            high >>= 4;
            low >>= 4;
        }
        return result;
    }
    static bool try_parse(std::string_view text, ChunkId& result) noexcept {
        if (text.size() != 32) return false;
        std::uint64_t sequence = 0, low = 0;
        unsigned invalid = 0;
        for (unsigned i = 0; i < 16; ++i) {
            const auto hi = chunk_id_digits[static_cast<unsigned char>(text[i])];
            const auto lo = chunk_id_digits[static_cast<unsigned char>(text[i + 16])];
            invalid |= hi | lo;
            sequence = (sequence << 4) | hi;
            low = (low << 4) | lo;
        }
        if (invalid > 15) return false;
        result = {sequence, static_cast<std::uint8_t>(low >> 56), low & max_index};
        return true;
    }
    static ChunkId parse(std::string_view text) {
        ChunkId id;
        if (!try_parse(text, id))
            throw std::invalid_argument("Chunk ID must be 32 lowercase hex digits");
        return id;
    }
    std::uint64_t cursor() const { return hash_index56(index); }
    std::uint32_t pg() const {
        if (space_id == 255) return metadata_pg_begin + cursor() % metadata_pg_count;
        return static_cast<std::uint32_t>(cursor() % global_pg_count);
    }
};

inline bool valid_storage_chunk_id(std::string_view id) {
    ChunkId decoded;
    return ChunkId::try_parse(id, decoded);
}
} // namespace chunkstore
