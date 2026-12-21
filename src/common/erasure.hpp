#pragma once

#include <cstddef>
#include <cstdint>
#include <span>
#include <vector>

namespace chunkstore::ec {

// GF(2^8) systematic Cauchy Reed-Solomon codec (primitive polynomial 0x11d).
// Supports any (k, m) with k >= 1, m >= 1, k + m <= 255 (e.g. 4+2, 6+3).
// Reconstructs any subset of up to m simultaneous data/parity erasures.
class ReedSolomon {
public:
    ReedSolomon(unsigned data_shards, unsigned parity_shards);

    unsigned data_shards() const noexcept { return k_; }
    unsigned parity_shards() const noexcept { return m_; }
    unsigned total_shards() const noexcept { return k_ + m_; }

    // Computes m parity shards of equal byte length from k data shards.
    void encode(std::span<const std::span<const std::uint8_t>> data,
                std::span<const std::span<std::uint8_t>> parity) const;

    // Reconstructs all missing shards in-place (shards.size() == k + m).
    // Requires at least k entries in present[] to be true, and all present
    // shards to share the same non-zero byte length.
    void reconstruct(std::span<std::vector<std::uint8_t>> shards,
                     std::span<const std::uint8_t> present) const;

    static std::uint32_t crc32c(std::span<const std::uint8_t> bytes) noexcept;

private:
    unsigned k_;
    unsigned m_;
    // Systematic generator matrix of shape (k + m) x k:
    // rows [0..k-1] are I_k; rows [k..k+m-1] are Cauchy matrix C_{i,j} = 1/(i ^ (m + j)).
    std::vector<std::uint8_t> matrix_;
};

} // namespace chunkstore::ec
