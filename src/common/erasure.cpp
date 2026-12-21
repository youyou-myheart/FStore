#include "common/erasure.hpp"

#include <algorithm>
#include <array>
#include <cstring>
#include <stdexcept>

namespace chunkstore::ec {
namespace {

struct GF256 {
    std::array<std::uint8_t, 512> exp{};
    std::array<std::uint8_t, 256> log{};
    std::array<std::array<std::uint8_t, 256>, 256> mul{};

    GF256() {
        unsigned x = 1;
        for (unsigned i = 0; i < 255; ++i) {
            exp[i] = static_cast<std::uint8_t>(x);
            log[x] = static_cast<std::uint8_t>(i);
            x <<= 1;
            if (x & 0x100u) x ^= 0x11du; // x^8 + x^4 + x^3 + x^2 + 1
        }
        for (unsigned i = 255; i < 512; ++i) exp[i] = exp[i - 255];
        log[0] = 0;
        for (unsigned a = 0; a < 256; ++a) {
            for (unsigned b = 0; b < 256; ++b) {
                if (a == 0 || b == 0) mul[a][b] = 0;
                else mul[a][b] = exp[static_cast<unsigned>(log[a]) + static_cast<unsigned>(log[b])];
            }
        }
    }

    std::uint8_t inv(std::uint8_t a) const {
        if (a == 0) throw std::invalid_argument("GF(256) division by zero");
        return exp[255 - log[a]];
    }
};

const GF256& gf() {
    static const GF256 instance;
    return instance;
}

void mul_add_slice(std::uint8_t* dst, const std::uint8_t* src, std::uint8_t coeff, std::size_t n) noexcept {
    if (coeff == 0 || n == 0) return;
    if (coeff == 1) {
        for (std::size_t i = 0; i < n; ++i) dst[i] ^= src[i];
        return;
    }
    const auto& row = gf().mul[coeff];
    for (std::size_t i = 0; i < n; ++i) {
        dst[i] ^= row[src[i]];
    }
}

// Invert a k x k matrix over GF(2^8) in-place using Gauss-Jordan elimination.
std::vector<std::uint8_t> invert_matrix(std::vector<std::uint8_t> a, unsigned k) {
    const auto& field = gf();
    std::vector<std::uint8_t> inv(static_cast<std::size_t>(k) * k, 0);
    for (unsigned i = 0; i < k; ++i) inv[i * k + i] = 1;

    for (unsigned col = 0; col < k; ++col) {
        unsigned pivot = col;
        while (pivot < k && a[pivot * k + col] == 0) ++pivot;
        if (pivot == k) throw std::runtime_error("singular Reed-Solomon decoding matrix");
        if (pivot != col) {
            for (unsigned j = 0; j < k; ++j) {
                std::swap(a[col * k + j], a[pivot * k + j]);
                std::swap(inv[col * k + j], inv[pivot * k + j]);
            }
        }
        const std::uint8_t scale = field.inv(a[col * k + col]);
        if (scale != 1) {
            const auto& row_mul = field.mul[scale];
            for (unsigned j = 0; j < k; ++j) {
                a[col * k + j] = row_mul[a[col * k + j]];
                inv[col * k + j] = row_mul[inv[col * k + j]];
            }
        }
        for (unsigned r = 0; r < k; ++r) {
            if (r == col) continue;
            const std::uint8_t factor = a[r * k + col];
            if (factor == 0) continue;
            const auto& fmul = field.mul[factor];
            for (unsigned j = 0; j < k; ++j) {
                a[r * k + j] ^= fmul[a[col * k + j]];
                inv[r * k + j] ^= fmul[inv[col * k + j]];
            }
        }
    }
    return inv;
}

} // namespace

ReedSolomon::ReedSolomon(unsigned data_shards, unsigned parity_shards)
    : k_(data_shards), m_(parity_shards) {
    if (k_ == 0 || m_ == 0 || k_ + m_ > 255) {
        throw std::invalid_argument("ReedSolomon requires k >= 1, m >= 1, and k + m <= 255");
    }
    const auto& field = gf();
    matrix_.assign(static_cast<std::size_t>(k_ + m_) * k_, 0);
    // Systematic identity top k rows.
    for (unsigned i = 0; i < k_; ++i) {
        matrix_[i * k_ + i] = 1;
    }
    // Cauchy parity rows: x_i = i (0..m-1), y_j = m + j (m..m+k-1), x_i ^ y_j != 0.
    for (unsigned i = 0; i < m_; ++i) {
        for (unsigned j = 0; j < k_; ++j) {
            const auto denom = static_cast<std::uint8_t>(i ^ (m_ + j));
            matrix_[(k_ + i) * k_ + j] = field.inv(denom);
        }
    }
}

void ReedSolomon::encode(std::span<const std::span<const std::uint8_t>> data,
                         std::span<const std::span<std::uint8_t>> parity) const {
    if (data.size() != k_ || parity.size() != m_) {
        throw std::invalid_argument("ReedSolomon::encode shard count mismatch");
    }
    const std::size_t shard_len = data[0].size();
    for (const auto& d : data) {
        if (d.size() != shard_len) throw std::invalid_argument("data shard length mismatch");
    }
    for (const auto& p : parity) {
        if (p.size() != shard_len) throw std::invalid_argument("parity shard length mismatch");
        if (shard_len > 0) std::memset(p.data(), 0, shard_len);
    }
    for (unsigned i = 0; i < m_; ++i) {
        for (unsigned j = 0; j < k_; ++j) {
            const auto coeff = matrix_[(k_ + i) * k_ + j];
            mul_add_slice(parity[i].data(), data[j].data(), coeff, shard_len);
        }
    }
}

void ReedSolomon::reconstruct(std::span<std::vector<std::uint8_t>> shards,
                              std::span<const std::uint8_t> present) const {
    if (shards.size() != k_ + m_ || present.size() != k_ + m_) {
        throw std::invalid_argument("ReedSolomon::reconstruct shard count mismatch");
    }
    std::vector<unsigned> available;
    available.reserve(k_);
    std::size_t shard_len = 0;
    bool have_len = false;
    bool all_present = true;
    for (unsigned i = 0; i < k_ + m_; ++i) {
        if (present[i]) {
            if (!have_len) {
                shard_len = shards[i].size();
                have_len = true;
            } else if (shards[i].size() != shard_len) {
                throw std::invalid_argument("present shard length mismatch");
            }
            if (available.size() < k_) available.push_back(i);
        } else {
            all_present = false;
        }
    }
    if (all_present) return;
    if (available.size() < k_) {
        throw std::runtime_error("too many missing shards to reconstruct Reed-Solomon stripe");
    }

    // Build k x k submatrix from the first k surviving shards and invert it.
    std::vector<std::uint8_t> sub(static_cast<std::size_t>(k_) * k_, 0);
    for (unsigned r = 0; r < k_; ++r) {
        const unsigned src_row = available[r];
        std::memcpy(&sub[r * k_], &matrix_[src_row * k_], k_);
    }
    const auto inv = invert_matrix(std::move(sub), k_);

    // Reconstruct any missing data shards [0..k-1].
    for (unsigned d = 0; d < k_; ++d) {
        if (present[d]) continue;
        shards[d].assign(shard_len, 0);
        for (unsigned c = 0; c < k_; ++c) {
            mul_add_slice(shards[d].data(), shards[available[c]].data(), inv[d * k_ + c], shard_len);
        }
    }

    // Reconstruct any missing parity shards [k..k+m-1] from the now-complete data shards.
    bool need_parity = false;
    for (unsigned p = 0; p < m_; ++p) {
        if (!present[k_ + p]) {
            need_parity = true;
            shards[k_ + p].assign(shard_len, 0);
        }
    }
    if (need_parity) {
        for (unsigned p = 0; p < m_; ++p) {
            if (present[k_ + p]) continue;
            for (unsigned j = 0; j < k_; ++j) {
                mul_add_slice(shards[k_ + p].data(), shards[j].data(), matrix_[(k_ + p) * k_ + j], shard_len);
            }
        }
    }
}

std::uint32_t ReedSolomon::crc32c(std::span<const std::uint8_t> bytes) noexcept {
    std::uint32_t crc = 0xFFFFFFFFu;
    for (const std::uint8_t b : bytes) {
        crc ^= b;
        for (int i = 0; i < 8; ++i) {
            crc = (crc >> 1) ^ (0x82F63B78u & (0u - (crc & 1u)));
        }
    }
    return ~crc;
}

} // namespace chunkstore::ec
