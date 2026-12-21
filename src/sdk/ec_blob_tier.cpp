#include "sdk/ec_blob_tier.hpp"
#include "common/chunk_id.hpp"

#include <algorithm>
#include <cstring>
#include <sstream>
#include <stdexcept>

namespace chunkstore::tier {

EcBlobTier::EcBlobTier(ClientOptions options) : options_(options) {}

EcBlobManifest EcBlobTier::write_ec_blob(std::uint64_t seq_id,
                                         std::uint32_t space_id,
                                         std::string_view payload,
                                         const std::vector<std::string>& target_endpoints,
                                         const EcPolicy& policy) const {
    const unsigned k = policy.data_shards;
    const unsigned m = policy.parity_shards;
    const unsigned total = k + m;
    if (k == 0 || m == 0 || target_endpoints.size() < total) {
        throw std::invalid_argument("EC write requires at least k+m distinct FServer endpoints");
    }
    if (policy.stripe_bytes < k) {
        throw std::invalid_argument("stripe_bytes must be >= data_shards");
    }

    ec::ReedSolomon rs(k, m);
    EcBlobManifest manifest;
    manifest.seq_id = seq_id;
    manifest.data_shards = k;
    manifest.parity_shards = m;
    manifest.logical_length = payload.size();

    std::uint64_t logical_pos = 0;
    std::uint64_t chunk_index = 1;
    while (logical_pos < payload.size() || (payload.empty() && manifest.stripes.empty())) {
        const auto stripe_len = std::min<std::uint64_t>(policy.stripe_bytes, payload.size() - logical_pos);
        const auto shard_len = std::max<std::uint64_t>(1, (stripe_len + k - 1) / k);

        std::vector<std::vector<std::uint8_t>> shard_bufs(total, std::vector<std::uint8_t>(shard_len, 0));
        for (unsigned i = 0; i < k; ++i) {
            const auto start = i * shard_len;
            if (start < stripe_len) {
                const auto copy_len = std::min<std::uint64_t>(shard_len, stripe_len - start);
                std::memcpy(shard_bufs[i].data(), payload.data() + logical_pos + start, copy_len);
            }
        }

        std::vector<std::span<const std::uint8_t>> data_views;
        data_views.reserve(k);
        for (unsigned i = 0; i < k; ++i) data_views.emplace_back(shard_bufs[i]);
        std::vector<std::span<std::uint8_t>> parity_views;
        parity_views.reserve(m);
        for (unsigned i = 0; i < m; ++i) parity_views.emplace_back(shard_bufs[k + i]);
        rs.encode(data_views, parity_views);

        EcStripe stripe;
        stripe.logical_offset = logical_pos;
        stripe.logical_length = stripe_len;
        stripe.shard_bytes = shard_len;
        stripe.chunk_ids.reserve(total);
        stripe.endpoints.reserve(total);
        stripe.crc32c.reserve(total);

        for (unsigned i = 0; i < total; ++i) {
            const auto& ep = target_endpoints[(manifest.stripes.size() + i) % target_endpoints.size()];
            const auto cid = ChunkId{seq_id, static_cast<std::uint8_t>(space_id), chunk_index++}.str();
            const auto crc = ec::ReedSolomon::crc32c(shard_bufs[i]);

            ChunkClient client(ep, options_);
            client.create_chunk(cid, shard_len);
            client.append(cid, 0,
                          std::string_view(reinterpret_cast<const char*>(shard_bufs[i].data()), shard_len),
                          1000);
            client.freeze_chunk(cid, shard_len);

            stripe.chunk_ids.push_back(cid);
            stripe.endpoints.push_back(ep);
            stripe.crc32c.push_back(crc);
        }

        manifest.stripes.push_back(std::move(stripe));
        logical_pos += stripe_len;
        if (payload.empty()) break;
    }
    return manifest;
}

std::string EcBlobTier::read_ec_blob(const EcBlobManifest& manifest,
                                     std::uint64_t offset,
                                     std::size_t length) const {
    if (offset > manifest.logical_length || length > manifest.logical_length - offset) {
        throw std::out_of_range("EC blob read exceeds logical length");
    }
    if (length == 0) return {};

    const unsigned k = manifest.data_shards;
    const unsigned m = manifest.parity_shards;
    const unsigned total = k + m;
    ec::ReedSolomon rs(k, m);

    std::string out;
    out.reserve(length);
    const std::uint64_t req_end = offset + length;

    for (const auto& stripe : manifest.stripes) {
        const std::uint64_t s_start = stripe.logical_offset;
        const std::uint64_t s_end = s_start + stripe.logical_length;
        if (s_end <= offset || s_start >= req_end) continue;

        std::vector<std::vector<std::uint8_t>> shards(total);
        std::vector<std::uint8_t> present(total, 0);
        unsigned have = 0;

        auto try_fetch = [&](unsigned idx) {
            try {
                ChunkClient client(stripe.endpoints[idx], options_);
                const auto buf = client.read_chunk(stripe.chunk_ids[idx], 0, stripe.shard_bytes);
                if (buf.size() != stripe.shard_bytes) return;
                std::vector<std::uint8_t> bytes(stripe.shard_bytes);
                buf.copy_to(bytes.data(), stripe.shard_bytes);
                if (ec::ReedSolomon::crc32c(bytes) != stripe.crc32c[idx]) return;
                shards[idx] = std::move(bytes);
                present[idx] = 1;
                ++have;
            } catch (...) {
                // Node offline, timeout, or corrupt shard -> treat as erasure.
            }
        };

        // Fast path: fetch k data shards first.
        for (unsigned i = 0; i < k; ++i) try_fetch(i);

        // Degraded path: fetch parity shards only when needed to reach k surviving shards.
        for (unsigned i = k; i < total && have < k; ++i) try_fetch(i);

        if (have < k) {
            throw std::runtime_error("EC stripe unrecoverable: fewer than k surviving shards");
        }
        bool need_reconstruct = false;
        for (unsigned i = 0; i < k; ++i) {
            if (!present[i]) {
                need_reconstruct = true;
                break;
            }
        }
        if (need_reconstruct) {
            rs.reconstruct(shards, present);
        }

        // Extract requested sub-range [clip_start, clip_end) within this stripe.
        const std::uint64_t clip_start = std::max(offset, s_start) - s_start;
        const std::uint64_t clip_end = std::min(req_end, s_end) - s_start;
        for (std::uint64_t p = clip_start; p < clip_end;) {
            const auto shard_idx = static_cast<unsigned>(p / stripe.shard_bytes);
            const auto in_shard = static_cast<std::size_t>(p % stripe.shard_bytes);
            const auto take = static_cast<std::size_t>(
                std::min<std::uint64_t>(stripe.shard_bytes - in_shard, clip_end - p));
            out.append(reinterpret_cast<const char*>(shards[shard_idx].data() + in_shard), take);
            p += take;
        }
    }
    return out;
}

std::string EcBlobTier::serialize_manifest(const EcBlobManifest& m) {
    std::ostringstream os;
    os << "FEC1 " << m.seq_id << ' ' << m.data_shards << ' ' << m.parity_shards << ' '
       << m.logical_length << ' ' << m.stripes.size() << '\n';
    for (const auto& s : m.stripes) {
        os << s.logical_offset << ' ' << s.logical_length << ' ' << s.shard_bytes << ' '
           << s.chunk_ids.size() << '\n';
        for (std::size_t i = 0; i < s.chunk_ids.size(); ++i) {
            os << s.chunk_ids[i] << ' ' << s.endpoints[i] << ' ' << s.crc32c[i] << '\n';
        }
    }
    return os.str();
}

EcBlobManifest EcBlobTier::parse_manifest(std::string_view data) {
    std::istringstream is{std::string(data)};
    std::string magic;
    EcBlobManifest m;
    std::size_t stripe_count = 0;
    if (!(is >> magic >> m.seq_id >> m.data_shards >> m.parity_shards >> m.logical_length >> stripe_count) ||
        magic != "FEC1") {
        throw std::invalid_argument("invalid EC manifest header");
    }
    m.stripes.resize(stripe_count);
    for (auto& s : m.stripes) {
        std::size_t n = 0;
        if (!(is >> s.logical_offset >> s.logical_length >> s.shard_bytes >> n) ||
            n != m.data_shards + m.parity_shards) {
            throw std::invalid_argument("invalid EC stripe header");
        }
        s.chunk_ids.resize(n);
        s.endpoints.resize(n);
        s.crc32c.resize(n);
        for (std::size_t i = 0; i < n; ++i) {
            if (!(is >> s.chunk_ids[i] >> s.endpoints[i] >> s.crc32c[i])) {
                throw std::invalid_argument("invalid EC stripe entry");
            }
        }
    }
    return m;
}

} // namespace chunkstore::tier
