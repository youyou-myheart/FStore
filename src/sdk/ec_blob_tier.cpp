#include "sdk/ec_blob_tier.hpp"
#include "common/chunk_id.hpp"

#include <algorithm>
#include <cstring>
#include <sstream>
#include <stdexcept>

namespace chunkstore::tier {
namespace {
async::Task<void> write_one_shard_async(std::shared_ptr<ChunkClient> client,
                                        std::string cid,
                                        std::string data) {
    const auto shard_len = data.size();
    co_await client->create_chunk_async(cid, shard_len);
    co_await client->append_async(cid, 0, std::move(data), 1000);
    co_await client->freeze_chunk_async(cid, shard_len);
}

struct ShardSliceResult {
    bool ok = false;
    std::string data;
};

async::Task<ShardSliceResult> read_slice_async(std::shared_ptr<ChunkClient> client,
                                               std::string cid,
                                               std::uint64_t off,
                                               std::size_t len) {
    ShardSliceResult res;
    try {
        const auto buf = co_await client->read_chunk_async(std::move(cid), off, len);
        if (buf.size() == len) {
            res.data.resize(len);
            buf.copy_to(res.data.data(), len);
            res.ok = true;
        }
    } catch (...) {
        res.ok = false;
    }
    co_return res;
}

struct FullShardResult {
    bool ok = false;
    std::vector<std::uint8_t> bytes;
};

async::Task<FullShardResult> read_full_verified_async(std::shared_ptr<ChunkClient> client,
                                                      std::string cid,
                                                      std::uint64_t shard_bytes,
                                                      std::uint32_t expected_crc) {
    FullShardResult res;
    try {
        const auto buf = co_await client->read_chunk_async(std::move(cid), 0, shard_bytes);
        if (buf.size() == shard_bytes) {
            res.bytes.resize(shard_bytes);
            buf.copy_to(res.bytes.data(), shard_bytes);
            if (ec::ReedSolomon::crc32c(res.bytes) == expected_crc) {
                res.ok = true;
            }
        }
    } catch (...) {
        res.ok = false;
    }
    co_return res;
}
} // namespace

EcBlobTier::EcBlobTier(ClientOptions options) : options_(options) {}

std::shared_ptr<ChunkClient> EcBlobTier::client_for(const std::string& endpoint,
                                                    std::uint64_t pg_epoch) const {
    const std::string key = pg_epoch == 0 ? endpoint : (endpoint + "@" + std::to_string(pg_epoch));
    std::lock_guard lock(pool_mu_);
    auto it = client_pool_.find(key);
    if (it != client_pool_.end()) return it->second;
    ClientOptions opts = options_;
    opts.pg_epoch = pg_epoch;
    auto client = std::make_shared<ChunkClient>(endpoint, opts);
    client_pool_.emplace(key, client);
    return client;
}

std::size_t EcBlobTier::pooled_connections() const {
    std::lock_guard lock(pool_mu_);
    return client_pool_.size();
}

EcBlobManifest EcBlobTier::write_ec_blob_managed(const SpaceClient& space,
                                                 const EcStreamReader& reader,
                                                 std::string_view request_id) const {
    if (!reader) throw std::invalid_argument("EC stream reader must not be null");

    auto blob = space.create_blob(1, request_id);
    if (blob.chunks.empty()) throw std::runtime_error("FMaster returned no initial chunk for EC blob");
    const auto& spec = blob.chunks[0].route().space().spec();
    if (!spec.has_ec()) {
        throw std::invalid_argument("Space is not configured as a native EC Space (SpaceSpec.ec missing)");
    }
    const unsigned k = spec.ec().data_shards();
    const unsigned m = spec.ec().parity_shards();
    const unsigned total = k + m;
    const std::size_t stripe_bytes = spec.ec().stripe_bytes() ? spec.ec().stripe_bytes() : (4ULL << 20);

    ec::ReedSolomon rs(k, m);
    EcBlobManifest manifest;
    manifest.seq_id = blob.seq_id;
    manifest.data_shards = k;
    manifest.parity_shards = m;
    manifest.logical_length = 0;
    manifest.managed = true;

    std::string stripe_buf(stripe_bytes, '\0');
    std::uint64_t logical_pos = 0;
    std::optional<std::uint64_t> next_cursor = blob.next_cursor;
    std::size_t stripe_idx = 0;

    for (;;) {
        std::size_t filled = 0;
        while (filled < stripe_bytes) {
            const std::size_t n = reader(stripe_buf.data() + filled, stripe_bytes - filled);
            if (n == 0) break;
            filled += n;
        }
        if (filled == 0 && !manifest.stripes.empty()) break;

        SpaceChunk sc = (stripe_idx == 0)
            ? std::move(blob.chunks[0])
            : [&]() -> SpaceChunk {
                auto batch = next_cursor
                    ? space.allocate_chunks(blob.seq_id, *next_cursor, 1)
                    : space.allocate_chunks(blob.seq_id, 1);
                if (batch.chunks.empty()) throw std::runtime_error("FMaster allocated empty EC stripe chunk");
                next_cursor = batch.next_cursor;
                return std::move(batch.chunks[0]);
            }();
        ++stripe_idx;

        const auto& pg = sc.route().pg();
        if (static_cast<unsigned>(pg.replicas_size()) < total) {
            throw std::runtime_error("FMaster PG has fewer replicas than EC k+m");
        }

        const std::uint64_t stripe_len = filled;
        const std::uint64_t shard_len = std::max<std::uint64_t>(1, (stripe_len + k - 1) / k);
        std::vector<std::vector<std::uint8_t>> shard_bufs(total, std::vector<std::uint8_t>(shard_len, 0));
        for (unsigned i = 0; i < k; ++i) {
            const auto start = i * shard_len;
            if (start < stripe_len) {
                const auto copy_len = std::min<std::uint64_t>(shard_len, stripe_len - start);
                std::memcpy(shard_bufs[i].data(), stripe_buf.data() + start, copy_len);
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
        stripe.chunk_ids.push_back(sc.id()); // Single FMaster-managed ChunkId for the whole stripe.
        stripe.crc32c.reserve(total);

        std::vector<async::Task<void>> tasks;
        tasks.reserve(total);
        for (unsigned i = 0; i < total; ++i) {
            const auto& ep = pg.replicas(static_cast<int>(i)).endpoint();
            stripe.crc32c.push_back(ec::ReedSolomon::crc32c(shard_bufs[i]));
            std::string shard_str(reinterpret_cast<const char*>(shard_bufs[i].data()), shard_len);
            tasks.push_back(write_one_shard_async(client_for(ep, pg.epoch()), sc.id(), std::move(shard_str)));
        }

        std::exception_ptr first_err;
        for (auto& t : tasks) {
            try {
                t.get();
            } catch (...) {
                if (!first_err) first_err = std::current_exception();
            }
        }
        if (first_err) {
            for (unsigned i = 0; i < total; ++i) {
                try {
                    client_for(pg.replicas(static_cast<int>(i)).endpoint(), pg.epoch())
                        ->delete_chunk(sc.id(), false);
                } catch (...) {}
            }
            std::rethrow_exception(first_err);
        }

        manifest.stripes.push_back(std::move(stripe));
        logical_pos += stripe_len;
        manifest.logical_length = logical_pos;
        if (filled < stripe_bytes) break;
    }
    return manifest;
}

EcBlobManifest EcBlobTier::write_ec_blob_managed(const SpaceClient& space,
                                                 std::string_view payload,
                                                 std::string_view request_id) const {
    std::size_t pos = 0;
    return write_ec_blob_managed(
        space,
        [&](char* dst, std::size_t max_bytes) -> std::size_t {
            if (pos >= payload.size()) return 0;
            const std::size_t n = std::min(max_bytes, payload.size() - pos);
            std::memcpy(dst, payload.data() + pos, n);
            pos += n;
            return n;
        },
        request_id);
}

std::string EcBlobTier::read_ec_blob_managed(const SpaceClient& space,
                                             const EcBlobManifest& manifest,
                                             std::uint64_t offset,
                                             std::size_t length) const {
    if (!manifest.managed) {
        return read_ec_blob(manifest, offset, length);
    }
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
        if (stripe.chunk_ids.empty()) throw std::invalid_argument("managed EC stripe missing chunk_id");

        const auto& cid = stripe.chunk_ids[0];
        const auto sc = space.open_chunk(cid);
        const auto& pg = sc.route().pg();
        if (static_cast<unsigned>(pg.replicas_size()) < total) {
            throw std::runtime_error("FMaster PG has fewer replicas than EC k+m");
        }

        const std::uint64_t clip_start = std::max(offset, s_start) - s_start;
        const std::uint64_t clip_end = std::min(req_end, s_end) - s_start;

        // Fast path: sub-range parallel read from live FMaster PG data shard targets.
        std::vector<async::Task<ShardSliceResult>> fast_tasks;
        for (std::uint64_t p = clip_start; p < clip_end;) {
            const auto shard_idx = static_cast<unsigned>(p / stripe.shard_bytes);
            const auto in_shard = p % stripe.shard_bytes;
            const auto take = static_cast<std::size_t>(
                std::min<std::uint64_t>(stripe.shard_bytes - in_shard, clip_end - p));
            const auto& ep = pg.replicas(static_cast<int>(shard_idx)).endpoint();
            fast_tasks.push_back(read_slice_async(client_for(ep, pg.epoch()), cid, in_shard, take));
            p += take;
        }

        bool fast_ok = true;
        std::vector<ShardSliceResult> fast_results;
        fast_results.reserve(fast_tasks.size());
        for (auto& t : fast_tasks) {
            auto res = t.get();
            if (!res.ok) fast_ok = false;
            fast_results.push_back(std::move(res));
        }
        if (fast_ok) {
            for (const auto& r : fast_results) out.append(r.data);
            continue;
        }

        // Degraded path: parallel full-stripe read + CRC32C verify + RS reconstruction.
        std::vector<async::Task<FullShardResult>> full_tasks;
        full_tasks.reserve(total);
        for (unsigned i = 0; i < total; ++i) {
            const auto& ep = pg.replicas(static_cast<int>(i)).endpoint();
            full_tasks.push_back(read_full_verified_async(
                client_for(ep, pg.epoch()), cid, stripe.shard_bytes, stripe.crc32c[i]));
        }

        std::vector<std::vector<std::uint8_t>> shards(total);
        std::vector<std::uint8_t> present(total, 0);
        unsigned have = 0;
        for (unsigned i = 0; i < total; ++i) {
            auto res = full_tasks[i].get();
            if (res.ok) {
                shards[i] = std::move(res.bytes);
                present[i] = 1;
                ++have;
            }
        }
        if (have < k) {
            throw std::runtime_error("managed EC stripe unrecoverable: fewer than k surviving shards");
        }
        bool need_reconstruct = false;
        for (unsigned i = 0; i < k; ++i) {
            if (!present[i]) {
                need_reconstruct = true;
                break;
            }
        }
        if (need_reconstruct) rs.reconstruct(shards, present);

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

unsigned EcBlobTier::repair_ec_stripe(const SpaceClient& space,
                                      const EcStripe& stripe,
                                      unsigned data_shards,
                                      unsigned parity_shards) const {
    if (stripe.chunk_ids.empty()) throw std::invalid_argument("managed EC stripe missing chunk_id");
    const unsigned total = data_shards + parity_shards;
    const auto& cid = stripe.chunk_ids[0];
    const auto sc = space.open_chunk(cid);
    const auto& pg = sc.route().pg();
    if (static_cast<unsigned>(pg.replicas_size()) < total) {
        throw std::runtime_error("FMaster PG has fewer replicas than EC k+m");
    }

    std::vector<async::Task<FullShardResult>> tasks;
    tasks.reserve(total);
    for (unsigned i = 0; i < total; ++i) {
        const auto& ep = pg.replicas(static_cast<int>(i)).endpoint();
        tasks.push_back(read_full_verified_async(
            client_for(ep, pg.epoch()), cid, stripe.shard_bytes, stripe.crc32c[i]));
    }

    std::vector<std::vector<std::uint8_t>> shards(total);
    std::vector<std::uint8_t> present(total, 0);
    unsigned have = 0;
    for (unsigned i = 0; i < total; ++i) {
        auto res = tasks[i].get();
        if (res.ok) {
            shards[i] = std::move(res.bytes);
            present[i] = 1;
            ++have;
        }
    }
    if (have == total) return 0;
    if (have < data_shards) {
        throw std::runtime_error("EC stripe repair impossible: fewer than k surviving shards");
    }

    ec::ReedSolomon rs(data_shards, parity_shards);
    rs.reconstruct(shards, present);

    unsigned repaired = 0;
    for (unsigned i = 0; i < total; ++i) {
        if (present[i]) continue;
        const auto& ep = pg.replicas(static_cast<int>(i)).endpoint();
        auto cli = client_for(ep, pg.epoch());
        try {
            cli->delete_chunk(cid, false);
        } catch (...) {}
        std::string shard_str(reinterpret_cast<const char*>(shards[i].data()), stripe.shard_bytes);
        write_one_shard_async(cli, cid, std::move(shard_str)).get();
        ++repaired;
    }
    return repaired;
}

EcBlobManifest EcBlobTier::write_ec_blob_stream(std::uint64_t seq_id,
                                                std::uint32_t space_id,
                                                const EcStreamReader& reader,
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
    if (!reader) {
        throw std::invalid_argument("EC stream reader must not be null");
    }

    ec::ReedSolomon rs(k, m);
    EcBlobManifest manifest;
    manifest.seq_id = seq_id;
    manifest.data_shards = k;
    manifest.parity_shards = m;
    manifest.logical_length = 0;
    manifest.managed = false;

    std::string stripe_buf(policy.stripe_bytes, '\0');
    std::uint64_t logical_pos = 0;
    std::uint64_t chunk_index = 1;

    try {
        for (;;) {
            std::size_t filled = 0;
            while (filled < policy.stripe_bytes) {
                const std::size_t n = reader(stripe_buf.data() + filled, policy.stripe_bytes - filled);
                if (n == 0) break;
                filled += n;
            }
            if (filled == 0 && !manifest.stripes.empty()) break;

            const std::uint64_t stripe_len = filled;
            const std::uint64_t shard_len = std::max<std::uint64_t>(1, (stripe_len + k - 1) / k);

            std::vector<std::vector<std::uint8_t>> shard_bufs(total, std::vector<std::uint8_t>(shard_len, 0));
            for (unsigned i = 0; i < k; ++i) {
                const auto start = i * shard_len;
                if (start < stripe_len) {
                    const auto copy_len = std::min<std::uint64_t>(shard_len, stripe_len - start);
                    std::memcpy(shard_bufs[i].data(), stripe_buf.data() + start, copy_len);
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

            std::vector<async::Task<void>> tasks;
            tasks.reserve(total);
            for (unsigned i = 0; i < total; ++i) {
                const auto& ep = target_endpoints[(manifest.stripes.size() + i) % target_endpoints.size()];
                const auto cid = ChunkId{seq_id, static_cast<std::uint8_t>(space_id), chunk_index++}.str();
                const auto crc = ec::ReedSolomon::crc32c(shard_bufs[i]);
                stripe.chunk_ids.push_back(cid);
                stripe.endpoints.push_back(ep);
                stripe.crc32c.push_back(crc);

                std::string shard_str(reinterpret_cast<const char*>(shard_bufs[i].data()), shard_len);
                tasks.push_back(write_one_shard_async(client_for(ep), cid, std::move(shard_str)));
            }

            std::exception_ptr first_err;
            for (auto& t : tasks) {
                try {
                    t.get();
                } catch (...) {
                    if (!first_err) first_err = std::current_exception();
                }
            }
            if (first_err) {
                for (unsigned i = 0; i < total; ++i) {
                    try {
                        client_for(stripe.endpoints[i])->delete_chunk(stripe.chunk_ids[i], false);
                    } catch (...) {}
                }
                std::rethrow_exception(first_err);
            }

            manifest.stripes.push_back(std::move(stripe));
            logical_pos += stripe_len;
            manifest.logical_length = logical_pos;
            if (filled < policy.stripe_bytes) break;
        }
    } catch (...) {
        delete_ec_blob(manifest, false);
        throw;
    }
    return manifest;
}

EcBlobManifest EcBlobTier::write_ec_blob(std::uint64_t seq_id,
                                         std::uint32_t space_id,
                                         std::string_view payload,
                                         const std::vector<std::string>& target_endpoints,
                                         const EcPolicy& policy) const {
    std::size_t pos = 0;
    return write_ec_blob_stream(
        seq_id, space_id,
        [&](char* dst, std::size_t max_bytes) -> std::size_t {
            if (pos >= payload.size()) return 0;
            const std::size_t n = std::min(max_bytes, payload.size() - pos);
            std::memcpy(dst, payload.data() + pos, n);
            pos += n;
            return n;
        },
        target_endpoints, policy);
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

        const std::uint64_t clip_start = std::max(offset, s_start) - s_start;
        const std::uint64_t clip_end = std::min(req_end, s_end) - s_start;

        std::vector<async::Task<ShardSliceResult>> fast_tasks;
        for (std::uint64_t p = clip_start; p < clip_end;) {
            const auto shard_idx = static_cast<unsigned>(p / stripe.shard_bytes);
            const auto in_shard = p % stripe.shard_bytes;
            const auto take = static_cast<std::size_t>(
                std::min<std::uint64_t>(stripe.shard_bytes - in_shard, clip_end - p));
            fast_tasks.push_back(read_slice_async(
                client_for(stripe.endpoints[shard_idx]), stripe.chunk_ids[shard_idx], in_shard, take));
            p += take;
        }

        bool fast_ok = true;
        std::vector<ShardSliceResult> fast_results;
        fast_results.reserve(fast_tasks.size());
        for (auto& t : fast_tasks) {
            auto res = t.get();
            if (!res.ok) fast_ok = false;
            fast_results.push_back(std::move(res));
        }
        if (fast_ok) {
            for (const auto& r : fast_results) out.append(r.data);
            continue;
        }

        std::vector<async::Task<FullShardResult>> full_tasks;
        full_tasks.reserve(total);
        for (unsigned i = 0; i < total; ++i) {
            full_tasks.push_back(read_full_verified_async(
                client_for(stripe.endpoints[i]),
                stripe.chunk_ids[i], stripe.shard_bytes, stripe.crc32c[i]));
        }

        std::vector<std::vector<std::uint8_t>> shards(total);
        std::vector<std::uint8_t> present(total, 0);
        unsigned have = 0;
        for (unsigned i = 0; i < total; ++i) {
            auto res = full_tasks[i].get();
            if (res.ok) {
                shards[i] = std::move(res.bytes);
                present[i] = 1;
                ++have;
            }
        }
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
        if (need_reconstruct) rs.reconstruct(shards, present);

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

void EcBlobTier::delete_ec_blob(const EcBlobManifest& manifest, bool permanent) const {
    if (manifest.managed) return;
    for (const auto& stripe : manifest.stripes) {
        for (std::size_t i = 0; i < stripe.chunk_ids.size(); ++i) {
            try {
                client_for(stripe.endpoints[i])->delete_chunk(stripe.chunk_ids[i], permanent);
            } catch (...) {}
        }
    }
}

std::string EcBlobTier::serialize_manifest(const EcBlobManifest& m) {
    std::ostringstream os;
    if (m.managed) {
        os << "FEC2 " << m.seq_id << ' ' << m.data_shards << ' ' << m.parity_shards << ' '
           << m.logical_length << ' ' << m.stripes.size() << '\n';
        for (const auto& s : m.stripes) {
            os << s.logical_offset << ' ' << s.logical_length << ' ' << s.shard_bytes << ' '
               << s.chunk_ids.at(0) << ' ' << s.crc32c.size();
            for (const auto crc : s.crc32c) os << ' ' << crc;
            os << '\n';
        }
        return os.str();
    }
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
        (magic != "FEC1" && magic != "FEC2")) {
        throw std::invalid_argument("invalid EC manifest header");
    }
    m.managed = (magic == "FEC2");
    m.stripes.resize(stripe_count);
    for (auto& s : m.stripes) {
        if (m.managed) {
            std::string cid;
            std::size_t n = 0;
            if (!(is >> s.logical_offset >> s.logical_length >> s.shard_bytes >> cid >> n) ||
                n != m.data_shards + m.parity_shards) {
                throw std::invalid_argument("invalid managed EC stripe header");
            }
            s.chunk_ids.push_back(std::move(cid));
            s.crc32c.resize(n);
            for (std::size_t i = 0; i < n; ++i) {
                if (!(is >> s.crc32c[i])) throw std::invalid_argument("invalid managed EC stripe crc");
            }
        } else {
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
    }
    return m;
}

} // namespace chunkstore::tier
