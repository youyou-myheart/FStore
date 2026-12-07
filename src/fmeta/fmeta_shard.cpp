#include "fmeta/fmeta_shard.hpp"
#include "kv/replicated_kv.hpp"
#include "common/topology/fmaster_store.hpp"
#include "common/chunk_id.hpp"
#include "common/routing/space_shard.hpp"

#include <algorithm>
#include <charconv>
#include <chrono>
#include <limits>

namespace chunkstore::meta {
using master::Error;
namespace {
constexpr std::string_view layout_key = "fmaster/layout";
constexpr std::string_view sequence_key = "fmaster/sequence";
std::string hex(std::uint64_t value) {
    constexpr char digits[] = "0123456789abcdef";
    std::string result(16, '0');
    for (unsigned i = 0; i < 16; ++i) { result[15 - i] = digits[value & 15]; value >>= 4; }
    return result;
}
std::uint64_t number(std::string_view value) {
    std::uint64_t result = 0;
    const auto [end, error] = std::from_chars(value.data(), value.data() + value.size(), result, 16);
    if (value.size() != 16 || error != std::errc{} || end != value.data() + value.size()) {
        throw kv::Corrupt("invalid Blob catalog integer");
    }
    return result;
}
std::string blob_key(std::uint64_t seq) { return "fmaster/blob/" + hex(seq); }
std::string chunk_prefix(std::uint64_t seq) { return "fmaster/chunk/" + hex(seq) + "/"; }
std::string extent_key(std::string_view id) { return "fmaster/extent/" + std::string(id); }
std::string batch_key(std::uint64_t seq, std::uint64_t cursor) { return "fmaster/batch/" + hex(seq) + "/" + hex(cursor); }
std::uint64_t cursor_of(std::string_view id) { return hash_chunk_index(ChunkId::parse(id).index); }
void token_valid(std::string_view token) {
    if (token.size() > 128 || token.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_.:-") != token.npos) {
        throw Error(data::INVALID_ARGUMENT, "request_id must contain at most 128 safe ASCII characters");
    }
}
template<class Proto> Proto decode(const std::string& bytes) {
    Proto result;
    if (!result.ParseFromString(bytes)) throw kv::Corrupt("invalid Blob catalog protobuf");
    return result;
}
template<class Response> void strip_routes(Response& response) {
    for (auto& chunk : *response.mutable_chunks()) { chunk.clear_space(); chunk.clear_pg(); }
}
std::uint64_t now_ms() {
    return static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count());
}
}

struct Shard::Impl {
    kv::DB& db;
    const master::Store& store;
    std::uint32_t id, buckets, routing_version;
    std::optional<std::uint32_t> space_id;
    std::optional<std::uint64_t> pool_id;
    std::vector<std::pair<std::uint32_t, std::uint32_t>> ranges;
    std::string layout;
    DedupOptions dedup;
    async::RowLocks rows;
    unsigned backfill_prefix = 0;
    std::string backfill_cursor;

    async::Task<async::RowLocks::Guard> lock_blob(std::uint64_t seq, const std::string& request) {
        token_valid(request);
        std::vector<std::string> keys{blob_key(seq)};
        if (!request.empty()) keys.push_back("fmaster/request/" + request);
        return rows.lock(std::move(keys));
    }
    async::Task<async::RowLocks::Guard> lock_create(const std::string& request, const std::string& name = {}) {
        token_valid(request);
        std::vector<std::string> keys{std::string(sequence_key)};
        if (!request.empty()) keys.push_back("fmaster/request/" + request);
        if (routing_version == 2) keys.push_back(name_key(name));
        return rows.lock(std::move(keys));
    }

    Impl(kv::DB& database, const master::Store& t, std::uint32_t shard_id, std::uint32_t count,
         std::vector<std::pair<std::uint32_t, std::uint32_t>> owned, std::string identity,
         std::uint32_t version, std::optional<std::uint32_t> space, std::optional<std::uint64_t> pool, DedupOptions options)
        : db(database), store(t), id(shard_id), buckets(count), routing_version(version), space_id(space), pool_id(pool), ranges(std::move(owned)),
          layout(pool ? "FMP1:" + identity + "|pool=" + hex(*pool) : (version == 2 ? "FMB2:" : "FMB1:") + identity), dedup(std::move(options)) {
        if (version == 2) {
            if (id < 1 || id > 256 || !space || *space > 255 || !ranges.empty() || identity.empty()) throw std::invalid_argument("invalid named shard identity");
            return;
        }
        if (version != 0 || space || pool) throw std::invalid_argument("unknown catalog routing version");
        if (!buckets || ranges.empty() || identity.empty()) throw std::invalid_argument("invalid Blob catalog shard layout");
        std::sort(ranges.begin(), ranges.end());
        std::uint32_t end = 0;
        for (const auto& range : ranges) {
            if (range.first < end || range.first >= range.second || range.second > buckets) {
                throw std::invalid_argument("invalid Blob catalog bucket ranges");
            }
            end = range.second;
        }
    }
    data::Pool scope(const std::string& space, const std::string& pool) const {
        if (routing_version != 2) throw Error(data::INVALID_ARGUMENT, "Pool routing requires a named Shard");
        data::Pool result;
        if (pool_id) {
            if (pool.empty()) throw Error(data::INVALID_ARGUMENT, "pool is required; Space alone does not identify a metadata namespace");
            result = store.pool_metadata(pool);
            if (result.id() != *pool_id || !space_id || result.space_id() != *space_id ||
                (!space.empty() && space != result.space())) throw Error(data::WRONG_SHARD, "Pool/Space does not match this Shard");
        } else {
            if (!pool.empty()) throw Error(data::WRONG_SHARD, "Pool is not assigned to this legacy Shard");
            const auto value = store.space_metadata(space);
            if (value.routing_version() != 2 || !space_id || value.id() != *space_id) throw Error(data::WRONG_SHARD, "Space is not assigned to this legacy Shard");
            result.set_space(value.name()); result.set_space_id(value.id()); result.set_routing_version(value.routing_version());
            *result.mutable_shard_ids() = value.shard_ids();
        }
        if (std::find(result.shard_ids().begin(), result.shard_ids().end(), id) == result.shard_ids().end()) throw Error(data::WRONG_SHARD, "Shard not owned by namespace");
        return result;
    }
    void check_pool(const std::string& space, const std::string& pool) const {
        if (pool_id || !pool.empty()) (void)scope(space, pool);
    }
    void owns_key(const data::Pool& scope, std::string_view key) const {
        if (name_shard(scope, key) != id) throw Error(data::WRONG_SHARD, "key/name belongs to another shard");
    }
    std::string name_key(std::string_view name) const {
        return (pool_id ? "fmaster/pool-name/" + hex(*pool_id) : "fmaster/name/" + hex(*space_id)) + "/" + std::string(name);
    }
    std::string user_prefix() const { return pool_id ? "fuser/pool/" + hex(*pool_id) + "/data/" : "fuser/data/" + hex(*space_id) + "/"; }
    std::string request_prefix() const { return pool_id ? "fuser/pool/" + hex(*pool_id) + "/request/" : "fuser/request/" + hex(*space_id) + "/"; }
    bool owns(std::uint64_t seq) const {
        if (routing_version == 2) return seq >= 256 && (seq & 255) + 1 == id;
        const auto bucket = hash_chunk_index(seq) % buckets;
        return std::any_of(ranges.begin(), ranges.end(), [&](const auto& range) {
            return bucket >= range.first && bucket < range.second;
        });
    }
    std::optional<std::string> read(std::string_view key) const {
        return db.Get(key, {kv::ReadConsistency::Local});
    }
    void layout_valid() const {
        const auto saved = read(layout_key);
        if (saved && *saved != layout) throw Error(data::CONFLICT, "FHA Blob bucket layout changed; migrate metadata before remapping");
    }
    void primary() const {
        if (!db.GetState().leader) throw Error(routing_version == 2 ? data::NOT_LEADER : data::CONFLICT, "Blob operation requires this shard's leader");
        layout_valid();
    }
    std::optional<fha::ReadTerm> read_lease(bool stale = false) {
        std::optional<fha::ReadTerm> term;
        if (!stale) {
            if (!db.GetState().leader) throw Error(routing_version == 2 ? data::NOT_LEADER : data::CONFLICT, "read requires this shard's leader");
            term = db.CheckReadLease();
        }
        // Even the layout key is an FSM read, so check authorization first.
        layout_valid();
        return term;
    }
    void seq_valid(std::uint64_t seq) const {
        if (!seq || seq > ChunkId::max_sequence) throw Error(data::INVALID_ARGUMENT, "invalid 48-bit Blob sequence");
        if (!owns(seq)) throw Error(data::CONFLICT, "Blob sequence belongs to another metadata shard");
    }
    data::Blob blob(std::uint64_t seq, std::string_view space, const std::string& pool = {}) const {
        check_pool(std::string(space), pool);
        seq_valid(seq);
        const auto bytes = read(blob_key(seq));
        if (!bytes) throw Error(data::NOT_FOUND, "Blob has not been allocated");
        auto result = decode<data::Blob>(*bytes);
        if (result.seq_id() != seq || result.space_id() > 255 || result.space_name().empty() ||
            result.shard_id() != id || !result.revision() || !result.has_spec()) throw kv::Corrupt("invalid persisted Blob identity");
        if (!space.empty() && result.space_name() != space) throw Error(data::NOT_FOUND, "Blob does not belong to this Space");
        if (pool_id.has_value() != result.has_pool_id() || (pool_id && (*pool_id != result.pool_id() || pool != result.pool_name()))) throw Error(data::NOT_FOUND, "Blob does not belong to this Pool");
        return result;
    }
    void same_space(const data::Blob& saved, const data::Space& current) const {
        if (saved.space_id() != current.id() || saved.space_name() != current.name() ||
            saved.spec().SerializeAsString() != current.spec().SerializeAsString()) {
            throw Error(data::CONFLICT, "local Space identity/spec differs from the replicated Blob catalog");
        }
    }
    void pin_space(const data::Blob& info, kv::WriteBatch& entries) const {
        data::Space identity;
        identity.set_id(info.space_id()); identity.set_name(info.space_name());
        *identity.mutable_spec() = info.spec();
        const auto bytes = identity.SerializeAsString();
        for (const auto& key : {"fmaster/space/" + info.space_name(), "fmaster/space-id/" + hex(info.space_id())}) {
            const auto saved = read(key);
            if (saved && *saved != bytes) throw Error(data::CONFLICT, "local Space identity/spec differs from the replicated catalog");
            if (!saved && !entries.Contains(key)) {
                entries.Put(key, bytes);
            }
        }
    }
    template<class Response> void refresh_routes(Response& response, const data::Blob& saved) {
        for (auto& chunk : *response.mutable_chunks()) {
            data::LocateChunkRequest request; request.set_name(saved.space_name()); request.set_chunk_id(chunk.chunk_id());
            data::LocateChunkResponse current;
            store.locate_allocated_chunk(request, saved.space_id(), current);
            same_space(saved, current.chunk().space());
            chunk.CopyFrom(current.chunk()); response.set_revision(current.revision());
            if (const auto extent = read(extent_key(chunk.chunk_id())))
                *chunk.mutable_closed() = decode<data::ChunkExtent>(*extent);
        }
    }
    async::Task<void> commit_async(kv::WriteBatch& entries) {
        if (!read(layout_key)) entries.Put(layout_key, layout);
        co_await db.WriteAsync(entries);
    }
    std::vector<std::uint64_t> sequences(std::uint32_t count) const {
        const auto saved = read(sequence_key);
        auto next = saved ? number(*saved) : 0;
        if (next > ChunkId::max_sequence) throw kv::Corrupt("Blob sequence allocator exceeds 48 bits");
        std::vector<std::uint64_t> result;
        result.reserve(count);
        if (routing_version == 2) {
            if (saved && !owns(next)) throw kv::Corrupt("named Blob allocator belongs to another shard");
            for (unsigned i = 0; i < count; ++i) {
                const auto counter = (next >> 8) + 1;
                if (counter >= (1ULL << 40)) throw Error(data::CONFLICT, "40-bit shard Blob sequence exhausted");
                next = (counter << 8) | (id - 1);
                if (read(blob_key(next))) throw kv::Corrupt("named Blob sequence would be reused");
                result.push_back(next);
            }
            return result;
        }
        // A pathological one-bucket shard must not occupy its worker forever.
        // No state is consumed on rejection; smaller batches can be requested.
        constexpr std::uint64_t search_budget = 64ULL * 1024 * 1024;
        for (std::uint64_t attempts = 0; result.size() < count; ++attempts) {
            if (next == ChunkId::max_sequence) throw Error(data::CONFLICT, "48-bit Blob sequences exhausted");
            if (attempts == search_budget) throw Error(data::CONFLICT, "Blob sequence search budget exceeded; reduce batch size or rebalance buckets");
            ++next;
            if (owns(next)) {
                if (read(blob_key(next))) throw kv::Corrupt("Blob sequence allocator would reuse an existing Blob");
                result.push_back(next);
            }
        }
        return result;
    }
    void initialize(data::Blob& info) const {
        info.set_shard_id(id); info.set_revision(1); info.set_created_unix_ms(now_ms());
    }
    std::uint64_t dedup_now() const { return dedup.now_ms ? dedup.now_ms() : now_ms(); }
    static std::string expiry_key(std::string_view key) { return "fmaster/dedup-expiry/" + std::string(key); }
    static std::string gc_key(std::string_view key, std::uint64_t expires) { return "fmaster/dedup-gc/" + hex(expires) + "/" + std::string(key); }
    bool expired(std::string_view key) const {
        const auto value = read(expiry_key(key));
        return value && number(*value) <= dedup_now();
    }
    void expire_at(std::string_view key, kv::WriteBatch& batch) const {
        const auto expiry = expiry_key(key);
        if (const auto previous = read(expiry)) batch.Delete(gc_key(key, number(*previous)));
        if (!dedup.retention_ms) { batch.Delete(expiry); return; }
        const auto now = dedup_now();
        if (dedup.retention_ms > UINT64_MAX - now) throw Error(data::INVALID_ARGUMENT, "dedup expiry overflow");
        const auto deadline = now + dedup.retention_ms;
        batch.Put(expiry, hex(deadline)); batch.Put(gc_key(key, deadline), "");
    }
    void backfill_expiration(unsigned limit, kv::WriteBatch& batch) {
        if (!dedup.retention_ms || backfill_prefix >= (space_id ? 2u : 1u)) return;
        const auto prefix = backfill_prefix == 0 ? std::string("fmaster/request/") : request_prefix();
        bool more = false;
        const auto entries = db.Scan(prefix, backfill_cursor.empty() ? std::nullopt : std::optional<std::string_view>(backfill_cursor),
                                     limit, {kv::ReadConsistency::Local, 64 * 1024}, &more);
        for (const auto& entry : entries) if (!read(expiry_key(entry.key))) expire_at(entry.key, batch);
        // Cursor publication is deferred until the batch commits by the caller.
        if (more && !entries.empty()) backfill_cursor = entries.back().key;
        else { ++backfill_prefix; backfill_cursor.clear(); }
    }
    template<class Request, class Response>
    bool replay(const Request& request, std::string_view operation, Response& response) {
        token_valid(request.request_id());
        if (request.request_id().empty()) return false;
        const auto bytes = read("fmaster/request/" + request.request_id());
        if (!bytes || expired("fmaster/request/" + request.request_id())) return false;
        const auto signature = std::string(operation) + ':' + request.SerializeAsString();
        const auto header = hex(signature.size()) + signature;
        if (!bytes->starts_with(header)) throw Error(data::CONFLICT, "request_id was already used with different parameters");
        read_lease();
        response = decode<Response>(bytes->substr(header.size()));
        return true;
    }
    template<class Request, class Response>
    void remember(const Request& request, std::string_view operation, const Response& response,
                  kv::WriteBatch& entries) const {
        if (request.request_id().empty()) return;
        const auto signature = std::string(operation) + ':' + request.SerializeAsString();
        const auto key = "fmaster/request/" + request.request_id();
        entries.Put(key, hex(signature.size()) + signature + response.SerializeAsString());
        expire_at(key, entries);
    }
    template<class Response> void record_chunks(const data::Blob& info, const Response& response,
                                               std::uint64_t start, kv::WriteBatch& entries) {
        data::AllocateChunksResponse batch;
        batch.set_revision(response.revision()); batch.mutable_status();
        if (response.has_next_cursor()) batch.set_next_cursor(response.next_cursor());
        for (const auto& chunk : response.chunks()) {
            const auto key = chunk_prefix(info.seq_id()) + hex(cursor_of(chunk.chunk_id()));
            if (read(key)) throw kv::Corrupt("allocation would duplicate a recorded Chunk ID");
            entries.Put(key, chunk.chunk_id());
            batch.add_chunks()->set_chunk_id(chunk.chunk_id());
        }
        entries.Put(batch_key(info.seq_id(), start), batch.SerializeAsString());
    }
};

Shard::Shard(kv::DB& db, const master::Store& store, std::uint32_t shard_id, std::uint32_t bucket_count,
    std::vector<std::pair<std::uint32_t, std::uint32_t>> owned_ranges, std::string layout_identity,
    std::uint32_t routing_version, std::optional<std::uint32_t> space_id, std::optional<std::uint64_t> pool_id, DedupOptions dedup)
    : impl_(std::make_unique<Impl>(db, store, shard_id, bucket_count, std::move(owned_ranges), std::move(layout_identity), routing_version, space_id, pool_id, std::move(dedup))) {}
Shard::~Shard() = default;
unsigned Shard::collect_expired_requests(unsigned limit) {
    if (!limit || limit > 512) throw std::invalid_argument("invalid dedup collection batch");
    auto& s = *impl_; s.primary();
    if (s.rows.active_keys()) throw kv::Conflict("dedup collection requires drained business writes");
    constexpr std::string_view prefix = "fmaster/dedup-gc/";
    const auto records = s.db.Scan(prefix, std::nullopt, limit, {kv::ReadConsistency::Local, 64 * 1024});
    kv::WriteBatch batch; unsigned count = 0; const auto now = s.dedup_now();
    for (const auto& entry : records) {
        const auto suffix = std::string_view(entry.key).substr(prefix.size());
        if (suffix.size() <= 17 || suffix[16] != '/') throw kv::Corrupt("invalid dedup expiration index");
        const auto expires = number(suffix.substr(0, 16));
        if (expires > now) break;
        const auto key = suffix.substr(17); const auto expiry = s.expiry_key(key);
        if (!key.starts_with("fmaster/request/") && !key.starts_with("fuser/")) throw kv::Corrupt("invalid dedup target");
        const auto current = s.read(expiry);
        if (current && number(*current) == expires) { batch.Delete(key); batch.Delete(expiry); }
        batch.Delete(entry.key); ++count;
    }
    const auto previous_prefix = s.backfill_prefix; const auto previous_cursor = s.backfill_cursor;
    try {
        s.backfill_expiration(limit, batch);
        if (!batch.Empty()) s.db.Write(batch);
    } catch (...) { s.backfill_prefix = previous_prefix; s.backfill_cursor = previous_cursor; throw; }
    return count;
}

void Shard::create_blob(const data::CreateBlobRequest& request, data::CreateBlobResponse& response) {
    auto result = create_blob_async(request).get(); response.Swap(&result);
}
async::Task<data::CreateBlobResponse> Shard::create_blob_async(data::CreateBlobRequest request) {
    data::CreateBlobResponse response;
    auto& s = *impl_; s.primary();
    if (request.has_shard_id() && request.shard_id() != s.id) throw Error(data::CONFLICT, "incorrect target Blob shard");
    if (s.routing_version == 2) { validate_blob_name(request.blob_name()); s.owns_key(s.scope(request.space(), request.pool()), request.blob_name()); }
    else if (!request.blob_name().empty() || !request.pool().empty()) throw Error(data::INVALID_ARGUMENT, "named Blob requires a named Space");
    const auto count = request.has_preallocate_chunks() ? request.preallocate_chunks() : 1;
    if (!count || count > 1024) throw Error(data::INVALID_ARGUMENT, "preallocate_chunks must be in 1..1024");
    auto rows = co_await s.lock_create(request.request_id(), request.blob_name());
    s.primary(); // Revalidate after waiting, before reading mutable FSM rows.
    data::CreateBlobResponse result;
    if (s.replay(request, "create", result)) {
        s.refresh_routes(result, result.blob()); response.Swap(&result); co_return response;
    }
    if (s.routing_version == 2 && s.read(s.name_key(request.blob_name()))) throw Error(data::CONFLICT, "blob_name already exists in this Space");
    const auto seq = s.sequences(1).front();
    const auto data_space = s.routing_version == 2 ? s.scope(request.space(), request.pool()).space() : request.space();
    s.store.plan_blob(data_space, seq, count, result, s.pool_id ? master::PGSelection::Balanced : master::PGSelection::Cursor);
    s.initialize(*result.mutable_blob());
    auto* info = result.mutable_blob();
    info->set_chunk_count(count); info->set_blob_name(request.blob_name());
    if (s.pool_id) { info->set_pool_id(*s.pool_id); info->set_pool_name(request.pool()); }
    if (result.has_next_cursor()) info->set_next_cursor(result.next_cursor()); else info->clear_next_cursor();
    kv::WriteBatch entries;
    entries.Put(sequence_key, hex(seq)); entries.Put(blob_key(seq), info->SerializeAsString());
    if (s.routing_version == 2) entries.Put(s.name_key(info->blob_name()), hex(seq));
    s.pin_space(*info, entries);
    s.record_chunks(*info, result, info->start_cursor(), entries);
    auto stored = result; strip_routes(stored);
    s.remember(request, "create", stored, entries);
    co_await s.commit_async(entries);
    response.Swap(&result);
    co_return response;
}

void Shard::allocate_blobs(const data::AllocateBlobsRequest& request, data::AllocateBlobsResponse& response) {
    auto result = allocate_blobs_async(request).get(); response.Swap(&result);
}
async::Task<data::AllocateBlobsResponse> Shard::allocate_blobs_async(data::AllocateBlobsRequest request) {
    data::AllocateBlobsResponse response;
    auto& s = *impl_; s.primary();
    if (s.routing_version == 2) throw Error(data::INVALID_ARGUMENT, "named Spaces require CreateBlob with blob_name");
    if (request.has_shard_id() && request.shard_id() != s.id) throw Error(data::CONFLICT, "incorrect target Blob shard");
    const auto count = request.count() ? request.count() : 1;
    if (count > 1024) throw Error(data::INVALID_ARGUMENT, "Blob count must be in 1..1024");
    auto rows = co_await s.lock_create(request.request_id());
    s.primary();
    data::AllocateBlobsResponse result;
    if (s.replay(request, "blobs", result)) { response.Swap(&result); co_return response; }
    const auto ids = s.sequences(count);
    kv::WriteBatch entries; entries.Put(sequence_key, hex(ids.back()));
    result.mutable_status();
    for (const auto seq : ids) {
        data::CreateBlobResponse planned; s.store.plan_blob(request.name(), seq, 0, planned);
        s.initialize(*planned.mutable_blob());
        *result.add_blobs() = planned.blob(); result.set_revision(planned.revision());
        s.pin_space(planned.blob(), entries);
        entries.Put(blob_key(seq), planned.blob().SerializeAsString());
    }
    s.remember(request, "blobs", result, entries); co_await s.commit_async(entries); response.Swap(&result);
    co_return response;
}

void Shard::allocate_chunks(const data::AllocateChunksRequest& request, data::AllocateChunksResponse& response) {
    auto result = allocate_chunks_async(request).get(); response.Swap(&result);
}
async::Task<data::AllocateChunksResponse> Shard::allocate_chunks_async(data::AllocateChunksRequest request) {
    data::AllocateChunksResponse response;
    auto& s = *impl_; s.primary();
    auto rows = co_await s.lock_blob(request.seq_id(), request.request_id());
    s.primary();
    auto info = s.blob(request.seq_id(), request.name(), request.pool());
    const auto count = request.count() ? request.count() : 1;
    if (count > 1024) throw Error(data::INVALID_ARGUMENT, "chunk count must be in 1..1024");
    data::AllocateChunksResponse result;
    if (s.replay(request, "chunks", result)) {
        s.refresh_routes(result, info); response.Swap(&result); co_return response;
    }
    if (request.has_start_cursor()) {
        if (const auto prior = s.read(batch_key(info.seq_id(), request.start_cursor()))) {
            result = decode<data::AllocateChunksResponse>(*prior);
            if (result.chunks_size() != static_cast<int>(count)) throw Error(data::CONFLICT, "cursor already allocated with another batch size");
            s.read_lease();
            kv::WriteBatch entries;
            s.remember(request, "chunks", result, entries);
            s.refresh_routes(result, info);
            if (!entries.Empty()) co_await s.commit_async(entries);
            response.Swap(&result); co_return response;
        }
    }
    if (!info.has_next_cursor()) throw Error(data::CONFLICT, "Blob Chunk index space exhausted");
    const auto start = request.has_start_cursor() ? request.start_cursor() : info.next_cursor();
    if (start != info.next_cursor()) throw Error(data::CONFLICT, "allocation cursor must match the Blob's persisted next_cursor");
    auto planned = request; planned.set_start_cursor(start); planned.set_name(info.space_name());
    s.store.plan_blob_chunks(planned, info.space_id(), result, s.pool_id ? master::PGSelection::Balanced : master::PGSelection::Cursor);
    if (result.chunks_size() != static_cast<int>(count)) throw kv::Corrupt("incomplete planned Chunk batch");
    s.same_space(info, result.chunks(0).space());
    if (info.chunk_count() > UINT64_MAX - count || info.revision() == UINT64_MAX) throw Error(data::CONFLICT, "Blob metadata counters exhausted");
    info.set_chunk_count(info.chunk_count() + count); info.set_revision(info.revision() + 1);
    if (result.has_next_cursor()) info.set_next_cursor(result.next_cursor()); else info.clear_next_cursor();
    kv::WriteBatch entries; entries.Put(blob_key(info.seq_id()), info.SerializeAsString());
    s.record_chunks(info, result, start, entries);
    auto stored = result; strip_routes(stored);
    s.remember(request, "chunks", stored, entries); co_await s.commit_async(entries); response.Swap(&result);
    co_return response;
}

void Shard::get_blob(const data::GetBlobRequest& request, data::GetBlobResponse& response) {
    auto result = get_blob_async(request).get(); response.Swap(&result);
}
async::Task<data::GetBlobResponse> Shard::get_blob_async(data::GetBlobRequest request) {
    data::GetBlobResponse response;
    auto& s = *impl_; s.read_lease(request.allow_stale());
    data::GetBlobResponse result; result.mutable_status();
    auto sequence = request.seq_id();
    if (!request.blob_name().empty()) {
        validate_blob_name(request.blob_name()); s.owns_key(s.scope(request.space(), request.pool()), request.blob_name());
        auto found = s.read(s.name_key(request.blob_name()));
        if (!found) throw Error(data::NOT_FOUND, "Blob name not found");
        const auto saved = number(*found);
        if (sequence && sequence != saved) throw Error(data::CONFLICT, "Blob name and sequence differ");
        sequence = saved;
    }
    *result.mutable_blob() = s.blob(sequence, request.space(), request.pool());
    const auto status = s.db.GetState(); result.set_applied_lsn(status.last_applied); result.set_leader(status.leader);
    response.Swap(&result);
    co_return response;
}

void Shard::list_blob_chunks(const data::ListBlobChunksRequest& request, data::ListBlobChunksResponse& response) {
    auto result = list_blob_chunks_async(request).get(); response.Swap(&result);
}
async::Task<data::ListBlobChunksResponse> Shard::list_blob_chunks_async(data::ListBlobChunksRequest request) {
    data::ListBlobChunksResponse response;
    auto& s = *impl_;
    const auto limit = request.limit() ? request.limit() : 100;
    if (limit > 1024) throw Error(data::INVALID_ARGUMENT, "Chunk page limit must be at most 1024");
    s.read_lease(request.allow_stale());
    data::ListBlobChunksResponse result; result.mutable_status();
    *result.mutable_blob() = s.blob(request.seq_id(), request.space(), request.pool());
    const auto prefix = chunk_prefix(request.seq_id());
    std::optional<std::string> after;
    if (request.has_after_cursor()) after = prefix + hex(request.after_cursor());
    const auto entries = s.db.Scan(prefix, after ? std::optional<std::string_view>(*after) : std::nullopt, limit + 1,
                                   {kv::ReadConsistency::Local});
    const auto count = std::min<std::size_t>(limit, entries.size());
    for (std::size_t i = 0; i < count; ++i) {
        const auto chunk = ChunkId::parse(entries[i].value);
        if (chunk.seq_id != request.seq_id() || chunk.space_id != result.blob().space_id() ||
            entries[i].key != prefix + hex(hash_chunk_index(chunk.index))) throw kv::Corrupt("invalid persisted Chunk index");
        result.add_chunk_ids(entries[i].value);
        if (const auto extent = s.read(extent_key(entries[i].value)))
            *result.add_closed_chunks() = decode<data::ChunkExtent>(*extent);
    }
    if (entries.size() > limit) result.set_next_after_cursor(cursor_of(entries[count - 1].value));
    const auto status = s.db.GetState(); result.set_applied_lsn(status.last_applied); result.set_leader(status.leader);
    response.Swap(&result);
    co_return response;
}

void Shard::locate_chunk(const data::LocateChunkRequest& request, data::LocateChunkResponse& response) {
    auto result = locate_chunk_async(request).get(); response.Swap(&result);
}
async::Task<data::LocateChunkResponse> Shard::locate_chunk_async(data::LocateChunkRequest request) {
    data::LocateChunkResponse response;
    auto& s = *impl_;
    const auto chunk = ChunkId::parse(request.chunk_id());
    s.read_lease();
    const auto info = s.blob(chunk.seq_id, request.name(), request.pool());
    const auto saved = s.read(chunk_prefix(chunk.seq_id) + hex(hash_chunk_index(chunk.index)));
    if (chunk.space_id != info.space_id() || !saved || *saved != request.chunk_id()) {
        throw Error(data::NOT_FOUND, "Chunk ID has not been allocated in this Blob");
    }
    data::LocateChunkResponse result;
    auto planned = request; planned.set_name(info.space_name());
    s.store.locate_allocated_chunk(planned, info.space_id(), result); s.same_space(info, result.chunk().space());
    if (const auto extent = s.read(extent_key(request.chunk_id())))
        *result.mutable_chunk()->mutable_closed() = decode<data::ChunkExtent>(*extent);
    response.Swap(&result);
    co_return response;
}

void Shard::finalize_chunk(const data::FinalizeChunkRequest& request, data::FinalizeChunkResponse& response) {
    auto result = finalize_chunk_async(request).get(); response.Swap(&result);
}
async::Task<data::FinalizeChunkResponse> Shard::finalize_chunk_async(data::FinalizeChunkRequest request) {
    data::FinalizeChunkResponse response;
    auto& s = *impl_; s.primary();
    const auto id = ChunkId::parse(request.chunk_id());
    auto rows = co_await s.lock_blob(id.seq_id, {});
    s.primary();
    auto info = s.blob(id.seq_id, request.space(), request.pool());
    const auto allocated = s.read(chunk_prefix(id.seq_id) + hex(hash_chunk_index(id.index)));
    if (id.space_id != info.space_id() || !allocated || *allocated != request.chunk_id())
        throw Error(data::NOT_FOUND, "Chunk ID has not been allocated in this Blob");
    if (request.length() > info.spec().chunk_size()) throw Error(data::INVALID_ARGUMENT, "logical length exceeds Chunk capacity");
    data::FinalizeChunkResponse result; result.mutable_status();
    auto* extent = result.mutable_closed();
    extent->set_chunk_id(request.chunk_id()); extent->set_length(request.length()); extent->set_freeze_pending(request.freeze_pending());
    const auto key = extent_key(request.chunk_id());
    if (const auto previous = s.read(key)) {
        const auto saved = decode<data::ChunkExtent>(*previous);
        if (saved.chunk_id() != request.chunk_id()) throw kv::Corrupt("invalid Chunk extent identity");
        if (saved.length() != request.length()) throw Error(data::CONFLICT, "finalized Chunk length cannot change");
        if (!saved.freeze_pending() || request.freeze_pending()) {
            s.read_lease(); *extent = saved; response.Swap(&result); co_return response;
        }
    }
    if (info.revision() == UINT64_MAX) throw Error(data::CONFLICT, "Blob metadata revision exhausted");
    info.set_revision(info.revision() + 1);
    kv::WriteBatch entries; entries.Put(key, extent->SerializeAsString()); entries.Put(blob_key(id.seq_id), info.SerializeAsString());
    co_await s.commit_async(entries); response.Swap(&result);
    co_return response;
}
void Shard::put_kv(const wire::KVPutRequest& request, wire::KVWriteResponse& response) {
    auto result = put_kv_async(request).get(); response.Swap(&result);
}
async::Task<wire::KVWriteResponse> Shard::put_kv_async(wire::KVPutRequest request) {
    wire::KVWriteResponse response;
    wire::KVWriteRequest write; write.set_space(request.space()); write.set_pool(request.pool()); write.set_request_id(request.request_id());
    auto* item = write.add_mutations(); item->set_key(request.key()); item->set_value(request.value());
    response = co_await write_kv_async(std::move(write));
    co_return response;
}
void Shard::delete_kv(const wire::KVDeleteRequest& request, wire::KVWriteResponse& response) {
    auto result = delete_kv_async(request).get(); response.Swap(&result);
}
async::Task<wire::KVWriteResponse> Shard::delete_kv_async(wire::KVDeleteRequest request) {
    wire::KVWriteResponse response;
    wire::KVWriteRequest write; write.set_space(request.space()); write.set_pool(request.pool()); write.set_request_id(request.request_id());
    auto* item = write.add_mutations(); item->set_operation(wire::KVMutation::DELETE); item->set_key(request.key());
    response = co_await write_kv_async(std::move(write));
    co_return response;
}
void Shard::write_kv(const wire::KVWriteRequest& request, wire::KVWriteResponse& response) {
    auto result = write_kv_async(request).get(); response.Swap(&result);
}
async::Task<wire::KVWriteResponse> Shard::write_kv_async(wire::KVWriteRequest request) {
    wire::KVWriteResponse response;
    auto& s = *impl_; s.primary();
    const auto space = s.scope(request.space(), request.pool());
    if (request.mutations_size() < 1 || request.mutations_size() > 4090 || request.ByteSizeLong() > fha::max_chunk_bytes - 4096)
        throw Error(data::INVALID_ARGUMENT, "KV batch exceeds mutation or encoded size limits");
    token_valid(request.request_id());
    for (const auto& item : request.mutations()) {
        if (!wire::KVMutation_Operation_IsValid(item.operation()) || (item.operation() == wire::KVMutation::DELETE && !item.value().empty()))
            throw Error(data::INVALID_ARGUMENT, "invalid KV mutation");
        s.owns_key(space, item.key());
    }
    const auto prefix = s.user_prefix();
    const auto dedup = s.request_prefix() + request.request_id();
    std::vector<std::string> keys; keys.reserve(request.mutations_size() + 1);
    for (const auto& item : request.mutations()) keys.push_back(prefix + item.key());
    if (!request.request_id().empty()) keys.push_back(dedup);
    auto rows = co_await s.rows.lock(std::move(keys));
    s.primary();
    const auto signature = request.request_id().empty() ? std::string{} : request.SerializeAsString();
    if (!request.request_id().empty()) if (const auto previous = s.read(dedup); previous && !s.expired(dedup)) {
        if (previous->size() < 16 || previous->substr(16) != signature) throw Error(data::CONFLICT, "KV request_id reused with different content");
        s.read_lease(); wire::KVWriteResponse result; result.mutable_status(); result.set_shard_id(s.id); result.set_lsn(number(previous->substr(0, 16)));
        response.Swap(&result); co_return response;
    }
    kv::WriteBatch batch;
    for (const auto& item : request.mutations()) {
        const auto key = prefix + item.key();
        if (item.operation() == wire::KVMutation::DELETE) batch.Delete(key); else batch.Put(key, item.value());
    }
    if (!s.read(layout_key)) batch.Put(layout_key, s.layout);
    std::uint64_t lsn;
    if (!request.request_id().empty()) {
        batch.Put(dedup, ""); s.expire_at(dedup, batch);
        lsn = co_await s.db.WriteStampedAsync(batch, dedup, [signature](std::uint64_t next) { return hex(next) + signature; });
    } else lsn = co_await s.db.WriteAsync(batch);
    wire::KVWriteResponse result; result.mutable_status(); result.set_shard_id(s.id); result.set_lsn(lsn); response.Swap(&result);
    co_return response;
}
void Shard::get_kv(const wire::KVGetRequest& request, wire::KVGetResponse& response) {
    auto result = get_kv_async(request).get(); response.Swap(&result);
}
async::Task<wire::KVGetResponse> Shard::get_kv_async(wire::KVGetRequest request) {
    wire::KVGetResponse response;
    auto& s = *impl_; s.owns_key(s.scope(request.space(), request.pool()), request.key()); const auto term = s.read_lease(request.allow_stale());
    wire::KVGetResponse result; result.mutable_status(); result.set_shard_id(s.id);
    if (const auto value = s.read(s.user_prefix() + request.key())) { result.set_found(true); result.set_value(*value); }
    const auto state = s.db.GetState(); result.set_leader(state.leader); result.set_applied_lsn(state.last_applied);
    if (term) s.db.ValidateReadLease(*term);
    response.Swap(&result);
    co_return response;
}
void Shard::scan_kv(const wire::KVScanRequest& request, wire::KVScanResponse& response) {
    auto result = scan_kv_async(request).get(); response.Swap(&result);
}
async::Task<wire::KVScanResponse> Shard::scan_kv_async(wire::KVScanRequest request) {
    wire::KVScanResponse response;
    auto& s = *impl_; (void)s.scope(request.space(), request.pool());
    if (request.shard_id() != s.id) throw Error(data::WRONG_SHARD, "Scan targets another shard");
    const auto limit = request.limit() ? request.limit() : 100;
    if (limit > 1024) throw Error(data::INVALID_ARGUMENT, "KV scan limit must be at most 1024");
    const auto term = s.read_lease(request.allow_stale()); const auto base = s.user_prefix();
    std::optional<std::string> after;
    if (request.has_start_after()) after = base + request.start_after();
    bool more = false;
    const auto entries = s.db.Scan(base + request.prefix(), after ? std::optional<std::string_view>(*after) : std::nullopt,
                                  limit, {kv::ReadConsistency::Local, 4 * 1024 * 1024}, &more);
    wire::KVScanResponse result; result.mutable_status(); result.set_shard_id(s.id);
    const auto count = std::min<std::size_t>(limit, entries.size());
    for (std::size_t i = 0; i < count; ++i) { auto* item = result.add_entries(); item->set_key(entries[i].key.substr(base.size())); item->set_value(entries[i].value); }
    if (more && count) result.set_next_after(result.entries(static_cast<int>(count - 1)).key());
    const auto state = s.db.GetState(); result.set_leader(state.leader); result.set_applied_lsn(state.last_applied);
    if (term) s.db.ValidateReadLease(*term);
    response.Swap(&result);
    co_return response;
}
} // namespace chunkstore::meta
