#include "fmaster_blob.hpp"
#include "chunk_id.hpp"

#include <algorithm>
#include <charconv>
#include <chrono>
#include <limits>

namespace chunkstore::master {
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
        throw fha::Corrupt("invalid Blob catalog integer");
    }
    return result;
}
std::string blob_key(std::uint64_t seq) { return "fmaster/blob/" + hex(seq); }
std::string chunk_prefix(std::uint64_t seq) { return "fmaster/chunk/" + hex(seq) + "/"; }
std::string batch_key(std::uint64_t seq, std::uint64_t cursor) { return "fmaster/batch/" + hex(seq) + "/" + hex(cursor); }
std::uint64_t cursor_of(std::string_view id) { return hash_chunk_index(ChunkId::parse(id).index); }
void token_valid(std::string_view token) {
    if (token.size() > 128 || token.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_.:-") != token.npos) {
        throw Error(wire::INVALID_ARGUMENT, "request_id must contain at most 128 safe ASCII characters");
    }
}
template<class Proto> Proto decode(const std::string& bytes) {
    Proto result;
    if (!result.ParseFromString(bytes)) throw fha::Corrupt("invalid Blob catalog protobuf");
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

struct BlobCatalog::Impl {
    fha::Shard& shard;
    Store& store;
    std::uint32_t id, buckets;
    std::vector<std::pair<std::uint32_t, std::uint32_t>> ranges;
    std::string layout;

    Impl(fha::Shard& s, Store& t, std::uint32_t shard_id, std::uint32_t count,
         std::vector<std::pair<std::uint32_t, std::uint32_t>> owned, std::string identity)
        : shard(s), store(t), id(shard_id), buckets(count), ranges(std::move(owned)), layout("FMB1:" + identity) {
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
    bool owns(std::uint64_t seq) const {
        const auto bucket = hash_chunk_index(seq) % buckets;
        return std::any_of(ranges.begin(), ranges.end(), [&](const auto& range) {
            return bucket >= range.first && bucket < range.second;
        });
    }
    void layout_valid() const {
        const auto saved = shard.get(layout_key);
        if (saved && *saved != layout) throw Error(wire::CONFLICT, "FHA Blob bucket layout changed; migrate metadata before remapping");
    }
    void primary() const {
        if (!shard.status().leader) throw Error(wire::CONFLICT, "Blob operation requires this shard's leader");
        layout_valid();
    }
    void read_barrier(bool stale = false) {
        if (!stale) { primary(); shard.heartbeat(); }
        else layout_valid();
    }
    void seq_valid(std::uint64_t seq) const {
        if (!seq || seq > ChunkId::max_sequence) throw Error(wire::INVALID_ARGUMENT, "invalid 48-bit Blob sequence");
        if (!owns(seq)) throw Error(wire::CONFLICT, "Blob sequence belongs to another FHA shard");
    }
    wire::Blob blob(std::uint64_t seq, std::string_view space) const {
        seq_valid(seq);
        const auto bytes = shard.get(blob_key(seq));
        if (!bytes) throw Error(wire::NOT_FOUND, "Blob has not been allocated");
        auto result = decode<wire::Blob>(*bytes);
        if (result.seq_id() != seq || result.space_id() > 255 || result.space_name().empty() ||
            result.shard_id() != id || !result.revision() || !result.has_spec()) throw fha::Corrupt("invalid persisted Blob identity");
        if (!space.empty() && result.space_name() != space) throw Error(wire::NOT_FOUND, "Blob does not belong to this Space");
        return result;
    }
    void same_space(const wire::Blob& saved, const wire::Space& current) const {
        if (saved.space_id() != current.id() || saved.space_name() != current.name() ||
            saved.spec().SerializeAsString() != current.spec().SerializeAsString()) {
            throw Error(wire::CONFLICT, "local Space identity/spec differs from the replicated Blob catalog");
        }
    }
    void pin_space(const wire::Blob& info, std::vector<fha::SetEntry>& entries) const {
        wire::Space identity;
        identity.set_id(info.space_id()); identity.set_name(info.space_name());
        *identity.mutable_spec() = info.spec();
        const auto bytes = identity.SerializeAsString();
        for (const auto& key : {"fmaster/space/" + info.space_name(), "fmaster/space-id/" + hex(info.space_id())}) {
            const auto saved = shard.get(key);
            if (saved && *saved != bytes) throw Error(wire::CONFLICT, "local Space identity/spec differs from the replicated catalog");
            if (!saved && std::none_of(entries.begin(), entries.end(), [&](const auto& item) { return item.key == key; })) {
                entries.push_back({key, bytes});
            }
        }
    }
    template<class Response> void refresh_routes(Response& response, const wire::Blob& saved) {
        for (auto& chunk : *response.mutable_chunks()) {
            wire::LocateChunkRequest request; request.set_name(saved.space_name()); request.set_chunk_id(chunk.chunk_id());
            wire::LocateChunkResponse current;
            store.locate_allocated_chunk(request, saved.space_id(), current);
            same_space(saved, current.chunk().space());
            chunk.CopyFrom(current.chunk()); response.set_revision(current.revision());
        }
    }
    void commit(std::vector<fha::SetEntry>& entries) {
        if (!shard.get(layout_key)) entries.push_back({std::string(layout_key), layout});
        shard.propose(fha::encode_set_batch(entries));
    }
    std::vector<std::uint64_t> sequences(std::uint32_t count) const {
        const auto saved = shard.get(sequence_key);
        auto next = saved ? number(*saved) : 0;
        if (next > ChunkId::max_sequence) throw fha::Corrupt("Blob sequence allocator exceeds 48 bits");
        std::vector<std::uint64_t> result;
        result.reserve(count);
        // A pathological one-bucket shard must not occupy its worker forever.
        // No state is consumed on rejection; smaller batches can be requested.
        constexpr std::uint64_t search_budget = 64ULL * 1024 * 1024;
        for (std::uint64_t attempts = 0; result.size() < count; ++attempts) {
            if (next == ChunkId::max_sequence) throw Error(wire::CONFLICT, "48-bit Blob sequences exhausted");
            if (attempts == search_budget) throw Error(wire::CONFLICT, "Blob sequence search budget exceeded; reduce batch size or rebalance buckets");
            ++next;
            if (owns(next)) {
                if (shard.get(blob_key(next))) throw fha::Corrupt("Blob sequence allocator would reuse an existing Blob");
                result.push_back(next);
            }
        }
        return result;
    }
    void initialize(wire::Blob& info) const {
        info.set_shard_id(id); info.set_revision(1); info.set_created_unix_ms(now_ms());
    }
    template<class Request, class Response>
    bool replay(const Request& request, std::string_view operation, Response& response) {
        token_valid(request.request_id());
        if (request.request_id().empty()) return false;
        const auto bytes = shard.get("fmaster/request/" + request.request_id());
        if (!bytes) return false;
        const auto signature = std::string(operation) + ':' + request.SerializeAsString();
        const auto header = hex(signature.size()) + signature;
        if (!bytes->starts_with(header)) throw Error(wire::CONFLICT, "request_id was already used with different parameters");
        read_barrier();
        response = decode<Response>(bytes->substr(header.size()));
        return true;
    }
    template<class Request, class Response>
    void remember(const Request& request, std::string_view operation, const Response& response,
                  std::vector<fha::SetEntry>& entries) const {
        if (request.request_id().empty()) return;
        const auto signature = std::string(operation) + ':' + request.SerializeAsString();
        entries.push_back({"fmaster/request/" + request.request_id(), hex(signature.size()) + signature + response.SerializeAsString()});
    }
    template<class Response> void record_chunks(const wire::Blob& info, const Response& response,
                                               std::uint64_t start, std::vector<fha::SetEntry>& entries) {
        wire::AllocateChunksResponse batch;
        batch.set_revision(response.revision()); batch.mutable_status();
        if (response.has_next_cursor()) batch.set_next_cursor(response.next_cursor());
        for (const auto& chunk : response.chunks()) {
            const auto key = chunk_prefix(info.seq_id()) + hex(cursor_of(chunk.chunk_id()));
            if (shard.get(key)) throw fha::Corrupt("allocation would duplicate a recorded Chunk ID");
            entries.push_back({key, chunk.chunk_id()});
            batch.add_chunks()->set_chunk_id(chunk.chunk_id());
        }
        entries.push_back({batch_key(info.seq_id(), start), batch.SerializeAsString()});
    }
};

BlobCatalog::BlobCatalog(fha::Shard& shard, Store& store, std::uint32_t shard_id, std::uint32_t bucket_count,
    std::vector<std::pair<std::uint32_t, std::uint32_t>> owned_ranges, std::string layout_identity)
    : impl_(std::make_unique<Impl>(shard, store, shard_id, bucket_count, std::move(owned_ranges), std::move(layout_identity))) {}
BlobCatalog::~BlobCatalog() = default;

void BlobCatalog::create_blob(const wire::CreateBlobRequest& request, wire::CreateBlobResponse& response) {
    auto& s = *impl_; s.primary();
    if (request.has_shard_id() && request.shard_id() != s.id) throw Error(wire::CONFLICT, "incorrect target Blob shard");
    const auto count = request.has_preallocate_chunks() ? request.preallocate_chunks() : 1;
    if (!count || count > 1024) throw Error(wire::INVALID_ARGUMENT, "preallocate_chunks must be in 1..1024");
    wire::CreateBlobResponse result;
    if (s.replay(request, "create", result)) {
        s.refresh_routes(result, result.blob()); response.Swap(&result); return;
    }
    const auto seq = s.sequences(1).front();
    s.store.plan_blob(request.space(), seq, count, result);
    s.initialize(*result.mutable_blob());
    auto* info = result.mutable_blob();
    info->set_chunk_count(count);
    if (result.has_next_cursor()) info->set_next_cursor(result.next_cursor()); else info->clear_next_cursor();
    std::vector<fha::SetEntry> entries{{std::string(sequence_key), hex(seq)}, {blob_key(seq), info->SerializeAsString()}};
    s.pin_space(*info, entries);
    s.record_chunks(*info, result, info->start_cursor(), entries);
    auto stored = result; strip_routes(stored);
    s.remember(request, "create", stored, entries);
    s.commit(entries);
    response.Swap(&result);
}

void BlobCatalog::allocate_blobs(const wire::AllocateBlobsRequest& request, wire::AllocateBlobsResponse& response) {
    auto& s = *impl_; s.primary();
    if (request.has_shard_id() && request.shard_id() != s.id) throw Error(wire::CONFLICT, "incorrect target Blob shard");
    const auto count = request.count() ? request.count() : 1;
    if (count > 1024) throw Error(wire::INVALID_ARGUMENT, "Blob count must be in 1..1024");
    wire::AllocateBlobsResponse result;
    if (s.replay(request, "blobs", result)) { response.Swap(&result); return; }
    const auto ids = s.sequences(count);
    std::vector<fha::SetEntry> entries{{std::string(sequence_key), hex(ids.back())}};
    result.mutable_status();
    for (const auto seq : ids) {
        wire::CreateBlobResponse planned; s.store.plan_blob(request.name(), seq, 0, planned);
        s.initialize(*planned.mutable_blob());
        *result.add_blobs() = planned.blob(); result.set_revision(planned.revision());
        s.pin_space(planned.blob(), entries);
        entries.push_back({blob_key(seq), planned.blob().SerializeAsString()});
    }
    s.remember(request, "blobs", result, entries); s.commit(entries); response.Swap(&result);
}

void BlobCatalog::allocate_chunks(const wire::AllocateChunksRequest& request, wire::AllocateChunksResponse& response) {
    auto& s = *impl_; s.primary();
    auto info = s.blob(request.seq_id(), request.name());
    const auto count = request.count() ? request.count() : 1;
    if (count > 1024) throw Error(wire::INVALID_ARGUMENT, "chunk count must be in 1..1024");
    wire::AllocateChunksResponse result;
    if (s.replay(request, "chunks", result)) {
        s.refresh_routes(result, info); response.Swap(&result); return;
    }
    if (request.has_start_cursor()) {
        if (const auto prior = s.shard.get(batch_key(info.seq_id(), request.start_cursor()))) {
            result = decode<wire::AllocateChunksResponse>(*prior);
            if (result.chunks_size() != static_cast<int>(count)) throw Error(wire::CONFLICT, "cursor already allocated with another batch size");
            s.read_barrier();
            std::vector<fha::SetEntry> entries;
            s.remember(request, "chunks", result, entries);
            s.refresh_routes(result, info);
            if (!entries.empty()) s.commit(entries);
            response.Swap(&result); return;
        }
    }
    if (!info.has_next_cursor()) throw Error(wire::CONFLICT, "Blob Chunk index space exhausted");
    const auto start = request.has_start_cursor() ? request.start_cursor() : info.next_cursor();
    if (start != info.next_cursor()) throw Error(wire::CONFLICT, "allocation cursor must match the Blob's persisted next_cursor");
    auto planned = request; planned.set_start_cursor(start);
    s.store.plan_blob_chunks(planned, info.space_id(), result);
    if (result.chunks_size() != static_cast<int>(count)) throw fha::Corrupt("incomplete planned Chunk batch");
    s.same_space(info, result.chunks(0).space());
    if (info.chunk_count() > UINT64_MAX - count || info.revision() == UINT64_MAX) throw Error(wire::CONFLICT, "Blob metadata counters exhausted");
    info.set_chunk_count(info.chunk_count() + count); info.set_revision(info.revision() + 1);
    if (result.has_next_cursor()) info.set_next_cursor(result.next_cursor()); else info.clear_next_cursor();
    std::vector<fha::SetEntry> entries{{blob_key(info.seq_id()), info.SerializeAsString()}};
    s.record_chunks(info, result, start, entries);
    auto stored = result; strip_routes(stored);
    s.remember(request, "chunks", stored, entries); s.commit(entries); response.Swap(&result);
}

void BlobCatalog::get_blob(const wire::GetBlobRequest& request, wire::GetBlobResponse& response) {
    auto& s = *impl_; s.read_barrier(request.allow_stale());
    wire::GetBlobResponse result; result.mutable_status();
    *result.mutable_blob() = s.blob(request.seq_id(), request.space());
    const auto status = s.shard.status(); result.set_applied_lsn(status.last_applied); result.set_leader(status.leader);
    response.Swap(&result);
}

void BlobCatalog::list_blob_chunks(const wire::ListBlobChunksRequest& request, wire::ListBlobChunksResponse& response) {
    auto& s = *impl_;
    const auto limit = request.limit() ? request.limit() : 100;
    if (limit > 1024) throw Error(wire::INVALID_ARGUMENT, "Chunk page limit must be at most 1024");
    s.read_barrier(request.allow_stale());
    wire::ListBlobChunksResponse result; result.mutable_status();
    *result.mutable_blob() = s.blob(request.seq_id(), request.space());
    const auto prefix = chunk_prefix(request.seq_id());
    std::optional<std::string> after;
    if (request.has_after_cursor()) after = prefix + hex(request.after_cursor());
    const auto entries = s.shard.scan(prefix, after ? std::optional<std::string_view>(*after) : std::nullopt, limit + 1);
    const auto count = std::min<std::size_t>(limit, entries.size());
    for (std::size_t i = 0; i < count; ++i) {
        const auto chunk = ChunkId::parse(entries[i].value);
        if (chunk.seq_id != request.seq_id() || chunk.space_id != result.blob().space_id() ||
            entries[i].key != prefix + hex(hash_chunk_index(chunk.index))) throw fha::Corrupt("invalid persisted Chunk index");
        result.add_chunk_ids(entries[i].value);
    }
    if (entries.size() > limit) result.set_next_after_cursor(cursor_of(entries[count - 1].value));
    const auto status = s.shard.status(); result.set_applied_lsn(status.last_applied); result.set_leader(status.leader);
    response.Swap(&result);
}

void BlobCatalog::locate_chunk(const wire::LocateChunkRequest& request, wire::LocateChunkResponse& response) {
    auto& s = *impl_;
    const auto chunk = ChunkId::parse(request.chunk_id());
    s.read_barrier();
    const auto info = s.blob(chunk.seq_id, request.name());
    const auto saved = s.shard.get(chunk_prefix(chunk.seq_id) + hex(hash_chunk_index(chunk.index)));
    if (chunk.space_id != info.space_id() || !saved || *saved != request.chunk_id()) {
        throw Error(wire::NOT_FOUND, "Chunk ID has not been allocated in this Blob");
    }
    wire::LocateChunkResponse result;
    s.store.locate_allocated_chunk(request, info.space_id(), result); s.same_space(info, result.chunk().space());
    response.Swap(&result);
}
} // namespace chunkstore::master
