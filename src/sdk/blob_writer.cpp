#include "sdk/blob_writer.hpp"
#include "sdk/space_client_validation.hpp"
#include "common/rpc/chunk_rpc_limits.hpp"
#include <cerrno>

namespace chunkstore {
struct BlobWriter::Impl {
    meta::DistributedClient metadata;
    ClientOptions options;
    master::wire::ChunkRoute route;
    std::unique_ptr<ReplicatedChunkClient> replicas;
    std::uint64_t sequence = 0, total = 0, committed = 0;
    bool created = false, retiring = false, finalized = false;
    bool freeze_attempted = false, freeze_pending = false, closing = false;

    Impl(const std::string& master, const std::string& pool, std::string_view name,
         std::string_view token, ClientOptions opts)
        : metadata(master, pool, opts.connect_timeout_ms, opts.timeout_ms), options(opts) {
        if (token.empty()) throw std::invalid_argument("BlobWriter requires a stable CreateBlob request_id");
        const auto result = metadata.create_blob(name, 1, token);
        detail::validate_created_blob(result, result.blob().space_name(), 1);
        if (result.blob().pool_name() != pool || result.blob().blob_name() != name)
            throw master::RpcError(EPROTO, "unexpected Blob identity");
        sequence = result.blob().seq_id();
        select(result.chunks(0));
    }
    void select(const master::wire::ChunkRoute& next) {
        const auto valid = detail::validate_route(next);
        if (valid.id.seq_id != sequence || next.has_closed() || next.pg().recovering() ||
            (!route.chunk_id().empty() && (next.chunk_id() == route.chunk_id() ||
                next.space().id() != route.space().id() || next.space().name() != route.space().name() ||
                next.space().spec().SerializeAsString() != route.space().spec().SerializeAsString())))
            throw master::RpcError(EPROTO, "replacement must be a fresh writable Chunk in the same Blob/Space");
        auto opts = options; opts.pg_epoch = next.pg().epoch();
        auto client = std::make_unique<ReplicatedChunkClient>(valid.endpoints, opts);
        route = next; replicas = std::move(client);
        committed = 0; created = retiring = finalized = freeze_attempted = freeze_pending = false;
    }
    void retire() {
        retiring = true;
        if (finalized) return;
        if (!freeze_attempted) {
            try { replicas->freeze_chunk(route.chunk_id(), committed); }
            catch (const ReplicaCommitError&) { freeze_pending = true; }
            freeze_attempted = true;
        }
        // This write is naturally idempotent by Chunk ID and immutable length.
        // Even a successful Freeze needs the boundary: a longer minority tail
        // may later be retained by the longest-prefix repair policy.
        const auto response = metadata.finalize_chunk(route.chunk_id(), committed, freeze_pending);
        if (!response.has_closed() || response.closed().chunk_id() != route.chunk_id() ||
            response.closed().length() != committed || (!freeze_pending && response.closed().freeze_pending()))
            throw master::RpcError(EPROTO, "invalid finalized Chunk boundary");
        finalized = true;
    }
    void advance() {
        retire();
        const auto response = metadata.allocate_chunks(sequence, 1, "writer-roll:" + route.chunk_id());
        detail::validate_chunk_batch(response, route.space().name(), sequence, std::nullopt, 1);
        select(response.chunks(0));
    }
};

BlobWriter::BlobWriter(const std::string& master, const std::string& pool, std::string_view name,
                       std::string_view token, ClientOptions options)
    : impl_(std::make_unique<Impl>(master, pool, name, token, options)) {}
BlobWriter::~BlobWriter() = default;
std::uint64_t BlobWriter::seq_id() const { return impl_->sequence; }
std::uint64_t BlobWriter::length() const { return impl_->total; }
const std::string& BlobWriter::chunk_id() const { return impl_->route.chunk_id(); }

AppendResult BlobWriter::append(std::string_view data, std::uint32_t wait) {
    if (data.empty() || data.size() > max_rpc_payload) throw std::invalid_argument("invalid Blob append size");
    butil::IOBuf buffer;
    if (buffer.append(data.data(), data.size()) != 0) throw std::bad_alloc();
    return append(buffer, wait);
}
AppendResult BlobWriter::append(const butil::IOBuf& data, std::uint32_t wait) {
    auto& s = *impl_;
    if (s.closing) throw std::logic_error("BlobWriter is closed or closing");
    if (data.empty() || data.size() > max_rpc_payload || data.size() > s.route.space().spec().chunk_size() ||
        wait > max_gap_wait_ms || data.size() > UINT64_MAX - s.total)
        throw std::invalid_argument("invalid Blob append size/timeout");
    for (unsigned attempt = 0; attempt != 2; ++attempt) {
        if (s.retiring || data.size() > s.route.space().spec().chunk_size() - s.committed) s.advance();
        try {
            if (!s.created) {
                if (s.replicas->create_chunk(s.route.chunk_id(), s.route.space().spec().chunk_size()) != State::Open)
                    throw std::runtime_error("allocated Chunk is already closed");
                s.created = true;
            }
            s.replicas->append_once(s.route.chunk_id(), s.committed, data, wait);
        } catch (...) {
            const auto failure = std::current_exception();
            s.retire(); // Metadata failure blocks replacement and is returned.
            if (attempt == 1) std::rethrow_exception(failure);
            continue;
        }
        const auto offset = s.total;
        s.total += data.size(); s.committed += data.size();
        return {offset, data.size()};
    }
    throw std::logic_error("unreachable Blob append state");
}
void BlobWriter::close() {
    impl_->closing = true;
    impl_->retire();
}

butil::IOBuf read_blob_chunk(meta::DistributedClient& metadata, std::string_view id,
                            std::uint64_t offset, std::size_t length, ClientOptions options) {
    const auto response = metadata.locate_chunk(id);
    const auto& route = response.chunk();
    const auto valid = detail::validate_located_chunk(response, route.space().name(), id);
    const auto limit = route.has_closed() ? route.closed().length() : route.space().spec().chunk_size();
    if (offset > limit || length > limit - offset) throw std::out_of_range("read exceeds logical Chunk length");
    options.pg_epoch = route.pg().epoch();
    return ReplicatedChunkClient(valid.endpoints, options).read_chunk(id, offset, length);
}
}
