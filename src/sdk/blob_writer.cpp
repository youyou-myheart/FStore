#include "sdk/blob_writer.hpp"
#include "sdk/coordination_session.hpp"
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

    bool busy = false, handing_off = false;
    async::Event idle;
    const std::thread::id owner = std::this_thread::get_id();
    void check_owner() const { if (owner != std::this_thread::get_id()) throw std::logic_error("BlobWriter used outside owner OS thread"); }
    struct Active {
        Impl& state;
        explicit Active(Impl& s) : state(s) {
            s.check_owner(); if (s.busy) throw std::logic_error("BlobWriter requires sequential operations"); s.busy = true;
        }
        ~Active() { state.busy = false; if(state.handing_off)state.idle.notify(); }
    };
    Impl(const std::string& master, const std::string& pool, ClientOptions opts)
        : metadata(master, pool, opts.connect_timeout_ms, opts.timeout_ms), options(opts) {}
    async::Task<void> initialize(std::string pool, std::string name, std::string token) {
        if (token.empty()) throw std::invalid_argument("BlobWriter requires a stable CreateBlob request_id");
        const auto result = co_await metadata.create_blob_async(name, 1, token);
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
    async::Task<void> retire_async() {
        retiring = true;
        if (finalized) co_return;
        if (!freeze_attempted) {
            try { co_await replicas->freeze_chunk_async(route.chunk_id(), committed); }
            catch (const ReplicaCommitError&) { freeze_pending = true; }
            freeze_attempted = true;
        }
        // This write is naturally idempotent by Chunk ID and immutable length.
        // Even a successful Freeze needs the boundary: a longer minority tail
        // may later be retained by the longest-prefix repair policy.
        const auto response = co_await metadata.finalize_chunk_async(route.chunk_id(), committed, freeze_pending);
        if (!response.has_closed() || response.closed().chunk_id() != route.chunk_id() ||
            response.closed().length() != committed || (!freeze_pending && response.closed().freeze_pending()))
            throw master::RpcError(EPROTO, "invalid finalized Chunk boundary");
        finalized = true;
    }
    async::Task<void> advance_async() {
        co_await retire_async();
        const auto response = co_await metadata.allocate_chunks_async(sequence, 1, "writer-roll:" + route.chunk_id());
        detail::validate_chunk_batch(response, route.space().name(), sequence, std::nullopt, 1);
        select(response.chunks(0));
    }
};

BlobWriter::BlobWriter(const std::string& master, const std::string& pool, std::string_view name,
                       std::string_view token, ClientOptions options)
    : impl_(std::move(create_async(master, pool, std::string(name), std::string(token), options).get()->impl_)) {}
BlobWriter::BlobWriter(std::unique_ptr<Impl> impl) : impl_(std::move(impl)) {}
async::Task<std::unique_ptr<BlobWriter>> BlobWriter::create_async(std::string master, std::string pool, std::string name, std::string token, ClientOptions options) {
    auto impl = std::make_unique<Impl>(master, pool, options);
    co_await impl->initialize(pool, std::move(name), std::move(token));
    co_return std::unique_ptr<BlobWriter>(new BlobWriter(std::move(impl)));
}
BlobWriter::~BlobWriter() { if (impl_ && (impl_->owner != std::this_thread::get_id() || impl_->busy || impl_->handing_off)) std::terminate(); }
std::uint64_t BlobWriter::seq_id() const { impl_->check_owner(); return impl_->sequence; }
std::uint64_t BlobWriter::length() const { impl_->check_owner(); return impl_->total; }
const std::string& BlobWriter::chunk_id() const { impl_->check_owner(); return impl_->route.chunk_id(); }

AppendResult BlobWriter::append(std::string_view data, std::uint32_t wait) { return append_async(std::string(data), wait).get(); }
async::Task<AppendResult> BlobWriter::append_async(std::string data, std::uint32_t wait) {
    if (data.empty() || data.size() > max_rpc_payload) throw std::invalid_argument("invalid Blob append size");
    butil::IOBuf buffer;
    if (buffer.append(data.data(), data.size()) != 0) throw std::bad_alloc();
    co_return co_await append_async(std::move(buffer), wait);
}
AppendResult BlobWriter::append(const butil::IOBuf& data, std::uint32_t wait) { return append_async(data, wait).get(); }
async::Task<AppendResult> BlobWriter::append_async(butil::IOBuf data, std::uint32_t wait) {
    auto& s = *impl_; Impl::Active active(s);
    if (s.closing) throw std::logic_error("BlobWriter is closed or closing");
    if (data.empty() || data.size() > max_rpc_payload || data.size() > s.route.space().spec().chunk_size() ||
        wait > max_gap_wait_ms || data.size() > UINT64_MAX - s.total)
        throw std::invalid_argument("invalid Blob append size/timeout");
    for (unsigned attempt = 0; attempt != 2; ++attempt) {
        if (s.retiring || data.size() > s.route.space().spec().chunk_size() - s.committed) co_await s.advance_async();
        std::exception_ptr failure;
        try {
            if (!s.created) {
                if ((co_await s.replicas->create_chunk_async(s.route.chunk_id(), s.route.space().spec().chunk_size())) != State::Open)
                    throw std::runtime_error("allocated Chunk is already closed");
                s.created = true;
            }
            co_await s.replicas->append_once_async(s.route.chunk_id(), s.committed, data, wait);
        } catch (...) { failure = std::current_exception(); }
        if (failure) {
            co_await s.retire_async(); // Metadata failure blocks replacement and is returned.
            if (attempt == 1) std::rethrow_exception(failure);
            continue;
        }
        const auto offset = s.total;
        s.total += data.size(); s.committed += data.size();
        co_return AppendResult{offset, data.size()};
    }
    throw std::logic_error("unreachable Blob append state");
}
async::Task<meta::wire::NotifyResponse> BlobWriter::handoff_async(meta::LeaseSession& session,std::string notification_id) {
    auto& s=*impl_;s.check_owner();
    if(s.handing_off)throw std::logic_error("Blob handoff is already in progress");
    s.handing_off=true;struct Done{bool& value;~Done(){value=false;}}done{s.handing_off};
    // A currently running append may finish or abandon its Chunk. Its Active
    // guard wakes us after its final committed length/route have been updated.
    s.closing=true;
    while(s.busy)co_await s.idle;
    Impl::Active active(s);
    meta::wire::BlobHandoff result;result.set_chunk_id(s.route.chunk_id());result.set_length(s.committed);result.set_writer_stopped(true);
    co_return co_await session.AckBlobHandoffAsync(std::move(notification_id),std::move(result));
}
void BlobWriter::close() { close_async().get(); }
async::Task<void> BlobWriter::close_async() {
    Impl::Active active(*impl_); impl_->closing = true; co_await impl_->retire_async();
}

butil::IOBuf read_blob_chunk(meta::DistributedClient& metadata, std::string_view id,
                            std::uint64_t offset, std::size_t length, ClientOptions options) {
    return read_blob_chunk_async(metadata, std::string(id), offset, length, options).get();
}
async::Task<butil::IOBuf> read_blob_chunk_async(meta::DistributedClient& metadata, std::string id,
                            std::uint64_t offset, std::size_t length, ClientOptions options) {
    const auto response = co_await metadata.locate_chunk_async(id);
    const auto& route = response.chunk();
    const auto valid = detail::validate_located_chunk(response, route.space().name(), id);
    const auto limit = route.has_closed() ? route.closed().length() : route.space().spec().chunk_size();
    if (offset > limit || length > limit - offset) throw std::out_of_range("read exceeds logical Chunk length");
    options.pg_epoch = route.pg().epoch();
    ReplicatedChunkClient client(valid.endpoints, options);
    co_return co_await client.read_chunk_async(std::move(id), offset, length);
}
}
