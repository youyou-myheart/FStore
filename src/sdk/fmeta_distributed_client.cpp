#include "sdk/fmeta_distributed_client.hpp"
#include "common/routing/space_shard.hpp"
#include <atomic>
#include <cerrno>
#include <map>
#include <mutex>

namespace chunkstore::meta {
struct DistributedClient::Impl {
    struct Routes {
        data::Pool pool;
        std::uint64_t revision = 0;
        std::map<std::uint32_t, std::vector<std::shared_ptr<Client>>> hosts;
        std::map<std::string, std::shared_ptr<Client>> channels;
    };
    master::Client master;
    const std::string pool;
    const int connect_timeout, timeout;
    mutable std::atomic<std::shared_ptr<const Routes>> cached;
    mutable std::mutex refreshing;
    Impl(const std::string& endpoint, std::string name, int connect, int rpc)
        : master(endpoint, connect, rpc), pool(std::move(name)), connect_timeout(connect), timeout(rpc) {
        if (pool.empty()) throw std::invalid_argument("Pool is required");
    }
    async::Task<void> refresh_async() const {
        data::ListPoolsRequest request; request.set_name(pool);
        auto pool_call = master.list_pools_async(request); auto node_call = master.list_async({});
        const auto pools = co_await pool_call; const auto nodes = co_await node_call;
        auto next = std::make_shared<Routes>(); next->revision = nodes.topology().revision();
        for (const auto& found : pools.pools()) if (found.name() == pool) next->pool = found;
        if (next->pool.name().empty()) throw master::RemoteError(data::NOT_FOUND, "Pool not found");
        if (next->pool.routing_version() != 2 || next->pool.shard_ids().empty()) throw std::invalid_argument("distributed client requires Pool routing version 2");
        const auto previous = cached.load();
        for (auto id : next->pool.shard_ids()) {
            const data::MetadataShard* placement = nullptr;
            for (const auto& shard : nodes.topology().metadata().shards()) if (shard.id() == id) placement = &shard;
            if (!placement || !placement->has_space_id() || placement->space_id() != next->pool.space_id() || !placement->has_pool_id() || placement->pool_id() != next->pool.id())
                throw master::RpcError(EPROTO, "Pool/Shard configuration mismatch; refresh after convergence");
            std::string primary; std::uint64_t slot = 0;
            for (const auto& observation : nodes.fmetas()) if (observation.online() && observation.ready()) {
                if (std::find(placement->fmeta_ids().begin(), placement->fmeta_ids().end(), observation.node_id()) == placement->fmeta_ids().end()) continue;
                for (const auto& status : observation.shards()) if (status.shard_id() == id && status.leader() && status.error().empty() &&
                    !status.manifest_id().empty() && (primary.empty() || status.slot() > slot)) { primary = observation.node_id(); slot = status.slot(); }
            }
            auto& hosts = next->hosts[id];
            for (const auto& host : placement->fmeta_ids()) {
                const data::FMeta* node = nullptr;
                for (const auto& found : nodes.topology().fmetas()) if (found.id() == host) node = &found;
                if (!node || node->disabled()) continue;
                auto& channel = next->channels[node->endpoint()];
                if (!channel && previous) { const auto old = previous->channels.find(node->endpoint()); if (old != previous->channels.end()) channel = old->second; }
                if (!channel) channel = std::make_shared<Client>(node->endpoint(), connect_timeout, timeout);
                if (host == primary) hosts.insert(hosts.begin(), channel); else hosts.push_back(channel);
            }
        }
        std::lock_guard lock(refreshing);
        const auto current = cached.load();
        if (!current || current->revision <= next->revision) cached.store(std::move(next));
    }
    async::Task<std::shared_ptr<const Routes>> routes_async() const { auto result = cached.load(); if (!result) { co_await refresh_async(); result = cached.load(); } co_return result; }
    template<class Route, class Call> auto invoke_async(Route route, bool mutation, Call call) const -> decltype(call(std::declval<Client&>())) {
        for (unsigned attempt = 0; attempt < 2; ++attempt) {
            const auto view = co_await routes_async(); const auto id = route(view->pool);
            const auto found = view->hosts.find(id);
            if (found == view->hosts.end()) throw std::invalid_argument("Shard does not belong to this Pool");
            for (const auto& host : found->second) {
                try { co_return co_await call(*host); }
                catch (const master::RemoteError& error) {
                    if (error.code() != data::NOT_LEADER && error.code() != data::WRONG_SHARD) throw;
                } catch (const master::RpcError&) { if (mutation) throw; }
            }
            if (!attempt) co_await refresh_async();
        }
        throw master::RemoteError(data::NOT_LEADER, "No serving Shard leader found; retry after election/configuration convergence");
    }
};
DistributedClient::DistributedClient(const std::string& endpoint, std::string pool, int connect, int timeout)
    : impl_(std::make_unique<Impl>(endpoint, std::move(pool), connect, timeout)) {}
DistributedClient::~DistributedClient() = default;
void DistributedClient::Refresh() const { RefreshAsync().get(); }
async::Task<void> DistributedClient::RefreshAsync() const { return impl_->refresh_async(); }
std::uint32_t DistributedClient::ShardFor(std::string_view key) const { return ShardForAsync(std::string(key)).get(); }
async::Task<std::uint32_t> DistributedClient::ShardForAsync(std::string key) const { co_return name_shard((co_await impl_->routes_async())->pool, key); }
std::vector<std::uint32_t> DistributedClient::Shards() const { return ShardsAsync().get(); }
async::Task<std::vector<std::uint32_t>> DistributedClient::ShardsAsync() const { const auto r = co_await impl_->routes_async(); co_return std::vector<std::uint32_t>(r->pool.shard_ids().begin(), r->pool.shard_ids().end()); }
std::uint64_t DistributedClient::Put(std::string_view key, std::string_view value, std::string_view token) const { return PutAsync(std::string(key), std::string(value), std::string(token)).get(); }
async::Task<std::uint64_t> DistributedClient::PutAsync(std::string key, std::string value, std::string token) const {
    wire::KVPutRequest r; r.set_pool(impl_->pool); r.set_key(std::string(key)); r.set_value(std::string(value)); r.set_request_id(std::string(token));
    co_return (co_await impl_->invoke_async([&](const auto& s) { return name_shard(s, key); }, true, [&](const auto& c) { return c.put_kv_async(r); })).lsn();
}
std::uint64_t DistributedClient::Delete(std::string_view key, std::string_view token) const { return DeleteAsync(std::string(key), std::string(token)).get(); }
async::Task<std::uint64_t> DistributedClient::DeleteAsync(std::string key, std::string token) const {
    wire::KVDeleteRequest r; r.set_pool(impl_->pool); r.set_key(std::string(key)); r.set_request_id(std::string(token));
    co_return (co_await impl_->invoke_async([&](const auto& s) { return name_shard(s, key); }, true, [&](const auto& c) { return c.delete_kv_async(r); })).lsn();
}
std::uint64_t DistributedClient::Write(const std::vector<wire::KVMutation>& mutations, std::string_view token) const { return WriteAsync(mutations, std::string(token)).get(); }
async::Task<std::uint64_t> DistributedClient::WriteAsync(std::vector<wire::KVMutation> mutations, std::string token) const {
    if (mutations.empty() || mutations.size() > 4094) throw std::invalid_argument("KV batch requires 1..4094 mutations");
    wire::KVWriteRequest r; r.set_pool(impl_->pool); r.set_request_id(std::string(token));
    for (const auto& item : mutations) *r.add_mutations() = item;
    const auto route = [&](const auto& space) {
        const auto id = name_shard(space, mutations.front().key());
        for (const auto& item : mutations) if (name_shard(space, item.key()) != id) throw std::invalid_argument("atomic WriteBatch cannot cross shards");
        return id;
    };
    co_return (co_await impl_->invoke_async(route, true, [&](const auto& c) { return c.write_kv_async(r); })).lsn();
}
std::optional<std::string> DistributedClient::Get(std::string_view key, bool stale) const { return GetAsync(std::string(key), stale).get(); }
async::Task<std::optional<std::string>> DistributedClient::GetAsync(std::string key, bool stale) const {
    wire::KVGetRequest r; r.set_pool(impl_->pool); r.set_key(std::string(key)); r.set_allow_stale(stale);
    const auto response = co_await impl_->invoke_async([&](const auto& s) { return name_shard(s, key); }, false, [&](const auto& c) { return c.get_kv_async(r); });
    if (!response.found()) co_return std::nullopt;
    co_return response.value();
}
wire::KVScanResponse DistributedClient::Scan(std::uint32_t id, std::string_view prefix, std::optional<std::string_view> after, std::uint32_t limit, bool stale) const { return ScanAsync(id, std::string(prefix), after ? std::optional<std::string>(*after) : std::nullopt, limit, stale).get(); }
async::Task<wire::KVScanResponse> DistributedClient::ScanAsync(std::uint32_t id, std::string prefix, std::optional<std::string> after, std::uint32_t limit, bool stale) const {
    wire::KVScanRequest r; r.set_pool(impl_->pool); r.set_shard_id(id); r.set_prefix(std::string(prefix)); r.set_limit(limit); r.set_allow_stale(stale);
    if (after) r.set_start_after(std::string(*after));
    co_return co_await impl_->invoke_async([&](const auto&) { return id; }, false, [&](const auto& c) { return c.scan_kv_async(r); });
}
data::CreateBlobResponse DistributedClient::create_blob(std::string_view name, std::uint32_t count, std::string_view token) const { return create_blob_async(std::string(name), count, std::string(token)).get(); }
async::Task<data::CreateBlobResponse> DistributedClient::create_blob_async(std::string name, std::uint32_t count, std::string token) const {
    validate_blob_name(name); data::CreateBlobRequest r; r.set_pool(impl_->pool); r.set_blob_name(std::string(name)); r.set_preallocate_chunks(count); r.set_request_id(std::string(token));
    co_return co_await impl_->invoke_async([&](const auto& s) { return name_shard(s, name); }, true, [&](const auto& c) { return c.create_blob_async(r); });
}
data::GetBlobResponse DistributedClient::get_blob(std::string_view name, bool stale) const { return get_blob_async(std::string(name), stale).get(); }
async::Task<data::GetBlobResponse> DistributedClient::get_blob_async(std::string name, bool stale) const {
    validate_blob_name(name); data::GetBlobRequest r; r.set_pool(impl_->pool); r.set_blob_name(std::string(name)); r.set_allow_stale(stale);
    co_return co_await impl_->invoke_async([&](const auto& s) { return name_shard(s, name); }, false, [&](const auto& c) { return c.get_blob_async(r); });
}
data::GetBlobResponse DistributedClient::get_blob(std::uint64_t sequence, bool stale) const { return get_blob_async(sequence, stale).get(); }
async::Task<data::GetBlobResponse> DistributedClient::get_blob_async(std::uint64_t sequence, bool stale) const {
    data::GetBlobRequest r; r.set_pool(impl_->pool); r.set_seq_id(sequence); r.set_allow_stale(stale);
    co_return co_await impl_->invoke_async([&](const auto&) { return sequence_shard(sequence); }, false, [&](const auto& c) { return c.get_blob_async(r); });
}
data::AllocateChunksResponse DistributedClient::allocate_chunks(std::uint64_t sequence, std::uint32_t count, std::string_view token) const { return allocate_chunks_async(sequence, count, std::string(token)).get(); }
async::Task<data::AllocateChunksResponse> DistributedClient::allocate_chunks_async(std::uint64_t sequence, std::uint32_t count, std::string token) const {
    data::AllocateChunksRequest r; r.set_pool(impl_->pool); r.set_seq_id(sequence); r.set_count(count); r.set_request_id(std::string(token));
    co_return co_await impl_->invoke_async([&](const auto&) { return sequence_shard(sequence); }, true, [&](const auto& c) { return c.allocate_chunks_async(r); });
}
data::ListBlobChunksResponse DistributedClient::list_blob_chunks(std::uint64_t sequence, std::uint32_t limit, std::optional<std::uint64_t> after, bool stale) const { return list_blob_chunks_async(sequence, limit, after, stale).get(); }
async::Task<data::ListBlobChunksResponse> DistributedClient::list_blob_chunks_async(std::uint64_t sequence, std::uint32_t limit, std::optional<std::uint64_t> after, bool stale) const {
    data::ListBlobChunksRequest r; r.set_pool(impl_->pool); r.set_seq_id(sequence); r.set_limit(limit); r.set_allow_stale(stale); if (after) r.set_after_cursor(*after);
    co_return co_await impl_->invoke_async([&](const auto&) { return sequence_shard(sequence); }, false, [&](const auto& c) { return c.list_blob_chunks_async(r); });
}
data::LocateChunkResponse DistributedClient::locate_chunk(std::string_view chunk) const { return locate_chunk_async(std::string(chunk)).get(); }
async::Task<data::LocateChunkResponse> DistributedClient::locate_chunk_async(std::string chunk) const {
    const auto id = ChunkId::parse(chunk); data::LocateChunkRequest r; r.set_pool(impl_->pool); r.set_chunk_id(std::string(chunk));
    co_return co_await impl_->invoke_async([&](const auto&) { return sequence_shard(id.seq_id); }, false, [&](const auto& c) { return c.locate_chunk_async(r); });
}
data::FinalizeChunkResponse DistributedClient::finalize_chunk(std::string_view chunk, std::uint64_t length, bool pending) const { return finalize_chunk_async(std::string(chunk), length, pending).get(); }
async::Task<data::FinalizeChunkResponse> DistributedClient::finalize_chunk_async(std::string chunk, std::uint64_t length, bool pending) const {
    const auto id = ChunkId::parse(chunk); data::FinalizeChunkRequest r;
    r.set_pool(impl_->pool); r.set_chunk_id(std::string(chunk)); r.set_length(length); r.set_freeze_pending(pending);
    co_return co_await impl_->invoke_async([&](const auto&) { return sequence_shard(id.seq_id); }, true, [&](const auto& c) { return c.finalize_chunk_async(r); });
}
}
