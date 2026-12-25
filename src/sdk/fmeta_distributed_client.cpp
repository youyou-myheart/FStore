#include "sdk/fmeta_distributed_client.hpp"
#include "common/routing/space_shard.hpp"
#include <bthread/bthread.h>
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
            if (next->hosts.contains(id)) continue;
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
    void remember_leader(const std::shared_ptr<const Routes>& view, std::uint32_t id,
                         const std::shared_ptr<Client>& host) const noexcept {
        const auto found=view->hosts.find(id);
        if(found==view->hosts.end() || found->second.empty() || found->second.front()==host)return;
        try {
            auto next=std::make_shared<Routes>(*view);auto& hosts=next->hosts.at(id);
            const auto it=std::find(hosts.begin(),hosts.end(),host);std::rotate(hosts.begin(),it,std::next(it));
            auto expected=view;cached.compare_exchange_strong(expected,std::shared_ptr<const Routes>(std::move(next)));
        } catch(...) { /* A cache optimization cannot turn a committed write into an error. */ }
    }
    template<class Route, class Call> auto invoke_async(Route route, bool mutation, Call call, bool replay_safe = false) const -> decltype(call(std::declval<Client&>())) {
        for (unsigned attempt = 0; attempt < 6; ++attempt) {
            const auto view = co_await routes_async(); const auto id = route(view->pool);
            const auto found = view->hosts.find(id);
            if (found == view->hosts.end()) throw std::invalid_argument("Shard does not belong to this Pool");
            bool saw_wrong_shard = false;
            for (const auto& host : found->second) {
                try {
                    auto result=co_await call(*host);
                    if constexpr(requires {result.leader();}) {if(result.leader())remember_leader(view,id,host);}
                    else remember_leader(view,id,host);
                    co_return result;
                }
                catch (const master::RemoteError& error) {
                    if (error.code() != data::NOT_LEADER && error.code() != data::WRONG_SHARD) throw;
                    if (error.code() == data::WRONG_SHARD) saw_wrong_shard = true;
                } catch (const master::RpcError& error) {
                    // Only explicit, idempotent operations may follow an
                    // ambiguous transport failure to a different replica.
                    if (mutation && (!replay_safe || error.code() == EPROTO)) {
                        // Never resend an ambiguous write. Its explicit retry
                        // must rediscover topology instead of pinning a dead host.
                        auto expected=view;cached.compare_exchange_strong(expected,{});throw;
                    }
                }
            }
            if (attempt < 5) {
                if (attempt > 0 || saw_wrong_shard) bthread_usleep(50 * 1000 * (attempt + 1));
                co_await refresh_async();
            }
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
async::Task<std::vector<std::uint32_t>> DistributedClient::ShardsAsync() const {
    const auto r = co_await impl_->routes_async();
    std::vector<std::uint32_t> unique;
    for (auto id : r->pool.shard_ids()) {
        if (std::find(unique.begin(), unique.end(), id) == unique.end()) unique.push_back(id);
    }
    co_return unique;
}
std::uint64_t DistributedClient::Put(std::string_view key, std::string_view value, std::string_view token) const { return PutAsync(std::string(key), std::string(value), std::string(token)).get(); }
async::Task<std::uint64_t> DistributedClient::PutAsync(std::string key, std::string value, std::string token) const {
    wire::KVPutRequest r; r.set_pool(impl_->pool); r.set_key(std::string(key)); r.set_value(std::string(value)); r.set_request_id(std::string(token));
    co_return (co_await impl_->invoke_async([&](const auto& s) { const auto id = name_shard(s, key); r.set_expected_shard_id(id); return id; }, true, [&](const auto& c) { return c.put_kv_async(r); })).lsn();
}
std::uint64_t DistributedClient::Delete(std::string_view key, std::string_view token) const { return DeleteAsync(std::string(key), std::string(token)).get(); }
async::Task<std::uint64_t> DistributedClient::DeleteAsync(std::string key, std::string token) const {
    wire::KVDeleteRequest r; r.set_pool(impl_->pool); r.set_key(std::string(key)); r.set_request_id(std::string(token));
    co_return (co_await impl_->invoke_async([&](const auto& s) { const auto id = name_shard(s, key); r.set_expected_shard_id(id); return id; }, true, [&](const auto& c) { return c.delete_kv_async(r); })).lsn();
}
std::uint64_t DistributedClient::Write(const std::vector<wire::KVMutation>& mutations, std::string_view token) const { return WriteAsync(mutations, std::string(token)).get(); }
async::Task<std::uint64_t> DistributedClient::WriteAsync(std::vector<wire::KVMutation> mutations, std::string token) const {
    if (mutations.empty() || mutations.size() > 4094) throw std::invalid_argument("KV batch requires 1..4094 mutations");
    wire::KVWriteRequest r; r.set_pool(impl_->pool); r.set_request_id(std::string(token));
    for (const auto& item : mutations) *r.add_mutations() = item;
    const auto route = [&](const auto& space) {
        const auto id = name_shard(space, mutations.front().key());
        for (const auto& item : mutations) if (name_shard(space, item.key()) != id) throw std::invalid_argument("atomic WriteBatch cannot cross shards");
        r.set_expected_shard_id(id);
        return id;
    };
    co_return (co_await impl_->invoke_async(route, true, [&](const auto& c) { return c.write_kv_async(r); })).lsn();
}
std::optional<std::string> DistributedClient::Get(std::string_view key, bool stale) const { return GetAsync(std::string(key), stale).get(); }
async::Task<std::optional<std::string>> DistributedClient::GetAsync(std::string key, bool stale) const {
    wire::KVGetRequest r; r.set_pool(impl_->pool); r.set_key(std::string(key)); r.set_allow_stale(stale);
    const auto response = co_await impl_->invoke_async([&](const auto& s) { const auto id = name_shard(s, key); r.set_expected_shard_id(id); return id; }, false, [&](const auto& c) { return c.get_kv_async(r); });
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
    co_return co_await impl_->invoke_async([&](const auto& s) { return name_shard(s, name); }, true, [&](const auto& c) { return c.create_blob_async(r); }, !token.empty());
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
wire::DeleteBlobResponse DistributedClient::delete_blob(std::uint64_t seq) const {return delete_blob_async(seq).get();}
async::Task<wire::DeleteBlobResponse> DistributedClient::delete_blob_async(std::uint64_t seq) const {
    wire::DeleteBlobRequest request;request.set_pool(impl_->pool);request.set_seq_id(seq);
    co_return co_await impl_->invoke_async([&](const auto&) { return sequence_shard(seq); },true,[&](const auto& c){return c.delete_blob_async(request);});
}
wire::FinalizeBlobResponse DistributedClient::finalize_blob(std::uint64_t seq) const {return finalize_blob_async(seq).get();}
async::Task<wire::FinalizeBlobResponse> DistributedClient::finalize_blob_async(std::uint64_t seq) const {
    wire::DeleteBlobRequest request;request.set_pool(impl_->pool);request.set_seq_id(seq);
    co_return co_await impl_->invoke_async([&](const auto&) { return sequence_shard(seq); },true,[&](const auto& c){return c.finalize_blob_async(request);}, true);
}
wire::DeleteBlobResponse DistributedClient::get_blob_deletion(std::uint64_t seq) const {return get_blob_deletion_async(seq).get();}
async::Task<wire::DeleteBlobResponse> DistributedClient::get_blob_deletion_async(std::uint64_t seq) const {
    wire::DeleteBlobRequest request;request.set_pool(impl_->pool);request.set_seq_id(seq);
    co_return co_await impl_->invoke_async([&](const auto&) { return sequence_shard(seq); },false,[&](const auto& c){return c.get_blob_deletion_async(request);});
}
wire::FreezeBlobChunkResponse DistributedClient::freeze_blob_chunk(std::string_view chunk) const {return freeze_blob_chunk_async(std::string(chunk)).get();}
async::Task<wire::FreezeBlobChunkResponse> DistributedClient::freeze_blob_chunk_async(std::string chunk) const {
    const auto id=ChunkId::parse(chunk);wire::FreezeBlobChunkRequest r;r.set_pool(impl_->pool);r.set_chunk_id(std::move(chunk));
    co_return co_await impl_->invoke_async([&](const auto&) { return sequence_shard(id.seq_id); },true,[&](const auto& c){return c.freeze_blob_chunk_async(r);});
}
data::FinalizeChunkResponse DistributedClient::finalize_chunk(std::string_view chunk, std::uint64_t length, bool pending) const { return finalize_chunk_async(std::string(chunk), length, pending).get(); }
async::Task<data::FinalizeChunkResponse> DistributedClient::finalize_chunk_async(std::string chunk, std::uint64_t length, bool pending) const {
    const auto id = ChunkId::parse(chunk); data::FinalizeChunkRequest r;
    r.set_pool(impl_->pool); r.set_chunk_id(std::string(chunk)); r.set_length(length); r.set_freeze_pending(pending);
    co_return co_await impl_->invoke_async([&](const auto&) { return sequence_shard(id.seq_id); }, true, [&](const auto& c) { return c.finalize_chunk_async(r); });
}
wire::KVWriteResponse DistributedClient::WriteKV(wire::KVWriteRequest request) const {return WriteKVAsync(std::move(request)).get();}
async::Task<wire::KVWriteResponse> DistributedClient::WriteKVAsync(wire::KVWriteRequest request) const {
    if(!request.pool().empty() && request.pool()!=impl_->pool)throw std::invalid_argument("KV request belongs to another Pool");
    if(!request.mutations_size())throw std::invalid_argument("KV batch is empty");
    request.set_pool(impl_->pool);
    auto route=[&](const auto& pool){
        if(request.has_route_key()) { const auto shard = name_shard(pool,request.route_key()); request.set_expected_shard_id(shard); return shard; }
        const auto shard=name_shard(pool,request.mutations(0).key());
        for(const auto& item:request.mutations())if(name_shard(pool,item.key())!=shard)throw std::invalid_argument("atomic batch cannot cross shards");
        request.set_expected_shard_id(shard);
        return shard;
    };
    co_return co_await impl_->invoke_async(route,true,[&](const auto& c){return c.write_kv_async(request);});
}
wire::ConditionalWriteKVResponse DistributedClient::ConditionalWrite(wire::ConditionalWriteKVRequest request) const {return ConditionalWriteAsync(std::move(request)).get();}
async::Task<wire::ConditionalWriteKVResponse> DistributedClient::ConditionalWriteAsync(wire::ConditionalWriteKVRequest request) const {
    if(!request.pool().empty() && request.pool()!=impl_->pool)throw std::invalid_argument("conditional request belongs to another Pool");
    if(!request.compares_size())throw std::invalid_argument("conditional batch has no compare");
    request.set_pool(impl_->pool);
    auto route=[&](const auto& pool){
        const auto shard=name_shard(pool,request.has_route_key()?request.route_key():request.compares(0).key());
        if(!request.has_route_key()) {
            for(const auto& c:request.compares())if(name_shard(pool,c.key())!=shard)throw std::invalid_argument("compare crosses shards");
            for(const auto& m:request.mutations())if(name_shard(pool,m.key())!=shard)throw std::invalid_argument("mutation crosses shards");
        }
        if(request.has_lease_guard()) {
            if(!request.lease_guard().pool().empty() && request.lease_guard().pool()!=impl_->pool)throw std::invalid_argument("guard belongs to another Pool");
            if(request.lease_guard().shard_id() && request.lease_guard().shard_id()!=shard)throw std::invalid_argument("guard belongs to another Shard");
            request.mutable_lease_guard()->set_pool(impl_->pool);request.mutable_lease_guard()->set_shard_id(shard);
        }
        request.set_expected_shard_id(shard);
        return shard;
    };
    co_return co_await impl_->invoke_async(route,true,[&](const auto& c){return c.conditional_write_kv_async(request);});
}
wire::KVGetResponse DistributedClient::GetKV(wire::KVGetRequest request) const {return GetKVAsync(std::move(request)).get();}
async::Task<wire::KVGetResponse> DistributedClient::GetKVAsync(wire::KVGetRequest request) const {
    if(!request.pool().empty() && request.pool()!=impl_->pool)throw std::invalid_argument("KV request belongs to another Pool");
    request.set_pool(impl_->pool);
    co_return co_await impl_->invoke_async([&](const auto& pool){ const auto shard = name_shard(pool,request.has_route_key()?request.route_key():request.key()); request.set_expected_shard_id(shard); return shard; },false,[&](const auto& c){return c.get_kv_async(request);});
}
wire::KVScanResponse DistributedClient::ScanKV(wire::KVScanRequest request) const {return ScanKVAsync(std::move(request)).get();}
async::Task<wire::KVScanResponse> DistributedClient::ScanKVAsync(wire::KVScanRequest request) const {
    if(!request.pool().empty() && request.pool()!=impl_->pool)throw std::invalid_argument("KV scan belongs to another Pool");
    request.set_pool(impl_->pool);
    auto route=[&](const auto& pool){
        if(request.has_route_key()) {
            const auto shard=name_shard(pool,request.route_key());
            if(request.shard_id() && request.shard_id()!=shard)throw std::invalid_argument("group scan targets another Shard");
            request.set_shard_id(shard);
        }
        return request.shard_id();
    };
    co_return co_await impl_->invoke_async(route,false,[&](const auto& c){return c.scan_kv_async(request);});
}
wire::WatchResponse DistributedClient::Watch(wire::WatchRequest request) const { return WatchAsync(std::move(request)).get(); }
async::Task<wire::WatchResponse> DistributedClient::WatchAsync(wire::WatchRequest request) const {
    if (!request.pool().empty() && request.pool()!=impl_->pool) throw std::invalid_argument("coordination request belongs to another Pool");
    request.set_pool(impl_->pool);
    if(request.has_route_key()) {
        const auto shard=co_await ShardForAsync(request.route_key());
        if(request.shard_id() && request.shard_id()!=shard)throw std::invalid_argument("group Watch targets another Shard");
        request.set_shard_id(shard);
    }
    const auto deadline = std::chrono::steady_clock::now()+std::chrono::milliseconds(request.wait_ms());
    for (;;) {
        auto result = co_await impl_->invoke_async([&](const auto&) { return request.shard_id(); }, false, [&](const auto& c) { return c.watch_async(request); });
        if (result.status().code()!=data::OK || result.batches_size() || result.more() || !request.wait_ms() || std::chrono::steady_clock::now()>=deadline) co_return result;
        request.set_from_revision(result.next_revision());
    }
}
wire::LeaseResponse DistributedClient::GrantLease(wire::GrantLeaseRequest request) const { return GrantLeaseAsync(std::move(request)).get(); }
async::Task<wire::LeaseResponse> DistributedClient::GrantLeaseAsync(wire::GrantLeaseRequest request) const {
    if (!request.pool().empty() && request.pool()!=impl_->pool) throw std::invalid_argument("coordination request belongs to another Pool");
    request.set_pool(impl_->pool);
    co_return co_await impl_->invoke_async([&](const auto&) { return request.shard_id(); }, true, [&](const auto& c) { return c.grant_lease_async(request); });
}
wire::LeaseResponse DistributedClient::KeepAlive(wire::LeaseRequest request) const { return KeepAliveAsync(std::move(request)).get(); }
async::Task<wire::LeaseResponse> DistributedClient::KeepAliveAsync(wire::LeaseRequest request) const {
    if (!request.pool().empty() && request.pool()!=impl_->pool) throw std::invalid_argument("coordination request belongs to another Pool");
    request.set_pool(impl_->pool);
    co_return co_await impl_->invoke_async([&](const auto&) { return request.shard_id(); }, false, [&](const auto& c) { return c.keep_alive_async(request); });
}
wire::LeaseResponse DistributedClient::RevokeLease(wire::LeaseRequest request) const { return RevokeLeaseAsync(std::move(request)).get(); }
async::Task<wire::LeaseResponse> DistributedClient::RevokeLeaseAsync(wire::LeaseRequest request) const {
    if (!request.pool().empty() && request.pool()!=impl_->pool) throw std::invalid_argument("coordination request belongs to another Pool");
    request.set_pool(impl_->pool);
    co_return co_await impl_->invoke_async([&](const auto&) { return request.shard_id(); }, true, [&](const auto& c) { return c.revoke_lease_async(request); });
}
wire::NotifyResponse DistributedClient::BeginNotify(wire::BeginNotifyRequest request) const { return BeginNotifyAsync(std::move(request)).get(); }
async::Task<wire::NotifyResponse> DistributedClient::BeginNotifyAsync(wire::BeginNotifyRequest request) const {
    if (!request.pool().empty() && request.pool()!=impl_->pool) throw std::invalid_argument("coordination request belongs to another Pool");
    request.set_pool(impl_->pool);
    co_return co_await impl_->invoke_async([&](const auto&) { return request.shard_id(); }, true, [&](const auto& c) { return c.begin_notify_async(request); });
}
wire::NotifyResponse DistributedClient::AckNotify(wire::AckNotifyRequest request) const { return AckNotifyAsync(std::move(request)).get(); }
async::Task<wire::NotifyResponse> DistributedClient::AckNotifyAsync(wire::AckNotifyRequest request) const {
    if (!request.pool().empty() && request.pool()!=impl_->pool) throw std::invalid_argument("coordination request belongs to another Pool");
    request.set_pool(impl_->pool);
    if (!request.lease().pool().empty() && request.lease().pool()!=impl_->pool) throw std::invalid_argument("ACK lease belongs to another Pool");
    request.mutable_lease()->set_pool(impl_->pool);
    co_return co_await impl_->invoke_async([&](const auto&) { return request.shard_id(); }, true, [&](const auto& c) { return c.ack_notify_async(request); });
}
wire::NotifyResponse DistributedClient::GetNotify(wire::GetNotifyRequest request) const { return GetNotifyAsync(std::move(request)).get(); }
async::Task<wire::NotifyResponse> DistributedClient::GetNotifyAsync(wire::GetNotifyRequest request) const {
    if (!request.pool().empty() && request.pool()!=impl_->pool) throw std::invalid_argument("coordination request belongs to another Pool");
    request.set_pool(impl_->pool);
    co_return co_await impl_->invoke_async([&](const auto&) { return request.shard_id(); }, false, [&](const auto& c) { return c.get_notify_async(request); });
}
wire::KVScanResponse DistributedClient::ScanCoordination(wire::KVScanRequest request) const { return ScanCoordinationAsync(std::move(request)).get(); }
async::Task<wire::KVScanResponse> DistributedClient::ScanCoordinationAsync(wire::KVScanRequest request) const {
    if (!request.pool().empty() && request.pool()!=impl_->pool) throw std::invalid_argument("coordination Scan belongs to another Pool");
    request.set_pool(impl_->pool);
    co_return co_await impl_->invoke_async([&](const auto&) { return request.shard_id(); }, false, [&](const auto& c) { return c.scan_kv_async(request); });
}

}
