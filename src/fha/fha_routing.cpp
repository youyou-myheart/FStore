#include "fha/fha_routing.hpp"
#include "common/rpc/async_rpc.hpp"
#include <algorithm>
#include <set>
#include <brpc/channel.h>
#include <brpc/controller.h>

namespace chunkstore::fha {
class RoutedStorage::Position final : public Replica {
    std::shared_ptr<RoutedStorage> lifetime_; // Background clone owns its route/channel cache.
    RoutedStorage& owner_;
    unsigned position_;
    std::string voter_;
    std::array<std::string, 5> group_{};
    struct Pin { std::uint64_t epoch; std::string endpoint; };
    std::map<std::string, Pin> writes_;
    std::shared_ptr<RpcReplica> resolve(const std::string& id, bool mutation) { return resolve_async(id, mutation).get(); }
    async::Task<std::shared_ptr<RpcReplica>> resolve_async(std::string id, bool mutation, bool probe = false) {
        const auto& route = owner_.route(id);
        // An owner can install new routes while this coroutine is suspended.
        // Keep the endpoint and epoch from the same resolution throughout.
        const auto epoch = route.epoch;
        std::string endpoint;
        if (voter_.empty()) endpoint = route.endpoints.at(position_);
        else {
            endpoint = voter_;
            if (std::find(route.endpoints.begin(), route.endpoints.end(), endpoint) == route.endpoints.end()) {
                // Archived roots are identical on all current PG positions.
                // Match retained identities first, then bijectively assign the
                // missing identities to spare positions. Endpoint reuse must
                // never count one physical FServer as two quorum responses.
                std::vector<std::string> missing, spare;
                for (const auto& member : group_) if (std::find(route.endpoints.begin(), route.endpoints.end(), member) == route.endpoints.end()) missing.push_back(member);
                for (const auto& member : route.endpoints) if (std::find(group_.begin(), group_.end(), member) == group_.end()) spare.push_back(member);
                std::sort(missing.begin(), missing.end()); std::sort(spare.begin(), spare.end());
                const auto found = std::find(missing.begin(), missing.end(), voter_);
                if (missing.size() != spare.size() || found == missing.end()) throw Conflict("Paxos routing requires bound membership identities");
                endpoint = spare.at(found - missing.begin());
                if (!mutation) {
                    auto transport = owner_.transport(endpoint, epoch);
                    const auto head = co_await (probe ? transport->probe_head_async(id) : transport->head_async(id));
                    if (!head.sealed) throw Conflict("only terminal Paxos archives may follow PG replacement positions");
                }
            }
            if (mutation && endpoint != voter_) throw Conflict("relocated Root is read-only; voting requires ChangeMember");
        }
        if (mutation) {
            const auto [it, added] = writes_.emplace(id, Pin{epoch, endpoint});
            if (!added && (it->second.epoch != epoch || it->second.endpoint != endpoint))
                throw Conflict("Chunk writer pinned an older PG route");
        }
        co_return owner_.transport(endpoint, epoch);
    }
public:
    Position(RoutedStorage& o, unsigned p, std::string v = {}) : owner_(o), position_(p), voter_(std::move(v)) {}
    BackgroundFactory background_factory() const override {
        std::vector<StorageRoute> routes(owner_.routes_.begin(), owner_.routes_.end());
        return [routes = std::move(routes), timeout = owner_.timeout_, options = owner_.options_,
                position = position_, voter = voter_, group = group_]() -> std::shared_ptr<Replica> {
            auto storage = std::make_shared<RoutedStorage>(routes.front().endpoints, timeout, options);
            storage->update(routes); storage->fixed_routes_ = true;
            auto peer = std::make_shared<Position>(*storage, position, voter);
            peer->group_ = group; peer->lifetime_ = std::move(storage); return peer;
        };
    }
    void bind_root(const std::string&, const std::array<std::string, 5>& group) override { group_ = group; }
    bool uniform_placement() const override { return false; }
    bool allocation_allowed(const std::string& id) const override { return !owner_.route(id).recovering; }
    void create(const std::string& id, std::uint64_t n) override { create_async(id, n).get(); }
    void create_journal(const std::string& id, std::uint64_t n) override { create_journal_async(id, n).get(); }
    void create_paxos(const std::string& id, std::uint64_t n) override { create_paxos_async(id, n).get(); }
    View read(const std::string& id) override { return read_async(id).get(); }
    Head head(const std::string& id) override { return head_async(id).get(); }
    RangeView read_range(const std::string& id, std::uint64_t offset, std::uint64_t length) override { return read_range_async(id, offset, length).get(); }
    template<class Call>
    auto invoke_async(std::string id, bool mutation, Call call, const char* read_error = nullptr, bool probe = false)
        -> decltype(call(std::declval<RpcReplica&>())) {
        std::exception_ptr error;
        try { auto transport = co_await resolve_async(id, mutation, probe); co_return co_await call(*transport); }
        catch (const Conflict&) { error = std::current_exception(); }
        co_await owner_.refresh_async(id);
        if (read_error) throw Unavailable(read_error);
        std::rethrow_exception(error);
    }
    async::Task<void> create_async(std::string id, std::uint64_t n) override { return create_journal_async(std::move(id), n); }
    async::Task<void> create_journal_async(std::string id, std::uint64_t n) override {
        if (!allocation_allowed(id)) throw Conflict("metadata PG is draining");
        co_await invoke_async(id, true, [&](auto& transport) { return transport.create_journal_async(id, n); });
    }
    async::Task<void> create_paxos_async(std::string id, std::uint64_t n) override {
        std::optional<Head> view;
        try { view = co_await head_async(id); } catch (const NotFound&) {}
        if (view && view->sealed) { if (view->capacity != n) throw Conflict("Root capacity differs"); co_return; }
        if (!view && !allocation_allowed(id)) throw Conflict("Paxos destination PG is draining");
        co_await invoke_async(id, true, [&](auto& transport) { return transport.create_paxos_async(id, n); });
    }
    async::Task<View> read_async(std::string id) override {
        co_return co_await invoke_async(id, false, [&](auto& transport) { return transport.read_async(id); }, "metadata read position has a stale or fenced PG epoch");
    }
    async::Task<Head> head_async(std::string id) override {
        co_return co_await invoke_async(id, false, [&](auto& transport) { return transport.head_async(id); }, "metadata head position has a stale or fenced PG epoch");
    }
    async::Task<Head> probe_head_async(std::string id) override {
        co_return co_await invoke_async(id, false, [&](auto& transport) { return transport.probe_head_async(id); }, "metadata probe position has a stale or fenced PG epoch", true);
    }
    async::Task<View> probe_read_async(std::string id) override {
        co_return co_await invoke_async(id, false, [&](auto& transport) { return transport.probe_read_async(id); }, "metadata snapshot probe position has a stale or fenced PG epoch", true);
    }
    async::Task<RangeView> read_range_async(std::string id, std::uint64_t offset, std::uint64_t length) override {
        co_return co_await invoke_async(id, false, [&](auto& transport) { return transport.read_range_async(id, offset, length); }, "metadata range position has a stale PG epoch");
    }
    class RoutedWrite final : public PendingWrite {
        Position& position_; std::string id_; std::shared_ptr<RpcReplica> transport_;
        std::unique_ptr<PendingWrite> request_;
    public:
        RoutedWrite(Position& position, std::string id, std::shared_ptr<RpcReplica> transport,
                    std::uint64_t offset, std::string_view data, bool seal, CompletionSignal& signal, bool ordered = false, bool checkpoint = false)
            : position_(position), id_(std::move(id)), transport_(std::move(transport)),
              request_(checkpoint ? transport_->begin_checkpoint_write(id_, offset, data, signal)
                         : ordered ? transport_->begin_append(id_, offset, data, signal)
                               : transport_->begin_write(id_, offset, data, seal, signal)) {}
        bool ready() const override { return request_->ready(); }
        void finish() override {
            try { request_->finish(); }
            catch (const Conflict&) { position_.owner_.refresh(id_); throw; }
        }
    };
    std::unique_ptr<PendingWrite> begin_write(const std::string& id, std::uint64_t offset,
                                             std::string_view data, bool seal, CompletionSignal& signal) override {
        try { return std::make_unique<RoutedWrite>(*this, id, resolve(id, true), offset, data, seal, signal); }
        catch (const Conflict&) { owner_.refresh(id); throw; }
    }
    std::unique_ptr<PendingWrite> begin_append(const std::string& id, std::uint64_t offset,
                                              std::string_view data, CompletionSignal& signal) override {
        try { return std::make_unique<RoutedWrite>(*this, id, resolve(id, true), offset, data, false, signal, true); }
        catch (const Conflict&) { owner_.refresh(id); throw; }
    }
    std::unique_ptr<PendingWrite> begin_checkpoint_write(const std::string& id, std::uint64_t offset,
                                                       std::string_view data, CompletionSignal& signal) override {
        try { return std::make_unique<RoutedWrite>(*this, id, resolve(id, true), offset, data, false, signal, false, true); }
        catch (const Conflict&) { owner_.refresh(id); throw; }
    }
    void retire_journal(const std::string& id) override { retire_journal_async(id).get(); }
    void write(const std::string& id, std::uint64_t offset, std::string_view bytes, bool seal) override { write_async(id, offset, std::string(bytes), seal).get(); }
    async::Task<void> retire_journal_async(std::string id) override {
        co_await invoke_async(id, false, [&](auto& transport) { return transport.retire_journal_async(id); });
    }
    async::Task<void> write_async(std::string id, std::uint64_t offset, std::string bytes, bool seal) override {
        co_await invoke_async(id, true, [&](auto& transport) { return transport.write_async(id, offset, bytes, seal); });
    }

};
RoutedStorage::RoutedStorage(std::array<std::string, 5> seeds, int timeout, RpcReplicaOptions options) : timeout_(timeout), options_(options) {
    if (std::set<std::string>(seeds.begin(), seeds.end()).size() != 5) throw std::invalid_argument("duplicate storage seed");
    std::sort(seeds.begin(), seeds.end());
    for (unsigned i = 0; i < routes_.size(); ++i) routes_[i] = {metaspace::pg_begin + i, 0, false, seeds, {}};
}
void RoutedStorage::update(const std::vector<StorageRoute>& routes) {
    auto next = routes_;
    std::set<std::uint32_t> seen;
    for (auto route : routes) {
        std::sort(route.endpoints.begin(), route.endpoints.end());
        if (!metaspace::contains(route.pg) || !seen.insert(route.pg).second ||
            std::set<std::string>(route.endpoints.begin(), route.endpoints.end()).size() != 5 ||
            std::any_of(route.endpoints.begin(), route.endpoints.end(), [](const auto& e) { return e.empty(); }))
            throw Corrupt("invalid metadata PG route");
        const auto& old = routes_.at(route.pg - metaspace::pg_begin);
        if (route.epoch < old.epoch) {
            // A cold-start routing backup may lag a quorum-confirmed ACTIVE
            // storage route. Never roll its physical addressing backward.
            continue;
        }
        if (route.epoch == old.epoch && route.epoch && route.endpoints != old.endpoints) throw Corrupt("PG positions changed without epoch");
        next.at(route.pg - metaspace::pg_begin) = route;
    }
    routes_.swap(next);
}
std::shared_ptr<Replica> RoutedStorage::journal(unsigned p) { if (p >= 5) throw std::invalid_argument("invalid position"); return std::make_shared<Position>(*this, p); }
std::shared_ptr<Replica> RoutedStorage::voter(const std::string& id) { return std::make_shared<Position>(*this, 0, id); }
const StorageRoute& RoutedStorage::route(const std::string& id) const { return routes_.at(metaspace::pg(id) - metaspace::pg_begin); }
const StorageRoute& RoutedStorage::destination(std::uint32_t avoid) const {
    const StorageRoute* best = nullptr;
    for (const auto& route : routes_) if (route.pg != avoid && !route.recovering && (!best || route.epoch > best->epoch)) best = &route;
    if (!best) throw Unavailable("no normal metadata PG for relocation");
    return *best;
}
std::string RoutedStorage::allocate_root(std::string prefix, std::uint32_t pg) const {
    for (unsigned i = 0; i < 100000; ++i) { auto id = prefix + "-" + std::to_string(i); if (metaspace::pg(id) == pg) return id; }
    throw Unavailable("cannot allocate Root in requested PG");
}
void RoutedStorage::refresh(const std::string& id) { refresh_async(id).get(); }
async::Task<void> RoutedStorage::refresh_async(std::string id) {
    // All five background positions were captured in one owner turn. Let a
    // stale epoch fail this checkpoint, rather than independently refreshing
    // positions and potentially counting one physical endpoint twice.
    if (fixed_routes_) co_return;
    namespace wire = ::fstore::fha::v1;
    auto& current = routes_.at(metaspace::pg(id) - metaspace::pg_begin);
    const auto sources = current.endpoints;
    auto query = [&](std::string endpoint) -> async::Task<std::optional<wire::PGState>> {
        brpc::Channel channel; brpc::ChannelOptions options; options.protocol = brpc::PROTOCOL_BAIDU_STD;
        options.connection_type = brpc::CONNECTION_TYPE_SINGLE; options.max_retry = 0;
        options.timeout_ms = timeout_; options.connect_timeout_ms = timeout_;
        if (channel.Init(endpoint.c_str(), &options)) co_return std::nullopt;
        wire::MetaChunkService_Stub stub(&channel); brpc::Controller call; wire::InventoryRequest q; wire::InventoryResponse r;
        q.set_pg_id(current.pg); q.set_limit(1);
        co_await async::rpc(call, [&](google::protobuf::Closure* done) { stub.Inventory(&call, &q, &r, done); });
        if (call.Failed() || !r.has_status() || r.status().code() != wire::OK || !r.has_state()) co_return std::nullopt;
        co_return r.state();
    };
    for (const auto& endpoint : sources) {
        auto candidate = co_await query(endpoint);
        if (!candidate || candidate->token() <= current.epoch || candidate->endpoints_size() != 5 ||
            std::set<std::string>(candidate->endpoints().begin(), candidate->endpoints().end()).size() != 5) continue;
        // A retained/retired source can advertise the destination before or
        // after activation; only three ACTIVE destination confirmations count.
        candidate->set_epoch(candidate->token()); candidate->set_mode(0);
        unsigned votes = 0;
        for (const auto& member : candidate->endpoints()) {
            const auto confirmed = co_await query(member);
            if (confirmed && confirmed->SerializeAsString() == candidate->SerializeAsString()) ++votes;
        }
        if (votes < 3) continue;
        // The confirmations may have completed after configuration installed
        // a newer epoch, or NORMAL on this epoch. Never roll either back.
        if (candidate->epoch() <= current.epoch)
            throw RouteChanged("metadata PG configuration advanced during discovery; retry the entire FHA operation");
        StorageRoute recovered; recovered.pg = current.pg; recovered.epoch = candidate->epoch();
        // Physical discovery does not authorize new allocations before the
        // replicated configuration image confirms NORMAL on this epoch.
        recovered.recovering = true;
        std::copy(candidate->endpoints().begin(), candidate->endpoints().end(), recovered.endpoints.begin());
        std::sort(recovered.endpoints.begin(), recovered.endpoints.end());
        for (const auto& alias : candidate->aliases()) {
            if (!recovered.moved.emplace(alias.from(), alias.to()).second ||
                std::find(recovered.endpoints.begin(), recovered.endpoints.end(), alias.to()) == recovered.endpoints.end())
                throw Corrupt("invalid PG forwarding chain");
        }
        current = std::move(recovered);
        throw RouteChanged("metadata PG route refreshed; retry the entire FHA operation");
    }
}
std::shared_ptr<RpcReplica> RoutedStorage::transport(const std::string& endpoint, std::uint64_t epoch) {
    auto& peer = channels_[{endpoint, epoch}]; if (!peer) peer = std::make_shared<RpcReplica>(endpoint, timeout_, epoch, options_); return peer;
}
}
