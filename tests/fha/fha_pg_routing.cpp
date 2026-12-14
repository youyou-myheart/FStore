#include "support/chunk_ids.hpp"
#include "fha/fha_routing.hpp"
#include "fha/fha_instance.hpp"
#include "support/unit.hpp"
#include <brpc/server.h>
#include <butil/endpoint.h>
#include <algorithm>
#include <atomic>
#include <mutex>
#include <unistd.h>
using namespace chunkstore;
using namespace chunkstore::fha;
namespace {
struct Directory {
    std::filesystem::path path;
    Directory() { char n[] = "/tmp/fha-routing-XXXXXX"; if (!mkdtemp(n)) throw std::runtime_error("mkdtemp"); path = n; }
    ~Directory() { std::filesystem::remove_all(path); }
};
struct Peer {
    MetaService service; brpc::Server server; std::string endpoint;
    explicit Peer(const std::filesystem::path& p) : service(p) {
        unit::check(!server.AddService(&service, brpc::SERVER_DOESNT_OWN_SERVICE) && !server.Start("127.0.0.1:0", nullptr), "server start");
        endpoint = butil::endpoint2str(server.listen_address()).c_str();
    }
    void stop() { server.Stop(0); server.Join(); }
    ~Peer() { stop(); }
};
std::string in_pg(std::string base, unsigned pg) { for (unsigned i = 0; i < 100000; ++i) { auto id = test::part(base, i); if (metaspace::pg(id) == pg) return id; } throw std::runtime_error("id search"); }
void fence_restart() {
    Directory d; const auto pg = metaspace::pg(test::part("journal"));
    const auto other = in_pg("other", pg);
    {
        FileReplica f(d.path, true); f.create_journal(test::part("journal"), 8192); f.write(test::part("journal"), 0, "FJM1-test");
        f.fence_pg(pg, 0, 7, 4);
        f.access(test::part("journal"), 0, true, [&] { f.write(test::part("journal"), 9, "tail"); });
        unit::expect<Conflict>([&] { f.access(other, 0, true, [&] { f.create_journal(other, 8192); }, true); });
        f.fence_pg(pg, 0, 7, 1);
        unit::expect<Conflict>([&] { f.fence_pg(pg, 0, 7, 4); });
    }
    {
        FileReplica f(d.path, true); unit::check(f.pg_state(pg).mode == 1, "fence lost after restart");
        unit::expect<Conflict>([&] { f.access(test::part("journal"), 0, true, [] {}); });
        unit::expect<Conflict>([&] { f.recovery_access(test::part("journal"), 6, [] {}); });
        f.recovery_access(test::part("journal"), 7, [&] { f.seal_journal(test::part("journal")); });
        f.fence_pg(pg, 0, 7, 0); unit::check(f.pg_state(pg).epoch == 7, "activation did not bump epoch");
        unit::expect<Conflict>([&] { f.access(test::part("journal"), 0, false, [] {}); });
        f.access(test::part("journal"), 7, false, [&] { unit::check(f.head(test::part("journal")).sealed, "sealed data lost"); });
        unit::expect<Conflict>([&] { f.fence_pg(pg, 7, 7, 1); });
    }
}
void epoch_and_discovery_quorum() {
    Directory d; std::vector<std::unique_ptr<Peer>> nodes;
    for (unsigned i = 0; i < 5; ++i) nodes.push_back(std::make_unique<Peer>(d.path / std::to_string(i)));
    std::array<std::string, 5> seeds; for (unsigned i = 0; i < 5; ++i) seeds[i] = nodes[i]->endpoint;
    const std::vector<std::string> endpoints(seeds.begin(), seeds.end());
    RoutedStorage storage(seeds, 100); std::vector<std::shared_ptr<Replica>> writers;
    const std::string id = test::manifest("pinned-journal"); const auto pg = metaspace::pg(id);
    for (unsigned i = 0; i < 5; ++i) { writers.push_back(storage.journal(i)); writers.back()->create_journal(id, 8192); writers.back()->write(id, 0, "FJM1-data"); }
    for (auto& node : nodes) node->service.store().fence_pg(pg, 0, 19, 1, endpoints);
    std::vector<Peer*> ordered; for (const auto& node : nodes) ordered.push_back(node.get());
    std::sort(ordered.begin(), ordered.end(), [](const auto* a, const auto* b) { return a->endpoint < b->endpoint; });
    for (unsigned i = 0; i < 2; ++i) ordered[i]->service.store().fence_pg(pg, 0, 19, 0);
    RoutedStorage cold(seeds, 100);
    unit::expect<Unavailable>([&] { cold.journal(0)->read(id); });
    unit::check(cold.route(id).epoch == 0, "two route observations formed a false quorum");
    for (unsigned i = 2; i < 5; ++i) ordered[i]->service.store().fence_pg(pg, 0, 19, 0);
    unit::expect<RouteChanged>([&] { cold.journal(0)->read(id); });
    unit::check(cold.route(id).epoch == 19 && cold.route(id).recovering, "discovery granted allocation before config confirmation");
    unit::check(cold.journal(0)->read(id).data == "FJM1-data", "read after route discovery failed");
    const StorageRoute current{pg, 19, false, seeds, {}}; cold.update({current}); storage.update({current});
    unit::check(cold.journal(0)->allocation_allowed(id), "normal config did not enable allocation");
    unit::expect<Conflict>([&] { writers[0]->write(id, 9, "tail"); });
    // Fresh handles prove the rejection was the writer's pinned route, not
    // a sealed file or invalid offset. This is a routing-layer test.
    storage.journal(0)->write(id, 9, "tail");
    auto stale = current; stale.epoch = 0; cold.update({stale});
    unit::check(cold.route(id).epoch == 19, "stale backup rolled route epoch backward");
    auto changed = current; changed.endpoints[0] = "127.0.0.1:1";
    unit::expect<Corrupt>([&] { cold.update({changed}); });
}

void background_snapshot_routes_remain_fixed() {
    Directory d; std::vector<std::unique_ptr<Peer>> nodes;
    std::array<std::string, 5> seeds;
    for (unsigned i = 0; i < 5; ++i) { nodes.push_back(std::make_unique<Peer>(d.path / std::to_string(i))); seeds[i] = nodes.back()->endpoint; }
    RoutedStorage storage(seeds, 1000);
    const std::string id = test::manifest("checkpoint-route"); const auto pg = metaspace::pg(id);
    const auto stale_factory = storage.journal(0)->background_factory();
    const std::vector<std::string> endpoints(seeds.begin(), seeds.end());
    for (auto& node : nodes) { node->service.store().fence_pg(pg, 0, 19, 1, endpoints); node->service.store().fence_pg(pg, 0, 19, 0); }
    storage.update({StorageRoute{pg, 19, false, seeds, {}}});
    const auto current_factory = storage.journal(0)->background_factory();
    std::atomic<bool> checked{false};
    std::thread worker([&] {
        try {
            auto stale = stale_factory();
            // Repeated calls must not learn a new route on just one position.
            for (unsigned i = 0; i < 3; ++i) unit::expect<Conflict>([&] { stale->create_journal(id, 8192); });
            auto current = current_factory(); current->create_journal(id, 8192); current->write(id, 0, "FJM1-current");
            checked = current->read(id).data == "FJM1-current";
        } catch (...) { checked = false; }
    });
    worker.join(); unit::check(checked.load(), "background replicas mixed route epochs or could not retry with fresh configuration");
}

// Hold a real RPC completion at the exact point where an owner can install
// configuration while an operation is suspended. No disk timing assumptions.
struct DelayedRoutePeer {
    struct Service final : public ::fstore::fha::v1::MetaChunkService {
        using ReadRequest = ::fstore::fha::v1::ReadRequest;
        using ReadResponse = ::fstore::fha::v1::ReadResponse;
        using InventoryRequest = ::fstore::fha::v1::InventoryRequest;
        using InventoryResponse = ::fstore::fha::v1::InventoryResponse;
        std::mutex mutex;
        google::protobuf::Closure* held = nullptr;
        bool hold_head = false, conflict = false;
        unsigned hold_inventory = 0, inventories = 0;
        ::fstore::fha::v1::PGState advertised;
        std::atomic<std::uint64_t> read_epoch{0}, head_epoch{0};
        void Read(google::protobuf::RpcController*, const ReadRequest* q, ReadResponse* r, google::protobuf::Closure* done) override {
            {
                std::lock_guard lock(mutex);
                r->mutable_status()->set_code(conflict ? ::fstore::fha::v1::CONFLICT : ::fstore::fha::v1::OK);
                r->set_capacity(8192); r->set_sealed(true); r->set_logical_length(1);
                if (q->head_only()) head_epoch = q->pg_epoch();
                else { read_epoch = q->pg_epoch(); r->set_data("x"); }
                if (hold_head && q->head_only()) { held = done; return; }
            }
            done->Run();
        }
        void Inventory(google::protobuf::RpcController*, const InventoryRequest*, InventoryResponse* r, google::protobuf::Closure* done) override {
            {
                std::lock_guard lock(mutex);
                r->mutable_status()->set_code(::fstore::fha::v1::OK); *r->mutable_state() = advertised;
                if (++inventories == hold_inventory) { held = done; return; }
            }
            done->Run();
        }
        bool waiting() { std::lock_guard lock(mutex); return held; }
        void release() {
            google::protobuf::Closure* done;
            { std::lock_guard lock(mutex); done = std::exchange(held, nullptr); }
            if (done) done->Run();
        }
    } service;
    brpc::Server server;
    std::string endpoint;
    DelayedRoutePeer() {
        unit::check(!server.AddService(&service, brpc::SERVER_DOESNT_OWN_SERVICE) && !server.Start("127.0.0.1:0", nullptr), "route fixture start");
        endpoint = butil::endpoint2str(server.listen_address()).c_str();
    }
    ~DelayedRoutePeer() { service.release(); server.Stop(0); server.Join(); }
    void wait() {
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
        while (!service.waiting() && std::chrono::steady_clock::now() < deadline) { async::poll(); std::this_thread::yield(); }
        unit::check(service.waiting(), "route RPC did not reach gate");
    }
};
void async_route_epoch_is_pinned() {
    DelayedRoutePeer peer;
    { std::lock_guard lock(peer.service.mutex); peer.service.hold_head = true; }
    const std::string id = chunkstore::metaspace::root(1);
    std::array<std::string, 5> seeds{"127.0.0.1:1", "127.0.0.1:2", "127.0.0.1:3", "127.0.0.1:4", "127.0.0.1:5"};
    auto members = seeds; members[4] = peer.endpoint;
    RoutedStorage storage(seeds, 1000);
    StorageRoute current{metaspace::pg(id), 19, false, members, {}}; storage.update({current});
    auto voter = storage.voter(seeds[4]); voter->bind_root(id, seeds);
    auto call = voter->read_async(id);
    peer.wait(); current.epoch = 20; storage.update({current}); peer.service.release();
    unit::check(call.get().data == "x", "archive read failed");
    unit::check(peer.service.head_epoch == 19 && peer.service.read_epoch == 19,
                "archive validation and read mixed route epochs across suspension");
}
void explicit_probe_bypasses_cooldown_and_pins_epoch() {
    DelayedRoutePeer peer;
    { std::lock_guard lock(peer.service.mutex); peer.service.hold_head = true; }
    const std::string id = test::manifest("probe-journal");
    std::array<std::string, 5> members{peer.endpoint, "127.0.0.1:1", "127.0.0.1:2", "127.0.0.1:3", "127.0.0.1:4"};
    RoutedStorage storage(members, 300);
    StorageRoute route{metaspace::pg(id), 19, false, members, {}}; storage.update({route});
    const auto& ordered = storage.route(id).endpoints;
    auto position = storage.journal(std::find(ordered.begin(), ordered.end(), peer.endpoint) - ordered.begin());
    auto timed_out = position->head_async(id); peer.wait();
    unit::expect<Unavailable>([&] { timed_out.get(); }); peer.service.release();
    unit::expect<Unavailable>([&] { position->head_async(id).get(); });
    auto probe = position->probe_head_async(id); peer.wait();
    route.epoch = 20; storage.update({route}); peer.service.release();
    unit::check(probe.get().length == 1 && peer.service.head_epoch == 19,
                "fresh probe failed or mixed route epoch across suspension");
    { std::lock_guard lock(peer.service.mutex); peer.service.hold_head = false; }
    unit::check(position->probe_head_async(id).get().length == 1 && peer.service.head_epoch == 20,
                "next probe did not use current route");
}
void archived_root_probe_bypasses_validation_cooldown() {
    DelayedRoutePeer peer;
    { std::lock_guard lock(peer.service.mutex); peer.service.hold_head = true; }
    const std::string id = chunkstore::metaspace::root(1);
    std::array<std::string, 5> seeds{"127.0.0.1:1", "127.0.0.1:2", "127.0.0.1:3", "127.0.0.1:4", "127.0.0.1:5"};
    auto members = seeds; members[4] = peer.endpoint;
    RoutedStorage storage(seeds, 300);
    StorageRoute route{metaspace::pg(id), 19, false, members, {}}; storage.update({route});
    auto voter = storage.voter(seeds[4]); voter->bind_root(id, seeds);
    auto timed_out = voter->read_async(id); peer.wait();
    unit::expect<Unavailable>([&] { timed_out.get(); }); peer.service.release();
    unit::expect<CoolingDown>([&] { voter->read_async(id).get(); });
    auto probe = voter->probe_read_async(id); peer.wait();
    route.epoch = 20; storage.update({route}); peer.service.release();
    unit::check(probe.get().data == "x" && peer.service.head_epoch == 19 && peer.service.read_epoch == 19,
                "archive probe skipped validation or mixed route epochs");
    { std::lock_guard lock(peer.service.mutex); peer.service.hold_head = false; }
    unit::check(voter->probe_head_async(id).get().length == 1 && peer.service.head_epoch == 20,
                "archive head probe did not follow the next route");
}
void async_discovery_cannot_replace_newer_config() {
    std::vector<std::unique_ptr<DelayedRoutePeer>> peers;
    for (unsigned i = 0; i < 5; ++i) peers.push_back(std::make_unique<DelayedRoutePeer>());
    std::sort(peers.begin(), peers.end(), [](const auto& a, const auto& b) { return a->endpoint < b->endpoint; });
    std::array<std::string, 5> members;
    for (unsigned i = 0; i < 5; ++i) members[i] = peers[i]->endpoint;
    for (const auto& peer : peers) {
        std::lock_guard lock(peer->service.mutex);
        peer->service.conflict = true;
        peer->service.advertised.set_epoch(19); peer->service.advertised.set_token(19);
        for (const auto& endpoint : members) peer->service.advertised.add_endpoints(endpoint);
    }
    for (const std::uint64_t new_epoch : {19u, 20u}) {
        // Pause after the initial candidate was read, before its quorum is counted.
        { std::lock_guard lock(peers[0]->service.mutex); peers[0]->service.hold_inventory = peers[0]->service.inventories + 2; }
        const std::string id = test::manifest("async-discovery");
        RoutedStorage storage(members, 1000);
        auto position = storage.journal(0); auto call = position->read_async(id);
        peers[0]->wait(); storage.update({{metaspace::pg(id), new_epoch, false, members, {}}}); peers[0]->service.release();
        unit::expect<RouteChanged>([&] { call.get(); });
        unit::check(storage.route(id).epoch == new_epoch && !storage.route(id).recovering,
                    "late discovery overwrote a newer or already NORMAL configuration");
    }
}
void moved_root_restart() {
    Directory d; std::vector<std::unique_ptr<Peer>> nodes;
    for (unsigned i = 0; i < 6; ++i) nodes.push_back(std::make_unique<Peer>(d.path / std::to_string(i)));
    std::array<std::string, 5> seeds; for (unsigned i = 0; i < 5; ++i) seeds[i] = nodes[i]->endpoint;
    RoutedStorage storage(seeds, 100);
    auto assemble = [&](RoutedStorage& routed, const std::string& name) {
        std::vector<std::shared_ptr<Replica>> voters, journals;
        for (unsigned i = 0; i < 5; ++i) { voters.push_back(routed.voter(seeds[i])); journals.push_back(routed.journal(i)); }
        auto instance = std::make_unique<Instance>(voters, chunkstore::metaspace::root(1), name, 65536, std::make_unique<KvFsm>());
        instance->configure_membership(seeds, [&](const std::string& e) { return routed.voter(e); });
        instance->configure_journals(journals); return instance;
    };
    auto leader = assemble(storage, "leader"); leader->bootstrap(); leader->campaign(); leader->propose(encode_set("key", "durable"));
    const auto pg = metaspace::pg(chunkstore::metaspace::root(1)); auto next_pg = pg == metaspace::pg_begin ? pg + 1 : pg - 1;
    while (next_pg == pg || next_pg == metaspace::pg(leader->status().manifest_id) || next_pg == metaspace::pg(leader->observe()->log_id))
        next_pg = metaspace::pg_begin + (next_pg - metaspace::pg_begin + 1) % metaspace::pg_count;
    std::array<std::string, 5> fresh = seeds; fresh[4] = nodes[5]->endpoint;
    const std::vector<std::string> destinations(fresh.begin(), fresh.end());
    const std::map<std::string, std::string> moved_member{{seeds[4], fresh[4]}};
    for (unsigned i : {0u, 1u, 2u, 3u, 5u}) {
        auto& f = nodes[i]->service.store(); f.fence_pg(next_pg, 0, 9, i == 5 ? 2 : 1, destinations, moved_member); f.fence_pg(next_pg, 0, 9, 0);
    }
    StorageRoute next{next_pg, 9, false, fresh, moved_member}; storage.update({next});
    MembershipChange change{"replace-E", 1, chunkstore::metaspace::root(1), metaspace::transfer_root(metaspace::root(1), 1, next_pg), leader->status().manifest_id, seeds, fresh, 16};
    leader->change_member(change); leader->propose(encode_set("after", "retained")); leader->heartbeat();
    std::vector<View> history; for (unsigned i = 0; i < 4; ++i) history.push_back(nodes[i]->service.store().read(chunkstore::metaspace::root(1)));
    const auto archived = terminal_root_archive(chunkstore::metaspace::root(1), history); validate_terminal_root(chunkstore::metaspace::root(1), archived);
    unit::expect<Conflict>([&] { terminal_root_archive(change.new_root, {nodes[0]->service.store().read(change.new_root)}); });
    unit::expect<Corrupt>([&] { validate_terminal_root("wrong-root", archived); });
    for (unsigned i : {0u, 1u, 2u, 3u, 5u}) {
        auto& f = nodes[i]->service.store(); f.fence_pg(pg, 0, 11, i == 5 ? 2 : 1, destinations, moved_member);
        f.recovery_access(chunkstore::metaspace::root(1), 11, [&] { f.install_terminal(chunkstore::metaspace::root(1), archived.capacity, archived.data); });
        f.fence_pg(pg, 0, 11, 0);
    }
    StorageRoute moved{pg, 11, false, fresh, {{seeds[4], fresh[4]}}}; storage.update({moved});
    // Repair the independent journal PGs BEFORE stopping three old positions.
    // Quorum acknowledgement does not imply that a fixed position C has the
    // longest stream. Seal and compare the available prefixes, then repair
    // C,D,F; otherwise this fixture itself can discard acknowledged history.
    leader.reset();
    std::vector<StorageRoute> routes;
    for (unsigned j = metaspace::pg_begin; j < global_pg_count; ++j) {
        std::map<std::string, View> streams;
        for (const auto& node : nodes) {
            for (const auto& [id, h] : node->service.store().journals(j, "", 1000)) {
                node->service.store().seal_journal(id);
                auto value = node->service.store().journal_snapshot(id);
                auto [it, inserted] = streams.try_emplace(id, value);
                if (!inserted) {
                    auto& longest = it->second;
                    unit::check(value.capacity == longest.capacity, "journal capacities diverged");
                    if (value.data.size() > longest.data.size()) {
                        unit::check(value.data.starts_with(longest.data), "journal histories diverged");
                        longest = std::move(value);
                    } else unit::check(longest.data.starts_with(value.data), "journal histories diverged");
                }
            }
        }
        for (const auto& [id, value] : streams)
            for (unsigned n : {2u, 3u, 5u}) nodes[n]->service.store().install_journal(id, value.capacity, value.data);
        if (j != pg && j != next_pg) routes.push_back({j, 0, false, fresh, {}});
    }
    // Only C,D,F remain: old physical membership has TWO copies, while its
    // current PG has THREE immutable archives and repaired journal streams.
    nodes[0]->stop(); nodes[1]->stop(); nodes[4]->stop();
    RoutedStorage restarted(seeds, 100); // Deliberately keep obsolete bootstrap routes.
    restarted.update(routes);
    auto follower = assemble(restarted, "restarted");
    unsigned refreshes = 0;
    for (;;) { try { follower->catch_up(); break; } catch (const RouteChanged&) { if (++refreshes > 8) throw; } }
    unit::check(refreshes >= 2, "stale bootstrap did not discover both moved Root PGs");
    unit::check(follower->get("key") == "durable" && follower->get("after") == "retained", "restart through moved root lost data");
    unit::check(follower->status().root_id == change.new_root, "did not follow archived Root redirect");
    unit::expect<Conflict>([&] { restarted.voter(seeds[4])->write(chunkstore::metaspace::root(1), archived.data.size(), "bad"); });
}
}
int main() { return unit::run({{"background snapshot routes stay fixed", background_snapshot_routes_remain_fixed}, {"persistent metadata PG fencing", fence_restart}, {"epoch pin and route-discovery quorum", epoch_and_discovery_quorum}, {"async route pins epoch across validation", async_route_epoch_is_pinned}, {"explicit recovery probe and epoch", explicit_probe_bypasses_cooldown_and_pins_epoch}, {"archived root recovery probe and epoch", archived_root_probe_bypasses_validation_cooldown}, {"late async discovery preserves newer config", async_discovery_cannot_replace_newer_config}, {"moved old Root discovers new Root after restart", moved_root_restart}}); }
