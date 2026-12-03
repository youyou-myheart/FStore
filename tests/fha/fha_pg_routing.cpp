#include "fha/fha_routing.hpp"
#include "fha/fha_instance.hpp"
#include "support/unit.hpp"
#include <brpc/server.h>
#include <butil/endpoint.h>
#include <algorithm>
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
std::string in_pg(std::string base, unsigned pg) { for (unsigned i = 0; i < 100000; ++i) { auto id = base + std::to_string(i); if (metaspace::pg(id) == pg) return id; } throw std::runtime_error("id search"); }
void fence_restart() {
    Directory d; const auto pg = metaspace::pg("journal");
    const auto other = in_pg("other", pg);
    {
        FileReplica f(d.path, true); f.create_journal("journal", 8192); f.write("journal", 0, "FJM1-test");
        f.fence_pg(pg, 0, 7, 4);
        f.access("journal", 0, true, [&] { f.write("journal", 9, "tail"); });
        unit::expect<Conflict>([&] { f.access(other, 0, true, [&] { f.create_journal(other, 8192); }, true); });
        f.fence_pg(pg, 0, 7, 1);
        unit::expect<Conflict>([&] { f.fence_pg(pg, 0, 7, 4); });
    }
    {
        FileReplica f(d.path, true); unit::check(f.pg_state(pg).mode == 1, "fence lost after restart");
        unit::expect<Conflict>([&] { f.access("journal", 0, true, [] {}); });
        unit::expect<Conflict>([&] { f.recovery_access("journal", 6, [] {}); });
        f.recovery_access("journal", 7, [&] { f.seal_journal("journal"); });
        f.fence_pg(pg, 0, 7, 0); unit::check(f.pg_state(pg).epoch == 7, "activation did not bump epoch");
        unit::expect<Conflict>([&] { f.access("journal", 0, false, [] {}); });
        f.access("journal", 7, false, [&] { unit::check(f.head("journal").sealed, "sealed data lost"); });
        unit::expect<Conflict>([&] { f.fence_pg(pg, 7, 7, 1); });
    }
}
void epoch_and_discovery_quorum() {
    Directory d; std::vector<std::unique_ptr<Peer>> nodes;
    for (unsigned i = 0; i < 5; ++i) nodes.push_back(std::make_unique<Peer>(d.path / std::to_string(i)));
    std::array<std::string, 5> seeds; for (unsigned i = 0; i < 5; ++i) seeds[i] = nodes[i]->endpoint;
    const std::vector<std::string> endpoints(seeds.begin(), seeds.end());
    RoutedStorage storage(seeds, 100); std::vector<std::shared_ptr<Replica>> writers;
    const std::string id = "pinned-journal"; const auto pg = metaspace::pg(id);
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
void moved_root_restart() {
    Directory d; std::vector<std::unique_ptr<Peer>> nodes;
    for (unsigned i = 0; i < 6; ++i) nodes.push_back(std::make_unique<Peer>(d.path / std::to_string(i)));
    std::array<std::string, 5> seeds; for (unsigned i = 0; i < 5; ++i) seeds[i] = nodes[i]->endpoint;
    RoutedStorage storage(seeds, 100);
    auto assemble = [&](RoutedStorage& routed, const std::string& name) {
        std::vector<std::shared_ptr<Replica>> voters, journals;
        for (unsigned i = 0; i < 5; ++i) { voters.push_back(routed.voter(seeds[i])); journals.push_back(routed.journal(i)); }
        auto instance = std::make_unique<Instance>(voters, "seed-root", name, 65536, std::make_unique<KvFsm>());
        instance->configure_membership(seeds, [&](const std::string& e) { return routed.voter(e); });
        instance->configure_journals(journals); return instance;
    };
    auto leader = assemble(storage, "leader"); leader->bootstrap(); leader->campaign(); leader->propose(encode_set("key", "durable"));
    const auto pg = metaspace::pg("seed-root"); auto next_pg = pg == metaspace::pg_begin ? pg + 1 : pg - 1;
    while (next_pg == pg || next_pg == metaspace::pg(leader->status().manifest_id) || next_pg == metaspace::pg(leader->observe()->log_id))
        next_pg = metaspace::pg_begin + (next_pg - metaspace::pg_begin + 1) % metaspace::pg_count;
    std::array<std::string, 5> fresh = seeds; fresh[4] = nodes[5]->endpoint;
    const std::vector<std::string> destinations(fresh.begin(), fresh.end());
    const std::map<std::string, std::string> moved_member{{seeds[4], fresh[4]}};
    for (unsigned i : {0u, 1u, 2u, 3u, 5u}) {
        auto& f = nodes[i]->service.store(); f.fence_pg(next_pg, 0, 9, i == 5 ? 2 : 1, destinations, moved_member); f.fence_pg(next_pg, 0, 9, 0);
    }
    StorageRoute next{next_pg, 9, false, fresh, moved_member}; storage.update({next});
    MembershipChange change{"replace-E", 1, "seed-root", in_pg("new-root", next_pg), leader->status().manifest_id, seeds, fresh, 16};
    leader->change_member(change); leader->propose(encode_set("after", "retained"));
    std::vector<View> history; for (unsigned i = 0; i < 4; ++i) history.push_back(nodes[i]->service.store().read("seed-root"));
    const auto archived = terminal_root_archive("seed-root", history); validate_terminal_root("seed-root", archived);
    unit::expect<Conflict>([&] { terminal_root_archive(change.new_root, {nodes[0]->service.store().read(change.new_root)}); });
    unit::expect<Corrupt>([&] { validate_terminal_root("wrong-root", archived); });
    for (unsigned i : {0u, 1u, 2u, 3u, 5u}) {
        auto& f = nodes[i]->service.store(); f.fence_pg(pg, 0, 11, i == 5 ? 2 : 1, destinations, moved_member);
        f.recovery_access("seed-root", 11, [&] { f.install_terminal("seed-root", archived.capacity, archived.data); });
        f.fence_pg(pg, 0, 11, 0);
    }
    StorageRoute moved{pg, 11, false, fresh, {{seeds[4], fresh[4]}}}; storage.update({moved});
    // Only C,D,F remain: the old physical membership has TWO copies, while
    // its current PG has THREE immutable archives. A and B are really stopped.
    nodes[0]->stop(); nodes[1]->stop(); nodes[4]->stop();
    // Journals need their independent PGs repaired as well. Move their closed
    // logical streams to F and route those PGs without changing Paxos voters.
    leader.reset();
    RoutedStorage restarted(seeds, 100); // Deliberately keep obsolete bootstrap routes.
    std::vector<StorageRoute> routes;
    for (unsigned j = metaspace::pg_begin; j < global_pg_count; ++j) {
        // C contains this test's complete journal streams; copy only journals.
        for (const auto& [id, h] : nodes[2]->service.store().journals(j, "", 1000)) {
            nodes[2]->service.store().seal_journal(id);
            auto value = nodes[2]->service.store().journal_snapshot(id);
            for (unsigned n : {3u, 5u}) {
                try { nodes[n]->service.store().seal_journal(id); } catch (const NotFound&) {}
                nodes[n]->service.store().install_journal(id, value.capacity, value.data);
            }
        }
        if (j != pg && j != next_pg) routes.push_back({j, 0, false, fresh, {}});
    }
    restarted.update(routes);
    auto follower = assemble(restarted, "restarted");
    unsigned refreshes = 0;
    for (;;) { try { follower->catch_up(); break; } catch (const RouteChanged&) { if (++refreshes > 8) throw; } }
    unit::check(refreshes >= 2, "stale bootstrap did not discover both moved Root PGs");
    unit::check(follower->get("key") == "durable" && follower->get("after") == "retained", "restart through moved root lost data");
    unit::check(follower->status().root_id == change.new_root, "did not follow archived Root redirect");
    unit::expect<Conflict>([&] { restarted.voter(seeds[4])->write("seed-root", archived.data.size(), "bad"); });
}
}
int main() { return unit::run({{"persistent metadata PG fencing", fence_restart}, {"epoch pin and route-discovery quorum", epoch_and_discovery_quorum}, {"moved old Root discovers new Root after restart", moved_root_restart}}); }
