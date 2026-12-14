#include "support/fmaster_fixture.hpp"
#include "common/chunk_id.hpp"
#include "support/unit.hpp"
#include <map>
#include <set>
#include <unistd.h>

using namespace fmaster_test;
using unit::check;
namespace {
struct Fixture {
    std::filesystem::path path;
    std::unique_ptr<master::Store> store;
    Fixture() {
        char name[] = "/tmp/fpicker-plan-XXXXXX"; if (!::mkdtemp(name)) throw std::runtime_error("mkdtemp"); path = name;
        store = std::make_unique<master::Store>(path, std::filesystem::path{}, std::chrono::hours(1));
        for (unsigned n = 1; n <= 5; ++n) node(*store, n, "a");
        auto r = creation("data", wire::PlacementPolicy::SINGLE_DATACENTER); r.set_initial_pg_count(37);
        wire::SpaceResponse response; store->create_space(r, response);
    }
    ~Fixture() { store.reset(); std::filesystem::remove_all(path); }
    wire::CreateBlobResponse create(unsigned seq, unsigned count = 1) {
        wire::CreateBlobResponse r; store->plan_blob("data", seq, count, r, master::PGSelection::Balanced); return r;
    }
};
void mixed_sizes_and_continuation() {
    Fixture f; std::map<unsigned, unsigned> counts; std::set<std::string> ids;
    auto record = [&](const auto& routes) {
        for (const auto& r : routes) { check(ids.insert(r.chunk_id()).second, "reused Chunk ID");
            check(chunkstore::ChunkId::parse(r.chunk_id()).pg() == r.pg().id(), "ID/PG mismatch"); ++counts[r.pg().id()]; }
    };
    for (unsigned seq = 1; seq <= 100; ++seq) {
        auto first = f.create(seq, seq % 11 + 1); record(first.chunks());
        check(chunkstore::hash_index56(chunkstore::ChunkId::parse(first.chunks(0).chunk_id()).index) == first.blob().start_cursor(), "first ID and Blob start disagree");
        wire::AllocateChunksRequest request; request.set_name("data"); request.set_seq_id(seq); request.set_start_cursor(first.next_cursor()); request.set_count(seq % 7 + 1);
        wire::AllocateChunksResponse more; f.store->plan_blob_chunks(request, first.blob().space_id(), more, master::PGSelection::Balanced); record(more.chunks());
        check(chunkstore::hash_index56(chunkstore::ChunkId::parse(more.chunks(0).chunk_id()).index) >= first.next_cursor(), "continuation moved backwards");
    }
    const auto low = ids.size() / 37;
    check(counts.size() == 37, "some PGs unused");
    for (const auto& [pg, n] : counts) { (void)pg; check(n == low || n == low + 1, "mixed batch sizes biased selection"); }
}
void changes_failures_and_partial_tail() {
    Fixture f; const auto first = f.create(1);
    // A failed plan must not advance the transient picker or expose results.
    for (unsigned n = 1; n <= 5; ++n) { wire::SetServerStateRequest r; r.set_id("s" + std::to_string(n)); r.set_disabled(true); f.store->set_server_state(r); }
    wire::CreateBlobResponse response; response.set_revision(991); const auto saved = response.SerializeAsString();
    unit::expect<master::Error>([&] { f.store->plan_blob("data", 2, 3, response, master::PGSelection::Balanced); });
    check(response.SerializeAsString() == saved, "failed plan exposed partial response");
    for (unsigned n = 1; n <= 5; ++n) node(*f.store, n, "a");
    auto unrelated = creation("unrelated", wire::PlacementPolicy::SINGLE_DATACENTER);
    wire::SpaceResponse unrelated_space; f.store->create_space(unrelated, unrelated_space);
    check(f.create(2).chunks(0).pg().id() == (first.chunks(0).pg().id() + 1) % 37, "health/configuration update reset rotation");
    wire::BindPGsRequest change; change.set_name("data"); change.set_start(0); change.set_count(37); wire::SpaceResponse space; f.store->unbind_pgs(change, space);
    change.set_start(7000000); change.set_count(7); f.store->bind_pgs(change, space);
    const auto rebound = f.create(3, 70);
    std::map<unsigned, unsigned> counts; for (const auto& r : rebound.chunks()) ++counts[r.pg().id()];
    check(counts.size() == 7, "changed PG set not picked");
    for (const auto& [pg, n] : counts) check(pg >= 7000000 && pg < 7000007 && n == 10, "stale PG selected after rebind");
    constexpr auto last = static_cast<unsigned>(chunkstore::ChunkId::max_index % chunkstore::global_pg_count);
    change.set_start(7000000); change.set_count(7); f.store->unbind_pgs(change, space);
    change.set_start(last); change.set_count(2); f.store->bind_pgs(change, space);
    wire::AllocateChunksRequest request; request.set_name("data"); request.set_seq_id(9); request.set_start_cursor(chunkstore::ChunkId::max_index); request.set_count(2);
    wire::AllocateChunksResponse result; result.set_revision(88); const auto before = result.SerializeAsString();
    unit::expect<master::Error>([&] { f.store->plan_blob_chunks(request, 0, result, master::PGSelection::Balanced); });
    check(before == result.SerializeAsString(), "exhausted batch exposed partial result");
    request.set_count(1); f.store->plan_blob_chunks(request, 0, result, master::PGSelection::Balanced);
    check(!result.has_next_cursor() && chunkstore::hash_index56(chunkstore::ChunkId::parse(result.chunks(0).chunk_id()).index) == chunkstore::ChunkId::max_index, "last reachable PG skipped");
}
void bounded_cursor() {
    using chunkstore::ChunkId;
    Fixture f;
    wire::BindPGsRequest change; change.set_name("data"); change.set_start(0); change.set_count(37);
    wire::SpaceResponse space; f.store->unbind_pgs(change, space);
    change.set_start(ChunkId::max_index % chunkstore::global_pg_count); change.set_count(1);
    f.store->bind_pgs(change, space);
    wire::AllocateChunksRequest request; request.set_name("data");
    request.set_seq_id(UINT64_MAX); request.set_start_cursor(ChunkId::max_index); request.set_count(2);
    wire::AllocateChunksResponse result; result.set_revision(88); const auto before = result.SerializeAsString();
    const auto plan = [&] { f.store->plan_blob_chunks(request, 0, result, master::PGSelection::Balanced); };
    unit::expect<master::Error>(plan);
    check(before == result.SerializeAsString(), "partial batch exposed");
    request.set_count(1); plan();
    const auto id = ChunkId::parse(result.chunks(0).chunk_id());
    check(!result.has_next_cursor() && id.cursor() == ChunkId::max_index &&
          id.seq_id == UINT64_MAX && id.pg() == change.start(), "last 56-bit cursor lost");
    request.set_start_cursor(ChunkId::max_index + 1); unit::expect<master::Error>(plan);
}
void unhealthy_pgs_are_skipped() {
    Fixture f; std::set<unsigned> usable;
    const auto all = groups(*f.store, "data", 0, 37);
    for (const auto& pg : all.pgs()) {
        bool bad = false; for (const auto& r : pg.replicas()) if (r.server_id() == "s1") bad = true;
        if (!bad) usable.insert(pg.id());
    }
    check(!usable.empty() && usable.size() < 37, "fixture missing unavailable PGs");
    wire::SetServerStateRequest disable; disable.set_id("s1"); disable.set_disabled(true); f.store->set_server_state(disable);
    const auto result = f.create(1, usable.size() * 3);
    std::map<unsigned, unsigned> counts; for (const auto& r : result.chunks()) ++counts[r.pg().id()];
    for (const auto pg : usable) check(counts[pg] == 3, "unhealthy PG blocked or biased healthy allocation");
    check(counts.size() == usable.size(), "unhealthy PG selected");
}
void repair_pgs_are_skipped_after_health_returns() {
    Fixture f; wire::ListResponse topology; f.store->list(topology);
    auto heartbeat = [&](const auto& server) {
        wire::HeartbeatReport r; r.set_server_id(server.id()); r.set_endpoint(server.endpoint());
        r.set_config_revision(topology.topology().revision()); r.set_pg_recovery_capable(true);
        for (const auto& d : server.disks()) { auto* disk = r.add_disks(); disk->set_id(d.id()); disk->set_path(d.path()); disk->set_healthy(true);
            disk->set_total_bytes(1000000); disk->set_free_bytes(900000); disk->set_available_bytes(800000); }
        fmaster_test::admit_writes(r);
        f.store->record_heartbeat(r);
    };
    for (const auto& server : topology.topology().servers()) heartbeat(server);
    const auto& failed = topology.topology().servers(0);
    f.store->record_probe_failure(failed.id(), failed.endpoint(), topology.topology().revision(), "offline");
    wire::ListRecoveriesRequest query; wire::ListRecoveriesResponse jobs; f.store->list_recoveries(query, jobs);
    check(jobs.failures_size() == 1, "no failure recorded");
    f.store->plan_recoveries(jobs.failures(0).since_unix_ms() + 600000);
    f.store->list_recoveries(query, jobs); check(jobs.recoveries_size() > 0, "no PG entered repair");
    heartbeat(failed);
    const auto all = groups(*f.store, "data", 0, 37);
    std::set<unsigned> usable; for (const auto& pg : all.pgs()) if (!pg.recovering()) usable.insert(pg.id());
    check(!usable.empty() && usable.size() < 37, "fixture has no repair/normal mix");
    const auto result = f.create(1, usable.size() * 2);
    std::map<unsigned, unsigned> counts; for (const auto& r : result.chunks()) {
        check(!r.pg().recovering(), "recovered server health bypassed PG repair fence"); ++counts[r.pg().id()];
    }
    check(counts.size() == usable.size(), "normal PGs omitted");
    for (const auto pg : usable) check(counts[pg] == 2, "repair PGs biased usable rotation");
}
}
int main() { return unit::run({{"mixed Blob sizes and continuation", mixed_sizes_and_continuation},
    {"bounded 56-bit cursor", bounded_cursor},
    {"configuration, failures and last cursor", changes_failures_and_partial_tail}, {"skip unavailable PGs", unhealthy_pgs_are_skipped},
    {"skip repair PGs after health returns", repair_pgs_are_skipped_after_health_returns}}); }
