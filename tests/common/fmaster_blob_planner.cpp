#include "support/fmaster_fixture.hpp"
#include "common/chunk_id.hpp"
#include "support/unit.hpp"

#include <cerrno>
#include <fstream>
#include <iterator>
#include <set>
#include <system_error>
#include <unistd.h>

using namespace fmaster_test;
using unit::check;
namespace fs = std::filesystem;
namespace {
struct Directory {
    fs::path path;
    Directory() {
        char pattern[] = "/tmp/fstore-blob-planner-XXXXXX";
        if (!::mkdtemp(pattern)) throw std::runtime_error("mkdtemp failed");
        path = pattern;
    }
    ~Directory() { std::error_code ignored; fs::remove_all(path, ignored); }
};
wire::Space configure(master::Store& store) {
    for (unsigned i = 1; i <= 3; ++i) node(store, i, "a");
    wire::SpaceResponse response;
    store.create_space(creation("logs", wire::PlacementPolicy::SINGLE_DATACENTER), response);
    return response.space();
}
std::string bytes(const fs::path& path) {
    std::ifstream input(path, std::ios::binary);
    if (!input) throw std::runtime_error("cannot read persisted catalog");
    return {std::istreambuf_iterator<char>(input), std::istreambuf_iterator<char>()};
}
wire::CreateBlobResponse plan(const master::Store& store, std::uint64_t sequence, unsigned count = 1,
                              const std::string& space = "logs") {
    wire::CreateBlobResponse result; store.plan_blob(space, sequence, count, result); return result;
}
wire::AllocateChunksRequest continuation(std::uint64_t sequence, std::uint64_t cursor, unsigned count = 1) {
    wire::AllocateChunksRequest request;
    request.set_name("logs"); request.set_seq_id(sequence); request.set_start_cursor(cursor); request.set_count(count);
    return request;
}
wire::LocateChunkRequest location(const std::string& chunk) {
    wire::LocateChunkRequest request; request.set_name("logs"); request.set_chunk_id(chunk); return request;
}
template<class Response, class Operation> void rejected(Response& response, wire::Code code, Operation&& operation) {
    const auto before = response.SerializeAsString();
    check(unit::expect<master::Error>(operation).code() == code, "unexpected planner error code");
    check(response.SerializeAsString() == before, "failed planner changed caller response");
}
void heartbeat(master::Store& store, const std::string& id) {
    wire::ListResponse list; store.list(list, id);
    const auto& server = list.topology().servers(0);
    wire::HeartbeatReport report; report.set_server_id(id); report.set_endpoint(server.endpoint());
    report.set_config_revision(list.topology().revision()); report.set_pg_recovery_capable(true);
    for (const auto& disk : server.disks()) {
        auto* observed = report.add_disks(); observed->set_id(disk.id()); observed->set_path(disk.path()); observed->set_healthy(true);
        observed->set_total_bytes(1000000); observed->set_free_bytes(900000); observed->set_available_bytes(800000);
    }
    fmaster_test::admit_writes(report);
    store.record_heartbeat(report);
}

void plans_zero_and_many_chunks_without_reserving_sequences() {
    Directory root; master::Store store(root.path); const auto space = configure(store);
    const auto catalog = bytes(root.path / "spaces.pb"), topology = bytes(root.path / "topology.pb");
    const auto zero = plan(store, 987654, 0);
    check(zero.blob().seq_id() == 987654 && zero.blob().space_id() == space.id() && zero.blob().space_name() == "logs" &&
          zero.blob().spec().SerializeAsString() == space.spec().SerializeAsString(), "planned Blob lacks stable Space identity");
    check(zero.chunks().empty() && zero.blob().chunk_count() == 0 && zero.blob().revision() == 1 &&
          zero.has_next_cursor() && zero.next_cursor() == zero.blob().start_cursor() &&
          zero.blob().has_next_cursor() && zero.blob().next_cursor() == zero.next_cursor(), "zero-chunk plan lost initial cursor");
    const auto many = plan(store, 987654, 1024);
    check(many.chunks_size() == 1024 && many.blob().chunk_count() == 1024 && many.blob().start_cursor() == zero.blob().start_cursor(),
          "preallocation changed Blob identity or initial cursor");
    check(many.has_next_cursor() && many.blob().next_cursor() == many.next_cursor(), "planned Blob continuation differs from route continuation");
    std::set<std::string> ids;
    for (const auto& route : many.chunks()) {
        const auto id = chunkstore::ChunkId::parse(route.chunk_id());
        check(id.seq_id == 987654 && id.space_id == space.id() && id.pg() == route.pg().id() &&
              route.pg().replicas_size() == 3 && ids.insert(route.chunk_id()).second, "invalid or duplicated planned route");
    }
    check(plan(store, 987654, 1024).SerializeAsString() == many.SerializeAsString(), "same read-only plan is not deterministic");
    check(chunkstore::ChunkId::parse(plan(store, chunkstore::ChunkId::max_local_sequence).chunks(0).chunk_id()).seq_id ==
          chunkstore::ChunkId::max_local_sequence, "44-bit maximum sequence was rejected or truncated");
    check(store.legacy_blob_sequence_high_water() == 0 && bytes(root.path / "spaces.pb") == catalog &&
          bytes(root.path / "topology.pb") == topology, "planning persisted or reserved local metadata");
    check(blob(store, "logs") == 1, "planning consumed the legacy sequence cursor");
}

void continuation_uses_explicit_cursor_without_legacy_ownership() {
    Directory root; master::Store store(root.path); const auto space = configure(store);
    const auto initial = plan(store, 700, 4);
    const auto request = continuation(700, initial.next_cursor(), 1024);
    wire::AllocateChunksResponse planned; store.plan_blob_chunks(request, space.id(), planned);
    check(planned.chunks_size() == 1024 && planned.has_next_cursor(), "continuation batch missing");
    std::set<std::string> ids;
    for (const auto& route : initial.chunks()) ids.insert(route.chunk_id());
    for (const auto& route : planned.chunks()) check(ids.insert(route.chunk_id()).second, "continuation reused a Chunk ID");
    wire::AllocateChunksResponse replay; store.plan_blob_chunks(request, space.id(), replay);
    check(replay.SerializeAsString() == planned.SerializeAsString(), "explicit cursor replay changed routes");
    wire::AllocateChunksResponse legacy;
    check(unit::expect<master::Error>([&] { store.allocate_chunks(request, legacy); }).code() == wire::NOT_FOUND,
          "fixture accidentally reserved sequence in the legacy allocator");
    auto default_count = request; default_count.set_count(0);
    store.plan_blob_chunks(default_count, space.id(), replay);
    check(replay.chunks_size() == 1 && store.legacy_blob_sequence_high_water() == 0, "default count or read-only ownership semantics incorrect");
}

void invalid_plans_leave_response_and_catalog_unchanged() {
    Directory root; master::Store store(root.path); const auto space = configure(store);
    const auto catalog = bytes(root.path / "spaces.pb");
    wire::CreateBlobResponse result; result.mutable_blob()->set_seq_id(123); result.add_chunks()->set_chunk_id("sentinel");
    for (const auto sequence : {std::uint64_t{0}, chunkstore::ChunkId::max_local_sequence + 1}) {
        rejected(result, wire::INVALID_ARGUMENT, [&] { store.plan_blob("logs", sequence, 1, result); });
    }
    rejected(result, wire::INVALID_ARGUMENT, [&] { store.plan_blob("logs", 1, 1025, result); });
    rejected(result, wire::INVALID_ARGUMENT, [&] { store.plan_blob("", 1, 0, result); });
    rejected(result, wire::NOT_FOUND, [&] { store.plan_blob("missing", 1, 0, result); });
    wire::AllocateChunksResponse chunks; chunks.add_chunks()->set_chunk_id("sentinel");
    auto request = continuation(42, 0);
    rejected(chunks, wire::CONFLICT, [&] { store.plan_blob_chunks(request, space.id() + 1, chunks); });
    rejected(chunks, wire::INVALID_ARGUMENT, [&] { store.plan_blob_chunks(request, 256, chunks); });
    request.clear_start_cursor();
    rejected(chunks, wire::INVALID_ARGUMENT, [&] { store.plan_blob_chunks(request, space.id(), chunks); });
    request.set_start_cursor(0); request.set_count(1025);
    rejected(chunks, wire::INVALID_ARGUMENT, [&] { store.plan_blob_chunks(request, space.id(), chunks); });
    request.set_count(1); request.set_seq_id(0);
    rejected(chunks, wire::INVALID_ARGUMENT, [&] { store.plan_blob_chunks(request, space.id(), chunks); });
    request.set_seq_id(chunkstore::ChunkId::max_local_sequence + 1);
    rejected(chunks, wire::INVALID_ARGUMENT, [&] { store.plan_blob_chunks(request, space.id(), chunks); });
    check(bytes(root.path / "spaces.pb") == catalog && store.legacy_blob_sequence_high_water() == 0,
          "rejected planning changed local durable sequence state");
    wire::BindPGsRequest unbind; unbind.set_name("logs"); unbind.set_start(0); unbind.set_count(200);
    wire::SpaceResponse changed; store.unbind_pgs(unbind, changed);
    rejected(result, wire::CONFLICT, [&] { store.plan_blob("logs", 42, 0, result); });
    rejected(result, wire::CONFLICT, [&] { store.plan_blob("logs", 42, 1, result); });
}

void allocation_checks_health_but_location_keeps_existing_route() {
    Directory root; master::Store store(root.path); const auto space = configure(store);
    const auto initial = plan(store, 81, 2);
    wire::SetServerStateRequest disable; disable.set_id("s1"); disable.set_disabled(true); store.set_server_state(disable);
    check(plan(store, 81, 0).chunks().empty(), "zero-chunk Blob planning incorrectly requires an online data path");
    wire::CreateBlobResponse result; result.mutable_blob()->set_seq_id(123);
    rejected(result, wire::CONFLICT, [&] { store.plan_blob("logs", 81, 3, result); });
    wire::AllocateChunksResponse chunks; chunks.add_chunks()->set_chunk_id("sentinel");
    const auto request = continuation(81, initial.next_cursor(), 3);
    rejected(chunks, wire::CONFLICT, [&] { store.plan_blob_chunks(request, space.id(), chunks); });
    wire::LocateChunkResponse located;
    store.locate_allocated_chunk(location(initial.chunks(0).chunk_id()), space.id(), located);
    check(located.chunk().pg().replicas_size() == 3, "existing data route disappeared with unhealthy replica");
    node(store, 1, "a");
    check(plan(store, 81, 3).chunks_size() == 3 && store.legacy_blob_sequence_high_water() == 0,
          "restored health did not allow read-only planning");
}

void recovering_pg_blocks_new_chunks_and_is_visible_to_location() {
    Directory root; master::Store store(root.path); const auto space = configure(store);
    wire::BindPGsRequest remove; remove.set_name("logs"); remove.set_start(1); remove.set_count(199);
    wire::SpaceResponse changed; store.unbind_pgs(remove, changed);
    node(store, 4, "a");
    for (const auto* id : {"s1", "s2", "s3", "s4"}) heartbeat(store, id);
    const auto initial = plan(store, 777, 1);
    wire::ListResponse topology; store.list(topology, "s1");
    store.record_probe_failure("s1", topology.topology().servers(0).endpoint(), topology.topology().revision(), "offline");
    wire::ListRecoveriesRequest query; wire::ListRecoveriesResponse recoveries; store.list_recoveries(query, recoveries);
    check(recoveries.failures_size() == 1, "fixture has no failure timer");
    store.plan_recoveries(recoveries.failures(0).since_unix_ms() + 600000);
    store.list_recoveries(query, recoveries);
    check(recoveries.recoveries_size() == 1, "fixture did not enter PG recovery");
    // Remove the health failure so this rejection specifically tests PG state.
    heartbeat(store, "s1");
    wire::CreateBlobResponse created;
    const auto error = unit::expect<master::Error>([&] { store.plan_blob("logs", 778, 1, created); });
    check(error.code() == wire::CONFLICT && std::string(error.what()).find("PG recovery") != std::string::npos,
          "planner ignored recovering PG state");
    check(!created.has_blob(), "repair rejection leaked a planned Blob");
    wire::AllocateChunksResponse more;
    const auto request = continuation(777, initial.next_cursor());
    rejected(more, wire::CONFLICT, [&] { store.plan_blob_chunks(request, space.id(), more); });
    wire::LocateChunkResponse located; store.locate_allocated_chunk(location(initial.chunks(0).chunk_id()), space.id(), located);
    check(located.chunk().pg().recovering(), "location concealed recovery state");
    check(plan(store, 778, 0).chunks().empty(), "repair incorrectly blocked allocation without chunks");
}

void location_validates_space_pg_and_chunk_format() {
    Directory root; master::Store store(root.path); const auto space = configure(store);
    const auto planned = plan(store, 123456, 1);
    wire::LocateChunkResponse response;
    store.locate_allocated_chunk(location(planned.chunks(0).chunk_id()), space.id(), response);
    check(response.chunk().SerializeAsString() == planned.chunks(0).SerializeAsString(), "location changed planned route");
    const auto valid = location(planned.chunks(0).chunk_id());
    rejected(response, wire::CONFLICT, [&] { store.locate_allocated_chunk(valid, space.id() + 1, response); });
    rejected(response, wire::INVALID_ARGUMENT, [&] { store.locate_allocated_chunk(valid, 256, response); });
    rejected(response, wire::INVALID_ARGUMENT, [&] { store.locate_allocated_chunk(location("invalid"), space.id(), response); });
    const auto zero = chunkstore::ChunkId(0, static_cast<std::uint8_t>(space.id()), 0).str();
    rejected(response, wire::INVALID_ARGUMENT, [&] { store.locate_allocated_chunk(location(zero), space.id(), response); });
    const auto other_space = chunkstore::ChunkId(123456, static_cast<std::uint8_t>(space.id() + 1), 0).str();
    rejected(response, wire::NOT_FOUND, [&] { store.locate_allocated_chunk(location(other_space), space.id(), response); });
    const auto unbound = chunkstore::ChunkId(123456, static_cast<std::uint8_t>(space.id()), chunkstore::unhash_index56(9000000)).str();
    rejected(response, wire::NOT_FOUND, [&] { store.locate_allocated_chunk(location(unbound), space.id(), response); });
    check(store.legacy_blob_sequence_high_water() == 0, "location reserved a legacy namespace");
}

void fha_mode_blocks_legacy_allocators_and_unbinding_only() {
    Directory root; master::Store store(root.path); const auto space = configure(store);
    const auto before_enable = bytes(root.path / "spaces.pb");
    store.enable_fha_blob_catalog();
    const auto catalog = bytes(root.path / "spaces.pb");
    check(catalog != before_enable && catalog.substr(0, 8) == "FSPACE07", "FHA ownership lacks a durable downgrade guard");
    wire::SpaceCatalog persisted;
    check(persisted.ParseFromString(catalog.substr(16)) && persisted.fha_blob_catalog(), "FHA mode flag was not persisted");
    store.enable_fha_blob_catalog();
    check(bytes(root.path / "spaces.pb") == catalog, "idempotent enable rewrote revision or metadata");
    wire::AllocateBlobsRequest blobs; blobs.set_name("logs");
    wire::AllocateBlobsResponse allocated; allocated.add_blobs()->set_seq_id(99);
    rejected(allocated, wire::CONFLICT, [&] { store.allocate_blobs(blobs, allocated); });
    wire::CreateBlobRequest create; create.set_space("logs");
    wire::CreateBlobResponse created; created.mutable_blob()->set_seq_id(99);
    rejected(created, wire::CONFLICT, [&] { store.create_blob(create, created); });
    wire::AllocateChunksResponse chunks; chunks.add_chunks()->set_chunk_id("sentinel");
    const auto request = continuation(1, 0);
    rejected(chunks, wire::CONFLICT, [&] { store.allocate_chunks(request, chunks); });
    wire::BindPGsRequest remove; remove.set_name("logs"); remove.set_start(0); remove.set_count(1);
    wire::SpaceResponse changed; changed.set_revision(999);
    rejected(changed, wire::CONFLICT, [&] { store.unbind_pgs(remove, changed); });
    remove.set_start(9000000);
    rejected(changed, wire::CONFLICT, [&] { store.unbind_pgs(remove, changed); });
    check(bytes(root.path / "spaces.pb") == catalog && store.legacy_blob_sequence_high_water() == 0,
          "FHA guard wrote or reserved legacy state");
    const auto planned = plan(store, 901, 2);
    store.plan_blob_chunks(continuation(901, planned.next_cursor()), space.id(), chunks);
    wire::LocateChunkResponse located; store.locate_allocated_chunk(location(planned.chunks(0).chunk_id()), space.id(), located);
    remove.set_start(7000000); remove.set_count(10); store.bind_pgs(remove, changed);
    check(changed.space().bound_pgs() == 210, "FHA mode blocked safe additional PG bindings");
    store.create_space(creation("other", wire::PlacementPolicy::SINGLE_DATACENTER), changed);
    check(changed.space().name() == "other", "FHA mode blocked ordinary Space configuration");
    node(store, 4, "a");
    wire::ListResponse topology; store.list(topology);
    check(topology.topology().servers_size() == 4, "FHA mode blocked topology management");
}

void durable_fha_guard_survives_missing_startup_configuration() {
    Directory root; std::string persisted;
    {
        master::Store store(root.path); configure(store); store.enable_fha_blob_catalog();
        persisted = bytes(root.path / "spaces.pb");
    }
    master::Store restarted(root.path); // Deliberately do not call enable again.
    wire::AllocateBlobsRequest blobs; blobs.set_name("logs"); wire::AllocateBlobsResponse allocated;
    rejected(allocated, wire::CONFLICT, [&] { restarted.allocate_blobs(blobs, allocated); });
    wire::CreateBlobRequest create; create.set_space("logs"); wire::CreateBlobResponse created;
    rejected(created, wire::CONFLICT, [&] { restarted.create_blob(create, created); });
    wire::AllocateChunksResponse chunks; const auto request = continuation(1, 0);
    rejected(chunks, wire::CONFLICT, [&] { restarted.allocate_chunks(request, chunks); });
    wire::BindPGsRequest remove; remove.set_name("logs"); remove.set_start(0); remove.set_count(1);
    wire::SpaceResponse changed;
    rejected(changed, wire::CONFLICT, [&] { restarted.unbind_pgs(remove, changed); });
    restarted.enable_fha_blob_catalog();
    check(bytes(root.path / "spaces.pb") == persisted && restarted.legacy_blob_sequence_high_water() == 0,
          "restart or repeated enable changed the persisted FHA guard");
    check(plan(restarted, 77, 0).blob().space_name() == "logs", "durable mode incorrectly blocks read-only planning");
}

void failed_mode_persistence_fails_closed_until_restart() {
    Directory root; std::string original;
    {
        master::Store store(root.path); configure(store); original = bytes(root.path / "spaces.pb");
        fs::create_directory(root.path / ".spaces.tmp");
        check(unit::expect<std::system_error>([&] { store.enable_fha_blob_catalog(); }).code().value() == EISDIR,
              "fixture did not fail FHA ownership persistence");
        check(bytes(root.path / "spaces.pb") == original, "failed mode enable changed the durable catalog");
        wire::AllocateBlobsRequest blobs; blobs.set_name("logs"); wire::AllocateBlobsResponse allocated;
        rejected(allocated, wire::STORAGE_ERROR, [&] { store.allocate_blobs(blobs, allocated); });
        wire::CreateBlobResponse planned;
        rejected(planned, wire::STORAGE_ERROR, [&] { store.plan_blob("logs", 77, 0, planned); });
        check(unit::expect<master::Error>([&] { store.legacy_blob_sequence_high_water(); }).code() == wire::STORAGE_ERROR,
              "mode persistence failure did not latch storage failure");
        fs::remove(root.path / ".spaces.tmp");
        check(unit::expect<master::Error>([&] { store.enable_fha_blob_catalog(); }).code() == wire::STORAGE_ERROR,
              "persistence failure was retried without restart");
    }
    master::Store restarted(root.path); restarted.enable_fha_blob_catalog();
    check(bytes(root.path / "spaces.pb").substr(0, 8) == "FSPACE07", "clean restart could not persist FHA ownership");
    wire::AllocateBlobsRequest blobs; blobs.set_name("logs"); wire::AllocateBlobsResponse allocated;
    rejected(allocated, wire::CONFLICT, [&] { restarted.allocate_blobs(blobs, allocated); });
}

void catalog_format_must_match_fha_ownership_flag() {
    for (const bool enabled : {false, true}) {
        Directory root;
        {
            master::Store store(root.path); configure(store);
            if (enabled) store.enable_fha_blob_catalog();
        }
        auto altered = bytes(root.path / "spaces.pb");
        // The payload and checksum remain valid. Only the format's ownership
        // contract disagrees: either a legacy header hides FHA ownership, or
        // an FHA-only header has lost its durable ownership flag.
        altered[7] = enabled ? '4' : '5';
        {
            std::ofstream output(root.path / "spaces.pb", std::ios::binary | std::ios::trunc);
            output.write(altered.data(), static_cast<std::streamsize>(altered.size()));
            if (!output) throw std::runtime_error("cannot write mismatched catalog fixture");
        }
        check(unit::expect<master::Error>([&] { master::Store refused(root.path); }).code() == wire::STORAGE_ERROR,
              "catalog ownership/header mismatch was silently accepted");
        check(bytes(root.path / "spaces.pb") == altered, "rejected ownership mismatch was rewritten during startup");
    }
}

void legacy_reservations_require_explicit_migration_across_restart() {
    Directory root; std::uint64_t high = 0;
    {
        master::Store store(root.path); configure(store);
        check(blob(store, "logs") == 1, "fixture did not allocate a legacy sequence");
        high = store.legacy_blob_sequence_high_water();
        check(high >= 1, "legacy high-water mark did not reflect durable reservation");
        check(unit::expect<master::Error>([&] { store.enable_fha_blob_catalog(); }).code() == wire::CONFLICT,
              "FHA mode silently imported incomplete legacy history");
        check(blob(store, "logs") == 2, "failed mode switch disabled the legacy allocator");
    }
    master::Store restarted(root.path);
    check(restarted.legacy_blob_sequence_high_water() == high, "legacy reservation high-water mark did not survive restart");
    check(unit::expect<master::Error>([&] { restarted.enable_fha_blob_catalog(); }).code() == wire::CONFLICT,
          "restart bypassed the explicit migration boundary");
    check(blob(restarted, "logs") > high, "restarted legacy allocator reused its reserved range");
}
} // namespace
int main() {
    return unit::run({
        {"readonly_zero_and_multi_chunk_plans", plans_zero_and_many_chunks_without_reserving_sequences},
        {"explicit_cursor_without_legacy_ownership", continuation_uses_explicit_cursor_without_legacy_ownership},
        {"atomic_invalid_plans", invalid_plans_leave_response_and_catalog_unchanged},
        {"health_checks_and_existing_location", allocation_checks_health_but_location_keeps_existing_route},
        {"repair_state_checks", recovering_pg_blocks_new_chunks_and_is_visible_to_location},
        {"location_identity_validation", location_validates_space_pg_and_chunk_format},
        {"fha_mode_guards", fha_mode_blocks_legacy_allocators_and_unbinding_only},
        {"durable_fha_guard_after_restart", durable_fha_guard_survives_missing_startup_configuration},
        {"mode_persistence_failure", failed_mode_persistence_fails_closed_until_restart},
        {"catalog_format_ownership_match", catalog_format_must_match_fha_ownership_flag},
        {"legacy_migration_boundary", legacy_reservations_require_explicit_migration_across_restart}});
}
