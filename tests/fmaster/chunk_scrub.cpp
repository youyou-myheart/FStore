#include "support/chunk_ids.hpp"
#include "fserver/chunk_service.hpp"
#include "fserver/chunk_store.hpp"
#include "fha/fha_storage_rpc.hpp"
#include "common/chunk_id.hpp"
#include "common/metaspace.hpp"
#include <brpc/server.h>
#include <brpc/controller.h>
#include <brpc/closure_guard.h>
#include <butil/files/scoped_file.h>
#include <mutex>
#include <thread>
#include "fmaster/fmaster_scrub.hpp"
#include "support/fmaster_fixture.hpp"
#include "support/unit.hpp"
#include "fha/fha_instance.hpp"
#include <butil/endpoint.h>
#include <sys/stat.h>
namespace {
using unit::check;
namespace master = chunkstore::master;
namespace control = fstore::master::v1;
struct Directory {
    std::filesystem::path path;
    Directory() { char p[] = "/tmp/chunk-scrub-XXXXXX"; if (!mkdtemp(p)) throw std::runtime_error("mkdtemp"); path = p; }
    ~Directory() { std::filesystem::remove_all(path); }
};
struct Node {
    chunkstore::ChunkStore store;
    chunkstore::fha::MetaService metadata;
    std::unique_ptr<chunkstore::rpc::v1::ChunkService> service;
    brpc::Server server;
    Node(const std::filesystem::path& root) : store(root), metadata(root / ".meta_space"), service(chunkstore::make_chunk_service(store, 2, 32, {}, &metadata.store())) {
        brpc::ServerOptions options; options.num_threads = 16;
        check(server.AddService(service.get(), brpc::SERVER_DOESNT_OWN_SERVICE) == 0, "add FServer service");
        check(server.AddService(&metadata, brpc::SERVER_DOESNT_OWN_SERVICE) == 0, "add metadata service");
        if (server.Start("127.0.0.1:0", &options) != 0) throw std::system_error(errno, std::generic_category(), "start FServer");
    }
    ~Node() { server.Stop(0); server.Join(); }
    std::string endpoint() const { return butil::endpoint2str(server.listen_address()).c_str(); }
};
template<class F> void until(F predicate) {
    const auto end = std::chrono::steady_clock::now() + std::chrono::seconds(15);
    while (!predicate()) {
        if (std::chrono::steady_clock::now() > end) throw std::runtime_error("scrub condition timed out");
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
}
struct Fixture {
    Directory dir;
    std::vector<std::unique_ptr<Node>> nodes;
    std::unique_ptr<master::Store> store;
    explicit Fixture(int count = 3) : store(std::make_unique<master::Store>(dir.path / "master")) {
        for (int i = 0; i < count; ++i) {
            std::filesystem::create_directories(dir.path / std::to_string(i));
            nodes.push_back(std::make_unique<Node>(dir.path / std::to_string(i)));
            control::SetServerRequest r; r.set_id("s" + std::to_string(i)); r.set_endpoint(nodes.back()->endpoint()); r.set_datacenter("a"); store->set_server(r);
            control::SetDiskRequest disk; disk.set_server_id(r.id()); disk.mutable_disk()->set_id("d"); disk.mutable_disk()->set_path((dir.path / std::to_string(i)).string());
            const auto revision = store->set_disk(disk);
            control::HeartbeatReport report; report.set_server_id(r.id()); report.set_endpoint(r.endpoint()); report.set_config_revision(revision);
            auto* d = report.add_disks(); d->set_id("d"); d->set_path(disk.disk().path()); d->set_healthy(true); d->set_total_bytes(100000000); d->set_free_bytes(90000000); d->set_available_bytes(90000000);
            report.set_pg_recovery_capable(true);
            fmaster_test::admit_writes(report);
            store->record_heartbeat(report);
        }
        auto request = fmaster_test::creation("data", control::PlacementPolicy::SINGLE_DATACENTER); request.set_initial_pg_count(1);
        control::SpaceResponse response; store->create_space(request, response);
    }
    std::string id(unsigned n) { return chunkstore::ChunkId{n, 0, chunkstore::unhash_index56(0)}.str(); }
    void write(int node, const std::string& id, std::string_view data, bool closed = true) {
        auto& s = nodes[node]->store; s.create_chunk(id, 131072); s.append(id, data); if (closed) s.freeze_chunk(id);
    }
    bool length(int node, const std::string& id, std::uint64_t n) {
        try { return nodes[node]->store.inspect_chunk(id).length == n; } catch (...) { return false; }
    }
};
void permanent_deletion_wins_over_repair() {
    Fixture f;const auto id=f.id(106);
    f.write(0,id,"stale-replica");f.write(1,id,"stale-replica");
    // The missing destination knows the Blob was logically deleted. The
    // monitor must propagate that fact rather than treating it as a repair hole.
    f.nodes[2]->store.delete_chunk(id,0,true);
    f.store->enqueue_chunk_repair(*f.store->next_scrub_pg(0),id);
    master::ChunkScrubber scrubber(*f.store,std::chrono::milliseconds(10),std::chrono::milliseconds(2000));
    until([&]{return f.store->chunk_repairs().empty() && std::all_of(f.nodes.begin(),f.nodes.end(),[&](const auto& n){return n->store.inventory().deleted(id);});});
    for(const auto& n:f.nodes){
        unit::expect<chunkstore::ChunkDeleted>([&]{n->store.read_chunk(id,0,1);});
        unit::expect<chunkstore::ChunkDeleted>([&]{n->store.create_chunk(id,131072);});
        check(n->store.inventory().chunk_count()==0,"deleted Chunk re-entered PG inventory");
    }
}
void online_missing_and_pagination() {
    Fixture f; const std::string data(65553, 'q');
    for (unsigned n = 1; n <= 40; ++n) for (int replica = 0; replica != 3; ++replica) {
        if (replica == static_cast<int>(n % 3)) continue;
        f.write(replica, f.id(n), replica == static_cast<int>((n + 1) % 3) ? std::string_view(data).substr(0, 32768) : data);
    }
    {
        master::ChunkScrubber scrubber(*f.store, std::chrono::milliseconds(10), std::chrono::milliseconds(2000));
        until([&] { for (unsigned n = 1; n <= 40; ++n) for (int i = 0; i != 3; ++i) if (!f.length(i, f.id(n), data.size())) return false; return true; });
        until([&] { return f.store->chunk_repairs().empty(); });
        for (unsigned n = 1; n <= 40; ++n) for (auto& node : f.nodes) {
            check(node->store.read_chunk(f.id(n), 0, data.size()) == data, "repaired bytes differ");
        }
    }
    check(f.store->next_scrub_pg(0)->pg.epoch() == 0, "online repair changed PG placement epoch");
}
void volatile_restart_and_online_seal() {
    Fixture f; const auto id = f.id(100);
    f.write(0, id, "abcdef", false); f.write(1, id, "abc", false);
    const auto pg = *f.store->next_scrub_pg(0);
    struct stat before{}, after{};
    check(::stat((f.dir.path / "master/spaces.pb").c_str(), &before) == 0, "stat catalog before registration");
    f.store->enqueue_chunk_repair(pg, id); f.store->enqueue_chunk_repair(pg, id);
    check(f.store->chunk_repairs().size() == 1, "task deduplication failed");
    f.store->finish_chunk_repair(f.store->chunk_repairs().front().id(), "retryable");
    check(::stat((f.dir.path / "master/spaces.pb").c_str(), &after) == 0 && before.st_ino == after.st_ino &&
          before.st_mtim.tv_sec == after.st_mtim.tv_sec && before.st_mtim.tv_nsec == after.st_mtim.tv_nsec,
          "volatile registration/error rewrote the persisted catalog");
    f.store.reset(); f.store = std::make_unique<master::Store>(f.dir.path / "master");
    check(f.store->chunk_repairs().empty(), "repair observations must not survive FMaster restart");
    master::ChunkScrubber scrubber(*f.store, std::chrono::milliseconds(10), std::chrono::milliseconds(2000));
    until([&] { return f.length(1, id, 6) && f.length(2, id, 6) && f.store->chunk_repairs().empty(); });
    for (const auto& node : f.nodes) {
        check(node->store.inspect_chunk(id).state == chunkstore::State::Sealed, "online repair must Seal all copies");
        check(node->store.read_chunk(id, 0, 6) == "abcdef", "longest tail was not preserved");
        unit::expect<chunkstore::ChunkSealed>([&] { node->store.append(id, "x"); });
    }
}
void quorum_before_seal() {
    Fixture f; const auto id = f.id(101);
    f.write(0, id, "abcdef", false);
    f.store->enqueue_chunk_repair(*f.store->next_scrub_pg(0), id);
    master::ChunkScrubber scrubber(*f.store, std::chrono::milliseconds(10), std::chrono::milliseconds(2000));
    until([&] { const auto tasks = f.store->chunk_repairs(); return !tasks.empty() && tasks[0].error().find("quorum") != std::string::npos; });
    check(f.nodes[0]->store.inspect_chunk(id).state == chunkstore::State::Open, "minority copy was sealed");
    f.write(1, id, "abc", false);
    until([&] { return f.length(2, id, 6) && f.store->chunk_repairs().empty(); });
}
void unavailable_replica_returns_after_seal() {
    Fixture f; const auto id = f.id(102);
    f.write(0, id, "abcdef", false); f.write(1, id, "abc", false);
    const auto endpoint = f.nodes[2]->endpoint();
    f.nodes[2]->server.Stop(0); f.nodes[2]->server.Join();
    master::ChunkScrubber scrubber(*f.store, std::chrono::milliseconds(10), std::chrono::milliseconds(200));
    until([&] { return f.length(1, id, 6); });
    check(f.nodes[0]->store.inspect_chunk(id).state == chunkstore::State::Sealed, "online quorum was not sealed");
    check(!f.store->chunk_repairs().empty(), "unavailable replica incorrectly counted as repaired");
    brpc::ServerOptions options; options.num_threads = 16;
    check(f.nodes[2]->server.Start(endpoint.c_str(), &options) == 0, "restart replica RPC service");
    until([&] { return f.length(2, id, 6) && f.store->chunk_repairs().empty(); });
}
void divergence_and_deletion_guard() {
    Fixture f; const auto divergent = f.id(200), deleted = f.id(201);
    f.write(0, divergent, "abcd"); f.write(1, divergent, "abXd"); f.write(2, divergent, "ab");
    for (int n = 0; n != 3; ++n) f.write(n, deleted, "keep");
    f.nodes[2]->store.delete_chunk(deleted);
    master::ChunkScrubber scrubber(*f.store, std::chrono::milliseconds(10), std::chrono::milliseconds(2000));
    until([&] { auto jobs = f.store->chunk_repairs(); return jobs.size() == 2 && !jobs[0].error().empty() && !jobs[1].error().empty(); });
    check(f.nodes[1]->store.read_chunk(divergent, 0, 4) == "abXd" && f.length(2, divergent, 2), "divergent history was overwritten");
    check(!f.length(2, deleted, 4), "deleted Chunk was resurrected");
}

void relocation_invalidates_pending_task() {
    Fixture f(4); const auto pg = *f.store->next_scrub_pg(0);
    f.store->enqueue_chunk_repair(pg, f.id(250));
    const auto task = f.store->chunk_repairs().front();
    control::ListResponse topology; f.store->list(topology);
    const auto failed = pg.pg.replicas(0);
    f.store->record_probe_failure(failed.server_id(), failed.endpoint(), topology.topology().revision(), "offline");
    const auto now = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count();
    f.store->plan_recoveries(now + 600001);
    check(!f.store->chunk_repair_current(task), "PG relocation did not invalidate Chunk repair");
    master::ChunkScrubber scrubber(*f.store, std::chrono::milliseconds(10), std::chrono::milliseconds(2000));
    until([&] { return f.store->chunk_repairs().empty(); });
    // An already staged install is rejected by the storage-side PG fence too.
    const auto id = f.id(251); f.write(0, id, "data"); f.write(1, id, "da");
    chunkstore::ReplicaInfo info;
    butil::ScopedFD snapshot(f.nodes[0]->store.open_snapshot(id, info));
    f.nodes[1]->store.inventory().fence(0, 1, 0, chunkstore::PGMode::Source);
    unit::expect<chunkstore::WriteUnavailable>([&] { f.nodes[1]->store.install_replica(id, snapshot.get(), info, 0, 0, true); });
}

struct Replication : master::ConfigurationReplication {
    control::ConfigurationSnapshot snapshot;
    bool leader() const noexcept override { return true; }
    bool on_owner_thread() const noexcept override { return false; }
    void commit(const control::ConfigurationSnapshot& value, std::uint64_t expected) override {
        if (snapshot.revision() != expected) throw std::runtime_error("configuration CAS conflict");
        snapshot = value;
    }
};
struct JournalPeer : chunkstore::fha::Replica {
    chunkstore::fha::FileReplica& file;
    std::string fail_id;
    explicit JournalPeer(chunkstore::fha::FileReplica& f) : file(f) {}
    void available(const std::string& id) { if (id == fail_id) throw chunkstore::fha::Unavailable("this Chunk is inaccessible"); }
    void create(const std::string& id, std::uint64_t n) override { available(id); file.create(id, n); }
    void create_journal(const std::string& id, std::uint64_t n) override { available(id); file.create_journal(id, n); }
    chunkstore::fha::View read(const std::string& id) override { available(id); return file.read(id); }
    void write(const std::string& id, std::uint64_t off, std::string_view bytes, bool seal = false) override { available(id); file.write(id, off, bytes, seal); }
};
void metadata_uses_same_monitor_and_transport() {
    Fixture f(5); Replication replication;
    f.store->enable_fha_blob_catalog(); f.store->enable_fha_configuration("scrub-metadata"); f.store->attach_configuration(&replication);
    auto seed = f.store->configuration_seed(); seed.mutable_topology()->set_cluster_id("scrub-test"); std::vector<std::string> endpoints;
    for (auto& n : f.nodes) endpoints.push_back(n->endpoint());
    master::Store::ensure_metaspace(seed, endpoints); seed.set_revision(seed.revision() + 1);
    replication.snapshot = seed; f.store->apply_configuration(seed);
    std::vector<std::shared_ptr<chunkstore::fha::Replica>> replicas;
    std::vector<std::shared_ptr<JournalPeer>> peers;
    for (auto& n : f.nodes) { auto p = std::make_shared<JournalPeer>(n->metadata.store()); peers.push_back(p); replicas.push_back(p); }
    chunkstore::fha::Instance leader(replicas, chunkstore::metaspace::root(1), "leader", 8192, std::make_unique<chunkstore::fha::KvFsm>());
    leader.bootstrap(); leader.campaign(); leader.propose(chunkstore::fha::encode_set("key", "value"));
    auto part = chunkstore::ChunkId::parse(leader.status().manifest_id);
    // Log, post-barrier Log, then the first checkpoint part.
    part.index = (part.index + 2) & (chunkstore::metaspace::manifest_bit - 1);
    const auto checkpoint = part.str();
    peers[4]->fail_id = checkpoint;
    leader.snapshot(); leader.heartbeat(); // Checkpoint itself already has a sealed quorum.
    peers[4]->fail_id.clear();
    check(!f.nodes[4]->metadata.store().journal_head(checkpoint), "fault did not leave a missing metadata Chunk");
    const auto expected = f.nodes[0]->metadata.store().journal_snapshot(checkpoint);
    const auto root_before = f.nodes[0]->metadata.store().read(chunkstore::metaspace::root(1)).data;
    {
        master::ChunkScrubber scrubber(*f.store, std::chrono::milliseconds(10), std::chrono::milliseconds(2000));
        until([&] { return f.nodes[4]->metadata.store().journal_head(checkpoint).has_value(); });
        until([&] { return f.store->chunk_repairs().empty(); });
        check(f.nodes[4]->metadata.store().journal_snapshot(checkpoint).data == expected.data, "metadata repair bytes differ");
        check(f.nodes[0]->metadata.store().read(chunkstore::metaspace::root(1)).data == root_before, "ordinary repair modified Paxos history");
        check(!f.nodes[0]->metadata.store().journal_head(chunkstore::metaspace::root(1)), "Paxos entered ordinary inventory");
        leader.snapshot(); // A replacement snapshot now covers the first one.
        f.nodes[0]->metadata.store().retire_journal(checkpoint);
        until([&] { return std::all_of(f.nodes.begin(), f.nodes.end(), [&](const auto& n) { return n->metadata.store().journal_retired(checkpoint); }); });
        until([&] { return f.store->chunk_repairs().empty(); });
        for (auto& n : f.nodes) unit::expect<chunkstore::fha::NotFound>([&] { n->metadata.store().read(checkpoint); });

    }
    f.store->attach_configuration(nullptr);
}

void active_metadata_waits_for_writer_rollover() {
    Fixture f(5); Replication replication;
    f.store->enable_fha_blob_catalog(); f.store->enable_fha_configuration("active-metadata"); f.store->attach_configuration(&replication);
    auto seed = f.store->configuration_seed(); seed.mutable_topology()->set_cluster_id("active-test"); std::vector<std::string> endpoints;
    for (auto& n : f.nodes) endpoints.push_back(n->endpoint());
    master::Store::ensure_metaspace(seed, endpoints); seed.set_revision(seed.revision() + 1);
    replication.snapshot = seed; f.store->apply_configuration(seed);
    std::vector<std::shared_ptr<chunkstore::fha::Replica>> replicas;
    std::vector<std::shared_ptr<JournalPeer>> peers;
    for (auto& n : f.nodes) { auto p = std::make_shared<JournalPeer>(n->metadata.store()); peers.push_back(p); replicas.push_back(p); }
    chunkstore::fha::Instance leader(replicas, chunkstore::metaspace::root(1), "leader", 8192, std::make_unique<chunkstore::fha::KvFsm>());
    leader.bootstrap(); leader.campaign(); const auto log = leader.observe()->log_id;
    peers[4]->fail_id = log;
    leader.propose(chunkstore::fha::encode_set("key", "quorum-committed"));
    const auto group = f.store->next_scrub_pg(chunkstore::metaspace::pg(log));
    check(group && group->metadata && group->pg.id() == chunkstore::metaspace::pg(log), "metadata PG missing");
    f.store->enqueue_chunk_repair(*group, log); // Also exercise stale queued hints.
    {
        master::ChunkScrubber scrubber(*f.store, std::chrono::milliseconds(10), std::chrono::milliseconds(2000));
        until([&] { return f.store->chunk_repairs().empty(); });
        std::this_thread::sleep_for(std::chrono::milliseconds(1300));
        for (auto& n : f.nodes) check(!n->metadata.store().head(log).sealed, "scrubber sealed active reduced-quorum log");
        check(leader.propose(chunkstore::fha::encode_set("key", "continued")) == 2, "scrubber interrupted active writer");
        peers[4]->fail_id.clear();
        while (leader.observe()->log_id == log) leader.propose(chunkstore::fha::encode_set("fill", std::string(1000, 'x')));
        const auto expected = f.nodes[0]->metadata.store().journal_snapshot(log);
        until([&] { const auto value = f.nodes[4]->metadata.store().read(log); return value.sealed && value.data == expected.data; });
        check(leader.get("key") == "continued", "closed log repair lost committed state");
    }
    f.store->attach_configuration(nullptr);
}
}
int main() { return unit::run({{"permanent deletion wins over stale replica repair",permanent_deletion_wins_over_repair},{"online replicas, length reconciliation and pagination", online_missing_and_pagination},
    {"volatile task rebuild and online Seal", volatile_restart_and_online_seal},
    {"quorum required before Seal", quorum_before_seal},
    {"unavailable replica rejoins a sealed quorum", unavailable_replica_returns_after_seal},
    {"divergence and deletion guards", divergence_and_deletion_guard},
    {"PG migration discards old tasks and fences in-flight installs", relocation_invalidates_pending_task},
    {"FHA checkpoint repair shares monitor and transport; Paxos excluded", metadata_uses_same_monitor_and_transport},
    {"active FHA log waits for writer rollover before repair", active_metadata_waits_for_writer_rollover}}); }
