#include "support/fmaster_fixture.hpp"
#include "support/unit.hpp"
#include "common/metaspace.hpp"

#include <fstream>
#include <future>
#include <functional>
#include <unistd.h>

using namespace fmaster_test;
using unit::check;
namespace fs = std::filesystem;
namespace {
struct Directory {
    fs::path path;
    Directory() { char name[] = "/tmp/fstore-configuration-XXXXXX"; if (!::mkdtemp(name)) throw std::runtime_error("mkdtemp"); path = name; }
    ~Directory() { fs::remove_all(path); }
};
std::string file(const fs::path& path) { std::ifstream input(path, std::ios::binary); return {(std::istreambuf_iterator<char>(input)), {}}; }
wire::ListResponse listing(master::Store& store) { wire::ListResponse value; store.list(value); return value; }
struct Replication : master::ConfigurationReplication {
    wire::ConfigurationSnapshot committed;
    bool primary = true, fail_before = false, fail_after = false;
    std::function<void()> during_commit;
    inline static thread_local bool owner = false;
    unsigned calls = 0;
    bool leader() const noexcept override { return primary; }
    bool on_owner_thread() const noexcept override { return owner; }
    void commit(const wire::ConfigurationSnapshot& value, std::uint64_t expected) override {
        ++calls;
        if (during_commit) during_commit();
        if (expected != committed.revision()) throw master::Error(wire::CONFLICT, "stale revision");
        if (fail_before) throw master::Error(wire::STORAGE_ERROR, "quorum unavailable");
        committed = value;
        if (fail_after) throw master::Error(wire::STORAGE_ERROR, "reply lost after commit");
    }
    void enable(master::Store& store) {
        store.enable_fha_blob_catalog(); store.enable_fha_configuration("test-layout");
        store.attach_configuration(this); committed = store.configuration_seed(); store.apply_configuration(committed);
    }
};
wire::SetServerStateRequest disabled(const std::string& id, bool value = true) {
    wire::SetServerStateRequest request; request.set_id(id); request.set_disabled(value); return request;
}
void backup_restart_and_fresh_follower() {
    Directory root; Replication replication;
    {
        master::Store store(root.path / "primary");
        for (unsigned i = 1; i <= 3; ++i) node(store, i, "a");
        replication.enable(store);
        check(!store.configuration_update(replication.committed.revision()), "unchanged sync exported full snapshot");
        check(store.configuration_update(0)->SerializeAsString() == replication.committed.SerializeAsString(), "changed sync snapshot differs");
        wire::SpaceResponse response; store.create_space(creation("logs", wire::PlacementPolicy::SINGLE_DATACENTER), response);
        check(replication.committed.catalog().spaces_size() == 1, "Space not committed to FHA");
        check(file(root.path / "primary/spaces.pb").substr(0, 8) == "FSPACE07", "old binaries can reuse configuration");
        const auto old_file = file(root.path / "primary/configuration.pb");
        replication.during_commit = [&] { check(file(root.path / "primary/configuration.pb") == old_file, "backup changed before quorum commit"); };
        store.set_server_state(disabled("s1")); replication.during_commit = {};
        check(file(root.path / "primary/configuration.pb") != old_file, "backup not refreshed after commit");
    }
    master::Store restarted(root.path / "primary");
    unit::expect<master::Error>([&] { listing(restarted); });
    unit::expect<master::Error>([&] { restarted.set_server_state(disabled("s1", false)); });
    unit::expect<master::Error>([&] { restarted.configuration_seed(); });
    restarted.enable_fha_configuration("test-layout"); restarted.attach_configuration(&replication);
    restarted.apply_configuration(replication.committed);
    check(listing(restarted).topology().servers(0).disabled(), "committed topology not restored");
    master::Store follower(root.path / "empty");
    follower.enable_fha_blob_catalog(); follower.enable_fha_configuration("test-layout");
    replication.primary = false; follower.attach_configuration(&replication); follower.apply_configuration(replication.committed);
    check(listing(follower).topology().SerializeAsString() == listing(restarted).topology().SerializeAsString(), "empty follower not rebuilt");
    check(groups(follower, "logs", 0, 200).SerializeAsString() == groups(restarted, "logs", 0, 200).SerializeAsString(), "PG projection differs");
    unit::expect<master::Error>([&] { follower.set_server_state(disabled("s1")); }); // Even no-op requires leader.
    check(!follower.configuration_writable(), "follower can execute recovery jobs");
}
void failed_commit_and_lost_reply() {
    Directory root; master::Store store(root.path); node(store, 1, "a"); Replication replication; replication.enable(store);
    const auto backup = file(root.path / "configuration.pb"); const auto revision = replication.committed.revision();
    replication.fail_before = true;
    unit::expect<master::Error>([&] { store.set_server_state(disabled("s1")); });
    check(replication.committed.revision() == revision && file(root.path / "configuration.pb") == backup, "failed quorum changed backup");
    unit::expect<master::Error>([&] { listing(store); });
    store.apply_configuration(replication.committed); check(!listing(store).topology().servers(0).disabled(), "failed value became visible");
    replication.fail_before = false; replication.fail_after = true;
    unit::expect<master::Error>([&] { store.set_server_state(disabled("s1")); });
    check(replication.committed.revision() == revision + 1 && file(root.path / "configuration.pb") == backup, "lost reply updated backup speculatively");
    store.apply_configuration(replication.committed);
    check(listing(store).topology().servers(0).disabled(), "committed lost reply not recovered");
    replication.fail_after = false;
    store.set_server_state(disabled("s1", false));
    check(replication.committed.revision() == revision + 2, "recovered revision not used for next CAS");
}
void local_failure_after_quorum() {
    Directory root; Replication replication;
    {
        master::Store store(root.path); node(store, 1, "a"); replication.enable(store);
        fs::create_directory(root.path / ".configuration.tmp");
        unit::expect<std::exception>([&] { store.set_server_state(disabled("s1")); });
        check(replication.committed.topology().servers(0).disabled(), "quorum did not precede backup failure");
        unit::expect<master::Error>([&] { listing(store); });
        unit::expect<master::Error>([&] { store.apply_configuration(replication.committed); });
    }
    fs::remove(root.path / ".configuration.tmp");
    master::Store restarted(root.path); restarted.enable_fha_configuration("test-layout"); restarted.attach_configuration(&replication);
    restarted.apply_configuration(replication.committed);
    check(listing(restarted).topology().servers(0).disabled(), "stale backup overrode newer committed FHA state");
}
void stale_revision_identity_and_marker() {
    Directory root; Replication replication;
    {
        master::Store store(root.path); node(store, 1, "a"); replication.enable(store);
        auto old = replication.committed;
        auto future = old; future.set_revision(old.revision() + 1); future.mutable_topology()->set_revision(old.topology().revision() + 1);
        future.mutable_topology()->mutable_servers(0)->set_disabled(true); replication.committed = future;
        unit::expect<master::Error>([&] { store.set_server_state(disabled("s1")); });
        store.apply_configuration(future);
        unit::expect<master::Error>([&] { store.apply_configuration(old); });
        future.set_layout_identity("wrong-layout");
        unit::expect<master::Error>([&] { store.apply_configuration(future); });
        unit::expect<master::Error>([&] { store.enable_fha_configuration("changed-layout"); });
    }
    fs::remove(root.path / "configuration.pb");
    master::Store incomplete(root.path); incomplete.enable_fha_configuration("test-layout"); incomplete.attach_configuration(&replication);
    unit::expect<master::Error>([&] { incomplete.configuration_seed(); });
    unit::expect<master::Error>([&] { listing(incomplete); });
    incomplete.apply_configuration(replication.committed);
    check(listing(incomplete).topology().servers(0).disabled(), "marker-only restart failed to recover remotely");
}
void owner_does_not_deadlock() {
    Directory root; master::Store store(root.path); node(store, 1, "a"); Replication replication; replication.enable(store);
    replication.during_commit = [&] {
        auto owner_job = std::async(std::launch::async, [&] {
            Replication::owner = true;
            const auto error = unit::expect<master::Error>([&] { listing(store); });
            check(error.code() == wire::CONFLICT, "busy Store did not reject owner without blocking");
        });
        owner_job.get();
    };
    store.set_server_state(disabled("s1"));
}
void heartbeat_and_recovery_progress() {
    Directory root; master::Store store(root.path); Replication replication;
    for (unsigned i = 1; i <= 4; ++i) node(store, i, "a");
    wire::SpaceResponse space; store.create_space(creation("logs", wire::PlacementPolicy::SINGLE_DATACENTER), space);
    wire::BindPGsRequest unbind; unbind.set_name("logs"); unbind.set_start(1); unbind.set_count(199); store.unbind_pgs(unbind, space);
    replication.enable(store);
    auto nodes = listing(store);
    const auto failed = groups(store, "logs", 0, 1).pgs(0).replicas(0).server_id();
    for (const auto& node : nodes.topology().servers()) {
        if (node.id() == failed) {
            store.record_probe_failure(node.id(), node.endpoint(), nodes.topology().revision(), "connection refused");
        } else {
            wire::HeartbeatReport report; report.set_server_id(node.id()); report.set_endpoint(node.endpoint());
            report.set_config_revision(nodes.topology().revision()); report.set_pg_recovery_capable(true);
            for (const auto& disk : node.disks()) {
                auto* d = report.add_disks(); d->set_id(disk.id()); d->set_path(disk.path()); d->set_healthy(true);
                d->set_total_bytes(1000000); d->set_free_bytes(900000); d->set_available_bytes(800000);
            }
            fmaster_test::admit_writes(report);
            store.record_heartbeat(report);
        }
    }
    check(replication.calls == 0, "transient heartbeats wrote FHA configuration");
    replication.primary = false;
    unit::expect<master::Error>([&] { store.plan_recoveries(UINT64_MAX); });
    replication.primary = true; store.plan_recoveries(UINT64_MAX);
    check(replication.committed.catalog().failures_size() == 1 && replication.committed.catalog().recoveries_size() == 1, "recovery plan not replicated");
    const auto job = replication.committed.catalog().recoveries(0);
    auto before = replication.committed.revision(); auto space_revision = replication.committed.catalog().revision();
    store.advance_recovery(job.id(), wire::PREPARING, wire::SEALING);
    check(replication.committed.revision() == before + 1 && replication.committed.catalog().revision() == space_revision, "intermediate progress did not advance independent configuration revision");
    store.recovery_error(job.id(), "retry transfer");
    check(replication.committed.catalog().recoveries(0).error() == "retry transfer", "recovery error not backed by FHA");
    master::Store follower(root.path / "follower"); follower.enable_fha_blob_catalog(); follower.enable_fha_configuration("test-layout");
    follower.attach_configuration(&replication); follower.apply_configuration(replication.committed);
    wire::ListRecoveriesResponse jobs; follower.list_recoveries({}, jobs);
    check(jobs.recoveries(0).phase() == wire::SEALING && jobs.recoveries(0).error() == "retry transfer", "follower cannot resume durable recovery phase");
}
void metaspace_bootstrap_recovery_and_protection() {
    Directory root; master::Store store(root.path); Replication replication;
    std::vector<std::string> voters;
    for (unsigned i = 1; i <= 5; ++i) { node(store, i, "a"); voters.push_back("127.0.0.1:" + std::to_string(8100 + i)); }
    wire::ApplyConfigRequest configuration; *configuration.mutable_topology() = listing(store).topology();
    configuration.mutable_topology()->set_cluster_id("metaspace-test"); store.apply_config(configuration);
    replication.enable(store);
    const auto before = replication.committed;
    auto initialized = before;
    check(master::Store::ensure_metaspace(initialized, voters), "metaspace was not created");
    check(initialized.catalog().next_space_id() == 0, "metaspace consumed user Space sequence");
    initialized.set_revision(before.revision() + 1); replication.committed = initialized; store.apply_configuration(initialized);
    const auto stable = initialized.SerializeAsString();
    check(!master::Store::ensure_metaspace(initialized, voters) && initialized.SerializeAsString() == stable, "metaspace initialization not idempotent");
    const auto system = store.space_metadata("metaspace");
    check(system.system() && system.id() == 255 && system.spec().replicas() == 5 && system.bound_pgs() == 200, "system Space specification wrong");
    const auto pgs = groups(store, "metaspace", 9999800, 200);
    for (const auto& pg : pgs.pgs()) check(pg.active() && pg.replicas_size() == 5, "system PG missing five replicas");
    wire::SpaceResponse out;
    unit::expect<master::Error>([&] { store.create_space(creation("metaspace", wire::PlacementPolicy::SINGLE_DATACENTER), out); });
    wire::BindPGsRequest bind; bind.set_name("metaspace"); bind.set_start(9999800); bind.set_count(1);
    unit::expect<master::Error>([&] { store.bind_pgs(bind, out); });
    unit::expect<master::Error>([&] { store.unbind_pgs(bind, out); });
    wire::CreateBlobResponse blob;
    unit::expect<master::Error>([&] { store.plan_blob("metaspace", 1, 1, blob); });
    store.create_space(creation("data", wire::PlacementPolicy::SINGLE_DATACENTER), out);
    check(out.space().id() == 0 && out.space().shard_ids().empty(), "user Space lost ID zero or allocated Shards");
    bind.set_name("data"); unit::expect<master::Error>([&] { store.bind_pgs(bind, out); });
    wire::RemoveServerRequest remove; remove.set_id("s1"); unit::expect<master::Error>([&] { store.remove_server(remove); });
    auto changed = voters; changed[0] = "127.0.0.1:9999";
    unit::expect<master::Error>([&] { master::Store::ensure_metaspace(initialized, changed); });
    check(initialized.SerializeAsString() == stable, "failed membership validation mutated configuration");
    master::Store follower(root.path / "follower"); follower.enable_fha_blob_catalog(); follower.enable_fha_configuration("test-layout"); follower.attach_configuration(&replication); follower.apply_configuration(replication.committed);
    check(follower.space_metadata("metaspace").SerializeAsString() == system.SerializeAsString(), "fresh follower lost system Space");
    auto conflict = before; auto* occupied = conflict.mutable_catalog()->add_spaces(); occupied->mutable_space()->set_id(255);
    unit::expect<master::Error>([&] { master::Store::ensure_metaspace(conflict, voters); });
    conflict = before; occupied = conflict.mutable_catalog()->add_spaces(); occupied->add_ranges()->set_end(10000000);
    unit::expect<master::Error>([&] { master::Store::ensure_metaspace(conflict, voters); });
    conflict = before; conflict.mutable_topology()->mutable_servers()->RemoveLast();
    unit::expect<master::Error>([&] { master::Store::ensure_metaspace(conflict, voters); });
    // Ordinary recovery must not seal/copy a Paxos acceptor as user data.
    auto topology = listing(store).topology();
    store.record_probe_failure("s1", voters[0], topology.revision(), "offline");
    store.plan_recoveries(UINT64_MAX);
    for (const auto& job : replication.committed.catalog().recoveries()) check(job.space_name() != "metaspace", "user repair scheduled system PG");
}

}
int main() {
    return unit::run({{"metaspace bootstrap, recovery and protection", metaspace_bootstrap_recovery_and_protection}, {"backup restart and fresh follower", backup_restart_and_fresh_follower},
        {"failed commit and lost reply", failed_commit_and_lost_reply}, {"backup failure after quorum", local_failure_after_quorum},
        {"stale revision, identity and ownership marker", stale_revision_identity_and_marker},
        {"owner cannot deadlock behind commit", owner_does_not_deadlock}, {"heartbeat and recovery replication", heartbeat_and_recovery_progress}});
}
