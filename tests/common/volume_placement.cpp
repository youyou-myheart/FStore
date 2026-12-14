#include "support/fmaster_fixture.hpp"
#include "common/topology/fmaster_placement.hpp"
#include "support/unit.hpp"
#include <map>
#include <set>
#include <unistd.h>
using namespace fmaster_test;
using unit::check;
namespace {
struct Directory {
    std::filesystem::path path;
    Directory() { char name[] = "/tmp/fstore-volume-ut-XXXXXX"; if (!mkdtemp(name)) throw std::runtime_error("mkdtemp"); path = name; }
    ~Directory() { std::filesystem::remove_all(path); }
};
void heartbeat(master::Store& store, const std::string& server, const std::string& failed = {}) {
    wire::ListResponse state; store.list(state, server); const auto& config = state.topology().servers(0);
    wire::HeartbeatReport report; report.set_server_id(server); report.set_endpoint(config.endpoint());
    report.set_config_revision(state.topology().revision()); report.set_pg_recovery_capable(true);
    auto* capacity = report.mutable_storage_capacity(); capacity->set_healthy(true); capacity->set_write_allowed(true);
    capacity->set_total_bytes(1000000); capacity->set_available_bytes(800000);
    for (const auto& disk : config.disks()) {
        auto* item = report.add_disks(); item->set_id(disk.id()); item->set_path(disk.path());
        *item->mutable_storage_capacity() = *capacity;
        item->set_data_endpoint(disk.data_endpoint()); item->set_volume_ready(disk.id() != failed);
        item->set_healthy(disk.id() != failed); item->set_total_bytes(1000000); item->set_free_bytes(900000); item->set_available_bytes(800000);
    }
    store.record_heartbeat(report);
}
void setup(master::Store& store, unsigned count = 1) {
    for (unsigned n = 1; n <= 3; ++n) {
        node(store, n, "a");
        for (unsigned v = 0; v != 2; ++v) {
            wire::SetDiskRequest disk; disk.set_server_id("s" + std::to_string(n));
            disk.mutable_disk()->set_id(v ? "extra" : "d"); disk.mutable_disk()->set_path("/data/s" + std::to_string(n) + (v ? "-extra" : ""));
            disk.mutable_disk()->set_data_endpoint("127.0.0.1:" + std::to_string(8100 + n + v * 100)); store.set_disk(disk);
        }
        heartbeat(store, "s" + std::to_string(n));
    }
    auto create = creation("logs", wire::PlacementPolicy::SINGLE_DATACENTER); create.set_initial_pg_count(count);
    wire::SpaceResponse result; store.create_space(create, result);
}
wire::ListRecoveriesResponse jobs(master::Store& store) {
    wire::ListRecoveriesRequest request; wire::ListRecoveriesResponse output; store.list_recoveries(request, output); return output;
}
void distribution() {
    Directory dir; master::Store store(dir.path); setup(store, 1000);
    std::map<std::string, unsigned> counts;
    const auto before = groups(store, "logs", 0, 1000);
    for (const auto& pg : before.pgs()) {
        std::set<std::string> nodes;
        for (const auto& n : pg.replicas()) { check(!n.volume_id().empty(), "no Volume assigned"); nodes.insert(n.server_id()); ++counts[n.endpoint()]; }
        check(nodes.size() == 3, "two replicas placed on one FServer");
    }
    check(counts.size() == 6, "not all Volumes used");
    for (const auto& [_, count] : counts) check(count > 400 && count < 600, "Volume distribution is skewed");
    wire::SetDiskRequest disk; disk.set_server_id("s1"); disk.mutable_disk()->set_id("new");
    disk.mutable_disk()->set_path("/data/new"); disk.mutable_disk()->set_data_endpoint("127.0.0.1:9200"); store.set_disk(disk); heartbeat(store, "s1");
    check(groups(store, "logs", 0, 1000).pgs(0).SerializeAsString() == before.pgs(0).SerializeAsString(), "adding a disk silently remapped existing data");
    wire::ListResponse topology; store.list(topology);
    wire::ApplyConfigRequest config; *config.mutable_topology() = topology.topology(); config.mutable_topology()->mutable_recovery_scheduling()->set_balance_volumes(true); store.apply_config(config);
    store.plan_recoveries(1000);
    check(jobs(store).recoveries_size() == 1 && jobs(store).recoveries(0).planned_move(), "balancer did not schedule exactly one safe move");
}
void disk_failure_and_restart() {
    Directory dir; std::string failed_volume; std::uint64_t job_id;
    {
        master::Store store(dir.path); setup(store);
        const auto pg = groups(store, "logs", 0, 1).pgs(0);
        for (const auto& n : pg.replicas()) if (n.server_id() == "s1") failed_volume = n.volume_id();
        heartbeat(store, "s1", failed_volume);
        store.plan_recoveries(1000); store.plan_recoveries(600999); check(jobs(store).recoveries().empty(), "disk grace bypassed");
        store.plan_recoveries(601000);
        const auto result = jobs(store); check(result.recoveries_size() == 1, "single disk fault not scheduled");
        const auto& job = result.recoveries(0); job_id = job.id();
        for (const auto& n : job.new_pg().replicas()) if (n.server_id() == "s1") check(n.volume_id() != failed_volume, "failed Volume retained");
        check(!job.planned_move() && job.failed_servers(0) == "s1", "wrong failure classification");
        store.recovery_error(job.id(), "destination full"); store.recovery_error(job.id(), "destination full");
        const auto retry = jobs(store).recoveries(0);
        check(retry.attempts() == 2 && retry.retry_after_unix_ms() - retry.updated_unix_ms() == 2000, "retry backoff/counter incorrect");
    }
    master::Store store(dir.path);
    check(jobs(store).recoveries(0).attempts() == 2, "retry progress lost at restart");
    for (int phase = wire::PREPARING; phase < wire::RECOVERED; ++phase)
        store.advance_recovery(job_id, static_cast<wire::RecoveryPhase>(phase), static_cast<wire::RecoveryPhase>(phase + 1));
    wire::ServerHeartbeatRequest report; store.retirement_directives("s1", report);
    check(report.retired_pgs_size() == 1 && report.retired_pgs(0).volume_id() == failed_volume, "retired entire node instead of replaced disk");
    check(jobs(store).recoveries(0).retry_after_unix_ms() == 0, "successful recovery kept retry deadline");
}
void volume_grace_survives_restart() {
    Directory dir; std::string failed;
    {
        master::Store store(dir.path); setup(store);
        const auto placement = groups(store, "logs", 0, 1);
        for (const auto& node : placement.pgs(0).replicas()) if (node.server_id() == "s1") failed = node.volume_id();
        heartbeat(store, "s1", failed); store.plan_recoveries(1000);
        check(jobs(store).volume_failures_size() == 1, "disk failure timer not recorded");
    }
    master::Store store(dir.path); store.plan_recoveries(601000);
    check(jobs(store).recoveries().empty(), "old disk evidence scheduled recovery without a fresh heartbeat");
    heartbeat(store, "s1", failed); heartbeat(store, "s2"); heartbeat(store, "s3");
    store.plan_recoveries(601000);
    check(jobs(store).recoveries_size() == 1, "master restart reset disk grace period");
}
void drain_and_policy_validation() {
    Directory dir; master::Store store(dir.path); setup(store);
    auto pg = groups(store, "logs", 0, 1).pgs(0);
    wire::SetDiskStateRequest disable; disable.set_server_id(pg.replicas(0).server_id()); disable.set_disk_id(pg.replicas(0).volume_id()); disable.set_disabled(true);
    store.set_disk_state(disable); heartbeat(store, disable.server_id()); store.plan_recoveries(1000);
    check(jobs(store).recoveries_size() == 1 && jobs(store).recoveries(0).planned_move(), "healthy disk drain was treated as server failure");
    wire::ListResponse snapshot; store.list(snapshot);
    wire::ApplyConfigRequest update; *update.mutable_topology() = snapshot.topology();
    update.mutable_topology()->mutable_recovery_scheduling()->set_max_active(0);
    check(unit::expect<master::Error>([&] { store.apply_config(update); }).code() == wire::INVALID_ARGUMENT, "invalid scheduler accepted");
    update.mutable_topology()->mutable_recovery_scheduling()->clear_max_active();
    update.mutable_topology()->mutable_servers(0)->mutable_storage_policy()->set_min_free_percent(100);
    unit::expect<master::Error>([&] { store.apply_config(update); });
    update.mutable_topology()->mutable_servers(0)->clear_storage_policy();
    update.mutable_topology()->mutable_servers(0)->mutable_disks(0)->set_path("/replacement");
    check(unit::expect<master::Error>([&] { store.apply_config(update); }).code() == wire::CONFLICT, "Volume directory silently changed");
}
}
int main() { return unit::run({{"two-stage Volume distribution", distribution}, {"disk failure recovery and restart", disk_failure_and_restart}, {"durable disk fault grace", volume_grace_survives_restart}, {"drain and runtime policy validation", drain_and_policy_validation}}); }
