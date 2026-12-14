#include "support/chunk_ids.hpp"
#include "fmeta/fmeta_runtime.hpp"
#include "common/config/fconfig_delta.hpp"
#include "support/unit.hpp"
#include <functional>
#include <brpc/controller.h>
#include <brpc/details/controller_private_accessor.h>
#include <future>
#include <thread>
#include <unistd.h>

namespace master = chunkstore::master;
namespace meta = chunkstore::meta;
namespace wire = fstore::master::v1;
namespace fs = std::filesystem;
using unit::check;
namespace {
struct Directory {
    fs::path path;
    Directory() { char name[] = "/tmp/fstore-fmeta-config-XXXXXX"; if (!::mkdtemp(name)) throw std::runtime_error("mkdtemp"); path = name; }
    ~Directory() { fs::remove_all(path); }
};
wire::Topology topology() {
    wire::Topology value; value.set_cluster_id("test-cluster");
    for (unsigned i = 0; i < 2; ++i) {
        auto* node = value.add_fmetas(); node->set_id("m" + std::to_string(i)); node->set_endpoint("127.0.0.1:" + std::to_string(19100 + i));
    }
    auto* layout = value.mutable_metadata(); layout->set_bucket_count(16); layout->set_capacity(1048576);
    for (unsigned i = 0; i < 5; ++i) layout->add_voter_endpoints("127.0.0.1:" + std::to_string(19200 + i));
    for (unsigned i = 0; i < 2; ++i) {
        auto* shard = layout->add_shards(); shard->set_id(i + 1); shard->set_root_chunk_id(chunkstore::metaspace::root(shard->id()));
        auto* range = shard->add_buckets(); range->set_begin(i * 8); range->set_end((i + 1) * 8);
        shard->add_fmeta_ids("m0"); shard->add_fmeta_ids("m1");
    }
    return value;
}
wire::Topology listing(master::Store& store) { wire::ListResponse response; store.list(response); return response.topology(); }
void resources_and_validation() {
    Directory directory; master::Store store(directory.path); store.reserve_configuration_root("master-root");
    wire::ApplyConfigRequest apply; *apply.mutable_topology() = topology(); store.apply_config(apply);
    const auto initial = listing(store);
    const auto invalid = [&](std::function<void(wire::Topology&)> change) {
        wire::ApplyConfigRequest request; *request.mutable_topology() = initial; change(*request.mutable_topology());
        unit::expect<master::Error>([&] { store.apply_config(request); });
        check(listing(store).SerializeAsString() == initial.SerializeAsString(), "invalid topology was published");
    };
    invalid([](auto& value) { value.mutable_metadata()->mutable_shards(0)->set_root_chunk_id("master-root"); });
    invalid([](auto& value) { value.mutable_metadata()->mutable_shards(0)->set_root_chunk_id("root-1"); });
    invalid([](auto& value) { value.mutable_metadata()->mutable_shards(0)->add_fmeta_ids("missing"); });
    invalid([](auto& value) { value.mutable_metadata()->mutable_shards(0)->add_fmeta_ids("m0"); });
    invalid([](auto& value) { value.mutable_metadata()->mutable_shards(1)->mutable_buckets(0)->set_begin(7); });
    invalid([](auto& value) { value.mutable_metadata()->mutable_shards(1)->mutable_buckets(0)->set_begin(9); });
    invalid([](auto& value) { value.mutable_metadata()->set_voter_endpoints(1, value.metadata().voter_endpoints(0)); });
    invalid([](auto& value) { value.mutable_fmetas(1)->set_endpoint(value.fmetas(0).endpoint()); });
    invalid([](auto& value) { value.mutable_metadata()->mutable_shards(0)->set_root_chunk_id("."); });
    invalid([](auto& value) { value.mutable_fmetas(0)->set_id(".."); });
    invalid([](auto& value) { value.set_cluster_id("different"); });
    invalid([](auto& value) { value.mutable_metadata()->set_capacity(2097152); });
    invalid([](auto& value) { value.mutable_metadata()->set_checkpoint_interval_ms(1); });
    invalid([](auto& value) { value.mutable_metadata()->mutable_shards(0)->set_root_chunk_id("different-root"); });
    invalid([](auto& value) { value.mutable_scheduling()->set_replicas(0); });
    invalid([](auto& value) { value.mutable_scheduling()->set_operator_timeout_ms(999); });
    invalid([](auto& value) { value.mutable_scheduling()->set_failure_grace_ms(86400001); });
    wire::SetShardHostsRequest hosts; hosts.set_shard_id(1); hosts.add_fmeta_ids("m1");
    hosts.set_expected_revision(initial.revision() + 1);
    unit::expect<master::Error>([&] { store.set_shard_hosts(hosts); });
    hosts.set_expected_revision(initial.revision()); store.set_shard_hosts(hosts);
    check(listing(store).metadata().shards(0).fmeta_ids_size() == 1, "host assignment did not change");
    wire::RemoveMetaRequest remove; remove.set_id("m0");
    unit::expect<master::Error>([&] { store.remove_meta(remove); });
    hosts.clear_expected_revision(); hosts.set_shard_id(2); store.set_shard_hosts(hosts);
    store.remove_meta(remove);
    check(listing(store).fmetas_size() == 1, "unreferenced FMeta removal failed");
    hosts.clear_fmeta_ids(); store.set_shard_hosts(hosts);
    check(listing(store).metadata().shards(1).fmeta_ids().empty(), "unassign must retain shard root");
}
void scheduling_configuration_cas_and_restart() {
    Directory directory;
    std::string committed;
    {
        master::Store store(directory.path);
        wire::ApplyConfigRequest seed; *seed.mutable_topology() = topology(); store.apply_config(seed);
        wire::SetShardSchedulingRequest request; request.mutable_scheduling()->set_enabled(true);
        request.mutable_scheduling()->set_replicas(2); request.mutable_scheduling()->set_balance_leaders(false);
        request.set_expected_revision(listing(store).revision() + 1);
        unit::expect<master::Error>([&] { store.set_shard_scheduling(request); });
        request.set_expected_revision(listing(store).revision()); store.set_shard_scheduling(request);
        wire::SetMetaRequest drain; *drain.mutable_meta() = listing(store).fmetas(0); drain.mutable_meta()->set_draining(true);
        store.set_meta(drain);
        const auto saved = listing(store);
        check(saved.scheduling().enabled() && !saved.scheduling().balance_leaders() && saved.fmetas(0).draining(), "scheduler settings not committed");
        committed = saved.SerializeAsString();
    }
    master::Store restarted(directory.path);
    check(listing(restarted).SerializeAsString() == committed, "scheduler configuration/drain lost on restart");
}
void set_snapshot_envelope(meta::wire::PushConfigurationRequest& push) {
    const chunkstore::config_sync::Image image(push.snapshot());
    push.set_protocol_version(1);
    push.set_configuration_revision(image.snapshot.revision());
    push.set_configuration_checksum(image.checksum);
}
meta::wire::PushConfigurationRequest request(master::Store& store) {
    store.enable_fha_blob_catalog(); store.enable_fha_configuration("master-layout");
    meta::wire::PushConfigurationRequest result; *result.mutable_snapshot() = store.configuration_seed();
    store.apply_configuration(result.snapshot()); store.list(*result.mutable_observations()); set_snapshot_envelope(result); return result;
}
void runtime_budget_update() {
    Directory directory; master::Store source(directory.path / "source");
    wire::ApplyConfigRequest seed; *seed.mutable_topology() = topology(); source.apply_config(seed);
    auto push = request(source); meta::wire::MetaStatus result;
    meta::Runtime runtime(directory.path / "meta", "m0", "test-cluster", "127.0.0.1:19100", std::chrono::milliseconds(500));
    runtime.push(push, result);
    std::this_thread::sleep_for(std::chrono::milliseconds(550)); // Fresh config must reopen an expired owner.
    auto next = push; next.mutable_snapshot()->set_revision(push.snapshot().revision() + 1);
    auto* layout = next.mutable_snapshot()->mutable_topology()->mutable_metadata();
    layout->set_fsm_byte_limit(1000000); layout->set_proposal_byte_limit(65536); layout->set_checkpoint_interval_ms(1000);
    *next.mutable_observations()->mutable_topology() = next.snapshot().topology(); set_snapshot_envelope(next);
    runtime.push(next, result); check(result.ready(), "runtime policy update stopped serving");
    {
        meta::Runtime::Call call(runtime);
        ::fstore::fha::control::v1::ShardRequest query; query.set_shard_id(1);
        ::fstore::fha::control::v1::StatusResponse status;
        brpc::Controller controller; brpc::ControllerPrivateAccessor(&controller).set_request_protocol(brpc::PROTOCOL_BAIDU_STD); call.control().Status(&controller, &query, &status, nullptr);
        check(status.status().code() == ::fstore::fha::v1::OK && status.shard().fsm_byte_limit() == 1000000 &&
              status.shard().proposal_byte_limit() == 65536, "runtime budget not applied on existing owner");
    }
    runtime.push(next, result); check(result.ready(), "repeated runtime update failed");
}
void push_version_identity_and_restart() {
    Directory directory; master::Store source(directory.path / "source");
    wire::ApplyConfigRequest seed; *seed.mutable_topology() = topology(); source.apply_config(seed);
    auto push = request(source);
    meta::wire::MetaStatus status;
    {
        meta::Runtime runtime(directory.path / "meta", "m0", "test-cluster", "127.0.0.1:19100", std::chrono::milliseconds(500));
        runtime.status(status); check(!status.ready(), "fresh runtime served without push");
        unit::expect<master::Error>([&] { meta::Runtime::Call call(runtime); });
        runtime.push(push, status); check(status.ready() && status.local_shards_size() == 2, "multiple shards not installed");
        { meta::Runtime::Call call(runtime); }
        runtime.push(push, status); check(status.ready(), "idempotent push failed");
        auto wrong = push; wrong.clear_protocol_version();
        unit::expect<master::Error>([&] { runtime.push(wrong, status); });
        wrong = push; wrong.mutable_snapshot()->mutable_topology()->set_cluster_id("wrong");
        unit::expect<master::Error>([&] { runtime.push(wrong, status); });
        wrong = push; wrong.mutable_observations()->mutable_topology()->set_revision(100);
        unit::expect<master::Error>([&] { runtime.push(wrong, status); });
        wrong = push; wrong.mutable_snapshot()->mutable_topology()->mutable_fmetas(0)->set_disabled(true);
        *wrong.mutable_observations()->mutable_topology() = wrong.snapshot().topology(); set_snapshot_envelope(wrong);
        unit::expect<master::Error>([&] { runtime.push(wrong, status); }); // same version, different content
        std::this_thread::sleep_for(std::chrono::milliseconds(550)); runtime.status(status);
        check(!status.ready(), "expired topology still authorizes service");
        unit::expect<master::Error>([&] { meta::Runtime::Call call(runtime); });
        runtime.push(push, status); check(status.ready(), "refresh did not reopen service");
        auto newer = push; newer.mutable_snapshot()->set_revision(2);
        newer.mutable_snapshot()->mutable_topology()->mutable_fmetas(0)->set_endpoint("127.0.0.1:19999");
        *newer.mutable_observations()->mutable_topology() = newer.snapshot().topology(); set_snapshot_envelope(newer);
        runtime.push(newer, status);
        check(!status.ready() && status.local_shards().empty(), "old endpoint retained ownership");
        unit::expect<master::Error>([&] { runtime.push(push, status); });
        push = newer;
    }
    meta::Runtime restarted(directory.path / "meta", "m0", "test-cluster", "127.0.0.1:19999");
    restarted.status(status); check(!status.ready(), "backup authorized restarted runtime");
    auto old = push; old.mutable_snapshot()->set_revision(1); set_snapshot_envelope(old);
    unit::expect<master::Error>([&] { restarted.push(old, status); });
    restarted.push(push, status); check(status.ready(), "same committed version did not restore backup");
    push.mutable_snapshot()->set_revision(3); push.mutable_snapshot()->mutable_topology()->mutable_fmetas(0)->set_disabled(true);
    *push.mutable_observations()->mutable_topology() = push.snapshot().topology(); set_snapshot_envelope(push);
    restarted.push(push, status); check(!status.ready(), "disabled runtime accepted data calls");
}
void delta_order_retry_and_restart() {
    namespace cfg = chunkstore::config_sync;
    Directory directory; master::Store source(directory.path / "source");
    wire::ApplyConfigRequest seed; *seed.mutable_topology() = topology(); source.apply_config(seed);
    auto initial = request(source); cfg::Image first(initial.snapshot());
    auto value = first.snapshot; value.set_revision(2); value.mutable_topology()->mutable_fmetas(1)->set_disabled(true);
    cfg::Image second(value);
    value.set_revision(3); value.mutable_topology()->mutable_fmetas(1)->set_disabled(false);
    cfg::Image third(value);
    auto full = cfg::prepare(first, nullptr, initial.observations());
    auto delta = cfg::prepare(second, &first, initial.observations());
    auto future = cfg::prepare(third, &second, initial.observations());
    check(delta.has_delta() && future.has_delta(), "fixture did not select delta");
    meta::wire::MetaStatus status;
    {
        meta::Runtime runtime(directory.path / "meta", "m0", "test-cluster", "127.0.0.1:19100", std::chrono::milliseconds(500));
        runtime.push(delta, status); check(status.need_snapshot() && !status.ready(), "delta authorized fresh runtime");
        runtime.push(full, status); check(cfg::acknowledged(first, status) && status.full_pushes() == 1, "initial full not acknowledged");
        runtime.push(future, status); check(status.need_snapshot() && status.configuration_revision() == 1, "out-of-order delta applied");
        auto malformed = delta; malformed.mutable_delta()->mutable_patch()->add_fields()->set_number(999);
        unit::expect<std::invalid_argument>([&] { runtime.push(malformed, status); });
        runtime.status(status); check(status.configuration_revision() == 1 && status.ready(), "rejected delta altered active state");
        runtime.push(delta, status); check(cfg::acknowledged(second, status) && status.delta_pushes() == 1, "delta not installed");
        runtime.push(delta, status); check(cfg::acknowledged(second, status) && status.delta_pushes() == 2, "lost ACK retry not idempotent");
        runtime.push(future, status); check(cfg::acknowledged(third, status), "contiguous delta failed");
        runtime.push(delta, status); check(status.need_snapshot() && status.configuration_revision() == 3, "old delta rolled back state");
        auto refresh = cfg::prepare(third, &third, initial.observations());
        runtime.push(refresh, status); check(status.refresh_pushes() == 1 && status.ready(), "idle refresh failed");
        const auto bytes = status.sync_bytes();
        std::this_thread::sleep_for(std::chrono::milliseconds(550));
        runtime.push(delta, status); check(status.need_snapshot() && !status.ready() && status.sync_bytes() == bytes, "rejected push renewed freshness");
        runtime.push(refresh, status); check(status.ready() && status.refresh_pushes() == 2, "valid refresh did not renew config");
    }
    meta::Runtime restarted(directory.path / "meta", "m0", "test-cluster", "127.0.0.1:19100");
    restarted.push(cfg::prepare(third, &third, initial.observations()), status);
    check(status.need_snapshot() && !status.ready(), "backup authorized refresh after restart");
    restarted.push(future, status); check(status.need_snapshot(), "restart accepted missing delta base");
    restarted.push(cfg::prepare(third, nullptr, initial.observations()), status);
    check(status.ready() && cfg::acknowledged(third, status) && status.full_pushes() == 1, "full fallback failed after restart");
}

void concurrent_worker_reassignment() {
    Directory directory; master::Store source(directory.path / "source");
    wire::ApplyConfigRequest seed; *seed.mutable_topology() = topology(); source.apply_config(seed);
    const auto initial = request(source);
    std::vector<std::future<void>> nodes;
    // Repeatedly construct and retire the real owner threads while other
    // runtimes do the same. This exercises startup state and route lifetimes
    // used by Pool provisioning and scheduler reassignment.
    for (unsigned node = 0; node < 4; ++node) nodes.push_back(std::async(std::launch::async, [&, node] {
        meta::Runtime runtime(directory.path / ("meta-" + std::to_string(node)), "m0", "test-cluster", "127.0.0.1:19100");
        auto push = initial;
        for (unsigned turn = 0; turn < 24; ++turn) {
            const bool assigned = turn % 2 == 0;
            push.mutable_snapshot()->set_revision(turn + 1);
            auto* topology = push.mutable_snapshot()->mutable_topology();
            topology->set_revision(turn + 2);
            for (auto& shard : *topology->mutable_metadata()->mutable_shards()) {
                shard.clear_fmeta_ids();
                if (assigned) shard.add_fmeta_ids("m0");
                shard.add_fmeta_ids("m1");
            }
            *push.mutable_observations()->mutable_topology() = *topology; set_snapshot_envelope(push);
            meta::wire::MetaStatus status; runtime.push(push, status);
            check(status.ready() == assigned && status.local_shards_size() == (assigned ? 2 : 0), "reassignment exposed incomplete worker startup");
            if (assigned) { meta::Runtime::Call call(runtime); }
        }
    }));
    for (auto& node : nodes) node.get();
}

}
int main() { return unit::run({{"online owner capacity update", runtime_budget_update}, {"topology resources and invariants", resources_and_validation},
    {"scheduler configuration CAS and restart", scheduling_configuration_cas_and_restart},
    {"push identity/version, expiry, revocation and restart", push_version_identity_and_restart},
    {"delta order, lost ACK, freshness and restart fallback", delta_order_retry_and_restart},
    {"concurrent worker startup and reassignment", concurrent_worker_reassignment}}); }
