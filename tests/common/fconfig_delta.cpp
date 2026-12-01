#include "common/config/fconfig_delta.hpp"
#include "support/unit.hpp"
#include <iostream>
#include <functional>

namespace cfg = chunkstore::config_sync;
namespace wire = fstore::master::v1;
using unit::check;
namespace {
wire::ConfigurationSnapshot fixture(unsigned count = 1000) {
    wire::ConfigurationSnapshot value; value.set_revision(1); value.set_layout_identity("layout");
    auto* topology = value.mutable_topology(); topology->set_cluster_id("cluster"); topology->set_revision(1);
    for (unsigned i = 0; i < 10; ++i) {
        auto* node = topology->add_servers(); node->set_id("s" + std::to_string(i)); node->set_endpoint("127.0.0.1:" + std::to_string(8100 + i));
        auto* disk = node->add_disks(); disk->set_id("d"); disk->set_path("/data/chunks");
        auto* meta = topology->add_fmetas(); meta->set_id("m" + std::to_string(i)); meta->set_endpoint("127.0.0.1:" + std::to_string(9100 + i));
    }
    auto* layout = topology->mutable_metadata(); layout->set_bucket_count(16); layout->set_capacity(8388608);
    for (unsigned i = 0; i < 5; ++i) layout->add_voter_endpoints(topology->servers(i).endpoint());
    for (unsigned i = 0; i < 2; ++i) {
        auto* shard = layout->add_shards(); shard->set_id(i); shard->set_root_chunk_id("root-" + std::to_string(i));
        auto* range = shard->add_buckets(); range->set_begin(i * 8); range->set_end((i + 1) * 8);
        shard->add_fmeta_ids("m0"); shard->add_fmeta_ids("m1");
    }
    auto* catalog = value.mutable_catalog(); catalog->set_revision(1); catalog->set_next_space_id(2);
    catalog->set_fha_blob_catalog(true); catalog->set_fha_configuration(true);
    auto* state = catalog->add_spaces(); state->mutable_space()->set_id(1); state->mutable_space()->set_name("logs");
    auto* range = state->add_ranges(); range->set_begin(0); range->set_end(count);
    for (unsigned i = 0; i < count; ++i) {
        auto* pg = state->add_overrides(); pg->set_id(i); pg->set_epoch(1); pg->set_active(true);
        for (unsigned j = 0; j < 3; ++j) {
            auto* replica = pg->add_replicas(); replica->set_server_id(topology->servers(j).id()); replica->set_endpoint(topology->servers(j).endpoint());
        }
    }
    auto* recovery = catalog->add_recoveries(); recovery->set_id(1); recovery->set_space_name("logs"); recovery->set_pg_id(1);
    return value;
}
cfg::Image next(const cfg::Image& image, const std::function<void(wire::ConfigurationSnapshot&)>& change) {
    auto value = image.snapshot; value.set_revision(value.revision() + 1); change(value); return cfg::Image(std::move(value));
}
void roundtrip_and_size() {
    cfg::Image base(fixture());
    auto target = next(base, [](auto& value) {
        value.mutable_topology()->mutable_servers(1)->mutable_disks(0)->set_disabled(true);
        value.mutable_topology()->mutable_fmetas(1)->set_disabled(true);
        value.mutable_topology()->mutable_metadata()->mutable_shards(0)->set_fmeta_ids(1, "m2");
        value.mutable_catalog()->mutable_spaces(0)->mutable_overrides(500)->set_epoch(2);
        value.mutable_catalog()->mutable_recoveries(0)->set_cursor("chunk-123");
    });
    auto delta = cfg::difference(base, target); check(bool(delta), "delta missing");
    check(cfg::apply(base, *delta).SerializeAsString() == target.bytes, "nested patch differs from full snapshot");
    check(delta->ByteSizeLong() < target.bytes.size() / 20, "sparse change retransmitted large PG list");
    wire::ListResponse observations;
    auto request = cfg::prepare(target, &base, true, observations);
    check(request.has_delta() && !request.has_snapshot() && !request.observations().has_topology(), "delta sent duplicate topology");
    auto refresh = cfg::prepare(target, &target, true, observations);
    check(!refresh.has_snapshot() && !refresh.has_delta() && refresh.ByteSizeLong() < 64, "idle round retransmitted config");
    std::cout << "sparse fixture: full=" << target.bytes.size() << " delta=" << delta->ByteSizeLong() << " refresh=" << refresh.ByteSizeLong() << " bytes\n";
    for (const std::function<void(wire::ConfigurationSnapshot&)>& change : std::vector<std::function<void(wire::ConfigurationSnapshot&)>>{
        std::function<void(wire::ConfigurationSnapshot&)>([](auto& v) { v.mutable_catalog()->mutable_spaces(0)->add_overrides()->set_id(1000); }),
        [](auto& v) { v.mutable_catalog()->mutable_spaces(0)->mutable_overrides()->DeleteSubrange(300, 2); },
        [](auto& v) { v.mutable_topology()->mutable_servers(1)->clear_disks(); },
        [](auto& v) { v.mutable_topology()->clear_metadata(); },
        [](auto& v) { v.mutable_catalog()->clear_recoveries(); v.mutable_catalog()->set_next_space_id(0); },
        [](auto& v) { v.mutable_catalog()->add_failures()->set_server_id("s2"); },
    }) {
        auto changed = next(target, change); auto patch = cfg::difference(target, changed);
        check(patch && cfg::apply(target, *patch).SerializeAsString() == changed.bytes, "list append/delete or field clear failed");
    }
    auto appended = next(base, [](auto& v) { v.mutable_catalog()->mutable_spaces(0)->add_overrides()->set_id(1000); });
    check(cfg::difference(base, appended)->ByteSizeLong() < 128, "append retransmitted existing overrides");
}
void failures_atomic_and_fallback() {
    cfg::Image base(fixture(0));
    auto target = next(base, [](auto& v) { v.mutable_topology()->mutable_servers(0)->set_disabled(true); });
    const auto original = base.bytes;
    auto good = *cfg::difference(base, target);
    auto bad = good; bad.set_base_revision(90); unit::expect<std::invalid_argument>([&] { cfg::apply(base, bad); });
    bad = good; bad.set_base_checksum(good.base_checksum() ^ 1); unit::expect<std::invalid_argument>([&] { cfg::apply(base, bad); });
    bad = good; bad.set_checksum(good.checksum() ^ 1); unit::expect<std::invalid_argument>([&] { cfg::apply(base, bad); });
    bad = good; *bad.mutable_patch()->add_fields() = good.patch().fields(0);
    unit::expect<std::invalid_argument>([&] { cfg::apply(base, bad); });
    bad = good; bad.mutable_patch()->mutable_fields(0)->set_number(999);
    unit::expect<std::invalid_argument>([&] { cfg::apply(base, bad); });
    bad = good; bad.mutable_patch()->mutable_fields(0)->set_replacement(target.bytes);
    unit::expect<std::invalid_argument>([&] { cfg::apply(base, bad); });
    bad = good; bad.mutable_patch()->mutable_fields(0)->set_size(UINT32_MAX);
    unit::expect<std::invalid_argument>([&] { cfg::apply(base, bad); });
    check(base.bytes == original && base.snapshot.SerializeAsString() == original, "rejected patch mutated base");
    wire::ListResponse observations;
    check(cfg::prepare(target, nullptr, true, observations).has_snapshot(), "missing base not full");
    auto legacy = cfg::prepare(target, &base, false, observations);
    check(legacy.has_snapshot() && legacy.observations().has_topology(), "old peer cannot read full push");
    auto unknown = target.snapshot; unknown.GetReflection()->MutableUnknownFields(&unknown)->AddVarint(100, 42);
    check(cfg::prepare(cfg::Image(unknown), &base, true, observations).has_snapshot(), "unknown schema fields not full fallback");
    wire::ConfigurationSnapshot empty; empty.set_revision(1);
    cfg::Image tiny(empty); empty.set_revision(2); cfg::Image tiny_next(empty);
    check(cfg::prepare(tiny_next, &tiny, true, observations).has_snapshot(), "larger delta not replaced with full");
}
void history_and_ack() {
    cfg::History history(2, 1024 * 1024); auto first = history.remember(fixture());
    check(first == history.remember(first->snapshot), "unchanged version copied into history");
    std::weak_ptr<const cfg::Image> peer = first;
    auto state = first->snapshot; first.reset(); state.set_revision(2); history.remember(state);
    state.set_revision(3); auto latest = history.remember(state);
    check(peer.expired(), "disconnected peer pinned evicted snapshot");
    auto current = state; current.set_revision(2); unit::expect<std::invalid_argument>([&] { history.remember(current); });
    current = state; current.set_layout_identity("different"); unit::expect<std::invalid_argument>([&] { history.remember(current); });
    cfg::History byte_bound(16, 1); auto image = byte_bound.remember(fixture()); std::weak_ptr<const cfg::Image> old = image;
    image.reset(); byte_bound.remember(state); check(old.expired(), "byte budget ignored");
    cfg::wire::MetaStatus response; response.mutable_status(); response.set_supports_delta(true);
    response.set_configuration_revision(state.revision()); response.set_configuration_checksum(latest->checksum);
    check(cfg::acknowledged(*latest, response), "matching ACK rejected");
    response.set_need_snapshot(true); check(!cfg::acknowledged(*latest, response), "resync request advanced ACK");
    response.set_need_snapshot(false); response.set_configuration_checksum(latest->checksum ^ 1);
    check(!cfg::acknowledged(*latest, response), "wrong checksum advanced ACK");
}
}
int main() { return unit::run({{"recursive sparse patches and wire size", roundtrip_and_size},
    {"atomic rejection and full fallback", failures_atomic_and_fallback}, {"bounded history and exact ACK", history_and_ack}}); }
