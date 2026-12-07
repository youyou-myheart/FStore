#include "fmaster/shard_scheduler_policy.hpp"
#include "support/unit.hpp"
#include <algorithm>
#include <map>

namespace s = chunkstore::master::scheduling;
namespace w = fstore::master::v1;
using unit::check;
namespace {
constexpr std::uint64_t now = 1000000;
w::ListResponse fixture(unsigned shards = 4) {
    w::ListResponse r; auto* t = r.mutable_topology(); t->set_revision(5);
    auto* c = t->mutable_scheduling(); c->set_enabled(true); c->set_cooldown_ms(0);
    c->set_failure_grace_ms(1000); c->set_operator_timeout_ms(10000);
    for (unsigned i = 0; i < 4; ++i) {
        const auto name = "m" + std::to_string(i);
        auto* n = t->add_fmetas(); n->set_id(name);
        auto* o = r.add_fmetas(); o->set_node_id(name); o->set_online(true); o->set_ready(true);
        o->set_topology_revision(5); o->set_observed_unix_ms(now);
    }
    for (unsigned i = 0; i < shards; ++i) {
        auto* shard = t->mutable_metadata()->add_shards(); shard->set_id(i + 1);
        for (unsigned j = 0; j < 2; ++j) {
            shard->add_fmeta_ids("m" + std::to_string(j));
            auto* o = r.mutable_fmetas(j); o->add_local_shards(i + 1);
            auto* p = o->add_shards(); p->set_shard_id(i + 1); p->set_leader(j == 0);
            p->set_manifest_id("manifest"); p->set_slot(4); p->set_last_lsn(10); p->set_last_applied(10);
        }
    }
    return r;
}
void publish(w::ListResponse& r, const s::Decision& d) {
    *r.mutable_topology() = d.topology;
    r.mutable_topology()->set_revision(r.topology().revision() + 1);
    for (auto& o : *r.mutable_fmetas()) o.set_topology_revision(r.topology().revision());
}
w::MetaShardObservation* install(w::ListResponse& r, const std::string& node, unsigned id, std::uint64_t applied = 10) {
    for (auto& o : *r.mutable_fmetas()) if (o.node_id() == node) {
        o.set_ready(true); o.add_local_shards(id);
        auto* p = o.add_shards(); p->set_shard_id(id); p->set_slot(4); p->set_manifest_id("manifest");
        p->set_last_lsn(applied); p->set_last_applied(applied); return p;
    }
    throw std::runtime_error("missing node");
}
void opt_in_validation_and_filters() {
    auto r = fixture();
    r.mutable_topology()->mutable_scheduling()->set_enabled(false);
    check(!s::next(r, now), "disabled scheduler changed assignments");
    r.mutable_topology()->mutable_scheduling()->set_enabled(true);
    auto d = s::next(r, now); check(d && d->topology.schedule_state().active().scheduler() == "balance-shard", "balance scheduler missing");
    for (unsigned i = 2; i < 4; ++i) r.mutable_topology()->mutable_fmetas(i)->set_draining(true);
    r.mutable_topology()->mutable_scheduling()->set_balance_leaders(false);
    check(!s::next(r, now), "draining destination selected");
    for (unsigned i = 2; i < 4; ++i) { r.mutable_topology()->mutable_fmetas(i)->set_draining(false); r.mutable_fmetas(i)->set_topology_revision(4); }
    check(!s::next(r, now), "stale configuration destination selected");
    r.mutable_topology()->mutable_scheduling()->set_replicas(0);
    unit::expect<std::invalid_argument>([&] { s::validate(r.topology()); });
}
void staged_move_and_manual_cancel() {
    auto r = fixture(); auto first = s::next(r, now); check(bool(first), "no move planned");
    const auto op = first->topology.schedule_state().active();
    check(op.kind() == w::MOVE_HOST && op.source() == "m1" && op.target() == "m2", "move must prefer follower and light destination");
    check(first->topology.metadata().shards(0).fmeta_ids_size() == 3, "source removed before catch-up");
    publish(r, *first); check(!s::next(r, now), "uninstalled target accepted");
    auto* p = install(r, op.target(), op.shard_id(), 9);
    check(!s::next(r, now), "lagging target accepted"); p->set_last_applied(10);
    p->set_manifest_id("old"); check(!s::next(r, now), "different generation accepted"); p->set_manifest_id("manifest");
    auto done = s::next(r, now); check(done && !done->topology.schedule_state().has_active() && done->topology.schedule_state().completed() == 1, "move not completed");
    check(done->topology.metadata().shards(0).fmeta_ids_size() == 2, "old host not removed after catch-up");
    r.mutable_topology()->mutable_metadata()->mutable_shards(0)->clear_fmeta_ids();
    auto cancelled = s::next(r, now); check(cancelled && cancelled->topology.schedule_state().failed() == 1, "manual placement edit not detected");
}
void failure_grace_and_timeout() {
    auto r = fixture(1); r.mutable_topology()->mutable_scheduling()->set_balance_shards(false);
    r.mutable_topology()->mutable_scheduling()->set_balance_leaders(false);
    auto* failed = r.mutable_fmetas(1); failed->set_online(false); failed->set_failure_since_unix_ms(now - 999);
    check(!s::next(r, now), "failure grace ignored"); failed->set_failure_since_unix_ms(now - 1000);
    auto d = s::next(r, now); check(d && d->topology.schedule_state().active().scheduler() == "replica-checker", "failed host not replaced");
    publish(r, *d); auto timed = s::next(r, now + 10001);
    check(timed && timed->topology.schedule_state().failed() == 1 && timed->topology.metadata().shards(0).fmeta_ids_size() == 3,
          "timeout discarded an assigned host");
    r.mutable_topology()->mutable_scheduling()->set_enabled(false);
    check(!s::next(r, now + 10001), "pause advanced in-flight operator");
}
void leader_transfer_is_durable_and_confirmed() {
    auto r = fixture(); auto* c = r.mutable_topology()->mutable_scheduling(); c->set_balance_shards(false);
    auto d = s::next(r, now); check(d && d->topology.schedule_state().active().kind() == w::TRANSFER_LEADER, "leader balancing missing");
    publish(r, *d); auto command = s::next(r, now);
    check(command && command->campaign_target == "m1" && command->topology.schedule_state().active().attempts() == 1,
          "leader intent not persisted before RPC");
    check(command->transfer_source == "m0" && command->transfer_manifest == "manifest",
          "scheduler did not address the observed leader and generation");
    publish(r, *command); check(!s::next(r, now + 1), "ambiguous campaign retried immediately");
    auto retry = s::next(r, now + 3000); check(retry && retry->campaign_target == "m1", "lost command not retried");
    // Simulate FMaster restart by round-tripping only persisted state.
    w::Topology restored; check(restored.ParseFromString(r.topology().SerializeAsString()), "roundtrip failed");
    *r.mutable_topology() = restored;
    auto* target = r.mutable_fmetas(1)->mutable_shards(0); target->set_leader(true); target->set_slot(5); target->set_manifest_id("new");
    // Old primary's stale local role must not hide the newer Paxos generation.
    auto done = s::next(r, now + 2); check(done && done->topology.schedule_state().completed() == 1 && done->campaign_target.empty(),
        "new-generation leader not confirmed after restart");
}
void add_remove_and_drain() {
    auto r = fixture(1); auto* shard = r.mutable_topology()->mutable_metadata()->mutable_shards(0);
    shard->mutable_fmeta_ids()->RemoveLast();
    auto add = s::next(r, now); check(add && add->topology.schedule_state().active().kind() == w::ADD_HOST, "missing host not added");
    r = fixture(1); r.mutable_topology()->mutable_metadata()->mutable_shards(0)->add_fmeta_ids("m2"); install(r, "m2", 1);
    auto trim = s::next(r, now); check(trim && trim->topology.schedule_state().active().kind() == w::REMOVE_HOST, "extra host not trimmed");
    publish(r, *trim); auto done = s::next(r, now); check(done && done->topology.metadata().shards(0).fmeta_ids_size() == 2, "trim did not preserve replicas");
    r = fixture(1); r.mutable_topology()->mutable_fmetas(0)->set_draining(true);
    auto move = s::next(r, now); check(move && move->topology.schedule_state().active().source() == "m0", "draining host not evacuated");
    publish(r, *move); install(r, "m2", 1);
    auto transfer = s::next(r, now); check(transfer && transfer->campaign_target == "m2" && transfer->topology.metadata().shards(0).fmeta_ids_size() == 3,
        "primary removed before transfer");
}
void convergence() {
    auto r = fixture(8);
    std::map<unsigned, std::string> primaries;
    for (unsigned round = 0; round < 100; ++round) {
        auto d = s::next(r, now); if (!d) break;
        const auto target = d->campaign_target; const auto shard_id = d->shard_id;
        publish(r, *d);
        for (auto& o : *r.mutable_fmetas()) { o.clear_shards(); o.clear_local_shards(); }
        // Stable deterministic primaries, overridden by confirmed campaign.
        if (!target.empty()) primaries[shard_id] = target;
        for (const auto& shard : r.topology().metadata().shards()) {
            auto& primary = primaries[shard.id()];
            if (std::find(shard.fmeta_ids().begin(), shard.fmeta_ids().end(), primary) == shard.fmeta_ids().end()) primary = shard.fmeta_ids(0);
            for (const auto& host : shard.fmeta_ids()) install(r, host, shard.id())->set_leader(host == primary);
        }
    }
    check(!r.topology().schedule_state().has_active() && !s::next(r, now), "scheduler did not converge");
    std::map<std::string, unsigned> hosts, leaders;
    for (const auto& o : r.fmetas()) { hosts[o.node_id()] = o.local_shards_size(); for (const auto& p : o.shards()) leaders[o.node_id()] += p.leader(); }
    for (const auto& [id, count] : hosts) { check(count == 4, "host counts not balanced"); check(leaders[id] == 2, "leader counts not balanced"); }
}
void stale_observations_and_excess_after_timeout() {
    auto r = fixture(1);
    auto* c = r.mutable_topology()->mutable_scheduling(); c->set_balance_shards(false); c->set_balance_leaders(false);
    r.mutable_topology()->mutable_metadata()->mutable_shards(0)->add_fmeta_ids("m2");
    install(r, "m2", 1);
    r.mutable_fmetas(1)->set_online(false); r.mutable_fmetas(1)->set_failure_since_unix_ms(now - 5000);
    auto trim = s::next(r, now);
    check(trim && trim->topology.schedule_state().active().kind() == w::REMOVE_HOST &&
          trim->topology.schedule_state().active().source() == "m1", "extra failed host caused another unnecessary copy");
    publish(r, *trim);
    r.mutable_fmetas(2)->set_observed_unix_ms(now - 10001);
    check(!s::next(r, now), "stale progress permitted host deletion");
    r.mutable_fmetas(2)->set_observed_unix_ms(now);
    r.mutable_fmetas(2)->mutable_shards(0)->set_error("quorum unavailable");
    check(!s::next(r, now), "failed progress query permitted host deletion");
    r.mutable_fmetas(2)->mutable_shards(0)->clear_error();
    r.mutable_fmetas(2)->mutable_shards(0)->set_leader(true);
    check(!s::next(r, now), "ambiguous same-generation primaries permitted deletion");
    r.mutable_fmetas(2)->mutable_shards(0)->set_leader(false);
    auto completed = s::next(r, now); check(bool(completed), "fresh progress did not release operator");
    publish(r, *completed); r.mutable_topology()->mutable_scheduling()->set_cooldown_ms(1000);
    r.mutable_topology()->mutable_metadata()->mutable_shards(0)->mutable_fmeta_ids()->RemoveLast();
    check(!s::next(r, now + 999) && s::next(r, now + 1000), "operator cooldown ignored");
}
}
int main() { return unit::run({{"configuration and eligibility", opt_in_validation_and_filters},
    {"add catch-up remove and external edits", staged_move_and_manual_cancel}, {"failure grace pause and timeout", failure_grace_and_timeout},
    {"durable leader transfer and uncertain RPC", leader_transfer_is_durable_and_confirmed}, {"replica count and drain", add_remove_and_drain},
    {"host and leader convergence", convergence}, {"stale progress, ambiguous primaries and timeout cleanup", stale_observations_and_excess_after_timeout}}); }
