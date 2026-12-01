#include "shard_scheduler_policy.hpp"
#include <algorithm>
#include <limits>
#include <map>
#include <set>
#include <stdexcept>
#include <vector>

namespace chunkstore::master::scheduling {
namespace {
std::uint32_t replicas(const wire::ShardScheduling& c) { return c.has_replicas() ? c.replicas() : 2; }
std::uint64_t grace(const wire::ShardScheduling& c) { return c.has_failure_grace_ms() ? c.failure_grace_ms() : 60000; }
std::uint64_t cooldown(const wire::ShardScheduling& c) { return c.has_cooldown_ms() ? c.cooldown_ms() : 5000; }
std::uint64_t timeout(const wire::ShardScheduling& c) { return c.has_operator_timeout_ms() ? c.operator_timeout_ms() : 120000; }
bool elapsed(std::uint64_t now, std::uint64_t start, std::uint64_t duration) { return now >= start && now - start >= duration; }
template<class Range> bool has(const Range& values, const std::string& id) { return std::find(values.begin(), values.end(), id) != values.end(); }
struct Node {
    const wire::FMeta* config = nullptr;
    const wire::MetaObservation* observed = nullptr;
    bool live = false;
    unsigned hosts = 0, leaders = 0;
};
struct View {
    const wire::ListResponse& input;
    std::map<std::string, Node> nodes;
    View(const wire::ListResponse& in, std::uint64_t now) : input(in) {
        for (const auto& config : in.topology().fmetas()) {
            auto& n = nodes[config.id()]; n.config = &config;
            for (const auto& o : in.fmetas()) if (o.node_id() == config.id()) { n.observed = &o; break; }
            n.live = !config.disabled() && n.observed && n.observed->online() && n.observed->error().empty() &&
                n.observed->topology_revision() == in.topology().revision() && now >= n.observed->observed_unix_ms() &&
                now - n.observed->observed_unix_ms() <= 10000;
        }
        for (const auto& shard : in.topology().metadata().shards()) {
            for (const auto& host : shard.fmeta_ids()) if (nodes.contains(host)) ++nodes.at(host).hosts;
            const auto primary = leader(shard);
            if (!primary.empty()) ++nodes.at(primary).leaders;
        }
    }
    bool destination(const std::string& id) const {
        auto it = nodes.find(id); return it != nodes.end() && it->second.live && !it->second.config->draining();
    }
    const wire::MetaShardObservation* report(const std::string& id, std::uint32_t shard) const {
        const auto it = nodes.find(id);
        if (it == nodes.end() || !it->second.live || !it->second.observed->ready()) return nullptr;
        const auto& o = *it->second.observed;
        if (std::find(o.local_shards().begin(), o.local_shards().end(), shard) == o.local_shards().end()) return nullptr;
        for (const auto& s : o.shards()) if (s.shard_id() == shard && s.error().empty() && !s.manifest_id().empty()) return &s;
        return nullptr;
    }
    std::string leader(const wire::MetadataShard& shard) const {
        const wire::MetaShardObservation* best = nullptr;
        std::string id;
        bool ambiguous = false;
        for (const auto& host : shard.fmeta_ids()) {
            const auto* r = report(host, shard.id());
            if (!r || !r->leader()) continue;
            if (!best || r->slot() > best->slot()) { best = r; id = host; ambiguous = false; }
            else if (r->slot() == best->slot()) ambiguous = true;
        }
        return ambiguous ? std::string{} : id;
    }
    bool caught_up(const std::string& id, const wire::MetadataShard& shard, std::uint64_t minimum) const {
        const auto* r = report(id, shard.id());
        if (!r || r->last_applied() < minimum) return false;
        const auto primary = leader(shard);
        if (primary.empty()) return false;
        const auto* p = report(primary, shard.id());
        return r->slot() == p->slot() && r->manifest_id() == p->manifest_id() && r->last_applied() >= p->last_lsn();
    }
    std::string spare(const wire::MetadataShard& shard) const {
        std::string best;
        for (const auto& [id, n] : nodes) if (destination(id) && !has(shard.fmeta_ids(), id) &&
            (best.empty() || n.hosts < nodes.at(best).hosts)) best = id;
        return best;
    }
};
wire::MetadataShard& shard_in(wire::Topology& t, std::uint32_t id) {
    for (auto& s : *t.mutable_metadata()->mutable_shards()) if (s.id() == id) return s;
    throw std::invalid_argument("scheduled shard does not exist");
}
void remove(wire::MetadataShard& shard, const std::string& source) {
    auto* hosts = shard.mutable_fmeta_ids();
    for (auto i = hosts->begin(); i != hosts->end(); ++i) if (*i == source) { hosts->erase(i); break; }
}
Decision finish(const wire::Topology& t, std::uint64_t now, const std::string& result, bool success) {
    Decision d; d.topology = t;
    auto* state = d.topology.mutable_schedule_state();
    *state->mutable_last() = state->active(); state->mutable_last()->set_result(result);
    state->clear_active(); state->set_finished_unix_ms(now);
    if (success) state->set_completed(state->completed() + 1); else state->set_failed(state->failed() + 1);
    return d;
}
Decision start(const View& v, const wire::MetadataShard& shard, wire::ShardOperatorKind kind,
               const std::string& from, const std::string& to, const std::string& scheduler, std::uint64_t now) {
    Decision d; d.topology = v.input.topology();
    auto* state = d.topology.mutable_schedule_state(); state->set_sequence(state->sequence() + 1);
    auto* op = state->mutable_active(); op->set_id(state->sequence()); op->set_kind(kind); op->set_shard_id(shard.id());
    op->set_source(from); op->set_target(to); op->set_scheduler(scheduler); op->set_started_unix_ms(now);
    const auto primary = v.leader(shard);
    if (!primary.empty()) op->set_minimum_lsn(v.report(primary, shard.id())->last_lsn());
    auto& assignment = shard_in(d.topology, shard.id());
    if ((kind == wire::ADD_HOST || kind == wire::MOVE_HOST) && !has(assignment.fmeta_ids(), to)) assignment.add_fmeta_ids(to);
    std::sort(assignment.mutable_fmeta_ids()->begin(), assignment.mutable_fmeta_ids()->end());
    *op->mutable_expected_hosts() = assignment.fmeta_ids();
    return d;
}
std::optional<Decision> check_replicas(const View& v, std::uint64_t now) {
    const auto& t = v.input.topology();
    const auto& c = t.scheduling();
    for (const auto& shard : t.metadata().shards()) {
        if (shard.provisioning()) continue;
        if (shard.fmeta_ids_size() > static_cast<int>(replicas(c))) {
            const auto primary = v.leader(shard); std::string source;
            if (!primary.empty()) {
                for (const auto& host : shard.fmeta_ids()) if (host != primary &&
                    (source.empty() || (v.destination(source) && !v.destination(host)) ||
                     (v.destination(source) == v.destination(host) && v.nodes.at(host).hosts > v.nodes.at(source).hosts))) source = host;
                if (!source.empty()) {
                    unsigned ready = 0;
                    for (const auto& h : shard.fmeta_ids()) if (h != source && v.destination(h) && v.caught_up(h, shard, 0)) ++ready;
                    if (ready >= replicas(c)) return start(v, shard, wire::REMOVE_HOST, source, primary, "replica-checker", now);
                }
            }
        }
        const auto spare = v.spare(shard);
        for (const auto& host : shard.fmeta_ids()) {
            const auto n = v.nodes.find(host);
            const bool evacuate = n == v.nodes.end() || n->second.config->disabled() || n->second.config->draining() ||
                (n->second.observed && n->second.observed->failure_since_unix_ms() &&
                 elapsed(now, n->second.observed->failure_since_unix_ms(), grace(c)));
            if (evacuate && !spare.empty() && shard.fmeta_ids_size() < 256)
                return start(v, shard, wire::MOVE_HOST, host, spare, "replica-checker", now);
        }
        if (shard.fmeta_ids_size() < static_cast<int>(replicas(c)) && !spare.empty())
            return start(v, shard, wire::ADD_HOST, {}, spare, "replica-checker", now);
    }
    return std::nullopt;
}
std::optional<Decision> balance_shards(const View& v, std::uint64_t now) {
    const auto& t = v.input.topology();
    const auto& c = t.scheduling();
    const wire::MetadataShard* selected = nullptr; std::string from, to; unsigned improvement = 1;
    for (const auto& shard : t.metadata().shards()) {
        if (shard.provisioning()) continue;
        if (shard.fmeta_ids_size() != static_cast<int>(replicas(c))) continue;
        const auto target = v.spare(shard); if (target.empty()) continue;
        const auto primary = v.leader(shard); if (primary.empty()) continue;
        for (const auto& source : shard.fmeta_ids()) if (v.destination(source) && v.report(source, shard.id())) {
            const auto a = v.nodes.at(source).hosts, b = v.nodes.at(target).hosts;
            if (a > b + improvement || (a > b + 1 && a - b == improvement && from == (selected ? v.leader(*selected) : "") && source != primary)) {
                improvement = a - b; selected = &shard; from = source; to = target;
            }
        }
    }
    if (selected) return start(v, *selected, wire::MOVE_HOST, from, to, "balance-shard", now);
    return std::nullopt;
}
std::optional<Decision> balance_leaders(const View& v, std::uint64_t now) {
    const auto& t = v.input.topology();
    const wire::MetadataShard* selected = nullptr; std::string from, to; unsigned improvement = 1;
    for (const auto& shard : t.metadata().shards()) {
        if (shard.provisioning()) continue;
        const auto source = v.leader(shard); if (source.empty()) continue;
        for (const auto& target : shard.fmeta_ids()) if (target != source && v.destination(target) && v.caught_up(target, shard, 0)) {
            const auto a = v.nodes.at(source).leaders, b = v.nodes.at(target).leaders;
            if (a > b + improvement || v.nodes.at(source).config->draining()) { improvement = a > b ? a - b : 1; selected = &shard; from = source; to = target; }
        }
    }
    if (selected) return start(v, *selected, wire::TRANSFER_LEADER, from, to, "balance-leader", now);
    return std::nullopt;
}

}

void validate(const wire::Topology& t) {
    const auto& c = t.scheduling();
    if (replicas(c) < 1 || replicas(c) > 256 || grace(c) > 86400000 || cooldown(c) > 3600000 ||
        timeout(c) < 1000 || timeout(c) > 86400000) throw std::invalid_argument("invalid shard scheduling limits");
    if (c.enabled() && !t.has_metadata()) throw std::invalid_argument("shard scheduling requires a metadata layout");
    const auto& state = t.schedule_state();
    if (!state.has_active()) return;
    const auto& op = state.active();
    if (!op.id() || op.id() > state.sequence() || !wire::ShardOperatorKind_IsValid(op.kind()) ||
        op.source() == op.target() || op.expected_hosts_size() > 256 ||
        (op.kind() != wire::REMOVE_HOST && op.target().empty()) ||
        (op.kind() != wire::ADD_HOST && op.source().empty())) throw std::invalid_argument("invalid shard scheduling operator");
}

std::optional<Decision> next(const wire::ListResponse& input, std::uint64_t now) {
    const auto& t = input.topology(); const auto& c = t.scheduling(); const auto& state = t.schedule_state();
    if (!c.enabled()) return std::nullopt;
    View v(input, now);
    if (state.has_active()) {
        const auto& op = state.active(); const wire::MetadataShard* shard = nullptr;
        for (const auto& s : t.metadata().shards()) if (s.id() == op.shard_id()) shard = &s;
        if (!shard || std::vector<std::string>(shard->fmeta_ids().begin(), shard->fmeta_ids().end()) !=
            std::vector<std::string>(op.expected_hosts().begin(), op.expected_hosts().end()))
            return finish(t, now, "cancelled: placement changed externally", false);
        if (elapsed(now, op.started_unix_ms(), timeout(c))) return finish(t, now, "timed out; retained all assigned hosts", false);
        if (!op.target().empty() && !v.destination(op.target())) return std::nullopt;
        const auto primary = v.leader(*shard);
        if (primary.empty()) return std::nullopt;
        if (op.kind() == wire::REMOVE_HOST) {
            unsigned ready = 0;
            for (const auto& host : shard->fmeta_ids()) if (host != op.source() && v.destination(host) && v.caught_up(host, *shard, op.minimum_lsn())) ++ready;
            if (ready < replicas(c)) return std::nullopt;
        } else if (!v.caught_up(op.target(), *shard, op.minimum_lsn())) return std::nullopt;
        // A transfer/takeover itself recovers and fences the old generation.
        // Never remove a reported primary until another host is confirmed primary.
        const bool transfer = op.kind() == wire::TRANSFER_LEADER || primary == op.source();
        if (transfer && primary != op.target()) {
            if (op.target().empty() || (op.last_attempt_unix_ms() && !elapsed(now, op.last_attempt_unix_ms(), 3000))) return std::nullopt;
            Decision d; d.topology = t;
            auto* active = d.topology.mutable_schedule_state()->mutable_active();
            active->set_last_attempt_unix_ms(now); active->set_attempts(active->attempts() + 1);
            d.campaign_target = op.target(); d.shard_id = op.shard_id(); return d;
        }
        auto d = finish(t, now, "completed", true);
        if (op.kind() == wire::MOVE_HOST || op.kind() == wire::REMOVE_HOST) remove(shard_in(d.topology, op.shard_id()), op.source());
        return d;
    }
    if (state.sequence() == std::numeric_limits<std::uint64_t>::max() ||
        (state.finished_unix_ms() && !elapsed(now, state.finished_unix_ms(), cooldown(c)))) return std::nullopt;
    // Priority registry. Policies share eligibility and return durable operators;
    // the executor owns catch-up, retries, fencing and completion for all of them.
    struct Scheduler { bool enabled; std::optional<Decision> (*plan)(const View&, std::uint64_t); };
    const Scheduler schedulers[] = {
        {!c.has_check_replicas() || c.check_replicas(), check_replicas},
        {!c.has_balance_shards() || c.balance_shards(), balance_shards},
        {!c.has_balance_leaders() || c.balance_leaders(), balance_leaders},
    };
    for (const auto& scheduler : schedulers) if (scheduler.enabled) {
        if (auto decision = scheduler.plan(v, now)) return decision;
    }
    return std::nullopt;
}
} // namespace chunkstore::master::scheduling
