#include "fha/fha_instance.hpp"

#include <algorithm>
#include <array>
#include <cerrno>
#include <limits>
#include <sys/random.h>
#include <system_error>
#include <thread>

namespace chunkstore::fha {
namespace {
std::string candidate_id() {
    std::array<unsigned char, 16> random{};
    std::size_t offset = 0;
    while (offset < random.size()) {
        const auto count = ::getrandom(random.data() + offset, random.size() - offset, 0);
        if (count < 0 && errno == EINTR) continue;
        if (count <= 0) throw std::system_error(errno ? errno : EIO, std::generic_category(), "manifest identity");
        offset += static_cast<std::size_t>(count);
    }
    constexpr char hex[] = "0123456789abcdef";
    std::string result = "manifest-";
    for (const auto byte : random) { result += hex[byte >> 4]; result += hex[byte & 15]; }
    return result;
}
}

struct Instance::Impl {
    std::vector<std::shared_ptr<Replica>> replicas;
    std::unique_ptr<PaxosRoot> root;
    std::string root_id, node_id;
    std::array<std::string, 5> members{};
    ReplicaFactory factory;
    std::uint64_t epoch = 0;
    std::vector<MembershipChange> transfers;
    std::string consumed_change;
    std::uint64_t capacity;
    const std::thread::id owner = std::this_thread::get_id();
    std::unique_ptr<ShardJournal> journal;
    RootEntry chosen{};
    bool leader = false;
    LeaseClock& clock;
    LeaderLease lease;
    TailCursor tail_cursor;
    void demote() { leader = false; lease.revoke(); }
    ReadTerm term() const { return {epoch, chosen.slot}; }
    void renew(LeaseClock::Time sent) { lease.renew(term(), sent, clock.now()); }
    std::unique_ptr<Fsm> fsm;
    bool fsm_ready = false, fsm_failed = false;

    Impl(std::vector<std::shared_ptr<Replica>> peers, std::string id, std::string node, std::uint64_t limit,
         std::unique_ptr<Fsm> machine, LeaseClock* timer)
        : replicas(std::move(peers)), root(std::make_unique<PaxosRoot>(replicas, id, node, limit)),
          root_id(std::move(id)), node_id(std::move(node)), capacity(limit), clock(timer ? *timer : LeaseClock::system()), fsm(std::move(machine)) {}

    void check_owner() const {
        if (std::this_thread::get_id() != owner) throw Conflict("FHA instance must execute on its owner OS thread");
    }
    void require_fsm() const {
        if (!fsm) throw Conflict("FHA instance has no state machine; enable kv_fsm");
    }
    void require_primary() const {
        if (!leader || !journal) throw Conflict("FHA instance has no active primary");
    }
    void apply_recovery(const Recovery& recovery, bool rebuild) {
        if (!fsm) return;
        const auto applied = fsm->last_applied();
        // A read quorum may temporarily expose a shorter confirmed prefix.
        // An ordinary follower poll must never restore an older snapshot.
        if (recovery.last_lsn < applied) {
            if (rebuild) throw Corrupt("FHA takeover would roll back applied state");
            return;
        }
        try {
            if (rebuild || fsm_failed) {
                fsm->restore(0, {});
                if (recovery.has_checkpoint) fsm->restore(recovery.checkpoint_lsn, recovery.checkpoint_data);
            } else if (recovery.has_checkpoint && recovery.checkpoint_lsn > applied) {
                fsm->restore(recovery.checkpoint_lsn, recovery.checkpoint_data);
            }
            for (const auto& entry : recovery.entries) {
                if (entry.lsn > fsm->last_applied()) fsm->apply(entry.lsn, entry.data);
            }
            if (fsm->last_applied() != recovery.last_lsn) throw Corrupt("FHA replay did not reach committed LSN");
            fsm_ready = true; fsm_failed = false;
        } catch (...) { fsm_failed = true; demote(); throw; }
    }
};

Instance::Instance(std::vector<std::shared_ptr<Replica>> replicas, std::string root_id, std::string node_id,
             std::uint64_t capacity, std::unique_ptr<Fsm> fsm, LeaseClock* clock)
    : impl_(std::make_unique<Impl>(std::move(replicas), std::move(root_id), std::move(node_id), capacity, std::move(fsm), clock)) {}
Instance::~Instance() = default;

void Instance::configure_journals(std::vector<std::shared_ptr<Replica>> replicas) {
    impl_->check_owner();
    if (impl_->leader || impl_->journal || replicas.size() != 5) throw Conflict("configure journal routing before startup");
    impl_->replicas = std::move(replicas);
}

void Instance::configure_membership(std::array<std::string, 5> members, ReplicaFactory factory) {
    auto& state = *impl_; state.check_owner();
    if (state.factory || state.leader || !factory) throw Conflict("membership resolver must be configured once before use");
    MembershipChange check{"validate", 1, state.root_id, state.root_id == "validation-root" ? "other-root" : "validation-root", "manifest", members, members, 0};
    check.validate(); state.root->configure_membership(members);
    state.members = std::move(members); state.factory = std::move(factory);
}

std::unique_ptr<PaxosRoot> Instance::prepare_destination(const MembershipChange& change) {
    auto& state = *impl_;
    std::vector<std::shared_ptr<Replica>> destination;
    for (const auto& member : change.new_members) destination.push_back(state.factory(member));
    auto next = std::make_unique<PaxosRoot>(destination, change.new_root, state.node_id, state.capacity);
    next->configure_membership(change.new_members);
    next->prepare_transfer(change);
    return next;
}

void Instance::finish_change(const MembershipChange& change, std::unique_ptr<PaxosRoot> next) {
    auto& state = *impl_;
    state.demote();
    if (!state.factory || change.old_root != state.root_id ||
        !std::is_permutation(change.old_members.begin(), change.old_members.end(), state.members.begin()) || change.epoch != state.epoch + 1) {
        throw Conflict("transfer does not match current FHA configuration");
    }
    // Empty, guarded destination files are prepared before terminating the old
    // root. They do not authorize a new election until the redirect is chosen.
    if (!next) next = prepare_destination(change);
    if (!state.transfers.empty()) state.root->prepare_transfer(state.transfers.back());
    auto current = state.root->recover();
    for (unsigned retry = 0; current && !current->transfer && retry < 8; ++retry) {
        const auto recovered = ShardJournal::recover(state.replicas, current->manifest_id);
        if (!recovered.transfer || *recovered.transfer != change) throw Conflict("membership intent is not in the elected log ancestry");
        current = state.root->change_member(current->slot + 1, change);
    }
    if (!current || !current->transfer || *current->transfer != change) throw Conflict("membership transfer was superseded");
    auto origin = next->origin();
    if (!origin) origin = next->propose(0, change.manifest_id);
    if (origin->transfer || origin->manifest_id != change.manifest_id) throw Corrupt("destination root has a different origin");
    state.transfers.push_back(change); state.consumed_change = change.change_id;
    state.members = change.new_members; state.epoch = change.epoch;
    state.root_id = change.new_root; state.root = std::move(next);
    state.journal.reset(); state.chosen = *origin;
}

void Instance::change_member(const MembershipChange& change) {
    auto& state = *impl_; state.check_owner(); change.validate();
    for (const auto& completed : state.transfers) {
        if (completed.change_id == change.change_id) {
            if (completed != change) throw Conflict("change ID was reused with different parameters");
            return;
        }
    }
    // A restarted follower may still have an older seed than the request.
    // Follow durable redirects without campaigning until its old root is found.
    // This also preserves idempotency for retries after multiple transfers.
    for (unsigned hop = 0; state.factory && !state.leader && change.old_root != state.root_id && hop < 64; ++hop) {
        const auto current = state.root->observe();
        if (!current || !current->transfer) break;
        finish_change(*current->transfer);
        if (current->transfer->change_id == change.change_id) {
            if (*current->transfer != change) throw Conflict("change ID was reused with different parameters");
            if (state.fsm) catch_up();
            return;
        }
    }
    if (!state.factory || change.old_root != state.root_id ||
        !std::is_permutation(change.old_members.begin(), change.old_members.end(), state.members.begin()) || change.epoch != state.epoch + 1) {
        throw Conflict("membership change has stale configuration");
    }
    const bool was_leader = state.leader;
    std::unique_ptr<PaxosRoot> next;
    if (was_leader) {
        if (change.manifest_id != state.chosen.manifest_id) throw Conflict("membership change names a stale manifest");
        // Failed preflight leaves the current generation serving. Once the
        // intent is attempted we must stop, including on a lost acknowledgement.
        next = prepare_destination(change);
        state.demote();
        state.journal->change_member(change);
    } else {
        std::optional<RootEntry> current;
        try { current = state.root->observe(); }
        catch (const Conflict&) {} // An accepted transfer may lack its certificate.
        if (current && current->transfer && *current->transfer != change) throw Conflict("membership transfer was superseded");
        if (!current || !current->transfer) {
            const auto tail = ShardJournal::tail(state.replicas, change.manifest_id);
            if (!tail.transfer || *tail.transfer != change) throw Conflict("only the leader can start a membership change");
        }
    }
    finish_change(change, std::move(next));
    if (was_leader) campaign();
    else if (state.fsm) catch_up();
}

void Instance::rotate_if_needed() {
    auto& state = *impl_;
    if (!state.journal->rotation_required()) return;
    try {
        const auto current = state.root->observe();
        if (!current || *current != state.chosen) throw Conflict("FHA generation was superseded before rollover");
        campaign();
    } catch (...) { state.demote(); throw; }
}

void Instance::bootstrap() {
    impl_->check_owner();
    impl_->root->bootstrap();
}

CampaignResult Instance::campaign() {
    auto& state = *impl_;
    state.check_owner();
    state.demote();
    for (unsigned hop = 0; hop < 64; ++hop) {
        // Recheck voters that were unavailable at the previous transfer. This
        // is election/helper work, never a side effect of read-only observe().
        if (!state.transfers.empty()) state.root->prepare_transfer(state.transfers.back());
        const auto previous = state.root->recover();
        if (previous && previous->transfer) { finish_change(*previous->transfer); continue; }
        if (previous && previous->slot == std::numeric_limits<std::uint64_t>::max()) throw Conflict("FHA root slots exhausted");
        auto id = candidate_id();
        for (unsigned attempt = 0; !state.replicas.front()->allocation_allowed(id); ++attempt) {
            if (attempt >= 10000) throw Unavailable("no writable Manifest PG");
            id = candidate_id();
        }
        auto candidate = std::make_unique<ShardJournal>(state.replicas, id, state.capacity);
        // The predecessor link must survive a crash immediately after root election.
        candidate->prepare(previous ? previous->manifest_id : std::string{});
        const auto chosen = state.root->propose(previous ? previous->slot + 1 : 0, candidate->manifest_id());
        if (chosen.manifest_id != candidate->manifest_id()) throw Conflict("another manifest won this FHA election");
        Recovery recovery;
        try { recovery = candidate->activate(state.consumed_change); }
        catch (const MembershipPending& pending) { finish_change(pending.change); continue; }
        if (previous) {
            // activate() has durably fenced all predecessor logs. An old
            // process may still have a local read lease; sealing alone cannot
            // revoke that permission. Keep candidate progress visible while
            // waiting, but do not publish local leadership or accept commands.
            const auto until = state.clock.now() + takeover_grace;
            while (state.clock.now() < until) {
                candidate->heartbeat();
                state.clock.wait_until(std::min(until, state.clock.now() + std::chrono::milliseconds(100)));
            }
        }
        // Helpful early detection; durable sealing, not this check alone, fences
        // a candidate whose successor races this activation.
        const auto current = state.root->recover();
        if (!current || current->slot != chosen.slot || current->manifest_id != chosen.manifest_id) {
            throw Conflict("FHA election superseded during recovery");
        }
        state.apply_recovery(recovery, true);
        state.chosen = chosen;
        state.journal = std::move(candidate);
        state.lease.begin(state.term());
        const auto sent = state.clock.now();
        state.journal->heartbeat();
        state.renew(sent);
        state.leader = true;
        return {chosen, std::move(recovery)};
    }
    throw Conflict("membership redirect chain exceeds 64 roots");
}

Progress Instance::heartbeat() {
    auto& state = *impl_;
    state.check_owner();
    if (!state.leader || !state.journal) throw Conflict("FHA instance has no active primary");
    rotate_if_needed();
    const auto sent = state.clock.now();
    try { state.journal->heartbeat(); state.renew(sent); }
    catch (...) { state.demote(); throw; }
    const auto tail = state.journal->current_tail();
    return {state.chosen.slot, state.chosen.manifest_id, tail.log_sequence, tail.log_id, tail.length, tail.sealed, state.epoch};
}

Progress Instance::renew_lease_if_due(std::chrono::milliseconds interval) {
    auto& state = *impl_; state.check_owner(); state.require_primary();
    if (interval <= std::chrono::milliseconds::zero()) throw std::invalid_argument("invalid renewal interval");
    if (!state.journal->rotation_required() && state.lease.recently_renewed(state.clock.now(), interval)) {
        const auto tail = state.journal->current_tail();
        return {state.chosen.slot, state.chosen.manifest_id, tail.log_sequence, tail.log_id, tail.length, tail.sealed, state.epoch};
    }
    return heartbeat();
}

ReadTerm Instance::check_read_lease() const {
    const auto& state = *impl_;
    state.check_owner(); state.require_fsm(); state.require_primary();
    if (!state.fsm_ready || state.fsm_failed || state.fsm->last_applied() != state.journal->last_lsn())
        throw Conflict("FHA state machine is not caught up for lease read");
    return state.lease.check(state.clock.now());
}
void Instance::validate_read_lease(ReadTerm term) const {
    if (check_read_lease() != term) throw Conflict("FHA term changed during read");
}

void Instance::step_down() {
    auto& state = *impl_;
    state.check_owner(); state.require_primary();
    // Fail closed even if quorum confirmation is lost. Never append another
    // value after the uncertain control record in the old generation.
    state.demote();
    state.journal->step_down();
}

std::optional<Progress> Instance::observe() {
    auto& state = *impl_;
    state.check_owner();
    const auto current = state.root->observe();
    if (!current) return std::nullopt;
    if (current->transfer) throw MembershipPending(*current->transfer);
    const auto tail = ShardJournal::observe_tail(state.replicas, current->manifest_id);
    return Progress{current->slot, current->manifest_id, tail.log_sequence, tail.log_id, tail.length, tail.sealed, state.epoch};
}

std::optional<Progress> Instance::catch_up() {
    auto& state = *impl_;
    state.check_owner(); state.require_fsm();
    if (state.leader) return observe();
    auto current = state.root->observe();
    for (unsigned hop = 0; current && current->transfer && hop < 64; ++hop) {
        finish_change(*current->transfer); current = state.root->observe();
    }
    if (current && current->transfer) throw Conflict("membership redirect chain exceeds 64 roots");
    if (!current) return std::nullopt;
    Tail tail;
    Recovery recovery;
    try { recovery = ShardJournal::tail_incremental(state.replicas, current->manifest_id, state.tail_cursor,
                                                  state.fsm_failed ? 0 : state.fsm->last_applied(), &tail); }
    catch (const ActivationPending&) {
        // Recovery can take longer than a failure-detection interval. Quorum
        // progress in the candidate's copying logs is liveness evidence, but
        // cannot initialize or update the application state before activation.
        tail = ShardJournal::observe_tail(state.replicas, current->manifest_id);
        return Progress{current->slot, current->manifest_id, tail.log_sequence, tail.log_id, tail.length, tail.sealed, state.epoch};
    }
    if (recovery.transfer && recovery.transfer->change_id != state.consumed_change) {
        finish_change(*recovery.transfer);
        return catch_up();
    }
    state.apply_recovery(recovery, false);
    if (current->slot >= state.chosen.slot) state.chosen = *current;
    return Progress{current->slot, current->manifest_id, tail.log_sequence, tail.log_id, tail.length, tail.sealed, state.epoch};
}

std::uint64_t Instance::propose(std::string_view command) {
    auto& state = *impl_;
    state.check_owner(); state.require_fsm(); state.require_primary();
    rotate_if_needed();
    if (!state.fsm_ready || state.fsm_failed) throw Conflict("FHA state machine requires recovery");
    state.fsm->validate(command);
    if (command.size() > state.capacity - 21) throw std::invalid_argument("FSM command exceeds configured LogChunk capacity");
    const auto last = state.journal->last_lsn();
    if (last == std::numeric_limits<std::uint64_t>::max()) throw Conflict("FHA log sequence exhausted");
    if (last != state.fsm->last_applied()) throw Corrupt("FHA leader has unapplied log entries");
    const auto sent = state.clock.now();
    try { state.journal->append(last + 1, command); }
    catch (...) { state.demote(); throw; }
    try { state.fsm->apply(last + 1, command); }
    catch (...) { state.demote(); state.fsm_failed = true; throw; }
    state.renew(sent);
    return last + 1;
}

std::optional<std::string> Instance::get(std::string_view key) const {
    const auto& state = *impl_;
    state.check_owner(); state.require_fsm();
    if (!state.fsm_ready || state.fsm_failed) throw Unavailable("FHA state machine has not completed recovery");
    const auto* kv = dynamic_cast<const KvFsm*>(state.fsm.get());
    if (!kv) throw Conflict("FHA state machine is not a KV state machine");
    return kv->get(key);
}

std::vector<SetEntry> Instance::scan(std::string_view prefix, std::optional<std::string_view> start_after,
                                   std::size_t limit, std::size_t max_bytes, bool* has_more) const {
    const auto& state = *impl_;
    state.check_owner(); state.require_fsm();
    if (!state.fsm_ready || state.fsm_failed) throw Unavailable("FHA state machine has not completed recovery");
    const auto* kv = dynamic_cast<const KvFsm*>(state.fsm.get());
    if (!kv) throw Conflict("FHA state machine is not a KV state machine");
    return kv->scan(prefix, start_after, limit, max_bytes, has_more);
}

bool Instance::checkpoint_due() const {
    const auto& state = *impl_; state.check_owner(); state.require_primary();
    return state.journal->checkpoint_due();
}
unsigned Instance::collect_garbage(unsigned budget) {
    auto& state = *impl_; state.check_owner(); state.require_primary();
    return state.journal->collect_garbage(budget);
}

void Instance::snapshot() {
    auto& state = *impl_;
    state.check_owner(); state.require_fsm(); state.require_primary();
    rotate_if_needed();
    if (!state.fsm_ready || state.fsm_failed || state.fsm->last_applied() != state.journal->last_lsn()) {
        throw Conflict("FHA state machine is not caught up for checkpoint");
    }
    const auto maintenance = [&] {
        if (state.lease.recently_renewed(state.clock.now(), std::chrono::milliseconds(100))) return;
        const auto sent = state.clock.now(); state.journal->heartbeat(); state.renew(sent);
    };
    try {
        state.journal->checkpoint_stream(state.fsm->last_applied(),
            [&](const ShardJournal::SnapshotSink& sink) { state.fsm->snapshot_to(sink); }, maintenance);
        maintenance();
    } catch (...) { state.demote(); throw; }
}

std::uint64_t Instance::append(std::string_view data) {
    auto& state = *impl_;
    state.check_owner();
    if (state.fsm) throw Conflict("opaque append is disabled with an FSM; use propose");
    if (!state.leader || !state.journal) throw Conflict("FHA instance has no active primary");
    rotate_if_needed();
    const auto last = state.journal->last_lsn();
    if (last == std::numeric_limits<std::uint64_t>::max()) throw Conflict("FHA log sequence exhausted");
    const auto sent = state.clock.now();
    try { state.journal->append(last + 1, data); state.renew(sent); }
    catch (...) { state.demote(); throw; }
    return last + 1;
}

void Instance::checkpoint(std::string_view data) {
    auto& state = *impl_;
    state.check_owner();
    if (state.fsm) throw Conflict("opaque checkpoint is disabled with an FSM; use snapshot");
    if (!state.leader || !state.journal) throw Conflict("FHA instance has no active primary");
    rotate_if_needed();
    try { state.journal->checkpoint(state.journal->last_lsn(), data); }
    catch (...) { state.demote(); throw; }
}

bool Instance::has_kv_fsm() const {
    impl_->check_owner();
    return dynamic_cast<const KvFsm*>(impl_->fsm.get()) != nullptr;
}

InstanceStatus Instance::status() const {
    impl_->check_owner();
    const auto applied = impl_->fsm ? impl_->fsm->last_applied() : 0;
    const auto last = impl_->fsm && !impl_->leader ? applied : (impl_->journal ? impl_->journal->last_lsn() : 0);
    return {impl_->leader, impl_->chosen.slot, last, impl_->chosen.manifest_id, applied, bool(impl_->fsm), impl_->root_id, impl_->epoch, impl_->members};
}

} // namespace chunkstore::fha
