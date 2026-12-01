#include "fha/fha_instance.hpp"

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
    PaxosRoot root;
    std::uint64_t capacity;
    const std::thread::id owner = std::this_thread::get_id();
    std::unique_ptr<ShardJournal> journal;
    RootEntry chosen{};
    bool leader = false;
    std::unique_ptr<Fsm> fsm;
    bool fsm_ready = false, fsm_failed = false;

    Impl(std::vector<std::shared_ptr<Replica>> peers, std::string id, std::string node, std::uint64_t limit,
         std::unique_ptr<Fsm> machine)
        : replicas(std::move(peers)), root(replicas, std::move(id), std::move(node), limit), capacity(limit), fsm(std::move(machine)) {}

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
        } catch (...) { fsm_failed = true; leader = false; throw; }
    }
};

Instance::Instance(std::vector<std::shared_ptr<Replica>> replicas, std::string root_id, std::string node_id,
             std::uint64_t capacity, std::unique_ptr<Fsm> fsm)
    : impl_(std::make_unique<Impl>(std::move(replicas), std::move(root_id), std::move(node_id), capacity, std::move(fsm))) {}
Instance::~Instance() = default;

void Instance::bootstrap() {
    impl_->check_owner();
    impl_->root.bootstrap();
}

CampaignResult Instance::campaign() {
    auto& state = *impl_;
    state.check_owner();
    state.leader = false;
    const auto previous = state.root.recover();
    if (previous && previous->slot == std::numeric_limits<std::uint64_t>::max()) throw Conflict("FHA root slots exhausted");
    auto candidate = std::make_unique<ShardJournal>(state.replicas, candidate_id(), state.capacity);
    // The predecessor link must survive a crash immediately after root election.
    candidate->prepare(previous ? previous->manifest_id : std::string{});
    const auto chosen = state.root.propose(previous ? previous->slot + 1 : 0, candidate->manifest_id());
    if (chosen.manifest_id != candidate->manifest_id()) throw Conflict("another manifest won this FHA election");
    auto recovery = candidate->activate();
    // Helpful early detection; durable sealing, not this check alone, fences
    // a candidate whose successor races this activation.
    const auto current = state.root.recover();
    if (!current || current->slot != chosen.slot || current->manifest_id != chosen.manifest_id) {
        throw Conflict("FHA election superseded during recovery");
    }
    state.apply_recovery(recovery, true);
    state.chosen = chosen;
    state.journal = std::move(candidate);
    state.leader = true;
    return {chosen, std::move(recovery)};
}

Progress Instance::heartbeat() {
    auto& state = *impl_;
    state.check_owner();
    if (!state.leader || !state.journal) throw Conflict("FHA instance has no active primary");
    try { state.journal->heartbeat(); }
    catch (...) { state.leader = false; throw; }
    const auto tail = state.journal->current_tail();
    return {state.chosen.slot, state.chosen.manifest_id, tail.log_sequence, tail.log_id, tail.length, tail.sealed};
}

void Instance::step_down() {
    auto& state = *impl_;
    state.check_owner(); state.require_primary();
    // Fail closed even if quorum confirmation is lost. Never append another
    // value after the uncertain control record in the old generation.
    state.leader = false;
    state.journal->step_down();
}

std::optional<Progress> Instance::observe() {
    auto& state = *impl_;
    state.check_owner();
    const auto current = state.root.observe();
    if (!current) return std::nullopt;
    const auto tail = ShardJournal::observe_tail(state.replicas, current->manifest_id);
    return Progress{current->slot, current->manifest_id, tail.log_sequence, tail.log_id, tail.length, tail.sealed};
}

std::optional<Progress> Instance::catch_up() {
    auto& state = *impl_;
    state.check_owner(); state.require_fsm();
    if (state.leader) return observe();
    const auto current = state.root.observe();
    if (!current) return std::nullopt;
    Tail tail;
    Recovery recovery;
    try { recovery = ShardJournal::tail(state.replicas, current->manifest_id, &tail); }
    catch (const ActivationPending&) {
        // Recovery can take longer than a failure-detection interval. Quorum
        // progress in the candidate's copying logs is liveness evidence, but
        // cannot initialize or update the application state before activation.
        tail = ShardJournal::observe_tail(state.replicas, current->manifest_id);
        return Progress{current->slot, current->manifest_id, tail.log_sequence, tail.log_id, tail.length, tail.sealed};
    }
    state.apply_recovery(recovery, false);
    if (current->slot >= state.chosen.slot) state.chosen = *current;
    return Progress{current->slot, current->manifest_id, tail.log_sequence, tail.log_id, tail.length, tail.sealed};
}

std::uint64_t Instance::propose(std::string_view command) {
    auto& state = *impl_;
    state.check_owner(); state.require_fsm(); state.require_primary();
    if (!state.fsm_ready || state.fsm_failed) throw Conflict("FHA state machine requires recovery");
    state.fsm->validate(command);
    if (command.size() > state.capacity - 21) throw std::invalid_argument("FSM command exceeds configured LogChunk capacity");
    const auto last = state.journal->last_lsn();
    if (last == std::numeric_limits<std::uint64_t>::max()) throw Conflict("FHA log sequence exhausted");
    if (last != state.fsm->last_applied()) throw Corrupt("FHA leader has unapplied log entries");
    try { state.journal->append(last + 1, command); }
    catch (...) { state.leader = false; throw; }
    try { state.fsm->apply(last + 1, command); }
    catch (...) { state.leader = false; state.fsm_failed = true; throw; }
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

void Instance::snapshot() {
    auto& state = *impl_;
    state.check_owner(); state.require_fsm(); state.require_primary();
    if (!state.fsm_ready || state.fsm_failed || state.fsm->last_applied() != state.journal->last_lsn()) {
        throw Conflict("FHA state machine is not caught up for checkpoint");
    }
    const auto bytes = state.fsm->snapshot();
    if (bytes.size() > state.capacity - 21) throw std::invalid_argument("FSM snapshot exceeds configured CheckpointChunk capacity");
    try { state.journal->checkpoint(state.fsm->last_applied(), bytes); }
    catch (...) { state.leader = false; throw; }
}

std::uint64_t Instance::append(std::string_view data) {
    auto& state = *impl_;
    state.check_owner();
    if (state.fsm) throw Conflict("opaque append is disabled with an FSM; use propose");
    if (!state.leader || !state.journal) throw Conflict("FHA instance has no active primary");
    const auto last = state.journal->last_lsn();
    if (last == std::numeric_limits<std::uint64_t>::max()) throw Conflict("FHA log sequence exhausted");
    try { state.journal->append(last + 1, data); }
    catch (...) { state.leader = false; throw; }
    return last + 1;
}

void Instance::checkpoint(std::string_view data) {
    auto& state = *impl_;
    state.check_owner();
    if (state.fsm) throw Conflict("opaque checkpoint is disabled with an FSM; use snapshot");
    if (!state.leader || !state.journal) throw Conflict("FHA instance has no active primary");
    try { state.journal->checkpoint(state.journal->last_lsn(), data); }
    catch (...) { state.leader = false; throw; }
}

bool Instance::has_kv_fsm() const {
    impl_->check_owner();
    return dynamic_cast<const KvFsm*>(impl_->fsm.get()) != nullptr;
}

InstanceStatus Instance::status() const {
    impl_->check_owner();
    const auto applied = impl_->fsm ? impl_->fsm->last_applied() : 0;
    const auto last = impl_->fsm && !impl_->leader ? applied : (impl_->journal ? impl_->journal->last_lsn() : 0);
    return {impl_->leader, impl_->chosen.slot, last, impl_->chosen.manifest_id, applied, bool(impl_->fsm)};
}

} // namespace chunkstore::fha
