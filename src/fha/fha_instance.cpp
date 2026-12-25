#include "fha/fha_instance.hpp"
#include "common/metaspace.hpp"
#include <cstdio>
#include "fha/fha_local_checkpoint.hpp"
#include "fha/fha_checkpoint_worker.hpp"
#include "common/async_mutex.hpp"
#include <map>
#include <deque>
#include <set>

#include <algorithm>
#include <array>
#include <cerrno>
#include <limits>
#include <sys/random.h>
#include <system_error>
#include <thread>

namespace chunkstore::fha {
namespace {
std::string candidate_id(const std::string& root, const std::optional<RootEntry>& previous) {
    std::array<unsigned char, 16> random{};
    std::size_t offset = 0;
    while (offset < random.size()) {
        const auto count = ::getrandom(random.data() + offset, random.size() - offset, 0);
        if (count < 0 && errno == EINTR) continue;
        if (count <= 0) throw std::system_error(errno ? errno : EIO, std::generic_category(), "manifest identity");
        offset += static_cast<std::size_t>(count);
    }
    if (!metaspace::encoded(root)) throw Corrupt("invalid PaxosRoot ID");
    const auto base = ChunkId::parse(root);
    if (base.local_sequence()) throw Corrupt("invalid managed PaxosRoot sequence");
    std::uint64_t seq = 0;
    if (previous) {
        if (!metaspace::encoded(previous->manifest_id)) throw Corrupt("missing managed Manifest identity");
        const auto parent = ChunkId::parse(previous->manifest_id);
        if (parent.shard_id() != base.shard_id() || !parent.local_sequence() || !(parent.index & metaspace::manifest_bit))
            throw Corrupt("Manifest outside its FHA Shard");
        seq = parent.local_sequence();
    }
    if (seq == ChunkId::max_local_sequence) throw Conflict("FHA generation exhausted");
    std::uint64_t nonce = 0;
    for (unsigned i = 0; i < 7; ++i) nonce = (nonce << 8) | random[i];
    return ChunkId{ChunkId::sequence(base.shard_id(), seq + 1), metaspace::space_id,
                   nonce | metaspace::manifest_bit}.str();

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
    bool leader = false, mutation_in_flight = false;
    void check_idle() const { check_owner(); if (mutation_in_flight || proposal_count) throw Conflict("FHA control requires drained proposals"); }
    struct Mutation {
        Impl& state;
        explicit Mutation(Impl& s) : state(s) { s.check_idle(); s.mutation_in_flight = true; }
        ~Mutation() { state.mutation_in_flight = false; }
    };
    struct Proposal {
        std::string command;
        std::uint64_t lsn = 0, reservation = 0;
        std::exception_ptr error;
        async::Event done;
    };
    std::deque<Proposal*> proposals;
    std::array<std::optional<async::Task<void>>, 16> batches;
    unsigned proposal_count = 0, active_batches = 0;
    std::size_t proposal_bytes = 0;
    CapacityLimits limits;
    std::uint64_t reserved_fsm_bytes = 0, capacity_rejections = 0, recovery_checkpoint_bytes = 0;
    std::uint64_t assigned_lsn = 0;
    bool pump_posted = false;
    struct Pump : async::Loop::Node {
        Impl& state;
        explicit Pump(Impl& s) : state(s) { run = [](async::Loop::Node* n) noexcept {
            auto& s = static_cast<Pump*>(n)->state; s.pump_posted = false; s.pump();
        }; }
    } pump_node{*this};
    void kick() {
        if (!pump_posted) { pump_posted = true; async::Loop::current().post(pump_node); }
    }
    async::Event proposals_drained;
    async::Mutex control_admission;
    async::Task<async::Mutex::Guard> enter_control() { co_return co_await control_admission.lock(); }
    void complete(Proposal& request, std::exception_ptr error = {}) {
        reserved_fsm_bytes -= request.reservation;
        request.error = error; --proposal_count; proposal_bytes -= request.command.size(); request.done.notify();
        if (!proposal_count) proposals_drained.notify();
    }
    async::Task<void> run_batch(std::vector<Proposal*> requests) {
        std::exception_ptr error;
        const auto sent = clock.now();
        try {
            std::vector<LogEntry> entries; entries.reserve(requests.size());
            for (const auto* r : requests) entries.push_back({r->lsn, r->command});
            co_await journal->append_batch_async(std::move(entries));
            if (fsm_failed) throw Conflict("FHA state machine requires recovery");
            for (auto* r : requests) {
                try { fsm->apply(r->lsn, r->command); }
                catch (...) { fsm_failed = true; throw; }
            }
            renew(sent);
        } catch (...) { error = std::current_exception(); demote(); }
        --active_batches;
        for (auto* r : requests) complete(*r, error);
        kick(); // Cleanup the completed coroutine from a later owner turn.
    }
    void pump() noexcept {
        try {
            for (auto& batch : batches) if (batch && batch->ready()) { batch->get(); batch.reset(); }
            while (!proposals.empty() && active_batches < batches.size()) {
                if (!leader || fsm_failed) {
                    auto* r = proposals.front(); proposals.pop_front();
                    complete(*r, std::make_exception_ptr(Conflict("FHA writer lost leadership"))); continue;
                }
                auto slot = std::find_if(batches.begin(), batches.end(), [](const auto& b) { return !b; });
                if (slot == batches.end()) { kick(); break; }
                std::vector<Proposal*> selected; selected.reserve(std::min<std::size_t>(128, proposals.size()));
                std::size_t bytes = 0;
                const auto limit = std::min(capacity, journal_rollover_bytes);
                while (!proposals.empty() && selected.size() < 128) {
                    auto* r = proposals.front(); const auto size = r->command.size() + 45;
                    if (!selected.empty() && (size > limit || bytes > limit - size)) break;
                    bytes += size; selected.push_back(r); proposals.pop_front();
                }
                ++active_batches;
                try { slot->emplace(run_batch(selected)); }
                catch (...) {
                    --active_batches; const auto error = std::current_exception();
                    for (auto* r : selected) complete(*r, error);
                    throw;
                }
            }
        } catch (...) {
            auto error = std::current_exception(); demote();
            while (!proposals.empty()) { auto* r = proposals.front(); proposals.pop_front(); complete(*r, error); }
        }
    }

    LeaseClock& clock;
    LeaderLease lease;
    TailCursor tail_cursor;
    void demote() { leader = false; lease.revoke(); }
    ReadTerm term() const { return {epoch, chosen.slot}; }
    void renew(LeaseClock::Time sent) { lease.renew(term(), sent, clock.now()); }
    std::unique_ptr<Fsm> fsm;
    bool fsm_ready = false, fsm_failed = false;
    LocalCheckpoint local_checkpoint;
    std::string controls_manifest;
    std::vector<ControlCommand> pending_controls;
    std::map<std::string, ControlCommand> known_controls;
    std::map<std::string, SnapshotDigest> completed_checkpoints;
    std::set<std::string> executed_controls;
    std::uint64_t control_count = 0;
    std::optional<ControlCommand> latest_checkpoint;
    SnapshotDigest latest_digest;

    std::unique_ptr<CheckpointWorker> checkpoint_worker;
    std::optional<async::Task<void>> follower_checkpoint;
    bool snapshot_running = false;
    std::atomic<bool> checkpoint_cancelled{false};
    bool background_supported() const {
        return dynamic_cast<KvFsm*>(fsm.get()) && std::all_of(replicas.begin(), replicas.end(),
            [](const auto& peer) { return bool(peer->background_factory()); });
    }
    void save_checkpoint(const ControlCommand& command, SnapshotDigest digest) {
        if (const auto known = known_controls.find(command.id); known != known_controls.end() &&
            known->second.digest && *known->second.digest != digest) throw Corrupt("follower checkpoint differs from published leader digest");
        completed_checkpoints[command.id] = digest; latest_checkpoint = command; latest_digest = digest;
    }
    async::Task<void> capture_background(ControlCommand command, const ShardJournal::CheckpointPlan* plan = nullptr) {
        auto* kv = dynamic_cast<KvFsm*>(fsm.get());
        if (!kv || snapshot_running || kv->snapshot_pending()) throw Conflict("checkpoint generation still retained");
        if (!command.at_lsn || kv->last_applied() != *command.at_lsn) throw Corrupt("checkpoint missed exact LSN");
        if (!checkpoint_worker) checkpoint_worker = std::make_unique<CheckpointWorker>();
        auto source = kv->freeze_snapshot();
        snapshot_running = true; checkpoint_cancelled.store(false, std::memory_order_relaxed);
        struct Release {
            Impl& state; KvFsm& kv;
            ~Release() { kv.finish_snapshot(); state.snapshot_running = false; }
        } release{*this, *kv};
        SnapshotDigest digest;
        co_await checkpoint_worker->run([&, path = local_checkpoint.directory()] {
            LocalCheckpoint local; local.directory(path);
            const auto cancelled = [&] { if (checkpoint_cancelled.load(std::memory_order_relaxed)) throw Unavailable("checkpoint cancelled by generation change"); };
            const SnapshotSource capture = [&](const SnapshotSink& sink) {
                digest = local.capture(command, source, sink, cancelled);
            };
            if (plan) ShardJournal::write_checkpoint(*plan, capture, cancelled);
            else capture({});
        });
        if (plan) {
            // Stop new admissions only for the short Manifest publication. Queue
            // callers asynchronously so a saturated pipeline cannot starve GC.
            auto admission = co_await control_admission.lock();
            while (proposal_count) co_await proposals_drained;
            // Never publish into another generation or on an expired leader.
            require_primary(); lease.check(clock.now());
            if (journal->manifest_id() != command.manifest) throw Conflict("checkpoint leader generation changed");
            try { journal->publish_checkpoint(*plan, digest); } catch (...) { demote(); throw; }
        }
        save_checkpoint(command, digest);
    }
    void drain_checkpoint() {
        checkpoint_cancelled.store(true, std::memory_order_relaxed);
        if (follower_checkpoint) { try { follower_checkpoint->get(); } catch (...) {} follower_checkpoint.reset(); }
        // Leader tasks are owned by their caller. Pump until it has released the view.
        while (snapshot_running) async::Loop::current().run_one(true);
        if (auto* kv = dynamic_cast<KvFsm*>(fsm.get())) while (!kv->merge_snapshot(128)) async::poll(16);
    }

    SnapshotDigest capture(const ControlCommand& command, const ShardJournal::SnapshotSink& sink = {},
                           const std::function<void()>& maintenance = {}) {
        if (!command.at_lsn || fsm->last_applied() != *command.at_lsn) throw Corrupt("checkpoint did not execute at its exact apply LSN");
        const auto digest = local_checkpoint.capture(command, [&](const auto& output) { fsm->snapshot_to(output); }, sink, maintenance);
        latest_checkpoint = command; latest_digest = digest;
        return digest;
    }
    static bool same_action(const ControlCommand& a, const ControlCommand& b) {
        return a.type == b.type && a.id == b.id && a.at_lsn == b.at_lsn && a.target == b.target && a.payload == b.payload;
    }
    void stage_controls(const Recovery& recovery) {
        if (!recovery.controls.empty() && controls_manifest != recovery.controls.front().manifest) {
            std::map<std::string, SnapshotDigest> retained;
            for (const auto& command : recovery.controls) {
                if (command.type != ControlType::Checkpoint) continue;
                const auto known = known_controls.find(command.id);
                const auto captured = completed_checkpoints.find(command.id);
                if (known == known_controls.end() || known->second.type != ControlType::Checkpoint || captured == completed_checkpoints.end()) continue;
                if (!same_action(known->second, command)) throw Corrupt("inherited checkpoint identity changed");
                retained.emplace(command.id, captured->second);
            }
            controls_manifest = recovery.controls.front().manifest; pending_controls.clear(); known_controls.clear();
            completed_checkpoints = std::move(retained); executed_controls.clear();
            // A warm follower may already be beyond N. Retain its receipt for
            // the same inherited checkpoint instead of trying to snapshot N again.
            for (const auto& [id, digest] : completed_checkpoints) { (void)digest; executed_controls.insert(id); }
        }
        for (const auto& command : recovery.controls) {
            auto [it, inserted] = known_controls.try_emplace(command.id, command);
            if (!same_action(it->second, command) || it->second.manifest != command.manifest)
                throw Corrupt("Manifest control identity changed");
            if (command.digest) {
                if (const auto saved = completed_checkpoints.find(command.id); saved != completed_checkpoints.end() && saved->second != *command.digest)
                    throw Corrupt("follower checkpoint differs from published leader digest");
                it->second.digest = command.digest;
            }
            if (inserted) pending_controls.push_back(command);
        }
    }
    void execute_controls(std::uint64_t checkpoint_coverage) {
        for (auto it = pending_controls.begin(); it != pending_controls.end();) {
            const auto& command = known_controls.at(it->id);
            if (command.at_lsn && *command.at_lsn > fsm->last_applied()) { ++it; continue; }
            if (!executed_controls.contains(command.id)) {
                if (command.type == ControlType::Checkpoint) {
                    if (*command.at_lsn == fsm->last_applied()) {
                        if (background_supported()) {
                            if (follower_checkpoint) { follower_checkpoint->get(); follower_checkpoint.reset(); }
                            auto* kv = static_cast<KvFsm*>(fsm.get());
                            while (!kv->merge_snapshot(128)) async::poll(16);
                            follower_checkpoint.emplace(capture_background(command));
                        } else completed_checkpoints[command.id] = capture(command);
                    }
                    else if (*command.at_lsn > checkpoint_coverage) throw Corrupt("apply crossed an undiscovered control barrier");
                    // A newer published checkpoint covers an older request; do
                    // not label newer state with the old request's LSN.
                }
                executed_controls.insert(command.id); ++control_count;
            }
            it = pending_controls.erase(it);
        }
    }

    Impl(std::vector<std::shared_ptr<Replica>> peers, std::string id, std::string node, std::uint64_t limit,
         std::unique_ptr<Fsm> machine, LeaseClock* timer)
        : replicas(std::move(peers)), root(std::make_unique<PaxosRoot>(replicas, id, node, limit)),
          root_id(std::move(id)), node_id(std::move(node)), capacity(limit), clock(timer ? *timer : LeaseClock::system()), fsm(std::move(machine)) {
        if (!metaspace::encoded(root_id) || ChunkId::parse(root_id).local_sequence())
            throw std::invalid_argument("PaxosRoot requires a metaspace ID with sequence zero");
    }

    void check_owner() const {
        if (std::this_thread::get_id() != owner) throw Conflict("FHA instance must execute on its owner OS thread");
    }
    void require_fsm() const {
        if (!fsm) throw Conflict("FHA instance has no state machine; enable kv_fsm");
    }
    void require_primary() const {
        if (!leader || !journal) throw Conflict("FHA instance has no active primary");
    }
    RecoveryProgress recovery_progress;
    std::function<void(const RecoveryProgress&)> recovery_observer;
    void report(RecoveryPhase phase) noexcept {
        const bool changed = recovery_progress.phase != phase;
        recovery_progress.phase = phase;
        try {
            if (!recovery_observer) return;
            const auto now = static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::milliseconds>(clock.now()).count());
            // Publish phase boundaries immediately; coalesce same-phase updates
            // so replay never takes a cross-thread diagnostics lock per entry.
            if (!changed && now >= recovery_progress.updated_ms && now - recovery_progress.updated_ms < 50) return;
            recovery_progress.updated_ms = now;
            recovery_observer(recovery_progress);
        } catch (...) { /* Diagnostics never alter a consensus result. */ }
    }
    void recovery_error(const char* error) noexcept {
        auto& text = recovery_progress.last_error;
        std::snprintf(text.data(), text.size(), "%s", error);
        recovery_progress.updated_ms = 0; report(RecoveryPhase::Failed);
    }
    void begin_recovery(RecoveryPhase phase) {
        const auto attempt = recovery_progress.attempts + 1;
        recovery_progress = {}; recovery_progress.attempts = attempt;
        if (recovery_observer)
            recovery_progress.started_ms = std::chrono::duration_cast<std::chrono::milliseconds>(clock.now()).count();
        report(phase);
    }
    void apply_recovery(const Recovery& recovery, bool rebuild, const std::function<void()>& maintenance = {}) {
        recovery_checkpoint_bytes = recovery.checkpoint_bytes();
        if (!fsm) return;
        const auto applied = fsm->last_applied();
        // A read quorum may temporarily expose a shorter confirmed prefix.
        // An ordinary follower poll must never restore an older snapshot.
        if (recovery.last_lsn < applied) {
            if (rebuild) throw Corrupt("FHA takeover would roll back applied state");
            return;
        }
        const bool reporting = rebuild || fsm_failed || !fsm_ready || recovery.has_checkpoint || !recovery.entries.empty();
        if (reporting) {
            if (!rebuild) begin_recovery(RecoveryPhase::RestoringCheckpoint);
            recovery_progress.checkpoint_bytes = recovery.checkpoint_bytes(); recovery_progress.checkpoint_processed = 0;
            recovery_progress.target_lsn = recovery.last_lsn; recovery_progress.applied_lsn = applied;
        }
        const auto restore = [&] {
            drain_checkpoint();
            if (reporting) report(RecoveryPhase::RestoringCheckpoint);
            fsm->restore_from(recovery.checkpoint_lsn, recovery.checkpoint_bytes(), [&](const SnapshotSink& sink) {
                recovery.stream_checkpoint([&](std::string_view part) {
                    sink(part); recovery_progress.checkpoint_processed += part.size();
                    if (reporting) report(RecoveryPhase::RestoringCheckpoint);
                    if (maintenance) maintenance();
                });
            });
            recovery_progress.applied_lsn = fsm->last_applied();
        };
        try {
            stage_controls(recovery);
            if (rebuild || fsm_failed) {
                drain_checkpoint();
                fsm->restore(0, {});
                if (recovery.has_checkpoint) restore();
            } else if (recovery.has_checkpoint && recovery.checkpoint_lsn > applied) {
                restore();
            }
            const auto coverage = recovery.has_checkpoint ? recovery.checkpoint_lsn : 0;
            execute_controls(coverage);
            if (reporting) report(RecoveryPhase::ReplayingLog);
            for (const auto& entry : recovery.entries) {
                if (entry.lsn > fsm->last_applied()) { fsm->apply(entry.lsn, entry.data); ++recovery_progress.replayed_entries; }
                recovery_progress.applied_lsn = fsm->last_applied();
                if (reporting) report(RecoveryPhase::ReplayingLog);
                if (maintenance) maintenance();
                execute_controls(coverage);
            }
            if (fsm->last_applied() != recovery.last_lsn) throw Corrupt("FHA replay did not reach committed LSN");
            fsm_ready = true; fsm_failed = false;
            if (reporting && !rebuild) report(RecoveryPhase::Complete);
        } catch (const std::exception& e) { fsm_failed = true; demote(); if (reporting) recovery_error(e.what()); throw; }
          catch (...) { fsm_failed = true; demote(); if (reporting) recovery_error("unknown FSM restore error"); throw; }
    }
};

Instance::Instance(std::vector<std::shared_ptr<Replica>> replicas, std::string root_id, std::string node_id,
             std::uint64_t capacity, std::unique_ptr<Fsm> fsm, LeaseClock* clock)
    : impl_(std::make_unique<Impl>(std::move(replicas), std::move(root_id), std::move(node_id), capacity, std::move(fsm), clock)) {}
Instance::~Instance() {
    impl_->drain_checkpoint();
    while (impl_->proposal_count || impl_->pump_posted) async::Loop::current().run_one(true);
}

void Instance::configure_recovery_observer(std::function<void(const RecoveryProgress&)> observer) {
    impl_->check_idle(); impl_->recovery_observer = std::move(observer);
    impl_->report(impl_->recovery_progress.phase);
}

void Instance::configure_capacity(CapacityLimits limits) {
    impl_->check_idle();
    if (!limits.proposal_bytes) throw std::invalid_argument("proposal byte budget must be positive");
    if (limits.fsm_bytes && !dynamic_cast<KvFsm*>(impl_->fsm.get()))
        throw std::invalid_argument("FSM capacity budget requires KvFsm");
    impl_->limits = limits;
}

void Instance::configure_journals(std::vector<std::shared_ptr<Replica>> replicas) {
    impl_->check_idle();
    if (impl_->leader || impl_->journal || replicas.size() != 5) throw Conflict("configure journal routing before startup");
    impl_->replicas = std::move(replicas);
}

void Instance::configure_membership(std::array<std::string, 5> members, ReplicaFactory factory) {
    auto& state = *impl_; state.check_idle();
    if (state.factory || state.leader || !factory) throw Conflict("membership resolver must be configured once before use");
    state.root->configure_membership(members);
    state.members = std::move(members); state.factory = std::move(factory);
}

std::unique_ptr<PaxosRoot> Instance::prepare_destination(const MembershipChange& change) {
    auto& state = *impl_;
    if (!metaspace::encoded(change.new_root) ||
        change.new_root != metaspace::transfer_root(change.old_root, change.epoch, metaspace::pg(change.new_root)))
        throw Conflict("invalid transfer Root for this Shard and epoch");
    std::vector<std::shared_ptr<Replica>> destination;
    for (const auto& member : change.new_members) destination.push_back(state.factory(member));
    auto next = std::make_unique<PaxosRoot>(destination, change.new_root, state.node_id, state.capacity);
    next->configure_membership(change.new_members);
    next->prepare_transfer(change);
    return next;
}

void Instance::finish_change(const MembershipChange& change, std::unique_ptr<PaxosRoot> next) {
    impl_->drain_checkpoint();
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
        const auto recovered = ShardJournal::recover(state.replicas, current->manifest_id, true);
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
    auto& state = *impl_; state.check_idle(); change.validate();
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
        ++state.control_count;
    } else {
        std::optional<RootEntry> current;
        try { current = state.root->observe(); }
        catch (const Conflict&) {} // An accepted transfer may lack its certificate.
        if (current && current->transfer && *current->transfer != change) throw Conflict("membership transfer was superseded");
        if (!current || !current->transfer) {
            const auto tail = ShardJournal::tail(state.replicas, change.manifest_id, nullptr, true);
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
    impl_->check_idle();
    impl_->root->bootstrap();
}

CampaignResult Instance::campaign() {
    impl_->drain_checkpoint();
    auto& state = *impl_;
    state.check_idle();
    state.demote(); state.begin_recovery(RecoveryPhase::Electing);
    struct Outcome {
        Impl& state; bool complete = false;
        ~Outcome() { if (!complete) state.report(RecoveryPhase::Failed); }
    } outcome{state};
    try {
    for (unsigned hop = 0; hop < 64; ++hop) {
        // Recheck voters that were unavailable at the previous transfer. This
        // is election/helper work, never a side effect of read-only observe().
        if (!state.transfers.empty()) state.root->prepare_transfer(state.transfers.back());
        const auto previous = state.root->recover();
        if (previous && previous->transfer) { finish_change(*previous->transfer); continue; }
        if (previous && previous->slot == std::numeric_limits<std::uint64_t>::max()) throw Conflict("FHA root slots exhausted");
        auto id = candidate_id(state.root_id, previous);
        for (unsigned attempt = 0; !state.replicas.front()->allocation_allowed(id); ++attempt) {
            if (attempt >= 10000) throw Unavailable("no writable Manifest PG");
            id = candidate_id(state.root_id, previous);
        }
        auto candidate = std::make_unique<ShardJournal>(state.replicas, id, state.capacity);
        // The predecessor link must survive a crash immediately after root election.
        candidate->prepare(previous ? previous->manifest_id : std::string{});
        const auto chosen = state.root->propose(previous ? previous->slot + 1 : 0, candidate->manifest_id());
        if (chosen.manifest_id != candidate->manifest_id()) throw Conflict("another manifest won this FHA election");
        Recovery recovery;
        try { recovery = candidate->activate(state.consumed_change, bool(state.fsm), [&](std::uint64_t bytes, std::uint64_t total) {
            state.recovery_progress.checkpoint_bytes = total; state.recovery_progress.checkpoint_processed = bytes;
            state.report(RecoveryPhase::CopyingCheckpoint);
        }); }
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
        auto next_renewal = state.clock.now() + std::chrono::milliseconds(100);
        state.apply_recovery(recovery, true, [&] {
            if (state.clock.now() >= next_renewal) {
                candidate->heartbeat();
                next_renewal = state.clock.now() + std::chrono::milliseconds(100);
            }
        });
        state.chosen = chosen;
        state.journal = std::move(candidate);
        state.lease.begin(state.term());
        const auto sent = state.clock.now();
        state.journal->heartbeat();
        state.renew(sent);
        state.leader = true; outcome.complete = true; state.report(RecoveryPhase::Complete);
        return {chosen, std::move(recovery)};
    }
    throw Conflict("membership redirect chain exceeds 64 roots");
    } catch (const std::exception& e) { state.recovery_error(e.what()); throw; }
      catch (...) { state.recovery_error("unknown election/recovery error"); throw; }
}

Progress Instance::heartbeat() {
    auto& state = *impl_;
    state.check_idle();
    if (!state.leader || !state.journal) throw Conflict("FHA instance has no active primary");
    rotate_if_needed();
    // A heartbeat waits on RPCs and pumps the owner loop. Hold the same
    // admission as checkpoint publication so its completion cannot reenter
    // the journal while append_control temporarily marks it unavailable.
    auto control = state.enter_control().get();
    const auto sent = state.clock.now();
    try { state.journal->heartbeat(); state.renew(sent); }
    catch (...) { state.demote(); throw; }
    const auto tail = state.journal->current_tail();
    return {state.chosen.slot, state.chosen.manifest_id, tail.log_sequence, tail.log_id, tail.length, tail.sealed, state.epoch, tail.activation_bytes};
}

Progress Instance::renew_lease_if_due(std::chrono::milliseconds interval) {
    auto& state = *impl_; state.check_owner(); state.require_primary();
    if (interval <= std::chrono::milliseconds::zero()) throw std::invalid_argument("invalid renewal interval");
    if (!state.journal->rotation_required() && state.lease.recently_renewed(state.clock.now(), interval)) {
        const auto tail = state.journal->current_tail();
        return {state.chosen.slot, state.chosen.manifest_id, tail.log_sequence, tail.log_id, tail.length, tail.sealed, state.epoch, tail.activation_bytes};
    }
    return heartbeat();
}

ReadTerm Instance::check_read_lease() const {
    return read_lease_window().term;
}
ReadLeaseWindow Instance::read_lease_window() const {
    const auto& state = *impl_;
    state.check_owner(); state.require_fsm(); state.require_primary();
    if (!state.fsm_ready || state.fsm_failed || state.fsm->last_applied() != state.journal->last_lsn())
        throw Conflict("FHA state machine is not caught up for lease read");
    return state.lease.window(state.clock.now());
}
void Instance::validate_read_lease(ReadTerm term) const {
    if (check_read_lease() != term) throw Conflict("FHA term changed during read");
}

void Instance::step_down() {
    auto& state = *impl_;
    state.check_idle(); state.require_primary();
    // Fail closed even if quorum confirmation is lost. Never append another
    // value after the uncertain control record in the old generation.
    state.demote();
    state.journal->step_down();
    ++state.control_count;
}

void Instance::configure_local_checkpoints(std::filesystem::path directory) {
    impl_->check_idle(); impl_->local_checkpoint.directory(std::move(directory));
}
void Instance::transfer_leader(const std::string& id, const std::string& target, const std::string& manifest) {
    auto& state = *impl_; state.check_idle(); state.require_fsm();
    ControlCommand wanted; wanted.type = ControlType::TransferLeader; wanted.id = id; wanted.target = target;
    (void)encode_control(wanted);
    if (target == state.node_id || manifest.empty()) throw std::invalid_argument("transfer requires another node and expected Manifest");
    if (!state.leader || manifest != state.chosen.manifest_id) {
        const auto prior = ShardJournal::controls(state.replicas, manifest);
        for (const auto& command : prior) if (command.id == id) {
            if (command.type != wanted.type || command.target != target) throw Conflict("transfer ID reused with different parameters");
            return;
        }
        throw Conflict("transfer must be issued to the expected generation's leader");
    }
    state.demote(); // Any ambiguous terminal write leaves the old writer stopped.
    state.journal->transfer_leader(id, target);
    ++state.control_count;
}

std::optional<Progress> Instance::observe() {
    auto& state = *impl_;
    state.check_idle();
    const auto current = state.root->observe();
    if (!current) return std::nullopt;
    if (current->transfer) throw MembershipPending(*current->transfer);
    const auto tail = ShardJournal::observe_tail(state.replicas, current->manifest_id);
    return Progress{current->slot, current->manifest_id, tail.log_sequence, tail.log_id, tail.length, tail.sealed, state.epoch, tail.activation_bytes};
}

std::optional<Progress> Instance::catch_up() {
    maintain_checkpoint();
    auto& state = *impl_;
    state.check_idle(); state.require_fsm();
    if (state.leader) return observe();
    auto current = state.root->observe();
    for (unsigned hop = 0; current && current->transfer && hop < 64; ++hop) {
        finish_change(*current->transfer); current = state.root->observe();
    }
    if (current && current->transfer) throw Conflict("membership redirect chain exceeds 64 roots");
    if (!current) return std::nullopt;
    Tail tail;
    Recovery recovery;
    state.tail_cursor.observation_time = std::chrono::steady_clock::time_point(state.clock.now());
    try { recovery = ShardJournal::tail_incremental(state.replicas, current->manifest_id, state.tail_cursor,
                                                  state.fsm_failed ? 0 : state.fsm->last_applied(), &tail,
        [&](const ControlCommand& command) {
            return (command.type == ControlType::TransferLeader && command.target == state.node_id) ||
                   (command.type == ControlType::ChangeMember && command.id != state.consumed_change);
        }, true); }
    catch (const ActivationPending&) {
        // Recovery can take longer than a failure-detection interval. Quorum
        // progress in the candidate's copying logs is liveness evidence, but
        // cannot initialize or update the application state before activation.
        tail = ShardJournal::observe_tail(state.replicas, current->manifest_id);
        return Progress{current->slot, current->manifest_id, tail.log_sequence, tail.log_id, tail.length, tail.sealed, state.epoch, tail.activation_bytes};
    }
    if (recovery.transfer && recovery.transfer->change_id != state.consumed_change) {
        finish_change(*recovery.transfer);
        return catch_up();
    }
    for (const auto& command : recovery.controls) {
        if (command.type == ControlType::TransferLeader && command.target == state.node_id && command.manifest == current->manifest_id) {
            // Root-selected generation fences stale commands. campaign creates
            // a new Manifest, so re-reading this intent cannot trigger it twice.
            const auto verified = state.root->observe();
            if (!verified || *verified != *current) throw Conflict("leadership transfer generation changed");
            campaign();
            const auto tail = state.journal->current_tail();
            return Progress{state.chosen.slot, state.chosen.manifest_id, tail.log_sequence, tail.log_id, tail.length, tail.sealed, state.epoch, tail.activation_bytes};
        }
    }
    state.apply_recovery(recovery, false);
    if (current->slot >= state.chosen.slot) state.chosen = *current;
    return Progress{current->slot, current->manifest_id, tail.log_sequence, tail.log_id, tail.length, tail.sealed, state.epoch, tail.activation_bytes};
}

std::uint64_t Instance::propose(std::string_view command) { return propose_async(std::string(command)).get(); }
async::Task<std::uint64_t> Instance::propose_async(std::string command) {
    co_return co_await propose_stamped_async([command = std::move(command)](std::uint64_t) mutable { return std::move(command); });
}
async::Task<std::uint64_t> Instance::propose_stamped_async(std::function<std::string(std::uint64_t)> encode) {
    auto& state = *impl_;
    state.check_owner();
    if (state.control_admission.locked()) { auto admission = co_await state.control_admission.lock(); }
    state.require_fsm(); state.require_primary();
    if (state.mutation_in_flight) throw Conflict("FHA control mutation is in progress");
    if (!state.proposal_count) {
        rotate_if_needed(); state.assigned_lsn = state.journal->last_lsn();
        if (state.assigned_lsn != state.fsm->last_applied()) throw Corrupt("FHA leader has unapplied log entries");
    }
    if (!state.fsm_ready || state.fsm_failed) throw Conflict("FHA state machine requires recovery");
    if (state.proposal_count >= 2048) { ++state.capacity_rejections; throw ResourceExhausted("FHA proposal queue is full"); }
    if (state.assigned_lsn == UINT64_MAX) throw Conflict("FHA log sequence exhausted");
    Impl::Proposal request; request.lsn = state.assigned_lsn + 1; request.command = encode(request.lsn);
    if (state.limits.fsm_bytes) {
        request.reservation = static_cast<const KvFsm*>(state.fsm.get())->reservation(request.command, state.proposal_count != 0);
    } else state.fsm->validate(request.command);
    if (request.command.size() > state.capacity - 45) throw std::invalid_argument("FSM command exceeds configured LogChunk capacity");
    if (state.proposal_bytes > state.limits.proposal_bytes || request.command.size() > state.limits.proposal_bytes - state.proposal_bytes) {
        ++state.capacity_rejections; throw ResourceExhausted("FHA pending proposal byte limit exhausted");
    }
    if (const auto* kv = dynamic_cast<const KvFsm*>(state.fsm.get());
        kv && kv->backpressure_state() == BackpressureState::Hard) {
        ++state.capacity_rejections; throw ResourceExhausted("FHA tiered FSM compaction backpressure");
    }
    if (state.limits.fsm_bytes) {
        const auto* kv = dynamic_cast<const KvFsm*>(state.fsm.get());
        const auto used = kv->capacity().estimated_bytes;
        // Zero-growth operations (notably deletes) remain available above the
        // limit after recovery. No committed apply or recovery checks this cap.
        if (request.reservation && (used >= state.limits.fsm_bytes ||
            state.reserved_fsm_bytes >= state.limits.fsm_bytes - used ||
            request.reservation > state.limits.fsm_bytes - used - state.reserved_fsm_bytes)) {
            ++state.capacity_rejections; throw ResourceExhausted("FHA estimated live KV byte limit exhausted");
        }
    }
    state.proposals.push_back(&request);
    state.reserved_fsm_bytes += request.reservation;
    state.assigned_lsn = request.lsn; ++state.proposal_count; state.proposal_bytes += request.command.size(); state.kick();
    co_await request.done;
    if (request.error) std::rethrow_exception(request.error);
    co_return request.lsn;
}

std::optional<std::string> Instance::get(std::string_view key) const { return get_async(std::string(key)).get(); }
async::Task<std::optional<std::string>> Instance::get_async(std::string key) const {
    const auto& state = *impl_;
    state.check_owner(); state.require_fsm();
    if (!state.fsm_ready || state.fsm_failed) throw Unavailable("FHA state machine has not completed recovery");
    const auto* kv = dynamic_cast<const KvFsm*>(state.fsm.get());
    if (!kv) throw Conflict("FHA state machine is not a KV state machine");
    co_return kv->get(key);
}

std::vector<SetEntry> Instance::scan(std::string_view prefix, std::optional<std::string_view> start_after,
                                   std::size_t limit, std::size_t max_bytes, bool* has_more) const {
    auto result = scan_async(std::string(prefix), start_after ? std::optional<std::string>(*start_after) : std::nullopt, limit, max_bytes).get();
    if (has_more) *has_more = result.has_more;
    return std::move(result.entries);
}
async::Task<Instance::ScanResult> Instance::scan_async(std::string prefix, std::optional<std::string> start_after,
                                                   std::size_t limit, std::size_t max_bytes,
                                                   std::optional<std::string> start, std::optional<std::string> end, bool reverse) const {
    const auto& state = *impl_;
    state.check_owner(); state.require_fsm();
    if (!state.fsm_ready || state.fsm_failed) throw Unavailable("FHA state machine has not completed recovery");
    const auto* kv = dynamic_cast<const KvFsm*>(state.fsm.get());
    if (!kv) throw Conflict("FHA state machine is not a KV state machine");
    bool more = false;
    auto result = kv->scan(prefix, start_after ? std::optional<std::string_view>(*start_after) : std::nullopt, limit, max_bytes, &more,
        start ? std::optional<std::string_view>(*start) : std::nullopt,
        end ? std::optional<std::string_view>(*end) : std::nullopt, reverse);
    co_return ScanResult{std::move(result), more};
}

bool Instance::checkpoint_due() const {
    const auto& state = *impl_; state.check_owner(); state.require_primary();
    return state.journal->checkpoint_due();
}
unsigned Instance::collect_garbage(unsigned budget) {
    auto& state = *impl_; state.check_idle(); state.require_primary();
    auto control = state.enter_control().get();
    return state.journal->collect_garbage(budget, [&] {
        if (state.lease.recently_renewed(state.clock.now(), std::chrono::milliseconds(100))) return;
        const auto sent = state.clock.now();
        try { state.journal->heartbeat(); state.renew(sent); }
        catch (...) { state.demote(); throw; }
    });
}

bool Instance::checkpoint_pending() const {
    impl_->check_owner();
    const auto* kv = dynamic_cast<const KvFsm*>(impl_->fsm.get());
    return impl_->snapshot_running || (kv && kv->snapshot_pending());
}
bool Instance::maintain_checkpoint() {
    auto& state = *impl_; state.check_owner();
    if (state.follower_checkpoint && state.follower_checkpoint->ready()) {
        auto done = std::move(*state.follower_checkpoint); state.follower_checkpoint.reset();
        try { done.get(); } catch (const Corrupt&) { state.fsm_failed = true; state.demote(); throw; }
    }
    if (auto* kv = dynamic_cast<KvFsm*>(state.fsm.get())) return !kv->merge_snapshot(128) && !state.snapshot_running;
    return false;
}
void Instance::snapshot() {
    auto task = snapshot_async();
    while (!task.ready()) {
        async::Loop::current().run_one_until(std::chrono::steady_clock::now() + std::chrono::milliseconds(10));
        if (impl_->leader && !impl_->proposal_count) renew_lease_if_due(std::chrono::milliseconds(100));
    }
    task.get();
    if (auto* kv = dynamic_cast<KvFsm*>(impl_->fsm.get())) while (!kv->merge_snapshot(128)) async::poll(16);
}
async::Task<void> Instance::snapshot_async() {
    auto& state = *impl_; state.check_idle(); state.require_fsm(); state.require_primary();
    if (!state.background_supported()) { snapshot_legacy(); co_return; }
    if (checkpoint_pending()) throw Conflict("checkpoint already running or merging");
    rotate_if_needed();
    if (!state.fsm_ready || state.fsm_failed || state.fsm->last_applied() != state.journal->last_lsn())
        throw Conflict("FHA state machine is not caught up for checkpoint");
    ShardJournal::CheckpointPlan plan;
    std::optional<async::Task<void>> capture;
    {
        Impl::Mutation switching(state);
        try {
            plan = state.journal->prepare_checkpoint(state.fsm->last_applied(), static_cast<KvFsm*>(state.fsm.get())->snapshot_bytes());
        } catch (...) { state.demote(); throw; }
        Recovery control; control.controls.push_back(plan.command); state.stage_controls(control);
        capture.emplace(state.capture_background(plan.command, &plan));
    }
    try { co_await *capture; } catch (const Corrupt&) { state.fsm_failed = true; state.demote(); throw; }
    if (state.executed_controls.insert(plan.command.id).second) ++state.control_count;
    std::erase_if(state.pending_controls, [&](const auto& pending) { return pending.id == plan.command.id; });
}

void Instance::snapshot_legacy() {
    auto& state = *impl_;
    state.check_idle(); state.require_fsm(); state.require_primary();
    rotate_if_needed();
    if (!state.fsm_ready || state.fsm_failed || state.fsm->last_applied() != state.journal->last_lsn()) {
        throw Conflict("FHA state machine is not caught up for checkpoint");
    }
    const auto maintenance = [&] {
        if (state.lease.recently_renewed(state.clock.now(), std::chrono::milliseconds(100))) return;
        const auto sent = state.clock.now(); state.journal->heartbeat(); state.renew(sent);
    };
    try {
        ControlCommand command;
        state.journal->checkpoint_stream(state.fsm->last_applied(),
            [&](const ShardJournal::SnapshotSink& sink) {
                const auto digest = state.capture(command, sink, maintenance);
                state.completed_checkpoints[command.id] = digest;
                if (state.executed_controls.insert(command.id).second) ++state.control_count;
                std::erase_if(state.pending_controls, [&](const auto& pending) { return pending.id == command.id; });
            }, maintenance,
            [&](const ControlCommand& started) {
                command = started;
                Recovery control; control.controls.push_back(started); state.stage_controls(control);
            });
        maintenance();
    } catch (...) { state.demote(); throw; }
}

std::uint64_t Instance::append(std::string_view data) { return append_async(std::string(data)).get(); }
async::Task<std::uint64_t> Instance::append_async(std::string data) {
    auto& state = *impl_;
    state.check_idle();
    if (state.fsm) throw Conflict("opaque append is disabled with an FSM; use propose");
    if (!state.leader || !state.journal) throw Conflict("FHA instance has no active primary");
    rotate_if_needed();
    Impl::Mutation active(state);
    const auto last = state.journal->last_lsn();
    if (last == std::numeric_limits<std::uint64_t>::max()) throw Conflict("FHA log sequence exhausted");
    const auto sent = state.clock.now();
    try { co_await state.journal->append_async(last + 1, std::move(data)); state.renew(sent); }
    catch (...) { state.demote(); throw; }
    co_return last + 1;
}

void Instance::checkpoint(std::string_view data) {
    auto& state = *impl_;
    state.check_idle();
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
    InstanceStatus status;
    if (impl_->journal) status.journal = impl_->journal->status();
    if (const auto* kv = dynamic_cast<const KvFsm*>(impl_->fsm.get())) status.kv = kv->capacity();
    status.limits = impl_->limits; status.pending_proposals = impl_->proposal_count;
    status.pending_proposal_bytes = impl_->proposal_bytes; status.reserved_fsm_bytes = impl_->reserved_fsm_bytes;
    status.capacity_rejections = impl_->capacity_rejections; status.recovery_checkpoint_bytes = impl_->recovery_checkpoint_bytes;
    status.leader = impl_->leader; status.slot = impl_->chosen.slot; status.last_lsn = last;
    status.manifest_id = impl_->chosen.manifest_id; status.last_applied = applied; status.fsm_enabled = bool(impl_->fsm);
    status.root_id = impl_->root_id; status.config_epoch = impl_->epoch; status.members = impl_->members;
    status.control_commands_executed = impl_->control_count;
    if (impl_->latest_checkpoint) {
        status.local_checkpoint_id = impl_->latest_checkpoint->id;
        status.local_checkpoint_lsn = *impl_->latest_checkpoint->at_lsn;
        status.local_checkpoint_bytes = impl_->latest_digest.bytes;
        status.local_checkpoint_crc = impl_->latest_digest.crc;
    }
    return status;
}

} // namespace chunkstore::fha
