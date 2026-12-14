#include "support/chunk_ids.hpp"
#include "support/lease_clock.hpp"
#include "fha/fha_instance.hpp"
#include "support/unit.hpp"

#include <array>
#include <bit>
#include <deque>
#include <functional>
#include <map>

using namespace chunkstore::fha;
using unit::check;

namespace {
enum class WriteFault { before_write, lose_ack };

// Faults match an exact encoded command inside a journal append. Each script
// entry runs once, making the persist/ack boundary explicit and repeatable.
class MemoryReplica final : public Replica {
public:
    bool available = true;
    std::size_t mutations = 0;
    std::string fault_command;
    std::deque<WriteFault> write_faults;
    std::map<std::string, View> chunks;

    void create(const std::string& id, std::uint64_t capacity) override {
        ++mutations; online();
        const auto [entry, inserted] = chunks.try_emplace(id, View{capacity, false, {}});
        if (!inserted && entry->second.capacity != capacity) throw Conflict("capacity mismatch");
    }
    View read(const std::string& id) override { online(); return lookup(id); }
    Head head(const std::string& id) override {
        online();
        const auto& chunk = lookup(id);
        return {chunk.capacity, chunk.sealed, chunk.data.size()};
    }
    void write(const std::string& id, std::uint64_t offset, std::string_view data, bool seal) override {
        ++mutations; online();
        std::optional<WriteFault> fault;
        if (!write_faults.empty() && !fault_command.empty() && data.find(fault_command) != data.npos) {
            fault = write_faults.front(); write_faults.pop_front();
        }
        if (fault == WriteFault::before_write) throw Unavailable("injected pre-write storage failure");
        auto& chunk = lookup(id);
        const bool retry = offset <= chunk.data.size() && data.size() <= chunk.data.size() - offset &&
            std::string_view(chunk.data).substr(offset, data.size()) == data && (!seal || chunk.sealed);
        if (!retry) {
            if (chunk.sealed || offset != chunk.data.size()) throw Conflict("CAS mismatch or sealed Chunk");
            if (data.size() > chunk.capacity - chunk.data.size()) throw Conflict("Chunk capacity exceeded");
            chunk.data.append(data); chunk.sealed = seal;
        }
        if (fault == WriteFault::lose_ack) throw Unavailable("injected lost durable-write acknowledgement");
    }

private:
    void online() const { if (!available) throw Unavailable("replica unreachable"); }
    View& lookup(const std::string& id) {
        const auto found = chunks.find(id);
        if (found == chunks.end()) throw NotFound("Chunk absent");
        return found->second;
    }
};

struct Cluster {
    test::LeaseClock clock;
    std::array<std::shared_ptr<MemoryReplica>, 5> nodes;
    std::vector<std::shared_ptr<Replica>> replicas;
    Cluster() {
        for (auto& node : nodes) { node = std::make_shared<MemoryReplica>(); replicas.push_back(node); }
    }
    void reachable(unsigned mask) {
        for (unsigned i = 0; i != nodes.size(); ++i) nodes[i]->available = (mask & (1U << i)) != 0;
    }
    void fault_everywhere(std::string_view command, WriteFault fault) {
        for (auto& node : nodes) { node->fault_command = command; node->write_faults.push_back(fault); }
    }
    std::size_t mutations() const {
        std::size_t count = 0;
        for (const auto& node : nodes) count += node->mutations;
        return count;
    }
    unsigned durable_copies(std::string_view command) const {
        unsigned count = 0;
        for (const auto& node : nodes) {
            for (const auto& [id, chunk] : node->chunks) {
                (void)id;
                if (chunk.data.find(command) != chunk.data.npos) { ++count; break; }
            }
        }
        return count;
    }
};

class ScriptedFsm final : public Fsm {
public:
    KvFsm kv;
    std::optional<std::uint64_t> fail_apply_once, fail_restore_once;
    std::size_t apply_attempts = 0, restore_attempts = 0;
    std::function<void()> before_apply;
    void validate(std::string_view command) const override { kv.validate(command); }
    void apply(std::uint64_t lsn, std::string_view command) override {
        ++apply_attempts;
        if (before_apply) before_apply();
        if (fail_apply_once == lsn) {
            fail_apply_once.reset(); throw Unavailable("injected atomic FSM apply failure");
        }
        kv.apply(lsn, command);
    }
    std::string snapshot() const override { return kv.snapshot(); }
    void restore(std::uint64_t lsn, std::string_view image) override {
        ++restore_attempts;
        if (fail_restore_once == lsn) {
            fail_restore_once.reset(); throw Unavailable("injected atomic checkpoint restore failure");
        }
        kv.restore(lsn, image);
    }
    std::uint64_t last_applied() const override { return kv.last_applied(); }
};

constexpr std::uint64_t capacity = 8192;
constexpr unsigned all = 0b11111;

void internal_control_failure_never_applies_or_keeps_leadership() {
    for (const auto kind : {ControlType::Checkpoint, ControlType::StepDown}) {
        for (const auto fault : {WriteFault::before_write, WriteFault::lose_ack}) {
            Cluster c;
            auto machine = std::make_unique<ScriptedFsm>(); auto* spy = machine.get();
            Instance leader(c.replicas, chunkstore::metaspace::root(1), "leader", capacity, std::move(machine), &c.clock);
            leader.bootstrap(); leader.campaign(); leader.propose(encode_set("key", "committed"));
            std::string prefix = "FJM1"; prefix.push_back(static_cast<char>(JournalOperation::Control));
            c.fault_everywhere(prefix, fault);
            unit::expect<Unavailable>([&] {
                if (kind == ControlType::StepDown) leader.step_down(); else leader.snapshot();
            });
            check(!leader.status().leader && spy->apply_attempts == 1 && spy->kv.get("key") == "committed",
                  "failed internal operation mutated user FSM or kept leader");
            check(c.durable_copies(prefix) == (fault == WriteFault::lose_ack ? 5U : 0U), "wrong durable fault boundary");
            unit::expect<Conflict>([&] { leader.propose(encode_set("bad", "after failed control")); });
            Instance follower(c.replicas, chunkstore::metaspace::root(1), "follower", capacity, std::make_unique<KvFsm>(), &c.clock);
            const auto mutations = c.mutations(); follower.catch_up();
            check(c.mutations() == mutations && follower.get("key") == "committed" && follower.status().last_applied == 1,
                  "failed internal control entered follower apply or hid committed user data");
            const auto recovered = follower.campaign();
            check(!recovered.recovery.has_checkpoint && recovered.recovery.entries.size() == 1,
                  "checkpoint intent was mistaken for completion or control entered replay");
            check(follower.propose(encode_set("key", "new primary")) == 2, "control fault prevented takeover writes");
        }
    }
}

void every_three_voter_quorum_commits_tails_and_restarts() {
    unsigned cases = 0;
    for (unsigned mask = 0; mask <= all; ++mask) {
        if (std::popcount(mask) != 3) continue;
        Cluster c;
        Instance leader(c.replicas, chunkstore::metaspace::root(1), "leader", capacity, std::make_unique<KvFsm>(), &c.clock);
        leader.bootstrap();
        c.reachable(mask);
        leader.campaign();
        const auto command = encode_set("quorum", std::to_string(mask));
        check(leader.propose(command) == 1 && c.durable_copies(command) == 3 &&
              leader.get("quorum") == std::to_string(mask) && leader.status().last_applied == 1,
              "one three-voter membership failed to commit and apply");
        Instance follower(c.replicas, chunkstore::metaspace::root(1), "follower", capacity, std::make_unique<KvFsm>(), &c.clock);
        leader.heartbeat(); const auto writes = c.mutations();
        follower.catch_up();
        check(c.mutations() == writes && follower.get("quorum") == std::to_string(mask) &&
              follower.status().last_applied == 1, "three-voter follower tail changed storage or lost data");
        Instance restarted(c.replicas, chunkstore::metaspace::root(1), "restarted", capacity, std::make_unique<KvFsm>(), &c.clock);
        const auto recovery = restarted.campaign();
        check(recovery.recovery.last_lsn == 1 && restarted.status().last_applied == 1 && restarted.status().leader &&
              restarted.get("quorum") == std::to_string(mask), "restart did not recover one three-voter quorum");
        check(restarted.propose(encode_set("next", "committed")) == 2, "restarted quorum reused an LSN");
        ++cases;
    }
    check(cases == 10, "three-voter matrix did not cover all ten combinations");
}

void every_two_voter_partition_rejects_speculative_apply() {
    unsigned cases = 0;
    for (unsigned mask = 0; mask <= all; ++mask) {
        if (std::popcount(mask) != 2) continue;
        Cluster c;
        Instance leader(c.replicas, chunkstore::metaspace::root(1), "leader", capacity, std::make_unique<KvFsm>(), &c.clock);
        leader.bootstrap(); leader.campaign();
        leader.propose(encode_set("key", "acknowledged"));
        c.reachable(mask);
        const auto uncertain = encode_set("key", "unacknowledged");
        unit::expect<Unavailable>([&] { leader.propose(uncertain); });
        check(c.durable_copies(uncertain) == 2 && !leader.status().leader && leader.status().last_applied == 1 &&
              leader.get("key") == "acknowledged", "two-voter partition acknowledged or applied an uncertain write");
        const auto attempts = c.mutations();
        unit::expect<Conflict>([&] { leader.propose(encode_set("key", "forbidden retry")); });
        check(c.mutations() == attempts, "failed generation sent another write before recovery");
        c.reachable(all);
        Instance successor(c.replicas, chunkstore::metaspace::root(1), "successor", capacity, std::make_unique<KvFsm>(), &c.clock);
        const auto recovered = successor.campaign();
        check(recovered.recovery.last_lsn == 2 && successor.get("key") == "unacknowledged" &&
              successor.status().last_applied == 2, "takeover failed to adopt a complete uncertain minority suffix");
        ++cases;
    }
    check(cases == 10, "two-voter matrix did not cover all ten combinations");
}

void failure_before_write_leaves_no_new_history() {
    Cluster c;
    Instance leader(c.replicas, chunkstore::metaspace::root(1), "leader", capacity, std::make_unique<KvFsm>(), &c.clock);
    leader.bootstrap(); leader.campaign();
    leader.propose(encode_set("key", "old"));
    const auto rejected = encode_set("key", "never persisted");
    c.fault_everywhere(rejected, WriteFault::before_write);
    c.fault_everywhere(rejected, WriteFault::before_write); // Fail successor replay too.
    unit::expect<Unavailable>([&] { leader.propose(rejected); });
    check(c.durable_copies(rejected) == 0 && !leader.status().leader && leader.status().last_applied == 1 &&
          leader.get("key") == "old", "pre-write failure introduced new visible history");
    Instance successor(c.replicas, chunkstore::metaspace::root(1), "successor", capacity, std::make_unique<KvFsm>(), &c.clock);
    check(successor.campaign().recovery.last_lsn == 1 && successor.get("key") == "old",
          "recovery invented a write that no replica persisted");
    check(successor.propose(encode_set("key", "replacement")) == 2 && successor.get("key") == "replacement",
          "recovery could not use the first uncommitted LSN");
}

void lost_acknowledgements_adopt_durable_write_on_takeover() {
    Cluster c;
    Instance leader(c.replicas, chunkstore::metaspace::root(1), "leader", capacity, std::make_unique<KvFsm>(), &c.clock);
    leader.bootstrap(); leader.campaign();
    leader.propose(encode_set("key", "old"));
    const auto uncertain = encode_set("key", "durable without response");
    c.fault_everywhere(uncertain, WriteFault::lose_ack);
    c.fault_everywhere(uncertain, WriteFault::lose_ack); // Fail successor replay too.
    unit::expect<Unavailable>([&] { leader.propose(uncertain); });
    check(c.durable_copies(uncertain) == 5 && !leader.status().leader && leader.status().last_applied == 1 &&
          leader.get("key") == "old", "lost ACK caused speculative leader apply or lost durable data");
    Instance successor(c.replicas, chunkstore::metaspace::root(1), "successor", capacity, std::make_unique<KvFsm>(), &c.clock);
    check(successor.campaign().recovery.last_lsn == 2 && successor.status().last_applied == 2 &&
          successor.get("key") == "durable without response", "quorum-durable unacknowledged write was not recovered");
    check(successor.propose(encode_set("key", "after takeover")) == 3,
          "takeover reused the LSN of a durable write with lost acknowledgements");
}

void transient_failure_replays_without_election() {
    for (const auto fault : {WriteFault::before_write, WriteFault::lose_ack}) {
        Cluster c;
        Instance leader(c.replicas, chunkstore::metaspace::root(1), "leader", capacity, std::make_unique<KvFsm>(), &c.clock);
        leader.bootstrap(); leader.campaign(); leader.propose(encode_set("old", "keep"));
        const auto before = leader.status();
        const auto command = encode_set("new", "replayed"); c.fault_everywhere(command, fault);
        check(leader.propose(command) == 2 && c.durable_copies(command) >= 3,
              "transient failure did not replay durably at original LSN");
        check(leader.status().leader && leader.status().manifest_id == before.manifest_id &&
              leader.get("old") == "keep" && leader.get("new") == "replayed", "replay changed term or lost FSM state");
        leader.heartbeat();
        Instance follower(c.replicas, chunkstore::metaspace::root(1), "follower", capacity, std::make_unique<KvFsm>(), &c.clock);
        follower.catch_up();
        check(follower.status().last_applied == 2 && follower.get("new") == "replayed", "follower duplicated replay");
    }
}

void follower_apply_failure_rebuilds_on_retry_without_writes() {
    Cluster c;
    Instance leader(c.replicas, chunkstore::metaspace::root(1), "leader", capacity, std::make_unique<KvFsm>(), &c.clock);
    leader.bootstrap(); leader.campaign();
    leader.propose(encode_set("key", "one"));
    leader.propose(encode_set("key", "two"));
    leader.propose(encode_set("other", "three"));
    auto fsm = std::make_unique<ScriptedFsm>();
    auto* spy = fsm.get(); spy->fail_apply_once = 2;
    Instance follower(c.replicas, chunkstore::metaspace::root(1), "follower", capacity, std::move(fsm), &c.clock);
    leader.heartbeat(); const auto writes = c.mutations();
    unit::expect<Unavailable>([&] { follower.catch_up(); });
    check(!follower.status().leader && follower.status().last_applied == 1 && spy->kv.get("key") == "one" &&
          !spy->kv.get("other"), "failed follower apply advanced past the failed operation");
    unit::expect<Unavailable>([&] { (void)follower.get("key"); });
    follower.catch_up();
    check(c.mutations() == writes && follower.status().last_applied == 3 && spy->kv.get("key") == "two" &&
          spy->kv.get("other") == "three" && spy->apply_attempts == 5 && spy->restore_attempts == 1,
          "follower retry failed to rebuild the complete ordered state");
    follower.catch_up();
    check(c.mutations() == writes && spy->apply_attempts == 5, "unchanged follower poll replayed or wrote data");
}

void checkpoint_restore_failure_blocks_leadership_until_retry() {
    Cluster c;
    Instance leader(c.replicas, chunkstore::metaspace::root(1), "leader", capacity, std::make_unique<KvFsm>(), &c.clock);
    leader.bootstrap(); leader.campaign();
    leader.propose(encode_set("key", "checkpointed")); leader.snapshot();
    leader.propose(encode_set("other", "logged"));
    auto fsm = std::make_unique<ScriptedFsm>();
    auto* spy = fsm.get(); spy->fail_restore_once = 1;
    Instance successor(c.replicas, chunkstore::metaspace::root(1), "successor", capacity, std::move(fsm), &c.clock);
    spy->before_apply = [&] { check(!successor.status().leader, "recovery enabled leader before FSM apply"); };
    unit::expect<Unavailable>([&] { successor.campaign(); });
    check(!successor.status().leader && successor.status().last_applied == 0 && spy->apply_attempts == 0,
          "failed checkpoint restore exposed leadership or applied the suffix");
    unit::expect<Unavailable>([&] { (void)successor.get("key"); });
    unit::expect<Conflict>([&] { successor.propose(encode_set("forbidden", "write")); });
    // Election recovery already fenced the former primary even though the new
    // process failed locally while rebuilding its state machine.
    unit::expect<Error>([&] { leader.propose(encode_set("key", "stale")); });
    check(!leader.status().leader && leader.status().last_applied == 2 && leader.get("key") == "checkpointed",
          "old leader applied after the failed successor had fenced its log");
    const auto recovered = successor.campaign();
    check(recovered.recovery.has_checkpoint && recovered.recovery.checkpoint_lsn == 1 &&
          successor.status().leader && successor.status().last_applied == 2 && spy->kv.get("key") == "checkpointed" &&
          spy->kv.get("other") == "logged", "campaign retry did not restore checkpoint and log suffix");
    spy->before_apply = {};
    check(successor.propose(encode_set("next", "accepted")) == 3 && spy->kv.get("next") == "accepted",
          "successor could not propose after a successful restore retry");
}

void stale_quorum_polls_never_roll_back_or_duplicate_apply() {
    Cluster c;
    Instance leader(c.replicas, chunkstore::metaspace::root(1), "leader", capacity, std::make_unique<KvFsm>(), &c.clock);
    leader.bootstrap(); leader.campaign();
    leader.propose(encode_set("key", "one")); leader.heartbeat();
    auto fsm = std::make_unique<ScriptedFsm>();
    auto* spy = fsm.get();
    Instance follower(c.replicas, chunkstore::metaspace::root(1), "follower", capacity, std::move(fsm), &c.clock);
    follower.catch_up();
    c.reachable(0b00111);
    leader.propose(encode_set("key", "two")); leader.heartbeat();
    follower.catch_up();
    check(spy->apply_attempts == 2 && follower.status().last_applied == 2 && spy->kv.get("key") == "two",
          "follower did not apply the advanced quorum prefix");
    const auto writes = c.mutations();
    c.reachable(0b11100);
    const auto raw = ShardJournal::tail(c.replicas, leader.status().manifest_id);
    check(raw.last_lsn == 2, "explicit certificate was lost across a changed read quorum");
    for (unsigned i = 0; i != 5; ++i) follower.catch_up();
    check(follower.status().last_applied == 2 && spy->kv.get("key") == "two" && spy->apply_attempts == 2 &&
          spy->restore_attempts == 0, "stale reachable quorum rolled back or replayed the follower FSM");
    c.reachable(0b00111);
    for (unsigned i = 0; i != 5; ++i) follower.catch_up();
    check(c.mutations() == writes && spy->apply_attempts == 2 && follower.status().last_applied == 2,
          "repeated current-quorum polls duplicated apply or wrote storage");
}

void every_quorum_pair_preserves_history_and_fences_old_leader() {
    unsigned cases = 0;
    for (unsigned old_mask = 0; old_mask <= all; ++old_mask) {
        if (std::popcount(old_mask) != 3) continue;
        for (unsigned new_mask = 0; new_mask <= all; ++new_mask) {
            if (std::popcount(new_mask) != 3) continue;
            Cluster c;
            Instance leader(c.replicas, chunkstore::metaspace::root(1), "leader", capacity, std::make_unique<KvFsm>(), &c.clock);
            leader.bootstrap(); c.reachable(old_mask); leader.campaign();
            leader.propose(encode_set("first", "acknowledged"));
            leader.propose(encode_set("second", "also acknowledged"));
            c.reachable(new_mask);
            Instance successor(c.replicas, chunkstore::metaspace::root(1), "successor", capacity, std::make_unique<KvFsm>(), &c.clock);
            const auto recovered = successor.campaign();
            check(recovered.recovery.last_lsn == 2 && successor.status().last_applied == 2 && successor.status().leader &&
                  successor.get("first") == "acknowledged" && successor.get("second") == "also acknowledged",
                  "changed quorum lost an acknowledged operation during takeover");
            check(successor.propose(encode_set("third", "new leader")) == 3,
                  "changed quorum failed to append after recovered history");
            c.reachable(all);
            unit::expect<Error>([&] { leader.propose(encode_set("first", "stale leader")); });
            check(!leader.status().leader && leader.status().last_applied == 2 && leader.get("first") == "acknowledged",
                  "fenced old leader applied despite the successor's quorum seal");
            Instance follower(c.replicas, chunkstore::metaspace::root(1), "follower", capacity, std::make_unique<KvFsm>(), &c.clock);
            successor.heartbeat(); const auto writes = c.mutations(); follower.catch_up();
            check(c.mutations() == writes && follower.status().last_applied == 3 && follower.get("first") == "acknowledged" &&
                  follower.get("third") == "new leader", "post-takeover tail lost or mutated acknowledged history");
            ++cases;
        }
    }
    check(cases == 100, "quorum pair matrix did not cover all 100 ordered pairs");
}
}

int main() {
    return unit::run({
        {"internal_control_failure_never_applies_or_keeps_leadership", internal_control_failure_never_applies_or_keeps_leadership},
        {"every_three_voter_quorum_commits_tails_and_restarts", every_three_voter_quorum_commits_tails_and_restarts},
        {"every_two_voter_partition_rejects_speculative_apply", every_two_voter_partition_rejects_speculative_apply},
        {"failure_before_write_leaves_no_new_history", failure_before_write_leaves_no_new_history},
        {"transient_failure_replays_without_election", transient_failure_replays_without_election},
        {"lost_acknowledgements_adopt_durable_write_on_takeover", lost_acknowledgements_adopt_durable_write_on_takeover},
        {"follower_apply_failure_rebuilds_on_retry_without_writes", follower_apply_failure_rebuilds_on_retry_without_writes},
        {"checkpoint_restore_failure_blocks_leadership_until_retry", checkpoint_restore_failure_blocks_leadership_until_retry},
        {"stale_quorum_polls_never_roll_back_or_duplicate_apply", stale_quorum_polls_never_roll_back_or_duplicate_apply},
        {"every_quorum_pair_preserves_history_and_fences_old_leader", every_quorum_pair_preserves_history_and_fences_old_leader}});
}
