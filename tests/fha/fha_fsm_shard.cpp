#include "support/chunk_ids.hpp"
#include "support/lease_clock.hpp"
#include "fha/fha_instance.hpp"
#include "support/unit.hpp"

#include <filesystem>
#include <functional>
#include <unistd.h>

using namespace chunkstore::fha;
using unit::check;

namespace {
struct Directory {
    std::filesystem::path path;
    Directory() {
        char name[] = "/tmp/fha-fsm-shard-XXXXXX";
        if (!::mkdtemp(name)) throw std::runtime_error("mkdtemp");
        path = name;
    }
    ~Directory() { std::error_code ignored; std::filesystem::remove_all(path, ignored); }
};
class Peer final : public Replica {
public:
    bool available = true;
    std::size_t mutations = 0, range_bytes = 0;
    std::string tracked_command;
    bool acknowledged = false;
    explicit Peer(const std::filesystem::path& path) : storage_(path) {}
    void create(const std::string& id, std::uint64_t size) override {
        ++mutations; online(); storage_.create(id, size);
    }
    View read(const std::string& id) override { online(); return storage_.read(id); }
    Head head(const std::string& id) override { online(); return storage_.head(id); }
    RangeView read_range(const std::string& id, std::uint64_t offset, std::uint64_t length) override {
        online(); auto value = storage_.read_range(id, offset, length); range_bytes += value.data.size(); return value;
    }
    void write(const std::string& id, std::uint64_t offset, std::string_view data, bool seal) override {
        ++mutations; online(); storage_.write(id, offset, data, seal);
        if (!tracked_command.empty() && data.find(tracked_command) != data.npos) acknowledged = true;
    }
private:
    FileReplica storage_;
    void online() const { if (!available) throw Unavailable("peer offline"); }
};
struct Cluster {
    test::LeaseClock clock;
    Directory directory;
    std::vector<std::shared_ptr<Replica>> replicas;
    Cluster() {
        for (int i = 0; i != 5; ++i) replicas.push_back(std::make_shared<Peer>(directory.path / std::to_string(i)));
    }
    Peer& peer(unsigned i) { return static_cast<Peer&>(*replicas.at(i)); }
    void online(unsigned i, bool available) { peer(i).available = available; }
    std::size_t mutations() const {
        std::size_t count = 0;
        for (const auto& node : replicas) count += static_cast<const Peer&>(*node).mutations;
        return count;
    }
    void track(std::string_view command) {
        for (unsigned i = 0; i != 5; ++i) { peer(i).tracked_command = command; peer(i).acknowledged = false; }
    }
    unsigned acknowledged() const {
        unsigned count = 0;
        for (const auto& node : replicas) count += static_cast<const Peer&>(*node).acknowledged;
        return count;
    }
};
void incremental_tail_transfers_only_new_committed_bytes() {
    Cluster c; Instance primary(c.replicas, chunkstore::metaspace::root(1), "a", max_chunk_bytes, std::make_unique<KvFsm>(), &c.clock);
    primary.bootstrap(); primary.campaign();
    for (unsigned i = 0; i < 64; ++i) primary.propose(encode_set("key-" + std::to_string(i), std::string(4096, 'x')));
    Instance follower(c.replicas, chunkstore::metaspace::root(1), "b", max_chunk_bytes, std::make_unique<KvFsm>(), &c.clock);
    primary.heartbeat(); follower.catch_up(); check(follower.status().last_applied == 64, "initial incremental recovery lost data");
    const auto transferred = [&] { std::size_t n = 0; for (unsigned i = 0; i < 5; ++i) n += c.peer(i).range_bytes; return n; };
    const auto initial = transferred();
    for (unsigned i = 0; i < 10; ++i) follower.catch_up();
    check(transferred() == initial, "idle tail retransferred old Manifest or Log payloads");
    primary.propose(encode_set("new", "value")); primary.heartbeat(); follower.catch_up();
    check(follower.get("new") == "value" && transferred() - initial < 1024, "one new entry caused full-log transfer");
    primary.snapshot(); primary.propose(encode_set("after", "checkpoint")); primary.heartbeat(); follower.catch_up();
    check(follower.get("after") == "checkpoint", "checkpoint interrupted incremental cursor");
    primary.campaign(); primary.propose(encode_set("new-term", "ok")); primary.heartbeat(); follower.catch_up();
    check(follower.get("new-term") == "ok", "manifest change did not reset incremental cursor");
}

void user_records_certify_preceding_commits_for_changed_read_quorum() {
    Cluster c; Instance primary(c.replicas, chunkstore::metaspace::root(1), "a", max_chunk_bytes, std::make_unique<KvFsm>(), &c.clock);
    primary.bootstrap(); primary.campaign(); c.online(3, false); c.online(4, false);
    primary.propose(encode_set("one", "1")); primary.propose(encode_set("two", "2"));
    c.online(0, false); c.online(1, false); c.online(3, true); c.online(4, true);
    Instance follower(c.replicas, chunkstore::metaspace::root(1), "b", max_chunk_bytes, std::make_unique<KvFsm>(), &c.clock);
    follower.catch_up();
    check(follower.get("one") == "1" && !follower.get("two"), "busy log failed to certify only the prior committed LSN");
    c.online(0, true); c.online(1, true); primary.heartbeat(); c.online(0, false); c.online(1, false);
    follower.catch_up(); check(follower.get("two") == "2", "heartbeat failed to certify the final entry");
}

class SpyFsm final : public Fsm {
public:
    KvFsm kv;
    std::function<void()> before_apply;
    bool fail_apply = false;
    unsigned calls = 0;
    void validate(std::string_view command) const override { kv.validate(command); }
    void apply(std::uint64_t lsn, std::string_view command) override {
        ++calls;
        if (before_apply) before_apply();
        if (fail_apply) throw Unavailable("injected FSM apply failure");
        kv.apply(lsn, command);
    }
    std::string snapshot() const override { return kv.snapshot(); }
    void restore(std::uint64_t lsn, std::string_view data) override { kv.restore(lsn, data); }
    std::uint64_t last_applied() const override { return kv.last_applied(); }
};

void user_and_internal_operations_dispatch_separately() {
    Cluster c;
    auto primary_fsm = std::make_unique<SpyFsm>(); auto* primary = primary_fsm.get();
    auto standby_fsm = std::make_unique<SpyFsm>(); auto* standby = standby_fsm.get();
    Instance leader(c.replicas, chunkstore::metaspace::root(1), "leader", 4096, std::move(primary_fsm), &c.clock);
    Instance follower(c.replicas, chunkstore::metaspace::root(1), "follower", 4096, std::move(standby_fsm), &c.clock);
    leader.bootstrap(); leader.campaign();
    const auto put = encode_set("keep", "FJM1-StepDown-is-user-value");
    c.track(put); primary->before_apply = [&] { check(c.acknowledged() >= 3, "user apply preceded quorum"); };
    check(leader.propose(put) == 1 && primary->calls == 1, "Put missed apply");
    primary->before_apply = {};
    leader.heartbeat(); follower.catch_up();
    check(primary->calls == 1 && standby->calls == 1, "heartbeat reached application FSM");
    const auto batch = encode_write_batch({{KvOperation::Put, "temporary", "v"}, {KvOperation::Put, "last", "x"},
        {KvOperation::Delete, "last", {}}, {KvOperation::Put, "last", "y"}});
    check(leader.propose(batch) == 2 && primary->calls == 2, "batch did not apply once");
    check(leader.propose(encode_write_batch({{KvOperation::Delete, "temporary", {}}})) == 3 && primary->calls == 3,
          "Delete bypassed apply");
    leader.heartbeat(); follower.catch_up(); check(standby->calls == 3 && !standby->kv.get("temporary") && standby->kv.get("last") == "y", "follower missed Delete/batch");
    leader.snapshot(); leader.heartbeat(); follower.catch_up();
    check(primary->calls == 3 && standby->calls == 3 && leader.status().last_applied == 3,
          "checkpoint/internal operation called apply or consumed user LSN");
    check(leader.propose(encode_set("after", "checkpoint")) == 4, "internal operation left an LSN gap");
    leader.heartbeat(); follower.catch_up();
    leader.step_down(); follower.catch_up(); follower.catch_up();
    check(!leader.status().leader && primary->calls == 4 && standby->calls == 4,
          "StepDown reached user FSM or repeated polling reapplied commands");
    unit::expect<Conflict>([&] { leader.propose(put); });
    unit::expect<Conflict>([&] { leader.heartbeat(); });
    unit::expect<Conflict>([&] { leader.snapshot(); });
    unit::expect<Conflict>([&] { leader.step_down(); });
    const auto recovered = follower.campaign();
    check(recovered.recovery.has_checkpoint && recovered.recovery.checkpoint_lsn == 3 &&
          recovered.recovery.entries.size() == 1 && recovered.recovery.entries.front().data == encode_set("after", "checkpoint"),
          "internal operation escaped into application recovery");
    check(follower.propose(encode_set("new", "leader")) == 5 && standby->kv.get("keep") == "FJM1-StepDown-is-user-value",
          "successor lost data or treated user bytes as an internal operation");
}

void proposal_applies_only_after_quorum() {
    Cluster c;
    auto machine = std::make_unique<SpyFsm>();
    auto* spy = machine.get();
    Instance leader(c.replicas, chunkstore::metaspace::root(1), "leader", 4096, std::move(machine), &c.clock);
    leader.bootstrap(); leader.campaign();
    const auto command = encode_set("key", "value");
    c.track(command);
    spy->before_apply = [&] { check(c.acknowledged() >= 3, "apply ran before quorum durable writes returned"); };
    c.online(0, false); c.online(1, false);
    check(leader.propose(command) == 1 && spy->calls == 1 && spy->kv.get("key") == "value",
          "quorum proposal did not apply exactly once before returning");
    check(leader.status().last_lsn == 1 && leader.status().last_applied == 1 && leader.status().leader,
          "successful proposal returned with unapplied state");
}

void follower_tails_without_storage_mutations() {
    Cluster c;
    Instance leader(c.replicas, chunkstore::metaspace::root(1), "leader", 4096, std::make_unique<KvFsm>(), &c.clock);
    Instance follower(c.replicas, chunkstore::metaspace::root(1), "follower", 4096, std::make_unique<KvFsm>(), &c.clock);
    unit::expect<Unavailable>([&] { (void)follower.get("key"); });
    leader.bootstrap();
    check(!follower.catch_up(), "empty root produced an initialized follower");
    unit::expect<Unavailable>([&] { (void)follower.get("key"); });
    leader.campaign();
    const auto binary = std::string("v\0\xff", 3);
    check(leader.propose(encode_set("key", binary)) == 1 && leader.get("key") == binary,
          "leader state is not visible immediately after proposal");
    leader.propose(encode_set("other", "two")); leader.heartbeat();
    const auto before = c.mutations();
    const auto progress = follower.catch_up();
    check(progress && follower.get("key") == binary && follower.get("other") == "two" &&
          follower.status().last_applied == 2 && !follower.status().leader, "follower failed to apply log tail");
    for (int i = 0; i != 3; ++i) follower.catch_up();
    check(c.mutations() == before && follower.status().last_applied == 2,
          "follower tail mutated shared storage or reapplied old entries");
    unit::expect<Conflict>([&] { follower.propose(encode_set("key", "forbidden")); });
    check(follower.get("key") == binary, "follower proposal mutated local state");
}

void checkpoint_rollover_and_restart_recovery() {
    Cluster c;
    std::string final;
    std::uint64_t slot = 0;
    {
        Instance leader(c.replicas, chunkstore::metaspace::root(1), "leader", 2048, std::make_unique<KvFsm>(), &c.clock);
        leader.bootstrap(); leader.campaign();
        leader.propose(encode_set("stable", "preserved"));
        const auto first_log = leader.observe()->log_id;
        for (unsigned i = 0; i != 18; ++i) {
            final = std::string(200, static_cast<char>('a' + i));
            check(leader.propose(encode_set("key", final)) == i + 2, "rollover reused a business LSN");
            if (i == 8) leader.snapshot();
        }
        check(leader.observe()->log_id != first_log, "test did not exercise a LogChunk rollover");
        Instance follower(c.replicas, chunkstore::metaspace::root(1), "follower", 2048, std::make_unique<KvFsm>(), &c.clock);
        leader.heartbeat();
        const auto before = c.mutations();
        follower.catch_up();
        check(c.mutations() == before && follower.status().last_applied == 19 && follower.get("key") == final &&
              follower.get("stable") == "preserved", "checkpoint plus rolled log tail failed to restore follower");
        slot = leader.status().slot;
    }
    Instance restarted(c.replicas, chunkstore::metaspace::root(1), "restarted", 2048, std::make_unique<KvFsm>(), &c.clock);
    unit::expect<Unavailable>([&] { (void)restarted.get("key"); });
    const auto recovery = restarted.campaign();
    check(recovery.root.slot > slot && recovery.recovery.has_checkpoint && recovery.recovery.checkpoint_lsn == 10 &&
          restarted.status().leader && restarted.status().last_applied == 19 && restarted.get("key") == final &&
          restarted.get("stable") == "preserved", "campaign returned leadership before checkpoint and log replay");
    check(restarted.propose(encode_set("key", "after restart")) == 20, "restart lost the next LSN");
    Instance fresh_follower(c.replicas, chunkstore::metaspace::root(1), "fresh-follower", 2048, std::make_unique<KvFsm>(), &c.clock);
    restarted.heartbeat();
    const auto before = c.mutations();
    fresh_follower.catch_up();
    check(c.mutations() == before && fresh_follower.get("key") == "after restart" &&
          fresh_follower.get("stable") == "preserved" && fresh_follower.status().last_applied == 20,
          "follower could not replay across manifest election and checkpoint");
}

void failed_apply_demotes_and_replays_before_leadership() {
    Cluster c;
    auto machine = std::make_unique<SpyFsm>();
    auto* spy = machine.get();
    Instance leader(c.replicas, chunkstore::metaspace::root(1), "leader", 4096, std::move(machine), &c.clock);
    leader.bootstrap(); leader.campaign();
    const auto command = encode_set("committed", "recover me");
    c.track(command);
    spy->fail_apply = true;
    unit::expect<Unavailable>([&] { leader.propose(command); });
    check(c.acknowledged() >= 3 && !leader.status().leader && leader.status().last_applied == 0 &&
          !spy->kv.get("committed"), "failed apply acknowledged or changed FSM state");
    unit::expect<Unavailable>([&] { (void)leader.get("committed"); });
    unit::expect<Conflict>([&] { leader.propose(encode_set("next", "rejected")); });
    check(spy->calls == 1, "failed generation accepted another proposal");
    spy->fail_apply = false;
    spy->before_apply = [&] { check(!leader.status().leader, "campaign enabled leadership before recovered apply"); };
    const auto recovery = leader.campaign();
    check(recovery.recovery.last_lsn == 1 && leader.status().leader && leader.status().last_applied == 1 &&
          spy->kv.get("committed") == "recover me" && spy->calls == 2,
          "quorum-committed operation was lost after apply failure");
    spy->before_apply = {};
    check(leader.propose(encode_set("next", "accepted")) == 2 && spy->kv.get("next") == "accepted",
          "recovered generation could not continue proposing");
}

void minority_append_never_applies_before_recovery() {
    Cluster c;
    Instance leader(c.replicas, chunkstore::metaspace::root(1), "leader", 4096, std::make_unique<KvFsm>(), &c.clock);
    Instance follower(c.replicas, chunkstore::metaspace::root(1), "follower", 4096, std::make_unique<KvFsm>(), &c.clock);
    leader.bootstrap(); leader.campaign();
    leader.propose(encode_set("key", "committed"));
    follower.catch_up();
    c.online(2, false); c.online(3, false); c.online(4, false);
    const auto uncertain = encode_set("key", "uncertain");
    c.track(uncertain);
    unit::expect<Error>([&] { leader.propose(uncertain); });
    check(c.acknowledged() == 2 && !leader.status().leader && leader.status().last_applied == 1 &&
          leader.get("key") == "committed", "minority append entered the leader FSM");
    c.online(2, true);
    const auto before = c.mutations();
    follower.catch_up();
    check(c.mutations() == before && follower.status().last_applied == 1 && follower.get("key") == "committed",
          "follower applied a minority-only uncommitted log suffix");
    c.online(3, true); c.online(4, true);
    // Recovery may adopt the complete uncertain suffix, but never lose the
    // acknowledged prefix. It becomes visible only after that recovery.
    const auto recovered = follower.campaign();
    check(follower.status().last_applied == recovered.recovery.last_lsn && follower.status().leader,
          "takeover failed to apply the recovered decision before serving");
    check(follower.propose(encode_set("key", "next")) == recovered.recovery.last_lsn + 1 && follower.get("key") == "next",
          "recovered minority write caused an LSN conflict");
}

void invalid_or_opaque_requests_do_not_write() {
    Cluster c;
    Instance leader(c.replicas, chunkstore::metaspace::root(1), "leader", 4096, std::make_unique<KvFsm>(), &c.clock);
    leader.bootstrap(); leader.campaign();
    const auto before = c.mutations();
    unit::expect<Corrupt>([&] { leader.propose("not a command"); });
    unit::expect<Conflict>([&] { leader.append("opaque bytes"); });
    unit::expect<Conflict>([&] { leader.checkpoint("opaque checkpoint"); });
    check(c.mutations() == before && leader.status().leader && leader.status().last_lsn == 0 &&
          leader.status().last_applied == 0, "rejected input wrote data or demoted the leader");
    check(leader.propose(encode_set("valid", "value")) == 1 && leader.get("valid") == "value",
          "invalid input poisoned the active generation");
    Instance opaque(c.replicas, chunkstore::metaspace::root(2), "opaque", 4096, nullptr, &c.clock);
    opaque.bootstrap(); opaque.campaign();
    unit::expect<Conflict>([&] { opaque.propose(encode_set("key", "value")); });
    unit::expect<Conflict>([&] { opaque.catch_up(); });
    unit::expect<Conflict>([&] { opaque.snapshot(); });
    check(opaque.append("legacy") == 1, "FSM addition broke explicit legacy journal use");
}

void configured_capacity_rejections_keep_leadership() {
    Cluster c;
    Instance leader(c.replicas, chunkstore::metaspace::root(1), "leader", 1024, std::make_unique<KvFsm>(), &c.clock);
    leader.bootstrap(); leader.campaign();
    const auto before = c.mutations();
    const auto large_command = encode_set("large", std::string(1100, 'x'));
    unit::expect<std::invalid_argument>([&] { leader.propose(large_command); });
    check(c.mutations() == before && leader.status().leader && leader.status().last_lsn == 0 &&
          leader.status().last_applied == 0, "oversized command wrote to storage or demoted leader");
    for (unsigned i = 0; i != 4; ++i) {
        check(leader.propose(encode_set(std::to_string(i), std::string(200, static_cast<char>('a' + i)))) == i + 1,
              "individually fitting command failed");
    }
    leader.snapshot();
    Instance follower(c.replicas, chunkstore::metaspace::root(1), "follower", 1024, std::make_unique<KvFsm>(), &c.clock);
    follower.catch_up();
    check(follower.get("3") == std::string(200, 'd'), "segmented snapshot did not restore");
    check(leader.status().leader && leader.status().last_lsn == 4 &&
          leader.status().last_applied == 4 && leader.get("3") == std::string(200, 'd'),
          "oversized snapshot changed state, wrote data, or demoted leader");
    check(leader.propose(encode_set("3", "small")) == 5, "oversized snapshot poisoned the generation");
}

void pending_activation_reports_progress_without_applying() {
    Cluster c;
    constexpr std::uint64_t capacity = 4096;
    Instance leader(c.replicas, chunkstore::metaspace::root(1), "leader", capacity, std::make_unique<KvFsm>(), &c.clock);
    Instance follower(c.replicas, chunkstore::metaspace::root(1), "follower", capacity, std::make_unique<KvFsm>(), &c.clock);
    Instance fresh(c.replicas, chunkstore::metaspace::root(1), "fresh", capacity, std::make_unique<KvFsm>(), &c.clock);
    leader.bootstrap();
    const auto elected = leader.campaign();
    leader.propose(encode_set("key", "baseline")); leader.heartbeat();
    follower.catch_up();
    check(follower.get("key") == "baseline" && follower.status().last_applied == 1,
          "test follower did not establish its baseline");

    ShardJournal pending(c.replicas, test::manifest("pending-fsm-generation"), capacity);
    pending.prepare(elected.root.manifest_id);
    PaxosRoot election(c.replicas, chunkstore::metaspace::root(1), "next-leader", capacity);
    const auto selected = election.propose(elected.root.slot + 1, pending.manifest_id());
    check(selected.manifest_id == pending.manifest_id(), "prepared generation did not win election");
    const auto before = c.mutations();
    const auto known_progress = follower.catch_up();
    check(known_progress && known_progress->slot == selected.slot &&
          known_progress->manifest_id == pending.manifest_id() && known_progress->log_id.empty(),
          "prepared generation did not expose its new root progress");
    check(follower.get("key") == "baseline" && follower.status().last_applied == 1 && !follower.status().leader,
          "pending activation modified the existing follower FSM");
    const auto fresh_progress = fresh.catch_up();
    check(fresh_progress && fresh_progress->slot == selected.slot && fresh_progress->log_id.empty() &&
          fresh.status().last_applied == 0, "fresh follower did not observe pending election progress");
    unit::expect<Unavailable>([&] { (void)fresh.get("key"); });
    unit::expect<Unavailable>([&] { (void)ShardJournal::tail(c.replicas, pending.manifest_id()); });
    check(c.mutations() == before, "pending-generation observation changed durable storage");

    const auto recovered = pending.activate();
    check(recovered.last_lsn == 1, "activation lost acknowledged predecessor data");
    pending.append(2, encode_set("key", "after activation")); pending.heartbeat();
    const auto before_tail = c.mutations();
    follower.catch_up();
    fresh.catch_up();
    check(c.mutations() == before_tail && follower.status().last_applied == 2 && fresh.status().last_applied == 2 &&
          follower.get("key") == "after activation" && fresh.get("key") == "after activation",
          "activated generation did not apply to existing and fresh followers");
}
}

int main() {
    return unit::run({{"incremental tail and cursor reset", incremental_tail_transfers_only_new_committed_bytes},
        {"busy user records carry commit watermarks", user_records_certify_preceding_commits_for_changed_read_quorum},{"user_and_internal_operations_dispatch_separately", user_and_internal_operations_dispatch_separately},
        {"proposal_applies_only_after_quorum", proposal_applies_only_after_quorum},
        {"follower_tails_without_storage_mutations", follower_tails_without_storage_mutations},
        {"checkpoint_rollover_and_restart_recovery", checkpoint_rollover_and_restart_recovery},
        {"failed_apply_demotes_and_replays_before_leadership", failed_apply_demotes_and_replays_before_leadership},
        {"minority_append_never_applies_before_recovery", minority_append_never_applies_before_recovery},
        {"invalid_or_opaque_requests_do_not_write", invalid_or_opaque_requests_do_not_write},
        {"configured_capacity_rejections_keep_leadership", configured_capacity_rejections_keep_leadership},
        {"pending_activation_reports_progress_without_applying", pending_activation_reports_progress_without_applying}});
}
