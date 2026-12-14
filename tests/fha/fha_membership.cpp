#include "support/chunk_ids.hpp"
#include "support/lease_clock.hpp"
#include "fha/fha_instance.hpp"
#include "fha/fha_lease.hpp"
#include "common/metaspace.hpp"
#include "support/unit.hpp"
#include <map>
#include <unistd.h>

using namespace chunkstore::fha;
using unit::check;
namespace {
struct Directory {
    std::filesystem::path path;
    Directory() { char name[] = "/tmp/fha-membership-XXXXXX"; if (!mkdtemp(name)) throw std::runtime_error("mkdtemp"); path = name; }
    ~Directory() { std::filesystem::remove_all(path); }
};
struct Peer : Replica {
    FileReplica file;
    bool offline = false, fail_create = false;
    bool lose_create_reply = false, reject_guard = false;
    std::string reject_root;
    bool accept_only = false;
    explicit Peer(const std::filesystem::path& directory) : file(directory) {}
    void available() { if (offline) throw Unavailable("offline"); }
    void create(const std::string& id, std::uint64_t n) override { available(); if (fail_create) throw Unavailable("create failed"); file.create(id, n); }
    void create_paxos(const std::string& id, std::uint64_t n) override {
        available(); if (fail_create) throw Unavailable("create failed");
        if (reject_guard) { file.create(id, n); throw Conflict("guard unsupported"); }
        file.create_paxos(id, n);
        if (lose_create_reply) throw Unavailable("create reply lost");
    }
    void create_journal(const std::string& id, std::uint64_t n) override { available(); file.create_journal(id, n); }
    View read(const std::string& id) override { available(); return file.read(id); }
    void write(const std::string& id, std::uint64_t offset, std::string_view bytes, bool seal) override {
        available();
        if (id == reject_root && (!accept_only || (bytes.size() > 8 && bytes[8] == 2))) throw Unavailable("root write failed");
        file.write(id, offset, bytes, seal);
    }
};
struct Cluster {
    test::LeaseClock clock;
    Directory directory;
    std::map<std::string, std::shared_ptr<Peer>> nodes;
    std::array<std::string, 5> old{"A", "B", "C", "D", "E"}, next{"A", "B", "C", "D", "F"};
    Cluster() { for (const auto* id : {"A", "B", "C", "D", "E", "F", "G"}) nodes[id] = std::make_shared<Peer>(directory.path / id); }
    std::unique_ptr<Instance> instance(const std::string& node, std::uint64_t capacity = 8192) {
        std::vector<std::shared_ptr<Replica>> replicas;
        for (const auto& id : old) replicas.push_back(nodes.at(id));
        auto result = std::make_unique<Instance>(replicas, chunkstore::metaspace::root(1), node, capacity, std::make_unique<KvFsm>(), &clock);
        result->configure_membership(old, [this](const std::string& id) { return nodes.at(id); });
        return result;
    }
    MembershipChange change(const Instance& leader) {
        const auto status = leader.status();
        return {"replace-e", 1, chunkstore::metaspace::root(1), chunkstore::metaspace::transfer_root(chunkstore::metaspace::root(1), 1, 9999801), status.manifest_id, old, next, 16};
    }
};
void normal_transfer_and_restart() {
    Cluster c; auto leader = c.instance("leader"); leader->bootstrap(); leader->campaign();
    leader->propose(encode_set("before", "checkpoint")); leader->snapshot();
    leader->propose(encode_set("tail", "log"));
    const auto change = c.change(*leader); leader->change_member(change);
    check(leader->status().leader && leader->status().root_id == chunkstore::metaspace::transfer_root(chunkstore::metaspace::root(1), 1, 9999801) && leader->status().config_epoch == 1, "new root did not activate");
    check(leader->get("before") == "checkpoint" && leader->get("tail") == "log", "transfer lost committed data");
    check(c.nodes["E"]->read(chunkstore::metaspace::root(1)).data.find(encode_membership(change)) != std::string::npos, "retired voter did not receive transfer");
    check(leader->propose(encode_set("after", "new")) == 3, "control operation consumed user LSN");
    leader->change_member(change);
    auto different = change; different.new_root = chunkstore::metaspace::transfer_root(chunkstore::metaspace::root(1), 1, 9999810);
    unit::expect<Conflict>([&] { leader->change_member(different); });
    leader->heartbeat(); c.nodes["E"]->offline = true;
    auto follower = c.instance("restarted-old-config"); follower->catch_up();
    check(follower->status().root_id == chunkstore::metaspace::transfer_root(chunkstore::metaspace::root(1), 1, 9999801) && follower->get("after") == "new", "old seed failed to follow redirect");
    leader.reset(); follower->campaign();
    check(follower->propose(encode_set("takeover", "ok")) == 4, "new configuration could not take over");
    // A second transfer must use the active configuration and retain user state.
    const auto current = follower->status();
    auto members = c.next; members[3] = "G";
    MembershipChange second{"replace-d", 2, chunkstore::metaspace::transfer_root(chunkstore::metaspace::root(1), 1, 9999801), chunkstore::metaspace::transfer_root(chunkstore::metaspace::root(1), 2, 9999801), current.manifest_id, c.next, members, 8};
    follower->change_member(second);
    auto restarted = c.instance("follow-two-roots"); restarted->catch_up();
    check(restarted->status().config_epoch == 2 && restarted->get("takeover") == "ok", "redirect chain lost state");
    const auto manifest = follower->status().manifest_id;
    for (const auto& retry : {change, second}) {
        auto fresh = c.instance("retry-chain"); fresh->change_member(retry);
        check(!fresh->status().leader && fresh->status().config_epoch == 2 && fresh->status().manifest_id == manifest,
              "retry across redirect chain campaigned or did not follow current root");
    }
    check(follower->propose(encode_set("healthy", "after-retries")) == 5, "redirect-chain retry fenced healthy leader");
}
void crash_after_intent_before_root_transfer() {
    Cluster c; auto leader = c.instance("leader"); leader->bootstrap(); leader->campaign(); leader->propose(encode_set("key", "value"));
    const auto change = c.change(*leader);
    for (auto& [id, node] : c.nodes) node->reject_root = chunkstore::metaspace::root(1);
    unit::expect<Unavailable>([&] { leader->change_member(change); }); leader.reset();
    for (auto& [id, node] : c.nodes) node->reject_root.clear();
    auto successor = c.instance("successor"); successor->campaign();
    check(successor->status().root_id == chunkstore::metaspace::transfer_root(chunkstore::metaspace::root(1), 1, 9999801) && successor->get("key") == "value", "new election discarded logged membership intent");
}
void crash_after_terminal_or_new_prepare() {
    for (unsigned stage = 0; stage < 2; ++stage) {
        Cluster c; auto leader = c.instance("leader"); leader->bootstrap(); leader->campaign(); leader->propose(encode_set("key", "durable"));
        const auto change = c.change(*leader);
        if (stage == 0) for (auto& [id, node] : c.nodes) node->reject_root = chunkstore::metaspace::transfer_root(chunkstore::metaspace::root(1), 1, 9999801);
        if (stage == 1) for (auto& [id, node] : c.nodes) { node->reject_root = chunkstore::metaspace::transfer_root(chunkstore::metaspace::root(1), 1, 9999801); node->accept_only = true; }
        unit::expect<Unavailable>([&] { leader->change_member(change); }); leader.reset();
        for (auto& [id, node] : c.nodes) { node->fail_create = false; node->reject_root.clear(); }
        auto follower = c.instance("helper"); follower->catch_up();
        check(follower->get("key") == "durable" && follower->status().root_id == chunkstore::metaspace::transfer_root(chunkstore::metaspace::root(1), 1, 9999801), "follower could not resume transfer");
        follower->campaign(); follower->propose(encode_set("new", "ok"));
    }
}
void excluded_ack_does_not_activate_new_root() {
    Cluster c; auto leader = c.instance("leader"); leader->bootstrap(); leader->campaign(); leader->propose(encode_set("key", "value"));
    const auto change = c.change(*leader);
    for (const auto* id : {"C", "D"}) { c.nodes[id]->reject_root = chunkstore::metaspace::root(1); c.nodes[id]->accept_only = true; }
    unit::expect<Unavailable>([&] { leader->change_member(change); });
    check(c.nodes["F"]->read(chunkstore::metaspace::transfer_root(chunkstore::metaspace::root(1), 1, 9999801)).data.empty(), "excluded quorum activated staged destination");
    c.nodes["C"]->reject_root.clear(); leader.reset();
    auto next = c.instance("restart"); next->campaign();
    check(next->get("key") == "value" && next->status().root_id == chunkstore::metaspace::transfer_root(chunkstore::metaspace::root(1), 1, 9999801), "retained third acknowledgement did not resume transfer");
}
void retry_after_filtered_quorum_failure() {
    Cluster c; auto leader = c.instance("leader"); leader->bootstrap(); leader->campaign();
    const auto change = c.change(*leader);
    for (const auto* id : {"C", "D"}) { c.nodes[id]->reject_root = chunkstore::metaspace::root(1); c.nodes[id]->accept_only = true; }
    unit::expect<Unavailable>([&] { leader->change_member(change); });
    c.nodes["C"]->reject_root.clear();
    leader->change_member(change);
    check(leader->status().config_epoch == 1, "exact retry could not recover uncertain terminal record");
}
void missing_root_at_same_endpoint() {
    Cluster c; auto leader = c.instance("leader"); leader->bootstrap(); leader->campaign(); leader->propose(encode_set("key", "committed"));
    auto change = c.change(*leader); change.new_members = c.old;
    std::filesystem::remove(c.directory.path / "E" / (chunkstore::metaspace::root(1) + ".meta"));
    leader->change_member(change);
    unit::expect<NotFound>([&] { c.nodes["E"]->read(chunkstore::metaspace::root(1)); });
    check(!c.nodes["E"]->read(chunkstore::metaspace::transfer_root(chunkstore::metaspace::root(1), 1, 9999801)).data.empty() && leader->get("key") == "committed", "missing file was not replaced through a fresh root");
}

void reordered_instance_cannot_certify_excluded_voter() {
    // Multiple exhausted retry budgets append persistent Prepare summaries.
    Cluster c; auto leader = c.instance("leader", 65536); leader->bootstrap(); leader->campaign();
    const auto change = c.change(*leader);
    for (const auto* id : {"C", "D"}) { c.nodes[id]->reject_root = chunkstore::metaspace::root(1); c.nodes[id]->accept_only = true; }
    unit::expect<Unavailable>([&] { leader->change_member(change); });
    c.old = {"E", "A", "B", "C", "D"};
    auto follower = c.instance("reordered", 65536);
    unit::expect<Unavailable>([&] { follower->campaign(); });
    unit::expect<Unavailable>([&] { leader->change_member(change); });
    check(c.nodes["F"]->read(chunkstore::metaspace::transfer_root(chunkstore::metaspace::root(1), 1, 9999801)).data.empty(), "reordered recovery certified excluded voter");
    c.nodes["C"]->reject_root.clear(); follower->campaign();
    check(follower->status().leader && follower->status().root_id == chunkstore::metaspace::transfer_root(chunkstore::metaspace::root(1), 1, 9999801), "valid reordered member set could not resume");
}

void transfer_with_unavailable_new_voters() {
    for (bool only_three : {false, true}) {
        Cluster c; auto leader = c.instance("leader"); leader->bootstrap(); leader->campaign();
        leader->propose(encode_set("committed", "before")); leader->snapshot();
        const auto change = c.change(*leader);
        c.nodes["C"]->offline = true; c.nodes["E"]->offline = true;
        c.nodes["F"]->fail_create = only_three;
        leader->change_member(change);
        check(leader->status().leader && leader->status().root_id == chunkstore::metaspace::transfer_root(chunkstore::metaspace::root(1), 1, 9999801), "available destination quorum could not take over");
        check(leader->get("committed") == "before" && leader->propose(encode_set("tail", "after")) == 2,
              "degraded transfer lost committed state or could not write");
        leader->heartbeat(); leader.reset();
        auto follower = c.instance("restart"); follower->catch_up();
        check(follower->get("tail") == "after", "restart could not follow degraded transfer");
        c.nodes["C"]->offline = false; c.nodes["F"]->fail_create = false;
        // This already-running follower only confirmed A/B/D (or A/B/D/F).
        // With B's Root file now lost it must refresh returned voters at election,
        // without requiring another process restart or an external helper.
        // Ordinary journals remain available; their repair is a separate flow.
        std::filesystem::remove(c.directory.path / "B" / (chunkstore::metaspace::transfer_root(chunkstore::metaspace::root(1), 1, 9999801) + ".meta"));
        follower->campaign();
        check(follower->propose(encode_set("late-voters", "joined")) == 3,
              "running follower kept using only the initially available voters");
        unit::expect<NotFound>([&] { c.nodes["B"]->read(chunkstore::metaspace::transfer_root(chunkstore::metaspace::root(1), 1, 9999801)); });
        auto helper = c.instance("returned-voters"); helper->catch_up();
        check(!helper->status().leader && helper->get("tail") == "after", "returning voters changed state or forced election");
        // Never-created voters can join safely; ordinary Paxos recovery obtains
        // their promises before accepting. No prior history is reconstructed.
        (void)c.nodes["C"]->read(chunkstore::metaspace::transfer_root(chunkstore::metaspace::root(1), 1, 9999801)); (void)c.nodes["F"]->read(chunkstore::metaspace::transfer_root(chunkstore::metaspace::root(1), 1, 9999801));
        helper->campaign(); check(helper->propose(encode_set("resumed", "yes")) == 4, "returned voters blocked new election");
    }
}

void failed_destination_preflight_keeps_old_leader() {
    Cluster c; auto leader = c.instance("leader"); leader->bootstrap(); leader->campaign();
    leader->propose(encode_set("key", "before")); const auto change = c.change(*leader);
    const auto manifest = leader->status().manifest_id;
    for (const auto* id : {"C", "D", "F"}) c.nodes[id]->fail_create = true;
    unit::expect<Unavailable>([&] { leader->change_member(change); });
    check(leader->status().leader && leader->status().manifest_id == manifest && leader->status().root_id == chunkstore::metaspace::root(1),
          "failed destination preflight stopped old generation");
    check(leader->propose(encode_set("key", "still-serving")) == 2, "preflight failure appended terminal intent");
    leader->heartbeat(); auto follower = c.instance("observer"); follower->catch_up();
    check(follower->status().root_id == chunkstore::metaspace::root(1) && follower->get("key") == "still-serving", "preflight published redirect");
    for (auto& [id, node] : c.nodes) node->fail_create = false;
    leader->change_member(change);
    check(leader->get("key") == "still-serving", "preflight retry lost subsequent committed data");
}

void completed_retry_after_restart_does_not_campaign() {
    Cluster c; auto leader = c.instance("leader"); leader->bootstrap(); leader->campaign();
    leader->propose(encode_set("key", "before")); const auto change = c.change(*leader);
    leader->change_member(change); leader->propose(encode_set("key", "after")); leader->heartbeat();
    const auto manifest = leader->status().manifest_id;
    auto follower = c.instance("restart"); follower->change_member(change);
    check(!follower->status().leader && follower->status().manifest_id == manifest && follower->get("key") == "after",
          "completed retry campaigned or failed to follow current leader");
    follower->change_member(change);
    check(leader->propose(encode_set("still", "leader")) == 3 && leader->status().manifest_id == manifest,
          "completed retry fenced the healthy leader");
    auto wrong = change; wrong.new_root = chunkstore::metaspace::transfer_root(chunkstore::metaspace::root(1), 1, 9999810);
    auto fresh = c.instance("wrong-request");
    unit::expect<Conflict>([&] { fresh->change_member(wrong); });
    check(leader->propose(encode_set("unchanged", "yes")) == 4, "conflicting retry disturbed healthy leader");
}

void follower_completion_waits_for_explicit_campaign() {
    Cluster c; auto leader = c.instance("leader"); leader->bootstrap(); leader->campaign();
    leader->propose(encode_set("key", "committed")); const auto change = c.change(*leader);
    for (auto& [id, node] : c.nodes) { node->reject_root = chunkstore::metaspace::transfer_root(chunkstore::metaspace::root(1), 1, 9999801); node->accept_only = true; }
    unit::expect<Unavailable>([&] { leader->change_member(change); }); leader.reset();
    for (auto& [id, node] : c.nodes) node->reject_root.clear();
    auto helper = c.instance("helper"); helper->change_member(change);
    check(!helper->status().leader && helper->get("key") == "committed", "helper elected itself while finishing transfer");
    unit::expect<Conflict>([&] { helper->propose(encode_set("premature", "write")); });
    helper->campaign(); check(helper->propose(encode_set("elected", "write")) == 2, "explicit election failed after helper completion");
}

void delayed_destination_initializer_cannot_recreate_lost_history() {
    Cluster c; auto leader = c.instance("leader"); leader->bootstrap(); leader->campaign();
    leader->propose(encode_set("key", "durable")); const auto change = c.change(*leader);
    leader->change_member(change);
    std::filesystem::remove(c.directory.path / "C" / (chunkstore::metaspace::transfer_root(chunkstore::metaspace::root(1), 1, 9999801) + ".meta"));
    auto helper = c.instance("late-initializer"); helper->change_member(change);
    unit::expect<NotFound>([&] { c.nodes["C"]->read(chunkstore::metaspace::transfer_root(chunkstore::metaspace::root(1), 1, 9999801)); });
    check(helper->get("key") == "durable" && leader->propose(encode_set("key", "after")) == 2,
          "lost destination voter prevented available quorum from serving");
}

void unconfirmed_destination_guards_do_not_vote() {
    Cluster c; auto leader = c.instance("leader"); leader->bootstrap(); leader->campaign();
    const auto change = c.change(*leader);
    c.nodes["C"]->lose_create_reply = true; c.nodes["F"]->lose_create_reply = true;
    leader->change_member(change);
    for (const auto* id : {"C", "F"}) check(c.nodes[id]->read(chunkstore::metaspace::transfer_root(chunkstore::metaspace::root(1), 1, 9999801)).data.empty(), "unconfirmed guard supplied a new-root vote");
    check(leader->status().leader, "three confirmed guards could not activate root");
    for (auto& [id, node] : c.nodes) node->lose_create_reply = false;
    auto helper = c.instance("confirmed-later"); helper->catch_up();
    check(!helper->status().leader, "confirming late guard forced election");
}

void unsupported_destination_guard_keeps_old_leader() {
    Cluster c; auto leader = c.instance("leader"); leader->bootstrap(); leader->campaign();
    const auto change = c.change(*leader); c.nodes["F"]->reject_guard = true;
    unit::expect<Conflict>([&] { leader->change_member(change); });
    check(leader->status().leader && leader->status().root_id == chunkstore::metaspace::root(1), "unsupported guard terminated old root");
    check(leader->propose(encode_set("key", "still-serving")) == 1, "unsupported guard stopped current generation");
}

void lost_paxos_file_cannot_be_recreated() {
    Directory directory;
    {
        FileReplica replica(directory.path); replica.create_paxos(chunkstore::metaspace::root(1), 8192);
        std::filesystem::remove(directory.path / (chunkstore::metaspace::root(1) + ".meta"));
        unit::expect<Conflict>([&] { replica.create_paxos(chunkstore::metaspace::root(1), 8192); });
        unit::expect<Conflict>([&] { replica.create(chunkstore::metaspace::root(1), 8192); });
        unit::expect<Conflict>([&] { replica.install_journal(chunkstore::metaspace::root(1), 8192, "FJM1payload"); });
    }
    FileReplica restarted(directory.path);
    unit::expect<Conflict>([&] { restarted.create_paxos(chunkstore::metaspace::root(1), 8192); });
    restarted.create_paxos(chunkstore::metaspace::root(2), 8192);
}
void reject_flat_pg_layout() {
    Directory directory;
    { FileReplica flat(directory.path); flat.create_paxos(chunkstore::metaspace::root(1), 8192); }
    unit::expect<Corrupt>([&] { FileReplica wrong(directory.path, true); });
    check(std::filesystem::exists(directory.path / (chunkstore::metaspace::root(1) + ".paxos")), "wrong layout changed guard");

}

void epoch_orders_progress() {
    const ProgressPosition old{100, 20, 1000, 0}, fresh{1, 1, 10, 1};
    check(fresh > old, "new configuration progress regressed at slot reset");
}
}
int main() {
    return unit::run({{"normal transfer, checkpoint, restart and chained changes", normal_transfer_and_restart},
        {"crash after old log intent", crash_after_intent_before_root_transfer},
        {"crash after terminal and after new Prepare", crash_after_terminal_or_new_prepare},
        {"excluded ACK cannot initialize destination", excluded_ack_does_not_activate_new_root},
        {"same request retries after excluded quorum failure", retry_after_filtered_quorum_failure},
        {"missing root at same endpoint uses new root", missing_root_at_same_endpoint},
        {"reordered instance cannot certify excluded voter", reordered_instance_cannot_certify_excluded_voter},
        {"transfer with four or three available new voters", transfer_with_unavailable_new_voters},
        {"failed preflight keeps old leader serving", failed_destination_preflight_keeps_old_leader},
        {"completed retry across restart does not campaign", completed_retry_after_restart_does_not_campaign},
        {"follower completes transfer without campaigning", follower_completion_waits_for_explicit_campaign},
        {"late initializer cannot recreate lost history", delayed_destination_initializer_cannot_recreate_lost_history},
        {"unconfirmed destination guards cannot vote", unconfirmed_destination_guards_do_not_vote},
        {"unsupported destination guard preserves old leader", unsupported_destination_guard_keeps_old_leader},
        {"lost root creation guard survives restart", lost_paxos_file_cannot_be_recreated},
        {"PG storage rejects flat layout", reject_flat_pg_layout},
        {"configuration epoch orders lease progress", epoch_orders_progress}});
}
