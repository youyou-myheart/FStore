#include "support/chunk_ids.hpp"
#include "fha/fha_paxos.hpp"
#include "support/unit.hpp"

#include <algorithm>
#include <atomic>
#include <barrier>
#include <bit>
#include <chrono>
#include <condition_variable>
#include <future>
#include <map>
#include <mutex>
#include <thread>

using namespace chunkstore::fha;
using unit::check;
namespace {
class MemoryReplica final : public Replica {
public:
    std::atomic<bool> down{false}, reject_accept{false}, reject_chosen{false}, pause_accept{false}, reject_create{false};
    std::atomic<unsigned> drop_accept_acks{0};
    std::atomic<unsigned> drop_prepare_acks{0};
    std::atomic<unsigned> create_calls{0}, write_calls{0};
    bool cooling = false;
    unsigned probes = 0;
    std::atomic<int> reject_chosen_slot{-1};
    struct Attempt { unsigned type; std::uint64_t offset; std::string bytes; };
    bool trace_writes = false, forbid_reads_between_prepare_and_accept = false;
    // Simulates a delayed, valid Chosen broadcast racing the Prepare reply.
    std::string chosen_after_next_prepare;
    std::vector<Attempt> attempts() { std::lock_guard lock(mutex_); return attempts_; }
    void create(const std::string& id, std::uint64_t capacity) override {
        ++create_calls;
        if (reject_create.load()) throw Unavailable("create partition");
        available(); std::lock_guard lock(mutex_);
        const auto [entry, inserted] = chunks_.try_emplace(id, View{capacity, false, {}});
        if (!inserted && entry->second.capacity != capacity) throw Conflict("capacity mismatch");
    }
    View read(const std::string& id) override {
        if (cooling) throw CoolingDown("cached transport failure");
        available(); std::lock_guard lock(mutex_);
        if (forbid_reads_between_prepare_and_accept && prepared_) throw Unavailable("unexpected read between Prepare and Accept");
        const auto found = chunks_.find(id);
        if (found == chunks_.end()) throw NotFound("missing");
        return found->second;
    }
    chunkstore::async::Task<View> probe_read_async(std::string id) override {
        ++probes; cooling = false; co_return read(id);
    }
    void write(const std::string& id, std::uint64_t offset, std::string_view data, bool seal) override {
        ++write_calls;
        available();
        const bool accept = data.size() > 8 && static_cast<unsigned char>(data[8]) == 2;
        const bool prepare = data.size() > 8 && (data[8] == 1 || data[8] == 4);
        if (trace_writes) {
            std::lock_guard lock(mutex_);
            attempts_.push_back({static_cast<unsigned char>(data[8]), offset, std::string(data)});
        }
        if (accept && reject_accept.load()) throw Unavailable("accept partition");
        if (data.size() >= 17 && static_cast<unsigned char>(data[8]) == 3) {
            std::uint64_t slot = 0;
            for (unsigned i = 9; i < 17; ++i) slot = (slot << 8) | static_cast<unsigned char>(data[i]);
            const auto rejected_slot = reject_chosen_slot.load();
            if (reject_chosen.load() || (rejected_slot >= 0 && slot == static_cast<unsigned>(rejected_slot))) {
                throw Unavailable("chosen marker partition");
            }
        }
        if (accept && pause_accept.exchange(false)) {
            std::unique_lock lock(pause_mutex_); paused_ = true; pause_cv_.notify_all();
            if (!pause_cv_.wait_for(lock, std::chrono::seconds(10), [&] { return released_; })) throw Unavailable("pause expired");
        }
        std::this_thread::yield();
        std::string delayed_chosen;
        {
            std::lock_guard lock(mutex_);
            auto& chunk = chunks_.at(id);
            if (offset < chunk.data.size()) {
                if (offset + data.size() <= chunk.data.size() && chunk.data.substr(offset, data.size()) == data && (!seal || chunk.sealed)) return;
                throw Conflict("conflicting retry");
            }
            if (chunk.sealed || offset != chunk.data.size() || data.size() > chunk.capacity - offset) throw Conflict("offset conflict");
            chunk.data += data; chunk.sealed = seal;
            if (prepare) {
                prepared_ = true;
                delayed_chosen = std::move(chosen_after_next_prepare);
                chosen_after_next_prepare.clear();
            }
            if (accept) prepared_ = false;
        }
        if (!delayed_chosen.empty()) write(id, offset + data.size(), delayed_chosen, false);
        if (prepare) {
            auto remaining = drop_prepare_acks.load();
            while (remaining && !drop_prepare_acks.compare_exchange_weak(remaining, remaining - 1)) {}
            if (remaining) throw Unavailable("Prepare durable but reply lost");
        }
        if (accept) {
            auto remaining = drop_accept_acks.load();
            while (remaining && !drop_accept_acks.compare_exchange_weak(remaining, remaining - 1)) {}
            if (remaining) throw Unavailable("accepted durably but reply lost");
        }
    }
    void wait_paused() {
        std::unique_lock lock(pause_mutex_);
        check(pause_cv_.wait_for(lock, std::chrono::seconds(10), [&] { return paused_; }), "old proposer never reached accept");
    }
    void release() { std::lock_guard lock(pause_mutex_); released_ = true; pause_cv_.notify_all(); }
    void corrupt(const std::string& id) { std::lock_guard lock(mutex_); chunks_.at(id).data += "corrupt"; }
    void replace_byte(const std::string& id, std::size_t offset, unsigned char byte) {
        std::lock_guard lock(mutex_); chunks_.at(id).data.at(offset) = static_cast<char>(byte);
    }
    void lose(const std::string& id) { std::lock_guard lock(mutex_); chunks_.erase(id); }
private:
    void available() { if (down.load()) throw Unavailable("offline"); }
    std::mutex mutex_, pause_mutex_;
    std::condition_variable pause_cv_;
    bool paused_ = false, released_ = false;
    bool prepared_ = false;
    std::vector<Attempt> attempts_;
    std::map<std::string, View> chunks_;
};
struct Cluster {
    std::vector<std::shared_ptr<MemoryReplica>> nodes;
    std::vector<std::shared_ptr<Replica>> replicas;
    Cluster() {
        for (int i = 0; i < 5; ++i) { auto node = std::make_shared<MemoryReplica>(); nodes.push_back(node); replicas.push_back(std::move(node)); }
    }
    void reachable(unsigned mask) {
        for (unsigned i = 0; i < nodes.size(); ++i) nodes[i]->down = !(mask & (1u << i));
    }
};

std::vector<unsigned> quorums() {
    std::vector<unsigned> result;
    for (unsigned mask = 0; mask < 32; ++mask) if (std::popcount(mask) == 3) result.push_back(mask);
    return result;
}
using MutationCounts = std::vector<std::pair<unsigned, unsigned>>;
MutationCounts mutations(const Cluster& c) {
    MutationCounts result;
    for (const auto& node : c.nodes) result.emplace_back(node->create_calls.load(), node->write_calls.load());
    return result;
}

void root_history_and_prefix() {
    Cluster c; PaxosRoot a(c.replicas, chunkstore::metaspace::root(1), "master-a");
    a.bootstrap();
    check(!a.recover(), "empty root manufactured a manifest");
    check(a.propose(0, test::manifest("manifest-a")) == RootEntry{0, test::manifest("manifest-a")}, "first manifest not selected");
    PaxosRoot b(c.replicas, chunkstore::metaspace::root(1), "master-b");
    check(b.propose(0, test::manifest("manifest-b")) == RootEntry{0, test::manifest("manifest-a")}, "chosen root was replaced");
    check(b.propose(1, test::manifest("manifest-b")) == RootEntry{1, test::manifest("manifest-b")}, "next generation failed");
    check(a.recover() == RootEntry{1, test::manifest("manifest-b")}, "recover did not find latest manifest");
    unit::expect<Conflict>([&] { a.propose(3, test::manifest("gap")); });
    check(a.propose(0, test::manifest("ignored")) == RootEntry{0, test::manifest("manifest-a")}, "old generation changed after successor");
    const auto before = c.nodes[0]->read(chunkstore::metaspace::root(1)).data.size();
    for (int i = 0; i < 20; ++i) check(a.recover() == RootEntry{1, test::manifest("manifest-b")}, "certified recovery changed root");
    check(c.nodes[0]->read(chunkstore::metaspace::root(1)).data.size() == before, "ordinary recovery rewrote certified history");
}
void quorum_intersection_and_restart() {
    Cluster c;
    {
        PaxosRoot first(c.replicas, chunkstore::metaspace::root(1), "same-configured-id");
        first.bootstrap();
        c.nodes[3]->down = true; c.nodes[4]->down = true;
        for (const auto& node : c.nodes) node->reject_chosen = true;
        check(first.propose(0, test::manifest("chosen")).manifest_id == test::manifest("chosen"), "three acceptors failed to commit");
    }
    c.nodes[0]->down = true; c.nodes[1]->down = true; c.nodes[3]->down = false; c.nodes[4]->down = false;
    // Only one of the three readable acceptors contains the chosen value.
    PaxosRoot restarted(c.replicas, chunkstore::metaspace::root(1), "same-configured-id");
    check(restarted.propose(0, test::manifest("replacement")).manifest_id == test::manifest("chosen"), "one overlapping accepted value was lost");
    c.nodes[2]->down = true;
    unit::expect<Unavailable>([&] { restarted.propose(1, test::manifest("no-quorum")); });
}
void lost_accept_replies() {
    Cluster c; PaxosRoot first(c.replicas, chunkstore::metaspace::root(1), "a"); first.bootstrap();
    c.nodes[3]->down = true; c.nodes[4]->down = true;
    for (int i = 0; i < 3; ++i) c.nodes[i]->drop_accept_acks = 1;
    check(first.propose(0, test::manifest("durable")).manifest_id == test::manifest("durable"), "lost replies changed the accepted value");
    PaxosRoot second(c.replicas, chunkstore::metaspace::root(1), "b");
    check(second.recover() == RootEntry{0, test::manifest("durable")}, "lost acknowledgement was not recovered");
}
void prepare_only_is_not_a_manifest() {
    Cluster c;
    for (auto& node : c.nodes) node->reject_accept = true;
    PaxosRoot first(c.replicas, chunkstore::metaspace::root(1), "a");
    first.bootstrap();
    unit::expect<Unavailable>([&] { first.propose(0, test::manifest("not-accepted")); });
    check(!first.recover(), "prepare-only state was exposed as a manifest");
    for (auto& node : c.nodes) node->reject_accept = false;
    PaxosRoot second(c.replicas, chunkstore::metaspace::root(1), "b");
    check(second.propose(0, test::manifest("real")).manifest_id == test::manifest("real"), "prepare-only slot prevented later proposal");
}
void concurrent_proposers() {
    for (int trial = 0; trial < 8; ++trial) {
        Cluster c; PaxosRoot a(c.replicas, chunkstore::metaspace::root(1), "a"), b(c.replicas, chunkstore::metaspace::root(1), "b");
        a.bootstrap();
        std::barrier start(2);
        auto propose = [&](PaxosRoot& root, const std::string& id) -> std::optional<RootEntry> {
            start.arrive_and_wait();
            try { return root.propose(0, id); } catch (const Unavailable&) { return std::nullopt; }
        };
        auto first = std::async(std::launch::async, [&] { return propose(a, test::manifest("a-manifest")); });
        auto second = std::async(std::launch::async, [&] { return propose(b, test::manifest("b-manifest")); });
        const auto x = first.get(), y = second.get();
        if (x && y) check(x == y, "competing proposers chose different manifests");
        const auto recovered = a.recover();
        check(recovered.has_value(), "competition left no accepted value to recover");
        if (x) check(recovered == x, "recovery changed first chosen manifest");
        if (y) check(recovered == y, "recovery changed second chosen manifest");
    }
}
void stale_accept_is_fenced_by_cas() {
    Cluster c; PaxosRoot old(c.replicas, chunkstore::metaspace::root(1), "old"), newer(c.replicas, chunkstore::metaspace::root(1), "new");
    old.bootstrap();
    c.nodes[0]->pause_accept = true;
    auto pending = std::async(std::launch::async, [&] { return old.propose(0, test::manifest("old-manifest")); });
    c.nodes[0]->wait_paused();
    try {
        check(newer.propose(0, test::manifest("new-manifest")).manifest_id == test::manifest("new-manifest"), "new ballot did not advance");
    } catch (...) { c.nodes[0]->release(); throw; }
    c.nodes[0]->release();
    check(pending.get().manifest_id == test::manifest("new-manifest"), "stale accept overwrote the newer promise");
}
void malformed_and_membership() {
    Cluster c;
    auto duplicate = c.replicas; duplicate[4] = duplicate[0];
    unit::expect<std::invalid_argument>([&] { PaxosRoot invalid(duplicate, chunkstore::metaspace::root(1), "a"); });
    PaxosRoot root(c.replicas, chunkstore::metaspace::root(1), "a");
    root.bootstrap();
    unit::expect<std::invalid_argument>([&] { root.propose(0, "."); });
    root.propose(0, test::manifest("manifest"));
    c.nodes[0]->corrupt(chunkstore::metaspace::root(1));
    unit::expect<Corrupt>([&] { root.recover(); });
}
void explicit_bootstrap_and_missing_history() {
    Cluster c; PaxosRoot root(c.replicas, chunkstore::metaspace::root(1), "a");
    unit::expect<Unavailable>([&] { root.recover(); });
    c.nodes[4]->down = true;
    unit::expect<Unavailable>([&] { root.bootstrap(); });
    c.nodes[4]->down = false;
    for (const auto& node : c.nodes) unit::expect<NotFound>([&] { node->read(chunkstore::metaspace::root(1)); });
    root.bootstrap(); root.bootstrap();
    root.propose(0, test::manifest("manifest"));
    c.nodes[0]->lose(chunkstore::metaspace::root(1));
    check(root.recover() == RootEntry{0, test::manifest("manifest")}, "missing one voter blocked remaining quorum");
    unit::expect<NotFound>([&] { c.nodes[0]->read(chunkstore::metaspace::root(1)); });
    unit::expect<Conflict>([&] { root.bootstrap(); });
    unit::expect<NotFound>([&] { c.nodes[0]->read(chunkstore::metaspace::root(1)); });
}
void observation_never_writes() {
    Cluster c; PaxosRoot root(c.replicas, chunkstore::metaspace::root(1), "observer");
    unit::expect<Unavailable>([&] { root.observe(); });
    for (const auto& node : c.nodes) check(node->create_calls == 0 && node->write_calls == 0, "observe implicitly initialized root");
    root.bootstrap();
    check(!root.observe(), "empty initialized root has an observed leader");
    root.propose(0, test::manifest("manifest"));
    std::vector<std::pair<unsigned, unsigned>> counts;
    std::vector<std::string> bytes;
    for (const auto& node : c.nodes) {
        counts.emplace_back(node->create_calls.load(), node->write_calls.load());
        bytes.push_back(node->read(chunkstore::metaspace::root(1)).data);
    }
    for (int i = 0; i < 30; ++i) check(root.observe() == RootEntry{0, test::manifest("manifest")}, "read-only observation lost leader");
    for (unsigned i = 0; i < c.nodes.size(); ++i) {
        check(c.nodes[i]->create_calls == counts[i].first && c.nodes[i]->write_calls == counts[i].second &&
              c.nodes[i]->read(chunkstore::metaspace::root(1)).data == bytes[i], "observe modified root history");
    }
}
void observation_uses_certificate_intersection() {
    Cluster c; PaxosRoot root(c.replicas, chunkstore::metaspace::root(1), "primary"); root.bootstrap();
    c.nodes[3]->down = true; c.nodes[4]->down = true;
    root.propose(0, test::manifest("manifest"));
    c.nodes[0]->down = true; c.nodes[1]->down = true; c.nodes[3]->down = false; c.nodes[4]->down = false;
    PaxosRoot observer(c.replicas, chunkstore::metaspace::root(1), "standby");
    check(observer.observe() == RootEntry{0, test::manifest("manifest")}, "one quorum-intersecting certificate was ignored");
    c.nodes[2]->down = true;
    unit::expect<Unavailable>([&] { observer.observe(); });
}
void observation_rejects_uncertain_election() {
    Cluster c; PaxosRoot root(c.replicas, chunkstore::metaspace::root(1), "primary"); root.bootstrap();
    root.propose(0, test::manifest("old-manifest"));
    for (const auto& node : c.nodes) node->reject_chosen = true;
    root.propose(1, test::manifest("new-manifest"));
    const auto before = c.nodes[0]->write_calls.load();
    unit::expect<Conflict>([&] { root.observe(); });
    check(c.nodes[0]->write_calls == before, "ambiguous observation attempted recovery");
    for (const auto& node : c.nodes) node->reject_chosen = false;
    check(root.recover() == RootEntry{1, test::manifest("new-manifest")}, "campaign recovery changed pending root");
    check(root.observe() == RootEntry{1, test::manifest("new-manifest")}, "observation failed after explicit recovery");

    Cluster initial; PaxosRoot unresolved(initial.replicas, chunkstore::metaspace::root(1), "initial"); unresolved.bootstrap();
    for (const auto& node : initial.nodes) node->reject_chosen = true;
    unresolved.propose(0, test::manifest("initial-manifest"));
    unit::expect<Conflict>([&] { unresolved.observe(); });
}
void observation_requires_certified_prefix() {
    Cluster c; PaxosRoot root(c.replicas, chunkstore::metaspace::root(1), "primary"); root.bootstrap();
    for (const auto& node : c.nodes) node->reject_chosen_slot = 0;
    root.propose(0, test::manifest("first")); root.propose(1, test::manifest("second"));
    unit::expect<Conflict>([&] { root.observe(); });
    for (const auto& node : c.nodes) node->reject_chosen_slot = -1;
    root.recover();
    check(root.observe() == RootEntry{1, test::manifest("second")}, "certified prefix recovery failed");
}

void every_quorum_pair_preserves_the_chosen_value() {
    const auto groups = quorums();
    check(groups.size() == 10, "five voters must have ten three-voter quorums");
    // Cover all 100 intersections both with and without a chosen certificate.
    // In the latter case recovery has to run Paxos using accepted history.
    for (const bool certificate : {false, true}) {
        for (const auto original : groups) for (const auto replacement : groups) {
            Cluster c;
            PaxosRoot first(c.replicas, chunkstore::metaspace::root(1), "reused-node-id");
            first.bootstrap();
            for (const auto& node : c.nodes) node->reject_chosen = !certificate;
            c.reachable(original);
            check(first.propose(0, test::manifest("original")) == RootEntry{0, test::manifest("original")}, "original quorum did not choose its value");
            c.reachable(replacement);
            PaxosRoot restarted(c.replicas, chunkstore::metaspace::root(1), "reused-node-id");
            const auto before = mutations(c);
            if (certificate) {
                check(restarted.observe() == RootEntry{0, test::manifest("original")}, "quorum intersection lost its chosen certificate");
            } else unit::expect<Conflict>([&] { restarted.observe(); });
            check(mutations(c) == before, "observing an intersecting quorum modified history");
            for (const auto& node : c.nodes) node->reject_chosen = false;
            check(restarted.propose(0, test::manifest("replacement")) == RootEntry{0, test::manifest("original")}, "replacement quorum changed a chosen value");
            check(restarted.propose(1, test::manifest("successor")) == RootEntry{1, test::manifest("successor")}, "replacement quorum could not create successor");
            c.reachable(31);
            PaxosRoot final(c.replicas, chunkstore::metaspace::root(1), "final-observer");
            check(final.recover() == RootEntry{1, test::manifest("successor")}, "rejoining voters changed successor");
            check(final.propose(0, test::manifest("late-stale-value")) == RootEntry{0, test::manifest("original")}, "rejoining voters changed older chosen slot");
        }
    }
}

void highest_accepted_ballot_wins_over_different_minority_values() {
    // Both proposals fail below quorum, on different voters. The second never
    // sees the first value; their distinct histories are legal Paxos states.
    for (unsigned old = 0; old < 5; ++old) for (unsigned newer = 0; newer < 5; ++newer) {
        if (old == newer) continue;
        Cluster c;
        PaxosRoot first(c.replicas, chunkstore::metaspace::root(1), test::manifest("first")); first.bootstrap();
        for (unsigned i = 0; i < 5; ++i) c.nodes[i]->reject_accept = i != old;
        unit::expect<Unavailable>([&] { first.propose(0, test::manifest("lower-ballot")); });
        c.nodes[old]->down = true;
        for (unsigned i = 0; i < 5; ++i) c.nodes[i]->reject_accept = i != newer;
        PaxosRoot second(c.replicas, chunkstore::metaspace::root(1), test::manifest("second"));
        unit::expect<Unavailable>([&] { second.propose(0, test::manifest("higher-ballot")); });
        c.reachable(31);
        for (const auto& node : c.nodes) node->reject_accept = false;
        PaxosRoot recovery(c.replicas, chunkstore::metaspace::root(1), "recovery");
        check(recovery.propose(0, test::manifest("fresh-value")) == RootEntry{0, test::manifest("higher-ballot")}, "recovery did not adopt highest accepted ballot");
        check(recovery.observe() == RootEntry{0, test::manifest("higher-ballot")}, "highest accepted value was not certified");
    }
}

void unknown_quorum_acceptance_survives_restart_and_next_slot() {
    for (const auto accepted_by : quorums()) {
        Cluster c;
        PaxosRoot first(c.replicas, chunkstore::metaspace::root(1), "same-node"); first.bootstrap();
        first.propose(0, test::manifest("first-slot"));
        c.reachable(accepted_by);
        // More dropped acknowledgements than the bounded retry budget. Every
        // attempt persists on three voters, but the caller never sees success.
        for (const auto& node : c.nodes) node->drop_accept_acks = 100;
        unit::expect<Unavailable>([&] { first.propose(1, test::manifest("unknown-to-caller")); });
        const auto before = mutations(c);
        unit::expect<Conflict>([&] { first.observe(); });
        check(mutations(c) == before, "uncertain-slot observation tried to repair history");
        unsigned overlap = 0;
        while (!(accepted_by & (1u << overlap))) ++overlap;
        c.reachable((31u ^ accepted_by) | (1u << overlap));
        for (const auto& node : c.nodes) node->drop_accept_acks = 0;
        PaxosRoot restarted(c.replicas, chunkstore::metaspace::root(1), "same-node");
        check(restarted.propose(1, test::manifest("overwrite-attempt")) == RootEntry{1, test::manifest("unknown-to-caller")}, "lost acknowledgements allowed a chosen value to be replaced");
        check(restarted.propose(2, test::manifest("third-slot")) == RootEntry{2, test::manifest("third-slot")}, "unknown prior result prevented successor after recovery");
        c.reachable(31);
        check(first.recover() == RootEntry{2, test::manifest("third-slot")}, "old proposer failed to recover later chosen slots");
        check(first.propose(0, test::manifest("overwrite-old")) == RootEntry{0, test::manifest("first-slot")}, "later recovery changed first slot");
        check(first.propose(1, test::manifest("overwrite-unknown")) == RootEntry{1, test::manifest("unknown-to-caller")}, "later recovery changed unknown committed slot");
    }
}

void partial_bootstrap_is_retryable_without_erasing_history() {
    for (unsigned failed = 0; failed < 5; ++failed) {
        Cluster c; PaxosRoot root(c.replicas, chunkstore::metaspace::root(1), "primary");
        c.nodes[failed]->reject_create = true;
        unit::expect<Unavailable>([&] { root.bootstrap(); });
        for (unsigned i = 0; i < 5; ++i) {
            if (i < failed) check(c.nodes[i]->read(chunkstore::metaspace::root(1)).data.empty(), "partial bootstrap wrote application history");
            else unit::expect<NotFound>([&] { c.nodes[i]->read(chunkstore::metaspace::root(1)); });
        }
        c.nodes[failed]->reject_create = false;
        root.bootstrap();
        check(root.propose(0, test::manifest("preserved")) == RootEntry{0, test::manifest("preserved")}, "bootstrap retry failed");
        c.nodes[failed]->lose(chunkstore::metaspace::root(1));
        const auto before = mutations(c);
        unit::expect<Conflict>([&] { root.bootstrap(); });
        check(mutations(c) == before, "bootstrap after use attempted to reconstruct a missing acceptor");
        unit::expect<NotFound>([&] { c.nodes[failed]->read(chunkstore::metaspace::root(1)); });
        check(root.recover() == RootEntry{0, test::manifest("preserved")}, "failed bootstrap changed committed history");
    }
}

void capacity_exhaustion_never_rewrites_acknowledged_prefixes() {
    constexpr std::uint64_t capacity = 1024;
    Cluster c; PaxosRoot root(c.replicas, chunkstore::metaspace::root(1), "primary", capacity); root.bootstrap();
    std::vector<std::string> acknowledged(5);
    std::optional<RootEntry> last;
    bool exhausted = false;
    for (std::uint64_t slot = 0; slot < 32; ++slot) {
        try {
            const auto value = test::manifest("manifest-" + std::to_string(slot));
            check(root.propose(slot, value) == RootEntry{slot, value}, "capacity pressure changed a proposal value");
            last = RootEntry{slot, value};
            for (unsigned i = 0; i < 5; ++i) acknowledged[i] = c.nodes[i]->read(chunkstore::metaspace::root(1)).data;
        } catch (const Unavailable&) { exhausted = true; break; }
    }
    check(last.has_value() && exhausted, "bounded root did not reach capacity exhaustion");
    // A full root may lack room to certify an uncertain final accept. It must
    // fail closed, retaining every byte from the last acknowledged generation.
    for (int retry = 0; retry < 3; ++retry) {
        PaxosRoot restarted(c.replicas, chunkstore::metaspace::root(1), "primary", capacity);
        try { check(restarted.recover() == last, "full-root recovery changed last chosen generation"); }
        catch (const Unavailable&) {}
        for (unsigned i = 0; i < 5; ++i) {
            const auto view = c.nodes[i]->read(chunkstore::metaspace::root(1));
            check(view.capacity == capacity && view.data.size() <= capacity, "root exceeded configured capacity");
            check(view.data.starts_with(acknowledged[i]), "capacity exhaustion rewrote an acknowledged prefix");
        }
    }
}

void observation_failures_never_create_or_write() {
    Cluster c; PaxosRoot root(c.replicas, chunkstore::metaspace::root(1), "primary"); root.bootstrap(); root.propose(0, test::manifest("chosen"));
    for (unsigned reachable = 0; reachable < 32; ++reachable) {
        if (std::popcount(reachable) >= 3) continue;
        c.reachable(reachable);
        const auto before = mutations(c);
        unit::expect<Unavailable>([&] { root.observe(); });
        check(mutations(c) == before, "observation mutated a minority partition");
    }
    c.reachable(31);
    // Missing histories are not quorum votes and must never be auto-created.
    for (unsigned i = 0; i < 3; ++i) c.nodes[i]->lose(chunkstore::metaspace::root(1));
    const auto before = mutations(c);
    unit::expect<Unavailable>([&] { root.observe(); });
    check(mutations(c) == before, "observation recreated missing acceptor histories");
    for (unsigned i = 0; i < 3; ++i) unit::expect<NotFound>([&] { c.nodes[i]->read(chunkstore::metaspace::root(1)); });
}

void malformed_chosen_acknowledgements_fail_closed() {
    for (unsigned bitmap = 0; bitmap < 256; ++bitmap) {
        if (!(bitmap & ~31u) && std::popcount(bitmap) >= 3) continue;
        Cluster c; PaxosRoot root(c.replicas, chunkstore::metaspace::root(1), "primary"); root.bootstrap(); root.propose(0, test::manifest("chosen"));
        // Mutate the real protocol-produced chosen record rather than creating
        // an independent encoder that could reproduce the implementation bug.
        const auto size = c.nodes[0]->read(chunkstore::metaspace::root(1)).data.size();
        c.nodes[0]->replace_byte(chunkstore::metaspace::root(1), size - 1, static_cast<unsigned char>(bitmap));
        const auto before = mutations(c);
        unit::expect<Corrupt>([&] { root.observe(); });
        unit::expect<Corrupt>([&] { root.recover(); });
        check(mutations(c) == before, "invalid chosen certificate triggered writes instead of failing closed");
    }
}
MembershipChange transfer() {
    return {"replace-e", 1, chunkstore::metaspace::root(1), chunkstore::metaspace::transfer_root(chunkstore::metaspace::root(1), 1, 9999801), test::manifest("manifest"),
        {"A", "B", "C", "D", "E"}, {"A", "B", "C", "D", "F"}, 16};
}
void transfer_writes_excluded_voter_but_does_not_count_it() {
    Cluster c; PaxosRoot root(c.replicas, chunkstore::metaspace::root(1), "primary"); root.configure_membership(transfer().old_members); root.bootstrap(); root.propose(0, test::manifest("manifest"));
    c.nodes[2]->reject_accept = true; c.nodes[3]->reject_accept = true;
    const auto change = transfer();
    unit::expect<Unavailable>([&] { root.change_member(1, change); });
    check(c.nodes[4]->read(chunkstore::metaspace::root(1)).data.find(encode_membership(change)) != std::string::npos, "excluded voter did not persist change");
    unit::expect<Conflict>([&] { root.observe(); });
    // A+B+E already accepted the value. A new process must retain it and may
    // not complete using the ordinary majority or overwrite it with a manifest.
    PaxosRoot restarted(c.replicas, chunkstore::metaspace::root(1), "restart");
    restarted.configure_membership(transfer().old_members);
    unit::expect<Unavailable>([&] { restarted.recover(); });
    unit::expect<Unavailable>([&] { restarted.propose(1, test::manifest("overwrite")); });
    c.nodes[2]->reject_accept = false;
    const auto result = restarted.change_member(1, change);
    check(result.transfer == change && result.manifest_id == test::manifest("manifest"), "transfer did not finish with retained quorum");
    check(root.observe() == result, "old process did not discover transfer");
    unit::expect<Conflict>([&] { root.propose(2, test::manifest("stale-leader")); });
    check(root.change_member(1, change) == result, "transfer retry was not idempotent");
    auto other = change; other.new_root = chunkstore::metaspace::transfer_root(chunkstore::metaspace::root(1), 1, 9999802);
    unit::expect<Conflict>([&] { root.change_member(1, other); });
}
void transfer_quorum_masks_and_read_intersections() {
    for (const auto mask : quorums()) {
        Cluster c; PaxosRoot root(c.replicas, chunkstore::metaspace::root(1), "primary"); root.configure_membership(transfer().old_members); root.bootstrap(); root.propose(0, test::manifest("manifest"));
        for (unsigned i = 0; i < 5; ++i) c.nodes[i]->reject_accept = !(mask & (1u << i));
        const auto change = transfer();
        if (mask & 16u) {
            unit::expect<Unavailable>([&] { root.change_member(1, change); });
            continue;
        }
        const auto result = root.change_member(1, change);
        check(result.transfer == change, "retained quorum rejected");
        for (const auto read_mask : quorums()) {
            c.reachable(read_mask);
            check(root.observe() == result, "read quorum lost terminal redirect");
            unit::expect<Conflict>([&] { root.propose(2, test::manifest("forbidden")); });
        }
    }
}
void transfer_certificate_cannot_count_removed_member() {
    Cluster c; PaxosRoot root(c.replicas, chunkstore::metaspace::root(1), "primary"); root.configure_membership(transfer().old_members); root.bootstrap(); root.propose(0, test::manifest("manifest"));
    root.change_member(1, transfer());
    const auto length = c.nodes[0]->read(chunkstore::metaspace::root(1)).data.size();
    c.nodes[0]->replace_byte(chunkstore::metaspace::root(1), length - 1, 1u | 2u | 16u);
    unit::expect<Corrupt>([&] { root.recover(); });
    unit::expect<Corrupt>([&] { root.observe(); });
}
void transfer_fences_inflight_election() {
    Cluster c; PaxosRoot stale(c.replicas, chunkstore::metaspace::root(1), "stale"), mover(c.replicas, chunkstore::metaspace::root(1), "mover");
    stale.configure_membership(transfer().old_members); mover.configure_membership(transfer().old_members);
    stale.bootstrap(); stale.propose(0, test::manifest("manifest"));
    c.nodes[0]->pause_accept = true;
    auto pending = std::async(std::launch::async, [&] { return stale.propose(1, test::manifest("stale-manifest")); });
    c.nodes[0]->wait_paused();
    try { check(mover.change_member(1, transfer()).transfer.has_value(), "transfer lost election"); }
    catch (...) { c.nodes[0]->release(); throw; }
    c.nodes[0]->release();
    check(pending.get().transfer == transfer(), "inflight election ignored terminal value");
    unit::expect<Conflict>([&] { stale.propose(2, test::manifest("stale-successor")); });
}

void transfer_certificates_use_stable_identities() {
    std::array<unsigned, 5> order{0, 1, 2, 3, 4};
    const auto change = transfer();
    do {
        Cluster c; PaxosRoot first(c.replicas, chunkstore::metaspace::root(1), "primary");
        first.configure_membership(change.old_members); first.bootstrap(); first.propose(0, test::manifest("manifest"));
        c.nodes[2]->reject_accept = true; c.nodes[3]->reject_accept = true;
        unit::expect<Unavailable>([&] { first.change_member(1, change); });
        std::vector<std::shared_ptr<Replica>> replicas;
        std::array<std::string, 5> members;
        for (unsigned i = 0; i < 5; ++i) { replicas.push_back(c.nodes[order[i]]); members[i] = change.old_members[order[i]]; }
        PaxosRoot restarted(replicas, chunkstore::metaspace::root(1), "restart"); restarted.configure_membership(members);
        unit::expect<Unavailable>([&] { restarted.recover(); });
        unit::expect<Conflict>([&] { first.observe(); });
        c.nodes[2]->reject_accept = false;
        check(restarted.recover()->transfer == change, "reordered recovery lost transfer");
        check(first.observe()->transfer == change, "original ordering rejected valid transfer");
        // A/B/C/E replied, but the certificate must encode descriptor positions
        // even when the local process traversed those peers in another order.
        check(static_cast<unsigned char>(c.nodes[0]->read(chunkstore::metaspace::root(1)).data.back()) == 23,
              "transfer certificate used local replica indices");
    } while (std::next_permutation(order.begin(), order.end()));
}

void transfer_prepare_quorum_uses_identities() {
    Cluster c; PaxosRoot first(c.replicas, chunkstore::metaspace::root(1), "primary");
    const auto change = transfer(); first.configure_membership(change.old_members);
    first.bootstrap(); first.propose(0, test::manifest("manifest"));
    c.reachable(19); // A/B/E, only two retained voters can promise.
    PaxosRoot reordered({c.nodes[4], c.nodes[0], c.nodes[1], c.nodes[2], c.nodes[3]}, chunkstore::metaspace::root(1), "restart");
    reordered.configure_membership({"E", "A", "B", "C", "D"});
    unit::expect<Unavailable>([&] { reordered.change_member(1, change); });
    check(first.observe()->manifest_id == test::manifest("manifest"), "excluded promise permitted transfer Accept");
}

void transfer_rejects_unknown_identities_before_mutation() {
    Cluster c; PaxosRoot root(c.replicas, chunkstore::metaspace::root(1), "primary");
    const auto change = transfer(); root.configure_membership(change.old_members);
    root.bootstrap(); root.propose(0, test::manifest("manifest"));
    auto wrong = change; wrong.old_members[4] = "X";
    auto before = mutations(c);
    unit::expect<Conflict>([&] { root.change_member(1, wrong); });
    check(mutations(c) == before, "invalid member set wrote a promise");
    c.nodes[2]->reject_accept = true; c.nodes[3]->reject_accept = true;
    unit::expect<Unavailable>([&] { root.change_member(1, change); });
    PaxosRoot restarted(c.replicas, chunkstore::metaspace::root(1), "wrong-config"); restarted.configure_membership(wrong.old_members);
    PaxosRoot unidentified(c.replicas, chunkstore::metaspace::root(1), "missing-config");
    before = mutations(c);
    unit::expect<Conflict>([&] { restarted.recover(); });
    unit::expect<Conflict>([&] { unidentified.recover(); });
    check(mutations(c) == before, "recovery mutated root before validating identities");
}
void prepare_summarizes_chosen_and_unresolved_acceptance() {
    Cluster c; PaxosRoot first(c.replicas, chunkstore::metaspace::root(1), "primary"); first.bootstrap(); first.propose(0, test::manifest("previous-manifest"));
    for (const auto& node : c.nodes) node->reject_chosen = true;
    first.propose(1, test::manifest("unresolved-manifest"));
    for (const auto& node : c.nodes) node->reject_accept = true;
    PaxosRoot next(c.replicas, chunkstore::metaspace::root(1), test::manifest("next"));
    unit::expect<Unavailable>([&] { next.recover(); });
    for (const auto& node : c.nodes) {
        const auto bytes = node->read(chunkstore::metaspace::root(1)).data;
        std::size_t offset = 0, last = 0;
        while (offset < bytes.size()) {
            last = offset; unsigned size = 0;
            for (unsigned j = 4; j < 8; ++j) size = (size << 8) | static_cast<unsigned char>(bytes[offset + j]);
            offset += size;
        }
        const auto summary = bytes.substr(last);
        check(static_cast<unsigned char>(summary[8]) == 4 && summary.find(test::manifest("previous-manifest")) != std::string::npos &&
            summary.find(test::manifest("unresolved-manifest")) != std::string::npos, "prepare omitted chosen or pending acceptance");
        node->reject_accept = false; node->reject_chosen = false;
    }
    check(next.recover() == RootEntry{1, test::manifest("unresolved-manifest")}, "prepare summary changed pending value");
}

void accept_uses_each_prepares_end_without_another_read() {
    Cluster c; PaxosRoot root(c.replicas, chunkstore::metaspace::root(1), "primary"); root.bootstrap();
    c.reachable(7); root.propose(0, test::manifest("previous")); c.reachable(31);
    std::vector<std::size_t> old_lengths;
    for (const auto& node : c.nodes) {
        old_lengths.push_back(node->read(chunkstore::metaspace::root(1)).data.size());
        node->trace_writes = true;
        node->forbid_reads_between_prepare_and_accept = true;
    }
    check(old_lengths[0] != old_lengths[4], "fixture did not have different replica histories");
    check(root.propose(1, test::manifest("next")) == RootEntry{1, test::manifest("next")}, "Accept required another read after Prepare");
    std::vector<std::uint64_t> offsets;
    for (unsigned i = 0; i < c.nodes.size(); ++i) {
        const auto writes = c.nodes[i]->attempts();
        check(writes.size() == 3 && writes[0].type == 4 && writes[1].type == 2 && writes[2].type == 3,
              "uncontended proposal repeated Prepare or Accept");
        check(writes[0].offset == old_lengths[i] && writes[1].offset == old_lengths[i] + writes[0].bytes.size(),
              "Accept did not use this replica's Prepare boundary");
        offsets.push_back(writes[1].offset);
    }
    check(offsets[0] != offsets[4], "proposal shared a global Accept offset across replicas");
}

std::uint64_t frame_number(std::string_view bytes, std::size_t position, unsigned size) {
    std::uint64_t result = 0;
    for (unsigned i = 0; i < size; ++i) result = (result << 8) | static_cast<unsigned char>(bytes.at(position + i));
    return result;
}
void intervening_chosen_record_requires_a_new_prepare() {
    Cluster c; PaxosRoot root(c.replicas, chunkstore::metaspace::root(1), "primary"); root.bootstrap();
    // Three voters have accepted slot 0 but have not received its Chosen
    // marker. A delayed learn can legitimately append it AFTER slot 1 Prepare.
    for (unsigned i = 0; i < 3; ++i) c.nodes[i]->reject_chosen = true;
    root.propose(0, test::manifest("previous"));
    const auto bytes = c.nodes[4]->read(chunkstore::metaspace::root(1)).data;
    std::size_t offset = 0, last = 0;
    while (offset < bytes.size()) { last = offset; offset += frame_number(bytes, offset + 4, 4); }
    check(bytes[last + 8] == 3, "fixture did not capture a real Chosen frame");
    for (unsigned i = 0; i < c.nodes.size(); ++i) {
        auto& node = c.nodes[i];
        node->reject_chosen = false;
        if (i < 3) node->chosen_after_next_prepare = bytes.substr(last);
        node->trace_writes = true;
    }
    check(root.propose(1, test::manifest("next")) == RootEntry{1, test::manifest("next")}, "proposal did not recover an offset conflict");
    for (unsigned i = 0; i < 3; ++i) {
        const auto writes = c.nodes[i]->attempts();
        check(writes.size() == 6 && writes[0].type == 4 && writes[1].type == 3 && writes[2].type == 2 &&
              writes[3].type == 4 && writes[4].type == 2 && writes[5].type == 3,
              "Accept slid past an intervening Chosen instead of preparing again");
        check(writes[2].offset == writes[0].offset + writes[0].bytes.size(), "first Accept refreshed its offset");
        check(writes[3].offset == writes[1].offset + writes[1].bytes.size(), "new Prepare did not reread the changed tail");
        check(writes[4].offset == writes[3].offset + writes[3].bytes.size(), "retried Accept used the previous round's offset");
        check(frame_number(writes[3].bytes, 17, 8) > frame_number(writes[0].bytes, 17, 8), "failed Accept reused the old ballot");
    }
}

void recovery_probe_preserves_quorum_and_validation() {
    for (unsigned fault = 0; fault < 3; ++fault) {
        Cluster c; PaxosRoot root(c.replicas, chunkstore::metaspace::root(1), "primary"); root.bootstrap(); root.propose(0, test::manifest("chosen"));
        c.nodes[0]->cooling = c.nodes[1]->cooling = true;
        check(root.observe() == RootEntry{0, test::manifest("chosen")}, "healthy quorum should not need a probe");
        check(!c.nodes[0]->probes && !c.nodes[1]->probes, "healthy quorum bypassed cooldown");
        c.nodes[0]->cooling = c.nodes[1]->cooling = false;
        c.nodes[0]->down = c.nodes[1]->down = true;
        if (fault == 1) c.nodes[2]->lose(chunkstore::metaspace::root(1));
        if (fault == 2) c.nodes[2]->corrupt(chunkstore::metaspace::root(1));
        const auto creates = c.nodes[2]->create_calls.load(), writes = c.nodes[2]->write_calls.load();
        c.nodes[2]->cooling = true;
        if (!fault) check(root.observe() == RootEntry{0, test::manifest("chosen")}, "cooled live quorum could not recover");
        if (fault == 1) unit::expect<Unavailable>([&] { root.observe(); });
        if (fault == 2) unit::expect<Corrupt>([&] { root.observe(); });
        check(c.nodes[2]->probes == 1, "quorum recovery must probe a cooled voter only once");
        check(c.nodes[2]->create_calls == creates && c.nodes[2]->write_calls == writes,
              "read probe recreated or rewrote Paxos history");
    }
}

void missing_prepare_reply_cannot_supply_an_accept_offset() {
    Cluster c; PaxosRoot root(c.replicas, chunkstore::metaspace::root(1), "primary"); root.bootstrap();
    for (auto& node : c.nodes) node->trace_writes = true;
    c.nodes[0]->drop_prepare_acks = 1; c.nodes[1]->drop_prepare_acks = 1;
    check(root.propose(0, test::manifest("chosen")) == RootEntry{0, test::manifest("chosen")}, "remaining three prepared replicas did not commit");
    for (unsigned i = 0; i < c.nodes.size(); ++i) {
        unsigned accepts = 0;
        for (const auto& attempt : c.nodes[i]->attempts()) accepts += attempt.type == 2;
        check(accepts == (i < 2 ? 0u : 1u), "Accept used an unacknowledged Prepare offset");
    }
    check(root.observe() == RootEntry{0, test::manifest("chosen")}, "learning to a replica with a lost Prepare reply failed");
}

}
int main() {
    return unit::run({{"accept_uses_each_prepares_end_without_another_read", accept_uses_each_prepares_end_without_another_read},
        {"recovery_probe_preserves_quorum_and_validation", recovery_probe_preserves_quorum_and_validation},
        {"intervening_chosen_record_requires_a_new_prepare", intervening_chosen_record_requires_a_new_prepare},
        {"missing_prepare_reply_cannot_supply_an_accept_offset", missing_prepare_reply_cannot_supply_an_accept_offset},
        {"transfer_writes_excluded_voter_but_does_not_count_it", transfer_writes_excluded_voter_but_does_not_count_it},
        {"transfer_quorum_masks_and_read_intersections", transfer_quorum_masks_and_read_intersections},
        {"transfer_certificate_cannot_count_removed_member", transfer_certificate_cannot_count_removed_member},
        {"transfer_fences_inflight_election", transfer_fences_inflight_election},
        {"transfer_certificates_use_stable_identities (120 orders)", transfer_certificates_use_stable_identities},
        {"transfer_prepare_quorum_uses_identities", transfer_prepare_quorum_uses_identities},
        {"transfer_rejects_unknown_identities_before_mutation", transfer_rejects_unknown_identities_before_mutation},
        {"prepare_summarizes_chosen_and_unresolved_acceptance", prepare_summarizes_chosen_and_unresolved_acceptance},{"root_history_and_prefix", root_history_and_prefix},
        {"quorum_intersection_and_restart", quorum_intersection_and_restart}, {"lost_accept_replies", lost_accept_replies},
        {"prepare_only_is_not_a_manifest", prepare_only_is_not_a_manifest}, {"concurrent_proposers", concurrent_proposers},
        {"stale_accept_is_fenced_by_cas", stale_accept_is_fenced_by_cas}, {"malformed_and_membership", malformed_and_membership},
        {"explicit_bootstrap_and_missing_history", explicit_bootstrap_and_missing_history},
        {"observation_never_writes", observation_never_writes},
        {"observation_uses_certificate_intersection", observation_uses_certificate_intersection},
        {"observation_rejects_uncertain_election", observation_rejects_uncertain_election},
        {"observation_requires_certified_prefix", observation_requires_certified_prefix},
        {"every_quorum_pair_preserves_the_chosen_value", every_quorum_pair_preserves_the_chosen_value},
        {"highest_accepted_ballot_wins_over_different_minority_values", highest_accepted_ballot_wins_over_different_minority_values},
        {"unknown_quorum_acceptance_survives_restart_and_next_slot", unknown_quorum_acceptance_survives_restart_and_next_slot},
        {"partial_bootstrap_is_retryable_without_erasing_history", partial_bootstrap_is_retryable_without_erasing_history},
        {"capacity_exhaustion_never_rewrites_acknowledged_prefixes", capacity_exhaustion_never_rewrites_acknowledged_prefixes},
        {"observation_failures_never_create_or_write", observation_failures_never_create_or_write},
        {"malformed_chosen_acknowledgements_fail_closed", malformed_chosen_acknowledgements_fail_closed}});
}
