#include "fha/fha_paxos.hpp"
#include "support/unit.hpp"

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
    std::atomic<unsigned> create_calls{0}, write_calls{0};
    std::atomic<int> reject_chosen_slot{-1};
    void create(const std::string& id, std::uint64_t capacity) override {
        ++create_calls;
        if (reject_create.load()) throw Unavailable("create partition");
        available(); std::lock_guard lock(mutex_);
        const auto [entry, inserted] = chunks_.try_emplace(id, View{capacity, false, {}});
        if (!inserted && entry->second.capacity != capacity) throw Conflict("capacity mismatch");
    }
    View read(const std::string& id) override {
        available(); std::lock_guard lock(mutex_);
        const auto found = chunks_.find(id);
        if (found == chunks_.end()) throw NotFound("missing");
        return found->second;
    }
    void write(const std::string& id, std::uint64_t offset, std::string_view data, bool seal) override {
        ++write_calls;
        available();
        const bool accept = data.size() > 8 && static_cast<unsigned char>(data[8]) == 2;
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
        {
            std::lock_guard lock(mutex_);
            auto& chunk = chunks_.at(id);
            if (offset < chunk.data.size()) {
                if (offset + data.size() <= chunk.data.size() && chunk.data.substr(offset, data.size()) == data && (!seal || chunk.sealed)) return;
                throw Conflict("conflicting retry");
            }
            if (chunk.sealed || offset != chunk.data.size() || data.size() > chunk.capacity - offset) throw Conflict("offset conflict");
            chunk.data += data; chunk.sealed = seal;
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
    Cluster c; PaxosRoot a(c.replicas, "root-7", "master-a");
    a.bootstrap();
    check(!a.recover(), "empty root manufactured a manifest");
    check(a.propose(0, "manifest-a") == RootEntry{0, "manifest-a"}, "first manifest not selected");
    PaxosRoot b(c.replicas, "root-7", "master-b");
    check(b.propose(0, "manifest-b") == RootEntry{0, "manifest-a"}, "chosen root was replaced");
    check(b.propose(1, "manifest-b") == RootEntry{1, "manifest-b"}, "next generation failed");
    check(a.recover() == RootEntry{1, "manifest-b"}, "recover did not find latest manifest");
    unit::expect<Conflict>([&] { a.propose(3, "gap"); });
    check(a.propose(0, "ignored") == RootEntry{0, "manifest-a"}, "old generation changed after successor");
    const auto before = c.nodes[0]->read("root-7").data.size();
    for (int i = 0; i < 20; ++i) check(a.recover() == RootEntry{1, "manifest-b"}, "certified recovery changed root");
    check(c.nodes[0]->read("root-7").data.size() == before, "ordinary recovery rewrote certified history");
}
void quorum_intersection_and_restart() {
    Cluster c;
    {
        PaxosRoot first(c.replicas, "root", "same-configured-id");
        first.bootstrap();
        c.nodes[3]->down = true; c.nodes[4]->down = true;
        for (const auto& node : c.nodes) node->reject_chosen = true;
        check(first.propose(0, "chosen").manifest_id == "chosen", "three acceptors failed to commit");
    }
    c.nodes[0]->down = true; c.nodes[1]->down = true; c.nodes[3]->down = false; c.nodes[4]->down = false;
    // Only one of the three readable acceptors contains the chosen value.
    PaxosRoot restarted(c.replicas, "root", "same-configured-id");
    check(restarted.propose(0, "replacement").manifest_id == "chosen", "one overlapping accepted value was lost");
    c.nodes[2]->down = true;
    unit::expect<Unavailable>([&] { restarted.propose(1, "no-quorum"); });
}
void lost_accept_replies() {
    Cluster c; PaxosRoot first(c.replicas, "root", "a"); first.bootstrap();
    c.nodes[3]->down = true; c.nodes[4]->down = true;
    for (int i = 0; i < 3; ++i) c.nodes[i]->drop_accept_acks = 1;
    check(first.propose(0, "durable").manifest_id == "durable", "lost replies changed the accepted value");
    PaxosRoot second(c.replicas, "root", "b");
    check(second.recover() == RootEntry{0, "durable"}, "lost acknowledgement was not recovered");
}
void prepare_only_is_not_a_manifest() {
    Cluster c;
    for (auto& node : c.nodes) node->reject_accept = true;
    PaxosRoot first(c.replicas, "root", "a");
    first.bootstrap();
    unit::expect<Unavailable>([&] { first.propose(0, "not-accepted"); });
    check(!first.recover(), "prepare-only state was exposed as a manifest");
    for (auto& node : c.nodes) node->reject_accept = false;
    PaxosRoot second(c.replicas, "root", "b");
    check(second.propose(0, "real").manifest_id == "real", "prepare-only slot prevented later proposal");
}
void concurrent_proposers() {
    for (int trial = 0; trial < 8; ++trial) {
        Cluster c; PaxosRoot a(c.replicas, "root", "a"), b(c.replicas, "root", "b");
        a.bootstrap();
        std::barrier start(2);
        auto propose = [&](PaxosRoot& root, const std::string& id) -> std::optional<RootEntry> {
            start.arrive_and_wait();
            try { return root.propose(0, id); } catch (const Unavailable&) { return std::nullopt; }
        };
        auto first = std::async(std::launch::async, [&] { return propose(a, "a-manifest"); });
        auto second = std::async(std::launch::async, [&] { return propose(b, "b-manifest"); });
        const auto x = first.get(), y = second.get();
        if (x && y) check(x == y, "competing proposers chose different manifests");
        const auto recovered = a.recover();
        check(recovered.has_value(), "competition left no accepted value to recover");
        if (x) check(recovered == x, "recovery changed first chosen manifest");
        if (y) check(recovered == y, "recovery changed second chosen manifest");
    }
}
void stale_accept_is_fenced_by_cas() {
    Cluster c; PaxosRoot old(c.replicas, "root", "old"), newer(c.replicas, "root", "new");
    old.bootstrap();
    c.nodes[0]->pause_accept = true;
    auto pending = std::async(std::launch::async, [&] { return old.propose(0, "old-manifest"); });
    c.nodes[0]->wait_paused();
    try {
        check(newer.propose(0, "new-manifest").manifest_id == "new-manifest", "new ballot did not advance");
    } catch (...) { c.nodes[0]->release(); throw; }
    c.nodes[0]->release();
    check(pending.get().manifest_id == "new-manifest", "stale accept overwrote the newer promise");
}
void malformed_and_membership() {
    Cluster c;
    auto duplicate = c.replicas; duplicate[4] = duplicate[0];
    unit::expect<std::invalid_argument>([&] { PaxosRoot invalid(duplicate, "root", "a"); });
    PaxosRoot root(c.replicas, "root", "a");
    root.bootstrap();
    unit::expect<std::invalid_argument>([&] { root.propose(0, "."); });
    root.propose(0, "manifest");
    c.nodes[0]->corrupt("root");
    unit::expect<Corrupt>([&] { root.recover(); });
}
void explicit_bootstrap_and_missing_history() {
    Cluster c; PaxosRoot root(c.replicas, "root", "a");
    unit::expect<Unavailable>([&] { root.recover(); });
    c.nodes[4]->down = true;
    unit::expect<Unavailable>([&] { root.bootstrap(); });
    c.nodes[4]->down = false;
    for (const auto& node : c.nodes) unit::expect<NotFound>([&] { node->read("root"); });
    root.bootstrap(); root.bootstrap();
    root.propose(0, "manifest");
    c.nodes[0]->lose("root");
    check(root.recover() == RootEntry{0, "manifest"}, "missing one voter blocked remaining quorum");
    unit::expect<NotFound>([&] { c.nodes[0]->read("root"); });
    unit::expect<Conflict>([&] { root.bootstrap(); });
    unit::expect<NotFound>([&] { c.nodes[0]->read("root"); });
}
void observation_never_writes() {
    Cluster c; PaxosRoot root(c.replicas, "root", "observer");
    unit::expect<Unavailable>([&] { root.observe(); });
    for (const auto& node : c.nodes) check(node->create_calls == 0 && node->write_calls == 0, "observe implicitly initialized root");
    root.bootstrap();
    check(!root.observe(), "empty initialized root has an observed leader");
    root.propose(0, "manifest");
    std::vector<std::pair<unsigned, unsigned>> counts;
    std::vector<std::string> bytes;
    for (const auto& node : c.nodes) {
        counts.emplace_back(node->create_calls.load(), node->write_calls.load());
        bytes.push_back(node->read("root").data);
    }
    for (int i = 0; i < 30; ++i) check(root.observe() == RootEntry{0, "manifest"}, "read-only observation lost leader");
    for (unsigned i = 0; i < c.nodes.size(); ++i) {
        check(c.nodes[i]->create_calls == counts[i].first && c.nodes[i]->write_calls == counts[i].second &&
              c.nodes[i]->read("root").data == bytes[i], "observe modified root history");
    }
}
void observation_uses_certificate_intersection() {
    Cluster c; PaxosRoot root(c.replicas, "root", "primary"); root.bootstrap();
    c.nodes[3]->down = true; c.nodes[4]->down = true;
    root.propose(0, "manifest");
    c.nodes[0]->down = true; c.nodes[1]->down = true; c.nodes[3]->down = false; c.nodes[4]->down = false;
    PaxosRoot observer(c.replicas, "root", "standby");
    check(observer.observe() == RootEntry{0, "manifest"}, "one quorum-intersecting certificate was ignored");
    c.nodes[2]->down = true;
    unit::expect<Unavailable>([&] { observer.observe(); });
}
void observation_rejects_uncertain_election() {
    Cluster c; PaxosRoot root(c.replicas, "root", "primary"); root.bootstrap();
    root.propose(0, "old-manifest");
    for (const auto& node : c.nodes) node->reject_chosen = true;
    root.propose(1, "new-manifest");
    const auto before = c.nodes[0]->write_calls.load();
    unit::expect<Conflict>([&] { root.observe(); });
    check(c.nodes[0]->write_calls == before, "ambiguous observation attempted recovery");
    for (const auto& node : c.nodes) node->reject_chosen = false;
    check(root.recover() == RootEntry{1, "new-manifest"}, "campaign recovery changed pending root");
    check(root.observe() == RootEntry{1, "new-manifest"}, "observation failed after explicit recovery");

    Cluster initial; PaxosRoot unresolved(initial.replicas, "root", "initial"); unresolved.bootstrap();
    for (const auto& node : initial.nodes) node->reject_chosen = true;
    unresolved.propose(0, "initial-manifest");
    unit::expect<Conflict>([&] { unresolved.observe(); });
}
void observation_requires_certified_prefix() {
    Cluster c; PaxosRoot root(c.replicas, "root", "primary"); root.bootstrap();
    for (const auto& node : c.nodes) node->reject_chosen_slot = 0;
    root.propose(0, "first"); root.propose(1, "second");
    unit::expect<Conflict>([&] { root.observe(); });
    for (const auto& node : c.nodes) node->reject_chosen_slot = -1;
    root.recover();
    check(root.observe() == RootEntry{1, "second"}, "certified prefix recovery failed");
}

void every_quorum_pair_preserves_the_chosen_value() {
    const auto groups = quorums();
    check(groups.size() == 10, "five voters must have ten three-voter quorums");
    // Cover all 100 intersections both with and without a chosen certificate.
    // In the latter case recovery has to run Paxos using accepted history.
    for (const bool certificate : {false, true}) {
        for (const auto original : groups) for (const auto replacement : groups) {
            Cluster c;
            PaxosRoot first(c.replicas, "root", "reused-node-id");
            first.bootstrap();
            for (const auto& node : c.nodes) node->reject_chosen = !certificate;
            c.reachable(original);
            check(first.propose(0, "original") == RootEntry{0, "original"}, "original quorum did not choose its value");
            c.reachable(replacement);
            PaxosRoot restarted(c.replicas, "root", "reused-node-id");
            const auto before = mutations(c);
            if (certificate) {
                check(restarted.observe() == RootEntry{0, "original"}, "quorum intersection lost its chosen certificate");
            } else unit::expect<Conflict>([&] { restarted.observe(); });
            check(mutations(c) == before, "observing an intersecting quorum modified history");
            for (const auto& node : c.nodes) node->reject_chosen = false;
            check(restarted.propose(0, "replacement") == RootEntry{0, "original"}, "replacement quorum changed a chosen value");
            check(restarted.propose(1, "successor") == RootEntry{1, "successor"}, "replacement quorum could not create successor");
            c.reachable(31);
            PaxosRoot final(c.replicas, "root", "final-observer");
            check(final.recover() == RootEntry{1, "successor"}, "rejoining voters changed successor");
            check(final.propose(0, "late-stale-value") == RootEntry{0, "original"}, "rejoining voters changed older chosen slot");
        }
    }
}

void highest_accepted_ballot_wins_over_different_minority_values() {
    // Both proposals fail below quorum, on different voters. The second never
    // sees the first value; their distinct histories are legal Paxos states.
    for (unsigned old = 0; old < 5; ++old) for (unsigned newer = 0; newer < 5; ++newer) {
        if (old == newer) continue;
        Cluster c;
        PaxosRoot first(c.replicas, "root", "first"); first.bootstrap();
        for (unsigned i = 0; i < 5; ++i) c.nodes[i]->reject_accept = i != old;
        unit::expect<Unavailable>([&] { first.propose(0, "lower-ballot"); });
        c.nodes[old]->down = true;
        for (unsigned i = 0; i < 5; ++i) c.nodes[i]->reject_accept = i != newer;
        PaxosRoot second(c.replicas, "root", "second");
        unit::expect<Unavailable>([&] { second.propose(0, "higher-ballot"); });
        c.reachable(31);
        for (const auto& node : c.nodes) node->reject_accept = false;
        PaxosRoot recovery(c.replicas, "root", "recovery");
        check(recovery.propose(0, "fresh-value") == RootEntry{0, "higher-ballot"}, "recovery did not adopt highest accepted ballot");
        check(recovery.observe() == RootEntry{0, "higher-ballot"}, "highest accepted value was not certified");
    }
}

void unknown_quorum_acceptance_survives_restart_and_next_slot() {
    for (const auto accepted_by : quorums()) {
        Cluster c;
        PaxosRoot first(c.replicas, "root", "same-node"); first.bootstrap();
        first.propose(0, "first-slot");
        c.reachable(accepted_by);
        // More dropped acknowledgements than the bounded retry budget. Every
        // attempt persists on three voters, but the caller never sees success.
        for (const auto& node : c.nodes) node->drop_accept_acks = 100;
        unit::expect<Unavailable>([&] { first.propose(1, "unknown-to-caller"); });
        const auto before = mutations(c);
        unit::expect<Conflict>([&] { first.observe(); });
        check(mutations(c) == before, "uncertain-slot observation tried to repair history");
        unsigned overlap = 0;
        while (!(accepted_by & (1u << overlap))) ++overlap;
        c.reachable((31u ^ accepted_by) | (1u << overlap));
        for (const auto& node : c.nodes) node->drop_accept_acks = 0;
        PaxosRoot restarted(c.replicas, "root", "same-node");
        check(restarted.propose(1, "overwrite-attempt") == RootEntry{1, "unknown-to-caller"}, "lost acknowledgements allowed a chosen value to be replaced");
        check(restarted.propose(2, "third-slot") == RootEntry{2, "third-slot"}, "unknown prior result prevented successor after recovery");
        c.reachable(31);
        check(first.recover() == RootEntry{2, "third-slot"}, "old proposer failed to recover later chosen slots");
        check(first.propose(0, "overwrite-old") == RootEntry{0, "first-slot"}, "later recovery changed first slot");
        check(first.propose(1, "overwrite-unknown") == RootEntry{1, "unknown-to-caller"}, "later recovery changed unknown committed slot");
    }
}

void partial_bootstrap_is_retryable_without_erasing_history() {
    for (unsigned failed = 0; failed < 5; ++failed) {
        Cluster c; PaxosRoot root(c.replicas, "root", "primary");
        c.nodes[failed]->reject_create = true;
        unit::expect<Unavailable>([&] { root.bootstrap(); });
        for (unsigned i = 0; i < 5; ++i) {
            if (i < failed) check(c.nodes[i]->read("root").data.empty(), "partial bootstrap wrote application history");
            else unit::expect<NotFound>([&] { c.nodes[i]->read("root"); });
        }
        c.nodes[failed]->reject_create = false;
        root.bootstrap();
        check(root.propose(0, "preserved") == RootEntry{0, "preserved"}, "bootstrap retry failed");
        c.nodes[failed]->lose("root");
        const auto before = mutations(c);
        unit::expect<Conflict>([&] { root.bootstrap(); });
        check(mutations(c) == before, "bootstrap after use attempted to reconstruct a missing acceptor");
        unit::expect<NotFound>([&] { c.nodes[failed]->read("root"); });
        check(root.recover() == RootEntry{0, "preserved"}, "failed bootstrap changed committed history");
    }
}

void capacity_exhaustion_never_rewrites_acknowledged_prefixes() {
    constexpr std::uint64_t capacity = 1024;
    Cluster c; PaxosRoot root(c.replicas, "root", "primary", capacity); root.bootstrap();
    std::vector<std::string> acknowledged(5);
    std::optional<RootEntry> last;
    bool exhausted = false;
    for (std::uint64_t slot = 0; slot < 32; ++slot) {
        try {
            const auto value = "manifest-" + std::to_string(slot);
            check(root.propose(slot, value) == RootEntry{slot, value}, "capacity pressure changed a proposal value");
            last = RootEntry{slot, value};
            for (unsigned i = 0; i < 5; ++i) acknowledged[i] = c.nodes[i]->read("root").data;
        } catch (const Unavailable&) { exhausted = true; break; }
    }
    check(last.has_value() && exhausted, "bounded root did not reach capacity exhaustion");
    // A full root may lack room to certify an uncertain final accept. It must
    // fail closed, retaining every byte from the last acknowledged generation.
    for (int retry = 0; retry < 3; ++retry) {
        PaxosRoot restarted(c.replicas, "root", "primary", capacity);
        try { check(restarted.recover() == last, "full-root recovery changed last chosen generation"); }
        catch (const Unavailable&) {}
        for (unsigned i = 0; i < 5; ++i) {
            const auto view = c.nodes[i]->read("root");
            check(view.capacity == capacity && view.data.size() <= capacity, "root exceeded configured capacity");
            check(view.data.starts_with(acknowledged[i]), "capacity exhaustion rewrote an acknowledged prefix");
        }
    }
}

void observation_failures_never_create_or_write() {
    Cluster c; PaxosRoot root(c.replicas, "root", "primary"); root.bootstrap(); root.propose(0, "chosen");
    for (unsigned reachable = 0; reachable < 32; ++reachable) {
        if (std::popcount(reachable) >= 3) continue;
        c.reachable(reachable);
        const auto before = mutations(c);
        unit::expect<Unavailable>([&] { root.observe(); });
        check(mutations(c) == before, "observation mutated a minority partition");
    }
    c.reachable(31);
    // Missing histories are not quorum votes and must never be auto-created.
    for (unsigned i = 0; i < 3; ++i) c.nodes[i]->lose("root");
    const auto before = mutations(c);
    unit::expect<Unavailable>([&] { root.observe(); });
    check(mutations(c) == before, "observation recreated missing acceptor histories");
    for (unsigned i = 0; i < 3; ++i) unit::expect<NotFound>([&] { c.nodes[i]->read("root"); });
}

void malformed_chosen_acknowledgements_fail_closed() {
    for (unsigned bitmap = 0; bitmap < 256; ++bitmap) {
        if (!(bitmap & ~31u) && std::popcount(bitmap) >= 3) continue;
        Cluster c; PaxosRoot root(c.replicas, "root", "primary"); root.bootstrap(); root.propose(0, "chosen");
        // Mutate the real protocol-produced chosen record rather than creating
        // an independent encoder that could reproduce the implementation bug.
        const auto size = c.nodes[0]->read("root").data.size();
        c.nodes[0]->replace_byte("root", size - 1, static_cast<unsigned char>(bitmap));
        const auto before = mutations(c);
        unit::expect<Corrupt>([&] { root.observe(); });
        unit::expect<Corrupt>([&] { root.recover(); });
        check(mutations(c) == before, "invalid chosen certificate triggered writes instead of failing closed");
    }
}
}
int main() {
    return unit::run({{"root_history_and_prefix", root_history_and_prefix},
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
