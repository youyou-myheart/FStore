#include "support/chunk_ids.hpp"
#include "fha/fha_manifest.hpp"
#include "support/unit.hpp"

#include <array>
#include <map>
#include <optional>
#include <string>
#include <utility>
#include <vector>

using namespace chunkstore::fha;
using unit::check;
namespace {
// A deterministic storage/network boundary model. A cut fails this call and
// every later mutation, either before persistence or after persistence but
// before its reply. Reads remain available so an independent follower can
// inspect exactly the durable state left by the interrupted operation.
enum class Cut { BeforePersistence, LostReply };
struct Faults {
    struct Event { std::string id; bool create; bool seal; };
    std::vector<Event> events;
    std::optional<std::size_t> cut;
    Cut mode = Cut::BeforePersistence;
    unsigned read_failures = 0, head_failures = 0;
    std::string read_suffix;
    bool retry = false;

    void reset() {
        events.clear(); cut.reset(); read_failures = head_failures = 0; read_suffix.clear(); retry = false;
    }
    void arm(std::size_t at, Cut kind) { reset(); cut = at; mode = kind; }
    void before(const std::string& id, bool create, bool seal) {
        events.push_back({id, create, seal});
        if (cut && (events.size() > *cut || (events.size() == *cut && mode == Cut::BeforePersistence))) {
            throw Unavailable("injected before persistence");
        }
    }
    void after() const {
        if (cut && events.size() == *cut && mode == Cut::LostReply) throw Unavailable("injected persisted reply loss");
    }
    void read(unsigned node, const std::string& id, bool head) const {
        const auto selected = head ? head_failures : read_failures;
        if ((selected & (1U << node)) && (read_suffix.empty() || test::journal_data(id))) {
            throw Unavailable("injected read failure");
        }
    }
};

class MemoryReplica final : public Replica {
public:
    MemoryReplica(Faults& faults, unsigned node) : faults_(faults), node_(node) {}
    std::map<std::string, View> chunks;
    bool offline = false;
    void create(const std::string& id, std::uint64_t capacity) override {
        require_online(); faults_.before(id, true, false);
        const auto [it, inserted] = chunks.try_emplace(id, View{capacity, false, {}});
        if (!inserted && it->second.capacity != capacity) throw Conflict("capacity disagreement");
        faults_.after();
    }
    View read(const std::string& id) override {
        require_online(); faults_.read(node_, id, false);
        return lookup(id);
    }
    Head head(const std::string& id) override {
        require_online(); faults_.read(node_, id, true);
        const auto& view = lookup(id);
        return {view.capacity, view.sealed, view.data.size()};
    }
    void write(const std::string& id, std::uint64_t offset, std::string_view data, bool seal = false) override {
        require_online();
        const bool initial_retry = faults_.retry && id == test::part("retry", 0) && !seal;
        if (!initial_retry) faults_.before(id, false, seal);
        auto& view = lookup(id);
        if (offset <= view.data.size() && data.size() <= view.data.size() - offset &&
            std::string_view(view.data).substr(offset, data.size()) == data && (!seal || view.sealed)) {
            faults_.after(); return;
        }
        if (view.sealed || offset != view.data.size() || data.size() > view.capacity - view.data.size()) {
            throw Conflict("conditional write rejected");
        }
        view.data.append(data); view.sealed = seal;
        if (initial_retry) {
            if (node_ < 3) throw Unavailable("original log write lost its reply");
            return;
        }
        faults_.after();
    }
private:
    void require_online() const { if (offline) throw Unavailable("replica is offline"); }
    View& lookup(const std::string& id) {
        const auto it = chunks.find(id);
        if (it == chunks.end()) throw NotFound("missing metadata Chunk");
        return it->second;
    }
    Faults& faults_;
    unsigned node_;
};

struct Cluster {
    Faults faults;
    std::array<std::shared_ptr<MemoryReplica>, 5> nodes;
    std::vector<std::shared_ptr<Replica>> replicas;
    Cluster() {
        for (unsigned i = 0; i < nodes.size(); ++i) {
            nodes[i] = std::make_shared<MemoryReplica>(faults, i); replicas.push_back(nodes[i]);
        }
    }
};

std::string snapshot(const std::vector<std::string>& operations, std::size_t count) {
    std::string result;
    for (std::size_t i = 0; i < count; ++i) {
        result += std::to_string(operations[i].size()); result += ':'; result += operations[i];
    }
    return result;
}
void prefix(const Recovery& recovered, const std::vector<std::string>& operations,
            std::uint64_t minimum, std::uint64_t maximum) {
    check(recovered.last_lsn >= minimum && recovered.last_lsn <= maximum, "durable prefix length outside allowed bounds");
    check(recovered.checkpoint_lsn <= recovered.last_lsn, "checkpoint covers a future log position");
    if (recovered.has_checkpoint) {
        check(recovered.checkpoint_data == snapshot(operations, recovered.checkpoint_lsn), "checkpoint data lost acknowledged operations");
    } else check(recovered.checkpoint_lsn == 0 && recovered.checkpoint_data.empty(), "absent checkpoint carries state");
    std::uint64_t expected = recovered.has_checkpoint ? recovered.checkpoint_lsn : 0;
    for (const auto& entry : recovered.entries) {
        check(entry.lsn == ++expected && entry.lsn <= operations.size(), "replay contains a gap or unexpected entry");
        check(entry.data == operations[entry.lsn - 1], "replay changed an acknowledged operation");
    }
    check(expected == recovered.last_lsn, "recovery does not cover its advertised applied position");
}

template<class Operation> bool succeeds(Operation&& operation) {
    try { operation(); return true; }
    catch (const Unavailable&) { return false; }
}

template<class Scenario> void every_durability_boundary(Scenario&& scenario) {
    // The successful execution supplies storage boundaries without encoding the
    // journal's private record layout or predicting its number of RPCs.
    const auto boundaries = scenario(std::nullopt, Cut::BeforePersistence);
    check(boundaries != 0, "fault matrix did not exercise a durable operation");
    for (const auto mode : {Cut::BeforePersistence, Cut::LostReply}) {
        for (std::size_t point = 1; point <= boundaries; ++point) scenario(point, mode);
    }
}

void append_durability_boundary_matrix() {
    every_durability_boundary([](std::optional<std::size_t> cut, Cut mode) {
        Cluster c; ShardJournal writer(c.replicas, test::manifest("append")); writer.prepare(); writer.activate(); writer.append(1, "acknowledged");
        const std::vector<std::string> operations{"acknowledged", "uncertain"};
        const auto before = c.nodes[0]->chunks.at(test::part("append", 0)).data.size();
        if (cut) c.faults.arm(*cut, mode); else c.faults.reset();
        const bool acknowledged = succeeds([&] { writer.append(2, operations[1]); });
        const auto boundaries = c.faults.events.size();
        unsigned persisted = 0;
        for (const auto& node : c.nodes) persisted += node->chunks.at(test::part("append", 0)).data.size() > before;
        check(!acknowledged || persisted >= 3, "append acknowledged without three durable copies");
        const auto mutations = c.faults.events.size();
        const auto visible = ShardJournal::tail(c.replicas, test::manifest("append"));
        prefix(visible, operations, persisted >= 3 ? 2 : 1, persisted >= 3 ? 2 : 1);
        check(c.faults.events.size() == mutations, "follower repaired an interrupted append");
        if (!acknowledged) unit::expect<Conflict>([&] { writer.append(2, "replacement"); });
        c.faults.reset();
        ShardJournal successor(c.replicas, test::manifest("append-next")); successor.prepare(test::manifest("append"));
        const auto recovered = successor.activate();
        prefix(recovered, operations, persisted ? 2 : 1, persisted ? 2 : 1);
        successor.append(recovered.last_lsn + 1, "resumed");
        check(ShardJournal::tail(c.replicas, test::manifest("append-next")).entries.back().data == "resumed", "new generation could not resume appending");
        return boundaries;
    });
}

void failed_log_cutover_durability_boundary_matrix() {
    every_durability_boundary([](std::optional<std::size_t> cut, Cut mode) {
        Cluster c; ShardJournal writer(c.replicas, test::manifest("retry")); writer.prepare(); writer.activate();
        writer.append(1, "acknowledged");
        const std::vector<std::string> operations{"acknowledged", "replayed"};
        if (cut) c.faults.arm(*cut, mode); else c.faults.reset();
        c.faults.retry = true;
        const bool acknowledged = succeeds([&] { writer.append(2, operations[1]); });
        const auto boundaries = c.faults.events.size();
        if (!cut) check(acknowledged && writer.current_tail().log_id != test::part("retry", 0), "did not retry in a successor");
        c.faults.reset();
        const auto recovered = ShardJournal::recover(c.replicas, test::manifest("retry"));
        prefix(recovered, operations, acknowledged ? 2 : 1, 2);
        // Recovery may adopt an uncertain write, but must never replay both
        // the abandoned physical suffix and its successor copy.
        ShardJournal successor(c.replicas, test::manifest("retry-next")); successor.prepare(test::manifest("retry"));
        prefix(successor.activate(), operations, recovered.last_lsn, recovered.last_lsn);
        successor.append(recovered.last_lsn + 1, "resumed");
        check(ShardJournal::tail(c.replicas, test::manifest("retry-next")).entries.back().data == "resumed", "cutover could not recover");
        return boundaries;
    });
}

void checkpoint_publication_boundary_matrix() {
    every_durability_boundary([](std::optional<std::size_t> cut, Cut mode) {
        Cluster c; ShardJournal writer(c.replicas, test::manifest("checkpoint")); writer.prepare(); writer.activate();
        const std::vector<std::string> operations{"first", "second"};
        writer.append(1, operations[0]); writer.append(2, operations[1]);
        if (cut) c.faults.arm(*cut, mode); else c.faults.reset();
        const bool acknowledged = succeeds([&] { writer.checkpoint(2, snapshot(operations, 2)); });
        const auto boundaries = c.faults.events.size();
        prefix(ShardJournal::tail(c.replicas, test::manifest("checkpoint")), operations, 2, 2);
        if (!acknowledged) unit::expect<Conflict>([&] { writer.heartbeat(); });
        c.faults.reset();
        ShardJournal successor(c.replicas, test::manifest("checkpoint-next")); successor.prepare(test::manifest("checkpoint"));
        const auto recovered = successor.activate();
        prefix(recovered, operations, 2, 2);
        check(!acknowledged || recovered.has_checkpoint, "acknowledged checkpoint disappeared after recovery");
        successor.append(3, "resumed");
        check(ShardJournal::tail(c.replicas, test::manifest("checkpoint-next")).last_lsn == 3, "checkpoint failure prevented fresh-generation writes");
        return boundaries;
    });
}

void rollover_publication_boundary_matrix() {
    every_durability_boundary([](std::optional<std::size_t> cut, Cut mode) {
        Cluster c; ShardJournal writer(c.replicas, test::manifest("roll"), 512); writer.prepare(); writer.activate();
        const std::vector<std::string> operations{std::string(300, 'a'), std::string(300, 'b')};
        writer.append(1, operations[0]);
        if (cut) c.faults.arm(*cut, mode); else c.faults.reset();
        const bool acknowledged = succeeds([&] { writer.append(2, operations[1]); });
        const auto boundaries = c.faults.events.size();
        prefix(ShardJournal::tail(c.replicas, test::manifest("roll")), operations, acknowledged ? 2 : 1, 2);
        if (!acknowledged) unit::expect<Conflict>([&] { writer.append(2, operations[1]); });
        c.faults.reset();
        ShardJournal successor(c.replicas, test::manifest("roll-next"), 512); successor.prepare(test::manifest("roll"));
        const auto recovered = successor.activate();
        prefix(recovered, operations, acknowledged ? 2 : 1, 2);
        successor.append(recovered.last_lsn + 1, "resumed");
        check(ShardJournal::tail(c.replicas, test::manifest("roll-next")).entries.back().data == "resumed", "rolled journal could not resume after fault");
        return boundaries;
    });
}

void activation_copy_and_ready_boundary_matrix() {
    every_durability_boundary([](std::optional<std::size_t> cut, Cut mode) {
        Cluster c; ShardJournal writer(c.replicas, test::manifest("parent")); writer.prepare(); writer.activate();
        const std::vector<std::string> operations{"first", "second", "third"};
        writer.append(1, operations[0]); writer.checkpoint(1, snapshot(operations, 1));
        writer.append(2, operations[1]); writer.append(3, operations[2]);
        ShardJournal candidate(c.replicas, test::manifest("candidate")); candidate.prepare(test::manifest("parent"));
        if (cut) c.faults.arm(*cut, mode); else c.faults.reset();
        const bool activated = succeeds([&] { prefix(candidate.activate(), operations, 3, 3); });
        const auto boundaries = c.faults.events.size();
        bool visible = false;
        try {
            prefix(ShardJournal::tail(c.replicas, test::manifest("candidate")), operations, 3, 3); visible = true;
        } catch (const ActivationPending&) {}
        check(!activated || visible, "successful activation did not publish its complete baseline");
        if (!activated) unit::expect<Conflict>([&] { candidate.append(4, "not-active"); });
        c.faults.reset();
        ShardJournal successor(c.replicas, test::manifest("successor")); successor.prepare(test::manifest("candidate"));
        prefix(successor.activate(), operations, 3, 3);
        successor.append(4, "resumed");
        check(ShardJournal::tail(c.replicas, test::manifest("successor")).last_lsn == 4, "interrupted activation lost the ability to make progress");
        return boundaries;
    });
}

void prepare_creation_and_header_boundary_matrix() {
    every_durability_boundary([](std::optional<std::size_t> cut, Cut mode) {
        Cluster c; ShardJournal candidate(c.replicas, test::manifest("prepared"));
        if (cut) c.faults.arm(*cut, mode); else c.faults.reset();
        const bool prepared = succeeds([&] { candidate.prepare(); });
        const auto boundaries = c.faults.events.size();
        // An unchosen/incomplete candidate must never appear as an activated
        // empty state machine, even if an empty file or a header exists.
        unit::expect<Error>([&] { ShardJournal::tail(c.replicas, test::manifest("prepared")); });
        if (!prepared) unit::expect<Conflict>([&] { candidate.prepare(); });
        c.faults.reset();
        if (prepared) {
            check(candidate.activate().last_lsn == 0, "freshly prepared generation recovered unexpected state");
            candidate.append(1, "first");
            check(ShardJournal::tail(c.replicas, test::manifest("prepared")).last_lsn == 1, "acknowledged prepare could not activate");
        } else {
            ShardJournal fresh(c.replicas, test::manifest("fresh")); fresh.prepare(); fresh.activate(); fresh.append(1, "first");
            check(ShardJournal::tail(c.replicas, test::manifest("fresh")).last_lsn == 1, "orphan candidate prevented a fresh election");
        }
        return boundaries;
    });
}

void interrupted_fencing_keeps_writes_acknowledged_before_complete_fence() {
    Cluster c; ShardJournal writer(c.replicas, test::manifest("fencing")); writer.prepare(); writer.activate(); writer.append(1, "before");
    // Two log replicas are sealed before recovery loses its readable quorum.
    // Until three logs are sealed, the old writer may still commit to the
    // remaining three; the next completed recovery must retain that write.
    c.faults.reset(); c.faults.read_failures = 0b00111; c.faults.read_suffix = "data";
    unit::expect<Unavailable>([&] { ShardJournal::recover(c.replicas, test::manifest("fencing")); });
    writer.append(2, "during-interrupted-fence");
    c.faults.reset();
    ShardJournal successor(c.replicas, test::manifest("fencing-next")); successor.prepare(test::manifest("fencing"));
    prefix(successor.activate(), {"before", "during-interrupted-fence"}, 2, 2);
    unit::expect<Unavailable>([&] { writer.append(3, "stale"); });
    successor.append(3, "new-primary");
    prefix(ShardJournal::tail(c.replicas, test::manifest("fencing-next")), {"before", "during-interrupted-fence", "new-primary"}, 3, 3);
}

void follower_read_failures_are_nonmutating_and_retriable() {
    Cluster c; ShardJournal writer(c.replicas, test::manifest("reads")); writer.prepare(); writer.activate();
    writer.append(1, "first"); writer.append(2, "second"); writer.heartbeat();
    for (const auto& suffix : {std::string{}, std::string("data")}) {
        for (const bool fail_heads : {false, true}) {
            if (fail_heads && !suffix.empty()) continue;
            c.faults.reset(); c.faults.read_suffix = suffix;
            if (fail_heads) c.faults.head_failures = 0b00011; else c.faults.read_failures = 0b00011;
            prefix(ShardJournal::tail(c.replicas, test::manifest("reads")), {"first", "second"}, 2, 2);
            check(c.faults.events.empty(), "read failure caused follower repair writes");
            if (fail_heads) c.faults.head_failures = 0b00111; else c.faults.read_failures = 0b00111;
            unit::expect<Unavailable>([&] { ShardJournal::tail(c.replicas, test::manifest("reads")); });
            check(c.faults.events.empty(), "failed tail mutated storage");
            c.faults.reset();
            prefix(ShardJournal::tail(c.replicas, test::manifest("reads")), {"first", "second"}, 2, 2);
        }
    }
    writer.append(3, "still-active");
    check(ShardJournal::tail(c.replicas, test::manifest("reads")).last_lsn == 3, "read failure poisoned the writer generation");
}

void lost_quorum_resumes_with_exactly_three_replicas() {
    Cluster c; ShardJournal writer(c.replicas, test::manifest("quorum")); writer.prepare(); writer.activate(); writer.append(1, "all-five");
    c.nodes[0]->offline = c.nodes[1]->offline = true;
    writer.append(2, "three-voters");
    prefix(ShardJournal::tail(c.replicas, test::manifest("quorum")), {"all-five", "three-voters"}, 2, 2);
    c.nodes[2]->offline = true;
    unit::expect<Unavailable>([&] { writer.append(3, "uncertain-two-voters"); });
    unit::expect<Unavailable>([&] { ShardJournal::tail(c.replicas, test::manifest("quorum")); });
    unit::expect<Conflict>([&] { writer.append(3, "retry-different-data"); });
    // Three returning/reachable replicas are sufficient; waiting for all five
    // would unnecessarily make this shard unavailable after two failures.
    c.nodes[2]->offline = false;
    ShardJournal successor(c.replicas, test::manifest("quorum-next")); successor.prepare(test::manifest("quorum"));
    prefix(successor.activate(), {"all-five", "three-voters", "uncertain-two-voters"}, 3, 3);
    successor.append(4, "after-recovery");
    prefix(ShardJournal::tail(c.replicas, test::manifest("quorum-next")),
           {"all-five", "three-voters", "uncertain-two-voters", "after-recovery"}, 4, 4);
}

void corrupt_payload_checkpoint_and_capacity_fail_closed() {
    for (const auto target : {"log", "checkpoint", "manifest", "capacity"}) {
        Cluster c; ShardJournal writer(c.replicas, test::manifest("corrupt")); writer.prepare(); writer.activate();
        writer.append(1, "first"); writer.checkpoint(1, snapshot({"first"}, 1)); writer.append(2, "second");
        if (std::string_view(target) == "capacity") ++c.nodes[0]->chunks.at(writer.current_tail().log_id).capacity;
        else {
            const std::string id = std::string_view(target) == "log" ? writer.current_tail().log_id :
                (std::string_view(target) == "checkpoint" ? test::part("corrupt", 2) : test::manifest("corrupt"));
            // All copies receive the same corrupt byte: prefix agreement alone
            // must not hide a failed per-record checksum.
            for (auto& node : c.nodes) node->chunks.at(id).data.back() ^= 1;
        }
        c.faults.reset();
        unit::expect<Corrupt>([&] { ShardJournal::tail(c.replicas, test::manifest("corrupt")); });
        check(c.faults.events.empty(), "corruption caused tail to rewrite metadata");
        unit::expect<Corrupt>([&] { ShardJournal::recover(c.replicas, test::manifest("corrupt")); });
    }
}
} // namespace

int main() {
    return unit::run({
        {"append_durability_boundaries", append_durability_boundary_matrix},
        {"failed_log_cutover_durability_boundaries", failed_log_cutover_durability_boundary_matrix},
        {"checkpoint_publication_boundaries", checkpoint_publication_boundary_matrix},
        {"rollover_publication_boundaries", rollover_publication_boundary_matrix},
        {"activation_copy_and_ready_boundaries", activation_copy_and_ready_boundary_matrix},
        {"prepare_creation_and_header_boundaries", prepare_creation_and_header_boundary_matrix},
        {"interrupted_fencing_acknowledged_writes", interrupted_fencing_keeps_writes_acknowledged_before_complete_fence},
        {"follower_read_failures", follower_read_failures_are_nonmutating_and_retriable},
        {"quorum_returns_with_three_replicas", lost_quorum_resumes_with_exactly_three_replicas},
        {"corruption_fails_closed", corrupt_payload_checkpoint_and_capacity_fail_closed}});
}
