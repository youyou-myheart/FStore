#include "support/chunk_ids.hpp"
#include "fha/fha_manifest.hpp"
#include "support/unit.hpp"

#include <array>
#include <map>
#include <mutex>
#include <thread>

using namespace chunkstore::fha;
using unit::check;
namespace {
class MemoryReplica final : public Replica {
public:
    bool offline = false, delay = false;
    unsigned started_async = 0, released_async = 0;
    std::string reject_writes;
    bool lose_ack = false, timed_out = false, landed = false;
    unsigned confirmations = 0;
    unsigned reject_kind = 0;
    unsigned writes = 0, creates = 0, heads = 0, reads = 0, offline_calls = 0;
    std::map<std::string, View> chunks;
    struct Delayed final : PendingWrite {
        MemoryReplica& replica; std::string id, data; std::uint64_t offset; bool seal;
        const std::thread::id owner = std::this_thread::get_id();
        Delayed(MemoryReplica& r, std::string name, std::uint64_t at, std::string_view bytes, bool end)
            : replica(r), id(std::move(name)), data(bytes), offset(at), seal(end) { ++replica.started_async; }
        ~Delayed() override { if (owner != std::this_thread::get_id()) std::terminate(); ++replica.released_async; }
        bool ready() const override { return !replica.delay; }
        CompletionSignal* signal = nullptr;
        bool probing = false;
        bool confirm_timeout() override {
            if (!replica.timed_out || probing) return false;
            probing = true;
            ++replica.confirmations; signal->notify();
            return true;
        }
        void finish() override {
            if (probing) {
                const auto& bytes = replica.chunks.at(id).data;
                if (bytes.size() != offset + data.size() || bytes.substr(offset) != data)
                    throw Unavailable("no matching durable suffix");
                return;
            }
            if (!replica.timed_out || replica.landed) replica.write(id, offset, data, seal);
            if (replica.timed_out) throw Unavailable("timed out");
        }
    };
    std::unique_ptr<PendingWrite> begin_write(const std::string& id, std::uint64_t offset, std::string_view data,
                                             bool seal, CompletionSignal& signal) override {
        if (delay || timed_out) {
            auto call = std::make_unique<Delayed>(*this, id, offset, data, seal);
            call->signal = &signal;
            return call;
        }
        write(id, offset, data, seal); return {};
    }
    void create(const std::string& id, std::uint64_t capacity) override {
        ++creates;
        if (offline) { ++offline_calls; throw Unavailable("offline"); }
        const auto [it, inserted] = chunks.try_emplace(id, View{capacity, false, {}});
        if (!inserted && it->second.capacity != capacity) throw Conflict("capacity mismatch");
    }
    View read(const std::string& id) override {
        ++reads;
        if (offline) { ++offline_calls; throw Unavailable("offline"); }
        const auto it = chunks.find(id);
        if (it == chunks.end()) throw NotFound("missing");
        return it->second;
    }
    Head head(const std::string& id) override {
        ++heads;
        if (offline) { ++offline_calls; throw Unavailable("offline"); }
        const auto it = chunks.find(id);
        if (it == chunks.end()) throw NotFound("missing");
        return {it->second.capacity, it->second.sealed, it->second.data.size()};
    }
    void write(const std::string& id, std::uint64_t offset, std::string_view data, bool seal = false) override {
        ++writes;
        if (offline) { ++offline_calls; throw Unavailable("offline"); }
        if ((reject_writes == "data" && test::journal_data(id)) || id == reject_writes) throw Unavailable("write failure");
        if (reject_kind && data.size() >= 5 && data.starts_with("FJM1") &&
            static_cast<unsigned char>(data[4]) == reject_kind) throw Unavailable("record failure");
        auto& value = chunks.at(id);
        if (offset < value.data.size() && data.size() <= value.data.size() - offset &&
            std::string_view(value.data).substr(offset, data.size()) == data && (!seal || value.sealed)) return;
        if (offset != value.data.size() || value.sealed) {
            if (value.sealed && seal && data.empty() && offset == value.data.size()) return;
            throw Conflict("CAS mismatch or sealed");
        }
        if (data.size() > value.capacity - value.data.size()) throw Conflict("capacity exceeded");
        value.data.append(data); value.sealed = seal;
        if (lose_ack) throw Unavailable("lost acknowledgement");
    }
};
struct Cluster {
    std::array<std::shared_ptr<MemoryReplica>, 5> nodes;
    std::vector<std::shared_ptr<Replica>> replicas;
    Cluster() { for (auto& node : nodes) { node = std::make_shared<MemoryReplica>(); replicas.push_back(node); } }
};

std::string control_record(unsigned kind, std::uint64_t lsn, std::string_view suffix = {}) {
    std::string bytes = "FJM1"; bytes.push_back(static_cast<char>(kind));
    const auto size = 8 + suffix.size();
    for (int shift = 24; shift >= 0; shift -= 8) bytes.push_back(static_cast<char>(size >> shift));
    for (int shift = 56; shift >= 0; shift -= 8) bytes.push_back(static_cast<char>(lsn >> shift));
    bytes.append(suffix);
    std::uint32_t checksum = ~0U;
    for (const unsigned char byte : bytes) {
        checksum ^= byte;
        for (int bit = 0; bit < 8; ++bit) checksum = (checksum >> 1) ^ (0xedb88320U & (0U - (checksum & 1U)));
    }
    checksum = ~checksum;
    for (int shift = 24; shift >= 0; shift -= 8) bytes.push_back(static_cast<char>(checksum >> shift));
    return bytes;
}
void internal_control_rollover_and_terminal_validation() {
    Cluster c; ShardJournal writer(c.replicas, test::manifest("control"), 2048); writer.prepare(); writer.activate();
    writer.append(1, std::string(1990, 'x')); // Leaves less than a control record.
    writer.checkpoint(1, "snapshot");
    check(writer.current_tail().log_sequence == 3 && writer.last_lsn() == 1, "checkpoint barrier did not roll LogChunk");
    writer.append(2, "tail"); writer.step_down();
    unit::expect<Conflict>([&] { writer.append(3, "bad"); });
    unit::expect<Conflict>([&] { writer.heartbeat(); });
    unit::expect<Conflict>([&] { writer.checkpoint(2, "bad"); });
    const auto result = ShardJournal::tail(c.replicas, test::manifest("control"));
    check(result.has_checkpoint && result.last_lsn == 2 && result.entries.size() == 1 && result.entries.front().data == "tail",
          "internal controls escaped into replay after rollover");
    ShardJournal successor(c.replicas, test::manifest("next"), 2048); successor.prepare(test::manifest("control")); successor.activate(); successor.append(3, "resumed");
    check(ShardJournal::tail(c.replicas, test::manifest("next")).last_lsn == 3, "StepDown incorrectly terminated the successor generation");
}
void malformed_internal_operations_fail_closed() {
    const std::vector<std::string> invalid{
        control_record(11, 2), control_record(12, 2), // Future control LSN.
        control_record(11, 1, "garbage"), control_record(12, 1, "garbage"),
        control_record(255, 1), // Unknown operations cannot be ignored.
        control_record(12, 1) + control_record(4, 2, "after step-down"),
        control_record(12, 1) + control_record(6, 1),
        control_record(12, 1) + control_record(11, 1),
    };
    for (const auto& bytes : invalid) {
        Cluster c; ShardJournal writer(c.replicas, test::manifest("invalid")); writer.prepare(); writer.activate(); writer.append(1, "user");
        for (const auto& node : c.nodes) node->chunks.at(test::part("invalid", 0)).data += bytes;
        unit::expect<Corrupt>([&] { ShardJournal::tail(c.replicas, test::manifest("invalid")); });
        unit::expect<Corrupt>([&] { ShardJournal::recover(c.replicas, test::manifest("invalid")); });
    }
}

void parallel_quorum_orders_slow_lanes_and_bounds_backlog() {
    Cluster c;
    {
        ShardJournal writer(c.replicas, test::manifest("parallel")); writer.prepare(); writer.activate();
        c.nodes[0]->delay = c.nodes[1]->delay = true;
        for (unsigned i = 1; i <= 120; ++i) writer.append(i, "entry-" + std::to_string(i));
        check(writer.last_lsn() == 120 && c.nodes[0]->started_async == 16 && c.nodes[1]->started_async == 16,
              "slow positions exceeded their window or stalled a healthy quorum");
        c.nodes[0]->delay = c.nodes[1]->delay = false; writer.heartbeat();
        check(c.nodes[0]->started_async == c.nodes[0]->released_async,
              "completed late requests were not reclaimed by owner");
        check(c.nodes[0]->chunks.at(test::part("parallel", 0)).data.size() < c.nodes[2]->chunks.at(test::part("parallel", 0)).data.size(),
              "excluded position unexpectedly resumed writes in the same Chunk");
    }
    for (const auto& node : c.nodes) check(node->started_async == node->released_async, "late requests leaked owner memory");
}

void journal_quorum_error_retains_failed_positions() {
    Cluster c;
    ShardJournal writer(c.replicas, test::manifest("diagnostics")); writer.prepare(); writer.activate();
    writer.append(1, "committed");
    c.nodes[0]->offline = true;
    writer.append(2, "four-positions");
    c.nodes[1]->reject_writes = test::part("diagnostics", 0);
    writer.append(3, "three-positions");
    c.nodes[2]->offline = true;
    const auto error = unit::expect<Unavailable>([&] { writer.append(4, "unconfirmed"); });
    const std::string message = error.what();
    check(message.find("chunk=" + test::part("diagnostics") + " offset=") != std::string::npos &&
          message.find("replica[0]=offline") != std::string::npos &&
          message.find("replica[1]=write failure") != std::string::npos &&
          message.find("replica[2]=offline") != std::string::npos,
          "quorum failure lost the Chunk, offset, or earlier retired-position reasons");
    check(writer.last_lsn() == 3, "diagnostics changed quorum acknowledgement semantics");

    Cluster unavailable;
    for (unsigned i = 0; i < 3; ++i) unavailable.nodes[i]->offline = true;
    ShardJournal candidate(unavailable.replicas, test::manifest("create-diagnostics"));
    const auto create = unit::expect<Unavailable>([&] { candidate.prepare(); });
    check(std::string_view(create.what()).find("replica[2]=offline") != std::string_view::npos,
          "create quorum error omitted the failing positions");
}

void checkpoint_and_takeover() {
    Cluster c; ShardJournal first(c.replicas, test::manifest("first")); first.prepare();
    check(first.activate().last_lsn == 0, "initial state is not empty");
    first.append(1, "a"); first.append(2, "b"); first.checkpoint(2, "ab"); first.append(3, "c");
    ShardJournal second(c.replicas, test::manifest("second")); second.prepare(test::manifest("first"));
    const auto recovery = second.activate();
    check(recovery.has_checkpoint && recovery.checkpoint_lsn == 2 && recovery.checkpoint_data == "ab" &&
          recovery.entries.size() == 1 && recovery.entries[0].lsn == 3 && recovery.entries[0].data == "c" && recovery.last_lsn == 3,
          "checkpoint or replay suffix was lost");
    unit::expect<Unavailable>([&] { first.append(4, "old leader"); });
    second.append(4, "d");
    const auto all = ShardJournal::recover(c.replicas, test::manifest("second"));
    check(all.last_lsn == 4 && all.entries.size() == 2 && all.entries.back().data == "d", "new generation did not extend recovered history");
}

void healthy_rotation_never_reads_old_data() {
    Cluster c; ShardJournal writer(c.replicas, test::manifest("fast-roll"), 2048); writer.prepare(); writer.activate();
    writer.append(1, std::string(1800, 'x'));
    std::array<unsigned, 5> before;
    for (unsigned i = 0; i < 5; ++i) before[i] = c.nodes[i]->reads;
    writer.append(2, std::string(300, 'y'));
    check(writer.current_tail().log_sequence == 2, "rotation did not create successor log");
    for (unsigned i = 0; i < 5; ++i) {
        check(c.nodes[i]->reads == before[i], "normal rotation fetched old log contents");
        check(c.nodes[i]->chunks.at(test::part("fast-roll", 0)).sealed, "normal rotation did not fence old log");
    }
    const auto result = ShardJournal::recover(c.replicas, test::manifest("fast-roll"));
    check(result.last_lsn == 2 && result.entries.size() == 2 && result.entries[0].data == std::string(1800, 'x'),
          "fast rotation lost acknowledged history");
}

void quorum_intersection_keeps_committed_prefix() {
    Cluster c;
    c.nodes[0]->offline = true; c.nodes[2]->offline = true;
    ShardJournal first(c.replicas, test::manifest("intersection")); first.prepare(); first.activate(); first.append(1, "committed");
    c.nodes[0]->offline = false; c.nodes[2]->offline = false;
    c.nodes[1]->offline = true; c.nodes[3]->offline = true;
    // Only node 4 belongs to both the old write quorum and new recovery quorum.
    const auto recovery = ShardJournal::recover(c.replicas, test::manifest("intersection"));
    check(recovery.last_lsn == 1 && recovery.entries.front().data == "committed", "read quorum discarded a committed tail");
    check(c.nodes[0]->chunks.at(test::manifest("intersection")).sealed && c.nodes[2]->chunks.at(test::part("intersection", 0)).sealed,
          "missing copies did not participate in durable fencing");
}

void interrupted_takeover_and_late_activation() {
    Cluster c; ShardJournal first(c.replicas, test::manifest("base")); first.prepare(); first.activate(); first.append(1, "keep");
    ShardJournal interrupted(c.replicas, test::manifest("interrupted")); interrupted.prepare(test::manifest("base"));
    // Root publication followed by a crash before activate().
    ShardJournal successor(c.replicas, test::manifest("successor")); successor.prepare(test::manifest("interrupted"));
    const auto recovery = successor.activate();
    check(recovery.last_lsn == 1 && recovery.entries.front().data == "keep", "uninitialized generation lost its parent history");
    unit::expect<Unavailable>([&] { interrupted.activate(); });
    successor.append(2, test::manifest("next"));
}

void uncertain_write_is_adopted_and_generation_poisoned() {
    Cluster c; ShardJournal first(c.replicas, test::manifest("uncertain")); first.prepare(); first.activate();
    c.nodes[0]->lose_ack = true; c.nodes[1]->lose_ack = true; c.nodes[2]->lose_ack = true;
    unit::expect<Unavailable>([&] { first.append(1, "may-have-committed"); });
    unit::expect<Conflict>([&] { first.append(1, "different-value"); });
    for (auto& node : c.nodes) node->lose_ack = false;
    const auto result = ShardJournal::recover(c.replicas, test::manifest("uncertain"));
    check(result.last_lsn == 1 && result.entries.front().data == "may-have-committed", "uncertain durable suffix was dropped");
}

void checkpoint_publish_order_and_bounds() {
    Cluster c; ShardJournal first(c.replicas, test::manifest("checkpoint")); first.prepare(); first.activate(); first.append(1, "a");
    unit::expect<Conflict>([&] { first.checkpoint(2, "future"); });
    for (unsigned i = 0; i < 3; ++i) c.nodes[i]->reject_writes = test::part("checkpoint", 2);
    unit::expect<Unavailable>([&] { first.checkpoint(1, "snapshot"); });
    for (auto& node : c.nodes) node->reject_writes.clear();
    const auto recovery = ShardJournal::recover(c.replicas, test::manifest("checkpoint"));
    check(!recovery.has_checkpoint && recovery.last_lsn == 1 && recovery.entries.front().data == "a",
          "manifest referenced a checkpoint before its quorum durability");
}

void rollover_and_unavailable_majority() {
    Cluster c; ShardJournal first(c.replicas, test::manifest("roll"), 512); first.prepare(); first.activate();
    for (unsigned i = 1; i <= 4; ++i) first.append(i, std::string(100, static_cast<char>('a' + i)));
    check(c.nodes[0]->chunks.contains(test::part("roll", 1)), "LogChunk did not roll at capacity");
    c.nodes[0]->offline = c.nodes[1]->offline = c.nodes[2]->offline = true;
    unit::expect<Unavailable>([&] { ShardJournal::recover(c.replicas, test::manifest("roll")); });
    c.nodes[0]->offline = false;
    const auto result = ShardJournal::recover(c.replicas, test::manifest("roll"));
    check(result.last_lsn == 4 && result.entries.size() == 4, "rollover recovery lost entries");
}

void divergent_prefixes_fail_closed() {
    Cluster c; ShardJournal first(c.replicas, test::manifest("corruption")); first.prepare(); first.activate(); first.append(1, "valid");
    c.nodes[0]->chunks.at(test::part("corruption", 0)).data.back() ^= 1;
    unit::expect<Corrupt>([&] { ShardJournal::recover(c.replicas, test::manifest("corruption")); });
}

void heartbeat_timeout_requires_three_durable_positions() {
    for (unsigned durable : {2u, 3u}) {
        Cluster c; ShardJournal log(c.replicas, test::manifest("confirm"));
        log.prepare(); log.activate();
        const auto before = log.current_tail();
        for (unsigned i = 0; i < 5; ++i) {
            c.nodes[i]->timed_out = true;
            c.nodes[i]->landed = i < durable;
        }
        if (durable == 2) {
            unit::expect<Unavailable>([&] { log.heartbeat(); });
            unit::expect<Conflict>([&] { log.heartbeat(); });
        } else {
            log.heartbeat();
            check(log.current_tail().length == before.length + 45, "heartbeat not confirmed once");
            for (auto& node : c.nodes) node->timed_out = false;
            log.append(1, "after");
            check(log.last_lsn() == 1, "heartbeat consumed a business LSN");
        }
        for (auto& node : c.nodes) check(node->confirmations == 1, "unexpected probe count");
    }
}

void heartbeat_preserves_business_lsn_and_replay() {
    Cluster c; ShardJournal first(c.replicas, test::manifest("heartbeat")); first.prepare();
    const auto prepared = ShardJournal::observe_tail(c.replicas, test::manifest("heartbeat"));
    check(prepared.log_id.empty() && prepared.log_sequence == 0 && prepared.length == 0 && !prepared.sealed,
          "prepared Manifest observation was not empty");
    first.activate(); first.heartbeat(); first.heartbeat();
    check(first.last_lsn() == 0, "heartbeat incremented business LSN");
    first.append(1, "business"); first.heartbeat(); first.checkpoint(1, test::manifest("checkpoint")); first.heartbeat(); first.append(2, "tail");
    const auto recovery = ShardJournal::recover(c.replicas, test::manifest("heartbeat"));
    check(recovery.last_lsn == 2 && recovery.checkpoint_lsn == 1 && recovery.entries.size() == 1 &&
          recovery.entries.front().lsn == 2 && recovery.entries.front().data == "tail",
          "heartbeat was replayed as business data or broke checkpoint coverage");
}

void observer_requires_quorum_progress_and_never_writes() {
    Cluster c; ShardJournal first(c.replicas, test::manifest("observe")); first.prepare(); first.activate();
    c.nodes[3]->offline = c.nodes[4]->offline = true;
    first.heartbeat();
    c.nodes[0]->offline = c.nodes[1]->offline = true;
    c.nodes[3]->offline = c.nodes[4]->offline = false;
    std::array<unsigned, 5> before_writes{}, before_creates{};
    for (unsigned i = 0; i < 5; ++i) { before_writes[i] = c.nodes[i]->writes; before_creates[i] = c.nodes[i]->creates; }
    auto tail = ShardJournal::observe_tail(c.replicas, test::manifest("observe"));
    check(tail.log_id == test::part("observe", 0) && tail.log_sequence == 1 && tail.length == 0 && !tail.sealed,
          "single advanced replica renewed heartbeat");
    c.nodes[0]->offline = false;
    check(ShardJournal::observe_tail(c.replicas, test::manifest("observe")).length == 0, "two advanced replicas renewed heartbeat");
    c.nodes[1]->offline = false;
    tail = ShardJournal::observe_tail(c.replicas, test::manifest("observe"));
    check(tail.length == 45, "quorum heartbeat length was not observed");
    for (unsigned i = 0; i < 5; ++i) {
        check(c.nodes[i]->writes == before_writes[i] && c.nodes[i]->creates == before_creates[i], "standby observer mutated storage");
        check(c.nodes[i]->heads != 0, "standby did not use head-only log observation");
    }
    c.nodes[0]->offline = c.nodes[1]->offline = c.nodes[2]->offline = true;
    unit::expect<Unavailable>([&] { ShardJournal::observe_tail(c.replicas, test::manifest("observe")); });
}

void heartbeat_rollover_identity_and_sealed_observation() {
    Cluster c; ShardJournal first(c.replicas, test::manifest("hbroll"), 272); first.prepare(); first.activate();
    for (unsigned i = 0; i < 6; ++i) first.heartbeat();
    const auto before = ShardJournal::observe_tail(c.replicas, test::manifest("hbroll"));
    const auto cached_before = first.current_tail();
    check(cached_before.log_id == before.log_id && cached_before.log_sequence == before.log_sequence &&
          cached_before.length == before.length && !cached_before.sealed, "cached heartbeat progress disagrees with quorum tail");
    first.heartbeat();
    const auto after = ShardJournal::observe_tail(c.replicas, test::manifest("hbroll"));
    const auto cached_after = first.current_tail();
    check(cached_after.log_id == after.log_id && cached_after.log_sequence == after.log_sequence &&
          cached_after.length == after.length && !cached_after.sealed, "cached rollover progress disagrees with quorum tail");
    check(before.log_sequence == 1 && before.length == 270 && after.log_sequence == 2 && after.length == 45 &&
          before.log_id != after.log_id && first.last_lsn() == 0, "heartbeat rollover lost ordinal or changed LSN");
    for (unsigned i = 0; i < 3; ++i) c.nodes[i]->chunks.at(test::part("hbroll", 1)).sealed = true;
    check(ShardJournal::observe_tail(c.replicas, test::manifest("hbroll")).sealed, "sealed log quorum was not observed");
    const auto recovery = ShardJournal::recover(c.replicas, test::manifest("hbroll"));
    check(recovery.last_lsn == 0 && recovery.entries.empty(), "heartbeat-only rolled logs became business operations");
    check(ShardJournal::observe_tail(c.replicas, test::manifest("hbroll")).sealed, "sealed Manifest quorum was not observed");
    unit::expect<Unavailable>([&] { first.heartbeat(); });
    unit::expect<Conflict>([&] { first.heartbeat(); });
    unit::expect<Conflict>([&] { first.current_tail(); });
}

void recovery_probes_failed_voters_once_per_operation() {
    Cluster c;
    std::string parent;
    for (unsigned generation = 1; generation <= 5; ++generation) {
        const auto id = test::manifest("generation" + std::to_string(generation));
        ShardJournal journal(c.replicas, id);
        journal.prepare(parent); journal.activate(); journal.append(generation, "entry");
        parent = id;
    }
    c.nodes[1]->offline = c.nodes[3]->offline = true;
    const auto before1 = c.nodes[1]->offline_calls, before3 = c.nodes[3]->offline_calls;
    const auto recovery = ShardJournal::recover(c.replicas, parent);
    check(recovery.last_lsn == 5 && recovery.entries.size() == 5, "reachable recovery lost ancestor entries");
    check(c.nodes[1]->offline_calls == before1 + 1 && c.nodes[3]->offline_calls == before3 + 1,
          "ancestor recovery repeatedly contacted failed voters");
    // The negative reachability result must not leak into the next operation.
    c.nodes[1]->offline = c.nodes[3]->offline = false;
    c.nodes[0]->offline = c.nodes[2]->offline = true;
    check(ShardJournal::recover(c.replicas, parent).last_lsn == 5, "recovery retained a stale unavailable-voter cache");
    c.nodes[4]->offline = true;
    unit::expect<Unavailable>([&] { ShardJournal::recover(c.replicas, parent); });
}

void follower_tail_checkpoint_rollover_is_read_only() {
    Cluster c; ShardJournal journal(c.replicas, test::manifest("tail-roll"), 1024); journal.prepare();
    unit::expect<Unavailable>([&] { ShardJournal::tail(c.replicas, test::manifest("tail-roll")); });
    journal.activate();
    for (unsigned lsn = 1; lsn <= 5; ++lsn) journal.append(lsn, std::string(400, 'a' + lsn));
    journal.checkpoint(5, "snapshot-five");
    for (unsigned lsn = 6; lsn <= 8; ++lsn) journal.append(lsn, std::string(400, 'a' + lsn));
    journal.heartbeat();
    std::array<unsigned, 5> writes{}, creates{};
    for (unsigned i = 0; i < 5; ++i) { writes[i] = c.nodes[i]->writes; creates[i] = c.nodes[i]->creates; }
    Tail progress;
    const auto result = ShardJournal::tail(c.replicas, test::manifest("tail-roll"), &progress);
    check(result.has_checkpoint && result.checkpoint_lsn == 5 && result.checkpoint_data == "snapshot-five" &&
          result.last_lsn == 8 && result.entries.size() == 3 && result.entries.front().lsn == 6 &&
          result.entries.back().data == std::string(400, 'i'), "tail lost checkpoint or rolled suffix");
    const auto current = journal.current_tail();
    check(progress.log_id == current.log_id && progress.log_sequence == current.log_sequence &&
          progress.length == current.length && !progress.sealed, "tail did not reuse quorum progress");
    for (unsigned i = 0; i < 5; ++i) check(writes[i] == c.nodes[i]->writes && creates[i] == c.nodes[i]->creates,
        "follower tail mutated metadata");
    journal.append(9, "still writable");
}

void follower_does_not_apply_bare_minority_entry() {
    Cluster c; ShardJournal journal(c.replicas, test::manifest("minority")); journal.prepare(); journal.activate();
    for (unsigned i = 1; i < 5; ++i) c.nodes[i]->reject_writes = "data";
    unit::expect<Unavailable>([&] { journal.append(1, test::manifest("uncertain")); });
    const auto result = ShardJournal::tail(c.replicas, test::manifest("minority"));
    check(result.last_lsn == 0 && result.entries.empty(), "follower applied an unconfirmed minority suffix");
    for (auto& node : c.nodes) node->reject_writes.clear();
    ShardJournal successor(c.replicas, test::manifest("adopted")); successor.prepare(test::manifest("minority"));
    check(successor.activate().last_lsn == 1, "takeover did not adopt visible uncertain entry");
    c.nodes[0]->offline = c.nodes[1]->offline = true;
    const auto copied = ShardJournal::tail(c.replicas, test::manifest("adopted"));
    check(copied.last_lsn == 1 && copied.entries.front().data == test::manifest("uncertain"),
          "adopted one-copy suffix was not made quorum durable");
}

void follower_tail_survives_changed_read_quorum() {
    Cluster c;
    c.nodes[0]->offline = c.nodes[1]->offline = true;
    ShardJournal first(c.replicas, test::manifest("old-quorum")); first.prepare(); first.activate();
    first.append(1, "one"); first.checkpoint(1, "snapshot"); first.append(2, "two");
    ShardJournal second(c.replicas, test::manifest("new-quorum")); second.prepare(test::manifest("old-quorum")); second.activate();
    c.nodes[0]->offline = c.nodes[1]->offline = false;
    c.nodes[2]->offline = c.nodes[3]->offline = true;
    // Only node 4 has the committed Manifest/checkpoint/copied log. Ready and
    // Activation certify the baseline even with just one intersecting copy.
    auto result = ShardJournal::tail(c.replicas, test::manifest("new-quorum"));
    check(result.checkpoint_lsn == 1 && result.checkpoint_data == "snapshot" && result.last_lsn == 2 &&
          result.entries.size() == 1 && result.entries.front().data == "two", "changed quorum lost committed baseline");
    // Returned positions are excluded for the old Chunk. With only one of its
    // write set reachable, the old writer must stop and a new generation fence
    // and materialize the committed baseline on the new reachable quorum.
    unit::expect<Unavailable>([&] { second.heartbeat(); });
    ShardJournal third(c.replicas, test::manifest("resumed-quorum")); third.prepare(test::manifest("new-quorum"));
    check(third.activate().last_lsn == 2, "changed quorum takeover lost committed data");
    third.heartbeat();
    Tail progress;
    result = ShardJournal::tail(c.replicas, test::manifest("resumed-quorum"), &progress);
    check(result.last_lsn == 2 && progress.length == third.current_tail().length && progress.log_sequence == 1,
          "new generation did not restore quorum progress");
}

void hidden_parent_minority_suffix_never_resurrects() {
    Cluster c; ShardJournal first(c.replicas, test::manifest("hidden-parent")); first.prepare(); first.activate(); first.append(1, "keep");
    for (unsigned i = 1; i < 5; ++i) c.nodes[i]->reject_writes = "data";
    unit::expect<Unavailable>([&] { first.append(2, "abandoned"); });
    for (auto& node : c.nodes) node->reject_writes.clear();
    c.nodes[0]->offline = true;
    ShardJournal second(c.replicas, test::manifest("stable-child")); second.prepare(test::manifest("hidden-parent"));
    check(second.activate().last_lsn == 1, "hidden suffix unexpectedly selected");
    second.append(2, "replacement");
    c.nodes[0]->offline = false;
    auto result = ShardJournal::tail(c.replicas, test::manifest("stable-child"));
    check(result.last_lsn == 2 && result.entries.back().data == "replacement", "follower resurrected excluded ancestor suffix");
    ShardJournal third(c.replicas, test::manifest("stable-grandchild")); third.prepare(test::manifest("stable-child"));
    result = third.activate();
    check(result.last_lsn == 2 && result.entries.back().data == "replacement", "later election resurrected excluded ancestor suffix");
}

void follower_uses_heartbeat_commit_certificate() {
    Cluster c; ShardJournal journal(c.replicas, test::manifest("proof")); journal.prepare(); journal.activate();
    c.nodes[3]->offline = c.nodes[4]->offline = true;
    journal.append(1, "committed");
    c.nodes[0]->offline = c.nodes[1]->offline = true;
    c.nodes[3]->offline = c.nodes[4]->offline = false;
    check(ShardJournal::tail(c.replicas, test::manifest("proof")).last_lsn == 0, "uncertified one-copy entry was exposed");
    c.nodes[3]->reject_writes = c.nodes[4]->reject_writes = "data";
    unit::expect<Unavailable>([&] { journal.heartbeat(); });
    const auto result = ShardJournal::tail(c.replicas, test::manifest("proof"));
    check(result.last_lsn == 1 && result.entries.front().data == "committed",
          "durable heartbeat did not certify preceding quorum commit");
}

void activation_failure_never_publishes_partial_baseline() {
    Cluster c; ShardJournal first(c.replicas, test::manifest("base-copy")); first.prepare(); first.activate(); first.append(1, "keep");
    ShardJournal interrupted(c.replicas, test::manifest("copying")); interrupted.prepare(test::manifest("base-copy"));
    for (unsigned i = 0; i < 3; ++i) c.nodes[i]->reject_kind = 8; // Activation
    unit::expect<Unavailable>([&] { interrupted.activate(); });
    unit::expect<Unavailable>([&] { ShardJournal::tail(c.replicas, test::manifest("copying")); });
    for (auto& node : c.nodes) node->reject_kind = 0;
    ShardJournal successor(c.replicas, test::manifest("copy-successor")); successor.prepare(test::manifest("copying"));
    check(successor.activate().last_lsn == 1, "incomplete activation lost recovered history");
    check(ShardJournal::tail(c.replicas, test::manifest("copy-successor")).entries.front().data == "keep", "successor did not expose stable copied state");
}

void tail_requires_quorum_and_bounds_dead_voter_probes() {
    Cluster c; ShardJournal journal(c.replicas, test::manifest("probe-tail"), 1024); journal.prepare(); journal.activate();
    for (unsigned i = 1; i <= 10; ++i) journal.append(i, std::string(200, 'x'));
    c.nodes[0]->offline = c.nodes[1]->offline = true;
    const auto before0 = c.nodes[0]->offline_calls, before1 = c.nodes[1]->offline_calls;
    check(ShardJournal::tail(c.replicas, test::manifest("probe-tail")).last_lsn == 10, "tail lost quorum history");
    check(c.nodes[0]->offline_calls == before0 + 1 && c.nodes[1]->offline_calls == before1 + 1,
          "tail multiplied failed-voter probes by log count");
    c.nodes[2]->offline = true;
    unit::expect<Unavailable>([&] { ShardJournal::tail(c.replicas, test::manifest("probe-tail")); });
}


void activation_probes_dead_voters_once_and_restores_membership() {
    Cluster c; ShardJournal first(c.replicas, test::manifest("copy-probe-base"), 4096); first.prepare(); first.activate();
    first.append(1, "one"); first.checkpoint(1, "snapshot");
    for (unsigned lsn = 2; lsn <= 14; ++lsn) first.append(lsn, std::string(2000, 'a'));
    ShardJournal second(c.replicas, test::manifest("copy-probe-next"), 4096); second.prepare(test::manifest("copy-probe-base"));
    c.nodes[0]->offline = c.nodes[1]->offline = true;
    const auto before0 = c.nodes[0]->offline_calls, before1 = c.nodes[1]->offline_calls;
    const auto recovery = second.activate();
    check(recovery.last_lsn == 14 && recovery.checkpoint_lsn == 1 && recovery.entries.size() == 13,
          "activation did not copy checkpoint and rolled suffix");
    check(c.nodes[0]->offline_calls == before0 + 1 && c.nodes[1]->offline_calls == before1 + 1,
          "activation repeated dead-voter timeouts for copied records");
    c.nodes[0]->offline = c.nodes[1]->offline = false;
    c.nodes[2]->offline = c.nodes[3]->offline = true;
    unit::expect<Unavailable>([&] { second.heartbeat(); });
    ShardJournal third(c.replicas, test::manifest("copy-probe-final"), 4096); third.prepare(test::manifest("copy-probe-next"));
    check(third.activate().last_lsn == 14, "new generation lost materialized baseline");
    third.append(15, "new-quorum");
    check(ShardJournal::tail(c.replicas, test::manifest("copy-probe-final")).last_lsn == 15,
          "failed positions leaked into newly created Chunks");
}

}

int main() {
    return unit::run({{"journal quorum failure diagnostics", journal_quorum_error_retains_failed_positions},
        {"parallel quorum and bounded ordered slow lanes", parallel_quorum_orders_slow_lanes_and_bounds_backlog},{"internal_control_rollover_and_terminal_validation", internal_control_rollover_and_terminal_validation},
        {"malformed_internal_operations_fail_closed", malformed_internal_operations_fail_closed},
        {"checkpoint_and_takeover", checkpoint_and_takeover},

        {"normal rotation uses metadata only", healthy_rotation_never_reads_old_data},
        {"quorum_intersection", quorum_intersection_keeps_committed_prefix},
        {"interrupted_takeover", interrupted_takeover_and_late_activation},
        {"uncertain_write", uncertain_write_is_adopted_and_generation_poisoned},
        {"checkpoint_publish_order", checkpoint_publish_order_and_bounds},
        {"rollover_and_unavailable_majority", rollover_and_unavailable_majority},
        {"divergent_prefixes", divergent_prefixes_fail_closed},
        {"heartbeat timeout requires three durable positions", heartbeat_timeout_requires_three_durable_positions},
        {"heartbeat_lsn_and_replay", heartbeat_preserves_business_lsn_and_replay},
        {"observer_quorum_and_no_writes", observer_requires_quorum_progress_and_never_writes},
        {"heartbeat_rollover_and_seal", heartbeat_rollover_identity_and_sealed_observation},
        {"recovery_probe_bound", recovery_probes_failed_voters_once_per_operation},
        {"tail_checkpoint_rollover_read_only", follower_tail_checkpoint_rollover_is_read_only},
        {"tail_rejects_minority", follower_does_not_apply_bare_minority_entry},
        {"tail_changed_quorum", follower_tail_survives_changed_read_quorum},
        {"ancestor_suffix_cannot_resurrect", hidden_parent_minority_suffix_never_resurrects},
        {"tail_heartbeat_certificate", follower_uses_heartbeat_commit_certificate},
        {"activation_partial_baseline", activation_failure_never_publishes_partial_baseline},
        {"tail_probe_bound", tail_requires_quorum_and_bounds_dead_voter_probes},
        {"activation_probe_bound", activation_probes_dead_voters_once_and_restores_membership}});
}
