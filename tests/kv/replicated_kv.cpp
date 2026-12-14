#include "support/chunk_ids.hpp"
#include "support/lease_clock.hpp"
#include "kv/replicated_kv.hpp"
#include "fha/fha_instance.hpp"
#include "support/unit.hpp"

#include <array>
#include <atomic>
#include <filesystem>
#include <unistd.h>

namespace kv = chunkstore::kv;
namespace fha = chunkstore::fha;
using unit::check;
namespace {
constexpr kv::ReadOptions local{kv::ReadConsistency::Local};
struct Directory {
    std::filesystem::path path;
    Directory() {
        char pattern[] = "/tmp/fstore-replicated-kv-XXXXXX";
        if (!::mkdtemp(pattern)) throw std::runtime_error("mkdtemp failed");
        path = pattern;
    }
    ~Directory() { std::error_code ignored; std::filesystem::remove_all(path, ignored); }
};
class Voter final : public fha::Replica {
public:
    explicit Voter(const std::filesystem::path& path) : file(path) {}
    bool online = true, lose_reply = false;
    unsigned writes = 0, reads = 0;
    std::function<void()> after_write;
    void create(const std::string& id, std::uint64_t capacity) override { available(); file.create(id, capacity); }
    fha::View read(const std::string& id) override { available(); ++reads; return file.read(id); }
    fha::Head head(const std::string& id) override { available(); ++reads; return file.head(id); }
    void write(const std::string& id, std::uint64_t offset, std::string_view data, bool seal) override {
        available(); file.write(id, offset, data, seal); ++writes;
        if (after_write) after_write();
        if (lose_reply && !seal && test::journal_data(id)) throw fha::Unavailable("lost durable reply");
    }
private:
    fha::FileReplica file;
    void available() const { if (!online) throw fha::Unavailable("offline voter"); }
};
struct Fixture {
    test::LeaseClock clock;
    Directory directory;
    std::array<std::shared_ptr<Voter>, 5> voters;
    std::vector<std::shared_ptr<fha::Replica>> replicas;
    std::unique_ptr<fha::Instance> shard;
    std::unique_ptr<kv::DB> db;
    Fixture() {
        for (unsigned i = 0; i < voters.size(); ++i) {
            voters[i] = std::make_shared<Voter>(directory.path / std::to_string(i));
            replicas.push_back(voters[i]);
        }
        shard = peer("primary"); shard->bootstrap(); shard->campaign();
        db = std::make_unique<kv::DB>(*shard);
    }
    std::unique_ptr<fha::Instance> peer(const std::string& name) {
        return std::make_unique<fha::Instance>(replicas, chunkstore::metaspace::root(1), name, fha::max_chunk_bytes, std::make_unique<fha::KvFsm>(), &clock);
    }
    unsigned reads() const { unsigned count = 0; for (const auto& voter : voters) count += voter->reads; return count; }
    unsigned writes() const { unsigned count = 0; for (const auto& voter : voters) count += voter->writes; return count; }
};

void put_get_binary_and_local_lease_checks() {
    Fixture f;
    const std::string key("k\0\xff", 3), value("v\0\xff", 3);
    check(f.db->Put(key, value) == 1 && f.db->Put("", "") == 2, "Put LSN incorrect");
    auto writes = f.writes(); const auto reads = f.reads();
    check(f.db->Get(key, local) == value && f.db->Get("", local) == "" && !f.db->Get("missing", local),
          "binary or missing values confused");
    check(f.writes() == writes, "Local reads wrote to voters");
    check(f.db->Get(key) == value && f.writes() == writes, "lease Get performed quorum writes");
    writes = f.writes(); f.db->ReadBarrier();
    check(f.writes() == writes, "compatibility barrier wrote a log");
    writes = f.writes();
    check(f.db->Get(key, local) == value && f.db->Get("", local) == "" && f.writes() == writes,
          "multiple reads after barrier added extra quorum writes");
    check(f.reads() == reads, "lease Get performed remote reads");
    check(f.db->GetState().last_applied == 2, "read barriers consumed business LSNs");
}

void ordered_batch_delete_and_reuse() {
    Fixture f; f.db->Put("old", "value");
    kv::WriteBatch batch;
    batch.Delete("old"); batch.Put("same", "first"); batch.Delete("same"); batch.Put("same", "last");
    batch.Put("gone", "temporary"); batch.Delete("gone"); batch.Delete("missing");
    check(batch.Count() == 7 && batch.Contains("old") && !batch.Contains("absent"), "batch accounting incorrect");
    check(f.db->Write(batch) == 2, "batch used multiple LSNs");
    check(!f.db->Get("old", local) && !f.db->Get("gone", local) && f.db->Get("same", local) == "last",
          "batch lost ordering or atomic deletes");
    check(f.db->Delete("missing") == 3 && f.db->Delete("same") == 4 && !f.db->Get("same"), "Delete semantics incorrect");
    batch.Clear(); check(batch.Empty(), "Clear retained operations");
    batch.Put("reused", "new"); check(f.db->Write(batch) == 5 && f.db->Get("reused") == "new", "batch reuse failed");
}

void paginated_scan_consistency_and_binary_keys() {
    Fixture f; kv::WriteBatch batch;
    const std::string first("a\0", 2), second("a\xff", 2);
    batch.Put("", "empty"); batch.Put(first, "one"); batch.Put(second, "two"); batch.Put("b", "end");
    f.db->Write(batch);
    auto writes = f.writes();
    const auto page = f.db->Scan("a", std::nullopt, 1);
    check(page == std::vector<kv::Entry>{{first, "one"}} && f.writes() == writes, "lease Scan wrote a log or sorted incorrectly");
    writes = f.writes();
    check(f.db->Scan("a", page.back().key, 1, local) == std::vector<kv::Entry>{{second, "two"}}, "exclusive scan cursor incorrect");
    check(f.db->Scan("a", second, 1, local).empty() && f.writes() == writes, "Local scan wrote or escaped prefix");
    check(f.db->Scan("", std::string_view{}, 100, local).size() == 3, "empty key cursor restarted scan");
}

void follower_checkpoint_takeover_and_stale_primary_fencing() {
    Fixture f; f.db->Put("removed", "old");
    kv::WriteBatch batch; batch.Delete("removed"); batch.Put("snapshot", "value"); f.db->Write(batch);
    f.db->Checkpoint(); f.db->Put("tail", "after-checkpoint"); f.shard->heartbeat();
    auto follower = f.peer("follower"); kv::DB standby(*follower);
    unit::expect<kv::Unavailable>([&] { (void)standby.Get("snapshot", local); });
    follower->catch_up();
    check(!standby.Get("removed", local) && standby.Get("snapshot", local) == "value" &&
          standby.Get("tail", local) == "after-checkpoint" && standby.GetState().last_applied == 3, "follower lost mixed batch or checkpoint suffix");
    unit::expect<kv::Conflict>([&] { (void)standby.Get("tail"); });
    unit::expect<kv::Conflict>([&] { standby.Put("forbidden", "value"); });
    unit::expect<kv::Conflict>([&] { standby.Checkpoint(); });
    follower->campaign();
    check(standby.Get("tail") == "after-checkpoint" && standby.Delete("snapshot") == 4, "takeover did not restore writable KV");
    unit::expect<kv::Error>([&] { (void)f.db->Get("tail"); });
    unit::expect<kv::Error>([&] { f.db->Put("stale-write", "value"); });
    follower->heartbeat(); f.shard->catch_up();
    check(!f.db->Get("snapshot", local) && f.db->GetState().last_applied == 4, "old leader did not replay Delete");
    standby.Checkpoint();
    auto restarted = f.peer("restart"); kv::DB recovered(*restarted); restarted->campaign();
    check(!recovered.Get("snapshot") && !recovered.Get("removed") && recovered.Get("tail") == "after-checkpoint",
          "restart resurrected checkpointed deletes");
}

void quorum_loss_permits_reads_only_until_lease_expiry() {
    Fixture f; f.db->Put("kept", "old");
    for (unsigned i = 0; i < 3; ++i) f.voters[i]->online = false;
    check(f.db->Get("kept") == "old", "valid lease unnecessarily contacted unavailable storage");
    f.clock.advance(fha::read_lease_duration);
    unit::expect<kv::Error>([&] { (void)f.db->Get("kept"); });
    check(f.db->Get("kept", local) == "old", "explicit Local read lost previously applied data");
    unit::expect<kv::Error>([&] { (void)f.db->Scan("", std::nullopt, 20); });
    unit::expect<kv::Error>([&] { f.db->Delete("kept"); });
    check(f.db->GetState().last_applied == 1 && f.db->Get("kept", local) == "old", "failed write advanced state");
}

void lost_durable_ack_recovers_whole_batch() {
    Fixture f; f.db->Put("remove", "old");
    kv::WriteBatch batch; batch.Delete("remove"); batch.Put("new", "value");
    for (unsigned i = 0; i < 3; ++i) f.voters[i]->lose_reply = true;
    unit::expect<kv::Error>([&] { f.db->Write(batch); });
    check(f.db->GetState().last_applied == 1 && f.db->Get("remove", local) == "old" && !f.db->Get("new", local),
          "failed acknowledgement speculatively applied batch");
    for (auto& voter : f.voters) voter->lose_reply = false;
    auto successor = f.peer("recovered"); kv::DB recovered(*successor); successor->campaign();
    check(recovered.GetState().last_applied == 2 && !recovered.Get("remove") && recovered.Get("new") == "value",
          "durable uncertain batch was lost or partially recovered");
}

void validation_and_capacity_preserve_state() {
    Fixture f; kv::WriteBatch batch;
    const auto writes = f.writes();
    unit::expect<std::invalid_argument>([&] { f.db->Write(batch); });
    unit::expect<std::invalid_argument>([&] { (void)f.db->Get("k", {static_cast<kv::ReadConsistency>(42)}); });
    unit::expect<std::invalid_argument>([&] { (void)f.db->Scan("", std::nullopt, 4097); });
    const std::string huge(fha::max_chunk_bytes, 'x');
    unit::expect<std::invalid_argument>([&] { batch.Put("k", huge); });
    unit::expect<std::invalid_argument>([&] { f.db->Put("k", huge); });
    check(batch.Empty() && f.writes() == writes && f.db->GetState().last_applied == 0, "validation caused a write");
    for (unsigned i = 0; i < 4096; ++i) batch.Delete(std::to_string(i));
    unit::expect<std::invalid_argument>([&] { batch.Put("too-many", "v"); });
    check(batch.Count() == 4096 && f.db->Write(batch) == 1, "operation count limit incorrect");
    fha::Instance opaque(f.replicas, chunkstore::metaspace::root(2), "opaque");
    unit::expect<kv::Conflict>([&] { kv::DB incompatible(opaque); });
}

void owner_thread_checks_precede_allocations_and_io() {
    Fixture f; kv::WriteBatch batch; batch.Put("key", "value");
    const auto writes = f.writes();
    std::atomic<unsigned> rejected = 0;
    std::thread other([&] {
        auto run = [&](auto operation) { try { operation(); } catch (const kv::Conflict&) { ++rejected; } };
        run([&] { batch.Put("bad", "value"); }); run([&] { batch.Delete("key"); });
        run([&] { batch.Clear(); }); run([&] { (void)batch.Count(); });
        run([&] { (void)batch.Contains("key"); }); run([&] { f.db->Write(batch); });
        run([&] { f.db->Put("bad", "value"); }); run([&] { f.db->Delete("key"); });
        run([&] { (void)f.db->Get("key"); }); run([&] { (void)f.db->Scan("", std::nullopt, 5); });
        run([&] { f.db->ReadBarrier(); }); run([&] { f.db->Checkpoint(); }); run([&] { (void)f.db->GetState(); });
        kv::WriteBatch foreign; foreign.Put("foreign", "value");
        // DB still belongs to the main thread; both object boundaries reject.
        run([&] { f.db->Write(foreign); });
    });
    other.join();
    check(rejected == 14 && batch.Count() == 1 && f.writes() == writes, "cross-thread operation was allowed");
    // Invoke DB from its correct owner, but borrow a batch owned by a different
    // live thread. Reject before encoding; that thread retains destruction duty.
    std::atomic<kv::WriteBatch*> borrowed = nullptr;
    std::atomic<bool> released = false;
    std::thread producer([&] {
        kv::WriteBatch foreign; foreign.Put("foreign", "value");
        borrowed.store(&foreign);
        while (!released.load()) std::this_thread::yield();
    });
    while (!borrowed.load()) std::this_thread::yield();
    bool batch_rejected = false;
    try { f.db->Write(*borrowed.load()); }
    catch (const kv::Conflict&) { batch_rejected = true; }
    catch (...) { released.store(true); producer.join(); throw; }
    released.store(true); producer.join();
    check(batch_rejected && f.writes() == writes, "owner DB accepted a foreign-owned batch");
    check(f.db->Write(batch) == 1 && f.db->Get("key") == "value", "owner stopped working after rejection");
}

void read_postcheck_rejects_expiry_role_and_term_change() {
    for (unsigned fault = 0; fault < 3; ++fault) {
        Fixture f; f.db->Put("key", "value");
        const auto after_read = f.clock.reads + 2;
        f.clock.on_read = [&](unsigned count) {
            if (count != after_read) return;
            f.clock.on_read = {};
            if (fault == 0) f.clock.advance(fha::read_lease_duration);
            else if (fault == 1) f.shard->step_down();
            else f.shard->campaign();
        };
        unit::expect<kv::Conflict>([&] { (void)f.db->Get("key"); });
        check(f.db->Get("key", local) == "value", "failed read damaged committed state");
    }
    Fixture f; f.db->Put("key", "value"); bool more = false;
    const auto after_read = f.clock.reads + 2;
    f.clock.on_read = [&](unsigned count) { if (count == after_read) f.clock.advance(fha::read_lease_duration); };
    unit::expect<kv::Conflict>([&] { (void)f.db->Scan("", {}, 0, {}, &more); });
    check(!more, "failed Scan published its pagination output");
}

void successful_business_writes_coalesce_background_heartbeats() {
    Fixture f; f.db->Put("key", "value"); const auto writes = f.writes();
    f.clock.advance(std::chrono::milliseconds(99)); f.shard->renew_lease_if_due(std::chrono::milliseconds(100));
    check(f.writes() == writes && f.db->Get("key") == "value", "recent business write did not replace redundant heartbeat");
    f.clock.advance(std::chrono::milliseconds(1)); f.shard->renew_lease_if_due(std::chrono::milliseconds(100));
    check(f.writes() == writes + 5, "idle renewal missed the deadline");
    const auto renewed = f.writes(); f.clock.advance(fha::read_lease_duration);
    f.shard->renew_lease_if_due(std::chrono::seconds(10));
    check(f.writes() == renewed + 5 && f.db->Get("key") == "value", "expired lease was incorrectly coalesced");
}

void late_and_failed_log_ack_do_not_extend_lease() {
    Fixture f; f.db->Put("key", "old");
    // Durable success may arrive after the request's read lease window.
    bool delayed = false;
    f.voters[0]->after_write = [&] { if (!delayed) { delayed = true; f.clock.advance(fha::read_lease_duration); } };
    f.db->Put("key", "new"); f.voters[0]->after_write = {};
    check(f.db->Get("key", local) == "new", "slow committed write failed to apply");
    unit::expect<kv::Conflict>([&] { (void)f.db->Get("key"); });
    f.shard->heartbeat(); check(f.db->Get("key") == "new", "fresh heartbeat did not restore lease");
    for (unsigned i = 0; i < 3; ++i) f.voters[i]->lose_reply = true;
    unit::expect<kv::Error>([&] { f.shard->heartbeat(); });
    unit::expect<kv::Conflict>([&] { (void)f.db->Get("key"); });
}

void manual_takeover_waits_for_old_read_lease() {
    Fixture f; f.db->Put("key", "old");
    auto other = f.peer("candidate"); kv::DB next(*other);
    const auto began = f.clock.time; bool saw_old_read = false;
    f.clock.on_wait = [&](auto) {
        check(!other->status().leader, "candidate served before old lease expired");
        unit::expect<kv::Conflict>([&] { (void)next.Get("key"); });
        if (f.clock.time == began) { check(f.db->Get("key") == "old", "old lease was invalidated without elapsed time"); saw_old_read = true; }
    };
    other->campaign(); f.clock.on_wait = {};
    check(saw_old_read && f.clock.time >= began + fha::takeover_grace, "takeover omitted the lease drain interval");
    next.Put("key", "new");
    unit::expect<kv::Conflict>([&] { (void)f.db->Get("key"); });
    check(next.Get("key") == "new", "new primary cannot serve after lease handoff");
}
} // namespace

int main() {
    return unit::run({{"business writes coalesce lease heartbeats", successful_business_writes_coalesce_background_heartbeats},{"late or failed durable ACK cannot renew lease", late_and_failed_log_ack_do_not_extend_lease},{"KV postcheck rejects expiry/role/term change", read_postcheck_rejects_expiry_role_and_term_change},
        {"manual takeover waits for old read lease", manual_takeover_waits_for_old_read_lease},
        {"put_get_binary_and_local_lease_checks", put_get_binary_and_local_lease_checks},
        {"ordered_batch_delete_and_reuse", ordered_batch_delete_and_reuse},
        {"paginated_scan_consistency_and_binary_keys", paginated_scan_consistency_and_binary_keys},
        {"follower_checkpoint_takeover_and_stale_primary_fencing", follower_checkpoint_takeover_and_stale_primary_fencing},
        {"quorum_loss_permits_reads_only_until_lease_expiry", quorum_loss_permits_reads_only_until_lease_expiry},
        {"lost_durable_ack_recovers_whole_batch", lost_durable_ack_recovers_whole_batch},
        {"validation_and_capacity_preserve_state", validation_and_capacity_preserve_state},
        {"owner_thread_checks_precede_allocations_and_io", owner_thread_checks_precede_allocations_and_io}});
}
