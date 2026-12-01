#include "support/fmaster_fixture.hpp"
#include "fmeta/fmeta_shard.hpp"
#include "fha/fha_instance.hpp"
#include "kv/replicated_kv.hpp"
#include "common/routing/space_shard.hpp"
#include "support/unit.hpp"
#include <array>
#include <map>
#include <set>
#include <unistd.h>

using namespace fmaster_test;
namespace meta = chunkstore::meta;
namespace fha = chunkstore::fha;
namespace kv = chunkstore::kv;
namespace mw = fstore::meta::v1;
using unit::check;
namespace {
struct Directory {
    std::filesystem::path path;
    Directory() { char value[] = "/tmp/fstore-named-kv-XXXXXX"; if (!::mkdtemp(value)) throw std::runtime_error("mkdtemp"); path = value; }
    ~Directory() { std::filesystem::remove_all(path); }
};
struct Replication : master::ConfigurationReplication {
    wire::ConfigurationSnapshot saved;
    bool fail = false, lost = false;
    unsigned calls = 0;
    bool leader() const noexcept override { return true; }
    bool on_owner_thread() const noexcept override { return false; }
    void commit(const wire::ConfigurationSnapshot& next, std::uint64_t expected) override {
        ++calls; check(expected == saved.revision(), "configuration CAS failed");
        if (fail) throw master::Error(wire::STORAGE_ERROR, "quorum unavailable");
        saved = next; if (lost) throw master::Error(wire::STORAGE_ERROR, "reply lost");
    }
};
struct Voter : fha::Replica {
    fha::FileReplica file;
    bool online = true;
    explicit Voter(const std::filesystem::path& p) : file(p) {}
    void available() { if (!online) throw fha::Unavailable("offline"); }
    void create(const std::string& id, std::uint64_t cap) override { available(); file.create(id, cap); }
    fha::View read(const std::string& id) override { available(); return file.read(id); }
    fha::Head head(const std::string& id) override { available(); return file.head(id); }
    void write(const std::string& id, std::uint64_t offset, std::string_view data, bool seal) override { available(); file.write(id, offset, data, seal); }
};
struct Worker {
    fha::Instance instance;
    kv::DB db;
    meta::Shard shard;
    Worker(std::vector<std::shared_ptr<fha::Replica>> replicas, const master::Store& store, unsigned id, unsigned space, bool fresh)
        : instance(std::move(replicas), "root-" + std::to_string(id), fresh ? "primary" : "follower", fha::max_chunk_bytes, std::make_unique<fha::KvFsm>()),
          db(instance), shard(db, store, id, 0, {}, "named-" + std::to_string(id), 2, space) {
        if (fresh) { instance.bootstrap(); instance.campaign(); } else instance.catch_up();
    }
};
struct Fixture {
    Directory directory;
    Replication replication;
    master::Store store;
    std::array<std::shared_ptr<Voter>, 5> voters;
    std::vector<std::shared_ptr<fha::Replica>> replicas;
    std::map<unsigned, std::unique_ptr<Worker>> workers;
    Fixture() : store(directory.path / "master", {}, std::chrono::hours(1)) {
        for (unsigned i = 1; i <= 3; ++i) node(store, i, "a");
        wire::ListResponse current; store.list(current);
        wire::ApplyConfigRequest request; *request.mutable_topology() = current.topology(); auto* t = request.mutable_topology(); t->set_cluster_id("named");
        for (unsigned i = 0; i < 4; ++i) { auto* m = t->add_fmetas(); m->set_id("m" + std::to_string(i)); m->set_endpoint("127.0.0.1:" + std::to_string(19000 + i)); }
        auto* layout = t->mutable_metadata(); layout->set_routing_version(2); layout->set_capacity(1048576);
        for (unsigned i = 0; i < 5; ++i) layout->add_voter_endpoints("127.0.0.1:" + std::to_string(19100 + i));
        store.apply_config(request); store.enable_fha_blob_catalog(); store.enable_fha_configuration("named-config"); store.attach_configuration(&replication);
        replication.saved = store.configuration_seed(); store.apply_configuration(replication.saved);
        for (unsigned i = 0; i < 5; ++i) { voters[i] = std::make_shared<Voter>(directory.path / std::to_string(i)); replicas.push_back(voters[i]); }
    }
    wire::Space create(const std::string& name = "logs", unsigned shards = 4, unsigned pgs = 37) {
        auto request = creation(name, wire::PlacementPolicy::SINGLE_DATACENTER); request.set_shard_count(shards); request.set_initial_pg_count(pgs);
        wire::SpaceResponse response; store.create_space(request, response); return response.space();
    }
    Worker& worker(const wire::Space& space, unsigned id) {
        auto& result = workers[id]; if (!result) result = std::make_unique<Worker>(replicas, store, id, space.id(), true); return *result;
    }
    Worker& owner(const wire::Space& space, std::string_view key) { return worker(space, meta::name_shard(space, key)); }
};
void atomic_space_resources_and_retry() {
    Fixture f;
    const auto original = f.replication.saved.SerializeAsString();
    f.replication.fail = true; unit::expect<master::Error>([&] { f.create(); });
    check(f.replication.saved.SerializeAsString() == original, "failed create consumed IDs or PGs");
    f.store.apply_configuration(f.replication.saved); f.replication.fail = false; f.replication.lost = true;
    unit::expect<master::Error>([&] { f.create(); }); f.store.apply_configuration(f.replication.saved); f.replication.lost = false;
    const auto commits = f.replication.calls; auto a = f.create(); check(f.replication.calls == commits, "lost-reply retry allocated twice");
    check(a.bound_pgs() == 37 && a.shard_ids_size() == 4 && a.routing_version() == 2, "Space resource counts wrong");
    std::map<std::string, unsigned> loads;
    for (const auto& s : f.replication.saved.topology().metadata().shards()) { check(s.provisioning() && s.space_id() == a.id() && s.fmeta_ids_size() == 2, "Shard ownership/provisioning missing"); for (const auto& m : s.fmeta_ids()) ++loads[m]; }
    for (const auto& [id, count] : loads) { (void)id; check(count == 2, "initial Shard placement not balanced"); }
    auto b = f.create("other", 2, 11); check(b.shard_ids(0) > a.shard_ids(3), "Shard IDs reused across spaces");
    check(f.store.space_metadata("logs").SerializeAsString() == a.SerializeAsString(), "new Space remapped old hash destinations");
    unit::expect<master::Error>([&] { f.create("logs", 3, 37); });
    unit::expect<master::Error>([&] { f.create("logs", 4, 38); });
    unit::expect<master::Error>([&] { f.create("bad", 0, 3); });
    unit::expect<master::Error>([&] { f.create("bad", 251, 3); });
    const auto revision = f.replication.saved.topology().revision();
    f.store.complete_shard_provisioning(a.shard_ids(0), revision);
    auto changed = f.replication.saved.topology(); changed.mutable_metadata()->mutable_shards(0)->set_provisioning(true);
    wire::ApplyConfigRequest undo; *undo.mutable_topology() = changed;
    unit::expect<master::Error>([&] { f.store.apply_config(undo); });
}
wire::CreateBlobRequest blob_request(const std::string& name) {
    wire::CreateBlobRequest r; r.set_space("logs"); r.set_blob_name(name); r.set_preallocate_chunks(3); r.set_request_id("create-" + name); return r;
}
void named_blobs_and_namespace_isolation() {
    Fixture f; auto space = f.create(); auto& owner = f.owner(space, "photo.jpg");
    auto request = blob_request("photo.jpg"); wire::CreateBlobResponse created; owner.shard.create_blob(request, created);
    check(created.blob().blob_name() == "photo.jpg" && created.blob().shard_id() == meta::name_shard(space, "photo.jpg") &&
        meta::sequence_shard(created.blob().seq_id()) == created.blob().shard_id(), "named Blob routing mismatch");
    wire::CreateBlobResponse replay; owner.shard.create_blob(request, replay); check(replay.SerializeAsString() == created.SerializeAsString(), "create retry changed Blob");
    request.clear_request_id(); unit::expect<master::Error>([&] { owner.shard.create_blob(request, replay); });
    wire::GetBlobRequest get; get.set_space("logs"); get.set_blob_name("photo.jpg"); wire::GetBlobResponse found;
    owner.shard.get_blob(get, found); check(found.blob().seq_id() == created.blob().seq_id(), "name index missing");
    for (auto id : space.shard_ids()) if (id != created.blob().shard_id()) {
        check(unit::expect<master::Error>([&] { f.worker(space, id).shard.create_blob(request, replay); }).code() == wire::WRONG_SHARD, "wrong shard accepted Blob name"); break;
    }
    mw::KVPutRequest put; put.set_space("logs"); put.set_key("photo.jpg"); put.set_value("user value"); mw::KVWriteResponse written;
    owner.shard.put_kv(put, written); owner.shard.get_blob(get, found); check(found.blob().seq_id() == created.blob().seq_id(), "user key replaced Blob metadata");
    put.set_key("fmaster/layout"); f.owner(space, put.key()).shard.put_kv(put, written);
    auto other = f.create("other", 1, 9); auto second = blob_request("photo.jpg"); second.set_space("other");
    wire::CreateBlobResponse distinct; f.owner(other, "photo.jpg").shard.create_blob(second, distinct);
    check(distinct.blob().seq_id() != created.blob().seq_id(), "global Blob sequence collision");
    owner.shard.get_blob(get, found); check(found.blob().blob_name() == "photo.jpg", "new Space invalidated old catalog layout");
}
void kv_batches_binary_paging_and_failover() {
    Fixture f; auto space = f.create(); const std::string key("key\0\xff", 5); auto& a = f.owner(space, key);
    mw::KVPutRequest put; put.set_space("logs"); put.set_key(key); put.set_value(std::string("v\0x", 3)); put.set_request_id("put-first");
    mw::KVWriteResponse first, again; a.shard.put_kv(put, first); a.shard.put_kv(put, again); check(first.lsn() == again.lsn(), "KV retry appended again");
    put.set_value("conflicting"); unit::expect<master::Error>([&] { a.shard.put_kv(put, again); });
    mw::KVGetRequest get; get.set_space("logs"); get.set_key(key); mw::KVGetResponse found; a.shard.get_kv(get, found);
    check(found.found() && found.value() == std::string("v\0x", 3), "binary KV value changed");
    std::vector<std::string> keys;
    for (unsigned i = 0; keys.size() < 5; ++i) { const auto k = "scan/" + std::to_string(i); if (meta::name_shard(space, k) == first.shard_id()) keys.push_back(k); }
    std::sort(keys.begin(), keys.end()); mw::KVWriteRequest batch; batch.set_space("logs"); batch.set_request_id("batch");
    for (const auto& k : keys) { auto* m = batch.add_mutations(); m->set_key(k); m->set_value(k); }
    auto* gone = batch.add_mutations(); gone->set_key(key); gone->set_operation(mw::KVMutation::DELETE);
    auto* last = batch.add_mutations(); last->set_key(key); last->set_value("");
    a.shard.write_kv(batch, again); check(again.lsn() == first.lsn() + 1, "batch was not one atomic proposal");
    a.shard.get_kv(get, found); check(found.found() && found.value().empty(), "empty value confused with missing");
    mw::KVScanRequest scan; scan.set_space("logs"); scan.set_shard_id(first.shard_id()); scan.set_prefix("scan/"); scan.set_limit(2);
    std::vector<std::string> scanned;
    for (;;) { mw::KVScanResponse page; a.shard.scan_kv(scan, page); for (const auto& e : page.entries()) scanned.push_back(e.key()); if (!page.has_next_after()) break; scan.set_start_after(page.next_after()); }
    check(scanned == keys, "pagination omitted or duplicated keys");
    std::string other = "other"; while (meta::name_shard(space, other) == first.shard_id()) other += 'x';
    batch.clear_request_id(); batch.add_mutations()->set_key(other);
    const auto before = a.instance.status().last_applied;
    check(unit::expect<master::Error>([&] { a.shard.write_kv(batch, again); }).code() == wire::WRONG_SHARD && a.instance.status().last_applied == before, "cross-shard batch partially committed");
    Worker b(f.replicas, f.store, first.shard_id(), space.id(), false); get.set_allow_stale(true); b.shard.get_kv(get, found); check(found.found(), "follower did not apply KV");
    get.set_allow_stale(false); check(unit::expect<master::Error>([&] { b.shard.get_kv(get, found); }).code() == wire::NOT_LEADER, "follower strong read succeeded");
    b.instance.campaign(); mw::KVDeleteRequest del; del.set_space("logs"); del.set_key(key); del.set_request_id("delete"); b.shard.delete_kv(del, again);
    b.shard.get_kv(get, found); check(!found.found(), "new leader delete failed");
    b.instance.snapshot(); Worker restored(f.replicas, f.store, first.shard_id(), space.id(), false);
    get.set_allow_stale(true); restored.shard.get_kv(get, found); check(!found.found(), "checkpoint restore resurrected deleted value");
    for (unsigned i = 0; i < 3; ++i) f.voters[i]->online = false;
    put.clear_request_id(); put.set_value("must-not-apply"); unit::expect<std::exception>([&] { b.shard.put_kv(put, again); });
    b.shard.get_kv(get, found); check(!found.found(), "failed quorum applied KV early");
}
void large_scan_budget_and_invalid_writes() {
    Fixture f; const auto space = f.create("logs", 1); auto& w = f.owner(space, "");
    mw::KVWriteResponse result;
    mw::KVPutRequest put; put.set_space("logs"); put.set_key(""); put.set_value("");
    w.shard.put_kv(put, result);
    mw::KVGetRequest get; get.set_space("logs"); mw::KVGetResponse value;
    w.shard.get_kv(get, value); check(value.found() && value.value().empty(), "empty key/value rejected");
    const auto before = w.instance.status().last_applied;
    mw::KVWriteRequest invalid; invalid.set_space("logs");
    unit::expect<master::Error>([&] { w.shard.write_kv(invalid, result); });
    auto* first = invalid.add_mutations(); first->set_key("must-not-apply"); first->set_value("x");
    auto* bad = invalid.add_mutations(); bad->set_key("bad"); bad->set_operation(mw::KVMutation::DELETE); bad->set_value("invalid");
    unit::expect<master::Error>([&] { w.shard.write_kv(invalid, result); });
    put.set_key("too-large"); put.set_request_id("large"); put.set_value(std::string(5 * 1024 * 1024, 'x'));
    unit::expect<std::invalid_argument>([&] { w.shard.put_kv(put, result); });
    check(w.instance.status().last_applied == before, "rejected batch consumed LSN");
    get.set_key("must-not-apply"); w.shard.get_kv(get, value); check(!value.found(), "invalid batch partially applied");
    get.set_key("too-large"); w.shard.get_kv(get, value); check(!value.found(), "oversize dedup request applied");
    put.clear_request_id(); put.set_value(std::string(2 * 1024 * 1024, 'v'));
    for (unsigned i = 0; i < 3; ++i) { put.set_key("large/" + std::to_string(i)); w.shard.put_kv(put, result); }
    mw::KVScanRequest scan; scan.set_space("logs"); scan.set_shard_id(space.shard_ids(0)); scan.set_prefix("large/"); scan.set_limit(1024);
    for (unsigned i = 0; i < 3; ++i) {
        mw::KVScanResponse page; w.shard.scan_kv(scan, page);
        check(page.entries_size() == 1 && page.entries(0).key() == "large/" + std::to_string(i) && page.entries(0).value() == put.value(), "byte-bounded scan lost data or exceeded budget");
        check(page.has_next_after() == (i != 2), "byte-bounded pagination cursor incorrect");
        scan.set_start_after(page.next_after());
    }
    bool more = false;
    const auto bounded = w.db.Scan("fuser/data/", std::nullopt, 1024, {kv::ReadConsistency::Local, 1}, &more);
    check(bounded.size() == 1 && more, "small byte budget failed to make progress");
}
}
int main() { return unit::run({{"atomic Space/PG/Shard allocation and retries", atomic_space_resources_and_retry},
    {"named Blob routing and user namespace isolation", named_blobs_and_namespace_isolation},
    {"binary KV, atomic batches, pagination, follower and failover", kv_batches_binary_paging_and_failover},
    {"bounded large scans and invalid batch atomicity", large_scan_budget_and_invalid_writes}}); }
