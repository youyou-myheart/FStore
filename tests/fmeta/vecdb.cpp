#include "common/metaspace.hpp"
#include "support/fmaster_fixture.hpp"
#include "support/lease_clock.hpp"
#include "fmeta/fmeta_shard.hpp"
#include "fmeta/blob_freezer.hpp"
#include "fha/fha_instance.hpp"
#include "kv/replicated_kv.hpp"
#include "kv/coordination.hpp"
#include "common/routing/space_shard.hpp"
#include "support/unit.hpp"
#include "support/paused_replica.hpp"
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
struct Voter : paused_test::Peer {
    fha::FileReplica& file;
    bool online = true;
    unsigned calls = 0;
    explicit Voter(const std::filesystem::path& p) : Peer(p), file(disk) {}
    void available() { ++calls; if (!online) throw fha::Unavailable("offline"); }
    void create(const std::string& id, std::uint64_t cap) override { available(); file.create(id, cap); }
    fha::View read(const std::string& id) override { available(); return file.read(id); }
    fha::Head head(const std::string& id) override { available(); return file.head(id); }
    void write(const std::string& id, std::uint64_t offset, std::string_view data, bool seal) override { available(); file.write(id, offset, data, seal); }
};
struct Worker {
    fha::Instance instance;
    kv::DB db;
    meta::Shard shard;
    Worker(std::vector<std::shared_ptr<fha::Replica>> replicas, const master::Store& store, unsigned id, unsigned space, bool fresh, std::optional<std::uint64_t> pool = std::nullopt, fha::LeaseClock* clock = nullptr, meta::DedupOptions dedup = {}, std::shared_ptr<meta::BlobFreezer> freezer = {})
        : instance(std::move(replicas), chunkstore::metaspace::root(id), fresh ? "primary" : "follower", fha::max_chunk_bytes, std::make_unique<fha::KvFsm>(), clock),
          db(instance), shard(db, store, id, 0, {}, "named-" + std::to_string(id), 2, space, pool, std::move(dedup), std::move(freezer)) {
        if (fresh) { instance.bootstrap(); instance.campaign(); } else instance.catch_up();
    }
};
struct Fixture {
    test::LeaseClock clock;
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
    wire::Space data(const std::string& name = "data", unsigned pgs = 37) {
        auto request = creation(name, wire::PlacementPolicy::SINGLE_DATACENTER); request.set_initial_pg_count(pgs);
        wire::SpaceResponse response; store.create_space(request, response); return response.space();
    }
    wire::Pool create(const std::string& name = "logs", unsigned shards = 4, const std::string& backing = "data") {
        data(backing);
        wire::CreatePoolRequest request; request.set_name(name); request.set_space(backing); request.set_shard_count(shards);
        wire::PoolResponse response; store.create_pool(request, response); return response.pool();
    }
    Worker& worker(const wire::Pool& pool, unsigned id) {
        auto& result = workers[id]; if (!result) result = std::make_unique<Worker>(replicas, store, id, pool.space_id(), true, pool.id(), &clock); return *result;
    }
    void pause() { for (auto& voter : voters) voter->paused = true; }
    void complete() {
        for (auto& voter : voters) if (voter->pending && !voter->pending->done) voter->pending->release(false);
        chunkstore::async::poll();
    }
    template<class... Tasks> void drain(Tasks&... tasks) {
        unsigned rounds = 0;
        while (!(tasks.ready() && ...)) {
            check(++rounds < 100, "queued operations did not complete");
            complete();
        }
    }
    Worker& owner(const wire::Pool& pool, std::string_view key) { return worker(pool, meta::name_shard(pool, key)); }
};
struct Freezer final : meta::BlobFreezer {
    std::vector<std::optional<std::uint64_t>> lengths{3,6,6};
    chunkstore::async::Event gate;
    bool paused=false;unsigned calls=0;
    std::set<std::string> unavailable;
    std::vector<std::pair<std::string,std::string>> deleted;
    chunkstore::async::Task<bool> Delete(std::string id,std::string endpoint) override {
        deleted.emplace_back(id,endpoint);co_return !unavailable.contains(endpoint);
    }
    chunkstore::async::Task<std::vector<std::optional<std::uint64_t>>> Freeze(const wire::ChunkRoute&) override {
        ++calls;if(paused)co_await gate;co_return lengths;
    }
};
struct FreezeFixture {
    Fixture f;
    wire::Pool pool=f.create("logs",1);
    std::shared_ptr<Freezer> freezer=std::make_shared<Freezer>();
    Worker worker{f.replicas,f.store,pool.shard_ids(0),pool.space_id(),true,pool.id(),&f.clock,{},freezer};
    mw::FreezeBlobChunkRequest request;
    FreezeFixture(){wire::CreateBlobRequest r;r.set_pool("logs");r.set_blob_name("freeze");r.set_preallocate_chunks(1);r.set_request_id("create");auto created=worker.shard.create_blob_async(r).get();request.set_pool("logs");request.set_chunk_id(created.chunks(0).chunk_id());}
    wire::LocateChunkResponse locate(){wire::LocateChunkRequest r;r.set_pool("logs");r.set_chunk_id(request.chunk_id());return worker.shard.locate_chunk_async(r).get();}
};
struct Group {
    Fixture f;wire::Pool pool=f.create("logs",1);Worker& w=f.worker(pool,pool.shard_ids(0));
    std::string route=std::string("collection\0/",12);
    mw::KVWriteRequest write(std::string key,std::string value,std::string token={}) {
        mw::KVWriteRequest r;r.set_pool("logs");r.set_route_key(route);r.set_request_id(token);
        auto* m=r.add_mutations();m->set_key(key);m->set_value(value);return r;
    }
    std::optional<std::string> get(std::string key,std::optional<std::string> group={}) {
        mw::KVGetRequest r;r.set_pool("logs");r.set_route_key(group.value_or(route));r.set_key(key);
        const auto v=w.shard.get_kv_async(r).get();return v.found()?std::optional(v.value()):std::nullopt;
    }
    mw::ConditionalWriteKVRequest claim(std::string token="claim") {
        mw::ConditionalWriteKVRequest r;r.set_pool("logs");r.set_route_key(route);r.set_request_id(token);
        auto* c=r.add_compares();c->set_key("owner");c->set_expected_exists(false);
        auto* m=r.add_mutations();m->set_key("owner");m->set_value("epoch-1");
        m=r.add_mutations();m->set_key("receipt");m->set_value(std::string("\0\xff",2));return r;
    }
    mw::KVScanRequest scan() {
        mw::KVScanRequest r;r.set_pool("logs");r.set_route_key(route);r.set_shard_id(pool.shard_ids(0));r.set_limit(2);return r;
    }
};
void namespace_and_atomic_compare() {
    Group f;auto legacy=f.write("owner","legacy");legacy.clear_route_key();f.w.shard.write_kv_async(legacy).get();
    auto other=f.write("owner","other");other.set_route_key("");f.w.shard.write_kv_async(other).get();
    auto claim=f.claim();const auto won=f.w.shard.conditional_write_kv_async(claim).get();
    check(won.matched() && f.get("owner")=="epoch-1" && f.get("receipt")==std::string("\0\xff",2),"conditional batch was not atomic/binary safe");
    check(f.get("owner",std::string{})=="other","present empty route aliases another namespace");
    const auto applied=f.w.instance.status().last_applied;
    check(f.w.shard.conditional_write_kv_async(claim).get().lsn()==won.lsn() && f.w.instance.status().last_applied==applied,"successful conditional retry proposed again");
    claim.mutable_mutations(0)->set_value("different");unit::expect<master::Error>([&]{f.w.shard.conditional_write_kv_async(claim).get();});
}
void empty_missing_and_failed_receipt() {
    Group f;f.w.shard.write_kv_async(f.write("empty","")).get();
    auto r=f.claim("fail");r.mutable_compares(0)->set_key("empty");
    const auto no=f.w.shard.conditional_write_kv_async(r).get();
    check(!no.matched() && no.has_failed_compare() && no.failed_compare()==0 && !f.get("receipt"),"empty value matched absence or mutations partially applied");
    auto erase=f.write("empty","");erase.mutable_mutations(0)->set_operation(mw::KVMutation::DELETE);f.w.shard.write_kv_async(erase).get();
    check(!f.w.shard.conditional_write_kv_async(r).get().matched(),"failed receipt changed on retry");
    r.set_request_id("new-attempt");check(f.w.shard.conditional_write_kv_async(r).get().matched(),"new compare did not observe deletion");
    r=f.claim("missing-value");r.mutable_compares(0)->set_key("absent");r.mutable_compares(0)->clear_expected_exists();r.mutable_compares(0)->set_expected_value("");
    check(!f.w.shard.conditional_write_kv_async(r).get().matched(),"missing key compared equal to empty bytes");
}
void competing_cas_and_ordinary_writer() {
    Group f;f.f.pause();auto first=f.w.shard.conditional_write_kv_async(f.claim("first"));
    auto second=f.w.shard.conditional_write_kv_async(f.claim("second"));
    auto plain=f.w.shard.write_kv_async(f.write("owner","epoch-2","plain"));
    check(!first.ready() && !second.ready() && !plain.ready(),"contended requests did not register asynchronously");
    f.f.drain(first,second,plain);
    const auto a=first.get(),b=second.get();const auto c=plain.get();
    check(a.matched() && !b.matched() && c.lsn()>a.lsn(),"CAS competition or ordinary row-lock order failed");
    check(f.get("owner")=="epoch-2","queued ordinary write was lost");
}
void compared_key_outside_write_set() {
    Group f;f.w.shard.write_kv_async(f.write("version","1")).get();auto r=f.claim();
    r.mutable_compares(0)->set_key("version");r.mutable_compares(0)->clear_expected_exists();r.mutable_compares(0)->set_expected_value("1");
    f.f.pause();auto checked=f.w.shard.conditional_write_kv_async(r);auto changing=f.w.shard.write_kv_async(f.write("version","2"));
    f.f.drain(checked,changing);const auto a=checked.get();const auto b=changing.get();check(a.matched() && b.lsn()>a.lsn(),"compare-only key was not locked through apply");
}
void lease_guard_and_replay_after_revoke() {
    Group f;mw::GrantLeaseRequest grant;grant.set_pool("logs");grant.set_shard_id(f.pool.shard_ids(0));grant.set_session_id("writer");grant.set_request_id("grant");grant.set_ttl_ms(60000);
    const auto lease=f.w.shard.grant_lease_async(grant).get().lease();mw::LeaseRequest identity;identity.set_pool("logs");identity.set_shard_id(f.pool.shard_ids(0));identity.set_lease_id(lease.id());identity.set_generation(lease.generation());identity.set_session_id(lease.session_id());
    auto r=f.claim();*r.mutable_lease_guard()=identity;f.f.pause();auto write=f.w.shard.conditional_write_kv_async(r);auto revoke=f.w.shard.revoke_lease_async(identity);
    f.f.drain(write,revoke);const auto accepted=write.get();check(accepted.matched() && revoke.get().revision()>accepted.lsn(),"revoke overtook admitted guarded write");
    check(f.w.shard.conditional_write_kv_async(r).get().lsn()==accepted.lsn(),"revocation invalidated a durable receipt");
    r.set_request_id("stale");unit::expect<kv::CoordinationError>([&]{f.w.shard.conditional_write_kv_async(r).get();});
    check(f.get("owner")=="epoch-1","revoked writer changed data");
}
void checkpoint_and_ambiguous_quorum() {
    Group f;const auto request=f.claim();const auto before=f.w.shard.conditional_write_kv_async(request).get();
    f.w.db.Checkpoint();f.w.instance.heartbeat();
    Worker next(f.f.replicas,f.f.store,f.pool.shard_ids(0),f.pool.space_id(),false,f.pool.id(),&f.f.clock);next.instance.campaign();
    check(next.shard.conditional_write_kv_async(request).get().lsn()==before.lsn(),"checkpoint/takeover lost conditional receipt");
    auto second=request;second.set_request_id("ambiguous");second.mutable_compares(0)->set_key("new-owner");second.mutable_mutations(0)->set_key("new-owner");
    for(unsigned i=0;i<3;++i)f.f.voters[i]->online=false;
    unit::expect<std::exception>([&]{next.shard.conditional_write_kv_async(second).get();});
    for(auto& v:f.f.voters)v->online=true;
    next.instance.campaign();const auto recovered=next.shard.conditional_write_kv_async(second).get();check(recovered.matched(),"quorum recovery lost idempotent result");
    check(next.shard.conditional_write_kv_async(second).get().lsn()==recovered.lsn(),"ambiguous retry committed twice");
}
void range_direction_cursor_and_phantoms() {
    Group f;for(const auto& key:std::vector<std::string>{"","a","b","c","d",std::string("\xff\0",2),std::string("\xff\xff",2)})f.w.shard.write_kv_async(f.write(key,key)).get();
    auto r=f.scan();r.set_start_key("b");r.set_end_key("d");const auto bounded=f.w.shard.scan_kv_async(r).get();
    check(bounded.entries_size()==2 && bounded.entries(0).key()=="b" && bounded.entries(1).key()=="c" && bounded.next_cursor().empty(),"[start,end) scan is wrong");
    r=f.scan();r.set_reverse(true);auto page=f.w.shard.scan_kv_async(r).get();
    check(page.entries(0).key()==std::string("\xff\xff",2) && page.entries(1).key()==std::string("\xff\0",2),"reverse scan is not unsigned byte order");
    r.set_cursor(page.next_cursor());page=f.w.shard.scan_kv_async(r).get();check(page.entries(0).key()=="d" && page.entries(1).key()=="c","reverse pagination repeated/skipped keys");
    r.set_cursor(page.next_cursor());auto unrelated=f.write("new","value");unrelated.set_route_key("unrelated");f.w.shard.write_kv_async(unrelated).get();
    check(f.w.shard.scan_kv_async(r).get().entries(0).key()=="b","unrelated route invalidated cursor");
    f.w.shard.write_kv_async(f.write("aa","inserted")).get();
    check(unit::expect<master::Error>([&]{f.w.shard.scan_kv_async(r).get();}).code()==wire::CONFLICT,"range insertion did not invalidate multi-page view");
    r=f.scan();r.set_prefix(std::string("\xff",1));check(f.w.shard.scan_kv_async(r).get().entries_size()==2,"binary prefix upper bound overflowed");
    r=f.scan();r.set_allow_stale(true);r.set_cursor(f.w.shard.scan_kv_async(r).get().next_cursor());
    f.w.shard.write_kv_async(f.write("stale-extra","allowed")).get();
    check(f.w.shard.scan_kv_async(r).get().entries_size()==2,"explicit stale pagination accidentally acquired strong revision semantics");
    r.set_expected_group_revision(0);unit::expect<master::Error>([&]{f.w.shard.scan_kv_async(r).get();});

}
void cursor_cannot_change_namespace_or_bounds() {
    Group f;for(auto key:{"a","b","c"})f.w.shard.write_kv_async(f.write(key,key)).get();auto r=f.scan();r.set_cursor(f.w.shard.scan_kv_async(r).get().next_cursor());
    for(unsigned kind=0;kind<3;++kind) {auto wrong=r;if(kind==0)wrong.set_route_key("other");if(kind==1)wrong.set_reverse(true);if(kind==2)wrong.set_end_key("z");unit::expect<master::Error>([&]{f.w.shard.scan_kv_async(wrong).get();});}
}
void grouped_watch_isolation() {
    Group f;mw::WatchRequest watch;watch.set_pool("logs");watch.set_shard_id(f.pool.shard_ids(0));watch.set_route_key(f.route);
    watch.set_from_revision(f.w.shard.watch_async(watch).get().next_revision());
    auto r=f.write("a","1");auto* m=r.add_mutations();m->set_key("b");m->set_value("2");f.w.shard.write_kv_async(r).get();
    r.set_route_key("other");f.w.shard.write_kv_async(r).get();const auto events=f.w.shard.watch_async(watch).get();
    check(events.batches_size()==1 && events.batches(0).events_size()==2 && events.batches(0).events(0).key()=="a","group Watch leaked other group or internal revision keys");
}
void delete_blocks_old_catalog_operations_and_retries() {
    FreezeFixture f;const auto seq=chunkstore::ChunkId::parse(f.request.chunk_id()).seq_id;
    mw::DeleteBlobRequest r;r.set_pool("logs");r.set_seq_id(seq);const auto first=f.worker.shard.delete_blob_async(r).get();
    check(first.deletion().blob().deleted() && !first.cleanup_complete(),"delete was not durable logical state");
    check(f.worker.shard.delete_blob_async(r).get().deletion().SerializeAsString()==first.deletion().SerializeAsString(),"delete retry changed immutable intent");
    unit::expect<master::Error>([&]{f.locate();});unit::expect<master::Error>([&]{f.worker.shard.freeze_blob_chunk_async(f.request).get();});
    wire::AllocateChunksRequest allocate;allocate.set_pool("logs");allocate.set_seq_id(seq);allocate.set_count(1);unit::expect<master::Error>([&]{f.worker.shard.allocate_chunks_async(allocate).get();});
    wire::CreateBlobRequest create;create.set_pool("logs");create.set_blob_name("freeze");create.set_preallocate_chunks(1);create.set_request_id("create");unit::expect<master::Error>([&]{f.worker.shard.create_blob_async(create).get();});
}
void deletion_gc_restarts_and_retries_offline_nodes() {
    FreezeFixture f;const auto seq=chunkstore::ChunkId::parse(f.request.chunk_id()).seq_id;
    wire::ListResponse topology;f.f.store.list(topology);const auto offline=topology.topology().servers(0).endpoint();f.freezer->unavailable.insert(offline);
    mw::DeleteBlobRequest request;request.set_pool("logs");request.set_seq_id(seq);f.worker.shard.delete_blob_async(request).get();
    for(unsigned i=0;i<12;++i)f.worker.shard.collect_deleted_blobs_async().get();
    check(!f.worker.shard.get_blob_deletion_async(request).get().cleanup_complete(),"offline node silently counted as reclaimed");
    f.worker.db.Checkpoint();f.worker.instance.heartbeat();
    Worker recovered(f.f.replicas,f.f.store,f.pool.shard_ids(0),f.pool.space_id(),false,f.pool.id(),&f.f.clock,{},f.freezer);recovered.instance.campaign();
    f.freezer->unavailable.clear();for(unsigned i=0;i<12;++i)recovered.shard.collect_deleted_blobs_async().get();
    check(recovered.shard.get_blob_deletion_async(request).get().cleanup_complete(),"restarted GC did not finish offline target");
    check(!f.freezer->deleted.empty() && std::all_of(f.freezer->deleted.begin(),f.freezer->deleted.end(),[&](const auto& entry){return entry.first==f.request.chunk_id();}),"GC did not use recorded Chunk IDs");
}
void finalize_blob_seals_and_restarts() {
    FreezeFixture f;const auto seq=chunkstore::ChunkId::parse(f.request.chunk_id()).seq_id;
    mw::DeleteBlobRequest q;q.set_pool("logs");q.set_seq_id(seq);
    f.freezer->lengths={std::nullopt,std::nullopt,6};
    unit::expect<master::Error>([&]{f.worker.shard.finalize_blob_async(q).get();});
    wire::GetBlobRequest get;get.set_pool("logs");get.set_seq_id(seq);
    const auto pending=f.worker.shard.get_blob_async(get).get().blob();
    check(pending.closing() && !pending.finalized(),"failed finalize did not fence allocation durably");
    wire::AllocateChunksRequest allocate;allocate.set_pool("logs");allocate.set_seq_id(seq);allocate.set_count(1);
    unit::expect<master::Error>([&]{f.worker.shard.allocate_chunks_async(allocate).get();});
    f.worker.db.Checkpoint();f.worker.instance.step_down();f.f.clock.advance(std::chrono::seconds(2));
    Worker recovered(f.f.replicas,f.f.store,f.pool.shard_ids(0),f.pool.space_id(),false,f.pool.id(),&f.f.clock,{},f.freezer);recovered.instance.campaign();
    f.freezer->lengths={6,6,std::nullopt};
    const auto closed=recovered.shard.finalize_blob_async(q).get();
    check(closed.blob().finalized() && closed.blob().closing() && closed.blob().logical_length()==6 && !closed.blob().freeze_pending(),"recovered finalize length incorrect");
    const auto calls=f.freezer->calls;check(recovered.shard.finalize_blob_async(q).get().blob().SerializeAsString()==closed.blob().SerializeAsString() && f.freezer->calls==calls,"finalize retry performed I/O or changed immutable length");
}
void finalize_deletion_race() {
    FreezeFixture f;const auto seq=chunkstore::ChunkId::parse(f.request.chunk_id()).seq_id;
    mw::DeleteBlobRequest q;q.set_pool("logs");q.set_seq_id(seq);f.freezer->paused=true;
    auto closing=f.worker.shard.finalize_blob_async(q);auto deleting=f.worker.shard.delete_blob_async(q);
    check(!closing.ready()&&!deleting.ready(),"delete bypassed in-flight freeze row lock");
    f.freezer->paused=false;f.freezer->gate.notify();
    try{(void)closing.get();}catch(const master::Error& e){check(e.code()==wire::NOT_FOUND,"unexpected finalize/delete race error");}
    check(deleting.get().deletion().blob().deleted(),"finalize lost delete tombstone");
    unit::expect<master::Error>([&]{f.worker.shard.finalize_blob_async(q).get();});
}

void conditional_invalid_guards_cannot_write() {
    Group f;auto request=f.claim();
    request.mutable_compares(0)->set_expected_value(""); // absent + value is contradictory
    unit::expect<master::Error>([&]{f.w.shard.conditional_write_kv_async(request).get();});
    request=f.claim();request.mutable_lease_guard()->set_pool("logs");request.mutable_lease_guard()->set_shard_id(f.pool.shard_ids(0)+1);
    unit::expect<master::Error>([&]{f.w.shard.conditional_write_kv_async(request).get();});
    request=f.claim();request.clear_request_id();unit::expect<master::Error>([&]{f.w.shard.conditional_write_kv_async(request).get();});
    request=f.claim();request.mutable_mutations(0)->set_operation(mw::KVMutation::DELETE); // value must be empty
    unit::expect<master::Error>([&]{f.w.shard.conditional_write_kv_async(request).get();});
    check(!f.get("owner") && !f.get("receipt"),"invalid conditional request partially mutated keys");
}
void grouped_routes_reject_wrong_shards() {
    Fixture f;const auto pool=f.create("logs",2);auto& first=f.worker(pool,pool.shard_ids(0));
    std::string route;for(unsigned i=0;;++i){route=std::to_string(i);if(meta::name_shard(pool,route)!=pool.shard_ids(0))break;}
    mw::ConditionalWriteKVRequest request;request.set_pool("logs");request.set_route_key(route);request.set_request_id("wrong-route");request.add_compares()->set_expected_exists(false);request.add_mutations()->set_value("value");
    const auto error=unit::expect<master::Error>([&]{first.shard.conditional_write_kv_async(request).get();});
    check(error.code()==wire::WRONG_SHARD,"grouped CAS accepted wrong owner");
    mw::KVScanRequest scan;scan.set_pool("logs");scan.set_shard_id(pool.shard_ids(0));scan.set_route_key(route);
    unit::expect<master::Error>([&]{first.shard.scan_kv_async(scan).get();});
}

}
int main(){return unit::run({
    {"invalid CAS predicates and lease guards leave keys untouched",conditional_invalid_guards_cannot_write},
    {"route groups reject wrong Shard even for scans",grouped_routes_reject_wrong_shards},
    {"FinalizeBlob fences allocations and recovers after checkpoint",finalize_blob_seals_and_restarts},
    {"FinalizeBlob serializes deletion and cannot resurrect",finalize_deletion_race},
    {"route groups isolate binary and legacy namespaces",namespace_and_atomic_compare},
    {"empty versus missing and durable failed CAS",empty_missing_and_failed_receipt},
    {"CAS contention and ordinary writes share async locks",competing_cas_and_ordinary_writer},
    {"compared-only key stays locked until apply",compared_key_outside_write_set},
    {"lease guard serializes revoke and preserves receipt",lease_guard_and_replay_after_revoke},
    {"CAS checkpoint takeover and ambiguous retry",checkpoint_and_ambiguous_quorum},
    {"range reverse pagination detects phantoms",range_direction_cursor_and_phantoms},
    {"cursor rejects changed group and range",cursor_cannot_change_namespace_or_bounds},
    {"grouped Watch filters internal and foreign keys",grouped_watch_isolation},
    {"Blob deletion rejects stale catalog requests",delete_blocks_old_catalog_operations_and_retries},
    {"Blob GC checkpoint resumes offline target",deletion_gc_restarts_and_retries_offline_nodes}});}
