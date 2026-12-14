#include "support/chunk_ids.hpp"
#include "support/fmaster_fixture.hpp"
#include "support/lease_clock.hpp"
#include "fmeta/fmeta_shard.hpp"
#include "fmeta/blob_freezer.hpp"
#include "fha/fha_instance.hpp"
#include "kv/replicated_kv.hpp"
#include "kv/coordination.hpp"
#include "common/routing/space_shard.hpp"
#include "common/metaspace.hpp"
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
void freeze_recovery_length_and_retry(){
    FreezeFixture f;f.freezer->lengths={3,6,std::nullopt};
    const auto recovered=f.worker.shard.freeze_blob_chunk_async(f.request).get();
    check(recovered.closed().length()==6 && recovered.closed().freeze_pending(),"recovery did not retain longest frozen prefix");
    check(f.locate().chunk().closed().length()==6,"Freeze ACK preceded Blob metadata commit");
    f.freezer->lengths={6,6,9};
    const auto retry=f.worker.shard.freeze_blob_chunk_async(f.request).get();
    check(retry.closed().length()==6 && !retry.closed().freeze_pending(),"retry expanded immutable length or failed to clear pending");
    const auto revision=retry.blob().revision();
    check(f.worker.shard.freeze_blob_chunk_async(f.request).get().blob().revision()==revision,"successful retry rewrote metadata");
    Worker follower(f.f.replicas,f.f.store,f.pool.shard_ids(0),f.pool.space_id(),false,f.pool.id(),&f.f.clock);
    follower.instance.campaign();
    wire::LocateChunkRequest lookup;lookup.set_pool("logs");lookup.set_chunk_id(f.request.chunk_id());
    check(follower.shard.locate_chunk_async(lookup).get().chunk().closed().length()==6,"new leader lost recovered length");
}
void freeze_requires_quorum_and_scope(){
    FreezeFixture f;f.freezer->lengths={6,std::nullopt,std::nullopt};
    unit::expect<master::Error>([&]{f.worker.shard.freeze_blob_chunk_async(f.request).get();});
    check(!f.locate().chunk().has_closed(),"minority Freeze published length");
    auto wrong=f.request;wrong.set_pool("other");const auto calls=f.freezer->calls;
    unit::expect<master::Error>([&]{f.worker.shard.freeze_blob_chunk_async(wrong).get();});
    check(f.freezer->calls==calls,"wrong Pool reached physical data");
    f.freezer->lengths={0,0,std::nullopt};check(f.worker.shard.freeze_blob_chunk_async(f.request).get().closed().length()==0,"empty frozen Chunk rejected");
}
void freeze_row_lock_and_term_change(){
    FreezeFixture f;f.freezer->paused=true;
    auto freezing=f.worker.shard.freeze_blob_chunk_async(f.request);
    wire::FinalizeChunkRequest finalize;finalize.set_pool("logs");finalize.set_chunk_id(f.request.chunk_id());finalize.set_length(3);
    auto closing=f.worker.shard.finalize_chunk_async(finalize);
    check(!freezing.ready() && !closing.ready(),"Freeze blocked owner or released Blob row before persistence");
    f.freezer->gate.notify();freezing.get();
    unit::expect<master::Error>([&]{closing.get();});
    FreezeFixture next;next.freezer->paused=true;auto lost=next.worker.shard.freeze_blob_chunk_async(next.request);
    next.worker.instance.step_down();next.freezer->gate.notify();
    unit::expect<kv::Conflict>([&]{lost.get();});
    next.worker.instance.campaign();check(!next.locate().chunk().has_closed(),"former leader published frozen length");
}
void freeze_metadata_failure_retry(){
    FreezeFixture f;for(unsigned i=0;i<3;++i)f.f.voters[i]->online=false;
    unit::expect<std::exception>([&]{f.worker.shard.freeze_blob_chunk_async(f.request).get();});
    for(auto& voter:f.f.voters)voter->online=true;
    f.worker.instance.campaign();
    const auto result=f.worker.shard.freeze_blob_chunk_async(f.request).get();
    check(result.closed().length()==6 && f.locate().chunk().closed().length()==6,"retry after Freeze/metadata failure lost boundary");
}
void freeze_rejects_invalid_replica_results() {
    for(unsigned kind=0;kind<3;++kind) {
        FreezeFixture f; const auto capacity=f.locate().chunk().space().spec().chunk_size();
        if(kind==0)f.freezer->lengths={3};
        if(kind==1)f.freezer->lengths={3,3,3,3};
        if(kind==2)f.freezer->lengths={3,3,capacity+1};
        const auto applied=f.worker.instance.status().last_applied;
        unit::expect<kv::Corrupt>([&]{f.worker.shard.freeze_blob_chunk_async(f.request).get();});
        check(!f.locate().chunk().has_closed() && f.worker.instance.status().last_applied==applied,
              "invalid physical result changed Blob metadata");
        f.freezer->lengths={3,3,std::nullopt};
        check(f.worker.shard.freeze_blob_chunk_async(f.request).get().closed().length()==3,
              "invalid response retained a lock or poisoned retry");
    }
}
void freeze_never_shrinks_or_expands_committed_extent() {
    FreezeFixture f;
    wire::FinalizeChunkRequest close;close.set_pool("logs");close.set_chunk_id(f.request.chunk_id());
    close.set_length(6);close.set_freeze_pending(true);f.worker.shard.finalize_chunk_async(close).get();
    const auto applied=f.worker.instance.status().last_applied;
    f.freezer->lengths={3,5,std::nullopt};
    const auto error=unit::expect<master::Error>([&]{f.worker.shard.freeze_blob_chunk_async(f.request).get();});
    check(error.code()==wire::STORAGE_ERROR && f.worker.instance.status().last_applied==applied,
          "short replicas truncated the committed extent");
    f.freezer->lengths={9,9,9};
    const auto longer=f.worker.shard.freeze_blob_chunk_async(f.request).get();
    check(longer.closed().length()==6 && longer.closed().freeze_pending(),
          "longer unconfirmed tails expanded the logical length or cleared pending");
    f.freezer->lengths={6,6,6};
    const auto aligned=f.worker.shard.freeze_blob_chunk_async(f.request).get();
    check(aligned.closed().length()==6 && !aligned.closed().freeze_pending(),"aligned replicas did not clear pending");
    f.freezer->lengths={6,9,9};
    const auto retry=f.worker.shard.freeze_blob_chunk_async(f.request).get();
    check(!retry.closed().freeze_pending() && retry.blob().revision()==aligned.blob().revision(),
          "retry reversed a durable completed Freeze");
}
void freeze_serializes_same_blob_but_allows_other_rows() {
    FreezeFixture f;f.freezer->paused=true;
    auto freezing=f.worker.shard.freeze_blob_chunk_async(f.request);
    wire::AllocateChunksRequest allocate;allocate.set_pool("logs");allocate.set_count(1);
    allocate.set_seq_id(chunkstore::ChunkId::parse(f.request.chunk_id()).seq_id);allocate.set_request_id("while-freezing");
    auto allocation=f.worker.shard.allocate_chunks_async(allocate);
    mw::KVPutRequest put;put.set_pool("logs");put.set_key("independent");put.set_value("progress");put.set_request_id("independent-write");
    auto independent=f.worker.shard.put_kv_async(put);
    independent.get();
    check(!freezing.ready() && !allocation.ready(),"same Blob bypassed Freeze row lock");
    f.freezer->gate.notify();freezing.get();const auto added=allocation.get();
    check(added.chunks_size()==1 && added.chunks(0).chunk_id()!=f.request.chunk_id(),
          "queued allocation failed to continue after Freeze");
}
void freeze_rechecks_pg_epoch_before_publish() {
    FreezeFixture f;f.freezer->paused=true;
    auto operation=f.worker.shard.freeze_blob_chunk_async(f.request);
    auto snapshot=f.f.store.configuration_snapshot();const auto original=f.locate().chunk();
    snapshot.set_revision(snapshot.revision()+1);
    snapshot.mutable_catalog()->set_revision(snapshot.catalog().revision()+1);
    snapshot.mutable_catalog()->set_recovery_sequence(1);
    for(auto& state:*snapshot.mutable_catalog()->mutable_spaces())if(state.space().id()==f.pool.space_id()) {
        auto* pg=state.add_overrides();*pg=original.pg();pg->set_epoch(1);
    }
    // Apply an authoritative topology update while Freeze replies are pending.
    try {f.f.store.apply_configuration(snapshot);}
    catch(...) {f.freezer->gate.notify();try{operation.get();}catch(...){}throw;}
    f.freezer->gate.notify();
    const auto error=unit::expect<master::Error>([&]{operation.get();});
    check(error.code()==wire::CONFLICT && !f.locate().chunk().has_closed(),
          "old PG epoch replies published a length");
    f.freezer->paused=false;
    check(f.worker.shard.freeze_blob_chunk_async(f.request).get().closed().length()==6,
          "Freeze could not retry against the new PG epoch");
}
void freeze_checkpoint_restores_boundary_and_revision() {
    FreezeFixture f;
    const auto result=f.worker.shard.freeze_blob_chunk_async(f.request).get();
    f.worker.db.Checkpoint();f.worker.instance.heartbeat();
    Worker replacement(f.f.replicas,f.f.store,f.pool.shard_ids(0),f.pool.space_id(),false,f.pool.id(),&f.f.clock,{},f.freezer);
    replacement.instance.campaign();const auto applied=replacement.instance.status().last_applied;
    const auto restored=replacement.shard.freeze_blob_chunk_async(f.request).get();
    check(restored.closed().SerializeAsString()==result.closed().SerializeAsString() &&
          restored.blob().revision()==result.blob().revision() && replacement.instance.status().last_applied==applied,
          "checkpoint/takeover lost extent or rewrote an already completed Freeze");
}
void graceful_handoff_atomic_metadata_and_ack(){
    FreezeFixture f;const auto shard=f.pool.shard_ids(0);
    mw::GrantLeaseRequest grant;grant.set_pool("logs");grant.set_shard_id(shard);grant.set_session_id("old-sdk");grant.set_request_id("session");grant.set_ttl_ms(60000);
    const auto lease=f.worker.shard.grant_lease_async(grant).get().lease();
    mw::BeginNotifyRequest begin;begin.set_pool("logs");begin.set_shard_id(shard);begin.set_topic("blob.handoff");begin.set_payload(f.request.chunk_id());begin.set_request_id("handoff");
    auto* target=begin.add_targets();target->set_lease_id(lease.id());target->set_generation(lease.generation());
    const auto round=f.worker.shard.begin_notify_async(begin).get().notification();
    mw::AckNotifyRequest ack;ack.set_pool("logs");ack.set_shard_id(shard);ack.set_notify_id(round.id());
    auto* identity=ack.mutable_lease();identity->set_pool("logs");identity->set_shard_id(shard);identity->set_lease_id(lease.id());identity->set_generation(lease.generation());identity->set_session_id(lease.session_id());
    unit::expect<master::Error>([&]{f.worker.shard.ack_notify_async(ack).get();});
    check(!f.locate().chunk().has_closed(),"receipt ACK wrote a boundary");
    auto* result=ack.mutable_blob_handoff();result->set_chunk_id(f.request.chunk_id());result->set_length(3);result->set_writer_stopped(true);
    auto invalid=ack;invalid.mutable_lease()->set_session_id("impostor");
    unit::expect<kv::CoordinationError>([&]{f.worker.shard.ack_notify_async(invalid).get();});
    check(!f.locate().chunk().has_closed(),"wrong session changed metadata");
    for(unsigned i=0;i<3;++i)f.f.voters[i]->online=false;
    unit::expect<std::exception>([&]{f.worker.shard.ack_notify_async(ack).get();});
    for(auto& voter:f.f.voters)voter->online=true;
    f.worker.instance.campaign();
    mw::GetNotifyRequest recovered_get;recovered_get.set_pool("logs");recovered_get.set_shard_id(shard);recovered_get.set_notify_id(round.id());
    const auto recovered_round=f.worker.shard.get_notify_async(recovered_get).get().notification();
    const bool recovered_ack=recovered_round.state()==mw::Notification::COMPLETE;
    // A failed/ambiguous write may be adopted by election recovery. Neither
    // possible outcome may expose just the ACK or just the metadata boundary.
    check(f.locate().chunk().has_closed()==recovered_ack,"recovered ACK and boundary were not atomic");
    const auto before=f.worker.instance.status().last_applied;
    const auto response=f.worker.shard.ack_notify_async(ack).get();
    check(response.notification().state()==mw::Notification::COMPLETE && response.notification().acknowledgements(0).blob_handoff().length()==3,"typed handoff result was not delivered");
    check(f.worker.instance.status().last_applied==before+(recovered_ack?0:1) && f.locate().chunk().closed().length()==3,"length and execution ACK were not one atomic apply");
    check(f.freezer->calls==0,"live handoff queried FServers");
    check(f.worker.shard.ack_notify_async(ack).get().revision()==response.revision(),"handoff retry wrote again");
    invalid=ack;invalid.mutable_blob_handoff()->set_length(4);
    unit::expect<kv::CoordinationError>([&]{f.worker.shard.ack_notify_async(invalid).get();});
    Worker follower(f.f.replicas,f.f.store,shard,f.pool.space_id(),false,f.pool.id(),&f.f.clock);follower.instance.campaign();
    mw::GetNotifyRequest get;get.set_pool("logs");get.set_shard_id(shard);get.set_notify_id(round.id());
    check(follower.shard.get_notify_async(get).get().notification().acknowledgements(0).blob_handoff().length()==3,"handoff length ACK lost after takeover");
}
void handoff_rejects_invalid_execution_and_racing_freeze() {
    for(unsigned kind=0;kind<5;++kind) {
        FreezeFixture f;const auto shard=f.pool.shard_ids(0);
        mw::GrantLeaseRequest grant;grant.set_pool("logs");grant.set_shard_id(shard);
        grant.set_session_id("writer");grant.set_request_id("grant");grant.set_ttl_ms(60000);
        const auto lease=f.worker.shard.grant_lease_async(grant).get().lease();
        mw::BeginNotifyRequest begin;begin.set_pool("logs");begin.set_shard_id(shard);
        begin.set_request_id("handoff");begin.set_topic(kind==2?"unrelated":"blob.handoff");
        begin.set_payload(kind==3?"another-chunk":f.request.chunk_id());
        auto* target=begin.add_targets();target->set_lease_id(lease.id());target->set_generation(lease.generation());
        const auto round=f.worker.shard.begin_notify_async(begin).get().notification();
        mw::AckNotifyRequest ack;ack.set_pool("logs");ack.set_shard_id(shard);ack.set_notify_id(round.id());
        auto* identity=ack.mutable_lease();identity->set_pool("logs");identity->set_shard_id(shard);
        identity->set_lease_id(lease.id());identity->set_generation(lease.generation());identity->set_session_id(lease.session_id());
        auto* handoff=ack.mutable_blob_handoff();handoff->set_chunk_id(f.request.chunk_id());
        handoff->set_length(kind==1?f.locate().chunk().space().spec().chunk_size()+1:3);handoff->set_writer_stopped(kind!=0);
        if(kind==4) {
            f.freezer->paused=true;auto freeze=f.worker.shard.freeze_blob_chunk_async(f.request);
            auto acknowledgement=f.worker.shard.ack_notify_async(ack);
            const bool serialized=!freeze.ready() && !acknowledgement.ready();
            f.freezer->gate.notify();freeze.get();
            unit::expect<master::Error>([&]{acknowledgement.get();});
            check(serialized,"handoff bypassed an in-flight Freeze");
            check(f.locate().chunk().closed().length()==6,"racing handoff overwrote frozen boundary");
        } else {
            unit::expect<master::Error>([&]{f.worker.shard.ack_notify_async(ack).get();});
            check(!f.locate().chunk().has_closed(),"invalid handoff published a boundary");
        }
        mw::GetNotifyRequest get;get.set_pool("logs");get.set_shard_id(shard);get.set_notify_id(round.id());
        const auto retained=f.worker.shard.get_notify_async(get).get().notification();
        check(retained.state()==mw::Notification::PENDING && retained.acknowledgements_size()==0,
              "failed handoff left a successful execution ACK");
    }
}
void queued_blob_creation_extensions_and_finalize() {
    Fixture f; const auto pool = f.create("logs", 1); auto& w = f.owner(pool, "blob");
    wire::CreateBlobRequest create; create.set_pool("logs"); create.set_blob_name("blob"); create.set_request_id("make"); create.set_preallocate_chunks(1);
    f.pause();
    auto first = w.shard.create_blob_async(create);
    auto retry = w.shard.create_blob_async(create);
    auto changed = create; changed.set_request_id("different");
    auto conflict = w.shard.create_blob_async(changed);
    changed.set_blob_name("other");
    auto other = w.shard.create_blob_async(changed);
    check(!first.ready() && !retry.ready() && !other.ready(), "create blocked its caller or skipped sequence lock");
    unit::expect<kv::Conflict>([&] { w.shard.collect_expired_requests(); });
    f.drain(first, retry, conflict, other); const auto made = first.get();
    check(retry.get().SerializeAsString() == made.SerializeAsString(), "concurrent create retry duplicated metadata");
    unit::expect<master::Error>([&] { conflict.get(); });
    const auto second = other.get();
    check(made.blob().seq_id() != second.blob().seq_id() && w.instance.status().last_applied == 2,
          "concurrent creates reused sequence or logged retry");
    wire::AllocateChunksRequest extend; extend.set_pool("logs"); extend.set_seq_id(made.blob().seq_id()); extend.set_count(2); extend.set_request_id("extend-1");
    auto e1 = w.shard.allocate_chunks_async(extend);
    extend.set_count(3); extend.set_request_id("extend-2"); auto e2 = w.shard.allocate_chunks_async(extend);
    wire::FinalizeChunkRequest finish; finish.set_pool("logs"); finish.set_chunk_id(made.chunks(0).chunk_id()); finish.set_length(7); finish.set_freeze_pending(true);
    auto closed = w.shard.finalize_chunk_async(finish);
    finish.set_length(8); auto bad_close = w.shard.finalize_chunk_async(finish);
    f.drain(e1, e2, closed, bad_close); auto one = e1.get(); auto two = e2.get(); closed.get();
    unit::expect<master::Error>([&] { bad_close.get(); });
    std::set<std::string> ids;
    for (const auto* response : {&one, &two}) for (const auto& chunk : response->chunks()) check(ids.insert(chunk.chunk_id()).second, "queued allocation reused Chunk ID");
    wire::GetBlobRequest get; get.set_pool("logs"); get.set_seq_id(made.blob().seq_id());
    const auto blob = w.shard.get_blob_async(get).get().blob();
    check(blob.chunk_count() == 6 && blob.revision() == 4 && w.instance.status().last_applied == 5,
          "queued Blob RMW lost chunk_count/revision or committed conflicting finalize");
}
void queued_kv_rows_and_exact_dedup_lsn() {
    Fixture f; const auto pool = f.create("logs", 1); auto& w = f.owner(pool, "a");
    // Initialize the catalog before testing independent rows, so a layout Put
    // does not incidentally serialize the first two requests.
    mw::KVPutRequest init; init.set_pool("logs"); init.set_key("init"); w.shard.put_kv_async(init).get();
    f.pause();
    mw::KVPutRequest request; request.set_pool("logs"); request.set_key("a"); request.set_value("first"); request.set_request_id("same-id");
    auto first = w.shard.put_kv_async(request); auto retry = w.shard.put_kv_async(request);
    auto b = request; b.set_key("b"); b.set_request_id("b-id"); auto independent = w.shard.put_kv_async(b);
    auto changed = request; changed.set_key("different"); auto conflict = w.shard.put_kv_async(changed);
    auto last = request; last.set_value("last"); last.set_request_id("last-id"); auto overwrite = w.shard.put_kv_async(last);
    check(!independent.ready() && !retry.ready() && !overwrite.ready(), "async KV call did not queue");
    f.drain(first, retry, independent, conflict, overwrite); const auto lsn = first.get().lsn();
    check(retry.get().lsn() == lsn, "same request_id got two LSNs");
    unit::expect<master::Error>([&] { conflict.get(); });
    const auto b_lsn = independent.get().lsn();
    const auto last_lsn = overwrite.get().lsn();
    check(lsn == 2 && b_lsn == 3 && last_lsn == 4, "independent/same-row submission order lost");
    check(w.shard.put_kv_async(b).get().lsn() == b_lsn && w.shard.put_kv_async(last).get().lsn() == last_lsn,
          "dedup receipt guessed LSN before earlier proposals completed");
    mw::KVGetRequest get; get.set_pool("logs"); get.set_key("a");
    check(w.shard.get_kv_async(get).get().value() == "last", "same-row updates were reordered");
    get.set_key("different"); check(!w.shard.get_kv_async(get).get().found(), "conflicting idempotency token mutated a row");
}

void blob_precheck_and_kv_double_check() {
    Fixture f; const auto pool = f.create("logs", 1); auto& w = f.owner(pool, "item");
    wire::CreateBlobRequest create; create.set_pool("logs"); create.set_blob_name("item");
    wire::CreateBlobResponse made; w.shard.create_blob(create, made);
    mw::KVPutRequest put; put.set_pool("logs"); put.set_key("item"); put.set_value("value");
    mw::KVWriteResponse written; w.shard.put_kv(put, written);
    wire::GetBlobRequest blob; blob.set_pool("logs"); blob.set_blob_name("item");
    wire::GetBlobResponse found;
    const auto io = [&] { unsigned calls = 0; for (const auto& v : f.voters) calls += v->calls; return calls; };
    const auto before_io = io(); auto before_clock = f.clock.reads;
    w.shard.get_blob(blob, found);
    check(found.blob().seq_id() == made.blob().seq_id() && f.clock.reads == before_clock + 1,
          "Blob did not perform exactly one pre-read lease check");
    mw::KVGetRequest get; get.set_pool("logs"); get.set_key("item"); mw::KVGetResponse value;
    before_clock = f.clock.reads; w.shard.get_kv(get, value);
    check(value.value() == "value" && f.clock.reads == before_clock + 2, "KV omitted its post-read check");
    mw::KVScanRequest scan; scan.set_pool("logs"); scan.set_shard_id(pool.shard_ids(0));
    mw::KVScanResponse page; before_clock = f.clock.reads; w.shard.scan_kv(scan, page);
    check(page.entries_size() == 1 && f.clock.reads == before_clock + 2 && io() == before_io,
          "lease reads contacted storage or Scan omitted its postcheck");
    const auto saved = value.SerializeAsString();
    const auto after_read = f.clock.reads + 2;
    f.clock.on_read = [&](unsigned count) { if (count == after_read) f.clock.advance(fha::read_lease_duration); };
    unit::expect<fha::Conflict>([&] { w.shard.get_kv(get, value); });
    check(value.SerializeAsString() == saved, "expired KV read published a partial response");
    f.clock.on_read = {};
    unit::expect<fha::Conflict>([&] { w.shard.get_blob(blob, found); });
    w.instance.heartbeat();
    const auto saved_page = page.SerializeAsString(); const auto after_scan = f.clock.reads + 2;
    f.clock.on_read = [&](unsigned count) {
        if (count == after_scan) { f.clock.on_read = {}; w.instance.campaign(); }
    };
    unit::expect<fha::Conflict>([&] { w.shard.scan_kv(scan, page); });
    check(page.SerializeAsString() == saved_page, "term-changing Scan published a partial response");
    w.shard.get_blob(blob, found); // The new generation has a fresh read lease.
}

void dedup_expiration_is_replicated_and_atomic() {
    Fixture f; const auto pool = f.create("logs", 1); const auto id = pool.shard_ids(0);
    std::uint64_t now = 10000; meta::DedupOptions options{1000, [&] { return now; }};
    Worker a(f.replicas, f.store, id, pool.space_id(), true, pool.id(), &f.clock, options);
    mw::KVPutRequest put; put.set_pool("logs"); put.set_key("item"); put.set_value("v1"); put.set_request_id("retry");
    mw::KVWriteResponse first, repeated; a.shard.put_kv(put, first);
    now = 10999; a.shard.put_kv(put, repeated); check(repeated.lsn() == first.lsn(), "dedup expired before deadline");
    check(a.shard.collect_expired_requests() == 0, "GC deleted unexpired request");
    Worker b(f.replicas, f.store, id, pool.space_id(), false, pool.id(), &f.clock, options);
    a.instance.step_down(); b.instance.campaign(); b.shard.put_kv(put, repeated); check(repeated.lsn() == first.lsn(), "takeover lost dedup");
    now = 11000;
    check(b.shard.collect_expired_requests() == 1, "deadline GC did not delete expired request");
    b.instance.heartbeat(); a.instance.catch_up();
    const auto before = a.db.Scan("fmaster/dedup-", {}, 100, {kv::ReadConsistency::Local});
    check(before.empty(), "follower retained expired dedup index");
    put.set_value("v2"); b.shard.put_kv(put, repeated); check(repeated.lsn() > first.lsn(), "expired request ID was not reusable");
    // Expired key reuse before the collector runs must replace the old index.
    now = 12000; put.set_value("v3"); b.shard.put_kv(put, repeated);
    check(b.shard.collect_expired_requests() == 0, "stale index deleted renewed request");
    b.instance.snapshot(); a.instance.catch_up();
    now = 13000;
    for (unsigned i = 0; i < 3; ++i) f.voters[i]->online = false;
    unit::expect<fha::Unavailable>([&] { b.shard.collect_expired_requests(); });
    check(b.db.Scan("fmaster/dedup-gc/", {}, 100, {kv::ReadConsistency::Local}).size() == 1,
          "failed quorum GC mutated the local FSM");
    for (auto& voter : f.voters) voter->online = true;
    a.instance.campaign(); a.shard.collect_expired_requests();
    check(a.db.Scan("fmaster/dedup-gc/", {}, 100, {kv::ReadConsistency::Local}).empty(), "GC did not resume after failure");
    mw::KVGetRequest get; get.set_pool("logs"); get.set_key("item"); mw::KVGetResponse value;
    a.shard.get_kv(get, value); check(value.value() == "v3", "dedup GC deleted user data");
}

void permanent_dedup_has_no_expiration() {
    Fixture f; const auto pool = f.create("logs", 1); const auto id = pool.shard_ids(0);
    std::uint64_t now = 10000;
    Worker b(f.replicas, f.store, id, pool.space_id(), true, pool.id(), &f.clock, {0, [&] { return now; }});
    auto& permanent = b.shard;
    mw::KVPutRequest put; put.set_pool("logs"); put.set_key("item"); put.set_value("v"); put.set_request_id("permanent");
    mw::KVWriteResponse first, second; permanent.put_kv(put, first); now += 1000000000;
    permanent.collect_expired_requests(); permanent.put_kv(put, second);
    check(first.lsn() == second.lsn(), "zero retention must preserve new dedup IDs permanently");
}

void atomic_space_resources_and_retry() {
    Fixture f;
    const auto space = f.data();
    check(space.bound_pgs() == 37 && space.shard_ids().empty() && !space.routing_version(), "Space must bind only PGs");
    check(f.replication.saved.topology().metadata().shards().empty(), "Space creation started Shards");
    const auto original = f.replication.saved.SerializeAsString();
    f.replication.fail = true; unit::expect<master::Error>([&] { f.create(); });
    check(f.replication.saved.SerializeAsString() == original, "failed Pool create consumed IDs or PGs");
    f.store.apply_configuration(f.replication.saved); f.replication.fail = false; f.replication.lost = true;
    unit::expect<master::Error>([&] { f.create(); }); f.store.apply_configuration(f.replication.saved); f.replication.lost = false;
    const auto commits = f.replication.calls; auto a = f.create(); check(f.replication.calls == commits, "lost-reply retry allocated twice");
    check(a.space() == "data" && a.space_id() == space.id() && a.shard_ids_size() == 4 && a.routing_version() == 2, "Pool resource counts wrong");
    std::map<std::string, unsigned> loads;
    for (const auto& s : f.replication.saved.topology().metadata().shards()) { check(s.provisioning() && s.space_id() == a.space_id() && s.has_pool_id() && s.pool_id() == a.id() && s.fmeta_ids_size() == 2, "Shard ownership/provisioning missing"); for (const auto& m : s.fmeta_ids()) ++loads[m]; }
    for (const auto& [id, count] : loads) { (void)id; check(count == 2, "initial Shard placement not balanced"); }
    auto b = f.create("other", 2); check(b.space_id() == a.space_id() && b.id() != a.id() && b.shard_ids(0) > a.shard_ids(3), "shared Space reused Pool/Shard IDs");
    check(f.store.pool_metadata("logs").SerializeAsString() == a.SerializeAsString(), "new Pool remapped old hash destinations");
    check(f.store.space_metadata("data").SerializeAsString() == space.SerializeAsString(), "Pool creation consumed PGs");
    wire::ListPoolsRequest list; list.set_space("data"); wire::ListPoolsResponse pools; f.store.list_pools(list, pools);
    check(pools.pools_size() == 2, "shared Space Pool list wrong");
    unit::expect<master::Error>([&] { f.create("logs", 3); });
    unit::expect<master::Error>([&] { f.create("logs", 4, "different"); });
    unit::expect<master::Error>([&] { f.create("bad", 0); });
    unit::expect<master::Error>([&] { f.create("bad", chunkstore::ChunkId::max_shard + 1); });
    wire::CreatePoolRequest invalid; invalid.set_name("bad"); invalid.set_space("missing"); invalid.set_shard_count(1); wire::PoolResponse reply;
    unit::expect<master::Error>([&] { f.store.create_pool(invalid, reply); });
    invalid.set_space("metaspace"); unit::expect<master::Error>([&] { f.store.create_pool(invalid, reply); });
    invalid.set_space("data"); invalid.set_expected_revision(0); unit::expect<master::Error>([&] { f.store.create_pool(invalid, reply); });
    const auto revision = f.replication.saved.topology().revision();
    f.store.complete_shard_provisioning(a.shard_ids(0), revision);
    auto changed = f.replication.saved.topology(); changed.mutable_metadata()->mutable_shards(0)->set_provisioning(true);
    wire::ApplyConfigRequest undo; *undo.mutable_topology() = changed;
    unit::expect<master::Error>([&] { f.store.apply_config(undo); });
}

wire::CreateBlobRequest blob_request(const std::string& name) {
    wire::CreateBlobRequest r; r.set_pool("logs"); r.set_blob_name(name); r.set_preallocate_chunks(3); r.set_request_id("create-" + name); return r;
}
void managed_shards_and_retries() {
    Fixture f;
    wire::ResolveFHARequest request; request.set_name("vecdb");
    for (unsigned i = 0; i < 5; ++i) request.add_voters("127.0.0.1:" + std::to_string(19100 + i));
    wire::ResolveFHAResponse result;
    unit::expect<master::Error>([&] { f.store.resolve_fha(request, result); });
    request.set_create(true);
    f.replication.lost = true;
    unit::expect<master::Error>([&] { f.store.resolve_fha(request, result); });
    f.store.apply_configuration(f.replication.saved); f.replication.lost = false;
    const auto commits = f.replication.calls;
    f.store.resolve_fha(request, result);
    check(commits == f.replication.calls && result.shard_id() == 1 &&
          result.root_chunk_id() == chunkstore::metaspace::root(1), "ambiguous registration reused Shard");
    auto pool = f.create("wide", 257);
    check(pool.shard_ids(0) == 2 && pool.shard_ids(256) == 258, "Pool and external FHA overlap");
    request.set_name("next"); f.store.resolve_fha(request, result);
    check(result.shard_id() == 259, "external group reused a Pool Shard");
    request.set_voters(0, "127.0.0.1:9000");
    unit::expect<master::Error>([&] { f.store.resolve_fha(request, result); });
    const auto high = pool.shard_ids(256);
    std::string name;
    for (unsigned n = 0; ; ++n) {
        name = "wide-" + std::to_string(n);
        if (meta::name_shard(pool, name) == high) break;
    }
    auto& w = f.worker(pool, high);
    auto create = blob_request(name); create.set_pool(pool.name());
    wire::CreateBlobResponse made; w.shard.create_blob(create, made);
    check(made.blob().seq_id() == chunkstore::ChunkId::sequence(high, 1), "high Shard ID truncated");
    for (const auto& route : made.chunks()) {
        const auto id = chunkstore::ChunkId::parse(route.chunk_id());
        check(id.shard_id() == high && id.local_sequence() == 1 && id.pg() == route.pg().id(), "packed Shard route");
    }
}
void named_blobs_and_namespace_isolation() {
    Fixture f; auto space = f.create(); auto& owner = f.owner(space, "photo.jpg");
    auto request = blob_request("photo.jpg"); wire::CreateBlobResponse created; owner.shard.create_blob(request, created);
    check(created.blob().blob_name() == "photo.jpg" && created.blob().shard_id() == meta::name_shard(space, "photo.jpg") &&
        meta::sequence_shard(created.blob().seq_id()) == created.blob().shard_id(), "named Blob routing mismatch");
    wire::CreateBlobResponse replay; owner.shard.create_blob(request, replay); check(replay.SerializeAsString() == created.SerializeAsString(), "create retry changed Blob");
    request.clear_request_id(); unit::expect<master::Error>([&] { owner.shard.create_blob(request, replay); });
    wire::GetBlobRequest get; get.set_pool("logs"); get.set_blob_name("photo.jpg"); wire::GetBlobResponse found;
    owner.shard.get_blob(get, found); check(found.blob().seq_id() == created.blob().seq_id(), "name index missing");
    for (auto id : space.shard_ids()) if (id != created.blob().shard_id()) {
        check(unit::expect<master::Error>([&] { f.worker(space, id).shard.create_blob(request, replay); }).code() == wire::WRONG_SHARD, "wrong shard accepted Blob name"); break;
    }
    mw::KVPutRequest put; put.set_pool("logs"); put.set_key("photo.jpg"); put.set_value("user value"); mw::KVWriteResponse written;
    owner.shard.put_kv(put, written); owner.shard.get_blob(get, found); check(found.blob().seq_id() == created.blob().seq_id(), "user key replaced Blob metadata");
    put.set_key("fmaster/layout"); f.owner(space, put.key()).shard.put_kv(put, written);
    auto other = f.create("other", 1); auto second = blob_request("photo.jpg"); second.set_pool("other");
    wire::CreateBlobResponse distinct; f.owner(other, "photo.jpg").shard.create_blob(second, distinct);
    check(distinct.blob().seq_id() != created.blob().seq_id(), "global Blob sequence collision");
    check(distinct.blob().space_id() == created.blob().space_id() && distinct.blob().pool_id() != created.blob().pool_id(), "Pools must share data Space but isolate metadata");
    put.set_pool("other"); put.set_key("photo.jpg"); put.set_value("second value"); put.set_request_id("same-token");
    f.owner(other, put.key()).shard.put_kv(put, written);
    put.set_pool("logs"); put.set_value("first value"); owner.shard.put_kv(put, written);
    mw::KVGetRequest read; read.set_pool("logs"); read.set_key(put.key()); mw::KVGetResponse value;
    owner.shard.get_kv(read, value); check(value.value() == "first value", "shared Space KV collision");
    read.set_pool("other"); f.owner(other, read.key()).shard.get_kv(read, value); check(value.value() == "second value", "cross-Pool dedup collision");
    unit::expect<master::Error>([&] { owner.shard.get_kv(read, value); });
    auto wrong = get; wrong.clear_blob_name(); wrong.set_seq_id(created.blob().seq_id()); wrong.set_pool("other");
    unit::expect<master::Error>([&] { owner.shard.get_blob(wrong, found); });
    wrong = get; wrong.clear_pool(); wrong.set_space("data");
    unit::expect<master::Error>([&] { owner.shard.get_blob(wrong, found); });
    owner.shard.get_blob(get, found); check(found.blob().blob_name() == "photo.jpg", "new Space invalidated old catalog layout");
}
void kv_batches_binary_paging_and_failover() {
    Fixture f; auto space = f.create(); const std::string key("key\0\xff", 5); auto& a = f.owner(space, key);
    mw::KVPutRequest put; put.set_pool("logs"); put.set_key(key); put.set_value(std::string("v\0x", 3)); put.set_request_id("put-first");
    mw::KVWriteResponse first, again; a.shard.put_kv(put, first); a.shard.put_kv(put, again); check(first.lsn() == again.lsn(), "KV retry appended again");
    put.set_value("conflicting"); unit::expect<master::Error>([&] { a.shard.put_kv(put, again); });
    mw::KVGetRequest get; get.set_pool("logs"); get.set_key(key); mw::KVGetResponse found; a.shard.get_kv(get, found);
    check(found.found() && found.value() == std::string("v\0x", 3), "binary KV value changed");
    std::vector<std::string> keys;
    for (unsigned i = 0; keys.size() < 5; ++i) { const auto k = "scan/" + std::to_string(i); if (meta::name_shard(space, k) == first.shard_id()) keys.push_back(k); }
    std::sort(keys.begin(), keys.end()); mw::KVWriteRequest batch; batch.set_pool("logs"); batch.set_request_id("batch");
    for (const auto& k : keys) { auto* m = batch.add_mutations(); m->set_key(k); m->set_value(k); }
    auto* gone = batch.add_mutations(); gone->set_key(key); gone->set_operation(mw::KVMutation::DELETE);
    auto* last = batch.add_mutations(); last->set_key(key); last->set_value("");
    a.shard.write_kv(batch, again); check(again.lsn() == first.lsn() + 1, "batch was not one atomic proposal");
    a.shard.get_kv(get, found); check(found.found() && found.value().empty(), "empty value confused with missing");
    mw::KVScanRequest scan; scan.set_pool("logs"); scan.set_shard_id(first.shard_id()); scan.set_prefix("scan/"); scan.set_limit(2);
    std::vector<std::string> scanned;
    for (;;) { mw::KVScanResponse page; a.shard.scan_kv(scan, page); for (const auto& e : page.entries()) scanned.push_back(e.key()); if (!page.has_next_after()) break; scan.set_start_after(page.next_after()); }
    check(scanned == keys, "pagination omitted or duplicated keys");
    std::string other = "other"; while (meta::name_shard(space, other) == first.shard_id()) other += 'x';
    batch.clear_request_id(); batch.add_mutations()->set_key(other);
    const auto before = a.instance.status().last_applied;
    check(unit::expect<master::Error>([&] { a.shard.write_kv(batch, again); }).code() == wire::WRONG_SHARD && a.instance.status().last_applied == before, "cross-shard batch partially committed");
    a.instance.heartbeat();
    Worker b(f.replicas, f.store, first.shard_id(), space.space_id(), false, space.id(), &f.clock); get.set_allow_stale(true); b.shard.get_kv(get, found); check(found.found(), "follower did not apply KV");
    get.set_allow_stale(false); check(unit::expect<master::Error>([&] { b.shard.get_kv(get, found); }).code() == wire::NOT_LEADER, "follower strong read succeeded");
    b.instance.campaign(); mw::KVDeleteRequest del; del.set_pool("logs"); del.set_key(key); del.set_request_id("delete"); b.shard.delete_kv(del, again);
    b.shard.get_kv(get, found); check(!found.found(), "new leader delete failed");
    b.instance.snapshot(); Worker restored(f.replicas, f.store, first.shard_id(), space.space_id(), false, space.id(), &f.clock);
    get.set_allow_stale(true); restored.shard.get_kv(get, found); check(!found.found(), "checkpoint restore resurrected deleted value");
    for (unsigned i = 0; i < 3; ++i) f.voters[i]->online = false;
    put.clear_request_id(); put.set_value("must-not-apply"); unit::expect<std::exception>([&] { b.shard.put_kv(put, again); });
    b.shard.get_kv(get, found); check(!found.found(), "failed quorum applied KV early");
}
void large_scan_budget_and_invalid_writes() {
    Fixture f; const auto space = f.create("logs", 1); auto& w = f.owner(space, "");
    mw::KVWriteResponse result;
    mw::KVPutRequest put; put.set_pool("logs"); put.set_key(""); put.set_value("");
    w.shard.put_kv(put, result);
    mw::KVGetRequest get; get.set_pool("logs"); mw::KVGetResponse value;
    w.shard.get_kv(get, value); check(value.found() && value.value().empty(), "empty key/value rejected");
    const auto before = w.instance.status().last_applied;
    mw::KVWriteRequest invalid; invalid.set_pool("logs");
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
    mw::KVScanRequest scan; scan.set_pool("logs"); scan.set_shard_id(space.shard_ids(0)); scan.set_prefix("large/"); scan.set_limit(1024);
    for (unsigned i = 0; i < 3; ++i) {
        mw::KVScanResponse page; w.shard.scan_kv(scan, page);
        check(page.entries_size() == 1 && page.entries(0).key() == "large/" + std::to_string(i) && page.entries(0).value() == put.value(), "byte-bounded scan lost data or exceeded budget");
        check(page.has_next_after() == (i != 2), "byte-bounded pagination cursor incorrect");
        scan.set_start_after(page.next_after());
    }
    bool more = false;
    const auto bounded = w.db.Scan("fuser/pool/", std::nullopt, 1024, {kv::ReadConsistency::Local, 1}, &more);
    check(bounded.size() == 1 && more, "small byte budget failed to make progress");
}
void legacy_named_space_keeps_its_namespace() {
    Fixture f; auto pool = f.create();
    auto old = f.replication.saved; old.set_revision(old.revision() + 1);
    old.mutable_catalog()->clear_pools();
    auto* space = old.mutable_catalog()->mutable_spaces(0)->mutable_space();
    space->set_routing_version(2); *space->mutable_shard_ids() = pool.shard_ids();
    for (auto& shard : *old.mutable_topology()->mutable_metadata()->mutable_shards()) shard.clear_pool_id();
    f.replication.saved = old; f.store.apply_configuration(old);
    const auto id = meta::name_shard(*space, "old");
    Worker worker(f.replicas, f.store, id, space->id(), true, {}, &f.clock);
    wire::CreateBlobRequest create; create.set_space("data"); create.set_blob_name("old");
    wire::CreateBlobResponse made; worker.shard.create_blob(create, made);
    check(!made.blob().has_pool_id(), "legacy Blob was relabeled with a Pool");
    mw::KVPutRequest put; put.set_space("data"); put.set_key("old"); put.set_value("legacy-value");
    mw::KVWriteResponse written; worker.shard.put_kv(put, written);
    wire::CreatePoolRequest request; request.set_name("new"); request.set_space("data"); request.set_shard_count(1);
    wire::PoolResponse newer; f.store.create_pool(request, newer);
    mw::KVGetRequest get; get.set_space("data"); get.set_key("old"); mw::KVGetResponse found;
    worker.shard.get_kv(get, found); check(found.value() == "legacy-value", "Pool creation remapped legacy KV");
    worker.instance.heartbeat();
    Worker follower(f.replicas, f.store, id, space->id(), false, {}, &f.clock);
    get.set_allow_stale(true); follower.shard.get_kv(get, found); check(found.value() == "legacy-value", "legacy replay changed namespace");
    wire::GetBlobRequest blob; blob.set_space("data"); blob.set_blob_name("old"); blob.set_allow_stale(true); wire::GetBlobResponse restored;
    follower.shard.get_blob(blob, restored); check(restored.blob().seq_id() == made.blob().seq_id(), "legacy name index lost");
}

void pool_picker_balances_creates_extensions_and_retries() {
    Fixture f; const auto a = f.create("logs", 4), b = f.create("other", 2);
    std::map<unsigned, unsigned> histogram;
    std::set<std::string> ids;
    auto record = [&](const auto& routes) { for (const auto& r : routes) {
        check(ids.insert(r.chunk_id()).second, "picker reused a recorded Chunk ID"); ++histogram[r.pg().id()];
    } };
    for (unsigned i = 0; i < 24; ++i) {
        const auto& pool = i % 2 ? a : b; const auto name = "balanced-" + std::to_string(i);
        auto& owner = f.owner(pool, name);
        wire::CreateBlobRequest create; create.set_pool(pool.name()); create.set_blob_name(name); create.set_preallocate_chunks(2); create.set_request_id(name);
        wire::CreateBlobResponse made, replay; owner.shard.create_blob(create, made); record(made.chunks());
        owner.shard.create_blob(create, replay); check(made.SerializeAsString() == replay.SerializeAsString(), "create retry repicked PGs");
        wire::AllocateChunksRequest extend; extend.set_pool(pool.name()); extend.set_seq_id(made.blob().seq_id()); extend.set_count(2);
        extend.set_start_cursor(made.next_cursor()); extend.set_request_id(name + "-extend");
        wire::AllocateChunksResponse more, repeated; owner.shard.allocate_chunks(extend, more); record(more.chunks());
        owner.shard.allocate_chunks(extend, repeated); check(more.SerializeAsString() == repeated.SerializeAsString(), "extend retry repicked PGs");
        extend.clear_request_id(); owner.shard.allocate_chunks(extend, repeated);
        check(more.SerializeAsString() == repeated.SerializeAsString(), "cursor-only retry repicked PGs");
    }
    check(ids.size() == 96 && histogram.size() == 37, "Pool picker did not cover all PGs");
    for (const auto& [pg, n] : histogram) { (void)pg; check(n == 2 || n == 3, "cross-Pool/shard allocations or retries biased rotation"); }

    const auto& pool = b; const auto name = std::string("takeover-blob"); auto& old = f.owner(pool, name);
    wire::CreateBlobRequest create; create.set_pool(pool.name()); create.set_blob_name(name); create.set_request_id(name); create.set_preallocate_chunks(2);
    wire::CreateBlobResponse made, retry; old.shard.create_blob(create, made);
    // A new FMeta projection has a fresh picker seed and no transient history.
    master::Store renewed(f.directory.path / "new-owner", {}, std::chrono::hours(1));
    renewed.enable_fha_blob_catalog(); renewed.enable_fha_configuration("named-config");
    const auto configuration = f.store.configuration_snapshot(); renewed.apply_configuration(configuration);
    for (const auto& server : configuration.topology().servers()) {
        wire::HeartbeatReport report; report.set_server_id(server.id()); report.set_endpoint(server.endpoint());
        report.set_config_revision(configuration.topology().revision());
        for (const auto& d : server.disks()) { auto* disk = report.add_disks(); disk->set_id(d.id()); disk->set_path(d.path()); disk->set_healthy(true);
            disk->set_total_bytes(1000000); disk->set_free_bytes(900000); disk->set_available_bytes(800000); }
        fmaster_test::admit_writes(report);
        renewed.record_heartbeat(report);
    }
    Worker successor(f.replicas, renewed, meta::name_shard(pool, name), pool.space_id(), false, pool.id(), &f.clock);
    successor.instance.campaign(); successor.shard.create_blob(create, retry);
    check(made.SerializeAsString() == retry.SerializeAsString(), "failover changed committed picker result");
    wire::AllocateChunksRequest extend; extend.set_pool(pool.name()); extend.set_seq_id(made.blob().seq_id()); extend.set_count(40);
    wire::AllocateChunksResponse more; successor.shard.allocate_chunks(extend, more);
    std::set<std::string> all; for (const auto& r : made.chunks()) all.insert(r.chunk_id());
    for (const auto& r : more.chunks()) check(all.insert(r.chunk_id()).second, "new leader reused existing index");
}

void coordination_resnapshot_after_compaction() {
    Fixture f; const auto pool=f.create("logs",1); const auto id=pool.shard_ids(0); auto& worker=f.worker(pool,id);
    mw::GrantLeaseRequest grant; grant.set_pool(pool.name()); grant.set_shard_id(id); grant.set_session_id("sdk"); grant.set_request_id("lease");
    const auto lease=worker.shard.grant_lease_async(grant).get().lease();
    mw::BeginNotifyRequest begin; begin.set_pool(pool.name()); begin.set_shard_id(id); begin.set_request_id("notify"); begin.set_topic("blob/a");
    auto* target=begin.add_targets(); target->set_lease_id(lease.id()); target->set_generation(lease.generation());
    const auto notification=worker.shard.begin_notify_async(begin).get().notification();
    worker.db.ConfigureWatch({{"fuser/","fcoord/"},1,4096});
    for(const auto& key:{"a","b"}) { mw::KVPutRequest put; put.set_pool(pool.name()); put.set_key(key); put.set_value("user"); worker.shard.put_kv_async(put).get(); }
    mw::WatchRequest watch; watch.set_pool(pool.name()); watch.set_shard_id(id); watch.set_domain(mw::WatchRequest::NOTIFICATIONS); watch.set_from_revision(1);
    check(worker.shard.watch_async(watch).get().status().code()==wire::COMPACTED,"control history did not compact");
    mw::KVScanRequest scan; scan.set_pool(pool.name()); scan.set_shard_id(id); scan.set_domain(mw::WatchRequest::NOTIFICATIONS);
    auto page=worker.shard.scan_kv_async(scan).get(); mw::Notification restored;
    check(page.entries_size()==1 && restored.ParseFromString(page.entries(0).value()) && restored.id()==notification.id() && restored.state()==mw::Notification::PENDING,
        "compaction made pending notification undiscoverable");
    scan.set_domain(mw::WatchRequest::LEASES); page=worker.shard.scan_kv_async(scan).get(); mw::Lease restored_lease;
    check(page.entries_size()==1 && restored_lease.ParseFromString(page.entries(0).value()) && restored_lease.id()==lease.id(),"lease resnapshot lost identity");
    scan.set_allow_stale(true); unit::expect<master::Error>([&]{worker.shard.scan_kv_async(scan).get();});
    scan.set_allow_stale(false); scan.set_domain(mw::WatchRequest::KV); page=worker.shard.scan_kv_async(scan).get();
    check(page.entries_size()==2 && page.entries(0).value()=="user","ordinary Scan leaked internal coordination keys");
}

}
int main() { return unit::run({{"live handoff atomically commits length and ACK",graceful_handoff_atomic_metadata_and_ack},{"FMeta freezes and commits recovered length",freeze_recovery_length_and_retry},{"Freeze quorum and Pool isolation",freeze_requires_quorum_and_scope},{"Freeze row lock and leadership loss",freeze_row_lock_and_term_change},{"Freeze succeeded before metadata failure",freeze_metadata_failure_retry},{"control resnapshot after Watch compaction",coordination_resnapshot_after_compaction},{"queued Blob create, allocation and finalize", queued_blob_creation_extensions_and_finalize},
    {"Freeze rejects malformed replica results",freeze_rejects_invalid_replica_results},
    {"Freeze preserves committed boundary and monotonic state",freeze_never_shrinks_or_expands_committed_extent},
    {"Freeze isolates only the affected Blob",freeze_serializes_same_blob_but_allows_other_rows},
    {"Freeze rejects replies from an old PG epoch",freeze_rechecks_pg_epoch_before_publish},
    {"Freeze boundary survives checkpoint and takeover",freeze_checkpoint_restores_boundary_and_revision},
    {"handoff validation and Freeze race remain atomic",handoff_rejects_invalid_execution_and_racing_freeze},
    {"queued KV rows and exact dedup LSN", queued_kv_rows_and_exact_dedup_lsn},{"permanent dedup retention", permanent_dedup_has_no_expiration}, {"replicated dedup expiration and failed quorum", dedup_expiration_is_replicated_and_atomic}, {"Blob precheck and KV double check without storage IO", blob_precheck_and_kv_double_check}, {"legacy named Space remains readable", legacy_named_space_keeps_its_namespace}, {"atomic Pool/Shard allocation and retries", atomic_space_resources_and_retry},
    {"shared 20-bit FHA allocator and lost acknowledgements", managed_shards_and_retries},
    {"Pool picker: shared Space, retries and takeover", pool_picker_balances_creates_extensions_and_retries},
    {"named Blob routing and user namespace isolation", named_blobs_and_namespace_isolation},
    {"binary KV, atomic batches, pagination, follower and failover", kv_batches_binary_paging_and_failover},
    {"bounded large scans and invalid batch atomicity", large_scan_budget_and_invalid_writes}}); }
