#include "support/chunk_ids.hpp"
#include "support/lease_clock.hpp"
#include "support/paused_replica.hpp"
#include "kv/replicated_kv.hpp"
#include "kv/coordination.hpp"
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
class Voter final : public paused_test::Peer {
public:
    explicit Voter(const std::filesystem::path& path) : Peer(path), file(disk) {}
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
    fha::FileReplica& file;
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
namespace w = fstore::meta::v1;
namespace m = fstore::master::v1;
struct Coordinated : Fixture {
    std::uint64_t now=10000, wall=100000;
    kv::CoordinationOptions options;
    std::unique_ptr<kv::Coordination> service;
    Coordinated() {
        options.monotonic_ms=[&]{return now;}; options.wall_ms=[&]{return wall;};
        options.retention_ms=1000;
        service=std::make_unique<kv::Coordination>(*db,"coord/","user/",options);
    }
    w::GrantLeaseRequest grant_request(std::string id, unsigned ttl=1000) {
        w::GrantLeaseRequest r; r.set_session_id("session-"+id); r.set_request_id(id); r.set_ttl_ms(ttl); return r;
    }
    w::Lease grant(std::string id, unsigned ttl=1000) { return service->GrantLease(grant_request(std::move(id),ttl)).get().lease(); }
    w::LeaseRequest lease_request(const w::Lease& l) {
        w::LeaseRequest r; r.set_lease_id(l.id()); r.set_generation(l.generation()); r.set_session_id(l.session_id()); return r;
    }
    w::BeginNotifyRequest begin_request(std::string id, std::initializer_list<w::Lease> leases, unsigned timeout=10000) {
        w::BeginNotifyRequest r; r.set_request_id(id); r.set_topic("blob/x/release"); r.set_payload("drain then flush"); r.set_timeout_ms(timeout);
        for (const auto& lease : leases) { auto* t=r.add_targets(); t->set_lease_id(lease.id()); t->set_generation(lease.generation()); } return r;
    }
    w::AckNotifyRequest ack_request(const w::Notification& n, const w::Lease& lease) {
        w::AckNotifyRequest r; r.set_notify_id(n.id()); *r.mutable_lease()=lease_request(lease); r.set_result("drained"); return r;
    }
    w::GetNotifyRequest get_request(const w::Notification& n) { w::GetNotifyRequest r; r.set_notify_id(n.id()); return r; }
};
void watch_batch_and_cursor() {
    Coordinated f; w::WatchRequest r; const auto initial=f.service->Watch(r).get();
    check(initial.status().code()==m::OK && initial.next_revision()>0,"Watch initialization failed");
    kv::WriteBatch batch; batch.Put("user/b","first"); batch.Put("user/a",std::string("x\0y",3)); batch.Delete("user/b"); batch.Put("internal","private");
    const auto revision=f.db->Write(batch); f.db->Put("internal","gap");
    r.set_from_revision(initial.next_revision()); auto page=f.service->Watch(r).get();
    check(page.batches_size()==1 && page.batches(0).revision()==revision && page.batches(0).events_size()==2,"batch split, private key leaked or LSN lost");
    check(page.batches(0).events(0).key()=="a" && page.batches(0).events(0).value()==std::string("x\0y",3),"binary value lost");
    check(page.batches(0).events(1).operation()==w::KVMutation::DELETE,"net delete event missing");
    const auto writes=f.writes(); r.set_from_revision(page.next_revision()); check(f.service->Watch(r).get().batches_size()==0,"resume replayed acknowledged events");
    check(f.writes()==writes,"Watch read wrote logs");
    r.set_from_revision(revision); r.set_prefix("b"); page=f.service->Watch(r).get();
    check(page.batches(0).events(0).index()==1,"prefix filter changed event identity");
    r.set_from_revision(revision); r.set_prefix("absent"); page=f.service->Watch(r).get();
    check(!page.batches_size() && page.next_revision()>revision,"filtered Watch failed to advance through gaps");
}
void retention_and_oversized_batch() {
    Fixture f; fha::WatchPolicy policy{{"user/"},2,1024}; f.db->ConfigureWatch(policy);
    const auto first=f.db->Put("user/a","a"); const auto second=f.db->Put("user/b","b"); f.db->Put("user/c","c");
    auto page=f.db->Watch("user/",first); check(page.compacted==first && page.batches.empty(),"count compaction did not expose floor");
    page=f.db->Watch("user/",second,1); check(page.batches.size()==1 && page.more && page.next_revision==second+1,"history page/cursor incorrect");
    const auto big=f.db->Put("user/big",std::string(2048,'x')); page=f.db->Watch("user/",second);
    check(page.compacted==big && page.batches.empty() && f.db->Get("user/big")->size()==2048,"oversize history silently skipped or data dropped");
    const auto last=f.db->Put("user/new","new"); page=f.db->Watch("user/",last);
    check(page.batches.size()==1 && page.batches[0].revision==last,"oversize batch prevented future events");
}
void history_snapshot_and_failover() {
    Fixture f; const fha::WatchPolicy policy{{"user/"},2,4096}; f.db->ConfigureWatch(policy);
    const auto a=f.db->Put("user/a","a"); f.db->Checkpoint(); const auto b=f.db->Delete("user/a"); f.shard->heartbeat();
    auto peer=f.peer("replacement"); kv::DB next(*peer); next.ConfigureWatch(policy); peer->campaign();
    auto page=next.Watch("user/",a); check(page.batches.size()==2 && page.batches[1].revision==b,"checkpoint/failover lost history");
    const auto c=next.Put("user/c","c"); page=next.Watch("user/",b); check(page.compacted==a && page.batches.size()==2 && page.batches[1].revision==c,"restored history index failed to prune");
    unit::expect<kv::Error>([&]{ f.db->Watch("user/",a); });
}
void fsm_wrapper_validation_and_atomic_retry() {
    fha::KvFsm fsm; fha::WatchPolicy policy{{"user/"},1,2048};
    const auto command=fha::encode_watched(fha::encode_set("user/a","a"),policy); fsm.apply(1,command); const auto snapshot=fsm.snapshot();
    fsm.apply(1,command); check(fsm.snapshot()==snapshot,"identical retry created a duplicate event");
    auto corrupt=command; corrupt[10]^=1; unit::expect<kv::Corrupt>([&]{fsm.apply(2,corrupt);}); check(fsm.snapshot()==snapshot,"corrupt wrapper changed FSM/history");
    unit::expect<kv::Conflict>([&]{fsm.apply(3,command);}); check(fsm.snapshot()==snapshot,"out-of-order apply changed history index");
    fha::KvFsm restored; restored.restore(1,snapshot); restored.apply(2,fha::encode_watched(fha::encode_set("user/b","b"),policy));
    check(!restored.get(fha::watch_key(1)) && restored.get(fha::watch_key(2)),"restored index pruning failed");
    unit::expect<kv::Corrupt>([&]{fha::encode_watched(fha::encode_set(fha::watch_key(1),"tamper"),policy);});
    restored.restore(0,{}); restored.apply(1,command); check(restored.get(fha::watch_key(1)).has_value(),"empty restore retained stale index");
}
void watch_uncommitted_and_lost_reply() {
    Fixture f; fha::WatchPolicy policy{{"user/"},8,8192}; f.db->ConfigureWatch(policy); f.db->Put("user/base","base");
    for (unsigned i=0;i<3;++i) f.voters[i]->online=false;
    unit::expect<kv::Error>([&]{f.db->Put("user/uncommitted","x");});
    check(!f.db->Get("user/uncommitted",local),"failed proposal applied locally");
    for (auto& v:f.voters) v->online=true;
    auto next=f.peer("recover"); kv::DB db(*next); db.ConfigureWatch(policy); next->campaign();
    // Recovery may adopt a proposal whose reply was ambiguous. Data and event
    // must still appear together, never a notification for unapplied data.
    auto page=db.Watch("user/",1); bool event=false;
    for (auto& b:page.batches) for(auto& e:b.mutations) if(e.key=="user/uncommitted") event=true;
    check(event==db.Get("user/uncommitted").has_value(),"recovery split data from event");
    for (unsigned i=0;i<3;++i) f.voters[i]->lose_reply=true;
    unit::expect<kv::Error>([&]{db.Put("user/durable","lost reply");});
    for (auto& v:f.voters) v->lose_reply=false;
    auto final=f.peer("final"); kv::DB recovered(*final); recovered.ConfigureWatch(policy); final->campaign();
    check(recovered.Get("user/durable")=="lost reply","lost-reply durable data missing");
    page=recovered.Watch("user/",1); event=false;
    for(auto& b:page.batches) for(auto& e:b.mutations) if(e.key=="user/durable") event=true;
    check(event,"lost-reply durable event missing");
}
void lease_retry_and_expiry() {
    Coordinated f; auto lease=f.grant("one"); const auto writes=f.writes();
    check(f.grant("one").id()==lease.id() && f.writes()==writes,"lease retry allocated again");
    auto changed=f.grant_request("one"); changed.set_ttl_ms(2000); check(unit::expect<kv::CoordinationError>([&]{f.service->GrantLease(changed).get();}).code==m::CONFLICT,"changed lease retry accepted");
    f.now+=900; auto r=f.service->KeepAlive(f.lease_request(lease)).get(); check(r.remaining_ms()==1000 && f.writes()==writes,"keepalive wrote log or failed to extend");
    auto wrong=f.lease_request(lease); wrong.set_generation(lease.generation()+1); unit::expect<kv::CoordinationError>([&]{f.service->KeepAlive(wrong).get();});
    f.now+=1000; check(unit::expect<kv::CoordinationError>([&]{f.service->KeepAlive(f.lease_request(lease)).get();}).code==m::LEASE_EXPIRED,"expired lease resurrected");
    check(f.grant("one").state()==w::Lease::EXPIRED,"grant retry resurrected expired generation");
    auto second=f.grant("two"); check(second.id()>lease.id(),"lease id reused"); f.service->RevokeLease(f.lease_request(second)).get();
    check(f.service->RevokeLease(f.lease_request(second)).get().lease().state()==w::Lease::REVOKED,"revoke not idempotent");
}
void notify_required_ack_and_idempotence() {
    Coordinated f; auto a=f.grant("a"), b=f.grant("b"); auto request=f.begin_request("barrier",{a,b});
    auto n=f.service->BeginNotify(request).get().notification(); check(n.state()==w::Notification::PENDING,"notify completed before ACK");
    const auto writes=f.writes(); check(f.service->BeginNotify(request).get().notification().id()==n.id() && f.writes()==writes,"notify retry allocated another round");
    auto changed=request; changed.set_payload("changed"); unit::expect<kv::CoordinationError>([&]{f.service->BeginNotify(changed).get();});
    auto ack=f.ack_request(n,a); auto result=f.service->AckNotify(ack).get(); check(result.notification().state()==w::Notification::PENDING,"partial ACK completed round");
    const auto after=f.writes(); f.service->AckNotify(ack).get(); check(f.writes()==after,"duplicate ACK wrote again");
    ack.set_result("different"); unit::expect<kv::CoordinationError>([&]{f.service->AckNotify(ack).get();});
    result=f.service->AckNotify(f.ack_request(n,b)).get(); check(result.notification().state()==w::Notification::COMPLETE && result.notification().acknowledgements_size()==2,"all durable ACKs did not complete barrier");
    f.now+=1001; check(f.service->GetNotify(f.get_request(n)).get().notification().state()==w::Notification::COMPLETE,"completed round invalidated by later lease expiry");
}
void notify_expiry_timeout_and_identity() {
    Coordinated f; auto a=f.grant("a"), b=f.grant("b"); auto n=f.service->BeginNotify(f.begin_request("r",{a,b})).get().notification();
    auto bad=f.ack_request(n,a); bad.mutable_lease()->set_session_id("forged"); unit::expect<kv::CoordinationError>([&]{f.service->AckNotify(bad).get();});
    auto outsider=f.grant("other"); unit::expect<kv::CoordinationError>([&]{f.service->AckNotify(f.ack_request(n,outsider)).get();});
    f.service->AckNotify(f.ack_request(n,a)).get(); f.now+=1000;
    check(f.service->GetNotify(f.get_request(n)).get().notification().state()==w::Notification::TARGET_EXPIRED,"expired target treated as ACK");
    unit::expect<kv::CoordinationError>([&]{f.service->AckNotify(f.ack_request(n,b)).get();});
    auto c=f.grant("c"); auto timed=f.service->BeginNotify(f.begin_request("timeout",{c},100)).get().notification();
    f.now+=100; check(f.service->GetNotify(f.get_request(timed)).get().notification().state()==w::Notification::TIMED_OUT,"notify timeout accepted as complete");
}
void acked_target_expiry_does_not_fail_pending_round() {
    Coordinated f; auto a=f.grant("a",500), b=f.grant("b",2000); auto n=f.service->BeginNotify(f.begin_request("r",{a,b})).get().notification();
    f.service->AckNotify(f.ack_request(n,a)).get(); f.now+=600;
    check(f.service->GetNotify(f.get_request(n)).get().notification().state()==w::Notification::PENDING,"already ACKed target expiry failed barrier");
    check(f.service->AckNotify(f.ack_request(n,b)).get().notification().state()==w::Notification::COMPLETE,"remaining ACK could not complete");
}
void pending_barrier_checkpoint_takeover() {
    Coordinated f; auto a=f.grant("a"), b=f.grant("b"); auto n=f.service->BeginNotify(f.begin_request("r",{a,b})).get().notification();
    f.service->AckNotify(f.ack_request(n,a)).get(); f.db->Checkpoint(); f.shard->heartbeat();
    auto peer=f.peer("takeover"); kv::DB db(*peer); kv::Coordination next(db,"coord/","user/",f.options); peer->campaign();
    f.now+=5000; auto pending=next.GetNotify(f.get_request(n)).get(); check(pending.notification().state()==w::Notification::PENDING && pending.notification().acknowledgements_size()==1,"takeover prematurely expired lease or lost ACK");
    f.now+=999; check(next.KeepAlive(f.lease_request(b)).get().lease().id()==b.id(),"takeover did not allow full TTL to reconnect");
    check(next.AckNotify(f.ack_request(n,b)).get().notification().state()==w::Notification::COMPLETE,"takeover lost pending targets");
    unit::expect<kv::Error>([&]{f.service->KeepAlive(f.lease_request(b)).get();});
}
void ack_quorum_failure_never_completes_locally() {
    Coordinated f; auto a=f.grant("a"); auto n=f.service->BeginNotify(f.begin_request("r",{a})).get().notification();
    for(unsigned i=0;i<3;++i) f.voters[i]->online=false;
    unit::expect<kv::Error>([&]{f.service->AckNotify(f.ack_request(n,a)).get();});
    w::Notification stored; check(stored.ParseFromString(*f.db->Get("coord/notify/"+n.id(),local)) && stored.state()==w::Notification::PENDING && stored.acknowledgements_size()==0,"failed ACK reported completed barrier");
}
void maintenance_gc_and_control_watch() {
    Coordinated f; w::WatchRequest watch; watch.set_domain(w::WatchRequest::NOTIFICATIONS); auto cursor=f.service->Watch(watch).get().next_revision();
    auto a=f.grant("a"); auto n=f.service->BeginNotify(f.begin_request("r",{a})).get().notification();
    f.now+=1000; f.service->Maintain().get(); auto terminal=f.service->GetNotify(f.get_request(n)).get(); check(terminal.notification().state()==w::Notification::TARGET_EXPIRED,"maintenance failed to expire targets");
    watch.set_from_revision(cursor); const auto events=f.service->Watch(watch).get(); check(events.batches_size()==2,"control Watch missed begin or terminal event");
    w::Notification latest; check(latest.ParseFromString(events.batches(1).events(0).value()) && latest.state()==w::Notification::TARGET_EXPIRED,"control event not a committed record");
    f.wall+=1000; f.service->Maintain().get(); unit::expect<kv::CoordinationError>([&]{f.service->GetNotify(f.get_request(n)).get();});
    check(f.grant("a").id()>a.id(),"GC reused old lease generation");
    check(!f.db->Get("coord/notify-receipt/r"),"notification receipt leaked after retention");
}
void concurrent_ack_and_revoke_serialize_without_blocking() {
    Coordinated f; auto a=f.grant("a"), b=f.grant("b"); auto n=f.service->BeginNotify(f.begin_request("r",{a,b})).get().notification();
    for (auto& v:f.voters) v->paused=true;
    auto first=f.service->AckNotify(f.ack_request(n,a));
    auto second=f.service->AckNotify(f.ack_request(n,b));
    auto revoke=f.service->RevokeLease(f.lease_request(a));
    check(!first.ready() && !second.ready() && !revoke.ready(),"contended operations blocked or skipped row locks");
    for(unsigned step=0; !(first.ready() && second.ready() && revoke.ready()); ++step) {
        check(step<100,"coordination row-lock waiters failed to resume");
        for (auto& v:f.voters) if(v->pending && !v->pending->done) v->pending->release(false);
        chunkstore::async::poll();
    }
    check(first.get().notification().state()==w::Notification::PENDING && second.get().notification().state()==w::Notification::COMPLETE &&
        revoke.get().lease().state()==w::Lease::REVOKED,"ACK/revoke ordering violated fixed targets");
}
void ack_retry_after_lease_gc_preserves_identity() {
    Coordinated f; auto a=f.grant("a",500), b=f.grant("b",2000); auto n=f.service->BeginNotify(f.begin_request("r",{a,b})).get().notification();
    const auto ack=f.ack_request(n,a); f.service->AckNotify(ack).get();
    f.now+=500; f.wall+=500; f.service->Maintain().get();
    f.now+=500; f.wall+=500; f.service->AckNotify(f.ack_request(n,b)).get();
    f.now+=500; f.wall+=500; f.service->Maintain().get();
    check(!f.db->Get("coord/lease/"+fha::watch_number(a.id())),"expired lease was not collected");
    check(f.service->AckNotify(ack).get().notification().state()==w::Notification::COMPLETE,"lease GC broke durable ACK retry");
    auto forged=ack; forged.mutable_lease()->set_session_id("another-session");
    unit::expect<kv::CoordinationError>([&]{f.service->AckNotify(forged).get();});
}
void grant_retry_does_not_invert_notify_lock_order() {
    Coordinated f; auto a=f.grant("a");
    for(auto& v:f.voters) v->paused=true;
    auto blocker=f.service->GrantLease(f.grant_request("blocker"));
    auto retry=f.service->GrantLease(f.grant_request("a"));
    auto notify=f.service->BeginNotify(f.begin_request("notify",{a}));
    for(unsigned step=0; !(blocker.ready() && retry.ready() && notify.ready()); ++step) {
        check(step<100,"grant retry/notify deadlocked on sequence and lease rows");
        for(auto& v:f.voters) if(v->pending && !v->pending->done) v->pending->release(false);
        chunkstore::async::poll();
    }
    check(blocker.get().lease().id()>a.id() && retry.get().lease().id()==a.id() && notify.get().notification().state()==w::Notification::PENDING,
        "grant retry/notify concurrency lost identity or target membership");
}
void late_quorum_reply_preserves_new_lease_deadline() {
    Coordinated f; (void)f.grant("warmup"); f.now+=10000;
    bool delayed=false; f.voters[0]->after_write=[&]{ if(!delayed) {delayed=true; f.clock.advance(fha::read_lease_duration); f.now+=500;} };
    unit::expect<kv::Conflict>([&]{f.service->GrantLease(f.grant_request("slow",3000)).get();});
    f.voters[0]->after_write={}; f.shard->heartbeat();
    const auto retry=f.service->GrantLease(f.grant_request("slow",3000)).get();
    check(retry.lease().state()==w::Lease::LIVE && retry.remaining_ms()==3000,"late durable Grant reply prematurely expired a newly committed lease");
}
void protocol_bounds_and_compacted_response() {
    Coordinated f; auto r=f.grant_request("a"); r.set_ttl_ms(1); unit::expect<kv::CoordinationError>([&]{f.service->GrantLease(r).get();});
    w::WatchRequest watch; watch.set_wait_ms(30001); unit::expect<kv::CoordinationError>([&]{f.service->Watch(watch).get();});
    watch.Clear(); f.service->Watch(watch).get(); f.db->ConfigureWatch({{"user/","coord/init"},1,1024});
    const auto a=f.db->Put("user/a","a"); f.db->Put("user/b","b"); watch.set_from_revision(a);
    const auto page=f.service->Watch(watch).get(); check(page.status().code()==m::COMPACTED && page.compacted_revision()>=a,"compaction response lacks explicit reset");
    auto lease=f.grant("valid"); auto begin=f.begin_request("duplicate",{lease,lease}); unit::expect<kv::CoordinationError>([&]{f.service->BeginNotify(begin).get();});
}
void conditional_lease_guard_holds_expiry_and_validates_identity() {
    Coordinated f;const auto lease=f.grant("guard",500);const auto request=f.lease_request(lease);
    auto wrong=request;wrong.set_session_id("wrong-session");
    unit::expect<kv::CoordinationError>([&]{(void)f.service->LockLease(wrong).get();});
    std::optional<chunkstore::async::RowLocks::Guard> guard(f.service->LockLease(request).get());
    f.now+=501;auto maintain=f.service->Maintain();check(!maintain.ready(),"expiry overtook admitted conditional operation");
    guard.reset();maintain.get();
    unit::expect<kv::CoordinationError>([&]{(void)f.service->LockLease(request).get();});
    unit::expect<kv::CoordinationError>([&]{f.service->KeepAlive(request).get();});
}

}
int main() { return unit::run({
    {"conditional lease guard orders expiry and validates identity",conditional_lease_guard_holds_expiry_and_validates_identity},
    {"ordered atomic Watch batches and resume",watch_batch_and_cursor},
    {"history count/byte retention and oversize reset",retention_and_oversized_batch},
    {"Watch checkpoint and leader takeover",history_snapshot_and_failover},
    {"FSM wrapper validation and retry atomicity",fsm_wrapper_validation_and_atomic_retry},
    {"uncommitted events and lost durable replies",watch_uncommitted_and_lost_reply},
    {"lease identity retry expiry and revoke",lease_retry_and_expiry},
    {"barrier required ACK and idempotence",notify_required_ack_and_idempotence},
    {"target expiry timeout and wrong session",notify_expiry_timeout_and_identity},
    {"ACK survives later target expiry",acked_target_expiry_does_not_fail_pending_round},
    {"pending barrier checkpoint and conservative takeover",pending_barrier_checkpoint_takeover},
    {"ACK quorum loss never returns success",ack_quorum_failure_never_completes_locally},
    {"background expiry GC and control Watch",maintenance_gc_and_control_watch},
    {"asynchronous ACK/revoke row-lock FIFO",concurrent_ack_and_revoke_serialize_without_blocking},
    {"ACK retry after lease GC retains session identity",ack_retry_after_lease_gc_preserves_identity},
    {"grant retry and notify use consistent row-lock order",grant_retry_does_not_invert_notify_lock_order},
    {"late durable Grant reply preserves lease deadline",late_quorum_reply_preserves_new_lease_deadline},
    {"protocol limits and explicit compaction",protocol_bounds_and_compacted_response}
}); }
