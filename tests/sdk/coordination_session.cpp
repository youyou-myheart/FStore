#include "sdk/coordination_session.hpp"
#include "common/async_timer.hpp"
#include "support/unit.hpp"
#include <map>
#include <deque>
#include <cerrno>
using namespace chunkstore;
namespace mw=fstore::meta::v1;
namespace dw=fstore::master::v1;
using unit::check;
namespace {
async::Task<void> pump(unsigned ms=60){co_await async::Timer(std::chrono::milliseconds(ms));}
struct Fake final : meta::CoordinationTransport {
    std::uint64_t now=1000;
    unsigned grants=0, renews=0, revokes=0, watches=0, scans=0, gets=0, acks=0;
    bool fail_renew=false, expired=false, change_identity=false, late=false, fail_get=false, compact=false, fail_revoke=false;
    bool pause_renew=false, pause_get=false, compact_forever=false, erase_on_get=false;
    async::Event renewal_gate, lookup_gate;
    std::function<void(mw::NotifyResponse&)> ack_reply;
    std::function<void(mw::LeaseResponse&)> revoke_reply;
    std::function<void()> destroyed;
    ~Fake() override { if (destroyed) destroyed(); }
    mw::Lease lease;
    std::map<std::string,mw::Notification> notices;
    std::deque<mw::WatchResponse> events;
    std::vector<std::uint64_t> cursors;
    mw::LeaseResponse reply(){mw::LeaseResponse r;r.mutable_status();r.set_shard_id(1);*r.mutable_lease()=lease;r.set_remaining_ms(600);return r;}
    async::Task<mw::LeaseResponse> Grant(mw::GrantLeaseRequest r) override {
        ++grants;lease.set_id(1);lease.set_generation(1);lease.set_session_id(r.session_id());lease.set_ttl_ms(r.ttl_ms());co_return reply();
    }
    async::Task<mw::LeaseResponse> Renew(mw::LeaseRequest r) override {
        ++renews;check(r.lease_id()==1 && r.generation()==1 && r.session_id()==lease.session_id(),"renew changed identity");
        if(pause_renew)co_await renewal_gate;
        if(late){late=false;now+=400;co_await pump(10);}
        if(fail_renew)throw master::RpcError(ETIMEDOUT,"timeout");
        auto result=reply();if(expired)result.mutable_status()->set_code(dw::LEASE_EXPIRED);
        if(change_identity)result.mutable_lease()->set_generation(2);
        co_return result;
    }
    async::Task<mw::LeaseResponse> Revoke(mw::LeaseRequest) override {
        ++revokes;if(fail_revoke)throw master::RpcError(ETIMEDOUT,"revoke timeout");
        lease.set_state(mw::Lease::REVOKED);auto result=reply();if(revoke_reply)revoke_reply(result);co_return result;
    }
    async::Task<mw::WatchResponse> Watch(mw::WatchRequest r) override {
        ++watches;cursors.push_back(r.from_revision());mw::WatchResponse result;result.mutable_status();result.set_shard_id(1);result.set_next_revision(r.from_revision()?r.from_revision():10);
        if(r.from_revision() && (compact || compact_forever)){compact=false;result.mutable_status()->set_code(dw::COMPACTED);co_return result;}
        if(r.from_revision() && !events.empty()){auto event=events.front();events.pop_front();co_return event;}
        if(r.wait_ms())co_await pump(r.wait_ms());
        co_return result;
    }
    async::Task<mw::KVScanResponse> Scan(mw::KVScanRequest r) override {
        ++scans;mw::KVScanResponse result;result.mutable_status();result.set_shard_id(1);
        auto it=r.has_start_after()?notices.upper_bound(r.start_after()):notices.begin();
        if(it!=notices.end()) {auto* e=result.add_entries();e->set_key(it->first);e->set_value(it->second.SerializeAsString());auto last=it++;if(it!=notices.end())result.set_next_after(last->first);}
        co_return result;
    }
    async::Task<mw::NotifyResponse> Get(mw::GetNotifyRequest r) override {
        ++gets;if(fail_get)throw master::RpcError(ETIMEDOUT,"get timeout");
        if(pause_get)co_await lookup_gate;
        if(erase_on_get){erase_on_get=false;notices.erase(r.notify_id());}
        mw::NotifyResponse result;result.mutable_status();result.set_shard_id(1);
        if(!notices.contains(r.notify_id()))result.mutable_status()->set_code(dw::NOT_FOUND);else *result.mutable_notification()=notices.at(r.notify_id());
        co_return result;
    }
    async::Task<mw::NotifyResponse> Ack(mw::AckNotifyRequest r) override {
        ++acks;auto& n=notices.at(r.notify_id());auto* a=n.add_acknowledgements();a->mutable_target()->set_lease_id(r.lease().lease_id());a->mutable_target()->set_generation(r.lease().generation());a->set_session_id(r.lease().session_id());a->set_result(r.result());n.set_state(mw::Notification::COMPLETE);
        if(r.has_blob_handoff())*a->mutable_blob_handoff()=r.blob_handoff();
        mw::NotifyResponse result;result.mutable_status();result.set_shard_id(1);*result.mutable_notification()=n;
        if(ack_reply)ack_reply(result);
        co_return result;
    }
    void add(const std::string& id,std::uint64_t generation=1) {
        auto& n=notices[id];n.set_id(id);n.set_topic("blob/release");auto* t=n.add_targets();t->set_lease_id(1);t->set_generation(generation);
    }
    void event(const std::string& id) {
        mw::WatchResponse page;page.mutable_status();page.set_shard_id(1);page.set_next_revision(11);
        auto* batch=page.add_batches();batch->set_revision(10);auto* e=batch->add_events();e->set_key(id);e->set_value(notices.at(id).SerializeAsString());events.push_back(page);
    }
};
struct Fixture {
    Fake* fake=nullptr;
    std::unique_ptr<meta::LeaseSession> session;
    Fixture(){auto t=std::make_unique<Fake>();fake=t.get();meta::SessionOptions o;o.shard_id=1;o.ttl_ms=600;o.session_id="sdk";o.request_id="grant";o.now_ms=[this]{return fake->now;};session=meta::LeaseSession::OpenAsync(std::move(t),o).get();}
    void advance(unsigned ms){fake->now+=ms;pump().get();}
};
void renewal(){Fixture f;check(f.session->state()==meta::SessionState::Active,"not active");f.advance(201);check(f.fake->renews==1,"renewal not driven by owner loop");f.advance(201);check(f.fake->renews==2 && f.fake->grants==1,"renewal regranted session");f.session->Close();f.session->Close();check(f.fake->revokes==1,"close not idempotent");}
void uncertainty(){Fixture f;f.fake->fail_renew=true;f.advance(201);check(f.session->state()==meta::SessionState::Uncertain,"transport error left session usable");unit::expect<master::RemoteError>([&]{f.session->CheckLive();});f.fake->fail_renew=false;f.advance(101);f.session->WaitLiveAsync(0).get();check(f.fake->grants==1,"uncertainty allocated another lease");}
void late_confirmation(){Fixture f;f.fake->late=true;f.advance(201);for(unsigned i=0;i<20 && f.session->last_error().empty();++i)pump(5).get();check(f.session->state()==meta::SessionState::Uncertain,"late reply extended local lease");f.advance(11);check(f.session->state()==meta::SessionState::Active,"fresh confirmation failed");}
void expired(){Fixture f;f.fake->expired=true;f.advance(201);check(f.session->state()==meta::SessionState::Lost,"terminal lease retried");f.advance(1000);check(f.fake->renews==1 && f.fake->grants==1,"terminal lease revived");unit::expect<master::RemoteError>([&]{f.session->WaitLiveAsync(0).get();});}
void wrong_identity(){Fixture f;f.fake->change_identity=true;f.advance(201);check(f.session->state()==meta::SessionState::Lost,"wrong identity accepted");}
void stopped_owner_clock(){Fixture f;f.fake->now+=350;check(f.session->state()==meta::SessionState::Uncertain,"idle owner extended lease");unit::expect<master::RemoteError>([&]{f.session->CheckLive();});pump().get();check(f.session->state()==meta::SessionState::Active,"owner restart failed to confirm lease");}
void close_retry(){Fixture f;f.fake->fail_revoke=true;unit::expect<master::RpcError>([&]{f.session->Close();});check(f.session->state()==meta::SessionState::Closed,"ambiguous close reopened session");f.fake->fail_revoke=false;f.session->Close();check(f.fake->revokes==2,"close did not retry revoke");}
void snapshot_and_ack(){Fixture f;f.fake->add("a",2);f.fake->add("b");f.fake->add("c");f.fake->notices["c"].set_state(mw::Notification::COMPLETE);meta::NotificationReader reader(*f.session,"blob/");auto n=reader.Next(0);check(n && n->id()=="b" && f.fake->acks==0,"reader failed generation filter or ACKed without executing");f.session->AckAsync(n->id(),"flushed").get();check(!reader.Next(0),"reader redelivered ACKed notification");check(f.fake->scans==3,"snapshot pagination omitted records");}
void failed_lookup(){Fixture f;f.fake->add("a");meta::NotificationReader reader(*f.session);f.fake->fail_get=true;unit::expect<master::RpcError>([&]{reader.Next(0);});f.fake->fail_get=false;check(reader.Next(0)->id()=="a","failed Get lost notification");}
void resnapshot(){Fixture f;meta::NotificationReader reader(*f.session);check(!reader.Next(0),"empty snapshot not empty");f.fake->add("late");f.fake->compact=true;auto n=reader.Next(0);check(n && n->id()=="late" && f.fake->scans==2,"compaction did not rebuild current notifications");}
void stale_event(){Fixture f;meta::NotificationReader reader(*f.session);reader.Next(0);f.fake->add("done");f.fake->event("done");f.fake->notices["done"].set_state(mw::Notification::COMPLETE);check(!reader.Next(0),"stale history bypassed strong Get");}

void close_drains_inflight_renewal() {
    Fixture f; f.fake->pause_renew=true; f.advance(201);
    check(f.fake->renews==1,"renewal was not admitted");
    auto closing=f.session->CloseAsync();
    check(!closing.ready() && f.fake->revokes==0 && f.session->state()==meta::SessionState::Closed,
          "close did not wait for its outstanding renewal");
    unit::expect<std::logic_error>([&]{f.session->CloseAsync().get();});
    f.fake->renewal_gate.notify(); closing.get();
    check(f.fake->revokes==1 && f.session->state()==meta::SessionState::Closed,
          "late renewal reopened a closing session");
    f.advance(1000); check(f.fake->renews==1,"closed session renewed again");
}
void destructor_stays_on_owner_without_revoke() {
    bool destroyed=false; const auto owner=std::this_thread::get_id();
    Fixture f;
    f.fake->destroyed=[&]{check(std::this_thread::get_id()==owner && f.fake->revokes==0,
                              "destructor changed owner or sent a revoke");destroyed=true;};
    f.session.reset(); check(destroyed,"session retained its transport after destruction");
}
void foreign_thread_access_rejected() {
    Fixture f; unsigned rejected=0;
    std::jthread thread([&]{
        for(unsigned operation=0;operation<3;++operation) {
            try {
                if(operation==0)(void)f.session->state();
                if(operation==1)(void)f.session->identity();
                if(operation==2)f.session->CheckLive();
            } catch(const std::logic_error&) {++rejected;}
        }
    });
    thread.join(); check(rejected==3,"session accepted calls from a foreign OS thread");
    f.session->CheckLive();
}
void expired_lookup_does_not_deliver_or_lose_notification() {
    Fixture f; f.fake->add("pending"); f.fake->pause_get=true;
    meta::NotificationReader reader(*f.session);
    auto next=reader.NextAsync(0);check(!next.ready(),"lookup did not suspend");
    unit::expect<std::invalid_argument>([&]{reader.NextAsync(0).get();});
    f.fake->now+=350;f.fake->fail_renew=true;f.fake->lookup_gate.notify();
    unit::expect<master::RemoteError>([&]{next.get();});
    check(f.fake->acks==0,"expired lookup executed an ACK");
    f.fake->pause_get=false;f.fake->fail_renew=false;f.advance(101);
    const auto recovered=reader.Next(0);
    check(recovered && recovered->id()=="pending","expired lookup lost its pending delivery");
}
void disappeared_snapshot_record_is_skipped() {
    Fixture f; f.fake->add("a"); f.fake->add("b");f.fake->erase_on_get=true;
    meta::NotificationReader reader(*f.session);
    const auto next=reader.Next(0);
    check(next && next->id()=="b" && f.fake->gets==2,
          "NOT_FOUND between Scan and Get blocked remaining notifications");
}
void watch_covers_insert_behind_snapshot_cursor() {
    Fixture f; f.fake->add("b");f.fake->add("z");
    meta::NotificationReader reader(*f.session);
    check(reader.Next(0)->id()=="b","initial snapshot page missing");
    f.fake->add("a");f.fake->event("a");
    check(reader.Next(0)->id()=="z","snapshot continuation changed order");
    const auto inserted=reader.Next(0);
    check(inserted && inserted->id()=="a","insert behind scan cursor was lost");
    check(f.fake->cursors.front()==0 && f.fake->cursors.back()==10,
          "snapshot resumed Watch after the concurrent insertion");
}
void continuous_compaction_is_bounded_and_resumable() {
    Fixture f;f.fake->compact_forever=true;
    meta::NotificationReader reader(*f.session);
    check(!reader.Next(0) && f.fake->watches<=256,"continuous compaction did not yield to the owner");
    check(f.fake->scans>1,"test did not exercise repeated snapshot rebuilds");
    f.fake->compact_forever=false;f.fake->add("after-compaction");
    const auto next=reader.Next(0);
    check(next && next->id()=="after-compaction","bounded rebuild could not resume");
}
void ack_requires_exact_durable_result() {
    Fixture f;f.fake->add("ack");
    f.fake->ack_reply=[](mw::NotifyResponse& response){response.mutable_notification()->clear_acknowledgements();};
    unit::expect<master::RpcError>([&]{f.session->AckAsync("ack","executed").get();});
    f.fake->ack_reply={};
    check(f.session->AckAsync("ack","executed").get().notification().state()==mw::Notification::COMPLETE,
          "lost execution proof prevented an identical ACK retry");
}
void typed_handoff_checks_returned_length() {
    Fixture f;f.fake->add("handoff");
    mw::BlobHandoff handoff;handoff.set_chunk_id("chunk");handoff.set_length(42);handoff.set_writer_stopped(true);
    f.fake->ack_reply=[](mw::NotifyResponse& response){
        for(auto& ack:*response.mutable_notification()->mutable_acknowledgements())ack.mutable_blob_handoff()->set_length(43);
    };
    unit::expect<master::RpcError>([&]{f.session->AckBlobHandoffAsync("handoff",handoff).get();});
    f.fake->ack_reply={};
    const auto response=f.session->AckBlobHandoffAsync("handoff",handoff).get();
    check(response.notification().acknowledgements(0).blob_handoff().length()==42,
          "handoff retry changed the acknowledged boundary");
}
void wrong_revoke_session_is_retryable() {
    for(unsigned kind=0;kind<3;++kind) {
        Fixture f;
        f.fake->revoke_reply=[kind](mw::LeaseResponse& response){
            if(kind==0)response.mutable_lease()->set_session_id("other-session");
            if(kind==1)response.mutable_lease()->set_ttl_ms(1200);
            if(kind==2)response.mutable_lease()->set_state(static_cast<mw::Lease::State>(99));
        };
        unit::expect<master::RpcError>([&]{f.session->Close();});
        check(f.session->state()==meta::SessionState::Closed,"invalid revoke response reopened the session");
        f.fake->revoke_reply={};f.session->Close();
        check(f.fake->revokes==2,"invalid revoke response was remembered as successful");
    }
}
}
int main(){return unit::run({{"automatic owner-loop renewal",renewal},{"uncertain renewal resumes same identity",uncertainty},{"late confirmation cannot extend lease",late_confirmation},{"terminal generation never regranted",expired},{"renew identity mismatch",wrong_identity},{"stopped owner loses local validity",stopped_owner_clock},{"ambiguous revoke retry",close_retry},{"snapshot pagination and execution ACK",snapshot_and_ack},{"failed lookup keeps delivery",failed_lookup},{"compaction rebuild",resnapshot},{"stale event strong recheck",stale_event},
    {"close drains in-flight renewal",close_drains_inflight_renewal},
    {"destructor stays on owner without revoke",destructor_stays_on_owner_without_revoke},
    {"foreign OS thread access rejected",foreign_thread_access_rejected},
    {"expired lookup preserves pending notification",expired_lookup_does_not_deliver_or_lose_notification},
    {"snapshot record removed before lookup",disappeared_snapshot_record_is_skipped},
    {"Watch covers insertion behind snapshot cursor",watch_covers_insert_behind_snapshot_cursor},
    {"continuous compaction yields and resumes",continuous_compaction_is_bounded_and_resumable},
    {"ACK requires durable execution proof",ack_requires_exact_durable_result},
    {"typed handoff validates echoed length",typed_handoff_checks_returned_length},
    {"wrong revoke session remains retryable",wrong_revoke_session_is_retryable}});}
