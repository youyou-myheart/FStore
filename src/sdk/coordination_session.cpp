#include "sdk/coordination_session.hpp"
#include "common/async_timer.hpp"
#include <algorithm>
#include <cerrno>
#include <deque>
#include <sys/random.h>
#include <ctime>

namespace chunkstore::meta {
namespace {
std::uint64_t now_ms() {
    timespec t{}; if (clock_gettime(CLOCK_BOOTTIME,&t)) throw std::runtime_error("session clock unavailable");
    return std::uint64_t(t.tv_sec)*1000+t.tv_nsec/1000000;
}
std::string nonce() {
    unsigned char bytes[16]; std::size_t offset=0;
    while(offset<sizeof(bytes)) {
        const auto n=getrandom(bytes+offset,sizeof(bytes)-offset,0);
        if(n<0 && errno==EINTR) continue;
        if(n<=0) throw std::runtime_error("session identity randomness unavailable");
        offset+=n;
    }
    constexpr char hex[]="0123456789abcdef"; std::string value;
    for(auto b:bytes) {value+=hex[b>>4];value+=hex[b&15];} return value;
}
void token(const std::string& value) {
    if(value.empty() || value.size()>128 || value.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_.:-")!=value.npos)
        throw std::invalid_argument("session identifiers require 1..128 safe ASCII characters");
}
template<class Response> void status(const Response& response) {
    if(!response.has_status()) throw master::RpcError(EPROTO,"coordination reply has no status");
    if(response.status().code()!=data::OK) throw master::RemoteError(response.status().code(),response.status().message());
}
class DistributedTransport final : public CoordinationTransport {
    DistributedClient& client_;
public:
    explicit DistributedTransport(DistributedClient& c):client_(c){}
    async::Task<wire::LeaseResponse> Grant(wire::GrantLeaseRequest r) override { return client_.GrantLeaseAsync(std::move(r)); }
    async::Task<wire::LeaseResponse> Renew(wire::LeaseRequest r) override { return client_.KeepAliveAsync(std::move(r)); }
    async::Task<wire::LeaseResponse> Revoke(wire::LeaseRequest r) override { return client_.RevokeLeaseAsync(std::move(r)); }
    async::Task<wire::WatchResponse> Watch(wire::WatchRequest r) override { return client_.WatchAsync(std::move(r)); }
    async::Task<wire::KVScanResponse> Scan(wire::KVScanRequest r) override { return client_.ScanCoordinationAsync(std::move(r)); }
    async::Task<wire::NotifyResponse> Get(wire::GetNotifyRequest r) override { return client_.GetNotifyAsync(std::move(r)); }
    async::Task<wire::NotifyResponse> Ack(wire::AckNotifyRequest r) override { return client_.AckNotifyAsync(std::move(r)); }
};
}
struct LeaseSession::Impl {
    std::unique_ptr<CoordinationTransport> transport;
    SessionOptions options;
    const std::thread::id owner=std::this_thread::get_id();
    wire::Lease lease;
    SessionState state=SessionState::Uncertain;
    std::uint64_t confirmed_from=0, deadline=0, next_renewal=0;
    bool stopping=false, revoked=false, closing=false;
    unsigned readers=0, calls=0;
    std::string error;
    std::optional<async::Task<void>> renewal;
    Impl(std::unique_ptr<CoordinationTransport> t,SessionOptions o):transport(std::move(t)),options(std::move(o)){}
    void owner_check() const {if(owner!=std::this_thread::get_id()) throw std::logic_error("LeaseSession must stay on its owner OS thread");}
    std::uint64_t now() const {return options.now_ms?options.now_ms():now_ms();}
    SessionState current() const {
        owner_check();
        if(state==SessionState::Active && (now()<confirmed_from || now()>=deadline)) return SessionState::Uncertain;
        return state;
    }
    void live() const {
        if(current()!=SessionState::Active) throw master::RemoteError(data::LEASE_EXPIRED,"SDK session is not currently confirmed; pause dependent operations");
    }
    wire::LeaseRequest identity() const {
        owner_check(); wire::LeaseRequest r; r.set_shard_id(options.shard_id);
        r.set_lease_id(lease.id());r.set_generation(lease.generation());r.set_session_id(lease.session_id());return r;
    }
    void confirm(const wire::LeaseResponse& response,std::uint64_t sent,bool initial=false) {
        status(response); const auto& found=response.lease();
        if(response.shard_id()!=options.shard_id || !found.id() || !found.generation() || found.session_id()!=options.session_id ||
           found.ttl_ms()!=options.ttl_ms || (!initial && (found.id()!=lease.id() || found.generation()!=lease.generation())))
            throw master::RpcError(EPROTO,"coordination reply changed session identity");
        if(found.state()!=wire::Lease::LIVE) throw master::RemoteError(data::LEASE_EXPIRED,"session generation is terminal");
        lease=found;
        // Use request send time, never receipt time. Half of the remaining TTL
        // is a conservative local admission window, not storage authority.
        const auto duration=std::min(found.ttl_ms(),response.remaining_ms());
        confirmed_from=sent; deadline=sent+duration/2;
        const auto at=now();
        if(!duration || at<sent || at>=deadline) {
            state=SessionState::Uncertain;error="lease confirmation arrived after the local validity window";next_renewal=at+10;return;
        }
        state=SessionState::Active;error.clear();next_renewal=sent+std::max<std::uint32_t>(1,duration/3);
    }
    void failed(const std::exception& e) {
        error=e.what(); state=SessionState::Uncertain;
        if(const auto* remote=dynamic_cast<const master::RemoteError*>(&e)) {
            if(remote->code()==data::LEASE_EXPIRED || remote->code()==data::NOT_FOUND || remote->code()==data::INVALID_ARGUMENT) state=SessionState::Lost;
        }
        if(const auto* rpc=dynamic_cast<const master::RpcError*>(&e);rpc && rpc->code()==EPROTO) state=SessionState::Lost;
        next_renewal=now()+std::max<std::uint32_t>(10,std::min<std::uint32_t>(100,options.ttl_ms/6));
    }
    async::Task<void> run() {
        while(!stopping && state!=SessionState::Lost) {
            const auto at=now();
            if(current()==SessionState::Uncertain) state=SessionState::Uncertain;
            if(at<next_renewal) {co_await async::Timer(std::chrono::milliseconds(std::min<std::uint64_t>(50,next_renewal-at)));continue;}
            try {
                const auto sent=now(); auto call=transport->Renew(identity());
                while(!call.ready()) {
                    if(!stopping && current()==SessionState::Uncertain) state=SessionState::Uncertain;
                    co_await async::Timer(std::chrono::milliseconds(5));
                }
                auto response=co_await call;
                if(!stopping) confirm(response,sent);
            } catch(const std::exception& e) {if(!stopping) failed(e);}
        }
    }
};
LeaseSession::LeaseSession(std::unique_ptr<Impl> p):impl_(std::move(p)){}
async::Task<std::unique_ptr<LeaseSession>> LeaseSession::OpenAsync(DistributedClient& client,SessionOptions options) {
    return OpenAsync(std::make_unique<DistributedTransport>(client),std::move(options));
}
async::Task<std::unique_ptr<LeaseSession>> LeaseSession::OpenAsync(std::unique_ptr<CoordinationTransport> transport,SessionOptions options) {
    if(!transport || !options.shard_id || options.ttl_ms<500 || options.ttl_ms>60000) throw std::invalid_argument("invalid session Shard/TTL/transport");
    if(options.session_id.empty()) options.session_id="sdk-"+nonce();
    if(options.request_id.empty()) options.request_id="grant-"+nonce();
    token(options.session_id);token(options.request_id);
    auto impl=std::make_unique<Impl>(std::move(transport),std::move(options));
    wire::GrantLeaseRequest r; r.set_shard_id(impl->options.shard_id); r.set_session_id(impl->options.session_id);
    r.set_request_id(impl->options.request_id);r.set_ttl_ms(impl->options.ttl_ms);
    const auto sent=impl->now(); auto response=co_await impl->transport->Grant(std::move(r));impl->confirm(response,sent,true);
    auto result=std::unique_ptr<LeaseSession>(new LeaseSession(std::move(impl)));
    result->impl_->renewal.emplace(result->impl_->run());co_return result;
}
LeaseSession::~LeaseSession() {
    if(impl_->owner!=std::this_thread::get_id() || impl_->readers || impl_->calls || impl_->closing) std::terminate();
    impl_->stopping=true;impl_->state=SessionState::Closed;
    if(impl_->renewal) {try{impl_->renewal->get();}catch(...){} impl_->renewal.reset();}
}
SessionState LeaseSession::state() const {return impl_->current();}
void LeaseSession::CheckLive() const {impl_->live();}
wire::LeaseRequest LeaseSession::identity() const {return impl_->identity();}
const std::string& LeaseSession::last_error() const {impl_->owner_check();return impl_->error;}
async::Task<void> LeaseSession::WaitLiveAsync(std::uint32_t timeout) {
    impl_->owner_check();if(timeout>60000) throw std::invalid_argument("session wait exceeds 60 seconds");
    ++impl_->calls;struct Done{unsigned& n;~Done(){--n;}}done{impl_->calls};
    const auto until=impl_->now()+timeout;
    for(;;) {
        const auto current=state();if(current==SessionState::Active) co_return;
        if(current==SessionState::Lost || current==SessionState::Closed || impl_->now()>=until) CheckLive();
        co_await async::Timer(std::chrono::milliseconds(10));
    }
}
async::Task<void> LeaseSession::CloseAsync() {
    impl_->owner_check();if(impl_->closing) throw std::logic_error("session close already in progress");
    impl_->closing=true;struct Done{bool& b;~Done(){b=false;}}done{impl_->closing};
    impl_->stopping=true;impl_->state=SessionState::Closed;
    if(impl_->renewal) {co_await *impl_->renewal;impl_->renewal.reset();}
    if(impl_->revoked) co_return;
    try {
        const auto response=co_await impl_->transport->Revoke(identity());status(response);
        if(response.shard_id()!=impl_->options.shard_id || response.lease().id()!=impl_->lease.id() ||
           response.lease().generation()!=impl_->lease.generation() || response.lease().session_id()!=impl_->lease.session_id() ||
           response.lease().ttl_ms()!=impl_->lease.ttl_ms() ||
           (response.lease().state()!=wire::Lease::REVOKED && response.lease().state()!=wire::Lease::EXPIRED))
            throw master::RpcError(EPROTO,"invalid session revoke reply");
    } catch(const master::RemoteError& e) {if(e.code()!=data::LEASE_EXPIRED && e.code()!=data::NOT_FOUND) throw;}
    impl_->revoked=true;
}
async::Task<wire::NotifyResponse> LeaseSession::AckAsync(std::string id,std::string result) {return ack_async(std::move(id),std::move(result),std::nullopt);}
async::Task<wire::NotifyResponse> LeaseSession::AckBlobHandoffAsync(std::string id,wire::BlobHandoff executed) {
    return ack_async(std::move(id),{},std::move(executed));
}
async::Task<wire::NotifyResponse> LeaseSession::ack_async(std::string id,std::string result,std::optional<wire::BlobHandoff> handoff) {
    CheckLive();++impl_->calls;struct Done{unsigned& n;~Done(){--n;}}done{impl_->calls};
    wire::AckNotifyRequest r;r.set_shard_id(impl_->options.shard_id);r.set_notify_id(id);r.set_result(result);*r.mutable_lease()=identity();if(handoff)*r.mutable_blob_handoff()=*handoff;
    auto response=co_await impl_->transport->Ack(std::move(r));status(response);
    if(response.shard_id()!=impl_->options.shard_id || response.notification().id()!=id)
        throw master::RpcError(EPROTO,"ACK replied for another notification");
    const auto own=identity(); bool recorded=false;
    for(const auto& ack:response.notification().acknowledgements()) if(ack.target().lease_id()==own.lease_id() && ack.target().generation()==own.generation())
        recorded=ack.session_id()==own.session_id() && ack.result()==result && ack.has_blob_handoff()==handoff.has_value() && (!handoff || ack.blob_handoff().SerializeAsString()==handoff->SerializeAsString());
    if(!recorded) throw master::RpcError(EPROTO,"ACK reply has no matching durable execution result");
    co_return response;
}
struct NotificationReader::Impl {
    LeaseSession& session;
    std::string topic;
    std::uint64_t cursor=0;
    bool bootstrap=true,snapshot=true,busy=false;
    std::optional<std::string> after;
    std::deque<std::string> pending;
    explicit Impl(LeaseSession& s,std::string prefix):session(s),topic(std::move(prefix)){session.impl_->owner_check();++session.impl_->readers;}
    ~Impl(){session.impl_->owner_check();if(busy)std::terminate();--session.impl_->readers;}
    bool addressed(const wire::Notification& n) const {
        const auto own=session.identity();
        if(n.state()!=wire::Notification::PENDING || !n.topic().starts_with(topic)) return false;
        for(const auto& ack:n.acknowledgements()) if(ack.target().lease_id()==own.lease_id() && ack.target().generation()==own.generation()) return false;
        return std::any_of(n.targets().begin(),n.targets().end(),[&](const auto& target){return target.lease_id()==own.lease_id() && target.generation()==own.generation();});
    }
    void enqueue(std::string_view key,const std::string& value) {
        wire::Notification n;
        if(!n.ParseFromString(value) || n.id()!=key) throw master::RpcError(EPROTO,"invalid notification record");
        if(addressed(n) && std::find(pending.begin(),pending.end(),n.id())==pending.end()) pending.push_back(n.id());
    }
};
NotificationReader::NotificationReader(LeaseSession& s,std::string topic):impl_(std::make_unique<Impl>(s,std::move(topic))){}
NotificationReader::~NotificationReader()=default;
async::Task<std::optional<wire::Notification>> NotificationReader::NextAsync(std::uint32_t wait) {
    auto& s=*impl_;s.session.CheckLive();if(wait>30000 || s.busy)throw std::invalid_argument("invalid notification wait or concurrent Next");
    s.busy=true;struct Done{bool& b;~Done(){b=false;}}done{s.busy};
    unsigned rounds=0;
    const auto until=s.session.impl_->now()+wait; auto& transport=*s.session.impl_->transport; const auto shard=s.session.identity().shard_id();
    for(;;) {
        s.session.CheckLive();
        // Bound rebuild work even under continuous compaction. Resume from the
        // saved page/cursor on the next call; an empty poll is not end-of-stream.
        if(++rounds>128)co_return std::nullopt;
        if(!s.pending.empty()) {
            wire::GetNotifyRequest get;get.set_shard_id(shard);get.set_notify_id(s.pending.front());
            std::optional<wire::NotifyResponse> response;
            try {response=co_await transport.Get(std::move(get));status(*response);}
            catch(const master::RemoteError& e){if(e.code()!=data::NOT_FOUND)throw;response.reset();}
            s.session.CheckLive();
            if(response && (response->shard_id()!=shard || response->notification().id()!=s.pending.front())) throw master::RpcError(EPROTO,"notification lookup changed identity");
            s.pending.pop_front();
            if(response && s.addressed(response->notification())) co_return response->notification();
            continue;
        }
        if(s.bootstrap) {
            wire::WatchRequest r;r.set_shard_id(shard);r.set_domain(wire::WatchRequest::NOTIFICATIONS);
            const auto response=co_await transport.Watch(std::move(r));status(response);
            if(response.shard_id()!=shard || !response.next_revision()) throw master::RpcError(EPROTO,"invalid initial Watch cursor");
            s.cursor=response.next_revision();s.bootstrap=false;s.snapshot=true;s.after.reset();
        }
        if(s.snapshot) {
            wire::KVScanRequest r;r.set_shard_id(shard);r.set_domain(wire::WatchRequest::NOTIFICATIONS);r.set_limit(64);if(s.after)r.set_start_after(*s.after);
            const auto page=co_await transport.Scan(std::move(r));status(page);
            if(page.shard_id()!=shard)throw master::RpcError(EPROTO,"notification snapshot changed Shard");
            for(const auto& e:page.entries())s.enqueue(e.key(),e.value());
            if(page.has_next_after()) {
                if(s.after && page.next_after()<=*s.after)throw master::RpcError(EPROTO,"notification snapshot cursor did not advance");
                s.after=page.next_after();
            } else s.snapshot=false;
            continue;
        }
        wire::WatchRequest r;r.set_shard_id(shard);r.set_domain(wire::WatchRequest::NOTIFICATIONS);r.set_from_revision(s.cursor);r.set_limit(64);
        const auto now=s.session.impl_->now();r.set_wait_ms(now<until?std::min<std::uint64_t>(100,until-now):0);
        const auto page=co_await transport.Watch(std::move(r));
        if(!page.has_status() || page.shard_id()!=shard)throw master::RpcError(EPROTO,"invalid notification Watch reply");
        if(page.status().code()==data::COMPACTED) {s.bootstrap=true;s.snapshot=true;s.after.reset();continue;}
        status(page);
        if(page.shard_id()!=shard || page.next_revision()<s.cursor)throw master::RpcError(EPROTO,"notification Watch cursor regressed");
        for(const auto& batch:page.batches())for(const auto& event:batch.events())if(event.operation()==wire::KVMutation::PUT)s.enqueue(event.key(),event.value());
        s.cursor=page.next_revision();
        if(!s.pending.empty() || page.more())continue;
        if(s.session.impl_->now()>=until)co_return std::nullopt;
    }
}
}
