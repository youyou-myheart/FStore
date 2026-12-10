#include "kv/coordination.hpp"
#include "common/async_timer.hpp"
#include "common/routing/kv_group.hpp"
#include <algorithm>
#include <set>
#include <ctime>

namespace chunkstore::kv {
namespace w = coordination_wire;
namespace m = ::fstore::master::v1;
namespace {
void require(bool yes, m::Code code, const char* message) { if (!yes) throw CoordinationError(code, message); }
void token(const std::string& value) {
    require(!value.empty() && value.size() <= 128 && value.find_first_not_of(
        "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_.:-") == value.npos,
        m::INVALID_ARGUMENT, "identifier requires 1..128 safe ASCII characters");
}
template<class T> T parse(const std::optional<std::string>& bytes) {
    require(bytes.has_value(), m::NOT_FOUND, "coordination record not found");
    T result; if (!result.ParseFromString(*bytes)) throw Corrupt("invalid coordination protobuf"); return result;
}
bool same(const w::NotifyTarget& a, const w::NotifyTarget& b) { return a.lease_id()==b.lease_id() && a.generation()==b.generation(); }
void identity(const w::Lease& l, const w::LeaseRequest& r) {
    require(l.id()==r.lease_id() && l.generation()==r.generation() && l.session_id()==r.session_id(),
            m::LEASE_EXPIRED, "stale lease generation or incorrect session");
}
std::uint64_t milliseconds(clockid_t clock) {
    timespec t{}; if (clock_gettime(clock, &t)) throw std::runtime_error("cannot read lease clock");
    return std::uint64_t(t.tv_sec)*1000+t.tv_nsec/1000000;
}
}
Coordination::Coordination(DB& db, std::string base, std::string user, CoordinationOptions options)
    : db_(db), base_(std::move(base)), user_(std::move(user)), options_(std::move(options)) {
    if (base_.empty() || user_.empty() || base_.starts_with(user_) || user_.starts_with(base_))
        throw std::invalid_argument("coordination and user namespaces must be disjoint");
    options_.history.prefixes = {user_, base_+"lease/", base_+"notify/", base_+"init"};
    if (!options_.group_prefix.empty()) options_.history.prefixes.push_back(options_.group_prefix);
    db_.ConfigureWatch(options_.history);
}
Coordination::~Coordination() { (void)db_.GetState(); }
std::uint64_t Coordination::Now() const { return options_.monotonic_ms ? options_.monotonic_ms() : milliseconds(CLOCK_BOOTTIME); }
std::uint64_t Coordination::Wall() const { return options_.wall_ms ? options_.wall_ms() : milliseconds(CLOCK_REALTIME); }
void Coordination::CheckTerm() {
    const auto term = db_.CheckReadLease();
    if (!term_ || *term_ != term) { leases_.clear(); rounds_.clear(); term_ = term; term_started_ = Now(); }
}
std::string Coordination::LeaseKey(std::uint64_t id) const { return base_+"lease/"+fha::watch_number(id); }
std::string Coordination::RoundKey(const std::string& id) const { return base_+"notify/"+id; }
std::uint64_t Coordination::NextId() {
    auto saved = db_.Get(base_+"sequence"); const auto id = saved ? fha::watch_number(*saved) : 0;
    require(id != UINT64_MAX, m::CONFLICT, "coordination id exhausted"); return id+1;
}
w::Lease Coordination::ReadLease(std::uint64_t id) { return parse<w::Lease>(db_.Get(LeaseKey(id))); }
w::Notification Coordination::ReadRound(const std::string& id) { token(id); return parse<w::Notification>(db_.Get(RoundKey(id))); }
std::vector<std::string> Coordination::RoundLocks(const w::Notification& round) const {
    std::vector<std::string> keys{RoundKey(round.id())};
    for (const auto& target : round.targets()) keys.push_back(LeaseKey(target.lease_id()));
    return keys;
}
async::Task<bool> Coordination::Live(w::Lease& lease) {
    CheckTerm();
    if (lease.state() != w::Lease::LIVE) co_return false;
    const auto now = Now(); const auto deadline = leases_.try_emplace(lease.id(), term_started_+lease.ttl_ms()).first->second;
    if (now < deadline) co_return true;
    lease.set_state(w::Lease::EXPIRED); lease.set_gc_after_ms(Wall()+options_.retention_ms);
    co_await db_.PutAsync(LeaseKey(lease.id()), lease.SerializeAsString()); leases_.erase(lease.id());
    co_return false;
}
w::LeaseResponse Coordination::LeaseReply(const w::Lease& lease) {
    CheckTerm(); const auto read_term = db_.CheckReadLease(); w::LeaseResponse response; response.mutable_status()->set_code(m::OK);
    *response.mutable_lease() = lease; response.set_revision(db_.GetState().last_applied);
    const auto it = leases_.find(lease.id());
    const auto now = Now();
    if (lease.state()==w::Lease::LIVE && it!=leases_.end()) response.set_remaining_ms(it->second>now ? it->second-now : 0);
    db_.ValidateReadLease(read_term); return response;
}
w::NotifyResponse Coordination::NotifyReply(const w::Notification& round) {
    CheckTerm(); const auto read_term = db_.CheckReadLease(); w::NotifyResponse response; response.mutable_status()->set_code(m::OK);
    *response.mutable_notification()=round; response.set_revision(db_.GetState().last_applied); db_.ValidateReadLease(read_term); return response;
}
async::Task<w::LeaseResponse> Coordination::GrantLease(w::GrantLeaseRequest request) {
    token(request.session_id()); token(request.request_id());
    const auto ttl = request.ttl_ms() ? request.ttl_ms() : 3000;
    require(ttl>=500 && ttl<=60000, m::INVALID_ARGUMENT, "lease TTL must be 500..60000 ms");
    CheckTerm(); const auto receipt_key=base_+"lease-receipt/"+request.request_id();
    std::vector<std::string> keys{base_+"sequence",receipt_key};
    std::optional<async::RowLocks::Guard> guard(co_await rows_.lock(std::move(keys))); CheckTerm();
    const auto signature=request.SerializeAsString();
    if (auto saved=db_.Get(receipt_key)) {
        auto receipt=parse<w::LeaseReceipt>(saved); require(receipt.signature()==signature,m::CONFLICT,"request_id reused with different lease parameters");
        // Never wait for a lease while holding the allocation sequence: BeginNotify
        // acquires leases before that sequence. The receipt pins an immutable ID.
        guard.reset();
        std::vector<std::string> lease_keys{LeaseKey(receipt.lease().id())}; auto lease_guard=co_await rows_.lock(std::move(lease_keys));
        auto lease=ReadLease(receipt.lease().id()); (void)co_await Live(lease); co_return LeaseReply(lease);
    }
    w::Lease lease; lease.set_id(NextId()); lease.set_generation(lease.id()); lease.set_session_id(request.session_id());
    lease.set_ttl_ms(ttl); lease.set_request_id(request.request_id()); lease.set_state(w::Lease::LIVE);
    w::LeaseReceipt receipt; receipt.set_signature(signature); *receipt.mutable_lease()=lease;
    WriteBatch batch; batch.Put(base_+"sequence",fha::watch_number(lease.id())); batch.Put(LeaseKey(lease.id()),lease.SerializeAsString());
    batch.Put(receipt_key,receipt.SerializeAsString()); co_await db_.WriteAsync(batch);
    leases_[lease.id()]=Now()+ttl; CheckTerm(); co_return LeaseReply(lease);
}
async::Task<w::LeaseResponse> Coordination::UpdateLease(w::LeaseRequest request, bool revoke) {
    CheckTerm(); std::vector<std::string> keys{LeaseKey(request.lease_id())}; auto guard=co_await rows_.lock(std::move(keys)); CheckTerm();
    auto lease=ReadLease(request.lease_id()); identity(lease,request);
    if (revoke && lease.state()==w::Lease::REVOKED) co_return LeaseReply(lease);
    require(co_await Live(lease),m::LEASE_EXPIRED,"lease expired or revoked; obtain a new generation");
    if (revoke) {
        lease.set_state(w::Lease::REVOKED); lease.set_gc_after_ms(Wall()+options_.retention_ms);
        co_await db_.PutAsync(LeaseKey(lease.id()),lease.SerializeAsString()); leases_.erase(lease.id());
    } else leases_[lease.id()]=Now()+lease.ttl_ms();
    co_return LeaseReply(lease);
}
async::Task<w::LeaseResponse> Coordination::KeepAlive(w::LeaseRequest request) { return UpdateLease(std::move(request),false); }
async::Task<w::LeaseResponse> Coordination::RevokeLease(w::LeaseRequest request) { return UpdateLease(std::move(request),true); }
async::Task<async::RowLocks::Guard> Coordination::LockLease(w::LeaseRequest request) {
    CheckTerm();
    std::vector<std::string> keys{LeaseKey(request.lease_id())};
    auto guard=co_await rows_.lock(std::move(keys)); CheckTerm();
    auto lease=ReadLease(request.lease_id()); identity(lease,request);
    require(co_await Live(lease),m::LEASE_EXPIRED,"conditional write lease is not live");
    co_return std::move(guard);
}
async::Task<void> Coordination::SaveTerminal(w::Notification& round) {
    round.set_gc_after_ms(Wall()+options_.retention_ms);
    co_await db_.PutAsync(RoundKey(round.id()),round.SerializeAsString()); rounds_.erase(round.id());
}
async::Task<void> Coordination::Resolve(w::Notification& round) {
    CheckTerm(); if (round.state()!=w::Notification::PENDING) co_return;
    const auto deadline=rounds_.try_emplace(round.id(),term_started_+round.timeout_ms()).first->second;
    for (const auto& target : round.targets()) {
        if (std::any_of(round.acknowledgements().begin(),round.acknowledgements().end(),[&](const auto& ack){return same(ack.target(),target);})) continue;
        auto saved=db_.Get(LeaseKey(target.lease_id()));
        bool live=false;
        if (saved) { auto lease=parse<w::Lease>(saved); live=lease.generation()==target.generation() && co_await Live(lease); }
        if (!live) { round.set_state(w::Notification::TARGET_EXPIRED); co_await SaveTerminal(round); co_return; }
    }
    if (Now()>=deadline) { round.set_state(w::Notification::TIMED_OUT); co_await SaveTerminal(round); }
}
async::Task<w::NotifyResponse> Coordination::BeginNotify(w::BeginNotifyRequest request) {
    token(request.request_id()); require(!request.topic().empty() && request.topic().size()<=1024 && request.payload().size()<=65536,
        m::INVALID_ARGUMENT,"notification requires a topic <=1 KiB and payload <=64 KiB");
    require(request.targets_size()>0 && request.targets_size()<=128,m::INVALID_ARGUMENT,"notification requires 1..128 explicit target leases");
    const auto timeout=request.timeout_ms() ? request.timeout_ms() : 10000;
    require(timeout>=100 && timeout<=60000,m::INVALID_ARGUMENT,"notify timeout must be 100..60000 ms");
    std::set<std::uint64_t> targets;
    const auto receipt_key=base_+"notify-receipt/"+request.request_id();
    std::vector<std::string> keys{base_+"sequence",receipt_key};
    for (const auto& target : request.targets()) {
        require(target.lease_id() && target.generation() && targets.insert(target.lease_id()).second,m::INVALID_ARGUMENT,"duplicate or invalid target");
        keys.push_back(LeaseKey(target.lease_id()));
    }
    CheckTerm(); auto guard=co_await rows_.lock(std::move(keys)); CheckTerm();
    const auto signature=request.SerializeAsString();
    if (auto saved=db_.Get(receipt_key)) {
        const auto receipt=parse<w::NotifyReceipt>(saved); require(receipt.signature()==signature,m::CONFLICT,"request_id reused with different notification");
        // Return the durable state; GetNotify resolves timeouts under its full lock set.
        co_return NotifyReply(ReadRound(receipt.notification().id()));
    }
    for (const auto& target : request.targets()) {
        auto lease=ReadLease(target.lease_id()); require(lease.generation()==target.generation() && co_await Live(lease),m::LEASE_EXPIRED,"target lease is not live");
    }
    const auto id=NextId(); w::Notification round; round.set_id(fha::watch_number(id)); round.set_request_id(request.request_id());
    round.set_topic(request.topic()); round.set_payload(request.payload()); *round.mutable_targets()=request.targets(); round.set_timeout_ms(timeout);
    w::NotifyReceipt receipt; receipt.set_signature(signature); *receipt.mutable_notification()=round;
    WriteBatch batch; batch.Put(base_+"sequence",fha::watch_number(id)); batch.Put(RoundKey(round.id()),round.SerializeAsString()); batch.Put(receipt_key,receipt.SerializeAsString());
    co_await db_.WriteAsync(batch); rounds_[round.id()]=Now()+timeout; CheckTerm(); co_return NotifyReply(round);
}
async::Task<w::NotifyResponse> Coordination::GetNotify(w::GetNotifyRequest request) {
    CheckTerm(); auto round=ReadRound(request.notify_id()); auto guard=co_await rows_.lock(RoundLocks(round));
    round=ReadRound(request.notify_id()); co_await Resolve(round); co_return NotifyReply(round);
}
async::Task<w::NotifyResponse> Coordination::AckNotify(w::AckNotifyRequest request, AckMutation mutation) {
    require(!request.has_blob_handoff() || bool(mutation),m::INVALID_ARGUMENT,"Blob handoff requires application validation");
    require(request.result().size()<=4096,m::INVALID_ARGUMENT,"ACK result exceeds 4 KiB");
    CheckTerm(); auto round=ReadRound(request.notify_id()); auto guard=co_await rows_.lock(RoundLocks(round));
    CheckTerm(); round=ReadRound(request.notify_id());
    w::NotifyTarget target; target.set_lease_id(request.lease().lease_id()); target.set_generation(request.lease().generation());
    require(std::any_of(round.targets().begin(),round.targets().end(),[&](const auto& t){return same(t,target);}),m::CONFLICT,"session is not a notification target");
    for (const auto& ack : round.acknowledgements()) if (same(ack.target(),target)) {
        require(ack.session_id()==request.lease().session_id(),m::LEASE_EXPIRED,"ACK session does not match the durable acknowledgement");
        require(ack.result()==request.result() && ack.has_blob_handoff()==request.has_blob_handoff() && ack.blob_handoff().SerializeAsString()==request.blob_handoff().SerializeAsString(),m::CONFLICT,"ACK retry changed result"); co_return NotifyReply(round);
    }
    co_await Resolve(round);
    require(round.state()==w::Notification::PENDING,m::CONFLICT,"notification already terminated without this ACK");
    auto lease=ReadLease(request.lease().lease_id()); identity(lease,request.lease());
    require(co_await Live(lease),m::LEASE_EXPIRED,"ACK lease expired");
    WriteBatch batch;
    if(mutation)mutation(round,batch);
    auto* ack=round.add_acknowledgements(); *ack->mutable_target()=target; ack->set_result(request.result()); ack->set_session_id(lease.session_id());
    if(request.has_blob_handoff())*ack->mutable_blob_handoff()=request.blob_handoff();
    const bool complete=round.acknowledgements_size()==round.targets_size();
    if(complete){round.set_state(w::Notification::COMPLETE);round.set_gc_after_ms(Wall()+options_.retention_ms);}
    batch.Put(RoundKey(round.id()),round.SerializeAsString());co_await db_.WriteAsync(batch);
    if(complete)rounds_.erase(round.id());
    co_return NotifyReply(round);
}
std::string Coordination::Namespace(w::WatchRequest::Domain domain) const {
    switch (domain) {
    case w::WatchRequest::KV: return user_;
    case w::WatchRequest::NOTIFICATIONS: return base_+"notify/";
    case w::WatchRequest::LEASES: return base_+"lease/";
    default: throw CoordinationError(m::INVALID_ARGUMENT,"unknown coordination domain");
    }
}
async::Task<w::WatchResponse> Coordination::Watch(w::WatchRequest request) {
    require(request.prefix().size()<=4096 && request.limit()<=1024 && request.wait_ms()<=30000 && request.from_revision()!=UINT64_MAX,
        m::INVALID_ARGUMENT,"invalid Watch prefix, revision, page size or wait (max 30 seconds)");
    CheckTerm();
    auto prefix=Namespace(request.domain());
    if(request.has_route_key()) {
        require(request.domain()==w::WatchRequest::KV && !options_.group_prefix.empty(),m::INVALID_ARGUMENT,"route_key requires grouped user KV");
        prefix=options_.group_prefix+meta::group_suffix(request.route_key())+"data/";
    }
    // Establish the durable starting floor once, even on an otherwise idle Shard.
    if (!db_.Get(base_+"init")) { std::vector<std::string> keys{base_+"init"}; auto guard=co_await rows_.lock(std::move(keys));
        if (!db_.Get(base_+"init")) co_await db_.PutAsync(base_+"init","1"); }
    auto from=request.from_revision(); const auto deadline=Now()+std::min<std::uint32_t>(request.wait_ms(),50);
    for (;;) {
        const auto read_term = db_.CheckReadLease();
        const auto page=db_.Watch(prefix+request.prefix(),from,request.limit()?request.limit():64);
        w::WatchResponse result; result.mutable_status()->set_code(m::OK); result.set_revision(page.revision);
        result.set_compacted_revision(page.compacted); result.set_next_revision(page.next_revision); result.set_more(page.more);
        if (from && from<=page.compacted) { result.mutable_status()->set_code(m::COMPACTED); result.mutable_status()->set_message("history compacted; resnapshot and resume after its revision"); co_return result; }
        for (const auto& batch : page.batches) {
            auto* output=result.add_batches(); output->set_revision(batch.revision); unsigned index=0;
            for (const auto& mutation : batch.mutations) { auto* event=output->add_events(); event->set_index(batch.indexes[index++]);
                event->set_operation(mutation.operation==fha::KvOperation::Put?w::KVMutation::PUT:w::KVMutation::DELETE);
                event->set_key(mutation.key.substr(prefix.size())); event->set_value(mutation.value); }
        }
        db_.ValidateReadLease(read_term);
        if (result.batches_size() || page.more || !request.wait_ms() || Now()>=deadline) co_return result;
        from=page.next_revision;
        const auto now = Now(); if (now < deadline) co_await async::Timer(std::chrono::milliseconds(std::min<std::uint64_t>(10,deadline-now)));
    }
}
async::Task<void> Coordination::Maintain(unsigned budget) {
    if (!budget || budget>128) throw std::invalid_argument("coordination maintenance budget must be 1..128");
    CheckTerm();
    auto entries=db_.Scan(base_+"lease/",lease_cursor_.empty()?std::nullopt:std::optional<std::string_view>(lease_cursor_),budget);
    for (const auto& entry : entries) {
        std::vector<std::string> keys{entry.key}; auto guard=co_await rows_.lock(std::move(keys));
        auto saved=db_.Get(entry.key); if (!saved) continue;
        auto lease=parse<w::Lease>(saved); (void)co_await Live(lease);
        if (lease.state()!=w::Lease::LIVE && lease.gc_after_ms() && Wall()>=lease.gc_after_ms()) {
            WriteBatch batch; batch.Delete(entry.key); batch.Delete(base_+"lease-receipt/"+lease.request_id()); co_await db_.WriteAsync(batch); leases_.erase(lease.id());
        }
        lease_cursor_=entry.key;
    }
    if (entries.size()<budget) lease_cursor_.clear();
    entries=db_.Scan(base_+"notify/",round_cursor_.empty()?std::nullopt:std::optional<std::string_view>(round_cursor_),budget);
    for (const auto& entry : entries) {
        auto round=parse<w::Notification>(entry.value); auto guard=co_await rows_.lock(RoundLocks(round));
        auto saved=db_.Get(entry.key); if (!saved) continue; round=parse<w::Notification>(saved); co_await Resolve(round);
        if (round.state()!=w::Notification::PENDING && round.gc_after_ms() && Wall()>=round.gc_after_ms()) {
            WriteBatch batch; batch.Delete(entry.key); batch.Delete(base_+"notify-receipt/"+round.request_id()); co_await db_.WriteAsync(batch); rounds_.erase(round.id());
        }
        round_cursor_=entry.key;
    }
    if (entries.size()<budget) round_cursor_.clear();
}
}
