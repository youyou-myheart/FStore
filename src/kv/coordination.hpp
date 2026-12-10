#pragma once
#include "kv/replicated_kv.hpp"
#include "fmeta.pb.h"
#include <unordered_map>

namespace chunkstore::kv {
namespace coordination_wire = ::fstore::meta::v1;
class CoordinationError : public std::runtime_error {
public:
    ::fstore::master::v1::Code code;
    CoordinationError(::fstore::master::v1::Code c, const std::string& message) : std::runtime_error(message), code(c) {}
};
struct CoordinationOptions {
    fha::WatchPolicy history;
    std::uint64_t retention_ms = 24ULL*3600*1000;
    std::function<std::uint64_t()> monotonic_ms;
    std::function<std::uint64_t()> wall_ms;
    std::string group_prefix;
};
// Owner-thread, single-Shard coordination above the replicated KV interface.
// Notify ACK means the participant completed its application action. Expiration
// is NEVER an ACK and grants no authority over data-plane writes.
class Coordination {
public:
    Coordination(DB&, std::string namespace_prefix, std::string user_prefix, CoordinationOptions = {});
    ~Coordination();
    std::string Namespace(coordination_wire::WatchRequest::Domain) const;
    async::Task<coordination_wire::WatchResponse> Watch(coordination_wire::WatchRequest);
    async::Task<coordination_wire::LeaseResponse> GrantLease(coordination_wire::GrantLeaseRequest);
    async::Task<coordination_wire::LeaseResponse> KeepAlive(coordination_wire::LeaseRequest);
    async::Task<coordination_wire::LeaseResponse> RevokeLease(coordination_wire::LeaseRequest);
    // Caller holds application rows first. Retain through quorum/apply so that
    // Revoke/expiry cannot overtake an admitted conditional operation.
    async::Task<async::RowLocks::Guard> LockLease(coordination_wire::LeaseRequest);
    async::Task<coordination_wire::NotifyResponse> BeginNotify(coordination_wire::BeginNotifyRequest);
    // Runs only after target/lease validation, under the round lock. The caller
    // holds any application row locks. Mutations join the ACK's atomic batch.
    using AckMutation = std::function<void(const coordination_wire::Notification&, WriteBatch&)>;
    async::Task<coordination_wire::NotifyResponse> AckNotify(coordination_wire::AckNotifyRequest, AckMutation = {});
    async::Task<coordination_wire::NotifyResponse> GetNotify(coordination_wire::GetNotifyRequest);
    async::Task<void> Maintain(unsigned budget = 32);
private:
    DB& db_;
    std::string base_, user_;
    CoordinationOptions options_;
    async::RowLocks rows_;
    std::optional<fha::ReadTerm> term_;
    std::uint64_t term_started_ = 0;
    std::unordered_map<std::uint64_t, std::uint64_t> leases_;
    std::unordered_map<std::string, std::uint64_t> rounds_;
    std::string lease_cursor_, round_cursor_;
    void CheckTerm();
    std::uint64_t Now() const;
    std::uint64_t Wall() const;
    std::string LeaseKey(std::uint64_t) const;
    std::string RoundKey(const std::string&) const;
    std::uint64_t NextId();
    coordination_wire::Lease ReadLease(std::uint64_t);
    coordination_wire::Notification ReadRound(const std::string&);
    std::vector<std::string> RoundLocks(const coordination_wire::Notification&) const;
    async::Task<bool> Live(coordination_wire::Lease&);
    async::Task<void> Resolve(coordination_wire::Notification&);
    async::Task<void> SaveTerminal(coordination_wire::Notification&);
    coordination_wire::LeaseResponse LeaseReply(const coordination_wire::Lease&);
    coordination_wire::NotifyResponse NotifyReply(const coordination_wire::Notification&);
    async::Task<coordination_wire::LeaseResponse> UpdateLease(coordination_wire::LeaseRequest, bool revoke);
};
}
