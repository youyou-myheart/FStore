#pragma once
#include "sdk/fmeta_distributed_client.hpp"
#include <functional>

namespace chunkstore::meta {
// Owner-thread transport seam; useful for embedders and deterministic fault
// tests. Implementations must retain neither borrowed requests nor results.
class CoordinationTransport {
public:
    virtual ~CoordinationTransport() = default;
    virtual async::Task<wire::LeaseResponse> Grant(wire::GrantLeaseRequest) = 0;
    virtual async::Task<wire::LeaseResponse> Renew(wire::LeaseRequest) = 0;
    virtual async::Task<wire::LeaseResponse> Revoke(wire::LeaseRequest) = 0;
    virtual async::Task<wire::WatchResponse> Watch(wire::WatchRequest) = 0;
    virtual async::Task<wire::KVScanResponse> Scan(wire::KVScanRequest) = 0;
    virtual async::Task<wire::NotifyResponse> Get(wire::GetNotifyRequest) = 0;
    virtual async::Task<wire::NotifyResponse> Ack(wire::AckNotifyRequest) = 0;
};
enum class SessionState { Active, Uncertain, Lost, Closed };
struct SessionOptions {
    std::uint32_t shard_id = 0, ttl_ms = 3000;
    // Empty IDs are generated. Supply stable IDs to retry an ambiguous Open.
    std::string session_id, request_id;
    std::function<std::uint64_t()> now_ms; // Default CLOCK_BOOTTIME.
};
// All methods, results and destruction belong to the creating OS thread. The
// existing async::Loop drives renewal; no hidden OS thread is created. A local
// session is NOT a FServer fencing token or a Blob ownership grant.
class LeaseSession {
public:
    static async::Task<std::unique_ptr<LeaseSession>> OpenAsync(DistributedClient&, SessionOptions);
    static async::Task<std::unique_ptr<LeaseSession>> OpenAsync(std::unique_ptr<CoordinationTransport>, SessionOptions);
    ~LeaseSession();
    LeaseSession(const LeaseSession&) = delete;
    SessionState state() const;
    void CheckLive() const;
    wire::LeaseRequest identity() const;
    const std::string& last_error() const;
    async::Task<void> WaitLiveAsync(std::uint32_t timeout_ms = 5000);
    // Explicit revoke. Destructor only stops/drains existing renewal work.
    async::Task<void> CloseAsync();
    void Close() { CloseAsync().get(); }
    async::Task<wire::NotifyResponse> AckAsync(std::string notification_id, std::string executed_result);
    async::Task<wire::NotifyResponse> AckBlobHandoffAsync(std::string notification_id, wire::BlobHandoff executed);
private:
    async::Task<wire::NotifyResponse> ack_async(std::string, std::string, std::optional<wire::BlobHandoff>);
    friend class NotificationReader;
    struct Impl;
    explicit LeaseSession(std::unique_ptr<Impl>);
    std::unique_ptr<Impl> impl_;
};
// Pulls notifications addressed to this exact lease generation. On compaction
// it rescans current records before resuming history. Delivery is at least once;
// execute idempotently by Notification.id and explicitly Ack only after success.
// Session and client must outlive reader and its in-flight Tasks.
class NotificationReader {
public:
    explicit NotificationReader(LeaseSession&, std::string topic_prefix = {});
    ~NotificationReader();
    NotificationReader(const NotificationReader&) = delete;
    async::Task<std::optional<wire::Notification>> NextAsync(std::uint32_t wait_ms = 1000);
    std::optional<wire::Notification> Next(std::uint32_t wait_ms = 1000) { return NextAsync(wait_ms).get(); }
private:
    struct Impl; std::unique_ptr<Impl> impl_;
};
}
