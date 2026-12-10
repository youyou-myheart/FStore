#pragma once
#include "sdk/fmeta_client.hpp"
#include <optional>
#include <string_view>
#include <vector>

namespace chunkstore::meta {
// Pool-scoped distributed metadata/KV client. Cached topology and reusable
// bRPC channels; no FMaster call on a successful cached request. Thread safe.
// Retries only explicit pre-mutation NOT_LEADER/WRONG_SHARD rejections. A write
// transport failure is ambiguous and is returned; reuse request_id to retry.
class DistributedClient {
public:
    DistributedClient(const std::string& master_endpoint, std::string pool,
                      int connect_timeout_ms = 1000, int timeout_ms = 5000);
    ~DistributedClient();
    void Refresh() const;
    std::uint32_t ShardFor(std::string_view key) const;
    std::vector<std::uint32_t> Shards() const;
    std::uint64_t Put(std::string_view key, std::string_view value, std::string_view request_id = {}) const;
    std::uint64_t Delete(std::string_view key, std::string_view request_id = {}) const;
    std::uint64_t Write(const std::vector<wire::KVMutation>& mutations, std::string_view request_id = {}) const;
    std::optional<std::string> Get(std::string_view key, bool allow_stale = false) const;
    wire::KVScanResponse Scan(std::uint32_t shard_id, std::string_view prefix = {},
                             std::optional<std::string_view> start_after = std::nullopt,
                             std::uint32_t limit = 100, bool allow_stale = false) const;
    data::CreateBlobResponse create_blob(std::string_view name, std::uint32_t preallocate_chunks = 1,
                                       std::string_view request_id = {}) const;
    data::GetBlobResponse get_blob(std::string_view name, bool allow_stale = false) const;
    data::GetBlobResponse get_blob(std::uint64_t seq_id, bool allow_stale = false) const;
    data::AllocateChunksResponse allocate_chunks(std::uint64_t seq_id, std::uint32_t count,
                                                std::string_view request_id = {}) const;
    data::ListBlobChunksResponse list_blob_chunks(std::uint64_t seq_id, std::uint32_t limit = 100,
        std::optional<std::uint64_t> after_cursor = std::nullopt, bool allow_stale = false) const;
    data::LocateChunkResponse locate_chunk(std::string_view chunk_id) const;
    data::FinalizeChunkResponse finalize_chunk(std::string_view chunk_id, std::uint64_t length, bool freeze_pending) const;
    wire::FinalizeBlobResponse finalize_blob(std::uint64_t seq_id) const;
    async::Task<wire::FinalizeBlobResponse> finalize_blob_async(std::uint64_t seq_id) const;
    wire::DeleteBlobResponse delete_blob(std::uint64_t seq_id) const;
    async::Task<wire::DeleteBlobResponse> delete_blob_async(std::uint64_t seq_id) const;
    wire::DeleteBlobResponse get_blob_deletion(std::uint64_t seq_id) const;
    async::Task<wire::DeleteBlobResponse> get_blob_deletion_async(std::uint64_t seq_id) const;
    wire::FreezeBlobChunkResponse freeze_blob_chunk(std::string_view chunk_id) const;
    async::Task<wire::FreezeBlobChunkResponse> freeze_blob_chunk_async(std::string chunk_id) const;
    async::Task<void> RefreshAsync() const;
    async::Task<std::uint32_t> ShardForAsync(std::string key) const;
    async::Task<std::vector<std::uint32_t>> ShardsAsync() const;
    async::Task<std::uint64_t> PutAsync(std::string key, std::string value, std::string request_id = {}) const;
    async::Task<std::uint64_t> DeleteAsync(std::string key, std::string request_id = {}) const;
    async::Task<std::uint64_t> WriteAsync(std::vector<wire::KVMutation> mutations, std::string request_id = {}) const;
    async::Task<std::optional<std::string>> GetAsync(std::string key, bool allow_stale = false) const;
    async::Task<wire::KVScanResponse> ScanAsync(std::uint32_t shard_id, std::string prefix = {}, std::optional<std::string> start_after = std::nullopt, std::uint32_t limit = 100, bool allow_stale = false) const;
    async::Task<data::CreateBlobResponse> create_blob_async(std::string name, std::uint32_t preallocate_chunks = 1, std::string request_id = {}) const;
    async::Task<data::GetBlobResponse> get_blob_async(std::string name, bool allow_stale = false) const;
    async::Task<data::GetBlobResponse> get_blob_async(std::uint64_t seq_id, bool allow_stale = false) const;
    async::Task<data::AllocateChunksResponse> allocate_chunks_async(std::uint64_t seq_id, std::uint32_t count, std::string request_id = {}) const;
    async::Task<data::ListBlobChunksResponse> list_blob_chunks_async(std::uint64_t seq_id, std::uint32_t limit = 100, std::optional<std::uint64_t> after_cursor = std::nullopt, bool allow_stale = false) const;
    async::Task<data::LocateChunkResponse> locate_chunk_async(std::string chunk_id) const;
    async::Task<data::FinalizeChunkResponse> finalize_chunk_async(std::string chunk_id, std::uint64_t length, bool freeze_pending) const;
    // Request APIs expose route groups, conditional writes and bounded range scans.
    wire::KVWriteResponse WriteKV(wire::KVWriteRequest request) const;
    async::Task<wire::KVWriteResponse> WriteKVAsync(wire::KVWriteRequest request) const;
    wire::ConditionalWriteKVResponse ConditionalWrite(wire::ConditionalWriteKVRequest request) const;
    async::Task<wire::ConditionalWriteKVResponse> ConditionalWriteAsync(wire::ConditionalWriteKVRequest request) const;
    wire::KVGetResponse GetKV(wire::KVGetRequest request) const;
    async::Task<wire::KVGetResponse> GetKVAsync(wire::KVGetRequest request) const;
    wire::KVScanResponse ScanKV(wire::KVScanRequest request) const;
    async::Task<wire::KVScanResponse> ScanKVAsync(wire::KVScanRequest request) const;
    wire::WatchResponse Watch(wire::WatchRequest request) const;
    async::Task<wire::WatchResponse> WatchAsync(wire::WatchRequest request) const;
    wire::LeaseResponse GrantLease(wire::GrantLeaseRequest request) const;
    async::Task<wire::LeaseResponse> GrantLeaseAsync(wire::GrantLeaseRequest request) const;
    wire::LeaseResponse KeepAlive(wire::LeaseRequest request) const;
    async::Task<wire::LeaseResponse> KeepAliveAsync(wire::LeaseRequest request) const;
    wire::LeaseResponse RevokeLease(wire::LeaseRequest request) const;
    async::Task<wire::LeaseResponse> RevokeLeaseAsync(wire::LeaseRequest request) const;
    wire::NotifyResponse BeginNotify(wire::BeginNotifyRequest request) const;
    async::Task<wire::NotifyResponse> BeginNotifyAsync(wire::BeginNotifyRequest request) const;
    wire::NotifyResponse AckNotify(wire::AckNotifyRequest request) const;
    async::Task<wire::NotifyResponse> AckNotifyAsync(wire::AckNotifyRequest request) const;
    wire::NotifyResponse GetNotify(wire::GetNotifyRequest request) const;
    async::Task<wire::NotifyResponse> GetNotifyAsync(wire::GetNotifyRequest request) const;
    // Read current Lease/Notification records when replay returns COMPACTED.
    // Same page semantics as Scan; not an MVCC snapshot across pages.
    wire::KVScanResponse ScanCoordination(wire::KVScanRequest request) const;
    async::Task<wire::KVScanResponse> ScanCoordinationAsync(wire::KVScanRequest request) const;
private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};
}
