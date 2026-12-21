#pragma once
#include "common/async.hpp"

#include "chunk.pb.h"
#include "common/chunk_types.hpp"

#include <memory>
#include <stdexcept>
#include <string>

#include <butil/iobuf.h>
#include <exception>
#include <optional>
#include <vector>
#include <type_traits>

namespace chunkstore {

class RpcError : public std::runtime_error {
public:
    RpcError(int code, const std::string& message) : std::runtime_error(message), code_(code) {}
    int code() const noexcept { return code_; }
private:
    int code_;
};

class RemoteChunkError : public std::runtime_error {
public:
    RemoteChunkError(rpc::v1::Code code, const std::string& message)
        : std::runtime_error(message), code_(code) {}
    rpc::v1::Code code() const noexcept { return code_; }
private:
    rpc::v1::Code code_;
};

enum class ReadReplicaPolicy {
    PrimaryFirst, // Always target nodes_[0] first (legacy deterministic order).
    RoundRobin,   // Distribute reads evenly across all replicas (3x aggregate read bandwidth).
};

struct ClientOptions {
    int connect_timeout_ms = 1000;
    int timeout_ms = 5000;
    std::uint64_t pg_epoch = 0;
    // Speculative backup read delay for closed/immutable chunks (0 = disabled).
    int hedge_after_ms = 0;
    ReadReplicaPolicy read_replica_policy = ReadReplicaPolicy::RoundRobin;
};

// Reuse a client across requests and threads. Finish requests before destruction.
class ChunkClient {
public:
    explicit ChunkClient(const std::string& endpoint, ClientOptions options = {});
    ~ChunkClient();
    ChunkClient(const ChunkClient&) = delete;
    ChunkClient& operator=(const ChunkClient&) = delete;

    std::uint64_t repair_chunk(std::string_view id, const std::string& destination,
                               int timeout_ms = 300000) const;
    std::uint64_t repair_chunk(std::string_view id, const std::string& destination,
                               rpc::v1::CopyPriority priority, int timeout_ms = 300000) const;
    rpc::v1::TrafficStatsResponse traffic_stats() const;
    rpc::v1::ListLocalPGsResponse list_pgs(std::uint32_t start = 0, std::uint32_t limit = 100) const;
    rpc::v1::PGInventoryResponse pg_chunks(std::uint32_t pg, std::string_view after = {}, std::uint32_t limit = 100) const;
    State create_chunk(std::string_view id, std::uint64_t capacity) const;
    AppendResult append(std::string_view id, std::uint64_t offset,
                        std::string_view data, std::uint32_t wait_timeout_ms) const;
    AppendResult append(std::string_view id, std::uint64_t offset,
                        const butil::IOBuf& data, std::uint32_t wait_timeout_ms) const;
    butil::IOBuf read_chunk(std::string_view id, std::uint64_t offset, std::size_t length) const;
    // Explicit durable barrier; does not close the Chunk or wait for missing appends.
    std::uint64_t sync_chunk(std::string_view id, std::optional<std::uint64_t> expected_length = std::nullopt) const;
    std::uint64_t delete_chunk(std::string_view id, bool permanent = false) const;
    State restore_chunk(std::string_view id, std::uint64_t deleted_at_ns) const;
    std::uint64_t freeze_chunk(std::string_view id) const;
    std::uint64_t freeze_chunk(std::string_view id, std::uint64_t expected_length) const;
    // Repair control operation; the server requires a matching SOURCE PG fence.
    std::uint64_t seal_chunk(std::string_view id, std::uint64_t recovery_token,
                             std::optional<std::uint64_t> expected_length = std::nullopt) const;
    struct ReadResult {
        butil::IOBuf data;
        std::optional<State> state;
        std::optional<bool> frozen;
        bool closed() const { return state && is_closed(*state); }
    };
    ReadResult read_with_state(std::string_view id, std::uint64_t offset, std::size_t length) const;

    // Inputs are owned until completion. Drive tasks with async::poll() or co_await.
    async::Task<State> create_chunk_async(std::string id, std::uint64_t capacity) const;
    async::Task<AppendResult> append_async(std::string id, std::uint64_t offset, std::string data, std::uint32_t wait_timeout_ms) const;
    async::Task<AppendResult> append_async(std::string id, std::uint64_t offset, butil::IOBuf data, std::uint32_t wait_timeout_ms) const;
    async::Task<std::uint64_t> sync_chunk_async(std::string id, std::optional<std::uint64_t> expected_length = std::nullopt) const;
    async::Task<butil::IOBuf> read_chunk_async(std::string id, std::uint64_t offset, std::size_t length) const;
    async::Task<ReadResult> read_with_state_async(std::string id, std::uint64_t offset, std::size_t length, async::Cancellation* cancellation = nullptr) const;
    async::Task<std::uint64_t> delete_chunk_async(std::string id, bool permanent = false) const;
    async::Task<State> restore_chunk_async(std::string id, std::uint64_t deleted_at_ns) const;
    async::Task<std::uint64_t> freeze_chunk_async(std::string id) const;
    async::Task<std::uint64_t> freeze_chunk_async(std::string id, std::uint64_t expected_length) const;
    async::Task<std::uint64_t> seal_chunk_async(std::string id, std::uint64_t recovery_token, std::optional<std::uint64_t> expected_length = std::nullopt) const;

private:
    friend class ReplicatedChunkClient;
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

struct ReplicaReply {
    std::string endpoint;
    std::string acknowledgement;
    std::exception_ptr error; // RpcError, RemoteChunkError or local exception, if any.
};

struct ReplicaReadResult {
    std::string endpoint;
    butil::IOBuf data;
    // Derived from state: true for both user Freeze and repair Seal.
    std::optional<bool> frozen;
    std::exception_ptr error; // Per-replica failure; data is empty and state unset.
    std::optional<State> state;
};

class ReplicaCommitError : public std::runtime_error {
public:
    explicit ReplicaCommitError(std::vector<ReplicaReply> replies,
                                std::string message = "replica commit incomplete");
    const std::vector<ReplicaReply>& replies() const noexcept { return replies_; }
private:
    std::vector<ReplicaReply> replies_;
};

// Concurrent all-replica writes; synchronous methods explicitly wait on async tasks. Share across callers and assign offsets externally.
class ReplicatedChunkClient {
public:
    explicit ReplicatedChunkClient(const std::vector<std::string>& endpoints, ClientOptions options = {});
    ReplicatedChunkClient(const ReplicatedChunkClient&) = delete;
    ReplicatedChunkClient& operator=(const ReplicatedChunkClient&) = delete;

    State create_chunk(std::string_view id, std::uint64_t capacity) const;
    AppendResult append(std::string_view id, std::uint64_t offset, std::string_view data,
                        std::uint32_t wait_timeout_ms) const;
    AppendResult append(std::string_view id, std::uint64_t offset, const butil::IOBuf& data,
                        std::uint32_t wait_timeout_ms) const;
    // BlobWriter uses this form: any failed RPC requires a fresh Chunk.
    AppendResult append_once(std::string_view id, std::uint64_t offset, const butil::IOBuf& data,
                             std::uint32_t wait_timeout_ms) const;
    // An exact-length Freeze succeeds when a strict majority acknowledges it.
    std::uint64_t freeze_chunk(std::string_view id, std::uint64_t expected_length) const;
    // All replicas must sync successfully and report the same durable length.
    std::uint64_t sync_chunk(std::string_view id, std::optional<std::uint64_t> expected_length = std::nullopt) const;
    // One immutable (frozen/sealed) reply or a strict majority of identical reads.
    butil::IOBuf read_chunk(std::string_view id, std::uint64_t offset, std::size_t length) const;
    // Read every replica concurrently, retaining every result in endpoint order.
    std::vector<ReplicaReadResult> read_replicas(std::string_view id, std::uint64_t offset,
                                              std::size_t length) const;

    async::Task<State> create_chunk_async(std::string id, std::uint64_t capacity) const;
    async::Task<AppendResult> append_async(std::string id, std::uint64_t offset, std::string data, std::uint32_t wait_timeout_ms) const;
    async::Task<AppendResult> append_async(std::string id, std::uint64_t offset, butil::IOBuf data, std::uint32_t wait_timeout_ms) const;
    async::Task<AppendResult> append_once_async(std::string id, std::uint64_t offset, butil::IOBuf data, std::uint32_t wait_timeout_ms) const;
    async::Task<std::uint64_t> freeze_chunk_async(std::string id, std::uint64_t expected_length) const;
    async::Task<std::uint64_t> sync_chunk_async(std::string id, std::optional<std::uint64_t> expected_length = std::nullopt) const;
    async::Task<butil::IOBuf> read_chunk_async(std::string id, std::uint64_t offset, std::size_t length) const;
    async::Task<std::vector<ReplicaReadResult>> read_replicas_async(std::string id, std::uint64_t offset, std::size_t length) const;

    struct HedgeStats {
        std::uint64_t triggered = 0;
        std::uint64_t won = 0;
    };
    HedgeStats hedge_stats() const noexcept {
        return {hedge_triggered_.load(std::memory_order_relaxed), hedge_won_.load(std::memory_order_relaxed)};
    }

private:
    struct Node {
        std::string endpoint;
        std::unique_ptr<ChunkClient> client;
    };
    std::vector<Node> nodes_;
    int hedge_after_ms_ = 0;
    ReadReplicaPolicy read_policy_ = ReadReplicaPolicy::RoundRobin;
    mutable std::atomic<std::size_t> read_rr_{0};
    mutable std::atomic<std::uint64_t> hedge_triggered_{0};
    mutable std::atomic<std::uint64_t> hedge_won_{0};
    async::Task<AppendResult> append_impl_async(std::string id, std::uint64_t offset, butil::IOBuf data,
                             std::uint32_t wait_timeout_ms, bool verify_existing) const;
    template<class Operation> auto commit_async(Operation operation, std::size_t required = 0) const
        -> async::Task<typename std::invoke_result_t<Operation, const ChunkClient&, std::size_t>::value_type>;
};

} // namespace chunkstore
