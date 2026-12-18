#pragma once

#include "common/metaspace_qos.hpp"
#include "fha/fha_storage.hpp"
#include "fha_storage.pb.h"
#include <functional>
#include <memory>
#include <thread>

namespace chunkstore::fha {
struct MetaIoOptions {
    unsigned workers = 16;
    // Per worker, including queued and executing requests.
    unsigned max_requests = 256;
    std::uint64_t max_bytes = 64 * 1024 * 1024;
    // Compatibility setting: additional fixed owners, shared by reads/writes.
    // There is no independent read pool. Prefer setting workers directly.
    unsigned read_workers = 0;
    // At most one reader owner spins, and competing read owners disable it.
    unsigned idle_poll_us = 50;
    // Optional Express-Lane QoS coordinator shared with ChunkStore.
    std::shared_ptr<MetaspaceQoS> qos = {};
    // Optional wait-free traffic counter callback for foreground metaspace I/O.
    std::function<void(std::uint64_t)> express_accounting = {};
};
struct MetaIoStats {
    std::uint64_t pending_requests = 0, pending_bytes = 0, rejected_requests = 0;
    std::uint64_t group_commits = 0, grouped_requests = 0;
    std::uint64_t ordered_waiting = 0;
};
class MetaService final : public ::fstore::fha::v1::MetaChunkService {
public:
    explicit MetaService(const std::filesystem::path& directory,
                         std::function<bool(std::uint64_t, std::stop_token)> trash_admission = {},
                         MetaIoOptions io = {});
    // The RPC server must Stop/Join before destroying this service.
    ~MetaService() override;
    MetaIoStats io_stats() const;
    void RetireJournal(google::protobuf::RpcController*, const ::fstore::fha::v1::RetireRequest*, ::fstore::fha::v1::WriteResponse*, google::protobuf::Closure*) override;
    FileReplica& store() { return store_; }
    void Fence(google::protobuf::RpcController*, const ::fstore::fha::v1::FenceRequest*, ::fstore::fha::v1::FenceResponse*, google::protobuf::Closure*) override;
    void Inventory(google::protobuf::RpcController*, const ::fstore::fha::v1::InventoryRequest*, ::fstore::fha::v1::InventoryResponse*, google::protobuf::Closure*) override;
    void CloseJournal(google::protobuf::RpcController*, const ::fstore::fha::v1::CloseRequest*, ::fstore::fha::v1::WriteResponse*, google::protobuf::Closure*) override;
    void InstallRoot(google::protobuf::RpcController*, const ::fstore::fha::v1::InstallRootRequest*, ::fstore::fha::v1::WriteResponse*, google::protobuf::Closure*) override;
    void Create(google::protobuf::RpcController*, const ::fstore::fha::v1::CreateRequest*,
                ::fstore::fha::v1::CreateResponse*, google::protobuf::Closure*) override;
    void Read(google::protobuf::RpcController*, const ::fstore::fha::v1::ReadRequest*,
              ::fstore::fha::v1::ReadResponse*, google::protobuf::Closure*) override;
    void Write(google::protobuf::RpcController*, const ::fstore::fha::v1::WriteRequest*,
               ::fstore::fha::v1::WriteResponse*, google::protobuf::Closure*) override;
private:
    struct IoExecutor;
    FileReplica store_;
    std::unique_ptr<IoExecutor> io_;
    std::function<bool(std::uint64_t, std::stop_token)> trash_admission_;
    std::jthread collector_;
};

struct RpcReplicaOptions {
    // Chosen when the channel is created, never changed for in-flight RPCs.
    // A fixed OS owner consistently selects token % connection_lanes.
    // More lanes reduce sharing but consume more sockets; valid range 1..64.
    unsigned connection_lanes = 16;
    // Background checkpoint append only; normal/Paxos/log RPCs keep timeout_ms.
    int checkpoint_timeout_ms = 500;
};

class RpcReplica final : public Replica {
public:
    explicit RpcReplica(const std::string& endpoint, int timeout_ms = 1000, std::uint64_t epoch = 0);
    RpcReplica(const std::string& endpoint, int timeout_ms, std::uint64_t epoch, RpcReplicaOptions options);
    ~RpcReplica() override;
    BackgroundFactory background_factory() const override;
    RpcReplica(const RpcReplica&) = delete;
    RpcReplica& operator=(const RpcReplica&) = delete;
    void create(const std::string& id, std::uint64_t capacity) override;
    void create_journal(const std::string& id, std::uint64_t capacity) override;
    void create_paxos(const std::string& id, std::uint64_t capacity) override;
    View read(const std::string& id) override;
    void retire_journal(const std::string&) override;
    Head head(const std::string& id) override;
    RangeView read_range(const std::string&, std::uint64_t offset, std::uint64_t length) override;
    void write(const std::string& id, std::uint64_t offset, std::string_view data, bool seal = false) override;
    std::unique_ptr<PendingWrite> begin_write(const std::string&, std::uint64_t, std::string_view, bool, CompletionSignal&) override;
    std::unique_ptr<PendingWrite> begin_append(const std::string&, std::uint64_t, std::string_view, CompletionSignal&) override;
    std::unique_ptr<PendingWrite> begin_checkpoint_write(const std::string&, std::uint64_t, std::string_view, CompletionSignal&) override;
    async::Task<void> create_async(std::string id, std::uint64_t capacity) override;
    async::Task<void> create_paxos_async(std::string id, std::uint64_t capacity) override;
    async::Task<View> read_async(std::string id) override;
    async::Task<RangeView> read_range_async(std::string id, std::uint64_t offset, std::uint64_t length) override;
    async::Task<void> create_journal_async(std::string id, std::uint64_t capacity) override;
    async::Task<Head> head_async(std::string id) override;
    async::Task<Head> probe_head_async(std::string id) override;
    async::Task<View> probe_read_async(std::string id) override;
    async::Task<void> write_async(std::string id, std::uint64_t offset, std::string data, bool seal = false) override;
    async::Task<void> retire_journal_async(std::string id) override;
private:
    std::unique_ptr<PendingWrite> start_write(const std::string&, std::uint64_t, std::string_view, bool, CompletionSignal&, bool ordered, bool checkpoint = false);
    struct Impl;
    std::unique_ptr<Impl> impl_;
};
} // namespace chunkstore::fha
