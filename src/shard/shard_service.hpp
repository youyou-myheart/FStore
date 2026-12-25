#pragma once
#include "common/rpc/completion.hpp"

#include "fha_control.pb.h"
#include "fmaster.pb.h"
#include "fmeta.pb.h"

#include <filesystem>
#include <functional>
#include <memory>
#include <vector>

namespace chunkstore::master { class Store; }
namespace chunkstore {
enum class ServiceRole { LegacyCombined, Topology, Metadata };
// Validation has no network side effects beyond endpoint name resolution.
// Returns canonical endpoint strings so aliases cannot become extra votes.
::fstore::fha::control::v1::Config validate_control_config(::fstore::fha::control::v1::Config config);
::fstore::fha::control::v1::Config load_control_config(const std::filesystem::path& path);

// Application assembly above Shard/KV/FHA. Owns RPC dispatch and OS workers;
// creates Instance -> DB -> meta::Shard on each owner and destroys in reverse.
// Keeping this service outside namespace/target fha prevents core FHA from
// depending on FMaster/FMeta business requests or resource configuration.
class ShardService final : public ::fstore::fha::control::v1::FhaService {
public:
    explicit ShardService(const std::filesystem::path& config_path, master::Store* store = nullptr,
                            ServiceRole role = ServiceRole::LegacyCombined);
    ShardService(const ::fstore::fha::control::v1::Config& config, master::Store* store,
                   ServiceRole role, const std::vector<std::uint32_t>& local_shards,
                   std::function<bool()> authorized = {});
    void configuration_barrier();
    void drain_pg(const ::fstore::fha::control::v1::DrainPGRequest&);
    void DrainPG(google::protobuf::RpcController*, const ::fstore::fha::control::v1::DrainPGRequest*,
                 ::fstore::fha::control::v1::StatusResponse*, google::protobuf::Closure*) override;
    // Runtime must drain external calls before changing this metadata-only set.
    // Unchanged workers retain their FHA/FSM and leadership.
    void reconfigure(const ::fstore::fha::control::v1::Config&, const std::vector<std::uint32_t>& local_shards);
    void set_local_shards(const std::vector<std::uint32_t>& local_shards);
    ~ShardService() override;
    void Bootstrap(google::protobuf::RpcController*, const ::fstore::fha::control::v1::ShardRequest*,
                   ::fstore::fha::control::v1::StatusResponse*, google::protobuf::Closure*) override;
    void Campaign(google::protobuf::RpcController*, const ::fstore::fha::control::v1::ShardRequest*,
                  ::fstore::fha::control::v1::CampaignResponse*, google::protobuf::Closure*) override;
    void ChangeMember(google::protobuf::RpcController*, const ::fstore::fha::control::v1::ChangeMemberRequest*,
                      ::fstore::fha::control::v1::StatusResponse*, google::protobuf::Closure*) override;
    void StepDown(google::protobuf::RpcController*, const ::fstore::fha::control::v1::ShardRequest*,
                  ::fstore::fha::control::v1::StatusResponse*, google::protobuf::Closure*) override;
    void TransferLeader(google::protobuf::RpcController*, const ::fstore::fha::control::v1::TransferLeaderRequest*,
                        ::fstore::fha::control::v1::StatusResponse*, google::protobuf::Closure*) override;
    void Status(google::protobuf::RpcController*, const ::fstore::fha::control::v1::ShardRequest*,
                ::fstore::fha::control::v1::StatusResponse*, google::protobuf::Closure*) override;
    void StatusAsync(google::protobuf::RpcController*, const ::fstore::fha::control::v1::ShardRequest*,
                     ::fstore::fha::control::v1::StatusResponse*, rpc::Completion);
    void RecoveryStatus(google::protobuf::RpcController*, const ::fstore::fha::control::v1::ShardRequest*,
                ::fstore::fha::control::v1::RecoveryStatusResponse*, google::protobuf::Closure*) override;
    void CollectGarbage(google::protobuf::RpcController*, const ::fstore::fha::control::v1::GarbageCollectRequest*,
                ::fstore::fha::control::v1::GarbageCollectResponse*, google::protobuf::Closure*) override;
    void Propose(google::protobuf::RpcController*, const ::fstore::fha::control::v1::ProposeRequest*,
                 ::fstore::fha::control::v1::DataResponse*, google::protobuf::Closure*) override;
    void LocalGet(google::protobuf::RpcController*, const ::fstore::fha::control::v1::LocalGetRequest*,
                  ::fstore::fha::control::v1::LocalGetResponse*, google::protobuf::Closure*) override;
    void Snapshot(google::protobuf::RpcController*, const ::fstore::fha::control::v1::ShardRequest*,
                  ::fstore::fha::control::v1::DataResponse*, google::protobuf::Closure*) override;
    void Append(google::protobuf::RpcController*, const ::fstore::fha::control::v1::DataRequest*,
                ::fstore::fha::control::v1::DataResponse*, google::protobuf::Closure*) override;
    void Checkpoint(google::protobuf::RpcController*, const ::fstore::fha::control::v1::DataRequest*,
                    ::fstore::fha::control::v1::DataResponse*, google::protobuf::Closure*) override;
    void RouteBlob(google::protobuf::RpcController*, const ::fstore::fha::control::v1::RouteBlobRequest*,
                   ::fstore::fha::control::v1::RouteBlobResponse*, google::protobuf::Closure*) override;
    void ScanRaw(google::protobuf::RpcController*, const ::fstore::fha::control::v1::ScanRawRequest*,
                 ::fstore::fha::control::v1::ScanRawResponse*, google::protobuf::Closure*) override;
    void MigrateBatch(google::protobuf::RpcController*, const ::fstore::fha::control::v1::MigrateBatchRequest*,
                      ::fstore::fha::control::v1::MigrateBatchResponse*, google::protobuf::Closure*) override;

    // FMeta business dispatch (also used by legacy FMaster): borrow the request while the fixed shard owner
    // executes, then copy the owner's response before it releases allocations.
    void put_kv(const ::fstore::meta::v1::KVPutRequest&, ::fstore::meta::v1::KVWriteResponse&);
    void delete_kv(const ::fstore::meta::v1::KVDeleteRequest&, ::fstore::meta::v1::KVWriteResponse&);
    void write_kv(const ::fstore::meta::v1::KVWriteRequest&, ::fstore::meta::v1::KVWriteResponse&);
    void conditional_write_kv(const ::fstore::meta::v1::ConditionalWriteKVRequest&, ::fstore::meta::v1::ConditionalWriteKVResponse&);
    void get_kv(const ::fstore::meta::v1::KVGetRequest&, ::fstore::meta::v1::KVGetResponse&);
    void scan_kv(const ::fstore::meta::v1::KVScanRequest&, ::fstore::meta::v1::KVScanResponse&);
    void create_blob(const ::fstore::master::v1::CreateBlobRequest&, ::fstore::master::v1::CreateBlobResponse&);
    void allocate_blobs(const ::fstore::master::v1::AllocateBlobsRequest&, ::fstore::master::v1::AllocateBlobsResponse&);
    void allocate_chunks(const ::fstore::master::v1::AllocateChunksRequest&, ::fstore::master::v1::AllocateChunksResponse&);
    void get_blob(const ::fstore::master::v1::GetBlobRequest&, ::fstore::master::v1::GetBlobResponse&);
    void list_blob_chunks(const ::fstore::master::v1::ListBlobChunksRequest&, ::fstore::master::v1::ListBlobChunksResponse&);
    void finalize_chunk(const ::fstore::master::v1::FinalizeChunkRequest&, ::fstore::master::v1::FinalizeChunkResponse&);
    void freeze_blob_chunk(const ::fstore::meta::v1::FreezeBlobChunkRequest&, ::fstore::meta::v1::FreezeBlobChunkResponse&);
    void delete_blob(const ::fstore::meta::v1::DeleteBlobRequest&, ::fstore::meta::v1::DeleteBlobResponse&);
    void finalize_blob(const ::fstore::meta::v1::DeleteBlobRequest&, ::fstore::meta::v1::FinalizeBlobResponse&);
    void get_blob_deletion(const ::fstore::meta::v1::DeleteBlobRequest&, ::fstore::meta::v1::DeleteBlobResponse&);
    void locate_chunk(const ::fstore::master::v1::LocateChunkRequest&, ::fstore::master::v1::LocateChunkResponse&);
    // Borrow request/response until completion; server framework owns these messages.
    void create_blob_async(const ::fstore::master::v1::CreateBlobRequest&, ::fstore::master::v1::CreateBlobResponse&, rpc::Completion);
    void allocate_blobs_async(const ::fstore::master::v1::AllocateBlobsRequest&, ::fstore::master::v1::AllocateBlobsResponse&, rpc::Completion);
    void allocate_chunks_async(const ::fstore::master::v1::AllocateChunksRequest&, ::fstore::master::v1::AllocateChunksResponse&, rpc::Completion);
    void get_blob_async(const ::fstore::master::v1::GetBlobRequest&, ::fstore::master::v1::GetBlobResponse&, rpc::Completion);
    void list_blob_chunks_async(const ::fstore::master::v1::ListBlobChunksRequest&, ::fstore::master::v1::ListBlobChunksResponse&, rpc::Completion);
    void locate_chunk_async(const ::fstore::master::v1::LocateChunkRequest&, ::fstore::master::v1::LocateChunkResponse&, rpc::Completion);
    void finalize_chunk_async(const ::fstore::master::v1::FinalizeChunkRequest&, ::fstore::master::v1::FinalizeChunkResponse&, rpc::Completion);
    void freeze_blob_chunk_async(const ::fstore::meta::v1::FreezeBlobChunkRequest&, ::fstore::meta::v1::FreezeBlobChunkResponse&, rpc::Completion);
    void delete_blob_async(const ::fstore::meta::v1::DeleteBlobRequest&, ::fstore::meta::v1::DeleteBlobResponse&, rpc::Completion);
    void finalize_blob_async(const ::fstore::meta::v1::DeleteBlobRequest&, ::fstore::meta::v1::FinalizeBlobResponse&, rpc::Completion);
    void get_blob_deletion_async(const ::fstore::meta::v1::DeleteBlobRequest&, ::fstore::meta::v1::DeleteBlobResponse&, rpc::Completion);
    void put_kv_async(const ::fstore::meta::v1::KVPutRequest&, ::fstore::meta::v1::KVWriteResponse&, rpc::Completion);
    void delete_kv_async(const ::fstore::meta::v1::KVDeleteRequest&, ::fstore::meta::v1::KVWriteResponse&, rpc::Completion);
    void write_kv_async(const ::fstore::meta::v1::KVWriteRequest&, ::fstore::meta::v1::KVWriteResponse&, rpc::Completion);
    void conditional_write_kv_async(const ::fstore::meta::v1::ConditionalWriteKVRequest&, ::fstore::meta::v1::ConditionalWriteKVResponse&, rpc::Completion);
    void get_kv_async(const ::fstore::meta::v1::KVGetRequest&, ::fstore::meta::v1::KVGetResponse&, rpc::Completion);
    void scan_kv_async(const ::fstore::meta::v1::KVScanRequest&, ::fstore::meta::v1::KVScanResponse&, rpc::Completion);
    void ProposeAsync(google::protobuf::RpcController*, const ::fstore::fha::control::v1::ProposeRequest*, ::fstore::fha::control::v1::DataResponse*, rpc::Completion);
    void LocalGetAsync(google::protobuf::RpcController*, const ::fstore::fha::control::v1::LocalGetRequest*, ::fstore::fha::control::v1::LocalGetResponse*, rpc::Completion);
    void AppendAsync(google::protobuf::RpcController*, const ::fstore::fha::control::v1::DataRequest*, ::fstore::fha::control::v1::DataResponse*, rpc::Completion);
    void watch(const ::fstore::meta::v1::WatchRequest&, ::fstore::meta::v1::WatchResponse&);
    void watch_async(const ::fstore::meta::v1::WatchRequest&, ::fstore::meta::v1::WatchResponse&, rpc::Completion);
    void grant_lease(const ::fstore::meta::v1::GrantLeaseRequest&, ::fstore::meta::v1::LeaseResponse&);
    void grant_lease_async(const ::fstore::meta::v1::GrantLeaseRequest&, ::fstore::meta::v1::LeaseResponse&, rpc::Completion);
    void keep_alive(const ::fstore::meta::v1::LeaseRequest&, ::fstore::meta::v1::LeaseResponse&);
    void keep_alive_async(const ::fstore::meta::v1::LeaseRequest&, ::fstore::meta::v1::LeaseResponse&, rpc::Completion);
    void revoke_lease(const ::fstore::meta::v1::LeaseRequest&, ::fstore::meta::v1::LeaseResponse&);
    void revoke_lease_async(const ::fstore::meta::v1::LeaseRequest&, ::fstore::meta::v1::LeaseResponse&, rpc::Completion);
    void begin_notify(const ::fstore::meta::v1::BeginNotifyRequest&, ::fstore::meta::v1::NotifyResponse&);
    void begin_notify_async(const ::fstore::meta::v1::BeginNotifyRequest&, ::fstore::meta::v1::NotifyResponse&, rpc::Completion);
    void ack_notify(const ::fstore::meta::v1::AckNotifyRequest&, ::fstore::meta::v1::NotifyResponse&);
    void ack_notify_async(const ::fstore::meta::v1::AckNotifyRequest&, ::fstore::meta::v1::NotifyResponse&, rpc::Completion);
    void get_notify(const ::fstore::meta::v1::GetNotifyRequest&, ::fstore::meta::v1::NotifyResponse&);
    void get_notify_async(const ::fstore::meta::v1::GetNotifyRequest&, ::fstore::meta::v1::NotifyResponse&, rpc::Completion);
private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};
} // namespace chunkstore
