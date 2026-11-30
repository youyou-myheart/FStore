#pragma once

#include "fha_control.pb.h"
#include "fmaster.pb.h"

#include <filesystem>
#include <memory>

namespace chunkstore::master { class Store; }
namespace chunkstore::fha {
// Validation has no network side effects beyond endpoint name resolution.
// Returns canonical endpoint strings so aliases cannot become extra votes.
::fstore::fha::control::v1::Config load_control_config(const std::filesystem::path& path);

class ControlService final : public ::fstore::fha::control::v1::FhaService {
public:
    explicit ControlService(const std::filesystem::path& config_path, master::Store* store = nullptr);
    ~ControlService() override;
    void Bootstrap(google::protobuf::RpcController*, const ::fstore::fha::control::v1::ShardRequest*,
                   ::fstore::fha::control::v1::StatusResponse*, google::protobuf::Closure*) override;
    void Campaign(google::protobuf::RpcController*, const ::fstore::fha::control::v1::ShardRequest*,
                  ::fstore::fha::control::v1::CampaignResponse*, google::protobuf::Closure*) override;
    void Status(google::protobuf::RpcController*, const ::fstore::fha::control::v1::ShardRequest*,
                ::fstore::fha::control::v1::StatusResponse*, google::protobuf::Closure*) override;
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

    // FMaster business dispatch: borrow the request while the fixed shard owner
    // executes, then copy the owner's response before it releases allocations.
    void create_blob(const ::fstore::master::v1::CreateBlobRequest&, ::fstore::master::v1::CreateBlobResponse&);
    void allocate_blobs(const ::fstore::master::v1::AllocateBlobsRequest&, ::fstore::master::v1::AllocateBlobsResponse&);
    void allocate_chunks(const ::fstore::master::v1::AllocateChunksRequest&, ::fstore::master::v1::AllocateChunksResponse&);
    void get_blob(const ::fstore::master::v1::GetBlobRequest&, ::fstore::master::v1::GetBlobResponse&);
    void list_blob_chunks(const ::fstore::master::v1::ListBlobChunksRequest&, ::fstore::master::v1::ListBlobChunksResponse&);
    void locate_chunk(const ::fstore::master::v1::LocateChunkRequest&, ::fstore::master::v1::LocateChunkResponse&);
private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};
} // namespace chunkstore::fha
