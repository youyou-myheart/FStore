#pragma once
#include "common/async.hpp"

#include "fmaster.pb.h"

#include <cstdint>
#include <memory>
#include <stdexcept>
#include <string>

namespace chunkstore::master {
namespace wire = ::fstore::master::v1;

class RpcError : public std::runtime_error {
public:
    RpcError(int code, const std::string& message) : std::runtime_error(message), code_(code) {}
    int code() const noexcept { return code_; }
private:
    int code_;
};

class RemoteError : public std::runtime_error {
public:
    RemoteError(wire::Code code, const std::string& message) : std::runtime_error(message), code_(code) {}
    wire::Code code() const noexcept { return code_; }
private:
    wire::Code code_;
};

// Share one client across threads. Finish calls before destroying it.
class Client {
public:
    explicit Client(const std::string& endpoint, int connect_timeout_ms = 1000, int timeout_ms = 5000);
    ~Client();
    Client(const Client&) = delete;
    Client& operator=(const Client&) = delete;

    std::uint64_t set_shard_scheduling(const wire::SetShardSchedulingRequest&) const;
    std::uint64_t set_meta(const wire::SetMetaRequest&) const;
    std::uint64_t remove_meta(const wire::RemoveMetaRequest&) const;
    std::uint64_t set_shard_hosts(const wire::SetShardHostsRequest&) const;
    std::uint64_t set_metadata_layout(const wire::SetMetadataLayoutRequest&) const;
    wire::ListResponse list(const std::string& server_id = {}) const;
    std::uint64_t set_server(const wire::SetServerRequest& request) const;
    std::uint64_t set_disk(const wire::SetDiskRequest& request) const;
    std::uint64_t set_server_state(const wire::SetServerStateRequest& request) const;
    std::uint64_t set_disk_state(const wire::SetDiskStateRequest& request) const;
    std::uint64_t remove_server(const wire::RemoveServerRequest& request) const;
    std::uint64_t remove_disk(const wire::RemoveDiskRequest& request) const;
    std::uint64_t apply_config(const wire::ApplyConfigRequest& request) const;
    wire::ValidateConfigResponse validate_config(const wire::ValidateConfigRequest& request) const;
    wire::ListRecoveriesResponse list_recoveries(const wire::ListRecoveriesRequest& request) const;
    wire::ResolveFHAResponse resolve_fha(const wire::ResolveFHARequest&) const;
    wire::PoolResponse create_pool(const wire::CreatePoolRequest&) const;
    wire::SplitPoolShardResponse split_pool_shard(const wire::SplitPoolShardRequest&) const;
    wire::MergePoolShardsResponse merge_pool_shards(const wire::MergePoolShardsRequest&) const;
    wire::ListPoolsResponse list_pools(const wire::ListPoolsRequest&) const;
    wire::SpaceResponse create_space(const wire::CreateSpaceRequest& request) const;
    wire::SpaceResponse bind_pgs(const wire::BindPGsRequest& request) const;
    wire::SpaceResponse unbind_pgs(const wire::BindPGsRequest& request) const;
    wire::ListPGPoolResponse list_pg_pool(const wire::ListPGPoolRequest& request) const;
    wire::ListSpacesResponse list_spaces(const wire::ListSpacesRequest& request) const;
    wire::ListPGsResponse list_pgs(const wire::ListPGsRequest& request) const;
    wire::AllocateBlobsResponse allocate_blobs(const wire::AllocateBlobsRequest& request) const;
    wire::CreateBlobResponse create_blob(const wire::CreateBlobRequest& request) const;
    wire::GetBlobResponse get_blob(const wire::GetBlobRequest& request) const;
    wire::ListBlobChunksResponse list_blob_chunks(const wire::ListBlobChunksRequest& request) const;
    wire::FinalizeChunkResponse finalize_chunk(const wire::FinalizeChunkRequest&) const;
    wire::AllocateChunksResponse allocate_chunks(const wire::AllocateChunksRequest& request) const;
    wire::LocateChunkResponse locate_chunk(const wire::LocateChunkRequest& request) const;
    wire::ProbeNowResponse probe_now(const std::string& server_id = {}) const;

    // Async data calls; legacy methods above explicitly wait for these tasks.
    async::Task<wire::ListResponse> list_async(std::string server_id) const;
    async::Task<wire::ListPoolsResponse> list_pools_async(wire::ListPoolsRequest request) const;
    async::Task<wire::ListSpacesResponse> list_spaces_async(wire::ListSpacesRequest request) const;
    async::Task<wire::ListPGsResponse> list_pgs_async(wire::ListPGsRequest request) const;
    async::Task<wire::AllocateBlobsResponse> allocate_blobs_async(wire::AllocateBlobsRequest request) const;
    async::Task<wire::CreateBlobResponse> create_blob_async(wire::CreateBlobRequest request) const;
    async::Task<wire::GetBlobResponse> get_blob_async(wire::GetBlobRequest request) const;
    async::Task<wire::ListBlobChunksResponse> list_blob_chunks_async(wire::ListBlobChunksRequest request) const;
    async::Task<wire::AllocateChunksResponse> allocate_chunks_async(wire::AllocateChunksRequest request) const;
    async::Task<wire::LocateChunkResponse> locate_chunk_async(wire::LocateChunkRequest request) const;
    async::Task<wire::FinalizeChunkResponse> finalize_chunk_async(wire::FinalizeChunkRequest request) const;

private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

} // namespace chunkstore::master
