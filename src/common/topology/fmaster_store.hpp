#pragma once

#include "fmaster.pb.h"

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <vector>

namespace chunkstore::master {
namespace wire = ::fstore::master::v1;
enum class PGSelection { Cursor, Balanced };
struct ScrubPG { std::string space; bool metadata = false; wire::PlacementGroup pg; };

class Error : public std::runtime_error {
public:
    Error(wire::Code code, const std::string& message) : std::runtime_error(message), code_(code) {}
    wire::Code code() const noexcept { return code_; }
private:
    wire::Code code_;
};

// Implementations serialize CAS commits on a fixed FHA owner thread. Inputs
// are borrowed until commit returns; no owner allocation escapes to the caller.
class ConfigurationReplication {
public:
    virtual ~ConfigurationReplication() = default;
    virtual void commit(const wire::ConfigurationSnapshot&, std::uint64_t expected_revision) = 0;
    virtual bool leader() const noexcept = 0;
    virtual bool on_owner_thread() const noexcept = 0;
};

// Bootstrap is used only when the data directory has no persisted configuration.
// Heartbeat state is transient and starts unknown after a master restart.
class Store {
public:
    Store(const std::filesystem::path& directory, const std::filesystem::path& bootstrap = {},
          std::chrono::milliseconds heartbeat_timeout = std::chrono::seconds(10),
          std::chrono::milliseconds heartbeat_interval = std::chrono::seconds(2));
    ~Store();
    Store(const Store&) = delete;
    Store& operator=(const Store&) = delete;

    void list(wire::ListResponse& response, const std::string& server_id = {}) const;
    std::uint64_t set_server(const wire::SetServerRequest& request);
    std::uint64_t set_disk(const wire::SetDiskRequest& request);
    std::uint64_t set_server_state(const wire::SetServerStateRequest& request);
    std::uint64_t set_disk_state(const wire::SetDiskStateRequest& request);
    std::uint64_t remove_server(const wire::RemoveServerRequest& request);
    std::uint64_t remove_disk(const wire::RemoveDiskRequest& request);
    std::uint64_t apply_config(const wire::ApplyConfigRequest& request);
    std::uint64_t set_shard_scheduling(const wire::SetShardSchedulingRequest&);
    std::uint64_t set_meta(const wire::SetMetaRequest&);
    std::uint64_t remove_meta(const wire::RemoveMetaRequest&);
    std::uint64_t set_shard_hosts(const wire::SetShardHostsRequest&);
    std::uint64_t set_metadata_layout(const wire::SetMetadataLayoutRequest&);
    void validate_config(const wire::ValidateConfigRequest& request, wire::ValidateConfigResponse& response) const;
    wire::Space space_metadata(const std::string& name) const;
    wire::Pool pool_metadata(const std::string& name) const;
    void resolve_fha(const wire::ResolveFHARequest&, wire::ResolveFHAResponse&);
    void create_pool(const wire::CreatePoolRequest&, wire::PoolResponse&);
    void list_pools(const wire::ListPoolsRequest&, wire::ListPoolsResponse&) const;
    struct PreparedSplit {
        std::uint64_t revision = 0;
        std::uint64_t pool_id = 0;
        std::uint32_t parent_shard_id = 0;
        std::uint32_t child_shard_id = 0;
        std::uint32_t bucket_begin = 0;
        std::uint32_t split_bucket = 0;
        std::uint32_t bucket_end = 0;
        std::uint32_t max_shards = 0;
        std::string child_root_chunk_id;
    };
    PreparedSplit prepare_pool_split(const std::string& pool, std::uint32_t parent_shard_id,
                                     std::optional<std::uint64_t> expected_revision = std::nullopt);
    wire::Pool commit_pool_split(const std::string& pool, std::uint32_t parent_shard_id,
                                 std::uint32_t child_shard_id, std::uint64_t* out_revision = nullptr);
    void abort_pool_split(const std::string& pool, std::uint32_t child_shard_id);
    wire::Pool commit_pool_merge(const std::string& pool, std::uint32_t left_shard_id,
                                 std::uint32_t right_shard_id,
                                 std::optional<std::uint64_t> expected_revision = std::nullopt,
                                 std::uint64_t* out_revision = nullptr);
    std::uint64_t complete_shard_provisioning(std::uint32_t id, std::uint64_t expected_revision);
    void create_space(const wire::CreateSpaceRequest&, wire::SpaceResponse&);
    void bind_pgs(const wire::BindPGsRequest&, wire::SpaceResponse&);
    void unbind_pgs(const wire::BindPGsRequest&, wire::SpaceResponse&);
    void list_pg_pool(const wire::ListPGPoolRequest&, wire::ListPGPoolResponse&) const;
    void list_spaces(const wire::ListSpacesRequest&, wire::ListSpacesResponse&) const;
    void list_pgs(const wire::ListPGsRequest&, wire::ListPGsResponse&) const;
    void allocate_chunks(const wire::AllocateChunksRequest&, wire::AllocateChunksResponse&);
    void allocate_blobs(const wire::AllocateBlobsRequest&, wire::AllocateBlobsResponse&);
    void create_blob(const wire::CreateBlobRequest&, wire::CreateBlobResponse&);
    void locate_chunk(const wire::LocateChunkRequest&, wire::LocateChunkResponse&) const;
    // FHA owns sequence allocation and persisted Blob/Chunk membership. These
    // methods only validate current local Space/PG configuration and plan routes;
    // they never reserve a sequence or persist metadata. Balanced selection
    // advances only a transient, per-Space picker; FHA records the chosen IDs.
    void plan_blob(const std::string& space, std::uint64_t seq_id, std::uint32_t chunk_count,
                   wire::CreateBlobResponse&, PGSelection = PGSelection::Cursor) const;
    void plan_blob_chunks(const wire::AllocateChunksRequest&, std::uint32_t expected_space_id,
                          wire::AllocateChunksResponse&, PGSelection = PGSelection::Cursor) const;
    // Caller must first prove this Chunk belongs to the persisted FHA Blob.
    void locate_allocated_chunk(const wire::LocateChunkRequest&, std::uint32_t expected_space_id,
                                wire::LocateChunkResponse&) const;
    std::uint64_t legacy_blob_sequence_high_water() const;
    // Durable, idempotent startup mode switch, retained even when a later start
    // omits FHA configuration. Existing legacy reservations require an external
    // migration; their historical Blob/Chunk records cannot be inferred.
    void enable_fha_blob_catalog();
    void reserve_configuration_root(const std::string& root);
    void enable_fha_configuration(const std::string& layout_identity);
    void attach_configuration(ConfigurationReplication* replication);
    wire::ConfigurationSnapshot configuration_seed() const;
    // Startup routing comes from the durable backup; FHA later validates the
    // authoritative image. It must be available before the FSM is recovered.
    std::optional<wire::ConfigurationSnapshot> routing_snapshot(std::uint64_t known_revision) const;
    wire::ConfigurationSnapshot configuration_snapshot() const;
    // Avoid copying a large catalog on unchanged FConfigSync refresh rounds.
    std::optional<wire::ConfigurationSnapshot> configuration_update(std::uint64_t known_revision) const;
    // Pure bootstrap/upgrade transform. Caller commits the result through FHA
    // before publishing it; voters must be the fixed FMaster storage membership.
    static bool ensure_metaspace(wire::ConfigurationSnapshot&, const std::vector<std::string>& voters);
    void apply_configuration(const wire::ConfigurationSnapshot& snapshot);
    bool configuration_writable() const;
    void list_recoveries(const wire::ListRecoveriesRequest&, wire::ListRecoveriesResponse&) const;
    wire::RecoveryScheduling recovery_scheduling() const;
    void plan_recoveries(std::uint64_t now_ms, std::uint64_t grace_ms = 600000, std::uint32_t scan_limit = 256);
    void advance_recovery(std::uint64_t id, wire::RecoveryPhase expected, wire::RecoveryPhase next,
                          const std::string& cursor = {}, std::uint64_t chunks = 0, std::uint64_t bytes = 0);
    void recovery_error(std::uint64_t id, const std::string& error);
    std::optional<ScrubPG> next_scrub_pg(std::uint32_t start) const;
    void enqueue_chunk_repair(const ScrubPG&, const std::string& chunk);
    std::vector<wire::ChunkRepair> chunk_repairs() const;
    bool chunk_repair_current(const wire::ChunkRepair&) const;
    void finish_chunk_repair(std::uint64_t id, const std::optional<std::string>& error = std::nullopt);
    void retirement_directives(const std::string& server, wire::ServerHeartbeatRequest&) const;
    void record_meta(const std::string& id, const std::string& endpoint, const wire::MetaObservation&);
    void record_heartbeat(const wire::HeartbeatReport& report);
    void record_probe_failure(const std::string& server_id, const std::string& endpoint,
                              std::uint64_t config_revision, const std::string& error);

private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

} // namespace chunkstore::master
