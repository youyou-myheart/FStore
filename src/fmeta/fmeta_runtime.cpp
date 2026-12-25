#include "fmeta/fmeta_runtime.hpp"
#include "common/config/fconfig_delta.hpp"
#include <algorithm>
#include <mutex>

namespace chunkstore::meta {
namespace master_wire = ::fstore::master::v1;
namespace control = ::fstore::fha::control::v1;
Runtime::Runtime(const std::filesystem::path& directory, std::string node, std::string cluster, std::string endpoint,
                 std::chrono::milliseconds timeout)
    : Runtime(directory, std::move(node), std::move(cluster), std::move(endpoint), timeout, FhaOptions{}) {}
Runtime::Runtime(const std::filesystem::path& directory, std::string node, std::string cluster, std::string endpoint,
                 std::chrono::milliseconds timeout, FhaOptions fha_options)
    : node_(std::move(node)), cluster_(std::move(cluster)), endpoint_(std::move(endpoint)),
      checkpoint_directory_(directory / "fha-checkpoints"), sst_directory_(directory / "fha-sst"),
      timeout_(timeout), fha_options_(std::move(fha_options)),
      store_(directory, {}, timeout, std::chrono::milliseconds(100)) {
    if (node_.empty() || cluster_.empty() || endpoint_.empty() || timeout < std::chrono::milliseconds(500))
        throw std::invalid_argument("FMeta requires node/cluster IDs and config timeout >= 500 ms");
}
Runtime::~Runtime() = default;
bool Runtime::authorized() const {
    const auto now = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now().time_since_epoch()).count();
    return now < authorization_deadline_.load(std::memory_order_relaxed);
}
bool Runtime::ready() const {
    return !updating_ && control_ && !local_.empty() &&
        std::chrono::steady_clock::now() - refreshed_ < timeout_;
}
ShardService& Runtime::acquire_call() {
    std::lock_guard lock(mutex_);
    if (!ready()) throw master::Error(master_wire::CONFLICT, "FMeta is awaiting current configuration or has no assigned shards");
    ++active_; return *control_;
}
void Runtime::release_call() noexcept {
    std::lock_guard lock(mutex_);
    if (!--active_) idle_.notify_all();
}
Runtime::Call::Call(Runtime& runtime) : runtime_(runtime) { runtime_.acquire_call(); }
Runtime::Call::~Call() { runtime_.release_call(); }
void Runtime::status_locked(wire::MetaStatus& response) {
    response.Clear(); response.mutable_status(); response.set_node_id(node_);
    response.set_configuration_revision(revision_); response.set_ready(ready());
    for (auto id : local_) response.add_local_shards(id);
    response.set_configuration_checksum(checksum_);
    response.set_full_pushes(full_pushes_); response.set_delta_pushes(delta_pushes_);
    response.set_refresh_pushes(refresh_pushes_); response.set_sync_bytes(sync_bytes_);
}
void Runtime::status(wire::MetaStatus& response) { std::lock_guard lock(mutex_); status_locked(response); }
void Runtime::push(const wire::PushConfigurationRequest& request, wire::MetaStatus& response) {
    std::unique_lock lock(mutex_);
    if (updating_) throw master::Error(master_wire::CONFLICT, "configuration update in progress");
    if (request.protocol_version() != 1 || (request.has_snapshot() && request.has_delta()) || !request.has_observations())
        throw master::Error(master_wire::INVALID_ARGUMENT, "unsupported or ambiguous configuration sync request");
    std::optional<config_sync::Image> next;
    bool duplicate_delta = false;
    if (request.has_snapshot()) next.emplace(request.snapshot());
    else if (request.has_delta()) {
        const auto& delta = request.delta();
        if (delta.revision() != request.configuration_revision() || delta.checksum() != request.configuration_checksum())
            throw master::Error(master_wire::INVALID_ARGUMENT, "delta envelope mismatch");
        duplicate_delta = synchronized_ && delta.revision() == revision_ && delta.checksum() == checksum_ &&
            !last_delta_.empty() && last_delta_ == delta.SerializeAsString();
        if (!duplicate_delta) {
            if (!synchronized_ || delta.base_revision() != revision_ || delta.base_checksum() != checksum_) {
                status_locked(response); response.set_need_snapshot(true); return;
            }
            master_wire::ConfigurationSnapshot base;
            if (!base.ParseFromString(snapshot_bytes_)) throw master::Error(master_wire::STORAGE_ERROR, "invalid in-memory configuration base");
            next.emplace(config_sync::apply(config_sync::Image(std::move(base)), delta));
        }
    } else if (!synchronized_ || request.configuration_revision() != revision_ || request.configuration_checksum() != checksum_) {
        status_locked(response); response.set_need_snapshot(true); return;
    }
    const auto& topology = next ? next->snapshot.topology() : topology_;
    if (next && (!next->snapshot.revision() || topology.cluster_id() != cluster_ ||
        request.configuration_revision() != next->snapshot.revision() || request.configuration_checksum() != next->checksum))
        throw master::Error(master_wire::INVALID_ARGUMENT, "configuration identity or checksum mismatch");
    if (request.observations().has_topology() &&
        request.observations().topology().SerializeAsString() != topology.SerializeAsString())
        throw master::Error(master_wire::INVALID_ARGUMENT, "observation topology mismatch");
    if (next && (next->snapshot.revision() < revision_ ||
        (next->snapshot.revision() == revision_ && !snapshot_bytes_.empty() && next->bytes != snapshot_bytes_)))
        throw master::Error(master_wire::CONFLICT, "stale or conflicting configuration snapshot");
    const bool install = next && (!synchronized_ || next->snapshot.revision() != revision_);
    if (install) {
        updating_ = true;
        while (active_) idle_.wait(lock);
    }
    try {
        if (install) {
            const auto& snapshot = next->snapshot;
            control::Config config;
            config.set_local_checkpoint_directory(checkpoint_directory_.string());
            config.set_node_id(node_); config.set_kv_fsm(true); config.set_replicate_configuration(false);
            config.set_routing_version(topology.metadata().routing_version());
            if (topology.metadata().has_checkpoint_interval_ms()) config.set_checkpoint_interval_ms(topology.metadata().checkpoint_interval_ms());
            if (topology.metadata().has_dedup_retention_ms()) config.set_dedup_retention_ms(topology.metadata().dedup_retention_ms());
            if (topology.metadata().has_gc_chunks_per_round()) config.set_gc_chunks_per_round(topology.metadata().gc_chunks_per_round());
            if (topology.metadata().has_fsm_byte_limit()) config.set_fsm_byte_limit(topology.metadata().fsm_byte_limit());
            if (topology.metadata().has_proposal_byte_limit()) config.set_proposal_byte_limit(topology.metadata().proposal_byte_limit());
            if (fha_options_.heartbeat_interval_ms) config.set_heartbeat_interval_ms(*fha_options_.heartbeat_interval_ms);
            if (fha_options_.election_timeout_ms) config.set_election_timeout_ms(*fha_options_.election_timeout_ms);
            if (fha_options_.rpc_timeout_ms) config.set_rpc_timeout_ms(*fha_options_.rpc_timeout_ms);
            config.set_fsm_mode(fha_options_.fsm_mode.empty() ? "memory" : fha_options_.fsm_mode);
            config.set_fsm_memtable_bytes(fha_options_.fsm_memtable_bytes);
            config.set_fsm_block_cache_bytes(fha_options_.fsm_block_cache_bytes);
            config.set_fsm_sst_directory(sst_directory_.string());
            config.set_capacity(topology.metadata().capacity()); config.set_bucket_count(topology.metadata().bucket_count());
            for (const auto& voter : topology.metadata().voter_endpoints()) config.add_meta_endpoints(voter);
            bool enabled = false;
            for (const auto& node : topology.fmetas()) if (node.id() == node_) enabled = !node.disabled() && node.endpoint() == endpoint_;
            std::vector<std::uint32_t> assigned;
            for (const auto& shard : topology.metadata().shards()) {
                auto* target = config.add_shards(); target->set_id(shard.id()); target->set_root_chunk_id(shard.root_chunk_id());
                if (shard.has_space_id()) target->set_space_id(shard.space_id());
                if (shard.has_pool_id()) target->set_pool_id(shard.pool_id());
                target->set_provisioning(shard.provisioning());
                for (const auto& range : shard.buckets()) { auto* b = target->add_buckets(); b->set_begin(range.begin()); b->set_end(range.end()); }
                if (enabled && std::find(shard.fmeta_ids().begin(), shard.fmeta_ids().end(), node_) != shard.fmeta_ids().end()) assigned.push_back(shard.id());
            }
            auto identity = config.SerializeAsString();
            store_.enable_fha_blob_catalog(); store_.enable_fha_configuration(snapshot.layout_identity());
            store_.apply_configuration(snapshot);
            if (!control_ && !assigned.empty()) control_ = std::make_unique<ShardService>(config, &store_, ServiceRole::Metadata, assigned, [this] { return authorized(); });
            else if (control_ && (identity != worker_identity_ || assigned != local_)) control_->reconfigure(config, assigned);
            local_ = std::move(assigned); worker_identity_ = std::move(identity);
        }
        // Health remains a complete, current observation. It is not durable
        // configuration: refresh it even when the configuration has no changes.
        for (const auto& node : topology.servers()) {
            const master_wire::ServerStatus* observed = nullptr;
            for (const auto& candidate : request.observations().servers()) if (candidate.server_id() == node.id()) { observed = &candidate; break; }
            if (!observed || !observed->online() || !observed->error().empty()) {
                store_.record_probe_failure(node.id(), node.endpoint(), topology.revision(), "FMaster reports FServer unavailable");
                continue;
            }
            master_wire::HeartbeatReport report; report.set_server_id(node.id()); report.set_endpoint(node.endpoint());
            report.set_config_revision(topology.revision()); *report.mutable_disks() = observed->disks();
            report.set_pg_recovery_capable(observed->pg_recovery_capable()); report.set_chunk_count(observed->chunk_count());
            if (observed->has_storage_capacity()) *report.mutable_storage_capacity() = observed->storage_capacity();
            report.set_traffic_bytes_per_second(observed->traffic_bytes_per_second());
            store_.record_heartbeat(report);
        }
        if (next) {
            topology_ = topology; revision_ = next->snapshot.revision(); checksum_ = next->checksum;
            snapshot_bytes_ = std::move(next->bytes);
        }
        if (request.has_delta()) { last_delta_ = request.delta().SerializeAsString(); ++delta_pushes_; }
        else if (request.has_snapshot()) { last_delta_.clear(); ++full_pushes_; }
        else ++refresh_pushes_;
        synchronized_ = true; sync_bytes_ += request.ByteSizeLong();
        refreshed_ = std::chrono::steady_clock::now();
        authorization_deadline_.store(std::chrono::duration_cast<std::chrono::milliseconds>((refreshed_ + timeout_).time_since_epoch()).count(), std::memory_order_relaxed);
        updating_ = false; status_locked(response);
    } catch (...) {
        // A partial local installation cannot authorize even a matching old
        // heartbeat. Only a full snapshot can retry/reconcile after failure.
        synchronized_ = false; refreshed_ = {}; authorization_deadline_.store(0, std::memory_order_relaxed); updating_ = false; throw;
    }
}
}
