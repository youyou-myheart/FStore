#include "kv/coordination.hpp"
#include "common/routing/space_shard.hpp"
#include "shard/shard_service.hpp"
#include "fha/fha_fsm.hpp"
#include "fha/fha_instance.hpp"
#include "fha/fha_lease.hpp"
#include "fha/fha_storage_rpc.hpp"
#include "fha/fha_routing.hpp"
#include "common/topology/fmaster_placement.hpp"
#include "common/chunk_id.hpp"
#include "fmeta/fmeta_shard.hpp"
#include "kv/replicated_kv.hpp"
#include "common/topology/fmaster_store.hpp"

#include <brpc/closure_guard.h>
#include <brpc/controller.h>
#include <butil/endpoint.h>
#include <butil/logging.h>
#include <bthread/countdown_event.h>
#include <google/protobuf/text_format.h>

#include <algorithm>
#include <atomic>
#include <array>
#include <condition_variable>
#include <cstring>
#include <exception>
#include <fstream>
#include <map>
#include <mutex>
#include <optional>
#include <set>
#include <thread>

namespace chunkstore {
using fha::MembershipChange;
using fha::Instance;
using fha::InstanceStatus;
using fha::CampaignResult;
using fha::Progress;
using fha::ProgressLease;
using fha::ProgressPosition;
using fha::Fsm;
using fha::KvFsm;
using fha::Replica;
using fha::RpcReplica;
using fha::Conflict;
using fha::Corrupt;
using fha::NotFound;
using fha::Unavailable;
using fha::max_chunk_bytes;
namespace control = ::fstore::fha::control::v1;
namespace wire = ::fstore::fha::v1;
namespace master_wire = ::fstore::master::v1;
namespace meta_wire = ::fstore::meta::v1;
namespace {
void identifier(const std::string& value) {
    if (value.empty() || value.size() > 128 || value.find_first_not_of(
            "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_.-") != value.npos ||
        value == "." || value == "..") throw std::invalid_argument("invalid FHA identifier");
}
std::string canonical_endpoint(const std::string& value) {
    if (value.empty() || value.size() > 512 || value.find('\0') != value.npos) {
        throw std::invalid_argument("invalid meta endpoint");
    }
    butil::EndPoint endpoint;
    if (butil::str2endpoint(value.c_str(), &endpoint) != 0 && butil::hostname2endpoint(value.c_str(), &endpoint) != 0) {
        throw std::invalid_argument("invalid meta endpoint: " + value);
    }
    if (endpoint.port <= 0 || endpoint.port > 65535) throw std::invalid_argument("invalid meta endpoint port");
    return butil::endpoint2str(endpoint).c_str();
}

void request_identity(std::string_view id) {
    if (id.size() > 128 || id.find_first_not_of(
        "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_.:-") != id.npos) {
        throw std::invalid_argument("Blob request_id must be at most 128 safe ASCII characters");
    }
}

// Constructed on each shard owner. Length prefixes make variable components
// unambiguous; sorting excludes harmless config ordering and node-local options.
std::string catalog_layout(const control::Config& config) {
    std::string result = "fmaster-layout-v1|b=" + std::to_string(config.bucket_count());
    std::vector<std::string> endpoints(config.meta_endpoints().begin(), config.meta_endpoints().end());
    std::sort(endpoints.begin(), endpoints.end());
    for (const auto& endpoint : endpoints) result += "|e=" + std::to_string(endpoint.size()) + ":" + endpoint;
    if (config.routing_version() == 2) return "named-v2|capacity=" + std::to_string(config.capacity()) + result;
    std::vector<const control::ShardConfig*> shards;
    for (const auto& shard : config.shards()) shards.push_back(&shard);
    std::sort(shards.begin(), shards.end(), [](const auto* a, const auto* b) { return a->id() < b->id(); });
    for (const auto* shard : shards) {
        result += "|s=" + std::to_string(shard->id()) + ":" + std::to_string(shard->root_chunk_id().size()) + ":" + shard->root_chunk_id();
        std::vector<std::pair<std::uint32_t, std::uint32_t>> ranges;
        for (const auto& range : shard->buckets()) ranges.emplace_back(range.begin(), range.end());
        std::sort(ranges.begin(), ranges.end());
        for (const auto& [begin, end] : ranges) result += ":" + std::to_string(begin) + "-" + std::to_string(end);
    }
    return result;
}

template<class Response, class Operation>
void complete(google::protobuf::RpcController* controller, google::protobuf::Closure* done,
              Response* response, Operation operation) {
    brpc::ClosureGuard guard(done);
    const auto* call = static_cast<brpc::Controller*>(controller);
    if (call->request_protocol() != brpc::PROTOCOL_BAIDU_STD) {
        controller->SetFailed("FhaService requires baidu_std");
        return;
    }
    try { operation(); }
    catch (const std::invalid_argument& e) { response->mutable_status()->set_code(wire::INVALID_ARGUMENT); response->mutable_status()->set_message(e.what()); }
    catch (const ResourceExhausted& e) { response->mutable_status()->set_code(wire::RESOURCE_EXHAUSTED); response->mutable_status()->set_message(e.what()); }
    catch (const NotFound& e) { response->mutable_status()->set_code(wire::NOT_FOUND); response->mutable_status()->set_message(e.what()); }
    catch (const std::exception& e) { response->mutable_status()->set_code(wire::UNAVAILABLE); response->mutable_status()->set_message(e.what()); }
}
} // namespace

control::Config validate_control_config(control::Config config) {
    identifier(config.node_id());
    const bool named = config.routing_version() == 2;
    if ((config.routing_version() != 0 && !named) || (named ? config.bucket_count() != 0 : !config.bucket_count()))
        throw std::invalid_argument("invalid FHA routing version/bucket count");
    if (config.meta_endpoints_size() != 5) throw std::invalid_argument("FHA requires exactly five meta endpoints");
    std::set<std::string> endpoints;
    for (auto& endpoint : *config.mutable_meta_endpoints()) {
        endpoint = canonical_endpoint(endpoint);
        if (!endpoints.insert(endpoint).second) throw std::invalid_argument("duplicate meta endpoint");
    }
    if (!config.has_capacity()) config.set_capacity(max_chunk_bytes);
    if (config.capacity() < 1024 || config.capacity() > max_chunk_bytes) throw std::invalid_argument("FHA chunk capacity must be 1024..8388608 bytes");
    if (!config.has_checkpoint_interval_ms()) config.set_checkpoint_interval_ms(60000);
    if (!config.has_gc_chunks_per_round()) config.set_gc_chunks_per_round(1);
    if (config.gc_chunks_per_round() > 1024) throw std::invalid_argument("GC budget must be 0..1024");
    if (!config.has_proposal_byte_limit()) config.set_proposal_byte_limit(64ULL * 1024 * 1024);
    if (!config.proposal_byte_limit()) throw std::invalid_argument("proposal_byte_limit must be positive");
    if (config.fsm_byte_limit() && config.has_kv_fsm() && !config.kv_fsm()) throw std::invalid_argument("fsm_byte_limit requires kv_fsm");
    if (!config.has_dedup_retention_ms()) config.set_dedup_retention_ms(24ULL * 3600 * 1000);
    if (config.checkpoint_interval_ms() && config.checkpoint_interval_ms() < 1000) throw std::invalid_argument("checkpoint interval must be zero or at least 1000ms");
    if (!config.has_heartbeat_interval_ms()) config.set_heartbeat_interval_ms(100);
    if (!config.has_election_timeout_ms()) config.set_election_timeout_ms(1000);
    if (!config.has_automatic_election()) config.set_automatic_election(true);
    if (!config.has_kv_fsm()) config.set_kv_fsm(true);
    if (!config.has_fsm_mode() || config.fsm_mode().empty()) config.set_fsm_mode("memory");
    if (config.fsm_mode() != "memory" && config.fsm_mode() != "tiered")
        throw std::invalid_argument("fsm_mode must be 'memory' or 'tiered'");
    if (config.fsm_mode() == "tiered" && !config.kv_fsm())
        throw std::invalid_argument("fsm_mode=tiered requires kv_fsm:true");
    if (!config.has_replicate_configuration()) config.set_replicate_configuration(config.kv_fsm());
    if (config.replicate_configuration() && !config.kv_fsm()) throw std::invalid_argument("configuration replication requires kv_fsm:true");
    if (!config.heartbeat_interval_ms() || config.heartbeat_interval_ms() > 60000) {
        throw std::invalid_argument("FHA heartbeat interval must be 1..60000 ms");
    }
    if (config.election_timeout_ms() > 3600000 ||
        config.election_timeout_ms() < 3ULL * config.heartbeat_interval_ms()) {
        throw std::invalid_argument("FHA election timeout must cover at least three heartbeats and be at most one hour");
    }
    if (!config.has_rpc_timeout_ms()) {
        config.set_rpc_timeout_ms(config.automatic_election() ? std::min(100u, config.heartbeat_interval_ms()) : 1000);
    }
    if (!config.rpc_timeout_ms() || config.rpc_timeout_ms() > 60000) throw std::invalid_argument("FHA RPC timeout must be 1..60000 ms");
    if (!config.has_checkpoint_rpc_timeout_ms())
        config.set_checkpoint_rpc_timeout_ms(std::min(500u, config.election_timeout_ms() / 2));
    if (!config.checkpoint_rpc_timeout_ms() || config.checkpoint_rpc_timeout_ms() > 60000 ||
        (config.automatic_election() && config.checkpoint_rpc_timeout_ms() > config.election_timeout_ms() / 2))
        throw std::invalid_argument("checkpoint RPC budget must be positive and <= election timeout / 2");
    if (config.automatic_election() && config.rpc_timeout_ms() > config.election_timeout_ms() / 10) {
        throw std::invalid_argument("automatic FHA election requires RPC timeout <= election timeout / 10");
    }
    if (!config.shards_size() || config.shards_size() > 256) throw std::invalid_argument("FHA requires 1..256 local shards");
    std::set<std::uint32_t> ids;
    std::set<std::string> roots;
    std::vector<std::pair<std::uint32_t, std::uint32_t>> ranges;
    for (const auto& shard : config.shards()) {
        if (shard.root_chunk_id() != metaspace::root(shard.id()))
            throw std::invalid_argument("initial PaxosRoot does not match its Shard");
        if (!ids.insert(shard.id()).second || !roots.insert(shard.root_chunk_id()).second) {
            throw std::invalid_argument("duplicate shard ID or Paxos root");
        }
        if (named && (!shard.has_space_id() || shard.space_id() >= 255 || !shard.id() || shard.id() > ChunkId::max_shard || !shard.buckets().empty()))
            throw std::invalid_argument("invalid named FHA shard");
        if (!named && (shard.has_space_id() || shard.has_pool_id() || shard.provisioning() || shard.buckets().empty())) throw std::invalid_argument("invalid legacy FHA shard");
        for (const auto& range : shard.buckets()) {
            if (range.begin() >= range.end() || range.end() > config.bucket_count()) throw std::invalid_argument("invalid bucket range");
            ranges.emplace_back(range.begin(), range.end());
        }
    }
    std::sort(ranges.begin(), ranges.end());
    std::uint32_t end = 0;
    for (const auto& range : ranges) {
        if (range.first != end) throw std::invalid_argument("bucket mapping has a gap or overlap");
        end = range.second;
    }
    if (end != config.bucket_count()) throw std::invalid_argument("bucket mapping does not cover the configured pool");
    if (!config.has_configuration_shard_id()) config.set_configuration_shard_id(*ids.begin());
    if (!ids.contains(config.configuration_shard_id())) throw std::invalid_argument("configuration shard must be locally configured");
    return config;
}

control::Config load_control_config(const std::filesystem::path& path) {
    if (std::filesystem::file_size(path) > 1024 * 1024) throw std::invalid_argument("FHA config exceeds 1 MiB");
    std::ifstream input(path, std::ios::binary);
    if (!input) throw std::invalid_argument("cannot read FHA config");
    const std::string data((std::istreambuf_iterator<char>(input)), {});
    control::Config config;
    if (!google::protobuf::TextFormat::ParseFromString(data, &config)) throw std::invalid_argument("invalid FHA textproto config");
    if (!config.has_local_checkpoint_directory()) config.set_local_checkpoint_directory(path.string() + ".checkpoints");
    return validate_control_config(std::move(config));
}

struct ShardService::Impl : master::ConfigurationReplication {
    inline static thread_local const Impl* owner = nullptr;
    static constexpr std::string_view configuration_key = "fmaster/configuration";
    using Clock = std::chrono::steady_clock;
    struct Diagnostics {
        const Progress* observed = nullptr;
        std::uint64_t elapsed_ms = 0, remaining_ms = 0;
        const char* last_error = "";
        std::uint64_t attempts = 0, successes = 0;
    };
    struct Runtime {
        ProgressLease lease;
        Clock::time_point next_tick, election_not_before{};
        std::optional<Clock::time_point> election_due;
        std::optional<Progress> observed;
        // Legacy opaque mode retains recovery for diagnostics on this owner.
        // Typed mode applies recovery inside the FHA instance before becoming leader.
        std::optional<CampaignResult> automatic_recovery;
        std::string last_error;
        const std::string node;
        const std::uint32_t shard;
        std::uint64_t attempts = 0, successes = 0, random;

        Runtime(const control::Config& config, std::uint32_t shard, Clock::time_point now)
            : lease(std::chrono::milliseconds(config.election_timeout_ms()), now),
              next_tick(now + std::chrono::milliseconds(config.heartbeat_interval_ms())), node(config.node_id()), shard(shard), random(14695981039346656037ULL) {
            for (const auto c : config.node_id()) random = (random ^ static_cast<unsigned char>(c)) * 1099511628211ULL;
            random = hash_chunk_index(random ^ shard);
            if (!random) random = 1;
        }
        std::chrono::milliseconds jitter(std::uint32_t interval) {
            random ^= random << 13; random ^= random >> 7; random ^= random << 17;
            return std::chrono::milliseconds(random % (static_cast<std::uint64_t>(interval) + 1));
        }
        void error(const std::exception& e) {
            const std::string_view detail(e.what(), std::min<std::size_t>(std::strlen(e.what()), 1023));
            if (last_error != detail) LOG(WARNING) << "FHA maintenance node=" << node << " shard=" << shard << " error=" << detail;
            last_error.assign(detail);
        }
        void observe(Progress progress, Clock::time_point now) {
            const ProgressPosition position{progress.slot, progress.log_sequence, progress.length, progress.config_epoch, progress.activation_bytes};
            if (lease.observe(position, now)) {
                observed = std::move(progress);
                election_due.reset();
                last_error.clear();
            } else if (lease.position() == position && observed && progress.sealed) {
                observed->sealed = true;
            }
        }
        Diagnostics diagnostics(Clock::time_point now) const {
            return {observed ? &*observed : nullptr, static_cast<std::uint64_t>(lease.elapsed(now).count()),
                static_cast<std::uint64_t>(lease.remaining(now).count()), last_error.c_str(), attempts, successes};
        }
    };
    enum class Operation { ConfigureRuntime, DrainPG, Bootstrap, Campaign, ChangeMember, StepDown, TransferLeader, Status, CollectGarbage, Append, Checkpoint, Propose, LocalGet, Snapshot, ScanRaw, MigrateBatch, ConfigurationBarrier,
        CreateBlob, AllocateBlobs, AllocateChunks, GetBlob, ListBlobChunks, FinalizeChunk, FreezeBlobChunk, FinalizeBlob, DeleteBlob, GetBlobDeletion, LocateChunk, CommitConfiguration, PutKV, DeleteKV, WriteKV, ConditionalWriteKV, GetKV, ScanKV, Watch, GrantLease, KeepAlive, RevokeLease, BeginNotify, AckNotify, GetNotify };
    struct Job {
        Operation operation;
        std::string_view data;
        std::string_view second_data;
        Job* next = nullptr;
        std::uint32_t shard = 0;
        google::protobuf::Message* output = nullptr;
        void (*reply)(Job&) = nullptr;
        rpc::Completion completion;
        const Impl* service = nullptr;

        std::mutex mutex;
        std::condition_variable changed;
        // RPC handlers are bthreads: wait without blocking their OS workers,
        // which must remain available to complete outgoing metadata RPCs.
        bthread::CountdownEvent completed{1}, released{1};
        bool consumed = false;
        wire::Code error = wire::OK;
        master_wire::Code master_error = master_wire::OK;
        std::array<char, 1024> message{};
        const control::Config* runtime_config = nullptr;
        const control::ChangeMemberRequest* membership = nullptr;
        const control::TransferLeaderRequest* transfer = nullptr;
        const control::DrainPGRequest* drain = nullptr;
        const CampaignResult* campaign = nullptr;
        const InstanceStatus* status = nullptr;
        const Diagnostics* diagnostics = nullptr;
        const std::string* result_value = nullptr;
        const google::protobuf::Message* blob_request = nullptr;
        const google::protobuf::Message* blob_response = nullptr;
        std::uint64_t lsn = 0, expected_revision = 0, ingress_bytes = 0;
        const master_wire::ConfigurationSnapshot* configuration = nullptr;
        explicit Job(Operation op = Operation::Status, std::string_view value = {}, std::string_view second_value = {})
            : operation(op), data(value), second_data(second_value) {}
    };
    struct Worker {
        Impl& parent;
        control::Config config;
        std::uint64_t ingress_limit;
        const control::ShardConfig spec;
        std::atomic<bool> provisioning;
        master::Store* store;
        std::mutex mutex;
        std::condition_variable changed;
        Job* first = nullptr;
        Job* last = nullptr;
        unsigned pending = 0;
        std::uint64_t ingress_bytes = 0, ingress_rejections = 0;
        fha::RecoveryProgress recovery_progress; // Scalar snapshot, protected by the queue mutex.
        Job* free = nullptr;
        async::Notification* incoming = nullptr; // Borrowed from the fixed owner.
        std::atomic<bool> primary{false};
        bool stopping = false, started = false;
        std::array<char, 1024> startup_error{};
        std::jthread thread;

        Worker(Impl& p, const control::Config& c, const control::ShardConfig& s, master::Store* attached)
            : parent(p), config(c), ingress_limit(c.proposal_byte_limit()), spec(s), provisioning(s.provisioning()), store(attached) {
            // Start only after every member (including routing/recovery state
            // declared below thread) has finished initialization. Starting in
            // thread's initializer races those later member initializers.
            thread = std::jthread([this] { run(); });
            std::unique_lock lock(mutex);
            changed.wait(lock, [&] { return started; });
            if (startup_error[0]) throw std::runtime_error(startup_error.data());
        }
        ~Worker() {
            { std::lock_guard lock(mutex); stopping = true; if (incoming) incoming->notify(); }
            changed.notify_all();
            if (thread.joinable()) thread.join();
        }
        static void message(std::array<char, 1024>& output, const char* text) noexcept {
            const auto length = std::min(output.size() - 1, std::strlen(text));
            std::memcpy(output.data(), text, length); output[length] = '\0';
        }
        bool configuration_owner() const { return store && config.replicate_configuration() && spec.id() == config.configuration_shard_id(); }
        std::optional<std::uint64_t> verified_configuration;
        fha::RoutedStorage* routing = nullptr;
        std::uint64_t routing_revision = UINT64_MAX;
        std::uint64_t configuration_checkpoint_lsn = 0;
        void routes(const master_wire::ConfigurationSnapshot& snapshot) {
            if (!routing || routing_revision == snapshot.revision()) return;
            std::vector<fha::StorageRoute> routes;
            for (const auto& space : snapshot.catalog().spaces()) if (space.space().system()) {
                for (std::uint32_t pg = metaspace::pg_begin; pg < global_pg_count; ++pg) {
                    const auto placement = master::placement::group(space, pg);
                    if (placement.replicas_size() != 5) throw Corrupt("metaspace PG lacks five positions");
                    fha::StorageRoute route; route.pg = pg; route.epoch = placement.epoch(); route.recovering = placement.recovering();
                    for (unsigned i = 0; i < 5; ++i) route.endpoints[i] = placement.replicas(i).endpoint();
                    for (const auto& job : snapshot.catalog().recoveries()) if (job.pg_id() == pg && job.phase() == master_wire::RECOVERED && job.id() <= route.epoch) {
                        for (int i = 0; i < 5; ++i) {
                            const auto& from = job.old_pg().replicas(i).endpoint(); const auto& to = job.new_pg().replicas(i).endpoint();
                            if (from == to) continue;
                            for (auto& [key, value] : route.moved) { (void)key; if (value == from) value = to; }
                            route.moved[from] = to;
                        }
                    }
                    routes.push_back(std::move(route));
                }
            }
            routing->update(routes); routing_revision = snapshot.revision();
        }
        void refresh_routes() {
            if (!routing) return;
            try { if (auto snapshot = store->routing_snapshot(routing_revision)) routes(*snapshot); }
            catch (const master::Error& error) { if (error.code() != master_wire::CONFLICT) throw; }
        }

        void sync_configuration(kv::DB* db, Runtime& runtime) {
            if (!configuration_owner() || !parent.configuration_active.load()) return;
            parent.configuration_leader.store(db->GetState().leader);
            try {
                auto value = db->Get(configuration_key, {kv::ReadConsistency::Local});
                master_wire::ConfigurationSnapshot snapshot;
                if (!value) {
                    if (!db->GetState().leader) return;
                    snapshot = store->configuration_seed();
                } else if (!snapshot.ParseFromString(*value)) throw Corrupt("invalid FHA configuration value");
                bool upgraded = false;
                if (parent.role == ServiceRole::Topology && verified_configuration != snapshot.revision()) {
                    upgraded = master::Store::ensure_metaspace(snapshot,
                        {config.meta_endpoints().begin(), config.meta_endpoints().end()});
                    if (upgraded && value) {
                        if (!db->GetState().leader) return;
                        if (snapshot.revision() == UINT64_MAX) throw Conflict("configuration revision exhausted");
                        snapshot.set_revision(snapshot.revision() + 1);
                    }
                }
                if (!value || upgraded) db->Put(configuration_key, snapshot.SerializeAsString());
                store->apply_configuration(snapshot);
                routes(snapshot);
                verified_configuration = snapshot.revision();
            } catch (const std::exception& error) { runtime.error(error); }
            parent.configuration_leader.store(db->GetState().leader);
        }
        async::Task<void> process_async(Instance& instance, kv::DB* db, meta::Shard* catalog, Runtime& runtime, Job& job) {
            // These objects remain on the owner thread. The caller borrows them
            // only until it has copied results into its own RPC response.
            std::optional<CampaignResult> campaign;
            std::optional<InstanceStatus> status;
            std::optional<std::string> value;
            std::optional<master_wire::CreateBlobResponse> created_blob;
            std::optional<master_wire::AllocateBlobsResponse> allocated_blobs;
            std::optional<master_wire::AllocateChunksResponse> allocated_chunks;
            std::optional<master_wire::GetBlobResponse> found_blob;
            std::optional<master_wire::ListBlobChunksResponse> listed_chunks;
            std::optional<master_wire::FinalizeChunkResponse> finalized_chunk;
            std::optional<meta_wire::FreezeBlobChunkResponse> frozen_blob_chunk;
            std::optional<meta_wire::DeleteBlobResponse> deleted_blob;
            std::optional<meta_wire::FinalizeBlobResponse> finalized_blob;
            std::optional<master_wire::LocateChunkResponse> located_chunk;
            std::optional<meta_wire::KVWriteResponse> kv_written;
            std::optional<meta_wire::ConditionalWriteKVResponse> kv_conditional;
            std::optional<meta_wire::KVGetResponse> kv_found;
            std::optional<meta_wire::KVScanResponse> kv_scanned;
            std::optional<meta_wire::WatchResponse> watched;
            std::optional<meta_wire::LeaseResponse> lease_result;
            std::optional<meta_wire::NotifyResponse> notify_result;
            std::optional<control::ScanRawResponse> scan_raw_result;
            try {
                // This internal control installs the fresh configuration that
                // reauthorizes an expired/provisioning worker. It performs no IO,
                // user write or election and is never exposed as an RPC opcode.
                if (job.operation != Operation::ConfigureRuntime && parent.authorized && !parent.authorized()) throw Unavailable("FMeta configuration expired");
                if (provisioning.load() && job.operation != Operation::ConfigureRuntime && job.operation != Operation::Bootstrap && job.operation != Operation::Status)
                    throw master::Error(master_wire::NOT_LEADER, "Shard is awaiting initial provisioning");
                if (job.operation != Operation::CommitConfiguration && job.operation != Operation::ConfigureRuntime) refresh_routes();
                switch (job.operation) {
                    case Operation::DrainPG: {
                        if (!routing || !job.drain || !metaspace::contains(job.drain->pg_id()) || !job.drain->recovery_token()) throw std::invalid_argument("invalid metadata PG drain");
                        const auto state = instance.status();
                        if (!state.leader) break;
                        if (metaspace::pg(state.root_id) == job.drain->pg_id()) {
                            const auto& target = routing->destination(job.drain->pg_id());
                            MembershipChange change;
                            change.change_id = "pgmove-" + std::to_string(job.drain->recovery_token()) + "-" + std::to_string(spec.id()) + "-" + std::to_string(state.config_epoch + 1);
                            change.epoch = state.config_epoch + 1; change.old_root = state.root_id;
                            change.new_root = metaspace::transfer_root(state.root_id, change.epoch, target.pg);
                            change.manifest_id = state.manifest_id; change.old_members = state.members; change.new_members = target.endpoints;
                            for (unsigned i = 0; i < 5; ++i) if (std::find(job.drain->failed_endpoints().begin(), job.drain->failed_endpoints().end(), state.members[i]) != job.drain->failed_endpoints().end()) change.excluded |= 1u << i;
                            instance.change_member(change);
                        }
                        instance.heartbeat(); // Relocates active Manifest/Log off all draining PGs.
                        status = instance.status(); break;
                    }
                    case Operation::CommitConfiguration: {
                        if (!configuration_owner() || !db || !job.configuration) throw Conflict("configuration shard unavailable");
                        if (!db->GetState().leader) throw Conflict("configuration writes require the FHA configuration-shard leader");
                        auto previous = db->Get(configuration_key, {kv::ReadConsistency::Local});
                        master_wire::ConfigurationSnapshot current;
                        if (!previous || !current.ParseFromString(*previous)) throw Corrupt("missing or invalid FHA configuration");
                        if (current.revision() != job.expected_revision || job.expected_revision == UINT64_MAX ||
                            job.configuration->revision() != job.expected_revision + 1 ||
                            current.layout_identity() != job.configuration->layout_identity()) throw Conflict("FHA configuration revision changed; retry after refresh");
                        job.lsn = db->Put(configuration_key, job.configuration->SerializeAsString());
                        // PG recovery advances many configuration records. Bound
                        // the materialized takeover history before draining the
                        // configuration FHA's own active Chunk.
                        if (parent.role == ServiceRole::Topology && job.lsn - configuration_checkpoint_lsn >= 64) {
                            db->Checkpoint(); configuration_checkpoint_lsn = job.lsn;
                        }
                        routes(*job.configuration);
                        break;
                    }
                    case Operation::Bootstrap: instance.bootstrap(); status = instance.status(); break;
                    case Operation::Campaign:
                        campaign = instance.campaign();
                        runtime.automatic_recovery.reset(); runtime.election_due.reset(); runtime.last_error.clear();
                        sync_configuration(db, runtime); status = instance.status();
                        runtime.next_tick = Clock::now();
                        break;
                    case Operation::ChangeMember: {
                        const auto& request = *job.membership;
                        if (request.old_members_size() != 5 || request.new_members_size() != 5) throw std::invalid_argument("membership requires five old and new endpoints");
                        MembershipChange change;
                        change.change_id = request.change_id(); change.epoch = request.epoch();
                        change.old_root = request.old_root(); change.new_root = request.new_root();
                        change.manifest_id = request.manifest_id(); change.excluded = request.excluded();
                        std::copy(request.old_members().begin(), request.old_members().end(), change.old_members.begin());
                        std::copy(request.new_members().begin(), request.new_members().end(), change.new_members.begin());
                        for (auto* members : {&change.old_members, &change.new_members})
                            for (auto& member : *members) member = canonical_endpoint(member);
                        instance.change_member(change); status = instance.status();
                        if (auto progress = instance.observe()) runtime.observe(std::move(*progress), Clock::now());
                        break;
                    }
                    case Operation::StepDown:
                        // A stepped-down node stays eligible for a later election,
                        // but never immediately campaigns on an old expired timer.
                        if (!instance.status().leader) throw Conflict("FHA instance has no active primary");
                        runtime.election_not_before = Clock::now() + std::chrono::milliseconds(config.election_timeout_ms());
                        runtime.election_due.reset();
                        instance.step_down(); status = instance.status();
                        break;
                    case Operation::TransferLeader:
                        runtime.election_not_before = Clock::now() + std::chrono::milliseconds(config.election_timeout_ms());
                        runtime.election_due.reset();
                        instance.transfer_leader(job.transfer->command_id(), job.transfer->target_node_id(), job.transfer->expected_manifest_id());
                        status = instance.status();
                        break;
                    case Operation::ConfigurationBarrier:
                        if (!configuration_owner() || !db) throw Conflict("not a configuration shard");
                        (void)db->CheckReadLease(); break;
                    case Operation::ConfigureRuntime: {
                        const auto& updated = *job.runtime_config;
                        instance.configure_capacity({updated.fsm_byte_limit(), updated.proposal_byte_limit()});
                        config.set_gc_chunks_per_round(updated.gc_chunks_per_round());
                        config.set_fsm_byte_limit(updated.fsm_byte_limit());
                        config.set_proposal_byte_limit(updated.proposal_byte_limit());
                        config.set_checkpoint_interval_ms(updated.checkpoint_interval_ms());
                        std::lock_guard lock(mutex); ingress_limit = updated.proposal_byte_limit();
                        break;
                    }
                    case Operation::Status: status = instance.status(); break;
                    case Operation::CollectGarbage: job.lsn = instance.collect_garbage(static_cast<unsigned>(job.expected_revision)); status = instance.status(); break;
                    case Operation::Append: job.lsn = co_await instance.append_async(std::string(job.data)); break;
                    case Operation::Checkpoint: instance.checkpoint(job.data); job.lsn = instance.status().last_lsn; break;
                    case Operation::Propose: {
                        if (!db) throw Conflict("KV Propose requires kv_fsm:true");
                        job.lsn = co_await db->PutAsync(std::string(job.data), std::string(job.second_data));
                        break;
                    }
                    case Operation::LocalGet:
                        if (!db) throw Conflict("KV Get requires kv_fsm:true");
                        value = co_await db->GetAsync(std::string(job.data), {kv::ReadConsistency::Local}); job.lsn = db->GetState().last_applied; break;
                    case Operation::Snapshot:
                        if (!db) throw Conflict("KV Checkpoint requires kv_fsm:true");
                        co_await db->CheckpointAsync(); job.lsn = instance.status().local_checkpoint_lsn; break;
                    case Operation::ScanRaw: {
                        if (!db) throw Conflict("ScanRaw requires kv_fsm:true");
                        const auto& req = *static_cast<const control::ScanRawRequest*>(job.blob_request);
                        const std::size_t limit = req.limit() ? std::min<std::size_t>(req.limit(), 1024) : 256;
                        std::optional<std::string> after;
                        if (req.has_start_after()) after = req.start_after();
                        const auto page = co_await db->ScanAsync(req.prefix(), std::move(after), limit, {kv::ReadConsistency::Linearizable});
                        scan_raw_result.emplace();
                        scan_raw_result->set_has_more(page.has_more);
                        scan_raw_result->set_last_applied(db->GetState().last_applied);
                        for (const auto& entry : page.entries) {
                            auto* dst = scan_raw_result->add_entries();
                            dst->set_key(entry.key);
                            dst->set_value(entry.value);
                        }
                        job.blob_response = &*scan_raw_result;
                        break;
                    }
                    case Operation::MigrateBatch: {
                        if (!db) throw Conflict("MigrateBatch requires kv_fsm:true");
                        const auto& req = *static_cast<const control::MigrateBatchRequest*>(job.blob_request);
                        kv::WriteBatch batch;
                        for (const auto& p : req.puts()) batch.Put(p.key(), p.value());
                        for (const auto& d : req.deletes()) batch.Delete(d);
                        if (!batch.Empty()) {
                            job.lsn = co_await db->WriteAsync(batch);
                        } else {
                            job.lsn = db->GetState().last_applied;
                        }
                        break;
                    }
                    case Operation::PutKV:
                        if (!catalog) throw Conflict("KV API requires a business shard");
                        kv_written = co_await catalog->put_kv_async(*static_cast<const meta_wire::KVPutRequest*>(job.blob_request));
                        job.blob_response = &*kv_written; break;
                    case Operation::DeleteKV:
                        if (!catalog) throw Conflict("KV API requires a business shard");
                        kv_written = co_await catalog->delete_kv_async(*static_cast<const meta_wire::KVDeleteRequest*>(job.blob_request));
                        job.blob_response = &*kv_written; break;
                    case Operation::WriteKV:
                        if (!catalog) throw Conflict("KV API requires a business shard");
                        kv_written = co_await catalog->write_kv_async(*static_cast<const meta_wire::KVWriteRequest*>(job.blob_request));
                        job.blob_response = &*kv_written; break;
                    case Operation::ConditionalWriteKV:
                        if (!catalog) throw Conflict("conditional KV requires a business shard");
                        kv_conditional=co_await catalog->conditional_write_kv_async(*static_cast<const meta_wire::ConditionalWriteKVRequest*>(job.blob_request));
                        job.blob_response=&*kv_conditional;break;
                    case Operation::GetKV:
                        if (!catalog) throw Conflict("KV API requires a business shard");
                        kv_found = co_await catalog->get_kv_async(*static_cast<const meta_wire::KVGetRequest*>(job.blob_request));
                        job.blob_response = &*kv_found; break;
                    case Operation::ScanKV:
                        if (!catalog) throw Conflict("KV API requires a business shard");
                        kv_scanned = co_await catalog->scan_kv_async(*static_cast<const meta_wire::KVScanRequest*>(job.blob_request));
                        job.blob_response = &*kv_scanned; break;
                    case Operation::Watch:
                        if (!catalog) throw Conflict("coordination requires a business shard");
                        watched = co_await catalog->watch_async(*static_cast<const meta_wire::WatchRequest*>(job.blob_request));
                        job.blob_response = &*watched; break;
                    case Operation::GrantLease:
                        if (!catalog) throw Conflict("coordination requires a business shard");
                        lease_result = co_await catalog->grant_lease_async(*static_cast<const meta_wire::GrantLeaseRequest*>(job.blob_request));
                        job.blob_response = &*lease_result; break;
                    case Operation::KeepAlive:
                        if (!catalog) throw Conflict("coordination requires a business shard");
                        lease_result = co_await catalog->keep_alive_async(*static_cast<const meta_wire::LeaseRequest*>(job.blob_request));
                        job.blob_response = &*lease_result; break;
                    case Operation::RevokeLease:
                        if (!catalog) throw Conflict("coordination requires a business shard");
                        lease_result = co_await catalog->revoke_lease_async(*static_cast<const meta_wire::LeaseRequest*>(job.blob_request));
                        job.blob_response = &*lease_result; break;
                    case Operation::BeginNotify:
                        if (!catalog) throw Conflict("coordination requires a business shard");
                        notify_result = co_await catalog->begin_notify_async(*static_cast<const meta_wire::BeginNotifyRequest*>(job.blob_request));
                        job.blob_response = &*notify_result; break;
                    case Operation::AckNotify:
                        if (!catalog) throw Conflict("coordination requires a business shard");
                        notify_result = co_await catalog->ack_notify_async(*static_cast<const meta_wire::AckNotifyRequest*>(job.blob_request));
                        job.blob_response = &*notify_result; break;
                    case Operation::GetNotify:
                        if (!catalog) throw Conflict("coordination requires a business shard");
                        notify_result = co_await catalog->get_notify_async(*static_cast<const meta_wire::GetNotifyRequest*>(job.blob_request));
                        job.blob_response = &*notify_result; break;
                    case Operation::CreateBlob:
                        if (!catalog) throw Conflict("FHA Blob catalog requires an attached Store and kv_fsm:true");
                        created_blob = co_await catalog->create_blob_async(*static_cast<const master_wire::CreateBlobRequest*>(job.blob_request));
                        job.blob_response = &*created_blob; break;
                    case Operation::AllocateBlobs:
                        if (!catalog) throw Conflict("FHA Blob catalog requires an attached Store and kv_fsm:true");
                        allocated_blobs = co_await catalog->allocate_blobs_async(*static_cast<const master_wire::AllocateBlobsRequest*>(job.blob_request));
                        job.blob_response = &*allocated_blobs; break;
                    case Operation::AllocateChunks:
                        if (!catalog) throw Conflict("FHA Blob catalog requires an attached Store and kv_fsm:true");
                        allocated_chunks = co_await catalog->allocate_chunks_async(*static_cast<const master_wire::AllocateChunksRequest*>(job.blob_request));
                        job.blob_response = &*allocated_chunks; break;
                    case Operation::GetBlob:
                        if (!catalog) throw Conflict("FHA Blob catalog requires an attached Store and kv_fsm:true");
                        found_blob = co_await catalog->get_blob_async(*static_cast<const master_wire::GetBlobRequest*>(job.blob_request));
                        job.blob_response = &*found_blob; break;
                    case Operation::ListBlobChunks:
                        if (!catalog) throw Conflict("FHA Blob catalog requires an attached Store and kv_fsm:true");
                        listed_chunks = co_await catalog->list_blob_chunks_async(*static_cast<const master_wire::ListBlobChunksRequest*>(job.blob_request));
                        job.blob_response = &*listed_chunks; break;
                    case Operation::LocateChunk:
                        if (!catalog) throw Conflict("FHA Blob catalog requires an attached Store and kv_fsm:true");
                        located_chunk = co_await catalog->locate_chunk_async(*static_cast<const master_wire::LocateChunkRequest*>(job.blob_request));
                        job.blob_response = &*located_chunk; break;
                    case Operation::FreezeBlobChunk:
                        if (!catalog) throw Conflict("FreezeBlobChunk requires the FHA Blob catalog");
                        frozen_blob_chunk = co_await catalog->freeze_blob_chunk_async(*static_cast<const meta_wire::FreezeBlobChunkRequest*>(job.blob_request));
                        job.blob_response = &*frozen_blob_chunk; break;
                    case Operation::DeleteBlob:
                        if (!catalog) throw Conflict("DeleteBlob requires the FHA Blob catalog");
                        deleted_blob = co_await catalog->delete_blob_async(*static_cast<const meta_wire::DeleteBlobRequest*>(job.blob_request));
                        job.blob_response = &*deleted_blob; break;
                    case Operation::FinalizeBlob:
                        if (!catalog) throw Conflict("FinalizeBlob requires the FHA Blob catalog");
                        finalized_blob = co_await catalog->finalize_blob_async(*static_cast<const meta_wire::DeleteBlobRequest*>(job.blob_request));
                        job.blob_response = &*finalized_blob; break;
                    case Operation::GetBlobDeletion:
                        if (!catalog) throw Conflict("GetBlobDeletion requires the FHA Blob catalog");
                        deleted_blob = co_await catalog->get_blob_deletion_async(*static_cast<const meta_wire::DeleteBlobRequest*>(job.blob_request));
                        job.blob_response = &*deleted_blob; break;
                    case Operation::FinalizeChunk:
                        if (!catalog) throw Conflict("FinalizeChunk requires the FHA Blob catalog");
                        finalized_chunk = co_await catalog->finalize_chunk_async(*static_cast<const master_wire::FinalizeChunkRequest*>(job.blob_request));
                        job.blob_response = &*finalized_chunk; break;
                }
            } catch (const kv::CoordinationError& e) { job.master_error = e.code; job.error = wire::UNAVAILABLE; message(job.message, e.what()); }
              catch (const master::Error& e) { job.master_error = e.code(); job.error = wire::UNAVAILABLE; message(job.message, e.what()); }
              catch (const ResourceExhausted& e) { job.error = wire::RESOURCE_EXHAUSTED; message(job.message, e.what()); }
              catch (const Conflict& e) { job.error = wire::CONFLICT; message(job.message, e.what()); }
              catch (const Corrupt& e) { job.error = wire::CORRUPT; message(job.message, e.what()); }
              catch (const NotFound& e) { job.error = wire::NOT_FOUND; message(job.message, e.what()); }
              catch (const std::invalid_argument& e) { job.error = wire::INVALID_ARGUMENT; message(job.message, e.what()); }
              catch (const std::exception& e) { job.error = wire::UNAVAILABLE; message(job.message, e.what()); }
            if (configuration_owner()) parent.configuration_leader.store(instance.status().leader);
            if (job.error != wire::OK) runtime.last_error = job.message.data();
            primary.store(instance.status().leader, std::memory_order_release);
            const auto diagnostics = runtime.diagnostics(Clock::now());
            job.campaign = campaign ? &*campaign : nullptr;
            if (status) {
                std::lock_guard lock(mutex);
                status->ingress_bytes = ingress_bytes; status->ingress_rejections = ingress_rejections;
            }
            job.status = status ? &*status : nullptr;
            job.diagnostics = &diagnostics;
            job.result_value = value ? &*value : nullptr;
            if (job.reply) {
                try { job.reply(job); }
                catch (...) { job.output->Clear(); } // Missing status is a client protocol error; never ACK partial output.
                co_return;
            }
            std::unique_lock lock(job.mutex);
            job.completed.signal();
            job.changed.wait(lock, [&] { return job.consumed; });
        }
        void maintain(Instance& instance, Runtime& runtime) {
            refresh_routes();
            const auto interval = std::chrono::milliseconds(instance.checkpoint_pending() ? std::min(100u, config.heartbeat_interval_ms()) : config.heartbeat_interval_ms());
            if (provisioning.load()) { runtime.next_tick = Clock::now() + interval; return; }
            if (parent.authorized && !parent.authorized()) {
                // Fence locally before attempting the terminal log record;
                // never keep renewing an unassigned/expired owner.
                if (instance.status().leader) {
                    try { instance.step_down(); } catch (const std::exception& error) { runtime.error(error); }
                }
                runtime.election_due.reset(); runtime.next_tick = Clock::now() + interval;
                return;
            }
            bool heartbeat_written = false;
            if (instance.status().leader) {
                try {
                    // The quorum-acknowledged write already proves the new
                    // tail. Primaries do not reread root/manifest/log headers.
                    auto progress = instance.renew_lease_if_due(interval);
                    runtime.observe(std::move(progress), Clock::now());
                    heartbeat_written = true;
                }
                catch (const std::exception& e) { runtime.error(e); }
            }
            if (!heartbeat_written) {
                try {
                    auto progress = config.kv_fsm() ? instance.catch_up() : instance.observe();
                    if (progress) runtime.observe(std::move(*progress), Clock::now());
                } catch (const std::exception& e) { runtime.error(e); }
            }

            // Network calls can take a material fraction of the timeout. Never
            // make election/renewal decisions using a timestamp from before IO.
            const auto now = Clock::now();
            if (!instance.status().leader && config.automatic_election() && now >= runtime.election_not_before && runtime.lease.expired(now)) {
                if (!runtime.election_due) runtime.election_due = now + runtime.jitter(config.heartbeat_interval_ms());
                if (now >= *runtime.election_due) {
                    ++runtime.attempts;
                    LOG(WARNING) << "FHA election node=" << config.node_id() << " shard=" << spec.id()
                        << " elapsed_ms=" << runtime.lease.elapsed(now).count()
                        << " observed_slot=" << (runtime.observed ? runtime.observed->slot : 0)
                        << " observed_log=" << (runtime.observed ? runtime.observed->log_sequence : 0)
                        << " observed_length=" << (runtime.observed ? runtime.observed->length : 0)
                        << " cause=" << runtime.last_error;
                    try {
                        auto recovery = instance.campaign();
                        if (!config.kv_fsm()) runtime.automatic_recovery = std::move(recovery);
                        else runtime.automatic_recovery.reset();
                        ++runtime.successes;
                        runtime.election_due.reset(); runtime.last_error.clear();
                        if (auto progress = instance.observe()) runtime.observe(std::move(*progress), Clock::now());
                    } catch (const std::exception& e) {
                        runtime.error(e);
                        runtime.election_due = Clock::now() + std::chrono::milliseconds(config.election_timeout_ms()) +
                            runtime.jitter(config.heartbeat_interval_ms());
                    }
                }
            }
            primary.store(instance.status().leader, std::memory_order_release);
            runtime.next_tick = Clock::now() + interval;
        }
        void run() noexcept {
            owner = &parent;
            try {
                std::array<std::string, 5> members;
                std::copy(config.meta_endpoints().begin(), config.meta_endpoints().end(), members.begin());
                std::optional<fha::RoutedStorage> routed;
                fha::RpcReplicaOptions transport; transport.checkpoint_timeout_ms = config.checkpoint_rpc_timeout_ms();
                if (store && parent.role != ServiceRole::LegacyCombined) {
                    routed.emplace(members, config.rpc_timeout_ms(), transport); routing = &*routed; refresh_routes();
                }
                std::vector<std::shared_ptr<Replica>> replicas;
                for (const auto& endpoint : config.meta_endpoints()) replicas.push_back(routing ? routing->voter(endpoint) : std::make_shared<RpcReplica>(endpoint, config.rpc_timeout_ms(), 0, transport));
                std::unique_ptr<Fsm> fsm;
                if (config.kv_fsm()) {
                    fha::KvFsmOptions fsm_opts;
                    if (config.fsm_mode() == "tiered") {
                        fsm_opts.mode = fha::FsmMode::Tiered;
                        if (config.has_fsm_memtable_bytes() && config.fsm_memtable_bytes() > 0)
                            fsm_opts.memtable_flush_bytes = config.fsm_memtable_bytes();
                        if (config.has_fsm_block_cache_bytes())
                            fsm_opts.block_cache_bytes = config.fsm_block_cache_bytes();
                        const std::filesystem::path base = !config.fsm_sst_directory().empty()
                            ? std::filesystem::path(config.fsm_sst_directory())
                            : (!config.local_checkpoint_directory().empty()
                                ? std::filesystem::path(config.local_checkpoint_directory()).parent_path() / "fha-sst"
                                : std::filesystem::path{});
                        if (!base.empty()) fsm_opts.sst_dir = base / ("shard-" + std::to_string(spec.id()));
                    }
                    fsm = std::make_unique<KvFsm>(std::move(fsm_opts));
                }
                Instance instance(std::move(replicas), spec.root_chunk_id(), config.node_id(), config.capacity(), std::move(fsm));
                instance.configure_capacity({config.fsm_byte_limit(), config.proposal_byte_limit()});
                instance.configure_recovery_observer([&](const fha::RecoveryProgress& progress) {
                    std::lock_guard lock(mutex); recovery_progress = progress;
                });
                if (!config.local_checkpoint_directory().empty())
                    instance.configure_local_checkpoints(std::filesystem::path(config.local_checkpoint_directory()) /
                        ("shard-" + std::to_string(spec.id())));
                instance.configure_membership(std::move(members), [this, transport, timeout = config.rpc_timeout_ms()](const std::string& endpoint) -> std::shared_ptr<Replica> {
                    return routing ? routing->voter(endpoint) : std::make_shared<RpcReplica>(endpoint, timeout, 0, transport);
                });
                if (routing) {
                    std::vector<std::shared_ptr<Replica>> journals;
                    for (unsigned i = 0; i < 5; ++i) journals.push_back(routing->journal(i));
                    instance.configure_journals(std::move(journals));
                }
                std::unique_ptr<kv::DB> db;
                if (config.kv_fsm()) db = std::make_unique<kv::DB>(instance);
                std::unique_ptr<meta::Shard> catalog;
                if (store && config.kv_fsm() && parent.role != ServiceRole::Topology) {
                    std::vector<std::pair<std::uint32_t, std::uint32_t>> owned;
                    for (const auto& range : spec.buckets()) owned.emplace_back(range.begin(), range.end());
                    std::sort(owned.begin(), owned.end());
                    catalog = std::make_unique<meta::Shard>(*db, *store, spec.id(), config.bucket_count(),
                        std::move(owned), catalog_layout(config) + (config.routing_version() == 2 ?
                            "|shard=" + std::to_string(spec.id()) + "|root=" + spec.root_chunk_id() : ""),
                        config.routing_version(), spec.has_space_id() ? std::optional(spec.space_id()) : std::nullopt,
                        spec.has_pool_id() ? std::optional(spec.pool_id()) : std::nullopt, meta::DedupOptions{config.dedup_retention_ms(), {}});
                }
                // The shard owner allocates and destroys its descriptor pool,
                // including during live FMeta reconfiguration.
                constexpr unsigned queue_capacity = 2048;
                auto slots = std::make_unique<Job[]>(queue_capacity);
                for (unsigned i = 0; i < queue_capacity; ++i) { slots[i].next = free; free = &slots[i]; }
                Runtime runtime(config, spec.id(), Clock::now());
                auto next_checkpoint = Clock::now() + std::chrono::milliseconds(config.checkpoint_interval_ms());
                async::Notification arrivals;
                struct Registration {
                    Worker& worker;
                    ~Registration() { std::lock_guard lock(worker.mutex); worker.incoming = nullptr; }
                } registration{*this};
                std::optional<async::Task<void>> blob_gc, checkpoint;
                unsigned snapshot_calls = 0;
                auto next_blob_gc=Clock::now();
                struct Running { Job* job = nullptr; std::optional<async::Task<void>> task; };
                std::vector<Running> running(queue_capacity);
                std::vector<unsigned> occupied, available;
                occupied.reserve(queue_capacity); available.reserve(queue_capacity);
                for (unsigned i = queue_capacity; i; --i) available.push_back(i - 1);
                unsigned admissions = 0;
                unsigned active = 0;
                const auto concurrent = [](const Job& job) {
                    if (!job.reply) return false; // Legacy borrowed-stack handoff is a barrier.
                    switch (job.operation) {
                    case Operation::Status: case Operation::Propose: case Operation::LocalGet:
                    case Operation::PutKV: case Operation::DeleteKV: case Operation::WriteKV: case Operation::ConditionalWriteKV:
                    case Operation::GetKV: case Operation::ScanKV:
                    case Operation::CreateBlob: case Operation::AllocateBlobs: case Operation::AllocateChunks:
                    case Operation::GetBlob: case Operation::ListBlobChunks: case Operation::LocateChunk:
                    case Operation::Watch:
                    case Operation::GrantLease:
                    case Operation::KeepAlive:
                    case Operation::RevokeLease:
                    case Operation::BeginNotify:
                    case Operation::AckNotify:
                    case Operation::GetNotify:
                    case Operation::FinalizeChunk: case Operation::FreezeBlobChunk: case Operation::FinalizeBlob: case Operation::DeleteBlob: case Operation::GetBlobDeletion: return true;
                    default: return false;
                    }
                };
                const auto finish = [&](Job& job) {
                    if (job.reply) {
                        const auto completion = job.completion;
                        {
                            // Release the byte reservation with the existing
                            // descriptor return; reads need no extra lock.
                            std::lock_guard lock(mutex);
                            ingress_bytes -= job.ingress_bytes; job.ingress_bytes = 0;
                            job.next = free; free = &job;
                        }
                        completion.run();
                    } else {
                        if (job.ingress_bytes) {
                            std::lock_guard lock(mutex);
                            ingress_bytes -= job.ingress_bytes; job.ingress_bytes = 0;
                        }
                        job.released.signal();
                    }
                };
                { std::lock_guard lock(mutex); incoming = &arrivals; started = true; }
                changed.notify_all();
                for (;;) {
                    bool merging = false;
                    try { merging = instance.maintain_checkpoint(); } catch (const std::exception& e) { runtime.error(e); }
                    if (checkpoint && checkpoint->ready()) {
                        try { checkpoint->get(); } catch (const std::exception& e) { runtime.error(e); }
                        checkpoint.reset();
                    }
                    if(blob_gc && blob_gc->ready()) {
                        try {blob_gc->get();}catch(const std::exception& e){runtime.error(e);}
                        blob_gc.reset();
                    }
                    if (admissions >= 128) { async::poll(128); admissions = 0; }
                    for (std::size_t i = 0; i < occupied.size();) {
                        const auto index = occupied[i]; auto& call = running[index];
                        if (!call.task->ready()) { ++i; continue; }
                        call.task->get(); call.task.reset(); // Reclaim on owner before replying.
                        if (call.job->operation == Operation::Snapshot) --snapshot_calls; else --active;
                        finish(*std::exchange(call.job, nullptr));
                        available.push_back(index); occupied[i] = occupied.back(); occupied.pop_back();
                    }
                    if (instance.checkpoint_pending()) runtime.next_tick = std::min(runtime.next_tick, Clock::now() + std::chrono::milliseconds(100));
                    Job* job = nullptr;
                    {
                        std::unique_lock lock(mutex);
                        if (!first && stopping && !active && !blob_gc && !snapshot_calls && !checkpoint) break;
                        const bool maintenance_due = !stopping && Clock::now() >= runtime.next_tick;
                        if (maintenance_due && !active && !blob_gc) {
                            lock.unlock();
                            maintain(instance, runtime);
                            if (instance.status().leader) try {
                                if (config.checkpoint_interval_ms()) next_checkpoint = std::min(next_checkpoint, Clock::now() + std::chrono::milliseconds(config.checkpoint_interval_ms()));
                                if (db && config.checkpoint_interval_ms() && Clock::now() >= next_checkpoint) {
                                    if (!checkpoint && !instance.checkpoint_pending() && instance.checkpoint_due()) checkpoint.emplace(db->CheckpointAsync());
                                    next_checkpoint = Clock::now() + std::chrono::milliseconds(config.checkpoint_interval_ms());
                                }
                                if (catalog) { catalog->collect_expired_requests(); catalog->maintain_coordination(); }
                                if (config.gc_chunks_per_round()) instance.collect_garbage(config.gc_chunks_per_round());
                                instance.renew_lease_if_due(std::chrono::milliseconds(config.heartbeat_interval_ms()));
                            } catch (const std::exception& e) { runtime.error(e); }
                            sync_configuration(db.get(), runtime);
                            if(catalog && instance.status().leader && Clock::now()>=next_blob_gc) {
                                next_blob_gc=Clock::now()+std::chrono::seconds(1);
                                blob_gc.emplace(catalog->collect_deleted_blobs_async());
                            }
                            continue;
                        }
                        // A control command or a due maintenance tick drains
                        // all earlier business tasks before changing topology,
                        // leadership, checkpoint or dedup collection state.
                        if (first && (!maintenance_due || blob_gc) && active + snapshot_calls < running.size() && ((!active && !blob_gc && !snapshot_calls && !checkpoint) || concurrent(*first))) {
                            job = first; first = first->next; if (!first) last = nullptr; --pending;
                        } else if (!active && !blob_gc && !snapshot_calls && !checkpoint && !instance.checkpoint_pending()) {
                            changed.wait_until(lock, runtime.next_tick, [&] { return stopping || first; });
                            continue;
                        }
                    }
                    if (!job) { async::Loop::current().run_one_until(merging ? Clock::now() : runtime.next_tick); admissions = 0; continue; }
                    if (concurrent(*job) || job->operation == Operation::Snapshot) {
                        const auto index = available.back(); available.pop_back(); occupied.push_back(index);
                        auto& call = running[index]; call.job = job;
                        call.task.emplace(process_async(instance, db.get(), catalog.get(), runtime, *job));
                        if (job->operation == Operation::Snapshot) ++snapshot_calls; else ++active;
                        ++admissions;
                    } else {
                        { auto operation = process_async(instance, db.get(), catalog.get(), runtime, *job); operation.get(); }
                        finish(*job);
                    }
                }
            } catch (const std::exception& e) {
                std::lock_guard lock(mutex);
                message(startup_error, e.what()); started = true; changed.notify_all();
            }
        }
        void submit(Operation operation, const google::protobuf::Message* request,
                    google::protobuf::Message* response, rpc::Completion completion,
                    void (*reply)(Job&), std::string_view data = {}, std::string_view second = {}) {
            std::lock_guard lock(mutex);
            if (stopping || pending >= 2048 || !free) throw Unavailable("FHA shard queue unavailable");
            const auto bytes = admit(operation, request, data, second);
            auto* job = free; free = job->next; job->ingress_bytes = bytes;
            job->shard = spec.id(); job->operation = operation; job->data = data; job->second_data = second;
            job->next = nullptr; job->error = wire::OK; job->master_error = master_wire::OK;
            job->message[0] = 0; job->lsn = 0;
            job->blob_request = request; job->blob_response = nullptr;
            job->output = response; job->completion = completion; job->reply = reply;
            job->service = &parent;
            if (last) last->next = job; else first = job;
            last = job; ++pending; changed.notify_one(); if (incoming) incoming->notify();
        }
        std::uint64_t admit(Operation operation, const google::protobuf::Message* request,
                            std::string_view data, std::string_view second) {
            // Called under the existing queue mutex, before borrowing RPC
            // buffers or entering row-lock wait queues. Controls and ordinary
            // data reads bypass; copied coordination requests share this budget.
            switch (operation) {
            case Operation::Propose: case Operation::Append:
            case Operation::CreateBlob: case Operation::AllocateBlobs: case Operation::AllocateChunks:
            case Operation::Watch: case Operation::GrantLease: case Operation::KeepAlive: case Operation::RevokeLease:
            case Operation::BeginNotify: case Operation::AckNotify: case Operation::GetNotify:
            case Operation::FinalizeChunk: case Operation::FreezeBlobChunk: case Operation::FinalizeBlob: case Operation::DeleteBlob: case Operation::PutKV: case Operation::DeleteKV: case Operation::WriteKV: case Operation::ConditionalWriteKV: break;
            default: return 0;
            }
            const auto bytes = data.size() + second.size() + (request ? request->ByteSizeLong() : 0);
            if (ingress_bytes > ingress_limit || bytes > ingress_limit - ingress_bytes) {
                ++ingress_rejections; throw ResourceExhausted("FHA RPC write buffer budget exhausted");
            }
            ingress_bytes += bytes; return bytes;
        }
        void enqueue(Job& job) {
            std::lock_guard lock(mutex);
            if (stopping || pending >= 2048) throw Unavailable("FHA shard queue unavailable");
            job.ingress_bytes = admit(job.operation, job.blob_request, job.data, job.second_data);
            if (last) last->next = &job; else first = &job;
            last = &job; ++pending;
            changed.notify_one();
            if (incoming) incoming->notify();
        }
    };
    struct Range { std::uint32_t begin, end, shard; };
    control::Config config;
    master::Store* const store;
    const ServiceRole role;
    const std::function<bool()> authorized;
    std::atomic<bool> configuration_active{false}, configuration_leader{false};
    std::map<std::uint32_t, std::unique_ptr<Worker>> workers;
    std::vector<Range> ranges;

    Impl(control::Config input, master::Store* attached, ServiceRole service_role, const std::vector<std::uint32_t>& local, std::function<bool()> authorization = {})
        : config(validate_control_config(std::move(input))), store(attached), role(service_role), authorized(std::move(authorization)) {
        if (role == ServiceRole::Topology && (!config.kv_fsm() || !config.replicate_configuration() || config.shards_size() != 1))
            throw std::invalid_argument("FMaster topology role requires exactly one KV/FHA configuration shard");
        if (role == ServiceRole::Metadata && (!config.kv_fsm() || config.replicate_configuration()))
            throw std::invalid_argument("FMeta requires KV/FHA with external configuration ownership");
        if (store && role == ServiceRole::Topology) store->reserve_configuration_root(config.shards(0).root_chunk_id());
        if (store && config.kv_fsm()) store->enable_fha_blob_catalog();
        if (store && config.replicate_configuration()) store->enable_fha_configuration(
            catalog_layout(config) + "|configuration-shard=" + std::to_string(config.configuration_shard_id()));
        for (const auto& spec : config.shards()) {
            for (const auto& range : spec.buckets()) ranges.push_back({range.begin(), range.end(), spec.id()});
            if (role != ServiceRole::Metadata || std::find(local.begin(), local.end(), spec.id()) != local.end())
                workers.emplace(spec.id(), std::make_unique<Worker>(*this, config, spec, store));
        }
        std::sort(ranges.begin(), ranges.end(), [](const auto& a, const auto& b) { return a.begin < b.begin; });
        if (store && config.replicate_configuration()) {
            store->attach_configuration(this); configuration_active.store(true);
        }
    }
    ~Impl() override {
        workers.clear();
        if (configuration_active.load()) store->attach_configuration(nullptr);
    }
    bool leader() const noexcept override { return configuration_leader.load(); }
    bool on_owner_thread() const noexcept override { return owner == this; }
    void commit(const master_wire::ConfigurationSnapshot& snapshot, std::uint64_t revision) override {
        Job job(Operation::CommitConfiguration); job.configuration = &snapshot; job.expected_revision = revision;
        try {
            execute_on_owner(config.configuration_shard_id(), job, [](const Job& completed) {
                if (completed.error == wire::RESOURCE_EXHAUSTED) throw master::Error(master_wire::RESOURCE_EXHAUSTED, completed.message.data());
                if (completed.error == wire::CONFLICT) throw master::Error(master_wire::CONFLICT, completed.message.data());
                if (completed.error == wire::INVALID_ARGUMENT) throw master::Error(master_wire::INVALID_ARGUMENT, completed.message.data());
                if (completed.error != wire::OK) throw master::Error(master_wire::STORAGE_ERROR, completed.message.data());
            });
        } catch (const master::Error&) { throw; }
          catch (const std::exception& error) { throw master::Error(master_wire::STORAGE_ERROR, error.what()); }
    }
    template<class Copy>
    void execute_on_owner(std::uint32_t shard, Job& job, Copy copy) {
        const auto worker = workers.find(shard);
        if (worker == workers.end()) throw NotFound("FHA shard is not configured on this FMaster");
        worker->second->enqueue(job);
        job.completed.wait();
        std::exception_ptr failure;
        try {
            copy(job);
        } catch (...) {
            failure = std::current_exception();
        }
        // An RPC bthread can resume on another OS worker after wait(). Never
        // suspend inside an active C++ catch: its exception stack is OS TLS.
        // Save the exception, leave the catch, release owner allocations, then
        // rethrow on whichever worker resumes this bthread.
        { std::lock_guard lock(job.mutex); job.consumed = true; job.changed.notify_all(); }
        job.released.wait();
        if (failure) std::rethrow_exception(failure);
    }
    template<class Copy>
    void execute(std::uint32_t shard, Job& job, wire::Status* result, Copy copy) {
        execute_on_owner(shard, job, [&](const Job& completed) {
            result->set_code(completed.error);
            if (completed.error != wire::OK) result->set_message(completed.message.data());
            else copy(completed);
        });
    }
    void require_catalog() const {
        if (!store || !config.kv_fsm() || role == ServiceRole::Topology) {
            throw master::Error(master_wire::CONFLICT, "FHA Blob catalog requires an attached Store and kv_fsm:true");
        }
    }
    std::uint32_t route_bucket(std::uint32_t bucket) const {
        const auto found = std::upper_bound(ranges.begin(), ranges.end(), bucket,
            [](std::uint32_t value, const auto& range) { return value < range.begin; });
        if (found == ranges.begin() || bucket >= std::prev(found)->end) {
            throw master::Error(master_wire::NOT_FOUND, "Blob bucket is not configured on this FMaster");
        }
        return std::prev(found)->shard;
    }
    std::uint32_t route_named(const std::string& space, const std::string& pool, std::string_view key,
                              std::optional<std::uint32_t> expected_shard = std::nullopt) const {
        require_catalog();
        if (config.routing_version() != 2) throw master::Error(master_wire::INVALID_ARGUMENT, "named routing requires Space shard layout");
        std::uint32_t target = 0;
        if (!pool.empty()) {
            const auto scope = store->pool_metadata(pool);
            if (!space.empty() && space != scope.space()) throw master::Error(master_wire::INVALID_ARGUMENT, "Pool/Space mismatch");
            target = meta::name_shard(scope, key);
        } else {
            target = meta::name_shard(store->space_metadata(space), key);
        }
        if (expected_shard && *expected_shard != target) {
            throw master::Error(master_wire::WRONG_SHARD, "routing shard mismatch between client and FMeta; retry after topology convergence");
        }
        return target;
    }
    std::uint32_t route_sequence(std::uint64_t seq_id) const {
        require_catalog();
        if (!ChunkId::valid_sequence(seq_id)) throw std::invalid_argument("invalid Blob sequence");
        if (config.routing_version() == 2) return meta::sequence_shard(seq_id);
        return route_bucket(static_cast<std::uint32_t>(hash_chunk_index(seq_id) % config.bucket_count()));
    }
    std::uint32_t select_blob_shard(std::optional<std::uint32_t> specified, std::string_view request_id) {
        require_catalog(); request_identity(request_id);
        if (specified) {
            if (!workers.contains(*specified)) {
                throw master::Error(master_wire::NOT_FOUND, "FHA shard " + std::to_string(*specified) + " is not configured on this FMaster");
            }
            return *specified;
        }
        if (!request_id.empty()) {
            std::uint64_t hash = 14695981039346656037ULL;
            for (const unsigned char byte : request_id) hash = (hash ^ byte) * 1099511628211ULL;
            return route_bucket(static_cast<std::uint32_t>(hash_chunk_index(hash) % config.bucket_count()));
        }
        // These are read-only role probes. Once a shard is selected, an error
        // is returned to the caller; mutations never retry on another instance.
        for (const auto& [id, worker] : workers) {
            (void)worker;
            if (worker->primary.load(std::memory_order_acquire)) return id;
        }
        throw master::Error(master_wire::CONFLICT, "FHA has no local leader among configured Blob shards");
    }
    template<class Response>
    void submit_blob(std::uint32_t shard, Operation op, const google::protobuf::Message& request,
                     Response& response, rpc::Completion completion) {
        require_catalog();
        const auto found = workers.find(shard);
        if (found == workers.end()) throw master::Error(master_wire::WRONG_SHARD, "Shard is not hosted by this FMeta");
        found->second->submit(op, &request, &response, completion, [](Job& job) {
            auto& output = *static_cast<Response*>(job.output);
            auto code = job.master_error;
            if (code == master_wire::OK) switch (job.error) {
                case wire::OK: break;
                case wire::INVALID_ARGUMENT: code = master_wire::INVALID_ARGUMENT; break;
                case wire::RESOURCE_EXHAUSTED: code = master_wire::RESOURCE_EXHAUSTED; break;
                case wire::NOT_FOUND: code = master_wire::NOT_FOUND; break;
                case wire::CONFLICT: code = master_wire::CONFLICT; break;
                default: code = master_wire::STORAGE_ERROR; break;
            }
            if (code == master_wire::OK && job.blob_response) {
                output.CopyFrom(*static_cast<const Response*>(job.blob_response));
                if (!output.has_status()) output.mutable_status()->set_code(master_wire::OK);
                return; // Preserve explicit COMPACTED and its replay boundary.
            }
            else if (code == master_wire::OK) code = master_wire::STORAGE_ERROR;
            output.mutable_status()->set_code(code);
            if (code != master_wire::OK) {
                const std::string message = "FHA shard " + std::to_string(job.shard) + ": " + job.message.data();
                output.mutable_status()->set_message(message);
            }
        });
    }
    template<class Response>
    void submit_data(std::uint32_t shard, Operation op, Response* response, rpc::Completion completion,
                     std::string_view data, std::string_view second = {}) {
        const auto found = workers.find(shard);
        if (found == workers.end()) throw NotFound("Shard is not hosted by this FMeta");
        found->second->submit(op, nullptr, response, completion, [](Job& job) {
            auto& output = *static_cast<Response*>(job.output);
            output.mutable_status()->set_code(job.error);
            if (job.error != wire::OK) { output.mutable_status()->set_message(job.message.data()); return; }
            if constexpr (std::is_same_v<Response, control::StatusResponse>) {
                job.service->copy_status(job.shard, *job.status, *job.diagnostics, output.mutable_shard());
            } else if constexpr (std::is_same_v<Response, control::LocalGetResponse>) {
                output.set_found(job.result_value != nullptr);
                if (job.result_value) output.set_value(*job.result_value);
                output.set_last_applied(job.lsn);
            } else output.set_lsn(job.lsn);
        }, data, second);
    }
    template<class Response>
    void execute_blob(std::uint32_t shard, Job& job, Response& response) {
        require_catalog();
        if (role == ServiceRole::Metadata && !workers.contains(shard)) throw master::Error(master_wire::WRONG_SHARD, "Shard is not hosted by this FMeta");
        const auto prefix = "FHA shard " + std::to_string(shard) + ": ";
        try {
            execute_on_owner(shard, job, [&](const Job& completed) {
                auto code = completed.master_error;
                if (code == master_wire::OK) {
                    switch (completed.error) {
                    case wire::OK: break;
                    case wire::INVALID_ARGUMENT: code = master_wire::INVALID_ARGUMENT; break;
                    case wire::RESOURCE_EXHAUSTED: code = master_wire::RESOURCE_EXHAUSTED; break;
                    case wire::NOT_FOUND: code = master_wire::NOT_FOUND; break;
                    case wire::CONFLICT: code = master_wire::CONFLICT; break;
                    default: code = master_wire::STORAGE_ERROR; break;
                    }
                }
                if (code != master_wire::OK) throw master::Error(code, prefix + completed.message.data());
                if (!completed.blob_response) throw master::Error(master_wire::STORAGE_ERROR, prefix + "missing owner result");
                response.CopyFrom(*static_cast<const Response*>(completed.blob_response));
            });
        } catch (const master::Error&) { throw; }
          catch (const NotFound& error) { throw master::Error(master_wire::NOT_FOUND, prefix + error.what()); }
          catch (const Conflict& error) { throw master::Error(master_wire::CONFLICT, prefix + error.what()); }
          catch (const std::invalid_argument& error) { throw master::Error(master_wire::INVALID_ARGUMENT, prefix + error.what()); }
          catch (const ResourceExhausted& error) { throw master::Error(master_wire::RESOURCE_EXHAUSTED, prefix + error.what()); }
          catch (const std::exception& error) { throw master::Error(master_wire::STORAGE_ERROR, prefix + error.what()); }
    }
    void copy_status(std::uint32_t id, const InstanceStatus& from, const Diagnostics& diagnostics, control::ShardStatus* to) const {
        to->set_shard_id(id); to->set_node_id(config.node_id()); to->set_leader(from.leader);
        to->set_slot(from.slot); to->set_last_lsn(from.last_lsn); to->set_manifest_id(from.manifest_id);
        to->set_root_chunk_id(from.root_id); to->set_config_epoch(from.config_epoch);
        for (const auto& member : from.members) to->add_members(member);
        to->set_last_applied(from.last_applied); to->set_fsm_enabled(from.fsm_enabled);
        to->set_local_checkpoint_lsn(from.local_checkpoint_lsn); to->set_local_checkpoint_bytes(from.local_checkpoint_bytes);
        to->set_local_checkpoint_crc(from.local_checkpoint_crc); to->set_local_checkpoint_id(from.local_checkpoint_id);
        to->set_control_commands_executed(from.control_commands_executed);
        to->set_kv_keys(from.kv.keys);
        to->set_kv_key_bytes(from.kv.key_bytes);
        to->set_kv_value_bytes(from.kv.value_bytes);
        to->set_kv_watch_bytes(from.kv.watch_bytes);
        to->set_kv_estimated_bytes(from.kv.estimated_bytes);
        to->set_kv_retry_identity_bytes(from.kv.retry_identity_bytes);
        to->set_dedup_keys(from.kv.dedup_keys);
        to->set_dedup_bytes(from.kv.dedup_bytes);
        to->set_pending_proposals(from.pending_proposals);
        to->set_pending_proposal_bytes(from.pending_proposal_bytes);
        to->set_reserved_fsm_bytes(from.reserved_fsm_bytes);
        to->set_capacity_rejections(from.capacity_rejections);
        to->set_fsm_byte_limit(from.limits.fsm_bytes);
        to->set_proposal_byte_limit(from.limits.proposal_bytes);
        to->set_recovery_checkpoint_bytes(from.recovery_checkpoint_bytes);
        to->set_rpc_write_bytes(from.ingress_bytes); to->set_rpc_capacity_rejections(from.ingress_rejections);
        to->set_shared_checkpoint_lsn(from.journal.checkpoint_lsn);
        to->set_checkpoint_lag_entries(from.last_applied > from.journal.checkpoint_lsn ? from.last_applied - from.journal.checkpoint_lsn : 0);
        to->set_shared_checkpoint_bytes(from.journal.checkpoint_bytes); to->set_shared_checkpoint_parts(from.journal.checkpoint_parts);
        to->set_wal_bytes_since_checkpoint(from.journal.bytes_since_checkpoint); to->set_journal_live_chunks(from.journal.live_chunks);
        to->set_gc_pending_chunks(from.journal.gc_pending); to->set_gc_attempts(from.journal.gc_attempts);
        to->set_gc_retired_chunks(from.journal.gc_retired); to->set_gc_retries(from.journal.gc_retries);
        to->set_gc_ancestry_pending(from.journal.gc_ancestry_pending);

        to->set_automatic_election(config.automatic_election());
        to->set_heartbeat_interval_ms(config.heartbeat_interval_ms()); to->set_election_timeout_ms(config.election_timeout_ms());
        to->set_time_since_progress_ms(diagnostics.elapsed_ms); to->set_lease_remaining_ms(diagnostics.remaining_ms);
        to->set_last_error(diagnostics.last_error); to->set_automatic_campaign_attempts(diagnostics.attempts);
        to->set_automatic_campaign_successes(diagnostics.successes);
        if (diagnostics.observed) {
            const auto& progress = *diagnostics.observed;
            to->set_has_observed_progress(true); to->set_observed_slot(progress.slot); to->set_observed_manifest_id(progress.manifest_id);
            to->set_observed_activation_bytes(progress.activation_bytes);
            to->set_observed_config_epoch(progress.config_epoch); to->set_observed_log_sequence(progress.log_sequence); to->set_observed_log_id(progress.log_id);
            to->set_observed_log_length(progress.length); to->set_observed_log_sealed(progress.sealed);
        }
    }
};

ShardService::ShardService(const std::filesystem::path& path, master::Store* store, ServiceRole role)
    : impl_(std::make_unique<Impl>(load_control_config(path), store, role, std::vector<std::uint32_t>{})) {}
ShardService::ShardService(const control::Config& config, master::Store* store, ServiceRole role,
                               const std::vector<std::uint32_t>& local, std::function<bool()> authorized)
    : impl_(std::make_unique<Impl>(config, store, role, local, std::move(authorized))) {}
void ShardService::drain_pg(const control::DrainPGRequest& request) {
    for (const auto& [id, worker] : impl_->workers) {
        (void)worker; Impl::Job job(Impl::Operation::DrainPG); job.drain = &request;
        impl_->execute_on_owner(id, job, [](const Impl::Job& result) { if (result.error != wire::OK) throw Unavailable(result.message.data()); });
    }
}
void ShardService::DrainPG(google::protobuf::RpcController* c, const control::DrainPGRequest* q, control::StatusResponse* r, google::protobuf::Closure* done) {
    complete(c, done, r, [&] { drain_pg(*q); r->mutable_status()->set_code(wire::OK); });
}

void ShardService::configuration_barrier() {
    Impl::Job job(Impl::Operation::ConfigurationBarrier);
    impl_->execute_on_owner(impl_->config.configuration_shard_id(), job, [](const Impl::Job& completed) {
        if (completed.error != wire::OK) throw Unavailable(completed.message.data());
    });
}
ShardService::~ShardService() = default;
void ShardService::set_local_shards(const std::vector<std::uint32_t>& local) { reconfigure(impl_->config, local); }
void ShardService::reconfigure(const control::Config& input, const std::vector<std::uint32_t>& local) {
    if (impl_->role != ServiceRole::Metadata) throw std::invalid_argument("reconfiguration requires FMeta role");
    auto config = validate_control_config(input);
    auto old_base = impl_->config, new_base = config;
    old_base.clear_shards(); new_base.clear_shards();
    for (auto* base : {&old_base, &new_base}) {
        base->clear_gc_chunks_per_round(); base->clear_fsm_byte_limit(); base->clear_proposal_byte_limit(); base->clear_checkpoint_interval_ms();
    }
    if (old_base.SerializeAsString() != new_base.SerializeAsString()) throw std::invalid_argument("FHA storage/runtime identity cannot change online");
    for (const auto& old : impl_->config.shards()) {
        const control::ShardConfig* next = nullptr;
        for (const auto& candidate : config.shards()) if (candidate.id() == old.id()) next = &candidate;
        if (!next) {
            // Elastic Pool Merge retires the merged right shard online; its worker is stopped below.
            if (old.has_pool_id()) continue;
            throw std::invalid_argument("metadata shards cannot be deleted online");
        }
        auto before = old, after = *next; before.clear_provisioning(); after.clear_provisioning();
        if (before.SerializeAsString() != after.SerializeAsString() || (!old.provisioning() && next->provisioning()))
            throw std::invalid_argument("metadata shard identity cannot change online");
    }
    std::map<std::uint32_t, std::unique_ptr<Impl::Worker>> added;
    for (auto id : local) {
        const control::ShardConfig* spec = nullptr;
        for (const auto& s : config.shards()) if (s.id() == id) { spec = &s; break; }
        if (!spec) throw std::invalid_argument("unknown local metadata shard");
        if (!impl_->workers.contains(id) && !added.contains(id)) added.emplace(id, std::make_unique<Impl::Worker>(*impl_, config, *spec, impl_->store));
    }
    impl_->workers.merge(added);
    for (auto it = impl_->workers.begin(); it != impl_->workers.end();) {
        if (std::find(local.begin(), local.end(), it->first) == local.end()) it = impl_->workers.erase(it);
        else {
            for (const auto& spec : config.shards()) if (spec.id() == it->first) it->second->provisioning.store(spec.provisioning());
            ++it;
        }
    }
    const bool runtime_changed = impl_->config.fsm_byte_limit() != config.fsm_byte_limit() ||
        impl_->config.proposal_byte_limit() != config.proposal_byte_limit() ||
        impl_->config.checkpoint_interval_ms() != config.checkpoint_interval_ms() ||
        impl_->config.gc_chunks_per_round() != config.gc_chunks_per_round();
    if (runtime_changed) for (auto id : local) {
        Impl::Job job(Impl::Operation::ConfigureRuntime); job.runtime_config = &config;
        impl_->execute_on_owner(id, job, [](const Impl::Job& completed) {
            if (completed.error != wire::OK) throw std::runtime_error(completed.message.data());
        });
    }
    impl_->config.Swap(&config);
}

void ShardService::Bootstrap(google::protobuf::RpcController* controller, const control::ShardRequest* request,
                              control::StatusResponse* response, google::protobuf::Closure* done) {
    complete(controller, done, response, [&] {
        Impl::Job job(Impl::Operation::Bootstrap);
        impl_->execute(request->shard_id(), job, response->mutable_status(), [&](const Impl::Job& completed) {
            impl_->copy_status(request->shard_id(), *completed.status, *completed.diagnostics, response->mutable_shard());
        });
    });
}

void ShardService::Campaign(google::protobuf::RpcController* controller, const control::ShardRequest* request,
                             control::CampaignResponse* response, google::protobuf::Closure* done) {
    complete(controller, done, response, [&] {
        Impl::Job job(Impl::Operation::Campaign);
        impl_->execute(request->shard_id(), job, response->mutable_status(), [&](const Impl::Job& completed) {
            impl_->copy_status(request->shard_id(), *completed.status, *completed.diagnostics, response->mutable_shard());
            const auto& source = completed.campaign->recovery;
            auto* target = response->mutable_recovery();
            target->set_has_checkpoint(source.has_checkpoint); target->set_checkpoint_lsn(source.checkpoint_lsn);
            target->set_checkpoint_bytes(source.checkpoint_bytes()); target->set_last_lsn(source.last_lsn);
            std::uint64_t diagnostic_bytes = source.checkpoint_bytes();
            for (const auto& entry : source.entries) diagnostic_bytes += entry.data.size() + 32;
            const bool omitted = completed.status->fsm_enabled && (source.checkpoint_source || diagnostic_bytes > max_chunk_bytes);
            target->set_payload_omitted(omitted);
            if (!omitted) {
                target->set_checkpoint_data(source.checkpoint_data);
                for (const auto& entry : source.entries) { auto* item = target->add_entries(); item->set_lsn(entry.lsn); item->set_data(entry.data); }
            }
        });
    });
}
void ShardService::ChangeMember(google::protobuf::RpcController* controller, const control::ChangeMemberRequest* request,
                               control::StatusResponse* response, google::protobuf::Closure* done) {
    complete(controller, done, response, [&] {
        Impl::Job job(Impl::Operation::ChangeMember); job.membership = request;
        impl_->execute(request->shard_id(), job, response->mutable_status(), [&](const Impl::Job& completed) {
            impl_->copy_status(request->shard_id(), *completed.status, *completed.diagnostics, response->mutable_shard());
        });
    });
}

void ShardService::StepDown(google::protobuf::RpcController* controller, const control::ShardRequest* request,
                             control::StatusResponse* response, google::protobuf::Closure* done) {
    complete(controller, done, response, [&] {
        Impl::Job job(Impl::Operation::StepDown);
        impl_->execute(request->shard_id(), job, response->mutable_status(), [&](const Impl::Job& completed) {
            impl_->copy_status(request->shard_id(), *completed.status, *completed.diagnostics, response->mutable_shard());
        });
    });
}
void ShardService::TransferLeader(google::protobuf::RpcController* controller, const control::TransferLeaderRequest* request,
                                 control::StatusResponse* response, google::protobuf::Closure* done) {
    complete(controller, done, response, [&] {
        Impl::Job job(Impl::Operation::TransferLeader); job.transfer = request;
        impl_->execute(request->shard_id(), job, response->mutable_status(), [&](const Impl::Job& completed) {
            impl_->copy_status(request->shard_id(), *completed.status, *completed.diagnostics, response->mutable_shard());
        });
    });
}
void ShardService::Status(google::protobuf::RpcController* controller, const control::ShardRequest* request,
                           control::StatusResponse* response, google::protobuf::Closure* done) {
    if (done) { StatusAsync(controller, request, response, {done}); return; }
    // Direct synchronous callers use the same asynchronous admission path.
    // Keep this caller-owned closure alive until the producer leaves Run().
    struct Waiter final : google::protobuf::Closure {
        std::mutex mutex;
        bthread::CountdownEvent completed{1};
        void Run() override { std::lock_guard lock(mutex); completed.signal(); }
        void wait() { completed.wait(); std::lock_guard lock(mutex); }
    } waiter;
    StatusAsync(controller, request, response, {&waiter});
    waiter.wait();
}
void ShardService::StatusAsync(google::protobuf::RpcController* controller, const control::ShardRequest* request,
                              control::StatusResponse* response, rpc::Completion completion) {
    bool accepted = false;
    complete(controller, nullptr, response, [&] {
        // Read-only diagnostics must not fence a background Snapshot or the
        // business requests queued behind this periodic FMaster probe.
        impl_->submit_data(request->shard_id(), Impl::Operation::Status, response, completion, {});
        accepted = true;
    });
    if (!accepted) completion.run();
}
void ShardService::RecoveryStatus(google::protobuf::RpcController* controller, const control::ShardRequest* request,
                                 control::RecoveryStatusResponse* response, google::protobuf::Closure* done) {
    complete(controller, done, response, [&] {
        if (impl_->authorized && !impl_->authorized()) throw Unavailable("FMeta configuration expired");
        const auto found = impl_->workers.find(request->shard_id());
        if (found == impl_->workers.end()) throw NotFound("FHA shard is not configured on this node");
        fha::RecoveryProgress progress;
        { std::lock_guard lock(found->second->mutex); progress = found->second->recovery_progress; }
        response->mutable_status()->set_code(wire::OK); response->set_shard_id(request->shard_id());
        response->set_phase(static_cast<control::RecoveryPhase>(progress.phase)); response->set_attempts(progress.attempts);
        response->set_checkpoint_bytes(progress.checkpoint_bytes); response->set_checkpoint_processed_bytes(progress.checkpoint_processed);
        response->set_replayed_entries(progress.replayed_entries); response->set_applied_lsn(progress.applied_lsn);
        response->set_target_lsn(progress.target_lsn); response->set_last_error(progress.last_error.data());
        if (progress.phase != fha::RecoveryPhase::Idle) {
            const auto now = static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::milliseconds>(fha::LeaseClock::system().now()).count());
            const auto end = progress.phase == fha::RecoveryPhase::Complete || progress.phase == fha::RecoveryPhase::Failed ? progress.updated_ms : now;
            response->set_elapsed_ms(end >= progress.started_ms ? end - progress.started_ms : 0);
            response->set_idle_ms(now >= progress.updated_ms ? now - progress.updated_ms : 0);
        }
    });
}
void ShardService::CollectGarbage(google::protobuf::RpcController* controller, const control::GarbageCollectRequest* request,
                                 control::GarbageCollectResponse* response, google::protobuf::Closure* done) {
    complete(controller, done, response, [&] {
        if (!request->budget() || request->budget() > 1024) throw std::invalid_argument("GC budget must be 1..1024");
        Impl::Job job(Impl::Operation::CollectGarbage); job.expected_revision = request->budget();
        impl_->execute(request->shard_id(), job, response->mutable_status(), [&](const Impl::Job& completed) {
            response->set_retired_chunks(completed.lsn);
            impl_->copy_status(request->shard_id(), *completed.status, *completed.diagnostics, response->mutable_shard());
        });
    });
}

void ShardService::Propose(google::protobuf::RpcController* controller, const control::ProposeRequest* request,
                            control::DataResponse* response, google::protobuf::Closure* done) {
    if (done) { ProposeAsync(controller, request, response, {done}); return; }
    complete(controller, done, response, [&] {
        if (impl_->role == ServiceRole::Topology) throw Conflict("FMaster accepts topology resource mutations only");
        if (std::string_view(request->key()).starts_with("fmaster/") || std::string_view(request->key()).starts_with("fuser/") ||
            std::string_view(request->key()).starts_with("fgroup/") || std::string_view(request->key()).starts_with("fcoord/")) {
            throw std::invalid_argument("catalog, user KV groups and coordination keys require their typed FMeta APIs");
        }
        if (request->key().size() > max_chunk_bytes || request->value().size() > max_chunk_bytes - request->key().size()) {
            throw std::invalid_argument("KV payload exceeds 8 MiB");
        }
        // Both spans borrow the RPC request. Encoding and all FSM allocations
        // happen on the shard owner; the caller only copies the resulting LSN.
        Impl::Job job(Impl::Operation::Propose, request->key(), request->value());
        impl_->execute(request->shard_id(), job, response->mutable_status(), [&](const Impl::Job& completed) {
            response->set_lsn(completed.lsn);
        });
    });
}
void ShardService::ProposeAsync(google::protobuf::RpcController* controller, const control::ProposeRequest* request,
                            control::DataResponse* response, rpc::Completion completion) {
    bool accepted = false;
    complete(controller, nullptr, response, [&] {
        if (impl_->role == ServiceRole::Topology) throw Conflict("FMaster accepts topology resource mutations only");
        if (std::string_view(request->key()).starts_with("fmaster/") || std::string_view(request->key()).starts_with("fuser/") ||
            std::string_view(request->key()).starts_with("fgroup/") || std::string_view(request->key()).starts_with("fcoord/")) {
            throw std::invalid_argument("catalog, user KV groups and coordination keys require their typed FMeta APIs");
        }
        if (request->key().size() > max_chunk_bytes || request->value().size() > max_chunk_bytes - request->key().size()) {
            throw std::invalid_argument("KV payload exceeds 8 MiB");
        }
        // Both spans borrow the RPC request. Encoding and all FSM allocations
        // happen on the shard owner; the caller only copies the resulting LSN.
        impl_->submit_data(request->shard_id(), Impl::Operation::Propose, response, completion, request->key(), request->value());
        accepted = true;
    });
    if (!accepted) completion.run();
}
void ShardService::LocalGet(google::protobuf::RpcController* controller, const control::LocalGetRequest* request,
                             control::LocalGetResponse* response, google::protobuf::Closure* done) {
    if (done) { LocalGetAsync(controller, request, response, {done}); return; }
    complete(controller, done, response, [&] {
        if (request->key().size() > max_chunk_bytes) throw std::invalid_argument("KV key exceeds 8 MiB");
        Impl::Job job(Impl::Operation::LocalGet, request->key());
        impl_->execute(request->shard_id(), job, response->mutable_status(), [&](const Impl::Job& completed) {
            response->set_found(completed.result_value != nullptr);
            if (completed.result_value) response->set_value(*completed.result_value);
            response->set_last_applied(completed.lsn);
        });
    });
}
void ShardService::LocalGetAsync(google::protobuf::RpcController* controller, const control::LocalGetRequest* request,
                             control::LocalGetResponse* response, rpc::Completion completion) {
    bool accepted = false;
    complete(controller, nullptr, response, [&] {
        if (request->key().size() > max_chunk_bytes) throw std::invalid_argument("KV key exceeds 8 MiB");
        impl_->submit_data(request->shard_id(), Impl::Operation::LocalGet, response, completion, request->key());
        accepted = true;
    });
    if (!accepted) completion.run();
}
void ShardService::Snapshot(google::protobuf::RpcController* controller, const control::ShardRequest* request,
                             control::DataResponse* response, google::protobuf::Closure* done) {
    complete(controller, done, response, [&] {
        Impl::Job job(Impl::Operation::Snapshot);
        impl_->execute(request->shard_id(), job, response->mutable_status(), [&](const Impl::Job& completed) {
            response->set_lsn(completed.lsn);
        });
    });
}
void ShardService::ScanRaw(google::protobuf::RpcController* controller, const control::ScanRawRequest* request,
                           control::ScanRawResponse* response, google::protobuf::Closure* done) {
    complete(controller, done, response, [&] {
        Impl::Job job(Impl::Operation::ScanRaw);
        job.blob_request = request;
        impl_->execute(request->shard_id(), job, response->mutable_status(), [&](const Impl::Job& completed) {
            if (completed.blob_response) {
                const auto& src = *static_cast<const control::ScanRawResponse*>(completed.blob_response);
                *response->mutable_entries() = src.entries();
                response->set_has_more(src.has_more());
                response->set_last_applied(src.last_applied());
            }
        });
    });
}
void ShardService::MigrateBatch(google::protobuf::RpcController* controller, const control::MigrateBatchRequest* request,
                                control::MigrateBatchResponse* response, google::protobuf::Closure* done) {
    complete(controller, done, response, [&] {
        Impl::Job job(Impl::Operation::MigrateBatch);
        job.blob_request = request;
        impl_->execute(request->shard_id(), job, response->mutable_status(), [&](const Impl::Job& completed) {
            response->set_lsn(completed.lsn);
        });
    });
}
void ShardService::Append(google::protobuf::RpcController* controller, const control::DataRequest* request,
                           control::DataResponse* response, google::protobuf::Closure* done) {
    if (done) { AppendAsync(controller, request, response, {done}); return; }
    complete(controller, done, response, [&] {
        if (request->data().size() > max_chunk_bytes) throw std::invalid_argument("metadata payload exceeds 8 MiB");
        Impl::Job job(Impl::Operation::Append, request->data());
        impl_->execute(request->shard_id(), job, response->mutable_status(), [&](const Impl::Job& completed) { response->set_lsn(completed.lsn); });
    });
}
void ShardService::AppendAsync(google::protobuf::RpcController* controller, const control::DataRequest* request,
                           control::DataResponse* response, rpc::Completion completion) {
    bool accepted = false;
    complete(controller, nullptr, response, [&] {
        if (request->data().size() > max_chunk_bytes) throw std::invalid_argument("metadata payload exceeds 8 MiB");
        impl_->submit_data(request->shard_id(), Impl::Operation::Append, response, completion, request->data());
        accepted = true;
    });
    if (!accepted) completion.run();
}
void ShardService::Checkpoint(google::protobuf::RpcController* controller, const control::DataRequest* request,
                               control::DataResponse* response, google::protobuf::Closure* done) {
    complete(controller, done, response, [&] {
        if (request->data().size() > max_chunk_bytes) throw std::invalid_argument("checkpoint payload exceeds 8 MiB");
        Impl::Job job(Impl::Operation::Checkpoint, request->data());
        impl_->execute(request->shard_id(), job, response->mutable_status(), [&](const Impl::Job& completed) { response->set_lsn(completed.lsn); });
    });
}
void ShardService::RouteBlob(google::protobuf::RpcController* controller, const control::RouteBlobRequest* request,
                              control::RouteBlobResponse* response, google::protobuf::Closure* done) {
    complete(controller, done, response, [&] {
        if (!ChunkId::valid_sequence(request->seq_id())) throw std::invalid_argument("invalid Blob sequence");
        if (impl_->config.routing_version() == 2) {
            const auto id = meta::sequence_shard(request->seq_id());
            if (std::none_of(impl_->config.shards().begin(), impl_->config.shards().end(), [&](const auto& shard) { return shard.id() == id; })) throw NotFound("Shard not found");
            response->mutable_status(); response->set_seq_id(request->seq_id()); response->set_shard_id(id); return;
        }
        const auto bucket = static_cast<std::uint32_t>(hash_chunk_index(request->seq_id()) % impl_->config.bucket_count());
        const auto found = std::upper_bound(impl_->ranges.begin(), impl_->ranges.end(), bucket,
            [](std::uint32_t value, const auto& range) { return value < range.begin; });
        if (found == impl_->ranges.begin()) throw NotFound("Blob bucket is not configured");
        const auto& range = *std::prev(found);
        if (bucket >= range.end) throw NotFound("Blob bucket is not configured");
        response->mutable_status(); response->set_seq_id(request->seq_id());
        response->set_bucket(bucket); response->set_shard_id(range.shard);
    });
}

void ShardService::create_blob(const master_wire::CreateBlobRequest& request, master_wire::CreateBlobResponse& response) {
    const auto target = impl_->config.routing_version() == 2 ? impl_->route_named(request.space(), request.pool(), request.blob_name()) :
        impl_->select_blob_shard(request.has_shard_id() ? std::optional(request.shard_id()) : std::nullopt, request.request_id());
    Impl::Job job(Impl::Operation::CreateBlob); job.blob_request = &request;
    impl_->execute_blob(target, job, response);
}
void ShardService::create_blob_async(const master_wire::CreateBlobRequest& request, master_wire::CreateBlobResponse& response, rpc::Completion completion) {
    try {

    const auto target = impl_->config.routing_version() == 2 ? impl_->route_named(request.space(), request.pool(), request.blob_name()) :
        impl_->select_blob_shard(request.has_shard_id() ? std::optional(request.shard_id()) : std::nullopt, request.request_id());
        impl_->submit_blob(target, Impl::Operation::CreateBlob, request, response, completion);
        return;
    } catch (const master::Error& error) { response.mutable_status()->set_code(error.code()); response.mutable_status()->set_message(error.what()); }
      catch (const std::invalid_argument& error) { response.mutable_status()->set_code(master_wire::INVALID_ARGUMENT); response.mutable_status()->set_message(error.what()); }
      catch (const ResourceExhausted& error) { response.mutable_status()->set_code(master_wire::RESOURCE_EXHAUSTED); response.mutable_status()->set_message(error.what()); }
      catch (const std::exception& error) { response.mutable_status()->set_code(master_wire::STORAGE_ERROR); response.mutable_status()->set_message(error.what()); }
    completion.run();
}
void ShardService::allocate_blobs(const master_wire::AllocateBlobsRequest& request, master_wire::AllocateBlobsResponse& response) {
    if (impl_->config.routing_version() == 2) throw master::Error(master_wire::INVALID_ARGUMENT, "use CreateBlob with blob_name for named Spaces");
    const auto target = impl_->select_blob_shard(request.has_shard_id() ? std::optional(request.shard_id()) : std::nullopt,
        request.request_id());
    Impl::Job job(Impl::Operation::AllocateBlobs); job.blob_request = &request;
    impl_->execute_blob(target, job, response);
}
void ShardService::allocate_blobs_async(const master_wire::AllocateBlobsRequest& request, master_wire::AllocateBlobsResponse& response, rpc::Completion completion) {
    try {

    if (impl_->config.routing_version() == 2) throw master::Error(master_wire::INVALID_ARGUMENT, "use CreateBlob with blob_name for named Spaces");
    const auto target = impl_->select_blob_shard(request.has_shard_id() ? std::optional(request.shard_id()) : std::nullopt,
        request.request_id());
        impl_->submit_blob(target, Impl::Operation::AllocateBlobs, request, response, completion);
        return;
    } catch (const master::Error& error) { response.mutable_status()->set_code(error.code()); response.mutable_status()->set_message(error.what()); }
      catch (const std::invalid_argument& error) { response.mutable_status()->set_code(master_wire::INVALID_ARGUMENT); response.mutable_status()->set_message(error.what()); }
      catch (const ResourceExhausted& error) { response.mutable_status()->set_code(master_wire::RESOURCE_EXHAUSTED); response.mutable_status()->set_message(error.what()); }
      catch (const std::exception& error) { response.mutable_status()->set_code(master_wire::STORAGE_ERROR); response.mutable_status()->set_message(error.what()); }
    completion.run();
}
void ShardService::allocate_chunks(const master_wire::AllocateChunksRequest& request, master_wire::AllocateChunksResponse& response) {
    const auto target = impl_->route_sequence(request.seq_id());
    Impl::Job job(Impl::Operation::AllocateChunks); job.blob_request = &request;
    impl_->execute_blob(target, job, response);
}
void ShardService::allocate_chunks_async(const master_wire::AllocateChunksRequest& request, master_wire::AllocateChunksResponse& response, rpc::Completion completion) {
    try {

    const auto target = impl_->route_sequence(request.seq_id());
        impl_->submit_blob(target, Impl::Operation::AllocateChunks, request, response, completion);
        return;
    } catch (const master::Error& error) { response.mutable_status()->set_code(error.code()); response.mutable_status()->set_message(error.what()); }
      catch (const std::invalid_argument& error) { response.mutable_status()->set_code(master_wire::INVALID_ARGUMENT); response.mutable_status()->set_message(error.what()); }
      catch (const ResourceExhausted& error) { response.mutable_status()->set_code(master_wire::RESOURCE_EXHAUSTED); response.mutable_status()->set_message(error.what()); }
      catch (const std::exception& error) { response.mutable_status()->set_code(master_wire::STORAGE_ERROR); response.mutable_status()->set_message(error.what()); }
    completion.run();
}
void ShardService::get_blob(const master_wire::GetBlobRequest& request, master_wire::GetBlobResponse& response) {
    const auto target = request.blob_name().empty() ? impl_->route_sequence(request.seq_id()) : impl_->route_named(request.space(), request.pool(), request.blob_name());
    Impl::Job job(Impl::Operation::GetBlob); job.blob_request = &request;
    impl_->execute_blob(target, job, response);
}
void ShardService::get_blob_async(const master_wire::GetBlobRequest& request, master_wire::GetBlobResponse& response, rpc::Completion completion) {
    try {

    const auto target = request.blob_name().empty() ? impl_->route_sequence(request.seq_id()) : impl_->route_named(request.space(), request.pool(), request.blob_name());
        impl_->submit_blob(target, Impl::Operation::GetBlob, request, response, completion);
        return;
    } catch (const master::Error& error) { response.mutable_status()->set_code(error.code()); response.mutable_status()->set_message(error.what()); }
      catch (const std::invalid_argument& error) { response.mutable_status()->set_code(master_wire::INVALID_ARGUMENT); response.mutable_status()->set_message(error.what()); }
      catch (const ResourceExhausted& error) { response.mutable_status()->set_code(master_wire::RESOURCE_EXHAUSTED); response.mutable_status()->set_message(error.what()); }
      catch (const std::exception& error) { response.mutable_status()->set_code(master_wire::STORAGE_ERROR); response.mutable_status()->set_message(error.what()); }
    completion.run();
}
void ShardService::list_blob_chunks(const master_wire::ListBlobChunksRequest& request, master_wire::ListBlobChunksResponse& response) {
    const auto target = impl_->route_sequence(request.seq_id());
    Impl::Job job(Impl::Operation::ListBlobChunks); job.blob_request = &request;
    impl_->execute_blob(target, job, response);
}
void ShardService::list_blob_chunks_async(const master_wire::ListBlobChunksRequest& request, master_wire::ListBlobChunksResponse& response, rpc::Completion completion) {
    try {

    const auto target = impl_->route_sequence(request.seq_id());
        impl_->submit_blob(target, Impl::Operation::ListBlobChunks, request, response, completion);
        return;
    } catch (const master::Error& error) { response.mutable_status()->set_code(error.code()); response.mutable_status()->set_message(error.what()); }
      catch (const std::invalid_argument& error) { response.mutable_status()->set_code(master_wire::INVALID_ARGUMENT); response.mutable_status()->set_message(error.what()); }
      catch (const ResourceExhausted& error) { response.mutable_status()->set_code(master_wire::RESOURCE_EXHAUSTED); response.mutable_status()->set_message(error.what()); }
      catch (const std::exception& error) { response.mutable_status()->set_code(master_wire::STORAGE_ERROR); response.mutable_status()->set_message(error.what()); }
    completion.run();
}
void ShardService::locate_chunk(const master_wire::LocateChunkRequest& request, master_wire::LocateChunkResponse& response) {
    const auto target = impl_->route_sequence(ChunkId::parse(request.chunk_id()).seq_id);
    Impl::Job job(Impl::Operation::LocateChunk); job.blob_request = &request;
    impl_->execute_blob(target, job, response);
}
void ShardService::locate_chunk_async(const master_wire::LocateChunkRequest& request, master_wire::LocateChunkResponse& response, rpc::Completion completion) {
    try {

    const auto target = impl_->route_sequence(ChunkId::parse(request.chunk_id()).seq_id);
        impl_->submit_blob(target, Impl::Operation::LocateChunk, request, response, completion);
        return;
    } catch (const master::Error& error) { response.mutable_status()->set_code(error.code()); response.mutable_status()->set_message(error.what()); }
      catch (const std::invalid_argument& error) { response.mutable_status()->set_code(master_wire::INVALID_ARGUMENT); response.mutable_status()->set_message(error.what()); }
      catch (const ResourceExhausted& error) { response.mutable_status()->set_code(master_wire::RESOURCE_EXHAUSTED); response.mutable_status()->set_message(error.what()); }
      catch (const std::exception& error) { response.mutable_status()->set_code(master_wire::STORAGE_ERROR); response.mutable_status()->set_message(error.what()); }
    completion.run();
}
void ShardService::finalize_chunk(const master_wire::FinalizeChunkRequest& request, master_wire::FinalizeChunkResponse& response) {
    const auto target = impl_->route_sequence(ChunkId::parse(request.chunk_id()).seq_id);
    Impl::Job job(Impl::Operation::FinalizeChunk); job.blob_request = &request;
    impl_->execute_blob(target, job, response);
}
void ShardService::finalize_chunk_async(const master_wire::FinalizeChunkRequest& request, master_wire::FinalizeChunkResponse& response, rpc::Completion completion) {
    try {

    const auto target = impl_->route_sequence(ChunkId::parse(request.chunk_id()).seq_id);
        impl_->submit_blob(target, Impl::Operation::FinalizeChunk, request, response, completion);
        return;
    } catch (const master::Error& error) { response.mutable_status()->set_code(error.code()); response.mutable_status()->set_message(error.what()); }
      catch (const std::invalid_argument& error) { response.mutable_status()->set_code(master_wire::INVALID_ARGUMENT); response.mutable_status()->set_message(error.what()); }
      catch (const ResourceExhausted& error) { response.mutable_status()->set_code(master_wire::RESOURCE_EXHAUSTED); response.mutable_status()->set_message(error.what()); }
      catch (const std::exception& error) { response.mutable_status()->set_code(master_wire::STORAGE_ERROR); response.mutable_status()->set_message(error.what()); }
    completion.run();
}
void ShardService::freeze_blob_chunk(const meta_wire::FreezeBlobChunkRequest& request, meta_wire::FreezeBlobChunkResponse& response) {
    const auto target = impl_->route_sequence(ChunkId::parse(request.chunk_id()).seq_id);
    Impl::Job job(Impl::Operation::FreezeBlobChunk); job.blob_request = &request;
    impl_->execute_blob(target, job, response);
}
void ShardService::freeze_blob_chunk_async(const meta_wire::FreezeBlobChunkRequest& request, meta_wire::FreezeBlobChunkResponse& response, rpc::Completion completion) {
    try {

    const auto target = impl_->route_sequence(ChunkId::parse(request.chunk_id()).seq_id);
        impl_->submit_blob(target, Impl::Operation::FreezeBlobChunk, request, response, completion);
        return;
    } catch (const master::Error& error) { response.mutable_status()->set_code(error.code()); response.mutable_status()->set_message(error.what()); }
      catch (const std::invalid_argument& error) { response.mutable_status()->set_code(master_wire::INVALID_ARGUMENT); response.mutable_status()->set_message(error.what()); }
      catch (const ResourceExhausted& error) { response.mutable_status()->set_code(master_wire::RESOURCE_EXHAUSTED); response.mutable_status()->set_message(error.what()); }
      catch (const std::exception& error) { response.mutable_status()->set_code(master_wire::STORAGE_ERROR); response.mutable_status()->set_message(error.what()); }
    completion.run();
}
void ShardService::delete_blob(const meta_wire::DeleteBlobRequest& request, meta_wire::DeleteBlobResponse& response) {
    const auto target = impl_->route_sequence(request.seq_id());
    Impl::Job job(Impl::Operation::DeleteBlob); job.blob_request = &request;
    impl_->execute_blob(target, job, response);
}
void ShardService::delete_blob_async(const meta_wire::DeleteBlobRequest& request, meta_wire::DeleteBlobResponse& response, rpc::Completion completion) {
    try {

    const auto target = impl_->route_sequence(request.seq_id());
        impl_->submit_blob(target, Impl::Operation::DeleteBlob, request, response, completion);
        return;
    } catch (const master::Error& error) { response.mutable_status()->set_code(error.code()); response.mutable_status()->set_message(error.what()); }
      catch (const std::invalid_argument& error) { response.mutable_status()->set_code(master_wire::INVALID_ARGUMENT); response.mutable_status()->set_message(error.what()); }
      catch (const ResourceExhausted& error) { response.mutable_status()->set_code(master_wire::RESOURCE_EXHAUSTED); response.mutable_status()->set_message(error.what()); }
      catch (const std::exception& error) { response.mutable_status()->set_code(master_wire::STORAGE_ERROR); response.mutable_status()->set_message(error.what()); }
    completion.run();
}
void ShardService::finalize_blob(const meta_wire::DeleteBlobRequest& request, meta_wire::FinalizeBlobResponse& response) {
    const auto target = impl_->route_sequence(request.seq_id());
    Impl::Job job(Impl::Operation::FinalizeBlob); job.blob_request = &request;
    impl_->execute_blob(target, job, response);
}
void ShardService::finalize_blob_async(const meta_wire::DeleteBlobRequest& request, meta_wire::FinalizeBlobResponse& response, rpc::Completion completion) {
    try {

    const auto target = impl_->route_sequence(request.seq_id());
        impl_->submit_blob(target, Impl::Operation::FinalizeBlob, request, response, completion);
        return;
    } catch (const master::Error& error) { response.mutable_status()->set_code(error.code()); response.mutable_status()->set_message(error.what()); }
      catch (const std::invalid_argument& error) { response.mutable_status()->set_code(master_wire::INVALID_ARGUMENT); response.mutable_status()->set_message(error.what()); }
      catch (const ResourceExhausted& error) { response.mutable_status()->set_code(master_wire::RESOURCE_EXHAUSTED); response.mutable_status()->set_message(error.what()); }
      catch (const std::exception& error) { response.mutable_status()->set_code(master_wire::STORAGE_ERROR); response.mutable_status()->set_message(error.what()); }
    completion.run();
}
void ShardService::get_blob_deletion(const meta_wire::DeleteBlobRequest& request, meta_wire::DeleteBlobResponse& response) {
    const auto target = impl_->route_sequence(request.seq_id());
    Impl::Job job(Impl::Operation::GetBlobDeletion); job.blob_request = &request;
    impl_->execute_blob(target, job, response);
}
void ShardService::get_blob_deletion_async(const meta_wire::DeleteBlobRequest& request, meta_wire::DeleteBlobResponse& response, rpc::Completion completion) {
    try {

    const auto target = impl_->route_sequence(request.seq_id());
        impl_->submit_blob(target, Impl::Operation::GetBlobDeletion, request, response, completion);
        return;
    } catch (const master::Error& error) { response.mutable_status()->set_code(error.code()); response.mutable_status()->set_message(error.what()); }
      catch (const std::invalid_argument& error) { response.mutable_status()->set_code(master_wire::INVALID_ARGUMENT); response.mutable_status()->set_message(error.what()); }
      catch (const ResourceExhausted& error) { response.mutable_status()->set_code(master_wire::RESOURCE_EXHAUSTED); response.mutable_status()->set_message(error.what()); }
      catch (const std::exception& error) { response.mutable_status()->set_code(master_wire::STORAGE_ERROR); response.mutable_status()->set_message(error.what()); }
    completion.run();
}
void ShardService::put_kv(const meta_wire::KVPutRequest& request, meta_wire::KVWriteResponse& response) {
    const auto expected = request.has_expected_shard_id() ? std::optional(request.expected_shard_id()) : std::nullopt;
    const auto target = impl_->route_named(request.space(), request.pool(), request.has_route_key()?request.route_key():request.key(), expected);
    Impl::Job job(Impl::Operation::PutKV); job.blob_request = &request; impl_->execute_blob(target, job, response);
}
void ShardService::put_kv_async(const meta_wire::KVPutRequest& request, meta_wire::KVWriteResponse& response, rpc::Completion completion) {
    try {
        const auto expected = request.has_expected_shard_id() ? std::optional(request.expected_shard_id()) : std::nullopt;
        const auto target = impl_->route_named(request.space(), request.pool(), request.has_route_key()?request.route_key():request.key(), expected);
        impl_->submit_blob(target, Impl::Operation::PutKV, request, response, completion);
        return;
    } catch (const master::Error& error) { response.mutable_status()->set_code(error.code()); response.mutable_status()->set_message(error.what()); }
      catch (const std::invalid_argument& error) { response.mutable_status()->set_code(master_wire::INVALID_ARGUMENT); response.mutable_status()->set_message(error.what()); }
      catch (const ResourceExhausted& error) { response.mutable_status()->set_code(master_wire::RESOURCE_EXHAUSTED); response.mutable_status()->set_message(error.what()); }
      catch (const std::exception& error) { response.mutable_status()->set_code(master_wire::STORAGE_ERROR); response.mutable_status()->set_message(error.what()); }
    completion.run();
}
void ShardService::delete_kv(const meta_wire::KVDeleteRequest& request, meta_wire::KVWriteResponse& response) {
    const auto expected = request.has_expected_shard_id() ? std::optional(request.expected_shard_id()) : std::nullopt;
    const auto target = impl_->route_named(request.space(), request.pool(), request.has_route_key()?request.route_key():request.key(), expected);
    Impl::Job job(Impl::Operation::DeleteKV); job.blob_request = &request; impl_->execute_blob(target, job, response);
}
void ShardService::delete_kv_async(const meta_wire::KVDeleteRequest& request, meta_wire::KVWriteResponse& response, rpc::Completion completion) {
    try {
        const auto expected = request.has_expected_shard_id() ? std::optional(request.expected_shard_id()) : std::nullopt;
        const auto target = impl_->route_named(request.space(), request.pool(), request.has_route_key()?request.route_key():request.key(), expected);
        impl_->submit_blob(target, Impl::Operation::DeleteKV, request, response, completion);
        return;
    } catch (const master::Error& error) { response.mutable_status()->set_code(error.code()); response.mutable_status()->set_message(error.what()); }
      catch (const std::invalid_argument& error) { response.mutable_status()->set_code(master_wire::INVALID_ARGUMENT); response.mutable_status()->set_message(error.what()); }
      catch (const ResourceExhausted& error) { response.mutable_status()->set_code(master_wire::RESOURCE_EXHAUSTED); response.mutable_status()->set_message(error.what()); }
      catch (const std::exception& error) { response.mutable_status()->set_code(master_wire::STORAGE_ERROR); response.mutable_status()->set_message(error.what()); }
    completion.run();
}
void ShardService::write_kv(const meta_wire::KVWriteRequest& request, meta_wire::KVWriteResponse& response) {
    if (request.mutations().empty()) throw std::invalid_argument("KV batch is empty");
    const auto expected = request.has_expected_shard_id() ? std::optional(request.expected_shard_id()) : std::nullopt;
    const auto target = impl_->route_named(request.space(), request.pool(), request.has_route_key()?request.route_key():request.mutations(0).key(), expected);
    Impl::Job job(Impl::Operation::WriteKV); job.blob_request = &request; impl_->execute_blob(target, job, response);
}
void ShardService::write_kv_async(const meta_wire::KVWriteRequest& request, meta_wire::KVWriteResponse& response, rpc::Completion completion) {
    try {
        if (request.mutations().empty()) throw std::invalid_argument("KV batch is empty");
        const auto expected = request.has_expected_shard_id() ? std::optional(request.expected_shard_id()) : std::nullopt;
        const auto target = impl_->route_named(request.space(), request.pool(), request.has_route_key()?request.route_key():request.mutations(0).key(), expected);
        impl_->submit_blob(target, Impl::Operation::WriteKV, request, response, completion);
        return;
    } catch (const master::Error& error) { response.mutable_status()->set_code(error.code()); response.mutable_status()->set_message(error.what()); }
      catch (const std::invalid_argument& error) { response.mutable_status()->set_code(master_wire::INVALID_ARGUMENT); response.mutable_status()->set_message(error.what()); }
      catch (const ResourceExhausted& error) { response.mutable_status()->set_code(master_wire::RESOURCE_EXHAUSTED); response.mutable_status()->set_message(error.what()); }
      catch (const std::exception& error) { response.mutable_status()->set_code(master_wire::STORAGE_ERROR); response.mutable_status()->set_message(error.what()); }
    completion.run();
}
void ShardService::conditional_write_kv(const meta_wire::ConditionalWriteKVRequest& request, meta_wire::ConditionalWriteKVResponse& response) {
    if (request.compares().empty()) throw std::invalid_argument("KV batch is empty");
    const auto expected = request.has_expected_shard_id() ? std::optional(request.expected_shard_id()) : std::nullopt;
    const auto target = impl_->route_named(request.space(), request.pool(), request.has_route_key()?request.route_key():request.compares(0).key(), expected);
    Impl::Job job(Impl::Operation::ConditionalWriteKV); job.blob_request = &request; impl_->execute_blob(target, job, response);
}
void ShardService::conditional_write_kv_async(const meta_wire::ConditionalWriteKVRequest& request, meta_wire::ConditionalWriteKVResponse& response, rpc::Completion completion) {
    try {
        if (request.compares().empty()) throw std::invalid_argument("KV batch is empty");
        const auto expected = request.has_expected_shard_id() ? std::optional(request.expected_shard_id()) : std::nullopt;
        const auto target = impl_->route_named(request.space(), request.pool(), request.has_route_key()?request.route_key():request.compares(0).key(), expected);
        impl_->submit_blob(target, Impl::Operation::ConditionalWriteKV, request, response, completion);
        return;
    } catch (const master::Error& error) { response.mutable_status()->set_code(error.code()); response.mutable_status()->set_message(error.what()); }
      catch (const std::invalid_argument& error) { response.mutable_status()->set_code(master_wire::INVALID_ARGUMENT); response.mutable_status()->set_message(error.what()); }
      catch (const ResourceExhausted& error) { response.mutable_status()->set_code(master_wire::RESOURCE_EXHAUSTED); response.mutable_status()->set_message(error.what()); }
      catch (const std::exception& error) { response.mutable_status()->set_code(master_wire::STORAGE_ERROR); response.mutable_status()->set_message(error.what()); }
    completion.run();
}
void ShardService::get_kv(const meta_wire::KVGetRequest& request, meta_wire::KVGetResponse& response) {
    const auto expected = request.has_expected_shard_id() ? std::optional(request.expected_shard_id()) : std::nullopt;
    const auto target = impl_->route_named(request.space(), request.pool(), request.has_route_key()?request.route_key():request.key(), expected);
    Impl::Job job(Impl::Operation::GetKV); job.blob_request = &request; impl_->execute_blob(target, job, response);
}
void ShardService::get_kv_async(const meta_wire::KVGetRequest& request, meta_wire::KVGetResponse& response, rpc::Completion completion) {
    try {
        const auto expected = request.has_expected_shard_id() ? std::optional(request.expected_shard_id()) : std::nullopt;
        const auto target = impl_->route_named(request.space(), request.pool(), request.has_route_key()?request.route_key():request.key(), expected);
        impl_->submit_blob(target, Impl::Operation::GetKV, request, response, completion);
        return;
    } catch (const master::Error& error) { response.mutable_status()->set_code(error.code()); response.mutable_status()->set_message(error.what()); }
      catch (const std::invalid_argument& error) { response.mutable_status()->set_code(master_wire::INVALID_ARGUMENT); response.mutable_status()->set_message(error.what()); }
      catch (const ResourceExhausted& error) { response.mutable_status()->set_code(master_wire::RESOURCE_EXHAUSTED); response.mutable_status()->set_message(error.what()); }
      catch (const std::exception& error) { response.mutable_status()->set_code(master_wire::STORAGE_ERROR); response.mutable_status()->set_message(error.what()); }
    completion.run();
}
void ShardService::scan_kv(const meta_wire::KVScanRequest& request, meta_wire::KVScanResponse& response) {
    const auto target = request.shard_id();
    Impl::Job job(Impl::Operation::ScanKV); job.blob_request = &request; impl_->execute_blob(target, job, response);
}
void ShardService::scan_kv_async(const meta_wire::KVScanRequest& request, meta_wire::KVScanResponse& response, rpc::Completion completion) {
    try {

    const auto target = request.shard_id();
        impl_->submit_blob(target, Impl::Operation::ScanKV, request, response, completion);
        return;
    } catch (const master::Error& error) { response.mutable_status()->set_code(error.code()); response.mutable_status()->set_message(error.what()); }
      catch (const std::invalid_argument& error) { response.mutable_status()->set_code(master_wire::INVALID_ARGUMENT); response.mutable_status()->set_message(error.what()); }
      catch (const ResourceExhausted& error) { response.mutable_status()->set_code(master_wire::RESOURCE_EXHAUSTED); response.mutable_status()->set_message(error.what()); }
      catch (const std::exception& error) { response.mutable_status()->set_code(master_wire::STORAGE_ERROR); response.mutable_status()->set_message(error.what()); }
    completion.run();
}
void ShardService::watch(const meta_wire::WatchRequest& request, meta_wire::WatchResponse& response) {
    const auto target = request.shard_id();
    Impl::Job job(Impl::Operation::Watch); job.blob_request = &request; impl_->execute_blob(target, job, response);
}
void ShardService::watch_async(const meta_wire::WatchRequest& request, meta_wire::WatchResponse& response, rpc::Completion completion) {
    try {

    const auto target = request.shard_id();
        impl_->submit_blob(target, Impl::Operation::Watch, request, response, completion);
        return;
    } catch (const master::Error& error) { response.mutable_status()->set_code(error.code()); response.mutable_status()->set_message(error.what()); }
      catch (const std::invalid_argument& error) { response.mutable_status()->set_code(master_wire::INVALID_ARGUMENT); response.mutable_status()->set_message(error.what()); }
      catch (const ResourceExhausted& error) { response.mutable_status()->set_code(master_wire::RESOURCE_EXHAUSTED); response.mutable_status()->set_message(error.what()); }
      catch (const std::exception& error) { response.mutable_status()->set_code(master_wire::STORAGE_ERROR); response.mutable_status()->set_message(error.what()); }
    completion.run();
}
void ShardService::grant_lease(const meta_wire::GrantLeaseRequest& request, meta_wire::LeaseResponse& response) {
    const auto target = request.shard_id();
    Impl::Job job(Impl::Operation::GrantLease); job.blob_request = &request; impl_->execute_blob(target, job, response);
}
void ShardService::grant_lease_async(const meta_wire::GrantLeaseRequest& request, meta_wire::LeaseResponse& response, rpc::Completion completion) {
    try {

    const auto target = request.shard_id();
        impl_->submit_blob(target, Impl::Operation::GrantLease, request, response, completion);
        return;
    } catch (const master::Error& error) { response.mutable_status()->set_code(error.code()); response.mutable_status()->set_message(error.what()); }
      catch (const std::invalid_argument& error) { response.mutable_status()->set_code(master_wire::INVALID_ARGUMENT); response.mutable_status()->set_message(error.what()); }
      catch (const ResourceExhausted& error) { response.mutable_status()->set_code(master_wire::RESOURCE_EXHAUSTED); response.mutable_status()->set_message(error.what()); }
      catch (const std::exception& error) { response.mutable_status()->set_code(master_wire::STORAGE_ERROR); response.mutable_status()->set_message(error.what()); }
    completion.run();
}
void ShardService::keep_alive(const meta_wire::LeaseRequest& request, meta_wire::LeaseResponse& response) {
    const auto target = request.shard_id();
    Impl::Job job(Impl::Operation::KeepAlive); job.blob_request = &request; impl_->execute_blob(target, job, response);
}
void ShardService::keep_alive_async(const meta_wire::LeaseRequest& request, meta_wire::LeaseResponse& response, rpc::Completion completion) {
    try {

    const auto target = request.shard_id();
        impl_->submit_blob(target, Impl::Operation::KeepAlive, request, response, completion);
        return;
    } catch (const master::Error& error) { response.mutable_status()->set_code(error.code()); response.mutable_status()->set_message(error.what()); }
      catch (const std::invalid_argument& error) { response.mutable_status()->set_code(master_wire::INVALID_ARGUMENT); response.mutable_status()->set_message(error.what()); }
      catch (const ResourceExhausted& error) { response.mutable_status()->set_code(master_wire::RESOURCE_EXHAUSTED); response.mutable_status()->set_message(error.what()); }
      catch (const std::exception& error) { response.mutable_status()->set_code(master_wire::STORAGE_ERROR); response.mutable_status()->set_message(error.what()); }
    completion.run();
}
void ShardService::revoke_lease(const meta_wire::LeaseRequest& request, meta_wire::LeaseResponse& response) {
    const auto target = request.shard_id();
    Impl::Job job(Impl::Operation::RevokeLease); job.blob_request = &request; impl_->execute_blob(target, job, response);
}
void ShardService::revoke_lease_async(const meta_wire::LeaseRequest& request, meta_wire::LeaseResponse& response, rpc::Completion completion) {
    try {

    const auto target = request.shard_id();
        impl_->submit_blob(target, Impl::Operation::RevokeLease, request, response, completion);
        return;
    } catch (const master::Error& error) { response.mutable_status()->set_code(error.code()); response.mutable_status()->set_message(error.what()); }
      catch (const std::invalid_argument& error) { response.mutable_status()->set_code(master_wire::INVALID_ARGUMENT); response.mutable_status()->set_message(error.what()); }
      catch (const ResourceExhausted& error) { response.mutable_status()->set_code(master_wire::RESOURCE_EXHAUSTED); response.mutable_status()->set_message(error.what()); }
      catch (const std::exception& error) { response.mutable_status()->set_code(master_wire::STORAGE_ERROR); response.mutable_status()->set_message(error.what()); }
    completion.run();
}
void ShardService::begin_notify(const meta_wire::BeginNotifyRequest& request, meta_wire::NotifyResponse& response) {
    const auto target = request.shard_id();
    Impl::Job job(Impl::Operation::BeginNotify); job.blob_request = &request; impl_->execute_blob(target, job, response);
}
void ShardService::begin_notify_async(const meta_wire::BeginNotifyRequest& request, meta_wire::NotifyResponse& response, rpc::Completion completion) {
    try {

    const auto target = request.shard_id();
        impl_->submit_blob(target, Impl::Operation::BeginNotify, request, response, completion);
        return;
    } catch (const master::Error& error) { response.mutable_status()->set_code(error.code()); response.mutable_status()->set_message(error.what()); }
      catch (const std::invalid_argument& error) { response.mutable_status()->set_code(master_wire::INVALID_ARGUMENT); response.mutable_status()->set_message(error.what()); }
      catch (const ResourceExhausted& error) { response.mutable_status()->set_code(master_wire::RESOURCE_EXHAUSTED); response.mutable_status()->set_message(error.what()); }
      catch (const std::exception& error) { response.mutable_status()->set_code(master_wire::STORAGE_ERROR); response.mutable_status()->set_message(error.what()); }
    completion.run();
}
void ShardService::ack_notify(const meta_wire::AckNotifyRequest& request, meta_wire::NotifyResponse& response) {
    const auto target = request.shard_id();
    Impl::Job job(Impl::Operation::AckNotify); job.blob_request = &request; impl_->execute_blob(target, job, response);
}
void ShardService::ack_notify_async(const meta_wire::AckNotifyRequest& request, meta_wire::NotifyResponse& response, rpc::Completion completion) {
    try {

    const auto target = request.shard_id();
        impl_->submit_blob(target, Impl::Operation::AckNotify, request, response, completion);
        return;
    } catch (const master::Error& error) { response.mutable_status()->set_code(error.code()); response.mutable_status()->set_message(error.what()); }
      catch (const std::invalid_argument& error) { response.mutable_status()->set_code(master_wire::INVALID_ARGUMENT); response.mutable_status()->set_message(error.what()); }
      catch (const ResourceExhausted& error) { response.mutable_status()->set_code(master_wire::RESOURCE_EXHAUSTED); response.mutable_status()->set_message(error.what()); }
      catch (const std::exception& error) { response.mutable_status()->set_code(master_wire::STORAGE_ERROR); response.mutable_status()->set_message(error.what()); }
    completion.run();
}
void ShardService::get_notify(const meta_wire::GetNotifyRequest& request, meta_wire::NotifyResponse& response) {
    const auto target = request.shard_id();
    Impl::Job job(Impl::Operation::GetNotify); job.blob_request = &request; impl_->execute_blob(target, job, response);
}
void ShardService::get_notify_async(const meta_wire::GetNotifyRequest& request, meta_wire::NotifyResponse& response, rpc::Completion completion) {
    try {

    const auto target = request.shard_id();
        impl_->submit_blob(target, Impl::Operation::GetNotify, request, response, completion);
        return;
    } catch (const master::Error& error) { response.mutable_status()->set_code(error.code()); response.mutable_status()->set_message(error.what()); }
      catch (const std::invalid_argument& error) { response.mutable_status()->set_code(master_wire::INVALID_ARGUMENT); response.mutable_status()->set_message(error.what()); }
      catch (const ResourceExhausted& error) { response.mutable_status()->set_code(master_wire::RESOURCE_EXHAUSTED); response.mutable_status()->set_message(error.what()); }
      catch (const std::exception& error) { response.mutable_status()->set_code(master_wire::STORAGE_ERROR); response.mutable_status()->set_message(error.what()); }
    completion.run();
}
} // namespace chunkstore
