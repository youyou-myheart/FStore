#include "common/admin_http.hpp"
#include "common/topology/fmaster_store.hpp"
#include "fmaster/fmaster_monitor.hpp"
#include "fmaster/fmaster_recovery.hpp"
#include "fmaster/fmaster_shard_scheduler.hpp"
#include "shard/shard_service.hpp"
#include "fmaster/fconfig_sync.hpp"

#include <brpc/closure_guard.h>
#include <brpc/server.h>

#include <charconv>
#include <iostream>
#include <map>
#include <set>
#include <sstream>

namespace {
namespace master = chunkstore::master;
namespace wire = fstore::master::v1;

template<class Response, class Operation>
void complete(google::protobuf::Closure* done, Response* response, Operation operation) {
    brpc::ClosureGuard guard(done);
    try {
        operation();
        response->mutable_status()->set_code(wire::OK);
    } catch (const master::Error& error) {
        response->mutable_status()->set_code(error.code());
        response->mutable_status()->set_message(error.what());
    } catch (const std::invalid_argument& error) {
        response->mutable_status()->set_code(wire::INVALID_ARGUMENT);
        response->mutable_status()->set_message(error.what());
    } catch (const std::exception& error) {
        response->mutable_status()->set_code(wire::STORAGE_ERROR);
        response->mutable_status()->set_message(error.what());
    }
}

class Service final : public wire::FMasterService {
public:
    Service(master::Store& store, master::Monitor& monitor, chunkstore::ShardService* fha, bool legacy)
        : store_(store), monitor_(monitor), fha_(fha), legacy_(legacy) {}

#define RESOURCE_RPC(Method, method) \
    void Method(google::protobuf::RpcController*, const wire::Method##Request* request, wire::MutationResponse* response, google::protobuf::Closure* done) override { \
        complete(done, response, [&] { response->set_revision(store_.method(*request)); }); \
    }
    RESOURCE_RPC(SetShardScheduling, set_shard_scheduling)
    RESOURCE_RPC(SetMeta, set_meta)
    RESOURCE_RPC(RemoveMeta, remove_meta)
    RESOURCE_RPC(SetShardHosts, set_shard_hosts)
    RESOURCE_RPC(SetMetadataLayout, set_metadata_layout)
#undef RESOURCE_RPC

    void List(google::protobuf::RpcController*, const wire::ListRequest* request,
              wire::ListResponse* response, google::protobuf::Closure* done) override {
        complete(done, response, [&] { store_.list(*response, request->server_id()); });
    }

    void SetServer(google::protobuf::RpcController*, const wire::SetServerRequest* request,
                   wire::MutationResponse* response, google::protobuf::Closure* done) override {
        complete(done, response, [&] {
            response->set_revision(store_.set_server(*request));
        });
    }

    void SetDisk(google::protobuf::RpcController*, const wire::SetDiskRequest* request,
                 wire::MutationResponse* response, google::protobuf::Closure* done) override {
        complete(done, response, [&] {
            response->set_revision(store_.set_disk(*request));
        });
    }

    void SetServerState(google::protobuf::RpcController*, const wire::SetServerStateRequest* request,
                        wire::MutationResponse* response, google::protobuf::Closure* done) override {
        complete(done, response, [&] { response->set_revision(store_.set_server_state(*request)); });
    }

    void SetDiskState(google::protobuf::RpcController*, const wire::SetDiskStateRequest* request,
                      wire::MutationResponse* response, google::protobuf::Closure* done) override {
        complete(done, response, [&] { response->set_revision(store_.set_disk_state(*request)); });
    }

    void RemoveServer(google::protobuf::RpcController*, const wire::RemoveServerRequest* request,
                      wire::MutationResponse* response, google::protobuf::Closure* done) override {
        complete(done, response, [&] {
            response->set_revision(store_.remove_server(*request));
        });
    }

    void RemoveDisk(google::protobuf::RpcController*, const wire::RemoveDiskRequest* request,
                    wire::MutationResponse* response, google::protobuf::Closure* done) override {
        complete(done, response, [&] {
            response->set_revision(store_.remove_disk(*request));
        });
    }

    void ApplyConfig(google::protobuf::RpcController*, const wire::ApplyConfigRequest* request,
                     wire::MutationResponse* response, google::protobuf::Closure* done) override {
        complete(done, response, [&] {
            response->set_revision(store_.apply_config(*request));
        });
    }

    void ValidateConfig(google::protobuf::RpcController*, const wire::ValidateConfigRequest* request,
                        wire::ValidateConfigResponse* response, google::protobuf::Closure* done) override {
        complete(done, response, [&] { store_.validate_config(*request, *response); });
    }

    void ProbeNow(google::protobuf::RpcController*, const wire::ProbeNowRequest* request,
                  wire::ProbeNowResponse* response, google::protobuf::Closure* done) override {
        complete(done, response, [&] {
            response->set_scheduled_servers(monitor_.request_probe(request->server_id()));
        });
    }

    void ListRecoveries(google::protobuf::RpcController*, const wire::ListRecoveriesRequest* request,
                        wire::ListRecoveriesResponse* response, google::protobuf::Closure* done) override {
        complete(done, response, [&] { store_.list_recoveries(*request, *response); });
    }

    void CreateSpace(google::protobuf::RpcController*, const wire::CreateSpaceRequest* request,
                    wire::SpaceResponse* response, google::protobuf::Closure* done) override {
        complete(done, response, [&] { store_.create_space(*request, *response); });
    }

    void ResolveFHA(google::protobuf::RpcController*, const wire::ResolveFHARequest* request,
                    wire::ResolveFHAResponse* response, google::protobuf::Closure* done) override {
        complete(done, response, [&] { store_.resolve_fha(*request, *response); });
    }
    void CreatePool(google::protobuf::RpcController*, const wire::CreatePoolRequest* request,
                    wire::PoolResponse* response, google::protobuf::Closure* done) override {
        complete(done, response, [&] { store_.create_pool(*request, *response); });
    }
    void SplitPoolShard(google::protobuf::RpcController*, const wire::SplitPoolShardRequest* request,
                        wire::SplitPoolShardResponse* response, google::protobuf::Closure* done) override {
        complete(done, response, [&] { master::execute_pool_split(store_, fha_, *request, *response); });
    }
    void MergePoolShards(google::protobuf::RpcController*, const wire::MergePoolShardsRequest* request,
                         wire::MergePoolShardsResponse* response, google::protobuf::Closure* done) override {
        complete(done, response, [&] { master::execute_pool_merge(store_, fha_, *request, *response); });
    }
    void ListPools(google::protobuf::RpcController*, const wire::ListPoolsRequest* request,
                   wire::ListPoolsResponse* response, google::protobuf::Closure* done) override {
        complete(done, response, [&] { store_.list_pools(*request, *response); });
    }
    void BindPGs(google::protobuf::RpcController*, const wire::BindPGsRequest* request,
                 wire::SpaceResponse* response, google::protobuf::Closure* done) override {
        complete(done, response, [&] { store_.bind_pgs(*request, *response); });
    }
    void UnbindPGs(google::protobuf::RpcController*, const wire::BindPGsRequest* request,
                   wire::SpaceResponse* response, google::protobuf::Closure* done) override {
        complete(done, response, [&] { store_.unbind_pgs(*request, *response); });
    }
    void ListPGPool(google::protobuf::RpcController*, const wire::ListPGPoolRequest* request,
                    wire::ListPGPoolResponse* response, google::protobuf::Closure* done) override {
        complete(done, response, [&] { store_.list_pg_pool(*request, *response); });
    }

    void ListSpaces(google::protobuf::RpcController*, const wire::ListSpacesRequest* request,
                    wire::ListSpacesResponse* response, google::protobuf::Closure* done) override {
        complete(done, response, [&] { store_.list_spaces(*request, *response); });
    }

    void ListPGs(google::protobuf::RpcController*, const wire::ListPGsRequest* request,
                    wire::ListPGsResponse* response, google::protobuf::Closure* done) override {
        complete(done, response, [&] { store_.list_pgs(*request, *response); });
    }

    void AllocateBlobs(google::protobuf::RpcController*, const wire::AllocateBlobsRequest* request,
                       wire::AllocateBlobsResponse* response, google::protobuf::Closure* done) override {
        if (fha_ && legacy_) { fha_->allocate_blobs_async(*request, *response, {done}); return; }
        complete(done, response, [&] {
            require_legacy();
            if (fha_) fha_->allocate_blobs(*request, *response);
            else store_.allocate_blobs(*request, *response);
        });
    }

    void CreateBlob(google::protobuf::RpcController*, const wire::CreateBlobRequest* request,
                    wire::CreateBlobResponse* response, google::protobuf::Closure* done) override {
        if (fha_ && legacy_) { fha_->create_blob_async(*request, *response, {done}); return; }
        complete(done, response, [&] {
            require_legacy();
            if (fha_) fha_->create_blob(*request, *response);
            else store_.create_blob(*request, *response);
        });
    }

    void AllocateChunks(google::protobuf::RpcController*, const wire::AllocateChunksRequest* request,
                    wire::AllocateChunksResponse* response, google::protobuf::Closure* done) override {
        if (fha_ && legacy_) { fha_->allocate_chunks_async(*request, *response, {done}); return; }
        complete(done, response, [&] {
            require_legacy();
            if (fha_) fha_->allocate_chunks(*request, *response);
            else store_.allocate_chunks(*request, *response);
        });
    }

    void LocateChunk(google::protobuf::RpcController*, const wire::LocateChunkRequest* request,
                    wire::LocateChunkResponse* response, google::protobuf::Closure* done) override {
        if (fha_ && legacy_) { fha_->locate_chunk_async(*request, *response, {done}); return; }
        complete(done, response, [&] {
            require_legacy();
            if (fha_) fha_->locate_chunk(*request, *response);
            else store_.locate_chunk(*request, *response);
        });
    }

    void FinalizeChunk(google::protobuf::RpcController*, const wire::FinalizeChunkRequest* request,
                       wire::FinalizeChunkResponse* response, google::protobuf::Closure* done) override {
        if (fha_ && legacy_) { fha_->finalize_chunk_async(*request, *response, {done}); return; }
        complete(done, response, [&] {
            require_legacy();
            if (!fha_) throw master::Error(wire::CONFLICT, "FinalizeChunk requires the FHA Blob catalog");
            fha_->finalize_chunk(*request, *response);
        });
    }

    void GetBlob(google::protobuf::RpcController*, const wire::GetBlobRequest* request,
                 wire::GetBlobResponse* response, google::protobuf::Closure* done) override {
        if (fha_ && legacy_) { fha_->get_blob_async(*request, *response, {done}); return; }
        complete(done, response, [&] {
            require_legacy();
            if (!fha_) throw master::Error(wire::CONFLICT, "GetBlob requires the FHA Blob catalog");
            fha_->get_blob(*request, *response);
        });
    }

    void ListBlobChunks(google::protobuf::RpcController*, const wire::ListBlobChunksRequest* request,
                        wire::ListBlobChunksResponse* response, google::protobuf::Closure* done) override {
        if (fha_ && legacy_) { fha_->list_blob_chunks_async(*request, *response, {done}); return; }
        complete(done, response, [&] {
            require_legacy();
            if (!fha_) throw master::Error(wire::CONFLICT, "ListBlobChunks requires the FHA Blob catalog");
            fha_->list_blob_chunks(*request, *response);
        });
    }

private:
    master::Store& store_;
    master::Monitor& monitor_;
    chunkstore::ShardService* fha_;
    bool legacy_;
    void require_legacy() const { if (!legacy_) throw master::Error(wire::CONFLICT, "Blob/Chunk metadata is served by FMeta; use its endpoint"); }
};

struct Options {
    std::filesystem::path directory;
    std::filesystem::path config;
    std::filesystem::path fha_config;
    std::string endpoint = "127.0.0.1:8090";
    std::string admin_listen;
    std::string admin_token;
    bool legacy = false;
    std::chrono::milliseconds timeout{10000};
    std::chrono::milliseconds interval{2000};
    std::chrono::milliseconds probe_timeout{1000};
    std::chrono::milliseconds recovery_grace{600000}, recovery_interval{1000}, recovery_timeout{300000};
    std::chrono::milliseconds scrub_interval{1000};
    unsigned scrub_pages = 8;
};

std::chrono::milliseconds duration(std::string_view value) {
    std::uint32_t number = 0;
    const auto [end, error] = std::from_chars(value.data(), value.data() + value.size(), number);
    if (error != std::errc{} || end != value.data() + value.size() || number == 0) {
        throw std::invalid_argument("heartbeat duration must be a positive uint32 in milliseconds");
    }
    return std::chrono::milliseconds(number);
}

Options parse(int argc, char** argv) {
    Options options;
    std::set<std::string_view> seen;
    for (int i = 1; i < argc; ++i) {
        const std::string_view argument = argv[i];
        const auto separator = argument.find('=');
        if (separator == argument.npos || separator + 1 == argument.size()) {
            throw std::invalid_argument("expected --option=value");
        }
        const auto name = argument.substr(0, separator);
        const auto value = argument.substr(separator + 1);
        if (!seen.insert(name).second) throw std::invalid_argument("duplicate option " + std::string(name));
        if (name == "--data-dir") options.directory = value;
        else if (name == "--config") options.config = value;
        else if (name == "--fha-config") options.fha_config = value;
        else if (name == "--role") {
            if (value != "legacy" && value != "topology") throw std::invalid_argument("role must be topology or legacy");
            options.legacy = value == "legacy";
        }
        else if (name == "--listen") options.endpoint = value;
        else if (name == "--admin-listen") options.admin_listen = value;
        else if (name == "--admin-token") options.admin_token = value;
        else if (name == "--heartbeat-timeout-ms") options.timeout = duration(value);
        else if (name == "--heartbeat-interval-ms") options.interval = duration(value);
        else if (name == "--recovery-grace-ms") options.recovery_grace = duration(value);
        else if (name == "--recovery-interval-ms") options.recovery_interval = duration(value);
        else if (name == "--recovery-rpc-timeout-ms") options.recovery_timeout = duration(value);
        else if (name == "--scrub-interval-ms") options.scrub_interval = duration(value);
        else if (name == "--scrub-pages-per-round") {
            options.scrub_pages = static_cast<unsigned>(duration(value).count());
            if (options.scrub_pages > 1024) throw std::invalid_argument("scrub pages must be in 1..1024");
        }
        else if (name == "--probe-timeout-ms") options.probe_timeout = duration(value);
        else throw std::invalid_argument("unknown option " + std::string(name));
    }
    if (options.directory.empty()) throw std::invalid_argument("--data-dir is required");
    if (options.interval >= options.timeout) {
        throw std::invalid_argument("heartbeat interval must be shorter than heartbeat timeout");
    }
    return options;
}

std::string build_fmaster_status_json(const master::Store& store, const chunkstore::admin::Server& admin) {
    using chunkstore::admin::json_quote;
    wire::ListResponse listed;
    store.list(listed);
    wire::ListSpacesResponse spaces;
    store.list_spaces(wire::ListSpacesRequest{}, spaces);
    wire::ListPoolsResponse pools;
    store.list_pools(wire::ListPoolsRequest{}, pools);
    wire::ListRecoveriesResponse recoveries;
    store.list_recoveries(wire::ListRecoveriesRequest{}, recoveries);

    std::map<std::string, const wire::FServer*> cfg_servers;
    for (const auto& s : listed.topology().servers()) cfg_servers[s.id()] = &s;
    std::map<std::string, const wire::FMeta*> cfg_fmetas;
    for (const auto& m : listed.topology().fmetas()) cfg_fmetas[m.id()] = &m;

    std::uint64_t online_servers = 0, disabled_servers = 0, total_disks = 0, healthy_disks = 0, error_disks = 0;
    std::uint64_t total_bytes = 0, avail_bytes = 0;
    std::ostringstream srv_json;
    srv_json << '[';
    for (int i = 0; i < listed.servers_size(); ++i) {
        const auto& st = listed.servers(i);
        const auto* cfg = cfg_servers.count(st.server_id()) ? cfg_servers[st.server_id()] : nullptr;
        const bool disabled = cfg && cfg->disabled();
        if (st.online()) ++online_servers;
        if (disabled) ++disabled_servers;
        if (i > 0) srv_json << ',';
        srv_json << "{\"id\":" << json_quote(st.server_id())
                 << ",\"endpoint\":" << json_quote(cfg ? cfg->endpoint() : "")
                 << ",\"datacenter\":" << json_quote(cfg ? cfg->datacenter() : "")
                 << ",\"online\":" << (st.online() ? "true" : "false")
                 << ",\"disabled\":" << (disabled ? "true" : "false")
                 << ",\"chunk_count\":" << st.chunk_count()
                 << ",\"traffic_bytes_per_second\":" << st.traffic_bytes_per_second()
                 << ",\"error\":" << json_quote(st.error())
                 << ",\"disks\":[";
        for (int j = 0; j < st.disks_size(); ++j) {
            const auto& d = st.disks(j);
            ++total_disks;
            if (d.healthy()) ++healthy_disks;
            else ++error_disks;
            total_bytes += d.total_bytes();
            avail_bytes += d.available_bytes();
            if (j > 0) srv_json << ',';
            srv_json << "{\"id\":" << json_quote(d.id())
                     << ",\"healthy\":" << (d.healthy() ? "true" : "false")
                     << ",\"total_bytes\":" << d.total_bytes()
                     << ",\"available_bytes\":" << d.available_bytes()
                     << ",\"error\":" << json_quote(d.error()) << '}';
        }
        srv_json << "]}";
    }
    srv_json << ']';

    std::uint64_t online_fmetas = 0, ready_fmetas = 0, draining_fmetas = 0;
    std::set<std::uint32_t> all_shards, leader_shards;
    std::ostringstream meta_json;
    meta_json << '[';
    for (int i = 0; i < listed.fmetas_size(); ++i) {
        const auto& m = listed.fmetas(i);
        const auto* cfg = cfg_fmetas.count(m.node_id()) ? cfg_fmetas[m.node_id()] : nullptr;
        const bool draining = cfg && cfg->draining();
        const bool disabled = cfg && cfg->disabled();
        if (m.online()) ++online_fmetas;
        if (m.ready()) ++ready_fmetas;
        if (draining) ++draining_fmetas;
        if (i > 0) meta_json << ',';
        meta_json << "{\"node_id\":" << json_quote(m.node_id())
                  << ",\"endpoint\":" << json_quote(cfg ? cfg->endpoint() : "")
                  << ",\"online\":" << (m.online() ? "true" : "false")
                  << ",\"ready\":" << (m.ready() ? "true" : "false")
                  << ",\"draining\":" << (draining ? "true" : "false")
                  << ",\"disabled\":" << (disabled ? "true" : "false")
                  << ",\"config_revision\":" << m.configuration_revision()
                  << ",\"error\":" << json_quote(m.error())
                  << ",\"shards\":[";
        for (int j = 0; j < m.shards_size(); ++j) {
            const auto& sh = m.shards(j);
            all_shards.insert(sh.shard_id());
            if (sh.leader() && sh.error().empty()) leader_shards.insert(sh.shard_id());
            if (j > 0) meta_json << ',';
            meta_json << "{\"shard_id\":" << sh.shard_id()
                      << ",\"leader\":" << (sh.leader() ? "true" : "false")
                      << ",\"last_lsn\":" << sh.last_lsn()
                      << ",\"last_applied\":" << sh.last_applied()
                      << ",\"error\":" << json_quote(sh.error()) << '}';
        }
        meta_json << "]}";
    }
    meta_json << ']';

    std::ostringstream out;
    out << "{\"role\":\"fmaster\""
        << ",\"cluster_id\":" << json_quote(listed.topology().cluster_id())
        << ",\"writable\":" << (store.configuration_writable() ? "true" : "false")
        << ",\"topology_revision\":" << listed.topology().revision()
        << ",\"uptime_seconds\":" << admin.uptime_seconds()
        << ",\"recovery_paused\":" << (listed.topology().recovery_scheduling().paused() ? "true" : "false")
        << ",\"summary\":{"
        << "\"servers_total\":" << listed.servers_size()
        << ",\"servers_online\":" << online_servers
        << ",\"servers_disabled\":" << disabled_servers
        << ",\"disks_total\":" << total_disks
        << ",\"disks_healthy\":" << healthy_disks
        << ",\"disks_error\":" << error_disks
        << ",\"capacity_total_bytes\":" << total_bytes
        << ",\"capacity_available_bytes\":" << avail_bytes
        << ",\"fmetas_total\":" << listed.fmetas_size()
        << ",\"fmetas_online\":" << online_fmetas
        << ",\"fmetas_ready\":" << ready_fmetas
        << ",\"fmetas_draining\":" << draining_fmetas
        << ",\"shards_total\":" << all_shards.size()
        << ",\"shards_with_leader\":" << leader_shards.size()
        << ",\"spaces_total\":" << spaces.spaces_size()
        << ",\"pools_total\":" << pools.pools_size()
        << ",\"recoveries_active\":" << recoveries.recoveries_size()
        << ",\"chunk_repairs_pending\":" << recoveries.chunk_repairs_size()
        << "}"
        << ",\"servers\":" << srv_json.str()
        << ",\"fmetas\":" << meta_json.str()
        << "}\n";
    return out.str();
}

std::string build_fmaster_metrics(const master::Store& store, const chunkstore::admin::Server& admin) {
    wire::ListResponse listed;
    store.list(listed);
    wire::ListSpacesResponse spaces;
    store.list_spaces(wire::ListSpacesRequest{}, spaces);
    wire::ListPoolsResponse pools;
    store.list_pools(wire::ListPoolsRequest{}, pools);
    wire::ListRecoveriesResponse recoveries;
    store.list_recoveries(wire::ListRecoveriesRequest{}, recoveries);

    std::uint64_t online_servers = 0, disabled_servers = 0, total_disks = 0, healthy_disks = 0, error_disks = 0;
    std::uint64_t total_bytes = 0, avail_bytes = 0;
    for (const auto& s : listed.topology().servers()) if (s.disabled()) ++disabled_servers;
    for (const auto& st : listed.servers()) {
        if (st.online()) ++online_servers;
        for (const auto& d : st.disks()) {
            ++total_disks;
            if (d.healthy()) ++healthy_disks; else ++error_disks;
            total_bytes += d.total_bytes();
            avail_bytes += d.available_bytes();
        }
    }
    std::uint64_t online_fmetas = 0, ready_fmetas = 0, draining_fmetas = 0;
    std::set<std::uint32_t> all_shards, leader_shards;
    for (const auto& m : listed.topology().fmetas()) if (m.draining()) ++draining_fmetas;
    for (const auto& m : listed.fmetas()) {
        if (m.online()) ++online_fmetas;
        if (m.ready()) ++ready_fmetas;
        for (const auto& sh : m.shards()) {
            all_shards.insert(sh.shard_id());
            if (sh.leader() && sh.error().empty()) leader_shards.insert(sh.shard_id());
        }
    }
    std::ostringstream m;
    m << "# TYPE fstore_fmaster_writable gauge\n"
      << "fstore_fmaster_writable " << (store.configuration_writable() ? 1 : 0) << "\n"
      << "# TYPE fstore_fmaster_topology_revision gauge\n"
      << "fstore_fmaster_topology_revision " << listed.topology().revision() << "\n"
      << "# TYPE fstore_fmaster_servers_total gauge\n"
      << "fstore_fmaster_servers_total " << listed.servers_size() << "\n"
      << "# TYPE fstore_fmaster_servers_online gauge\n"
      << "fstore_fmaster_servers_online " << online_servers << "\n"
      << "# TYPE fstore_fmaster_servers_disabled gauge\n"
      << "fstore_fmaster_servers_disabled " << disabled_servers << "\n"
      << "# TYPE fstore_fmaster_disks_total gauge\n"
      << "fstore_fmaster_disks_total " << total_disks << "\n"
      << "# TYPE fstore_fmaster_disks_healthy gauge\n"
      << "fstore_fmaster_disks_healthy " << healthy_disks << "\n"
      << "# TYPE fstore_fmaster_disks_error gauge\n"
      << "fstore_fmaster_disks_error " << error_disks << "\n"
      << "# TYPE fstore_fmaster_capacity_total_bytes gauge\n"
      << "fstore_fmaster_capacity_total_bytes " << total_bytes << "\n"
      << "# TYPE fstore_fmaster_capacity_available_bytes gauge\n"
      << "fstore_fmaster_capacity_available_bytes " << avail_bytes << "\n"
      << "# TYPE fstore_fmaster_fmetas_total gauge\n"
      << "fstore_fmaster_fmetas_total " << listed.fmetas_size() << "\n"
      << "# TYPE fstore_fmaster_fmetas_online gauge\n"
      << "fstore_fmaster_fmetas_online " << online_fmetas << "\n"
      << "# TYPE fstore_fmaster_fmetas_ready gauge\n"
      << "fstore_fmaster_fmetas_ready " << ready_fmetas << "\n"
      << "# TYPE fstore_fmaster_fmetas_draining gauge\n"
      << "fstore_fmaster_fmetas_draining " << draining_fmetas << "\n"
      << "# TYPE fstore_fmaster_shards_total gauge\n"
      << "fstore_fmaster_shards_total " << all_shards.size() << "\n"
      << "# TYPE fstore_fmaster_shards_with_leader gauge\n"
      << "fstore_fmaster_shards_with_leader " << leader_shards.size() << "\n"
      << "# TYPE fstore_fmaster_spaces_total gauge\n"
      << "fstore_fmaster_spaces_total " << spaces.spaces_size() << "\n"
      << "# TYPE fstore_fmaster_pools_total gauge\n"
      << "fstore_fmaster_pools_total " << pools.pools_size() << "\n"
      << "# TYPE fstore_fmaster_recoveries_active gauge\n"
      << "fstore_fmaster_recoveries_active " << recoveries.recoveries_size() << "\n"
      << "# TYPE fstore_fmaster_chunk_repairs_pending gauge\n"
      << "fstore_fmaster_chunk_repairs_pending " << recoveries.chunk_repairs_size() << "\n"
      << "# TYPE fstore_fmaster_recovery_paused gauge\n"
      << "fstore_fmaster_recovery_paused " << (listed.topology().recovery_scheduling().paused() ? 1 : 0) << "\n"
      << "# TYPE fstore_admin_requests_total counter\n"
      << "fstore_admin_requests_total " << admin.total_requests() << "\n"
      << "# TYPE fstore_uptime_seconds gauge\n"
      << "fstore_uptime_seconds " << admin.uptime_seconds() << "\n";
    return m.str();
}

void register_fmaster_admin(chunkstore::admin::Server& admin, master::Store& store, master::Monitor& monitor,
                            chunkstore::ShardService* fha) {
    using namespace chunkstore::admin;
    admin.route("GET", "/readyz", [&store](const HttpRequest&) {
        const bool ok = store.configuration_writable();
        return HttpResponse::json(ok ? 200 : 503, std::string("{\"ready\":") + (ok ? "true" : "false") + "}\n");
    });
    admin.route("GET", "/metrics", [&store, &admin](const HttpRequest&) {
        return HttpResponse::text(200, build_fmaster_metrics(store, admin));
    });
    auto status_handler = [&store, &admin](const HttpRequest&) {
        return HttpResponse::json(200, build_fmaster_status_json(store, admin));
    };
    admin.route("GET", "/v1/status", status_handler);
    admin.route("GET", "/v1/cluster", status_handler);

    admin.route("POST", "/v1/ops/server/state", [&store, &admin](const HttpRequest& req) {
        const auto sid = json_get_string(req.body, "server_id");
        const auto disabled = json_get_bool(req.body, "disabled");
        if (!sid || sid->empty() || !disabled) {
            return HttpResponse::error(400, "server_id and disabled (bool) required");
        }
        try {
            wire::SetServerStateRequest r;
            r.set_id(*sid);
            r.set_disabled(*disabled);
            const auto rev = store.set_server_state(r);
            admin.audit().record(req.remote_addr, "fserver_set_state", *sid,
                                 std::string("disabled=") + (*disabled ? "true" : "false"), true);
            return HttpResponse::json(200, "{\"ok\":true,\"server_id\":" + json_quote(*sid) +
                                               ",\"disabled\":" + (*disabled ? "true" : "false") +
                                               ",\"revision\":" + std::to_string(rev) + "}\n");
        } catch (const std::exception& e) {
            admin.audit().record(req.remote_addr, "fserver_set_state", *sid,
                                 std::string("disabled=") + (*disabled ? "true" : "false"), false, e.what());
            return HttpResponse::error(409, e.what());
        }
    });

    admin.route("POST", "/v1/ops/server/traffic", [&store, &admin](const HttpRequest& req) {
        const auto sid = json_get_string(req.body, "server_id");
        const auto rate = json_get_u64(req.body, "bytes_per_second");
        if (!sid || sid->empty() || !rate || *rate == 0) {
            return HttpResponse::error(400, "server_id and positive bytes_per_second required");
        }
        try {
            wire::ListResponse listed;
            store.list(listed);
            wire::ApplyConfigRequest apply;
            *apply.mutable_topology() = listed.topology();
            apply.set_expected_revision(listed.topology().revision());
            bool found = false;
            for (int i = 0; i < apply.mutable_topology()->servers_size(); ++i) {
                auto* s = apply.mutable_topology()->mutable_servers(i);
                if (s->id() == *sid) {
                    s->set_traffic_bytes_per_second(*rate);
                    found = true;
                    break;
                }
            }
            if (!found) return HttpResponse::error(404, "server not found");
            const auto rev = store.apply_config(apply);
            admin.audit().record(req.remote_addr, "fserver_set_traffic", *sid,
                                 "bytes_per_second=" + std::to_string(*rate), true);
            return HttpResponse::json(200, "{\"ok\":true,\"server_id\":" + json_quote(*sid) +
                                               ",\"bytes_per_second\":" + std::to_string(*rate) +
                                               ",\"revision\":" + std::to_string(rev) + "}\n");
        } catch (const std::exception& e) {
            admin.audit().record(req.remote_addr, "fserver_set_traffic", *sid,
                                 "bytes_per_second=" + std::to_string(*rate), false, e.what());
            return HttpResponse::error(409, e.what());
        }
    });

    admin.route("POST", "/v1/ops/fmeta/drain", [&store, &admin](const HttpRequest& req) {
        const auto nid = json_get_string(req.body, "node_id");
        const auto draining = json_get_bool(req.body, "draining");
        const auto disabled = json_get_bool(req.body, "disabled");
        if (!nid || nid->empty() || !draining) {
            return HttpResponse::error(400, "node_id and draining (bool) required");
        }
        try {
            wire::ListResponse listed;
            store.list(listed);
            const wire::FMeta* existing = nullptr;
            for (const auto& m : listed.topology().fmetas()) {
                if (m.id() == *nid) { existing = &m; break; }
            }
            if (!existing) return HttpResponse::error(404, "fmeta node not found");
            wire::SetMetaRequest r;
            *r.mutable_meta() = *existing;
            r.mutable_meta()->set_draining(*draining);
            if (disabled) r.mutable_meta()->set_disabled(*disabled);
            r.set_expected_revision(listed.topology().revision());
            const auto rev = store.set_meta(r);
            admin.audit().record(req.remote_addr, "fmeta_set_drain", *nid,
                                 std::string("draining=") + (*draining ? "true" : "false"), true);
            return HttpResponse::json(200, "{\"ok\":true,\"node_id\":" + json_quote(*nid) +
                                               ",\"draining\":" + (*draining ? "true" : "false") +
                                               ",\"revision\":" + std::to_string(rev) + "}\n");
        } catch (const std::exception& e) {
            admin.audit().record(req.remote_addr, "fmeta_set_drain", *nid,
                                 std::string("draining=") + (*draining ? "true" : "false"), false, e.what());
            return HttpResponse::error(409, e.what());
        }
    });

    admin.route("POST", "/v1/ops/recovery/pause", [&store, &admin](const HttpRequest& req) {
        const auto paused = json_get_bool(req.body, "paused");
        if (!paused) return HttpResponse::error(400, "paused (bool) required");
        try {
            wire::ListResponse listed;
            store.list(listed);
            wire::ApplyConfigRequest apply;
            *apply.mutable_topology() = listed.topology();
            apply.set_expected_revision(listed.topology().revision());
            apply.mutable_topology()->mutable_recovery_scheduling()->set_paused(*paused);
            const auto rev = store.apply_config(apply);
            admin.audit().record(req.remote_addr, "recovery_set_paused", "cluster",
                                 std::string("paused=") + (*paused ? "true" : "false"), true);
            return HttpResponse::json(200, std::string("{\"ok\":true,\"paused\":") +
                                               (*paused ? "true" : "false") +
                                               ",\"revision\":" + std::to_string(rev) + "}\n");
        } catch (const std::exception& e) {
            admin.audit().record(req.remote_addr, "recovery_set_paused", "cluster",
                                 std::string("paused=") + (*paused ? "true" : "false"), false, e.what());
            return HttpResponse::error(409, e.what());
        }
    });

    admin.route("POST", "/v1/ops/probe", [&monitor, &admin](const HttpRequest& req) {
        const auto sid = json_get_string(req.body, "server_id").value_or("");
        const auto scheduled = monitor.request_probe(sid);
        admin.audit().record(req.remote_addr, "probe_now", sid.empty() ? "all" : sid,
                             "scheduled=" + std::to_string(scheduled), true);
        return HttpResponse::json(200, "{\"ok\":true,\"scheduled_servers\":" + std::to_string(scheduled) + "}\n");
    });

    admin.route("GET", "/v1/ops/pools", [&store](const HttpRequest&) {
        wire::ListResponse listed;
        store.list(listed);
        wire::ListPoolsResponse pools;
        store.list_pools(wire::ListPoolsRequest{}, pools);
        std::map<std::uint32_t, std::pair<std::uint64_t, std::uint64_t>> shard_obs;
        for (const auto& m : listed.fmetas()) {
            if (!m.online() || !m.ready()) continue;
            for (const auto& sh : m.shards()) {
                if (sh.leader() && sh.error().empty()) {
                    shard_obs[sh.shard_id()] = {sh.kv_logical_bytes(), sh.kv_keys()};
                }
            }
        }
        std::ostringstream out;
        out << "{\"pools\":[";
        for (int i = 0; i < pools.pools_size(); ++i) {
            const auto& p = pools.pools(i);
            if (i > 0) out << ',';
            out << "{\"name\":" << json_quote(p.name())
                << ",\"id\":" << p.id()
                << ",\"space\":" << json_quote(p.space())
                << ",\"min_shards\":" << p.min_shards()
                << ",\"max_shards\":" << p.max_shards()
                << ",\"routing_epoch\":" << p.routing_epoch()
                << ",\"split_threshold_bytes\":" << p.split_threshold_bytes()
                << ",\"merge_threshold_bytes\":" << p.merge_threshold_bytes()
                << ",\"bucket_shards\":[";
            for (int j = 0; j < p.bucket_shards_size(); ++j) {
                const auto& bs = p.bucket_shards(j);
                const auto obs = shard_obs.count(bs.shard_id()) ? shard_obs[bs.shard_id()] : std::pair<std::uint64_t, std::uint64_t>{0, 0};
                if (j > 0) out << ',';
                out << "{\"shard_id\":" << bs.shard_id()
                    << ",\"bucket_begin\":" << bs.bucket_begin()
                    << ",\"bucket_end\":" << bs.bucket_end()
                    << ",\"kv_logical_bytes\":" << obs.first
                    << ",\"kv_keys\":" << obs.second << '}';
            }
            out << "]}";
        }
        out << "]}\n";
        return HttpResponse::json(200, out.str());
    });

    admin.route("POST", "/v1/ops/pool/split", [&store, &admin, fha](const HttpRequest& req) {
        const auto pool = json_get_string(req.body, "pool");
        const auto shard_id = json_get_u64(req.body, "shard_id");
        const auto expected_rev = json_get_u64(req.body, "expected_revision");
        if (!pool || pool->empty() || !shard_id || *shard_id == 0 || *shard_id > UINT32_MAX) {
            return HttpResponse::error(400, "pool and positive shard_id required");
        }
        try {
            wire::SplitPoolShardRequest rpc_req;
            rpc_req.set_pool(*pool);
            rpc_req.set_shard_id(static_cast<std::uint32_t>(*shard_id));
            if (expected_rev) rpc_req.set_expected_revision(*expected_rev);
            wire::SplitPoolShardResponse rpc_resp;
            master::execute_pool_split(store, fha, rpc_req, rpc_resp);
            admin.audit().record(req.remote_addr, "pool_split", *pool,
                                 "parent=" + std::to_string(rpc_resp.parent_shard_id()) +
                                 ",child=" + std::to_string(rpc_resp.child_shard_id()) +
                                 ",migrated=" + std::to_string(rpc_resp.migrated_keys()), true);
            std::ostringstream out;
            out << "{\"ok\":true,\"pool\":" << json_quote(*pool)
                << ",\"parent_shard_id\":" << rpc_resp.parent_shard_id()
                << ",\"child_shard_id\":" << rpc_resp.child_shard_id()
                << ",\"split_bucket\":" << rpc_resp.split_bucket()
                << ",\"migrated_keys\":" << rpc_resp.migrated_keys()
                << ",\"revision\":" << rpc_resp.revision()
                << ",\"routing_epoch\":" << rpc_resp.pool().routing_epoch() << "}\n";
            return HttpResponse::json(200, out.str());
        } catch (const std::exception& e) {
            admin.audit().record(req.remote_addr, "pool_split", *pool,
                                 "shard_id=" + std::to_string(*shard_id), false, e.what());
            return HttpResponse::error(409, e.what());
        }
    });

    admin.route("POST", "/v1/ops/pool/merge", [&store, &admin, fha](const HttpRequest& req) {
        const auto pool = json_get_string(req.body, "pool");
        const auto left_id = json_get_u64(req.body, "left_shard_id");
        const auto right_id = json_get_u64(req.body, "right_shard_id");
        const auto expected_rev = json_get_u64(req.body, "expected_revision");
        if (!pool || pool->empty() || !left_id || !right_id ||
            *left_id == 0 || *right_id == 0 || *left_id > UINT32_MAX || *right_id > UINT32_MAX) {
            return HttpResponse::error(400, "pool, left_shard_id and right_shard_id required");
        }
        try {
            wire::MergePoolShardsRequest rpc_req;
            rpc_req.set_pool(*pool);
            rpc_req.set_left_shard_id(static_cast<std::uint32_t>(*left_id));
            rpc_req.set_right_shard_id(static_cast<std::uint32_t>(*right_id));
            if (expected_rev) rpc_req.set_expected_revision(*expected_rev);
            wire::MergePoolShardsResponse rpc_resp;
            master::execute_pool_merge(store, fha, rpc_req, rpc_resp);
            admin.audit().record(req.remote_addr, "pool_merge", *pool,
                                 "merged=" + std::to_string(rpc_resp.merged_shard_id()) +
                                 ",retired=" + std::to_string(rpc_resp.retired_shard_id()) +
                                 ",migrated=" + std::to_string(rpc_resp.migrated_keys()), true);
            std::ostringstream out;
            out << "{\"ok\":true,\"pool\":" << json_quote(*pool)
                << ",\"merged_shard_id\":" << rpc_resp.merged_shard_id()
                << ",\"retired_shard_id\":" << rpc_resp.retired_shard_id()
                << ",\"migrated_keys\":" << rpc_resp.migrated_keys()
                << ",\"revision\":" << rpc_resp.revision()
                << ",\"routing_epoch\":" << rpc_resp.pool().routing_epoch() << "}\n";
            return HttpResponse::json(200, out.str());
        } catch (const std::exception& e) {
            admin.audit().record(req.remote_addr, "pool_merge", *pool,
                                 "left=" + std::to_string(*left_id) + ",right=" + std::to_string(*right_id), false, e.what());
            return HttpResponse::error(409, e.what());
        }
    });
}
}

int main(int argc, char** argv) {
    try {
        const auto config = parse(argc, argv);
        master::Store store(config.directory, config.config, config.timeout, config.interval);
        std::unique_ptr<chunkstore::ShardService> fha;
        if (!config.legacy && config.fha_config.empty()) throw std::invalid_argument("topology FMaster requires --fha-config with one shard");
        if (!config.fha_config.empty()) fha = std::make_unique<chunkstore::ShardService>(config.fha_config, &store,
            config.legacy ? chunkstore::ServiceRole::LegacyCombined : chunkstore::ServiceRole::Topology);
        master::Monitor monitor(store, config.interval, config.probe_timeout);
        master::RecoveryMonitor recovery(store, config.recovery_grace, config.recovery_interval, config.recovery_timeout,
                                        config.scrub_interval, config.scrub_pages, config.legacy ? nullptr : fha.get());
        std::unique_ptr<chunkstore::FConfigSync> sync;
        if (!config.legacy) sync = std::make_unique<chunkstore::FConfigSync>(store, *fha);
        Service service(store, monitor, fha.get(), config.legacy);
        brpc::Server server;
        if (server.AddService(&service, brpc::SERVER_DOESNT_OWN_SERVICE) != 0) return EXIT_FAILURE;
        if (fha && server.AddService(fha.get(), brpc::SERVER_DOESNT_OWN_SERVICE) != 0) return EXIT_FAILURE;
        brpc::ServerOptions options;
        options.has_builtin_services = false;
        options.enabled_protocols = "baidu_std";
        options.max_concurrency = 64;
        if (server.Start(config.endpoint.c_str(), &options) != 0) return EXIT_FAILURE;
        std::unique_ptr<chunkstore::admin::Server> admin;
        if (!config.admin_listen.empty()) {
            admin = std::make_unique<chunkstore::admin::Server>(config.admin_listen, "fmaster", "master", config.admin_token);
            register_fmaster_admin(*admin, store, monitor, fha.get());
            admin->start();
            std::cerr << "admin-http=" << admin->bound_address() << '\n';
        }
        server.RunUntilAskedToQuit();
        if (admin) admin->stop();
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n'
                  << "usage: fmaster --data-dir=DIR [--listen=HOST:PORT] [--admin-listen=HOST:PORT] [--admin-token=SECRET] [--config=FILE] [--fha-config=FILE] [--role=topology|legacy]"
                     " [--heartbeat-timeout-ms=10000] [--heartbeat-interval-ms=2000] [--probe-timeout-ms=1000] [--recovery-grace-ms=600000] [--recovery-interval-ms=1000] [--recovery-rpc-timeout-ms=300000] [--scrub-interval-ms=1000] [--scrub-pages-per-round=8]\n";
        return EXIT_FAILURE;
    }
}
