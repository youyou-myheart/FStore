#include "common/topology/fmaster_store.hpp"
#include "fmaster/fmaster_monitor.hpp"
#include "fmaster/fmaster_recovery.hpp"
#include "shard/shard_service.hpp"
#include "fmaster/fconfig_sync.hpp"

#include <brpc/closure_guard.h>
#include <brpc/server.h>

#include <charconv>
#include <iostream>
#include <set>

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
        server.RunUntilAskedToQuit();
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n'
                  << "usage: fmaster --data-dir=DIR [--listen=HOST:PORT] [--config=FILE] [--fha-config=FILE] [--role=topology|legacy]"
                     " [--heartbeat-timeout-ms=10000] [--heartbeat-interval-ms=2000] [--probe-timeout-ms=1000] [--recovery-grace-ms=600000] [--recovery-interval-ms=1000] [--recovery-rpc-timeout-ms=300000] [--scrub-interval-ms=1000] [--scrub-pages-per-round=8]\n";
        return EXIT_FAILURE;
    }
}
