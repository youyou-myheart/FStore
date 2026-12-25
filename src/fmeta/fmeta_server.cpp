#include "common/admin_http.hpp"
#include "fmeta/fmeta_runtime.hpp"
#include <array>
#include <brpc/closure_guard.h>
#include <brpc/server.h>
#include <charconv>
#include <iostream>
#include <map>
#include <memory>
#include <sstream>

namespace {
namespace meta = chunkstore::meta;
namespace wire = fstore::master::v1;
namespace control = fstore::fha::control::v1;
namespace fha_wire = fstore::fha::v1;
template<class Response, class Fn> void complete(google::protobuf::Closure* done, Response* response, Fn fn) {
    brpc::ClosureGuard guard(done);
    try { fn(); response->mutable_status()->set_code(wire::OK); }
    catch (const chunkstore::master::Error& error) { response->mutable_status()->set_code(error.code()); response->mutable_status()->set_message(error.what()); }
    catch (const std::invalid_argument& error) { response->mutable_status()->set_code(wire::INVALID_ARGUMENT); response->mutable_status()->set_message(error.what()); }
    catch (const std::exception& error) { response->mutable_status()->set_code(wire::STORAGE_ERROR); response->mutable_status()->set_message(error.what()); }
}
template<class Response, class Fn>
void dispatch(meta::Runtime& runtime, google::protobuf::Closure* done, Response* response, Fn fn) {
    bool acquired = false;
    try {
        auto& service = runtime.acquire_call(); acquired = true;
        fn(service, chunkstore::rpc::Completion{done, &runtime, [](void* p) noexcept { static_cast<meta::Runtime*>(p)->release_call(); }});
        return;
    } catch (const chunkstore::master::Error& error) { response->mutable_status()->set_code(error.code()); response->mutable_status()->set_message(error.what()); }
      catch (const std::exception& error) { response->mutable_status()->set_code(wire::STORAGE_ERROR); response->mutable_status()->set_message(error.what()); }
    if (acquired) runtime.release_call();
    if (done) done->Run();
}
class Sync final : public meta::wire::FConfigSyncService {
    meta::Runtime& runtime_;
public:
    explicit Sync(meta::Runtime& runtime) : runtime_(runtime) {}
    void PushConfiguration(google::protobuf::RpcController*, const meta::wire::PushConfigurationRequest* request,
                           meta::wire::MetaStatus* response, google::protobuf::Closure* done) override {
        complete(done, response, [&] { runtime_.push(*request, *response); });
    }
};
class Data final : public meta::wire::FMetaService {
    meta::Runtime& runtime_;
public:
    explicit Data(meta::Runtime& runtime) : runtime_(runtime) {}
    void Status(google::protobuf::RpcController*, const meta::wire::Empty*, meta::wire::MetaStatus* response, google::protobuf::Closure* done) override {
        complete(done, response, [&] { runtime_.status(*response); });
    }
#define DATA_RPC(Method, method) \
    void Method(google::protobuf::RpcController*, const wire::Method##Request* request, wire::Method##Response* response, google::protobuf::Closure* done) override { \
        dispatch(runtime_, done, response, [&](auto& service, auto completion) { service.method##_async(*request, *response, completion); }); \
    }
    DATA_RPC(CreateBlob, create_blob)
    DATA_RPC(AllocateBlobs, allocate_blobs)
    DATA_RPC(AllocateChunks, allocate_chunks)
    DATA_RPC(GetBlob, get_blob)
    DATA_RPC(ListBlobChunks, list_blob_chunks)
    DATA_RPC(FinalizeChunk, finalize_chunk)
    DATA_RPC(LocateChunk, locate_chunk)
#define KV_RPC(Method, method, Request, Response) \
    void Method(google::protobuf::RpcController*, const meta::wire::Request* request, meta::wire::Response* response, google::protobuf::Closure* done) override { \
        dispatch(runtime_, done, response, [&](auto& service, auto completion) { service.method##_async(*request, *response, completion); }); \
    }
    KV_RPC(FinalizeBlob, finalize_blob, DeleteBlobRequest, FinalizeBlobResponse)
    KV_RPC(DeleteBlob, delete_blob, DeleteBlobRequest, DeleteBlobResponse)
    KV_RPC(GetBlobDeletion, get_blob_deletion, DeleteBlobRequest, DeleteBlobResponse)
    KV_RPC(FreezeBlobChunk, freeze_blob_chunk, FreezeBlobChunkRequest, FreezeBlobChunkResponse)
    KV_RPC(PutKV, put_kv, KVPutRequest, KVWriteResponse)
    KV_RPC(DeleteKV, delete_kv, KVDeleteRequest, KVWriteResponse)
    KV_RPC(WriteKV, write_kv, KVWriteRequest, KVWriteResponse)
    KV_RPC(ConditionalWriteKV, conditional_write_kv, ConditionalWriteKVRequest, ConditionalWriteKVResponse)
    KV_RPC(GetKV, get_kv, KVGetRequest, KVGetResponse)
    KV_RPC(ScanKV, scan_kv, KVScanRequest, KVScanResponse)
    KV_RPC(Watch, watch, WatchRequest, WatchResponse)
    KV_RPC(GrantLease, grant_lease, GrantLeaseRequest, LeaseResponse)
    KV_RPC(KeepAlive, keep_alive, LeaseRequest, LeaseResponse)
    KV_RPC(RevokeLease, revoke_lease, LeaseRequest, LeaseResponse)
    KV_RPC(BeginNotify, begin_notify, BeginNotifyRequest, NotifyResponse)
    KV_RPC(AckNotify, ack_notify, AckNotifyRequest, NotifyResponse)
    KV_RPC(GetNotify, get_notify, GetNotifyRequest, NotifyResponse)
#undef KV_RPC
#undef DATA_RPC
};
class FhaProxy final : public control::FhaService {
    meta::Runtime& runtime_;
public:
    explicit FhaProxy(meta::Runtime& runtime) : runtime_(runtime) {}
#define FHA_RPC(Method, Request, Response) \
    void Method(google::protobuf::RpcController* controller, const control::Request* request, control::Response* response, google::protobuf::Closure* done) override { \
        brpc::ClosureGuard guard(done); \
        try { meta::Runtime::Call call(runtime_); call.control().Method(controller, request, response, nullptr); } \
        catch (const std::exception& error) { response->mutable_status()->set_code(fha_wire::UNAVAILABLE); response->mutable_status()->set_message(error.what()); } \
    }
    FHA_RPC(Bootstrap, ShardRequest, StatusResponse)
    FHA_RPC(Campaign, ShardRequest, CampaignResponse)
    FHA_RPC(ChangeMember, ChangeMemberRequest, StatusResponse)
    FHA_RPC(DrainPG, DrainPGRequest, StatusResponse)
    FHA_RPC(StepDown, ShardRequest, StatusResponse)
    FHA_RPC(TransferLeader, TransferLeaderRequest, StatusResponse)
    FHA_RPC(Status, ShardRequest, StatusResponse)
    FHA_RPC(RecoveryStatus, ShardRequest, RecoveryStatusResponse)
    FHA_RPC(CollectGarbage, GarbageCollectRequest, GarbageCollectResponse)
    FHA_RPC(Snapshot, ShardRequest, DataResponse)
    FHA_RPC(Checkpoint, DataRequest, DataResponse)
    FHA_RPC(RouteBlob, RouteBlobRequest, RouteBlobResponse)
    FHA_RPC(ScanRaw, ScanRawRequest, ScanRawResponse)
    FHA_RPC(MigrateBatch, MigrateBatchRequest, MigrateBatchResponse)
#define FHA_DATA_RPC(Method, Request, Response) \
    void Method(google::protobuf::RpcController* controller, const control::Request* request, control::Response* response, google::protobuf::Closure* done) override { \
        bool acquired = false; \
        try { auto& service = runtime_.acquire_call(); acquired = true; \
            service.Method##Async(controller, request, response, {done, &runtime_, [](void* p) noexcept { static_cast<meta::Runtime*>(p)->release_call(); }}); return; \
        } catch (const std::exception& error) { response->mutable_status()->set_code(fha_wire::UNAVAILABLE); response->mutable_status()->set_message(error.what()); } \
        if (acquired) runtime_.release_call(); \
        if (done) done->Run(); \
    }
    FHA_DATA_RPC(Propose, ProposeRequest, DataResponse)
    FHA_DATA_RPC(LocalGet, LocalGetRequest, LocalGetResponse)
    FHA_DATA_RPC(Append, DataRequest, DataResponse)
#undef FHA_DATA_RPC
#undef FHA_RPC
};
}
int main(int argc, char** argv) {
    try {
        std::map<std::string, std::string> args;
        for (int i = 1; i < argc; ++i) {
            const std::string arg = argv[i]; const auto at = arg.find('=');
            if (at == arg.npos || !args.emplace(arg.substr(0, at), arg.substr(at + 1)).second) throw std::invalid_argument("expected unique --option=value");
        }
        for (const auto& [key, value] : args) {
            (void)value;
            if (key != "--data-dir" && key != "--node-id" && key != "--cluster-id" &&
                key != "--listen" && key != "--advertise" && key != "--config-timeout-ms" &&
                key != "--fha-heartbeat-interval-ms" && key != "--fha-election-timeout-ms" && key != "--fha-rpc-timeout-ms" &&
                key != "--fsm-mode" && key != "--fsm-memtable-mib" && key != "--fsm-block-cache-mib" &&
                key != "--admin-listen" && key != "--admin-token") {
                throw std::invalid_argument("unknown option " + key);
            }
        }
        if (args["--data-dir"].empty() || args["--node-id"].empty() || args["--cluster-id"].empty()) throw std::invalid_argument("data-dir, node-id and cluster-id required");
        auto parse_ms = [&](const char* opt, unsigned min_val, unsigned max_val, unsigned fallback) -> unsigned {
            if (!args.contains(opt)) return fallback;
            unsigned v = 0;
            const auto& text = args.at(opt);
            auto [end, error] = std::from_chars(text.data(), text.data() + text.size(), v);
            if (error != std::errc{} || end != text.data() + text.size() || v < min_val || v > max_val)
                throw std::invalid_argument(std::string("invalid ") + opt);
            return v;
        };
        const unsigned timeout = parse_ms("--config-timeout-ms", 500, 3600000, 5000);
        // Anti-jitter production defaults for dynamic Pool shards: 200ms heartbeat,
        // 2500ms election lease (>= 3 * heartbeat), and 250ms storage RPC budget
        // (<= election_timeout / 10), absorbing transient NVMe/fsync tail spikes.
        const unsigned fha_hb_ms = parse_ms("--fha-heartbeat-interval-ms", 1, 60000, 200);
        const unsigned fha_elect_ms = parse_ms("--fha-election-timeout-ms", 3, 3600000,
                                               std::max(2500u, 10u * std::min(fha_hb_ms, 250u)));
        const unsigned fha_rpc_ms = parse_ms("--fha-rpc-timeout-ms", 1, 60000,
                                             std::min(fha_hb_ms, fha_elect_ms / 10));
        if (fha_elect_ms < 3ULL * fha_hb_ms || fha_rpc_ms > fha_elect_ms / 10) {
            throw std::invalid_argument("invalid FHA timeout relationship: require election >= 3*heartbeat and rpc <= election/10");
        }
        const auto listen = args.contains("--listen") ? args["--listen"] : "127.0.0.1:8091";
        const auto advertise = args.contains("--advertise") ? args["--advertise"] : listen;
        const std::string fsm_mode = args.contains("--fsm-mode") ? args["--fsm-mode"] : "memory";
        if (fsm_mode != "memory" && fsm_mode != "tiered") {
            throw std::invalid_argument("invalid --fsm-mode: expected 'memory' or 'tiered'");
        }
        const unsigned fsm_memtable_mib = parse_ms("--fsm-memtable-mib", 1, 4096, 64);
        const unsigned fsm_block_cache_mib = parse_ms("--fsm-block-cache-mib", 0, 32768, 256);
        meta::Runtime::FhaOptions fha_opts{
            fha_hb_ms, fha_elect_ms, fha_rpc_ms, fsm_mode,
            static_cast<std::uint64_t>(fsm_memtable_mib) * 1024ULL * 1024ULL,
            static_cast<std::uint64_t>(fsm_block_cache_mib) * 1024ULL * 1024ULL};
        meta::Runtime runtime(args["--data-dir"], args["--node-id"], args["--cluster-id"], advertise,
                              std::chrono::milliseconds(timeout), fha_opts);
        Sync sync(runtime); Data data(runtime); FhaProxy fha(runtime); brpc::Server server;
        for (google::protobuf::Service* service : std::array<google::protobuf::Service*, 3>{&sync, &data, &fha})
            if (server.AddService(service, brpc::SERVER_DOESNT_OWN_SERVICE)) return 1;
        brpc::ServerOptions options; options.has_builtin_services = false; options.enabled_protocols = "baidu_std"; options.max_concurrency = 256;
        if (server.Start(listen.c_str(), &options)) return 1;
        std::unique_ptr<chunkstore::admin::Server> admin;
        if (args.contains("--admin-listen") && !args["--admin-listen"].empty()) {
            admin = std::make_unique<chunkstore::admin::Server>(
                args["--admin-listen"], "fmeta", args["--node-id"],
                args.contains("--admin-token") ? args["--admin-token"] : "");
            admin->route("GET", "/readyz", [&runtime](const chunkstore::admin::HttpRequest&) {
                meta::wire::MetaStatus st;
                runtime.status(st);
                return chunkstore::admin::HttpResponse::json(st.ready() ? 200 : 503,
                    std::string("{\"ready\":") + (st.ready() ? "true" : "false") + "}\n");
            });
            admin->route("GET", "/v1/status", [&runtime, &admin, fha_hb_ms, fha_elect_ms, fha_rpc_ms, fsm_mode, fsm_memtable_mib, fsm_block_cache_mib](const chunkstore::admin::HttpRequest&) {
                meta::wire::MetaStatus st;
                runtime.status(st);
                std::ostringstream out;
                out << "{\"role\":\"fmeta\",\"node_id\":" << chunkstore::admin::json_quote(st.node_id())
                    << ",\"ready\":" << (st.ready() ? "true" : "false")
                    << ",\"configuration_revision\":" << st.configuration_revision()
                    << ",\"need_snapshot\":" << (st.need_snapshot() ? "true" : "false")
                    << ",\"full_pushes\":" << st.full_pushes()
                    << ",\"delta_pushes\":" << st.delta_pushes()
                    << ",\"refresh_pushes\":" << st.refresh_pushes()
                    << ",\"sync_bytes\":" << st.sync_bytes()
                    << ",\"fha_heartbeat_interval_ms\":" << fha_hb_ms
                    << ",\"fha_election_timeout_ms\":" << fha_elect_ms
                    << ",\"fha_rpc_timeout_ms\":" << fha_rpc_ms
                    << ",\"fsm_mode\":" << chunkstore::admin::json_quote(fsm_mode)
                    << ",\"fsm_memtable_mib\":" << fsm_memtable_mib
                    << ",\"fsm_block_cache_mib\":" << fsm_block_cache_mib
                    << ",\"uptime_seconds\":" << admin->uptime_seconds()
                    << ",\"local_shards\":[";
                for (int i = 0; i < st.local_shards_size(); ++i) {
                    if (i > 0) out << ',';
                    out << st.local_shards(i);
                }
                out << "]}\n";
                return chunkstore::admin::HttpResponse::json(200, out.str());
            });
            admin->route("GET", "/metrics", [&runtime, &admin, fsm_mode](const chunkstore::admin::HttpRequest&) {
                meta::wire::MetaStatus st;
                runtime.status(st);
                std::ostringstream m;
                m << "# TYPE fstore_fmeta_ready gauge\n"
                  << "fstore_fmeta_ready " << (st.ready() ? 1 : 0) << "\n"
                  << "# TYPE fstore_fmeta_fsm_tiered gauge\n"
                  << "fstore_fmeta_fsm_tiered " << (fsm_mode == "tiered" ? 1 : 0) << "\n"
                  << "# TYPE fstore_fmeta_config_revision gauge\n"
                  << "fstore_fmeta_config_revision " << st.configuration_revision() << "\n"
                  << "# TYPE fstore_fmeta_local_shards gauge\n"
                  << "fstore_fmeta_local_shards " << st.local_shards_size() << "\n"
                  << "# TYPE fstore_fmeta_full_pushes_total counter\n"
                  << "fstore_fmeta_full_pushes_total " << st.full_pushes() << "\n"
                  << "# TYPE fstore_fmeta_delta_pushes_total counter\n"
                  << "fstore_fmeta_delta_pushes_total " << st.delta_pushes() << "\n"
                  << "# TYPE fstore_fmeta_refresh_pushes_total counter\n"
                  << "fstore_fmeta_refresh_pushes_total " << st.refresh_pushes() << "\n"
                  << "# TYPE fstore_fmeta_sync_bytes_total counter\n"
                  << "fstore_fmeta_sync_bytes_total " << st.sync_bytes() << "\n"
                  << "# TYPE fstore_admin_requests_total counter\n"
                  << "fstore_admin_requests_total " << admin->total_requests() << "\n"
                  << "# TYPE fstore_uptime_seconds gauge\n"
                  << "fstore_uptime_seconds " << admin->uptime_seconds() << "\n";
                return chunkstore::admin::HttpResponse::text(200, m.str());
            });
            admin->start();
            std::cerr << "admin-http=" << admin->bound_address() << '\n';
        }
        server.RunUntilAskedToQuit();
        if (admin) admin->stop();
    } catch (const std::exception& error) { std::cerr << error.what() << '\n'; return 1; }
}
