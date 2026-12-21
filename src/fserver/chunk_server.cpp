#include "common/admin_http.hpp"
#include "fserver/chunk_store.hpp"
#include "common/rpc/chunk_rpc_limits.hpp"
#include "fserver/chunk_service.hpp"
#include "fserver/fserver_heartbeat.hpp"
#include "fserver/volume_manager.hpp"
#include "fha/fha_storage_rpc.hpp"

#include <brpc/server.h>
#include <algorithm>
#include <array>
#include <charconv>
#include <climits>
#include <chrono>
#include <cstdlib>
#include <iostream>
#include <optional>
#include <span>
#include <sstream>
#include <thread>
#include <vector>

namespace {
using PollTime = std::chrono::microseconds;

using chunkstore::WorkerPolling;

unsigned parse_unsigned(std::string_view text, std::string_view option) {
    unsigned value;
    auto [end, ec] = std::from_chars(text.data(), text.data() + text.size(), value);
    if (ec != std::errc{} || end != text.data() + text.size())
        throw std::invalid_argument("expected an unsigned integer for " + std::string(option));
    return value;
}

WorkerPolling parse_polling(std::span<char*> args, unsigned worker_count) {
    std::optional<PollTime> budget;
    std::optional<unsigned> count;
    for (std::string_view arg : args) {
        constexpr std::string_view mode_flag = "--worker-poll=";
        constexpr std::string_view count_flag = "--poll-workers=";
        if (arg.starts_with(mode_flag) && !budget) {
            const auto mode = arg.substr(mode_flag.size());
            if (mode == "sleep") budget = PollTime::zero();
            else if (mode == "busy") budget = PollTime::max();
            else if (mode.ends_with("us"))
                budget = PollTime(parse_unsigned(mode.substr(0, mode.size() - 2), mode_flag));
            else throw std::invalid_argument("--worker-poll expects sleep, busy or a duration such as 20us");
        } else if (arg.starts_with(count_flag) && !count) {
            count = parse_unsigned(arg.substr(count_flag.size()), count_flag);
            if (*count == 0 || *count > worker_count)
                throw std::invalid_argument("--poll-workers must be between 1 and " + std::to_string(worker_count));
        } else {
            throw std::invalid_argument("unknown or repeated server option: " + std::string(arg));
        }
    }
    if (budget.value_or(PollTime::zero()) == PollTime::zero()) {
        if (count) throw std::invalid_argument("--poll-workers requires a positive polling budget or busy mode");
        return {};
    }
    return {*budget, count.value_or(1)};
}

}

int main(int argc, char** argv) {
    int options_begin = 2;
    while (options_begin < argc && !std::string_view(argv[options_begin]).starts_with("--")) ++options_begin;
    if (argc < 2 || options_begin > 5) {
        std::cerr << "usage: chunk_server DATA_DIR [ADDRESS:PORT [MAX_CONCURRENCY [RATE_MIB_S]]]"
                     " [--worker-poll=sleep|<N>us|busy] [--poll-workers=N]"
                     " [--append-sync=always|none]"
                     " [--disk-min-free-mib=N] [--disk-min-free-percent=N] [--disk-resume-mib=N]"
                     " [--rpc-workers=N]"
                     " [--meta-dir=PATH] [--meta-listen=HOST:PORT]"
                     " [--qos-data-syncs=N] [--qos-meta-yield-us=N]"
                     " [--meta-io-workers=N] [--meta-read-workers=N] [--meta-io-poll-us=N] [--meta-io-requests=N] [--meta-io-mib=N]"
                     " [--server-id=ID [--advertise=HOST:PORT]]\n";
        return EXIT_FAILURE;
    }
    const char* endpoint = options_begin > 2 ? argv[2] : "127.0.0.1:8080";
    int concurrency = 64;
    if (options_begin > 3) {
        const std::string_view value(argv[3]);
        const auto [end, ec] = std::from_chars(value.data(), value.data() + value.size(), concurrency);
        if (ec != std::errc{} || end != value.data() + value.size() || concurrency < 1) {
            std::cerr << "invalid max concurrency\n";
            return EXIT_FAILURE;
        }
    }
    std::uint64_t rate = chunkstore::TrafficLimiter::default_rate;
    if (options_begin == 5) {
        std::uint64_t mib = 0;
        const std::string_view value(argv[4]);
        const auto [end, ec] = std::from_chars(value.data(), value.data() + value.size(), mib);
        if (ec != std::errc{} || end != value.end() || !mib || mib > (UINT64_MAX >> 20)) {
            std::cerr << "invalid traffic rate in MiB/s\n";
            return EXIT_FAILURE;
        }
        rate = mib << 20;
    }
    try {
        std::optional<std::string> server_id;
        std::optional<std::string> advertised_endpoint;
        std::optional<std::string> admin_listen;
        std::optional<std::string> custom_meta_dir;
        std::optional<std::string> meta_listen;
        std::string admin_token;
        std::optional<chunkstore::AppendSync> append_sync;
        chunkstore::fha::MetaIoOptions meta_io;
        chunkstore::MetaspaceQoS::Options qos_options;
        chunkstore::DiskCapacity::Options disk_options;
        unsigned rpc_workers = std::clamp(2 * std::thread::hardware_concurrency(), 16u, 32u);
        unsigned group_sync_us = 0;
        bool group_sync_allow_syncfs = false;
        unsigned meta_flags = 0;
        std::vector<char*> polling_arguments;
        for (int i = options_begin; i < argc; ++i) {
            const std::string_view argument = argv[i];
            constexpr std::string_view id_flag = "--server-id=";
            constexpr std::string_view advertise_flag = "--advertise=";
            constexpr std::string_view sync_flag = "--append-sync=";
            const auto meta_option = [&](std::string_view prefix, unsigned bit, std::uint64_t limit, auto& output, bool allow_zero = false) {
                if (!argument.starts_with(prefix)) return false;
                const auto value = argument.substr(prefix.size());
                std::uint64_t parsed = 0;
                const auto [end, ec] = std::from_chars(value.data(), value.data() + value.size(), parsed);
                if ((meta_flags & bit) || ec != std::errc{} || end != value.end() || (!parsed && !allow_zero) || parsed > limit)
                    throw std::invalid_argument("invalid or duplicate " + std::string(prefix));
                meta_flags |= bit; output = parsed;
                return true;
            };
            std::uint64_t meta_mib = 0;
            if (argument.starts_with(id_flag) && !server_id) {
                server_id = argument.substr(id_flag.size());
            } else if (argument.starts_with(advertise_flag) && !advertised_endpoint) {
                advertised_endpoint = argument.substr(advertise_flag.size());
            } else if (argument.starts_with("--admin-listen=") && !admin_listen) {
                admin_listen = argument.substr(std::string_view("--admin-listen=").size());
            } else if (argument.starts_with("--admin-token=")) {
                admin_token = std::string(argument.substr(std::string_view("--admin-token=").size()));
            } else if (argument.starts_with("--meta-dir=") && !custom_meta_dir) {
                custom_meta_dir = std::string(argument.substr(std::string_view("--meta-dir=").size()));
                if (custom_meta_dir->empty()) throw std::invalid_argument("--meta-dir requires a nonempty path");
            } else if (argument.starts_with("--meta-listen=") && !meta_listen) {
                meta_listen = std::string(argument.substr(std::string_view("--meta-listen=").size()));
                if (meta_listen->empty()) throw std::invalid_argument("--meta-listen requires HOST:PORT");
            } else if (argument.starts_with(sync_flag)) {
                if (append_sync) throw std::invalid_argument("duplicate --append-sync");
                const auto value = argument.substr(sync_flag.size());
                if (value == "always") append_sync = chunkstore::AppendSync::Always;
                else if (value == "none") append_sync = chunkstore::AppendSync::None;
                else throw std::invalid_argument("--append-sync expects always or none");
            } else if (meta_option("--disk-min-free-mib=", 64, UINT64_MAX >> 20, meta_mib, true)) {
                disk_options.min_free_bytes = meta_mib << 20;
            } else if (meta_option("--disk-min-free-percent=", 128, 99, disk_options.min_free_percent, true)) {
            } else if (meta_option("--disk-resume-mib=", 256, UINT64_MAX >> 20, meta_mib, true)) {
                disk_options.resume_bytes = meta_mib << 20;
            } else if (meta_option("--qos-data-syncs=", 512, 256, qos_options.max_concurrent_data_syncs, true)) {
            } else if (meta_option("--qos-meta-yield-us=", 1024, 100000, qos_options.meta_yield_us, true)) {
            } else if (meta_option("--group-sync-us=", 2048, 10000, group_sync_us, true)) {
            } else if (argument == "--group-sync-allow-syncfs") {
                group_sync_allow_syncfs = true;
            } else if (meta_option("--meta-io-workers=", 1, 64, meta_io.workers)) {
            } else if (meta_option("--rpc-workers=", 32, 256, rpc_workers)) {
                if (rpc_workers < 4) throw std::invalid_argument("--rpc-workers requires 4..256");
            } else if (meta_option("--meta-read-workers=", 8, 64, meta_io.read_workers, true)) {
            } else if (meta_option("--meta-io-poll-us=", 16, 1000, meta_io.idle_poll_us, true)) {
            } else if (meta_option("--meta-io-requests=", 2, UINT_MAX, meta_io.max_requests)) {
            } else if (meta_option("--meta-io-mib=", 4, UINT64_MAX >> 20, meta_mib)) {
                meta_io.max_bytes = meta_mib << 20;
            } else {
                polling_arguments.push_back(argv[i]);
            }
        }
        if (server_id && (server_id->empty() || server_id->size() > 64 ||
            server_id->find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_.-") !=
                std::string::npos)) {
            throw std::invalid_argument("--server-id must be 1..64 letters, digits, dots, underscores or hyphens");
        }
        if (advertised_endpoint && (!server_id || advertised_endpoint->empty())) {
            throw std::invalid_argument("--advertise requires --server-id and a nonempty HOST:PORT");
        }
        // A worker can sleep in fdatasync. Give unrelated chunk IDs more lanes
        // than CPU cores, bounded by the configured number of outstanding RPCs.
        const auto workers = std::min(static_cast<unsigned>(concurrency),
            4 * std::clamp(std::thread::hardware_concurrency(), 4u, 16u));
        const auto polling = parse_polling(polling_arguments, workers);
        const auto sync = append_sync.value_or(chunkstore::AppendSync::Always);
        const std::filesystem::path data_dir(argv[1]);
        const std::filesystem::path meta_dir = custom_meta_dir
            ? std::filesystem::path(*custom_meta_dir)
            : (data_dir / ".meta_space");
        qos_options.same_device = chunkstore::MetaspaceQoS::shares_device(data_dir, meta_dir);
        auto qos = std::make_shared<chunkstore::MetaspaceQoS>(qos_options);
        auto traffic = std::make_shared<chunkstore::TrafficLimiter>(rate);
        chunkstore::ChunkStore store(data_dir, rate, sync, traffic);
        store.configure_qos(qos);
        store.configure_group_sync(group_sync_us, group_sync_allow_syncfs);
        std::shared_ptr<chunkstore::DiskCapacity> disk_capacity;
        // Standalone nodes without heartbeat or a configured guard have no
        // consumer for capacity sampling. Registered nodes collect by default.
        if (server_id || disk_options.min_free_bytes || disk_options.min_free_percent)
            disk_capacity = std::make_shared<chunkstore::DiskCapacity>(data_dir, disk_options);
        store.configure_capacity(disk_capacity);
        std::cerr << "append-sync=" << (sync == chunkstore::AppendSync::Always ? "always" : "none (page-cache acknowledgement)")
                  << " meta-dir=" << meta_dir.string()
                  << " qos-same-device=" << (qos_options.same_device ? "true" : "false")
                  << " qos-data-syncs=" << qos_options.max_concurrent_data_syncs
                  << " qos-meta-yield-us=" << qos_options.meta_yield_us << '\n';
        meta_io.qos = qos;
        meta_io.express_accounting = [traffic](std::uint64_t bytes) { traffic->record_meta_express(bytes); };
        // Meta-space writes always persist their CAS records before replying,
        // independently of ordinary Chunk append-sync and PG recovery.
        chunkstore::fha::MetaService meta_service(meta_dir,
            [&](std::uint64_t bytes, std::stop_token stop) { return store.traffic().acquire(chunkstore::TrafficLane::Trash, bytes, stop); }, meta_io);
        std::shared_ptr<chunkstore::DiskCapacity> meta_disk_capacity = disk_capacity;
        if (custom_meta_dir && disk_capacity) {
            const auto canon_data = std::filesystem::canonical(data_dir);
            const auto canon_meta = std::filesystem::canonical(meta_dir);
            const auto rel = canon_meta.lexically_relative(canon_data);
            const bool is_nested = !rel.empty() && *rel.begin() != "..";
            if (qos_options.same_device) {
                if (!is_nested) disk_capacity->add_root(canon_meta);
            } else {
                meta_disk_capacity = std::make_shared<chunkstore::DiskCapacity>(canon_meta, disk_options);
            }
        }
        meta_service.store().configure_capacity(meta_disk_capacity);
        std::cerr << "meta-io-workers=" << meta_io.workers << " read-workers=" << meta_io.read_workers
                  << " idle-poll-us=" << meta_io.idle_poll_us << " max-requests/worker=" << meta_io.max_requests
                  << " max-bytes/worker=" << meta_io.max_bytes << '\n';
        auto service = chunkstore::make_chunk_service(store, workers, static_cast<unsigned>(concurrency), polling, &meta_service.store());
        std::unique_ptr<chunkstore::VolumeManager> volumes;
        std::unique_ptr<chunkstore::FServerStatusService> heartbeat;
        if (server_id) {
            volumes = std::make_unique<chunkstore::VolumeManager>(data_dir, advertised_endpoint.value_or(endpoint),
                store, meta_service.store(), disk_capacity, traffic, disk_options, sync);
            heartbeat = std::make_unique<chunkstore::FServerStatusService>(
                *server_id, advertised_endpoint.value_or(endpoint), &store, &meta_service.store(), volumes.get());
        }
        brpc::FLAGS_max_body_size = (server_id ? 16 * 1024 * 1024 : chunkstore::max_rpc_payload) + 64 * 1024;
        brpc::Server server;
        if (server.AddService(service.get(), brpc::SERVER_DOESNT_OWN_SERVICE) != 0) {
            return EXIT_FAILURE;
        }
        if (server.AddService(&meta_service, brpc::SERVER_DOESNT_OWN_SERVICE) != 0) {
            return EXIT_FAILURE;
        }
        if (heartbeat && server.AddService(heartbeat.get(), brpc::SERVER_DOESNT_OWN_SERVICE) != 0) {
            return EXIT_FAILURE;
        }
        brpc::ServerOptions options;
        // Dispatch no longer waits for disk I/O. bRPC's default is host CPU
        // count + 1, which can create hundreds of workers inside a small CPU
        // quota. Keep this separate from blocking storage concurrency.
        options.num_threads = rpc_workers;
        std::cerr << "rpc-workers=" << rpc_workers << '\n';
        options.has_builtin_services = false;
        options.enabled_protocols = "baidu_std";
        // Admission caps are separate for online RPCs, repair commands and inbound blocks.
        options.max_concurrency = 0;
        if (server.Start(endpoint, &options) != 0) {
            return EXIT_FAILURE;
        }
        std::unique_ptr<brpc::Server> dedicated_meta_server;
        if (meta_listen) {
            dedicated_meta_server = std::make_unique<brpc::Server>();
            if (dedicated_meta_server->AddService(&meta_service, brpc::SERVER_DOESNT_OWN_SERVICE) != 0) {
                return EXIT_FAILURE;
            }
            brpc::ServerOptions meta_rpc_opts;
            meta_rpc_opts.num_threads = std::clamp(meta_io.workers, 4u, 16u);
            meta_rpc_opts.has_builtin_services = false;
            meta_rpc_opts.enabled_protocols = "baidu_std";
            meta_rpc_opts.max_concurrency = 0;
            if (dedicated_meta_server->Start(meta_listen->c_str(), &meta_rpc_opts) != 0) {
                return EXIT_FAILURE;
            }
            std::cerr << "meta-listen=" << *meta_listen << '\n';
        }
        std::unique_ptr<chunkstore::admin::Server> admin;
        if (admin_listen && !admin_listen->empty()) {
            admin = std::make_unique<chunkstore::admin::Server>(
                *admin_listen, "chunk_server", server_id.value_or("standalone"), admin_token);
            admin->route("GET", "/readyz", [disk_capacity](const chunkstore::admin::HttpRequest&) {
                const bool ok = !disk_capacity || (disk_capacity->status().healthy && disk_capacity->status().write_allowed);
                return chunkstore::admin::HttpResponse::json(ok ? 200 : 503,
                    std::string("{\"ready\":") + (ok ? "true" : "false") + "}\n");
            });
            admin->route("GET", "/v1/status", [server_id, endpoint, meta_dir, meta_listen, traffic, qos, disk_capacity, &store, &admin](const chunkstore::admin::HttpRequest&) {
                const auto ts = traffic->stats();
                const auto qs = qos->stats();
                std::ostringstream out;
                out << "{\"role\":\"chunk_server\",\"server_id\":" << chunkstore::admin::json_quote(server_id.value_or("standalone"))
                    << ",\"endpoint\":" << chunkstore::admin::json_quote(endpoint)
                    << ",\"meta_dir\":" << chunkstore::admin::json_quote(meta_dir.string())
                    << ",\"meta_endpoint\":" << chunkstore::admin::json_quote(meta_listen.value_or(endpoint))
                    << ",\"uptime_seconds\":" << admin->uptime_seconds()
                    << ",\"traffic\":{\"bytes_per_second\":" << ts.bytes_per_second
                    << ",\"granted_meta_express\":" << ts.meta_express_granted
                    << ",\"granted_online\":" << ts.granted[0]
                    << ",\"granted_trash\":" << ts.granted[1]
                    << ",\"granted_copy_normal\":" << ts.granted[2]
                    << ",\"granted_copy_high\":" << ts.granted[3]
                    << ",\"granted_copy_low\":" << ts.granted[4]
                    << ",\"pending_online\":" << ts.pending[0] << "}"
                    << ",\"metaspace_qos\":{\"same_device\":" << (qs.same_device ? "true" : "false")
                    << ",\"max_concurrent_data_syncs\":" << qs.max_concurrent_data_syncs
                    << ",\"meta_yield_us\":" << qs.meta_yield_us
                    << ",\"inflight_meta_writes\":" << qs.inflight_meta_writes
                    << ",\"inflight_data_syncs\":" << qs.inflight_data_syncs
                    << ",\"meta_writes_total\":" << qs.meta_writes_total
                    << ",\"meta_reads_total\":" << qs.meta_reads_total
                    << ",\"meta_write_bytes_total\":" << qs.meta_write_bytes_total
                    << ",\"meta_write_latency_us_total\":" << qs.meta_write_latency_us_total
                    << ",\"meta_write_max_latency_us\":" << qs.meta_write_max_latency_us
                    << ",\"meta_slow_writes_total\":" << qs.meta_slow_writes_total
                    << ",\"throttled_data_writes_total\":" << qs.throttled_data_writes_total
                    << ",\"data_yield_us_total\":" << qs.data_yield_us_total << "}";
                const auto gs = store.group_sync_stats();
                out << ",\"group_sync\":{\"window_us\":" << gs.window_us
                    << ",\"batches_total\":" << gs.batches_total
                    << ",\"coalesced_requests_total\":" << gs.coalesced_requests_total
                    << ",\"syncfs_calls_total\":" << gs.syncfs_calls_total << "}"
                    << ",\"tombstones\":{\"active\":" << store.inventory().tombstone_count()
                    << ",\"log_bytes\":" << store.inventory().tombstone_log_bytes() << "}";
                if (disk_capacity) {
                    const auto ds = disk_capacity->status();
                    out << ",\"disk\":{\"healthy\":" << (ds.healthy ? "true" : "false")
                        << ",\"write_allowed\":" << (ds.write_allowed ? "true" : "false")
                        << ",\"total_bytes\":" << ds.total_bytes
                        << ",\"available_bytes\":" << ds.available_bytes
                        << ",\"allocated_bytes\":" << ds.allocated_bytes
                        << ",\"trash_bytes\":" << ds.trash_bytes
                        << ",\"meta_bytes\":" << ds.meta_bytes
                        << ",\"files\":" << ds.files
                        << ",\"rejections\":" << ds.rejections << "}";
                }
                out << "}\n";
                return chunkstore::admin::HttpResponse::json(200, out.str());
            });
            admin->route("GET", "/metrics", [traffic, qos, disk_capacity, &store, &admin](const chunkstore::admin::HttpRequest&) {
                const auto ts = traffic->stats();
                const auto qs = qos->stats();
                static constexpr const char* lanes[5] = {"online", "trash", "copy_normal", "copy_high", "copy_low"};
                std::ostringstream m;
                m << "# TYPE fstore_fserver_traffic_rate_bytes_per_second gauge\n"
                  << "fstore_fserver_traffic_rate_bytes_per_second " << ts.bytes_per_second << "\n"
                  << "# TYPE fstore_fserver_tombstones_total gauge\n"
                  << "fstore_fserver_tombstones_total " << store.inventory().tombstone_count() << "\n"
                  << "# TYPE fstore_fserver_tombstone_log_bytes gauge\n"
                  << "fstore_fserver_tombstone_log_bytes " << store.inventory().tombstone_log_bytes() << "\n"
                  << "# TYPE fstore_fserver_traffic_granted_bytes_total counter\n"
                  << "fstore_fserver_traffic_granted_bytes_total{lane=\"meta_express\"} " << ts.meta_express_granted << "\n";
                for (int i = 0; i < 5; ++i) {
                    m << "fstore_fserver_traffic_granted_bytes_total{lane=\"" << lanes[i] << "\"} " << ts.granted[i] << "\n";
                }
                m << "# TYPE fstore_fserver_traffic_pending_bytes gauge\n";
                for (int i = 0; i < 5; ++i) {
                    m << "fstore_fserver_traffic_pending_bytes{lane=\"" << lanes[i] << "\"} " << ts.pending[i] << "\n";
                }
                m << "# TYPE fstore_fserver_qos_same_device gauge\n"
                  << "fstore_fserver_qos_same_device " << (qs.same_device ? 1 : 0) << "\n"
                  << "# TYPE fstore_fserver_metaspace_inflight_writes gauge\n"
                  << "fstore_fserver_metaspace_inflight_writes " << qs.inflight_meta_writes << "\n"
                  << "# TYPE fstore_fserver_qos_inflight_data_syncs gauge\n"
                  << "fstore_fserver_qos_inflight_data_syncs " << qs.inflight_data_syncs << "\n"
                  << "# TYPE fstore_fserver_metaspace_writes_total counter\n"
                  << "fstore_fserver_metaspace_writes_total " << qs.meta_writes_total << "\n"
                  << "# TYPE fstore_fserver_metaspace_reads_total counter\n"
                  << "fstore_fserver_metaspace_reads_total " << qs.meta_reads_total << "\n"
                  << "# TYPE fstore_fserver_metaspace_write_bytes_total counter\n"
                  << "fstore_fserver_metaspace_write_bytes_total " << qs.meta_write_bytes_total << "\n"
                  << "# TYPE fstore_fserver_metaspace_write_latency_us_total counter\n"
                  << "fstore_fserver_metaspace_write_latency_us_total " << qs.meta_write_latency_us_total << "\n"
                  << "# TYPE fstore_fserver_metaspace_write_max_latency_us gauge\n"
                  << "fstore_fserver_metaspace_write_max_latency_us " << qs.meta_write_max_latency_us << "\n"
                  << "# TYPE fstore_fserver_metaspace_slow_writes_total counter\n"
                  << "fstore_fserver_metaspace_slow_writes_total " << qs.meta_slow_writes_total << "\n"
                  << "# TYPE fstore_fserver_qos_throttled_data_writes_total counter\n"
                  << "fstore_fserver_qos_throttled_data_writes_total " << qs.throttled_data_writes_total << "\n"
                  << "# TYPE fstore_fserver_qos_data_yield_us_total counter\n"
                  << "fstore_fserver_qos_data_yield_us_total " << qs.data_yield_us_total << "\n";
                const auto gs = store.group_sync_stats();
                m << "# TYPE fstore_fserver_group_sync_window_us gauge\n"
                  << "fstore_fserver_group_sync_window_us " << gs.window_us << "\n"
                  << "# TYPE fstore_fserver_group_sync_batches_total counter\n"
                  << "fstore_fserver_group_sync_batches_total " << gs.batches_total << "\n"
                  << "# TYPE fstore_fserver_group_sync_coalesced_requests_total counter\n"
                  << "fstore_fserver_group_sync_coalesced_requests_total " << gs.coalesced_requests_total << "\n"
                  << "# TYPE fstore_fserver_group_sync_syncfs_calls_total counter\n"
                  << "fstore_fserver_group_sync_syncfs_calls_total " << gs.syncfs_calls_total << "\n";
                if (disk_capacity) {
                    const auto ds = disk_capacity->status();
                    m << "# TYPE fstore_fserver_disk_healthy gauge\n"
                      << "fstore_fserver_disk_healthy " << (ds.healthy ? 1 : 0) << "\n"
                      << "# TYPE fstore_fserver_disk_write_allowed gauge\n"
                      << "fstore_fserver_disk_write_allowed " << (ds.write_allowed ? 1 : 0) << "\n"
                      << "# TYPE fstore_fserver_disk_total_bytes gauge\n"
                      << "fstore_fserver_disk_total_bytes " << ds.total_bytes << "\n"
                      << "# TYPE fstore_fserver_disk_available_bytes gauge\n"
                      << "fstore_fserver_disk_available_bytes " << ds.available_bytes << "\n"
                      << "# TYPE fstore_fserver_disk_allocated_bytes gauge\n"
                      << "fstore_fserver_disk_allocated_bytes " << ds.allocated_bytes << "\n"
                      << "# TYPE fstore_fserver_disk_trash_bytes gauge\n"
                      << "fstore_fserver_disk_trash_bytes " << ds.trash_bytes << "\n"
                      << "# TYPE fstore_fserver_disk_meta_bytes gauge\n"
                      << "fstore_fserver_disk_meta_bytes " << ds.meta_bytes << "\n"
                      << "# TYPE fstore_fserver_disk_rejections_total counter\n"
                      << "fstore_fserver_disk_rejections_total " << ds.rejections << "\n";
                }
                m << "# TYPE fstore_admin_requests_total counter\n"
                  << "fstore_admin_requests_total " << admin->total_requests() << "\n"
                  << "# TYPE fstore_uptime_seconds gauge\n"
                  << "fstore_uptime_seconds " << admin->uptime_seconds() << "\n";
                return chunkstore::admin::HttpResponse::text(200, m.str());
            });
            admin->route("POST", "/v1/ops/traffic", [traffic, server_id, &admin](const chunkstore::admin::HttpRequest& req) {
                const auto next_rate = chunkstore::admin::json_get_u64(req.body, "bytes_per_second");
                if (!next_rate || *next_rate == 0) {
                    return chunkstore::admin::HttpResponse::error(400, "positive bytes_per_second required");
                }
                traffic->set_rate(*next_rate);
                admin->audit().record(req.remote_addr, "local_set_traffic", server_id.value_or("standalone"),
                                      "bytes_per_second=" + std::to_string(*next_rate), true);
                return chunkstore::admin::HttpResponse::json(200, "{\"ok\":true,\"bytes_per_second\":" + std::to_string(*next_rate) + "}\n");
            });
            admin->route("POST", "/v1/ops/tombstones/gc", [&store, server_id, &admin](const chunkstore::admin::HttpRequest& req) {
                const auto cutoff = chunkstore::admin::json_get_u64(req.body, "before_unix_ms").value_or(0);
                try {
                    const auto purged = store.inventory().compact_tombstones(cutoff);
                    admin->audit().record(req.remote_addr, "tombstone_gc", server_id.value_or("standalone"),
                                          "before_unix_ms=" + std::to_string(cutoff) + ",purged=" + std::to_string(purged), true);
                    return chunkstore::admin::HttpResponse::json(
                        200, "{\"ok\":true,\"purged\":" + std::to_string(purged) +
                             ",\"remaining\":" + std::to_string(store.inventory().tombstone_count()) +
                             ",\"log_bytes\":" + std::to_string(store.inventory().tombstone_log_bytes()) + "}\n");
                } catch (const std::exception& e) {
                    admin->audit().record(req.remote_addr, "tombstone_gc", server_id.value_or("standalone"),
                                          "before_unix_ms=" + std::to_string(cutoff), false, e.what());
                    return chunkstore::admin::HttpResponse::error(500, e.what());
                }
            });
            admin->start();
            std::cerr << "admin-http=" << admin->bound_address() << '\n';
        }
        server.RunUntilAskedToQuit();
        if (dedicated_meta_server) {
            dedicated_meta_server->Stop(0);
            dedicated_meta_server->Join();
        }
        if (admin) admin->stop();
        return EXIT_SUCCESS;
    } catch (const std::exception& e) {
        std::cerr << e.what() << '\n';
        return EXIT_FAILURE;
    }
}
