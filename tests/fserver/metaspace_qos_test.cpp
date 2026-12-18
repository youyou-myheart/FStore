#include "common/metaspace.hpp"
#include "common/metaspace_qos.hpp"
#include "fha/fha_storage_rpc.hpp"
#include "fmeta/fmeta_runtime.hpp"
#include "fserver/chunk_store.hpp"
#include "fserver/traffic_limiter.hpp"

#include <brpc/server.h>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <future>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

#define REQUIRE(cond)                                                                             \
    do {                                                                                          \
        if (!(cond)) {                                                                            \
            std::fprintf(stderr, "REQUIRE failed at %s:%d: %s\n", __FILE__, __LINE__, #cond);     \
            std::abort();                                                                         \
        }                                                                                         \
    } while (0)

namespace {

using Clock = std::chrono::steady_clock;
using namespace std::chrono_literals;

struct TempDir {
    std::filesystem::path path;
    explicit TempDir(const char* prefix) {
        static std::atomic<unsigned> seq{0};
        path = std::filesystem::temp_directory_path() /
               (std::string(prefix) + "-" + std::to_string(::getpid()) + "-" +
                std::to_string(++seq));
        std::filesystem::remove_all(path);
        std::filesystem::create_directories(path);
    }
    ~TempDir() {
        std::error_code ec;
        std::filesystem::remove_all(path, ec);
    }
};

void test_express_lane_wakeup_and_metrics() {
    chunkstore::MetaspaceQoS::Options opts;
    opts.max_concurrent_data_syncs = 3;
    opts.meta_yield_us = 80000; // 80ms ceiling, should wake early when meta write ends
    opts.meta_grace_us = 200;
    opts.slow_meta_threshold_us = 5000;
    opts.same_device = true;

    chunkstore::MetaspaceQoS qos(opts);

    std::promise<void> entered_meta;
    auto meta_ready = entered_meta.get_future();

    std::thread meta_writer([&] {
        chunkstore::MetaspaceQoS::MetaWriteScope scope(&qos, 512);
        entered_meta.set_value();
        std::this_thread::sleep_for(8ms);
    });

    meta_ready.wait();
    const auto t0 = Clock::now();
    {
        chunkstore::MetaspaceQoS::DataSyncGuard data_guard(&qos, true);
    }
    const auto elapsed_ms =
        std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now() - t0).count();
    meta_writer.join();

    // Should wake promptly around ~8ms (well below the 80ms yield ceiling).
    REQUIRE(elapsed_ms >= 4);
    REQUIRE(elapsed_ms < 60);

    const auto st = qos.stats();
    REQUIRE(st.inflight_meta_writes == 0);
    REQUIRE(st.inflight_data_syncs == 0);
    REQUIRE(st.meta_writes_total == 1);
    REQUIRE(st.meta_write_bytes_total == 512);
    REQUIRE(st.meta_slow_writes_total == 1);
    REQUIRE(st.meta_write_max_latency_us >= 5000);
    REQUIRE(st.throttled_data_writes_total >= 1);
    REQUIRE(st.data_yield_us_total > 0);
}

void test_starvation_free_bounded_concurrency() {
    chunkstore::MetaspaceQoS::Options opts;
    opts.max_concurrent_data_syncs = 2;
    opts.meta_yield_us = 3000; // 3ms max yield per bulk write
    opts.meta_grace_us = 0;
    opts.same_device = true;

    chunkstore::MetaspaceQoS qos(opts);

    // Hold a continuous meta write for 25ms and verify bulk writers still make
    // bounded forward progress with concurrency narrowed to 1 (never >1 while meta active).
    std::atomic<bool> meta_active{true};
    std::atomic<unsigned> concurrent_bulk{0};
    std::atomic<unsigned> peak_bulk_during_meta{0};

    std::promise<void> started;
    std::thread meta_holder([&] {
        chunkstore::MetaspaceQoS::MetaWriteScope scope(&qos, 256);
        started.set_value();
        while (meta_active.load(std::memory_order_acquire)) {
            std::this_thread::sleep_for(1ms);
        }
    });
    started.get_future().wait();

    std::vector<std::thread> bulk_threads;
    std::atomic<unsigned> completed_bulk{0};
    for (int i = 0; i < 4; ++i) {
        bulk_threads.emplace_back([&] {
            chunkstore::MetaspaceQoS::DataSyncGuard guard(&qos, true);
            const auto cur = ++concurrent_bulk;
            auto prev = peak_bulk_during_meta.load(std::memory_order_relaxed);
            while (cur > prev &&
                   !peak_bulk_during_meta.compare_exchange_weak(prev, cur)) {}
            std::this_thread::sleep_for(2ms);
            --concurrent_bulk;
            ++completed_bulk;
        });
    }
    for (auto& t : bulk_threads) t.join();
    REQUIRE(completed_bulk.load() == 4);
    REQUIRE(peak_bulk_during_meta.load() == 1);

    meta_active.store(false, std::memory_order_release);
    meta_holder.join();

    // Once meta is idle, concurrent bulk permits expand back to max_concurrent_data_syncs (2).
    std::atomic<unsigned> peak_bulk_idle{0};
    bulk_threads.clear();
    for (int i = 0; i < 4; ++i) {
        bulk_threads.emplace_back([&] {
            chunkstore::MetaspaceQoS::DataSyncGuard guard(&qos, true);
            const auto cur = ++concurrent_bulk;
            auto prev = peak_bulk_idle.load(std::memory_order_relaxed);
            while (cur > prev && !peak_bulk_idle.compare_exchange_weak(prev, cur)) {}
            std::this_thread::sleep_for(4ms);
            --concurrent_bulk;
        });
    }
    for (auto& t : bulk_threads) t.join();
    REQUIRE(peak_bulk_idle.load() == 2);
}

void test_separate_device_zero_overhead_bypass() {
    chunkstore::MetaspaceQoS::Options opts;
    opts.max_concurrent_data_syncs = 1;
    opts.meta_yield_us = 50000;
    opts.same_device = false; // Separate --meta-dir NVMe/tmpfs device

    chunkstore::MetaspaceQoS qos(opts);
    chunkstore::MetaspaceQoS::MetaWriteScope scope(&qos, 128);

    const auto t0 = Clock::now();
    {
        chunkstore::MetaspaceQoS::DataSyncGuard g1(&qos, true);
        chunkstore::MetaspaceQoS::DataSyncGuard g2(&qos, true);
    }
    const auto elapsed_us =
        std::chrono::duration_cast<std::chrono::microseconds>(Clock::now() - t0).count();
    REQUIRE(elapsed_us < 10000);
    REQUIRE(qos.stats().throttled_data_writes_total == 0);
}

void test_live_meta_service_bypasses_saturated_traffic_limiter_and_bulk_syncs() {
    TempDir data_dir("fstore-qos-data");
    TempDir meta_dir("fstore-qos-meta");

    // Throttle bulk TrafficLimiter severely (8 KiB/s) and queue 512 KiB of bulk traffic
    // (~64 seconds of bulk backlog!) to prove MetaService Express Lane never waits on it.
    auto traffic = std::make_shared<chunkstore::TrafficLimiter>(8192);
    std::stop_source cancel_bulk;
    for (int i = 0; i < 4; ++i) {
        traffic->enqueue(chunkstore::TrafficLane::Online, 128 * 1024, [](bool) {},
                         cancel_bulk.get_token());
    }

    chunkstore::MetaspaceQoS::Options qos_opts;
    qos_opts.max_concurrent_data_syncs = 2;
    qos_opts.meta_yield_us = 4000;
    qos_opts.same_device = true;
    auto qos = std::make_shared<chunkstore::MetaspaceQoS>(qos_opts);

    chunkstore::ChunkStore data_store(data_dir.path, 8192, chunkstore::AppendSync::Always, traffic);
    data_store.configure_qos(qos);

    chunkstore::fha::MetaIoOptions meta_io;
    meta_io.workers = 4;
    meta_io.qos = qos;
    meta_io.express_accounting = [traffic](std::uint64_t bytes) {
        traffic->record_meta_express(bytes);
    };

    chunkstore::fha::MetaService meta_service(
        meta_dir.path,
        [traffic](std::uint64_t bytes, std::stop_token stop) {
            return traffic->acquire(chunkstore::TrafficLane::Trash, bytes, stop);
        },
        meta_io);

    brpc::Server server;
    REQUIRE(server.AddService(&meta_service, brpc::SERVER_DOESNT_OWN_SERVICE) == 0);
    brpc::ServerOptions srv_opts;
    srv_opts.num_threads = 4;
    srv_opts.has_builtin_services = false;
    srv_opts.enabled_protocols = "baidu_std";
    REQUIRE(server.Start("127.0.0.1:0", &srv_opts) == 0);
    const std::string endpoint =
        std::string("127.0.0.1:") + std::to_string(server.listen_address().port);

    // Hammer ChunkStore with concurrent fdatasync bulk writes while issuing FHA metaspace writes.
    std::atomic<bool> stop_bulk{false};
    std::vector<std::thread> bulk_writers;
    for (int w = 0; w < 4; ++w) {
        bulk_writers.emplace_back([&, w] {
            char id_buf[33];
            std::snprintf(id_buf, sizeof(id_buf), "0000000000000000010000000000000%d", w);
            const std::string chunk_id(id_buf);
            data_store.create_chunk(chunk_id, 64ULL << 20);
            const std::string payload(128 * 1024, static_cast<char>('a' + w));
            while (!stop_bulk.load(std::memory_order_relaxed)) {
                data_store.append(chunk_id, payload);
            }
        });
    }

    chunkstore::fha::RpcReplica replica(endpoint, 500);
    const std::string journal_id =
        chunkstore::ChunkId{chunkstore::ChunkId::sequence(1, 42),
                            chunkstore::metaspace::space_id, 1}
            .str();
    const auto t0 = Clock::now();
    replica.create_journal(journal_id, 1024 * 1024);
    std::uint64_t offset = 0;
    for (int i = 0; i < 20; ++i) {
        const std::string frame = "consensus-frame-" + std::to_string(i);
        chunkstore::fha::CompletionSignal sig;
        auto pending = replica.begin_append(journal_id, offset, frame, sig);
        for (;;) {
            const auto gen = sig.generation();
            if (pending->ready()) break;
            sig.wait(gen);
        }
        pending->finish();
        offset += frame.size();
    }
    const auto view = replica.read(journal_id);
    const auto elapsed_ms =
        std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now() - t0).count();

    stop_bulk.store(true, std::memory_order_relaxed);
    for (auto& t : bulk_writers) t.join();
    cancel_bulk.request_stop();

    REQUIRE(view.data.size() == offset);
    // 21 metaspace RPCs finished well under 2s despite a 64-second saturated TrafficLimiter backlog!
    REQUIRE(elapsed_ms < 2000);
    REQUIRE(traffic->stats().meta_express_granted > 0);
    const auto qs = qos->stats();
    REQUIRE(qs.inflight_meta_writes == 0);
    REQUIRE(qs.meta_writes_total >= 21);
    REQUIRE(qs.meta_reads_total >= 1);

    server.Stop(0);
    server.Join();
}

void test_fmeta_runtime_fha_options() {
    TempDir dir("fstore-fmeta-fha-opts");
    chunkstore::meta::Runtime::FhaOptions opts;
    opts.heartbeat_interval_ms = 250;
    opts.election_timeout_ms = 3000;
    opts.rpc_timeout_ms = 300;
    chunkstore::meta::Runtime runtime(dir.path / "meta", "m0", "cluster-qos",
                                      "127.0.0.1:19876", 2000ms, opts);
    chunkstore::meta::wire::MetaStatus st;
    runtime.status(st);
    REQUIRE(!st.ready());
    REQUIRE(st.node_id() == "m0");
}

} // namespace

int main() {
    test_express_lane_wakeup_and_metrics();
    test_starvation_free_bounded_concurrency();
    test_separate_device_zero_overhead_bypass();
    test_live_meta_service_bypasses_saturated_traffic_limiter_and_bulk_syncs();
    test_fmeta_runtime_fha_options();
    std::cout << "metaspace_qos_test: ALL 5 TESTS PASSED\n";
    return 0;
}
