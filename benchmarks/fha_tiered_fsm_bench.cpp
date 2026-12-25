#include "fha/fha_fsm.hpp"

#include <algorithm>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <random>
#include <sstream>
#include <string>
#include <unistd.h>
#include <vector>

using namespace chunkstore::fha;
using Clock = std::chrono::steady_clock;

namespace {

std::uint64_t read_rss_kib() {
    std::ifstream in("/proc/self/status");
    std::string line;
    while (std::getline(in, line)) {
        if (line.starts_with("VmRSS:")) {
            std::istringstream iss(line.substr(6));
            std::uint64_t kb = 0;
            iss >> kb;
            return kb;
        }
    }
    return 0;
}

double percentile_us(std::vector<double>& samples, double p) {
    if (samples.empty()) return 0.0;
    std::sort(samples.begin(), samples.end());
    const std::size_t idx = std::min<std::size_t>(
        samples.size() - 1,
        static_cast<std::size_t>(samples.size() * p));
    return samples[idx];
}

struct BenchResult {
    std::string mode;
    double write_qps = 0;
    double write_p50_us = 0, write_p99_us = 0;
    double hot_get_qps = 0;
    double hot_get_p50_us = 0, hot_get_p99_us = 0;
    double cold_get_qps = 0;
    double cold_get_p50_us = 0, cold_get_p99_us = 0;
    double scan_qps = 0;
    std::uint64_t logical_bytes = 0;
    std::uint64_t hot_ram_bytes = 0;
    std::uint64_t sst_bytes = 0;
    std::uint64_t flushes = 0;
    std::uint64_t compactions = 0;
    double cache_hit_rate = 0;
    std::int64_t rss_delta_kib = 0;
};

BenchResult run_bench(const std::string& label, KvFsmOptions opts, int num_keys, int val_size, int get_ops, int scan_ops) {
    const std::uint64_t rss_before = read_rss_kib();
    KvFsm fsm(std::move(opts));
    std::vector<std::string> keys;
    keys.reserve(num_keys);
    for (int i = 0; i < num_keys; ++i) {
        std::ostringstream oss;
        oss << "meta/bucket-01/obj-" << std::setw(8) << std::setfill('0') << i;
        keys.push_back(oss.str());
    }
    const std::string val(val_size, 'V');

    // 1. Write phase
    std::vector<double> w_lat;
    w_lat.reserve(num_keys);
    const auto w_start = Clock::now();
    for (int i = 0; i < num_keys; ++i) {
        const auto cmd = encode_set(keys[i], val);
        const auto t0 = Clock::now();
        fsm.apply(static_cast<std::uint64_t>(i + 1), cmd);
        const auto t1 = Clock::now();
        w_lat.push_back(std::chrono::duration<double, std::micro>(t1 - t0).count());
    }
    const double w_sec = std::chrono::duration<double>(Clock::now() - w_start).count();

    // 2. Hot random Get phase (top 5% keys -> hits MemTable / LRU Block Cache)
    std::mt19937_64 rng(42);
    const int hot_span = std::max(1, num_keys / 20);
    std::uniform_int_distribution<int> hot_dist(0, hot_span - 1);
    std::vector<double> hg_lat;
    hg_lat.reserve(get_ops);
    const auto hg_start = Clock::now();
    for (int i = 0; i < get_ops; ++i) {
        const auto& k = keys[hot_dist(rng)];
        const auto t0 = Clock::now();
        auto v = fsm.get(k);
        const auto t1 = Clock::now();
        if (!v || v->size() != static_cast<std::size_t>(val_size)) std::abort();
        hg_lat.push_back(std::chrono::duration<double, std::micro>(t1 - t0).count());
    }
    const double hg_sec = std::chrono::duration<double>(Clock::now() - hg_start).count();

    // 3. Cold uniform random Get phase (all keys)
    std::uniform_int_distribution<int> cold_dist(0, num_keys - 1);
    std::vector<double> cg_lat;
    cg_lat.reserve(get_ops);
    const auto cg_start = Clock::now();
    for (int i = 0; i < get_ops; ++i) {
        const auto& k = keys[cold_dist(rng)];
        const auto t0 = Clock::now();
        auto v = fsm.get(k);
        const auto t1 = Clock::now();
        if (!v || v->size() != static_cast<std::size_t>(val_size)) std::abort();
        cg_lat.push_back(std::chrono::duration<double, std::micro>(t1 - t0).count());
    }
    const double cg_sec = std::chrono::duration<double>(Clock::now() - cg_start).count();

    // 4. Range Scan phase (100 keys/call)
    const auto s_start = Clock::now();
    for (int i = 0; i < scan_ops; ++i) {
        const auto& start_k = keys[cold_dist(rng)];
        auto rows = fsm.scan("meta/bucket-01/", start_k, 100);
        if (rows.empty() && start_k != keys.back()) std::abort();
    }
    const double s_sec = std::chrono::duration<double>(Clock::now() - s_start).count();

    const auto cap = fsm.capacity();
    const auto ts = fsm.tiered_stats();
    const std::uint64_t rss_after = read_rss_kib();

    BenchResult r;
    r.mode = label;
    r.write_qps = num_keys / w_sec;
    r.write_p50_us = percentile_us(w_lat, 0.50);
    r.write_p99_us = percentile_us(w_lat, 0.99);
    r.hot_get_qps = get_ops / hg_sec;
    r.hot_get_p50_us = percentile_us(hg_lat, 0.50);
    r.hot_get_p99_us = percentile_us(hg_lat, 0.99);
    r.cold_get_qps = get_ops / cg_sec;
    r.cold_get_p50_us = percentile_us(cg_lat, 0.50);
    r.cold_get_p99_us = percentile_us(cg_lat, 0.99);
    r.scan_qps = scan_ops / s_sec;
    r.logical_bytes = cap.key_bytes + cap.value_bytes;
    r.hot_ram_bytes = cap.estimated_bytes;
    r.sst_bytes = ts.sst_bytes;
    r.flushes = ts.flushes_total;
    r.compactions = ts.compactions_total;
    const auto total_cache = ts.block_cache_hits + ts.block_cache_misses;
    r.cache_hit_rate = total_cache ? (100.0 * ts.block_cache_hits / total_cache) : 0.0;
    r.rss_delta_kib = static_cast<std::int64_t>(rss_after) - static_cast<std::int64_t>(rss_before);
    return r;
}

void print_result(const BenchResult& r) {
    std::cout << std::fixed << std::setprecision(1)
              << "=== Mode: " << r.mode << " ===\n"
              << "  Write:    " << r.write_qps << " ops/s  (P50=" << r.write_p50_us << " us, P99=" << r.write_p99_us << " us)\n"
              << "  Hot Get:  " << r.hot_get_qps << " ops/s  (P50=" << r.hot_get_p50_us << " us, P99=" << r.hot_get_p99_us << " us)\n"
              << "  Cold Get: " << r.cold_get_qps << " ops/s  (P50=" << r.cold_get_p50_us << " us, P99=" << r.cold_get_p99_us << " us)\n"
              << "  Scan(100):" << r.scan_qps << " scans/s\n"
              << "  Memory:   logical=" << (r.logical_bytes / 1024.0 / 1024.0) << " MiB"
              << ", hot_ram=" << (r.hot_ram_bytes / 1024.0 / 1024.0) << " MiB"
              << ", sst_disk=" << (r.sst_bytes / 1024.0 / 1024.0) << " MiB"
              << ", rss_delta=" << (r.rss_delta_kib / 1024.0) << " MiB\n"
              << "  LSM:      flushes=" << r.flushes
              << ", compactions=" << r.compactions
              << ", block_cache_hit_rate=" << r.cache_hit_rate << "%\n";
}

} // namespace

int main(int argc, char** argv) {
    const int num_keys = (argc > 1) ? std::stoi(argv[1]) : 50000;
    const int val_size = (argc > 2) ? std::stoi(argv[2]) : 512;
    const int get_ops  = (argc > 3) ? std::stoi(argv[3]) : 20000;
    const int scan_ops = (argc > 4) ? std::stoi(argv[4]) : 500;

    std::cout << "Benchmarking KvFsm Memory vs Tiered: keys=" << num_keys
              << ", val_bytes=" << val_size
              << ", get_ops=" << get_ops
              << ", scan_ops=" << scan_ops << "\n";

    KvFsmOptions mem_opts;
    mem_opts.mode = FsmMode::Memory;
    const auto mem_res = run_bench("memory", mem_opts, num_keys, val_size, get_ops, scan_ops);
    print_result(mem_res);

    auto dir = std::filesystem::temp_directory_path() / ("fha-tiered-bench-" + std::to_string(::getpid()));
    std::error_code ec;
    std::filesystem::remove_all(dir, ec);
    KvFsmOptions tiered_opts;
    tiered_opts.mode = FsmMode::Tiered;
    tiered_opts.memtable_flush_bytes = 2ULL * 1024 * 1024;
    tiered_opts.block_cache_bytes = 8ULL * 1024 * 1024;
    tiered_opts.l0_compaction_trigger = 4;
    tiered_opts.l1_target_file_bytes = 4ULL * 1024 * 1024;
    tiered_opts.sst_dir = dir;
    const auto tiered_res = run_bench("tiered (2MiB MemTable, 8MiB Cache)", tiered_opts, num_keys, val_size, get_ops, scan_ops);
    print_result(tiered_res);

    std::filesystem::remove_all(dir, ec);
    return 0;
}
