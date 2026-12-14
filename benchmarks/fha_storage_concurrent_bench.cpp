#include "common/metaspace.hpp"
// Independent metadata append+Stat streams, with real fsync on every append.
// Usage: fha_storage_concurrent_bench [threads=8] [operations/thread=256]
#include "fha/fha_storage.hpp"
#include <algorithm>
#include <barrier>
#include <chrono>
#include <filesystem>
#include <iostream>
#include <thread>
#include <vector>
#include <unistd.h>

int main(int argc, char** argv) {
    const unsigned threads = argc > 1 ? std::stoul(argv[1]) : 8;
    const unsigned operations = argc > 2 ? std::stoul(argv[2]) : 256;
    if (!threads || threads > 64 || !operations || operations > 2048) return 2;
    char name[] = "/tmp/fha-storage-concurrent-bench-XXXXXX";
    if (!mkdtemp(name)) return 1;
    try {
        constexpr std::uint64_t bytes = 4096;
        struct Result { double p50 = 0, p99 = 0; std::exception_ptr error; };
        std::vector<Result> results(threads);
        double seconds = 0;
        {
            chunkstore::fha::FileReplica file(name, true);
            for (unsigned i = 0; i < threads; ++i) file.create_journal(chunkstore::ChunkId{1, 255, i}.str(), bytes * operations);
            std::barrier start(threads + 1);
            std::vector<std::thread> workers;
            for (unsigned i = 0; i < threads; ++i) workers.emplace_back([&, i] {
                // Payload and latency samples are allocated/freed by this worker.
                const auto id = chunkstore::ChunkId{1, 255, i}.str();
                std::string data(bytes, 'v'); data.replace(0, 4, "FJM1");
                std::vector<double> latency; latency.reserve(operations);
                try { file.head(id); } catch (...) { results[i].error = std::current_exception(); }
                start.arrive_and_wait();
                if (results[i].error) return;
                try {
                    for (unsigned n = 0; n < operations; ++n) {
                        const auto begin = std::chrono::steady_clock::now();
                        file.access(id, 0, true, [&] { file.write(id, n * bytes, data); });
                        if (file.head(id).length != (n + 1) * bytes) throw std::runtime_error("incorrect tail");
                        latency.push_back(std::chrono::duration<double, std::micro>(std::chrono::steady_clock::now() - begin).count());
                    }
                    std::sort(latency.begin(), latency.end());
                    results[i].p50 = latency[operations / 2]; results[i].p99 = latency[(operations * 99) / 100];
                } catch (...) { results[i].error = std::current_exception(); }
            });
            const auto begin = std::chrono::steady_clock::now(); start.arrive_and_wait();
            for (auto& worker : workers) worker.join();
            seconds = std::chrono::duration<double>(std::chrono::steady_clock::now() - begin).count();
        }
        double p50 = 0, p99 = 0;
        for (const auto& result : results) {
            if (result.error) std::rethrow_exception(result.error);
            p50 += result.p50; p99 = std::max(p99, result.p99);
        }
        std::cout << "{\"threads\":" << threads << ",\"operations_per_thread\":" << operations
                  << ",\"bytes\":" << bytes << ",\"fsync\":true,\"ops_per_second\":" << threads * operations / seconds
                  << ",\"mean_worker_p50_us\":" << p50 / threads << ",\"max_worker_p99_us\":" << p99 << "}\n";
        std::filesystem::remove_all(name);
    } catch (const std::exception& e) {
        std::cerr << e.what() << '\n'; std::filesystem::remove_all(name); return 1;
    }
}
