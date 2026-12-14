#include "common/metaspace.hpp"
// Append+Stat cost as a journal grows. Real FileReplica fsyncs remain enabled.
#include "fha/fha_storage.hpp"
#include <algorithm>
#include <chrono>
#include <filesystem>
#include <iostream>
#include <vector>
#include <unistd.h>
int main() {
    char name[] = "/tmp/fha-storage-bench-XXXXXX";
    if (!mkdtemp(name)) return 1;
    try {
        std::vector<double> latency; latency.reserve(1024);
        {
            const auto id = chunkstore::ChunkId{1, 255, 0}.str();
            chunkstore::fha::FileReplica file(name); file.create(id, 8 * 1024 * 1024);
            const std::string data(4096, 'v');
            for (unsigned i = 0; i < 1024; ++i) {
                const auto start = std::chrono::steady_clock::now();
                file.write(id, std::uint64_t(i) * data.size(), data);
                if (file.head(id).length != (i + 1) * data.size()) return 2;
                latency.push_back(std::chrono::duration<double, std::micro>(std::chrono::steady_clock::now() - start).count());
            }
        }
        const auto median = [&](std::size_t start, std::size_t count) {
            std::vector<double> sample(latency.begin() + start, latency.begin() + start + count);
            std::sort(sample.begin(), sample.end()); return sample[sample.size() / 2];
        };
        double total = 0; for (auto n : latency) total += n;
        std::cout << "{\"operations\":1024,\"append_bytes\":4096,\"fsync\":true,\"first128_p50_us\":" << median(0, 128)
                  << ",\"last128_p50_us\":" << median(896, 128) << ",\"all_p50_us\":" << median(0, 1024)
                  << ",\"ops_per_second\":" << 1024 * 1e6 / total << "}\n";
        std::filesystem::remove_all(name);
    } catch (const std::exception& e) { std::cerr << e.what() << '\n'; std::filesystem::remove_all(name); return 1; }
}
