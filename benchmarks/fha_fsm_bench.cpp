// Owner-thread FSM microbenchmark. Excludes network, quorum and storage IO.
// Usage: fha_fsm_bench [keys=200000]. Commands/lookup IDs are prepared before timing.
#include "fha/fha_fsm.hpp"
#include "common/chunk_id.hpp"
#include <algorithm>
#include <chrono>
#include <cstdio>
#include <iostream>
#include <numeric>
#include <vector>

int main(int argc, char** argv) {
    using namespace chunkstore::fha;
    const std::size_t count = argc > 1 ? std::stoull(argv[1]) : 200000;
    if (count < 4096 || count > 2000000) return 2;
    try {
        KvFsm fsm; std::uint64_t lsn = 0, checksum = 0;
        std::vector<std::string> keys; keys.reserve(count);
        for (std::size_t i = 0; i < count; ++i) {
            char suffix[32]; std::snprintf(suffix, sizeof(suffix), "%016llu", static_cast<unsigned long long>(i));
            keys.push_back(std::string("tenant/") + suffix);
        }
        const std::string value(32, 'v');
        for (std::size_t begin = 0; begin < count; begin += 1024) {
            std::vector<SetEntry> batch;
            for (std::size_t i = begin; i < std::min(begin + 1024, count); ++i) batch.push_back({keys[i], value});
            fsm.apply(++lsn, encode_set_batch(batch));
        }
        std::vector<std::size_t> lookup; lookup.reserve(count * 5);
        for (std::size_t i = 0; i < count * 5; ++i) lookup.push_back(chunkstore::hash_chunk_index(i) % count);
        const auto measure = [](const auto& operation) {
            const auto begin = std::chrono::steady_clock::now(); operation();
            return std::chrono::duration<double>(std::chrono::steady_clock::now() - begin).count();
        };
        const auto get_seconds = measure([&] {
            for (const auto index : lookup) {
                const auto result = fsm.get(keys[index]);
                if (!result) throw std::runtime_error("missing benchmark key");
                checksum += result->size();
            }
        });
        std::vector<std::string> updates; updates.reserve(count);
        for (std::size_t i = 0; i < count; ++i) updates.push_back(encode_set(keys[lookup[i]], "updated-value"));
        const auto put_seconds = measure([&] { for (const auto& command : updates) fsm.apply(++lsn, command); });
        std::size_t scanned = 0;
        const auto scan_seconds = measure([&] {
            std::optional<std::string> after;
            for (;;) {
                bool more;
                const auto page = fsm.scan("tenant/", after ? std::optional<std::string_view>(*after) : std::nullopt, 256, SIZE_MAX, &more);
                scanned += page.size();
                if (!more) break;
                if (page.empty()) throw std::runtime_error("scan did not advance");
                after = page.back().key;
            }
        });
        if (scanned != count || fsm.size() != count) throw std::runtime_error("scan/count mismatch");
        std::string snapshot;
        const auto snapshot_seconds = measure([&] { snapshot = fsm.snapshot(); });
        KvFsm restored;
        const auto restore_seconds = measure([&] { restored.restore(lsn, snapshot); });
        if (restored.size() != count || restored.last_applied() != lsn) throw std::runtime_error("restore mismatch");
        std::size_t bucket_count = 1, bucket_min = count, bucket_max = count;
#ifdef FHA_FSM_BUCKET_STATS
        const auto sizes = fsm.bucket_sizes(); bucket_count = sizes.size();
        bucket_min = *std::min_element(sizes.begin(), sizes.end()); bucket_max = *std::max_element(sizes.begin(), sizes.end());
#endif
        std::cout << "{\"keys\":" << count << ",\"buckets\":" << bucket_count << ",\"bucket_min\":" << bucket_min
                  << ",\"bucket_max\":" << bucket_max << ",\"get_ops_per_second\":" << lookup.size() / get_seconds
                  << ",\"put_ops_per_second\":" << count / put_seconds << ",\"scan_rows_per_second\":" << count / scan_seconds
                  << ",\"snapshot_ms\":" << snapshot_seconds * 1000 << ",\"restore_ms\":" << restore_seconds * 1000
                  << ",\"snapshot_bytes\":" << snapshot.size() << ",\"checksum\":" << checksum << "}\n";
    } catch (const std::exception& e) { std::cerr << e.what() << '\n'; return 1; }
}
