#include "common/fpicker.hpp"
#include <algorithm>
#include <barrier>
#include <charconv>
#include <chrono>
#include <iostream>
#include <thread>
#include <vector>

namespace {
struct Range {
    std::uint32_t first, last;
    std::uint32_t begin() const { return first; }
    std::uint32_t end() const { return last; }
};
using Clock = std::chrono::steady_clock;
}
int main(int argc, char** argv) try {
    std::uint64_t iterations = 20000000;
    if (argc > 2) throw std::invalid_argument("usage: fpicker_bench [picks-per-thread]");
    if (argc == 2) {
        const std::string_view value(argv[1]); const auto [end, ec] = std::from_chars(value.data(), value.data() + value.size(), iterations);
        if (ec != std::errc{} || end != value.data() + value.size() || iterations < 1000 || iterations > 1000000000) throw std::invalid_argument("iterations must be in 1000..1000000000");
    }
    for (const auto pg_count : {37u, 200u, 1000000u}) for (const bool sparse : {false, true}) {
        if (sparse && pg_count != 200) continue;
        std::vector<Range> ranges;
        if (sparse) for (unsigned i = 0; i < pg_count; ++i) ranges.push_back({i * 40000, i * 40000 + 1});
        else ranges.push_back({100, 100 + pg_count});
        for (const unsigned concurrency : {1u, 4u}) for (const bool encode : {false, true}) {
            std::vector<double> samples;
            std::uint64_t checksum = 0;
            for (unsigned round = 0; round < 3; ++round) {
                std::barrier boundary(static_cast<std::ptrdiff_t>(concurrency) + 1);
                struct alignas(64) Result { std::uint64_t sum = 0; };
                std::vector<Result> sums(concurrency);
                std::vector<std::jthread> workers;
                for (unsigned i = 0; i < concurrency; ++i) workers.emplace_back([&, i] {
                    chunkstore::FPicker picker; picker.Reset(ranges, chunkstore::hash_chunk_index(i + round * 7));
                    std::uint64_t sum = 0, cursor = 0;
                    boundary.arrive_and_wait();
                    if (encode) for (std::uint64_t n = 0; n < iterations; ++n) {
                        const auto chosen = chunkstore::FPicker::CursorAtOrAfter(cursor, picker.Pick(ranges));
                        if (!chosen) std::terminate();
                        sum += chunkstore::unhash_chunk_index(*chosen); cursor = *chosen + 1;
                    } else for (std::uint64_t n = 0; n < iterations; ++n) sum += picker.Pick(ranges);
                    sums[i].sum = sum;
                    boundary.arrive_and_wait();
                });
                const auto begin = Clock::now(); boundary.arrive_and_wait(); boundary.arrive_and_wait();
                const auto elapsed = std::chrono::duration<double>(Clock::now() - begin).count();
                workers.clear(); for (const auto& s : sums) checksum += s.sum;
                samples.push_back(elapsed);
            }
            std::sort(samples.begin(), samples.end());
            const auto operations = iterations * concurrency;
            std::cout << "{\"pg_count\":" << pg_count << ",\"ranges\":" << ranges.size() << ",\"threads\":" << concurrency
                << ",\"mode\":\"" << (encode ? "pick_and_chunk_index" : "pick") << "\",\"rounds\":3,\"picks_per_thread\":" << iterations
                << ",\"median_million_picks_s\":" << operations / samples[1] / 1e6
                << ",\"median_wall_ns_per_pick\":" << samples[1] * 1e9 / operations << ",\"checksum\":" << checksum << "}\n";
        }
    }
} catch (const std::exception& error) { std::cerr << error.what() << '\n'; return 1; }
