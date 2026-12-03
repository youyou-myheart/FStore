// Metadata-only benchmark: many threads change different Chunks in one PG.
// No synthetic sleeps, network, data writes, or fsync in the timed loop.
#include "fserver/pg_inventory.hpp"
#include "common/chunk_id.hpp"
#include <barrier>
#include <chrono>
#include <filesystem>
#include <iostream>
#include <thread>
#include <vector>
#include <unistd.h>
int main(int argc, char** argv) {
    using namespace chunkstore;
    const unsigned threads = argc > 1 ? std::stoul(argv[1]) : 8;
    constexpr unsigned per_worker = 256, cycles = 100;
    if (!threads || threads > 64) return 2;
    char name[] = "/tmp/pg-inventory-bench-XXXXXX";
    if (!mkdtemp(name)) return 1;
    try {
        double seconds = 0;
        {
            PGInventory inventory(name);
            for (unsigned i = 0; i < threads * per_worker; ++i)
                inventory.update(ChunkId{i + 1, 1, unhash_chunk_index(37)}.str(), State::Open);
            std::barrier start(threads + 1);
            std::vector<std::exception_ptr> errors(threads);
            std::vector<std::thread> workers;
            for (unsigned worker = 0; worker < threads; ++worker) workers.emplace_back([&, worker] {
                std::vector<std::string> ids; ids.reserve(per_worker);
                for (unsigned i = 0; i < per_worker; ++i) ids.push_back(ChunkId{worker * per_worker + i + 1, 1, unhash_chunk_index(37)}.str());
                { auto guard = inventory.guard(ids[0], 0, PGAccess::Read); }
                start.arrive_and_wait();
                try {
                    for (unsigned n = 0; n < cycles; ++n) for (const auto& id : ids)
                        inventory.update(id, n % 2 ? State::Open : State::Frozen);
                } catch (...) { errors[worker] = std::current_exception(); }
            });
            const auto begin = std::chrono::steady_clock::now(); start.arrive_and_wait();
            for (auto& worker : workers) worker.join();
            seconds = std::chrono::duration<double>(std::chrono::steady_clock::now() - begin).count();
            for (const auto& error : errors) if (error) std::rethrow_exception(error);
            const auto page = inventory.page(37, "", 1);
            if (page.count != threads * per_worker || page.open_count != page.count || page.generation != page.count * (cycles + 1))
                throw std::runtime_error("concurrent metadata updates lost counts/generation");
        }
        std::cout << "{\"threads\":" << threads << ",\"chunks_per_thread\":" << per_worker
                  << ",\"cycles\":" << cycles << ",\"updates_per_second\":" << threads * per_worker * cycles / seconds << "}\n";
        std::filesystem::remove_all(name);
    } catch (const std::exception& e) { std::cerr << e.what() << '\n'; std::filesystem::remove_all(name); return 1; }
}
