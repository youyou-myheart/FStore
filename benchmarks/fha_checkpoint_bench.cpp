#include "common/metaspace.hpp"
#include "fha/fha_instance.hpp"
#include "fha/fha_storage_rpc.hpp"
#include "kv/replicated_kv.hpp"
#include <algorithm>
#include <chrono>
#include <deque>
#include <filesystem>
#include <iostream>
#include <map>
#include <unistd.h>

// Real five-replica fsyncs, bounded data footprint. Measures writes before and
// during an online checkpoint, then verifies checkpoint + suffix recovery.
int main(int argc, char** argv) try {
    using namespace chunkstore;
    using Clock = std::chrono::steady_clock;
    if (argc != 7) throw std::invalid_argument("rpc_timeout_ms endpoint1 ... endpoint5");
    const int timeout = std::stoi(argv[1]);
    std::vector<std::shared_ptr<fha::Replica>> peers;
    for (unsigned i = 2; i < 7; ++i) peers.push_back(std::make_shared<fha::RpcReplica>(argv[i], timeout));
    char path[] = "/tmp/fha-checkpoint-bench-XXXXXX";
    if (!mkdtemp(path)) throw std::runtime_error("mkdtemp");
    struct Cleanup { std::filesystem::path path; ~Cleanup() { std::error_code e; std::filesystem::remove_all(path, e); } } cleanup{path};
    const auto root = chunkstore::metaspace::root(getpid() % chunkstore::ChunkId::max_shard + 1);
    fha::Instance leader(peers, root, "leader", fha::max_chunk_bytes, std::make_unique<fha::KvFsm>());
    leader.configure_local_checkpoints(path); leader.bootstrap(); leader.campaign(); kv::DB db(leader);
    std::map<std::string, std::string> expected;
    for (unsigned i = 0; i < 256; ++i) {
        auto key = "seed/" + std::to_string(i); auto value = std::to_string(i) + std::string(65536, 's');
        db.Put(key, value); expected.emplace(std::move(key), std::move(value));
    }
    struct Samples {
        std::vector<double> latency; double seconds = 0;
        void print() {
            std::sort(latency.begin(), latency.end());
            if (latency.empty()) throw std::runtime_error("no writes overlapped checkpoint");
            std::cout << "{\"operations\":" << latency.size() << ",\"p50_us\":" << latency[latency.size()/2]
                      << ",\"p99_us\":" << latency[(latency.size()-1)*99/100] << ",\"max_us\":" << latency.back()
                      << ",\"seconds\":" << seconds << '}';
        }
    };
    unsigned next = 0;
    const auto phase = [&](async::Task<void>* snapshot) {
        Samples result;
        struct Call { Clock::time_point start; async::Task<std::uint64_t> task; };
        std::deque<Call> pending;
        unsigned sent = 0; const auto begin = Clock::now();
        while (sent < 2000 || !pending.empty() || (snapshot && !snapshot->ready())) {
            while (pending.size() < 16 && (sent < 2000 || (snapshot && !snapshot->ready()))) {
                const auto n = next++; auto key = "hot/"+std::to_string(n%128); auto value = std::to_string(n)+std::string(1024, 'x');
                expected[key] = value; const auto started = Clock::now();
                pending.push_back({started, db.PutAsync(std::move(key), std::move(value))}); ++sent;
            }
            if (pending.empty()) break;
            pending.front().task.get();
            if (!snapshot || !snapshot->ready()) result.latency.push_back(std::chrono::duration<double, std::micro>(Clock::now()-pending.front().start).count());
            pending.pop_front(); leader.maintain_checkpoint();
        }
        result.seconds = std::chrono::duration<double>(Clock::now()-begin).count(); return result;
    };
    auto baseline = phase(nullptr);
    const auto snapshot_started = Clock::now(); auto snapshot = db.CheckpointAsync();
    const auto switch_us = std::chrono::duration<double, std::micro>(Clock::now()-snapshot_started).count();
    auto during = phase(&snapshot); snapshot.get();
    const auto elapsed_ms = std::chrono::duration<double, std::milli>(Clock::now()-snapshot_started).count();
    while (leader.checkpoint_pending()) leader.maintain_checkpoint();
    const auto state = leader.status(); auto after = phase(nullptr);
    for (const auto& [key,value] : expected) if (db.Get(key) != value) throw std::runtime_error("live value mismatch");
    while (leader.status().journal.gc_pending) leader.collect_garbage(64);
    leader.step_down();
    fha::Instance recovered(peers, root, "recovered", fha::max_chunk_bytes, std::make_unique<fha::KvFsm>()); recovered.campaign();
    for (const auto& [key,value] : expected) if (recovered.get(key) != value) throw std::runtime_error("recovery lost committed data");
    std::cout << "{\"checkpoint_bytes\":" << state.journal.checkpoint_bytes << ",\"checkpoint_lsn\":" << state.journal.checkpoint_lsn
              << ",\"setup_us\":" << switch_us << ",\"checkpoint_phase_ms\":" << elapsed_ms << ",\"before\":";
    baseline.print(); std::cout << ",\"during\":"; during.print(); std::cout << ",\"after\":"; after.print();
    std::cout << ",\"verified_keys\":" << expected.size() << ",\"errors\":0}\n";
} catch (const std::exception& e) { std::cerr << e.what() << '\n'; return 1; }
