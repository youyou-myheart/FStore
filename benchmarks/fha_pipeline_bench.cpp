#include "common/metaspace.hpp"
#include "fha/fha_instance.hpp"
#include "fha/fha_storage_rpc.hpp"
#include "kv/replicated_kv.hpp"
#include <algorithm>
#include <chrono>
#include <deque>
#include <iostream>
#include <unistd.h>

// One real shard owner, five remote durable replicas. The same source builds
// against the serialized baseline; it uses only the existing public async KV API.
int main(int argc, char** argv) try {
    using namespace chunkstore;
    using Clock = std::chrono::steady_clock;
    if (argc != 9) throw std::invalid_argument("window operations value_bytes endpoint1 ... endpoint5");
    const unsigned window = std::stoul(argv[1]), operations = std::stoul(argv[2]), bytes = std::stoul(argv[3]);
    if (!window || window > 2048 || operations < window || !bytes || bytes > 1048576)
        throw std::invalid_argument("invalid benchmark bounds");
    std::vector<std::shared_ptr<fha::Replica>> replicas;
    for (unsigned i = 4; i < 9; ++i) replicas.push_back(std::make_shared<fha::RpcReplica>(argv[i], 3000));
    fha::Instance leader(std::move(replicas), chunkstore::metaspace::root(getpid() % chunkstore::ChunkId::max_shard + 1), "bench",
                         fha::max_chunk_bytes, std::make_unique<fha::KvFsm>());
    leader.bootstrap(); leader.campaign(); kv::DB db(leader);
    const std::string value(bytes, 'x');
    for (unsigned i = 0; i < 32; ++i) db.Put("warmup", value);
    struct Request { Clock::time_point begin; async::Task<std::uint64_t> task; };
    std::deque<Request> pending;
    std::vector<double> samples; samples.reserve(operations);
    unsigned submitted = 0, completed = 0;
    const auto launch = [&] {
        const auto begin = Clock::now();
        pending.push_back({begin, db.PutAsync("key-" + std::to_string(submitted++), value)});
    };
    const auto begin = Clock::now();
    for (unsigned i = 0; i < window; ++i) launch();
    while (!pending.empty()) {
        const auto lsn = pending.front().task.get();
        if (lsn != 33 + completed) throw std::runtime_error("noncontiguous apply result");
        samples.push_back(std::chrono::duration<double, std::micro>(Clock::now() - pending.front().begin).count());
        pending.pop_front(); ++completed;
        if (submitted < operations) launch();
    }
    const double seconds = std::chrono::duration<double>(Clock::now() - begin).count();
    if (db.Get("key-" + std::to_string(operations - 1)) != value) throw std::runtime_error("final FSM value mismatch");
    std::sort(samples.begin(), samples.end());
    std::cout << "{\"window\":" << window << ",\"operations\":" << completed << ",\"bytes\":" << bytes
              << ",\"ops_per_second\":" << completed / seconds << ",\"p50_us\":" << samples[(samples.size() - 1) / 2]
              << ",\"p99_us\":" << samples[(samples.size() - 1) * 99 / 100] << ",\"errors\":0}\n";
} catch (const std::exception& error) { std::cerr << error.what() << '\n'; return 1; }
