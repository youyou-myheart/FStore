#include "common/metaspace.hpp"
#include "fha/fha_instance.hpp"
#include "fha/fha_storage_rpc.hpp"
#include "kv/replicated_kv.hpp"
#include <algorithm>
#include <chrono>
#include <deque>
#include <iostream>
#include <unistd.h>

// Bounded live key set, mixed reads/writes, periodic checkpoint/GC and a
// second FSM. The barrier lets an external controller fault real servers
// after provisioning, without changing the measured storage implementation.
int main(int argc, char** argv) try {
    using namespace chunkstore;
    using Clock = std::chrono::steady_clock;
    if (argc != 12) throw std::invalid_argument("window operations bytes checkpoint_interval rpc_timeout_ms steady|barrier|hot endpoint1 ... endpoint5");
    const unsigned window = std::stoul(argv[1]), operations = std::stoul(argv[2]), bytes = std::stoul(argv[3]);
    const unsigned interval = std::stoul(argv[4]), timeout = std::stoul(argv[5]);
    const std::string mode = argv[6];
    if (!window || window > 2048 || operations < window || bytes < 16 || bytes > 1048576 ||
        (interval && interval < window) || !timeout || (mode != "steady" && mode != "barrier" && mode != "hot"))
        throw std::invalid_argument("invalid stress bounds");
    std::vector<std::shared_ptr<fha::Replica>> replicas;
    for (unsigned i = 7; i < 12; ++i) replicas.push_back(std::make_shared<fha::RpcReplica>(argv[i], timeout));
    const auto root = chunkstore::metaspace::root(getpid() % chunkstore::ChunkId::max_shard + 1);
    fha::Instance leader(replicas, root, "leader", fha::max_chunk_bytes, std::make_unique<fha::KvFsm>());
    fha::Instance follower(replicas, root, "follower", fha::max_chunk_bytes, std::make_unique<fha::KvFsm>());
    leader.bootstrap(); leader.campaign(); kv::DB db(leader);
    for (unsigned i = 0; i < 32; ++i) db.Put("warmup", "value");
    leader.heartbeat(); follower.catch_up();
    const auto manifest = leader.status().manifest_id;
    if (mode == "barrier") {
        std::cout << "READY\n" << std::flush;
        std::string go; if (!std::getline(std::cin, go) || go != "GO") throw std::runtime_error("missing GO");
    }
    const unsigned keys = mode == "hot" ? 64 : 4096;
    const auto key = [](unsigned n) { return "key-" + std::to_string(n); };
    const auto value = [bytes](unsigned n) {
        auto result = std::to_string(n) + ":"; result.resize(bytes, 'x'); return result;
    };
    struct Request { Clock::time_point begin; unsigned sequence; async::Task<std::uint64_t> task; };
    std::deque<Request> pending;
    std::vector<double> samples; samples.reserve(operations);
    std::vector<bool> seen(operations);
    std::vector<unsigned> expected(keys, 0);
    unsigned submitted = 0, completed = 0, checkpoints = 0, reclaimed = 0, reads = 0, lease_rejections = 0;
    double checkpoint_max_us = 0;
    const auto launch = [&] {
        const unsigned n = ++submitted;
        expected[n % keys] = n;
        const auto begin = Clock::now();
        pending.push_back({begin, n, db.PutAsync(key(n % keys), value(n))});
    };
    const auto verify = [&] {
        leader.heartbeat(); follower.catch_up();
        if (leader.status().last_applied != completed + 32 || follower.status().last_applied != completed + 32)
            throw std::runtime_error("leader/follower LSN mismatch");
        for (unsigned k = 0; k < keys; ++k) if (expected[k]) {
            if (db.Get(key(k)) != value(expected[k]) || follower.get(key(k)) != value(expected[k]))
                throw std::runtime_error("leader/follower value mismatch");
        }
    };
    const auto begin = Clock::now();
    unsigned checkpoint_end = interval ? std::min(interval, operations) : operations;
    while (completed < operations) {
        while (pending.size() < window && submitted < checkpoint_end) launch();
        const auto lsn = pending.front().task.get();
        if (lsn < 33 || lsn - 33 >= operations || seen[lsn - 33]) throw std::runtime_error("duplicate/out-of-range apply LSN");
        seen[lsn - 33] = true;
        const auto n = pending.front().sequence;
        samples.push_back(std::chrono::duration<double, std::micro>(Clock::now() - pending.front().begin).count());
        pending.pop_front(); ++completed;
        if (completed % 64 == 0) {
            try {
                const auto actual = db.Get(key(n % keys));
                if (!actual) throw std::runtime_error("read lost acknowledged key");
                const auto sequence = std::stoul(*actual);
                if (sequence < n || sequence > submitted || sequence % keys != n % keys || *actual != value(sequence))
                    throw std::runtime_error("read lost acknowledged value");
                ++reads;
            } catch (const fha::Conflict&) { ++lease_rejections; }
        }
        if (pending.empty() && completed == checkpoint_end) {
            if (interval) {
                const auto started = Clock::now();
                leader.snapshot(); reclaimed += leader.collect_garbage(1024); ++checkpoints;
                checkpoint_max_us = std::max(checkpoint_max_us, std::chrono::duration<double, std::micro>(Clock::now() - started).count());
            }
            verify();
            checkpoint_end = interval ? std::min(operations, checkpoint_end + interval) : operations;
        }
    }
    if (mode == "barrier") {
        std::string restored;
        if (!std::getline(std::cin, restored) || restored != "RESTORED") throw std::runtime_error("missing RESTORED");
        // Listening again does not mean an existing bRPC channel has completed
        // its reconnect/health check. Confirm readiness through those channels.
        const auto deadline = Clock::now() + std::chrono::seconds(10);
        for (const auto& replica : replicas) {
            for (;;) {
                try { replica->head(root); break; }
                catch (const fha::Unavailable&) {
                    if (Clock::now() >= deadline) throw;
                    std::this_thread::sleep_for(std::chrono::milliseconds(20));
                }
            }
        }
        if (interval) reclaimed += leader.collect_garbage(1024);
        verify();
    }
    const double seconds = std::chrono::duration<double>(Clock::now() - begin).count();
    if (std::find(seen.begin(), seen.end(), false) != seen.end()) throw std::runtime_error("missing apply LSN");
    if (leader.status().manifest_id != manifest) throw std::runtime_error("unexpected election/generation change");
    const auto tail = leader.heartbeat();
    std::sort(samples.begin(), samples.end());
    std::cout << "{\"window\":" << window << ",\"operations\":" << completed << ",\"bytes\":" << bytes
              << ",\"seconds\":" << seconds << ",\"ops_per_second\":" << completed / seconds
              << ",\"p50_us\":" << samples[(samples.size() - 1) / 2]
              << ",\"p99_us\":" << samples[(samples.size() - 1) * 99 / 100] << ",\"max_us\":" << samples.back()
              << ",\"checkpoints\":" << checkpoints << ",\"checkpoint_max_us\":" << checkpoint_max_us
              << ",\"reclaimed_chunks\":" << reclaimed << ",\"read_checks\":" << reads << ",\"lease_rejections\":" << lease_rejections
              << ",\"log_sequence\":" << tail.log_sequence << ",\"last_applied\":" << leader.status().last_applied
              << ",\"follower_applied\":" << follower.status().last_applied << ",\"errors\":0}\n";
} catch (const std::exception& error) { std::cerr << error.what() << '\n'; return 1; }
