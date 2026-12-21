#include "common/chunk_id.hpp"
#include "fserver/chunk_service.hpp"
#include "fserver/chunk_store.hpp"
#include "sdk/chunk_client.hpp"

#include <brpc/closure_guard.h>
#include <brpc/server.h>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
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

// Delays ReadChunk RPCs on replica 0 to deterministically trigger Hedged Read.
class SlowReadWrapper final : public chunkstore::rpc::v1::ChunkService {
public:
    SlowReadWrapper(chunkstore::rpc::v1::ChunkService& inner, std::chrono::milliseconds delay)
        : inner_(inner), delay_(delay) {}

    void stop() { stopping_.store(true, std::memory_order_release); }

    void ReadChunk(google::protobuf::RpcController* c,
                   const chunkstore::rpc::v1::ReadRequest* q,
                   chunkstore::rpc::v1::ReadResponse* r,
                   google::protobuf::Closure* done) override {
        const auto until = Clock::now() + delay_;
        while (!stopping_.load(std::memory_order_acquire) && Clock::now() < until) {
            std::this_thread::sleep_for(2ms);
        }
        if (stopping_.load(std::memory_order_acquire)) {
            brpc::ClosureGuard guard(done);
            r->mutable_status()->set_code(chunkstore::rpc::v1::WRITE_UNAVAILABLE);
            r->mutable_status()->set_message("server stopping");
            return;
        }
        inner_.ReadChunk(c, q, r, done);
    }
    void CreateChunk(google::protobuf::RpcController* c,
                     const chunkstore::rpc::v1::CreateRequest* q,
                     chunkstore::rpc::v1::CreateResponse* r,
                     google::protobuf::Closure* done) override {
        inner_.CreateChunk(c, q, r, done);
    }
    void Append(google::protobuf::RpcController* c,
                const chunkstore::rpc::v1::AppendRequest* q,
                chunkstore::rpc::v1::AppendResponse* r,
                google::protobuf::Closure* done) override {
        inner_.Append(c, q, r, done);
    }
    void FreezeChunk(google::protobuf::RpcController* c,
                     const chunkstore::rpc::v1::ChunkRequest* q,
                     chunkstore::rpc::v1::FreezeResponse* r,
                     google::protobuf::Closure* done) override {
        inner_.FreezeChunk(c, q, r, done);
    }
    void FreezeChunkAtLength(google::protobuf::RpcController* c,
                             const chunkstore::rpc::v1::FreezeAtLengthRequest* q,
                             chunkstore::rpc::v1::FreezeResponse* r,
                             google::protobuf::Closure* done) override {
        inner_.FreezeChunkAtLength(c, q, r, done);
    }

private:
    chunkstore::rpc::v1::ChunkService& inner_;
    std::chrono::milliseconds delay_;
    std::atomic<bool> stopping_{false};
};

void test_group_sync_coalescer() {
    TempDir dir("fstore-groupsync");
    std::vector<std::string> ids;
    {
        chunkstore::ChunkStore store(dir.path, chunkstore::TrafficLimiter::default_rate,
                                     chunkstore::AppendSync::Always);
        // Safe default: allow_syncfs=false (sharded per-FD fdatasync, never calls syncfs).
        store.configure_group_sync(300, false);
        for (int i = 0; i < 8; ++i) {
            ids.push_back(chunkstore::ChunkId{static_cast<std::uint64_t>(i + 1), 1,
                                              static_cast<std::uint64_t>(i + 100)}
                              .str());
            store.create_chunk(ids.back(), 1024 * 1024);
        }

        std::vector<std::thread> writers;
        for (int i = 0; i < 8; ++i) {
            writers.emplace_back([&, i] {
                const std::string payload(4096, static_cast<char>('A' + i));
                for (int round = 0; round < 10; ++round) {
                    store.append(ids[i], payload);
                }
            });
        }
        for (auto& t : writers) t.join();

        const auto gs = store.group_sync_stats();
        REQUIRE(gs.window_us == 300);
        REQUIRE(!gs.allow_syncfs);
        REQUIRE(gs.coalesced_requests_total == 80);
        REQUIRE(gs.batches_total > 0);
        REQUIRE(gs.syncfs_calls_total == 0);
    }

    // Reopen and verify every byte persisted cleanly.
    chunkstore::ChunkStore reopened(dir.path);
    for (int i = 0; i < 8; ++i) {
        const auto data = reopened.read_chunk(ids[i], 0, 40960);
        REQUIRE(data.size() == 40960);
        REQUIRE(data[0] == static_cast<char>('A' + i));
        REQUIRE(data.back() == static_cast<char>('A' + i));
    }
}

void test_hedged_read_cuts_straggler_tail_latency() {
    TempDir d0("fstore-hedge-0");
    TempDir d1("fstore-hedge-1");
    chunkstore::ChunkStore s0(d0.path, chunkstore::TrafficLimiter::default_rate,
                              chunkstore::AppendSync::None);
    chunkstore::ChunkStore s1(d1.path, chunkstore::TrafficLimiter::default_rate,
                              chunkstore::AppendSync::None);
    auto svc0 = chunkstore::make_chunk_service(s0, 4, 32);
    auto svc1 = chunkstore::make_chunk_service(s1, 4, 32);
    SlowReadWrapper slow0(*svc0, 180ms);

    brpc::Server srv0, srv1;
    REQUIRE(srv0.AddService(&slow0, brpc::SERVER_DOESNT_OWN_SERVICE) == 0);
    REQUIRE(srv1.AddService(svc1.get(), brpc::SERVER_DOESNT_OWN_SERVICE) == 0);
    brpc::ServerOptions opts0;
    opts0.num_threads = 4;
    opts0.has_builtin_services = false;
    opts0.enabled_protocols = "baidu_std";
    brpc::ServerOptions opts1;
    opts1.num_threads = 4;
    opts1.has_builtin_services = false;
    opts1.enabled_protocols = "baidu_std";
    REQUIRE(srv0.Start("127.0.0.1:0", &opts0) == 0);
    REQUIRE(srv1.Start("127.0.0.1:0", &opts1) == 0);
    const std::string ep_slow = "127.0.0.1:" + std::to_string(srv0.listen_address().port);
    const std::string ep_fast = "127.0.0.1:" + std::to_string(srv1.listen_address().port);

    const std::string chunk_id = chunkstore::ChunkId{99, 1, 7}.str();
    const std::string payload(8192, 'Z');
    {
        chunkstore::ReplicatedChunkClient writer({ep_slow, ep_fast});
        writer.create_chunk(chunk_id, 65536);
        writer.append(chunk_id, 0, payload, 1000);
        writer.freeze_chunk(chunk_id, payload.size());
    }

    // 1. PrimaryFirst: primary is slow (180ms), hedge_after_ms=15ms -> fast replica wins in <120ms!
    {
        chunkstore::ClientOptions copts;
        copts.timeout_ms = 2000;
        copts.hedge_after_ms = 15;
        copts.read_replica_policy = chunkstore::ReadReplicaPolicy::PrimaryFirst;
        chunkstore::ReplicatedChunkClient client({ep_slow, ep_fast}, copts);
        const auto t0 = Clock::now();
        const auto got = client.read_chunk(chunk_id, 0, payload.size());
        const auto elapsed_ms =
            std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now() - t0).count();
        REQUIRE(got.equals(payload));
        REQUIRE(elapsed_ms < 120);
        const auto hs = client.hedge_stats();
        REQUIRE(hs.triggered == 1);
        REQUIRE(hs.won == 1);
    }

    // 2. PrimaryFirst: primary is fast (<1ms), hedge_after_ms=30ms -> zero backup RPCs triggered!
    {
        chunkstore::ClientOptions copts;
        copts.timeout_ms = 2000;
        copts.hedge_after_ms = 30;
        copts.read_replica_policy = chunkstore::ReadReplicaPolicy::PrimaryFirst;
        chunkstore::ReplicatedChunkClient client({ep_fast, ep_slow}, copts);
        const auto got = client.read_chunk(chunk_id, 0, payload.size());
        REQUIRE(got.equals(payload));
        const auto hs = client.hedge_stats();
        REQUIRE(hs.triggered == 0);
        REQUIRE(hs.won == 0);
    }

    // 3. RoundRobin (default): 4 reads across {ep_slow, ep_fast} -> 2 hit fast directly, 2 hedged!
    {
        chunkstore::ClientOptions copts;
        copts.timeout_ms = 2000;
        copts.hedge_after_ms = 15;
        chunkstore::ReplicatedChunkClient client({ep_slow, ep_fast}, copts);
        for (int i = 0; i < 4; ++i) {
            const auto got = client.read_chunk(chunk_id, 0, payload.size());
            REQUIRE(got.equals(payload));
        }
        const auto hs = client.hedge_stats();
        REQUIRE(hs.triggered == 2);
        REQUIRE(hs.won == 2);
    }

    slow0.stop();
    srv0.Stop(1000);
    srv1.Stop(1000);
    srv0.Join();
    srv1.Join();
}

} // namespace

int main() {
    test_group_sync_coalescer();
    test_hedged_read_cuts_straggler_tail_latency();
    std::cout << "group_sync_and_hedged_read_test: ALL 2 TESTS PASSED\n" << std::flush;
    return 0;
}
