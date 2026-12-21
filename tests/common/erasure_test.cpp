#include "common/erasure.hpp"
#include "fserver/chunk_service.hpp"
#include "fserver/chunk_store.hpp"
#include "sdk/ec_blob_tier.hpp"

#include <brpc/server.h>

#include <atomic>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <iostream>
#include <memory>
#include <string>
#include <vector>

#define REQUIRE(cond)                                                                             \
    do {                                                                                          \
        if (!(cond)) {                                                                            \
            std::fprintf(stderr, "REQUIRE failed at %s:%d: %s\n", __FILE__, __LINE__, #cond);     \
            std::abort();                                                                         \
        }                                                                                         \
    } while (0)

namespace {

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

void test_rs_4_2_all_double_erasures() {
    chunkstore::ec::ReedSolomon rs(4, 2);
    constexpr std::size_t shard_len = 4099; // prime length
    std::vector<std::vector<std::uint8_t>> orig(6, std::vector<std::uint8_t>(shard_len));
    for (unsigned s = 0; s < 4; ++s) {
        for (std::size_t i = 0; i < shard_len; ++i) {
            orig[s][i] = static_cast<std::uint8_t>((s * 73 + i * 29 + 17) & 0xFFu);
        }
    }
    std::vector<std::span<const std::uint8_t>> data_views;
    for (unsigned s = 0; s < 4; ++s) data_views.emplace_back(orig[s]);
    std::vector<std::span<std::uint8_t>> parity_views;
    for (unsigned s = 0; s < 2; ++s) parity_views.emplace_back(orig[4 + s]);
    rs.encode(data_views, parity_views);

    // Exhaustively test all C(6, 2) = 15 double-shard erasure combinations.
    for (unsigned e1 = 0; e1 < 6; ++e1) {
        for (unsigned e2 = e1 + 1; e2 < 6; ++e2) {
            auto work = orig;
            std::vector<std::uint8_t> present(6, 1);
            work[e1].clear();
            work[e2].clear();
            present[e1] = 0;
            present[e2] = 0;
            rs.reconstruct(work, present);
            for (unsigned s = 0; s < 6; ++s) {
                REQUIRE(work[s] == orig[s]);
            }
        }
    }
}

void test_rs_6_3_triple_erasures() {
    chunkstore::ec::ReedSolomon rs(6, 3);
    constexpr std::size_t shard_len = 1024;
    std::vector<std::vector<std::uint8_t>> orig(9, std::vector<std::uint8_t>(shard_len));
    for (unsigned s = 0; s < 6; ++s) {
        for (std::size_t i = 0; i < shard_len; ++i) {
            orig[s][i] = static_cast<std::uint8_t>((s * 53 + i * 19 + 7) & 0xFFu);
        }
    }
    std::vector<std::span<const std::uint8_t>> d;
    for (unsigned s = 0; s < 6; ++s) d.emplace_back(orig[s]);
    std::vector<std::span<std::uint8_t>> p;
    for (unsigned s = 0; s < 3; ++s) p.emplace_back(orig[6 + s]);
    rs.encode(d, p);

    // Erase 3 data shards simultaneously (0, 2, 5).
    auto work = orig;
    std::vector<std::uint8_t> present(9, 1);
    for (unsigned idx : {0u, 2u, 5u}) {
        work[idx].clear();
        present[idx] = 0;
    }
    rs.reconstruct(work, present);
    for (unsigned s = 0; s < 9; ++s) REQUIRE(work[s] == orig[s]);
}

void test_live_6_node_ec_4_2_tier_and_double_node_loss() {
    struct Node {
        TempDir dir{"fstore-ec-node"};
        std::unique_ptr<chunkstore::ChunkStore> store;
        std::unique_ptr<chunkstore::rpc::v1::ChunkService> svc;
        brpc::Server server;
        std::string endpoint;
        void start() {
            store = std::make_unique<chunkstore::ChunkStore>(
                dir.path, chunkstore::TrafficLimiter::default_rate, chunkstore::AppendSync::None);
            svc = chunkstore::make_chunk_service(*store, 2, 16);
            REQUIRE(server.AddService(svc.get(), brpc::SERVER_DOESNT_OWN_SERVICE) == 0);
            brpc::ServerOptions opts;
            opts.num_threads = 2;
            opts.has_builtin_services = false;
            opts.enabled_protocols = "baidu_std";
            REQUIRE(server.Start("127.0.0.1:0", &opts) == 0);
            endpoint = "127.0.0.1:" + std::to_string(server.listen_address().port);
        }
        void stop() {
            server.Stop(0);
            server.Join();
        }
    };

    std::vector<std::unique_ptr<Node>> nodes;
    std::vector<std::string> endpoints;
    for (int i = 0; i < 6; ++i) {
        nodes.push_back(std::make_unique<Node>());
        nodes.back()->start();
        endpoints.push_back(nodes.back()->endpoint);
    }

    // Build a multi-stripe finalized payload (300 KiB across 64 KiB stripes -> 5 stripes).
    std::string payload(300 * 1024 + 77, '\0');
    for (std::size_t i = 0; i < payload.size(); ++i) {
        payload[i] = static_cast<char>((i * 41 + 13) & 0xFFu);
    }

    chunkstore::ClientOptions copts;
    copts.connect_timeout_ms = 200;
    copts.timeout_ms = 500;
    chunkstore::tier::EcBlobTier tier(copts);

    chunkstore::tier::EcPolicy policy;
    policy.data_shards = 4;
    policy.parity_shards = 2;
    policy.stripe_bytes = 64 * 1024;

    const auto manifest = tier.write_ec_blob(42, 1, payload, endpoints, policy);
    REQUIRE(manifest.stripes.size() == 5);
    // Connection pool must reuse exactly 6 ChunkClients across all 5 stripes (30 shards).
    REQUIRE(tier.pooled_connections() == 6);
    // Verify manifest round-trip serialization.
    const auto wire = chunkstore::tier::EcBlobTier::serialize_manifest(manifest);
    REQUIRE(wire.starts_with("FEC3 "));
    const auto parsed = chunkstore::tier::EcBlobTier::parse_manifest(wire);
    REQUIRE(parsed.seq_id == 42);
    REQUIRE(parsed.logical_length == payload.size());
    REQUIRE(parsed.stripes.size() == manifest.stripes.size());
    REQUIRE(!parsed.stripes[0].sub_block_crc32c.empty());

    // Healthy full read + tiny 4 KiB sub-range fast-path read (verified via sub-block CRC).
    REQUIRE(tier.read_ec_blob(parsed, 0, payload.size()) == payload);
    REQUIRE(tier.read_ec_blob(parsed, 12345, 4096) == payload.substr(12345, 4096));

    // Corrupt a sub-block CRC entry in a copy to simulate silent bit-rot on shard 0:
    // Fast path must detect mismatch and transparently reconstruct correct bytes via parity!
    {
        auto corrupted = parsed;
        corrupted.stripes[0].sub_block_crc32c[0][0] ^= 0xDEADBEEFu;
        REQUIRE(tier.read_ec_blob(corrupted, 12345, 4096) == payload.substr(12345, 4096));
    }

    // Kill 2 of the 6 chunk_servers (node 0 and node 2) simultaneously!
    nodes[0]->stop();
    nodes[2]->stop();

    // Full read AND cross-stripe Range read must transparently reconstruct from parity!
    REQUIRE(tier.read_ec_blob(parsed, 0, payload.size()) == payload);
    const std::size_t range_off = 50000;
    const std::size_t range_len = 135000;
    REQUIRE(tier.read_ec_blob(parsed, range_off, range_len) == payload.substr(range_off, range_len));

    tier.delete_ec_blob(parsed, false);

    // Verify FEC2 (FMaster-managed, no physical endpoints) manifest round-trip.
    chunkstore::tier::EcBlobManifest managed;
    managed.seq_id = 77;
    managed.data_shards = 4;
    managed.parity_shards = 2;
    managed.logical_length = 65536;
    managed.managed = true;
    chunkstore::tier::EcStripe ms;
    ms.logical_offset = 0;
    ms.logical_length = 65536;
    ms.shard_bytes = 16384;
    ms.chunk_ids.push_back(chunkstore::ChunkId{77, 1, 1}.str());
    ms.crc32c = {11, 22, 33, 44, 55, 66};
    managed.stripes.push_back(ms);
    const auto managed_wire = chunkstore::tier::EcBlobTier::serialize_manifest(managed);
    REQUIRE(managed_wire.starts_with("FEC2 "));
    const auto managed_parsed = chunkstore::tier::EcBlobTier::parse_manifest(managed_wire);
    REQUIRE(managed_parsed.managed);
    REQUIRE(managed_parsed.seq_id == 77);
    REQUIRE(managed_parsed.stripes.size() == 1);
    REQUIRE(managed_parsed.stripes[0].endpoints.empty());
    REQUIRE(managed_parsed.stripes[0].chunk_ids.size() == 1);
    REQUIRE(managed_parsed.stripes[0].crc32c == ms.crc32c);

    for (int i = 0; i < 6; ++i) {
        if (i != 0 && i != 2) nodes[i]->stop();
    }
}

} // namespace

int main() {
    test_rs_4_2_all_double_erasures();
    test_rs_6_3_triple_erasures();
    test_live_6_node_ec_4_2_tier_and_double_node_loss();
    std::cout << "erasure_test: ALL 3 TESTS PASSED\n";
    return 0;
}
