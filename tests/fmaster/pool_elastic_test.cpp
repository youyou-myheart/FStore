#include "common/routing/space_shard.hpp"
#include "common/topology/fmaster_store.hpp"
#include "fmaster/pool_elastic_policy.hpp"

#include <cstdlib>
#include <filesystem>
#include <iostream>
#include <string>
#include <unistd.h>
#include <vector>

using namespace chunkstore;
using namespace chunkstore::master;

namespace {

void require(bool cond, const char* msg) {
    if (!cond) {
        std::cerr << "FAIL: " << msg << "\n";
        std::abort();
    }
}

struct TempDir {
    std::filesystem::path path;
    TempDir() {
        char tmpl[] = "/tmp/pool-elastic-ut-XXXXXX";
        if (!::mkdtemp(tmpl)) throw std::runtime_error("mkdtemp");
        path = tmpl;
    }
    ~TempDir() { std::error_code ec; std::filesystem::remove_all(path, ec); }
};

class NoopReplication final : public ConfigurationReplication {
public:
    void commit(const wire::ConfigurationSnapshot&, std::uint64_t) override {}
    bool leader() const noexcept override { return true; }
    bool on_owner_thread() const noexcept override { return true; }
};

std::unique_ptr<Store> make_store(const std::filesystem::path& dir, NoopReplication& repl) {
    auto store_ptr = std::make_unique<Store>(dir);
    Store& store = *store_ptr;
    wire::Topology topo;
    topo.set_cluster_id("elastic-ut");
    for (int i = 0; i < 5; ++i) {
        auto* s = topo.add_servers();
        s->set_id("s" + std::to_string(i));
        s->set_endpoint("127.0.0.1:" + std::to_string(9100 + i));
        s->set_datacenter("dc1");
        auto* d = s->add_disks();
        d->set_id("d0");
        d->set_path("/tmp/d" + std::to_string(i));
    }
    for (int i = 0; i < 2; ++i) {
        auto* m = topo.add_fmetas();
        m->set_id("m" + std::to_string(i));
        m->set_endpoint("127.0.0.1:" + std::to_string(9200 + i));
    }
    auto* ml = topo.mutable_metadata();
    ml->set_routing_version(2);
    ml->set_bucket_count(0);
    ml->set_capacity(1048576);
    for (int i = 0; i < 5; ++i) ml->add_voter_endpoints("127.0.0.1:" + std::to_string(9100 + i));

    wire::ApplyConfigRequest apply;
    *apply.mutable_topology() = topo;
    const auto topo_rev = store.apply_config(apply);

    store.enable_fha_blob_catalog();
    store.enable_fha_configuration("ut-layout");
    store.attach_configuration(&repl);
    store.apply_configuration(store.configuration_seed());

    // Record healthy heartbeats for servers so Space creation can allocate PGs.
    for (int i = 0; i < 5; ++i) {
        wire::HeartbeatReport hb;
        hb.set_server_id("s" + std::to_string(i));
        hb.set_endpoint("127.0.0.1:" + std::to_string(9100 + i));
        hb.set_config_revision(topo_rev);
        auto* dr = hb.add_disks();
        dr->set_id("d0");
        dr->set_path("/tmp/d" + std::to_string(i));
        dr->set_healthy(true);
        dr->set_total_bytes(100ULL << 30);
        dr->set_free_bytes(90ULL << 30);
        dr->set_available_bytes(90ULL << 30);
        auto* sc = hb.mutable_storage_capacity();
        sc->set_enabled(true);
        sc->set_healthy(true);
        sc->set_write_allowed(true);
        sc->set_total_bytes(100ULL << 30);
        sc->set_available_bytes(90ULL << 30);
        store.record_heartbeat(hb);
    }

    wire::CreateSpaceRequest sreq;
    sreq.set_name("app");
    sreq.mutable_spec()->set_replicas(3);
    sreq.mutable_spec()->set_chunk_size(1048576);
    sreq.mutable_spec()->mutable_placement_policy()->set_mode(wire::PlacementPolicy::SINGLE_DATACENTER);
    sreq.set_initial_pg_count(16);
    wire::SpaceResponse sresp;
    store.create_space(sreq, sresp);
    return store_ptr;
}

void test_elastic_pool_creation_split_and_merge() {
    TempDir dir;
    NoopReplication repl;
    auto store_ptr = make_store(dir.path, repl);
    Store& store = *store_ptr;

    // 1. Invalid hysteresis (merge > 0.4 * split) must be rejected.
    {
        wire::CreatePoolRequest bad;
        bad.set_name("bad-hyst");
        bad.set_space("app");
        bad.set_min_shards(1);
        bad.set_max_shards(4);
        bad.set_split_threshold_bytes(100000);
        bad.set_merge_threshold_bytes(50000); // > 40000!
        wire::PoolResponse resp;
        bool threw = false;
        try { store.create_pool(bad, resp); } catch (const Error& e) { threw = (e.code() == wire::INVALID_ARGUMENT); }
        require(threw, "hysteresis violation should be rejected");
    }

    // 2. Non-divisible max_shards % min_shards != 0 rejected.
    {
        wire::CreatePoolRequest bad;
        bad.set_name("bad-div");
        bad.set_space("app");
        bad.set_min_shards(3);
        bad.set_max_shards(4);
        wire::PoolResponse resp;
        bool threw = false;
        try { store.create_pool(bad, resp); } catch (const Error& e) { threw = (e.code() == wire::INVALID_ARGUMENT); }
        require(threw, "non-divisible min/max shards should be rejected");
    }

    // 3. Create valid elastic Pool: min=1, max=4, split=100KB, merge=30KB.
    wire::CreatePoolRequest req;
    req.set_name("epool");
    req.set_space("app");
    req.set_min_shards(1);
    req.set_max_shards(4);
    req.set_split_threshold_bytes(100000);
    req.set_merge_threshold_bytes(30000);
    wire::PoolResponse resp;
    store.create_pool(req, resp);
    const auto& p0 = resp.pool();
    require(p0.min_shards() == 1 && p0.max_shards() == 4, "min/max mismatch");
    require(p0.bucket_shards_size() == 1, "initial active shards should be min_shards=1");
    require(p0.shard_ids_size() == 4, "shard_ids lookup table size must equal max_shards=4");
    const std::uint32_t s1 = p0.bucket_shards(0).shard_id();
    for (int b = 0; b < 4; ++b) require(p0.shard_ids(b) == s1, "all 4 buckets must map to s1");
    require(p0.routing_epoch() == 1, "initial routing_epoch must be 1");

    // 4. Test abort_pool_split cleans up provisioning child cleanly.
    {
        auto aborted = store.prepare_pool_split("epool", s1);
        store.abort_pool_split("epool", aborted.child_shard_id);
        auto check = store.pool_metadata("epool");
        require(check.provisioning_shard_ids().empty(), "abort_pool_split must clear provisioning_shard_ids");
        require(check.bucket_shards_size() == 1, "abort_pool_split must leave bucket_shards unchanged");
    }

    // 5. Split 1 -> 2: s1 [0,4) -> s1 [0,2) + s2 [2,4)
    auto prep1 = store.prepare_pool_split("epool", s1);
    require(prep1.split_bucket == 2, "expected midpoint split_bucket=2");
    const auto s2 = prep1.child_shard_id;
    auto p1 = store.commit_pool_split("epool", s1, s2);
    require(p1.bucket_shards_size() == 2, "expected 2 shards after first split");
    require(p1.shard_ids(0) == s1 && p1.shard_ids(1) == s1 && p1.shard_ids(2) == s2 && p1.shard_ids(3) == s2,
            "shard_ids table mismatch after 1->2 split");
    require(p1.routing_epoch() == 2, "routing_epoch should increment to 2");

    // 6. Split 2 -> 4: s1 [0,2) -> s1 [0,1) + s3 [1,2); s2 [2,4) -> s2 [2,3) + s4 [3,4)
    auto prep2 = store.prepare_pool_split("epool", s1);
    const auto s3 = prep2.child_shard_id;
    (void)store.commit_pool_split("epool", s1, s3);

    auto prep3 = store.prepare_pool_split("epool", s2);
    const auto s4 = prep3.child_shard_id;
    auto p4 = store.commit_pool_split("epool", s2, s4);
    require(p4.bucket_shards_size() == 4, "expected 4 shards after 2->4 splits");
    require(p4.shard_ids(0) == s1 && p4.shard_ids(1) == s3 && p4.shard_ids(2) == s2 && p4.shard_ids(3) == s4,
            "shard_ids table mismatch after 2->4 split");
    require(p4.routing_epoch() == 4, "routing_epoch should be 4");

    // 7. Single-bucket shard cannot split further!
    {
        bool threw = false;
        try { (void)store.prepare_pool_split("epool", s1); } catch (const Error& e) { threw = (e.code() == wire::CONFLICT); }
        require(threw, "single-bucket shard must reject further split");
    }

    // 8. Non-adjacent merge (s1 and s2) must be rejected!
    {
        bool threw = false;
        try { (void)store.commit_pool_merge("epool", s1, s2); } catch (const Error& e) { threw = (e.code() == wire::INVALID_ARGUMENT); }
        require(threw, "non-adjacent merge must be rejected");
    }

    // 9. Merge 4 -> 2 -> 1 back to min_shards=1!
    (void)store.commit_pool_merge("epool", s1, s3);
    (void)store.commit_pool_merge("epool", s2, s4);
    auto pm = store.commit_pool_merge("epool", s1, s2);
    require(pm.bucket_shards_size() == 1, "expected 1 shard after merging back to min_shards");
    for (int b = 0; b < 4; ++b) require(pm.shard_ids(b) == s1, "all 4 buckets must map back to s1");
    require(pm.routing_epoch() == 7, "routing_epoch should be 7");

    // 10. Cannot merge below min_shards!
    {
        bool threw = false;
        try { (void)store.commit_pool_merge("epool", s1, s2); } catch (const Error& e) { threw = (e.code() == wire::CONFLICT); }
        require(threw, "merge below min_shards must be rejected");
    }

    std::cout << "[PASS] test_elastic_pool_creation_split_and_merge\n";
}

void test_elastic_policy_decisions() {
    wire::ListResponse observed;
    wire::ListPoolsResponse pools;
    auto* pool = pools.add_pools();
    pool->set_name("ep");
    pool->set_min_shards(1);
    pool->set_max_shards(4);
    pool->set_split_threshold_bytes(100000);
    pool->set_merge_threshold_bytes(30000);

    auto* bs0 = pool->add_bucket_shards();
    bs0->set_shard_id(10); bs0->set_bucket_begin(0); bs0->set_bucket_end(2);
    auto* bs1 = pool->add_bucket_shards();
    bs1->set_shard_id(11); bs1->set_bucket_begin(2); bs1->set_bucket_end(4);

    auto* meta = observed.add_fmetas();
    meta->set_node_id("m0"); meta->set_online(true); meta->set_ready(true);
    auto* st0 = meta->add_shards();
    st0->set_shard_id(10); st0->set_leader(true); st0->set_manifest_id("m1"); st0->set_kv_logical_bytes(120000);
    auto* st1 = meta->add_shards();
    st1->set_shard_id(11); st1->set_leader(true); st1->set_manifest_id("m2"); st1->set_kv_logical_bytes(20000);

    // Case 1: shard 10 >= 100KB and owns 2 buckets -> Split shard 10!
    auto act1 = pool_elastic::next_action(observed, pools);
    require(act1 && act1->kind == pool_elastic::ActionKind::Split && act1->shard_id == 10, "expected Split on shard 10");

    // Case 2: Both shards in hysteresis band (50KB + 20KB = 70KB > 30KB merge, < 100KB split) -> No action!
    st0->set_kv_logical_bytes(50000);
    auto act2 = pool_elastic::next_action(observed, pools);
    require(!act2.has_value(), "expected no action in hysteresis band");

    // Case 3: Combined size drops below 30KB (12KB + 15KB = 27KB <= 30KB) -> Merge (10, 11)!
    st0->set_kv_logical_bytes(12000);
    st1->set_kv_logical_bytes(15000);
    auto act3 = pool_elastic::next_action(observed, pools);
    require(act3 && act3->kind == pool_elastic::ActionKind::Merge && act3->shard_id == 10 && act3->right_shard_id == 11,
            "expected Merge on (10, 11)");

    // Case 4: Single-bucket shard above split threshold -> cannot split further!
    bs0->set_bucket_end(1);
    bs1->set_bucket_begin(1);
    bs1->set_bucket_end(2);
    st0->set_kv_logical_bytes(500000);
    st1->set_kv_logical_bytes(500000);
    auto act4 = pool_elastic::next_action(observed, pools);
    require(!act4.has_value(), "single-bucket shards must not trigger split");

    std::cout << "[PASS] test_elastic_policy_decisions\n";
}

} // namespace

int main() {
    test_elastic_pool_creation_split_and_merge();
    test_elastic_policy_decisions();
    return 0;
}
