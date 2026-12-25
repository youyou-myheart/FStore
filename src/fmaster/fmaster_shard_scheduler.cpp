#include "fmaster/fmaster_shard_scheduler.hpp"
#include "fmaster/pool_elastic_policy.hpp"
#include "fmaster/shard_scheduler_policy.hpp"
#include "shard/shard_service.hpp"
#include "common/routing/space_shard.hpp"
#include "common/topology/fmaster_store.hpp"
#include "fha/fha_storage_rpc.hpp"
#include "fha/fha_paxos.hpp"
#include <brpc/channel.h>
#include <brpc/controller.h>
#include <chrono>
#include <cstdio>
#include <iomanip>
#include <sstream>
#include <thread>

namespace chunkstore::master {
namespace {

std::string hex16(std::uint64_t value) {
    std::ostringstream oss;
    oss << std::hex << std::setw(16) << std::setfill('0') << value;
    return oss.str();
}

std::vector<std::string> shard_host_endpoints(const wire::Topology& topo, std::uint32_t shard_id) {
    std::vector<std::string> out;
    for (const auto& s : topo.metadata().shards()) {
        if (s.id() != shard_id) continue;
        for (const auto& fid : s.fmeta_ids()) {
            for (const auto& m : topo.fmetas()) {
                if (m.id() == fid && !m.disabled()) out.push_back(m.endpoint());
            }
        }
        break;
    }
    return out;
}

void wait_fmeta_converged(Store& store, std::uint64_t target_config_rev,
                          std::chrono::milliseconds timeout = std::chrono::seconds(10)) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
        wire::ListResponse observed;
        store.list(observed);
        bool all_synced = !observed.fmetas().empty();
        for (const auto& m : observed.fmetas()) {
            if (!m.online()) continue;
            if (!m.ready() || m.configuration_revision() < target_config_rev) {
                all_synced = false;
                break;
            }
        }
        if (all_synced) return;
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
}

std::string find_shard_leader(Store& store, std::uint32_t shard_id, bool campaign_if_missing,
                              std::chrono::milliseconds timeout = std::chrono::seconds(15)) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    bool campaigned = false;
    while (std::chrono::steady_clock::now() < deadline) {
        wire::ListResponse observed;
        store.list(observed);
        const auto eps = shard_host_endpoints(observed.topology(), shard_id);
        for (const auto& ep : eps) {
            brpc::Channel ch;
            brpc::ChannelOptions opt;
            opt.protocol = brpc::PROTOCOL_BAIDU_STD;
            opt.connection_type = brpc::CONNECTION_TYPE_SINGLE;
            opt.connect_timeout_ms = 500;
            opt.timeout_ms = 2000;
            opt.max_retry = 0;
            if (ch.Init(ep.c_str(), &opt) != 0) continue;
            ::fstore::fha::control::v1::FhaService_Stub stub(&ch);
            ::fstore::fha::control::v1::ShardRequest req;
            req.set_shard_id(shard_id);
            ::fstore::fha::control::v1::StatusResponse resp;
            brpc::Controller cntl;
            stub.Status(&cntl, &req, &resp, nullptr);
            if (!cntl.Failed() && resp.has_status() && resp.status().code() == ::fstore::fha::v1::OK &&
                resp.shard().leader()) {
                return ep;
            }
        }
        if (campaign_if_missing && !campaigned && !eps.empty()) {
            brpc::Channel ch;
            brpc::ChannelOptions opt;
            opt.protocol = brpc::PROTOCOL_BAIDU_STD;
            opt.connection_type = brpc::CONNECTION_TYPE_SINGLE;
            opt.connect_timeout_ms = 500;
            opt.timeout_ms = 5000;
            opt.max_retry = 0;
            if (ch.Init(eps.front().c_str(), &opt) == 0) {
                ::fstore::fha::control::v1::FhaService_Stub stub(&ch);
                ::fstore::fha::control::v1::ShardRequest req;
                req.set_shard_id(shard_id);
                ::fstore::fha::control::v1::CampaignResponse resp;
                brpc::Controller cntl;
                stub.Campaign(&cntl, &req, &resp, nullptr);
                if (!cntl.Failed() && resp.has_status() && resp.status().code() == ::fstore::fha::v1::OK &&
                    resp.shard().leader()) {
                    return eps.front();
                }
                if (!cntl.Failed() && resp.has_status() && resp.status().code() == ::fstore::fha::v1::OK) {
                    campaigned = true;
                }
            }
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
    throw Error(wire::CONFLICT, "timed out waiting for leader of shard " + std::to_string(shard_id));
}

void migrate_batch_rpc(const std::string& endpoint, std::uint32_t shard_id,
                       const std::vector<std::pair<std::string, std::string>>& puts,
                       const std::vector<std::string>& deletes) {
    if (puts.empty() && deletes.empty()) return;
    brpc::Channel ch;
    brpc::ChannelOptions opt;
    opt.protocol = brpc::PROTOCOL_BAIDU_STD;
    opt.connection_type = brpc::CONNECTION_TYPE_SINGLE;
    opt.connect_timeout_ms = 1000;
    opt.timeout_ms = 10000;
    opt.max_retry = 0;
    if (ch.Init(endpoint.c_str(), &opt) != 0) throw Error(wire::STORAGE_ERROR, "failed to connect to shard leader " + endpoint);
    ::fstore::fha::control::v1::FhaService_Stub stub(&ch);
    ::fstore::fha::control::v1::MigrateBatchRequest req;
    req.set_shard_id(shard_id);
    for (const auto& [k, v] : puts) {
        auto* p = req.add_puts();
        p->set_key(k);
        p->set_value(v);
    }
    for (const auto& d : deletes) req.add_deletes(d);
    ::fstore::fha::control::v1::MigrateBatchResponse resp;
    brpc::Controller cntl;
    stub.MigrateBatch(&cntl, &req, &resp, nullptr);
    if (cntl.Failed() || !resp.has_status() || resp.status().code() != ::fstore::fha::v1::OK) {
        throw Error(wire::STORAGE_ERROR, "MigrateBatch failed on shard " + std::to_string(shard_id) + ": " +
            (cntl.Failed() ? cntl.ErrorText() : resp.status().message()));
    }
}

std::vector<std::pair<std::string, std::string>> scan_prefix_rpc(const std::string& endpoint, std::uint32_t shard_id,
                                                                 const std::string& prefix) {
    brpc::Channel ch;
    brpc::ChannelOptions opt;
    opt.protocol = brpc::PROTOCOL_BAIDU_STD;
    opt.connection_type = brpc::CONNECTION_TYPE_SINGLE;
    opt.connect_timeout_ms = 1000;
    opt.timeout_ms = 10000;
    opt.max_retry = 0;
    if (ch.Init(endpoint.c_str(), &opt) != 0) throw Error(wire::STORAGE_ERROR, "failed to connect to shard leader " + endpoint);
    ::fstore::fha::control::v1::FhaService_Stub stub(&ch);

    std::vector<std::pair<std::string, std::string>> all;
    std::optional<std::string> cursor;
    for (;;) {
        ::fstore::fha::control::v1::ScanRawRequest req;
        req.set_shard_id(shard_id);
        req.set_prefix(prefix);
        req.set_limit(512);
        if (cursor) req.set_start_after(*cursor);
        ::fstore::fha::control::v1::ScanRawResponse resp;
        brpc::Controller cntl;
        stub.ScanRaw(&cntl, &req, &resp, nullptr);
        if (cntl.Failed() || !resp.has_status() || resp.status().code() != ::fstore::fha::v1::OK) {
            throw Error(wire::STORAGE_ERROR, "ScanRaw failed on shard " + std::to_string(shard_id) + ": " +
                (cntl.Failed() ? cntl.ErrorText() : resp.status().message()));
        }
        for (const auto& e : resp.entries()) {
            all.emplace_back(e.key(), e.value());
        }
        if (!resp.has_more() || resp.entries().empty()) break;
        cursor = resp.entries(resp.entries_size() - 1).key();
    }
    return all;
}

} // namespace

void execute_pool_split(Store& store, ShardService* fha,
                        const wire::SplitPoolShardRequest& request,
                        wire::SplitPoolShardResponse& response) {
    if (fha) fha->configuration_barrier();
    const auto prep = store.prepare_pool_split(
        request.pool(), request.shard_id(),
        request.has_expected_revision() ? std::optional(request.expected_revision()) : std::nullopt);

    try {
        // 1. Bootstrap child shard's PaxosRoot across the 5 storage voters and complete provisioning.
        wire::ListResponse observed;
        store.list(observed);
        std::vector<std::shared_ptr<fha::Replica>> replicas;
        for (const auto& ep : observed.topology().metadata().voter_endpoints()) {
            replicas.push_back(std::make_shared<fha::RpcReplica>(ep, 200));
        }
        fha::PaxosRoot root(std::move(replicas), prep.child_root_chunk_id, "fmaster-split",
                            observed.topology().metadata().capacity());
        root.bootstrap();
        store.complete_shard_provisioning(prep.child_shard_id, observed.topology().revision());

        // 2. Locate parent leader and wait for child leader to come up.
        const std::string parent_ep = find_shard_leader(store, prep.parent_shard_id, false);
        const std::string child_ep = find_shard_leader(store, prep.child_shard_id, true);

        // 3. Migrate all pool keys whose virtual bucket falls in [split_bucket, bucket_end).
        const std::string pool_hex = hex16(prep.pool_id);
        const std::vector<std::string> prefixes = {
            "fuser/pool/" + pool_hex + "/data/",
            "fmaster/pool-name/" + pool_hex + "/",
        };
        std::vector<std::pair<std::string, std::string>> to_move;
        for (const auto& prefix : prefixes) {
            auto entries = scan_prefix_rpc(parent_ep, prep.parent_shard_id, prefix);
            for (auto& [k, v] : entries) {
                const std::string_view user_key = std::string_view(k).substr(prefix.size());
                const std::uint32_t bucket = static_cast<std::uint32_t>(meta::hash_name(user_key) % prep.max_shards);
                if (bucket >= prep.split_bucket && bucket < prep.bucket_end) {
                    to_move.emplace_back(std::move(k), std::move(v));
                }
            }
        }
        constexpr std::size_t kBatchSize = 256;
        for (std::size_t i = 0; i < to_move.size(); i += kBatchSize) {
            const std::size_t end = std::min(to_move.size(), i + kBatchSize);
            std::vector<std::pair<std::string, std::string>> batch(to_move.begin() + i, to_move.begin() + end);
            migrate_batch_rpc(child_ep, prep.child_shard_id, batch, {});
        }

        // 4. Atomic topology cutover: parent=[begin, mid), child=[mid, end), routing_epoch++.
        std::uint64_t new_rev = 0;
        const auto updated_pool = store.commit_pool_split(request.pool(), prep.parent_shard_id, prep.child_shard_id, &new_rev);

        // Wait until all online FMetas have received the new configuration before deleting
        // migrated keys from parent, preventing stale-topology reads from seeing missing keys!
        wait_fmeta_converged(store, store.configuration_snapshot().revision());

        // 5. Cleanup migrated keys from parent shard (best-effort; parent now rejects [mid, end) via WRONG_SHARD).
        try {
            for (std::size_t i = 0; i < to_move.size(); i += kBatchSize) {
                const std::size_t end = std::min(to_move.size(), i + kBatchSize);
                std::vector<std::string> dels;
                dels.reserve(end - i);
                for (std::size_t j = i; j < end; ++j) dels.push_back(to_move[j].first);
                migrate_batch_rpc(parent_ep, prep.parent_shard_id, {}, dels);
            }
        } catch (const std::exception& e) {
            std::fprintf(stderr, "Split cleanup warning (parent=%u): %s\n", prep.parent_shard_id, e.what());
        }

        response.Clear();
        response.mutable_status()->set_code(wire::OK);
        response.set_revision(new_rev);
        *response.mutable_pool() = updated_pool;
        response.set_parent_shard_id(prep.parent_shard_id);
        response.set_child_shard_id(prep.child_shard_id);
        response.set_split_bucket(prep.split_bucket);
        response.set_migrated_keys(to_move.size());
    } catch (...) {
        try { store.abort_pool_split(request.pool(), prep.child_shard_id); } catch (...) {}
        throw;
    }
}

void execute_pool_merge(Store& store, ShardService* fha,
                        const wire::MergePoolShardsRequest& request,
                        wire::MergePoolShardsResponse& response) {
    if (fha) fha->configuration_barrier();
    const auto pool = store.pool_metadata(request.pool());
    if (pool.max_shards() == 0) throw Error(wire::INVALID_ARGUMENT, "Pool is not an elastic virtual-bucket Pool");
    if (pool.bucket_shards_size() <= static_cast<int>(pool.min_shards())) {
        throw Error(wire::CONFLICT, "Pool is already at min_shards and cannot merge further");
    }
    bool adjacent = false;
    for (int i = 0; i + 1 < pool.bucket_shards_size(); ++i) {
        if (pool.bucket_shards(i).shard_id() == request.left_shard_id() &&
            pool.bucket_shards(i + 1).shard_id() == request.right_shard_id()) {
            adjacent = true;
            break;
        }
    }
    if (!adjacent) throw Error(wire::INVALID_ARGUMENT, "left_shard_id and right_shard_id must be adjacent shards in Pool");

    // 1. Locate leaders of both shards.
    const std::string left_ep = find_shard_leader(store, request.left_shard_id(), false);
    const std::string right_ep = find_shard_leader(store, request.right_shard_id(), false);

    // 2. Migrate all pool keys from right shard into left shard (disjoint buckets -> zero collision).
    const std::string pool_hex = hex16(pool.id());
    const std::vector<std::string> prefixes = {
        "fuser/pool/" + pool_hex + "/data/",
        "fmaster/pool-name/" + pool_hex + "/",
    };
    std::vector<std::pair<std::string, std::string>> to_move;
    for (const auto& prefix : prefixes) {
        auto entries = scan_prefix_rpc(right_ep, request.right_shard_id(), prefix);
        for (auto& kv : entries) to_move.push_back(std::move(kv));
    }
    constexpr std::size_t kBatchSize = 256;
    for (std::size_t i = 0; i < to_move.size(); i += kBatchSize) {
        const std::size_t end = std::min(to_move.size(), i + kBatchSize);
        std::vector<std::pair<std::string, std::string>> batch(to_move.begin() + i, to_move.begin() + end);
        migrate_batch_rpc(left_ep, request.left_shard_id(), batch, {});
    }

    // 3. Atomic topology cutover: expand left=[begin, end), retire right shard.
    std::uint64_t new_rev = 0;
    const auto updated_pool = store.commit_pool_merge(
        request.pool(), request.left_shard_id(), request.right_shard_id(),
        request.has_expected_revision() ? std::optional(request.expected_revision()) : std::nullopt,
        &new_rev);

    wait_fmeta_converged(store, store.configuration_snapshot().revision());

    response.Clear();
    response.mutable_status()->set_code(wire::OK);
    response.set_revision(new_rev);
    *response.mutable_pool() = updated_pool;
    response.set_merged_shard_id(request.left_shard_id());
    response.set_retired_shard_id(request.right_shard_id());
    response.set_migrated_keys(to_move.size());
}

void schedule_shards(Store& store, ShardService& fha) {
    wire::ListResponse observed; store.list(observed);
    wire::ListPoolsResponse pools_check; store.list_pools({}, pools_check);
    std::set<std::uint32_t> split_children;
    for (const auto& p : pools_check.pools()) {
        for (auto cid : p.provisioning_shard_ids()) split_children.insert(cid);
    }
    for (const auto& shard : observed.topology().metadata().shards()) if (shard.provisioning() && !split_children.contains(shard.id())) {
        fha.configuration_barrier();
        std::vector<std::shared_ptr<fha::Replica>> replicas;
        for (const auto& endpoint : observed.topology().metadata().voter_endpoints()) replicas.push_back(std::make_shared<fha::RpcReplica>(endpoint, 100));
        fha::PaxosRoot root(std::move(replicas), shard.root_chunk_id(), "fmaster-provision", observed.topology().metadata().capacity());
        root.bootstrap();
        store.complete_shard_provisioning(shard.id(), observed.topology().revision());
        return;
    }

    // Automatic elastic virtual-bucket Pool Split / Merge based on observed shard KV size.
    // Run asynchronously off the FConfigSync thread so FConfigSync continues pushing
    // the new topology to FMetas while split/merge waits for leader election & convergence!
    static std::atomic<bool> elastic_in_flight{false};
    if (!elastic_in_flight.load(std::memory_order_acquire)) {
        try {
            wire::ListPoolsResponse pools;
            store.list_pools({}, pools);
            if (auto act = pool_elastic::next_action(observed, pools)) {
                if (!elastic_in_flight.exchange(true, std::memory_order_acq_rel)) {
                    std::thread([&store, &fha, action = *act] {
                        struct Guard { ~Guard() { elastic_in_flight.store(false, std::memory_order_release); } } g;
                        try {
                            if (action.kind == pool_elastic::ActionKind::Split) {
                                wire::SplitPoolShardRequest req;
                                req.set_pool(action.pool_name);
                                req.set_shard_id(action.shard_id);
                                wire::SplitPoolShardResponse resp;
                                execute_pool_split(store, &fha, req, resp);
                            } else {
                                wire::MergePoolShardsRequest req;
                                req.set_pool(action.pool_name);
                                req.set_left_shard_id(action.shard_id);
                                req.set_right_shard_id(action.right_shard_id);
                                wire::MergePoolShardsResponse resp;
                                execute_pool_merge(store, &fha, req, resp);
                            }
                        } catch (const std::exception& e) {
                            std::fprintf(stderr, "Elastic pool scheduler: %s\n", e.what());
                        }
                    }).detach();
                    return;
                }
            }
        } catch (const std::exception& e) {
            std::fprintf(stderr, "Elastic pool scheduler: %s\n", e.what());
        }
    }

    const auto now = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count();
    auto decision = scheduling::next(observed, static_cast<std::uint64_t>(now));
    if (!decision) return;
    fha.configuration_barrier();
    wire::ApplyConfigRequest update; update.set_expected_revision(observed.topology().revision());
    *update.mutable_topology() = decision->topology;
    const auto committed = store.apply_config(update);
    if (decision->campaign_target.empty()) return;
    fha.configuration_barrier();
    wire::ListResponse current; store.list(current);
    if (current.topology().revision() != committed || !current.topology().scheduling().enabled()) return;
    std::string endpoint;
    for (const auto& node : current.topology().fmetas()) if (node.id() == decision->transfer_source && !node.disabled()) endpoint = node.endpoint();
    if (endpoint.empty()) return;
    brpc::Channel channel; brpc::ChannelOptions options;
    options.protocol = brpc::PROTOCOL_BAIDU_STD; options.connection_type = brpc::CONNECTION_TYPE_SINGLE;
    options.connect_timeout_ms = 200; options.timeout_ms = 1000; options.max_retry = 0;
    if (channel.Init(endpoint.c_str(), &options)) throw std::runtime_error("invalid scheduled FMeta endpoint");
    ::fstore::fha::control::v1::FhaService_Stub stub(&channel);
    ::fstore::fha::control::v1::TransferLeaderRequest request; request.set_shard_id(decision->shard_id);
    request.set_target_node_id(decision->campaign_target);
    request.set_expected_manifest_id(decision->transfer_manifest);
    request.set_command_id("scheduler-" + std::to_string(current.topology().schedule_state().active().id()));
    ::fstore::fha::control::v1::StatusResponse response; brpc::Controller call;
    stub.TransferLeader(&call, &request, &response, nullptr);
}
}
