#include "fmaster/fmaster_shard_scheduler.hpp"
#include "fmaster/shard_scheduler_policy.hpp"
#include "shard/shard_service.hpp"
#include "common/topology/fmaster_store.hpp"
#include "fha/fha_storage_rpc.hpp"
#include "fha/fha_paxos.hpp"
#include <brpc/channel.h>
#include <brpc/controller.h>
#include <chrono>

namespace chunkstore::master {
void schedule_shards(Store& store, ShardService& fha) {
    wire::ListResponse observed; store.list(observed);
    for (const auto& shard : observed.topology().metadata().shards()) if (shard.provisioning()) {
        // Elections remain disabled until this all-five empty-root initialization
        // is durably acknowledged in the topology. Retrying an empty root is safe;
        // used roots are never silently recreated by bootstrap().
        fha.configuration_barrier();
        std::vector<std::shared_ptr<fha::Replica>> replicas;
        for (const auto& endpoint : observed.topology().metadata().voter_endpoints()) replicas.push_back(std::make_shared<fha::RpcReplica>(endpoint, 100));
        fha::PaxosRoot root(std::move(replicas), shard.root_chunk_id(), "fmaster-provision", observed.topology().metadata().capacity());
        root.bootstrap();
        store.complete_shard_provisioning(shard.id(), observed.topology().revision());
        return;
    }
    const auto now = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count();
    auto decision = scheduling::next(observed, static_cast<std::uint64_t>(now));
    if (!decision) return;
    fha.configuration_barrier();
    wire::ApplyConfigRequest update; update.set_expected_revision(observed.topology().revision());
    *update.mutable_topology() = decision->topology;
    const auto committed = store.apply_config(update);
    if (decision->campaign_target.empty()) return;
    // A committed intent survives lost RPC replies and FMaster failover. A
    // fresh barrier plus CAS prevents a stale planner from editing placement.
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
    // An error or lost ACK is uncertain, not a reason to remove a replica.
    // The next round checks actual leader/progress before retry/completion.
}
}
