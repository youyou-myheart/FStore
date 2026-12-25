#include "fmaster/fconfig_sync.hpp"
#include "common/config/fconfig_delta.hpp"
#include "fmaster/fmaster_shard_scheduler.hpp"
#include "common/topology/fmaster_store.hpp"
#include "shard/shard_service.hpp"
#include "fmeta.pb.h"
#include <brpc/channel.h>
#include <brpc/controller.h>
#include <brpc/callback.h>
#include <condition_variable>
#include <map>
#include <thread>
#include <cstdio>

namespace chunkstore {
struct FConfigSync::Impl {
    master::Store& store;
    ShardService& fha;
    const std::chrono::milliseconds interval;
    struct Target { std::weak_ptr<const config_sync::Image> acknowledged; std::string id; std::chrono::steady_clock::time_point configured; brpc::Channel channel; ::fstore::meta::v1::FConfigSyncService_Stub stub{&channel}; };
    struct Pending { std::shared_ptr<const ::fstore::meta::v1::PushConfigurationRequest> request; brpc::Controller call; ::fstore::meta::v1::MetaStatus response; bool started = false; ~Pending() { if (started) brpc::Join(call.call_id()); } };
    std::jthread worker;
    Impl(master::Store& s, ShardService& f, std::chrono::milliseconds i) : store(s), fha(f), interval(i), worker([this](std::stop_token stop) { run(stop); }) {}
    ~Impl() { worker.request_stop(); worker.join(); }
    void run(std::stop_token stop) {
        // Channels, request/response buffers and destruction stay on this owner.
        std::map<std::string, std::unique_ptr<Target>> targets;
        config_sync::History history;
        std::shared_ptr<const config_sync::Image> current;
        std::mutex mutex; std::condition_variable_any timer; std::unique_lock lock(mutex);
        while (!stop.stop_requested()) {
            try {
                if (store.configuration_writable()) {
                    fha.configuration_barrier();
                    ::fstore::master::v1::ListResponse observations;
                    store.list(observations);
                    auto update = store.configuration_update(current ? current->snapshot.revision() : 0);
                    if (update) current = history.remember(std::move(*update));
                    if (!current || current->snapshot.topology().SerializeAsString() != observations.topology().SerializeAsString()) continue;
                    const auto now = std::chrono::steady_clock::now();
                    // Keep old endpoints briefly for revocation; freshness
                    // expiry also fences unreachable/forgotten runtimes.
                    for (const auto& node : current->snapshot.topology().fmetas()) {
                        if (!targets.contains(node.endpoint())) {
                            auto target = std::make_unique<Target>(); brpc::ChannelOptions options;
                            options.protocol = brpc::PROTOCOL_BAIDU_STD; options.connection_type = brpc::CONNECTION_TYPE_SINGLE;
                            options.connect_timeout_ms = 200; options.timeout_ms = 1000; options.max_retry = 0;
                            if (target->channel.Init(node.endpoint().c_str(), &options)) throw std::invalid_argument("invalid FMeta endpoint");
                            targets.emplace(node.endpoint(), std::move(target));
                        }
                        auto& target = *targets.at(node.endpoint());
                        if (target.id != node.id()) { target.acknowledged.reset(); }
                        target.id = node.id(); target.configured = now;
                    }
                    for (auto it = targets.begin(); it != targets.end();) {
                        if (now - it->second->configured > std::chrono::seconds(10)) it = targets.erase(it);
                        else ++it;
                    }
                    // Nodes with the same acknowledged base share the encoded
                    // request. Diff each base once, not once per FMeta.
                    std::map<std::uint64_t, std::shared_ptr<const ::fstore::meta::v1::PushConfigurationRequest>> requests;
                    std::vector<std::unique_ptr<Pending>> pending; pending.reserve(targets.size());
                    for (const auto& [endpoint, target] : targets) {
                        (void)endpoint;
                        auto item = std::make_unique<Pending>(); pending.push_back(std::move(item));
                        auto base = target->acknowledged.lock();
                        const auto key = base ? base->snapshot.revision() : 0;
                        auto& prepared = requests[key];
                        if (!prepared) prepared = std::make_shared<const ::fstore::meta::v1::PushConfigurationRequest>(
                            config_sync::prepare(*current, base.get(), observations));
                        auto& call = *pending.back(); call.request = prepared; call.started = true;
                        target->stub.PushConfiguration(&call.call, call.request.get(), &call.response, brpc::DoNothing());
                    }
                    struct ShardProbe {
                        brpc::Controller call;
                        ::fstore::fha::control::v1::ShardRequest request;
                        ::fstore::fha::control::v1::StatusResponse response;
                        bool started = false;
                        ~ShardProbe() { if (started) brpc::Join(call.call_id()); }
                    };
                    std::map<std::string, std::vector<std::unique_ptr<ShardProbe>>> probes;
                    // Probe all owner threads concurrently. Requests, responses
                    // and channels stay allocated/released on this sync owner.
                    std::size_t probe_index = 0;
                    for (const auto& [endpoint, target] : targets) {
                        auto& call = *pending.at(probe_index++); brpc::Join(call.call.call_id()); call.started = false;
                        if (call.call.Failed() || call.response.node_id() != target->id ||
                            !config_sync::acknowledged(*current, call.response) || !call.response.ready()) continue;
                        ::fstore::fha::control::v1::FhaService_Stub control(&target->channel);
                        for (auto id : call.response.local_shards()) {
                            auto p = std::make_unique<ShardProbe>(); p->request.set_shard_id(id);
                            auto& probe = *p; probes[endpoint].push_back(std::move(p)); probe.started = true;
                            control.Status(&probe.call, &probe.request, &probe.response, brpc::DoNothing());
                        }
                    }
                    // All calls run concurrently; one unreachable FMeta cannot
                    // serially delay every healthy target by its RPC timeout.
                    std::size_t index = 0;
                    for (const auto& [endpoint, target] : targets) {
                        auto& call = *pending.at(index++);
                        ::fstore::master::v1::MetaObservation observation;
                        if (call.call.Failed()) observation.set_error(call.call.ErrorText());
                        else if (!call.response.has_status()) observation.set_error("FMeta response missing status");
                        else if (call.response.status().code() != ::fstore::master::v1::OK) observation.set_error(call.response.status().message());
                        else if (call.response.node_id() != target->id) observation.set_error("FMeta node identity mismatch");
                        else {
                            if (config_sync::acknowledged(*current, call.response)) {
                                target->acknowledged = current;
                                observation.set_topology_revision(current->snapshot.topology().revision());
                            }
                            else target->acknowledged.reset();
                            if (call.response.need_snapshot()) observation.set_error("FMeta requested full configuration snapshot");
                            observation.set_online(true); observation.set_ready(call.response.ready());
                            observation.set_configuration_revision(call.response.configuration_revision());
                            *observation.mutable_local_shards() = call.response.local_shards();
                            for (auto& p : probes[endpoint]) {
                                brpc::Join(p->call.call_id()); p->started = false;
                                auto* report = observation.add_shards(); report->set_shard_id(p->request.shard_id());
                                const auto& status = p->response.shard();
                                if (p->call.Failed()) report->set_error(p->call.ErrorText());
                                else if (!p->response.has_status() || p->response.status().code() != ::fstore::fha::v1::OK ||
                                    status.node_id() != target->id || status.shard_id() != p->request.shard_id()) report->set_error("FHA status unavailable or identity mismatch");
                                else {
                                    report->set_leader(status.leader()); report->set_slot(status.slot());
                                    report->set_manifest_id(status.manifest_id()); report->set_last_lsn(status.last_lsn());
                                    report->set_last_applied(status.last_applied());
                                    const std::uint64_t total_kv = status.kv_key_bytes() + status.kv_value_bytes();
                                    const std::uint64_t overhead_kv = status.dedup_bytes() + status.kv_watch_bytes();
                                    report->set_kv_logical_bytes(total_kv > overhead_kv ? (total_kv - overhead_kv) : 0);
                                    report->set_kv_keys(status.kv_keys());
                                }
                            }
                        }
                        // A transport timeout has an uncertain outcome; keep
                        // the confirmed base. Receiver mismatch/lost ACK will
                        // request a full image, never advance speculatively.
                        if (!call.call.Failed() && (!call.response.has_status() || call.response.status().code() != ::fstore::master::v1::OK ||
                            call.response.node_id() != target->id)) target->acknowledged.reset();
                        store.record_meta(target->id, endpoint, observation);
                    }
                    master::schedule_shards(store, fha);
                }
            } catch (const std::exception& error) { std::fprintf(stderr, "FConfigSync: %s\n", error.what()); }
            timer.wait_for(lock, stop, interval, [] { return false; });
        }
    }
};
FConfigSync::FConfigSync(master::Store& store, ShardService& fha, std::chrono::milliseconds interval)
    : impl_(std::make_unique<Impl>(store, fha, interval)) {}
FConfigSync::~FConfigSync() = default;
}
