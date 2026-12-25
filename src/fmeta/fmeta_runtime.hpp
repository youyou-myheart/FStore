#pragma once
#include "fmeta.pb.h"
#include "shard/shard_service.hpp"
#include "common/topology/fmaster_store.hpp"
#include <bthread/mutex.h>
#include <bthread/condition_variable.h>
#include <chrono>
#include <atomic>
#include <memory>
#include <optional>

namespace chunkstore::meta {
namespace wire = ::fstore::meta::v1;
class Runtime {
public:
    struct FhaOptions {
        std::optional<std::uint32_t> heartbeat_interval_ms;
        std::optional<std::uint32_t> election_timeout_ms;
        std::optional<std::uint32_t> rpc_timeout_ms;
        std::string fsm_mode = "memory";
        std::uint64_t fsm_memtable_bytes = 64ULL * 1024 * 1024;
        std::uint64_t fsm_block_cache_bytes = 256ULL * 1024 * 1024;
    };
    Runtime(const std::filesystem::path& directory, std::string node, std::string cluster, std::string endpoint,
            std::chrono::milliseconds timeout = std::chrono::seconds(5));
    Runtime(const std::filesystem::path& directory, std::string node, std::string cluster, std::string endpoint,
            std::chrono::milliseconds timeout, FhaOptions fha_options);
    ~Runtime();
    void push(const wire::PushConfigurationRequest&, wire::MetaStatus&);
    void status(wire::MetaStatus&);
    ShardService& acquire_call();
    void release_call() noexcept;
    class Call {
    public:
        explicit Call(Runtime&);
        ~Call();
        Call(const Call&) = delete;
        ShardService& control() { return *runtime_.control_; }
    private:
        Runtime& runtime_;
    };
private:
    bool ready() const;
    bool authorized() const;
    void status_locked(wire::MetaStatus&);
    const std::string node_, cluster_, endpoint_;
    const std::filesystem::path checkpoint_directory_;
    const std::filesystem::path sst_directory_;
    const std::chrono::milliseconds timeout_;
    const FhaOptions fha_options_;
    bthread::Mutex mutex_;
    bthread::ConditionVariable idle_;
    bool updating_ = false;
    unsigned active_ = 0;
    master::Store store_;
    std::atomic<std::int64_t> authorization_deadline_{0};
    std::unique_ptr<ShardService> control_;
    std::string worker_identity_, snapshot_bytes_, last_delta_;
    master::wire::Topology topology_;
    std::uint32_t checksum_ = 0;
    bool synchronized_ = false;
    std::uint64_t full_pushes_ = 0, delta_pushes_ = 0, refresh_pushes_ = 0, sync_bytes_ = 0;
    std::vector<std::uint32_t> local_;
    std::uint64_t revision_ = 0;
    std::chrono::steady_clock::time_point refreshed_{};
};
}
