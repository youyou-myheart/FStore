#pragma once
#include "common/topology/fmaster_store.hpp"
#include <chrono>
#include <memory>
namespace chunkstore { class ShardService; }
namespace chunkstore::master {
class RecoveryMonitor {
public:
    RecoveryMonitor(Store& store, std::chrono::milliseconds grace = std::chrono::minutes(10),
                    std::chrono::milliseconds interval = std::chrono::seconds(1),
                    std::chrono::milliseconds timeout = std::chrono::minutes(5),
                    std::chrono::milliseconds scrub_interval = std::chrono::seconds(1), unsigned scrub_pages = 8, ShardService* fha = nullptr);
    ~RecoveryMonitor();
private:
    struct Impl; std::unique_ptr<Impl> impl_;
};
}
