#pragma once
#include <chrono>
#include <memory>
namespace chunkstore::master { class Store; }
namespace chunkstore { class ShardService; }
namespace chunkstore {
// Sends quorum-confirmed configuration deltas from each peer's ACKed base.
// Missing/expired bases fall back to full images; idle rounds refresh health.
class FConfigSync {
public:
    FConfigSync(master::Store&, ShardService&, std::chrono::milliseconds interval = std::chrono::milliseconds(500));
    ~FConfigSync();
private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};
}
