#pragma once
#include "common/topology/fmaster_store.hpp"
#include <chrono>
#include <memory>

namespace chunkstore::master {
// Bounded inventory work and potentially slow copies run on separate OS threads.
class ChunkScrubber {
public:
    ChunkScrubber(Store&, std::chrono::milliseconds interval, std::chrono::milliseconds timeout, unsigned pages_per_round = 8);
    ~ChunkScrubber();
private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};
}
