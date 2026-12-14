#include "fha/fha_checkpoint_io.hpp"
#include "common/async.hpp"
#include <algorithm>
#include <atomic>
#include <chrono>

namespace chunkstore::fha {
namespace {
std::atomic<unsigned> active_writes{0};
std::atomic<std::int64_t> next_io_ns{0};
using Clock = std::chrono::steady_clock;
std::int64_t now_ns() { return std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now().time_since_epoch()).count(); }
}
void CheckpointIo::pause(const std::function<void()>& maintenance) {
    if (maintenance) maintenance();
    async::Loop::current().run_one_until(Clock::now() + std::chrono::milliseconds(1));
}
void CheckpointIo::admit(std::size_t bytes, const std::function<void()>& maintenance) {
    // Charge physical replica bytes, not merely logical snapshot bytes.
    // No accumulated idle credit: a newly started snapshot cannot burst an
    // entire FSM into the page cache. Shared by shards in this process.
    const auto duration = static_cast<std::int64_t>(bytes * 1000000000ULL / bytes_per_second);
    auto prior = next_io_ns.load(std::memory_order_relaxed);
    std::int64_t start;
    do { start = std::max(prior, now_ns()); }
    while (!next_io_ns.compare_exchange_weak(prior, start + duration, std::memory_order_relaxed));
    while (now_ns() < start) pause(maintenance);
}
bool CheckpointIo::try_acquire() {
    auto active = active_writes.load(std::memory_order_relaxed);
    while (active < max_writes) {
        if (active_writes.compare_exchange_weak(active, active + 1, std::memory_order_acquire)) return true;
    }
    return false;
}
void CheckpointIo::release() { active_writes.fetch_sub(1, std::memory_order_release); }
}
