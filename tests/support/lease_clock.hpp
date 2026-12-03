#pragma once
#include "fha/fha_lease.hpp"
#include <functional>

namespace test {
// Shared by every simulated peer in a fixture. Waiting advances protocol time
// without wall-clock sleeps; hooks exercise pauses/role changes at read checks.
class LeaseClock final : public chunkstore::fha::LeaseClock {
public:
    Time time = std::chrono::seconds(10);
    mutable unsigned reads = 0;
    unsigned waits = 0;
    std::function<void(unsigned)> on_read;
    std::function<void(Time)> on_wait;
    Time now() const override {
        ++reads;
        if (auto hook = on_read) hook(reads);
        return time;
    }
    void wait_until(Time deadline) override {
        ++waits;
        if (on_wait) on_wait(deadline);
        time = std::max(time, deadline);
    }
    void advance(Time duration) { time += duration; }
};
}
