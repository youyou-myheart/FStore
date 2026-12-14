#pragma once

#include <algorithm>
#include <chrono>
#include <compare>
#include <cstdint>
#include <optional>
#include <stdexcept>
#include <tuple>
#include "fha/fha_storage.hpp"

namespace chunkstore::fha {

// Lease protocol constants. Every candidate fences the predecessor and
// waits takeover_grace before serving. Clock rates must stay within +/-10%:
// 1000/1.1 ms > 500/0.9 ms. Wall-clock offsets do not participate.
inline constexpr auto read_lease_duration = std::chrono::milliseconds(500);
inline constexpr auto takeover_grace = std::chrono::milliseconds(1000);
struct ReadTerm {
    std::uint64_t config_epoch = 0, slot = 0;
    bool operator==(const ReadTerm&) const = default;
};

class LeaseClock {
public:
    using Time = std::chrono::nanoseconds;
    virtual ~LeaseClock() = default;
    virtual Time now() const = 0;
    virtual void wait_until(Time deadline) = 0;
    static LeaseClock& system(); // Linux CLOCK_BOOTTIME includes host suspend.
};

struct ReadLeaseWindow {
    ReadTerm term;
    LeaseClock::Time sent, deadline;
};

// Owner-thread local read authorization. Follower progress remains separate.
class LeaderLease {
public:
    void begin(ReadTerm term) { term_ = term; revoke(); }
    void revoke() { valid_ = false; }
    bool renew(ReadTerm term, LeaseClock::Time sent, LeaseClock::Time confirmed) {
        if (term != term_) return false;
        if (sent < LeaseClock::Time::zero() || confirmed < sent || sent > LeaseClock::Time::max() - read_lease_duration) {
            revoke();
            throw Conflict("invalid read lease clock interval");
        }
        const auto deadline = sent + read_lease_duration;
        if (confirmed >= deadline) { revoke(); return false; }
        sent_ = sent; confirmed_ = confirmed; deadline_ = deadline; valid_ = true; return true;
    }
    bool valid(LeaseClock::Time now) const { return valid_ && now >= sent_ && now < deadline_; }
    bool recently_renewed(LeaseClock::Time now, LeaseClock::Time interval) const {
        return valid(now) && now >= confirmed_ && now - confirmed_ < interval;
    }
    ReadTerm check(LeaseClock::Time now) const {
        if (!valid(now)) throw Conflict("leader read lease expired; wait for a successful log renewal");
        return term_;
    }
    ReadLeaseWindow window(LeaseClock::Time now) const {
        return {check(now), sent_, deadline_};
    }
private:
    ReadTerm term_;
    LeaseClock::Time sent_{}, confirmed_{}, deadline_{};
    bool valid_ = false;
};

struct ProgressPosition {
    std::uint64_t slot = 0;
    std::uint64_t log_sequence = 0;
    std::uint64_t length = 0;
    std::uint64_t config_epoch = 0;
    std::uint64_t activation_bytes = 0;
    auto operator<=>(const ProgressPosition& other) const {
        return std::tie(config_epoch, slot, log_sequence, length, activation_bytes) <=>
               std::tie(other.config_epoch, other.slot, other.log_sequence, other.length, other.activation_bytes);
    }
    bool operator==(const ProgressPosition&) const = default;
};

// Local progress-based failure detector, NOT a linearizable read lease.
// Only quorum-observed increasing positions renew it. A failed observation
// makes no call to observe(), so it cannot prolong an absent leader's tenure.
class ProgressLease {
public:
    using Clock = std::chrono::steady_clock;

    ProgressLease(std::chrono::milliseconds timeout, Clock::time_point start)
        : timeout_(validate(timeout)), renewed_at_(start), deadline_(after(start, timeout_)) {}

    bool observe(ProgressPosition position, Clock::time_point now) {
        if (position_ && position <= *position_) return false;
        // steady_clock does not regress; clamping also prevents an older
        // supplied timestamp from moving a deadline backwards.
        now = std::max(now, renewed_at_);
        const auto next_deadline = after(now, timeout_);
        position_ = position;
        renewed_at_ = now;
        deadline_ = next_deadline;
        return true;
    }

    bool expired(Clock::time_point now) const { return now >= deadline_; }
    std::chrono::milliseconds elapsed(Clock::time_point now) const {
        if (now <= renewed_at_) return std::chrono::milliseconds::zero();
        // Diagnostic spans can exceed the signed clock duration even though
        // each endpoint is valid. Saturate rather than overflow subtraction.
        const auto start = renewed_at_.time_since_epoch();
        if (start < Clock::duration::zero() && now.time_since_epoch() > Clock::duration::max() + start) {
            return std::chrono::duration_cast<std::chrono::milliseconds>(Clock::duration::max());
        }
        return std::chrono::duration_cast<std::chrono::milliseconds>(now - renewed_at_);
    }
    std::chrono::milliseconds remaining(Clock::time_point now) const {
        if (expired(now)) return std::chrono::milliseconds::zero();
        // Round up a fractional last millisecond to avoid a busy timer loop.
        return std::chrono::ceil<std::chrono::milliseconds>(deadline_ - std::max(now, renewed_at_));
    }
    std::optional<ProgressPosition> position() const { return position_; }
    Clock::time_point deadline() const { return deadline_; }

private:
    static Clock::duration validate(std::chrono::milliseconds timeout) {
        if (timeout <= std::chrono::milliseconds::zero() ||
            timeout > std::chrono::duration_cast<std::chrono::milliseconds>(Clock::duration::max())) {
            throw std::invalid_argument("FHA election timeout must be positive and fit the monotonic clock");
        }
        return std::chrono::duration_cast<Clock::duration>(timeout);
    }
    static Clock::time_point after(Clock::time_point start, Clock::duration timeout) {
        if (start > Clock::time_point::max() - timeout) throw std::invalid_argument("FHA election deadline overflow");
        return start + timeout;
    }

    const Clock::duration timeout_;
    Clock::time_point renewed_at_, deadline_;
    std::optional<ProgressPosition> position_;
};

} // namespace chunkstore::fha
