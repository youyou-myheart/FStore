#pragma once

#include <algorithm>
#include <chrono>
#include <compare>
#include <cstdint>
#include <optional>
#include <stdexcept>

namespace chunkstore::fha {

struct ProgressPosition {
    std::uint64_t slot = 0;
    std::uint64_t log_sequence = 0;
    std::uint64_t length = 0;
    auto operator<=>(const ProgressPosition&) const = default;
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
