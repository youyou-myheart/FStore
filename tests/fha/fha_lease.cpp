#include "fha/fha_lease.hpp"
#include "support/unit.hpp"

#include <array>

using namespace chunkstore::fha;
using namespace std::chrono_literals;
using unit::check;
namespace {
const auto start = ProgressLease::Clock::time_point{} + 10s;

void leader_read_deadline_and_term() {
    LeaderLease lease; const ReadTerm first{7, 100}, next{8, 0};
    lease.begin(first);
    unit::expect<Conflict>([&] { lease.check(10s); });
    check(lease.renew(first, 10s, 10s + 100ms), "successful append did not grant lease");
    const auto window = lease.window(10s + 150ms);
    check(window.term == first && window.sent == 10s && window.deadline == 10s + 500ms,
          "published lease must not add the quorum round trip to its lifetime");
    unit::expect<Conflict>([&] { lease.window(10s - 1ns); });
    unit::expect<Conflict>([&] { lease.window(window.deadline); });
    check(lease.check(10s + 499ms) == first, "lease lost its term");
    check(lease.recently_renewed(10s + 199ms, 100ms), "heartbeat coalescing used send time instead of successful ACK time");
    check(!lease.recently_renewed(10s + 200ms, 100ms), "idle heartbeat missed its confirmation deadline");
    unit::expect<Conflict>([&] { lease.check(10s + 500ms); });
    check(!lease.renew(first, 11s, 11s + 500ms), "delayed ACK granted a fresh lease");
    lease.begin(next);
    check(!lease.renew(first, 12s, 12s), "old term ACK renewed new membership");
    check(lease.renew(next, 12s, 12s) && lease.check(12s) == next, "config epoch/slot reset confused lease");
    lease.revoke(); unit::expect<Conflict>([&] { lease.check(12s); });
    unit::expect<Conflict>([&] { lease.window(12s); });
    unit::expect<Conflict>([&] { lease.renew(next, LeaseClock::Time::max(), LeaseClock::Time::max()); });
    unit::expect<Conflict>([&] { lease.renew(next, 14s, 13s); });
}

void startup_grace_and_exact_deadline() {
    ProgressLease lease(1000ms, start);
    check(!lease.position() && lease.deadline() == start + 1000ms, "startup has no grace window");
    check(!lease.expired(start + 999ms) && lease.expired(start + 1000ms), "incorrect expiration boundary");
    check(lease.remaining(start + 999ms + 500us) == 1ms, "fractional timer duration should round up");
    check(lease.remaining(start + 1000ms) == 0ms && lease.remaining(start + 2s) == 0ms, "expired timer has positive duration");
    check(lease.elapsed(start + 2s) == 2000ms, "elapsed duration is wrong");
}

void only_quorum_progress_renews() {
    ProgressLease lease(1000ms, start);
    check(lease.observe({3, 7, 100}, start + 700ms), "first observed position must renew");
    check(lease.deadline() == start + 1700ms, "first observation lost its grace interval");
    check(!lease.observe({3, 7, 100}, start + 1600ms), "unchanged heartbeat extended timeout");
    check(!lease.observe({3, 7, 99}, start + 1650ms), "backwards length extended timeout");
    check(!lease.observe({3, 6, UINT64_MAX}, start + 1660ms), "old log extended timeout");
    check(!lease.observe({2, UINT64_MAX, UINT64_MAX}, start + 1690ms), "old primary extended timeout");
    check(lease.expired(start + 1700ms), "stale observations delayed election");
    check(lease.observe({3, 7, 101}, start + 1701ms), "new durable tail was ignored");
    check(lease.deadline() == start + 2701ms && !lease.expired(start + 2700ms), "progress did not renew full interval");
}

void rollover_and_new_primary() {
    ProgressLease lease(1000ms, start);
    lease.observe({4, 2, 8000000}, start);
    check(lease.observe({4, 3, 0}, start + 500ms), "log rollover reset to zero was treated as stale");
    check(!lease.observe({4, 2, UINT64_MAX}, start + 750ms), "late old log response renewed lease");
    check(lease.observe({5, 0, 0}, start + 1000ms), "new manifest generation did not advance position");
    check(!lease.observe({5, 0, 0}, start + 1900ms), "unchanged prepared manifest renewed timeout repeatedly");
    check(lease.expired(start + 2000ms), "empty prepared generation suppressed recovery indefinitely");
    check(lease.position() == ProgressPosition{5, 0, 0}, "stale observation changed remembered position");
}

void failures_and_old_timestamps() {
    ProgressLease lease(1000ms, start);
    check(lease.elapsed(start - 1s) == 0ms && lease.remaining(start - 1s) == 1000ms, "negative duration was exposed");
    lease.observe({1, 0, 10}, start + 100ms);
    const auto deadline = lease.deadline();
    // Failed or no-quorum observations do not call observe(). The timestamp
    // keeps advancing but a stalled leader never receives a fresh interval.
    check(!lease.expired(start + 900ms) && lease.expired(start + 1100ms), "failed probes renewed timeout");
    check(lease.deadline() == deadline && lease.elapsed(start + 1200ms) == 1100ms, "failure changed progress time");
    check(lease.observe({1, 0, 11}, start), "valid progress with old supplied time was discarded");
    check(lease.deadline() == deadline && lease.elapsed(start) == 0ms, "old supplied time moved deadline backwards");
}

void invalid_timeouts() {
    unit::expect<std::invalid_argument>([] { ProgressLease lease(0ms, start); });
    unit::expect<std::invalid_argument>([] { ProgressLease lease(-1ms, start); });
    unit::expect<std::invalid_argument>([] { ProgressLease lease(std::chrono::milliseconds::max(), start); });
    unit::expect<std::invalid_argument>([] { ProgressLease lease(1ms, ProgressLease::Clock::time_point::max()); });
}

void position_ordering_boundary_matrix() {
    constexpr std::array<std::uint64_t, 3> values{0, 1, UINT64_MAX};
    // The root dominates every log/tail value, and a LogChunk rollover
    // dominates byte lengths. Include zero and exhausted counter boundaries.
    for (const auto root : values) for (const auto log : values) for (const auto length : values) {
        const ProgressPosition previous{root, log, length};
        for (const auto next_root : values) for (const auto next_log : values) for (const auto next_length : values) {
            ProgressLease lease(1000ms, start);
            check(lease.observe(previous, start), "first observation, including all-zero progress, was ignored");
            const bool newer = next_root > root || (next_root == root &&
                (next_log > log || (next_log == log && next_length > length)));
            const ProgressPosition next{next_root, next_log, next_length};
            check(lease.observe(next, start + 900ms) == newer, "progress comparison violated root/log/tail ordering");
            check(lease.position() == (newer ? next : previous), "rejected observation changed stored progress");
            check(lease.deadline() == start + (newer ? 1900ms : 1000ms),
                  "lease deadline did not match accepted progress");
        }
    }
}

void deadline_overflow_rejection_is_atomic() {
    using Clock = ProgressLease::Clock;
    const auto near_limit = Clock::time_point::max() - 3ms;
    ProgressLease lease(2ms, near_limit);
    lease.observe({7, 1, 100}, near_limit);
    const auto original_position = lease.position();
    const auto original_deadline = lease.deadline();
    unit::expect<std::invalid_argument>([&] { lease.observe({7, 1, 101}, Clock::time_point::max() - 1ms); });
    check(lease.position() == original_position && lease.deadline() == original_deadline &&
          lease.elapsed(near_limit + 1ms) == 1ms,
          "rejected overflowing observation partially renewed the lease");
    // A stale position with an extreme timestamp is still a no-op; a valid
    // observation whose deadline is exactly representable must succeed.
    check(!lease.observe({7, 1, 100}, Clock::time_point::max()), "stale position was renewed at clock limit");
    check(lease.observe({8, 0, 0}, near_limit + 1ms), "exact maximum deadline was rejected");
    check(lease.deadline() == Clock::time_point::max() && lease.expired(Clock::time_point::max()),
          "maximum deadline did not expire exactly");
    check(lease.remaining(Clock::time_point::max() - Clock::duration(1)) == 1ms,
          "last clock tick did not round up to a positive wait");
}

void elapsed_extremes_saturate_without_overflow() {
    using Clock = ProgressLease::Clock;
    const auto earliest = Clock::time_point::min();
    const auto latest = Clock::time_point::max();
    ProgressLease lease(1ms, earliest);
    const auto bounded = std::chrono::duration_cast<std::chrono::milliseconds>(Clock::duration::max());
    check(lease.elapsed(latest) == bounded, "unrepresentable elapsed span did not saturate safely");
    check(lease.remaining(latest) == 0ms && lease.expired(latest), "extreme elapsed span extended deadline");
    check(lease.elapsed(earliest) == 0ms && lease.elapsed(earliest + 1234ms) == 1234ms,
          "minimum clock origin broke representable elapsed durations");
    ProgressLease crossing(2ms, Clock::time_point{} - 500us);
    check(crossing.elapsed(Clock::time_point{} + 499us) == 0ms &&
          crossing.elapsed(Clock::time_point{} + 500us) == 1ms,
          "elapsed duration across zero lost millisecond truncation semantics");
    check(crossing.remaining(Clock::time_point{} + 1ms) == 1ms &&
          crossing.expired(Clock::time_point{} + 1500us),
          "cross-zero deadline rounding or exact expiration is wrong");
}
}

int main() {
    return unit::run({{"leader lease deadline, late ACK and term", leader_read_deadline_and_term},
        {"startup_grace_and_exact_deadline", startup_grace_and_exact_deadline},
        {"only_quorum_progress_renews", only_quorum_progress_renews},
        {"rollover_and_new_primary", rollover_and_new_primary},
        {"failures_and_old_timestamps", failures_and_old_timestamps},
        {"invalid_timeouts", invalid_timeouts},
        {"position_ordering_boundary_matrix", position_ordering_boundary_matrix},
        {"deadline_overflow_rejection_is_atomic", deadline_overflow_rejection_is_atomic},
        {"elapsed_extremes_saturate_without_overflow", elapsed_extremes_saturate_without_overflow}});
}
