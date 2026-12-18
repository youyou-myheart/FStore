#pragma once

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <filesystem>
#include <mutex>
#include <sys/stat.h>

namespace chunkstore {

// Coordinates QoS isolation between high-priority metaspace (FHA consensus
// journal, Paxos root, manifest) I/O and bulk data-plane ChunkStore writeback.
//
// Design invariants:
//   1. Express-Lane Wait-Freedom: Foreground metaspace reads and writes NEVER
//      wait on bulk data locks, token buckets, or semaphores. On the uncontended
//      path (no bulk writer currently sleeping on cv_), begin_meta_write() and
//      end_meta_write() execute zero mutex operations.
//   2. Starvation-Free Bulk Pacing: When metaspace and ordinary chunks share
//      the same underlying block device (same_device == true), bulk data syncs
//      briefly yield up to a bounded microsecond budget (meta_yield_us) when
//      metaspace consensus writes are in flight, and cap concurrent bulk
//      fdatasyncs to max_concurrent_data_syncs (narrowed to 1 while metaspace
//      writes remain active) so kernel journal commits never stall consensus.
//   3. Zero Overhead on Dedicated WAL Device: When --meta-dir resides on a
//      separate filesystem/device (same_device == false), DataSyncGuard is a
//      fast no-op.
class MetaspaceQoS {
public:
    struct Options {
        unsigned max_concurrent_data_syncs = 2; // 0 = unlimited
        unsigned meta_yield_us = 4000;          // 0 = disabled
        unsigned meta_grace_us = 500;           // post-write hot window for back-to-back frames
        unsigned slow_meta_threshold_us = 20000;
        bool same_device = true;
    };

    struct Stats {
        bool same_device = true;
        unsigned max_concurrent_data_syncs = 0;
        unsigned meta_yield_us = 0;
        unsigned inflight_meta_writes = 0;
        unsigned inflight_data_syncs = 0;
        std::uint64_t meta_writes_total = 0;
        std::uint64_t meta_reads_total = 0;
        std::uint64_t meta_write_bytes_total = 0;
        std::uint64_t meta_write_latency_us_total = 0;
        std::uint64_t meta_write_max_latency_us = 0;
        std::uint64_t meta_slow_writes_total = 0;
        std::uint64_t throttled_data_writes_total = 0;
        std::uint64_t data_yield_us_total = 0;
    };

    explicit MetaspaceQoS(Options options) : options_(options) {}
    MetaspaceQoS() : MetaspaceQoS(Options{}) {}

    MetaspaceQoS(const MetaspaceQoS&) = delete;
    MetaspaceQoS& operator=(const MetaspaceQoS&) = delete;

    static std::int64_t now_ns() noexcept {
        return std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::now().time_since_epoch()).count();
    }

    static bool shares_device(const std::filesystem::path& data_dir,
                              const std::filesystem::path& meta_dir) noexcept {
        auto existing_ancestor = [](std::filesystem::path p) {
            std::error_code ec;
            p = std::filesystem::absolute(p, ec);
            while (!p.empty() && !std::filesystem::exists(p, ec)) {
                const auto parent = p.parent_path();
                if (parent == p) break;
                p = parent;
            }
            return p;
        };
        struct stat a{}, b{};
        const auto pa = existing_ancestor(data_dir);
        const auto pb = existing_ancestor(meta_dir);
        if (::stat(pa.c_str(), &a) != 0 || ::stat(pb.c_str(), &b) != 0) {
            return true; // Conservative fallback: enable QoS protection.
        }
        return a.st_dev == b.st_dev;
    }

    const Options& options() const noexcept { return options_; }
    bool same_device() const noexcept { return options_.same_device; }

    void record_meta_read() noexcept {
        meta_reads_total_.fetch_add(1, std::memory_order_relaxed);
    }

    std::int64_t begin_meta_write() noexcept {
        inflight_meta_writes_.fetch_add(1, std::memory_order_seq_cst);
        return now_ns();
    }

    void resume_meta_write() noexcept {
        inflight_meta_writes_.fetch_add(1, std::memory_order_seq_cst);
    }

    void pause_meta_write() noexcept {
        if (inflight_meta_writes_.fetch_sub(1, std::memory_order_seq_cst) == 1) {
            if (waiting_data_writers_.load(std::memory_order_seq_cst) > 0) {
                std::lock_guard lock(mutex_);
                cv_.notify_all();
            }
        }
    }

    void end_meta_write(std::uint64_t bytes, std::int64_t start_ns, bool currently_active = true) noexcept {
        const auto end_ns = now_ns();
        const auto elapsed_us = end_ns > start_ns
            ? static_cast<std::uint64_t>((end_ns - start_ns) / 1000)
            : 0ULL;
        meta_writes_total_.fetch_add(1, std::memory_order_relaxed);
        meta_write_bytes_total_.fetch_add(bytes, std::memory_order_relaxed);
        meta_write_latency_us_total_.fetch_add(elapsed_us, std::memory_order_relaxed);
        if (options_.slow_meta_threshold_us && elapsed_us >= options_.slow_meta_threshold_us) {
            meta_slow_writes_total_.fetch_add(1, std::memory_order_relaxed);
        }
        auto prev_max = meta_write_max_latency_us_.load(std::memory_order_relaxed);
        while (elapsed_us > prev_max &&
               !meta_write_max_latency_us_.compare_exchange_weak(
                   prev_max, elapsed_us, std::memory_order_relaxed)) {}

        if (options_.meta_grace_us > 0) {
            const auto grace_until = end_ns + static_cast<std::int64_t>(options_.meta_grace_us) * 1000;
            auto prev_hot = hot_until_ns_.load(std::memory_order_relaxed);
            while (grace_until > prev_hot &&
                   !hot_until_ns_.compare_exchange_weak(
                       prev_hot, grace_until, std::memory_order_release, std::memory_order_relaxed)) {}
        }

        if (currently_active) {
            pause_meta_write();
        }
    }

    class MetaWriteScope {
    public:
        MetaWriteScope(MetaspaceQoS* qos, std::uint64_t bytes) noexcept
            : qos_(qos), bytes_(bytes), start_ns_(qos ? qos->begin_meta_write() : 0) {}
        ~MetaWriteScope() {
            if (qos_) qos_->end_meta_write(bytes_, start_ns_, true);
        }
        MetaWriteScope(const MetaWriteScope&) = delete;
        MetaWriteScope& operator=(const MetaWriteScope&) = delete;
    private:
        MetaspaceQoS* qos_;
        std::uint64_t bytes_;
        std::int64_t start_ns_;
    };

    class DataSyncGuard {
    public:
        DataSyncGuard(MetaspaceQoS* qos, bool will_sync = true) noexcept : qos_(qos) {
            if (!qos_ || !qos_->options_.same_device) return;
            if (!will_sync) {
                if (qos_->options_.meta_yield_us == 0 || !qos_->is_meta_hot(now_ns())) return;
                qos_->yield_only(std::min(qos_->options_.meta_yield_us, 1000u));
                return;
            }
            if (qos_->options_.max_concurrent_data_syncs == 0 &&
                (qos_->options_.meta_yield_us == 0 || !qos_->is_meta_hot(now_ns()))) {
                return;
            }
            holds_permit_ = qos_->acquire_data_sync();
        }

        ~DataSyncGuard() {
            if (holds_permit_) qos_->release_data_sync();
        }

        DataSyncGuard(const DataSyncGuard&) = delete;
        DataSyncGuard& operator=(const DataSyncGuard&) = delete;

    private:
        MetaspaceQoS* qos_ = nullptr;
        bool holds_permit_ = false;
    };

    Stats stats() const noexcept {
        Stats s;
        s.same_device = options_.same_device;
        s.max_concurrent_data_syncs = options_.max_concurrent_data_syncs;
        s.meta_yield_us = options_.meta_yield_us;
        s.inflight_meta_writes = inflight_meta_writes_.load(std::memory_order_relaxed);
        s.inflight_data_syncs = inflight_data_syncs_gauge_.load(std::memory_order_relaxed);
        s.meta_writes_total = meta_writes_total_.load(std::memory_order_relaxed);
        s.meta_reads_total = meta_reads_total_.load(std::memory_order_relaxed);
        s.meta_write_bytes_total = meta_write_bytes_total_.load(std::memory_order_relaxed);
        s.meta_write_latency_us_total = meta_write_latency_us_total_.load(std::memory_order_relaxed);
        s.meta_write_max_latency_us = meta_write_max_latency_us_.load(std::memory_order_relaxed);
        s.meta_slow_writes_total = meta_slow_writes_total_.load(std::memory_order_relaxed);
        s.throttled_data_writes_total = throttled_data_writes_total_.load(std::memory_order_relaxed);
        s.data_yield_us_total = data_yield_us_total_.load(std::memory_order_relaxed);
        return s;
    }

private:
    using Clock = std::chrono::steady_clock;

    bool is_meta_hot(std::int64_t current_ns) const noexcept {
        return inflight_meta_writes_.load(std::memory_order_seq_cst) > 0 ||
               current_ns < hot_until_ns_.load(std::memory_order_acquire);
    }

    void yield_only(unsigned budget_us) noexcept {
        const auto start = Clock::now();
        const auto deadline = start + std::chrono::microseconds(budget_us);
        throttled_data_writes_total_.fetch_add(1, std::memory_order_relaxed);
        {
            std::unique_lock lock(mutex_);
            waiting_data_writers_.fetch_add(1, std::memory_order_seq_cst);
            cv_.wait_until(lock, deadline, [this] {
                return inflight_meta_writes_.load(std::memory_order_seq_cst) == 0;
            });
            waiting_data_writers_.fetch_sub(1, std::memory_order_relaxed);
        }
        const auto waited = std::chrono::duration_cast<std::chrono::microseconds>(Clock::now() - start).count();
        if (waited > 0) {
            data_yield_us_total_.fetch_add(static_cast<std::uint64_t>(waited), std::memory_order_relaxed);
        }
    }

    bool acquire_data_sync() noexcept {
        std::unique_lock lock(mutex_);
        waiting_data_writers_.fetch_add(1, std::memory_order_seq_cst);
        bool counted_throttle = false;
        const auto wait_start = Clock::now();

        if (options_.meta_yield_us > 0 && is_meta_hot(now_ns())) {
            counted_throttle = true;
            const auto deadline = wait_start + std::chrono::microseconds(options_.meta_yield_us);
            if (inflight_meta_writes_.load(std::memory_order_seq_cst) > 0) {
                cv_.wait_until(lock, deadline, [this] {
                    return inflight_meta_writes_.load(std::memory_order_seq_cst) == 0;
                });
            }
            const auto current = now_ns();
            const auto hot_until = hot_until_ns_.load(std::memory_order_acquire);
            if (inflight_meta_writes_.load(std::memory_order_seq_cst) == 0 &&
                hot_until > current && Clock::now() < deadline) {
                const auto grace_deadline = std::min(
                    deadline,
                    Clock::now() + std::chrono::nanoseconds(hot_until - current));
                cv_.wait_until(lock, grace_deadline, [this] {
                    return inflight_meta_writes_.load(std::memory_order_seq_cst) == 0 &&
                           now_ns() >= hot_until_ns_.load(std::memory_order_acquire);
                });
            }
        }

        bool took_permit = false;
        if (options_.max_concurrent_data_syncs > 0) {
            auto effective_cap = [this] {
                return inflight_meta_writes_.load(std::memory_order_seq_cst) > 0
                    ? 1u
                    : options_.max_concurrent_data_syncs;
            };
            if (active_data_syncs_ >= effective_cap()) {
                counted_throttle = true;
                cv_.wait(lock, [&] { return active_data_syncs_ < effective_cap(); });
            }
            ++active_data_syncs_;
            inflight_data_syncs_gauge_.store(active_data_syncs_, std::memory_order_relaxed);
            took_permit = true;
        }

        waiting_data_writers_.fetch_sub(1, std::memory_order_relaxed);
        if (counted_throttle) {
            throttled_data_writes_total_.fetch_add(1, std::memory_order_relaxed);
            const auto waited = std::chrono::duration_cast<std::chrono::microseconds>(Clock::now() - wait_start).count();
            if (waited > 0) {
                data_yield_us_total_.fetch_add(static_cast<std::uint64_t>(waited), std::memory_order_relaxed);
            }
        }
        return took_permit;
    }

    void release_data_sync() noexcept {
        std::lock_guard lock(mutex_);
        --active_data_syncs_;
        inflight_data_syncs_gauge_.store(active_data_syncs_, std::memory_order_relaxed);
        cv_.notify_one();
    }

    const Options options_;
    mutable std::mutex mutex_;
    std::condition_variable cv_;
    unsigned active_data_syncs_ = 0;

    alignas(64) std::atomic<unsigned> inflight_meta_writes_{0};
    std::atomic<unsigned> waiting_data_writers_{0};
    std::atomic<std::int64_t> hot_until_ns_{0};
    std::atomic<unsigned> inflight_data_syncs_gauge_{0};

    alignas(64) std::atomic<std::uint64_t> meta_writes_total_{0};
    std::atomic<std::uint64_t> meta_reads_total_{0};
    std::atomic<std::uint64_t> meta_write_bytes_total_{0};
    std::atomic<std::uint64_t> meta_write_latency_us_total_{0};
    std::atomic<std::uint64_t> meta_write_max_latency_us_{0};
    std::atomic<std::uint64_t> meta_slow_writes_total_{0};
    std::atomic<std::uint64_t> throttled_data_writes_total_{0};
    std::atomic<std::uint64_t> data_yield_us_total_{0};
};

} // namespace chunkstore
