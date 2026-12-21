#pragma once

#include <array>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <mutex>
#include <system_error>
#include <unistd.h>
#include <unordered_map>
#include <vector>

namespace chunkstore {

// Sharded leader-follower fdatasync coalescer for concurrent ChunkStore writes.
//
// Design:
// - window_us == 0 (default): calls ::fdatasync(fd) directly with zero overhead.
// - window_us > 0, allow_syncfs == false (safe default): shards by FD across 16
//   independent cohorts so distinct FDs flush concurrently across NVMe queues
//   while concurrent writers on the same FD coalesce into one ::fdatasync(fd).
//   Never calls ::syncfs(), avoiding tail-latency spikes from unrelated async
//   (--append-sync=none) dirty pages or colocated metaspace files.
// - window_us > 0, allow_syncfs == true (explicit opt-in for dedicated sync-only
//   disks): coalesces across FDs in a single cohort and upgrades to Linux
//   ::syncfs(root_fd_) when >= 3 distinct FDs are queued.
class SyncCoalescer {
public:
    static constexpr std::size_t kShardCount = 16;

    struct Stats {
        unsigned window_us = 0;
        bool allow_syncfs = false;
        std::uint64_t batches_total = 0;
        std::uint64_t coalesced_requests_total = 0;
        std::uint64_t syncfs_calls_total = 0;
    };

    explicit SyncCoalescer(int root_fd, unsigned window_us = 0, bool allow_syncfs = false) noexcept
        : root_fd_(root_fd), window_us_(window_us), allow_syncfs_(allow_syncfs) {}

    SyncCoalescer(const SyncCoalescer&) = delete;
    SyncCoalescer& operator=(const SyncCoalescer&) = delete;

    unsigned window_us() const noexcept { return window_us_.load(std::memory_order_relaxed); }
    bool allow_syncfs() const noexcept { return allow_syncfs_.load(std::memory_order_relaxed); }

    void set_window_us(unsigned window_us) noexcept {
        window_us_.store(window_us, std::memory_order_relaxed);
    }
    void set_allow_syncfs(bool allow_syncfs) noexcept {
        allow_syncfs_.store(allow_syncfs, std::memory_order_relaxed);
    }

    void sync_fd(int fd) {
        const auto win_us = window_us_.load(std::memory_order_relaxed);
        if (win_us == 0) {
            direct_fdatasync(fd);
            return;
        }
        const bool use_global_syncfs = allow_syncfs_.load(std::memory_order_relaxed);
        Shard& shard = use_global_syncfs
            ? global_shard_
            : shards_[static_cast<std::size_t>(fd >= 0 ? fd : 0) % kShardCount];
        sync_in_shard(shard, fd, win_us, use_global_syncfs);
    }

    Stats stats() const noexcept {
        return {
            window_us_.load(std::memory_order_relaxed),
            allow_syncfs_.load(std::memory_order_relaxed),
            batches_total_.load(std::memory_order_relaxed),
            coalesced_requests_total_.load(std::memory_order_relaxed),
            syncfs_calls_total_.load(std::memory_order_relaxed),
        };
    }

private:
    struct alignas(64) Shard {
        std::mutex mutex;
        std::condition_variable cv;
        bool syncing = false;
        std::uint64_t next_cohort = 1;
        std::uint64_t completed_cohort = 0;
        std::uint64_t pending_waiters = 0;
        std::vector<int> pending_fds;
        std::unordered_map<std::uint64_t, int> cohort_errors;

        int lookup_error_locked(std::uint64_t cohort_id) const noexcept {
            const auto it = cohort_errors.find(cohort_id);
            return it == cohort_errors.end() ? 0 : it->second;
        }
    };

    static void direct_fdatasync(int fd) {
        int rc;
        do { rc = ::fdatasync(fd); } while (rc < 0 && errno == EINTR);
        if (rc < 0) throw std::system_error(errno, std::generic_category(), "fdatasync");
    }

    void sync_in_shard(Shard& s, int fd, unsigned win_us, bool allow_syncfs) {
        std::unique_lock lock(s.mutex);
        const auto my_cohort = s.next_cohort;
        bool duplicate = false;
        for (int existing : s.pending_fds) {
            if (existing == fd) {
                duplicate = true;
                break;
            }
        }
        if (!duplicate) s.pending_fds.push_back(fd);
        ++s.pending_waiters;

        if (s.syncing) {
            s.cv.wait(lock, [&] { return s.completed_cohort >= my_cohort || !s.syncing; });
            if (s.completed_cohort >= my_cohort) {
                const int err = s.lookup_error_locked(my_cohort);
                if (err != 0) throw std::system_error(err, std::generic_category(), "group sync");
                return;
            }
        }

        // Elected leader for s.next_cohort (which equals my_cohort).
        s.syncing = true;
        if (s.pending_fds.size() < 8) {
            const auto deadline = std::chrono::steady_clock::now() + std::chrono::microseconds(win_us);
            s.cv.wait_until(lock, deadline, [&] { return s.pending_fds.size() >= 8; });
        }

        const auto cohort_id = s.next_cohort++;
        std::vector<int> batch;
        batch.swap(s.pending_fds);
        const auto waiters = s.pending_waiters;
        s.pending_waiters = 0;
        lock.unlock();

        int err = 0;
        bool used_syncfs = false;
#ifdef __linux__
        if (allow_syncfs && root_fd_ >= 0 && batch.size() >= 3) {
            int rc;
            do { rc = ::syncfs(root_fd_); } while (rc < 0 && errno == EINTR);
            if (rc < 0) err = errno;
            used_syncfs = true;
        }
#else
        (void)allow_syncfs;
#endif
        if (!used_syncfs) {
            for (int target_fd : batch) {
                int rc;
                do { rc = ::fdatasync(target_fd); } while (rc < 0 && errno == EINTR);
                if (rc < 0 && err == 0) err = errno;
            }
        }

        batches_total_.fetch_add(1, std::memory_order_relaxed);
        coalesced_requests_total_.fetch_add(waiters, std::memory_order_relaxed);
        if (used_syncfs) syncfs_calls_total_.fetch_add(1, std::memory_order_relaxed);

        lock.lock();
        if (err != 0) s.cohort_errors[cohort_id] = err;
        s.completed_cohort = cohort_id;
        if (s.cohort_errors.size() > 64) {
            for (auto it = s.cohort_errors.begin(); it != s.cohort_errors.end();) {
                if (it->first + 64 < s.completed_cohort) it = s.cohort_errors.erase(it);
                else ++it;
            }
        }
        s.syncing = false;
        s.cv.notify_all();
        if (err != 0) throw std::system_error(err, std::generic_category(), "group sync");
    }

    int root_fd_ = -1;
    std::atomic<unsigned> window_us_{0};
    std::atomic<bool> allow_syncfs_{false};
    std::array<Shard, kShardCount> shards_;
    Shard global_shard_;

    std::atomic<std::uint64_t> batches_total_{0};
    std::atomic<std::uint64_t> coalesced_requests_total_{0};
    std::atomic<std::uint64_t> syncfs_calls_total_{0};
};

} // namespace chunkstore
