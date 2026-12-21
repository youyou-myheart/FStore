#pragma once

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

// Disk-level leader-follower fdatasync/syncfs coalescer for concurrent
// ChunkStore appends on the same filesystem.
//
// When window_us == 0 (default), sync_fd() calls ::fdatasync(fd) directly with
// zero overhead. When window_us > 0, concurrent writers arriving within the
// micro-batch window (or while a leader sync is in flight) coalesce into a
// single cohort flush (using Linux ::syncfs when >= 3 distinct FDs are queued).
class SyncCoalescer {
public:
    struct Stats {
        unsigned window_us = 0;
        std::uint64_t batches_total = 0;
        std::uint64_t coalesced_requests_total = 0;
        std::uint64_t syncfs_calls_total = 0;
    };

    explicit SyncCoalescer(int root_fd, unsigned window_us = 0) noexcept
        : root_fd_(root_fd), window_us_(window_us) {}

    SyncCoalescer(const SyncCoalescer&) = delete;
    SyncCoalescer& operator=(const SyncCoalescer&) = delete;

    unsigned window_us() const noexcept { return window_us_.load(std::memory_order_relaxed); }
    void set_window_us(unsigned window_us) noexcept {
        window_us_.store(window_us, std::memory_order_relaxed);
    }

    void sync_fd(int fd) {
        const auto win_us = window_us_.load(std::memory_order_relaxed);
        if (win_us == 0) {
            direct_fdatasync(fd);
            return;
        }

        std::unique_lock lock(mutex_);
        const auto my_cohort = next_cohort_;
        bool duplicate = false;
        for (int existing : pending_fds_) {
            if (existing == fd) {
                duplicate = true;
                break;
            }
        }
        if (!duplicate) pending_fds_.push_back(fd);
        ++pending_waiters_;

        if (syncing_) {
            cv_.wait(lock, [&] { return completed_cohort_ >= my_cohort || !syncing_; });
            if (completed_cohort_ >= my_cohort) {
                const int err = lookup_error_locked(my_cohort);
                if (err != 0) throw std::system_error(err, std::generic_category(), "group sync");
                return;
            }
        }

        // Elected leader for next_cohort_ (which equals my_cohort).
        syncing_ = true;
        if (pending_fds_.size() < 8) {
            const auto deadline = std::chrono::steady_clock::now() + std::chrono::microseconds(win_us);
            cv_.wait_until(lock, deadline, [&] { return pending_fds_.size() >= 8; });
        }

        const auto cohort_id = next_cohort_++;
        std::vector<int> batch;
        batch.swap(pending_fds_);
        const auto waiters = pending_waiters_;
        pending_waiters_ = 0;
        lock.unlock();

        int err = 0;
        bool used_syncfs = false;
#ifdef __linux__
        if (root_fd_ >= 0 && batch.size() >= 3) {
            int rc;
            do { rc = ::syncfs(root_fd_); } while (rc < 0 && errno == EINTR);
            if (rc < 0) err = errno;
            used_syncfs = true;
        }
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
        if (err != 0) cohort_errors_[cohort_id] = err;
        completed_cohort_ = cohort_id;
        // Prune old error entries (> 64 cohorts behind).
        if (cohort_errors_.size() > 64) {
            for (auto it = cohort_errors_.begin(); it != cohort_errors_.end();) {
                if (it->first + 64 < completed_cohort_) it = cohort_errors_.erase(it);
                else ++it;
            }
        }
        syncing_ = false;
        cv_.notify_all();
        if (err != 0) throw std::system_error(err, std::generic_category(), "group sync");
    }

    Stats stats() const noexcept {
        return {
            window_us_.load(std::memory_order_relaxed),
            batches_total_.load(std::memory_order_relaxed),
            coalesced_requests_total_.load(std::memory_order_relaxed),
            syncfs_calls_total_.load(std::memory_order_relaxed),
        };
    }

private:
    static void direct_fdatasync(int fd) {
        int rc;
        do { rc = ::fdatasync(fd); } while (rc < 0 && errno == EINTR);
        if (rc < 0) throw std::system_error(errno, std::generic_category(), "fdatasync");
    }

    int lookup_error_locked(std::uint64_t cohort_id) const noexcept {
        const auto it = cohort_errors_.find(cohort_id);
        return it == cohort_errors_.end() ? 0 : it->second;
    }

    int root_fd_ = -1;
    std::atomic<unsigned> window_us_{0};
    std::mutex mutex_;
    std::condition_variable cv_;
    bool syncing_ = false;
    std::uint64_t next_cohort_ = 1;
    std::uint64_t completed_cohort_ = 0;
    std::uint64_t pending_waiters_ = 0;
    std::vector<int> pending_fds_;
    std::unordered_map<std::uint64_t, int> cohort_errors_;

    std::atomic<std::uint64_t> batches_total_{0};
    std::atomic<std::uint64_t> coalesced_requests_total_{0};
    std::atomic<std::uint64_t> syncfs_calls_total_{0};
};

} // namespace chunkstore
