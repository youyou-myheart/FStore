#pragma once
#include "fha/fha_storage.hpp"
#include <condition_variable>
#include <cstdio>
#include <mutex>
#include <thread>

namespace chunkstore::fha {
// One fixed background OS owner, one borrowed task. No application allocation
// crosses ownership: closures/descriptors stay on the caller; work buffers and
// transport objects are constructed and destroyed inside the worker callback.
class CheckpointWorker {
    struct Job {
        const std::function<void()>& work;
        async::Notification completion;
        std::atomic<bool> done{false};
        std::array<char, 1024> error{};
        bool corrupt = false;
    };
    std::mutex mutex_;
    std::condition_variable changed_;
    Job* job_ = nullptr;
    bool stopping_ = false;
    std::thread thread_{[this] {
        for (;;) {
            Job* job;
            {
                std::unique_lock lock(mutex_);
                changed_.wait(lock, [&] { return stopping_ || job_; });
                if (stopping_ && !job_) return;
                job = job_;
            }
            try { job->work(); }
            catch (const Corrupt& e) { job->corrupt = true; std::snprintf(job->error.data(), job->error.size(), "%s", e.what()); }
            catch (const std::exception& e) { std::snprintf(job->error.data(), job->error.size(), "%s", e.what()); }
            catch (...) { std::snprintf(job->error.data(), job->error.size(), "unknown checkpoint worker failure"); }
            // Publish after all worker-owned temporaries and exceptions die.
            std::lock_guard lock(mutex_);
            job_ = nullptr;
            job->done.store(true, std::memory_order_release);
            job->completion.notify(); // Owner acquires mutex before freeing Job.
        }
    }};
public:
    ~CheckpointWorker() {
        { std::lock_guard lock(mutex_); stopping_ = true; }
        changed_.notify_one(); thread_.join();
    }
    async::Task<void> run(std::function<void()> work) {
        Job job{work};
        { std::lock_guard lock(mutex_); if (job_) throw Conflict("checkpoint worker busy"); job_ = &job; }
        changed_.notify_one();
        while (!job.done.load(std::memory_order_acquire)) co_await job.completion;
        { std::lock_guard lock(mutex_); } // No producer accesses Job past this point.
        if (job.corrupt) throw Corrupt(job.error.data());
        if (job.error[0]) throw Unavailable(job.error.data());
    }
};
}
