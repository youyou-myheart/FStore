#pragma once

#include <atomic>
#include <chrono>
#include <semaphore>
#if defined(__linux__)
#include <cerrno>
#include <cstdint>
#include <linux/futex.h>
#include <system_error>
#include <sys/syscall.h>
#include <unistd.h>
#include <sched.h>
#endif

namespace chunkstore {

// Producers transfer ownership of nodes with a Node* next field. One consumer
// detaches a batch and reverses it to recover successful CAS (FIFO) order.
template<class Node>
class MpscInbox {
    using Clock = std::chrono::steady_clock;
    static_assert(std::atomic<Node*>::is_always_lock_free);
    class Wakeup {
    public:
#if defined(__linux__)
        void notify() noexcept {
            // Coalesce notifications in the same word used to register the
            // single sleeper. A polling/active owner needs no wake syscall.
            if (signal_.exchange(notified, std::memory_order_release) == sleeping)
                ::syscall(SYS_futex, address(), FUTEX_WAKE_PRIVATE, 1, nullptr, nullptr, 0);
        }
        bool wait(Clock::time_point until) {
            // Coalesce publication and sleeper registration in one word;
            // there is no second semaphore token to transfer between threads.
            const bool timed = until != Clock::time_point::max();
            const auto ns = timed ? std::chrono::duration_cast<std::chrono::nanoseconds>(until.time_since_epoch()).count() : 0;
            const timespec deadline = ns > 0 ? timespec{ns / 1000000000, ns % 1000000000} : timespec{};
            for (;;) {
                // Briefly let an already runnable producer finish before a
                // kernel sleep. Two yields retain that benefit without the
                // standard semaphore's four yields on each empty inbox.
                for (unsigned i = 0; i <= 14; ++i) {
                    auto expected = notified;
                    if (signal_.load(std::memory_order_relaxed) == notified &&
                        signal_.compare_exchange_strong(expected, idle, std::memory_order_acquire)) return true;
                    if (i == 14) break;
                    if (i >= 12) ::sched_yield();
#if defined(__x86_64__) || defined(__i386__)
                    else __builtin_ia32_pause();
#elif defined(__aarch64__)
                    else asm volatile("yield");
#endif
                }
                auto expected = idle;
                if (!signal_.compare_exchange_strong(expected, sleeping, std::memory_order_acq_rel)) continue;
                // WAIT_BITSET uses an absolute CLOCK_MONOTONIC deadline. The
                // kernel only sleeps while the word still equals sleeping:
                // publication between registration and this call is not lost.
                const auto rc = ::syscall(SYS_futex, address(), FUTEX_WAIT_BITSET_PRIVATE, sleeping,
                                          timed ? &deadline : nullptr, nullptr, FUTEX_BITSET_MATCH_ANY);
                const int error = rc < 0 ? errno : 0;
                if (error && error != EINTR && error != EAGAIN && error != ETIMEDOUT)
                    throw std::system_error(error, std::generic_category(), "wait for inbox wakeup");
                expected = sleeping;
                if (signal_.compare_exchange_strong(expected, idle, std::memory_order_acq_rel) && error == ETIMEDOUT) return false;
                // A notification racing the deadline wins; consume it above.
            }
        }
    private:
        static constexpr std::uint32_t idle = 0, notified = 1, sleeping = 2;
        static_assert(std::atomic<std::uint32_t>::is_always_lock_free && sizeof(std::atomic<std::uint32_t>) == 4);
        alignas(4) std::atomic<std::uint32_t> signal_{idle};
        std::uint32_t* address() noexcept { return reinterpret_cast<std::uint32_t*>(&signal_); }
#else
        void notify() noexcept { if (!notified_.exchange(true, std::memory_order_acq_rel)) signal_.release(); }
        bool wait(Clock::time_point until) {
            if (until == Clock::time_point::max()) signal_.acquire();
            else if (!signal_.try_acquire_until(until)) return false;
            notified_.exchange(false, std::memory_order_acq_rel); return true;
        }
    private:
        std::atomic<bool> notified_{false};
        std::binary_semaphore signal_{0};
#endif
    };
public:
    void push(Node* node) noexcept {
        auto* head = head_.load(std::memory_order_relaxed);
        do {
            node->next = head;
        } while (!head_.compare_exchange_weak(head, node, std::memory_order_release,
                                              std::memory_order_relaxed));
        if (!head) notify();
    }

    bool has_pending() const noexcept {
        return head_.load(std::memory_order_acquire) != nullptr;
    }

    Node* take() noexcept {
        if (!has_pending()) return nullptr;
        auto* batch = head_.exchange(nullptr, std::memory_order_acquire);
        Node* first = nullptr;
        while (batch) {
            auto* next = batch->next;
            batch->next = first;
            first = batch;
            batch = next;
        }
        return first;
    }

    // Also used for cancellation/shutdown. Coalesce signals without losing a
    // wake between the consumer's final check and its timed or indefinite wait.
    void notify() noexcept {
        wake_.notify();
    }

    void wait(Clock::time_point until) {
        wake_.wait(until);
    }

private:
    std::atomic<Node*> head_{nullptr};
    Wakeup wake_;
};

} // namespace chunkstore
