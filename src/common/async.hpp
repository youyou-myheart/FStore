#pragma once

#include "common/mpsc_inbox.hpp"
#include <atomic>
#include <chrono>
#include <cstdint>
#include <coroutine>
#include <exception>
#include <optional>
#include <stdexcept>
#include <thread>
#include <utility>
#if defined(__x86_64__) || defined(__i386__)
#include <immintrin.h>
#endif

namespace chunkstore::async {

// Continuations always run on the OS thread that created the operation.
// Foreign completion callbacks only enqueue an embedded, non-owning node.
class Loop {
public:
    struct Node { Node* next = nullptr; void (*run)(Node*) noexcept = nullptr; };
    static Loop& current() { thread_local Loop loop; return loop; }
    Loop() { owners_.fetch_add(1, std::memory_order_relaxed); }
    ~Loop() {
        // A published completion may let the final Task finish before the
        // producer returns from inbox_.push(). Keep the mailbox alive through
        // its final semaphore access, including immediate owner-thread exit.
        while (posting_.load(std::memory_order_acquire)) std::this_thread::yield();
        owners_.fetch_sub(1, std::memory_order_relaxed);
    }
    std::uint64_t token() const noexcept { return token_; }
    void check_owner() const {
        if (owner_ != std::this_thread::get_id()) throw std::logic_error("async operation used outside its owner OS thread");
    }
    void post(Node& node) noexcept {
        posting_.fetch_add(1, std::memory_order_relaxed);
        inbox_.push(&node);
        posting_.fetch_sub(1, std::memory_order_release); // Last access to *this.
    }
    bool run_one(bool wait = false) {
        check_owner();
        // A single low-latency caller avoids two scheduler wakeups. Stop
        // polling as soon as another owner exists. Counting owners at thread
        // startup/exit avoids a contended global RMW for every RPC completion.
        bool polled = false;
        while (!pending_) {
            pending_ = inbox_.take();
            if (pending_) break;
            if (!wait) return false;
            if (!polled) {
                polled = true;
                if (owners_.load(std::memory_order_relaxed) == 1) {
                    const auto until = std::chrono::steady_clock::now() + std::chrono::microseconds(100);
                    while (!inbox_.has_pending() && owners_.load(std::memory_order_relaxed) == 1 &&
                           std::chrono::steady_clock::now() < until) {
#if defined(__x86_64__) || defined(__i386__)
                        _mm_pause();
#elif defined(__aarch64__)
                        asm volatile("yield");
#else
                        std::atomic_signal_fence(std::memory_order_seq_cst);
#endif
                    }
                    if (inbox_.has_pending()) continue;
                }
            }
            inbox_.wait(std::chrono::steady_clock::time_point::max());
        }
        auto* node = pending_; pending_ = node->next;
        node->run(node); // May destroy node, or recursively pump this loop.
        return true;
    }
    unsigned poll(unsigned budget = 1024) {
        unsigned count = 0; while (count < budget && run_one()) ++count; return count;
    }
    // Background control work needs a deadline to maintain its lease, but a
    // completion should wake it immediately instead of waiting for a timer
    // quantum. The ordinary foreground run_one() fast path is unchanged.
    bool run_one_until(std::chrono::steady_clock::time_point deadline) {
        check_owner();
        if (!pending_ && !inbox_.has_pending()) inbox_.wait(deadline);
        return run_one(false);
    }
private:
    inline static std::atomic<std::uint64_t> next_token_{1};
    inline static std::atomic<unsigned> owners_{0};
    const std::uint64_t token_ = next_token_.fetch_add(1, std::memory_order_relaxed);
    const std::thread::id owner_ = std::this_thread::get_id();
    MpscInbox<Node> inbox_;
    std::atomic<unsigned> posting_{0};
    Node* pending_ = nullptr;
};
inline unsigned poll(unsigned budget = 1024) { return Loop::current().poll(budget); }

// Single-owner, coalescing notification. notify() is owner-only; foreign
// callbacks use Notification below and never resume application code directly.
class Event {
    struct Resume : Loop::Node {
        Event* event;
        explicit Resume(Event* e) : event(e) { run = [](Loop::Node* n) noexcept {
            auto& event = *static_cast<Resume*>(n)->event;
            event.posted_ = false;
            auto waiter = std::exchange(event.waiter_, {});
            event.signaled_ = false;
            if (waiter) waiter.resume();
        }; }
    } resume_{this};
    Loop& loop_ = Loop::current();
    std::coroutine_handle<> waiter_;
    bool signaled_ = false, posted_ = false;
public:
    Event() = default;
    Event(const Event&) = delete;
    void notify() {
        loop_.check_owner(); signaled_ = true;
        if (waiter_ && !posted_) { posted_ = true; loop_.post(resume_); }
    }
    struct Awaiter {
        Event& event;
        bool await_ready() { event.loop_.check_owner(); return std::exchange(event.signaled_, false); }
        void await_suspend(std::coroutine_handle<> h) {
            if (event.waiter_) throw std::logic_error("event already has a waiter");
            event.waiter_ = h;
        }
        void await_resume() const noexcept {}
    };
    Awaiter operator co_await() { return {*this}; }
};

// A borrowed completion mailbox. Producers must finish before destruction.
// At most one embedded node is queued, regardless of producer fanout.
class Notification {
    struct Node : Loop::Node {
        Notification* owner;
        explicit Node(Notification* o) : owner(o) { run = [](Loop::Node* n) noexcept {
            auto& owner = *static_cast<Node*>(n)->owner;
            // Acquire even a coalesced notify() that did not enqueue a node.
            // A release-only clear can race the producer's final publication:
            // the waiter sees old state and suspends with no notification left.
            owner.posted_.exchange(false, std::memory_order_acq_rel);
            owner.event_.notify();
        }; }
    } node_{this};
    Loop& loop_ = Loop::current();
    Event event_;
    std::atomic<bool> posted_{false};
public:
    ~Notification() { while (posted_.load(std::memory_order_acquire)) loop_.run_one(); }
    void notify() noexcept { if (!posted_.exchange(true, std::memory_order_acq_rel)) loop_.post(node_); }
    auto operator co_await() { return event_.operator co_await(); }
};

// One in-flight operation per token; request() and registration are owner-only.
class Cancellation {
    const std::uint64_t owner_token_ = Loop::current().token();
    void check_owner() const {
        if (Loop::current().token() != owner_token_) throw std::logic_error("cancellation used outside owner OS thread");
    }
    void* context_ = nullptr;
    void (*cancel_)(void*) noexcept = nullptr;
public:
    Cancellation() = default;
    Cancellation(const Cancellation&) = delete;
    void attach(void* context, void (*cancel)(void*) noexcept) {
        check_owner();
        if (context_) throw std::logic_error("cancellation token already in use");
        context_ = context; cancel_ = cancel;
    }
    void detach() noexcept { context_ = nullptr; cancel_ = nullptr; }
    void request() { check_owner(); if (cancel_) cancel_(context_); }
};

template<class T> struct Value {
    std::optional<T> value;
    void return_value(T result) { value.emplace(std::move(result)); }
    T take() { return std::move(*value); }
};
template<> struct Value<void> { void return_void() noexcept {} void take() const noexcept {} };

// Eager, move-only operation. Inputs captured by value and coroutine state are
// allocated/reclaimed on the initiating OS thread. Await/get exactly once.
// get()/wait() are explicit synchronous bridges; poll() drives ready work
// without waiting. Dropping an unfinished Task drains it on its owner, so no
// callback can outlive borrowed clients. Clients must outlive their Tasks.
template<class T> class [[nodiscard]] Task {
public:
    using value_type = T;
    struct promise_type : Value<T> {
        Loop& loop = Loop::current();
        const std::uint64_t owner_token = loop.token();
        std::exception_ptr error;
        std::coroutine_handle<> continuation;
        bool consumed = false;
        Task get_return_object() { return Task(std::coroutine_handle<promise_type>::from_promise(*this)); }
        std::suspend_never initial_suspend() const noexcept { return {}; }
        struct Final {
            bool await_ready() const noexcept { return false; }
            std::coroutine_handle<> await_suspend(std::coroutine_handle<promise_type> h) const noexcept {
                return h.promise().continuation ? h.promise().continuation : std::noop_coroutine();
            }
            void await_resume() const noexcept {}
        };
        Final final_suspend() const noexcept { return {}; }
        void unhandled_exception() noexcept { error = std::current_exception(); }
    };
    Task() = default;
    Task(Task&& other) noexcept : handle_(std::exchange(other.handle_, {})) {}
    Task& operator=(Task&& other) noexcept {
        if (this != &other) { reset(); handle_ = std::exchange(other.handle_, {}); } return *this;
    }
    Task(const Task&) = delete;
    Task& operator=(const Task&) = delete;
    ~Task() { reset(); }
    bool ready() const { check(); return handle_.done(); }
    void wait() const { check(); while (!handle_.done()) handle_.promise().loop.run_one(true); }
    T get() { wait(); return take(); }
    struct Awaiter {
        Task& task;
        bool await_ready() const { return task.ready(); }
        void await_suspend(std::coroutine_handle<> continuation) {
            auto& promise = task.handle_.promise();
            if (promise.continuation) throw std::logic_error("async operation already has a waiter");
            promise.continuation = continuation;
        }
        T await_resume() { return task.take(); }
    };
    Awaiter operator co_await() { return {*this}; }
private:
    std::coroutine_handle<promise_type> handle_;
    explicit Task(std::coroutine_handle<promise_type> h) : handle_(h) {}
    void check() const {
        if (!handle_) throw std::logic_error("empty async operation");
        if (Loop::current().token() != handle_.promise().owner_token)
            throw std::logic_error("async operation used outside its owner OS thread");
    }
    T take() {
        check(); auto& promise = handle_.promise();
        if (promise.consumed) throw std::logic_error("async result already consumed");
        promise.consumed = true;
        if (promise.error) std::rethrow_exception(promise.error);
        return promise.take();
    }
    void reset() noexcept {
        if (handle_) { wait(); handle_.destroy(); handle_ = {}; }
    }
};

} // namespace chunkstore::async
