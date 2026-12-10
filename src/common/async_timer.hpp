#pragma once
#include "common/async.hpp"
#include <bthread/unstable.h>
#include <ctime>
namespace chunkstore::async {
// Timer callback only publishes an embedded resume node; allocation, result
// processing and destruction stay on the initiating fixed OS thread.
class Timer {
    struct Resume : Loop::Node {
        std::coroutine_handle<> continuation;
        Resume() { run = [](Loop::Node* p) noexcept { static_cast<Resume*>(p)->continuation.resume(); }; }
    } resume_;
    Loop& loop_ = Loop::current();
    std::chrono::milliseconds delay_;
    bthread_timer_t id_{};
public:
    explicit Timer(std::chrono::milliseconds delay) : delay_(delay) {}
    bool await_ready() const { return delay_.count() <= 0; }
    void await_suspend(std::coroutine_handle<> continuation) {
        resume_.continuation = continuation;
        timespec deadline{}; clock_gettime(CLOCK_REALTIME, &deadline);
        const auto ns = deadline.tv_nsec + delay_.count()*1000000;
        deadline.tv_sec += ns/1000000000; deadline.tv_nsec = ns%1000000000;
        if (bthread_timer_add(&id_, deadline, [](void* arg) {
            auto* timer = static_cast<Timer*>(arg); timer->loop_.post(timer->resume_);
        }, this)) throw std::runtime_error("cannot schedule asynchronous timer");
    }
    void await_resume() const noexcept {}
};
}
