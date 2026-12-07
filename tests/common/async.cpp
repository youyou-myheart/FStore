#include "common/async.hpp"
#include "support/unit.hpp"
#include <atomic>
#include <thread>
#include <vector>
#include <time.h>

namespace a = chunkstore::async;
using unit::check;
namespace {
struct Owned {
    std::thread::id thread = std::this_thread::get_id();
    unsigned& destroyed;
    ~Owned() { if (thread != std::this_thread::get_id()) std::terminate(); ++destroyed; }
};
a::Task<int> immediate(int value) { co_return value; }
a::Task<int> delayed(a::Event& event, unsigned& destroyed, bool fail = false) {
    Owned owned{std::this_thread::get_id(), destroyed};
    co_await event;
    check(owned.thread == std::this_thread::get_id(), "continuation changed OS thread");
    if (fail) throw std::runtime_error("delayed error");
    co_return co_await immediate(17);
}
a::Task<void> notified(a::Notification& signal, std::atomic<bool>& finished, unsigned& destroyed) {
    Owned owned{std::this_thread::get_id(), destroyed};
    while (!finished.load(std::memory_order_acquire)) co_await signal;
}
void eager_move_errors_and_affinity() {
    auto ready = immediate(9); check(ready.ready(), "immediate coroutine did not run eagerly");
    check(ready.get() == 9, "wrong immediate value");
    unit::expect<std::logic_error>([&] { ready.get(); });
    unsigned destroyed = 0; a::Event event;
    auto task = delayed(event, destroyed); check(!task.ready(), "suspended task is ready");
    std::thread wrong([&] { unit::expect<std::logic_error>([&] { task.ready(); }); }); wrong.join();
    auto moved = std::move(task); unit::expect<std::logic_error>([&] { task.ready(); });
    event.notify(); check(moved.get() == 17 && destroyed == 1, "resume or owner destruction failed");
    auto error = delayed(event, destroyed, true); event.notify();
    check(std::string(unit::expect<std::runtime_error>([&] { error.get(); }).what()) == "delayed error", "exception lost");
    check(destroyed == 2, "exception skipped owner cleanup");
}
void foreign_notifications_and_abandoned_task_drain() {
    for (unsigned round = 0; round < 100; ++round) {
        a::Notification notification; std::atomic<bool> finished{false}; unsigned destroyed = 0;
        std::atomic<bool> owner_done{false}, lost_notification{false};
        std::thread producer;
        {
            auto task = notified(notification, finished, destroyed);
            producer = std::thread([&] {
                for (unsigned i = 0; i < 1000; ++i) notification.notify();
                finished.store(true, std::memory_order_release); notification.notify();
                // Rescue a lost final notification so the regression reports
                // an assertion instead of hanging in the Task destructor.
                const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(1);
                while (!owner_done.load(std::memory_order_acquire) && std::chrono::steady_clock::now() < deadline)
                    std::this_thread::sleep_for(std::chrono::milliseconds(1));
                if (!owner_done.load(std::memory_order_acquire)) {
                    lost_notification.store(true); notification.notify();
                }
            });
            // Abandonment still drains a borrowed callback on its owner.
        }
        owner_done.store(true, std::memory_order_release);
        producer.join();
        check(!lost_notification.load(), "coalesced final notification was lost");
        check(destroyed == 1, "unfinished task escaped owner cleanup");
    }
}
a::Task<void> nesting(a::Event& outer, a::Event& inner, unsigned& destroyed) {
    co_await outer;
    // Explicit synchronous bridge recursively pumps the same pending batch.
    check(delayed(inner, destroyed).get() == 17, "recursive loop lost ready work");
}
void concurrent_and_reentrant_loop() {
    unsigned destroyed = 0;
    std::vector<a::Event> events(32); std::vector<a::Task<int>> tasks;
    for (auto& event : events) tasks.push_back(delayed(event, destroyed));
    for (auto it = events.rbegin(); it != events.rend(); ++it) it->notify();
    while (a::poll(3)) {}
    for (auto& task : tasks) check(task.ready() && task.get() == 17, "fanout completion lost");
    check(destroyed == 32, "fanout leaked contexts");
    a::Event outer, inner; auto task = nesting(outer, inner, destroyed);
    outer.notify(); inner.notify(); task.get();
    check(destroyed == 33, "recursive completion not reclaimed");
}
void idle_wait_does_not_busy_loop() {
    a::Notification notification; std::atomic<bool> finished{false}; unsigned destroyed = 0;
    auto task = notified(notification, finished, destroyed);
    std::jthread producer([&] {
        std::this_thread::sleep_for(std::chrono::milliseconds(60));
        finished.store(true, std::memory_order_release); notification.notify();
    });
    const auto cpu = [] { timespec t{}; clock_gettime(CLOCK_THREAD_CPUTIME_ID, &t); return t.tv_sec * 1000000000LL + t.tv_nsec; };
    const auto before = cpu(); task.get();
    check(cpu() - before < 20000000, "bounded polling kept a CPU busy during an idle wait");
    check(destroyed == 1, "idle completion escaped its owner");
}
}
int main() { return unit::run({{"eager_move_errors_and_affinity", eager_move_errors_and_affinity},
    {"foreign_notifications_and_abandoned_task_drain", foreign_notifications_and_abandoned_task_drain},
    {"concurrent_and_reentrant_loop", concurrent_and_reentrant_loop},
    {"idle_wait_does_not_busy_loop", idle_wait_does_not_busy_loop}}); }
