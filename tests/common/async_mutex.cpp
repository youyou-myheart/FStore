#include "common/async_mutex.hpp"
#include "support/unit.hpp"

namespace a = chunkstore::async;
using unit::check;
namespace {
a::Task<void> run(a::RowLocks& locks, std::vector<std::string> keys, std::vector<int>& order,
                  int id, a::Event* release = nullptr, bool fail = false) {
    auto held = co_await locks.lock(std::move(keys));
    order.push_back(id);
    if (release) co_await *release;
    if (fail) throw std::runtime_error("operation failed");
}
void fifo_reservation_and_exception_cleanup() {
    a::RowLocks locks; a::Event release; std::vector<int> order;
    auto first = run(locks, {"row"}, order, 1, &release, true);
    auto second = run(locks, {"row"}, order, 2);
    auto third = run(locks, {"row"}, order, 3);
    check(order == std::vector<int>{1} && !second.ready() && !third.ready(), "waiters ran before unlock");
    auto unrelated = run(locks, {"other"}, order, 8); unrelated.get();
    release.notify();
    unit::expect<std::runtime_error>([&] { first.get(); });
    // The second waiter owns the handoff, even before its continuation runs.
    auto fourth = run(locks, {"row"}, order, 4);
    fourth.get(); second.get(); third.get();
    check(order == std::vector<int>({1, 8, 2, 3, 4}), "FIFO handoff allowed barging or lost a waiter");
    check(!locks.active_keys(), "last unlock retained an entry");
}
void ordered_multirow_and_duplicate_keys() {
    a::RowLocks locks; a::Event release; std::vector<int> order;
    auto first = run(locks, {"b", "a", "b"}, order, 1, &release);
    auto second = run(locks, {"a", "b"}, order, 2);
    auto third = run(locks, {"b", "a"}, order, 3);
    check(locks.active_keys() == 2 && order.size() == 1, "multirow/duplicate lock failed");
    release.notify(); third.get(); second.get(); first.get();
    check(order == std::vector<int>({1, 2, 3}) && !locks.active_keys(), "reverse key orders deadlocked or leaked");
    for (unsigned i = 0; i < 4096; ++i) run(locks, {std::to_string(i), std::string("\0binary", 7)}, order, 4).get();
    check(!locks.active_keys(), "idle row table grew with key cardinality");
}
void owner_and_abandonment() {
    a::RowLocks locks; a::Event release; std::vector<int> order;
    auto holder = run(locks, {"held"}, order, 1, &release);
    {
        auto queued = run(locks, {"held"}, order, 2);
        release.notify(); // Dropping the Task still drains its waiter on owner.
    }
    holder.get(); check(order.size() == 2 && !locks.active_keys(), "abandoned Task left a dangling row waiter");
    std::thread other([&] { unit::expect<std::logic_error>([&] { locks.lock({"held"}).get(); }); }); other.join();
}
void rehash_while_waiters_hold_row_references() {
    a::RowLocks locks; a::Event release; std::vector<int> order;
    auto first = run(locks, {"row"}, order, 1, &release);
    auto second = run(locks, {"row"}, order, 2);
    std::vector<a::RowLocks::Guard> held;
    for (unsigned i = 0; i < 4096; ++i) held.push_back(locks.lock({std::to_string(i)}).get());
    check(locks.active_keys() == 4097, "distinct keys shared a row lock");
    release.notify(); second.get(); first.get();
    check(order == std::vector<int>({1,2}) && locks.active_keys() == 4096, "rehash invalidated a queued waiter");
    held.clear(); check(!locks.active_keys(), "rehash left active entries");
}
}
int main() { return unit::run({{"FIFO, handoff reservation and exception cleanup", fifo_reservation_and_exception_cleanup},
    {"ordered multirow and duplicate keys", ordered_multirow_and_duplicate_keys}, {"owner and abandoned tasks", owner_and_abandonment},
    {"rehash with suspended row waiters", rehash_while_waiters_hold_row_references}}); }
