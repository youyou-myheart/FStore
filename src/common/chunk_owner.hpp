#pragma once

#include <atomic>
#include <exception>
#include <functional>
#include <optional>
#include <semaphore>
#include <stdexcept>
#include <string_view>
#include <thread>
#include <type_traits>
#include <utility>

namespace chunkstore {

// An executor's lane is a permanent OS thread, not a movable task/bthread.
// RPCs submit directly to their lane. Maintenance coordinators use invoke();
// its descriptor is borrowed from the caller until completion, never deleted
// by the receiving thread. Callers must outlive all submitted work.
class ChunkOwner {
public:
    struct Call {
        Call* next = nullptr;
        bool poll_after = false;
        bool ordered_append = false;
        void (*run)(Call&) noexcept = nullptr;
    };
    class Scope {
    public:
        Scope(const ChunkOwner& owner, unsigned lane)
            : previous_(current_), previous_lane_(current_lane_) {
            current_ = &owner; current_lane_ = lane;
        }
        ~Scope() { current_ = previous_; current_lane_ = previous_lane_; }
        Scope(const Scope&) = delete;
        Scope& operator=(const Scope&) = delete;
    private:
        const ChunkOwner* previous_;
        unsigned previous_lane_;
    };
    virtual ~ChunkOwner() = default;
    virtual unsigned lane(std::string_view id) const noexcept = 0;
    bool owns(std::string_view id) const noexcept {
        return current_ == this && current_lane_ == lane(id);
    }
    template<class F>
    decltype(auto) invoke(std::string_view id, F&& operation) {
        using Result = std::invoke_result_t<F>;
        static_assert(!std::is_reference_v<Result>);
        if (owns(id)) return std::invoke(std::forward<F>(operation));
        // Waiting for another lane from a chunk owner can form a cycle. PG
        // scans and copy RPC waits belong on independent coordinator threads.
        if (current_ == this && current_lane_ != coordinator_lane)
            throw std::logic_error("cross-chunk owner wait; use a coordinator");
        struct Work : Call {
            F& operation;
            std::binary_semaphore completed{0};
            std::atomic<bool> publisher_finished{false};
            std::exception_ptr error;
            std::optional<std::conditional_t<std::is_void_v<Result>, bool, Result>> result;
            explicit Work(F& f) : operation(f) {
                run = [](Call& call) noexcept {
                    auto& work = static_cast<Work&>(call);
                    try {
                        if constexpr (std::is_void_v<Result>) work.operation();
                        else work.result.emplace(work.operation());
                    } catch (...) { work.error = std::current_exception(); }
                    work.completed.release();
                    // Pin the borrowed semaphore through release()/notification.
                    // This final atomic store is the callback's last access.
                    work.publisher_finished.store(true, std::memory_order_release);
                };
            }
        } work(operation);
        post(lane(id), work);
        work.completed.acquire();
        while (!work.publisher_finished.load(std::memory_order_acquire)) std::this_thread::yield();
        if (work.error) std::rethrow_exception(work.error);
        if constexpr (!std::is_void_v<Result>) return Result(std::move(*work.result));
    }
    static constexpr unsigned coordinator_lane = ~0u;
protected:
    virtual void post(unsigned lane, Call& call) = 0;
private:
    inline static thread_local const ChunkOwner* current_ = nullptr;
    inline static thread_local unsigned current_lane_ = coordinator_lane;
};

// Install once before admitting RPCs; detach only after background coordinators
// and requests have drained. Standalone stores/tools can remain unbound.
class OwnerBound {
public:
    void bind_owner(ChunkOwner* owner) noexcept { owner_ = owner; }
    bool off_owner(std::string_view id) const noexcept { return owner_ && !owner_->owns(id); }
    template<class F>
    [[gnu::noinline]] decltype(auto) on_owner(std::string_view id, F&& operation) {
        if (owner_) return owner_->invoke(id, std::forward<F>(operation));
        return std::invoke(std::forward<F>(operation));
    }
private:
    ChunkOwner* owner_ = nullptr;
};
} // namespace chunkstore
