#pragma once

#include "common/async.hpp"
#include <algorithm>
#include <array>
#include <string>
#include <unordered_map>
#include <vector>

namespace chunkstore::async {

// Fixed OS owner only. Contention registers an embedded coroutine waiter;
// unlock transfers ownership to the FIFO head before posting its continuation.
class Mutex {
    Loop& loop_ = Loop::current();
    struct Waiter : Loop::Node {
        Waiter* queued_next = nullptr;
        std::coroutine_handle<> continuation;
        Waiter() { run = [](Loop::Node* n) noexcept { auto h = static_cast<Waiter*>(n)->continuation; h.resume(); }; }
    };
    Waiter* first_ = nullptr;
    Waiter* last_ = nullptr;
    bool held_ = false;
    void unlock() noexcept {
        loop_.check_owner();
        if (!first_) { held_ = false; return; }
        auto* next = first_; first_ = next->queued_next;
        if (!first_) last_ = nullptr;
        loop_.post(*next); // held_ remains true: new arrivals cannot overtake.
    }
public:
    Mutex() = default;
    Mutex(const Mutex&) = delete;
    ~Mutex() { loop_.check_owner(); if (held_ || first_) std::terminate(); }
    bool locked() const { loop_.check_owner(); return held_; }
    class Guard {
        friend class Mutex;
        Mutex* mutex_ = nullptr;
        explicit Guard(Mutex* mutex) : mutex_(mutex) {}
    public:
        Guard() = default;
        Guard(Guard&& other) noexcept : mutex_(std::exchange(other.mutex_, nullptr)) {}
        Guard& operator=(Guard&& other) noexcept {
            if (this != &other) { reset(); mutex_ = std::exchange(other.mutex_, nullptr); } return *this;
        }
        Guard(const Guard&) = delete;
        ~Guard() { reset(); }
        void reset() noexcept { if (auto* mutex = std::exchange(mutex_, nullptr)) mutex->unlock(); }
    };
    struct Awaiter : Waiter {
        Mutex& mutex;
        explicit Awaiter(Mutex& value) : mutex(value) {}
        Awaiter(const Awaiter&) = delete;
        bool await_ready() {
            mutex.loop_.check_owner();
            if (mutex.held_) return false;
            mutex.held_ = true; return true;
        }
        void await_suspend(std::coroutine_handle<> h) noexcept {
            continuation = h;
            if (mutex.last_) mutex.last_->queued_next = this; else mutex.first_ = this;
            mutex.last_ = this;
        }
        Guard await_resume() { return Guard(&mutex); }
    };
    Awaiter lock() { return Awaiter(*this); }
};

// Exact binary keys in 64 owner-local buckets. Hash collisions do not share a
// lock. Entries exist only while held/queued and are reclaimed on this owner.
class RowLocks {
    using Bucket = std::unordered_map<std::string, Mutex>;
    std::array<Bucket, 64> buckets_;
    Loop& loop_ = Loop::current();
    std::size_t size_ = 0;
    class Row {
        RowLocks* owner_;
        Bucket* bucket_;
        const std::string* key_;
        Mutex* mutex_;
        Mutex::Guard guard_;
    public:
        Row(RowLocks& owner, Bucket& bucket, const std::string& key, Mutex& mutex, Mutex::Guard guard)
            : owner_(&owner), bucket_(&bucket), key_(&key), mutex_(&mutex), guard_(std::move(guard)) {}
        Row(Row&& other) noexcept : owner_(std::exchange(other.owner_, nullptr)), bucket_(other.bucket_),
            key_(other.key_), mutex_(other.mutex_), guard_(std::move(other.guard_)) {}
        ~Row() {
            if (!owner_) return;
            guard_.reset();
            if (!mutex_->locked()) { bucket_->erase(*key_); --owner_->size_; }
        }
    };
public:
    class Guard {
        friend class RowLocks;
        std::vector<Row> rows_;
    public:
        Guard() = default;
        Guard(Guard&&) = default;
        Guard(const Guard&) = delete;
    };
    RowLocks() = default;
    RowLocks(const RowLocks&) = delete;
    ~RowLocks() { loop_.check_owner(); if (size_) std::terminate(); }
    std::size_t active_keys() const { loop_.check_owner(); return size_; }
    Task<Guard> lock(std::vector<std::string> keys) {
        loop_.check_owner();
        std::sort(keys.begin(), keys.end());
        keys.erase(std::unique(keys.begin(), keys.end()), keys.end());
        Guard result; result.rows_.reserve(keys.size());
        for (const auto& key : keys) {
            auto& bucket = buckets_[std::hash<std::string_view>{}(key) % buckets_.size()];
            auto [entry, inserted] = bucket.try_emplace(key);
            if (inserted) ++size_;
            // References survive rehash while another operation is suspended.
            auto* name = &entry->first; auto* mutex = &entry->second;
            auto guard = co_await mutex->lock();
            result.rows_.emplace_back(*this, bucket, *name, *mutex, std::move(guard));
        }
        co_return std::move(result);
    }
};

} // namespace chunkstore::async
