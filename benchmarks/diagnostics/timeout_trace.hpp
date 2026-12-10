#pragma once

// Isolated diagnostic builds only. Each OS thread owns a bounded mmap ring.
// Use tmpfs: first-touch faults on a regular file can perturb the RPC itself.
// No per-request allocation or log writes. All timestamps use onebox monotonic
// time; clocks from different hosts must not be compared using this format.
#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <fcntl.h>
#include <sys/mman.h>
#include <sys/syscall.h>
#include <time.h>
#include <unistd.h>

namespace timeout_trace {
constexpr unsigned capacity = 16384, threads = 64;
struct Event { std::uint64_t at, id, kind, a, b, c, d, e; };
struct alignas(64) Slot {
    std::uint64_t count, tid, pad[6];
    Event events[capacity];
};
struct alignas(64) Shared {
    std::uint64_t magic, next, pad[6];
    Slot slots[threads];
};
static_assert(sizeof(Event) == 64 && sizeof(Slot) == 64 + capacity * 64);
static_assert(sizeof(Shared) == 64 + threads * sizeof(Slot));

inline std::uint64_t now(clockid_t clock = CLOCK_MONOTONIC) {
    timespec time{};
    clock_gettime(clock, &time);
    return std::uint64_t(time.tv_sec) * 1000000000 + time.tv_nsec;
}
inline Shared* shared() {
    static Shared* data = []() -> Shared* {
        const char* directory = std::getenv("FSTORE_TIMEOUT_TRACE_DIR");
        if (!directory) return nullptr;
        char name[1024];
        const int length = std::snprintf(name, sizeof(name), "%s/%d.bin", directory, getpid());
        if (length < 0 || std::size_t(length) >= sizeof(name)) return nullptr;
        const int fd = ::open(name, O_CREAT | O_EXCL | O_RDWR | O_CLOEXEC, 0600);
        if (fd < 0) return nullptr;
        if (ftruncate(fd, sizeof(Shared))) { close(fd); return nullptr; }
        void* ptr = mmap(nullptr, sizeof(Shared), PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
        close(fd);
        if (ptr == MAP_FAILED) return nullptr;
        auto* result = static_cast<Shared*>(ptr);
        result->magic = 0x4653545452414345ULL;
        return result;
    }();
    return data;
}
inline Slot* slot() {
    thread_local Slot* data = []() -> Slot* {
        auto* shared_data = shared();
        if (!shared_data) return nullptr;
        const auto index = std::atomic_ref(shared_data->next).fetch_add(1, std::memory_order_relaxed);
        if (index >= threads) return nullptr; // Analyzer rejects exhausted slots.
        auto* result = &shared_data->slots[index];
        result->tid = syscall(SYS_gettid);
        return result;
    }();
    return data;
}
inline std::uint64_t fresh() {
    static std::atomic<std::uint32_t> counter{1};
    return (std::uint64_t(getpid()) << 32) | counter.fetch_add(1, std::memory_order_relaxed);
}
inline thread_local std::uint64_t active = 0;
struct Scope {
    std::uint64_t prior;
    explicit Scope(std::uint64_t id) : prior(active) { active = id; }
    ~Scope() { active = prior; }
};
inline void at(std::uint64_t time, std::uint64_t id, std::uint64_t kind,
               std::uint64_t a = 0, std::uint64_t b = 0, std::uint64_t c = 0,
               std::uint64_t d = 0, std::uint64_t e = 0) {
    auto* data = slot();
    if (!data) return;
    const auto count = data->count;
    data->events[count % capacity] = {time, id, kind, a, b, c, d, e};
    std::atomic_ref(data->count).store(count + 1, std::memory_order_release);
}
inline void event(std::uint64_t id, std::uint64_t kind,
                  std::uint64_t a = 0, std::uint64_t b = 0, std::uint64_t c = 0,
                  std::uint64_t d = 0, std::uint64_t e = 0) {
    at(now(), id, kind, a, b, c, d, e);
}
} // namespace timeout_trace
