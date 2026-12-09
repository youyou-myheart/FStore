#pragma once
// Diagnostic binaries only. Normal libraries never include this header.
#include <atomic>
#include <cstdint>
#include <cstddef>
#include <cstdio>
#include <cstdlib>
#include <fcntl.h>
#include <new>
#include <sys/mman.h>
#include <sys/syscall.h>
#include <time.h>
#include <unistd.h>

namespace latency_probe {
struct Metric { std::uint64_t count, ns, cpu, maximum; };
struct alignas(512) Slot { std::uint64_t tid; Metric metric[9]; };
struct Shared {
    std::uint64_t magic;
    std::atomic<std::uint64_t> next;
    char pad[112];
    Slot slots[256];
};
static_assert(sizeof(Slot) == 512);
static_assert(offsetof(Shared, slots) == 512);
// Slot alignment pads the header to 512 bytes, matching the Python reader.
inline std::uint64_t stamp(clockid_t clock) {
    timespec t{};
    clock_gettime(clock, &t);
    return t.tv_sec * 1000000000ULL + t.tv_nsec;
}
inline std::uint64_t now() { return stamp(CLOCK_MONOTONIC); }
inline std::uint64_t cpu() { return stamp(CLOCK_THREAD_CPUTIME_ID); }
inline Shared* shared() {
    static Shared* p = []() -> Shared* {
        const char* dir = std::getenv("FSTORE_RPC_PROFILE_DIR");
        if (!dir) return nullptr;
        char path[1024];
        std::snprintf(path, sizeof(path), "%s/%d-rpc.bin", dir, getpid());
        const int fd = ::open(path, O_RDWR | O_CREAT | O_EXCL, 0600);
        if (fd < 0) return nullptr;
        if (ftruncate(fd, sizeof(Shared))) { close(fd); return nullptr; }
        auto* mapped = static_cast<Shared*>(mmap(nullptr, sizeof(Shared), PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0));
        close(fd);
        if (mapped == MAP_FAILED) return nullptr;
        new (mapped) Shared{};
        mapped->magic = 0x4652504350524f31ULL;
        return mapped;
    }();
    return p;
}
inline void record(unsigned kind, std::uint64_t ns, std::uint64_t cpu_ns = 0) {
    static thread_local Slot* slot = []() -> Slot* {
        auto* p = shared();
        if (!p) return nullptr;
        const auto n = p->next.fetch_add(1, std::memory_order_relaxed);
        if (n >= 256) return nullptr;
        auto* s = &p->slots[n];
        s->tid = static_cast<std::uint64_t>(syscall(SYS_gettid));
        return s;
    }();
    if (!slot) return;
    // One writer per cache-isolated slot. The runner reads between workloads;
    // snapshots are diagnostic aggregates, not transactional application state.
    auto& m = slot->metric[kind];
    ++m.count;
    m.ns += ns;
    m.cpu += cpu_ns;
    if (ns > m.maximum) m.maximum = ns;
}
} // namespace latency_probe
