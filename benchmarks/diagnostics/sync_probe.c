#define _GNU_SOURCE
/* Diagnostic LD_PRELOAD library; it never changes syscall results or errno.
 * Each thread owns one counter slot. No output IO inside the timed syscall. */
#include <dlfcn.h>
#include <stdatomic.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <errno.h>
#include <fcntl.h>
#include <sys/mman.h>
#include <sys/resource.h>
#include <time.h>
#include <unistd.h>

struct __attribute__((aligned(128))) Slot { uint64_t counter[16]; };
struct Shared {
    uint64_t magic;
    _Atomic uint64_t next;
    char padding[112];
    struct Slot slots[128];
};
static struct Shared* shared;
static int (*real_fsync)(int), (*real_fdatasync)(int);
static _Thread_local int slot = -1, statfd = -1;

__attribute__((constructor)) static void initialize(void) {
    real_fsync = dlsym(RTLD_NEXT, "fsync");
    real_fdatasync = dlsym(RTLD_NEXT, "fdatasync");
    const char* dir = getenv("FSTORE_RPC_PROFILE_DIR");
    if (!dir) return;
    char path[1024];
    snprintf(path, sizeof(path), "%s/%d-sync.bin", dir, getpid());
    const int fd = open(path, O_RDWR | O_CREAT | O_EXCL, 0600);
    if (fd < 0) return;
    if (ftruncate(fd, sizeof(struct Shared))) { close(fd); return; }
    void* mapped = mmap(0, sizeof(struct Shared), PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    close(fd);
    if (mapped == MAP_FAILED) return;
    shared = mapped;
    atomic_init(&shared->next, 0);
    shared->magic = 0x4653594e43505232ULL;
}

static uint64_t stamp(clockid_t clock) {
    struct timespec t;
    clock_gettime(clock, &t);
    return (uint64_t)t.tv_sec * 1000000000 + t.tv_nsec;
}
static uint64_t run_delay(void) {
    char buf[128];
    // One diagnostic descriptor per participating thread, reclaimed on exit.
    if (statfd < 0) statfd = open("/proc/thread-self/schedstat", O_RDONLY | O_CLOEXEC);
    if (statfd < 0) return UINT64_MAX;
    const ssize_t n = pread(statfd, buf, sizeof(buf) - 1, 0);
    if (n <= 0) return UINT64_MAX;
    buf[n] = 0;
    unsigned long long runtime = 0, delay = 0;
    if (sscanf(buf, "%llu %llu", &runtime, &delay) != 2) return UINT64_MAX;
    return delay;
}
static int timed_sync(int fd, int full) {
    if (!real_fsync || !real_fdatasync) { errno = ENOSYS; return -1; }
    if (!shared) return full ? real_fsync(fd) : real_fdatasync(fd);
    if (slot < 0) slot = (int)atomic_fetch_add_explicit(&shared->next, 1, memory_order_relaxed);
    const int incoming_errno = errno;
    const uint64_t delay0 = run_delay();
    struct rusage r0 = {0}, r1 = {0};
    getrusage(RUSAGE_THREAD, &r0);
    const uint64_t cpu0 = stamp(CLOCK_THREAD_CPUTIME_ID), begin = stamp(CLOCK_MONOTONIC);
    errno = incoming_errno;
    const int rc = full ? real_fsync(fd) : real_fdatasync(fd);
    const int saved = errno;
    const uint64_t elapsed = stamp(CLOCK_MONOTONIC) - begin;
    const uint64_t cpu = stamp(CLOCK_THREAD_CPUTIME_ID) - cpu0;
    getrusage(RUSAGE_THREAD, &r1);
    const uint64_t delay1 = run_delay();
    if (slot < 128) {
        uint64_t* c = shared->slots[slot].counter;
        const unsigned i = full ? 6 : 0;
        ++c[i]; c[i + 1] += elapsed; c[i + 2] += cpu;
        if (delay0 != UINT64_MAX && delay1 != UINT64_MAX && delay1 >= delay0) c[i + 3] += delay1 - delay0;
        else ++c[13];
        c[i + 4] += r1.ru_nvcsw - r0.ru_nvcsw;
        c[i + 5] += r1.ru_nivcsw - r0.ru_nivcsw;
        if (rc) ++c[12];
    }
    errno = saved;
    return rc;
}
int fdatasync(int fd) { return timed_sync(fd, 0); }
int fsync(int fd) { return timed_sync(fd, 1); }
