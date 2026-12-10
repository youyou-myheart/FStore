#include "timeout_trace.hpp"
#include <cerrno>

namespace {
__attribute__((constructor)) void initialize() { (void)timeout_trace::shared(); }

std::uint64_t run_delay() {
    struct SchedulerFile {
        int fd = open("/proc/thread-self/schedstat", O_RDONLY | O_CLOEXEC);
        ~SchedulerFile() { if (fd >= 0) close(fd); }
    };
    thread_local SchedulerFile file;
    if (file.fd < 0) return UINT64_MAX;
    char buffer[128];
    const auto size = pread(file.fd, buffer, sizeof(buffer) - 1, 0);
    if (size <= 0) return UINT64_MAX;
    buffer[size] = 0;
    unsigned long long cpu = 0, delay = 0;
    if (std::sscanf(buffer, "%llu %llu", &cpu, &delay) != 2) return UINT64_MAX;
    return delay;
}

int sync(int fd, bool full) {
    const int old = errno;
    (void)timeout_trace::slot(); // Exclude one-time probe setup from syscall timing.
    const auto delay = run_delay(), cpu = timeout_trace::now(CLOCK_THREAD_CPUTIME_ID);
    const auto begin = timeout_trace::now();
    timeout_trace::at(begin, timeout_trace::active, 20, fd, full, cpu, delay);
    errno = old;
    const auto result = syscall(full ? SYS_fsync : SYS_fdatasync, fd);
    const int error = errno;
    const auto end = timeout_trace::now(), cpu_end = timeout_trace::now(CLOCK_THREAD_CPUTIME_ID);
    const auto delay_end = run_delay();
    timeout_trace::at(end, timeout_trace::active, 21, fd, result, cpu_end, delay_end, error);
    errno = error;
    return result;
}
} // namespace

extern "C" int fdatasync(int fd) { return sync(fd, false); }
extern "C" int fsync(int fd) { return sync(fd, true); }
