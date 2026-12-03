#include "fha/fha_lease.hpp"
#include <cerrno>
#include <system_error>
#include <time.h>

namespace chunkstore::fha {
namespace {
class SystemLeaseClock final : public LeaseClock {
public:
    Time now() const override {
        timespec value{};
        if (::clock_gettime(CLOCK_BOOTTIME, &value)) throw std::system_error(errno, std::generic_category(), "read lease clock");
        return std::chrono::seconds(value.tv_sec) + Time(value.tv_nsec);
    }
    void wait_until(Time deadline) override {
        const auto seconds = std::chrono::duration_cast<std::chrono::seconds>(deadline);
        const timespec value{static_cast<time_t>(seconds.count()), static_cast<long>((deadline - seconds).count())};
        int error;
        do { error = ::clock_nanosleep(CLOCK_BOOTTIME, TIMER_ABSTIME, &value, nullptr); } while (error == EINTR);
        if (error) throw std::system_error(error, std::generic_category(), "wait for predecessor read lease");
    }
};
}
LeaseClock& LeaseClock::system() { static SystemLeaseClock clock; return clock; }
}
