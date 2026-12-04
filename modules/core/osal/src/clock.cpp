#include <axon/osal/clock.h>

#include <thread>

namespace axon::osal {

SteadyTimePoint MonotonicNow() noexcept {
    return std::chrono::steady_clock::now();
}

std::uint64_t MonotonicNowNs() noexcept {
    const auto elapsed = std::chrono::steady_clock::now().time_since_epoch();
    const auto ns = std::chrono::duration_cast<Nanoseconds>(elapsed).count();
    return ns > 0 ? static_cast<std::uint64_t>(ns) : 0ULL;
}

void SleepFor(Nanoseconds duration) noexcept {
    if (duration.count() > 0) {
        std::this_thread::sleep_for(duration);
    }
}

}  // namespace axon::osal
