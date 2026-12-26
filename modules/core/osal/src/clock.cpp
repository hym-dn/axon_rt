/**
 * @file clock.cpp
 * @brief 实现跨平台高精度单调/实时时钟读取、休眠与日历时间格式化接口。
 */

#include <axon/osal/clock.h>

#include <cstdio>
#include <ctime>
#include <thread>

#if defined(_WIN32)
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#include <windows.h>
#else
#include <cerrno>
#include <time.h>
#endif

namespace axon::osal {

namespace {

constexpr std::uint64_t kNsPerSecond = 1000000000ULL;
constexpr std::uint64_t kNsPerMillisecond = 1000000ULL;

using axon::core::ErrorDomain;
using axon::core::MakeError;
using axon::core::Result;
using axon::core::StatusCode;

#if !defined(_WIN32)
/**
 * @brief 将 POSIX `timespec` 结构体转换为无符号纳秒时间戳。
 *
 * @param ts 待转换的 POSIX 时间结构体。
 * @return 对应的纳秒值；若秒或纳秒字段为负则返回 `0`。
 */
[[nodiscard]] std::uint64_t TimespecToNs(const struct timespec& ts) noexcept {
    if (ts.tv_sec < 0 || ts.tv_nsec < 0) {
        return 0ULL;
    }
    return static_cast<std::uint64_t>(ts.tv_sec) * kNsPerSecond +
           static_cast<std::uint64_t>(ts.tv_nsec);
}

/**
 * @brief 将无符号纳秒值转换为 POSIX `timespec` 结构体。
 *
 * @param ns 待转换的纳秒数。
 * @return 包含对应秒数与余数纳秒数的 `timespec` 结构体。
 */
[[nodiscard]] struct timespec NsToTimespec(std::uint64_t ns) noexcept {
    struct timespec ts {};
    ts.tv_sec = static_cast<time_t>(ns / kNsPerSecond);
    ts.tv_nsec = static_cast<long>(ns % kNsPerSecond);
    return ts;
}

/**
 * @brief 将 AxonRT 抽象时钟标识映射为底层 POSIX `clockid_t`。
 *
 * @param id 待映射的抽象时钟源标识。
 * @param out 输出参数，映射成功时写入对应的 POSIX 时钟标识。
 * @return 映射成功返回 `true`，遇到未知时钟标识返回 `false`。
 */
[[nodiscard]] bool ToPosixClockId(ClockId id, clockid_t& out) noexcept {
    switch (id) {
        case ClockId::kMonotonic:
            out = CLOCK_MONOTONIC;
            return true;
        case ClockId::kRealtime:
            out = CLOCK_REALTIME;
            return true;
        case ClockId::kBoottime:
#if defined(CLOCK_BOOTTIME)
            out = CLOCK_BOOTTIME;
#else
            out = CLOCK_MONOTONIC;
#endif
            return true;
        case ClockId::kMonotonicRaw:
#if defined(CLOCK_MONOTONIC_RAW)
            out = CLOCK_MONOTONIC_RAW;
#else
            out = CLOCK_MONOTONIC;
#endif
            return true;
        default:
            return false;
    }
}
#endif

/**
 * @brief 将 Unix Epoch 纳秒时间戳转换为 UTC 或本地时区的日历时间。
 *
 * @param epoch_ns 自 Unix Epoch（1970-01-01T00:00:00Z）起的纳秒数。
 * @param local 为 `true` 时按本地时区转换并填充 `utc_offset_sec`；为 `false` 时按 UTC 转换。
 * @return 成功返回填充完整的 `CalendarTime`；系统时间转换失败时返回 `kInternalError`。
 */
[[nodiscard]] Result<CalendarTime> ConvertEpochToCalendar(std::uint64_t epoch_ns,
                                                          bool local) noexcept {
    const std::time_t sec = static_cast<std::time_t>(epoch_ns / kNsPerSecond);
    const std::uint32_t rem_ns = static_cast<std::uint32_t>(epoch_ns % kNsPerSecond);
    std::tm tm_buf{};

#if defined(_WIN32)
    const errno_t err = local ? localtime_s(&tm_buf, &sec) : gmtime_s(&tm_buf, &sec);
    if (err != 0) {
        return Result<CalendarTime>::Err(MakeError(ErrorDomain::kOsal, StatusCode::kInternalError));
    }
#else
    const std::tm* res = local ? localtime_r(&sec, &tm_buf) : gmtime_r(&sec, &tm_buf);
    if (res == nullptr) {
        return Result<CalendarTime>::Err(MakeError(ErrorDomain::kOsal, StatusCode::kInternalError));
    }
#endif

    CalendarTime cal{};
    cal.year = static_cast<std::int32_t>(tm_buf.tm_year + 1900);
    cal.month = static_cast<std::uint8_t>(tm_buf.tm_mon + 1);
    cal.day = static_cast<std::uint8_t>(tm_buf.tm_mday);
    cal.hour = static_cast<std::uint8_t>(tm_buf.tm_hour);
    cal.minute = static_cast<std::uint8_t>(tm_buf.tm_min);
    cal.second = static_cast<std::uint8_t>(tm_buf.tm_sec);
    cal.nanosecond = rem_ns;

    if (local) {
#if defined(_WIN32)
        TIME_ZONE_INFORMATION tz_info{};
        const DWORD tz_id = GetTimeZoneInformation(&tz_info);
        if (tz_id != TIME_ZONE_ID_INVALID) {
            LONG bias_min = tz_info.Bias;
            if (tz_id == TIME_ZONE_ID_DAYLIGHT && tm_buf.tm_isdst > 0) {
                bias_min += tz_info.DaylightBias;
            } else if (tz_id == TIME_ZONE_ID_STANDARD) {
                bias_min += tz_info.StandardBias;
            }
            // Windows Bias 定义为 UTC = local + Bias，故 UTC 偏移需取负
            cal.utc_offset_sec = static_cast<std::int32_t>(-bias_min * 60L);
        }
#elif defined(__linux__) || defined(__QNX__) || defined(__APPLE__)
        cal.utc_offset_sec = static_cast<std::int32_t>(tm_buf.tm_gmtoff);
#else
        cal.utc_offset_sec = 0;
#endif
    } else {
        cal.utc_offset_sec = 0;
    }

    return Result<CalendarTime>::Ok(cal);
}

}  // namespace

SteadyTimePoint MonotonicNow() noexcept {
    return std::chrono::steady_clock::now();
}

std::uint64_t MonotonicNowNs() noexcept {
#if defined(_WIN32)
    const auto elapsed = std::chrono::steady_clock::now().time_since_epoch();
    const auto ns = std::chrono::duration_cast<Nanoseconds>(elapsed).count();
    return ns > 0 ? static_cast<std::uint64_t>(ns) : 0ULL;
#else
    struct timespec ts {};
    if (clock_gettime(CLOCK_MONOTONIC, &ts) == 0) {
        return TimespecToNs(ts);
    }
    const auto elapsed = std::chrono::steady_clock::now().time_since_epoch();
    const auto ns = std::chrono::duration_cast<Nanoseconds>(elapsed).count();
    return ns > 0 ? static_cast<std::uint64_t>(ns) : 0ULL;
#endif
}

SystemTimePoint SystemNow() noexcept {
    return std::chrono::system_clock::now();
}

std::uint64_t SystemNowNs() noexcept {
#if defined(_WIN32)
    const auto elapsed = std::chrono::system_clock::now().time_since_epoch();
    const auto ns = std::chrono::duration_cast<Nanoseconds>(elapsed).count();
    return ns > 0 ? static_cast<std::uint64_t>(ns) : 0ULL;
#else
    struct timespec ts {};
    if (clock_gettime(CLOCK_REALTIME, &ts) == 0) {
        return TimespecToNs(ts);
    }
    const auto elapsed = std::chrono::system_clock::now().time_since_epoch();
    const auto ns = std::chrono::duration_cast<Nanoseconds>(elapsed).count();
    return ns > 0 ? static_cast<std::uint64_t>(ns) : 0ULL;
#endif
}

std::uint64_t SystemNowMs() noexcept {
    return SystemNowNs() / kNsPerMillisecond;
}

std::uint64_t BoottimeNowNs() noexcept {
#if !defined(_WIN32) && defined(CLOCK_BOOTTIME)
    struct timespec ts {};
    if (clock_gettime(CLOCK_BOOTTIME, &ts) == 0) {
        return TimespecToNs(ts);
    }
#endif
    return MonotonicNowNs();
}

std::uint64_t MonotonicRawNowNs() noexcept {
#if !defined(_WIN32) && defined(CLOCK_MONOTONIC_RAW)
    struct timespec ts {};
    if (clock_gettime(CLOCK_MONOTONIC_RAW, &ts) == 0) {
        return TimespecToNs(ts);
    }
#endif
    return MonotonicNowNs();
}

Result<std::uint64_t> NowNs(ClockId clock_id) noexcept {
    switch (clock_id) {
        case ClockId::kMonotonic:
            return Result<std::uint64_t>::Ok(MonotonicNowNs());
        case ClockId::kRealtime:
            return Result<std::uint64_t>::Ok(SystemNowNs());
        case ClockId::kBoottime:
            return Result<std::uint64_t>::Ok(BoottimeNowNs());
        case ClockId::kMonotonicRaw:
            return Result<std::uint64_t>::Ok(MonotonicRawNowNs());
        default:
            return Result<std::uint64_t>::Err(
                MakeError(ErrorDomain::kOsal, StatusCode::kInvalidArgument));
    }
}

Result<std::uint64_t> ClockResolutionNs(ClockId clock_id) noexcept {
#if defined(_WIN32)
    switch (clock_id) {
        case ClockId::kMonotonic:
        case ClockId::kBoottime:
        case ClockId::kMonotonicRaw: {
            LARGE_INTEGER freq{};
            if (QueryPerformanceFrequency(&freq) == 0 || freq.QuadPart <= 0) {
                return Result<std::uint64_t>::Err(
                    MakeError(ErrorDomain::kOsal, StatusCode::kInternalError));
            }
            const std::uint64_t freq_hz = static_cast<std::uint64_t>(freq.QuadPart);
            const std::uint64_t res_ns = (kNsPerSecond + freq_hz - 1ULL) / freq_hz;
            return Result<std::uint64_t>::Ok(res_ns > 0ULL ? res_ns : 1ULL);
        }
        case ClockId::kRealtime: {
            // Windows FILETIME 标称步进为 100 ns
            return Result<std::uint64_t>::Ok(100ULL);
        }
        default:
            return Result<std::uint64_t>::Err(
                MakeError(ErrorDomain::kOsal, StatusCode::kInvalidArgument));
    }
#else
    clockid_t posix_id{};
    if (!ToPosixClockId(clock_id, posix_id)) {
        return Result<std::uint64_t>::Err(
            MakeError(ErrorDomain::kOsal, StatusCode::kInvalidArgument));
    }
    struct timespec res {};
    if (clock_getres(posix_id, &res) != 0) {
        return Result<std::uint64_t>::Err(
            MakeError(ErrorDomain::kOsal, StatusCode::kInternalError));
    }
    const std::uint64_t ns = TimespecToNs(res);
    return Result<std::uint64_t>::Ok(ns > 0ULL ? ns : 1ULL);
#endif
}

void SleepFor(Nanoseconds duration) noexcept {
    if (duration.count() <= 0) {
        return;
    }

#if defined(_WIN32)
    std::this_thread::sleep_for(duration);
#else
    struct timespec req = NsToTimespec(static_cast<std::uint64_t>(duration.count()));
    struct timespec rem {};
    while (clock_nanosleep(CLOCK_MONOTONIC, 0, &req, &rem) == EINTR) {
        req = rem;
    }
#endif
}

void SleepUntil(SteadyTimePoint deadline) noexcept {
    const SteadyTimePoint now = MonotonicNow();
    if (deadline <= now) {
        return;
    }

#if defined(_WIN32)
    std::this_thread::sleep_until(deadline);
#else
    // 将相对差值叠加到当前 CLOCK_MONOTONIC 绝对时刻，使用 TIMER_ABSTIME 防止周期漂移与 EINTR 截断
    const auto delta = std::chrono::duration_cast<Nanoseconds>(deadline - now);
    const std::uint64_t target_ns = MonotonicNowNs() + static_cast<std::uint64_t>(delta.count());
    const struct timespec abs_ts = NsToTimespec(target_ns);
    while (clock_nanosleep(CLOCK_MONOTONIC, TIMER_ABSTIME, &abs_ts, nullptr) == EINTR) {
        // 信号中断后继续按同一绝对截止时间点等待
    }
#endif
}

Result<CalendarTime> ToUtcCalendar(std::uint64_t epoch_ns) noexcept {
    return ConvertEpochToCalendar(epoch_ns, false);
}

Result<CalendarTime> ToLocalCalendar(std::uint64_t epoch_ns) noexcept {
    return ConvertEpochToCalendar(epoch_ns, true);
}

Result<std::size_t> FormatIso8601Utc(std::uint64_t epoch_ns, axon::core::Span<char> out) noexcept {
    if (out.Empty() || out.Size() < kIso8601UtcMinBufferSize) {
        return Result<std::size_t>::Err(
            MakeError(ErrorDomain::kOsal, StatusCode::kBufferTooSmall));
    }

    auto cal_res = ToUtcCalendar(epoch_ns);
    if (!cal_res.HasValue()) {
        return Result<std::size_t>::Err(cal_res.Error());
    }
    const CalendarTime& cal = cal_res.Value();

    const int written = std::snprintf(
        out.Data(), out.Size(), "%04d-%02u-%02uT%02u:%02u:%02u.%09uZ",
        static_cast<int>(cal.year), static_cast<unsigned int>(cal.month),
        static_cast<unsigned int>(cal.day), static_cast<unsigned int>(cal.hour),
        static_cast<unsigned int>(cal.minute), static_cast<unsigned int>(cal.second),
        static_cast<unsigned int>(cal.nanosecond));

    if (written < 0 || static_cast<std::size_t>(written) >= out.Size()) {
        return Result<std::size_t>::Err(MakeError(ErrorDomain::kOsal, StatusCode::kInternalError));
    }

    return Result<std::size_t>::Ok(static_cast<std::size_t>(written));
}

}  // namespace axon::osal
