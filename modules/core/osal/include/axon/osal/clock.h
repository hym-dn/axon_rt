/**
 * @file clock.h
 * @brief 定义跨平台多时钟源（Monotonic / Realtime / Boottime / MonotonicRaw）、
 *        绝对/相对休眠、零堆分配日历格式化与高精度秒表工具。
 */

#pragma once

#include <axon/core/result.h>
#include <axon/core/span.h>

#include <chrono>
#include <cstddef>
#include <cstdint>

namespace axon::osal {

/// @brief 单调时钟时间点类型（不受系统壁钟回拨或 NTP/gPTP 校时影响）。
using SteadyTimePoint = std::chrono::steady_clock::time_point;

/// @brief 系统壁钟（UTC Unix Epoch）时间点类型，用于日志、落盘元数据与协议时间戳。
using SystemTimePoint = std::chrono::system_clock::time_point;

/// @brief 纳秒时长类型。
using Nanoseconds = std::chrono::nanoseconds;

/// @brief 微秒时长类型。
using Microseconds = std::chrono::microseconds;

/// @brief 毫秒时长类型。
using Milliseconds = std::chrono::milliseconds;

/// @brief 秒时长类型。
using Seconds = std::chrono::seconds;

/**
 * @brief 操作系统时钟源标识。
 */
enum class ClockId : std::uint8_t {
    kMonotonic = 0,     ///< 单调递增时钟（不含系统深度休眠时间，适合超时与延迟统计）
    kRealtime = 1,      ///< UTC 系统壁钟（Unix Epoch，受 NTP/gPTP 校时调整）
    kBoottime = 2,      ///< 休眠感知单调时钟（含 STR 深度休眠时长；不支持的平台回退 kMonotonic）
    kMonotonicRaw = 3,  ///< 硬件原始单调时钟（不受 NTP/PTP 频率微调影响；不支持的平台回退 kMonotonic）
};

/**
 * @brief 分解后的日历时间结构体（值语义，无堆分配）。
 */
struct CalendarTime {
    std::int32_t year{1970};         ///< 公历年份（如 2026）
    std::uint8_t month{1};           ///< 月份 [1, 12]
    std::uint8_t day{1};             ///< 日期 [1, 31]
    std::uint8_t hour{0};            ///< 小时 [0, 23]
    std::uint8_t minute{0};          ///< 分钟 [0, 59]
    std::uint8_t second{0};          ///< 秒 [0, 60]（允许闰秒）
    std::uint32_t nanosecond{0};     ///< 纳秒 [0, 999999999]
    std::int32_t utc_offset_sec{0};  ///< 相对 UTC 的时区偏移秒数（UTC 时间为 0）
};

/// @brief `FormatIso8601Utc` 所需的最小缓冲区字节数（含末尾 `'\0'`，格式 `YYYY-MM-DDTHH:MM:SS.nnnnnnnnnZ`）。
inline constexpr std::size_t kIso8601UtcMinBufferSize = 31U;

/**
 * @brief 获取当前单调时钟时间点。
 *
 * @return 当前单调时钟 `SteadyTimePoint`。
 */
[[nodiscard]] SteadyTimePoint MonotonicNow() noexcept;

/**
 * @brief 获取自单调时钟纪元以来的纳秒时间戳。
 *
 * @return 64 位无符号纳秒计数。
 * @note 线程安全，热路径无隐式堆分配。
 */
[[nodiscard]] std::uint64_t MonotonicNowNs() noexcept;

/**
 * @brief 获取当前 UTC 系统壁钟时间点。
 *
 * @return 当前系统壁钟 `SystemTimePoint`。
 * @warning 受系统校时影响，禁止用于超时判定或耗时差值计算。
 */
[[nodiscard]] SystemTimePoint SystemNow() noexcept;

/**
 * @brief 获取自 Unix Epoch（1970-01-01T00:00:00Z）以来的纳秒时间戳。
 *
 * @return 64 位无符号纳秒时间戳；若系统时间早于 Unix Epoch 则返回 0。
 */
[[nodiscard]] std::uint64_t SystemNowNs() noexcept;

/**
 * @brief 获取自 Unix Epoch 以来的毫秒时间戳。
 *
 * @return 64 位无符号毫秒时间戳；若系统时间早于 Unix Epoch 则返回 0。
 */
[[nodiscard]] std::uint64_t SystemNowMs() noexcept;

/**
 * @brief 获取休眠感知单调时钟纳秒时间戳（Linux 走 `CLOCK_BOOTTIME`）。
 *
 * @return 64 位无符号纳秒计数；在不支持独立 Boottime 的平台上等价于 `MonotonicNowNs()`。
 */
[[nodiscard]] std::uint64_t BoottimeNowNs() noexcept;

/**
 * @brief 获取硬件原始单调时钟纳秒时间戳（Linux 走 `CLOCK_MONOTONIC_RAW`）。
 *
 * @return 64 位无符号纳秒计数；在不支持独立 Raw 时钟的平台上等价于 `MonotonicNowNs()`。
 */
[[nodiscard]] std::uint64_t MonotonicRawNowNs() noexcept;

/**
 * @brief 按指定时钟源读取当前纳秒时间戳。
 *
 * @param clock_id 目标时钟源枚举。
 * @return 成功返回 64 位无符号纳秒时间戳；非法时钟源或底层系统调用失败时返回对应 `ErrorCode`。
 */
[[nodiscard]] axon::core::Result<std::uint64_t> NowNs(ClockId clock_id) noexcept;

/**
 * @brief 查询指定时钟源的操作系统标称分辨率（纳秒）。
 *
 * @param clock_id 目标时钟源枚举。
 * @return 成功返回时钟最小步进纳秒数（至少为 1）；失败返回对应 `ErrorCode`。
 */
[[nodiscard]] axon::core::Result<std::uint64_t> ClockResolutionNs(ClockId clock_id) noexcept;

/**
 * @brief 使当前线程至少休眠指定相对时长（基于单调时钟）。
 *
 * @param duration 期望休眠的相对时长；若小于等于 0 则立即返回。
 * @note 在 POSIX/QNX 上会自动处理 `EINTR` 信号中断并继续休眠剩余时长。
 */
void SleepFor(Nanoseconds duration) noexcept;

/**
 * @brief 使当前线程休眠直至指定的单调时钟绝对截止时间点。
 *
 * @param deadline 单调时钟绝对截止时间点；若已过期则立即返回。
 * @note 适用于固定周期循环以消除累计漂移；POSIX/QNX 底层走 `clock_nanosleep(TIMER_ABSTIME)` 并自动处理 `EINTR`。
 */
void SleepUntil(SteadyTimePoint deadline) noexcept;

/**
 * @brief 将 Unix Epoch 纳秒时间戳转换为线程安全的 UTC 日历时间。
 *
 * @param epoch_ns 自 Unix Epoch 以来的纳秒时间戳。
 * @return 成功返回 `CalendarTime`；系统日历转换失败返回 `kInternalError`。
 */
[[nodiscard]] axon::core::Result<CalendarTime> ToUtcCalendar(std::uint64_t epoch_ns) noexcept;

/**
 * @brief 将 Unix Epoch 纳秒时间戳转换为线程安全的本地时区日历时间。
 *
 * @param epoch_ns 自 Unix Epoch 以来的纳秒时间戳。
 * @return 成功返回 `CalendarTime`；系统日历转换失败返回 `kInternalError`。
 */
[[nodiscard]] axon::core::Result<CalendarTime> ToLocalCalendar(std::uint64_t epoch_ns) noexcept;

/**
 * @brief 将 Unix Epoch 纳秒时间戳格式化为 ISO-8601 UTC 字符串（`YYYY-MM-DDTHH:MM:SS.nnnnnnnnnZ`）。
 *
 * @param epoch_ns 自 Unix Epoch 以来的纳秒时间戳。
 * @param out 调用方提供的输出字符缓冲区，容量至少需为 `kIso8601UtcMinBufferSize`（31 字节）。
 * @return 成功返回写入的有效字符长度（不含末尾 `'\0'`，固定为 30）；
 *         缓冲区不足返回 `kBufferTooSmall`，日历转换失败返回 `kInternalError`。
 * @note 线程安全，热路径无隐式堆分配。
 */
[[nodiscard]] axon::core::Result<std::size_t> FormatIso8601Utc(
    std::uint64_t epoch_ns, axon::core::Span<char> out) noexcept;

/**
 * @brief 基于单调时钟的轻量级高精度秒表，适用于延迟打点与超时核算。
 */
class Stopwatch {
public:
    /// @brief 构造并立即以当前单调时间作为起点。
    Stopwatch() noexcept : start_ns_(MonotonicNowNs()) {}

    /// @brief 重置秒表起点为当前单调时间。
    void Reset() noexcept { start_ns_ = MonotonicNowNs(); }

    /**
     * @brief 获取自起点以来经过的纳秒时长。
     *
     * @return 经过的 `Nanoseconds`。
     */
    [[nodiscard]] Nanoseconds Elapsed() const noexcept {
        return Nanoseconds(ElapsedNs());
    }

    /**
     * @brief 获取自起点以来经过的纳秒数。
     *
     * @return 64 位无符号纳秒差值。
     */
    [[nodiscard]] std::uint64_t ElapsedNs() const noexcept {
        const std::uint64_t now = MonotonicNowNs();
        return (now >= start_ns_) ? (now - start_ns_) : 0ULL;
    }

    /**
     * @brief 获取自起点以来经过的微秒数（向下取整）。
     *
     * @return 64 位无符号微秒差值。
     */
    [[nodiscard]] std::uint64_t ElapsedUs() const noexcept {
        return ElapsedNs() / 1000ULL;
    }

    /**
     * @brief 获取自起点以来经过的毫秒数（向下取整）。
     *
     * @return 64 位无符号毫秒差值。
     */
    [[nodiscard]] std::uint64_t ElapsedMs() const noexcept {
        return ElapsedNs() / 1000000ULL;
    }

private:
    std::uint64_t start_ns_{0ULL};
};

}  // namespace axon::osal
