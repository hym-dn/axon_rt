/**
 * @file clock.h
 * @brief 定义跨平台单调时钟与相对休眠工具函数。
 */

#pragma once

#include <chrono>
#include <cstdint>

namespace axon::osal {

/// @brief 单调时钟时间点类型（不受系统壁钟回拨或 NTP 校时影响）。
using SteadyTimePoint = std::chrono::steady_clock::time_point;

/// @brief 纳秒时长类型。
using Nanoseconds = std::chrono::nanoseconds;

/// @brief 微秒时长类型。
using Microseconds = std::chrono::microseconds;

/// @brief 毫秒时长类型。
using Milliseconds = std::chrono::milliseconds;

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
 */
[[nodiscard]] std::uint64_t MonotonicNowNs() noexcept;

/**
 * @brief 使当前线程至少休眠指定时长。
 *
 * @param duration 期望休眠的相对时长；若小于等于 0 则立即返回。
 */
void SleepFor(Nanoseconds duration) noexcept;

}  // namespace axon::osal
