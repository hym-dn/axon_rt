/**
 * @file process.h
 * @brief 定义当前进程/线程标识查询与优雅停机信号处理接口。
 */

#pragma once

#include <axon/core/result.h>
#include <axon/osal/clock.h>

#include <cstdint>

namespace axon::osal {

/**
 * @brief 获取当前进程的系统 PID。
 *
 * @return 64 位无符号进程 ID。
 */
[[nodiscard]] std::uint64_t CurrentPid() noexcept;

/**
 * @brief 获取当前调用线程的系统 TID。
 *
 * @return 64 位无符号线程 ID。
 */
[[nodiscard]] std::uint64_t CurrentTid() noexcept;

/**
 * @brief 安装进程优雅退出信号处理器（监听 `SIGINT` 与 `SIGTERM`，Windows 同时注册控制台控制事件）。
 *
 * @note 内部初始化跨平台事件驱动唤醒桥（POSIX/QNX 使用异步信号安全 self-pipe，Windows 使用手动重置
 *       Event）；收到终止信号后仅设置原子标志并触发事件通知，不执行非信号安全操作。
 */
void InstallShutdownSignalHandler() noexcept;

/**
 * @brief 查询是否已收到退出信号或显式停机请求。
 *
 * @return 已请求停机返回 `true`，否则返回 `false`。
 */
[[nodiscard]] bool IsShutdownRequested() noexcept;

/**
 * @brief 事件驱动阻塞等待退出信号或显式 `RequestShutdown()` 唤醒（空闲 CPU 占用 0%）。
 *
 * @param timeout 最大等待时长（默认 `-1ms` 表示无限阻塞等待；`0ms` 表示非阻塞轮询状态）。
 * @return 收到停机请求返回 `Result<bool>::Ok(true)`；超时返回 `Result<bool>::Ok(false)`；
 *         底层事件对象初始化或等待系统调用失败返回 `ErrorDomain::kOsal` 错误码。
 * @note 支持多线程并发等待（电平触发广播语义：停机触发后所有等待者均被唤醒，直至调用
 *       `ResetShutdownRequest()` 重置）。
 */
[[nodiscard]] axon::core::Result<bool> WaitForShutdown(
    Milliseconds timeout = Milliseconds(-1)) noexcept;

/**
 * @brief 主动触发全局优雅停机标志并立即唤醒所有阻塞在 `WaitForShutdown()` 的线程。
 */
void RequestShutdown() noexcept;

/**
 * @brief 重置全局优雅停机标志与事件等待桥状态（主要用于单元测试复用状态）。
 */
void ResetShutdownRequest() noexcept;

}  // namespace axon::osal
