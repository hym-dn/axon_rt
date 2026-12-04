/**
 * @file process.h
 * @brief 定义当前进程/线程标识查询与优雅停机信号处理接口。
 */

#pragma once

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
 * @brief 安装进程优雅退出信号处理器（监听 `SIGINT` 与 `SIGTERM`）。
 *
 * @note 收到终止信号后仅设置异步信号安全的原子停机标志，不执行非安全函数。
 */
void InstallShutdownSignalHandler() noexcept;

/**
 * @brief 查询是否已收到退出信号或显式停机请求。
 *
 * @return 已请求停机返回 `true`，否则返回 `false`。
 */
[[nodiscard]] bool IsShutdownRequested() noexcept;

/**
 * @brief 主动触发全局优雅停机标志（便于应用内部控制面或单元测试触发退出）。
 */
void RequestShutdown() noexcept;

/**
 * @brief 重置全局优雅停机标志（主要用于单元测试复用状态）。
 */
void ResetShutdownRequest() noexcept;

}  // namespace axon::osal
