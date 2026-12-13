/**
 * @file ipc_notifier.h
 * @brief 定义跨进程内核事件/信号量唤醒原语 `CrossProcessNotifier`（消除 SHM 空闲轮询）。
 */

#pragma once

#include <axon/core/error_code.h>
#include <axon/core/non_copyable.h>
#include <axon/core/result.h>
#include <axon/osal/clock.h>

#include <cstdint>
#include <string_view>

namespace axon::osal {

/**
 * @brief 跨进程命名内核唤醒原语的独占 RAII 封装（POSIX/QNX 命名信号量 / Win32 命名信号量）。
 *
 * @note 配合共享内存中的原子等待者计数使用，实现空闲态 0% CPU 挂起阻塞与微秒级按需内核唤醒；
 *       仅支持移动语义，析构时自动关闭本进程句柄。
 */
class CrossProcessNotifier : private axon::core::NonCopyable {
public:
    /// @brief 构造未打开的空通知器。
    CrossProcessNotifier() noexcept = default;

    /// @brief 移动构造函数，接管底层内核句柄所有权。
    CrossProcessNotifier(CrossProcessNotifier&& other) noexcept;

    /// @brief 移动赋值运算符，先关闭当前句柄再接管源对象。
    CrossProcessNotifier& operator=(CrossProcessNotifier&& other) noexcept;

    /// @brief 析构函数，自动关闭底层内核句柄。
    ~CrossProcessNotifier() noexcept;

    /**
     * @brief 创建或打开指定逻辑名称的跨进程通知器。
     *
     * @param name 逻辑名称（非空、长度 < 64、不含路径分隔符）。
     * @return 成功返回已打开的 `CrossProcessNotifier`；入参非法或系统调用失败返回
     *         `ErrorDomain::kOsal` 对应错误码。
     */
    [[nodiscard]] static axon::core::Result<CrossProcessNotifier> Open(
        std::string_view name) noexcept;

    /**
     * @brief 从操作系统中移除指定名称的跨进程通知器对象（Windows 下由句柄引用计数自动回收）。
     *
     * @param name 逻辑名称。
     * @return 成功或对象已不存在返回 `Result<void>::Ok()`；入参非法或系统调用失败返回对应错误码。
     */
    [[nodiscard]] static axon::core::Result<void> Unlink(std::string_view name) noexcept;

    /// @brief 显式关闭本进程持有的内核句柄（幂等）。
    void Close() noexcept;

    /// @brief 查询通知器是否已成功打开。
    [[nodiscard]] bool IsOpen() const noexcept { return handle_ != 0; }

    /**
     * @brief 唤醒指定数量的阻塞等待者（跨进程安全）。
     *
     * @param wake_count 期望唤醒的等待者数量（为 0 时不执行系统调用）。
     */
    void Notify(std::uint32_t wake_count = 1U) noexcept;

    /**
     * @brief 在内核中阻塞等待唤醒信号或超时（空闲 0% CPU）。
     *
     * @param timeout 最大阻塞时长（<= 0 时执行非阻塞尝试获取）。
     * @return 被唤醒信号触发返回 `true`，超时或未打开返回 `false`。
     */
    [[nodiscard]] bool WaitFor(Milliseconds timeout) noexcept;

private:
    explicit CrossProcessNotifier(std::intptr_t handle) noexcept;

    std::intptr_t handle_{0};
};

}  // namespace axon::osal
