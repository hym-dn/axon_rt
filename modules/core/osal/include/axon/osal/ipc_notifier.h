/**
 * @file ipc_notifier.h
 * @brief 定义跨进程内核二值事件唤醒原语 `CrossProcessNotifier`（消除 SHM 空闲轮询与信号量雪崩）。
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
 * @brief 跨进程命名内核二值事件（Auto-Reset Binary Event）的独占 RAII 封装。
 *
 * @note 语义约束：
 *       - 严格二值信号语义（0/1）：连续多次 `Notify()` 最多保留 1 次待消费信号，彻底杜绝计数信号量雪崩；
 *       - Windows 下映射为命名 Auto-Reset Event（`CreateEventA` / `SetEvent` / `ResetEvent`）；
 *       - Linux/QNX 下映射为受二值限幅保护的 POSIX 命名信号量（QNX 使用单调时钟 `sem_timedwait_monotonic`）；
 *       - 配合共享内存 Per-Reader 槽位与 `seq_cst` 协议使用，实现多读端隔离（FFI）与空闲 0% CPU；
 *       - 仅支持移动语义，析构时自动关闭本进程句柄。
 */
class CrossProcessNotifier : private axon::core::NonCopyable {
public:
    /// @brief 构造未打开的空通知器。
    CrossProcessNotifier() noexcept = default;

    /**
     * @brief 移动构造函数，接管底层内核句柄所有权。
     *
     * @param other 源通知器对象，移动后置为空状态。
     */
    CrossProcessNotifier(CrossProcessNotifier&& other) noexcept;

    /**
     * @brief 移动赋值运算符，先关闭当前句柄再接管源对象。
     *
     * @param other 源通知器对象，移动后置为空状态。
     * @return 当前对象引用。
     */
    CrossProcessNotifier& operator=(CrossProcessNotifier&& other) noexcept;

    /// @brief 析构函数，自动关闭底层内核句柄。
    ~CrossProcessNotifier() noexcept;

    /**
     * @brief 创建或打开指定逻辑名称的跨进程二值事件通知器。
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

    /**
     * @brief 查询通知器是否已成功打开。
     *
     * @return 持有有效内核事件句柄返回 `true`，否则返回 `false`。
     */
    [[nodiscard]] bool IsOpen() const noexcept { return handle_ != 0; }

    /**
     * @brief 触发一次二值唤醒信号（幂等，连续多次触发不会累积计数）。
     */
    void Notify() noexcept;

    /**
     * @brief 清空可能残留的未消费信号（用于新读端接管复用槽位时消除历史脏信号）。
     */
    void Drain() noexcept;

    /**
     * @brief 在内核中阻塞等待唤醒信号或超时（空闲 0% CPU；消费后自动复位为未触发态）。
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
