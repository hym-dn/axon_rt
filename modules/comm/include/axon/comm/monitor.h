/**
 * @file monitor.h
 * @brief 定义通信链路指标周期采样器 `CommMonitor`。
 */

#pragma once

#include <axon/comm/types.h>
#include <axon/core/non_copyable.h>
#include <axon/core/result.h>
#include <axon/io/timer_handle.h>
#include <axon/osal/clock.h>

#include <functional>
#include <memory>

namespace axon::io {
class EventLoop;
}  // namespace axon::io

namespace axon::comm {

/// @brief 周期指标快照回调签名。
using MonitorCallback = std::function<void(const CommMetrics& metrics)>;

/**
 * @brief 通信层指标周期监控器，依托 `axon::io::EventLoop` 定期采集并上报 `CommMetrics` 快照。
 *
 * @note 析构或调用 `Stop()` 时自动取消周期定时器，确保停机后不再触发上报回调。
 */
class CommMonitor : private axon::core::NonCopyable {
public:
    /// @brief 构造未绑定的空监控器。
    CommMonitor() noexcept = default;

    /**
     * @brief 移动构造函数，接管源监控器句柄与定时采样状态。
     *
     * @param other 待转移所有权的源 `CommMonitor` 对象。
     */
    CommMonitor(CommMonitor&& other) noexcept;

    /**
     * @brief 移动赋值运算符，先停止当前监控器再接管源对象。
     *
     * @param other 待转移所有权的源 `CommMonitor` 对象。
     * @return 当前对象自身引用。
     */
    CommMonitor& operator=(CommMonitor&& other) noexcept;

    /// @brief 析构函数，自动调用 `Stop()` 取消定时采样。
    ~CommMonitor() noexcept;

    /**
     * @brief 启动周期性指标采样。
     *
     * @param period 采样周期（必须大于 0）。
     * @param callback 快照上报回调（不能为空）。
     * @return 成功返回 `Result<void>::Ok()`；已启动返回 `kAlreadyExists`，参数非法返回 `kInvalidArgument`。
     */
    [[nodiscard]] axon::core::Result<void> Start(
        axon::osal::Milliseconds period, MonitorCallback callback) noexcept;

    /// @brief 停止周期采样（幂等）。
    void Stop() noexcept;

    /**
     * @brief 查询当前是否正在采样。
     *
     * @return 处于周期采样运行态返回 `true`，否则返回 `false`。
     */
    [[nodiscard]] bool IsRunning() const noexcept { return running_; }

private:
    friend class CommRuntime;
    struct CallbackGate;

    using SnapshotProvider = std::function<CommMetrics()>;

    CommMonitor(std::weak_ptr<axon::io::EventLoop> loop, SnapshotProvider provider) noexcept;

    std::weak_ptr<axon::io::EventLoop> loop_{};
    SnapshotProvider provider_{};
    std::shared_ptr<CallbackGate> gate_{};
    axon::io::TimerHandle timer_handle_{};
    bool running_{false};
};

}  // namespace axon::comm
