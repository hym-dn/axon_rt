/**
 * @file event_loop.h
 * @brief 定义单线程异步事件循环与单次/周期定时器调度器 `EventLoop`。
 */

#pragma once

#include <axon/core/error_code.h>
#include <axon/core/non_copyable.h>
#include <axon/core/result.h>
#include <axon/io/timer_handle.h>
#include <axon/osal/clock.h>
#include <axon/osal/sync.h>
#include <axon/osal/thread.h>

#include <cstdint>
#include <deque>
#include <functional>
#include <string_view>
#include <vector>

namespace axon::io {

/// @brief 异步任务回调类型。
using Task = std::function<void()>;

/**
 * @brief 基于单调时钟的单线程事件循环，支持跨线程即时投递与单次/周期定时调度。
 *
 * @note 全部公开接口线程安全；所有外部回调均在解锁后执行，避免持锁回调死锁。
 */
class EventLoop : private axon::core::NonMovable {
public:
    /// @brief 构造未启动的事件循环对象。
    EventLoop() noexcept = default;

    /// @brief 析构函数，自动调用 `Stop()` 停止循环并汇合后台线程。
    ~EventLoop() noexcept;

    /**
     * @brief 启动事件循环后台线程。
     *
     * @param thread_name 后台线程可读名称，默认 `"axon_io_loop"`。
     * @return 成功返回 `Result<void>::Ok()`；已运行返回 `kAlreadyExists`，线程启动失败返回对应错误码。
     */
    [[nodiscard]] axon::core::Result<void> Start(
        std::string_view thread_name = "axon_io_loop") noexcept;

    /**
     * @brief 停止事件循环并等待后台线程安全退出（幂等）。
     *
     * @warning 禁止在 EventLoop 回调线程内部直接调用本函数（若检测到自调用，仅标记停止而不执行自汇合）。
     */
    void Stop() noexcept;

    /// @brief 非阻塞请求事件循环退出（仅置停止标志并唤醒，不执行线程汇合；供回调线程安全触发停机）。
    void RequestStopAsync() noexcept;

    /**
     * @brief 查询事件循环当前是否处于运行状态。
     *
     * @return 运行中返回 `true`，否则返回 `false`。
     */
    [[nodiscard]] bool IsRunning() const noexcept;

    /**
     * @brief 查询当前调用线程是否正是本事件循环的执行线程。
     *
     * @return 若在 `EventLoop` 回调线程内调用返回 `true`，否则返回 `false`（无锁、线程安全）。
     */
    [[nodiscard]] bool IsInLoopThread() const noexcept;

    /**
     * @brief 跨线程投递一个即时执行的异步任务并立即唤醒循环线程。
     *
     * @param task 待执行回调，不能为空。
     * @return 成功返回 `Result<void>::Ok()`；循环未运行返回 `kUnavailable`，回调为空返回 `kInvalidArgument`。
     */
    [[nodiscard]] axon::core::Result<void> Post(Task task) noexcept;

    /**
     * @brief 注册一个延迟触发的单次定时任务。
     *
     * @param delay 相对延迟时长（单调时钟）；小于等于 0 时尽快触发。
     * @param task 到期执行回调，不能为空。
     * @return 成功返回可用于取消的 `TimerHandle`；失败返回 `ErrorDomain::kIo` 错误码。
     */
    [[nodiscard]] axon::core::Result<TimerHandle> ScheduleOnce(axon::osal::Nanoseconds delay,
                                                               Task task) noexcept;

    /**
     * @brief 注册一个固定周期的重复定时任务。
     *
     * @param interval 触发周期（必须大于 0）。
     * @param task 周期执行回调，不能为空。
     * @return 成功返回可用于取消的 `TimerHandle`；周期非法返回 `kInvalidArgument`。
     */
    [[nodiscard]] axon::core::Result<TimerHandle> SchedulePeriodic(axon::osal::Nanoseconds interval,
                                                                   Task task) noexcept;

    /**
     * @brief 取消指定句柄对应的定时任务。
     *
     * @param handle 注册时返回的定时器句柄。
     * @return 成功取消返回 `Result<void>::Ok()`；句柄无效或未找到返回 `kNotFound`。
     */
    [[nodiscard]] axon::core::Result<void> CancelTimer(TimerHandle handle) noexcept;

private:
    struct TimerEntry {
        TimerHandle handle{};
        axon::osal::SteadyTimePoint deadline{};
        axon::osal::Nanoseconds interval{0};
        bool periodic{false};
        bool cancelled{false};
        Task callback{};
    };

    void RunLoop() noexcept;
    [[nodiscard]] axon::core::Result<TimerHandle> ScheduleInternal(
        axon::osal::Nanoseconds delay,
        axon::osal::Nanoseconds interval,
        bool periodic,
        Task task) noexcept;

    mutable axon::osal::Mutex mutex_{};
    axon::osal::ConditionVariable cv_{};
    axon::osal::ConditionVariable stop_done_cv_{};
    axon::osal::Thread worker_{};
    bool running_{false};
    bool starting_{false};
    bool stopping_{false};
    bool stop_requested_{false};
    std::uint64_t next_timer_id_{1U};
    std::uint32_t next_generation_{1U};
    std::uint64_t timer_epoch_{0U};
    std::deque<Task> immediate_queue_{};
    std::vector<TimerEntry> timers_{};
};

}  // namespace axon::io
