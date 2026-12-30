/**
 * @file event_loop.cpp
 * @brief 实现单线程异步事件循环 `EventLoop` 与单次/周期定时器调度逻辑。
 */

#include <axon/io/event_loop.h>

#include <algorithm>
#include <utility>

namespace axon::io {

namespace {

thread_local const EventLoop* g_current_event_loop = nullptr;

/**
 * @brief 维护当前线程所属 `EventLoop` 实例指针的 RAII 作用域守卫。
 */
struct CurrentLoopGuard {
    const EventLoop* prev{nullptr};  ///< 进入当前作用域前保存的上一个事件循环指针

    /**
     * @brief 将当前线程的循环指针切换为指定 `EventLoop` 实例。
     *
     * @param self 当前正在运行的事件循环对象指针。
     */
    explicit CurrentLoopGuard(const EventLoop* self) noexcept : prev(g_current_event_loop) {
        g_current_event_loop = self;
    }

    /// @brief 析构时恢复当前线程此前保存的事件循环指针。
    ~CurrentLoopGuard() noexcept { g_current_event_loop = prev; }
};

}  // namespace

EventLoop::~EventLoop() noexcept {
    Stop();
}

axon::core::Result<void> EventLoop::Start(std::string_view thread_name) noexcept {
    using axon::core::ErrorDomain;
    using axon::core::MakeError;
    using axon::core::Result;
    using axon::core::StatusCode;

    if (IsInLoopThread()) {
        return Result<void>::Err(MakeError(ErrorDomain::kIo, StatusCode::kAlreadyExists));
    }

    {
        axon::osal::UniqueLock lock(mutex_);
        stop_done_cv_.Wait(lock, [this]() noexcept { return !starting_ && !stopping_; });
        if (running_ || worker_.Joinable()) {
            return Result<void>::Err(MakeError(ErrorDomain::kIo, StatusCode::kAlreadyExists));
        }
        stop_requested_ = false;
        running_ = true;
        starting_ = true;
        try {
            // 启动阶段一次性预留即时队列与定时器容器容量，确保稳态 Post/ScheduleOnce 零堆分配
            immediate_queue_.clear();
            immediate_queue_.reserve(512U);
            timers_.clear();
            timers_.reserve(64U);
        } catch (...) {
            // 预留失败不阻断启动，运行期按需扩展
        }
    }

    auto res = worker_.Start(axon::osal::ThreadConfig{thread_name, 0},
                             [this]() noexcept { RunLoop(); });
    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(mutex_);
        starting_ = false;
        if (!res.HasValue()) {
            running_ = false;
            stop_requested_ = false;
        }
    }
    stop_done_cv_.NotifyAll();

    if (!res.HasValue()) {
        return Result<void>::Err(MakeError(ErrorDomain::kIo, res.Error().code));
    }
    return Result<void>::Ok();
}

void EventLoop::RequestStopAsync() noexcept {
    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(mutex_);
        if (!running_) {
            return;
        }
        stop_requested_ = true;
    }
    cv_.NotifyAll();
}

void EventLoop::Stop() noexcept {
    // 防止在回调线程内部自调用 Stop() 触发自汇合死锁
    if (IsInLoopThread()) {
        RequestStopAsync();
        return;
    }

    axon::osal::Thread worker_to_join{};
    {
        axon::osal::UniqueLock lock(mutex_);
        stop_done_cv_.Wait(lock, [this]() noexcept { return !starting_ && !stopping_; });
        if (!running_ && !worker_.Joinable()) {
            return;
        }
        stop_requested_ = true;
        stopping_ = true;
        worker_to_join = std::move(worker_);
    }
    cv_.NotifyAll();

    // 必须在解锁后汇合线程，避免与 RunLoop 内加锁形成死锁；并发外部 Stop() 由 stopping_ + stop_done_cv_ 串行化
    worker_to_join.Join();

    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(mutex_);
        immediate_queue_.clear();
        timers_.clear();
        running_ = false;
        stop_requested_ = false;
        stopping_ = false;
    }
    stop_done_cv_.NotifyAll();
}

bool EventLoop::IsRunning() const noexcept {
    axon::osal::LockGuard<axon::osal::Mutex> guard(mutex_);
    return running_ && !stop_requested_;
}

bool EventLoop::IsInLoopThread() const noexcept { return g_current_event_loop == this; }

axon::core::Result<void> EventLoop::Post(Task task) noexcept {
    using axon::core::ErrorDomain;
    using axon::core::MakeError;
    using axon::core::Result;
    using axon::core::StatusCode;

    if (!task) {
        return Result<void>::Err(MakeError(ErrorDomain::kIo, StatusCode::kInvalidArgument));
    }

    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(mutex_);
        if (!running_ || stop_requested_) {
            return Result<void>::Err(MakeError(ErrorDomain::kIo, StatusCode::kUnavailable));
        }
        try {
            immediate_queue_.push_back(std::move(task));
        } catch (...) {
            return Result<void>::Err(MakeError(ErrorDomain::kIo, StatusCode::kInternalError));
        }
    }

    cv_.NotifyOne();
    return Result<void>::Ok();
}

axon::core::Result<TimerHandle> EventLoop::ScheduleOnce(axon::osal::Nanoseconds delay,
                                                        Task task) noexcept {
    const auto clamped_delay = (delay.count() > 0) ? delay : axon::osal::Nanoseconds(0);
    return ScheduleInternal(clamped_delay, axon::osal::Nanoseconds(0), false, std::move(task));
}

axon::core::Result<TimerHandle> EventLoop::SchedulePeriodic(axon::osal::Nanoseconds interval,
                                                            Task task) noexcept {
    if (interval.count() <= 0) {
        return axon::core::Result<TimerHandle>::Err(
            axon::core::MakeError(axon::core::ErrorDomain::kIo,
                                  axon::core::StatusCode::kInvalidArgument));
    }
    return ScheduleInternal(interval, interval, true, std::move(task));
}

/**
 * @brief 内部统一注册单次或周期定时任务并唤醒事件循环线程。
 *
 * @param delay 首次触发的相对延迟时长（单调时钟）。
 * @param interval 周期触发间隔时长（单次定时任务为 0）。
 * @param periodic 是否为周期重复定时任务。
 * @param task 到期后执行的回调对象，不能为空。
 * @return 成功返回新建定时器句柄 `TimerHandle`；入参无效、循环未运行或内存不足时返回对应错误码。
 */
axon::core::Result<TimerHandle> EventLoop::ScheduleInternal(axon::osal::Nanoseconds delay,
                                                            axon::osal::Nanoseconds interval,
                                                            bool periodic,
                                                            Task task) noexcept {
    using axon::core::ErrorDomain;
    using axon::core::MakeError;
    using axon::core::Result;
    using axon::core::StatusCode;

    if (!task) {
        return Result<TimerHandle>::Err(MakeError(ErrorDomain::kIo, StatusCode::kInvalidArgument));
    }

    TimerHandle handle{};
    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(mutex_);
        if (!running_ || stop_requested_) {
            return Result<TimerHandle>::Err(MakeError(ErrorDomain::kIo, StatusCode::kUnavailable));
        }

        handle.id = next_timer_id_++;
        handle.generation = next_generation_++;
        if (next_generation_ == 0U) {
            next_generation_ = 1U;
        }

        TimerEntry entry{};
        entry.handle = handle;
        entry.deadline = axon::osal::MonotonicNow() + delay;
        entry.interval = interval;
        entry.periodic = periodic;
        entry.cancelled = false;
        entry.callback = std::move(task);

        try {
            timers_.push_back(std::move(entry));
        } catch (...) {
            return Result<TimerHandle>::Err(
                MakeError(ErrorDomain::kIo, StatusCode::kInternalError));
        }
        ++timer_epoch_;
    }

    cv_.NotifyOne();
    return Result<TimerHandle>::Ok(handle);
}

axon::core::Result<void> EventLoop::CancelTimer(TimerHandle handle) noexcept {
    using axon::core::ErrorDomain;
    using axon::core::MakeError;
    using axon::core::Result;
    using axon::core::StatusCode;

    if (!handle.Valid()) {
        return Result<void>::Err(MakeError(ErrorDomain::kIo, StatusCode::kNotFound));
    }

    bool found = false;
    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(mutex_);
        for (auto& entry : timers_) {
            if (!entry.cancelled && entry.handle == handle) {
                entry.cancelled = true;
                found = true;
                ++timer_epoch_;
                break;
            }
        }
    }

    if (!found) {
        return Result<void>::Err(MakeError(ErrorDomain::kIo, StatusCode::kNotFound));
    }

    cv_.NotifyOne();
    return Result<void>::Ok();
}

/**
 * @brief 事件循环后台工作线程主循环，负责轮转即时任务队列与到期定时器并在锁外执行回调。
 */
void EventLoop::RunLoop() noexcept {
    CurrentLoopGuard loop_guard(this);

    std::vector<Task> ready_tasks;
    try {
        ready_tasks.reserve(512U);
    } catch (...) {
        // 预留失败不影响正确性
    }

    for (;;) {
        ready_tasks.clear();

        {
            axon::osal::UniqueLock lock(mutex_);

            // 清理已标记取消的定时器
            timers_.erase(
                std::remove_if(timers_.begin(), timers_.end(),
                               [](const TimerEntry& e) noexcept { return e.cancelled; }),
                timers_.end());

            // O(1) 交换批量取走即时任务，避免 std::deque 分块释放/重分配造成热路径堆抖动
            if (!immediate_queue_.empty()) {
                ready_tasks.swap(immediate_queue_);
            }

            // 收集所有已到期的定时任务（若已请求停机则不再触发新定时任务，仅排空 immediate_queue_）
            if (!stop_requested_) {
                const auto now = axon::osal::MonotonicNow();
                std::size_t idx = 0U;
                while (idx < timers_.size()) {
                    auto& entry = timers_[idx];
                    if (entry.deadline <= now) {
                        if (entry.periodic) {
                            try {
                                ready_tasks.push_back(entry.callback);
                            } catch (...) {
                                // 忽略内存不足时的单次投递
                            }
                            entry.deadline = now + entry.interval;
                            ++idx;
                        } else {
                            try {
                                ready_tasks.push_back(std::move(entry.callback));
                            } catch (...) {
                                // 忽略内存不足时的单次投递
                            }
                            timers_.erase(timers_.begin() + static_cast<std::ptrdiff_t>(idx));
                        }
                    } else {
                        ++idx;
                    }
                }
            }

            if (ready_tasks.empty()) {
                if (stop_requested_) {
                    break;
                }

                const std::uint64_t observed_epoch = timer_epoch_;
                if (timers_.empty()) {
                    cv_.Wait(lock, [this, observed_epoch]() noexcept {
                        return stop_requested_ || !immediate_queue_.empty() ||
                               timer_epoch_ != observed_epoch;
                    });
                } else {
                    auto earliest = timers_.front().deadline;
                    for (std::size_t i = 1U; i < timers_.size(); ++i) {
                        if (timers_[i].deadline < earliest) {
                            earliest = timers_[i].deadline;
                        }
                    }
                    const auto current = axon::osal::MonotonicNow();
                    if (earliest > current) {
                        const auto wait_ns =
                            std::chrono::duration_cast<axon::osal::Nanoseconds>(earliest - current);
                        if (!cv_.WaitFor(lock, wait_ns, [this, observed_epoch]() noexcept {
                                return stop_requested_ || !immediate_queue_.empty() ||
                                       timer_epoch_ != observed_epoch;
                            })) {
                            // 等待超时到期，进入下一轮扫描触发定时器
                        }
                    }
                }
                continue;
            }
        }

        // 锁已释放，安全执行所有就绪外部回调
        for (auto& task : ready_tasks) {
            if (task) {
                try {
                    task();
                } catch (...) {
                    // 外部回调异常在循环边界吞并，防止崩溃后台线程
                }
            }
        }
    }
}

}  // namespace axon::io
