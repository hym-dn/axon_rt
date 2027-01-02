/**
 * @file monitor.cpp
 * @brief 通信指标周期性监控器 `CommMonitor` 实现。
 */

#include <axon/comm/monitor.h>

#include <axon/core/assert.h>
#include <axon/io/event_loop.h>
#include <axon/osal/sync.h>

#include <atomic>
#include <cstddef>
#include <new>
#include <utility>

namespace axon::comm {

struct CommMonitor::CallbackGate {
    std::atomic<bool> active{true};
    axon::osal::Mutex mutex{};
    axon::osal::ConditionVariable cv{};
    std::size_t inflight{0U};
};

/**
 * @brief 构造通信指标周期监控器（未自动启动定时采集）。
 *
 * @param loop 托管定时器的 `EventLoop` 弱引用。
 * @param provider 周期触发时用于拉取最新 `CommMetrics` 快照的数据源回调。
 */
CommMonitor::CommMonitor(std::weak_ptr<axon::io::EventLoop> loop,
                         SnapshotProvider provider) noexcept
    : loop_(std::move(loop)), provider_(std::move(provider)) {}

CommMonitor::CommMonitor(CommMonitor&& other) noexcept
    : loop_(std::move(other.loop_)),
      provider_(std::move(other.provider_)),
      gate_(std::move(other.gate_)),
      timer_handle_(other.timer_handle_),
      running_(other.running_) {
    other.loop_.reset();
    other.timer_handle_ = {};
    other.running_ = false;
}

CommMonitor& CommMonitor::operator=(CommMonitor&& other) noexcept {
    if (this != &other) {
        Stop();
        loop_ = std::move(other.loop_);
        provider_ = std::move(other.provider_);
        gate_ = std::move(other.gate_);
        timer_handle_ = other.timer_handle_;
        running_ = other.running_;

        other.loop_.reset();
        other.timer_handle_ = {};
        other.running_ = false;
    }
    return *this;
}

CommMonitor::~CommMonitor() noexcept {
    Stop();
}

axon::core::Result<void> CommMonitor::Start(axon::osal::Milliseconds period,
                                            MonitorCallback callback) noexcept {
    if (running_) {
        return axon::core::Result<void>::Err(MakeCommError(axon::core::StatusCode::kAlreadyExists));
    }
    auto loop = loop_.lock();
    if (loop == nullptr || !loop->IsRunning() || !provider_) {
        return axon::core::Result<void>::Err(MakeCommError(axon::core::StatusCode::kUnavailable));
    }
    if (period.count() <= 0 || !callback) {
        return axon::core::Result<void>::Err(
            MakeCommError(axon::core::StatusCode::kInvalidArgument));
    }

    std::shared_ptr<CallbackGate> gate{};
    try {
        gate = std::make_shared<CallbackGate>();
    } catch (const std::bad_alloc&) {
        return axon::core::Result<void>::Err(
            MakeCommError(axon::core::StatusCode::kInternalError));
    }

    auto provider_copy = provider_;
    axon::core::Result<axon::io::TimerHandle> res =
        axon::core::Result<axon::io::TimerHandle>::Err(
            MakeCommError(axon::core::StatusCode::kBufferTooSmall));
    try {
        res = loop->SchedulePeriodic(
            std::chrono::duration_cast<axon::osal::Nanoseconds>(period),
            [provider_copy = std::move(provider_copy), cb = std::move(callback),
             gate]() noexcept {
                {
                    axon::osal::LockGuard<axon::osal::Mutex> guard(gate->mutex);
                    if (!gate->active.load(std::memory_order_acquire)) {
                        return;
                    }
                    ++gate->inflight;
                }

                const CommMetrics snapshot = provider_copy();
                try {
                    cb(snapshot);
                } catch (...) {
                    // 隔离监控回调异常
                }

                bool notify = false;
                {
                    axon::osal::LockGuard<axon::osal::Mutex> guard(gate->mutex);
                    if (gate->inflight > 0U) {
                        --gate->inflight;
                    }
                    notify = (gate->inflight == 0U);
                }
                if (notify) {
                    gate->cv.NotifyAll();
                }
            });
    } catch (const std::bad_alloc&) {
        return axon::core::Result<void>::Err(
            MakeCommError(axon::core::StatusCode::kInternalError));
    }

    if (!res.HasValue()) {
        return axon::core::Result<void>::Err(res.Error());
    }

    gate_ = std::move(gate);
    timer_handle_ = res.Value();
    running_ = true;
    return axon::core::Result<void>::Ok();
}

void CommMonitor::Stop() noexcept {
    if (!running_) {
        return;
    }
    std::shared_ptr<CallbackGate> gate = std::move(gate_);
    if (gate != nullptr) {
        axon::osal::LockGuard<axon::osal::Mutex> guard(gate->mutex);
        gate->active.store(false, std::memory_order_release);
    }

    auto loop = loop_.lock();
    if (loop != nullptr && timer_handle_.Valid()) {
        const auto cancel_res = loop->CancelTimer(timer_handle_);
        AXON_ASSERT(cancel_res.HasValue() ||
                    cancel_res.Error().code == axon::core::StatusCode::kNotFound ||
                    cancel_res.Error().code == axon::core::StatusCode::kUnavailable);
    }

    // 在非 EventLoop 线程上同步等待在途周期回调排空（闭嘴原则）；回调内自停则跳过等待防死锁
    if (gate != nullptr && (loop == nullptr || !loop->IsInLoopThread())) {
        axon::osal::UniqueLock lock(gate->mutex);
        gate->cv.Wait(lock, [&gate]() noexcept { return gate->inflight == 0U; });
    }

    timer_handle_ = {};
    running_ = false;
}

}  // namespace axon::comm
