#include <axon/comm/monitor.h>

#include <axon/io/event_loop.h>

#include <utility>

namespace axon::comm {

CommMonitor::CommMonitor(axon::io::EventLoop* loop, SnapshotProvider provider) noexcept
    : loop_(loop), provider_(std::move(provider)) {}

CommMonitor::CommMonitor(CommMonitor&& other) noexcept
    : loop_(other.loop_),
      provider_(std::move(other.provider_)),
      timer_handle_(other.timer_handle_),
      running_(other.running_) {
    other.loop_ = nullptr;
    other.timer_handle_ = {};
    other.running_ = false;
}

CommMonitor& CommMonitor::operator=(CommMonitor&& other) noexcept {
    if (this != &other) {
        Stop();
        loop_ = other.loop_;
        provider_ = std::move(other.provider_);
        timer_handle_ = other.timer_handle_;
        running_ = other.running_;

        other.loop_ = nullptr;
        other.timer_handle_ = {};
        other.running_ = false;
    }
    return *this;
}

CommMonitor::~CommMonitor() noexcept { Stop(); }

axon::core::Result<void> CommMonitor::Start(
    axon::osal::Milliseconds period, MonitorCallback callback) noexcept {
    if (running_) {
        return axon::core::Result<void>::Err(
            MakeCommError(axon::core::StatusCode::kAlreadyExists));
    }
    if (loop_ == nullptr || !loop_->IsRunning() || !provider_) {
        return axon::core::Result<void>::Err(
            MakeCommError(axon::core::StatusCode::kUnavailable));
    }
    if (period.count() <= 0 || !callback) {
        return axon::core::Result<void>::Err(
            MakeCommError(axon::core::StatusCode::kInvalidArgument));
    }

    auto provider_copy = provider_;
    auto res = loop_->SchedulePeriodic(
        std::chrono::duration_cast<axon::osal::Nanoseconds>(period),
        [provider_copy = std::move(provider_copy), cb = std::move(callback)]() noexcept {
            const CommMetrics snapshot = provider_copy();
            try {
                cb(snapshot);
            } catch (...) {
                // 隔离监控回调异常
            }
        });

    if (!res.HasValue()) {
        return axon::core::Result<void>::Err(res.Error());
    }

    timer_handle_ = res.Value();
    running_ = true;
    return axon::core::Result<void>::Ok();
}

void CommMonitor::Stop() noexcept {
    if (!running_) {
        return;
    }
    if (loop_ != nullptr && timer_handle_.Valid()) {
        (void)loop_->CancelTimer(timer_handle_);
    }
    timer_handle_ = {};
    running_ = false;
}

}  // namespace axon::comm
