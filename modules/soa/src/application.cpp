/**
 * @file application.cpp
 * @brief `axon::soa::Application` SWC 生命周期状态机与事件化退出实现（Batch 4A）。
 */

#include <axon/soa/application.h>

#include <axon/core/assert.h>
#include <axon/osal/process.h>

#include <utility>

namespace axon::soa {

Application::Application(SoaConfig config, InitHook on_initialize,
                         ShutdownHook on_shutdown) noexcept
    : config_(std::move(config)),
      on_initialize_(std::move(on_initialize)),
      on_shutdown_(std::move(on_shutdown)) {}

Application::~Application() noexcept {
    const auto stop_res = Stop();
    AXON_ASSERT(stop_res.HasValue());
}

axon::core::Result<void> Application::Start() noexcept {
    const std::uint64_t self_tid = axon::osal::CurrentTid();
    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(state_mutex_);
        if (state_ == State::kRunning) {
            return axon::core::Result<void>::Err(
                MakeSoaError(axon::core::StatusCode::kAlreadyExists));
        }
        if (state_ != State::kCreated) {
            return axon::core::Result<void>::Err(
                MakeSoaError(axon::core::StatusCode::kUnavailable));
        }
        state_ = State::kInitializing;
        init_thread_tid_ = self_tid;
    }

    const auto fw_res = framework_.Start(config_);
    if (!fw_res.HasValue()) {
        {
            axon::osal::LockGuard<axon::osal::Mutex> guard(state_mutex_);
            start_failed_ = true;
            init_thread_tid_ = 0U;
            state_ = State::kStopped;
        }
        state_cv_.NotifyAll();
        return fw_res;
    }

    if (on_initialize_) {
        axon::core::Result<void> init_res = axon::core::Result<void>::Ok();
#if defined(__cpp_exceptions)
        try {
#endif
            init_res = on_initialize_(framework_);
#if defined(__cpp_exceptions)
        } catch (...) {
            init_res =
                axon::core::Result<void>::Err(MakeSoaError(axon::core::StatusCode::kInternalError));
        }
#endif
        if (!init_res.HasValue()) {
            framework_.Stop();
            {
                axon::osal::LockGuard<axon::osal::Mutex> guard(state_mutex_);
                start_failed_ = true;
                init_thread_tid_ = 0U;
                state_ = State::kStopped;
            }
            state_cv_.NotifyAll();
            return init_res;
        }
    }

    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(state_mutex_);
        init_thread_tid_ = 0U;
        state_ = State::kRunning;
    }
    state_cv_.NotifyAll();
    return axon::core::Result<void>::Ok();
}

int Application::Run() noexcept {
    axon::osal::InstallShutdownSignalHandler();

    const std::uint64_t self_tid = axon::osal::CurrentTid();
    bool need_start = false;
    {
        axon::osal::UniqueLock lock(state_mutex_);
        state_cv_.Wait(lock, [this]() noexcept { return state_ != State::kInitializing; });
        if (run_active_) {
            return 1;
        }
        if (state_ == State::kCreated) {
            // 在释放锁调 Start() 前即占位 run_active_，杜绝启动窗口并发 Stop()+析构 UAF（风险 2.2）
            run_active_ = true;
            run_thread_tid_ = self_tid;
            need_start = true;
        } else if (state_ == State::kStopped) {
            return start_failed_ ? 1 : 0;
        } else if (state_ != State::kRunning) {
            return 1;
        } else {
            run_active_ = true;
            run_thread_tid_ = self_tid;
        }
    }

    auto release_run_slot = [this]() noexcept {
        {
            axon::osal::LockGuard<axon::osal::Mutex> guard(state_mutex_);
            run_active_ = false;
            run_thread_tid_ = 0U;
        }
        state_cv_.NotifyAll();
    };

    if (need_start) {
        const auto start_res = Start();
        if (!start_res.HasValue()) {
            release_run_slot();
            return 1;
        }
    }

    int exit_code = 0;
    while (!shutdown_requested_.load(std::memory_order_acquire) && GetState() == State::kRunning) {
        const auto wait_res = axon::osal::WaitForShutdown();
        if (!wait_res.HasValue()) {
            exit_code = 1;
            break;
        }
        if (wait_res.Value()) {
            break;
        }
    }

    // 仅清理本实例主动写入的进程级 OSAL 标志，避免同进程顺序运行下一个 Application 误退出
    if (triggered_osal_shutdown_.exchange(false, std::memory_order_acq_rel)) {
        axon::osal::ResetShutdownRequest();
    }

    const auto stop_res = Stop();
    if (!stop_res.HasValue() && exit_code == 0) {
        exit_code = 1;
    }

    release_run_slot();
    return exit_code;
}

void Application::RequestShutdown() noexcept {
    shutdown_requested_.store(true, std::memory_order_release);
    triggered_osal_shutdown_.store(true, std::memory_order_release);
    axon::osal::RequestShutdown();
}

axon::core::Result<void> Application::Stop() noexcept {
    if (framework_.Runtime().IsOnManagedThread()) {
        return axon::core::Result<void>::Err(
            MakeSoaError(axon::core::StatusCode::kInvalidArgument));
    }

    const std::uint64_t self_tid = axon::osal::CurrentTid();
    bool need_wake_run = false;
    {
        axon::osal::UniqueLock lock(state_mutex_);
        if (state_ == State::kInitializing && init_thread_tid_ == self_tid) {
            return axon::core::Result<void>::Err(
                MakeSoaError(axon::core::StatusCode::kInvalidArgument));
        }
        state_cv_.Wait(lock, [this]() noexcept { return state_ != State::kInitializing; });

        if (state_ == State::kStopped) {
            if (run_active_ && run_thread_tid_ != self_tid) {
                state_cv_.Wait(lock, [this]() noexcept { return !run_active_; });
            }
            return axon::core::Result<void>::Ok();
        }
        if (state_ == State::kStopping) {
            if (stop_thread_tid_ == self_tid) {
                // ShutdownHook 内自重入 Stop() 立即拒回，防止与外层 Stop() 永久自死锁（风险 2.1）
                return axon::core::Result<void>::Err(
                    MakeSoaError(axon::core::StatusCode::kInvalidArgument));
            }
            state_cv_.Wait(lock, [this, self_tid]() noexcept {
                return state_ == State::kStopped && (!run_active_ || run_thread_tid_ == self_tid);
            });
            return axon::core::Result<void>::Ok();
        }
        if (state_ == State::kCreated) {
            state_ = State::kStopped;
            state_cv_.NotifyAll();
            if (run_active_ && run_thread_tid_ != self_tid) {
                state_cv_.Wait(lock, [this]() noexcept { return !run_active_; });
            }
            return axon::core::Result<void>::Ok();
        }

        state_ = State::kStopping;
        stop_thread_tid_ = self_tid;
        shutdown_requested_.store(true, std::memory_order_release);
        need_wake_run = run_active_;
    }

    if (need_wake_run) {
        triggered_osal_shutdown_.store(true, std::memory_order_release);
        axon::osal::RequestShutdown();
    }

    if (on_shutdown_) {
#if defined(__cpp_exceptions)
        try {
#endif
            on_shutdown_(framework_);
#if defined(__cpp_exceptions)
        } catch (...) {
            // 隔离停机清理钩子中的意外异常，确保底层框架反序停机始终执行
        }
#endif
    }

    framework_.Stop();

    {
        axon::osal::UniqueLock lock(state_mutex_);
        stop_thread_tid_ = 0U;
        state_ = State::kStopped;
        state_cv_.NotifyAll();
        if (run_active_ && run_thread_tid_ != self_tid) {
            // 等待 Run() 线程退出循环并清除 run_active_，防止外部紧接析构产生 UAF（P0-4）
            state_cv_.Wait(lock, [this]() noexcept { return !run_active_; });
        }
    }
    return axon::core::Result<void>::Ok();
}

Application::State Application::GetState() const noexcept {
    axon::osal::LockGuard<axon::osal::Mutex> guard(state_mutex_);
    return state_;
}

}  // namespace axon::soa
