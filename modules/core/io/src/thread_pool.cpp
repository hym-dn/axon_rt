#include <axon/io/thread_pool.h>

#include <algorithm>
#include <array>
#include <cstdio>
#include <utility>

namespace axon::io {

ThreadPool::~ThreadPool() noexcept {
    Stop(true);
}

axon::core::Result<void> ThreadPool::Start(const ThreadPoolConfig& config) noexcept {
    using axon::core::ErrorDomain;
    using axon::core::MakeError;
    using axon::core::Result;
    using axon::core::StatusCode;

    if (config.worker_count == 0U || config.max_queue_size == 0U) {
        return Result<void>::Err(MakeError(ErrorDomain::kIo, StatusCode::kInvalidArgument));
    }

    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(mutex_);
        if (running_) {
            return Result<void>::Err(MakeError(ErrorDomain::kIo, StatusCode::kAlreadyExists));
        }
        max_queue_size_ = config.max_queue_size;
        stop_requested_ = false;
        drain_on_stop_ = true;
        running_ = true;
        try {
            // 启动阶段一次性预留队列容量，避免运行期 Submit/Pop 触发动态扩容
            queue_.clear();
            queue_.reserve(max_queue_size_);
        } catch (...) {
            running_ = false;
            return Result<void>::Err(MakeError(ErrorDomain::kIo, StatusCode::kInternalError));
        }
    }

    try {
        workers_.clear();
        workers_.resize(config.worker_count);
    } catch (...) {
        axon::osal::LockGuard<axon::osal::Mutex> guard(mutex_);
        running_ = false;
        return Result<void>::Err(MakeError(ErrorDomain::kIo, StatusCode::kInternalError));
    }

    for (std::size_t i = 0U; i < config.worker_count; ++i) {
        std::array<char, 32U> name_buf{};
        const int written = std::snprintf(
            name_buf.data(), name_buf.size(), "%.*s_%zu",
            static_cast<int>(config.name_prefix.size()), config.name_prefix.data(), i);
        const std::string_view worker_name =
            (written > 0 && static_cast<std::size_t>(written) < name_buf.size())
                ? std::string_view(name_buf.data(), static_cast<std::size_t>(written))
                : std::string_view("axon_pool");

        auto res = workers_[i].Start(axon::osal::ThreadConfig{worker_name, 0},
                                     [this]() noexcept { WorkerLoop(); });
        if (!res.HasValue()) {
            // 部分线程启动失败时安全回收已启动线程
            Stop(false);
            return Result<void>::Err(MakeError(ErrorDomain::kIo, res.Error().code));
        }
    }

    return Result<void>::Ok();
}

void ThreadPool::Stop(bool drain_pending) noexcept {
    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(mutex_);
        if (!running_ && workers_.empty()) {
            return;
        }
        stop_requested_ = true;
        drain_on_stop_ = drain_pending;
        if (!drain_pending) {
            queue_.clear();
        }
    }
    cv_.NotifyAll();

    // 在锁外等待所有工作线程安全退出
    for (auto& worker : workers_) {
        worker.Join();
    }

    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(mutex_);
        workers_.clear();
        queue_.clear();
        running_ = false;
        stop_requested_ = false;
    }
}

axon::core::Result<void> ThreadPool::Submit(Task task, TaskPriority priority) noexcept {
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
        if (queue_.size() >= max_queue_size_) {
            return Result<void>::Err(MakeError(ErrorDomain::kIo, StatusCode::kBufferTooSmall));
        }

        QueuedTask item{};
        item.priority = priority;
        item.sequence = next_sequence_++;
        item.callback = std::move(task);

        try {
            queue_.push_back(std::move(item));
            std::push_heap(queue_.begin(), queue_.end());
        } catch (...) {
            return Result<void>::Err(MakeError(ErrorDomain::kIo, StatusCode::kInternalError));
        }
    }

    cv_.NotifyOne();
    return Result<void>::Ok();
}

std::size_t ThreadPool::PendingCount() const noexcept {
    axon::osal::LockGuard<axon::osal::Mutex> guard(mutex_);
    return queue_.size();
}

bool ThreadPool::IsRunning() const noexcept {
    axon::osal::LockGuard<axon::osal::Mutex> guard(mutex_);
    return running_ && !stop_requested_;
}

void ThreadPool::WorkerLoop() noexcept {
    for (;;) {
        Task task{};
        {
            axon::osal::UniqueLock lock(mutex_);
            cv_.Wait(lock, [this]() noexcept { return stop_requested_ || !queue_.empty(); });

            if (stop_requested_ && (!drain_on_stop_ || queue_.empty())) {
                break;
            }

            if (!queue_.empty()) {
                // 使用 vector 堆操作直接移动出队，避免 std::priority_queue::top() 的冗余拷贝
                std::pop_heap(queue_.begin(), queue_.end());
                task = std::move(queue_.back().callback);
                queue_.pop_back();
            }
        }

        // 解锁后执行用户任务，防死锁
        if (task) {
            try {
                task();
            } catch (...) {
                // 任务异常在工作线程边界拦截
            }
        }
    }
}

}  // namespace axon::io
