/**
 * @file thread_pool.cpp
 * @brief 实现支持优先级调度与队列背压控制的确定性线程池 `ThreadPool`。
 */

#include <axon/io/thread_pool.h>

#include <algorithm>
#include <array>
#include <cstdio>
#include <utility>

namespace axon::io {

namespace {

thread_local const ThreadPool* g_current_thread_pool = nullptr;

/**
 * @brief 维护当前线程所属 `ThreadPool` 实例指针的 RAII 作用域守卫。
 */
struct CurrentPoolGuard {
    const ThreadPool* prev{nullptr};  ///< 进入当前作用域前保存的上一个线程池指针

    /**
     * @brief 将当前线程的线程池指针切换为指定 `ThreadPool` 实例。
     *
     * @param self 当前正在运行的工作线程池对象指针。
     */
    explicit CurrentPoolGuard(const ThreadPool* self) noexcept : prev(g_current_thread_pool) {
        g_current_thread_pool = self;
    }

    /// @brief 析构时恢复当前线程此前保存的线程池指针。
    ~CurrentPoolGuard() noexcept { g_current_thread_pool = prev; }
};

}  // namespace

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
    if (IsInWorkerThread()) {
        return Result<void>::Err(MakeError(ErrorDomain::kIo, StatusCode::kAlreadyExists));
    }

    {
        axon::osal::UniqueLock lock(mutex_);
        stop_done_cv_.Wait(lock, [this]() noexcept { return !starting_ && !stopping_; });
        if (running_ || !workers_.empty()) {
            return Result<void>::Err(MakeError(ErrorDomain::kIo, StatusCode::kAlreadyExists));
        }
        max_queue_size_ = config.max_queue_size;
        stop_requested_ = false;
        drain_on_stop_ = true;
        running_ = true;
        starting_ = true;
        try {
            // 启动阶段一次性预留队列容量，避免运行期 Submit/Pop 触发动态扩容
            queue_.clear();
            queue_.reserve(max_queue_size_);
            workers_.clear();
            workers_.resize(config.worker_count);
        } catch (...) {
            workers_.clear();
            running_ = false;
            starting_ = false;
            stop_done_cv_.NotifyAll();
            return Result<void>::Err(MakeError(ErrorDomain::kIo, StatusCode::kInternalError));
        }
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
            // 部分线程启动失败时安全回收已启动线程，再清除 starting_ 唤醒等待者
            std::vector<axon::osal::Thread> started_workers{};
            {
                axon::osal::LockGuard<axon::osal::Mutex> guard(mutex_);
                stop_requested_ = true;
                drain_on_stop_ = false;
                queue_.clear();
                started_workers = std::move(workers_);
                workers_.clear();
            }
            cv_.NotifyAll();
            for (auto& w : started_workers) {
                w.Join();
            }
            {
                axon::osal::LockGuard<axon::osal::Mutex> guard(mutex_);
                running_ = false;
                stop_requested_ = false;
                starting_ = false;
            }
            stop_done_cv_.NotifyAll();
            return Result<void>::Err(MakeError(ErrorDomain::kIo, res.Error().code));
        }
    }

    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(mutex_);
        starting_ = false;
    }
    stop_done_cv_.NotifyAll();
    return Result<void>::Ok();
}

void ThreadPool::RequestStopAsync() noexcept {
    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(mutex_);
        if (!running_) {
            return;
        }
        stop_requested_ = true;
        // 保持 drain_on_stop_ = true：让工作线程继续把已入队的异步派发节点执行完释放（此时订阅槽位
        // 已失活，不会触发用户回调，但可确保 DispatchNode/SHM Chunk 引用计数与内存池 100% 归还）
        drain_on_stop_ = true;
    }
    cv_.NotifyAll();
}

bool ThreadPool::IsInWorkerThread() const noexcept { return g_current_thread_pool == this; }

void ThreadPool::Stop(bool drain_pending) noexcept {
    // 防止工作线程内部自调用 Stop() 触发自汇合死锁/terminate
    if (IsInWorkerThread()) {
        {
            axon::osal::LockGuard<axon::osal::Mutex> guard(mutex_);
            if (!running_) {
                return;
            }
            stop_requested_ = true;
            drain_on_stop_ = drain_pending;
            if (!drain_pending) {
                queue_.clear();
            }
        }
        cv_.NotifyAll();
        return;
    }

    std::vector<axon::osal::Thread> workers_to_join{};
    {
        axon::osal::UniqueLock lock(mutex_);
        stop_done_cv_.Wait(lock, [this]() noexcept { return !starting_ && !stopping_; });
        if (!running_ && workers_.empty()) {
            return;
        }
        stop_requested_ = true;
        drain_on_stop_ = drain_pending;
        if (!drain_pending) {
            queue_.clear();
        }
        stopping_ = true;
        workers_to_join = std::move(workers_);
        workers_.clear();
    }
    cv_.NotifyAll();

    // 在锁外等待所有工作线程安全退出；并发外部 Stop() 由 stopping_ + stop_done_cv_ 串行化，杜绝并发 Join/clear UAF
    for (auto& worker : workers_to_join) {
        worker.Join();
    }

    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(mutex_);
        queue_.clear();
        running_ = false;
        stop_requested_ = false;
        stopping_ = false;
    }
    stop_done_cv_.NotifyAll();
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

/**
 * @brief 线程池工作线程主循环，按优先级顺序取出待执行任务并在锁外安全调用。
 */
void ThreadPool::WorkerLoop() noexcept {
    CurrentPoolGuard pool_guard(this);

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
