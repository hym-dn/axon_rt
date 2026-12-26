/**
 * @file thread_pool.h
 * @brief 定义支持优先级调度与背压保护的确定性线程池 `ThreadPool`。
 */

#pragma once

#include <axon/core/error_code.h>
#include <axon/core/non_copyable.h>
#include <axon/core/result.h>
#include <axon/osal/sync.h>
#include <axon/osal/thread.h>

#include <cstddef>
#include <cstdint>
#include <functional>
#include <string_view>
#include <vector>

namespace axon::io {

/**
 * @brief 线程池任务调度优先级（数值越小优先级越高）。
 */
enum class TaskPriority : std::uint8_t {
    kCritical = 0,  ///< 最高优先级（关键控制/安全任务）
    kHigh = 1,      ///< 高优先级
    kNormal = 2,    ///< 默认普通优先级
    kLow = 3,       ///< 低优先级（后台统计/落盘等）
};

/**
 * @brief 线程池初始化配置参数。
 */
struct ThreadPoolConfig {
    std::size_t worker_count{2U};               ///< 工作线程数（须大于 0）
    std::size_t max_queue_size{1024U};          ///< 待执行队列最大容量（背压阈值，须大于 0）
    std::string_view name_prefix{"axon_pool"};  ///< 工作线程名称前缀
};

/**
 * @brief 固定工作线程数、支持任务优先级与队列背压的线程池。
 *
 * @note 所有外部任务均在解锁后执行；析构前自动调用 `Stop(true)` 排空并汇合全部线程。
 */
class ThreadPool : private axon::core::NonMovable {
public:
    /// @brief 线程池任务回调类型。
    using Task = std::function<void()>;

    /// @brief 构造未启动的线程池对象。
    ThreadPool() noexcept = default;

    /// @brief 析构函数，自动排空剩余任务并汇合所有工作线程。
    ~ThreadPool() noexcept;

    /**
     * @brief 按指定配置启动线程池工作线程。
     *
     * @param config 线程数、队列上限与命名前缀配置。
     * @return 成功返回 `Result<void>::Ok()`；配置非法返回 `kInvalidArgument`，已启动返回 `kAlreadyExists`。
     */
    [[nodiscard]] axon::core::Result<void> Start(const ThreadPoolConfig& config) noexcept;

    /**
     * @brief 停止接收新任务并安全关闭所有工作线程（幂等）。
     *
     * @param drain_pending 为 `true` 时执行完队列中已提交的任务再退出；为 `false` 时立即丢弃未开始任务并退出。
     * @note 当线程池承载 `axon::comm` 等依赖任务执行释放池节点的异步派发任务时，必须使用 `Stop(true)`
     *       或 `RequestStopAsync()` 排空，禁止直接调用 `Stop(false)` 丢弃未执行任务。
     */
    void Stop(bool drain_pending = true) noexcept;

    /// @brief 非阻塞请求线程池停止并排空已入队任务（不汇合线程；供工作线程内安全触发停机）。
    void RequestStopAsync() noexcept;

    /**
     * @brief 查询当前调用线程是否正是本线程池的工作线程（无锁、线程安全）。
     *
     * @return 若当前线程为本线程池工作线程返回 `true`，否则返回 `false`。
     */
    [[nodiscard]] bool IsInWorkerThread() const noexcept;

    /**
     * @brief 向线程池提交一个带优先级的异步任务。
     *
     * @param task 待执行回调，不能为空。
     * @param priority 任务优先级，默认 `TaskPriority::kNormal`。
     * @return 成功返回 `Result<void>::Ok()`；未运行返回 `kUnavailable`，
     *         回调为空返回 `kInvalidArgument`，队列已满返回 `kBufferTooSmall`。
     */
    [[nodiscard]] axon::core::Result<void> Submit(
        Task task, TaskPriority priority = TaskPriority::kNormal) noexcept;

    /**
     * @brief 查询当前排队等待执行的任务数量。
     *
     * @return 待执行队列长度。
     */
    [[nodiscard]] std::size_t PendingCount() const noexcept;

    /**
     * @brief 查询线程池当前是否正在接收任务。
     *
     * @return 运行中返回 `true`，否则返回 `false`。
     */
    [[nodiscard]] bool IsRunning() const noexcept;

private:
    struct QueuedTask {
        TaskPriority priority{TaskPriority::kNormal};
        std::uint64_t sequence{0U};
        Task callback{};

        [[nodiscard]] bool operator<(const QueuedTask& other) const noexcept {
            // std::priority_queue 默认最大堆：优先级数值小的排在堆顶；同优先级序号小的先执行
            if (priority != other.priority) {
                return static_cast<std::uint8_t>(priority) >
                       static_cast<std::uint8_t>(other.priority);
            }
            return sequence > other.sequence;
        }
    };

    void WorkerLoop() noexcept;

    mutable axon::osal::Mutex mutex_{};
    axon::osal::ConditionVariable cv_{};
    axon::osal::ConditionVariable stop_done_cv_{};
    std::vector<axon::osal::Thread> workers_{};
    std::vector<QueuedTask> queue_{};
    std::size_t max_queue_size_{1024U};
    std::uint64_t next_sequence_{1U};
    bool running_{false};
    bool starting_{false};
    bool stopping_{false};
    bool stop_requested_{false};
    bool drain_on_stop_{true};
};

}  // namespace axon::io
