/**
 * @file application.h
 * @brief 定义 `axon::soa` 车载 SWC 应用生命周期托管容器 `Application`。
 *
 * @details **核心职责（Phase 3 Batch 4A）**：
 *          - 封装确定性五态 SWC 生命周期状态机（`kCreated -> kInitializing -> kRunning ->
 *            kStopping -> kStopped`），初始化失败自动回滚释放底层资源；
 *          - `Run()` 挂载 `axon::osal::InstallShutdownSignalHandler()` 并通过
 *            `axon::osal::WaitForShutdown()` 事件化阻塞等待 `SIGINT`/`SIGTERM` 或显式
 *            `RequestShutdown()`，空闲态 CPU 占用严格 0%（零轮询）；
 *          - 按严格反序执行确定性停机：`OnShutdown` 回调（由业务停止托管 Skeleton/Proxy）
 *            -> `ServiceFramework::Stop()`（`ServiceDiscovery` -> `CommRuntime`）。
 */

#pragma once

#include <axon/core/non_copyable.h>
#include <axon/core/result.h>
#include <axon/osal/sync.h>
#include <axon/soa/framework.h>
#include <axon/soa/types.h>

#include <atomic>
#include <cstdint>
#include <functional>

namespace axon::soa {

/**
 * @brief 车载 SWC 应用进程生命周期托管类（不可拷贝、不可移动）。
 *
 * @warning 严禁在 `ServiceFramework` 托管的 `EventLoop` / `ThreadPool` / 传输接收线程中直接
 *          调用 `Stop()` 或析构本对象；回调线程如需触发优雅退出请调用线程安全的
 *          `RequestShutdown()`。
 */
class Application : private axon::core::NonMovable {
public:
    /**
     * @brief SWC 应用运行期五态生命周期状态机枚举。
     */
    enum class State : std::uint8_t {
        kCreated = 0U,       ///< 已构造但尚未调用 `Start()` / `Run()`
        kInitializing = 1U,  ///< 正在启动 `ServiceFramework` 并执行 `InitHook`
        kRunning = 2U,       ///< 运行就绪态，业务服务正常对外提供服务
        kStopping = 3U,      ///< 正在执行 `ShutdownHook` 与框架反序停机
        kStopped = 4U,       ///< 已安全停机（终态）
    };

    /// @brief 应用初始化业务钩子签名（可在此创建并上线 `ServiceSkeleton` / `ServiceProxy`）。
    using InitHook = std::function<axon::core::Result<void>(ServiceFramework&)>;

    /// @brief 应用停机清理业务钩子签名（须在此释放或停止托管的 `ServiceSkeleton` / `ServiceProxy`）。
    using ShutdownHook = std::function<void(ServiceFramework&)>;

    /**
     * @brief 构造 SWC 应用实例（处于 `State::kCreated` 状态）。
     *
     * @param config SOA 框架总配置（含身份、通信运行时、发现治理与缺省线格式）。
     * @param on_initialize 可选初始化业务钩子（框架启动后同步执行，失败自动回滚）。
     * @param on_shutdown 可选停机清理业务钩子（在 `ServiceFramework::Stop()` 之前执行）。
     */
    explicit Application(SoaConfig config = {}, InitHook on_initialize = {},
                         ShutdownHook on_shutdown = {}) noexcept;

    /// @brief 析构函数，自动调用 `Stop()` 确保安全反序停机。
    ~Application() noexcept;

    /**
     * @brief 启动 `ServiceFramework` 并执行 `InitHook`（失败自动回滚至 `kStopped`）。
     *
     * @return 成功进入 `kRunning` 返回 `Result<void>::Ok()`；已运行返回 `kAlreadyExists`，
     *         非 `kCreated` 状态返回 `kUnavailable`，初始化钩子或框架启动失败透传其错误码。
     */
    [[nodiscard]] axon::core::Result<void> Start() noexcept;

    /**
     * @brief 启动应用（若尚未启动）、安装信号处理器并事件化阻塞等待退出，随后执行反序停机。
     *
     * @return 正常收到退出信号或 `RequestShutdown()` 并完成停机返回 `0`；
     *         启动失败或底层等待事件异常返回非零退出码（`1`）。
     * @note 内部直接阻塞于 `axon::osal::WaitForShutdown()`，空闲态 0% CPU 占用，严禁轮询。
     */
    [[nodiscard]] int Run() noexcept;

    /**
     * @brief 线程安全请求应用优雅退出，立即唤醒阻塞中的 `Run()`（可在业务/信号回调中调用）。
     */
    void RequestShutdown() noexcept;

    /**
     * @brief 显式执行反序确定性停机（幂等）：`ShutdownHook` -> `ServiceFramework::Stop()`。
     *
     * @return 停机完成返回 `Result<void>::Ok()`；在 `CommRuntime` 受管回调线程、`InitHook`
     *         或 `ShutdownHook` 内部自重入调用返回 `kInvalidArgument`（防死锁）。
     */
    [[nodiscard]] axon::core::Result<void> Stop() noexcept;

    /**
     * @brief 查询应用当前所处生命周期状态。
     *
     * @return 当前 `State` 枚举值。
     */
    [[nodiscard]] State GetState() const noexcept;

    /**
     * @brief 获取本应用托管的 `ServiceFramework` 引用。
     *
     * @return `ServiceFramework` 可变引用。
     */
    [[nodiscard]] ServiceFramework& Framework() noexcept { return framework_; }

private:
    SoaConfig config_{};
    InitHook on_initialize_{};
    ShutdownHook on_shutdown_{};

    mutable axon::osal::Mutex state_mutex_{};
    axon::osal::ConditionVariable state_cv_{};
    State state_{State::kCreated};
    bool start_failed_{false};
    bool run_active_{false};
    std::uint64_t init_thread_tid_{0U};
    std::uint64_t stop_thread_tid_{0U};
    std::uint64_t run_thread_tid_{0U};
    std::atomic<bool> shutdown_requested_{false};
    std::atomic<bool> triggered_osal_shutdown_{false};

    ServiceFramework framework_{};
};

}  // namespace axon::soa
