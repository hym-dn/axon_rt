/**
 * @file framework.h
 * @brief 定义 `axon::soa` 同进程共享总装上下文 `ServiceFramework`。
 *
 * @details **核心职责（Phase 3 Batch 4A）**：
 *          - 托管同进程唯一的 `axon::comm::CommRuntime` 与 `axon::soa::ServiceDiscovery`，
 *            按“显式 `SoaConfig` > `AXON_*` 环境变量 > 默认值”三级优先级合并生效配置；
 *          - 作为上层 SWC 创建 `ServiceSkeleton` 与 `ServiceProxy` 的统一工厂，自动继承
 *            应用默认业务线格式（`default_codec`）、默认 RPC 超时（`default_rpc_timeout_ms`）
 *            与通信域传输名（`discovery.sd_transport_name`）；
 *          - 按严格反序执行确定性停机（等待在途工厂创建退出 -> 停 `ServiceDiscovery` ->
 *            停 `CommRuntime`），严禁在受管回调线程内停机或析构。
 */

#pragma once

#include <axon/comm/runtime.h>
#include <axon/core/non_copyable.h>
#include <axon/core/result.h>
#include <axon/osal/sync.h>
#include <axon/soa/access_control.h>
#include <axon/soa/proxy.h>
#include <axon/soa/service_discovery.h>
#include <axon/soa/skeleton.h>
#include <axon/soa/types.h>

#include <cstddef>
#include <cstdint>
#include <memory>

namespace axon::soa {

/**
 * @brief SOA 同进程共享总装框架（不可拷贝、不可移动，统一托管通信运行时与服务发现引擎）。
 *
 * @warning 调用方须确保通过本框架创建的全部 `ServiceSkeleton` 与 `ServiceProxy` 在
 *          `ServiceFramework` 析构前完成 `Stop()` 或析构，且严禁在受管回调线程内调用 `Stop()`
 *          或直接析构本对象。
 */
class ServiceFramework : private axon::core::NonMovable {
public:
    /// @brief 构造未启动的 SOA 框架实例。
    ServiceFramework() noexcept;

    /// @brief 析构函数，自动调用 `Stop()` 执行反序确定性停机。
    ~ServiceFramework() noexcept;

    /**
     * @brief 合并环境变量并启动底层 `CommRuntime` 与 `ServiceDiscovery`（失败自动回滚）。
     *
     * @param config SOA 框架总配置（显式字段优先于 `AXON_APP_NAME`、
     *               `AXON_SOA_OFFER_INTERVAL_MS`、`AXON_SOA_OFFER_TTL_MS` 环境变量）。
     * @return 成功返回 `Result<void>::Ok()`；已运行返回 `kAlreadyExists`，
     *         配置非法返回 `kInvalidArgument`，正在启动或停机返回 `kUnavailable`，
     *         底层运行时或服务发现启动失败透传对应 `ErrorCode`。
     */
    [[nodiscard]] axon::core::Result<void> Start(const SoaConfig& config = {}) noexcept;

    /**
     * @brief 按反序停止 SOA 框架（幂等）：等待在途创建结束 -> 停 `ServiceDiscovery` ->
     *        停 `CommRuntime`。
     */
    void Stop() noexcept;

    /**
     * @brief 查询框架当前是否处于正常运行态。
     *
     * @return 正常运行返回 `true`，未启动或已停机返回 `false`。
     */
    [[nodiscard]] bool IsRunning() const noexcept;

    /**
     * @brief 使用框架缺省选项创建服务提供端骨架 `ServiceSkeleton`。
     *
     * @param id 目标服务具体身份四元组（`instance_id` 须 `1..0xFFFE`，`major >= 1`）。
     * @param access_controller 可选的方法级访问控制插件（强引用托管，可为空）。
     * @return 成功返回就绪的 `ServiceSkeleton`；框架未运行返回 `kUnavailable`，
     *         默认 `kThreadPool` 派发但 `comm.io.worker_threads == 0` 或参数非法返回
     *         `kInvalidArgument`。
     * @note 自动继承 `SoaConfig::default_codec` 与 `DiscoveryConfig::sd_transport_name`。
     */
    [[nodiscard]] axon::core::Result<ServiceSkeleton> CreateSkeleton(
        const ServiceInstanceId& id,
        std::shared_ptr<IServiceAccessController> access_controller = nullptr) noexcept;

    /**
     * @brief 使用显式选项创建服务提供端骨架 `ServiceSkeleton`。
     *
     * @param id 目标服务具体身份四元组（`instance_id` 须 `1..0xFFFE`，`major >= 1`）。
     * @param access_controller 可选的方法级访问控制插件（强引用托管，可为空）。
     * @param options 显式骨架选项（`rpc_qos.transport_name` 为空时自动继承 SD 传输域；
     *                `handler_dispatch_mode == kThreadPool` 要求 `worker_threads >= 1`）。
     * @return 成功返回就绪的 `ServiceSkeleton`；框架未运行返回 `kUnavailable`，
     *         配置或身份非法返回 `kInvalidArgument`，内存不足返回 `kInternalError`。
     */
    [[nodiscard]] axon::core::Result<ServiceSkeleton> CreateSkeleton(
        const ServiceInstanceId& id, std::shared_ptr<IServiceAccessController> access_controller,
        const SkeletonOptions& options) noexcept;

    /**
     * @brief 使用框架缺省选项创建服务消费端代理 `ServiceProxy`。
     *
     * @param id 目标具体服务身份（`minor` 为期望的最低兼容次版本）。
     * @return 成功返回就绪的 `ServiceProxy`；框架未运行返回 `kUnavailable`，
     *         身份非法返回 `kInvalidArgument`。
     * @note 自动继承 `SoaConfig::default_codec`、`SoaConfig::default_rpc_timeout_ms` 与
     *       `DiscoveryConfig::sd_transport_name`。
     */
    [[nodiscard]] axon::core::Result<ServiceProxy> CreateProxy(
        const ServiceInstanceId& id) noexcept;

    /**
     * @brief 使用显式 RPC QoS 创建服务消费端代理 `ServiceProxy`。
     *
     * @param id 目标具体服务身份（`minor` 为期望的最低兼容次版本）。
     * @param rpc_qos 显式 RPC 端点 QoS（`transport_name` 为空时继承 SD 传输域；默认超时继承
     *                `SoaConfig::default_rpc_timeout_ms`）。
     * @return 成功返回就绪的 `ServiceProxy`；框架未运行返回 `kUnavailable`，
     *         参数非法返回 `kInvalidArgument`，内存不足返回 `kInternalError`。
     */
    [[nodiscard]] axon::core::Result<ServiceProxy> CreateProxy(
        const ServiceInstanceId& id, const axon::comm::QosPolicy& rpc_qos) noexcept;

    /**
     * @brief 获取本框架托管的去中心化服务发现引擎引用。
     *
     * @return `ServiceDiscovery` 可变引用。
     */
    [[nodiscard]] ServiceDiscovery& Discovery() noexcept { return discovery_; }

    /**
     * @brief 获取本框架托管的底层统一通信运行时引用。
     *
     * @return `axon::comm::CommRuntime` 可变引用。
     */
    [[nodiscard]] axon::comm::CommRuntime& Runtime() noexcept { return runtime_; }

    /**
     * @brief 线程安全获取当前生效的应用身份标识值拷贝（含 `AXON_APP_NAME` 合并结果）。
     *
     * @return 当前生效的 `AppIdentity` 值快照（消除与并发 `Start()`/`Stop()` 的数据竞争）。
     */
    [[nodiscard]] AppIdentity Identity() const noexcept;

    /**
     * @brief 线程安全获取环境变量合并与 TTL 夹紧后的生效 SOA 总配置快照。
     *
     * @return 成功返回生效 `SoaConfig` 值拷贝；内存分配失败返回 `kInternalError`。
     */
    [[nodiscard]] axon::core::Result<SoaConfig> EffectiveConfig() const noexcept;

private:
    enum class LifecycleState : std::uint8_t {
        kStopped = 0U,
        kStarting = 1U,
        kRunning = 2U,
        kStopping = 3U,
    };

    mutable axon::osal::Mutex lifecycle_mutex_{};
    axon::osal::ConditionVariable state_cv_{};
    LifecycleState state_{LifecycleState::kStopped};
    std::size_t active_factory_ops_{0U};

    SoaConfig effective_config_{};
    axon::comm::CommRuntime runtime_{};
    ServiceDiscovery discovery_{};
};

}  // namespace axon::soa
