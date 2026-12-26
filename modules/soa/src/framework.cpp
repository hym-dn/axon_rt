/**
 * @file framework.cpp
 * @brief `axon::soa::ServiceFramework` 同进程共享总装上下文实现（Batch 4A）。
 */

#include <axon/soa/framework.h>

#include <axon/core/assert.h>
#include <axon/osal/env.h>

#include "validation.h"

#include <cstddef>
#include <cstdint>
#include <limits>
#include <new>
#include <string>
#include <string_view>

namespace axon::soa {

namespace {

/// @brief `SoaConfig` 默认应用名（用于识别调用方是否未显式覆写）。
constexpr std::string_view kDefaultAppName = "axon_app";

/// @brief `CommConfig` 默认节点名（用于同步默认应用名）。
constexpr std::string_view kDefaultNodeName = "axon_node";

/// @brief `DiscoveryConfig` 默认周期 Offer 间隔（毫秒）。
constexpr std::uint32_t kDefaultOfferIntervalMs = 500U;

/// @brief `DiscoveryConfig` 默认租约 TTL（毫秒）。
constexpr std::uint32_t kDefaultOfferTtlMs = 2000U;

/**
 * @brief 校验业务线格式枚举值是否落入已知支持的协议范围。
 *
 * @param fmt 待校验的 `axon::serde::WireFormat` 枚举值。
 * @return 枚举值合法返回 `true`，否则返回 `false`。
 */
[[nodiscard]] bool IsValidWireFormat(axon::serde::WireFormat fmt) noexcept {
    return static_cast<std::uint8_t>(fmt) <=
           static_cast<std::uint8_t>(axon::serde::WireFormat::kSomeIpTlv);
}

/**
 * @brief 将传输后端名称归一化（将默认传输别名折叠为空字符串视图，便于域一致性比较）。
 *
 * @param name 原始传输后端名称视图。
 * @return 若等于默认传输名返回空视图，否则原样返回 `name`。
 */
[[nodiscard]] std::string_view NormalizeTransportName(std::string_view name) noexcept {
    return (name == axon::comm::CommRuntime::kDefaultTransportName) ? std::string_view{} : name;
}

/**
 * @brief 严格解析无符号 32 位十进制整数（不允许前导/尾随空白、正负号或溢出）。
 *
 * @param text 待解析的十进制数字字符串视图。
 * @param out 解析成功时写入结果的 32 位无符号整型引用。
 * @return 全部字符合法且未溢出返回 `true`，否则返回 `false`。
 */
[[nodiscard]] bool ParseStrictUint32(std::string_view text, std::uint32_t& out) noexcept {
    if (text.empty()) {
        return false;
    }
    std::uint64_t acc = 0U;
    constexpr std::uint64_t kMaxU32 = (std::numeric_limits<std::uint32_t>::max)();
    for (const char ch : text) {
        if (ch < '0' || ch > '9') {
            return false;
        }
        acc = (acc * 10U) + static_cast<std::uint64_t>(ch - '0');
        if (acc > kMaxU32) {
            return false;
        }
    }
    out = static_cast<std::uint32_t>(acc);
    return true;
}

/**
 * @brief 按“显式配置 > 环境变量（`AXON_*`）> 代码默认值”优先级合并 SOA 配置。
 *
 * @param user_config 调用方传入的初始 SOA 配置。
 * @return 成功返回合并后的 `SoaConfig`；内存分配失败返回 `kInternalError`。
 */
[[nodiscard]] axon::core::Result<SoaConfig> MergeConfigWithEnv(
    const SoaConfig& user_config) noexcept {
    SoaConfig merged{};
#if defined(__cpp_exceptions)
    try {
#endif
        merged = user_config;

        if (merged.identity.app_name == kDefaultAppName) {
            const auto env_app = axon::osal::GetEnv("AXON_APP_NAME");
            if (env_app.HasValue() && !env_app.Value().empty() &&
                env_app.Value().size() <= detail::kMaxIdentifierLen) {
                merged.identity.app_name = env_app.Value();
            }
        }

        if (merged.discovery.offer_interval_ms == kDefaultOfferIntervalMs) {
            const auto env_interval = axon::osal::GetEnv("AXON_SOA_OFFER_INTERVAL_MS");
            std::uint32_t parsed = 0U;
            if (env_interval.HasValue() && ParseStrictUint32(env_interval.Value(), parsed) &&
                parsed >= detail::kMinOfferIntervalMs && parsed <= detail::kMaxOfferIntervalMs) {
                merged.discovery.offer_interval_ms = parsed;
            }
        }

        if (merged.discovery.offer_ttl_ms == kDefaultOfferTtlMs) {
            const auto env_ttl = axon::osal::GetEnv("AXON_SOA_OFFER_TTL_MS");
            std::uint32_t parsed = 0U;
            if (env_ttl.HasValue() && ParseStrictUint32(env_ttl.Value(), parsed) && parsed >= 1U) {
                merged.discovery.offer_ttl_ms = parsed;
            }
        }

        if (merged.comm.node_name == kDefaultNodeName &&
            merged.identity.app_name != kDefaultAppName && !merged.identity.app_name.empty()) {
            merged.comm.node_name = merged.identity.app_name;
        }
#if defined(__cpp_exceptions)
    } catch (const std::bad_alloc&) {
        return axon::core::Result<SoaConfig>::Err(
            MakeSoaError(axon::core::StatusCode::kInternalError));
    }
#endif
    return axon::core::Result<SoaConfig>::Ok(std::move(merged));
}

/**
 * @brief 校验合并后的 `SoaConfig` 各项字段（应用名、RPC 超时、线格式与发现配置）是否合法。
 *
 * @param cfg 待校验的 SOA 总配置。
 * @return 全部字段合法返回 `true`，否则返回 `false`。
 */
[[nodiscard]] bool IsValidSoaConfig(const SoaConfig& cfg) noexcept {
    if (cfg.identity.app_name.empty() || cfg.identity.app_name.size() > detail::kMaxIdentifierLen) {
        return false;
    }
    if (cfg.default_rpc_timeout_ms == 0U || !IsValidWireFormat(cfg.default_codec.format)) {
        return false;
    }
    return detail::IsValidDiscoveryConfig(cfg.discovery);
}

}  // namespace

ServiceFramework::ServiceFramework() noexcept = default;

ServiceFramework::~ServiceFramework() noexcept {
    Stop();
}

axon::core::Result<void> ServiceFramework::Start(const SoaConfig& config) noexcept {
    auto merged_res = MergeConfigWithEnv(config);
    if (!merged_res.HasValue()) {
        return axon::core::Result<void>::Err(merged_res.Error());
    }
    SoaConfig merged = std::move(merged_res.Value());
    if (!IsValidSoaConfig(merged)) {
        return axon::core::Result<void>::Err(
            MakeSoaError(axon::core::StatusCode::kInvalidArgument));
    }
    // 同步夹紧生效 TTL 至 >= 3 * offer_interval_ms，确保 EffectiveConfig() 与 SD 实际租约一致
    merged.discovery.offer_ttl_ms = detail::ComputeEffectiveTtlMs(
        merged.discovery.offer_ttl_ms, merged.discovery.offer_interval_ms);

    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(lifecycle_mutex_);
        if (state_ == LifecycleState::kRunning) {
            return axon::core::Result<void>::Err(
                MakeSoaError(axon::core::StatusCode::kAlreadyExists));
        }
        if (state_ != LifecycleState::kStopped) {
            return axon::core::Result<void>::Err(
                MakeSoaError(axon::core::StatusCode::kUnavailable));
        }
        state_ = LifecycleState::kStarting;
    }

    const auto comm_res = runtime_.Start(merged.comm);
    if (!comm_res.HasValue()) {
        {
            axon::osal::LockGuard<axon::osal::Mutex> guard(lifecycle_mutex_);
            state_ = LifecycleState::kStopped;
        }
        state_cv_.NotifyAll();
        return comm_res;
    }

    const auto sd_res = discovery_.Start(runtime_, merged.discovery);
    if (!sd_res.HasValue()) {
        runtime_.Stop();
        {
            axon::osal::LockGuard<axon::osal::Mutex> guard(lifecycle_mutex_);
            state_ = LifecycleState::kStopped;
        }
        state_cv_.NotifyAll();
        return sd_res;
    }

    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(lifecycle_mutex_);
        effective_config_ = std::move(merged);
        state_ = LifecycleState::kRunning;
    }
    state_cv_.NotifyAll();
    return axon::core::Result<void>::Ok();
}

void ServiceFramework::Stop() noexcept {
    AXON_ASSERT(!runtime_.IsOnManagedThread());

    {
        axon::osal::UniqueLock lock(lifecycle_mutex_);
        state_cv_.Wait(lock, [this]() noexcept { return state_ != LifecycleState::kStarting; });
        if (state_ == LifecycleState::kStopped) {
            return;
        }
        if (state_ == LifecycleState::kStopping) {
            state_cv_.Wait(lock, [this]() noexcept { return state_ == LifecycleState::kStopped; });
            return;
        }
        // 先切至 kStopping 立即阻断后续 CreateSkeleton/CreateProxy，再等待在途工厂归零（P1-3）
        state_ = LifecycleState::kStopping;
        state_cv_.Wait(lock, [this]() noexcept { return active_factory_ops_ == 0U; });
    }

    // 反序确定性停机：先停服务发现引擎（停定时器/广下线/排空发现回调），再停底层通信运行时
    discovery_.Stop();
    runtime_.Stop();

    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(lifecycle_mutex_);
        state_ = LifecycleState::kStopped;
    }
    state_cv_.NotifyAll();
}

bool ServiceFramework::IsRunning() const noexcept {
    axon::osal::LockGuard<axon::osal::Mutex> guard(lifecycle_mutex_);
    return state_ == LifecycleState::kRunning;
}

AppIdentity ServiceFramework::Identity() const noexcept {
    axon::osal::LockGuard<axon::osal::Mutex> guard(lifecycle_mutex_);
#if defined(__cpp_exceptions)
    try {
#endif
        return effective_config_.identity;
#if defined(__cpp_exceptions)
    } catch (const std::bad_alloc&) {
        return AppIdentity{effective_config_.identity.app_id, {}};
    }
#endif
}

axon::core::Result<SoaConfig> ServiceFramework::EffectiveConfig() const noexcept {
    axon::osal::LockGuard<axon::osal::Mutex> guard(lifecycle_mutex_);
#if defined(__cpp_exceptions)
    try {
#endif
        return axon::core::Result<SoaConfig>::Ok(effective_config_);
#if defined(__cpp_exceptions)
    } catch (const std::bad_alloc&) {
        return axon::core::Result<SoaConfig>::Err(
            MakeSoaError(axon::core::StatusCode::kInternalError));
    }
#endif
}

axon::core::Result<ServiceSkeleton> ServiceFramework::CreateSkeleton(
    const ServiceInstanceId& id,
    std::shared_ptr<IServiceAccessController> access_controller) noexcept {
    SkeletonOptions default_options{};
    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(lifecycle_mutex_);
        if (state_ != LifecycleState::kRunning) {
            return axon::core::Result<ServiceSkeleton>::Err(
                MakeSoaError(axon::core::StatusCode::kUnavailable));
        }
#if defined(__cpp_exceptions)
        try {
#endif
            default_options.rpc_qos.codec = effective_config_.default_codec;
            default_options.rpc_qos.transport_name = effective_config_.discovery.sd_transport_name;
#if defined(__cpp_exceptions)
        } catch (const std::bad_alloc&) {
            return axon::core::Result<ServiceSkeleton>::Err(
                MakeSoaError(axon::core::StatusCode::kInternalError));
        }
#endif
    }
    return CreateSkeleton(id, std::move(access_controller), default_options);
}

axon::core::Result<ServiceSkeleton> ServiceFramework::CreateSkeleton(
    const ServiceInstanceId& id, std::shared_ptr<IServiceAccessController> access_controller,
    const SkeletonOptions& options) noexcept {
    SkeletonOptions eff_options{};
    std::size_t worker_threads = 0U;
    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(lifecycle_mutex_);
        if (state_ != LifecycleState::kRunning) {
            return axon::core::Result<ServiceSkeleton>::Err(
                MakeSoaError(axon::core::StatusCode::kUnavailable));
        }
        worker_threads = effective_config_.comm.io.worker_threads;
#if defined(__cpp_exceptions)
        try {
#endif
            eff_options = options;
            if (eff_options.rpc_qos.transport_name.empty()) {
                eff_options.rpc_qos.transport_name = effective_config_.discovery.sd_transport_name;
            } else if (NormalizeTransportName(eff_options.rpc_qos.transport_name) !=
                       NormalizeTransportName(effective_config_.discovery.sd_transport_name)) {
                return axon::core::Result<ServiceSkeleton>::Err(
                    MakeSoaError(axon::core::StatusCode::kInvalidArgument));
            }
#if defined(__cpp_exceptions)
        } catch (const std::bad_alloc&) {
            return axon::core::Result<ServiceSkeleton>::Err(
                MakeSoaError(axon::core::StatusCode::kInternalError));
        }
#endif
        if (eff_options.handler_dispatch_mode == axon::comm::DispatchMode::kThreadPool &&
            worker_threads == 0U) {
            return axon::core::Result<ServiceSkeleton>::Err(
                MakeSoaError(axon::core::StatusCode::kInvalidArgument));
        }
        ++active_factory_ops_;
    }

    auto res = ServiceSkeleton::Create(runtime_, discovery_, id, std::move(access_controller),
                                       eff_options);
    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(lifecycle_mutex_);
        AXON_ASSERT(active_factory_ops_ > 0U);
        --active_factory_ops_;
    }
    state_cv_.NotifyAll();
    return res;
}

axon::core::Result<ServiceProxy> ServiceFramework::CreateProxy(
    const ServiceInstanceId& id) noexcept {
    axon::comm::QosPolicy default_qos{};
    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(lifecycle_mutex_);
        if (state_ != LifecycleState::kRunning) {
            return axon::core::Result<ServiceProxy>::Err(
                MakeSoaError(axon::core::StatusCode::kUnavailable));
        }
#if defined(__cpp_exceptions)
        try {
#endif
            default_qos.codec = effective_config_.default_codec;
            default_qos.transport_name = effective_config_.discovery.sd_transport_name;
#if defined(__cpp_exceptions)
        } catch (const std::bad_alloc&) {
            return axon::core::Result<ServiceProxy>::Err(
                MakeSoaError(axon::core::StatusCode::kInternalError));
        }
#endif
    }
    return CreateProxy(id, default_qos);
}

axon::core::Result<ServiceProxy> ServiceFramework::CreateProxy(
    const ServiceInstanceId& id, const axon::comm::QosPolicy& rpc_qos) noexcept {
    ProxyOptions proxy_options{};
    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(lifecycle_mutex_);
        if (state_ != LifecycleState::kRunning) {
            return axon::core::Result<ServiceProxy>::Err(
                MakeSoaError(axon::core::StatusCode::kUnavailable));
        }
#if defined(__cpp_exceptions)
        try {
#endif
            proxy_options.rpc_qos = rpc_qos;
            if (proxy_options.rpc_qos.transport_name.empty()) {
                proxy_options.rpc_qos.transport_name =
                    effective_config_.discovery.sd_transport_name;
            } else if (NormalizeTransportName(proxy_options.rpc_qos.transport_name) !=
                       NormalizeTransportName(effective_config_.discovery.sd_transport_name)) {
                return axon::core::Result<ServiceProxy>::Err(
                    MakeSoaError(axon::core::StatusCode::kInvalidArgument));
            }
            proxy_options.default_rpc_timeout_ms = effective_config_.default_rpc_timeout_ms;
#if defined(__cpp_exceptions)
        } catch (const std::bad_alloc&) {
            return axon::core::Result<ServiceProxy>::Err(
                MakeSoaError(axon::core::StatusCode::kInternalError));
        }
#endif
        ++active_factory_ops_;
    }

    auto res = ServiceProxy::Create(runtime_, discovery_, id, proxy_options);
    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(lifecycle_mutex_);
        AXON_ASSERT(active_factory_ops_ > 0U);
        --active_factory_ops_;
    }
    state_cv_.NotifyAll();
    return res;
}

}  // namespace axon::soa
