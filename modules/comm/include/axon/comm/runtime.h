/**
 * @file runtime.h
 * @brief 定义 `axon::comm` 统一通信运行时门面 `CommRuntime`。
 */

#pragma once

#include <axon/comm/monitor.h>
#include <axon/comm/pubsub.h>
#include <axon/comm/rpc.h>
#include <axon/comm/transport.h>
#include <axon/comm/types.h>
#include <axon/core/non_copyable.h>
#include <axon/core/result.h>
#include <axon/io/event_loop.h>
#include <axon/io/thread_pool.h>
#include <axon/osal/sync.h>

#include <atomic>
#include <cstdint>
#include <functional>
#include <memory>
#include <string_view>

namespace axon::comm {

namespace detail {

/**
 * @brief 跨端点共享的原子统计计数器（由 `CommRuntime` 创建并托管）。
 */
struct RuntimeMetricsStore {
    std::atomic<std::uint64_t> serialize_errors{0U};
    std::atomic<std::uint64_t> rpc_requests{0U};
    std::atomic<std::uint64_t> rpc_timeouts{0U};
    std::atomic<std::uint64_t> rpc_late_responses_dropped{0U};
    std::atomic<std::uint64_t> last_rpc_rtt_ns{0U};
};

}  // namespace detail

/**
 * @brief AxonRT 统一通信运行时门面，集中托管 IO 事件循环、线程池与可插拔 `ITransport` 后端。
 *
 * @note 所有通过 `CommRuntime` 创建的通信端点（`Publisher`/`Subscriber`/`RpcServer`/`RpcClient`/`CommMonitor`）
 *       必须在 `CommRuntime::Stop()` 或析构之前停止或销毁。
 */
class CommRuntime : private axon::core::NonMovable {
public:
    /// @brief 构造未启动的通信运行时。
    CommRuntime() noexcept;

    /// @brief 析构函数，自动按反序执行确定性停机。
    ~CommRuntime() noexcept;

    /**
     * @brief 按指定配置启动通信运行时（启动 EventLoop、可选 ThreadPool 与目标 Transport 后端）。
     *
     * @param config 运行时总配置。
     * @return 成功返回 `Result<void>::Ok()`；已运行返回 `kAlreadyExists`，后端未注册返回 `kNotFound`。
     */
    [[nodiscard]] axon::core::Result<void> Start(const CommConfig& config = {}) noexcept;

    /**
     * @brief 按确定性反序停止通信运行时：先停 Transport → 排空 EventLoop 与 ThreadPool（幂等）。
     */
    void Stop() noexcept;

    /// @brief 查询运行时是否处于运行状态。
    [[nodiscard]] bool IsRunning() const noexcept;

    /**
     * @brief 创建面向原始字节载荷的主题发布者。
     *
     * @param topic 目标主题名称（不能为空）。
     * @param qos 端点 QoS 与线格式配置。
     * @return 成功返回就绪的 `Publisher`；运行时未启动返回 `kUnavailable`。
     */
    [[nodiscard]] axon::core::Result<Publisher> CreatePublisher(
        std::string_view topic, const QosPolicy& qos = {}) noexcept;

    /**
     * @brief 创建面向原始字节载荷的主题订阅者。
     *
     * @param topic 目标主题名称（不能为空）。
     * @param callback 收包回调（不能为空）。
     * @param qos 端点 QoS 配置。
     * @return 成功返回就绪的 `Subscriber`；参数非法返回 `kInvalidArgument`。
     */
    [[nodiscard]] axon::core::Result<Subscriber> CreateSubscriber(
        std::string_view topic,
        MessageCallback callback,
        const QosPolicy& qos = {}) noexcept;

    /**
     * @brief 创建基于 `axon::serde` 的强类型发布者。
     *
     * @tparam T 支持 `axon::serde` 序列化的 C++ 类型。
     * @param topic 目标主题名称。
     * @param qos 端点 QoS 与线格式配置。
     * @return 成功返回 `TypedPublisher<T>`；失败返回对应错误码。
     */
    template <typename T>
    [[nodiscard]] axon::core::Result<TypedPublisher<T>> CreateTypedPublisher(
        std::string_view topic, const QosPolicy& qos = {}) noexcept {
        auto pub_res = CreatePublisher(topic, qos);
        if (!pub_res.HasValue()) {
            return axon::core::Result<TypedPublisher<T>>::Err(pub_res.Error());
        }
        return axon::core::Result<TypedPublisher<T>>::Ok(
            TypedPublisher<T>(std::move(pub_res.Value())));
    }

    /**
     * @brief 创建基于 `axon::serde` 的强类型订阅者。
     *
     * @tparam T 支持 `axon::serde` 反序列化的 C++ 类型（须可默认构造）。
     * @param topic 目标主题名称。
     * @param callback 强类型业务回调（不能为空）。
     * @param qos 端点 QoS 与线格式配置。
     * @param on_error 可选的反序列化失败回调。
     * @return 成功返回 `TypedSubscriber<T>`；失败返回对应错误码。
     */
    template <typename T>
    [[nodiscard]] axon::core::Result<TypedSubscriber<T>> CreateTypedSubscriber(
        std::string_view topic,
        std::function<void(const T&)> callback,
        const QosPolicy& qos = {},
        DeserializeErrorCallback on_error = {}) noexcept {
        if (!callback) {
            return axon::core::Result<TypedSubscriber<T>>::Err(
                MakeCommError(axon::core::StatusCode::kInvalidArgument));
        }

        const axon::serde::CodecConfig codec = qos.codec;
        auto metrics_ref = metrics_;
        MessageCallback adapter = [cb = std::move(callback),
                                   err_cb = std::move(on_error),
                                   codec,
                                   metrics_ref](const FrameView& frame) noexcept {
            T obj{};
            auto de = axon::serde::DeserializeFrom(frame.payload, obj, codec);
            if (!de.HasValue()) {
                if (metrics_ref != nullptr) {
                    metrics_ref->serialize_errors.fetch_add(1U, std::memory_order_relaxed);
                }
                if (err_cb) {
                    err_cb(de.Error());
                }
                return;
            }
            cb(obj);
        };

        auto sub_res = CreateSubscriber(topic, std::move(adapter), qos);
        if (!sub_res.HasValue()) {
            return axon::core::Result<TypedSubscriber<T>>::Err(sub_res.Error());
        }
        return axon::core::Result<TypedSubscriber<T>>::Ok(
            TypedSubscriber<T>(std::move(sub_res.Value())));
    }

    /**
     * @brief 创建指定服务的 RPC 服务端端点。
     *
     * @param service 服务逻辑名称（不能为空）。
     * @param qos 端点 QoS 配置。
     * @return 成功返回就绪的 `RpcServer`。
     */
    [[nodiscard]] axon::core::Result<RpcServer> CreateRpcServer(
        std::string_view service, const QosPolicy& qos = {}) noexcept;

    /**
     * @brief 创建 RPC 客户端端点。
     *
     * @param qos 端点 QoS 与线格式配置。
     * @return 成功返回就绪的 `RpcClient`。
     */
    [[nodiscard]] axon::core::Result<RpcClient> CreateRpcClient(
        const QosPolicy& qos = {}) noexcept;

    /**
     * @brief 创建绑定到当前运行时的周期链路指标监控器。
     *
     * @return 成功返回 `CommMonitor`；运行时未启动返回 `kUnavailable`。
     */
    [[nodiscard]] axon::core::Result<CommMonitor> CreateMonitor() noexcept;

    /**
     * @brief 聚合传输层与运行时端点指标，返回统一 `CommMetrics` 快照。
     *
     * @return `CommMetrics` 值拷贝快照。
     */
    [[nodiscard]] CommMetrics SnapshotMetrics() const noexcept;

    /// @brief 获取当前激活的传输后端类型。
    [[nodiscard]] TransportKind ActiveTransportKind() const noexcept;

private:
    mutable axon::osal::Mutex lifecycle_mutex_{};
    CommConfig config_{};
    axon::io::EventLoop event_loop_{};
    axon::io::ThreadPool thread_pool_{};
    bool pool_started_{false};
    std::unique_ptr<ITransport> transport_{};
    std::shared_ptr<detail::RuntimeMetricsStore> metrics_{};
    std::atomic<std::uint64_t> next_client_id_{1U};
    bool running_{false};
};

}  // namespace axon::comm
