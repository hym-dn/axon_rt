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
#include <string>
#include <string_view>
#include <unordered_map>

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

struct RuntimeSnapshotHub;

}  // namespace detail

/**
 * @brief AxonRT 统一通信运行时门面，集中托管 IO 事件循环、线程池与多个可插拔 `ITransport` 后端。
 *
 * @note 所有端点通过 `std::weak_ptr` 绑定底层传输与事件循环；即使端点生命周期长于 `CommRuntime`，
 *       停机后调用端点接口也仅安全返回 `kUnavailable`，不会产生悬垂指针解引用。
 */
class CommRuntime : private axon::core::NonMovable {
public:
    /// @brief 默认传输后端逻辑名称常量。
    static constexpr std::string_view kDefaultTransportName = "default";

    /// @brief 构造未启动的通信运行时。
    CommRuntime() noexcept;

    /**
     * @brief 析构函数，自动按反序执行确定性停机。
     * @warning 允许在受管回调线程（EventLoop / ThreadPool / Transport rx）内调用 `Stop()` 触发非阻塞停机，
     *          但**严禁**在受管回调线程内直接析构 `CommRuntime` 实例本身；对象析构必须在外部线程完成。
     */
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

    /**
     * @brief 查询运行时是否处于运行状态。
     *
     * @return 运行中返回 `true`，未启动或已停机返回 `false`。
     */
    [[nodiscard]] bool IsRunning() const noexcept;

    /**
     * @brief 在运行期动态挂载一个命名传输后端并立即启动（支持同进程多后端共存）。
     *
     * @param entry 完整的命名传输条目配置（支持 `kInProc` / `kIceoryx` 等后端参数）。
     * @return 成功返回 `Result<void>::Ok()`；重名返回 `kAlreadyExists`，未运行返回
     *         `kUnavailable`，入参非法返回 `kInvalidArgument`，内存不足返回 `kInternalError`。
     */
    [[nodiscard]] axon::core::Result<void> AddTransport(
        const TransportEntryConfig& entry) noexcept;

    /**
     * @brief 在运行期动态挂载一个命名传输后端并立即启动（支持同进程多后端共存）。
     *
     * @param name 传输实例逻辑名（不能为空，且不能与已有名称重复）。
     * @param kind 目标传输后端类型（如 `TransportKind::kInProc` / `TransportKind::kIceoryx`）。
     * @param mode 传输工作模式（默认 `kGeneral`）。
     * @return 成功返回 `Result<void>::Ok()`；重名返回 `kAlreadyExists`，未运行返回
     *         `kUnavailable`，入参非法返回 `kInvalidArgument`，内存不足返回 `kInternalError`。
     */
    [[nodiscard]] axon::core::Result<void> AddTransport(
        std::string_view name,
        TransportKind kind,
        TransportMode mode = TransportMode::kGeneral) noexcept;

    /**
     * @brief 为指定命名传输后端设置链路状态变更监听器。
     *
     * @param name 传输实例逻辑名（空串表示默认后端 `"default"`）。
     * @param listener 状态变更回调。
     * @return 成功返回 `Result<void>::Ok()`；未找到返回 `kNotFound`。
     */
    [[nodiscard]] axon::core::Result<void> SetTransportStateListener(
        std::string_view name, TransportStateCallback listener) noexcept;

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
        MessageCallback adapter{};
        try {
            adapter = [cb = std::move(callback), err_cb = std::move(on_error), codec,
                       metrics_ref](const FrameView& frame) noexcept {
                if (frame.e2e_status != E2ECheckStatus::kOk &&
                    frame.e2e_status != E2ECheckStatus::kInitial) {
                    if (metrics_ref != nullptr) {
                        metrics_ref->serialize_errors.fetch_add(1U, std::memory_order_relaxed);
                    }
                    if (err_cb) {
                        try {
                            err_cb(MakeCommError(axon::core::StatusCode::kSerializationFailed));
                        } catch (...) {
                            // 隔离用户错误回调异常
                        }
                    }
                    return;
                }
                T obj{};
                auto de = axon::serde::DeserializeFrom(frame.payload, obj, codec);
                if (!de.HasValue()) {
                    if (metrics_ref != nullptr) {
                        metrics_ref->serialize_errors.fetch_add(1U, std::memory_order_relaxed);
                    }
                    if (err_cb) {
                        try {
                            err_cb(de.Error());
                        } catch (...) {
                            // 隔离用户错误回调异常
                        }
                    }
                    return;
                }
                try {
                    cb(obj);
                } catch (...) {
                    // 隔离用户业务回调异常，防止 noexcept 边界触发 std::terminate
                }
            };
        } catch (const std::bad_alloc&) {
            return axon::core::Result<TypedSubscriber<T>>::Err(
                MakeCommError(axon::core::StatusCode::kInternalError));
        }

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
     * @brief 聚合所有已挂载传输后端与运行时端点指标，返回全局 `CommMetrics` 快照。
     *
     * @return `CommMetrics` 值拷贝快照。
     */
    [[nodiscard]] CommMetrics SnapshotMetrics() const noexcept;

    /**
     * @brief 获取指定命名传输后端的独立统计指标快照。
     *
     * @param name 传输实例逻辑名（空串表示 `"default"`）。
     * @return 成功返回该后端的 `CommMetrics`；未找到返回 `kNotFound`。
     */
    [[nodiscard]] axon::core::Result<CommMetrics> SnapshotTransportMetrics(
        std::string_view name) const noexcept;

    /**
     * @brief 获取默认传输后端类型。
     *
     * @return 默认传输后端的 `TransportKind` 枚举值。
     */
    [[nodiscard]] TransportKind ActiveTransportKind() const noexcept;

    /**
     * @brief 获取本运行时托管的 `EventLoop` 弱引用（供上层模块复用单线程事件循环与定时器）。
     *
     * @return 运行中返回指向托管 `EventLoop` 的 `std::weak_ptr`；未启动或停机后返回过期弱引用。
     */
    [[nodiscard]] std::weak_ptr<axon::io::EventLoop> EventLoop() const noexcept;

    /**
     * @brief 查询当前调用线程是否属于本 `CommRuntime` 托管的任意回调/调度线程。
     *
     * @return 若当前线程为托管 `EventLoop`、`ThreadPool` 工作线程或任意已挂载传输后端的接收线程
     *         （含停机排空期），返回 `true`；外部线程返回 `false`。
     * @note 线程安全，供上层同步阻塞 API（如 SOA 同步 `Call`/`WaitForAvailable`）全面防自死锁。
     */
    [[nodiscard]] bool IsOnManagedThread() const noexcept;

private:
    [[nodiscard]] std::shared_ptr<ITransport> ResolveTransportLocked(
        std::string_view transport_name) const noexcept;
    [[nodiscard]] bool IsOnManagedThreadLocked() const noexcept;
    void PerformFullStopAndUnlock(axon::osal::UniqueLock& lock) noexcept;

    mutable axon::osal::Mutex lifecycle_mutex_{};
    axon::osal::ConditionVariable stop_cv_{};
    CommConfig config_{};
    std::shared_ptr<axon::io::EventLoop> event_loop_{};
    std::shared_ptr<axon::io::ThreadPool> thread_pool_{};
    bool pool_started_{false};
    std::unordered_map<std::string, std::shared_ptr<ITransport>> transports_{};
    std::shared_ptr<detail::RuntimeMetricsStore> metrics_{};
    std::shared_ptr<detail::RuntimeSnapshotHub> snapshot_hub_{};
    bool running_{false};
    bool stopping_{false};
    // 外部 Stop() 正在排空期间的只读观察指针（仅在 lifecycle_mutex_ 下读写，所有受管线程汇合后即置空）
    const axon::io::EventLoop* stopping_loop_{nullptr};
    const axon::io::ThreadPool* stopping_pool_{nullptr};
    const std::unordered_map<std::string, std::shared_ptr<ITransport>>* stopping_transports_{
        nullptr};
};

}  // namespace axon::comm
