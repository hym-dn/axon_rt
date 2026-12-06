/**
 * @file transport.h
 * @brief 定义可插拔传输层接口 `ITransport`、工厂接口 `ITransportFactory` 与后端注册表。
 */

#pragma once

#include <axon/comm/frame.h>
#include <axon/comm/types.h>
#include <axon/core/non_copyable.h>
#include <axon/core/result.h>
#include <axon/core/span.h>

#include <cstdint>
#include <functional>
#include <memory>
#include <string_view>

namespace axon::io {
class EventLoop;
class ThreadPool;
}  // namespace axon::io

namespace axon::comm {

/// @brief 传输层订阅注册句柄类型（0 表示无效句柄）。
using SubscriptionToken = std::uint64_t;

/// @brief 无效订阅句柄常量。
inline constexpr SubscriptionToken kInvalidToken = 0U;

/// @brief 传输层帧接收回调签名。
using FrameHandler = std::function<void(const FrameView& frame)>;

/**
 * @brief 传输层统一插件抽象接口。
 *
 * @note 所有内置后端（`InProc` / `SHM` / `TCP`）与可选三方插件（`ZeroMQ` / `SOME/IP` / `FDBus` / `DDS` / `Iceoryx`）
 *       均实现本接口，保证上层业务代码与具体传输协议完全解耦。
 */
class ITransport : private axon::core::NonMovable {
public:
    /// @brief 虚析构函数。
    virtual ~ITransport() noexcept = default;

    /**
     * @brief 获取当前传输后端类型。
     *
     * @return 对应的 `TransportKind` 枚举值。
     */
    [[nodiscard]] virtual TransportKind Kind() const noexcept = 0;

    /**
     * @brief 获取当前传输工作模式（`kGeneral` 或 `kDirect`）。
     *
     * @return 对应的 `TransportMode` 枚举值。
     */
    [[nodiscard]] virtual TransportMode Mode() const noexcept = 0;

    /**
     * @brief 启动传输后端（分配通道资源、启动接收线程等）。
     *
     * @return 成功返回 `Result<void>::Ok()`；已运行返回 `kAlreadyExists`，启动失败返回对应错误码。
     */
    [[nodiscard]] virtual axon::core::Result<void> Start() noexcept = 0;

    /**
     * @brief 停止传输后端并排空/汇合所有后台线程（幂等）。
     */
    virtual void Stop() noexcept = 0;

    /**
     * @brief 查询传输后端是否处于运行状态。
     *
     * @return 运行中返回 `true`，否则返回 `false`。
     */
    [[nodiscard]] virtual bool IsRunning() const noexcept = 0;

    /**
     * @brief 向指定主题发布一帧通信数据。
     *
     * @param topic 目标主题名称，不能为空。
     * @param header 通信帧头元数据。
     * @param payload 只读载荷字节视图。
     * @return 成功返回 `Result<void>::Ok()`；未运行返回 `kUnavailable`，入参非法返回 `kInvalidArgument`。
     * @note 线程安全；严禁在持锁状态下调用外部订阅回调。
     */
    [[nodiscard]] virtual axon::core::Result<void> Publish(
        std::string_view topic,
        const FrameHeader& header,
        axon::core::ConstByteSpan payload) noexcept = 0;

    /**
     * @brief 订阅指定主题，返回唯一退订句柄。
     *
     * @param topic 目标主题名称，不能为空。
     * @param handler 收包回调函数，不能为空。
     * @param dispatch_mode 该订阅者期望的回调派发模式。
     * @return 成功返回非零 `SubscriptionToken`；失败返回 `ErrorDomain::kComm` 错误码。
     */
    [[nodiscard]] virtual axon::core::Result<SubscriptionToken> Subscribe(
        std::string_view topic,
        FrameHandler handler,
        DispatchMode dispatch_mode = DispatchMode::kEventLoop) noexcept = 0;

    /**
     * @brief 退订指定句柄，并同步等待该订阅者的在途回调完成（满足闭嘴原则）。
     *
     * @param token 订阅时返回的句柄。
     * @return 成功返回 `Result<void>::Ok()`；句柄不存在返回 `kNotFound`。
     */
    [[nodiscard]] virtual axon::core::Result<void> Unsubscribe(
        SubscriptionToken token) noexcept = 0;

    /**
     * @brief 获取传输层实时统计指标快照。
     *
     * @return `CommMetrics` 值拷贝快照。
     */
    [[nodiscard]] virtual CommMetrics SnapshotMetrics() const noexcept = 0;
};

/**
 * @brief 创建传输后端实例时传入的上下文依赖。
 */
struct TransportCreateContext {
    const CommConfig* config{nullptr};     ///< 运行时总配置（非空）
    axon::io::EventLoop* loop{nullptr};    ///< 托管事件循环（可为空，为空时回退内联派发）
    axon::io::ThreadPool* pool{nullptr};   ///< 托管线程池（可为空）
};

/**
 * @brief 传输后端工厂函数类型（用于插件注册表）。
 */
using TransportCreator =
    std::function<axon::core::Result<std::unique_ptr<ITransport>>(const TransportCreateContext&)>;

/**
 * @brief 传输后端全局插件注册表，支持按 `TransportKind` 动态创建后端实例。
 */
class TransportRegistry final {
public:
    /**
     * @brief 注册指定传输类型的工厂函数（覆盖同类型旧注册）。
     *
     * @param kind 目标传输后端类型。
     * @param creator 工厂构造函数，不能为空。
     * @return 成功返回 `Result<void>::Ok()`；工厂为空返回 `kInvalidArgument`。
     */
    [[nodiscard]] static axon::core::Result<void> Register(
        TransportKind kind, TransportCreator creator) noexcept;

    /**
     * @brief 按类型创建传输后端实例（内置 `kInProc` 开箱即用）。
     *
     * @param kind 目标传输后端类型。
     * @param ctx 创建上下文。
     * @return 成功返回 `std::unique_ptr<ITransport>`；未注册返回 `kNotFound`。
     */
    [[nodiscard]] static axon::core::Result<std::unique_ptr<ITransport>> Create(
        TransportKind kind, const TransportCreateContext& ctx) noexcept;

    /**
     * @brief 查询指定传输类型是否已注册可用。
     *
     * @param kind 目标传输后端类型。
     * @return 已注册返回 `true`，否则返回 `false`。
     */
    [[nodiscard]] static bool IsRegistered(TransportKind kind) noexcept;
};

/**
 * @brief 直接创建内置进程内传输后端 `InProcTransport` 实例。
 *
 * @param ctx 创建上下文（传入 `EventLoop` 与 `ThreadPool` 指针）。
 * @return 成功返回 `std::unique_ptr<ITransport>`。
 */
[[nodiscard]] axon::core::Result<std::unique_ptr<ITransport>> CreateInProcTransport(
    const TransportCreateContext& ctx) noexcept;

}  // namespace axon::comm
