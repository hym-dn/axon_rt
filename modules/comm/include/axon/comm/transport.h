/**
 * @file transport.h
 * @brief 定义可插拔传输层主接口 `ITransport`、可选原生 RPC 扩展子接口 `IDirectRpcExtension`、
 *        创建器 `TransportCreator` 与后端注册表 `TransportRegistry`。
 */

#pragma once

#include <axon/comm/frame.h>
#include <axon/comm/types.h>
#include <axon/core/non_copyable.h>
#include <axon/core/result.h>
#include <axon/core/span.h>
#include <axon/osal/clock.h>

#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <new>
#include <string_view>
#include <utility>
#include <vector>

namespace axon::io {
class EventLoop;
class ThreadPool;
}  // namespace axon::io

namespace axon::comm {

/// @brief 传输层订阅注册句柄类型（0 表示无效句柄）。
using SubscriptionToken = std::uint64_t;

/// @brief 无效订阅句柄常量。
inline constexpr SubscriptionToken kInvalidToken = 0U;

/// @brief `InProcTransport` 预分配三档 Slab 池支持的最大单帧业务载荷上限（1 MiB，热路径零堆分配）。
inline constexpr std::size_t kInProcMaxPayloadBytes = 1024U * 1024U;

/// @brief 传输层帧接收回调签名。
using FrameHandler = std::function<void(const FrameView& frame)>;

/// @brief 传输层链路状态变更回调签名（用于向上层端点传导 `kReady`/`kDegraded`/`kStopped`）。
using TransportStateCallback = std::function<void(EndpointState new_state)>;

/**
 * @brief 两阶段零拷贝发送借用缓冲（独占移动 RAII 句柄）。
 *
 * 调用方通过 `ITransport::LoanSendBuffer()` 借用可写缓冲区并原地完成序列化，随后交由
 * `ITransport::CommitSendBuffer()` 原子发布；若因序列化失败等原因未提交即析构，
 * 析构函数将自动触发 `on_abort_` 回滚/释放底层槽位，防止共享内存队列泄漏或卡死。
 */
class LoanedBuffer : private axon::core::NonCopyable {
public:
    /// @brief 零堆回滚回调函数指针类型（传入底层 `owner_` 裸地址与槽位句柄，严禁抛异常）。
    using AbortCallbackFn = void (*)(void* owner, std::uint64_t slot_token) noexcept;

    /// @brief 构造空借用缓冲。
    LoanedBuffer() noexcept = default;

    /**
     * @brief 构造有效的借用缓冲（供 `ITransport` 具体后端内部调用）。
     *
     * @param payload 可写载荷字节视图。
     * @param slot_token 后端内部槽位/票据标识。
     * @param owner 可选的内存生命周期持有者（如共享内存区域或 Slab 池；回滚回调执行期保活）。
     * @param on_abort 未提交即析构时触发的零堆回滚函数指针（可为空）。
     */
    LoanedBuffer(axon::core::ByteSpan payload, std::uint64_t slot_token,
                 std::shared_ptr<void> owner, AbortCallbackFn on_abort = nullptr) noexcept
        : payload_(payload),
          slot_token_(slot_token),
          owner_(std::move(owner)),
          on_abort_(on_abort),
          valid_(true) {}

    /**
     * @brief 移动构造函数，转移借用槽位所有权。
     *
     * @param other 待转移所有权的源借用缓冲。
     */
    LoanedBuffer(LoanedBuffer&& other) noexcept
        : payload_(other.payload_),
          prefix_bytes_(other.prefix_bytes_),
          slot_token_(other.slot_token_),
          owner_(std::move(other.owner_)),
          on_abort_(other.on_abort_),
          valid_(other.valid_) {
        other.payload_ = {};
        other.prefix_bytes_ = 0U;
        other.slot_token_ = 0U;
        other.on_abort_ = nullptr;
        other.valid_ = false;
    }

    /**
     * @brief 移动赋值运算符，先中止当前未提交借用再接管源对象。
     *
     * @param other 待转移所有权的源借用缓冲。
     * @return 当前对象自身引用。
     */
    LoanedBuffer& operator=(LoanedBuffer&& other) noexcept {
        if (this != &other) {
            Abort();
            payload_ = other.payload_;
            prefix_bytes_ = other.prefix_bytes_;
            slot_token_ = other.slot_token_;
            owner_ = std::move(other.owner_);
            on_abort_ = other.on_abort_;
            valid_ = other.valid_;
            other.payload_ = {};
            other.prefix_bytes_ = 0U;
            other.slot_token_ = 0U;
            other.on_abort_ = nullptr;
            other.valid_ = false;
        }
        return *this;
    }

    /// @brief 析构函数：若未提交则自动触发回滚。
    ~LoanedBuffer() noexcept { Abort(); }

    /**
     * @brief 获取可写业务载荷视图。
     *
     * @return 指向当前可写业务载荷区间的 `ByteSpan`；无效缓冲返回空视图。
     */
    [[nodiscard]] axon::core::ByteSpan PayloadSpan() noexcept { return payload_; }

    /**
     * @brief 获取只读业务载荷视图。
     *
     * @return 指向当前业务载荷区间的只读 `ConstByteSpan`；无效缓冲返回空视图。
     */
    [[nodiscard]] axon::core::ConstByteSpan ConstPayloadSpan() const noexcept {
        return axon::core::ConstByteSpan(payload_.Data(), payload_.Size());
    }

    /**
     * @brief 获取借用缓冲区字节长度。
     *
     * @return 当前对外暴露的业务载荷区字节数。
     */
    [[nodiscard]] std::size_t Size() const noexcept { return payload_.Size(); }

    /**
     * @brief 获取后端槽位/票据标识。
     *
     * @return 底层传输后端分配的槽位或票据编号。
     */
    [[nodiscard]] std::uint64_t SlotToken() const noexcept { return slot_token_; }

    /**
     * @brief 获取底层内存持有者只读地址（供后端在 `CommitSendBuffer`
     *        时校验归属权，防跨通道混交）。
     *
     * @return 底层内存持有者的不透明只读指针；无持有者时返回 `nullptr`。
     */
    [[nodiscard]] const void* OwnerPtr() const noexcept { return owner_.get(); }

    /**
     * @brief 查询借用缓冲是否有效（允许 0 字节载荷）。
     *
     * @return 处于有效待提交状态返回 `true`，已提交、已中止或默认构造返回 `false`。
     */
    [[nodiscard]] bool Valid() const noexcept { return valid_; }

    /// @brief 标记本缓冲已提交，取消析构时的自动回滚（供 `CommitSendBuffer` 内部调用）。
    void MarkCommitted() noexcept {
        on_abort_ = nullptr;
        payload_ = {};
        prefix_bytes_ = 0U;
        slot_token_ = 0U;
        valid_ = false;
    }

    /**
     * @brief 在缓冲头部预留固定协议前缀（如 12B E2E 头），对外仅暴露后半段业务载荷视图。
     *
     * @param bytes 期望预留的前缀字节数（须位于 `(0, Size()]` 区间，否则忽略）。
     */
    void ReservePrefix(std::size_t bytes) noexcept {
        if (bytes == 0U || bytes > payload_.Size()) {
            return;
        }
        payload_ = payload_.Subspan(bytes);
        prefix_bytes_ += bytes;
    }

    /// @brief 恢复此前预留的协议前缀区，使 `PayloadSpan()` 重新覆盖完整线格式缓冲区。
    void RestorePrefix() noexcept {
        if (prefix_bytes_ == 0U || payload_.Data() == nullptr) {
            return;
        }
        payload_ =
            axon::core::ByteSpan(payload_.Data() - prefix_bytes_, payload_.Size() + prefix_bytes_);
        prefix_bytes_ = 0U;
    }

    /**
     * @brief 查询当前已预留的协议前缀字节数。
     *
     * @return 累计通过 `ReservePrefix()` 预留的前缀字节数。
     */
    [[nodiscard]] std::size_t PrefixBytes() const noexcept { return prefix_bytes_; }

    /// @brief 显式放弃本次借用并释放底层槽位（幂等）。
    void Abort() noexcept {
        if (on_abort_ != nullptr) {
            const AbortCallbackFn cb = on_abort_;
            void* owner_ptr = owner_.get();
            const std::uint64_t token = slot_token_;
            on_abort_ = nullptr;
            cb(owner_ptr, token);
        }
        payload_ = {};
        prefix_bytes_ = 0U;
        slot_token_ = 0U;
        owner_.reset();
        valid_ = false;
    }

private:
    axon::core::ByteSpan payload_{};
    std::size_t prefix_bytes_{0U};
    std::uint64_t slot_token_{0U};
    std::shared_ptr<void> owner_{};
    AbortCallbackFn on_abort_{nullptr};
    bool valid_{false};
};

/**
 * @brief 依附于 `ITransport` 的可选原生 RPC 能力扩展子接口（非独立传输后端）。
 *
 * @note 采用能力查询模式，不替代 `ITransport`：
 *       - 仅原生协议自带 Method Request/Response 语义的 `kDirect` 后端（如 `SOME/IP` / `FDBus`）
 *         在**同时实现 `ITransport`（负责生命周期、Event/PubSub 与统计）的基础上**额外实现本接口，
 *         并通过 `ITransport::AsDirectRpc()` 暴露；
 *       - 当 `AsDirectRpc()` 返回非空时，`RpcServer` / `RpcClient` 将绕过 `ITransport` 的
 *         Pub/Sub 主题映射，直接调用原生协议栈的 Method RPC；
 *       - `InProc` / `Iceoryx` / `FastDDS` / `ZeroMQ` 等 `kGeneral` 通用后端无需实现本接口。
 */
class IDirectRpcExtension : private axon::core::NonMovable {
public:
    using DirectRpcHandler = std::function<void(
        const FrameHeader& req_header, axon::core::ConstByteSpan request_payload,
        std::function<axon::core::Result<void>(axon::core::ConstByteSpan)> reply_ok,
        std::function<axon::core::Result<void>(axon::core::ErrorCode)> reply_err)>;

    using DirectRpcCallback =
        std::function<void(axon::core::Result<axon::core::ConstByteSpan> response)>;

    virtual ~IDirectRpcExtension() noexcept = default;

    /**
     * @brief 在原生协议栈注册服务端方法。
     *
     * @param service 服务逻辑名称（不能为空）。
     * @param method 方法名称（不能为空）。
     * @param handler 原生协议栈入站请求处理回调（不能为空）。
     * @return 成功返回用于注销的 `SubscriptionToken`；失败返回对应 `ErrorCode`。
     */
    [[nodiscard]] virtual axon::core::Result<SubscriptionToken> RegisterMethod(
        std::string_view service, std::string_view method, DirectRpcHandler handler) noexcept = 0;

    /**
     * @brief 从原生协议栈注销服务端方法。
     *
     * @param token 此前由 `RegisterMethod()` 返回的注册令牌。
     * @return 成功注销返回 `Result<void>::Ok()`；未找到返回 `kNotFound`。
     */
    [[nodiscard]] virtual axon::core::Result<void> UnregisterMethod(
        SubscriptionToken token) noexcept = 0;

    /**
     * @brief 经原生协议栈发起异步 RPC 调用。
     *
     * @param service 目标服务逻辑名称。
     * @param method 目标方法名称。
     * @param request 请求业务载荷只读视图。
     * @param timeout 最大等待时长（单调时钟）。
     * @param callback 响应或超时结果回调（不能为空）。
     * @return 成功受理返回 `Result<void>::Ok()`；同步失败返回对应 `ErrorCode` 且不触发回调。
     */
    [[nodiscard]] virtual axon::core::Result<void> AsyncCall(
        std::string_view service, std::string_view method, axon::core::ConstByteSpan request,
        axon::osal::Milliseconds timeout, DirectRpcCallback callback) noexcept = 0;
};

/**
 * @brief 传输层统一插件主抽象接口（所有传输后端的必选基座）。
 *
 * @note 所有内置后端（`InProc`）与三方传输后端（`Iceoryx` / `FastDDS` / `ZeroMQ` / `SOME/IP`
 *       / `FDBus` 等）**均须实现本接口**，统一承载生命周期管理、Pub/Sub 收发、两阶段零拷贝
 *       `Loan/Commit` 与统计指标；`kGeneral` 后端仅实现本接口即可支持完整 Pub/Sub 与 RPC，
 *       `kDirect` 原生 RPC 后端在此基础上额外实现 `IDirectRpcExtension` 并通过 `AsDirectRpc()`
 *       暴露原生 Method 能力。
 */
class ITransport : private axon::core::NonMovable {
public:
    /**
     * @brief 虚析构函数。
     * @warning 严禁在传输后端自身的接收/回调线程内直接析构 `ITransport`
     * 实例；对象销毁须在外部线程完成。
     */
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
     * @brief 非阻塞请求传输后端停止（不汇合后台线程，供回调线程安全触发停机）。
     * @note 严禁在默认或自定义实现中同步调用可能阻塞/汇合线程的 `Stop()`；
     *       拥有后台接收线程的传输后端必须覆写本接口实现非阻塞停机信号。
     */
    virtual void RequestStopAsync() noexcept {}

    /**
     * @brief 查询当前调用线程是否为该传输后端内部收包/回调线程（无锁、用于防自汇合）。
     *
     * @return 若当前线程为本传输后端内部收包/回调线程返回 `true`，否则返回 `false`。
     */
    [[nodiscard]] virtual bool IsInTransportThread() const noexcept { return false; }

    /**
     * @brief 查询传输后端是否处于运行状态。
     *
     * @return 运行中返回 `true`，否则返回 `false`。
     */
    [[nodiscard]] virtual bool IsRunning() const noexcept = 0;

    /**
     * @brief 查询传输后端当前生命周期状态（默认按 `IsRunning()` 映射，有状态后端可覆写返回
     * `kDegraded`）。
     *
     * @return 对应的 `EndpointState` 枚举值。
     */
    [[nodiscard]] virtual EndpointState State() const noexcept {
        return IsRunning() ? EndpointState::kReady : EndpointState::kStopped;
    }

    /**
     * @brief 注册传输链路状态变更回调（供 `CommRuntime` / 端点感知
     * `kReady`/`kDegraded`/`kStopped`）。
     *
     * @param listener 状态变更回调（传入空函数表示清除监听）。
     */
    virtual void SetStateListener([[maybe_unused]] TransportStateCallback listener) noexcept {}

    /**
     * @brief 向指定主题发布一帧通信数据。
     *
     * @param topic 目标主题名称，不能为空。
     * @param header 通信帧头元数据。
     * @param payload 只读载荷字节视图。
     * @return 成功返回 `Result<void>::Ok()`；未运行返回 `kUnavailable`，入参非法返回
     * `kInvalidArgument`。
     * @note 线程安全；严禁在持锁状态下调用外部订阅回调。
     */
    [[nodiscard]] virtual axon::core::Result<void> Publish(
        std::string_view topic, const FrameHeader& header,
        axon::core::ConstByteSpan payload) noexcept = 0;

    /**
     * @brief 两阶段零拷贝第一阶段：按目标主题向传输后端借用指定长度的可写发送缓冲。
     *
     * @param topic 目标发布主题名称（不能为空；供 Per-Topic 零拷贝后端定位对应发布池）。
     * @param payload_size 期望写入的业务载荷字节数（允许为 0）。
     * @return 成功返回独占 `LoanedBuffer`；未运行返回 `kUnavailable`，主题为空或超限返回
     *         `kInvalidArgument`，默认回退路径内存分配失败返回 `kInternalError`。
     * @note 默认实现提供托管堆缓冲回退（供无原生缓冲池的网络/Mock 后端兼容两阶段 API）；
     *       `InProc` / `Iceoryx` 后端均覆写为直接借用预分配 Slab / Per-Topic 共享内存槽位
     *       （热路径零堆分配）。
     */
    [[nodiscard]] virtual axon::core::Result<LoanedBuffer> LoanSendBuffer(
        std::string_view topic, std::size_t payload_size) noexcept {
        if (!IsRunning()) {
            return axon::core::Result<LoanedBuffer>::Err(
                MakeCommError(axon::core::StatusCode::kUnavailable));
        }
        if (topic.empty() || payload_size > kMaxFramePayloadSize) {
            return axon::core::Result<LoanedBuffer>::Err(
                MakeCommError(axon::core::StatusCode::kInvalidArgument));
        }
#if defined(__cpp_exceptions)
        try {
#endif
            auto storage = std::make_shared<std::vector<std::uint8_t>>(payload_size);
            axon::core::ByteSpan span =
                payload_size == 0U ? axon::core::ByteSpan{}
                                   : axon::core::ByteSpan(storage->data(), storage->size());
            LoanedBuffer loaned(span, 0U, std::move(storage), nullptr);
            return axon::core::Result<LoanedBuffer>::Ok(std::move(loaned));
#if defined(__cpp_exceptions)
        } catch (const std::bad_alloc&) {
            return axon::core::Result<LoanedBuffer>::Err(
                MakeCommError(axon::core::StatusCode::kInternalError));
        } catch (...) {
            return axon::core::Result<LoanedBuffer>::Err(
                MakeCommError(axon::core::StatusCode::kInternalError));
        }
#endif
    }

    /**
     * @brief 两阶段零拷贝第二阶段：提交已填充完成的 `LoanedBuffer` 并发布到目标主题。
     *
     * @param topic 目标主题名称。
     * @param header 通信帧头元数据（`payload_size` 应与实际载荷一致）。
     * @param buffer 此前由 `LoanSendBuffer()` 借用的缓冲句柄。
     * @return 成功返回 `Result<void>::Ok()`；失败返回对应 `ErrorCode`。
     */
    [[nodiscard]] virtual axon::core::Result<void> CommitSendBuffer(
        std::string_view topic, const FrameHeader& header, LoanedBuffer&& buffer) noexcept {
        const axon::core::ConstByteSpan payload = buffer.ConstPayloadSpan();
        auto res = Publish(topic, header, payload);
        buffer.MarkCommitted();
        return res;
    }

    /**
     * @brief 查询该传输后端是否提供直连原生 RPC 扩展能力（`kDirect` 模式可选扩展）。
     *
     * @return 支持时返回非空 `IDirectRpcExtension*`，`kGeneral` 通用后端默认返回 `nullptr`。
     */
    [[nodiscard]] virtual IDirectRpcExtension* AsDirectRpc() noexcept { return nullptr; }

    /**
     * @brief 订阅指定主题，返回唯一退订句柄。
     *
     * @param topic 目标主题名称，不能为空。
     * @param handler 收包回调函数，不能为空。
     * @param dispatch_mode 该订阅者期望的回调派发模式。
     * @return 成功返回非零 `SubscriptionToken`；失败返回 `ErrorDomain::kComm` 错误码。
     */
    [[nodiscard]] virtual axon::core::Result<SubscriptionToken> Subscribe(
        std::string_view topic, FrameHandler handler,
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
    const CommConfig* config{nullptr};                      ///< 运行时总配置（非空）
    const InProcTransportConfig* inproc_config{nullptr};    ///< 当 kind == kInProc 时传入的配置
    const IceoryxTransportConfig* iceoryx_config{nullptr};  ///< 当 kind == kIceoryx 时传入的配置
    TransportMode mode{TransportMode::kGeneral};            ///< 期望的传输工作模式
    axon::io::EventLoop* loop{nullptr};   ///< 托管事件循环（可为空，为空时回退内联派发）
    axon::io::ThreadPool* pool{nullptr};  ///< 托管线程池（可为空；若直接外部管理，销毁前须先停
                                          ///< Transport 或调用 Stop(true) 排空）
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
    [[nodiscard]] static axon::core::Result<void> Register(TransportKind kind,
                                                           TransportCreator creator) noexcept;

    /**
     * @brief 按类型创建传输后端实例（内置 `kInProc`，启用 `AXON_WITH_ICEORYX` 时自动注册
     * `kIceoryx`）。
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

/**
 * @brief 创建 Eclipse iceoryx 车规级跨进程零拷贝传输后端 `IceoryxTransport` 实例。
 *
 * @param ctx 创建上下文（传入 `IceoryxTransportConfig`、`EventLoop` 与 `ThreadPool` 指针）。
 * @return 成功返回 `std::unique_ptr<ITransport>`；未启用 `AXON_WITH_ICEORYX` 编译时返回
 *         `kUnavailable`，配置或模式非法返回 `kInvalidArgument`，内存不足返回 `kInternalError`。
 */
[[nodiscard]] axon::core::Result<std::unique_ptr<ITransport>> CreateIceoryxTransport(
    const TransportCreateContext& ctx) noexcept;

}  // namespace axon::comm
