/**
 * @file skeleton.h
 * @brief 定义 `axon::soa` 服务提供端骨架 `ServiceSkeleton`、`EventPublisher<T>`、
 *        `FieldSkeleton<T>` 与入站 E2E 异常零拷贝视图。
 *
 * @details **核心职责（Phase 3 Batch 3A + 3B + 3C）**：
 *          - 封装单个 SOA 服务实例的 Method（强类型 Sync / 原始字节 Raw / 单向 OneWay）注册、
 *            强类型 Event 发布器（`EventPublisher<T>` 两阶段零拷贝发布）、强类型权威属性
 *            （`FieldSkeleton<T>` 单调版本号 + 自动 `__get_`/`__set_` + Notifier）、前置
 *            `IServiceAccessController` 鉴权拦截（401/403 短路）、两阶段零拷贝应答
 *            （`LoanReplyBuffer` -> 原地序列化 -> `CommitReply`）与 `ServiceDiscovery` 联动；
 *          - 业务 Method 与 Field Getter/Setter 默认通过 `SkeletonOptions::handler_dispatch_mode`
 *            派发至 `CommRuntime::ThreadPool`，避免单个慢 Handler 阻塞服务发现心跳与 TTL 定时器；
 *          - 通过内部 `CallbackGate`（支持回调线程自重入识别）保证 `Stop()` 与析构满足
 *            “返回后不再有回调进入”的严格闭嘴原则。
 */

#pragma once

#include <axon/comm/pubsub.h>
#include <axon/comm/rpc.h>
#include <axon/comm/runtime.h>
#include <axon/comm/types.h>
#include <axon/core/non_copyable.h>
#include <axon/core/result.h>
#include <axon/core/span.h>
#include <axon/osal/clock.h>
#include <axon/osal/sync.h>
#include <axon/serde/serializer.h>
#include <axon/soa/access_control.h>
#include <axon/soa/service_discovery.h>
#include <axon/soa/types.h>

#include <array>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <new>
#include <string_view>
#include <type_traits>
#include <utility>

namespace axon::soa {

template <typename T>
class EventPublisher;

template <typename T>
class FieldSkeleton;

namespace detail {

/// @brief 线程局部 Field Validator 回调栈节点（用于 `FieldSkeleton::Stop()` 自重入排空）。
struct FieldValidatorLink {
    const void* state_ptr{nullptr};
    FieldValidatorLink* prev{nullptr};
};
static_assert(std::is_trivially_copyable_v<FieldValidatorLink>,
              "FieldValidatorLink 必须保持平凡可拷贝，确保线程局部排空节点零堆分配");

/**
 * @brief 获取当前线程局部 `FieldSkeleton` 校验回调栈头指针引用。
 *
 * @return 当前线程的栈头指针引用。
 */
[[nodiscard]] inline FieldValidatorLink*& ActiveFieldValidatorHead() noexcept {
    static thread_local FieldValidatorLink* head = nullptr;
    return head;
}

/**
 * @brief 统计当前线程正在执行指定 `FieldSkeleton::State` 校验回调的重入深度。
 *
 * @param state_ptr 目标 `FieldSkeleton::State` 实例地址。
 * @return 当前线程自重入深度计数。
 */
[[nodiscard]] inline std::size_t CountActiveFieldValidators(const void* state_ptr) noexcept {
    std::size_t count = 0U;
    for (const FieldValidatorLink* cur = ActiveFieldValidatorHead(); cur != nullptr;
         cur = cur->prev) {
        if (cur->state_ptr == state_ptr) {
            ++count;
        }
    }
    return count;
}

}  // namespace detail

/**
 * @brief 入站 E2E 校验异常只读零拷贝视图（热路径零堆分配）。
 *
 * @warning `topic_or_event` 指向内部稳定缓冲，生命周期仅限于本次同步回调执行期，
 *          禁止在回调返回后继续解引用。
 */
struct E2EErrorView {
    std::string_view topic_or_event{};  ///< 触发 E2E 异常的底层主题名只读视图
    std::uint32_t data_id{0U};          ///< 本端点配置的 E2E DataID
    std::uint64_t sequence{0U};         ///< 异常帧的 `FrameHeader::correlation_id` 序号
    axon::comm::E2ECheckStatus status{
        axon::comm::E2ECheckStatus::kOk};  ///< 触发本次上报的 E2E 单帧校验状态
};
static_assert(std::is_trivially_copyable_v<E2EErrorView>,
              "E2EErrorView 必须保持平凡可拷贝，确保入站 E2E 异常上报热路径零堆分配");

/**
 * @brief 入站 E2E 异常上报非拥有回调函数指针签名（严禁在持有内部锁时调用）。
 *
 * @param user_data 调用方在 `SetE2EErrorHandler()` 注册时传入的不透明上下文指针。
 * @param error 异常帧只读零拷贝视图（生命周期仅限于本次同步回调期间）。
 */
using E2EErrorCallbackFn = void (*)(void* user_data, const E2EErrorView& error);
/**
 * @brief 非拥有 E2E 异常回调描述符（函数指针 + 上下文指针，平凡可拷贝、零堆分配）。
 *
 * @warning 调用方必须保证 `user_data` 指向的上下文在清除回调或 `ServiceSkeleton::Stop()`
 *          返回前始终有效。
 */
struct E2EErrorCallback {
    E2EErrorCallbackFn fn{nullptr};  ///< 异常上报函数指针（为空表示未注册/清除）
    void* user_data{nullptr};        ///< 透传给 `fn` 的调用方上下文指针
    /**
     * @brief 判断回调描述符是否有效（函数指针非空）。
     *
     * @return 若 `fn != nullptr` 返回 `true`，否则返回 `false`。
     */
    [[nodiscard]] constexpr bool IsValid() const noexcept { return fn != nullptr; }
};
static_assert(std::is_trivially_copyable_v<E2EErrorCallback>,
              "E2EErrorCallback 必须保持平凡可拷贝，确保异常回调存储与派发零堆分配");

/**
 * @brief SOA 服务提供端骨架句柄（独占移动语义，RAII 析构自动停机排空）。
 *
 * @details 生命周期约束：
 *          - 必须先完成所有 `RegisterMethod` / `RegisterRawMethod` / `RegisterOneWayMethod`
 *            注册，再调用 `OfferService()` 对外宣告上线；
 *          - 未上线或已 `StopOfferService()` 期间收到的入站 RPC 将直接短路回 `kUnavailable`，
 *            入站 OneWay 报文将被静默忽略，确保业务 Handler 仅在服务在线态执行；
 *          - 调用方须保证传入 `Create()` 的 `CommRuntime` 与 `ServiceDiscovery` 在本对象
 *            `Stop()` 或析构完成前持续存活。
 */
class ServiceSkeleton : private axon::core::NonCopyable {
public:
    /// @brief 构造空服务骨架句柄（不可用，须通过 `Create()` 创建）。
    ServiceSkeleton() noexcept = default;

    /**
     * @brief 移动构造函数，接管源服务骨架的所有权。
     *
     * @param other 待转移所有权的源 `ServiceSkeleton` 对象。
     */
    ServiceSkeleton(ServiceSkeleton&& other) noexcept;

    /**
     * @brief 移动赋值运算符，先停止当前句柄再接管源服务骨架的所有权。
     *
     * @param other 待转移所有权的源 `ServiceSkeleton` 对象。
     * @return 当前对象自身引用。
     */
    ServiceSkeleton& operator=(ServiceSkeleton&& other) noexcept;

    /// @brief 析构函数，自动调用 `Stop()` 广播下线并同步排空全部在途回调。
    ~ServiceSkeleton() noexcept;

    /**
     * @brief 静态工厂：绑定运行中的 `CommRuntime` 与 `ServiceDiscovery` 创建服务骨架。
     *
     * @param runtime 已启动的通信运行时（负责承载 RPC Server 与 OneWay 订阅）。
     * @param discovery 已启动的服务发现引擎（负责广播 `kOffer`/`kStopOffer` 与周期续租）。
     * @param id 具体服务实例身份四元组（`instance_id` 须 `1..0xFFFE`，`major >= 1`）。
     * @param access_controller 可选的方法级访问控制插件（为空表示不做前置鉴权）。
     * @param options 骨架创建选项（含服务域 `rpc_qos` 与 Handler 默认 `ThreadPool` 派发模式）。
     * @return 成功返回就绪的 `ServiceSkeleton`；`runtime`/`discovery` 未运行返回 `kUnavailable`，
     *         身份或配置非法返回 `kInvalidArgument`，目标传输未挂载返回 `kNotFound`，
     *         内存分配失败返回 `kInternalError`。
     */
    [[nodiscard]] static axon::core::Result<ServiceSkeleton> Create(
        axon::comm::CommRuntime& runtime, ServiceDiscovery& discovery, const ServiceInstanceId& id,
        std::shared_ptr<IServiceAccessController> access_controller = nullptr,
        const SkeletonOptions& options = {}) noexcept;

    /**
     * @brief 注册强类型应答式 Method（必须在 `OfferService()` 之前调用）。
     *
     * @tparam Req 请求 DTO 类型（须支持 `axon::serde` 反序列化且可默认构造）。
     * @tparam Resp 响应 DTO 类型（须支持 `axon::serde` 序列化）。
     * @param method_name 方法名（`1..64B`，禁止 `__` 保留前缀与非法字符）。
     * @param handler 业务处理回调（入参为只读 `CallContext` 与 `Req`，返回 `Result<Resp>`）。
     * @return 成功返回 `Result<void>::Ok()`；未初始化或已停机返回 `kUnavailable`，
     *         已上线、名称非法或回调为空返回 `kInvalidArgument`，重名返回 `kAlreadyExists`，
     *         内存分配失败返回 `kInternalError`。
     * @note 响应序列化在通用通道模式（InProc / SHM）下采用 `RpcContext::LoanReplyBuffer` →
     *       原地 `SerializeTo` → `CommitReply` 两阶段零拷贝路径（全尺寸零堆分配）；直连模式
     *       无 `LoanSendBuffer` 时使用 4096B 定长栈缓冲回传（超限返回 `kBufferTooSmall`）。
     */
    template <typename Req, typename Resp>
    [[nodiscard]] axon::core::Result<void> RegisterMethod(
        std::string_view method_name,
        std::function<axon::core::Result<Resp>(const CallContext&, const Req&)> handler) noexcept {
        if (impl_ == nullptr) {
            return axon::core::Result<void>::Err(
                MakeSoaError(axon::core::StatusCode::kUnavailable));
        }
        if (!handler) {
            return axon::core::Result<void>::Err(
                MakeSoaError(axon::core::StatusCode::kInvalidArgument));
        }

        const axon::serde::CodecConfig codec = ActiveCodecConfig();
        std::weak_ptr<Impl> weak_impl = impl_;
        TypedRpcDispatchFn dispatcher{};
#if defined(__cpp_exceptions)
        try {
#endif
            dispatcher = [cb = std::move(handler), codec, weak_impl](
                             const CallContext& call_ctx, axon::comm::RpcContext& ctx) noexcept {
#if defined(__cpp_exceptions)
                try {
#endif
                    Req req{};
                    const auto de_res =
                        axon::serde::DeserializeFrom(ctx.RequestPayload(), req, codec);
                    if (!de_res.HasValue()) {
                        ReplyErrorFor(weak_impl, ctx, de_res.Error());
                        return;
                    }

                    axon::core::Result<Resp> resp_res = cb(call_ctx, req);
                    if (!resp_res.HasValue()) {
                        ReplyErrorFor(weak_impl, ctx, resp_res.Error());
                        return;
                    }
                    ReplyTypedResponse(weak_impl, ctx, resp_res.Value(), codec);
#if defined(__cpp_exceptions)
                } catch (...) {
                    if (!ctx.HasReplied()) {
                        ReplyErrorFor(weak_impl, ctx,
                                      MakeSoaError(axon::core::StatusCode::kInternalError));
                    }
                }
#endif
            };
#if defined(__cpp_exceptions)
        } catch (const std::bad_alloc&) {
            return axon::core::Result<void>::Err(
                MakeSoaError(axon::core::StatusCode::kInternalError));
        }
#endif

        return RegisterTypedRpcInternal(method_name, std::move(dispatcher));
    }

    /**
     * @brief 注册原始字节 Method（面向代码生成或自定义零拷贝处理，须在 `OfferService()` 前调用）。
     *
     * @param method_name 方法名（`1..64B`，禁止 `__` 保留前缀与非法字符）。
     * @param handler 底层 `RpcContext` 处理回调（仍受 `IServiceAccessController` 前置鉴权保护）。
     * @return 成功返回 `Result<void>::Ok()`；失败返回对应错误码。
     */
    [[nodiscard]] axon::core::Result<void> RegisterRawMethod(
        std::string_view method_name, axon::comm::RpcMethodHandler handler) noexcept;

    /**
     * @brief 注册单向 Fire-and-Forget Method（无应答，须在 `OfferService()` 之前调用）。
     *
     * @tparam Req 请求 DTO 类型（须支持 `axon::serde` 反序列化且可默认构造）。
     * @param method_name 方法名（`1..64B`，禁止 `__` 保留前缀与非法字符）。
     * @param handler 单向业务处理回调（不能为空）。
     * @param qos 可选订阅 QoS（`transport_name` 为空自动继承服务域；`codec` 与
     *            `dispatch_mode` 统一继承服务骨架配置，启用 `qos.e2e` 时底层自动保序切回
     *            `kEventLoop`，且异常帧将上报 `SetE2EErrorHandler` 而不进入业务回调）。
     * @return 成功返回 `Result<void>::Ok()`；参数非法或传输域不匹配返回 `kInvalidArgument`，
     *         重名返回 `kAlreadyExists`，未初始化或已停机返回 `kUnavailable`，
     *         内存分配失败返回 `kInternalError`。
     * @note OneWay 基于 Pub/Sub 主题实现，不受 `IServiceAccessController` RPC 鉴权钩子拦截。
     */
    template <typename Req>
    [[nodiscard]] axon::core::Result<void> RegisterOneWayMethod(
        std::string_view method_name, std::function<void(const Req&)> handler,
        const axon::comm::QosPolicy& qos = {}) noexcept {
        if (impl_ == nullptr) {
            return axon::core::Result<void>::Err(
                MakeSoaError(axon::core::StatusCode::kUnavailable));
        }
        if (!handler) {
            return axon::core::Result<void>::Err(
                MakeSoaError(axon::core::StatusCode::kInvalidArgument));
        }

        const axon::serde::CodecConfig codec = ActiveCodecConfig();
        OneWayDispatchFn dispatcher{};
#if defined(__cpp_exceptions)
        try {
#endif
            dispatcher = [cb = std::move(handler),
                          codec](axon::core::ConstByteSpan payload) noexcept {
#if defined(__cpp_exceptions)
                try {
#endif
                    Req req{};
                    const auto de_res = axon::serde::DeserializeFrom(payload, req, codec);
                    if (!de_res.HasValue()) {
                        return;
                    }
                    cb(req);
#if defined(__cpp_exceptions)
                } catch (...) {
                    // 隔离 DTO 构造与 OneWay 业务回调异常，防止 noexcept 边界触发 std::terminate
                }
#endif
            };
#if defined(__cpp_exceptions)
        } catch (const std::bad_alloc&) {
            return axon::core::Result<void>::Err(
                MakeSoaError(axon::core::StatusCode::kInternalError));
        }
#endif

        return RegisterOneWayInternal(method_name, qos, std::move(dispatcher));
    }

    /**
     * @brief 创建强类型 Event 发布器（须在 `OfferService()` 之前调用，复用两阶段零拷贝发布）。
     *
     * @tparam T 事件 DTO 类型（须支持 `axon::serde` 序列化）。
     * @param event_name 事件名（`1..64B`，禁止 `__` 保留前缀与非法字符）。
     * @param qos 可选发布 QoS（`transport_name` 为空自动继承服务域，`codec` 统一继承骨架线格式；
     *            可按事件配置 `e2e` 与 `lifespan_ms`）。
     * @return 成功返回就绪的 `EventPublisher<T>`；未初始化或已停机返回 `kUnavailable`，
     *         已上线、名称非法或传输域失配返回 `kInvalidArgument`，重名返回 `kAlreadyExists`，
     *         内存分配失败返回 `kInternalError`。
     */
    template <typename T>
    [[nodiscard]] axon::core::Result<EventPublisher<T>> CreateEvent(
        std::string_view event_name, const axon::comm::QosPolicy& qos = {}) noexcept {
        auto pub_res = CreateEventPublisherInternal(event_name, qos);
        if (!pub_res.HasValue()) {
            return axon::core::Result<EventPublisher<T>>::Err(pub_res.Error());
        }
        return axon::core::Result<EventPublisher<T>>::Ok(
            EventPublisher<T>(axon::comm::TypedPublisher<T>(std::move(pub_res.Value())), impl_));
    }

    /**
     * @brief 创建强类型 Field 服务端权威属性（须在 `OfferService()` 之前调用）。
     *
     * @tparam T 字段业务值类型（须支持 `axon::serde` 序列化/反序列化且可默认构造与拷贝）。
     * @param field_name 字段名（`1..58B`，禁止 `__` 保留前缀与非法字符）。
     * @param initial_value 初始权威值（初始单调版本号为 `1`）。
     * @param set_validator 可选写校验回调；为空表示只读字段（远端 `__set_` 将直接返回
     *                      `kPermissionDenied`）；非空时在锁外执行校验，返回 `Ok(accepted)`
     *                      则原子递增版本号并广播 Notifier，返回 `Err(e)` 则拒绝修改并透传错误。
     * @param notifier_qos 可选 Notifier 主题发布 QoS（`transport_name` 为空继承服务域，
     *                     `codec` 统一继承骨架线格式；可按字段配置 `e2e` 与 `lifespan_ms`）。
     * @return 成功返回就绪的 `FieldSkeleton<T>`；未初始化/已停机返回 `kUnavailable`，
     *         已上线/名称非法/传输域失配返回 `kInvalidArgument`，重名返回 `kAlreadyExists`，
     *         内存分配失败返回 `kInternalError`。
     * @note 内部自动注册 `__get_<field>` 与 `__set_<field>` RPC 方法，与普通 Method 共用
     *       `IServiceAccessController` 前置鉴权与 `handler_dispatch_mode` 派发策略。
     */
    template <typename T>
    [[nodiscard]] axon::core::Result<FieldSkeleton<T>> CreateField(
        std::string_view field_name, T initial_value,
        std::function<axon::core::Result<T>(const T& requested)> set_validator = {},
        const axon::comm::QosPolicy& notifier_qos = {}) noexcept {
        if (impl_ == nullptr) {
            return axon::core::Result<FieldSkeleton<T>>::Err(
                MakeSoaError(axon::core::StatusCode::kUnavailable));
        }

        using FieldState = typename FieldSkeleton<T>::State;
        std::shared_ptr<FieldState> field_state{};
        TypedRpcDispatchFn get_dispatcher{};
        TypedRpcDispatchFn set_dispatcher{};
        FieldNotifierBindFn bind_notifier{};
        const axon::serde::CodecConfig codec = ActiveCodecConfig();
        std::weak_ptr<Impl> weak_impl = impl_;

#if defined(__cpp_exceptions)
        try {
#endif
            field_state = std::make_shared<FieldState>();
            field_state->owner = impl_;
            field_state->current.value = std::move(initial_value);
            field_state->current.version = 1U;

            std::weak_ptr<FieldState> weak_state = field_state;
            bind_notifier = [field_state](axon::comm::Publisher pub) noexcept {
                field_state->notifier_pub =
                    axon::comm::TypedPublisher<FieldValue<T>>(std::move(pub));
            };

            get_dispatcher = [weak_state, weak_impl, codec](const CallContext&,
                                                            axon::comm::RpcContext& ctx) noexcept {
#if defined(__cpp_exceptions)
                try {
#endif
                    const auto state = weak_state.lock();
                    if (state == nullptr) {
                        ReplyErrorFor(weak_impl, ctx,
                                      MakeSoaError(axon::core::StatusCode::kUnavailable));
                        return;
                    }
                    FieldValue<T> snapshot{};
                    bool is_stopped = false;
                    {
                        axon::osal::LockGuard<axon::osal::Mutex> guard(state->mutex);
                        if (state->stopped) {
                            is_stopped = true;
                        } else {
                            snapshot = state->current;
                        }
                    }
                    if (is_stopped) {
                        ReplyErrorFor(weak_impl, ctx,
                                      MakeSoaError(axon::core::StatusCode::kUnavailable));
                        return;
                    }
                    snapshot.provider_epoch = CurrentOfferEpoch(weak_impl);
                    ReplyTypedResponse(weak_impl, ctx, snapshot, codec);
#if defined(__cpp_exceptions)
                } catch (...) {
                    if (!ctx.HasReplied()) {
                        ReplyErrorFor(weak_impl, ctx,
                                      MakeSoaError(axon::core::StatusCode::kInternalError));
                    }
                }
#endif
            };

            set_dispatcher = [weak_state, weak_impl, codec, validator = std::move(set_validator)](
                                 const CallContext&, axon::comm::RpcContext& ctx) noexcept {
#if defined(__cpp_exceptions)
                try {
#endif
                    if (!validator) {
                        ReplyErrorFor(weak_impl, ctx,
                                      MakeSoaError(axon::core::StatusCode::kPermissionDenied));
                        return;
                    }
                    const auto state = weak_state.lock();
                    if (state == nullptr) {
                        ReplyErrorFor(weak_impl, ctx,
                                      MakeSoaError(axon::core::StatusCode::kUnavailable));
                        return;
                    }

                    struct ScopedValidatorGuard : private axon::core::NonMovable {
                        std::shared_ptr<FieldState> st{};
                        detail::FieldValidatorLink link{};
                        bool entered{false};

                        explicit ScopedValidatorGuard(const std::shared_ptr<FieldState>& s) noexcept
                            : st(s) {
                            {
                                axon::osal::LockGuard<axon::osal::Mutex> guard(st->mutex);
                                if (st->stopped) {
                                    return;
                                }
                                ++st->inflight_validators;
                            }
                            link.state_ptr = st.get();
                            link.prev = detail::ActiveFieldValidatorHead();
                            detail::ActiveFieldValidatorHead() = &link;
                            entered = true;
                        }

                        ~ScopedValidatorGuard() noexcept {
                            if (!entered) {
                                return;
                            }
                            detail::ActiveFieldValidatorHead() = link.prev;
                            {
                                axon::osal::LockGuard<axon::osal::Mutex> guard(st->mutex);
                                --st->inflight_validators;
                            }
                            st->drain_cv.NotifyAll();
                        }
                    };

                    ScopedValidatorGuard val_guard(state);
                    if (!val_guard.entered) {
                        ReplyErrorFor(weak_impl, ctx,
                                      MakeSoaError(axon::core::StatusCode::kUnavailable));
                        return;
                    }

                    T requested{};
                    const auto de_res =
                        axon::serde::DeserializeFrom(ctx.RequestPayload(), requested, codec);
                    if (!de_res.HasValue()) {
                        ReplyErrorFor(weak_impl, ctx, de_res.Error());
                        return;
                    }

                    axon::core::Result<T> val_res = validator(requested);
                    if (!val_res.HasValue()) {
                        ReplyErrorFor(weak_impl, ctx, val_res.Error());
                        return;
                    }

                    // 提前构造独立广播与应答副本，确保临界区内纯 noexcept 移动提交
                    T accepted_for_state = std::move(val_res.Value());
                    T accepted_for_pub = accepted_for_state;
                    T accepted_for_reply = accepted_for_state;
                    std::uint64_t next_version = 0U;
                    bool stopped_on_commit = false;
                    {
                        axon::osal::LockGuard<axon::osal::Mutex> guard(state->mutex);
                        if (state->stopped) {
                            stopped_on_commit = true;
                        } else {
                            state->current.value = std::move(accepted_for_state);
                            ++state->current.version;
                            next_version = state->current.version;
                        }
                    }
                    if (stopped_on_commit) {
                        ReplyErrorFor(weak_impl, ctx,
                                      MakeSoaError(axon::core::StatusCode::kUnavailable));
                        return;
                    }

                    const std::uint64_t offer_epoch = CurrentOfferEpoch(weak_impl);
                    FieldValue<T> pub_snapshot{std::move(accepted_for_pub), next_version,
                                               offer_epoch};
                    if (state->notifier_pub.IsReady()) {
                        const auto pub_res = state->notifier_pub.Publish(pub_snapshot);
                        if (!pub_res.HasValue()) {
                            // Notifier 为 best-effort 广播；RPC 应答仍返回权威新值
                            RecordReplyFailureFor(weak_impl);
                        }
                    }

                    FieldValue<T> reply_snapshot{std::move(accepted_for_reply), next_version,
                                                 offer_epoch};
                    ReplyTypedResponse(weak_impl, ctx, reply_snapshot, codec);
#if defined(__cpp_exceptions)
                } catch (...) {
                    if (!ctx.HasReplied()) {
                        ReplyErrorFor(weak_impl, ctx,
                                      MakeSoaError(axon::core::StatusCode::kInternalError));
                    }
                }
#endif
            };
#if defined(__cpp_exceptions)
        } catch (const std::bad_alloc&) {
            return axon::core::Result<FieldSkeleton<T>>::Err(
                MakeSoaError(axon::core::StatusCode::kInternalError));
        } catch (...) {
            return axon::core::Result<FieldSkeleton<T>>::Err(
                MakeSoaError(axon::core::StatusCode::kInternalError));
        }
#endif

        const auto reg_res =
            RegisterFieldInternal(field_name, notifier_qos, std::move(bind_notifier),
                                  std::move(get_dispatcher), std::move(set_dispatcher));
        if (!reg_res.HasValue()) {
            return axon::core::Result<FieldSkeleton<T>>::Err(reg_res.Error());
        }
        return axon::core::Result<FieldSkeleton<T>>::Ok(FieldSkeleton<T>(std::move(field_state)));
    }

    /**
     * @brief 注册或清除入站 E2E 异常上报回调（OneWay / 订阅路径触发，线程安全且零堆分配）。
     *
     * @param cb 非拥有 E2E 异常回调描述符（传入空 `{}` 表示清除当前回调）。
     * @note 替换或清除已有回调时会同步等待旧回调在途调用排空（支持回调线程自重入不死锁），
     *       确保返回后调用方可安全释放原 `user_data`。
     */
    void SetE2EErrorHandler(E2EErrorCallback cb) noexcept;

    /**
     * @brief 幂等上线服务并向 `ServiceDiscovery` 发布 `kOffer` 广播与周期续租心跳。
     *
     * @return 成功返回 `ServiceOpStatus::kOk`；已在线返回 `kAlreadyOffered`；SD 资源受限返回
     *         `kResourceFailed`；骨架已停机返回 `Err(kUnavailable)`，传输域失配返回
     *         `Err(kInvalidArgument)`，内存分配失败返回 `Err(kInternalError)`。
     */
    [[nodiscard]] axon::core::Result<ServiceOpStatus> OfferService() noexcept;

    /**
     * @brief 幂等下线服务：广播 `kStopOffer` 并拒绝新入站请求，保持可再次 `OfferService()`。
     *
     * @return 成功返回 `ServiceOpStatus::kOk`；未上线返回 `kNotOffered`；SD 不可用返回
     *         `kResourceFailed`；骨架已停机返回 `Err(kUnavailable)`。
     */
    [[nodiscard]] axon::core::Result<ServiceOpStatus> StopOfferService() noexcept;

    /**
     * @brief 运行期动态调整当前服务的 Offer 周期广播间隔（委托 `ServiceDiscovery` 执行）。
     *
     * @param interval 新的心跳周期（合法范围 `[50ms, UINT32_MAX / 3 ms]`）。
     * @return 成功返回 `Result<void>::Ok()`；周期越界返回 `kInvalidArgument`，
     *         服务未上线或已停机返回 `kUnavailable`。
     */
    [[nodiscard]] axon::core::Result<void> ResetOfferInterval(
        axon::osal::Milliseconds interval) noexcept;

    /**
     * @brief 完全停机（幂等）：若在线先广播 `kStopOffer`，再停 `RpcServer` 与全部 OneWay
     *        订阅并同步排空全部在途回调（支持回调线程自重入，不死锁）。
     */
    void Stop() noexcept;

    /**
     * @brief 查询服务当前是否处于已上线（Offered）状态。
     *
     * @return 已上线返回 `true`，未上线或已停机返回 `false`。
     */
    [[nodiscard]] bool IsOffered() const noexcept;

    /**
     * @brief 获取本服务骨架绑定的服务身份四元组只读引用。
     *
     * @return 有效句柄返回对应 `ServiceInstanceId`；空句柄返回静态默认空身份引用。
     */
    [[nodiscard]] const ServiceInstanceId& Id() const noexcept;

    /**
     * @brief 查询本服务骨架累计发生的 RPC 应答发送失败次数（黑匣子诊断计数）。
     *
     * @return 累计应答失败次数；空句柄返回 `0`。
     */
    [[nodiscard]] std::uint64_t ReplyErrorCount() const noexcept;

private:
    template <typename T>
    friend class EventPublisher;

    template <typename T>
    friend class FieldSkeleton;

    struct Impl;

    using TypedRpcDispatchFn = std::function<void(const CallContext&, axon::comm::RpcContext&)>;
    using OneWayDispatchFn = std::function<void(axon::core::ConstByteSpan)>;
    using FieldNotifierBindFn = std::function<void(axon::comm::Publisher)>;

    explicit ServiceSkeleton(std::shared_ptr<Impl> impl) noexcept;

    [[nodiscard]] const axon::serde::CodecConfig& ActiveCodecConfig() const noexcept;

    template <typename Resp>
    static void ReplyTypedResponse(const std::weak_ptr<Impl>& weak_impl,
                                   axon::comm::RpcContext& ctx, const Resp& resp_value,
                                   const axon::serde::CodecConfig& codec) noexcept {
        const auto size_res = axon::serde::CalcSerializedSize(resp_value, codec);
        if (!size_res.HasValue()) {
            ReplyErrorFor(weak_impl, ctx, size_res.Error());
            return;
        }

        const std::size_t resp_size = size_res.Value();
        if (ctx.SupportsLoanReply()) {
            auto loan_res = ctx.LoanReplyBuffer(resp_size);
            if (!loan_res.HasValue()) {
                ReplyErrorFor(weak_impl, ctx, loan_res.Error());
                return;
            }
            axon::comm::LoanedBuffer loaned = std::move(loan_res.Value());
            const auto ser_res = axon::serde::SerializeTo(resp_value, loaned.PayloadSpan(), codec);
            if (!ser_res.HasValue() || ser_res.Value() != loaned.Size()) {
                loaned.Abort();
                const auto err = !ser_res.HasValue()
                                     ? ser_res.Error()
                                     : MakeSoaError(axon::core::StatusCode::kSerializationFailed);
                ReplyErrorFor(weak_impl, ctx, err);
                return;
            }
            const auto commit_res = ctx.CommitReply(std::move(loaned));
            if (!commit_res.HasValue()) {
                RecordReplyFailureFor(weak_impl);
            }
            return;
        }

        // 直连模式无 LoanSendBuffer 时使用 4096B 定长栈缓冲，禁止热路径退化 std::vector
        constexpr std::size_t kDirectReplyStackCap = 4096U;
        if (resp_size > kDirectReplyStackCap) {
            ReplyErrorFor(weak_impl, ctx, MakeSoaError(axon::core::StatusCode::kBufferTooSmall));
            return;
        }
        std::array<std::uint8_t, kDirectReplyStackCap> stack_buf{};
        const auto ser_res = axon::serde::SerializeTo(
            resp_value, axon::core::ByteSpan(stack_buf.data(), resp_size), codec);
        if (!ser_res.HasValue()) {
            ReplyErrorFor(weak_impl, ctx, ser_res.Error());
            return;
        }
        const auto reply_res =
            ctx.Reply(axon::core::ConstByteSpan(stack_buf.data(), ser_res.Value()));
        if (!reply_res.HasValue()) {
            RecordReplyFailureFor(weak_impl);
        }
    }

    [[nodiscard]] axon::core::Result<void> RegisterTypedRpcInternal(
        std::string_view method_name, TypedRpcDispatchFn dispatcher) noexcept;

    [[nodiscard]] axon::core::Result<void> RegisterOneWayInternal(
        std::string_view method_name, const axon::comm::QosPolicy& qos,
        OneWayDispatchFn dispatcher) noexcept;

    [[nodiscard]] axon::core::Result<axon::comm::Publisher> CreateEventPublisherInternal(
        std::string_view event_name, const axon::comm::QosPolicy& qos) noexcept;

    [[nodiscard]] axon::core::Result<void> RegisterFieldInternal(
        std::string_view field_name, const axon::comm::QosPolicy& notifier_qos,
        FieldNotifierBindFn bind_notifier, TypedRpcDispatchFn get_dispatcher,
        TypedRpcDispatchFn set_dispatcher) noexcept;

    [[nodiscard]] static bool IsSkeletonOffered(const std::weak_ptr<Impl>& weak_impl) noexcept;

    [[nodiscard]] static std::uint64_t CurrentOfferEpoch(
        const std::weak_ptr<Impl>& weak_impl) noexcept;

    static void ReplyErrorFor(const std::weak_ptr<Impl>& weak_impl, axon::comm::RpcContext& ctx,
                              axon::core::ErrorCode error) noexcept;

    static void RecordReplyFailureFor(const std::weak_ptr<Impl>& weak_impl) noexcept;

    std::shared_ptr<Impl> impl_{};
};

/**
 * @brief SOA 强类型事件发布器句柄（独占移动语义，复用两阶段零拷贝 `Loan -> Serialize -> Commit`）。
 *
 * @tparam T 支持 `axon::serde` 序列化的事件 DTO 类型。
 * @note 绑定所属 `ServiceSkeleton` 弱引用：仅当本发布器未停机且所属服务处于已 `OfferService()`
 *       在线态时允许发布，否则 `Publish()` 返回
 * `kUnavailable`（即使本对象存活期长于骨架也零悬垂）。
 */
template <typename T>
class EventPublisher : private axon::core::NonCopyable {
public:
    /// @brief 构造空事件发布器（须通过 `ServiceSkeleton::CreateEvent<T>()` 创建）。
    EventPublisher() noexcept = default;

    /**
     * @brief 默认移动构造函数，接管源发布器所有权。
     *
     * @param other 待转移所有权的源 `EventPublisher` 对象。
     */
    EventPublisher(EventPublisher&& other) noexcept = default;

    /**
     * @brief 默认移动赋值运算符，先停止当前发布器再接管源发布器所有权。
     *
     * @param other 待转移所有权的源 `EventPublisher` 对象。
     * @return 当前对象自身引用。
     */
    EventPublisher& operator=(EventPublisher&& other) noexcept = default;

    /// @brief 析构函数，自动停止底层发布端点。
    ~EventPublisher() noexcept = default;

    /**
     * @brief 以两阶段零拷贝方式发布一帧强类型事件（全尺寸零堆分配）。
     *
     * @param value 待发布的事件 DTO 对象。
     * @return 成功返回 `Result<void>::Ok()`；本发布器未初始化/已停止、所属骨架未上线或已停机
     *         返回 `kUnavailable`，序列化或传输失败返回对应 `ErrorCode`。
     */
    [[nodiscard]] axon::core::Result<void> Publish(const T& value) noexcept {
        if (!pub_.IsReady() || !ServiceSkeleton::IsSkeletonOffered(owner_)) {
            return axon::core::Result<void>::Err(
                MakeSoaError(axon::core::StatusCode::kUnavailable));
        }
        return pub_.Publish(value);
    }

    /// @brief 显式停止事件发布器（幂等；保持 `owner_` 只读以消除与并发 `Publish()` 的数据竞争）。
    void Stop() noexcept { pub_.Stop(); }

    /**
     * @brief 查询事件发布器当前是否可立即发布（底层端点就绪且所属服务已上线）。
     *
     * @return 当底层发布端点就绪且所属 `ServiceSkeleton` 处于已上线态返回 `true`，否则 `false`。
     */
    [[nodiscard]] bool IsReady() const noexcept {
        return pub_.IsReady() && ServiceSkeleton::IsSkeletonOffered(owner_);
    }

    /**
     * @brief 获取本事件发布器绑定的确定性底层主题名（`soa/<svc>/<inst>/v<maj>/evt/<name>`）。
     *
     * @return 有效句柄返回主题只读视图；空句柄返回空视图。
     */
    [[nodiscard]] std::string_view Topic() const noexcept { return pub_.Topic(); }

private:
    friend class ServiceSkeleton;

    EventPublisher(axon::comm::TypedPublisher<T> pub,
                   std::weak_ptr<ServiceSkeleton::Impl> owner) noexcept
        : pub_(std::move(pub)), owner_(std::move(owner)) {}

    axon::comm::TypedPublisher<T> pub_{};
    std::weak_ptr<ServiceSkeleton::Impl> owner_{};
};

/**
 * @brief SOA 强类型 Field 服务端权威属性句柄（独占移动语义，带单调递增版本号与 Notifier）。
 *
 * @tparam T 字段业务值类型（须支持 `axon::serde` 序列化/反序列化且可默认构造与拷贝）。
 * @details 内部以单把互斥锁在线性化点原子更新 `(value, ++version)`，随后在锁外通过两阶段零拷贝
 *          Notifier 主题广播最新 `FieldValue<T>`；与远端 `__get_<field>` / `__set_<field>` 共享
 *          同一份权威状态，确保本地 `Update()` 与远端 `Set()` 并发时版本严格单调递增。
 */
template <typename T>
class FieldSkeleton : private axon::core::NonCopyable {
public:
    /// @brief 构造空字段骨架句柄（须通过 `ServiceSkeleton::CreateField<T>()` 创建）。
    FieldSkeleton() noexcept = default;

    /**
     * @brief 移动构造函数，接管源字段骨架句柄所有权。
     *
     * @param other 待转移所有权的源 `FieldSkeleton` 对象。
     */
    FieldSkeleton(FieldSkeleton&& other) noexcept : state_(std::move(other.state_)) {}

    /**
     * @brief 移动赋值运算符，先停止当前字段再接管源字段骨架句柄所有权。
     *
     * @param other 待转移所有权的源 `FieldSkeleton` 对象。
     * @return 当前对象自身引用。
     */
    FieldSkeleton& operator=(FieldSkeleton&& other) noexcept {
        if (this != &other) {
            Stop();
            state_ = std::move(other.state_);
        }
        return *this;
    }

    /// @brief 析构函数，自动调用 `Stop()` 停止 Notifier 广播并拒绝后续读写。
    ~FieldSkeleton() noexcept { Stop(); }

    /**
     * @brief 更新权威字段值：在锁内递增单调版本号并写入缓存，在锁外广播 Notifier 快照。
     *
     * @param new_value 待提交的新字段业务值。
     * @return 成功返回 `Result<void>::Ok()`；字段未初始化/已停止、所属服务未上线或已停机
     *         返回 `kUnavailable`；拷贝值内存分配失败返回 `kInternalError`；底层发布失败
     *         返回对应 `ErrorCode`。
     * @note 线性化提交发生在锁内；若提交后瞬时并发 `StopOfferService()` 导致 Notifier 返回
     *       `kUnavailable` 或底层发布失败，本地权威缓存与递增后的版本号仍已生效。
     */
    [[nodiscard]] axon::core::Result<void> Update(const T& new_value) noexcept {
        const std::shared_ptr<State> state = state_;
        if (state == nullptr || !state->notifier_pub.IsReady() ||
            !ServiceSkeleton::IsSkeletonOffered(state->owner)) {
            return axon::core::Result<void>::Err(
                MakeSoaError(axon::core::StatusCode::kUnavailable));
        }

        T state_copy{};
        T pub_copy{};
#if defined(__cpp_exceptions)
        try {
#endif
            state_copy = new_value;
            pub_copy = new_value;
#if defined(__cpp_exceptions)
        } catch (const std::bad_alloc&) {
            return axon::core::Result<void>::Err(
                MakeSoaError(axon::core::StatusCode::kInternalError));
        } catch (...) {
            return axon::core::Result<void>::Err(
                MakeSoaError(axon::core::StatusCode::kInternalError));
        }
#endif

        std::uint64_t next_version = 0U;
        {
            axon::osal::LockGuard<axon::osal::Mutex> guard(state->mutex);
            if (state->stopped || !ServiceSkeleton::IsSkeletonOffered(state->owner)) {
                return axon::core::Result<void>::Err(
                    MakeSoaError(axon::core::StatusCode::kUnavailable));
            }
            state->current.value = std::move(state_copy);
            ++state->current.version;
            next_version = state->current.version;
        }

        const std::uint64_t offer_epoch = ServiceSkeleton::CurrentOfferEpoch(state->owner);
        FieldValue<T> snapshot{std::move(pub_copy), next_version, offer_epoch};
        if (!ServiceSkeleton::IsSkeletonOffered(state->owner)) {
            return axon::core::Result<void>::Err(
                MakeSoaError(axon::core::StatusCode::kUnavailable));
        }
        return state->notifier_pub.Publish(snapshot);
    }

    /**
     * @brief 线程安全读取当前权威字段值快照（含单调版本号与当前 Offer 代次）。
     *
     * @return 成功返回 `FieldValue<T>` 值拷贝；字段未初始化或已停止返回 `kUnavailable`；
     *         拷贝内存不足返回 `kInternalError`。
     */
    [[nodiscard]] axon::core::Result<FieldValue<T>> Get() const noexcept {
        const std::shared_ptr<State> state = state_;
        if (state == nullptr) {
            return axon::core::Result<FieldValue<T>>::Err(
                MakeSoaError(axon::core::StatusCode::kUnavailable));
        }
#if defined(__cpp_exceptions)
        try {
#endif
            FieldValue<T> snap{};
            {
                axon::osal::LockGuard<axon::osal::Mutex> guard(state->mutex);
                if (state->stopped) {
                    return axon::core::Result<FieldValue<T>>::Err(
                        MakeSoaError(axon::core::StatusCode::kUnavailable));
                }
                snap = state->current;
            }
            snap.provider_epoch = ServiceSkeleton::CurrentOfferEpoch(state->owner);
            return axon::core::Result<FieldValue<T>>::Ok(std::move(snap));
#if defined(__cpp_exceptions)
        } catch (const std::bad_alloc&) {
            return axon::core::Result<FieldValue<T>>::Err(
                MakeSoaError(axon::core::StatusCode::kInternalError));
        } catch (...) {
            return axon::core::Result<FieldValue<T>>::Err(
                MakeSoaError(axon::core::StatusCode::kInternalError));
        }
#endif
    }

    /// @brief 显式停止字段骨架、同步排空在途 `set_validator` 回调并停止 Notifier（幂等）。
    void Stop() noexcept {
        const std::shared_ptr<State> state = state_;
        if (state == nullptr) {
            return;
        }
        const std::size_t self_validators = detail::CountActiveFieldValidators(state.get());
        {
            axon::osal::UniqueLock lock(state->mutex);
            state->stopped = true;
            state->drain_cv.Wait(lock, [&state, self_validators]() noexcept {
                return state->inflight_validators <= self_validators;
            });
        }
        state->notifier_pub.Stop();
    }

    /**
     * @brief 查询字段骨架当前是否处于可发布更新状态（未停止且所属服务已上线）。
     *
     * @return 当字段未停止、Notifier 端点就绪且所属服务已上线时返回 `true`，否则返回 `false`。
     */
    [[nodiscard]] bool IsReady() const noexcept {
        const std::shared_ptr<State> state = state_;
        if (state == nullptr || !state->notifier_pub.IsReady() ||
            !ServiceSkeleton::IsSkeletonOffered(state->owner)) {
            return false;
        }
        axon::osal::LockGuard<axon::osal::Mutex> guard(state->mutex);
        return !state->stopped;
    }

    /**
     * @brief 获取本字段绑定的确定性 Notifier 主题名（`soa/<svc>/<inst>/v<maj>/fld/<name>`）。
     *
     * @return 有效句柄返回主题只读视图；空句柄返回空视图。
     */
    [[nodiscard]] std::string_view Topic() const noexcept {
        return (state_ != nullptr) ? state_->notifier_pub.Topic() : std::string_view{};
    }

private:
    friend class ServiceSkeleton;

    struct State {
        mutable axon::osal::Mutex mutex{};
        axon::osal::ConditionVariable drain_cv{};
        FieldValue<T> current{};
        bool stopped{false};
        std::size_t inflight_validators{0U};
        axon::comm::TypedPublisher<FieldValue<T>> notifier_pub{};
        std::weak_ptr<ServiceSkeleton::Impl> owner{};
    };

    explicit FieldSkeleton(std::shared_ptr<State> state) noexcept : state_(std::move(state)) {}

    std::shared_ptr<State> state_{};
};

}  // namespace axon::soa
