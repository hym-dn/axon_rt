/**
 * @file proxy.h
 * @brief 定义 `axon::soa` 服务消费端代理 `ServiceProxy`、事件订阅句柄 `EventSubscription`、
 *        强类型字段代理 `FieldProxy<T>` 与非拥有零堆回调描述符。
 *
 * @details **核心职责（Phase 3 Batch 3B + 3C）**：
 *          - 绑定具体目标服务身份 `(service_name, instance_id, major, min_minor)` 与业务线格式
 *            强校验，自动订阅 `ServiceDiscovery` 服务上下线与重启（`kRestarted`）通知；
 *          - 提供强类型同步 `Call` 与单向 `CallOneWay`（稳态零堆、全尺寸两阶段零拷贝），以及
 *            强类型异步 `AsyncCall`（基于 `std::function` 的控制面异步调用，请求载荷零拷贝，
 *            允许回调闭包堆分配）；并在所有同步阻塞入口通过 `CommRuntime::IsOnManagedThread()`
 *            拦截受管线程防死锁；
 *          - 提供强类型 `SubscribeEvent<T>`（启 E2E 自动过滤异常帧）与 `SubscribeEventSample<T>`
 *            （驱动 `E2EStateMachine` 并吐出完整 `Sample<T>`），同时支持 `GetE2EState()` 旁路查询
 *            与 `SubscriptionState` 状态流转通知；
 *          - 提供强类型 `FieldProxy<T>`（`Get`/`Set`/`Subscribe`/`SubscribeSample`），基于
 *            `FieldValue<T>::version` 单调递增过滤乱序旧通知，并在服务端 `provider_epoch`
 *            变更（重启）时自动重置本地版本水位；
 *          - 通过 `CallbackGate` 与线程局部自重入检测确保 `EventSubscription::Stop()` 与
 *            `ServiceProxy::Stop()` 严格遵守“返回后不再有回调进入”的闭嘴原则。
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
#include <axon/soa/service_discovery.h>
#include <axon/soa/types.h>

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <functional>
#include <memory>
#include <new>
#include <string_view>
#include <type_traits>
#include <utility>

namespace axon::soa {

template <typename T>
class FieldProxy;

namespace detail {

struct ProxyCallbackLink {
    const void* impl_ptr{nullptr};
    ProxyCallbackLink* prev{nullptr};
};
static_assert(std::is_trivially_copyable_v<ProxyCallbackLink>,
              "ProxyCallbackLink 必须保持平凡可拷贝，确保线程局部回调栈节点零堆分配");

/**
 * @brief 获取当前线程局部 `FieldProxy` 回调栈头指针引用（供 `FieldProxy::Stop()` 自重入排空）。
 *
 * @return 当前线程的栈头指针引用。
 */
[[nodiscard]] inline ProxyCallbackLink*& ActiveFieldProxyCallbackHead() noexcept {
    static thread_local ProxyCallbackLink* head = nullptr;
    return head;
}

/**
 * @brief 统计当前线程正在执行指定 `FieldProxy::State` 回调的重入深度。
 *
 * @param state_ptr 目标 `FieldProxy::State` 实例地址。
 * @return 当前线程自重入深度计数。
 */
[[nodiscard]] inline std::size_t CountActiveFieldProxyCallbacks(const void* state_ptr) noexcept {
    std::size_t count = 0U;
    for (const ProxyCallbackLink* cur = ActiveFieldProxyCallbackHead(); cur != nullptr;
         cur = cur->prev) {
        if (cur->impl_ptr == state_ptr) {
            ++count;
        }
    }
    return count;
}

/// @brief 内部 0 字节 Field Getter 请求体（供 `RpcClient::TypedCall` 零拷贝请求复用）。
struct EmptyFieldGetRequest {
    using AxonSerdeReflectTag = void;

    /**
     * @brief 零字段编译期反射访问器（可写重载）。
     *
     * @tparam Visitor 序列化访问器类型。
     * @param visitor 占位访问器参数。
     * @return 恒返回 `Result<void>::Ok()`。
     */
    template <typename Visitor>
    [[nodiscard]] axon::core::Result<void> AxonSerdeVisit(Visitor&& visitor) noexcept {
        return axon::serde::detail::VisitAll(std::forward<Visitor>(visitor));
    }

    /**
     * @brief 零字段编译期反射访问器（只读重载）。
     *
     * @tparam Visitor 序列化访问器类型。
     * @param visitor 占位访问器参数。
     * @return 恒返回 `Result<void>::Ok()`。
     */
    template <typename Visitor>
    [[nodiscard]] axon::core::Result<void> AxonSerdeVisit(Visitor&& visitor) const noexcept {
        return axon::serde::detail::VisitAll(std::forward<Visitor>(visitor));
    }
};

}  // namespace detail

/**
 * @brief 服务可用性变更非拥有回调函数指针签名（严禁在持有内部锁时调用）。
 *
 * @param user_data 调用方在 `SetAvailabilityCallback()` 注册时传入的不透明上下文指针。
 * @param availability 状态快照或边沿事件（`kAvailable` / `kUnavailable` / `kRestarted`）。
 * @param info 触发本次通知的远端服务只读零拷贝视图（生命周期仅限于本次同步回调执行期）。
 */
using AvailabilityCallbackFn = void (*)(void* user_data, ServiceAvailability availability,
                                        const DiscoveredServiceView& info);

/**
 * @brief 非拥有服务可用性变更回调描述符（函数指针 + 不透明上下文，平凡可拷贝、零堆分配）。
 *
 * @warning 调用方必须确保 `user_data` 指向的上下文在清除回调或 `ServiceProxy::Stop()`
 *          返回前始终有效（二者均同步排空在途回调）。
 */
struct AvailabilityCallback {
    AvailabilityCallbackFn fn{nullptr};  ///< 回调函数指针（为空表示未注册或清除）
    void* user_data{nullptr};            ///< 透传给 `fn` 的调用方上下文指针

    /**
     * @brief 判断回调描述符是否有效（函数指针非空）。
     *
     * @return 若 `fn != nullptr` 返回 `true`，否则返回 `false`。
     */
    [[nodiscard]] constexpr bool IsValid() const noexcept { return fn != nullptr; }
};
static_assert(std::is_trivially_copyable_v<AvailabilityCallback>,
              "AvailabilityCallback 必须保持平凡可拷贝，确保可用性回调存储与派发零堆分配");

/**
 * @brief 事件订阅状态变更非拥有回调函数指针签名（严禁在持有内部锁时调用）。
 *
 * @param user_data 调用方在 `SubscribeEvent*()` 注册时传入的不透明上下文指针。
 * @param state 最新订阅状态（仅触发 `kSubscribing` 或 `kSubscribed`，永不触发 `kNotSubscribed`）。
 */
using SubscriptionStateCallbackFn = void (*)(void* user_data, SubscriptionState state);

/**
 * @brief 非拥有事件订阅状态回调描述符（函数指针 + 不透明上下文，平凡可拷贝、零堆分配）。
 *
 * @warning 调用方必须确保 `user_data` 指向的上下文在 `EventSubscription::Stop()` 或
 *          `ServiceProxy::Stop()` 返回前始终有效。
 */
struct SubscriptionStateCallback {
    SubscriptionStateCallbackFn fn{nullptr};  ///< 状态变更回调函数指针（为空表示不监听状态变更）
    void* user_data{nullptr};                 ///< 透传给 `fn` 的调用方上下文指针

    /**
     * @brief 判断订阅状态回调描述符是否有效（函数指针非空）。
     *
     * @return 若 `fn != nullptr` 返回 `true`，否则返回 `false`。
     */
    [[nodiscard]] constexpr bool IsValid() const noexcept { return fn != nullptr; }
};
static_assert(std::is_trivially_copyable_v<SubscriptionStateCallback>,
              "SubscriptionStateCallback 必须保持平凡可拷贝，确保订阅状态派发零堆分配");

/**
 * @brief SOA 事件订阅句柄（独占移动语义，RAII 析构自动退订并排空在途回调）。
 *
 * @details 遵守严格闭嘴原则：`Stop()` 返回后不再有任何数据回调或状态回调进入；
 *          支持在数据回调或状态回调内部自重入调用 `Stop()` 而不死锁。
 */
class EventSubscription : private axon::core::NonCopyable {
public:
    /// @brief 构造空事件订阅句柄（状态为 `kNotSubscribed`）。
    EventSubscription() noexcept = default;

    /**
     * @brief 移动构造函数，接管源订阅句柄所有权。
     *
     * @param other 待转移所有权的源 `EventSubscription` 对象。
     */
    EventSubscription(EventSubscription&& other) noexcept;

    /**
     * @brief 移动赋值运算符，先停止当前订阅再接管源订阅句柄所有权。
     *
     * @param other 待转移所有权的源 `EventSubscription` 对象。
     * @return 当前对象自身引用。
     */
    EventSubscription& operator=(EventSubscription&& other) noexcept;

    /// @brief 析构函数，自动调用 `Stop()` 退订并同步排空在途回调。
    ~EventSubscription() noexcept;

    /**
     * @brief 停止订阅并同步排空在途数据/状态回调；返回后不再触发任何回调（幂等）。
     *
     * @warning 若订阅显式配置了 `DispatchMode::kThreadPool` 多线程并发回调，严禁在两个并发
     *          回调线程中跨作用域同时自重入调用 `EventSubscription::Stop()` 与
     *          `ServiceProxy::Stop()`（否则可能触发跨层排空互等）。
     */
    void Stop() noexcept;

    /**
     * @brief 查询当前订阅状态（`kNotSubscribed` 仅在本同步查询中可见）。
     *
     * @return 活跃期返回 `kSubscribing` 或 `kSubscribed`；未初始化或已停止返回 `kNotSubscribed`。
     */
    [[nodiscard]] SubscriptionState State() const noexcept;

    /**
     * @brief 获取本订阅绑定的事件名只读视图。
     *
     * @return 有效句柄返回事件名视图；空句柄返回空视图。
     */
    [[nodiscard]] std::string_view EventName() const noexcept;

private:
    friend class ServiceProxy;
    struct Impl;

    explicit EventSubscription(std::shared_ptr<Impl> impl) noexcept;

    std::shared_ptr<Impl> impl_{};
};

/**
 * @brief SOA 服务消费端代理句柄（独占移动语义，RAII 析构自动停机排空）。
 *
 * @details 生命周期约束：
 *          - 构造完成后自动向 `ServiceDiscovery` 登记发现监听（按 `ProxyOptions::rpc_qos.codec`
 *            强校验远端业务线格式，并校验业务传输域一致）；
 *          - 调用方须保证传入 `Create()` 的 `CommRuntime` 与 `ServiceDiscovery` 在本对象
 *            `Stop()` 或析构完成前持续存活；
 *          - `Stop()` 会按反序取消发现监听、停止全部关联 `EventSubscription`、停止 `RpcClient`
 *            与 OneWay 缓存发布器并排空在途回调。
 */
class ServiceProxy : private axon::core::NonCopyable {
public:
    /// @brief 构造空服务代理句柄（不可用，须通过 `Create()` 创建）。
    ServiceProxy() noexcept = default;

    /**
     * @brief 移动构造函数，接管源服务代理所有权。
     *
     * @param other 待转移所有权的源 `ServiceProxy` 对象。
     */
    ServiceProxy(ServiceProxy&& other) noexcept;

    /**
     * @brief 移动赋值运算符，先停止当前代理再接管源服务代理所有权。
     *
     * @param other 待转移所有权的源 `ServiceProxy` 对象。
     * @return 当前对象自身引用。
     */
    ServiceProxy& operator=(ServiceProxy&& other) noexcept;

    /// @brief 析构函数，自动调用 `Stop()` 完成反序停机与在途回调排空。
    ~ServiceProxy() noexcept;

    /**
     * @brief 静态工厂：绑定运行中的 `CommRuntime` 与 `ServiceDiscovery` 创建服务代理。
     *
     * @param runtime 已启动的通信运行时（承载 `RpcClient`、OneWay 发布器与 Event 订阅）。
     * @param discovery 已启动的服务发现引擎（用于监测目标服务上线、下线与重启）。
     * @param id 目标具体服务实例身份（`instance_id` 须 `1..0xFFFE`，`major >= 1`，
     *           `minor` 为期望的最低兼容次版本）。
     * @param options 代理选项（业务域 `rpc_qos`、线格式与默认 RPC 超时，默认超时须 `>= 1ms`）。
     * @return 成功返回就绪的 `ServiceProxy`；`runtime`/`discovery` 未运行返回 `kUnavailable`，
     *         身份或选项非法返回 `kInvalidArgument`，目标传输未挂载返回 `kNotFound`，
     *         内存分配失败返回 `kInternalError`。
     */
    [[nodiscard]] static axon::core::Result<ServiceProxy> Create(
        axon::comm::CommRuntime& runtime, ServiceDiscovery& discovery, const ServiceInstanceId& id,
        const ProxyOptions& options = {}) noexcept;

    /**
     * @brief 注册、替换或清除服务可用性变更监听（线程安全且热路径零堆分配）。
     *
     * @param cb 非拥有回调描述符（传入空 `{}` 表示清除当前监听）。
     * @note 有效回调登记后会异步投递一次当前状态快照（`kAvailable` 或 `kUnavailable`）到
     *       `EventLoop`，消除查询 `Availability()` 与注册回调之间的漏事件窗口；
     *       清除或替换已有回调时会同步排空旧回调在途调用（支持回调内自重入，不死锁）。
     */
    void SetAvailabilityCallback(AvailabilityCallback cb) noexcept;

    /**
     * @brief 查询目标服务当前常驻可用性快照。
     *
     * @return 在线且兼容返回 `kAvailable`，否则返回 `kUnavailable`（永不返回 `kRestarted`）。
     */
    [[nodiscard]] ServiceAvailability Availability() const noexcept;

    /**
     * @brief 获取本代理绑定的目标服务身份四元组只读引用。
     *
     * @return 有效句柄返回对应 `ServiceInstanceId`；空句柄返回静态默认空身份引用。
     */
    [[nodiscard]] const ServiceInstanceId& Id() const noexcept;

    /**
     * @brief 同步阻塞等待目标服务上线（单调时钟超时）。
     *
     * @param timeout 最大等待时长（须 `>= 0ms`；`0ms` 表示立即检查是否已上线，未上线返回
     *                `kTimeout`）。
     * @return 服务已上线返回 `Result<void>::Ok()`；超时返回 `kTimeout`；代理未初始化或停机返回
     *         `kUnavailable`；在 `CommRuntime` 任意受管回调线程内调用或超时为负返回
     *         `kInvalidArgument`。
     * @warning 严禁在 `EventLoop` / `ThreadPool` / 传输接收线程等受管线程内调用，否则立即返回
     *          `kInvalidArgument` 防止自死锁。
     */
    [[nodiscard]] axon::core::Result<void> WaitForAvailable(
        axon::osal::Milliseconds timeout) noexcept;

    /**
     * @brief 强类型同步 Method RPC 调用（全尺寸两阶段零拷贝、稳态零堆分配）。
     *
     * @tparam Req 请求 DTO 类型（支持 `axon::serde` 序列化）。
     * @tparam Resp 响应 DTO 类型（支持 `axon::serde` 反序列化且可默认构造）。
     * @param method_name 目标方法名（`1..64B`，禁止 `__` 保留前缀与非法字符）。
     * @param req 请求 DTO 对象。
     * @param timeout 最大等待时长（`0ms` 表示采用 `ProxyOptions::default_rpc_timeout_ms`）。
     * @return 成功返回反序列化后的 `Resp`；受管线程自调用、方法名非法或超时为负返回
     *         `kInvalidArgument`；代理停机或服务离线返回 `kUnavailable`；超时返回 `kTimeout`；
     *         服务端鉴权/业务错误原样透传其 `ErrorCode`。
     */
    template <typename Req, typename Resp>
    [[nodiscard]] axon::core::Result<Resp> Call(
        std::string_view method_name, const Req& req,
        axon::osal::Milliseconds timeout = axon::osal::Milliseconds(0)) noexcept {
        std::shared_ptr<Impl> impl_ref = impl_;
        std::string_view rpc_service{};
        axon::comm::RpcClient* client = nullptr;
        const auto prep = PrepareRpcCall(impl_ref, method_name, timeout, true, rpc_service, client);
        if (!prep.HasValue()) {
            return axon::core::Result<Resp>::Err(prep.Error());
        }
        return client->TypedCall<Req, Resp>(rpc_service, method_name, req, prep.Value());
    }

    /**
     * @brief 强类型异步 Method RPC 调用（回调在 `EventLoop` 线程执行，须短时非阻塞）。
     *
     * @tparam Req 请求 DTO 类型（支持 `axon::serde` 序列化）。
     * @tparam Resp 响应 DTO 类型（支持 `axon::serde` 反序列化且可默认构造）。
     * @param method_name 目标方法名（`1..64B`，禁止 `__` 保留前缀与非法字符）。
     * @param req 请求 DTO 对象。
     * @param callback 异步结果回调（不能为空；同步返回错误时绝不触发）。
     * @param timeout 最大等待时长（`0ms` 表示采用 `ProxyOptions::default_rpc_timeout_ms`）。
     * @return 成功受理返回 `Result<void>::Ok()`；参数非法返回 `kInvalidArgument`；
     *         代理停机或服务离线返回 `kUnavailable`；内存分配失败返回 `kInternalError`。
     * @note 本接口封装 `axon::comm::RpcClient::TypedAsyncCall` 并接受 `std::function` 回调，
     *       请求载荷走两阶段零拷贝，但异步回调闭包封装允许控制面堆分配（不宣称零堆热路径）。
     */
    template <typename Req, typename Resp>
    [[nodiscard]] axon::core::Result<void> AsyncCall(
        std::string_view method_name, const Req& req,
        std::function<void(axon::core::Result<Resp>)> callback,
        axon::osal::Milliseconds timeout = axon::osal::Milliseconds(0)) noexcept {
        if (!callback) {
            return axon::core::Result<void>::Err(
                MakeSoaError(axon::core::StatusCode::kInvalidArgument));
        }

        std::shared_ptr<Impl> impl_ref = impl_;
        std::string_view rpc_service{};
        axon::comm::RpcClient* client = nullptr;
        const auto prep =
            PrepareRpcCall(impl_ref, method_name, timeout, false, rpc_service, client);
        if (!prep.HasValue()) {
            return axon::core::Result<void>::Err(prep.Error());
        }

        std::weak_ptr<Impl> weak_impl = impl_ref;
        std::function<void(axon::core::Result<Resp>)> guarded_cb{};
#if defined(__cpp_exceptions)
        try {
#endif
            guarded_cb = [weak_impl,
                          cb = std::move(callback)](axon::core::Result<Resp> result) noexcept {
                const auto owner = weak_impl.lock();
                if (owner == nullptr) {
                    return;
                }
                AsyncCallbackScope scope(owner);
                if (!scope.Entered()) {
                    return;
                }
#if defined(__cpp_exceptions)
                try {
#endif
                    cb(std::move(result));
#if defined(__cpp_exceptions)
                } catch (...) {
                    // 隔离客户端异步业务回调异常，防止跨越 noexcept 边界触发 std::terminate
                }
#endif
            };
#if defined(__cpp_exceptions)
        } catch (const std::bad_alloc&) {
            return axon::core::Result<void>::Err(
                MakeSoaError(axon::core::StatusCode::kInternalError));
        }
#endif

        return client->TypedAsyncCall<Req, Resp>(rpc_service, method_name, req, prep.Value(),
                                                 std::move(guarded_cb));
    }

    /**
     * @brief Fire-and-Forget 单向 Method 调用（无 ACK；服务离线时静默丢弃，稳态零堆两阶段零拷贝）。
     *
     * @tparam Req 请求 DTO 类型（支持 `axon::serde` 序列化）。
     * @param method_name 目标单向方法名（`1..64B`，禁止 `__` 保留前缀与非法字符）。
     * @param req 请求 DTO 对象。
     * @param qos 可选发布 QoS（`transport_name` 为空继承代理通信域，`codec` 统一继承代理线格式；
     *            可按方法配置 `e2e` 与 `lifespan_ms`）。
     * @return 服务离线时静默丢弃并返回 `Ok()`；服务在线时完成发布返回 `Ok()`；
     *         代理未初始化或停机返回 `kUnavailable`；参数非法或传输域失配返回 `kInvalidArgument`；
     *         冷路径首次创建缓存发布器内存不足返回 `kInternalError`。
     */
    template <typename Req>
    [[nodiscard]] axon::core::Result<void> CallOneWay(
        std::string_view method_name, const Req& req,
        const axon::comm::QosPolicy& qos = {}) noexcept {
        bool service_available = false;
        auto pub_res = ResolveOneWayPublisher(method_name, qos, service_available);
        if (!pub_res.HasValue()) {
            return axon::core::Result<void>::Err(pub_res.Error());
        }
        if (!service_available) {
            return axon::core::Result<void>::Ok();
        }
        const std::shared_ptr<axon::comm::Publisher>& pub = pub_res.Value();
        if (pub == nullptr || !pub->IsReady()) {
            return axon::core::Result<void>::Err(
                MakeSoaError(axon::core::StatusCode::kUnavailable));
        }

        const axon::serde::CodecConfig& codec = pub->Qos().codec;
        const auto size_res = axon::serde::CalcSerializedSize(req, codec);
        if (!size_res.HasValue()) {
            pub->RecordSerializeError();
            return axon::core::Result<void>::Err(size_res.Error());
        }

        auto loan_res = pub->Loan(size_res.Value());
        if (!loan_res.HasValue()) {
            return axon::core::Result<void>::Err(loan_res.Error());
        }
        axon::comm::LoanedBuffer loaned = std::move(loan_res.Value());
        const auto ser_res = axon::serde::SerializeTo(req, loaned.PayloadSpan(), codec);
        if (!ser_res.HasValue() || ser_res.Value() != loaned.Size()) {
            pub->RecordSerializeError();
            loaned.Abort();
            return axon::core::Result<void>::Err(
                !ser_res.HasValue() ? ser_res.Error()
                                    : MakeSoaError(axon::core::StatusCode::kSerializationFailed));
        }
        return pub->Commit(std::move(loaned));
    }

    /**
     * @brief 订阅强类型 Event（简洁值回调版本；启 E2E 时异常帧自动过滤不交付业务回调）。
     *
     * @tparam T 事件 DTO 类型（支持 `axon::serde` 反序列化且可默认构造）。
     * @param event_name 目标事件名（`1..64B`，禁止 `__` 保留前缀与非法字符）。
     * @param callback 事件值回调（不能为空）。
     * @param qos 可选订阅 QoS（`transport_name` 为空继承代理域，`codec` 统一继承代理线格式）。
     * @param state_cb 可选的非拥有订阅状态变更回调（受理后异步投递初始
     * `kSubscribing`/`kSubscribed`）。
     * @return 成功返回 `EventSubscription` 句柄；代理未初始化/停机或订阅数达上限返回
     *         `kUnavailable`，参数非法或传输域失配返回 `kInvalidArgument`，内存分配失败返回
     *         `kInternalError`。
     */
    template <typename T>
    [[nodiscard]] axon::core::Result<EventSubscription> SubscribeEvent(
        std::string_view event_name, std::function<void(const T&)> callback,
        const axon::comm::QosPolicy& qos = {}, SubscriptionStateCallback state_cb = {}) noexcept {
        if (impl_ == nullptr) {
            return axon::core::Result<EventSubscription>::Err(
                MakeSoaError(axon::core::StatusCode::kUnavailable));
        }
        if (!callback) {
            return axon::core::Result<EventSubscription>::Err(
                MakeSoaError(axon::core::StatusCode::kInvalidArgument));
        }

        const axon::serde::CodecConfig codec = ActiveCodecConfig();
        const bool e2e_enabled = qos.e2e.enabled;
        RawEventDispatchFn dispatcher{};
#if defined(__cpp_exceptions)
        try {
#endif
            dispatcher = [cb = std::move(callback), codec, e2e_enabled](
                             const axon::comm::FrameView& frame, E2ESmState) noexcept {
                if (e2e_enabled && frame.e2e_status != axon::comm::E2ECheckStatus::kOk &&
                    frame.e2e_status != axon::comm::E2ECheckStatus::kInitial) {
                    return;
                }
#if defined(__cpp_exceptions)
                try {
#endif
                    T value{};
                    const auto de_res = axon::serde::DeserializeFrom(frame.payload, value, codec);
                    if (!de_res.HasValue()) {
                        return;
                    }
                    cb(value);
#if defined(__cpp_exceptions)
                } catch (...) {
                    // 隔离事件值业务回调异常，防止跨越 noexcept 边界触发 std::terminate
                }
#endif
            };
#if defined(__cpp_exceptions)
        } catch (const std::bad_alloc&) {
            return axon::core::Result<EventSubscription>::Err(
                MakeSoaError(axon::core::StatusCode::kInternalError));
        }
#endif

        return SubscribeEventInternal(event_name, qos, false, E2ESmConfig{}, state_cb,
                                      std::move(dispatcher));
    }

    /**
     * @brief 订阅强类型 Event（完整 `Sample<T>` + `E2EStateMachine` 版本；异常帧仍触发回调且
     *        `value_valid == false`）。
     *
     * @tparam T 事件 DTO 类型（支持 `axon::serde` 反序列化且可默认构造）。
     * @param event_name 目标事件名（`1..64B`，禁止 `__` 保留前缀与非法字符）。
     * @param callback 样本回调（不能为空；收包驱动 `E2EStateMachine` 后同步交付 `Sample<T>`）。
     * @param qos 可选订阅 QoS（`transport_name` 为空继承代理域，`codec` 统一继承代理线格式；
     *            底层固定按 `kEventLoop` 保序派发以确保状态机单线程零锁安全）。
     * @param sm_cfg E2E 滑动窗口状态机门槛配置（各阈值须在合法区间内，否则返回
     *               `kInvalidArgument`）。
     * @param state_cb 可选的非拥有订阅状态变更回调（受理后异步投递初始状态）。
     * @return 成功返回 `EventSubscription` 句柄；参数非法返回 `kInvalidArgument`，
     *         未初始化/停机或超上限返回 `kUnavailable`，内存分配失败返回 `kInternalError`。
     */
    template <typename T>
    [[nodiscard]] axon::core::Result<EventSubscription> SubscribeEventSample(
        std::string_view event_name, std::function<void(const Sample<T>&)> callback,
        const axon::comm::QosPolicy& qos = {}, E2ESmConfig sm_cfg = {},
        SubscriptionStateCallback state_cb = {}) noexcept {
        if (impl_ == nullptr) {
            return axon::core::Result<EventSubscription>::Err(
                MakeSoaError(axon::core::StatusCode::kUnavailable));
        }
        if (!callback) {
            return axon::core::Result<EventSubscription>::Err(
                MakeSoaError(axon::core::StatusCode::kInvalidArgument));
        }

        const axon::serde::CodecConfig codec = ActiveCodecConfig();
        RawEventDispatchFn dispatcher{};
#if defined(__cpp_exceptions)
        try {
#endif
            dispatcher = [cb = std::move(callback), codec](const axon::comm::FrameView& frame,
                                                           E2ESmState sm_state) noexcept {
#if defined(__cpp_exceptions)
                try {
#endif
                    Sample<T> sample{};
                    sample.timestamp_ns = frame.header.timestamp_ns;
                    sample.sequence = frame.header.correlation_id;
                    sample.check_status = frame.e2e_status;
                    sample.sm_state = sm_state;
                    sample.value_valid = false;

                    if (frame.e2e_status == axon::comm::E2ECheckStatus::kOk ||
                        frame.e2e_status == axon::comm::E2ECheckStatus::kInitial) {
                        const auto de_res =
                            axon::serde::DeserializeFrom(frame.payload, sample.value, codec);
                        if (de_res.HasValue()) {
                            sample.value_valid = true;
                        } else {
                            sample.value = T{};
                        }
                    }
                    cb(sample);
#if defined(__cpp_exceptions)
                } catch (...) {
                    // 隔离事件样本回调异常，防止跨越 noexcept 边界触发 std::terminate
                }
#endif
            };
#if defined(__cpp_exceptions)
        } catch (const std::bad_alloc&) {
            return axon::core::Result<EventSubscription>::Err(
                MakeSoaError(axon::core::StatusCode::kInternalError));
        }
#endif

        return SubscribeEventInternal(event_name, qos, true, sm_cfg, state_cb,
                                      std::move(dispatcher));
    }

    /**
     * @brief 旁路查询指定事件当前 `E2EStateMachine` 健康状态（零堆分配）。
     *
     * @param event_name 目标事件逻辑名。
     * @return 若存在活跃的 `SubscribeEventSample` 订阅返回其当前 `E2ESmState`；
     *         未订阅、已退订或尚未收到帧时返回 `E2ESmState::kNoData`。
     */
    [[nodiscard]] E2ESmState GetE2EState(std::string_view event_name) const noexcept;

    /**
     * @brief 获取绑定到目标字段的强类型 `FieldProxy<T>` 代理句柄。
     *
     * @tparam T 字段业务值类型（须支持 `axon::serde` 序列化/反序列化且可默认构造）。
     * @param field_name 目标字段逻辑名（`1..58B`，禁止 `__` 保留前缀与非法字符）。
     * @param notifier_qos 可选默认 Notifier 订阅 QoS（在 `Subscribe` 未显式指定时生效）。
     * @return 返回强类型 `FieldProxy<T>` 句柄；若本代理未就绪或字段名/传输域非法，后续
     *         `Get`/`Set`/`Subscribe` 将确定性返回 `kUnavailable` 或 `kInvalidArgument`。
     * @note 若极端内存耗尽（OOM）导致内部状态分配失败，将返回空 `FieldProxy<T>` 句柄，
     *       后续读写操作确定性返回 `kUnavailable`。
     */
    template <typename T>
    [[nodiscard]] FieldProxy<T> Field(std::string_view field_name,
                                      const axon::comm::QosPolicy& notifier_qos = {}) noexcept;

    /**
     * @brief 停止代理（幂等）：注销发现监听、停止全部关联事件订阅、停止 `RpcClient` 与
     *        OneWay 发布器并同步排空在途回调（支持回调内自重入，不死锁）。
     *
     * @warning 若事件订阅显式配置了 `DispatchMode::kThreadPool` 多线程并发回调，严禁在并发
     *          回调线程间同时混用自重入 `EventSubscription::Stop()` 与 `ServiceProxy::Stop()`。
     */
    void Stop() noexcept;

private:
    friend class EventSubscription;
    template <typename T>
    friend class FieldProxy;
    struct Impl;

    using RawEventDispatchFn = std::function<void(const axon::comm::FrameView&, E2ESmState)>;

    /// @brief RAII 异步回调门卫：供头文件 `AsyncCall` 模板安全登记在途深度并支持自重入排空。
    class AsyncCallbackScope : private axon::core::NonMovable {
    public:
        explicit AsyncCallbackScope(std::shared_ptr<Impl> impl) noexcept;
        ~AsyncCallbackScope() noexcept;

        [[nodiscard]] bool Entered() const noexcept { return entered_; }

    private:
        std::shared_ptr<Impl> impl_{};
        detail::ProxyCallbackLink link_{};
        bool entered_{false};
    };

    explicit ServiceProxy(std::shared_ptr<Impl> impl) noexcept;

    [[nodiscard]] const axon::serde::CodecConfig& ActiveCodecConfig() const noexcept;

    [[nodiscard]] static const axon::serde::CodecConfig& CodecForImpl(
        const std::shared_ptr<Impl>& impl_ref) noexcept;

    [[nodiscard]] static std::uint64_t CurrentProviderEpoch(
        const std::shared_ptr<Impl>& impl_ref) noexcept;

    [[nodiscard]] static axon::core::StatusCode ValidateFieldSetup(
        const std::shared_ptr<Impl>& impl_ref, std::string_view field_name,
        const axon::comm::QosPolicy& notifier_qos) noexcept;

    [[nodiscard]] static axon::core::Result<axon::osal::Milliseconds> PrepareRpcCall(
        const std::shared_ptr<Impl>& impl_ref, std::string_view method_name,
        axon::osal::Milliseconds timeout, bool check_managed_thread,
        std::string_view& out_rpc_service, axon::comm::RpcClient*& out_client) noexcept;

    [[nodiscard]] static axon::core::Result<axon::osal::Milliseconds> PrepareFieldRpcCall(
        const std::shared_ptr<Impl>& impl_ref, std::string_view field_name, bool is_setter,
        axon::osal::Milliseconds timeout, char* method_buf, std::size_t method_buf_cap,
        std::string_view& out_rpc_service, std::string_view& out_method_name,
        axon::comm::RpcClient*& out_client) noexcept;

    [[nodiscard]] axon::core::Result<std::shared_ptr<axon::comm::Publisher>> ResolveOneWayPublisher(
        std::string_view method_name, const axon::comm::QosPolicy& qos,
        bool& out_service_available) noexcept;

    [[nodiscard]] static axon::core::Result<EventSubscription> SubscribeTopicCommon(
        const std::shared_ptr<Impl>& impl_ref, std::string_view symbol_name, bool is_field,
        const axon::comm::QosPolicy& qos, bool use_e2e_sm, const E2ESmConfig& sm_cfg,
        SubscriptionStateCallback state_cb, RawEventDispatchFn dispatcher) noexcept;

    [[nodiscard]] axon::core::Result<EventSubscription> SubscribeEventInternal(
        std::string_view event_name, const axon::comm::QosPolicy& qos, bool use_e2e_sm,
        const E2ESmConfig& sm_cfg, SubscriptionStateCallback state_cb,
        RawEventDispatchFn dispatcher) noexcept;

    [[nodiscard]] static axon::core::Result<EventSubscription> SubscribeFieldInternal(
        const std::shared_ptr<Impl>& impl_ref, std::string_view field_name,
        const axon::comm::QosPolicy& qos, bool use_e2e_sm, const E2ESmConfig& sm_cfg,
        SubscriptionStateCallback state_cb, RawEventDispatchFn dispatcher) noexcept;

    std::shared_ptr<Impl> impl_{};
};

/**
 * @brief SOA 强类型 Field 消费端代理句柄（独占移动语义，支持 `Get` / `Set` / `Subscribe`）。
 *
 * @tparam T 字段业务值类型（须支持 `axon::serde` 序列化/反序列化且可默认构造）。
 * @details 内部记录当前 `provider_epoch` 与已见最高 `FieldValue<T>::version`：
 *          - Notifier 到达的乱序旧版本（`version <= 已见版本`）将被自动丢弃；
 *          - 服务端以更高 `provider_epoch` 重启后，本地版本水位自动清零，可重新同步初值。
 */
template <typename T>
class FieldProxy : private axon::core::NonCopyable {
public:
    /// @brief 构造空字段代理句柄（不可用，须通过 `ServiceProxy::Field<T>()` 获取）。
    FieldProxy() noexcept = default;

    /**
     * @brief 移动构造函数，接管源字段代理句柄所有权。
     *
     * @param other 待转移所有权的源 `FieldProxy` 对象。
     */
    FieldProxy(FieldProxy&& other) noexcept : state_(std::move(other.state_)) {}

    /**
     * @brief 移动赋值运算符，先停止当前字段代理再接管源句柄所有权。
     *
     * @param other 待转移所有权的源 `FieldProxy` 对象。
     * @return 当前对象自身引用。
     */
    FieldProxy& operator=(FieldProxy&& other) noexcept {
        if (this != &other) {
            Stop();
            state_ = std::move(other.state_);
        }
        return *this;
    }

    /// @brief 析构函数，自动调用 `Stop()` 静默回调并阻止后续调用。
    ~FieldProxy() noexcept { Stop(); }

    /**
     * @brief 同步拉取服务端最新 `FieldValue<T>` 快照并更新本地版本水位。
     *
     * @param timeout 最大等待时长（`0ms` 表示使用所属 `ServiceProxy` 默认超时）。
     * @return 成功返回服务端权威 `FieldValue<T>`；受管回调线程内调用、字段名非法或超时为负
     *         返回 `kInvalidArgument`；代理/字段停机或服务离线返回 `kUnavailable`；
     *         超时返回 `kTimeout`；鉴权失败原样透传 `kUnauthorized`/`kPermissionDenied`。
     */
    [[nodiscard]] axon::core::Result<FieldValue<T>> Get(
        axon::osal::Milliseconds timeout = axon::osal::Milliseconds(0)) noexcept {
        const std::shared_ptr<State> state = state_;
        if (state == nullptr) {
            return axon::core::Result<FieldValue<T>>::Err(
                MakeSoaError(axon::core::StatusCode::kUnavailable));
        }
        if (state->init_error != axon::core::StatusCode::kOk) {
            return axon::core::Result<FieldValue<T>>::Err(MakeSoaError(state->init_error));
        }
        if (state->stopped.load(std::memory_order_acquire)) {
            return axon::core::Result<FieldValue<T>>::Err(
                MakeSoaError(axon::core::StatusCode::kUnavailable));
        }
        const auto proxy_impl = state->proxy_impl.lock();
        std::array<char, 64U> method_buf{};
        std::string_view rpc_service{};
        std::string_view method_name{};
        axon::comm::RpcClient* client = nullptr;
        const auto prep = ServiceProxy::PrepareFieldRpcCall(
            proxy_impl, state->NameView(), false, timeout, method_buf.data(), method_buf.size(),
            rpc_service, method_name, client);
        if (!prep.HasValue()) {
            return axon::core::Result<FieldValue<T>>::Err(prep.Error());
        }

        const std::uint64_t epoch_before = ServiceProxy::CurrentProviderEpoch(proxy_impl);
        const detail::EmptyFieldGetRequest empty_req{};
        auto resp = client->TypedCall<detail::EmptyFieldGetRequest, FieldValue<T>>(
            rpc_service, method_name, empty_req, prep.Value());
        if (resp.HasValue()) {
            const std::uint64_t epoch_after = ServiceProxy::CurrentProviderEpoch(proxy_impl);
            RecordRpcVersion(state, epoch_before, epoch_after, resp.Value().provider_epoch,
                             resp.Value().version);
        }
        return resp;
    }

    /**
     * @brief 同步请求修改服务端字段值，成功时返回服务端采纳后的权威 `FieldValue<T>`。
     *
     * @param requested 客户端期望设置的新业务值。
     * @param timeout 最大等待时长（`0ms` 表示使用所属 `ServiceProxy` 默认超时）。
     * @return 成功返回采纳后的 `FieldValue<T>`；只读字段或无权限返回 `kPermissionDenied`，
     *         令牌失效返回 `kUnauthorized`，受管回调线程调用或参数非法返回 `kInvalidArgument`，
     *         服务离线或已停机返回 `kUnavailable`，超时返回 `kTimeout`。
     */
    [[nodiscard]] axon::core::Result<FieldValue<T>> Set(
        const T& requested,
        axon::osal::Milliseconds timeout = axon::osal::Milliseconds(0)) noexcept {
        const std::shared_ptr<State> state = state_;
        if (state == nullptr) {
            return axon::core::Result<FieldValue<T>>::Err(
                MakeSoaError(axon::core::StatusCode::kUnavailable));
        }
        if (state->init_error != axon::core::StatusCode::kOk) {
            return axon::core::Result<FieldValue<T>>::Err(MakeSoaError(state->init_error));
        }
        if (state->stopped.load(std::memory_order_acquire)) {
            return axon::core::Result<FieldValue<T>>::Err(
                MakeSoaError(axon::core::StatusCode::kUnavailable));
        }
        const auto proxy_impl = state->proxy_impl.lock();
        std::array<char, 64U> method_buf{};
        std::string_view rpc_service{};
        std::string_view method_name{};
        axon::comm::RpcClient* client = nullptr;
        const auto prep = ServiceProxy::PrepareFieldRpcCall(
            proxy_impl, state->NameView(), true, timeout, method_buf.data(), method_buf.size(),
            rpc_service, method_name, client);
        if (!prep.HasValue()) {
            return axon::core::Result<FieldValue<T>>::Err(prep.Error());
        }

        const std::uint64_t epoch_before = ServiceProxy::CurrentProviderEpoch(proxy_impl);
        auto resp = client->TypedCall<T, FieldValue<T>>(rpc_service, method_name, requested,
                                                        prep.Value());
        if (resp.HasValue()) {
            const std::uint64_t epoch_after = ServiceProxy::CurrentProviderEpoch(proxy_impl);
            RecordRpcVersion(state, epoch_before, epoch_after, resp.Value().provider_epoch,
                             resp.Value().version);
        }
        return resp;
    }

    /**
     * @brief 订阅字段 Notifier 变更流（自动过滤乱序旧版本，启 E2E 时过滤异常帧）。
     *
     * @param callback 字段更新回调（不能为空，仅当版本号严格递增时交付）。
     * @param qos 可选订阅 QoS（未指定项自动继承 `Field()` 传入的 `notifier_qos`）。
     * @param state_cb 可选非拥有订阅状态变更回调。
     * @return 成功返回 `EventSubscription` 句柄；参数非法返回 `kInvalidArgument`，
     *         代理/字段已停机或超订阅上限返回 `kUnavailable`，内存不足返回 `kInternalError`。
     */
    [[nodiscard]] axon::core::Result<EventSubscription> Subscribe(
        std::function<void(const FieldValue<T>&)> callback, const axon::comm::QosPolicy& qos = {},
        SubscriptionStateCallback state_cb = {}) noexcept {
        const std::shared_ptr<State> state = state_;
        if (state == nullptr) {
            return axon::core::Result<EventSubscription>::Err(
                MakeSoaError(axon::core::StatusCode::kUnavailable));
        }
        if (state->init_error != axon::core::StatusCode::kOk) {
            return axon::core::Result<EventSubscription>::Err(MakeSoaError(state->init_error));
        }
        if (state->stopped.load(std::memory_order_acquire)) {
            return axon::core::Result<EventSubscription>::Err(
                MakeSoaError(axon::core::StatusCode::kUnavailable));
        }
        if (!callback) {
            return axon::core::Result<EventSubscription>::Err(
                MakeSoaError(axon::core::StatusCode::kInvalidArgument));
        }
        const auto proxy_impl = state->proxy_impl.lock();
        if (proxy_impl == nullptr) {
            return axon::core::Result<EventSubscription>::Err(
                MakeSoaError(axon::core::StatusCode::kUnavailable));
        }

        axon::comm::QosPolicy merged_qos{};
#if defined(__cpp_exceptions)
        try {
#endif
            merged_qos = MergeNotifierQos(state->default_notifier_qos, qos);
#if defined(__cpp_exceptions)
        } catch (const std::bad_alloc&) {
            return axon::core::Result<EventSubscription>::Err(
                MakeSoaError(axon::core::StatusCode::kInternalError));
        }
#endif

        const axon::serde::CodecConfig codec = ServiceProxy::CodecForImpl(proxy_impl);
        const bool e2e_enabled = merged_qos.e2e.enabled;
        std::shared_ptr<SubVersionTracker> sub_tracker{};
        std::weak_ptr<State> weak_state = state;
        std::weak_ptr<ServiceProxy::Impl> weak_proxy = proxy_impl;
        ServiceProxy::RawEventDispatchFn dispatcher{};
#if defined(__cpp_exceptions)
        try {
#endif
            sub_tracker = std::make_shared<SubVersionTracker>();
            dispatcher = [cb = std::move(callback), codec, e2e_enabled, weak_state, weak_proxy,
                          sub_tracker](const axon::comm::FrameView& frame, E2ESmState) noexcept {
                const auto st = weak_state.lock();
                const auto px = weak_proxy.lock();
                if (st == nullptr || px == nullptr) {
                    return;
                }
                ScopedCallbackGuard cb_guard(st);
                if (!cb_guard.entered) {
                    return;
                }
                if (e2e_enabled && frame.e2e_status != axon::comm::E2ECheckStatus::kOk &&
                    frame.e2e_status != axon::comm::E2ECheckStatus::kInitial) {
                    return;
                }
#if defined(__cpp_exceptions)
                try {
#endif
                    FieldValue<T> fv{};
                    const auto de_res = axon::serde::DeserializeFrom(frame.payload, fv, codec);
                    if (!de_res.HasValue()) {
                        return;
                    }
                    const std::uint64_t effective_epoch =
                        (fv.provider_epoch != 0U) ? fv.provider_epoch
                                                  : ServiceProxy::CurrentProviderEpoch(px);
                    if (!AcceptNotifierVersion(st, sub_tracker, effective_epoch, fv.version)) {
                        return;
                    }
                    cb(fv);
#if defined(__cpp_exceptions)
                } catch (...) {
                    // 隔离字段 Notifier 业务回调异常，防止跨越 noexcept 边界
                }
#endif
            };
#if defined(__cpp_exceptions)
        } catch (const std::bad_alloc&) {
            return axon::core::Result<EventSubscription>::Err(
                MakeSoaError(axon::core::StatusCode::kInternalError));
        }
#endif

        return ServiceProxy::SubscribeFieldInternal(proxy_impl, state->NameView(), merged_qos,
                                                    false, E2ESmConfig{}, state_cb,
                                                    std::move(dispatcher));
    }

    /**
     * @brief 订阅带 `E2EStateMachine` 状态的字段 Notifier 变更流（有效帧自动过滤旧版本）。
     *
     * @param callback 样本回调（不能为空；E2E 异常帧仍触发回调且 `value_valid == false`）。
     * @param qos 可选订阅 QoS（未指定项自动继承 `Field()` 传入的 `notifier_qos`）。
     * @param sm_cfg E2E 滑动窗口状态机门槛配置（须位于合法区间内）。
     * @param state_cb 可选非拥有订阅状态变更回调。
     * @return 成功返回 `EventSubscription` 句柄；参数非法返回 `kInvalidArgument`，
     *         代理/字段已停机或超订阅上限返回 `kUnavailable`，内存不足返回 `kInternalError`。
     */
    [[nodiscard]] axon::core::Result<EventSubscription> SubscribeSample(
        std::function<void(const Sample<FieldValue<T>>&)> callback,
        const axon::comm::QosPolicy& qos = {}, E2ESmConfig sm_cfg = {},
        SubscriptionStateCallback state_cb = {}) noexcept {
        const std::shared_ptr<State> state = state_;
        if (state == nullptr) {
            return axon::core::Result<EventSubscription>::Err(
                MakeSoaError(axon::core::StatusCode::kUnavailable));
        }
        if (state->init_error != axon::core::StatusCode::kOk) {
            return axon::core::Result<EventSubscription>::Err(MakeSoaError(state->init_error));
        }
        if (state->stopped.load(std::memory_order_acquire)) {
            return axon::core::Result<EventSubscription>::Err(
                MakeSoaError(axon::core::StatusCode::kUnavailable));
        }
        if (!callback) {
            return axon::core::Result<EventSubscription>::Err(
                MakeSoaError(axon::core::StatusCode::kInvalidArgument));
        }
        const auto proxy_impl = state->proxy_impl.lock();
        if (proxy_impl == nullptr) {
            return axon::core::Result<EventSubscription>::Err(
                MakeSoaError(axon::core::StatusCode::kUnavailable));
        }

        axon::comm::QosPolicy merged_qos{};
#if defined(__cpp_exceptions)
        try {
#endif
            merged_qos = MergeNotifierQos(state->default_notifier_qos, qos);
#if defined(__cpp_exceptions)
        } catch (const std::bad_alloc&) {
            return axon::core::Result<EventSubscription>::Err(
                MakeSoaError(axon::core::StatusCode::kInternalError));
        }
#endif

        const axon::serde::CodecConfig codec = ServiceProxy::CodecForImpl(proxy_impl);
        std::shared_ptr<SubVersionTracker> sub_tracker{};
        std::weak_ptr<State> weak_state = state;
        std::weak_ptr<ServiceProxy::Impl> weak_proxy = proxy_impl;
        ServiceProxy::RawEventDispatchFn dispatcher{};
#if defined(__cpp_exceptions)
        try {
#endif
            sub_tracker = std::make_shared<SubVersionTracker>();
            dispatcher = [cb = std::move(callback), codec, weak_state, weak_proxy, sub_tracker](
                             const axon::comm::FrameView& frame, E2ESmState sm_state) noexcept {
                const auto st = weak_state.lock();
                const auto px = weak_proxy.lock();
                if (st == nullptr || px == nullptr) {
                    return;
                }
                ScopedCallbackGuard cb_guard(st);
                if (!cb_guard.entered) {
                    return;
                }
#if defined(__cpp_exceptions)
                try {
#endif
                    Sample<FieldValue<T>> sample{};
                    sample.timestamp_ns = frame.header.timestamp_ns;
                    sample.sequence = frame.header.correlation_id;
                    sample.check_status = frame.e2e_status;
                    sample.sm_state = sm_state;
                    sample.value_valid = false;

                    if (frame.e2e_status == axon::comm::E2ECheckStatus::kOk ||
                        frame.e2e_status == axon::comm::E2ECheckStatus::kInitial) {
                        const auto de_res =
                            axon::serde::DeserializeFrom(frame.payload, sample.value, codec);
                        if (de_res.HasValue()) {
                            const std::uint64_t effective_epoch =
                                (sample.value.provider_epoch != 0U)
                                    ? sample.value.provider_epoch
                                    : ServiceProxy::CurrentProviderEpoch(px);
                            if (!AcceptNotifierVersion(st, sub_tracker, effective_epoch,
                                                       sample.value.version)) {
                                return;
                            }
                            sample.value_valid = true;
                        } else {
                            sample.value = FieldValue<T>{};
                        }
                    }
                    cb(sample);
#if defined(__cpp_exceptions)
                } catch (...) {
                    // 隔离字段样本回调异常，防止跨越 noexcept 边界
                }
#endif
            };
#if defined(__cpp_exceptions)
        } catch (const std::bad_alloc&) {
            return axon::core::Result<EventSubscription>::Err(
                MakeSoaError(axon::core::StatusCode::kInternalError));
        }
#endif

        return ServiceProxy::SubscribeFieldInternal(proxy_impl, state->NameView(), merged_qos, true,
                                                    sm_cfg, state_cb, std::move(dispatcher));
    }

    /// @brief 显式停止本字段代理并同步排空在途字段回调（幂等，支持自重入不死锁）。
    void Stop() noexcept {
        const std::shared_ptr<State> state = state_;
        if (state == nullptr) {
            return;
        }
        const std::size_t self_cbs = detail::CountActiveFieldProxyCallbacks(state.get());
        axon::osal::UniqueLock lock(state->mutex);
        state->stopped.store(true, std::memory_order_release);
        state->drain_cv.Wait(lock, [&state, self_cbs]() noexcept {
            return state->inflight_callbacks <= self_cbs;
        });
    }

    /**
     * @brief 获取本字段代理绑定的字段逻辑名只读视图。
     *
     * @return 有效句柄返回字段名视图；空句柄返回空视图。
     */
    [[nodiscard]] std::string_view FieldName() const noexcept {
        return (state_ != nullptr) ? state_->NameView() : std::string_view{};
    }

private:
    friend class ServiceProxy;

    static constexpr std::size_t kMaxFieldNameBytes = 58U;

    struct State {
        std::weak_ptr<ServiceProxy::Impl> proxy_impl{};
        std::array<char, kMaxFieldNameBytes> name_buf{};
        std::uint8_t name_len{0U};
        axon::comm::QosPolicy default_notifier_qos{};
        axon::core::StatusCode init_error{axon::core::StatusCode::kOk};
        mutable axon::osal::Mutex mutex{};
        axon::osal::ConditionVariable drain_cv{};
        std::uint64_t last_seen_epoch{0U};
        std::uint64_t last_seen_version{0U};
        std::size_t inflight_callbacks{0U};
        std::atomic<bool> stopped{false};

        [[nodiscard]] std::string_view NameView() const noexcept {
            return std::string_view(name_buf.data(), name_len);
        }
    };

    struct ScopedCallbackGuard : private axon::core::NonMovable {
        std::shared_ptr<State> st{};
        detail::ProxyCallbackLink link{};
        bool entered{false};

        explicit ScopedCallbackGuard(const std::shared_ptr<State>& s) noexcept : st(s) {
            {
                axon::osal::LockGuard<axon::osal::Mutex> guard(st->mutex);
                if (st->stopped.load(std::memory_order_acquire)) {
                    return;
                }
                ++st->inflight_callbacks;
            }
            link.impl_ptr = st.get();
            link.prev = detail::ActiveFieldProxyCallbackHead();
            detail::ActiveFieldProxyCallbackHead() = &link;
            entered = true;
        }

        ~ScopedCallbackGuard() noexcept {
            if (!entered) {
                return;
            }
            detail::ActiveFieldProxyCallbackHead() = link.prev;
            {
                axon::osal::LockGuard<axon::osal::Mutex> guard(st->mutex);
                --st->inflight_callbacks;
            }
            st->drain_cv.NotifyAll();
        }
    };

    explicit FieldProxy(std::shared_ptr<State> state) noexcept : state_(std::move(state)) {}

    [[nodiscard]] static axon::comm::QosPolicy MergeNotifierQos(
        const axon::comm::QosPolicy& base_qos, const axon::comm::QosPolicy& override_qos) {
        axon::comm::QosPolicy merged = override_qos;
        if (merged.transport_name.empty()) {
            merged.transport_name = base_qos.transport_name;
        }
        if (!merged.e2e.enabled && base_qos.e2e.enabled) {
            merged.e2e = base_qos.e2e;
        }
        if (merged.lifespan_ms == 0U && base_qos.lifespan_ms != 0U) {
            merged.lifespan_ms = base_qos.lifespan_ms;
        }
        return merged;
    }

    struct SubVersionTracker {
        axon::osal::Mutex mutex{};
        std::uint64_t last_seen_epoch{0U};
        std::uint64_t last_seen_version{0U};
    };

    static void RecordRpcVersion(const std::shared_ptr<State>& state, std::uint64_t epoch_before,
                                 std::uint64_t epoch_after, std::uint64_t frame_epoch,
                                 std::uint64_t version) noexcept {
        axon::osal::LockGuard<axon::osal::Mutex> guard(state->mutex);
        const std::uint64_t resp_epoch =
            (frame_epoch != 0U) ? frame_epoch : ((epoch_before == epoch_after) ? epoch_after : 0U);
        if (epoch_after > state->last_seen_epoch) {
            state->last_seen_epoch = epoch_after;
            state->last_seen_version = 0U;
        }
        if (resp_epoch != 0U) {
            if (resp_epoch < state->last_seen_epoch) {
                // 迟到的旧代次 RPC 响应：禁止污染当前更高代次水位
                return;
            }
            if (resp_epoch > state->last_seen_epoch) {
                state->last_seen_epoch = resp_epoch;
                state->last_seen_version = version;
                return;
            }
            if (version > state->last_seen_version) {
                state->last_seen_version = version;
            }
            return;
        }
        if (epoch_before != epoch_after) {
            return;
        }
        if (version > state->last_seen_version) {
            state->last_seen_version = version;
        }
    }

    [[nodiscard]] static bool AcceptNotifierVersion(const std::shared_ptr<State>& state,
                                                    const std::shared_ptr<SubVersionTracker>& sub,
                                                    std::uint64_t effective_epoch,
                                                    std::uint64_t version) noexcept {
        if (version == 0U) {
            return false;
        }
        std::uint64_t rpc_floor = 0U;
        {
            axon::osal::LockGuard<axon::osal::Mutex> guard(state->mutex);
            if (effective_epoch != 0U) {
                if (effective_epoch < state->last_seen_epoch) {
                    return false;
                }
                if (effective_epoch > state->last_seen_epoch) {
                    state->last_seen_epoch = effective_epoch;
                    state->last_seen_version = 0U;
                }
            }
            if (effective_epoch == 0U || effective_epoch == state->last_seen_epoch) {
                rpc_floor = state->last_seen_version;
            }
        }
        axon::osal::LockGuard<axon::osal::Mutex> sub_guard(sub->mutex);
        if (effective_epoch != 0U) {
            if (effective_epoch < sub->last_seen_epoch) {
                return false;
            }
            if (effective_epoch > sub->last_seen_epoch) {
                sub->last_seen_epoch = effective_epoch;
                sub->last_seen_version = 0U;
            }
        }
        if (version <= sub->last_seen_version || version < rpc_floor) {
            return false;
        }
        sub->last_seen_version = version;
        return true;
    }

    std::shared_ptr<State> state_{};
};

/**
 * @brief `ServiceProxy::Field<T>()` 成员模板内联定义。
 *
 * @tparam T 字段业务值类型。
 * @param field_name 目标字段名（`1..58B`）。
 * @param notifier_qos 可选默认 Notifier 订阅 QoS。
 * @return 返回绑定到该字段的 `FieldProxy<T>` 句柄。
 */
template <typename T>
FieldProxy<T> ServiceProxy::Field(std::string_view field_name,
                                  const axon::comm::QosPolicy& notifier_qos) noexcept {
    const std::shared_ptr<Impl> impl_ref = impl_;
    const axon::core::StatusCode err = ValidateFieldSetup(impl_ref, field_name, notifier_qos);

    using FieldState = typename FieldProxy<T>::State;
    std::shared_ptr<FieldState> state{};
#if defined(__cpp_exceptions)
    try {
#endif
        state = std::make_shared<FieldState>();
        state->proxy_impl = impl_ref;
        state->init_error = err;
        if (err == axon::core::StatusCode::kOk) {
            const std::size_t n =
                (field_name.size() <= state->name_buf.size()) ? field_name.size()
                                                              : state->name_buf.size();
            if (n > 0U) {
                std::memcpy(state->name_buf.data(), field_name.data(), n);
            }
            state->name_len = static_cast<std::uint8_t>(n);
            state->default_notifier_qos = notifier_qos;
        }
#if defined(__cpp_exceptions)
    } catch (const std::bad_alloc&) {
        return FieldProxy<T>{};
    }
#endif
    return FieldProxy<T>(std::move(state));
}

}  // namespace axon::soa
