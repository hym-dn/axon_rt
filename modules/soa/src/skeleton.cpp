/**
 * @file skeleton.cpp
 * @brief `axon::soa::ServiceSkeleton` 服务提供端骨架核心实现（Batch 3A）。
 *
 * @details **核心并发与零堆设计**：
 *          1. **严格单向无环锁序（绝不持内部锁跨层调用）**：
 *             - `Impl::mutex` 仅用于短临界区状态机迁移、方法名去重登记与 `CallbackGate` 计数；
 *             - 所有 `ServiceDiscovery`（`OfferService`/`StopOfferService`/`ResetOfferInterval`）、
 *               `axon::comm`（`RegisterMethod`/`CreateSubscriber`/`Stop`）及外部回调
 *               （`IServiceAccessController`/`Handler`/`E2EErrorCallback`）均严格在锁外执行；
 *             - 生命周期过渡态 `kOffering` / `kStoppingOffer` 与 `active_registrations` /
 *               `active_discovery_ops` 配合 `state_cv` 串行化并发控制操作，消除 TOCTOU 竞态。
 *          2. **热路径零堆分配**：
 *             - `FixedSymbolName`（64B）与 `FixedTopicName`（256B）均为平凡可拷贝定长内联槽；
 *             - 入站 RPC 构造 `CallContext`/`AccessRequest`、执行 IAM 裁决及 OneWay 上报
 *               `E2EErrorView` 全程零动态分配（即便名称 >32B 绕过全平台 SSO）。
 *          3. **闭嘴原则与自重入排空**：
 *             - `ScopedCallbackGuard` 结合 `thread_local ActiveSkeletonCallbackFrame` 精准识别
 *               当前线程是否处于自身回调内，防止回调内调用 `Stop()` 发生自死锁。
 */

#include <axon/soa/skeleton.h>

#include <axon/core/assert.h>
#include <axon/osal/sync.h>

#include "routing.h"
#include "validation.h"

#include <algorithm>
#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <new>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

namespace axon::soa {

namespace {

/// @brief 骨架内部生命周期状态机（用于无跨锁调用的串行化保护）。
enum class SkeletonState : std::uint8_t {
    kIdle = 0U,           ///< 已就绪但未 Offer，允许注册 Method / OneWay
    kOffering = 1U,       ///< 正在锁外调用 `ServiceDiscovery::OfferService()`
    kOffered = 2U,        ///< 已上线接单，禁止继续注册新 Method / OneWay
    kStoppingOffer = 3U,  ///< 正在锁外调用 `ServiceDiscovery::StopOfferService()`
    kStopping = 4U,       ///< 正在执行完整 `Stop()` 停机与回调排空
    kStopped = 5U,        ///< 已完全停机
};

/// @brief 64B 定长符号槽（平凡可拷贝，供 RPC 热路径只读 `std::string_view` 绑定，0 堆分配）。
struct FixedSymbolName {
    std::array<char, detail::kMaxIdentifierLen> data{};
    std::uint8_t len{0U};
    void Assign(std::string_view sv) noexcept {
        const std::size_t n = (sv.size() <= data.size()) ? sv.size() : data.size();
        if (n > 0U) {
            std::memcpy(data.data(), sv.data(), n);
        }
        len = static_cast<std::uint8_t>(n);
    }
    [[nodiscard]] std::string_view View() const noexcept {
        return std::string_view(data.data(), len);
    }
};
static_assert(std::is_trivially_copyable_v<FixedSymbolName>,
              "FixedSymbolName 必须保持平凡可拷贝，确保热路径视图零堆分配");

/// @brief 256B 定长主题槽（平凡可拷贝，供 OneWay E2E 异常热路径零堆视图绑定）。
struct FixedTopicName {
    std::array<char, detail::kRouteStackBufSize> data{};
    std::uint16_t len{0U};
    void Assign(std::string_view sv) noexcept {
        const std::size_t n = (sv.size() <= data.size()) ? sv.size() : data.size();
        if (n > 0U) {
            std::memcpy(data.data(), sv.data(), n);
        }
        len = static_cast<std::uint16_t>(n);
    }
    [[nodiscard]] std::string_view View() const noexcept {
        return std::string_view(data.data(), len);
    }
};
static_assert(std::is_trivially_copyable_v<FixedTopicName>,
              "FixedTopicName 必须保持平凡可拷贝，确保 OneWay E2E 异常视图零堆分配");

/// @brief 线程局部在途回调栈帧，用于在 `Stop()` 排空时精准扣除当前线程自身回调重入深度。
struct ActiveSkeletonCallbackFrame {
    const void* impl_ptr{nullptr};
    ActiveSkeletonCallbackFrame* prev{nullptr};
};
thread_local ActiveSkeletonCallbackFrame* g_active_skeleton_cb = nullptr;
thread_local ActiveSkeletonCallbackFrame* g_active_e2e_cb = nullptr;

[[nodiscard]] std::size_t CountActiveFramesOnCurrentThread(const ActiveSkeletonCallbackFrame* head,
                                                           const void* impl_ptr) noexcept {
    std::size_t count = 0U;
    for (const ActiveSkeletonCallbackFrame* cur = head; cur != nullptr; cur = cur->prev) {
        if (cur->impl_ptr == impl_ptr) {
            ++count;
        }
    }
    return count;
}

[[nodiscard]] std::size_t CountActiveCallbacksOnCurrentThread(const void* impl_ptr) noexcept {
    return CountActiveFramesOnCurrentThread(g_active_skeleton_cb, impl_ptr);
}

[[nodiscard]] std::size_t CountActiveE2ECallbacksOnCurrentThread(const void* impl_ptr) noexcept {
    return CountActiveFramesOnCurrentThread(g_active_e2e_cb, impl_ptr);
}

[[nodiscard]] std::string_view NormalizeTransportName(std::string_view name) noexcept {
    return (name == axon::comm::CommRuntime::kDefaultTransportName) ? std::string_view{} : name;
}

[[nodiscard]] bool IsValidWireFormat(axon::serde::WireFormat fmt) noexcept {
    return static_cast<std::uint8_t>(fmt) <=
           static_cast<std::uint8_t>(axon::serde::WireFormat::kSomeIpTlv);
}

[[nodiscard]] bool IsValidOfferInterval(axon::osal::Milliseconds interval) noexcept {
    const auto ms = interval.count();
    return ms >= static_cast<std::int64_t>(detail::kMinOfferIntervalMs) &&
           ms <= static_cast<std::int64_t>(detail::kMaxOfferIntervalMs);
}

[[nodiscard]] bool ContainsName(const std::vector<FixedSymbolName>& list,
                                std::string_view name) noexcept {
    for (const auto& item : list) {
        if (item.View() == name) {
            return true;
        }
    }
    return false;
}

void EraseName(std::vector<FixedSymbolName>& list, std::string_view name) noexcept {
    for (std::size_t i = 0U; i < list.size(); ++i) {
        if (list[i].View() == name) {
            list[i] = list.back();
            list.pop_back();
            return;
        }
    }
}

}  // namespace

struct ServiceSkeleton::Impl {
    axon::comm::CommRuntime* runtime{nullptr};
    ServiceDiscovery* discovery{nullptr};
    ServiceInstanceId id{};
    FixedSymbolName service_name_fixed{};
    axon::comm::QosPolicy rpc_qos{};
    std::shared_ptr<IServiceAccessController> access_controller{};
    axon::comm::RpcServer rpc_server{};

    mutable axon::osal::Mutex mutex{};
    axon::osal::ConditionVariable state_cv{};
    axon::osal::ConditionVariable drain_cv{};

    SkeletonState state{SkeletonState::kIdle};
    std::atomic<bool> offered_atomic{false};
    std::atomic<std::uint64_t> offer_epoch_atomic{0U};
    OfferHandle offer_handle{};
    std::size_t active_registrations{0U};
    std::size_t active_discovery_ops{0U};
    std::size_t inflight_callbacks{0U};
    std::size_t inflight_e2e_callbacks{0U};
    E2EErrorCallback e2e_error_cb{};

    std::vector<FixedSymbolName> registered_rpc_methods{};
    std::vector<FixedSymbolName> registered_oneway_methods{};
    std::vector<FixedSymbolName> registered_events{};
    std::vector<FixedSymbolName> registered_fields{};
    std::vector<axon::comm::Subscriber> oneway_subscribers{};
    std::atomic<std::uint64_t> reply_errors{0U};

    /// @brief RAII 回调门卫：入口检查停机态并登记在途深度，析构时精确出栈并唤醒 `drain_cv`。
    class ScopedCallbackGuard : private axon::core::NonMovable {
    public:
        explicit ScopedCallbackGuard(const std::shared_ptr<Impl>& impl) noexcept : impl_(impl) {
            if (impl_ == nullptr) {
                return;
            }
            {
                axon::osal::LockGuard<axon::osal::Mutex> guard(impl_->mutex);
                if (impl_->state == SkeletonState::kStopping ||
                    impl_->state == SkeletonState::kStopped) {
                    return;
                }
                ++impl_->inflight_callbacks;
            }
            frame_.impl_ptr = impl_.get();
            frame_.prev = g_active_skeleton_cb;
            g_active_skeleton_cb = &frame_;
            entered_ = true;
        }

        ~ScopedCallbackGuard() noexcept {
            if (!entered_) {
                return;
            }
            AXON_ASSERT(g_active_skeleton_cb == &frame_);
            g_active_skeleton_cb = frame_.prev;
            bool should_notify = false;
            {
                axon::osal::LockGuard<axon::osal::Mutex> guard(impl_->mutex);
                AXON_ASSERT(impl_->inflight_callbacks > 0U);
                --impl_->inflight_callbacks;
                if (impl_->state == SkeletonState::kStopping ||
                    impl_->state == SkeletonState::kStopped) {
                    should_notify = true;
                }
            }
            if (should_notify) {
                impl_->drain_cv.NotifyAll();
            }
        }

        [[nodiscard]] bool Entered() const noexcept { return entered_; }

    private:
        std::shared_ptr<Impl> impl_{};
        ActiveSkeletonCallbackFrame frame_{};
        bool entered_{false};
    };

    /// @brief RAII E2E 回调门卫：保证 `SetE2EErrorHandler()` 清除/替换前同步排空在途调用。
    class ScopedE2ECallbackGuard : private axon::core::NonMovable {
    public:
        explicit ScopedE2ECallbackGuard(const std::shared_ptr<Impl>& impl) noexcept : impl_(impl) {
            if (impl_ == nullptr) {
                return;
            }
            {
                axon::osal::LockGuard<axon::osal::Mutex> guard(impl_->mutex);
                if (!impl_->e2e_error_cb.IsValid()) {
                    return;
                }
                cb_ = impl_->e2e_error_cb;
                ++impl_->inflight_e2e_callbacks;
            }
            frame_.impl_ptr = impl_.get();
            frame_.prev = g_active_e2e_cb;
            g_active_e2e_cb = &frame_;
            entered_ = true;
        }

        ~ScopedE2ECallbackGuard() noexcept {
            if (!entered_) {
                return;
            }
            AXON_ASSERT(g_active_e2e_cb == &frame_);
            g_active_e2e_cb = frame_.prev;

            {
                axon::osal::LockGuard<axon::osal::Mutex> guard(impl_->mutex);
                AXON_ASSERT(impl_->inflight_e2e_callbacks > 0U);
                --impl_->inflight_e2e_callbacks;
            }
            impl_->drain_cv.NotifyAll();
        }

        [[nodiscard]] bool Entered() const noexcept { return entered_; }
        [[nodiscard]] E2EErrorCallback Callback() const noexcept { return cb_; }

    private:
        std::shared_ptr<Impl> impl_{};
        ActiveSkeletonCallbackFrame frame_{};
        E2EErrorCallback cb_{};
        bool entered_{false};
    };
};

namespace {

void StopOfferBestEffort(ServiceDiscovery& discovery, OfferHandle handle) noexcept {
    if (!handle.IsValid()) {
        return;
    }
    const auto res = discovery.StopOfferService(handle);
    if (!res.HasValue()) {
        const auto code = res.Error().code;
        AXON_ASSERT(code == axon::core::StatusCode::kUnavailable ||
                    code == axon::core::StatusCode::kNotFound);
    }
}

void UnregisterRpcMethodBestEffort(axon::comm::RpcServer& server,
                                   std::string_view method_name) noexcept {
    const auto res = server.UnregisterMethod(method_name);
    if (!res.HasValue()) {
        const auto code = res.Error().code;
        AXON_ASSERT(code == axon::core::StatusCode::kUnavailable ||
                    code == axon::core::StatusCode::kNotFound);
    }
}

}  // namespace

ServiceSkeleton::ServiceSkeleton(std::shared_ptr<Impl> impl) noexcept : impl_(std::move(impl)) {}

ServiceSkeleton::ServiceSkeleton(ServiceSkeleton&& other) noexcept
    : impl_(std::move(other.impl_)) {}

ServiceSkeleton& ServiceSkeleton::operator=(ServiceSkeleton&& other) noexcept {
    if (this != &other) {
        Stop();
        impl_ = std::move(other.impl_);
    }
    return *this;
}

ServiceSkeleton::~ServiceSkeleton() noexcept {
    Stop();
}

axon::core::Result<ServiceSkeleton> ServiceSkeleton::Create(
    axon::comm::CommRuntime& runtime, ServiceDiscovery& discovery, const ServiceInstanceId& id,
    std::shared_ptr<IServiceAccessController> access_controller,
    const SkeletonOptions& options) noexcept {
    if (!runtime.IsRunning() || !discovery.IsRunning()) {
        return axon::core::Result<ServiceSkeleton>::Err(
            MakeSoaError(axon::core::StatusCode::kUnavailable));
    }
    if (!detail::IsValidConcreteServiceId(id) ||
        !detail::IsValidTransportName(options.rpc_qos.transport_name) ||
        !IsValidWireFormat(options.rpc_qos.codec.format)) {
        return axon::core::Result<ServiceSkeleton>::Err(
            MakeSoaError(axon::core::StatusCode::kInvalidArgument));
    }

    detail::RouteStackBuf route_buf{};
    const std::string_view rpc_service_name = detail::FormatRpcServiceName(id, route_buf);
    if (rpc_service_name.empty()) {
        return axon::core::Result<ServiceSkeleton>::Err(
            MakeSoaError(axon::core::StatusCode::kInvalidArgument));
    }

    axon::comm::QosPolicy effective_qos{};
#if defined(__cpp_exceptions)
    try {
#endif
        effective_qos = options.rpc_qos;
        effective_qos.dispatch_mode = options.handler_dispatch_mode;
#if defined(__cpp_exceptions)
    } catch (const std::bad_alloc&) {
        return axon::core::Result<ServiceSkeleton>::Err(
            MakeSoaError(axon::core::StatusCode::kInternalError));
    }
#endif

    auto rpc_server_res = runtime.CreateRpcServer(rpc_service_name, effective_qos);
    if (!rpc_server_res.HasValue()) {
        return axon::core::Result<ServiceSkeleton>::Err(rpc_server_res.Error());
    }

    std::shared_ptr<Impl> impl{};
#if defined(__cpp_exceptions)
    try {
#endif
        impl = std::make_shared<Impl>();
        impl->runtime = &runtime;
        impl->discovery = &discovery;
        impl->id = id;
        impl->service_name_fixed.Assign(id.service_name);
        impl->rpc_qos = std::move(effective_qos);
        impl->access_controller = std::move(access_controller);
        impl->rpc_server = std::move(rpc_server_res.Value());
#if defined(__cpp_exceptions)
    } catch (const std::bad_alloc&) {
        return axon::core::Result<ServiceSkeleton>::Err(
            MakeSoaError(axon::core::StatusCode::kInternalError));
    }
#endif

    return axon::core::Result<ServiceSkeleton>::Ok(ServiceSkeleton(std::move(impl)));
}

const axon::serde::CodecConfig& ServiceSkeleton::ActiveCodecConfig() const noexcept {
    static const axon::serde::CodecConfig kDefaultCodec = axon::serde::CodecConfig::CompactBinary();
    return (impl_ != nullptr) ? impl_->rpc_qos.codec : kDefaultCodec;
}

void ServiceSkeleton::ReplyErrorFor(const std::weak_ptr<Impl>& weak_impl,
                                    axon::comm::RpcContext& ctx,
                                    axon::core::ErrorCode error) noexcept {
    const auto res = ctx.ReplyError(error);
    if (!res.HasValue()) {
        RecordReplyFailureFor(weak_impl);
    }
}

void ServiceSkeleton::RecordReplyFailureFor(const std::weak_ptr<Impl>& weak_impl) noexcept {
    if (const auto impl = weak_impl.lock()) {
        impl->reply_errors.fetch_add(1U, std::memory_order_relaxed);
    }
}

bool ServiceSkeleton::IsSkeletonOffered(const std::weak_ptr<Impl>& weak_impl) noexcept {
    const auto impl = weak_impl.lock();
    return impl != nullptr && impl->offered_atomic.load(std::memory_order_acquire);
}

std::uint64_t ServiceSkeleton::CurrentOfferEpoch(const std::weak_ptr<Impl>& weak_impl) noexcept {
    const auto impl = weak_impl.lock();
    return (impl != nullptr) ? impl->offer_epoch_atomic.load(std::memory_order_acquire) : 0U;
}

axon::core::Result<axon::comm::Publisher> ServiceSkeleton::CreateEventPublisherInternal(
    std::string_view event_name, const axon::comm::QosPolicy& qos) noexcept {
    if (impl_ == nullptr) {
        return axon::core::Result<axon::comm::Publisher>::Err(
            MakeSoaError(axon::core::StatusCode::kUnavailable));
    }
    if (!detail::IsValidUserSymbol(event_name, detail::kMaxIdentifierLen) ||
        !detail::IsValidTransportName(qos.transport_name)) {
        return axon::core::Result<axon::comm::Publisher>::Err(
            MakeSoaError(axon::core::StatusCode::kInvalidArgument));
    }
    const std::string_view skeleton_domain = NormalizeTransportName(impl_->rpc_qos.transport_name);
    if (!qos.transport_name.empty() &&
        NormalizeTransportName(qos.transport_name) != skeleton_domain) {
        return axon::core::Result<axon::comm::Publisher>::Err(
            MakeSoaError(axon::core::StatusCode::kInvalidArgument));
    }
    detail::RouteStackBuf topic_buf{};
    const std::string_view event_topic = detail::FormatEventTopic(impl_->id, event_name, topic_buf);
    if (event_topic.empty()) {
        return axon::core::Result<axon::comm::Publisher>::Err(
            MakeSoaError(axon::core::StatusCode::kInvalidArgument));
    }
    axon::comm::QosPolicy effective_qos{};
#if defined(__cpp_exceptions)
    try {
#endif
        effective_qos = qos;
        effective_qos.transport_name = impl_->rpc_qos.transport_name;
        effective_qos.codec = impl_->rpc_qos.codec;
#if defined(__cpp_exceptions)
    } catch (const std::bad_alloc&) {
        return axon::core::Result<axon::comm::Publisher>::Err(
            MakeSoaError(axon::core::StatusCode::kInternalError));
    }
#endif
    FixedSymbolName event_fixed{};
    event_fixed.Assign(event_name);
    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(impl_->mutex);
        if (impl_->state == SkeletonState::kStopping || impl_->state == SkeletonState::kStopped) {
            return axon::core::Result<axon::comm::Publisher>::Err(
                MakeSoaError(axon::core::StatusCode::kUnavailable));
        }
        if (impl_->state != SkeletonState::kIdle) {
            return axon::core::Result<axon::comm::Publisher>::Err(
                MakeSoaError(axon::core::StatusCode::kInvalidArgument));
        }
        if (ContainsName(impl_->registered_events, event_name)) {
            return axon::core::Result<axon::comm::Publisher>::Err(
                MakeSoaError(axon::core::StatusCode::kAlreadyExists));
        }
#if defined(__cpp_exceptions)
        try {
#endif
            impl_->registered_events.push_back(event_fixed);
#if defined(__cpp_exceptions)
        } catch (const std::bad_alloc&) {
            return axon::core::Result<axon::comm::Publisher>::Err(
                MakeSoaError(axon::core::StatusCode::kInternalError));
        }
#endif
        ++impl_->active_registrations;
    }
    auto pub_res = impl_->runtime->CreatePublisher(event_topic, effective_qos);
    axon::comm::Publisher rollback_pub{};
    bool stopped_during_create = false;
    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(impl_->mutex);
        --impl_->active_registrations;
        if (!pub_res.HasValue()) {
            EraseName(impl_->registered_events, event_name);
        } else if (impl_->state == SkeletonState::kStopping ||
                   impl_->state == SkeletonState::kStopped) {
            EraseName(impl_->registered_events, event_name);
            rollback_pub = std::move(pub_res.Value());
            stopped_during_create = true;
        }
    }
    impl_->state_cv.NotifyAll();
    rollback_pub.Stop();
    if (!pub_res.HasValue()) {
        return axon::core::Result<axon::comm::Publisher>::Err(pub_res.Error());
    }
    if (stopped_during_create) {
        return axon::core::Result<axon::comm::Publisher>::Err(
            MakeSoaError(axon::core::StatusCode::kUnavailable));
    }
    return pub_res;
}

axon::core::Result<void> ServiceSkeleton::RegisterFieldInternal(
    std::string_view field_name, const axon::comm::QosPolicy& notifier_qos,
    FieldNotifierBindFn bind_notifier, TypedRpcDispatchFn get_dispatcher,
    TypedRpcDispatchFn set_dispatcher) noexcept {
    if (impl_ == nullptr) {
        return axon::core::Result<void>::Err(MakeSoaError(axon::core::StatusCode::kUnavailable));
    }
    if (!detail::IsValidUserSymbol(field_name, detail::kMaxFieldNameLen) ||
        !detail::IsValidTransportName(notifier_qos.transport_name) || !bind_notifier ||
        !get_dispatcher || !set_dispatcher) {
        return axon::core::Result<void>::Err(
            MakeSoaError(axon::core::StatusCode::kInvalidArgument));
    }

    const std::string_view skeleton_domain = NormalizeTransportName(impl_->rpc_qos.transport_name);
    if (!notifier_qos.transport_name.empty() &&
        NormalizeTransportName(notifier_qos.transport_name) != skeleton_domain) {
        return axon::core::Result<void>::Err(
            MakeSoaError(axon::core::StatusCode::kInvalidArgument));
    }

    detail::RouteStackBuf topic_buf{};
    const std::string_view field_topic =
        detail::FormatFieldNotifierTopic(impl_->id, field_name, topic_buf);
    detail::RouteStackBuf get_buf{};
    const std::string_view get_method = detail::FormatFieldGetterMethod(field_name, get_buf);
    detail::RouteStackBuf set_buf{};
    const std::string_view set_method = detail::FormatFieldSetterMethod(field_name, set_buf);
    if (field_topic.empty() || get_method.empty() || set_method.empty()) {
        return axon::core::Result<void>::Err(
            MakeSoaError(axon::core::StatusCode::kInvalidArgument));
    }

    axon::comm::QosPolicy effective_qos{};
#if defined(__cpp_exceptions)
    try {
#endif
        effective_qos = notifier_qos;
        effective_qos.transport_name = impl_->rpc_qos.transport_name;
        effective_qos.codec = impl_->rpc_qos.codec;
#if defined(__cpp_exceptions)
    } catch (const std::bad_alloc&) {
        return axon::core::Result<void>::Err(MakeSoaError(axon::core::StatusCode::kInternalError));
    }
#endif

    FixedSymbolName field_fixed{};
    field_fixed.Assign(field_name);
    FixedSymbolName get_fixed{};
    get_fixed.Assign(get_method);
    FixedSymbolName set_fixed{};
    set_fixed.Assign(set_method);

    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(impl_->mutex);
        if (impl_->state == SkeletonState::kStopping || impl_->state == SkeletonState::kStopped) {
            return axon::core::Result<void>::Err(
                MakeSoaError(axon::core::StatusCode::kUnavailable));
        }
        if (impl_->state != SkeletonState::kIdle) {
            return axon::core::Result<void>::Err(
                MakeSoaError(axon::core::StatusCode::kInvalidArgument));
        }
        if (ContainsName(impl_->registered_fields, field_name) ||
            ContainsName(impl_->registered_rpc_methods, get_method) ||
            ContainsName(impl_->registered_rpc_methods, set_method)) {
            return axon::core::Result<void>::Err(
                MakeSoaError(axon::core::StatusCode::kAlreadyExists));
        }
#if defined(__cpp_exceptions)
        try {
#endif
            impl_->registered_fields.push_back(field_fixed);
            impl_->registered_rpc_methods.push_back(get_fixed);
            impl_->registered_rpc_methods.push_back(set_fixed);
#if defined(__cpp_exceptions)
        } catch (const std::bad_alloc&) {
            EraseName(impl_->registered_fields, field_name);
            EraseName(impl_->registered_rpc_methods, get_method);
            EraseName(impl_->registered_rpc_methods, set_method);
            return axon::core::Result<void>::Err(
                MakeSoaError(axon::core::StatusCode::kInternalError));
        }
#endif
        ++impl_->active_registrations;
    }

    auto make_guarded_handler =
        [weak_impl = std::weak_ptr<Impl>(impl_)](FixedSymbolName method_fixed,
                                                 TypedRpcDispatchFn fn)
        -> axon::core::Result<axon::comm::RpcMethodHandler> {
        axon::comm::RpcMethodHandler rpc_handler{};
#if defined(__cpp_exceptions)
        try {
#endif
            rpc_handler = [weak_impl, method_fixed,
                           disp = std::move(fn)](axon::comm::RpcContext& ctx) noexcept {
                const auto impl = weak_impl.lock();
                if (impl == nullptr) {
                    return;
                }
                Impl::ScopedCallbackGuard cb_guard(impl);
                if (!cb_guard.Entered()) {
                    return;
                }
                if (!impl->offered_atomic.load(std::memory_order_acquire)) {
                    ReplyErrorFor(weak_impl, ctx,
                                  MakeSoaError(axon::core::StatusCode::kUnavailable));
                    return;
                }

                const std::uint64_t peer_id = ctx.PeerClientId();
                const std::uint64_t req_id = ctx.RequestHeader().correlation_id;
                const std::string_view svc_view = impl->service_name_fixed.View();
                const std::string_view method_view = method_fixed.View();

                if (impl->access_controller != nullptr &&
                    !impl->access_controller->IsAuthMethod(method_view)) {
                    AccessRequest access_req{};
                    access_req.peer_id = peer_id;
                    access_req.request_id = req_id;
                    access_req.service_name = svc_view;
                    access_req.instance_id = impl->id.instance_id;
                    access_req.version = impl->id.version;
                    access_req.method_name = method_view;

                    const AuthDecision decision = impl->access_controller->Authorize(access_req);
                    if (decision != AuthDecision::kAllow) {
                        const auto status_code = (decision == AuthDecision::kTokenExpired ||
                                                  decision == AuthDecision::kIllegalToken)
                                                     ? axon::core::StatusCode::kUnauthorized
                                                     : axon::core::StatusCode::kPermissionDenied;
                        ReplyErrorFor(weak_impl, ctx, MakeSoaError(status_code));
                        return;
                    }
                }

                CallContext call_ctx{};
                call_ctx.peer_id = peer_id;
                call_ctx.request_id = req_id;
                call_ctx.service_name = svc_view;
                call_ctx.instance_id = impl->id.instance_id;
                call_ctx.version = impl->id.version;
                call_ctx.method_name = method_view;

#if defined(__cpp_exceptions)
                try {
#endif
                    disp(call_ctx, ctx);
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
            return axon::core::Result<axon::comm::RpcMethodHandler>::Err(
                MakeSoaError(axon::core::StatusCode::kInternalError));
        }
#endif
        return axon::core::Result<axon::comm::RpcMethodHandler>::Ok(std::move(rpc_handler));
    };

    auto rollback_reservations = [this, field_name, get_method, set_method]() noexcept {
        {
            axon::osal::LockGuard<axon::osal::Mutex> guard(impl_->mutex);
            EraseName(impl_->registered_fields, field_name);
            EraseName(impl_->registered_rpc_methods, get_method);
            EraseName(impl_->registered_rpc_methods, set_method);
            --impl_->active_registrations;
        }
        impl_->state_cv.NotifyAll();
    };

    auto get_handler_res = make_guarded_handler(get_fixed, std::move(get_dispatcher));
    if (!get_handler_res.HasValue()) {
        rollback_reservations();
        return axon::core::Result<void>::Err(get_handler_res.Error());
    }
    auto set_handler_res = make_guarded_handler(set_fixed, std::move(set_dispatcher));
    if (!set_handler_res.HasValue()) {
        rollback_reservations();
        return axon::core::Result<void>::Err(set_handler_res.Error());
    }

    auto pub_res = impl_->runtime->CreatePublisher(field_topic, effective_qos);
    if (!pub_res.HasValue()) {
        rollback_reservations();
        return axon::core::Result<void>::Err(pub_res.Error());
    }

    const auto reg_get =
        impl_->rpc_server.RegisterMethod(get_method, std::move(get_handler_res.Value()));
    if (!reg_get.HasValue()) {
        pub_res.Value().Stop();
        rollback_reservations();
        return reg_get;
    }

    const auto reg_set =
        impl_->rpc_server.RegisterMethod(set_method, std::move(set_handler_res.Value()));
    if (!reg_set.HasValue()) {
        UnregisterRpcMethodBestEffort(impl_->rpc_server, get_method);
        pub_res.Value().Stop();
        rollback_reservations();
        return reg_set;
    }

    bool stopped_during_create = false;
    axon::comm::Publisher rollback_pub{};
    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(impl_->mutex);
        if (impl_->state == SkeletonState::kStopping || impl_->state == SkeletonState::kStopped) {
            EraseName(impl_->registered_fields, field_name);
            EraseName(impl_->registered_rpc_methods, get_method);
            EraseName(impl_->registered_rpc_methods, set_method);
            rollback_pub = std::move(pub_res.Value());
            stopped_during_create = true;
            --impl_->active_registrations;
        }
    }
    if (stopped_during_create) {
        impl_->state_cv.NotifyAll();
        UnregisterRpcMethodBestEffort(impl_->rpc_server, set_method);
        UnregisterRpcMethodBestEffort(impl_->rpc_server, get_method);
        rollback_pub.Stop();
        return axon::core::Result<void>::Err(MakeSoaError(axon::core::StatusCode::kUnavailable));
    }

    // 在 active_registrations > 0（OfferService 尚阻塞等待）期间完成 Notifier 绑定，杜绝竞态
    bind_notifier(std::move(pub_res.Value()));
    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(impl_->mutex);
        --impl_->active_registrations;
    }
    impl_->state_cv.NotifyAll();
    return axon::core::Result<void>::Ok();
}

axon::core::Result<void> ServiceSkeleton::RegisterTypedRpcInternal(
    std::string_view method_name, TypedRpcDispatchFn dispatcher) noexcept {
    if (impl_ == nullptr) {
        return axon::core::Result<void>::Err(MakeSoaError(axon::core::StatusCode::kUnavailable));
    }
    if (!detail::IsValidUserSymbol(method_name, detail::kMaxIdentifierLen) || !dispatcher) {
        return axon::core::Result<void>::Err(
            MakeSoaError(axon::core::StatusCode::kInvalidArgument));
    }

    FixedSymbolName method_fixed{};
    method_fixed.Assign(method_name);

    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(impl_->mutex);
        if (impl_->state == SkeletonState::kStopping || impl_->state == SkeletonState::kStopped) {
            return axon::core::Result<void>::Err(
                MakeSoaError(axon::core::StatusCode::kUnavailable));
        }
        if (impl_->state != SkeletonState::kIdle) {
            return axon::core::Result<void>::Err(
                MakeSoaError(axon::core::StatusCode::kInvalidArgument));
        }
        if (ContainsName(impl_->registered_rpc_methods, method_name)) {
            return axon::core::Result<void>::Err(
                MakeSoaError(axon::core::StatusCode::kAlreadyExists));
        }
#if defined(__cpp_exceptions)
        try {
#endif
            impl_->registered_rpc_methods.push_back(method_fixed);
#if defined(__cpp_exceptions)
        } catch (const std::bad_alloc&) {
            return axon::core::Result<void>::Err(
                MakeSoaError(axon::core::StatusCode::kInternalError));
        }
#endif
        ++impl_->active_registrations;
    }

    std::weak_ptr<Impl> weak_impl = impl_;
    axon::comm::RpcMethodHandler rpc_handler{};
#if defined(__cpp_exceptions)
    try {
#endif
        rpc_handler = [weak_impl, method_fixed,
                       fn = std::move(dispatcher)](axon::comm::RpcContext& ctx) noexcept {
            const auto impl = weak_impl.lock();
            if (impl == nullptr) {
                return;
            }
            Impl::ScopedCallbackGuard cb_guard(impl);
            if (!cb_guard.Entered()) {
                return;
            }
            if (!impl->offered_atomic.load(std::memory_order_acquire)) {
                ReplyErrorFor(weak_impl, ctx, MakeSoaError(axon::core::StatusCode::kUnavailable));
                return;
            }

            const std::uint64_t peer_id = ctx.PeerClientId();
            const std::uint64_t req_id = ctx.RequestHeader().correlation_id;
            const std::string_view svc_view = impl->service_name_fixed.View();
            const std::string_view method_view = method_fixed.View();

            if (impl->access_controller != nullptr &&
                !impl->access_controller->IsAuthMethod(method_view)) {
                AccessRequest access_req{};
                access_req.peer_id = peer_id;
                access_req.request_id = req_id;
                access_req.service_name = svc_view;
                access_req.instance_id = impl->id.instance_id;
                access_req.version = impl->id.version;
                access_req.method_name = method_view;

                const AuthDecision decision = impl->access_controller->Authorize(access_req);
                if (decision != AuthDecision::kAllow) {
                    const auto status_code = (decision == AuthDecision::kTokenExpired ||
                                              decision == AuthDecision::kIllegalToken)
                                                 ? axon::core::StatusCode::kUnauthorized
                                                 : axon::core::StatusCode::kPermissionDenied;
                    ReplyErrorFor(weak_impl, ctx, MakeSoaError(status_code));
                    return;
                }
            }

            CallContext call_ctx{};
            call_ctx.peer_id = peer_id;
            call_ctx.request_id = req_id;
            call_ctx.service_name = svc_view;
            call_ctx.instance_id = impl->id.instance_id;
            call_ctx.version = impl->id.version;
            call_ctx.method_name = method_view;

#if defined(__cpp_exceptions)
            try {
#endif
                fn(call_ctx, ctx);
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
        {
            axon::osal::LockGuard<axon::osal::Mutex> guard(impl_->mutex);
            EraseName(impl_->registered_rpc_methods, method_name);
            --impl_->active_registrations;
        }
        impl_->state_cv.NotifyAll();
        return axon::core::Result<void>::Err(MakeSoaError(axon::core::StatusCode::kInternalError));
    }
#endif

    const auto reg_res = impl_->rpc_server.RegisterMethod(method_name, std::move(rpc_handler));
    bool need_rollback = false;
    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(impl_->mutex);
        --impl_->active_registrations;
        if (!reg_res.HasValue()) {
            EraseName(impl_->registered_rpc_methods, method_name);
        } else if (impl_->state == SkeletonState::kStopping ||
                   impl_->state == SkeletonState::kStopped) {
            EraseName(impl_->registered_rpc_methods, method_name);
            need_rollback = true;
        }
    }
    impl_->state_cv.NotifyAll();

    if (need_rollback) {
        UnregisterRpcMethodBestEffort(impl_->rpc_server, method_name);
        return axon::core::Result<void>::Err(MakeSoaError(axon::core::StatusCode::kUnavailable));
    }
    return reg_res;
}

axon::core::Result<void> ServiceSkeleton::RegisterRawMethod(
    std::string_view method_name, axon::comm::RpcMethodHandler handler) noexcept {
    if (impl_ == nullptr) {
        return axon::core::Result<void>::Err(MakeSoaError(axon::core::StatusCode::kUnavailable));
    }
    if (!handler) {
        return axon::core::Result<void>::Err(
            MakeSoaError(axon::core::StatusCode::kInvalidArgument));
    }
    std::weak_ptr<Impl> weak_impl = impl_;
    TypedRpcDispatchFn dispatcher{};
#if defined(__cpp_exceptions)
    try {
#endif
        dispatcher = [cb = std::move(handler), weak_impl](const CallContext&,
                                                          axon::comm::RpcContext& ctx) noexcept {
#if defined(__cpp_exceptions)
            try {
#endif
                cb(ctx);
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
        return axon::core::Result<void>::Err(MakeSoaError(axon::core::StatusCode::kInternalError));
    }
#endif
    return RegisterTypedRpcInternal(method_name, std::move(dispatcher));
}

axon::core::Result<void> ServiceSkeleton::RegisterOneWayInternal(
    std::string_view method_name, const axon::comm::QosPolicy& qos,
    OneWayDispatchFn dispatcher) noexcept {
    if (impl_ == nullptr) {
        return axon::core::Result<void>::Err(MakeSoaError(axon::core::StatusCode::kUnavailable));
    }
    if (!detail::IsValidUserSymbol(method_name, detail::kMaxIdentifierLen) || !dispatcher ||
        !detail::IsValidTransportName(qos.transport_name)) {
        return axon::core::Result<void>::Err(
            MakeSoaError(axon::core::StatusCode::kInvalidArgument));
    }

    const std::string_view skeleton_domain = NormalizeTransportName(impl_->rpc_qos.transport_name);
    if (!qos.transport_name.empty() &&
        NormalizeTransportName(qos.transport_name) != skeleton_domain) {
        return axon::core::Result<void>::Err(
            MakeSoaError(axon::core::StatusCode::kInvalidArgument));
    }

    detail::RouteStackBuf topic_buf{};
    const std::string_view oneway_topic =
        detail::FormatOneWayTopic(impl_->id, method_name, topic_buf);
    if (oneway_topic.empty()) {
        return axon::core::Result<void>::Err(
            MakeSoaError(axon::core::StatusCode::kInvalidArgument));
    }

    FixedSymbolName method_fixed{};
    method_fixed.Assign(method_name);
    FixedTopicName topic_fixed{};
    topic_fixed.Assign(oneway_topic);

    axon::comm::QosPolicy effective_qos{};
#if defined(__cpp_exceptions)
    try {
#endif
        effective_qos = qos;
        effective_qos.transport_name = impl_->rpc_qos.transport_name;
        effective_qos.codec = impl_->rpc_qos.codec;
        // 统一继承骨架 handler_dispatch_mode（防慢 OneWay 饿死 SD EventLoop；E2E 由 comm 自动保序）
        effective_qos.dispatch_mode = impl_->rpc_qos.dispatch_mode;
#if defined(__cpp_exceptions)
    } catch (const std::bad_alloc&) {
        return axon::core::Result<void>::Err(MakeSoaError(axon::core::StatusCode::kInternalError));
    }
#endif

    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(impl_->mutex);
        if (impl_->state == SkeletonState::kStopping || impl_->state == SkeletonState::kStopped) {
            return axon::core::Result<void>::Err(
                MakeSoaError(axon::core::StatusCode::kUnavailable));
        }
        if (impl_->state != SkeletonState::kIdle) {
            return axon::core::Result<void>::Err(
                MakeSoaError(axon::core::StatusCode::kInvalidArgument));
        }
        if (ContainsName(impl_->registered_oneway_methods, method_name)) {
            return axon::core::Result<void>::Err(
                MakeSoaError(axon::core::StatusCode::kAlreadyExists));
        }
#if defined(__cpp_exceptions)
        try {
#endif
            impl_->registered_oneway_methods.push_back(method_fixed);
#if defined(__cpp_exceptions)
        } catch (const std::bad_alloc&) {
            return axon::core::Result<void>::Err(
                MakeSoaError(axon::core::StatusCode::kInternalError));
        }
#endif
        ++impl_->active_registrations;
    }

    const bool e2e_enabled = effective_qos.e2e.enabled;
    const std::uint32_t e2e_data_id = effective_qos.e2e.data_id;
    std::weak_ptr<Impl> weak_impl = impl_;

    axon::comm::MessageCallback sub_cb{};
#if defined(__cpp_exceptions)
    try {
#endif
        sub_cb = [weak_impl, topic_fixed, e2e_enabled, e2e_data_id,
                  fn = std::move(dispatcher)](const axon::comm::FrameView& frame) noexcept {
            const auto impl = weak_impl.lock();
            if (impl == nullptr) {
                return;
            }
            Impl::ScopedCallbackGuard cb_guard(impl);
            if (!cb_guard.Entered()) {
                return;
            }
            if (!impl->offered_atomic.load(std::memory_order_acquire)) {
                return;
            }

            if (e2e_enabled && frame.e2e_status != axon::comm::E2ECheckStatus::kOk &&
                frame.e2e_status != axon::comm::E2ECheckStatus::kInitial) {
                Impl::ScopedE2ECallbackGuard e2e_guard(impl);
                if (e2e_guard.Entered()) {
                    const E2EErrorCallback err_cb = e2e_guard.Callback();
                    E2EErrorView err_view{};
                    err_view.topic_or_event = topic_fixed.View();
                    err_view.data_id = e2e_data_id;
                    err_view.sequence = frame.header.correlation_id;
                    err_view.status = frame.e2e_status;
#if defined(__cpp_exceptions)
                    try {
#endif
                        err_cb.fn(err_cb.user_data, err_view);
#if defined(__cpp_exceptions)
                    } catch (...) {
                        // 隔离业务异常上报回调，禁止跨越 noexcept 边界
                    }
#endif
                }
                return;
            }

#if defined(__cpp_exceptions)
            try {
#endif
                fn(frame.payload);
#if defined(__cpp_exceptions)
            } catch (...) {
                // 隔离 OneWay 业务回调异常
            }
#endif
        };
#if defined(__cpp_exceptions)
    } catch (const std::bad_alloc&) {
        {
            axon::osal::LockGuard<axon::osal::Mutex> guard(impl_->mutex);
            EraseName(impl_->registered_oneway_methods, method_name);
            --impl_->active_registrations;
        }
        impl_->state_cv.NotifyAll();
        return axon::core::Result<void>::Err(MakeSoaError(axon::core::StatusCode::kInternalError));
    }
#endif

    auto sub_res = impl_->runtime->CreateSubscriber(oneway_topic, std::move(sub_cb), effective_qos);
    axon::comm::Subscriber rollback_sub{};
    axon::core::StatusCode commit_err = axon::core::StatusCode::kOk;
    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(impl_->mutex);
        --impl_->active_registrations;
        if (!sub_res.HasValue()) {
            EraseName(impl_->registered_oneway_methods, method_name);
        } else if (impl_->state == SkeletonState::kStopping ||
                   impl_->state == SkeletonState::kStopped) {
            EraseName(impl_->registered_oneway_methods, method_name);
            rollback_sub = std::move(sub_res.Value());
            commit_err = axon::core::StatusCode::kUnavailable;
        } else {
#if defined(__cpp_exceptions)
            try {
#endif
                impl_->oneway_subscribers.push_back(std::move(sub_res.Value()));
#if defined(__cpp_exceptions)
            } catch (const std::bad_alloc&) {
                EraseName(impl_->registered_oneway_methods, method_name);
                rollback_sub = std::move(sub_res.Value());
                commit_err = axon::core::StatusCode::kInternalError;
            }
#endif
        }
    }
    impl_->state_cv.NotifyAll();

    rollback_sub.Stop();
    if (!sub_res.HasValue()) {
        return axon::core::Result<void>::Err(sub_res.Error());
    }
    if (commit_err != axon::core::StatusCode::kOk) {
        return axon::core::Result<void>::Err(MakeSoaError(commit_err));
    }
    return axon::core::Result<void>::Ok();
}

void ServiceSkeleton::SetE2EErrorHandler(E2EErrorCallback cb) noexcept {
    if (impl_ == nullptr) {
        return;
    }
    const std::size_t self_e2e = CountActiveE2ECallbacksOnCurrentThread(impl_.get());
    axon::osal::UniqueLock lock(impl_->mutex);
    if (impl_->state == SkeletonState::kStopping || impl_->state == SkeletonState::kStopped) {
        impl_->drain_cv.Wait(lock, [this, self_e2e]() noexcept {
            return impl_->inflight_e2e_callbacks <= self_e2e;
        });
        return;
    }
    if (impl_->e2e_error_cb.IsValid() || impl_->inflight_e2e_callbacks > self_e2e) {
        // 先撤下旧回调并同步排空在途调用（含外部并发或自重入清除后的残留调用），再安装新回调
        impl_->e2e_error_cb = {};
        impl_->drain_cv.Wait(lock, [this, self_e2e]() noexcept {
            return impl_->inflight_e2e_callbacks <= self_e2e;
        });
        if (impl_->state == SkeletonState::kStopping || impl_->state == SkeletonState::kStopped) {
            return;
        }
    }
    impl_->e2e_error_cb = cb;
}

axon::core::Result<ServiceOpStatus> ServiceSkeleton::OfferService() noexcept {
    if (impl_ == nullptr) {
        return axon::core::Result<ServiceOpStatus>::Err(
            MakeSoaError(axon::core::StatusCode::kUnavailable));
    }

    OfferRequest offer_req{};
#if defined(__cpp_exceptions)
    try {
#endif
        offer_req.id = impl_->id;
        offer_req.transport_name = impl_->rpc_qos.transport_name;
        offer_req.wire_format = impl_->rpc_qos.codec.format;
#if defined(__cpp_exceptions)
    } catch (const std::bad_alloc&) {
        return axon::core::Result<ServiceOpStatus>::Err(
            MakeSoaError(axon::core::StatusCode::kInternalError));
    }
#endif

    {
        axon::osal::UniqueLock lock(impl_->mutex);
        impl_->state_cv.Wait(lock, [this]() noexcept {
            return impl_->state != SkeletonState::kOffering &&
                   impl_->state != SkeletonState::kStoppingOffer &&
                   impl_->active_registrations == 0U;
        });

        if (impl_->state == SkeletonState::kStopping || impl_->state == SkeletonState::kStopped) {
            return axon::core::Result<ServiceOpStatus>::Err(
                MakeSoaError(axon::core::StatusCode::kUnavailable));
        }
        if (impl_->state == SkeletonState::kOffered) {
            return axon::core::Result<ServiceOpStatus>::Ok(ServiceOpStatus::kAlreadyOffered);
        }
        impl_->state = SkeletonState::kOffering;
        // 全部注册已静止，先开放入站接单再广播 kOffer，避免客户端收到 kAvailable 后首跳误拒
        impl_->offered_atomic.store(true, std::memory_order_release);
    }

    const auto offer_res = impl_->discovery->OfferService(offer_req);
    const std::uint64_t assigned_epoch =
        offer_res.HasValue() ? impl_->discovery->QueryOfferEpoch(offer_res.Value()) : 0U;
    OfferHandle rollback_handle{};
    axon::core::Result<ServiceOpStatus> final_res =
        axon::core::Result<ServiceOpStatus>::Ok(ServiceOpStatus::kOk);

    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(impl_->mutex);
        if (!offer_res.HasValue()) {
            impl_->offered_atomic.store(false, std::memory_order_release);
            impl_->offer_epoch_atomic.store(0U, std::memory_order_release);
            if (impl_->state == SkeletonState::kOffering) {
                impl_->state = SkeletonState::kIdle;
            }
            if (offer_res.Error().code == axon::core::StatusCode::kInvalidArgument) {
                final_res = axon::core::Result<ServiceOpStatus>::Err(offer_res.Error());
            } else {
                final_res =
                    axon::core::Result<ServiceOpStatus>::Ok(ServiceOpStatus::kResourceFailed);
            }
        } else if (impl_->state != SkeletonState::kOffering) {
            impl_->offered_atomic.store(false, std::memory_order_release);
            impl_->offer_epoch_atomic.store(0U, std::memory_order_release);
            rollback_handle = offer_res.Value();
            final_res = axon::core::Result<ServiceOpStatus>::Err(
                MakeSoaError(axon::core::StatusCode::kUnavailable));
        } else {
            impl_->offer_handle = offer_res.Value();
            impl_->offer_epoch_atomic.store(assigned_epoch, std::memory_order_release);
            impl_->state = SkeletonState::kOffered;
            final_res = axon::core::Result<ServiceOpStatus>::Ok(ServiceOpStatus::kOk);
        }
    }
    impl_->state_cv.NotifyAll();

    if (rollback_handle.IsValid()) {
        StopOfferBestEffort(*impl_->discovery, rollback_handle);
    }
    return final_res;
}

axon::core::Result<ServiceOpStatus> ServiceSkeleton::StopOfferService() noexcept {
    if (impl_ == nullptr) {
        return axon::core::Result<ServiceOpStatus>::Err(
            MakeSoaError(axon::core::StatusCode::kUnavailable));
    }

    OfferHandle handle_to_stop{};
    {
        axon::osal::UniqueLock lock(impl_->mutex);
        impl_->state_cv.Wait(lock, [this]() noexcept {
            return impl_->state != SkeletonState::kOffering &&
                   impl_->state != SkeletonState::kStoppingOffer &&
                   impl_->active_discovery_ops == 0U;
        });

        if (impl_->state == SkeletonState::kStopping || impl_->state == SkeletonState::kStopped) {
            return axon::core::Result<ServiceOpStatus>::Err(
                MakeSoaError(axon::core::StatusCode::kUnavailable));
        }
        if (impl_->state == SkeletonState::kIdle) {
            return axon::core::Result<ServiceOpStatus>::Ok(ServiceOpStatus::kNotOffered);
        }
        impl_->state = SkeletonState::kStoppingOffer;
        impl_->offered_atomic.store(false, std::memory_order_release);
        handle_to_stop = impl_->offer_handle;
        impl_->offer_handle = {};
    }

    const auto stop_res = impl_->discovery->StopOfferService(handle_to_stop);
    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(impl_->mutex);
        if (impl_->state == SkeletonState::kStoppingOffer) {
            impl_->state = SkeletonState::kIdle;
        }
    }
    impl_->state_cv.NotifyAll();

    if (!stop_res.HasValue() && stop_res.Error().code != axon::core::StatusCode::kNotFound) {
        return axon::core::Result<ServiceOpStatus>::Ok(ServiceOpStatus::kResourceFailed);
    }
    return axon::core::Result<ServiceOpStatus>::Ok(ServiceOpStatus::kOk);
}

axon::core::Result<void> ServiceSkeleton::ResetOfferInterval(
    axon::osal::Milliseconds interval) noexcept {
    if (impl_ == nullptr) {
        return axon::core::Result<void>::Err(MakeSoaError(axon::core::StatusCode::kUnavailable));
    }
    if (!IsValidOfferInterval(interval)) {
        return axon::core::Result<void>::Err(
            MakeSoaError(axon::core::StatusCode::kInvalidArgument));
    }

    OfferHandle active_handle{};
    {
        axon::osal::UniqueLock lock(impl_->mutex);
        impl_->state_cv.Wait(lock, [this]() noexcept {
            return impl_->state != SkeletonState::kOffering &&
                   impl_->state != SkeletonState::kStoppingOffer;
        });

        if (impl_->state != SkeletonState::kOffered || !impl_->offer_handle.IsValid()) {
            return axon::core::Result<void>::Err(
                MakeSoaError(axon::core::StatusCode::kUnavailable));
        }
        active_handle = impl_->offer_handle;
        ++impl_->active_discovery_ops;
    }

    const auto reset_res = impl_->discovery->ResetOfferInterval(active_handle, interval);
    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(impl_->mutex);
        --impl_->active_discovery_ops;
    }
    impl_->state_cv.NotifyAll();
    return reset_res;
}

void ServiceSkeleton::Stop() noexcept {
    if (impl_ == nullptr) {
        return;
    }
    const std::shared_ptr<Impl> impl = impl_;
    const std::size_t self_callbacks = CountActiveCallbacksOnCurrentThread(impl.get());

    OfferHandle handle_to_stop{};
    std::vector<axon::comm::Subscriber> subs_to_stop{};
    {
        axon::osal::UniqueLock lock(impl->mutex);
        if (impl->state == SkeletonState::kStopped) {
            // 即便自重入 Stop() 已置 kStopped，外部线程仍须等待在途回调归零以杜绝 UAF
            if (self_callbacks == 0U) {
                impl->drain_cv.Wait(lock,
                                    [&impl]() noexcept { return impl->inflight_callbacks == 0U; });
            }
            return;
        }
        if (impl->state == SkeletonState::kStopping) {
            // 若另一线程已在排空，当前回调线程必须立即返回以避免与外部排空互相等待死锁
            if (self_callbacks == 0U) {
                impl->drain_cv.Wait(lock, [&impl]() noexcept {
                    return impl->state == SkeletonState::kStopped && impl->inflight_callbacks == 0U;
                });
            }
            return;
        }

        impl->state_cv.Wait(lock, [&impl]() noexcept {
            return impl->state != SkeletonState::kOffering &&
                   impl->state != SkeletonState::kStoppingOffer &&
                   impl->active_registrations == 0U && impl->active_discovery_ops == 0U;
        });

        if (impl->state == SkeletonState::kStopped) {
            if (self_callbacks == 0U) {
                impl->drain_cv.Wait(lock,
                                    [&impl]() noexcept { return impl->inflight_callbacks == 0U; });
            }
            return;
        }
        if (impl->state == SkeletonState::kStopping) {
            if (self_callbacks == 0U) {
                impl->drain_cv.Wait(lock, [&impl]() noexcept {
                    return impl->state == SkeletonState::kStopped && impl->inflight_callbacks == 0U;
                });
            }
            return;
        }

        impl->state = SkeletonState::kStopping;
        impl->offered_atomic.store(false, std::memory_order_release);
        impl->e2e_error_cb = {};
        handle_to_stop = impl->offer_handle;
        impl->offer_handle = {};
        subs_to_stop = std::move(impl->oneway_subscribers);
        impl->oneway_subscribers.clear();
    }

    // 反序确定性停机：先广播 StopOffer 下线，再停 RpcServer 与 OneWay 订阅，最后排空在途回调
    if (handle_to_stop.IsValid() && impl->discovery != nullptr) {
        StopOfferBestEffort(*impl->discovery, handle_to_stop);
    }
    impl->rpc_server.Stop();
    for (auto& sub : subs_to_stop) {
        sub.Stop();
    }

    {
        axon::osal::UniqueLock lock(impl->mutex);
        impl->drain_cv.Wait(lock, [&impl, self_callbacks]() noexcept {
            return impl->inflight_callbacks <= self_callbacks;
        });
        impl->state = SkeletonState::kStopped;
    }
    impl->state_cv.NotifyAll();
    impl->drain_cv.NotifyAll();
}

bool ServiceSkeleton::IsOffered() const noexcept {
    return impl_ != nullptr && impl_->offered_atomic.load(std::memory_order_acquire);
}

const ServiceInstanceId& ServiceSkeleton::Id() const noexcept {
    static const ServiceInstanceId kEmptyId{};
    return (impl_ != nullptr) ? impl_->id : kEmptyId;
}

std::uint64_t ServiceSkeleton::ReplyErrorCount() const noexcept {
    return (impl_ != nullptr) ? impl_->reply_errors.load(std::memory_order_relaxed) : 0U;
}

}  // namespace axon::soa
