/**
 * @file proxy.cpp
 * @brief `axon::soa::ServiceProxy` 与 `EventSubscription` 服务消费端核心实现（Batch 3B）。
 *
 * @details **核心并发与全路径零堆设计**：
 *          1. **无嵌套独立锁域（数学上无死锁环）**：
 *             - `ProxyRegistry::mutex`：进程级纳秒叶锁，将 16B 平凡 SBO 任务体映射到 `weak_ptr`；
 *             - `ServiceProxy::Impl::mutex`：保护代理状态、可用性快照、可用性回调与弱订阅列表；
 *             - `ServiceProxy::Impl::oneway_mutex`：独立叶锁，保护稳态零堆 OneWay 发布器缓存；
 *             - `EventSubscription::Impl::mutex`：独立锁，保护单订阅状态机与回调排空门卫；
 *             - 四把锁彼此绝不嵌套，所有 `ServiceDiscovery` / `axon::comm` 调用及外部回调均在锁外执行。
 *          2. **全路径零堆分配**：
 *             - `FixedSymbolName`、`FixedTopicName`、`DiscoveredSlot`、`AvailSnapshotTask`、
 *               `SubStateSnapshotTask` 全部保持 `std::is_trivially_copyable_v`；
 *             - 初始可用性快照、初始订阅状态快照、状态跃迁批派发、稳态 `Call` / `CallOneWay` /
 *               Event 收包与 `GetE2EState` 全程 0 次堆分配（含 >32B 长名称绕过 SSO）。
 *          3. **闭嘴原则与自重入排空**：
 *             - 线程局部 `g_active_proxy_cb` / `g_active_avail_cb` / `g_active_sub_cb` 精准扣除
 *               当前线程自重入深度，同时保证外部线程并发 `Stop()` 必等全部在途回调真正归零。
 */

#include <axon/soa/proxy.h>

#include <axon/core/assert.h>
#include <axon/io/event_loop.h>
#include <axon/osal/sync.h>

#include "routing.h"
#include "validation.h"

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <new>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

namespace axon::soa {

namespace {

/// @brief 单个 `ServiceProxy` 支持的最大同时活跃事件订阅数（有界内存，创建期一次性预留）。
constexpr std::size_t kMaxProxySubscriptions = 128U;

/// @brief 单个 `ServiceProxy` 缓存的最大 OneWay 方法发布器数（稳态零堆复用，有界上限）。
constexpr std::size_t kMaxOneWayPublishers = 64U;

/// @brief 栈上批量通知/停机 `EventSubscription` 批次大小（无堆分配、无锁嵌套）。
constexpr std::size_t kSubBatchSize = 16U;

/// @brief 进程级单调 `ServiceProxy` 实例 ID 生成器。
std::atomic<std::uint64_t> g_next_proxy_id{1U};

/// @brief 代理内部生命周期状态机。
enum class ProxyState : std::uint8_t {
    kRunning = 0U,   ///< 正常运行态
    kStopping = 1U,  ///< 正在执行反序停机与回调排空
    kStopped = 2U,   ///< 已完全停机
};

/// @brief 单条事件订阅的内部生命周期状态机。
enum class SubLifecycle : std::uint8_t {
    kInitializing = 0U,  ///< 正在创建底层订阅，阻断收包回调过早进入以守闭嘴原则
    kActive = 1U,        ///< 活跃订阅态
    kStopping = 2U,      ///< 正在停止底层订阅并排空在途回调
    kStopped = 3U,       ///< 已完全停止
};

/// @brief 64B 定长符号槽（平凡可拷贝，供代理/事件热路径只读视图绑定，0 堆分配）。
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
              "FixedSymbolName 必须保持平凡可拷贝，确保代理热路径视图零堆分配");

/// @brief 256B 定长路由槽（平凡可拷贝，供 RPC 服务名与主题路由零堆绑定）。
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
              "FixedTopicName 必须保持平凡可拷贝，确保 RPC 服务名与主题零堆分配");

/// @brief 远端服务最近一次发现的只读元数据槽（平凡可拷贝，供 `DiscoveredServiceView` 零堆借用）。
struct DiscoveredSlot {
    FixedSymbolName service_name{};
    FixedSymbolName transport_name{};
    std::uint16_t instance_id{0U};
    ServiceVersion version{};
    std::uint64_t provider_pid{0U};
    std::uint64_t provider_epoch{0U};
    std::uint32_t heartbeat_hint_ms{0U};
    axon::serde::WireFormat wire_format{axon::serde::WireFormat::kCompactBinary};
};
static_assert(std::is_trivially_copyable_v<DiscoveredSlot>,
              "DiscoveredSlot 必须保持平凡可拷贝，确保可用性快照与跃迁回调零堆分配");

[[nodiscard]] DiscoveredServiceView MakeDiscoveredView(const DiscoveredSlot& slot,
                                                       ServiceAvailability availability) noexcept {
    DiscoveredServiceView view{};
    view.service_name = slot.service_name.View();
    view.instance_id = slot.instance_id;
    view.version = slot.version;
    view.transport_name = slot.transport_name.View();
    view.provider_pid = slot.provider_pid;
    view.provider_epoch = slot.provider_epoch;
    view.heartbeat_hint_ms = slot.heartbeat_hint_ms;
    view.wire_format = slot.wire_format;
    view.availability = availability;
    return view;
}

/// @brief 线程局部在途回调栈节点，用于精确统计当前线程自重入深度。
struct ActiveSubCallbackFrame {
    const void* impl_ptr{nullptr};
    ActiveSubCallbackFrame* prev{nullptr};
};

thread_local detail::ProxyCallbackLink* g_active_proxy_cb = nullptr;
thread_local detail::ProxyCallbackLink* g_active_avail_cb = nullptr;
thread_local ActiveSubCallbackFrame* g_active_sub_cb = nullptr;

[[nodiscard]] std::size_t CountProxyLinksOnCurrentThread(const detail::ProxyCallbackLink* head,
                                                         const void* impl_ptr) noexcept {
    std::size_t count = 0U;
    for (const detail::ProxyCallbackLink* cur = head; cur != nullptr; cur = cur->prev) {
        if (cur->impl_ptr == impl_ptr) {
            ++count;
        }
    }
    return count;
}

[[nodiscard]] std::size_t CountSubFramesOnCurrentThread(const void* sub_ptr) noexcept {
    std::size_t count = 0U;
    for (const ActiveSubCallbackFrame* cur = g_active_sub_cb; cur != nullptr; cur = cur->prev) {
        if (cur->impl_ptr == sub_ptr) {
            ++count;
        }
    }
    return count;
}

[[nodiscard]] std::string_view NormalizeTransportName(std::string_view name) noexcept {
    return (name == axon::comm::CommRuntime::kDefaultTransportName) ? std::string_view{} : name;
}

[[nodiscard]] bool IsValidWireFormat(axon::serde::WireFormat fmt) noexcept {
    return static_cast<std::uint8_t>(fmt) <=
           static_cast<std::uint8_t>(axon::serde::WireFormat::kSomeIpTlv);
}

void StopFindServiceBestEffort(ServiceDiscovery& discovery, FindHandle handle) noexcept {
    if (!handle.IsValid()) {
        return;
    }
    const auto res = discovery.StopFindService(handle);
    if (!res.HasValue()) {
        const auto code = res.Error().code;
        AXON_ASSERT(code == axon::core::StatusCode::kUnavailable ||
                    code == axon::core::StatusCode::kNotFound);
    }
}

void PostEventLoopTaskChecked(axon::io::EventLoop& loop, axon::io::Task task) noexcept {
    const auto res = loop.Post(std::move(task));
    if (!res.HasValue()) {
        AXON_ASSERT(res.Error().code == axon::core::StatusCode::kUnavailable);
    }
}

/// @brief 预分配 OneWay 缓存元信息槽位（纯非拥有平凡类型，与 `oneway_owners` 按下标分离）。
struct OneWayPubSlot {
    bool occupied{false};
    FixedSymbolName method_name{};
    bool e2e_enabled{false};
    std::uint32_t e2e_data_id{0U};
    std::uint8_t e2e_max_delta{0U};
    std::uint32_t lifespan_ms{0U};
};
static_assert(std::is_trivially_copyable_v<OneWayPubSlot>,
              "OneWayPubSlot 必须保持平凡可拷贝，严禁在预分配缓存槽位持有动态或拥有型成员");

[[nodiscard]] bool MatchesOneWaySlot(const OneWayPubSlot& slot, std::string_view method_name,
                                     const axon::comm::QosPolicy& qos) noexcept {
    return slot.occupied && slot.method_name.len == method_name.size() &&
           slot.method_name.View() == method_name && slot.e2e_enabled == qos.e2e.enabled &&
           (!qos.e2e.enabled || (slot.e2e_data_id == qos.e2e.data_id &&
                                 slot.e2e_max_delta == qos.e2e.max_delta_counter)) &&
           slot.lifespan_ms == qos.lifespan_ms;
}

}  // namespace

// =================================================================================================
// EventSubscription::Impl 与 ServiceProxy::Impl 内部结构定义
// =================================================================================================

struct EventSubscription::Impl {
    std::weak_ptr<ServiceProxy::Impl> proxy_impl{};
    std::uint64_t sub_id{0U};
    FixedSymbolName event_name{};
    bool is_field{false};
    bool use_e2e_sm{false};
    E2EStateMachine e2e_sm{};
    std::atomic<bool> active_atomic{false};
    std::atomic<E2ESmState> e2e_state_atomic{E2ESmState::kNoData};
    axon::comm::Subscriber comm_sub{};

    mutable axon::osal::Mutex mutex{};
    axon::osal::ConditionVariable drain_cv{};
    SubLifecycle lifecycle{SubLifecycle::kInitializing};
    SubscriptionState pub_state{SubscriptionState::kSubscribing};
    SubscriptionStateCallback state_cb{};
    bool availability_updated_by_discovery{false};
    bool initial_state_delivered{false};
    std::size_t inflight_callbacks{0U};

    /// @brief RAII 单订阅回调门卫：入口检查活跃态并登记在途深度，析构时出栈并唤醒 `drain_cv`。
    class ScopedSubGuard : private axon::core::NonMovable {
    public:
        explicit ScopedSubGuard(const std::shared_ptr<Impl>& sub) noexcept : sub_(sub) {
            if (sub_ == nullptr) {
                return;
            }
            {
                axon::osal::LockGuard<axon::osal::Mutex> guard(sub_->mutex);
                if (sub_->lifecycle != SubLifecycle::kActive) {
                    return;
                }
                ++sub_->inflight_callbacks;
            }
            frame_.impl_ptr = sub_.get();
            frame_.prev = g_active_sub_cb;
            g_active_sub_cb = &frame_;
            entered_ = true;
        }

        ~ScopedSubGuard() noexcept {
            if (!entered_) {
                return;
            }
            AXON_ASSERT(g_active_sub_cb == &frame_);
            g_active_sub_cb = frame_.prev;
            bool should_notify = false;
            {
                axon::osal::LockGuard<axon::osal::Mutex> guard(sub_->mutex);
                AXON_ASSERT(sub_->inflight_callbacks > 0U);
                --sub_->inflight_callbacks;
                if (sub_->lifecycle != SubLifecycle::kActive) {
                    should_notify = true;
                }
            }
            if (should_notify) {
                sub_->drain_cv.NotifyAll();
            }
        }

        [[nodiscard]] bool Entered() const noexcept { return entered_; }

    private:
        std::shared_ptr<Impl> sub_{};
        ActiveSubCallbackFrame frame_{};
        bool entered_{false};
    };

    void StopInternal(bool detach_from_proxy) noexcept;
    void DeliverInitialStateSnapshot(const std::shared_ptr<ServiceProxy::Impl>& proxy) noexcept;
    void OnServiceAvailabilityChanged(const std::shared_ptr<ServiceProxy::Impl>& proxy,
                                      bool available) noexcept;
};

struct ServiceProxy::Impl : public std::enable_shared_from_this<ServiceProxy::Impl> {
    std::uint64_t proxy_id{0U};
    axon::comm::CommRuntime* runtime{nullptr};
    ServiceDiscovery* discovery{nullptr};
    std::weak_ptr<axon::io::EventLoop> event_loop{};
    ServiceInstanceId id{};
    FixedTopicName rpc_service_fixed{};
    FixedSymbolName normalized_transport{};
    axon::comm::QosPolicy rpc_qos{};
    std::uint32_t default_rpc_timeout_ms{1000U};
    axon::comm::RpcClient rpc_client{};
    FindHandle find_handle{};

    // 独立锁 1：保护代理生命周期、可用性快照、可用性回调与活跃事件订阅弱引用列表
    mutable axon::osal::Mutex mutex{};
    axon::osal::ConditionVariable avail_cv{};
    axon::osal::ConditionVariable state_cv{};
    axon::osal::ConditionVariable drain_cv{};

    ProxyState state{ProxyState::kRunning};
    ServiceAvailability availability{ServiceAvailability::kUnavailable};
    std::atomic<ServiceAvailability> availability_atomic{ServiceAvailability::kUnavailable};
    std::atomic<std::uint64_t> provider_epoch_atomic{0U};
    DiscoveredSlot last_discovered{};
    AvailabilityCallback avail_cb{};
    std::uint64_t avail_cb_generation{0U};
    bool avail_initial_delivered{false};
    std::size_t active_sub_ops{0U};
    std::size_t inflight_callbacks{0U};
    std::size_t inflight_avail_callbacks{0U};
    std::uint64_t next_sub_id{1U};
    std::vector<std::weak_ptr<EventSubscription::Impl>> subscriptions{};

    // 独立叶锁 2：保护稳态零堆 OneWay 缓存查找表与并行拥有表（与 `mutex` 绝不嵌套）
    axon::osal::Mutex oneway_mutex{};
    std::array<OneWayPubSlot, kMaxOneWayPublishers> oneway_slots{};
    std::array<std::shared_ptr<axon::comm::Publisher>, kMaxOneWayPublishers> oneway_owners{};

    /// @brief RAII 代理级回调门卫：供所有回调路径统一记录在途深度并支持自重入排空。
    class ScopedProxyGuard : private axon::core::NonMovable {
    public:
        ScopedProxyGuard(const std::shared_ptr<Impl>& impl, bool allow_during_stopping) noexcept
            : impl_(impl) {
            if (impl_ == nullptr) {
                return;
            }
            {
                axon::osal::LockGuard<axon::osal::Mutex> guard(impl_->mutex);
                if (impl_->state == ProxyState::kStopped ||
                    (!allow_during_stopping && impl_->state == ProxyState::kStopping)) {
                    return;
                }
                ++impl_->inflight_callbacks;
            }
            link_.impl_ptr = impl_.get();
            link_.prev = g_active_proxy_cb;
            g_active_proxy_cb = &link_;
            entered_ = true;
        }

        ~ScopedProxyGuard() noexcept {
            if (!entered_) {
                return;
            }
            AXON_ASSERT(g_active_proxy_cb == &link_);
            g_active_proxy_cb = link_.prev;
            bool should_notify = false;
            {
                axon::osal::LockGuard<axon::osal::Mutex> guard(impl_->mutex);
                AXON_ASSERT(impl_->inflight_callbacks > 0U);
                --impl_->inflight_callbacks;
                if (impl_->state != ProxyState::kRunning) {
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
        detail::ProxyCallbackLink link_{};
        bool entered_{false};
    };

    /// @brief 进程级定长代理注册表：将 16B 平凡 SBO 任务体映射到运行中 `Impl` 非拥有弱引用
    ///        （与 `ServiceDiscovery::Impl::TimerRegistry` 同款设计，0 堆分配且防滞留任务 UAF）。
    struct ProxyRegistry {
        static constexpr std::size_t kMaxEntries = 256U;

        struct Entry {
            bool occupied{false};
            std::uint64_t id{0U};
            std::weak_ptr<Impl> weak_impl{};
        };

        static ProxyRegistry& Instance() noexcept {
            static ProxyRegistry registry{};
            return registry;
        }

        [[nodiscard]] bool Register(std::uint64_t id, const std::shared_ptr<Impl>& impl) noexcept {
            axon::osal::LockGuard<axon::osal::Mutex> lock(mutex);
            for (Entry& entry : entries) {
                if (!entry.occupied || entry.weak_impl.expired()) {
                    entry.occupied = true;
                    entry.id = id;
                    entry.weak_impl = impl;
                    return true;
                }
            }
            return false;
        }

        void Unregister(std::uint64_t id) noexcept {
            axon::osal::LockGuard<axon::osal::Mutex> lock(mutex);
            for (Entry& entry : entries) {
                if (entry.occupied && entry.id == id) {
                    entry.occupied = false;
                    entry.id = 0U;
                    entry.weak_impl.reset();
                    return;
                }
            }
        }

        [[nodiscard]] std::shared_ptr<Impl> Find(std::uint64_t id) noexcept {
            axon::osal::LockGuard<axon::osal::Mutex> lock(mutex);
            for (const Entry& entry : entries) {
                if (entry.occupied && entry.id == id) {
                    return entry.weak_impl.lock();
                }
            }
            return nullptr;
        }

        axon::osal::Mutex mutex{};
        std::array<Entry, kMaxEntries> entries{};
    };

    /**
     * @brief 16B 平凡可拷贝初始可用性快照任务体（全平台落入 `std::function` SBO，0 堆分配）。
     */
    struct AvailSnapshotTask {
        std::uint64_t proxy_id{0U};
        std::uint64_t generation{0U};

        void operator()() const noexcept {
            const auto impl = ProxyRegistry::Instance().Find(proxy_id);
            if (impl != nullptr) {
                impl->DeliverInitialAvailabilitySnapshot(generation);
            }
        }
    };
    static_assert(std::is_trivially_copyable_v<AvailSnapshotTask>,
                  "AvailSnapshotTask 必须保持平凡可拷贝，确保初始快照投递零堆分配");
    static_assert(sizeof(AvailSnapshotTask) <= 16U,
                  "AvailSnapshotTask 必须 <= 16B 以落入全平台 std::function SBO");

    /**
     * @brief 16B 平凡可拷贝初始订阅状态快照任务体（全平台落入 `std::function` SBO，0 堆分配）。
     */
    struct SubStateSnapshotTask {
        std::uint64_t proxy_id{0U};
        std::uint64_t sub_id{0U};

        void operator()() const noexcept {
            const auto impl = ProxyRegistry::Instance().Find(proxy_id);
            if (impl == nullptr) {
                return;
            }
            const auto sub = impl->FindSubscriptionById(sub_id);
            if (sub != nullptr) {
                sub->DeliverInitialStateSnapshot(impl);
            }
        }
    };
    static_assert(std::is_trivially_copyable_v<SubStateSnapshotTask>,
                  "SubStateSnapshotTask 必须保持平凡可拷贝，确保订阅初始状态投递零堆分配");
    static_assert(sizeof(SubStateSnapshotTask) <= 16U,
                  "SubStateSnapshotTask 必须 <= 16B 以落入全平台 std::function SBO");

    void DetachSubscription(std::uint64_t target_sub_id) noexcept {
        axon::osal::LockGuard<axon::osal::Mutex> guard(mutex);
        for (auto& weak_sub : subscriptions) {
            const auto locked = weak_sub.lock();
            if (locked == nullptr || locked->sub_id == target_sub_id) {
                weak_sub.reset();
            }
        }
    }

    [[nodiscard]] std::shared_ptr<EventSubscription::Impl> FindSubscriptionById(
        std::uint64_t target_sub_id) const noexcept {
        axon::osal::LockGuard<axon::osal::Mutex> guard(mutex);
        for (const auto& weak_sub : subscriptions) {
            const auto locked = weak_sub.lock();
            if (locked != nullptr && locked->sub_id == target_sub_id) {
                return locked;
            }
        }
        return nullptr;
    }

    void InvokeAvailCallbackUnlocked(AvailabilityCallback cb, ServiceAvailability event_avail,
                                     const DiscoveredSlot& snapshot,
                                     ServiceAvailability view_avail) noexcept {
        detail::ProxyCallbackLink proxy_link{this, g_active_proxy_cb};
        g_active_proxy_cb = &proxy_link;
        detail::ProxyCallbackLink avail_link{this, g_active_avail_cb};
        g_active_avail_cb = &avail_link;

        const DiscoveredServiceView view = MakeDiscoveredView(snapshot, view_avail);
#if defined(__cpp_exceptions)
        try {
#endif
            cb.fn(cb.user_data, event_avail, view);
#if defined(__cpp_exceptions)
        } catch (...) {
            // 隔离用户可用性回调异常，防止跨越 noexcept 边界触发 std::terminate
        }
#endif

        AXON_ASSERT(g_active_avail_cb == &avail_link);
        g_active_avail_cb = avail_link.prev;
        AXON_ASSERT(g_active_proxy_cb == &proxy_link);
        g_active_proxy_cb = proxy_link.prev;

        {
            axon::osal::LockGuard<axon::osal::Mutex> guard(mutex);
            AXON_ASSERT(inflight_avail_callbacks > 0U);
            AXON_ASSERT(inflight_callbacks > 0U);
            --inflight_avail_callbacks;
            --inflight_callbacks;
        }
        drain_cv.NotifyAll();
    }

    void DeliverInitialAvailabilitySnapshot(std::uint64_t expected_gen) noexcept {
        AvailabilityCallback cb{};
        DiscoveredSlot snapshot{};
        ServiceAvailability cur_avail = ServiceAvailability::kUnavailable;
        {
            axon::osal::LockGuard<axon::osal::Mutex> guard(mutex);
            if (state != ProxyState::kRunning || avail_cb_generation != expected_gen ||
                !avail_cb.IsValid() || avail_initial_delivered) {
                return;
            }
            avail_initial_delivered = true;
            cur_avail = availability;
            snapshot = last_discovered;
            cb = avail_cb;
            ++inflight_avail_callbacks;
            ++inflight_callbacks;
        }
        InvokeAvailCallbackUnlocked(cb, cur_avail, snapshot, cur_avail);
    }

    void NotifySubscriptionsAvailabilityUnlocked(bool available) noexcept {
        const auto self = shared_from_this();
        std::size_t cursor = 0U;
        for (;;) {
            std::array<std::shared_ptr<EventSubscription::Impl>, kSubBatchSize> batch{};
            std::size_t count = 0U;
            bool has_more = false;
            {
                axon::osal::LockGuard<axon::osal::Mutex> guard(mutex);
                if (state != ProxyState::kRunning) {
                    return;
                }
                while (cursor < subscriptions.size()) {
                    const auto locked = subscriptions[cursor].lock();
                    ++cursor;
                    if (locked == nullptr) {
                        continue;
                    }
                    batch[count++] = locked;
                    if (count == kSubBatchSize) {
                        has_more = (cursor < subscriptions.size());
                        break;
                    }
                }
            }
            for (std::size_t i = 0U; i < count; ++i) {
                batch[i]->OnServiceAvailabilityChanged(self, available);
            }
            if (!has_more) {
                break;
            }
        }
    }

    void OnDiscoveryEvent(ServiceAvailability event_avail,
                          const DiscoveredServiceView& info) noexcept {
        if (NormalizeTransportName(info.transport_name) != normalized_transport.View()) {
            return;
        }

        bool should_notify_avail_cv = false;
        bool should_notify_subs = false;
        bool subs_target_available = false;
        DiscoveredSlot snapshot{};
        ServiceAvailability cb_event = ServiceAvailability::kUnavailable;
        ServiceAvailability view_avail = ServiceAvailability::kUnavailable;
        std::uint64_t captured_gen = 0U;

        {
            axon::osal::LockGuard<axon::osal::Mutex> guard(mutex);
            if (state != ProxyState::kRunning) {
                return;
            }

            const ServiceAvailability prev_steady = availability;
            const ServiceAvailability next_steady =
                (event_avail == ServiceAvailability::kUnavailable)
                    ? ServiceAvailability::kUnavailable
                    : ServiceAvailability::kAvailable;

            const bool became_available = (prev_steady == ServiceAvailability::kUnavailable &&
                                           next_steady == ServiceAvailability::kAvailable);
            const bool became_unavailable = (prev_steady == ServiceAvailability::kAvailable &&
                                             next_steady == ServiceAvailability::kUnavailable);
            const bool restarted =
                (prev_steady == ServiceAvailability::kAvailable &&
                 next_steady == ServiceAvailability::kAvailable &&
                 (event_avail == ServiceAvailability::kRestarted ||
                  info.provider_epoch > last_discovered.provider_epoch));

            if (!became_available && !became_unavailable && !restarted) {
                return;
            }

            availability = next_steady;
            availability_atomic.store(next_steady, std::memory_order_release);
            if (next_steady == ServiceAvailability::kAvailable && info.provider_epoch != 0U) {
                provider_epoch_atomic.store(info.provider_epoch, std::memory_order_release);
            }

            last_discovered.service_name.Assign(info.service_name);
            last_discovered.transport_name.Assign(info.transport_name);
            last_discovered.instance_id = info.instance_id;
            last_discovered.version = info.version;
            last_discovered.provider_pid = info.provider_pid;
            last_discovered.provider_epoch = info.provider_epoch;
            last_discovered.heartbeat_hint_ms = info.heartbeat_hint_ms;
            last_discovered.wire_format = info.wire_format;

            if (became_available) {
                should_notify_avail_cv = true;
                should_notify_subs = true;
                subs_target_available = true;
                cb_event = ServiceAvailability::kAvailable;
            } else if (became_unavailable) {
                should_notify_subs = true;
                subs_target_available = false;
                cb_event = ServiceAvailability::kUnavailable;
            } else {
                cb_event = ServiceAvailability::kRestarted;
            }

            snapshot = last_discovered;
            view_avail = next_steady;
            captured_gen = avail_cb_generation;
        }

        if (should_notify_avail_cv) {
            avail_cv.NotifyAll();
        }
        if (should_notify_subs) {
            NotifySubscriptionsAvailabilityUnlocked(subs_target_available);
        }

        // 在订阅回调完成后再重新校验并登记可用性回调在途深度，防止订阅回调内自重入 Stop/清除引发
        // 自死锁或旧回调 UAF（P0-1 防线）
        AvailabilityCallback cb{};
        bool should_invoke_cb = false;
        {
            axon::osal::LockGuard<axon::osal::Mutex> guard(mutex);
            if (state == ProxyState::kRunning && avail_cb.IsValid() &&
                avail_cb_generation == captured_gen) {
                avail_initial_delivered = true;
                cb = avail_cb;
                should_invoke_cb = true;
                ++inflight_avail_callbacks;
                ++inflight_callbacks;
            }
        }
        if (should_invoke_cb) {
            InvokeAvailCallbackUnlocked(cb, cb_event, snapshot, view_avail);
        }
    }

    static void OnDiscoveryEventStatic(void* user_data, ServiceAvailability avail,
                                       const DiscoveredServiceView& info) noexcept {
        auto* impl = static_cast<Impl*>(user_data);
        if (impl != nullptr) {
            // 入口钉住强引用（纯原子计数，0 堆），防止自重入 Stop() + 并发析构引发 drain_cv UAF
            const std::shared_ptr<Impl> self = impl->shared_from_this();
            self->OnDiscoveryEvent(avail, info);
        }
    }
};

// =================================================================================================
// EventSubscription::Impl 成员方法实现
// =================================================================================================

void EventSubscription::Impl::StopInternal(bool detach_from_proxy) noexcept {
    const std::size_t self_sub = CountSubFramesOnCurrentThread(this);
    {
        axon::osal::UniqueLock lock(mutex);
        if (lifecycle == SubLifecycle::kStopped) {
            if (self_sub == 0U) {
                drain_cv.Wait(lock, [this]() noexcept { return inflight_callbacks == 0U; });
            }
            return;
        }
        if (lifecycle == SubLifecycle::kStopping) {
            if (self_sub == 0U) {
                drain_cv.Wait(lock, [this]() noexcept {
                    return lifecycle == SubLifecycle::kStopped && inflight_callbacks == 0U;
                });
            }
            return;
        }
        lifecycle = SubLifecycle::kStopping;
        active_atomic.store(false, std::memory_order_release);
        e2e_state_atomic.store(E2ESmState::kNoData, std::memory_order_release);
        pub_state = SubscriptionState::kNotSubscribed;
        state_cb = {};
    }

    comm_sub.Stop();

    {
        axon::osal::UniqueLock lock(mutex);
        drain_cv.Wait(lock, [this, self_sub]() noexcept { return inflight_callbacks <= self_sub; });
        lifecycle = SubLifecycle::kStopped;
    }
    drain_cv.NotifyAll();

    if (detach_from_proxy) {
        if (const auto proxy = proxy_impl.lock()) {
            proxy->DetachSubscription(sub_id);
        }
    }
}

void EventSubscription::Impl::DeliverInitialStateSnapshot(
    const std::shared_ptr<ServiceProxy::Impl>& proxy) noexcept {
    ServiceProxy::Impl::ScopedProxyGuard proxy_guard(proxy, false);
    if (!proxy_guard.Entered()) {
        return;
    }

    SubscriptionStateCallback cb{};
    SubscriptionState target_state = SubscriptionState::kSubscribing;
    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(mutex);
        if (lifecycle != SubLifecycle::kActive || initial_state_delivered || !state_cb.IsValid()) {
            return;
        }
        initial_state_delivered = true;
        target_state = pub_state;
        cb = state_cb;
        ++inflight_callbacks;
    }

    ActiveSubCallbackFrame frame{this, g_active_sub_cb};
    g_active_sub_cb = &frame;
#if defined(__cpp_exceptions)
    try {
#endif
        cb.fn(cb.user_data, target_state);
#if defined(__cpp_exceptions)
    } catch (...) {
        // 隔离订阅状态业务回调异常
    }
#endif
    AXON_ASSERT(g_active_sub_cb == &frame);
    g_active_sub_cb = frame.prev;

    bool should_notify = false;
    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(mutex);
        AXON_ASSERT(inflight_callbacks > 0U);
        --inflight_callbacks;
        if (lifecycle != SubLifecycle::kActive) {
            should_notify = true;
        }
    }
    if (should_notify) {
        drain_cv.NotifyAll();
    }
}

void EventSubscription::Impl::OnServiceAvailabilityChanged(
    const std::shared_ptr<ServiceProxy::Impl>& proxy, bool available) noexcept {
    ServiceProxy::Impl::ScopedProxyGuard proxy_guard(proxy, false);
    if (!proxy_guard.Entered()) {
        return;
    }

    SubscriptionStateCallback cb{};
    const SubscriptionState next_state =
        available ? SubscriptionState::kSubscribed : SubscriptionState::kSubscribing;
    bool should_invoke = false;
    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(mutex);
        if (lifecycle == SubLifecycle::kStopping || lifecycle == SubLifecycle::kStopped) {
            return;
        }
        const bool changed = (pub_state != next_state);
        pub_state = next_state;
        // 无论是否注册 state_cb 均标记已由发现事件更新，彻底杜绝创建窗口旧快照回写（P1-3）
        availability_updated_by_discovery = true;
        if (lifecycle == SubLifecycle::kActive && state_cb.IsValid() &&
            (changed || !initial_state_delivered)) {
            initial_state_delivered = true;
            cb = state_cb;
            should_invoke = true;
            ++inflight_callbacks;
        }
    }

    if (!should_invoke) {
        return;
    }

    ActiveSubCallbackFrame frame{this, g_active_sub_cb};
    g_active_sub_cb = &frame;
#if defined(__cpp_exceptions)
    try {
#endif
        cb.fn(cb.user_data, next_state);
#if defined(__cpp_exceptions)
    } catch (...) {
        // 隔离订阅状态业务回调异常
    }
#endif
    AXON_ASSERT(g_active_sub_cb == &frame);
    g_active_sub_cb = frame.prev;

    bool should_notify = false;
    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(mutex);
        AXON_ASSERT(inflight_callbacks > 0U);
        --inflight_callbacks;
        if (lifecycle != SubLifecycle::kActive) {
            should_notify = true;
        }
    }
    if (should_notify) {
        drain_cv.NotifyAll();
    }
}

// =================================================================================================
// EventSubscription 公开接口实现
// =================================================================================================

EventSubscription::EventSubscription(std::shared_ptr<Impl> impl) noexcept
    : impl_(std::move(impl)) {}

EventSubscription::EventSubscription(EventSubscription&& other) noexcept
    : impl_(std::move(other.impl_)) {}

EventSubscription& EventSubscription::operator=(EventSubscription&& other) noexcept {
    if (this != &other) {
        Stop();
        impl_ = std::move(other.impl_);
    }
    return *this;
}

EventSubscription::~EventSubscription() noexcept {
    Stop();
}

void EventSubscription::Stop() noexcept {
    const std::shared_ptr<Impl> impl = impl_;
    if (impl != nullptr) {
        impl->StopInternal(true);
    }
}

SubscriptionState EventSubscription::State() const noexcept {
    const std::shared_ptr<Impl> impl = impl_;
    if (impl == nullptr) {
        return SubscriptionState::kNotSubscribed;
    }
    axon::osal::LockGuard<axon::osal::Mutex> guard(impl->mutex);
    if (impl->lifecycle != SubLifecycle::kActive) {
        return SubscriptionState::kNotSubscribed;
    }
    return impl->pub_state;
}

std::string_view EventSubscription::EventName() const noexcept {
    return (impl_ != nullptr) ? impl_->event_name.View() : std::string_view{};
}

// =================================================================================================
// ServiceProxy::AsyncCallbackScope 与内部辅助实现
// =================================================================================================

ServiceProxy::AsyncCallbackScope::AsyncCallbackScope(std::shared_ptr<Impl> impl) noexcept
    : impl_(std::move(impl)) {
    if (impl_ == nullptr) {
        return;
    }
    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(impl_->mutex);
        // 允许 kStopping 阶段内 RpcClient::Stop() 同步排空取消回调，但进入 kStopped 后严禁进入
        if (impl_->state == ProxyState::kStopped) {
            return;
        }
        ++impl_->inflight_callbacks;
    }
    link_.impl_ptr = impl_.get();
    link_.prev = g_active_proxy_cb;
    g_active_proxy_cb = &link_;
    entered_ = true;
}

ServiceProxy::AsyncCallbackScope::~AsyncCallbackScope() noexcept {
    if (!entered_) {
        return;
    }
    AXON_ASSERT(g_active_proxy_cb == &link_);
    g_active_proxy_cb = link_.prev;
    bool should_notify = false;
    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(impl_->mutex);
        AXON_ASSERT(impl_->inflight_callbacks > 0U);
        --impl_->inflight_callbacks;
        if (impl_->state != ProxyState::kRunning) {
            should_notify = true;
        }
    }
    if (should_notify) {
        impl_->drain_cv.NotifyAll();
    }
}

// =================================================================================================
// ServiceProxy 公开接口实现
// =================================================================================================

ServiceProxy::ServiceProxy(std::shared_ptr<Impl> impl) noexcept : impl_(std::move(impl)) {}

ServiceProxy::ServiceProxy(ServiceProxy&& other) noexcept : impl_(std::move(other.impl_)) {}

ServiceProxy& ServiceProxy::operator=(ServiceProxy&& other) noexcept {
    if (this != &other) {
        Stop();
        impl_ = std::move(other.impl_);
    }
    return *this;
}

ServiceProxy::~ServiceProxy() noexcept {
    Stop();
}

axon::core::Result<ServiceProxy> ServiceProxy::Create(axon::comm::CommRuntime& runtime,
                                                      ServiceDiscovery& discovery,
                                                      const ServiceInstanceId& id,
                                                      const ProxyOptions& options) noexcept {
    if (!runtime.IsRunning() || !discovery.IsRunning()) {
        return axon::core::Result<ServiceProxy>::Err(
            MakeSoaError(axon::core::StatusCode::kUnavailable));
    }
    if (!detail::IsValidConcreteServiceId(id) ||
        !detail::IsValidTransportName(options.rpc_qos.transport_name) ||
        !IsValidWireFormat(options.rpc_qos.codec.format) || options.default_rpc_timeout_ms == 0U) {
        return axon::core::Result<ServiceProxy>::Err(
            MakeSoaError(axon::core::StatusCode::kInvalidArgument));
    }

    detail::RouteStackBuf route_buf{};
    const std::string_view rpc_service = detail::FormatRpcServiceName(id, route_buf);
    if (rpc_service.empty()) {
        return axon::core::Result<ServiceProxy>::Err(
            MakeSoaError(axon::core::StatusCode::kInvalidArgument));
    }

    auto client_res = runtime.CreateRpcClient(options.rpc_qos);
    if (!client_res.HasValue()) {
        return axon::core::Result<ServiceProxy>::Err(client_res.Error());
    }

    std::shared_ptr<Impl> impl{};
    ServiceFilter filter{};
#if defined(__cpp_exceptions)
    try {
#endif
        impl = std::make_shared<Impl>();
        impl->proxy_id = g_next_proxy_id.fetch_add(1U, std::memory_order_relaxed);
        impl->runtime = &runtime;
        impl->discovery = &discovery;
        impl->event_loop = runtime.EventLoop();
        impl->id = id;
        impl->rpc_service_fixed.Assign(rpc_service);
        impl->normalized_transport.Assign(NormalizeTransportName(options.rpc_qos.transport_name));
        impl->rpc_qos = options.rpc_qos;
        impl->default_rpc_timeout_ms = options.default_rpc_timeout_ms;
        impl->rpc_client = std::move(client_res.Value());
        impl->subscriptions.resize(kMaxProxySubscriptions);

        impl->last_discovered.service_name.Assign(id.service_name);
        impl->last_discovered.transport_name.Assign(impl->normalized_transport.View());
        impl->last_discovered.instance_id = id.instance_id;
        impl->last_discovered.version = id.version;
        impl->last_discovered.wire_format = options.rpc_qos.codec.format;

        filter.service_name = id.service_name;
        filter.instance_id = id.instance_id;
        filter.min_major = id.version.major;
        filter.min_minor = id.version.minor;
        filter.enforce_wire_format = true;
        filter.expected_wire_format = options.rpc_qos.codec.format;
#if defined(__cpp_exceptions)
    } catch (const std::bad_alloc&) {
        return axon::core::Result<ServiceProxy>::Err(
            MakeSoaError(axon::core::StatusCode::kInternalError));
    }
#endif

    if (!Impl::ProxyRegistry::Instance().Register(impl->proxy_id, impl)) {
        impl->rpc_client.Stop();
        return axon::core::Result<ServiceProxy>::Err(
            MakeSoaError(axon::core::StatusCode::kUnavailable));
    }

    const FindServiceCallback sd_cb{&Impl::OnDiscoveryEventStatic, impl.get()};
    const auto find_res = discovery.StartFindService(filter, sd_cb);
    if (!find_res.HasValue()) {
        Impl::ProxyRegistry::Instance().Unregister(impl->proxy_id);
        impl->rpc_client.Stop();
        return axon::core::Result<ServiceProxy>::Err(find_res.Error());
    }
    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(impl->mutex);
        impl->find_handle = find_res.Value();
    }

    return axon::core::Result<ServiceProxy>::Ok(ServiceProxy(std::move(impl)));
}

void ServiceProxy::SetAvailabilityCallback(AvailabilityCallback cb) noexcept {
    const std::shared_ptr<Impl> impl = impl_;
    if (impl == nullptr) {
        return;
    }

    const std::size_t self_avail = CountProxyLinksOnCurrentThread(g_active_avail_cb, impl.get());
    std::uint64_t new_gen = 0U;
    std::uint64_t proxy_id = 0U;
    bool should_post_snapshot = false;

    {
        axon::osal::UniqueLock lock(impl->mutex);
        if (impl->state != ProxyState::kRunning) {
            impl->drain_cv.Wait(lock, [&impl, self_avail]() noexcept {
                return impl->inflight_avail_callbacks <= self_avail;
            });
            return;
        }

        if (impl->avail_cb.IsValid() || impl->inflight_avail_callbacks > self_avail) {
            // 只要存在已注册回调或仍有非本线程在途调用（含自重入/并发清除后），一律先撤下并排空
            impl->avail_cb = {};
            ++impl->avail_cb_generation;
            impl->drain_cv.Wait(lock, [&impl, self_avail]() noexcept {
                return impl->inflight_avail_callbacks <= self_avail;
            });
            if (impl->state != ProxyState::kRunning) {
                return;
            }
        }

        impl->avail_cb = cb;
        impl->avail_initial_delivered = false;
        new_gen = ++impl->avail_cb_generation;
        if (cb.IsValid()) {
            proxy_id = impl->proxy_id;
            should_post_snapshot = true;
        }
    }

    if (should_post_snapshot) {
        if (const auto loop = impl->event_loop.lock()) {
            PostEventLoopTaskChecked(*loop, Impl::AvailSnapshotTask{proxy_id, new_gen});
        }
    }
}

ServiceAvailability ServiceProxy::Availability() const noexcept {
    const std::shared_ptr<Impl> impl = impl_;
    if (impl == nullptr) {
        return ServiceAvailability::kUnavailable;
    }
    return impl->availability_atomic.load(std::memory_order_acquire);
}

const ServiceInstanceId& ServiceProxy::Id() const noexcept {
    static const ServiceInstanceId kEmptyId{};
    return (impl_ != nullptr) ? impl_->id : kEmptyId;
}

axon::core::Result<void> ServiceProxy::WaitForAvailable(axon::osal::Milliseconds timeout) noexcept {
    const std::shared_ptr<Impl> impl = impl_;
    if (impl == nullptr) {
        return axon::core::Result<void>::Err(MakeSoaError(axon::core::StatusCode::kUnavailable));
    }
    if (impl->runtime->IsOnManagedThread() || timeout.count() < 0) {
        return axon::core::Result<void>::Err(
            MakeSoaError(axon::core::StatusCode::kInvalidArgument));
    }

    axon::osal::UniqueLock lock(impl->mutex);
    if (impl->state != ProxyState::kRunning) {
        return axon::core::Result<void>::Err(MakeSoaError(axon::core::StatusCode::kUnavailable));
    }
    if (impl->availability == ServiceAvailability::kAvailable) {
        return axon::core::Result<void>::Ok();
    }
    if (timeout.count() == 0) {
        return axon::core::Result<void>::Err(MakeSoaError(axon::core::StatusCode::kTimeout));
    }

    const bool ready = impl->avail_cv.WaitFor(lock, timeout, [&impl]() noexcept {
        return impl->state != ProxyState::kRunning ||
               impl->availability == ServiceAvailability::kAvailable;
    });
    if (impl->state != ProxyState::kRunning) {
        return axon::core::Result<void>::Err(MakeSoaError(axon::core::StatusCode::kUnavailable));
    }
    if (ready && impl->availability == ServiceAvailability::kAvailable) {
        return axon::core::Result<void>::Ok();
    }
    return axon::core::Result<void>::Err(MakeSoaError(axon::core::StatusCode::kTimeout));
}

const axon::serde::CodecConfig& ServiceProxy::ActiveCodecConfig() const noexcept {
    return CodecForImpl(impl_);
}

const axon::serde::CodecConfig& ServiceProxy::CodecForImpl(
    const std::shared_ptr<Impl>& impl_ref) noexcept {
    static const axon::serde::CodecConfig kDefaultCodec = axon::serde::CodecConfig::CompactBinary();
    return (impl_ref != nullptr) ? impl_ref->rpc_qos.codec : kDefaultCodec;
}

std::uint64_t ServiceProxy::CurrentProviderEpoch(const std::shared_ptr<Impl>& impl_ref) noexcept {
    return (impl_ref != nullptr)
               ? impl_ref->provider_epoch_atomic.load(std::memory_order_acquire)
               : 0U;
}

axon::core::StatusCode ServiceProxy::ValidateFieldSetup(
    const std::shared_ptr<Impl>& impl_ref, std::string_view field_name,
    const axon::comm::QosPolicy& notifier_qos) noexcept {
    if (impl_ref == nullptr) {
        return axon::core::StatusCode::kUnavailable;
    }
    if (!detail::IsValidUserSymbol(field_name, detail::kMaxFieldNameLen) ||
        !detail::IsValidTransportName(notifier_qos.transport_name)) {
        return axon::core::StatusCode::kInvalidArgument;
    }
    if (!notifier_qos.transport_name.empty() &&
        NormalizeTransportName(notifier_qos.transport_name) !=
            impl_ref->normalized_transport.View()) {
        return axon::core::StatusCode::kInvalidArgument;
    }
    axon::osal::LockGuard<axon::osal::Mutex> guard(impl_ref->mutex);
    if (impl_ref->state != ProxyState::kRunning) {
        return axon::core::StatusCode::kUnavailable;
    }
    return axon::core::StatusCode::kOk;
}

axon::core::Result<axon::osal::Milliseconds> ServiceProxy::PrepareFieldRpcCall(
    const std::shared_ptr<Impl>& impl_ref, std::string_view field_name, bool is_setter,
    axon::osal::Milliseconds timeout, char* method_buf, std::size_t method_buf_cap,
    std::string_view& out_rpc_service, std::string_view& out_method_name,
    axon::comm::RpcClient*& out_client) noexcept {
    if (impl_ref == nullptr) {
        return axon::core::Result<axon::osal::Milliseconds>::Err(
            MakeSoaError(axon::core::StatusCode::kUnavailable));
    }
    if (impl_ref->runtime->IsOnManagedThread()) {
        return axon::core::Result<axon::osal::Milliseconds>::Err(
            MakeSoaError(axon::core::StatusCode::kInvalidArgument));
    }
    if (!detail::IsValidUserSymbol(field_name, detail::kMaxFieldNameLen) || timeout.count() < 0 ||
        method_buf == nullptr || method_buf_cap < detail::kMaxIdentifierLen) {
        return axon::core::Result<axon::osal::Milliseconds>::Err(
            MakeSoaError(axon::core::StatusCode::kInvalidArgument));
    }

    detail::RouteStackBuf stack_buf{};
    const std::string_view formatted =
        is_setter ? detail::FormatFieldSetterMethod(field_name, stack_buf)
                  : detail::FormatFieldGetterMethod(field_name, stack_buf);
    if (formatted.empty() || formatted.size() > method_buf_cap) {
        return axon::core::Result<axon::osal::Milliseconds>::Err(
            MakeSoaError(axon::core::StatusCode::kInvalidArgument));
    }

    if (impl_ref->availability_atomic.load(std::memory_order_acquire) !=
        ServiceAvailability::kAvailable) {
        return axon::core::Result<axon::osal::Milliseconds>::Err(
            MakeSoaError(axon::core::StatusCode::kUnavailable));
    }
    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(impl_ref->mutex);
        if (impl_ref->state != ProxyState::kRunning ||
            impl_ref->availability != ServiceAvailability::kAvailable) {
            return axon::core::Result<axon::osal::Milliseconds>::Err(
                MakeSoaError(axon::core::StatusCode::kUnavailable));
        }
    }

    std::memcpy(method_buf, formatted.data(), formatted.size());
    const axon::osal::Milliseconds effective_timeout =
        (timeout.count() == 0) ? axon::osal::Milliseconds(impl_ref->default_rpc_timeout_ms)
                               : timeout;
    out_rpc_service = impl_ref->rpc_service_fixed.View();
    out_method_name = std::string_view(method_buf, formatted.size());
    out_client = &impl_ref->rpc_client;
    return axon::core::Result<axon::osal::Milliseconds>::Ok(effective_timeout);
}

axon::core::Result<axon::osal::Milliseconds> ServiceProxy::PrepareRpcCall(
    const std::shared_ptr<Impl>& impl_ref, std::string_view method_name,
    axon::osal::Milliseconds timeout, bool check_managed_thread, std::string_view& out_rpc_service,
    axon::comm::RpcClient*& out_client) noexcept {
    if (impl_ref == nullptr) {
        return axon::core::Result<axon::osal::Milliseconds>::Err(
            MakeSoaError(axon::core::StatusCode::kUnavailable));
    }
    if (check_managed_thread && impl_ref->runtime->IsOnManagedThread()) {
        return axon::core::Result<axon::osal::Milliseconds>::Err(
            MakeSoaError(axon::core::StatusCode::kInvalidArgument));
    }
    if (!detail::IsValidUserSymbol(method_name, detail::kMaxIdentifierLen) || timeout.count() < 0) {
        return axon::core::Result<axon::osal::Milliseconds>::Err(
            MakeSoaError(axon::core::StatusCode::kInvalidArgument));
    }
    if (impl_ref->availability_atomic.load(std::memory_order_acquire) !=
        ServiceAvailability::kAvailable) {
        return axon::core::Result<axon::osal::Milliseconds>::Err(
            MakeSoaError(axon::core::StatusCode::kUnavailable));
    }
    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(impl_ref->mutex);
        if (impl_ref->state != ProxyState::kRunning ||
            impl_ref->availability != ServiceAvailability::kAvailable) {
            return axon::core::Result<axon::osal::Milliseconds>::Err(
                MakeSoaError(axon::core::StatusCode::kUnavailable));
        }
    }

    const axon::osal::Milliseconds effective_timeout =
        (timeout.count() == 0) ? axon::osal::Milliseconds(impl_ref->default_rpc_timeout_ms)
                               : timeout;
    out_rpc_service = impl_ref->rpc_service_fixed.View();
    out_client = &impl_ref->rpc_client;
    return axon::core::Result<axon::osal::Milliseconds>::Ok(effective_timeout);
}

axon::core::Result<std::shared_ptr<axon::comm::Publisher>> ServiceProxy::ResolveOneWayPublisher(
    std::string_view method_name, const axon::comm::QosPolicy& qos,
    bool& out_service_available) noexcept {
    out_service_available = false;
    const std::shared_ptr<Impl> impl = impl_;
    if (impl == nullptr) {
        return axon::core::Result<std::shared_ptr<axon::comm::Publisher>>::Err(
            MakeSoaError(axon::core::StatusCode::kUnavailable));
    }
    if (!detail::IsValidUserSymbol(method_name, detail::kMaxIdentifierLen) ||
        !detail::IsValidTransportName(qos.transport_name)) {
        return axon::core::Result<std::shared_ptr<axon::comm::Publisher>>::Err(
            MakeSoaError(axon::core::StatusCode::kInvalidArgument));
    }
    if (!qos.transport_name.empty() &&
        NormalizeTransportName(qos.transport_name) != impl->normalized_transport.View()) {
        return axon::core::Result<std::shared_ptr<axon::comm::Publisher>>::Err(
            MakeSoaError(axon::core::StatusCode::kInvalidArgument));
    }

    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(impl->mutex);
        if (impl->state != ProxyState::kRunning) {
            return axon::core::Result<std::shared_ptr<axon::comm::Publisher>>::Err(
                MakeSoaError(axon::core::StatusCode::kUnavailable));
        }
        if (impl->availability != ServiceAvailability::kAvailable) {
            out_service_available = false;
            return axon::core::Result<std::shared_ptr<axon::comm::Publisher>>::Ok(nullptr);
        }
    }

    // 热路径：扫描定长平凡 `oneway_slots` 命中后直接返回对应共享 Publisher，全程 0 堆分配
    {
        axon::osal::LockGuard<axon::osal::Mutex> lock(impl->oneway_mutex);
        for (std::size_t i = 0U; i < impl->oneway_slots.size(); ++i) {
            if (MatchesOneWaySlot(impl->oneway_slots[i], method_name, qos)) {
                out_service_available = true;
                return axon::core::Result<std::shared_ptr<axon::comm::Publisher>>::Ok(
                    impl->oneway_owners[i]);
            }
        }
    }

    // 冷路径：首次调用该 OneWay 方法时按代理域 QoS 创建并登记缓存
    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(impl->mutex);
        if (impl->state != ProxyState::kRunning) {
            return axon::core::Result<std::shared_ptr<axon::comm::Publisher>>::Err(
                MakeSoaError(axon::core::StatusCode::kUnavailable));
        }
        ++impl->active_sub_ops;
    }

    detail::RouteStackBuf topic_buf{};
    const std::string_view ow_topic = detail::FormatOneWayTopic(impl->id, method_name, topic_buf);
    if (ow_topic.empty()) {
        {
            axon::osal::LockGuard<axon::osal::Mutex> guard(impl->mutex);
            --impl->active_sub_ops;
        }
        impl->state_cv.NotifyAll();
        return axon::core::Result<std::shared_ptr<axon::comm::Publisher>>::Err(
            MakeSoaError(axon::core::StatusCode::kInvalidArgument));
    }

    axon::comm::QosPolicy effective_qos{};
#if defined(__cpp_exceptions)
    try {
#endif
        effective_qos = qos;
        effective_qos.transport_name = impl->rpc_qos.transport_name;
        effective_qos.codec = impl->rpc_qos.codec;
#if defined(__cpp_exceptions)
    } catch (const std::bad_alloc&) {
        {
            axon::osal::LockGuard<axon::osal::Mutex> guard(impl->mutex);
            --impl->active_sub_ops;
        }
        impl->state_cv.NotifyAll();
        return axon::core::Result<std::shared_ptr<axon::comm::Publisher>>::Err(
            MakeSoaError(axon::core::StatusCode::kInternalError));
    }
#endif

    auto pub_res = impl->runtime->CreatePublisher(ow_topic, effective_qos);
    std::shared_ptr<axon::comm::Publisher> created_pub{};
    axon::core::StatusCode err_code = axon::core::StatusCode::kOk;
    if (pub_res.HasValue()) {
#if defined(__cpp_exceptions)
        try {
#endif
            created_pub = std::make_shared<axon::comm::Publisher>(std::move(pub_res.Value()));
#if defined(__cpp_exceptions)
        } catch (const std::bad_alloc&) {
            err_code = axon::core::StatusCode::kInternalError;
        }
#endif
    }

    std::shared_ptr<axon::comm::Publisher> result_pub{};
    std::shared_ptr<axon::comm::Publisher> discard_pub{};
    if (pub_res.HasValue() && err_code == axon::core::StatusCode::kOk) {
        // active_sub_ops > 0 期间 Stop() 会等待在途操作清零后再回收 oneway 缓存，无竞态
        axon::osal::LockGuard<axon::osal::Mutex> lock(impl->oneway_mutex);
        std::size_t free_idx = impl->oneway_slots.size();
        for (std::size_t i = 0U; i < impl->oneway_slots.size(); ++i) {
            if (MatchesOneWaySlot(impl->oneway_slots[i], method_name, qos)) {
                result_pub = impl->oneway_owners[i];
                discard_pub = std::move(created_pub);
                break;
            }
            if (!impl->oneway_slots[i].occupied && free_idx == impl->oneway_slots.size()) {
                free_idx = i;
            }
        }
        if (result_pub == nullptr) {
            if (free_idx >= impl->oneway_slots.size()) {
                discard_pub = std::move(created_pub);
                err_code = axon::core::StatusCode::kUnavailable;
            } else {
                OneWayPubSlot& slot = impl->oneway_slots[free_idx];
                slot.occupied = true;
                slot.method_name.Assign(method_name);
                slot.e2e_enabled = effective_qos.e2e.enabled;
                slot.e2e_data_id = effective_qos.e2e.data_id;
                slot.e2e_max_delta = effective_qos.e2e.max_delta_counter;
                slot.lifespan_ms = effective_qos.lifespan_ms;
                impl->oneway_owners[free_idx] = created_pub;
                result_pub = std::move(created_pub);
            }
        }
    }

    bool still_running = false;
    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(impl->mutex);
        still_running = (impl->state == ProxyState::kRunning);
        --impl->active_sub_ops;
    }
    impl->state_cv.NotifyAll();

    if (discard_pub != nullptr) {
        discard_pub->Stop();
    }
    if (!pub_res.HasValue()) {
        return axon::core::Result<std::shared_ptr<axon::comm::Publisher>>::Err(pub_res.Error());
    }
    if (err_code != axon::core::StatusCode::kOk) {
        return axon::core::Result<std::shared_ptr<axon::comm::Publisher>>::Err(
            MakeSoaError(err_code));
    }
    if (!still_running) {
        return axon::core::Result<std::shared_ptr<axon::comm::Publisher>>::Err(
            MakeSoaError(axon::core::StatusCode::kUnavailable));
    }
    out_service_available = true;
    return axon::core::Result<std::shared_ptr<axon::comm::Publisher>>::Ok(std::move(result_pub));
}

axon::core::Result<EventSubscription> ServiceProxy::SubscribeTopicCommon(
    const std::shared_ptr<Impl>& impl, std::string_view symbol_name, bool is_field,
    const axon::comm::QosPolicy& qos, bool use_e2e_sm, const E2ESmConfig& sm_cfg,
    SubscriptionStateCallback state_cb, RawEventDispatchFn dispatcher) noexcept {
    if (impl == nullptr) {
        return axon::core::Result<EventSubscription>::Err(
            MakeSoaError(axon::core::StatusCode::kUnavailable));
    }
    const std::size_t max_len = is_field ? detail::kMaxFieldNameLen : detail::kMaxIdentifierLen;
    if (!detail::IsValidUserSymbol(symbol_name, max_len) ||
        !detail::IsValidTransportName(qos.transport_name) || !dispatcher) {
        return axon::core::Result<EventSubscription>::Err(
            MakeSoaError(axon::core::StatusCode::kInvalidArgument));
    }
    if (use_e2e_sm && !detail::IsValidE2ESmConfig(sm_cfg)) {
        return axon::core::Result<EventSubscription>::Err(
            MakeSoaError(axon::core::StatusCode::kInvalidArgument));
    }
    if (!qos.transport_name.empty() &&
        NormalizeTransportName(qos.transport_name) != impl->normalized_transport.View()) {
        return axon::core::Result<EventSubscription>::Err(
            MakeSoaError(axon::core::StatusCode::kInvalidArgument));
    }

    detail::RouteStackBuf topic_buf{};
    const std::string_view topic =
        is_field ? detail::FormatFieldNotifierTopic(impl->id, symbol_name, topic_buf)
                 : detail::FormatEventTopic(impl->id, symbol_name, topic_buf);
    if (topic.empty()) {
        return axon::core::Result<EventSubscription>::Err(
            MakeSoaError(axon::core::StatusCode::kInvalidArgument));
    }

    axon::comm::QosPolicy effective_qos{};
#if defined(__cpp_exceptions)
    try {
#endif
        effective_qos = qos;
        effective_qos.transport_name = impl->rpc_qos.transport_name;
        effective_qos.codec = impl->rpc_qos.codec;
        if (use_e2e_sm) {
            // Sample<T> 驱动单线程 E2EStateMachine，固定走 EventLoop 保序派发以消除数据竞争
            effective_qos.dispatch_mode = axon::comm::DispatchMode::kEventLoop;
        }
#if defined(__cpp_exceptions)
    } catch (const std::bad_alloc&) {
        return axon::core::Result<EventSubscription>::Err(
            MakeSoaError(axon::core::StatusCode::kInternalError));
    }
#endif

    std::shared_ptr<EventSubscription::Impl> sub_impl{};
    axon::comm::MessageCallback comm_cb{};
#if defined(__cpp_exceptions)
    try {
#endif
        sub_impl = std::make_shared<EventSubscription::Impl>();
        sub_impl->proxy_impl = impl;
        sub_impl->event_name.Assign(symbol_name);
        sub_impl->is_field = is_field;
        sub_impl->use_e2e_sm = use_e2e_sm;
        if (use_e2e_sm) {
            sub_impl->e2e_sm = E2EStateMachine(sm_cfg);
        }
        sub_impl->state_cb = state_cb;

        std::weak_ptr<EventSubscription::Impl> weak_sub = sub_impl;
        std::weak_ptr<ServiceProxy::Impl> weak_proxy = impl;
        comm_cb = [weak_sub, weak_proxy,
                   fn = std::move(dispatcher)](const axon::comm::FrameView& frame) noexcept {
            const auto sub = weak_sub.lock();
            const auto proxy = weak_proxy.lock();
            if (sub == nullptr || proxy == nullptr) {
                return;
            }
            ServiceProxy::Impl::ScopedProxyGuard proxy_guard(proxy, false);
            if (!proxy_guard.Entered()) {
                return;
            }
            EventSubscription::Impl::ScopedSubGuard sub_guard(sub);
            if (!sub_guard.Entered()) {
                return;
            }

            E2ESmState sm_state = E2ESmState::kNoData;
            if (sub->use_e2e_sm) {
                sm_state = sub->e2e_sm.OnCheck(frame.e2e_status);
                sub->e2e_state_atomic.store(sm_state, std::memory_order_release);
            }
            fn(frame, sm_state);
        };
#if defined(__cpp_exceptions)
    } catch (const std::bad_alloc&) {
        return axon::core::Result<EventSubscription>::Err(
            MakeSoaError(axon::core::StatusCode::kInternalError));
    }
#endif

    std::uint64_t new_sub_id = 0U;
    std::uint64_t proxy_id = 0U;
    bool slot_reserved = false;
    bool initial_available = false;
    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(impl->mutex);
        if (impl->state != ProxyState::kRunning) {
            return axon::core::Result<EventSubscription>::Err(
                MakeSoaError(axon::core::StatusCode::kUnavailable));
        }
        for (auto& weak_slot : impl->subscriptions) {
            if (weak_slot.expired()) {
                new_sub_id = impl->next_sub_id++;
                sub_impl->sub_id = new_sub_id;
                weak_slot = sub_impl;
                slot_reserved = true;
                initial_available = (impl->availability == ServiceAvailability::kAvailable);
                proxy_id = impl->proxy_id;
                ++impl->active_sub_ops;
                break;
            }
        }
    }
    if (!slot_reserved) {
        return axon::core::Result<EventSubscription>::Err(
            MakeSoaError(axon::core::StatusCode::kUnavailable));
    }

    auto sub_res = impl->runtime->CreateSubscriber(topic, std::move(comm_cb), effective_qos);
    if (!sub_res.HasValue()) {
        impl->DetachSubscription(new_sub_id);
        {
            axon::osal::LockGuard<axon::osal::Mutex> guard(impl->mutex);
            --impl->active_sub_ops;
        }
        impl->state_cv.NotifyAll();
        return axon::core::Result<EventSubscription>::Err(sub_res.Error());
    }

    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(sub_impl->mutex);
        sub_impl->comm_sub = std::move(sub_res.Value());
        if (!sub_impl->availability_updated_by_discovery && !sub_impl->initial_state_delivered) {
            sub_impl->pub_state = initial_available ? SubscriptionState::kSubscribed
                                                    : SubscriptionState::kSubscribing;
        }
        sub_impl->lifecycle = SubLifecycle::kActive;
        sub_impl->active_atomic.store(true, std::memory_order_release);
    }

    bool still_running = false;
    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(impl->mutex);
        still_running = (impl->state == ProxyState::kRunning);
        --impl->active_sub_ops;
    }
    impl->state_cv.NotifyAll();

    if (!still_running) {
        sub_impl->StopInternal(true);
        return axon::core::Result<EventSubscription>::Err(
            MakeSoaError(axon::core::StatusCode::kUnavailable));
    }

    if (state_cb.IsValid()) {
        if (const auto loop = impl->event_loop.lock()) {
            const ServiceProxy::Impl::SubStateSnapshotTask task{proxy_id, new_sub_id};
            PostEventLoopTaskChecked(*loop, task);
        }
    }

    return axon::core::Result<EventSubscription>::Ok(EventSubscription(std::move(sub_impl)));
}

axon::core::Result<EventSubscription> ServiceProxy::SubscribeEventInternal(
    std::string_view event_name, const axon::comm::QosPolicy& qos, bool use_e2e_sm,
    const E2ESmConfig& sm_cfg, SubscriptionStateCallback state_cb,
    RawEventDispatchFn dispatcher) noexcept {
    return SubscribeTopicCommon(impl_, event_name, false, qos, use_e2e_sm, sm_cfg, state_cb,
                                std::move(dispatcher));
}

axon::core::Result<EventSubscription> ServiceProxy::SubscribeFieldInternal(
    const std::shared_ptr<Impl>& impl_ref, std::string_view field_name,
    const axon::comm::QosPolicy& qos, bool use_e2e_sm, const E2ESmConfig& sm_cfg,
    SubscriptionStateCallback state_cb, RawEventDispatchFn dispatcher) noexcept {
    return SubscribeTopicCommon(impl_ref, field_name, true, qos, use_e2e_sm, sm_cfg, state_cb,
                                std::move(dispatcher));
}

E2ESmState ServiceProxy::GetE2EState(std::string_view event_name) const noexcept {
    const std::shared_ptr<Impl> impl = impl_;
    if (impl == nullptr || event_name.empty()) {
        return E2ESmState::kNoData;
    }
    axon::osal::LockGuard<axon::osal::Mutex> guard(impl->mutex);
    if (impl->state != ProxyState::kRunning) {
        return E2ESmState::kNoData;
    }
    for (const auto& weak_sub : impl->subscriptions) {
        const auto sub = weak_sub.lock();
        if (sub != nullptr && !sub->is_field && sub->use_e2e_sm &&
            sub->active_atomic.load(std::memory_order_acquire) &&
            sub->event_name.len == event_name.size() && sub->event_name.View() == event_name) {
            return sub->e2e_state_atomic.load(std::memory_order_acquire);
        }
    }
    return E2ESmState::kNoData;
}

void ServiceProxy::Stop() noexcept {
    const std::shared_ptr<Impl> impl = impl_;
    if (impl == nullptr) {
        return;
    }

    const std::size_t self_proxy = CountProxyLinksOnCurrentThread(g_active_proxy_cb, impl.get());
    FindHandle find_handle_to_stop{};
    std::uint64_t proxy_id_to_unregister = 0U;

    {
        axon::osal::UniqueLock lock(impl->mutex);
        if (impl->state == ProxyState::kStopped) {
            if (self_proxy == 0U) {
                impl->drain_cv.Wait(lock,
                                    [&impl]() noexcept { return impl->inflight_callbacks == 0U; });
            }
            return;
        }
        if (impl->state == ProxyState::kStopping) {
            if (self_proxy == 0U) {
                impl->drain_cv.Wait(lock, [&impl]() noexcept {
                    return impl->state == ProxyState::kStopped && impl->inflight_callbacks == 0U;
                });
            }
            return;
        }

        impl->state_cv.Wait(lock, [&impl]() noexcept { return impl->active_sub_ops == 0U; });

        if (impl->state == ProxyState::kStopped) {
            if (self_proxy == 0U) {
                impl->drain_cv.Wait(lock,
                                    [&impl]() noexcept { return impl->inflight_callbacks == 0U; });
            }
            return;
        }
        if (impl->state == ProxyState::kStopping) {
            if (self_proxy == 0U) {
                impl->drain_cv.Wait(lock, [&impl]() noexcept {
                    return impl->state == ProxyState::kStopped && impl->inflight_callbacks == 0U;
                });
            }
            return;
        }

        impl->state = ProxyState::kStopping;
        impl->availability = ServiceAvailability::kUnavailable;
        impl->availability_atomic.store(ServiceAvailability::kUnavailable,
                                        std::memory_order_release);
        impl->avail_cb = {};
        ++impl->avail_cb_generation;
        find_handle_to_stop = impl->find_handle;
        impl->find_handle = {};
        proxy_id_to_unregister = impl->proxy_id;
    }

    // 唤醒任何阻塞在 WaitForAvailable() 的调用线程
    impl->avail_cv.NotifyAll();

    // 1. 注销代理路由注册表，阻断滞留 EventLoop 队列的初始快照任务进入
    Impl::ProxyRegistry::Instance().Unregister(proxy_id_to_unregister);

    // 2. 注销服务发现监听并排空在途发现回调
    if (find_handle_to_stop.IsValid() && impl->discovery != nullptr) {
        StopFindServiceBestEffort(*impl->discovery, find_handle_to_stop);
    }

    // 3. 栈上分批停止并排空全部关联事件订阅（0 堆分配、无锁嵌套）
    for (;;) {
        std::array<std::shared_ptr<EventSubscription::Impl>, kSubBatchSize> batch{};
        std::size_t count = 0U;
        {
            axon::osal::LockGuard<axon::osal::Mutex> guard(impl->mutex);
            for (auto& weak_slot : impl->subscriptions) {
                if (auto locked = weak_slot.lock()) {
                    weak_slot.reset();
                    batch[count++] = std::move(locked);
                    if (count == kSubBatchSize) {
                        break;
                    }
                } else {
                    weak_slot.reset();
                }
            }
        }
        if (count == 0U) {
            break;
        }
        for (std::size_t i = 0U; i < count; ++i) {
            batch[i]->StopInternal(false);
        }
    }

    // 4. 停止 RpcClient（取消挂起请求并排空在途回调）与全部 OneWay 缓存发布器（0 堆交换）
    impl->rpc_client.Stop();

    std::array<std::shared_ptr<axon::comm::Publisher>, kMaxOneWayPublishers> oneway_to_stop{};
    {
        axon::osal::LockGuard<axon::osal::Mutex> lock(impl->oneway_mutex);
        oneway_to_stop.swap(impl->oneway_owners);
        impl->oneway_slots.fill(OneWayPubSlot{});
    }
    for (auto& pub : oneway_to_stop) {
        if (pub != nullptr) {
            pub->Stop();
        }
    }

    // 5. 等待全部在途回调归零（扣除当前线程自重入深度）并进入终态 kStopped
    {
        axon::osal::UniqueLock lock(impl->mutex);
        impl->drain_cv.Wait(lock, [&impl, self_proxy]() noexcept {
            return impl->inflight_callbacks <= self_proxy;
        });
        impl->state = ProxyState::kStopped;
    }
    impl->state_cv.NotifyAll();
    impl->avail_cv.NotifyAll();
    impl->drain_cv.NotifyAll();
}

}  // namespace axon::soa
