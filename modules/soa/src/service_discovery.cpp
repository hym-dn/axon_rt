/**
 * @file service_discovery.cpp
 * @brief `axon::soa::ServiceDiscovery` 去中心化服务发现引擎实现。
 *
 * @details **核心量产工程设计**：
 *          1. **全路径零堆容器与有界内存**：
 *             - 远端表、本地 Offer 表与监听表全部在 `Start()` 按 `DiscoveryConfig`
 * 上限一次性预分配/预留 （运行期 0 次扩容、防无限 Offer/Find DoS）；
 *             - 收包状态派发、TTL 过期驱逐、初始快照交付、`kFind` 回播与 `Stop()` 优雅下线全部采用
 *               栈上定长 `axon::core::StaticVector` 分批处理，**彻底移除所有
 * `std::vector<PendingNotification>` 及停机期临时
 * `std::vector`**，高并发大批量场景同样零丢通知、零周期性堆分配；
 *             - 周期定时器使用 16B 平凡可拷贝 `TimerTickTask`（`static_assert` 锁定 SBO），全平台每
 * tick 0 堆分配。
 *          2. **严格无环三级锁序**：
 *             - Level 1：`impl_mutex_`（独立短锁，关联 `stop_done_cv_`
 * 等待期释放并唤醒重持，绝不嵌套其它锁）；
 *             - Level 2：`Impl::announce_tx_mutex`（串行化 `offer_seq` 推进与
 * `announce_pub.Publish`，防“僵尸复活”）；
 *             - Level 3：`Impl::mutex`（保护本地/远端/监听/排空表，调用
 * `Publish`/`CancelTimer`/用户回调前必先解锁）；
 *             - 独立叶锁：`Impl::TimerRegistry::mutex`（纳秒级弱引用查找，不与上述任何锁嵌套）。
 *          3. **零死锁零 UAF 的 `CallbackGate` 同步排空**：
 *             - 逐条校验 `active` 再增 `inflight` + `thread_local ActiveCallbackFrame`
 * 指针级自重入识别；
 *             - `stopping_impl_` + `draining_listeners` 保证并发 `Stop()` 与 `StopFindService()`
 * 全部同步排空。
 */

#include <axon/soa/service_discovery.h>

#include <axon/core/assert.h>
#include <axon/core/static_vector.h>
#include <axon/io/event_loop.h>
#include <axon/io/timer_handle.h>
#include <axon/osal/clock.h>
#include <axon/osal/process.h>

#include "routing.h"
#include "sd_protocol.h"
#include "validation.h"

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <new>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

namespace axon::soa {

namespace {

/// @brief 单个本地 Offer 对 `kFind` 探测的防洪泛滑动窗口时长（50ms）。
constexpr std::uint64_t kFindReplyWindowNs = 50ULL * 1000000ULL;

/// @brief 单个本地 Offer 在每个防洪泛窗口内最多即时回播的 `kOffer` 帧数。
constexpr std::uint32_t kMaxFindRepliesPerWindow = 4U;

/// @brief `OnQueryFrame` 与 `Stop()` 栈上定长发包批次容量（超限时分批处理，0 堆分配、0 丢帧）。
constexpr std::size_t kSdFrameStackBatchSize = 8U;

/// @brief 可用性回调栈上定长派发批次容量（16 × ~128B ≈ 2KB 栈帧，超限时按句柄/槽位游标续批，0
/// 丢通知）。
constexpr std::size_t kNotifyStackBatchSize = 16U;

/// @brief 单轮 TTL 过期驱逐栈上定长暂存槽位数（超限时自动续批，0 堆分配）。
constexpr std::size_t kExpiredSlotStackBatchSize = 8U;

/// @brief 进程级单调 `provider_epoch` 高水位（跨 `Stop()/Start()` 与多 `ServiceDiscovery`
/// 实例严格递增）。
std::atomic<std::uint64_t> g_process_epoch_high_water{0U};

/// @brief 进程级 `ServiceDiscovery` 定时路由实例编号生成器。
std::atomic<std::uint64_t> g_next_sd_instance_id{1U};

/**
 * @brief 定长 64B 内联名称槽（零堆分配存储服务名与传输名）。
 */
struct FixedName {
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
static_assert(std::is_trivially_copyable_v<FixedName>,
              "FixedName 必须保持平凡可拷贝，严禁引入动态堆成员");

/**
 * @brief 预编码完成的栈上/成员定长 SD 线格式报文帧。
 */
struct EncodedSdFrame {
    std::array<std::uint8_t, detail::kSdMaxPacketBytes> bytes{};
    std::size_t length{0U};
};
static_assert(std::is_trivially_copyable_v<EncodedSdFrame>,
              "EncodedSdFrame 必须保持平凡可拷贝，确保心跳与分批收发零堆分配");

/**
 * @brief 内部定长服务发现过滤条件（替代 `ServiceFilter` 中的
 * `std::string`，消除监听表多余堆成员）。
 */
struct FixedServiceFilter {
    FixedName service_name{};
    std::uint16_t instance_id{kAnyInstanceId};
    std::uint16_t min_major{0U};
    std::uint16_t min_minor{0U};
    bool enforce_wire_format{false};
    axon::serde::WireFormat expected_wire_format{axon::serde::WireFormat::kCompactBinary};
};
static_assert(std::is_trivially_copyable_v<FixedServiceFilter>,
              "FixedServiceFilter 必须保持平凡可拷贝，消除匹配热路径动态成员");

[[nodiscard]] FixedServiceFilter MakeFixedFilter(const ServiceFilter& filter) noexcept {
    FixedServiceFilter fixed{};
    fixed.service_name.Assign(filter.service_name);
    fixed.instance_id = filter.instance_id;
    fixed.min_major = filter.min_major;
    fixed.min_minor = filter.min_minor;
    fixed.enforce_wire_format = filter.enforce_wire_format;
    fixed.expected_wire_format = filter.expected_wire_format;
    return fixed;
}

[[nodiscard]] std::string_view NormalizeTransportName(std::string_view name) noexcept {
    return (name == axon::comm::CommRuntime::kDefaultTransportName) ? std::string_view{} : name;
}

[[nodiscard]] std::uint64_t ComputeDeadlineNs(std::uint64_t now_ns, std::uint32_t ttl_ms) noexcept {
    constexpr std::uint64_t kNsPerMs = 1000000ULL;
    const std::uint64_t delta_ns = static_cast<std::uint64_t>(ttl_ms) * kNsPerMs;
    constexpr std::uint64_t kMaxU64 = (std::numeric_limits<std::uint64_t>::max)();
    return (delta_ns > kMaxU64 - now_ns) ? kMaxU64 : (now_ns + delta_ns);
}

[[nodiscard]] bool IsValidServiceFilter(const ServiceFilter& filter) noexcept {
    if (!detail::IsValidUserSymbol(filter.service_name, detail::kMaxIdentifierLen) ||
        filter.instance_id == 0U) {
        return false;
    }
    return !filter.enforce_wire_format ||
           static_cast<std::uint8_t>(filter.expected_wire_format) <=
               static_cast<std::uint8_t>(axon::serde::WireFormat::kSomeIpTlv);
}

/**
 * @brief 远端服务表预分配定长槽位（无 `std::string` 成员，全程 0 堆分配）。
 */
struct RemoteSlot {
    bool occupied{false};
    FixedName service_name{};
    FixedName transport_name{};
    std::uint16_t instance_id{0U};
    std::uint16_t major_version{0U};
    std::uint16_t minor_version{0U};
    axon::serde::WireFormat wire_format{axon::serde::WireFormat::kCompactBinary};
    std::uint64_t provider_pid{0U};
    std::uint64_t provider_epoch{0U};
    std::uint32_t last_offer_seq{0U};
    std::uint32_t heartbeat_hint_ms{0U};
    std::uint64_t deadline_ns{0U};
};
static_assert(std::is_trivially_copyable_v<RemoteSlot>,
              "RemoteSlot 必须保持平凡可拷贝，确保远端发现表续租与过期巡检零堆分配");

/**
 * @brief 本地服务发布条目（持有预编码心跳帧缓冲、就绪标志与防洪泛计数）。
 */
struct LocalOfferEntry {
    OfferHandle handle{};
    FixedName service_name{};
    FixedName transport_name{};
    std::uint16_t instance_id{0U};
    std::uint16_t major_version{0U};
    std::uint16_t minor_version{0U};
    axon::serde::WireFormat wire_format{axon::serde::WireFormat::kCompactBinary};
    std::uint32_t interval_ms{500U};
    std::uint32_t effective_ttl_ms{2000U};
    std::uint64_t provider_pid{0U};
    std::uint64_t provider_epoch{0U};
    std::uint32_t offer_seq{1U};
    std::uint64_t timer_generation{1U};
    bool ready{false};  ///< 仅在定时器挂载成功后置 true，防止初始化失败前被 `OnQueryFrame` 提前误播
    axon::io::TimerHandle timer{};
    EncodedSdFrame encoded_offer{};
    std::uint64_t find_reply_window_start_ns{0U};
    std::uint32_t find_reply_window_count{0U};
};
static_assert(std::is_trivially_copyable_v<LocalOfferEntry>,
              "LocalOfferEntry 必须保持平凡可拷贝，确保本地 Offer 表与心跳热路径零堆分配");

/**
 * @brief 服务发现监听条目（由 `std::shared_ptr` 托管）。
 *
 * @note 过滤条件已收口为平凡定长 `FixedServiceFilter`；唯一非平凡成员 `callback`（`std::function`）
 *       仅在控制面 `StartFindService()` 注册期一次性 `std::move` 托管，派发阶段只引用不拷贝，
 *       且活跃与排空总条目严格受 `DiscoveryConfig::max_listeners` 容量上限约束。
 */
struct ListenerEntry {
    FindHandle handle{};
    FixedServiceFilter filter{};
    FindServiceCallback callback{};
    bool active{true};
    bool initial_snapshot_done{false};
    std::size_t inflight{0U};
};

/**
 * @brief 锁外待派发的单条监听者任务项（不含 `std::string`/`DiscoveredService`，持锁收集阶段严格 0
 * 堆分配）。
 *
 * @note 唯一非平凡成员 `listener`（`std::shared_ptr`）用于在锁外 `CallbackGate` 期间安全延寿，
 *       批次容量固定为 `kNotifyStackBatchSize = 16`。
 */
struct PendingListenerDispatch {
    std::shared_ptr<ListenerEntry> listener{};
    ServiceAvailability availability{ServiceAvailability::kUnavailable};
    bool use_previous{false};
};

using ListenerDispatchBatch =
    axon::core::StaticVector<PendingListenerDispatch, kNotifyStackBatchSize>;

/**
 * @brief 线程局部在途回调栈帧（零堆侵入式链表，按 `ListenerEntry*` 指针精确识别自重入）。
 */
struct ActiveCallbackFrame {
    const ActiveCallbackFrame* prev{nullptr};
    const void* owner_impl{nullptr};
    const ListenerEntry* listener{nullptr};
};

thread_local const ActiveCallbackFrame* g_active_callback_frame{nullptr};

class ActiveCallbackScope final {
public:
    ActiveCallbackScope(const void* owner_impl, const ListenerEntry* listener) noexcept {
        frame_.prev = g_active_callback_frame;
        frame_.owner_impl = owner_impl;
        frame_.listener = listener;
        g_active_callback_frame = &frame_;
    }

    ~ActiveCallbackScope() noexcept { g_active_callback_frame = frame_.prev; }

    ActiveCallbackScope(const ActiveCallbackScope&) = delete;
    ActiveCallbackScope& operator=(const ActiveCallbackScope&) = delete;

private:
    ActiveCallbackFrame frame_{};
};

[[nodiscard]] std::size_t CountSelfInflight(const ListenerEntry* target) noexcept {
    std::size_t count = 0U;
    for (const ActiveCallbackFrame* f = g_active_callback_frame; f != nullptr; f = f->prev) {
        if (f->listener == target) {
            ++count;
        }
    }
    return count;
}

[[nodiscard]] bool IsCurrentThreadInImplCallback(const void* owner_impl) noexcept {
    for (const ActiveCallbackFrame* f = g_active_callback_frame; f != nullptr; f = f->prev) {
        if (f->owner_impl == owner_impl) {
            return true;
        }
    }
    return false;
}

[[nodiscard]] bool MatchesIdentityAndVersion(const RemoteSlot& slot,
                                             const FixedServiceFilter& filter) noexcept {
    if (slot.service_name.View() != filter.service_name.View()) {
        return false;
    }
    if (filter.instance_id != kAnyInstanceId && slot.instance_id != filter.instance_id) {
        return false;
    }
    if (filter.min_major != 0U && slot.major_version != filter.min_major) {
        return false;
    }
    return slot.minor_version >= filter.min_minor;
}

[[nodiscard]] bool MatchesWireFormat(const RemoteSlot& slot,
                                     const FixedServiceFilter& filter) noexcept {
    return !filter.enforce_wire_format || slot.wire_format == filter.expected_wire_format;
}

[[nodiscard]] bool FillSnapshot(const RemoteSlot& slot, ServiceAvailability availability,
                                DiscoveredService& out) noexcept {
#if defined(__cpp_exceptions)
    try {
#endif
        out.id.service_name.assign(slot.service_name.View().data(),
                                   slot.service_name.View().size());
        out.id.instance_id = slot.instance_id;
        out.id.version.major = slot.major_version;
        out.id.version.minor = slot.minor_version;
        out.transport_name.assign(slot.transport_name.View().data(),
                                  slot.transport_name.View().size());
        out.provider_pid = slot.provider_pid;
        out.provider_epoch = slot.provider_epoch;
        out.heartbeat_hint_ms = slot.heartbeat_hint_ms;
        out.wire_format = slot.wire_format;
        out.availability = availability;
        return true;
#if defined(__cpp_exceptions)
    } catch (const std::bad_alloc&) {
        return false;
    }
#endif
}

[[nodiscard]] bool EncodeLocalOfferBuffer(LocalOfferEntry& offer) noexcept {
    detail::SdPacketView pkt{};
    pkt.kind = static_cast<std::uint8_t>(detail::SdMessageKind::kOffer);
    pkt.wire_codec = static_cast<std::uint8_t>(offer.wire_format);
    pkt.instance_id = offer.instance_id;
    pkt.major_version = offer.major_version;
    pkt.minor_version = offer.minor_version;
    pkt.ttl_ms = offer.effective_ttl_ms;
    pkt.heartbeat_hint_ms = offer.interval_ms;
    pkt.offer_seq = offer.offer_seq;
    pkt.provider_pid = offer.provider_pid;
    pkt.provider_epoch = offer.provider_epoch;
    pkt.service_name = offer.service_name.View();
    pkt.transport_name = offer.transport_name.View();

    auto enc = detail::EncodeSdPacket(pkt, axon::core::ByteSpan(offer.encoded_offer.bytes.data(),
                                                                offer.encoded_offer.bytes.size()));
    if (!enc.HasValue()) {
        offer.encoded_offer.length = 0U;
        return false;
    }
    offer.encoded_offer.length = enc.Value();
    return true;
}

void AdvanceOfferSeqAndPatch(LocalOfferEntry& offer) noexcept {
    constexpr std::uint32_t kMaxHeartbeatSeq = (std::numeric_limits<std::uint32_t>::max)() - 1U;
    if (offer.offer_seq < kMaxHeartbeatSeq) {
        ++offer.offer_seq;
        const bool patched = detail::PatchSdOfferSeqInPlace(
            axon::core::ByteSpan(offer.encoded_offer.bytes.data(), offer.encoded_offer.length),
            offer.offer_seq);
        AXON_ASSERT(patched);
        static_cast<void>(patched);
    } else {
        offer.provider_epoch = detail::GenerateProviderEpoch(g_process_epoch_high_water);
        offer.offer_seq = 1U;
        const bool ok = EncodeLocalOfferBuffer(offer);
        AXON_ASSERT(ok);
        static_cast<void>(ok);
    }
}

[[nodiscard]] bool BuildStopOfferFrame(LocalOfferEntry& offer, EncodedSdFrame& out_frame) noexcept {
    constexpr std::uint32_t kMaxSeq = (std::numeric_limits<std::uint32_t>::max)();
    if (offer.offer_seq < kMaxSeq) {
        ++offer.offer_seq;
    }
    detail::SdPacketView pkt{};
    pkt.kind = static_cast<std::uint8_t>(detail::SdMessageKind::kStopOffer);
    pkt.wire_codec = static_cast<std::uint8_t>(offer.wire_format);
    pkt.instance_id = offer.instance_id;
    pkt.major_version = offer.major_version;
    pkt.minor_version = offer.minor_version;
    pkt.ttl_ms = 0U;
    pkt.heartbeat_hint_ms = 0U;
    pkt.offer_seq = offer.offer_seq;
    pkt.provider_pid = offer.provider_pid;
    pkt.provider_epoch = offer.provider_epoch;
    pkt.service_name = offer.service_name.View();
    pkt.transport_name = offer.transport_name.View();

    auto enc = detail::EncodeSdPacket(
        pkt, axon::core::ByteSpan(out_frame.bytes.data(), out_frame.bytes.size()));
    if (!enc.HasValue()) {
        out_frame.length = 0U;
        return false;
    }
    out_frame.length = enc.Value();
    return true;
}

}  // namespace

struct ServiceDiscovery::Impl : public std::enable_shared_from_this<ServiceDiscovery::Impl> {
    std::uint64_t sd_instance_id{0U};
    DiscoveryConfig config{};
    FixedName normalized_sd_transport{};
    std::weak_ptr<axon::io::EventLoop> event_loop{};

    axon::comm::Publisher announce_pub{};
    axon::comm::Publisher query_pub{};
    axon::comm::Subscriber announce_sub{};
    axon::comm::Subscriber query_sub{};

    // 锁级 2：串行化 announce 通道的 seq 推进与 Publish，保证 kOffer/kStopOffer 严格保序不“复活”
    axon::osal::Mutex announce_tx_mutex{};
    // 锁级 3：保护运行状态、本地 Offer 表、远端发现表、监听表与排空表
    mutable axon::osal::Mutex mutex{};
    axon::osal::ConditionVariable drain_cv{};

    bool running{false};
    axon::io::TimerHandle ttl_timer{};
    std::uint64_t next_offer_handle{1U};
    std::uint64_t next_find_handle{1U};

    // 以下 4 个容器均在 Start() 一次性按配置上限 reserve/resize，运行期零动态扩容
    std::vector<LocalOfferEntry> local_offers{};
    std::vector<RemoteSlot> remote_table{};
    std::size_t active_remote_count{0U};
    std::vector<std::shared_ptr<ListenerEntry>> listeners{};
    std::vector<std::shared_ptr<ListenerEntry>> draining_listeners{};

    // 无锁黑匣子诊断计数器
    std::atomic<std::uint64_t> malformed_packets{0U};
    std::atomic<std::uint64_t> stale_packets_ignored{0U};
    std::atomic<std::uint64_t> conflict_offers{0U};
    std::atomic<std::uint64_t> table_overflow_drops{0U};
    std::atomic<std::uint64_t> transport_mismatch_drops{0U};
    std::atomic<std::uint64_t> codec_mismatch_drops{0U};
    std::atomic<std::uint64_t> find_probes_sent{0U};
    std::atomic<std::uint64_t> offers_published{0U};

    [[nodiscard]] RemoteSlot* FindRemoteSlotLocked(std::string_view service_name,
                                                   std::uint16_t instance_id,
                                                   std::uint16_t major_version) noexcept {
        for (RemoteSlot& slot : remote_table) {
            if (slot.occupied && slot.instance_id == instance_id &&
                slot.major_version == major_version &&
                slot.service_name.len == service_name.size() &&
                slot.service_name.View() == service_name) {
                return &slot;
            }
        }
        return nullptr;
    }

    [[nodiscard]] RemoteSlot* FindFreeRemoteSlotLocked() noexcept {
        for (RemoteSlot& slot : remote_table) {
            if (!slot.occupied) {
                return &slot;
            }
        }
        return nullptr;
    }

    [[nodiscard]] LocalOfferEntry* FindLocalOfferLocked(OfferHandle handle) noexcept {
        for (LocalOfferEntry& offer : local_offers) {
            if (offer.handle == handle) {
                return &offer;
            }
        }
        return nullptr;
    }

    void EraseDrainingListenerIfIdleLocked(const ListenerEntry* target) noexcept {
        for (std::size_t i = 0U; i < draining_listeners.size(); ++i) {
            if (draining_listeners[i].get() == target && draining_listeners[i]->inflight == 0U) {
                draining_listeners.erase(draining_listeners.begin() +
                                         static_cast<std::ptrdiff_t>(i));
                return;
            }
        }
    }

    bool InvokeListenerUnlocked(const std::shared_ptr<ListenerEntry>& listener,
                                ServiceAvailability availability,
                                const DiscoveredService& info) noexcept {
        if (listener == nullptr) {
            return false;
        }
        {
            axon::osal::LockGuard lock(mutex);
            if (!listener->active) {
                return false;
            }
            ++listener->inflight;
        }
        {
            ActiveCallbackScope scope(this, listener.get());
#if defined(__cpp_exceptions)
            try {
#endif
                if (listener->callback) {
                    listener->callback(availability, info);
                }
#if defined(__cpp_exceptions)
            } catch (...) {
                // 隔离用户回调异常，防止跨越 noexcept 边界触发 std::terminate
            }
#endif
        }
        bool notify_drain = false;
        {
            axon::osal::LockGuard lock(mutex);
            AXON_ASSERT(listener->inflight > 0U);
            if (listener->inflight > 0U) {
                --listener->inflight;
            }
            if (!listener->active) {
                notify_drain = true;
                if (listener->inflight == 0U) {
                    EraseDrainingListenerIfIdleLocked(listener.get());
                }
            }
        }
        if (notify_drain) {
            drain_cv.NotifyAll();
        }
        return true;
    }

    /**
     * @brief 以栈上 `ListenerDispatchBatch` 分批派发单个远端槽位的状态跃迁（持锁阶段 0 堆分配、0
     * 丢通知）。
     *
     * @note 使用单调递增的 `listener->handle.value` 作为续批游标，即使回调内自重入删改 `listeners`
     *       也不会跳过或重复任何其它监听者；同一事件的所有匹配监听者锁外共享同一份
     * `DiscoveredService` 快照，避免在锁内及每个监听者上重复构造 `std::string`。
     */
    void DispatchSlotTransitionUnlocked(const RemoteSlot* previous, const RemoteSlot& current,
                                        bool is_unavailable) noexcept {
        DiscoveredService cur_snap{};
        bool cur_snap_ready = false;
        DiscoveredService prev_snap{};
        bool prev_snap_ready = false;

        std::uint64_t cursor_handle = 0U;
        for (;;) {
            ListenerDispatchBatch batch{};
            bool has_more = false;

            {
                axon::osal::LockGuard lock(mutex);
                if (!running) {
                    return;
                }
                for (const std::shared_ptr<ListenerEntry>& listener : listeners) {
                    if (listener == nullptr || !listener->active ||
                        !listener->initial_snapshot_done ||
                        listener->handle.value <= cursor_handle) {
                        continue;
                    }

                    bool should_notify = false;
                    ServiceAvailability event = ServiceAvailability::kUnavailable;
                    bool use_previous = false;

                    if (is_unavailable) {
                        if (MatchesIdentityAndVersion(current, listener->filter) &&
                            MatchesWireFormat(current, listener->filter)) {
                            should_notify = true;
                            event = ServiceAvailability::kUnavailable;
                        }
                    } else {
                        const bool prev_matched =
                            (previous != nullptr) &&
                            MatchesIdentityAndVersion(*previous, listener->filter) &&
                            MatchesWireFormat(*previous, listener->filter);
                        const bool cur_id_matched =
                            MatchesIdentityAndVersion(current, listener->filter);
                        if (!cur_id_matched) {
                            if (prev_matched) {
                                should_notify = true;
                                event = ServiceAvailability::kUnavailable;
                                use_previous = true;
                            }
                        } else if (!MatchesWireFormat(current, listener->filter)) {
                            codec_mismatch_drops.fetch_add(1U, std::memory_order_relaxed);
                            if (prev_matched) {
                                should_notify = true;
                                event = ServiceAvailability::kUnavailable;
                                use_previous = true;
                            }
                        } else {
                            should_notify = true;
                            event = prev_matched ? ServiceAvailability::kRestarted
                                                 : ServiceAvailability::kAvailable;
                        }
                    }

                    if (!should_notify) {
                        continue;
                    }
                    if (batch.Full()) {
                        has_more = true;
                        break;
                    }

                    cursor_handle = listener->handle.value;
                    PendingListenerDispatch item{};
                    item.listener = listener;
                    item.availability = event;
                    item.use_previous = use_previous;
                    static_cast<void>(batch.PushBack(std::move(item)));
                }
            }

            for (std::size_t i = 0U; i < batch.Size(); ++i) {
                const PendingListenerDispatch& item = batch[i];
                if (item.use_previous) {
                    if (previous == nullptr) {
                        continue;
                    }
                    if (!prev_snap_ready) {
                        prev_snap_ready =
                            FillSnapshot(*previous, ServiceAvailability::kUnavailable, prev_snap);
                    }
                    if (prev_snap_ready) {
                        static_cast<void>(
                            InvokeListenerUnlocked(item.listener, item.availability, prev_snap));
                    }
                } else {
                    if (!cur_snap_ready) {
                        const ServiceAvailability snap_state =
                            is_unavailable ? ServiceAvailability::kUnavailable
                                           : ServiceAvailability::kAvailable;
                        cur_snap_ready = FillSnapshot(current, snap_state, cur_snap);
                    }
                    if (cur_snap_ready) {
                        static_cast<void>(
                            InvokeListenerUnlocked(item.listener, item.availability, cur_snap));
                    }
                }
            }
            if (!has_more) {
                break;
            }
        }
    }

    /**
     * @brief 分批清理所有已过期远端槽位并通知旧监听者（无过期时 0 堆分配、0 锁外开销）。
     */
    void PurgeExpiredRemoteSlotsUnlocked(std::uint64_t now_ns) noexcept {
        for (;;) {
            axon::core::StaticVector<RemoteSlot, kExpiredSlotStackBatchSize> expired_batch{};
            bool has_more = false;

            {
                axon::osal::LockGuard lock(mutex);
                if (!running || active_remote_count == 0U) {
                    return;
                }
                for (RemoteSlot& slot : remote_table) {
                    if (!slot.occupied || now_ns < slot.deadline_ns) {
                        continue;
                    }
                    if (expired_batch.Full()) {
                        has_more = true;
                        break;
                    }
                    static_cast<void>(expired_batch.PushBack(slot));
                    slot.occupied = false;
                    AXON_ASSERT(active_remote_count > 0U);
                    if (active_remote_count > 0U) {
                        --active_remote_count;
                    }
                }
            }

            for (std::size_t i = 0U; i < expired_batch.Size(); ++i) {
                DispatchSlotTransitionUnlocked(nullptr, expired_batch[i], true);
            }
            if (!has_more) {
                break;
            }
        }
    }

    void OnAnnounceFrame(const axon::comm::FrameView& frame) noexcept {
        detail::SdPacketView pkt{};
        if (!detail::DecodeAndValidateSdPacket(frame.payload, pkt).HasValue()) {
            malformed_packets.fetch_add(1U, std::memory_order_relaxed);
            return;
        }
        const auto kind = static_cast<detail::SdMessageKind>(pkt.kind);
        if (kind != detail::SdMessageKind::kOffer && kind != detail::SdMessageKind::kStopOffer) {
            malformed_packets.fetch_add(1U, std::memory_order_relaxed);
            return;
        }

        const std::string_view norm_transport = NormalizeTransportName(pkt.transport_name);
        if (norm_transport != normalized_sd_transport.View()) {
            transport_mismatch_drops.fetch_add(1U, std::memory_order_relaxed);
            return;
        }

        const std::uint64_t now_ns = axon::osal::MonotonicNowNs();
        bool need_purge_and_retry = false;
        bool has_transition = false;
        bool transition_is_stop = false;
        bool has_previous = false;
        RemoteSlot prev_slot{};
        RemoteSlot cur_slot{};

        for (int attempt = 0; attempt < 2; ++attempt) {
            need_purge_and_retry = false;
            {
                axon::osal::LockGuard lock(mutex);
                if (!running) {
                    return;
                }

                RemoteSlot* existing =
                    FindRemoteSlotLocked(pkt.service_name, pkt.instance_id, pkt.major_version);

                if (kind == detail::SdMessageKind::kOffer) {
                    if (existing == nullptr) {
                        RemoteSlot* free_slot = FindFreeRemoteSlotLocked();
                        if (free_slot == nullptr) {
                            if (attempt == 0) {
                                // 首次遇满先在锁外批量驱逐过期僵尸槽后重试一次，避免巡检窗口期误丢新服务
                                need_purge_and_retry = true;
                            } else {
                                table_overflow_drops.fetch_add(1U, std::memory_order_relaxed);
                            }
                        } else {
                            free_slot->occupied = true;
                            free_slot->service_name.Assign(pkt.service_name);
                            free_slot->transport_name.Assign(norm_transport);
                            free_slot->instance_id = pkt.instance_id;
                            free_slot->major_version = pkt.major_version;
                            free_slot->minor_version = pkt.minor_version;
                            free_slot->wire_format =
                                static_cast<axon::serde::WireFormat>(pkt.wire_codec);
                            free_slot->provider_pid = pkt.provider_pid;
                            free_slot->provider_epoch = pkt.provider_epoch;
                            free_slot->last_offer_seq = pkt.offer_seq;
                            free_slot->heartbeat_hint_ms = pkt.heartbeat_hint_ms;
                            free_slot->deadline_ns = ComputeDeadlineNs(now_ns, pkt.ttl_ms);
                            ++active_remote_count;

                            has_transition = true;
                            transition_is_stop = false;
                            has_previous = false;
                            cur_slot = *free_slot;
                        }
                    } else if (pkt.provider_epoch > existing->provider_epoch) {
                        if (existing->provider_pid != pkt.provider_pid &&
                            now_ns < existing->deadline_ns) {
                            conflict_offers.fetch_add(1U, std::memory_order_relaxed);
                        }
                        prev_slot = *existing;
                        existing->transport_name.Assign(norm_transport);
                        existing->minor_version = pkt.minor_version;
                        existing->wire_format =
                            static_cast<axon::serde::WireFormat>(pkt.wire_codec);
                        existing->provider_pid = pkt.provider_pid;
                        existing->provider_epoch = pkt.provider_epoch;
                        existing->last_offer_seq = pkt.offer_seq;
                        existing->heartbeat_hint_ms = pkt.heartbeat_hint_ms;
                        existing->deadline_ns = ComputeDeadlineNs(now_ns, pkt.ttl_ms);

                        has_transition = true;
                        transition_is_stop = false;
                        has_previous = true;
                        cur_slot = *existing;
                    } else if (pkt.provider_epoch == existing->provider_epoch &&
                               pkt.provider_pid == existing->provider_pid) {
                        // 热路径续租：强校验 minor_version 与 wire_codec 不可变，0 堆分配、0 回调
                        if (pkt.offer_seq > existing->last_offer_seq &&
                            pkt.minor_version == existing->minor_version &&
                            pkt.wire_codec == static_cast<std::uint8_t>(existing->wire_format)) {
                            existing->last_offer_seq = pkt.offer_seq;
                            existing->heartbeat_hint_ms = pkt.heartbeat_hint_ms;
                            existing->deadline_ns = ComputeDeadlineNs(now_ns, pkt.ttl_ms);
                        } else {
                            stale_packets_ignored.fetch_add(1U, std::memory_order_relaxed);
                        }
                    } else {
                        stale_packets_ignored.fetch_add(1U, std::memory_order_relaxed);
                    }
                } else {
                    if (existing != nullptr && pkt.provider_epoch == existing->provider_epoch &&
                        pkt.provider_pid == existing->provider_pid &&
                        pkt.offer_seq > existing->last_offer_seq) {
                        cur_slot = *existing;
                        existing->occupied = false;
                        AXON_ASSERT(active_remote_count > 0U);
                        if (active_remote_count > 0U) {
                            --active_remote_count;
                        }
                        has_transition = true;
                        transition_is_stop = true;
                        has_previous = false;
                    } else {
                        stale_packets_ignored.fetch_add(1U, std::memory_order_relaxed);
                    }
                }
            }

            if (need_purge_and_retry) {
                PurgeExpiredRemoteSlotsUnlocked(now_ns);
                continue;
            }
            break;
        }

        if (has_transition) {
            DispatchSlotTransitionUnlocked(has_previous ? &prev_slot : nullptr, cur_slot,
                                           transition_is_stop);
        }
    }

    void OnQueryFrame(const axon::comm::FrameView& frame) noexcept {
        detail::SdPacketView pkt{};
        if (!detail::DecodeAndValidateSdPacket(frame.payload, pkt).HasValue()) {
            malformed_packets.fetch_add(1U, std::memory_order_relaxed);
            return;
        }
        if (static_cast<detail::SdMessageKind>(pkt.kind) != detail::SdMessageKind::kFind) {
            malformed_packets.fetch_add(1U, std::memory_order_relaxed);
            return;
        }
        if (NormalizeTransportName(pkt.transport_name) != normalized_sd_transport.View()) {
            return;
        }

        const std::uint64_t now_ns = axon::osal::MonotonicNowNs();
        std::uint64_t cursor_handle = 0U;

        for (;;) {
            axon::core::StaticVector<EncodedSdFrame, kSdFrameStackBatchSize> batch{};
            bool has_more = false;

            axon::osal::LockGuard tx_lock(announce_tx_mutex);
            {
                axon::osal::LockGuard lock(mutex);
                if (!running) {
                    return;
                }
                for (LocalOfferEntry& offer : local_offers) {
                    if (!offer.ready || offer.handle.value <= cursor_handle ||
                        offer.service_name.View() != pkt.service_name) {
                        continue;
                    }
                    if (pkt.instance_id != kAnyInstanceId && offer.instance_id != pkt.instance_id) {
                        continue;
                    }
                    if (pkt.major_version != 0U && offer.major_version != pkt.major_version) {
                        continue;
                    }
                    if (offer.minor_version < pkt.minor_version) {
                        continue;
                    }

                    // 每 Offer 独立防洪泛限流（50ms 内最多回播 4
                    // 帧）；显式防御虚拟化环境单调时钟回退下溢
                    if (offer.find_reply_window_start_ns == 0U ||
                        now_ns < offer.find_reply_window_start_ns ||
                        (now_ns - offer.find_reply_window_start_ns) >= kFindReplyWindowNs) {
                        offer.find_reply_window_start_ns = now_ns;
                        offer.find_reply_window_count = 0U;
                    }
                    if (offer.find_reply_window_count >= kMaxFindRepliesPerWindow) {
                        continue;
                    }
                    if (batch.Full()) {
                        has_more = true;
                        break;
                    }

                    ++offer.find_reply_window_count;
                    AdvanceOfferSeqAndPatch(offer);
                    cursor_handle = offer.handle.value;
                    static_cast<void>(batch.PushBack(offer.encoded_offer));
                }
            }

            for (std::size_t i = 0U; i < batch.Size(); ++i) {
                const EncodedSdFrame& tx = batch[i];
                if (announce_pub.Publish(axon::core::ConstByteSpan(tx.bytes.data(), tx.length))
                        .HasValue()) {
                    offers_published.fetch_add(1U, std::memory_order_relaxed);
                }
            }
            if (!has_more) {
                break;
            }
        }
    }

    void OnHeartbeatTick(OfferHandle handle) noexcept {
        EncodedSdFrame tx{};
        bool should_send = false;

        axon::osal::LockGuard tx_lock(announce_tx_mutex);
        {
            axon::osal::LockGuard lock(mutex);
            if (!running) {
                return;
            }
            LocalOfferEntry* offer = FindLocalOfferLocked(handle);
            if (offer == nullptr || !offer->ready) {
                return;
            }
            AdvanceOfferSeqAndPatch(*offer);
            tx = offer->encoded_offer;
            should_send = (tx.length > 0U);
        }

        if (should_send) {
            if (announce_pub.Publish(axon::core::ConstByteSpan(tx.bytes.data(), tx.length))
                    .HasValue()) {
                offers_published.fetch_add(1U, std::memory_order_relaxed);
            }
        }
    }

    void OnTtlCheckTick() noexcept {
        PurgeExpiredRemoteSlotsUnlocked(axon::osal::MonotonicNowNs());
    }

    /**
     * @brief 在 `EventLoop` 中异步交付新监听者的初始在线快照。
     *
     * @note 持 `mutex` 扫描全表复杂度为 `O(max_remote_instances)`（默认 256 槽位微秒级完成；
     *       若未来扩展至数千远端实例，可按 `service_name` 增加定长二级哈希索引）。
     */
    void DeliverInitialSnapshot(const std::shared_ptr<ListenerEntry>& listener) noexcept {
        if (listener == nullptr) {
            return;
        }

        // 先确保所有已过期槽位清理完毕（仅通知旧监听者），再在同一临界区内将新监听者置为就绪
        for (;;) {
            const std::uint64_t now_ns = axon::osal::MonotonicNowNs();
            bool has_expired = false;
            {
                axon::osal::LockGuard lock(mutex);
                if (!running || !listener->active) {
                    return;
                }
                for (const RemoteSlot& slot : remote_table) {
                    if (slot.occupied && now_ns >= slot.deadline_ns) {
                        has_expired = true;
                        break;
                    }
                }
                if (!has_expired) {
                    listener->initial_snapshot_done = true;
                    break;
                }
            }
            PurgeExpiredRemoteSlotsUnlocked(now_ns);
        }

        // 使用平凡栈批次 StaticVector<RemoteSlot> 分批收集当前匹配在线槽位（持锁阶段 0 堆分配），
        // 锁外复用单一 DiscoveredService 缓冲逐条回调
        DiscoveredService snap{};
        std::size_t slot_cursor = 0U;
        for (;;) {
            axon::core::StaticVector<RemoteSlot, kNotifyStackBatchSize> slot_batch{};
            bool has_more = false;

            {
                axon::osal::LockGuard lock(mutex);
                if (!running || !listener->active) {
                    return;
                }
                while (slot_cursor < remote_table.size()) {
                    const RemoteSlot& slot = remote_table[slot_cursor];
                    if (!slot.occupied) {
                        ++slot_cursor;
                        continue;
                    }
                    if (!MatchesIdentityAndVersion(slot, listener->filter)) {
                        ++slot_cursor;
                        continue;
                    }
                    if (!MatchesWireFormat(slot, listener->filter)) {
                        codec_mismatch_drops.fetch_add(1U, std::memory_order_relaxed);
                        ++slot_cursor;
                        continue;
                    }
                    if (slot_batch.Full()) {
                        has_more = true;
                        break;
                    }
                    ++slot_cursor;
                    static_cast<void>(slot_batch.PushBack(slot));
                }
            }

            for (std::size_t i = 0U; i < slot_batch.Size(); ++i) {
                if (!FillSnapshot(slot_batch[i], ServiceAvailability::kAvailable, snap)) {
                    continue;
                }
                if (!InvokeListenerUnlocked(listener, ServiceAvailability::kAvailable, snap)) {
                    return;
                }
            }
            if (!has_more) {
                break;
            }
        }
    }

    /**
     * @brief 进程级定长定时路由注册表：将 16B 平凡可拷贝 `TimerTickTask` 映射到运行中 `Impl`
     * 弱引用（有界 128 槽、全程 0 堆分配）。
     */
    struct TimerRegistry {
        static constexpr std::size_t kMaxEntries = 128U;

        struct Entry {
            bool occupied{false};
            std::uint64_t id{0U};
            std::weak_ptr<Impl> weak_impl{};
        };

        static TimerRegistry& Instance() noexcept {
            static TimerRegistry registry{};
            return registry;
        }

        [[nodiscard]] bool Register(std::uint64_t id, const std::shared_ptr<Impl>& impl) noexcept {
            axon::osal::LockGuard lock(mutex);
            for (Entry& entry : entries) {
                if (!entry.occupied) {
                    entry.occupied = true;
                    entry.id = id;
                    entry.weak_impl = impl;
                    return true;
                }
            }
            return false;
        }

        void Unregister(std::uint64_t id) noexcept {
            axon::osal::LockGuard lock(mutex);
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
            axon::osal::LockGuard lock(mutex);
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
     * @brief 16 字节平凡可拷贝周期定时器回调体（全平台落入 `std::function` SBO，每 tick 0
     * 堆分配）。
     */
    struct TimerTickTask {
        std::uint64_t sd_instance_id{0U};
        std::uint64_t offer_handle_value{0U};  ///< `0` 表示 TTL 巡检，`> 0` 表示本地 Offer 心跳

        void operator()() const noexcept {
            std::shared_ptr<Impl> impl = TimerRegistry::Instance().Find(sd_instance_id);
            if (impl == nullptr) {
                return;
            }
            if (offer_handle_value == 0U) {
                impl->OnTtlCheckTick();
            } else {
                impl->OnHeartbeatTick(OfferHandle{offer_handle_value});
            }
        }
    };

    static_assert(sizeof(TimerTickTask) <= sizeof(void*) * 2U,
                  "TimerTickTask 必须落入 16B std::function SBO 缓冲，确保周期定时器 0 堆分配");
    static_assert(std::is_trivially_copyable_v<TimerTickTask>,
                  "TimerTickTask 必须平凡可拷贝，满足 GCC libstdc++ SBO 零堆分配条件");
};

ServiceDiscovery::ServiceDiscovery() noexcept = default;

ServiceDiscovery::~ServiceDiscovery() noexcept {
    Stop();
}

axon::core::Result<void> ServiceDiscovery::Start(axon::comm::CommRuntime& runtime,
                                                 const DiscoveryConfig& config) noexcept {
    if (!detail::IsValidDiscoveryConfig(config)) {
        return axon::core::Result<void>::Err(
            MakeSoaError(axon::core::StatusCode::kInvalidArgument));
    }
    if (!runtime.IsRunning()) {
        return axon::core::Result<void>::Err(MakeSoaError(axon::core::StatusCode::kUnavailable));
    }
    std::shared_ptr<axon::io::EventLoop> loop = runtime.EventLoop().lock();
    if (loop == nullptr) {
        return axon::core::Result<void>::Err(MakeSoaError(axon::core::StatusCode::kUnavailable));
    }

    {
        axon::osal::LockGuard lock(impl_mutex_);
        if (impl_ != nullptr || stopping_impl_ != nullptr) {
            return axon::core::Result<void>::Err(
                MakeSoaError(axon::core::StatusCode::kAlreadyExists));
        }
    }

    std::shared_ptr<Impl> state{};
    axon::comm::QosPolicy sd_qos{};
#if defined(__cpp_exceptions)
    try {
#endif
        state = std::make_shared<Impl>();
        state->sd_instance_id = g_next_sd_instance_id.fetch_add(1U, std::memory_order_relaxed);
        state->config = config;
        state->normalized_sd_transport.Assign(NormalizeTransportName(config.sd_transport_name));
        state->event_loop = loop;
        state->remote_table.resize(config.max_remote_instances);
        state->local_offers.reserve(config.max_local_offers);
        state->listeners.reserve(config.max_listeners);
        state->draining_listeners.reserve(config.max_listeners);
        state->running = true;

        sd_qos.transport_name = config.sd_transport_name;
        sd_qos.codec = axon::serde::CodecConfig::CompactBinary();
        sd_qos.dispatch_mode = axon::comm::DispatchMode::kEventLoop;
#if defined(__cpp_exceptions)
    } catch (const std::bad_alloc&) {
        return axon::core::Result<void>::Err(MakeSoaError(axon::core::StatusCode::kInternalError));
    }
#endif

    if (!Impl::TimerRegistry::Instance().Register(state->sd_instance_id, state)) {
        return axon::core::Result<void>::Err(MakeSoaError(axon::core::StatusCode::kInternalError));
    }

    auto rollback_start = [&state, &loop](const axon::io::TimerHandle& timer) noexcept {
        Impl::TimerRegistry::Instance().Unregister(state->sd_instance_id);
        {
            axon::osal::LockGuard lock(state->mutex);
            state->running = false;
        }
        if (timer.Valid()) {
            static_cast<void>(loop->CancelTimer(timer));
        }
        state->query_sub.Stop();
        state->announce_sub.Stop();
        state->query_pub.Stop();
        state->announce_pub.Stop();
    };

    auto announce_pub_res = runtime.CreatePublisher(detail::kSdAnnounceTopic, sd_qos);
    if (!announce_pub_res.HasValue()) {
        rollback_start({});
        return axon::core::Result<void>::Err(announce_pub_res.Error());
    }
    state->announce_pub = std::move(announce_pub_res.Value());

    auto query_pub_res = runtime.CreatePublisher(detail::kSdQueryTopic, sd_qos);
    if (!query_pub_res.HasValue()) {
        rollback_start({});
        return axon::core::Result<void>::Err(query_pub_res.Error());
    }
    state->query_pub = std::move(query_pub_res.Value());

    axon::comm::MessageCallback announce_cb{};
    axon::comm::MessageCallback query_cb{};
#if defined(__cpp_exceptions)
    try {
#endif
        std::weak_ptr<Impl> weak_state = state;
        announce_cb = [weak_state](const axon::comm::FrameView& frame) noexcept {
            if (std::shared_ptr<Impl> locked = weak_state.lock()) {
                locked->OnAnnounceFrame(frame);
            }
        };
        query_cb = [weak_state](const axon::comm::FrameView& frame) noexcept {
            if (std::shared_ptr<Impl> locked = weak_state.lock()) {
                locked->OnQueryFrame(frame);
            }
        };
#if defined(__cpp_exceptions)
    } catch (const std::bad_alloc&) {
        rollback_start({});
        return axon::core::Result<void>::Err(MakeSoaError(axon::core::StatusCode::kInternalError));
    }
#endif

    auto announce_sub_res =
        runtime.CreateSubscriber(detail::kSdAnnounceTopic, std::move(announce_cb), sd_qos);
    if (!announce_sub_res.HasValue()) {
        rollback_start({});
        return axon::core::Result<void>::Err(announce_sub_res.Error());
    }
    state->announce_sub = std::move(announce_sub_res.Value());

    auto query_sub_res =
        runtime.CreateSubscriber(detail::kSdQueryTopic, std::move(query_cb), sd_qos);
    if (!query_sub_res.HasValue()) {
        rollback_start({});
        return axon::core::Result<void>::Err(query_sub_res.Error());
    }
    state->query_sub = std::move(query_sub_res.Value());

    auto timer_res = loop->SchedulePeriodic(axon::osal::Milliseconds(config.ttl_check_interval_ms),
                                            Impl::TimerTickTask{state->sd_instance_id, 0U});
    if (!timer_res.HasValue()) {
        rollback_start({});
        return axon::core::Result<void>::Err(timer_res.Error());
    }
    {
        axon::osal::LockGuard lock(state->mutex);
        state->ttl_timer = timer_res.Value();
    }

    bool committed = false;
    {
        axon::osal::LockGuard lock(impl_mutex_);
        if (impl_ == nullptr && stopping_impl_ == nullptr) {
            impl_ = state;
            committed = true;
        }
    }
    if (!committed) {
        rollback_start(timer_res.Value());
        return axon::core::Result<void>::Err(MakeSoaError(axon::core::StatusCode::kAlreadyExists));
    }

    return axon::core::Result<void>::Ok();
}

void ServiceDiscovery::Stop() noexcept {
    std::shared_ptr<Impl> state{};
    {
        axon::osal::UniqueLock lock(impl_mutex_);
        if (impl_ == nullptr) {
            stop_done_cv_.Wait(lock, [this]() noexcept {
                return stopping_impl_ == nullptr ||
                       IsCurrentThreadInImplCallback(stopping_impl_.get());
            });
            return;
        }
        state = std::move(impl_);
        stopping_impl_ = state;
    }

    Impl::TimerRegistry::Instance().Unregister(state->sd_instance_id);
    std::shared_ptr<axon::io::EventLoop> loop = state->event_loop.lock();

    // 阶段 1：置停止标志、将所有监听者移入 draining_listeners（零分配 swap），并取消 TTL 定时器
    axon::io::TimerHandle ttl_timer{};
    {
        axon::osal::LockGuard lock(state->mutex);
        state->running = false;
        ttl_timer = state->ttl_timer;
        state->ttl_timer = {};

        for (std::shared_ptr<ListenerEntry>& listener : state->listeners) {
            if (listener != nullptr) {
                listener->active = false;
            }
        }
        if (state->draining_listeners.empty()) {
            state->draining_listeners.swap(state->listeners);
        } else {
            // StartFindService() 严格约束 listeners.size() + draining_listeners.size() <=
            // max_listeners， 且 draining_listeners 在 Start() 预留 max_listeners
            // 容量，此处零扩容且绝不抛 bad_alloc
            for (std::shared_ptr<ListenerEntry>& listener : state->listeners) {
                if (listener != nullptr) {
                    AXON_ASSERT(state->draining_listeners.size() <
                                state->draining_listeners.capacity());
                    state->draining_listeners.push_back(std::move(listener));
                }
            }
            state->listeners.clear();
        }
    }
    if (loop != nullptr && ttl_timer.Valid()) {
        static_cast<void>(loop->CancelTimer(ttl_timer));
    }

    // 阶段 2：用栈上 StaticVector 分批弹出全部 local_offers，保序发 kStopOffer 并取消定时器（0
    // 堆分配、OOM 不漏发）
    for (;;) {
        axon::core::StaticVector<axon::io::TimerHandle, kSdFrameStackBatchSize> offer_timers{};
        axon::core::StaticVector<EncodedSdFrame, kSdFrameStackBatchSize> stop_frames{};
        bool has_more = false;

        {
            axon::osal::LockGuard tx_lock(state->announce_tx_mutex);
            {
                axon::osal::LockGuard lock(state->mutex);
                while (!state->local_offers.empty() && !offer_timers.Full() &&
                       !stop_frames.Full()) {
                    LocalOfferEntry offer = state->local_offers.back();
                    state->local_offers.pop_back();
                    if (offer.timer.Valid()) {
                        static_cast<void>(offer_timers.PushBack(offer.timer));
                    }
                    if (offer.ready) {
                        EncodedSdFrame stop_pkt{};
                        if (BuildStopOfferFrame(offer, stop_pkt)) {
                            static_cast<void>(stop_frames.PushBack(stop_pkt));
                        }
                    }
                }
                has_more = !state->local_offers.empty();
            }

            for (std::size_t i = 0U; i < stop_frames.Size(); ++i) {
                const EncodedSdFrame& frame = stop_frames[i];
                if (state->announce_pub
                        .Publish(axon::core::ConstByteSpan(frame.bytes.data(), frame.length))
                        .HasValue()) {
                    state->offers_published.fetch_add(1U, std::memory_order_relaxed);
                }
            }
        }

        if (loop != nullptr) {
            for (std::size_t i = 0U; i < offer_timers.Size(); ++i) {
                static_cast<void>(loop->CancelTimer(offer_timers[i]));
            }
        }
        if (!has_more) {
            break;
        }
    }

    // 阶段 3：停底层收发端点并同步排空全部非当前线程在途 FindServiceCallback
    state->query_sub.Stop();
    state->announce_sub.Stop();
    state->query_pub.Stop();
    state->announce_pub.Stop();

    {
        axon::osal::UniqueLock lock(state->mutex);
        state->drain_cv.Wait(lock, [&state]() noexcept {
            for (const std::shared_ptr<ListenerEntry>& listener : state->draining_listeners) {
                if (listener == nullptr) {
                    continue;
                }
                if (listener->inflight > CountSelfInflight(listener.get())) {
                    return false;
                }
            }
            return true;
        });

        for (RemoteSlot& slot : state->remote_table) {
            slot.occupied = false;
        }
        state->active_remote_count = 0U;
    }

    {
        axon::osal::LockGuard lock(impl_mutex_);
        stopping_impl_.reset();
    }
    stop_done_cv_.NotifyAll();
}

bool ServiceDiscovery::IsRunning() const noexcept {
    axon::osal::LockGuard lock(impl_mutex_);
    return impl_ != nullptr;
}

axon::core::Result<OfferHandle> ServiceDiscovery::OfferService(
    const OfferRequest& request) noexcept {
    if (!detail::IsValidConcreteServiceId(request.id) ||
        !detail::IsValidTransportName(request.transport_name) ||
        static_cast<std::uint8_t>(request.wire_format) >
            static_cast<std::uint8_t>(axon::serde::WireFormat::kSomeIpTlv)) {
        return axon::core::Result<OfferHandle>::Err(
            MakeSoaError(axon::core::StatusCode::kInvalidArgument));
    }

    std::shared_ptr<Impl> state{};
    {
        axon::osal::LockGuard lock(impl_mutex_);
        state = impl_;
    }
    if (state == nullptr) {
        return axon::core::Result<OfferHandle>::Err(
            MakeSoaError(axon::core::StatusCode::kUnavailable));
    }

    const std::string_view norm_transport = NormalizeTransportName(request.transport_name);
    if (norm_transport != state->normalized_sd_transport.View()) {
        return axon::core::Result<OfferHandle>::Err(
            MakeSoaError(axon::core::StatusCode::kInvalidArgument));
    }

    std::shared_ptr<axon::io::EventLoop> loop = state->event_loop.lock();
    if (loop == nullptr) {
        return axon::core::Result<OfferHandle>::Err(
            MakeSoaError(axon::core::StatusCode::kUnavailable));
    }

    OfferHandle handle{};
    std::uint32_t interval_ms = 0U;

    {
        axon::osal::LockGuard lock(state->mutex);
        if (!state->running) {
            return axon::core::Result<OfferHandle>::Err(
                MakeSoaError(axon::core::StatusCode::kUnavailable));
        }
        for (const LocalOfferEntry& existing : state->local_offers) {
            if (existing.instance_id == request.id.instance_id &&
                existing.major_version == request.id.version.major &&
                existing.service_name.View() == request.id.service_name) {
                return axon::core::Result<OfferHandle>::Err(
                    MakeSoaError(axon::core::StatusCode::kAlreadyExists));
            }
        }
        if (state->local_offers.size() >= state->config.max_local_offers) {
            return axon::core::Result<OfferHandle>::Err(
                MakeSoaError(axon::core::StatusCode::kUnavailable));
        }

        LocalOfferEntry entry{};
        entry.handle.value = state->next_offer_handle++;
        entry.service_name.Assign(request.id.service_name);
        entry.transport_name.Assign(norm_transport);
        entry.instance_id = request.id.instance_id;
        entry.major_version = request.id.version.major;
        entry.minor_version = request.id.version.minor;
        entry.wire_format = request.wire_format;
        entry.interval_ms = state->config.offer_interval_ms;
        entry.effective_ttl_ms =
            detail::ComputeEffectiveTtlMs(state->config.offer_ttl_ms, entry.interval_ms);
        entry.provider_pid = axon::osal::CurrentPid();
        entry.provider_epoch = detail::GenerateProviderEpoch(g_process_epoch_high_water);
        entry.offer_seq = 1U;
        entry.timer_generation = 1U;
        entry.ready = false;

        if (!EncodeLocalOfferBuffer(entry)) {
            return axon::core::Result<OfferHandle>::Err(
                MakeSoaError(axon::core::StatusCode::kInvalidArgument));
        }

        handle = entry.handle;
        interval_ms = entry.interval_ms;
        state->local_offers.push_back(entry);
    }

    auto timer_res =
        loop->SchedulePeriodic(axon::osal::Milliseconds(interval_ms),
                               Impl::TimerTickTask{state->sd_instance_id, handle.value});
    if (!timer_res.HasValue()) {
        axon::osal::LockGuard lock(state->mutex);
        for (std::size_t i = 0U; i < state->local_offers.size(); ++i) {
            if (state->local_offers[i].handle == handle) {
                state->local_offers.erase(state->local_offers.begin() +
                                          static_cast<std::ptrdiff_t>(i));
                break;
            }
        }
        return axon::core::Result<OfferHandle>::Err(timer_res.Error());
    }

    bool attached = false;
    {
        axon::osal::LockGuard tx_lock(state->announce_tx_mutex);
        EncodedSdFrame initial_tx{};
        {
            axon::osal::LockGuard lock(state->mutex);
            if (state->running) {
                LocalOfferEntry* offer = state->FindLocalOfferLocked(handle);
                if (offer != nullptr && offer->timer_generation == 1U) {
                    offer->timer = timer_res.Value();
                    offer->ready = true;
                    initial_tx = offer->encoded_offer;
                    attached = true;
                }
            }
        }
        if (attached && initial_tx.length > 0U) {
            if (state->announce_pub
                    .Publish(axon::core::ConstByteSpan(initial_tx.bytes.data(), initial_tx.length))
                    .HasValue()) {
                state->offers_published.fetch_add(1U, std::memory_order_relaxed);
            }
        }
    }

    if (!attached) {
        static_cast<void>(loop->CancelTimer(timer_res.Value()));
        return axon::core::Result<OfferHandle>::Err(
            MakeSoaError(axon::core::StatusCode::kUnavailable));
    }

    return axon::core::Result<OfferHandle>::Ok(handle);
}

axon::core::Result<void> ServiceDiscovery::StopOfferService(OfferHandle handle) noexcept {
    if (!handle.IsValid()) {
        return axon::core::Result<void>::Err(
            MakeSoaError(axon::core::StatusCode::kInvalidArgument));
    }

    std::shared_ptr<Impl> state{};
    {
        axon::osal::LockGuard lock(impl_mutex_);
        state = impl_;
    }
    if (state == nullptr) {
        return axon::core::Result<void>::Err(MakeSoaError(axon::core::StatusCode::kUnavailable));
    }

    axon::io::TimerHandle timer_to_cancel{};
    {
        axon::osal::LockGuard tx_lock(state->announce_tx_mutex);
        EncodedSdFrame stop_pkt{};
        bool has_stop_pkt = false;

        {
            axon::osal::LockGuard lock(state->mutex);
            if (!state->running) {
                return axon::core::Result<void>::Err(
                    MakeSoaError(axon::core::StatusCode::kUnavailable));
            }

            std::size_t found_idx = state->local_offers.size();
            for (std::size_t i = 0U; i < state->local_offers.size(); ++i) {
                if (state->local_offers[i].handle == handle) {
                    found_idx = i;
                    break;
                }
            }
            if (found_idx == state->local_offers.size()) {
                return axon::core::Result<void>::Err(
                    MakeSoaError(axon::core::StatusCode::kNotFound));
            }

            LocalOfferEntry offer = state->local_offers[found_idx];
            state->local_offers.erase(state->local_offers.begin() +
                                      static_cast<std::ptrdiff_t>(found_idx));
            timer_to_cancel = offer.timer;
            if (offer.ready) {
                has_stop_pkt = BuildStopOfferFrame(offer, stop_pkt);
            }
        }

        if (has_stop_pkt) {
            if (state->announce_pub
                    .Publish(axon::core::ConstByteSpan(stop_pkt.bytes.data(), stop_pkt.length))
                    .HasValue()) {
                state->offers_published.fetch_add(1U, std::memory_order_relaxed);
            }
        }
    }

    if (timer_to_cancel.Valid()) {
        if (std::shared_ptr<axon::io::EventLoop> loop = state->event_loop.lock()) {
            static_cast<void>(loop->CancelTimer(timer_to_cancel));
        }
    }

    return axon::core::Result<void>::Ok();
}

axon::core::Result<void> ServiceDiscovery::ResetOfferInterval(
    OfferHandle handle, axon::osal::Milliseconds interval) noexcept {
    if (!handle.IsValid() ||
        interval.count() < static_cast<std::int64_t>(detail::kMinOfferIntervalMs) ||
        interval.count() > static_cast<std::int64_t>(detail::kMaxOfferIntervalMs)) {
        return axon::core::Result<void>::Err(
            MakeSoaError(axon::core::StatusCode::kInvalidArgument));
    }

    std::shared_ptr<Impl> state{};
    {
        axon::osal::LockGuard lock(impl_mutex_);
        state = impl_;
    }
    if (state == nullptr) {
        return axon::core::Result<void>::Err(MakeSoaError(axon::core::StatusCode::kUnavailable));
    }

    std::shared_ptr<axon::io::EventLoop> loop = state->event_loop.lock();
    if (loop == nullptr) {
        return axon::core::Result<void>::Err(MakeSoaError(axon::core::StatusCode::kUnavailable));
    }

    const auto new_interval_ms = static_cast<std::uint32_t>(interval.count());
    std::uint64_t expected_gen = 0U;

    {
        axon::osal::LockGuard lock(state->mutex);
        if (!state->running) {
            return axon::core::Result<void>::Err(
                MakeSoaError(axon::core::StatusCode::kUnavailable));
        }
        LocalOfferEntry* offer = state->FindLocalOfferLocked(handle);
        if (offer == nullptr || !offer->ready) {
            return axon::core::Result<void>::Err(MakeSoaError(axon::core::StatusCode::kNotFound));
        }
        ++offer->timer_generation;
        expected_gen = offer->timer_generation;
    }

    auto timer_res =
        loop->SchedulePeriodic(axon::osal::Milliseconds(new_interval_ms),
                               Impl::TimerTickTask{state->sd_instance_id, handle.value});
    if (!timer_res.HasValue()) {
        return axon::core::Result<void>::Err(timer_res.Error());
    }

    axon::io::TimerHandle old_timer{};
    bool committed = false;

    {
        axon::osal::LockGuard tx_lock(state->announce_tx_mutex);
        EncodedSdFrame updated_tx{};

        {
            axon::osal::LockGuard lock(state->mutex);
            if (state->running) {
                LocalOfferEntry* offer = state->FindLocalOfferLocked(handle);
                if (offer != nullptr && offer->ready && offer->timer_generation == expected_gen) {
                    LocalOfferEntry candidate = *offer;
                    candidate.interval_ms = new_interval_ms;
                    candidate.effective_ttl_ms =
                        detail::ComputeEffectiveTtlMs(state->config.offer_ttl_ms, new_interval_ms);
                    AdvanceOfferSeqAndPatch(candidate);
                    if (EncodeLocalOfferBuffer(candidate)) {
                        old_timer = offer->timer;
                        candidate.timer = timer_res.Value();
                        *offer = candidate;
                        updated_tx = offer->encoded_offer;
                        committed = true;
                    }
                }
            }
        }

        if (committed && updated_tx.length > 0U) {
            if (state->announce_pub
                    .Publish(axon::core::ConstByteSpan(updated_tx.bytes.data(), updated_tx.length))
                    .HasValue()) {
                state->offers_published.fetch_add(1U, std::memory_order_relaxed);
            }
        }
    }

    if (!committed) {
        static_cast<void>(loop->CancelTimer(timer_res.Value()));
        return axon::core::Result<void>::Err(MakeSoaError(axon::core::StatusCode::kUnavailable));
    }
    if (old_timer.Valid()) {
        static_cast<void>(loop->CancelTimer(old_timer));
    }

    return axon::core::Result<void>::Ok();
}

axon::core::Result<FindHandle> ServiceDiscovery::StartFindService(
    const ServiceFilter& filter, FindServiceCallback callback) noexcept {
    if (!IsValidServiceFilter(filter) || !callback) {
        return axon::core::Result<FindHandle>::Err(
            MakeSoaError(axon::core::StatusCode::kInvalidArgument));
    }

    std::shared_ptr<Impl> state{};
    {
        axon::osal::LockGuard lock(impl_mutex_);
        state = impl_;
    }
    if (state == nullptr) {
        return axon::core::Result<FindHandle>::Err(
            MakeSoaError(axon::core::StatusCode::kUnavailable));
    }

    std::shared_ptr<axon::io::EventLoop> loop = state->event_loop.lock();
    if (loop == nullptr) {
        return axon::core::Result<FindHandle>::Err(
            MakeSoaError(axon::core::StatusCode::kUnavailable));
    }

    std::shared_ptr<ListenerEntry> entry{};
    axon::io::Task snapshot_task{};
#if defined(__cpp_exceptions)
    try {
#endif
        entry = std::make_shared<ListenerEntry>();
        entry->filter = MakeFixedFilter(filter);
        entry->callback = std::move(callback);
        entry->active = true;
        entry->initial_snapshot_done = false;

        std::weak_ptr<Impl> weak_state = state;
        snapshot_task = [weak_state, entry]() noexcept {
            if (std::shared_ptr<Impl> locked = weak_state.lock()) {
                locked->DeliverInitialSnapshot(entry);
            }
        };
#if defined(__cpp_exceptions)
    } catch (const std::bad_alloc&) {
        return axon::core::Result<FindHandle>::Err(
            MakeSoaError(axon::core::StatusCode::kInternalError));
    }
#endif

    FindHandle handle{};
    {
        axon::osal::LockGuard lock(state->mutex);
        // 将活跃与排空监听者合计纳入 max_listeners 预算，确保 draining_listeners 永不突破预留容量
        if (!state->running || (state->listeners.size() + state->draining_listeners.size()) >=
                                   state->config.max_listeners) {
            return axon::core::Result<FindHandle>::Err(
                MakeSoaError(axon::core::StatusCode::kUnavailable));
        }
        handle.value = state->next_find_handle++;
        entry->handle = handle;
        AXON_ASSERT(state->listeners.size() < state->listeners.capacity());
        state->listeners.push_back(entry);
    }

    auto post_res = loop->Post(std::move(snapshot_task));
    if (!post_res.HasValue()) {
        axon::osal::LockGuard lock(state->mutex);
        entry->active = false;
        for (std::size_t i = 0U; i < state->listeners.size(); ++i) {
            if (state->listeners[i] == entry) {
                state->listeners.erase(state->listeners.begin() + static_cast<std::ptrdiff_t>(i));
                break;
            }
        }
        return axon::core::Result<FindHandle>::Err(post_res.Error());
    }

    detail::SdPacketView find_pkt{};
    find_pkt.kind = static_cast<std::uint8_t>(detail::SdMessageKind::kFind);
    find_pkt.wire_codec = static_cast<std::uint8_t>(filter.expected_wire_format);
    find_pkt.instance_id = filter.instance_id;
    find_pkt.major_version = filter.min_major;
    find_pkt.minor_version = filter.min_minor;
    find_pkt.provider_pid = axon::osal::CurrentPid();
    find_pkt.service_name = filter.service_name;
    find_pkt.transport_name = state->normalized_sd_transport.View();

    EncodedSdFrame wire{};
    auto enc = detail::EncodeSdPacket(find_pkt,
                                      axon::core::ByteSpan(wire.bytes.data(), wire.bytes.size()));
    if (enc.HasValue()) {
        if (state->query_pub.Publish(axon::core::ConstByteSpan(wire.bytes.data(), enc.Value()))
                .HasValue()) {
            state->find_probes_sent.fetch_add(1U, std::memory_order_relaxed);
        }
    }

    return axon::core::Result<FindHandle>::Ok(handle);
}

axon::core::Result<void> ServiceDiscovery::StopFindService(FindHandle handle) noexcept {
    if (!handle.IsValid()) {
        return axon::core::Result<void>::Err(
            MakeSoaError(axon::core::StatusCode::kInvalidArgument));
    }

    std::shared_ptr<Impl> state{};
    {
        axon::osal::LockGuard lock(impl_mutex_);
        state = (impl_ != nullptr) ? impl_ : stopping_impl_;
    }
    if (state == nullptr) {
        return axon::core::Result<void>::Ok();
    }

    std::shared_ptr<ListenerEntry> target{};
    {
        axon::osal::UniqueLock lock(state->mutex);
        for (std::size_t i = 0U; i < state->listeners.size(); ++i) {
            if (state->listeners[i] != nullptr && state->listeners[i]->handle == handle) {
                target = state->listeners[i];
                target->active = false;
                state->listeners.erase(state->listeners.begin() + static_cast<std::ptrdiff_t>(i));
                if (target->inflight > 0U) {
                    AXON_ASSERT(state->draining_listeners.size() <
                                state->draining_listeners.capacity());
                    state->draining_listeners.push_back(target);
                }
                break;
            }
        }
        if (target == nullptr) {
            for (const std::shared_ptr<ListenerEntry>& draining : state->draining_listeners) {
                if (draining != nullptr && draining->handle == handle) {
                    target = draining;
                    break;
                }
            }
        }
        if (target == nullptr) {
            return axon::core::Result<void>::Ok();
        }

        const std::size_t self_count = CountSelfInflight(target.get());
        state->drain_cv.Wait(
            lock, [&target, self_count]() noexcept { return target->inflight <= self_count; });

        if (target->inflight == 0U) {
            state->EraseDrainingListenerIfIdleLocked(target.get());
        }
    }

    return axon::core::Result<void>::Ok();
}

axon::core::Result<std::vector<DiscoveredService>> ServiceDiscovery::QueryAvailableServices(
    const ServiceFilter& filter) const noexcept {
    if (!IsValidServiceFilter(filter)) {
        return axon::core::Result<std::vector<DiscoveredService>>::Err(
            MakeSoaError(axon::core::StatusCode::kInvalidArgument));
    }

    std::shared_ptr<Impl> state{};
    {
        axon::osal::LockGuard lock(impl_mutex_);
        state = impl_;
    }
    if (state == nullptr) {
        return axon::core::Result<std::vector<DiscoveredService>>::Err(
            MakeSoaError(axon::core::StatusCode::kUnavailable));
    }

    const std::uint64_t now_ns = axon::osal::MonotonicNowNs();
    const FixedServiceFilter fixed_filter = MakeFixedFilter(filter);
    std::vector<DiscoveredService> result{};

#if defined(__cpp_exceptions)
    try {
#endif
        axon::osal::LockGuard lock(state->mutex);
        if (!state->running) {
            return axon::core::Result<std::vector<DiscoveredService>>::Err(
                MakeSoaError(axon::core::StatusCode::kUnavailable));
        }
        for (const RemoteSlot& slot : state->remote_table) {
            if (!slot.occupied || now_ns >= slot.deadline_ns) {
                continue;
            }
            if (!MatchesIdentityAndVersion(slot, fixed_filter) ||
                !MatchesWireFormat(slot, fixed_filter)) {
                continue;
            }
            DiscoveredService snap{};
            if (!FillSnapshot(slot, ServiceAvailability::kAvailable, snap)) {
                return axon::core::Result<std::vector<DiscoveredService>>::Err(
                    MakeSoaError(axon::core::StatusCode::kInternalError));
            }
            result.push_back(std::move(snap));
        }
#if defined(__cpp_exceptions)
    } catch (const std::bad_alloc&) {
        return axon::core::Result<std::vector<DiscoveredService>>::Err(
            MakeSoaError(axon::core::StatusCode::kInternalError));
    }
#endif

    return axon::core::Result<std::vector<DiscoveredService>>::Ok(std::move(result));
}

DiscoveryDiagnostics ServiceDiscovery::SnapshotDiagnostics() const noexcept {
    std::shared_ptr<Impl> state{};
    {
        axon::osal::LockGuard lock(impl_mutex_);
        state = impl_;
    }
    DiscoveryDiagnostics snap{};
    if (state == nullptr) {
        return snap;
    }
    snap.malformed_packets = state->malformed_packets.load(std::memory_order_relaxed);
    snap.stale_packets_ignored = state->stale_packets_ignored.load(std::memory_order_relaxed);
    snap.conflict_offers = state->conflict_offers.load(std::memory_order_relaxed);
    snap.table_overflow_drops = state->table_overflow_drops.load(std::memory_order_relaxed);
    snap.transport_mismatch_drops = state->transport_mismatch_drops.load(std::memory_order_relaxed);
    snap.codec_mismatch_drops = state->codec_mismatch_drops.load(std::memory_order_relaxed);
    snap.find_probes_sent = state->find_probes_sent.load(std::memory_order_relaxed);
    snap.offers_published = state->offers_published.load(std::memory_order_relaxed);
    return snap;
}

}  // namespace axon::soa
