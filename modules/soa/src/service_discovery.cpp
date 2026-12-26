/**
 * @file service_discovery.cpp
 * @brief `axon::soa::ServiceDiscovery` 去中心化服务发现引擎实现。
 *
 * @details **核心量产工程设计**：
 *          1. **全路径零堆容器与平凡槽位**：
 *             - 远端表（`RemoteSlot`）、本地 Offer 表（`LocalOfferEntry`）与监听表
 *               （`ListenerSlot`）全部满足 `std::is_trivially_copyable_v`，并在 `Start()` 按
 *               `DiscoveryConfig` 上限一次性预分配（运行期 0 次扩容、0 个动态成员）；
 *             - 收包状态派发、TTL 过期驱逐、初始快照交付、`kFind` 回播与 `Stop()` 优雅下线
 *               全部采用栈上定长 `axon::core::StaticVector` 分批处理，并通过零拷贝
 *               `DiscoveredServiceView` 交付回调，全尺寸名称下注册、心跳、巡检与回调分派
 *               严格 **0 次堆分配**；
 *             - 周期定时器与初始快照投递统一使用 16B 平凡可拷贝 SBO 任务体（`TimerTickTask` /
 *               `InitialSnapshotTask`），全平台每 tick 0 堆分配。
 *          2. **严格无环三级锁序**：
 *             - Level 1：`impl_mutex_`（独立短锁，关联 `stop_done_cv_`，绝不嵌套其它锁）；
 *             - Level 2：`Impl::announce_tx_mutex`（串行化 `offer_seq` 推进与 `Publish`）；
 *             - Level 3：`Impl::mutex`（保护本地/远端/监听表，锁外执行 `Publish`/`CancelTimer`
 *               与用户回调）；
 *             - 独立叶锁：`Impl::TimerRegistry::mutex`（纳秒级弱引用查找，不与上述锁嵌套）。
 *          3. **零死锁零 UAF 的 `CallbackGate` 同步排空**：
 *             - 按 `(slot_index, handle)` 逐条校验 `kActive` 再增 `inflight`，结合
 *               `thread_local ActiveCallbackFrame` 识别自重入；
 *             - `stopping_impl_` + `ListenerSlotState::kDraining` 保证并发 `Stop()` 与
 *               `StopFindService()` 全部同步排空且免疫槽位复用 ABA。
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

/// @brief `OnQueryFrame` 与 `Stop()` 栈上定长发包批次容量（超限分批处理，0 堆分配、0 丢帧）。
constexpr std::size_t kSdFrameStackBatchSize = 8U;

/// @brief 可用性回调栈上定长派发批次容量（超限按槽位游标续批，0 堆分配、0 丢通知）。
constexpr std::size_t kNotifyStackBatchSize = 16U;

/// @brief 单轮 TTL 过期驱逐栈上定长暂存槽位数（超限自动续批，0 堆分配）。
constexpr std::size_t kExpiredSlotStackBatchSize = 8U;

/// @brief 进程级单调 `provider_epoch` 高水位（跨 `Stop()/Start()` 与多实例严格递增）。
std::atomic<std::uint64_t> g_process_epoch_high_water{0U};

/// @brief 进程级 `ServiceDiscovery` 定时路由实例编号生成器。
std::atomic<std::uint64_t> g_next_sd_instance_id{1U};

/**
 * @brief 向已校验 `!Full()` 的 `StaticVector` 写入元素并显式断言成功（禁止丢弃 `Result`）。
 *
 * @tparam T 容器元素类型。
 * @tparam kCap 栈上静态容器容量上限。
 * @param vec 目标 `StaticVector` 引用（调用前须保证未满）。
 * @param item 待追加的元素只读引用。
 */
template <typename T, std::size_t kCap>
void AppendChecked(axon::core::StaticVector<T, kCap>& vec, const T& item) noexcept {
    const auto res = vec.PushBack(item);
    AXON_ASSERT(res.HasValue());
}

/**
 * @brief 取消定时器并显式检查返回值（停机/重置并发竞态下仅允许 `kNotFound`，其余断言拦截）。
 *
 * @param loop 承载定时器的事件循环引用。
 * @param handle 待取消的定时器句柄。
 */
void CancelTimerChecked(axon::io::EventLoop& loop, axon::io::TimerHandle handle) noexcept {
    const auto res = loop.CancelTimer(handle);
    if (!res.HasValue()) {
        AXON_ASSERT(res.Error().code == axon::core::StatusCode::kNotFound);
    }
}

/**
 * @brief 定长 64B 内联名称槽（零堆分配存储服务名与传输名）。
 */
struct FixedName {
    std::array<char, detail::kMaxIdentifierLen> data{};
    std::uint8_t len{0U};

    /**
     * @brief 将字符串视图安全拷贝至定长字符槽（超长截断至槽位上限）。
     *
     * @param sv 待拷贝的只读字符串视图。
     */
    void Assign(std::string_view sv) noexcept {
        const std::size_t n = (sv.size() <= data.size()) ? sv.size() : data.size();
        if (n > 0U) {
            std::memcpy(data.data(), sv.data(), n);
        }
        len = static_cast<std::uint8_t>(n);
    }

    /**
     * @brief 返回当前定长字符槽的只读字符串视图（零拷贝）。
     *
     * @return 指向内部定长缓冲的 `std::string_view`。
     */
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
 * @brief 内部定长服务发现过滤条件（替代 `ServiceFilter` 中的 `std::string`）。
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

/**
 * @brief 将外部 `ServiceFilter` 转换为平凡可拷贝的定长内部过滤条件。
 *
 * @param filter 调用方传入的服务发现过滤条件。
 * @return 转换后的定长 `FixedServiceFilter`。
 */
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

/**
 * @brief 将传输后端名称归一化（将默认传输别名折叠为空字符串视图）。
 *
 * @param name 原始传输后端名称视图。
 * @return 若等于默认传输名返回空视图，否则原样返回 `name`。
 */
[[nodiscard]] std::string_view NormalizeTransportName(std::string_view name) noexcept {
    return (name == axon::comm::CommRuntime::kDefaultTransportName) ? std::string_view{} : name;
}

/**
 * @brief 基于当前单调时钟与租约 TTL 计算防溢出的过期截止时间戳（纳秒）。
 *
 * @param now_ns 当前单调时钟时间戳（纳秒）。
 * @param ttl_ms 生效租约有效期（毫秒）。
 * @return 饱和加法后的单调时钟过期截止时间戳（纳秒）。
 */
[[nodiscard]] std::uint64_t ComputeDeadlineNs(std::uint64_t now_ns, std::uint32_t ttl_ms) noexcept {
    constexpr std::uint64_t kNsPerMs = 1000000ULL;
    const std::uint64_t delta_ns = static_cast<std::uint64_t>(ttl_ms) * kNsPerMs;
    constexpr std::uint64_t kMaxU64 = (std::numeric_limits<std::uint64_t>::max)();
    return (delta_ns > kMaxU64 - now_ns) ? kMaxU64 : (now_ns + delta_ns);
}

/**
 * @brief 校验服务发现过滤条件的服务名、实例号与线格式枚举是否合法。
 *
 * @param filter 待校验的服务发现过滤条件。
 * @return 所有字段合法返回 `true`，否则返回 `false`。
 */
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
    bool ready{false};  ///< 仅在定时器挂载成功后置 true，防止初始化失败前被 `OnQueryFrame` 误播
    axon::io::TimerHandle timer{};
    EncodedSdFrame encoded_offer{};
    std::uint64_t find_reply_window_start_ns{0U};
    std::uint32_t find_reply_window_count{0U};
};
static_assert(std::is_trivially_copyable_v<LocalOfferEntry>,
              "LocalOfferEntry 必须保持平凡可拷贝，确保本地 Offer 表与心跳热路径零堆分配");

/**
 * @brief 预分配监听槽位生命周期状态（活跃与排空共同占用 `max_listeners` 有界预算）。
 */
enum class ListenerSlotState : std::uint8_t {
    kFree = 0U,      ///< 空闲可分配
    kActive = 1U,    ///< 活跃监听态
    kDraining = 2U,  ///< 已注销等待在途回调归零后回收
};

/**
 * @brief 预分配服务发现监听表槽位（完全平凡可拷贝，严禁含 `std::function` 或动态成员）。
 */
struct ListenerSlot {
    ListenerSlotState state{ListenerSlotState::kFree};
    FindHandle handle{};
    FixedServiceFilter filter{};
    FindServiceCallback callback{};
    bool initial_snapshot_done{false};
    std::size_t inflight{0U};
};
static_assert(std::is_trivially_copyable_v<ListenerSlot>,
              "ListenerSlot 必须保持平凡可拷贝，严禁在预分配槽位持有动态容器或 std::function");

/**
 * @brief 锁外待派发的单条监听者任务项（平凡可拷贝，通过 `(slot_index, handle)` 免疫 ABA）。
 */
struct PendingListenerDispatch {
    std::size_t slot_index{0U};
    FindHandle handle{};
    ServiceAvailability availability{ServiceAvailability::kUnavailable};
    bool use_previous{false};
};
static_assert(std::is_trivially_copyable_v<PendingListenerDispatch>,
              "PendingListenerDispatch 必须保持平凡可拷贝，确保分批派发零堆分配");

using ListenerDispatchBatch =
    axon::core::StaticVector<PendingListenerDispatch, kNotifyStackBatchSize>;

/**
 * @brief 线程局部在途回调栈帧（零堆侵入式链表，按 `(owner_impl, handle)` 精确识别自重入）。
 */
struct ActiveCallbackFrame {
    const ActiveCallbackFrame* prev{nullptr};
    const void* owner_impl{nullptr};
    FindHandle listener_handle{};
};

thread_local const ActiveCallbackFrame* g_active_callback_frame{nullptr};

/// @brief RAII 线程局部回调栈帧守卫：构造时压栈，析构时恢复栈顶。
class ActiveCallbackScope final {
public:
    /**
     * @brief 将当前正在执行的发现回调压入线程局部栈帧链表。
     *
     * @param owner_impl 所属 `ServiceDiscovery::Impl` 实例地址。
     * @param listener_handle 当前正在回调的监听句柄。
     */
    ActiveCallbackScope(const void* owner_impl, FindHandle listener_handle) noexcept {
        frame_.prev = g_active_callback_frame;
        frame_.owner_impl = owner_impl;
        frame_.listener_handle = listener_handle;
        g_active_callback_frame = &frame_;
    }

    ~ActiveCallbackScope() noexcept { g_active_callback_frame = frame_.prev; }

    ActiveCallbackScope(const ActiveCallbackScope&) = delete;
    ActiveCallbackScope& operator=(const ActiveCallbackScope&) = delete;

private:
    ActiveCallbackFrame frame_{};
};

/**
 * @brief 统计当前线程正在执行指定监听句柄回调的自重入深度。
 *
 * @param owner_impl 所属 `ServiceDiscovery::Impl` 实例地址。
 * @param target_handle 目标发现监听句柄。
 * @return 当前线程匹配的活跃回调重入层数。
 */
[[nodiscard]] std::size_t CountSelfInflight(const void* owner_impl,
                                            FindHandle target_handle) noexcept {
    std::size_t count = 0U;
    for (const ActiveCallbackFrame* f = g_active_callback_frame; f != nullptr; f = f->prev) {
        if (f->owner_impl == owner_impl && f->listener_handle == target_handle) {
            ++count;
        }
    }
    return count;
}

/**
 * @brief 判断当前线程是否正处于指定 `ServiceDiscovery::Impl` 的任意回调中。
 *
 * @param owner_impl 目标 `ServiceDiscovery::Impl` 实例地址。
 * @return 当前线程存在匹配回调栈帧返回 `true`，否则返回 `false`。
 */
[[nodiscard]] bool IsCurrentThreadInImplCallback(const void* owner_impl) noexcept {
    for (const ActiveCallbackFrame* f = g_active_callback_frame; f != nullptr; f = f->prev) {
        if (f->owner_impl == owner_impl) {
            return true;
        }
    }
    return false;
}

/**
 * @brief 判断远端服务槽位是否满足过滤条件中的服务名、实例号与接口版本约束。
 *
 * @param slot 待匹配的远端服务槽位。
 * @param filter 消费端定长服务过滤条件。
 * @return 身份与版本均匹配返回 `true`，否则返回 `false`。
 */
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

/**
 * @brief 判断远端服务槽位的业务线格式是否满足过滤条件要求。
 *
 * @param slot 待匹配的远端服务槽位。
 * @param filter 消费端定长服务过滤条件。
 * @return 未启用线格式强校验或线格式一致返回 `true`，否则返回 `false`。
 */
[[nodiscard]] bool MatchesWireFormat(const RemoteSlot& slot,
                                     const FixedServiceFilter& filter) noexcept {
    return !filter.enforce_wire_format || slot.wire_format == filter.expected_wire_format;
}

/**
 * @brief 从定长 `RemoteSlot` 构造零堆只读视图 `DiscoveredServiceView`（全尺寸 0 次堆分配）。
 *
 * @param slot 远端服务元数据定长槽位（须在视图使用期间保持有效）。
 * @param availability 写入视图的可用性状态。
 * @return 借用 `slot` 内部定长字符槽的只读 `DiscoveredServiceView`。
 * @note 返回视图中的 `service_name` / `transport_name` 直接借用 `slot` 内部定长字符槽，
 *       调用方须确保 `slot` 在本次同步回调执行期间保持有效。
 */
[[nodiscard]] DiscoveredServiceView MakeSnapshotView(const RemoteSlot& slot,
                                                     ServiceAvailability availability) noexcept {
    DiscoveredServiceView view{};
    view.service_name = slot.service_name.View();
    view.instance_id = slot.instance_id;
    view.version.major = slot.major_version;
    view.version.minor = slot.minor_version;
    view.transport_name = slot.transport_name.View();
    view.provider_pid = slot.provider_pid;
    view.provider_epoch = slot.provider_epoch;
    view.heartbeat_hint_ms = slot.heartbeat_hint_ms;
    view.wire_format = slot.wire_format;
    view.availability = availability;
    return view;
}

/**
 * @brief 构造持有型 `DiscoveredService` 快照（仅用于非热路径 `QueryAvailableServices()`）。
 *
 * @param slot 远端服务元数据定长槽位。
 * @param availability 写入快照的可用性状态。
 * @param out 输出的持有型 `DiscoveredService` 快照对象。
 * @return 填充成功返回 `true`；内存分配失败返回 `false`。
 */
[[nodiscard]] bool FillOwnedSnapshot(const RemoteSlot& slot, ServiceAvailability availability,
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

/**
 * @brief 将本地 Offer 条目预编码至成员定长报文缓冲（供后续零堆心跳复用）。
 *
 * @param offer 待编码的本地服务发布条目（成功后写入 `offer.encoded_offer`）。
 * @return 编码成功返回 `true`；字段非法或缓冲不足返回 `false`。
 */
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

/**
 * @brief 递增本地 Offer 的 `offer_seq` 并原地回写预编码缓冲（序号将溢出时自动升代重编码）。
 *
 * @param offer 待推进序号的本地服务发布条目。
 */
void AdvanceOfferSeqAndPatch(LocalOfferEntry& offer) noexcept {
    constexpr std::uint32_t kMaxHeartbeatSeq = (std::numeric_limits<std::uint32_t>::max)() - 1U;
    if (offer.offer_seq < kMaxHeartbeatSeq) {
        ++offer.offer_seq;
        const bool patched = detail::PatchSdOfferSeqInPlace(
            axon::core::ByteSpan(offer.encoded_offer.bytes.data(), offer.encoded_offer.length),
            offer.offer_seq);
        AXON_ASSERT(patched);
    } else {
        offer.provider_epoch = detail::GenerateProviderEpoch(g_process_epoch_high_water);
        offer.offer_seq = 1U;
        const bool ok = EncodeLocalOfferBuffer(offer);
        AXON_ASSERT(ok);
    }
}

/**
 * @brief 递增序号并编码单帧 `kStopOffer` 显式下线通知报文。
 *
 * @param offer 正在下线的本地服务发布条目。
 * @param out_frame 输出的定长编码报文帧。
 * @return 编码成功返回 `true`，否则返回 `false`。
 */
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

/**
 * @brief 在持有 `Impl::mutex` 的前提下将监听槽位复位为空闲态 `kFree`。
 *
 * @param slot 待复位的预分配监听槽位引用。
 */
void ResetListenerSlotLocked(ListenerSlot& slot) noexcept {
    slot.state = ListenerSlotState::kFree;
    slot.handle = {};
    slot.filter = {};
    slot.callback = {};
    slot.initial_snapshot_done = false;
    slot.inflight = 0U;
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

    // 锁级 2：串行化 announce 通道的 seq 推进与 Publish，保证 kOffer/kStopOffer 严格保序
    axon::osal::Mutex announce_tx_mutex{};
    // 锁级 3：保护运行状态、本地 Offer 表、远端发现表与预分配监听表
    mutable axon::osal::Mutex mutex{};
    axon::osal::ConditionVariable drain_cv{};

    bool running{false};
    axon::io::TimerHandle ttl_timer{};
    std::uint64_t next_offer_handle{1U};
    std::uint64_t next_find_handle{1U};

    // 以下 3 张表均在 Start() 一次性按配置上限预分配，且元素全为平凡可拷贝类型，运行期零堆分配
    std::vector<LocalOfferEntry> local_offers{};
    std::vector<RemoteSlot> remote_table{};
    std::size_t active_remote_count{0U};
    std::vector<ListenerSlot> listener_table{};

    // 无锁黑匣子诊断计数器
    std::atomic<std::uint64_t> malformed_packets{0U};
    std::atomic<std::uint64_t> stale_packets_ignored{0U};
    std::atomic<std::uint64_t> conflict_offers{0U};
    std::atomic<std::uint64_t> table_overflow_drops{0U};
    std::atomic<std::uint64_t> transport_mismatch_drops{0U};
    std::atomic<std::uint64_t> codec_mismatch_drops{0U};
    std::atomic<std::uint64_t> find_probes_sent{0U};
    std::atomic<std::uint64_t> offers_published{0U};

    /**
     * @brief 在持有 `mutex` 的前提下按 `(service_name, instance_id, major_version)` 查找远端槽位。
     *
     * @param service_name 远端服务逻辑名视图。
     * @param instance_id 远端服务实例编号。
     * @param major_version 远端服务主版本号。
     * @return 找到返回对应 `RemoteSlot` 指针；未命中返回 `nullptr`。
     */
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

    /**
     * @brief 在持有 `mutex` 的前提下从预分配远端表中查找首个空闲槽位。
     *
     * @return 找到返回空闲 `RemoteSlot` 指针；表满返回 `nullptr`。
     */
    [[nodiscard]] RemoteSlot* FindFreeRemoteSlotLocked() noexcept {
        for (RemoteSlot& slot : remote_table) {
            if (!slot.occupied) {
                return &slot;
            }
        }
        return nullptr;
    }

    /**
     * @brief 在持有 `mutex` 的前提下按 `OfferHandle` 查找本地发布条目。
     *
     * @param handle 目标本地服务发布句柄。
     * @return 找到返回对应 `LocalOfferEntry` 指针；未命中返回 `nullptr`。
     */
    [[nodiscard]] LocalOfferEntry* FindLocalOfferLocked(OfferHandle handle) noexcept {
        for (LocalOfferEntry& offer : local_offers) {
            if (offer.handle == handle) {
                return &offer;
            }
        }
        return nullptr;
    }

    /**
     * @brief 在持有 `mutex` 的前提下按 `FindHandle` 查找非空闲监听槽位下标。
     *
     * @param handle 目标服务发现监听句柄。
     * @return 找到返回槽位下标；未命中返回 `listener_table.size()`。
     */
    [[nodiscard]] std::size_t FindListenerIndexLocked(FindHandle handle) const noexcept {
        for (std::size_t i = 0U; i < listener_table.size(); ++i) {
            const ListenerSlot& slot = listener_table[i];
            if (slot.state != ListenerSlotState::kFree && slot.handle == handle) {
                return i;
            }
        }
        return listener_table.size();
    }

    /**
     * @brief 在持有 `mutex` 的前提下查找首个处于 `kFree` 状态的监听槽位下标。
     *
     * @return 找到返回空闲槽位下标；监听表已满返回 `listener_table.size()`。
     */
    [[nodiscard]] std::size_t FindFreeListenerIndexLocked() const noexcept {
        for (std::size_t i = 0U; i < listener_table.size(); ++i) {
            if (listener_table[i].state == ListenerSlotState::kFree) {
                return i;
            }
        }
        return listener_table.size();
    }

    /**
     * @brief 在锁外以 `CallbackGate` 保护执行单条发现监听回调并在退出时处理排空回收。
     *
     * @param slot_index 监听槽位在 `listener_table` 中的下标。
     * @param expected_handle 期望匹配的监听句柄（防止槽位复用 ABA）。
     * @param availability 本次交付的可用性状态或边沿事件。
     * @param info 触发本次通知的远端服务只读零拷贝视图。
     * @return 成功进入并执行回调返回 `true`；槽位已失活或句柄不匹配返回 `false`。
     */
    [[nodiscard]] bool InvokeListenerUnlocked(std::size_t slot_index, FindHandle expected_handle,
                                              ServiceAvailability availability,
                                              const DiscoveredServiceView& info) noexcept {
        if (slot_index >= listener_table.size() || !expected_handle.IsValid()) {
            return false;
        }
        FindServiceCallback cb{};
        {
            axon::osal::LockGuard lock(mutex);
            ListenerSlot& slot = listener_table[slot_index];
            if (slot.state != ListenerSlotState::kActive || slot.handle != expected_handle ||
                !slot.callback.IsValid()) {
                return false;
            }
            cb = slot.callback;
            ++slot.inflight;
        }
        {
            ActiveCallbackScope scope(this, expected_handle);
#if defined(__cpp_exceptions)
            try {
#endif
                cb.fn(cb.user_data, availability, info);
#if defined(__cpp_exceptions)
            } catch (...) {
                // 隔离用户回调异常，防止跨越 noexcept 边界触发 std::terminate
            }
#endif
        }
        bool notify_drain = false;
        {
            axon::osal::LockGuard lock(mutex);
            ListenerSlot& slot = listener_table[slot_index];
            AXON_ASSERT(slot.handle == expected_handle);
            AXON_ASSERT(slot.inflight > 0U);
            if (slot.inflight > 0U) {
                --slot.inflight;
            }
            if (slot.state == ListenerSlotState::kDraining) {
                notify_drain = true;
                if (slot.inflight == 0U) {
                    ResetListenerSlotLocked(slot);
                }
            }
        }
        if (notify_drain) {
            drain_cv.NotifyAll();
        }
        return true;
    }

    /**
     * @brief 以栈上 `ListenerDispatchBatch` 分批派发单个远端槽位的状态跃迁（全程 0 堆分配）。
     *
     * @param previous 跃迁前的旧远端槽位快照指针（首次上线或下线时可为 `nullptr`）。
     * @param current 跃迁后的当前远端槽位快照。
     * @param is_unavailable 为 `true` 表示显式下线或 TTL 过期；为 `false` 表示上线或重启接管。
     * @note `listener_table` 大小固定且元素永不移位，按槽位游标 `slot_cursor` 线性分批扫表可
     *       保证自重入注销或并发增删时既不跳过也不重复任何已有监听者；锁外直接通过
     *       `MakeSnapshotView()` 借用调用方栈槽位字符串，全尺寸零堆分配。
     */
    void DispatchSlotTransitionUnlocked(const RemoteSlot* previous, const RemoteSlot& current,
                                        bool is_unavailable) noexcept {
        const ServiceAvailability cur_state =
            is_unavailable ? ServiceAvailability::kUnavailable : ServiceAvailability::kAvailable;
        const DiscoveredServiceView cur_view = MakeSnapshotView(current, cur_state);
        const DiscoveredServiceView prev_view =
            (previous != nullptr)
                ? MakeSnapshotView(*previous, ServiceAvailability::kUnavailable)
                : DiscoveredServiceView{};

        std::size_t slot_cursor = 0U;
        for (;;) {
            ListenerDispatchBatch batch{};
            bool has_more = false;
            {
                axon::osal::LockGuard lock(mutex);
                if (!running) {
                    return;
                }
                while (slot_cursor < listener_table.size()) {
                    const ListenerSlot& slot = listener_table[slot_cursor];
                    if (slot.state != ListenerSlotState::kActive || !slot.initial_snapshot_done) {
                        ++slot_cursor;
                        continue;
                    }

                    bool should_notify = false;
                    bool record_codec_mismatch = false;
                    ServiceAvailability event = ServiceAvailability::kUnavailable;
                    bool use_previous = false;

                    if (is_unavailable) {
                        if (MatchesIdentityAndVersion(current, slot.filter) &&
                            MatchesWireFormat(current, slot.filter)) {
                            should_notify = true;
                            event = ServiceAvailability::kUnavailable;
                        }
                    } else {
                        const bool prev_matched =
                            (previous != nullptr) &&
                            MatchesIdentityAndVersion(*previous, slot.filter) &&
                            MatchesWireFormat(*previous, slot.filter);
                        const bool cur_id_matched =
                            MatchesIdentityAndVersion(current, slot.filter);
                        if (!cur_id_matched) {
                            if (prev_matched) {
                                should_notify = true;
                                event = ServiceAvailability::kUnavailable;
                                use_previous = true;
                            }
                        } else if (!MatchesWireFormat(current, slot.filter)) {
                            record_codec_mismatch = true;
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
                        if (record_codec_mismatch) {
                            codec_mismatch_drops.fetch_add(1U, std::memory_order_relaxed);
                        }
                        ++slot_cursor;
                        continue;
                    }
                    if (batch.Full()) {
                        has_more = true;
                        break;
                    }
                    if (record_codec_mismatch) {
                        codec_mismatch_drops.fetch_add(1U, std::memory_order_relaxed);
                    }

                    PendingListenerDispatch item{};
                    item.slot_index = slot_cursor;
                    item.handle = slot.handle;
                    item.availability = event;
                    item.use_previous = use_previous;
                    ++slot_cursor;
                    AppendChecked(batch, item);
                }
            }

            for (std::size_t i = 0U; i < batch.Size(); ++i) {
                const PendingListenerDispatch& item = batch[i];
                if (item.use_previous) {
                    if (previous == nullptr) {
                        continue;
                    }
                    if (!InvokeListenerUnlocked(item.slot_index, item.handle, item.availability,
                                                prev_view)) {
                        continue;
                    }
                } else {
                    if (!InvokeListenerUnlocked(item.slot_index, item.handle, item.availability,
                                                cur_view)) {
                        continue;
                    }
                }
            }
            if (!has_more) {
                break;
            }
        }
    }

    /**
     * @brief 分批清理所有已过期远端槽位并通知旧监听者（全程 0 堆分配）。
     *
     * @param now_ns 当前单调时钟时间戳（纳秒）。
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
                    AppendChecked(expired_batch, slot);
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

    /**
     * @brief 处理 `axon/soa/sd/announce` 控制面入站报文（`kOffer` 上线/续租与 `kStopOffer` 下线）。
     *
     * @param frame 入站原始通信帧只读视图。
     */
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

        for (std::uint32_t attempt = 0U; attempt < 2U; ++attempt) {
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
                            if (attempt == 0U) {
                                // 首次遇满先在锁外批量驱逐过期僵尸槽后重试一次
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

    /**
     * @brief 处理 `axon/soa/sd/query` 控制面入站 `kFind` 探测报文，按限流策略分批回播匹配 Offer。
     *
     * @param frame 入站原始通信帧只读视图。
     */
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
                    // 每 Offer 独立防洪泛限流（50ms 内最多回播 4 帧），防御单调时钟回退下溢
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
                    AppendChecked(batch, offer.encoded_offer);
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

    /**
     * @brief 周期心跳定时器回调：推进目标本地 Offer 序号并发布续租 `kOffer` 报文。
     *
     * @param handle 触发周期心跳的本地发布句柄。
     */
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

    /**
     * @brief 周期 TTL 巡检定时器回调：以当前单调时钟驱逐所有已过期的远端服务槽位。
     */
    void OnTtlCheckTick() noexcept {
        PurgeExpiredRemoteSlotsUnlocked(axon::osal::MonotonicNowNs());
    }

    /**
     * @brief 在 `EventLoop` 中异步交付新监听者的初始在线快照（全尺寸 0 堆分配）。
     *
     * @param handle 新登记的服务发现监听句柄。
     * @note 持 `mutex` 扫描全表复杂度为 `O(max_remote_instances)`（默认 256 槽位微秒级完成）。
     */
    void DeliverInitialSnapshot(FindHandle handle) noexcept {
        if (!handle.IsValid()) {
            return;
        }
        std::size_t slot_index = 0U;
        FixedServiceFilter filter{};

        // 先确保所有已过期槽位清理完毕（仅通知旧监听者），再在同一临界区内将新监听者置为就绪
        for (;;) {
            const std::uint64_t now_ns = axon::osal::MonotonicNowNs();
            bool has_expired = false;
            {
                axon::osal::LockGuard lock(mutex);
                if (!running) {
                    return;
                }
                slot_index = FindListenerIndexLocked(handle);
                if (slot_index >= listener_table.size() ||
                    listener_table[slot_index].state != ListenerSlotState::kActive) {
                    return;
                }
                for (const RemoteSlot& slot : remote_table) {
                    if (slot.occupied && now_ns >= slot.deadline_ns) {
                        has_expired = true;
                        break;
                    }
                }
                if (!has_expired) {
                    listener_table[slot_index].initial_snapshot_done = true;
                    filter = listener_table[slot_index].filter;
                    break;
                }
            }
            PurgeExpiredRemoteSlotsUnlocked(now_ns);
        }

        // 使用栈上 StaticVector<RemoteSlot> 分批收集当前匹配在线槽位，锁外零堆视图逐条回调
        std::size_t slot_cursor = 0U;
        for (;;) {
            axon::core::StaticVector<RemoteSlot, kNotifyStackBatchSize> slot_batch{};
            bool has_more = false;
            {
                axon::osal::LockGuard lock(mutex);
                if (!running || slot_index >= listener_table.size() ||
                    listener_table[slot_index].state != ListenerSlotState::kActive ||
                    listener_table[slot_index].handle != handle) {
                    return;
                }
                while (slot_cursor < remote_table.size()) {
                    const RemoteSlot& slot = remote_table[slot_cursor];
                    if (!slot.occupied) {
                        ++slot_cursor;
                        continue;
                    }
                    if (!MatchesIdentityAndVersion(slot, filter)) {
                        ++slot_cursor;
                        continue;
                    }
                    if (!MatchesWireFormat(slot, filter)) {
                        codec_mismatch_drops.fetch_add(1U, std::memory_order_relaxed);
                        ++slot_cursor;
                        continue;
                    }
                    if (slot_batch.Full()) {
                        has_more = true;
                        break;
                    }
                    ++slot_cursor;
                    AppendChecked(slot_batch, slot);
                }
            }
            for (std::size_t i = 0U; i < slot_batch.Size(); ++i) {
                const DiscoveredServiceView view =
                    MakeSnapshotView(slot_batch[i], ServiceAvailability::kAvailable);
                if (!InvokeListenerUnlocked(slot_index, handle, ServiceAvailability::kAvailable,
                                            view)) {
                    return;
                }
            }
            if (!has_more) {
                break;
            }
        }
    }

    /**
     * @brief 进程级定长路由注册表：将 16B 平凡任务体映射到运行中 `Impl` 弱引用（0 堆分配）。
     */
    struct TimerRegistry {
        static constexpr std::size_t kMaxEntries = 128U;

        struct Entry {
            bool occupied{false};
            std::uint64_t id{0U};
            std::weak_ptr<Impl> weak_impl{};
        };

        /**
         * @brief 获取进程级单例 `TimerRegistry` 引用。
         *
         * @return 单例 `TimerRegistry` 可变引用。
         */
        static TimerRegistry& Instance() noexcept {
            static TimerRegistry registry{};
            return registry;
        }

        /**
         * @brief 将运行中的 `ServiceDiscovery::Impl` 按实例编号登记至定长弱引用路由表。
         *
         * @param id 进程内唯一的 `ServiceDiscovery` 实例编号。
         * @param impl 待登记的 `Impl` 强引用（表内仅保存非拥有 `weak_ptr`）。
         * @return 登记成功返回 `true`；路由表已满返回 `false`。
         */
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

        /**
         * @brief 从进程级弱引用路由表中注销指定实例编号。
         *
         * @param id 待注销的 `ServiceDiscovery` 实例编号。
         */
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

        /**
         * @brief 按实例编号查找并提升运行中的 `Impl` 强引用（热路径 0 堆分配）。
         *
         * @param id 目标 `ServiceDiscovery` 实例编号。
         * @return 命中且实例存活返回 `std::shared_ptr<Impl>`；否则返回 `nullptr`。
         */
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
     * @brief 16B 平凡可拷贝周期定时器回调体（全平台落入 `std::function` SBO，每 tick 0 堆）。
     */
    struct TimerTickTask {
        std::uint64_t sd_instance_id{0U};
        std::uint64_t offer_handle_value{0U};  ///< `0` 表示 TTL 巡检，`> 0` 表示本地 Offer 心跳

        /**
         * @brief 执行周期定时任务：路由至对应存活 `Impl` 的 TTL 巡检或本地 Offer 心跳入口。
         */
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

    /**
     * @brief 16B 平凡可拷贝初始快照投递任务体（全平台落入 `EventLoop::Task` SBO，0 堆分配）。
     */
    struct InitialSnapshotTask {
        std::uint64_t sd_instance_id{0U};
        std::uint64_t find_handle_value{0U};

        /**
         * @brief 执行异步初始快照投递任务：路由至对应存活 `Impl` 并触发 `DeliverInitialSnapshot`。
         */
        void operator()() const noexcept {
            std::shared_ptr<Impl> impl = TimerRegistry::Instance().Find(sd_instance_id);
            if (impl == nullptr) {
                return;
            }
            impl->DeliverInitialSnapshot(FindHandle{find_handle_value});
        }
    };

    static_assert(sizeof(InitialSnapshotTask) <= sizeof(void*) * 2U,
                  "InitialSnapshotTask 必须落入 16B std::function SBO 缓冲，确保零堆投递");
    static_assert(std::is_trivially_copyable_v<InitialSnapshotTask>,
                  "InitialSnapshotTask 必须平凡可拷贝，满足跨平台 SBO 零堆分配条件");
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
        state->listener_table.resize(config.max_listeners);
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
            CancelTimerChecked(*loop, timer);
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

    // 阶段 1：置停止标志、将全部活跃监听槽位转入 kDraining 或直接回收，并取消 TTL 定时器
    axon::io::TimerHandle ttl_timer{};
    {
        axon::osal::LockGuard lock(state->mutex);
        state->running = false;
        ttl_timer = state->ttl_timer;
        state->ttl_timer = {};

        for (ListenerSlot& slot : state->listener_table) {
            if (slot.state == ListenerSlotState::kActive) {
                if (slot.inflight > 0U) {
                    slot.state = ListenerSlotState::kDraining;
                } else {
                    ResetListenerSlotLocked(slot);
                }
            }
        }
    }
    if (loop != nullptr && ttl_timer.Valid()) {
        CancelTimerChecked(*loop, ttl_timer);
    }

    // 阶段 2：用栈上 StaticVector 分批弹出全部 local_offers，保序发 kStopOffer 并取消定时器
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
                        AppendChecked(offer_timers, offer.timer);
                    }
                    if (offer.ready) {
                        EncodedSdFrame stop_pkt{};
                        if (BuildStopOfferFrame(offer, stop_pkt)) {
                            AppendChecked(stop_frames, stop_pkt);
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
                CancelTimerChecked(*loop, offer_timers[i]);
            }
        }
        if (!has_more) {
            break;
        }
    }

    // 阶段 3：停底层收发端点并同步排空全部非当前线程在途回调
    state->query_sub.Stop();
    state->announce_sub.Stop();
    state->query_pub.Stop();
    state->announce_pub.Stop();
    {
        axon::osal::UniqueLock lock(state->mutex);
        state->drain_cv.Wait(lock, [&state]() noexcept {
            for (const ListenerSlot& slot : state->listener_table) {
                if (slot.state != ListenerSlotState::kDraining) {
                    continue;
                }
                if (slot.inflight > CountSelfInflight(state.get(), slot.handle)) {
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
        CancelTimerChecked(*loop, timer_res.Value());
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
            CancelTimerChecked(*loop, timer_to_cancel);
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
        CancelTimerChecked(*loop, timer_res.Value());
        return axon::core::Result<void>::Err(MakeSoaError(axon::core::StatusCode::kUnavailable));
    }
    if (old_timer.Valid()) {
        CancelTimerChecked(*loop, old_timer);
    }

    return axon::core::Result<void>::Ok();
}

axon::core::Result<FindHandle> ServiceDiscovery::StartFindService(
    const ServiceFilter& filter, FindServiceCallback callback) noexcept {
    if (!IsValidServiceFilter(filter) || !callback.IsValid()) {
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

    const FixedServiceFilter fixed_filter = MakeFixedFilter(filter);
    FindHandle handle{};
    std::size_t slot_index = 0U;
    {
        axon::osal::LockGuard lock(state->mutex);
        if (!state->running) {
            return axon::core::Result<FindHandle>::Err(
                MakeSoaError(axon::core::StatusCode::kUnavailable));
        }
        // kDraining 槽位与 kActive 共同占用预分配表预算，排空归零前不可突破 max_listeners
        slot_index = state->FindFreeListenerIndexLocked();
        if (slot_index >= state->listener_table.size()) {
            return axon::core::Result<FindHandle>::Err(
                MakeSoaError(axon::core::StatusCode::kUnavailable));
        }
        handle.value = state->next_find_handle++;
        ListenerSlot& slot = state->listener_table[slot_index];
        slot.state = ListenerSlotState::kActive;
        slot.handle = handle;
        slot.filter = fixed_filter;
        slot.callback = callback;
        slot.initial_snapshot_done = false;
        slot.inflight = 0U;
    }

    auto post_res = loop->Post(Impl::InitialSnapshotTask{state->sd_instance_id, handle.value});
    if (!post_res.HasValue()) {
        axon::osal::LockGuard lock(state->mutex);
        ListenerSlot& slot = state->listener_table[slot_index];
        if (slot.handle == handle && slot.inflight == 0U) {
            ResetListenerSlotLocked(slot);
        }
        return axon::core::Result<FindHandle>::Err(post_res.Error());
    }

    detail::SdPacketView find_pkt{};
    find_pkt.kind = static_cast<std::uint8_t>(detail::SdMessageKind::kFind);
    find_pkt.wire_codec = filter.enforce_wire_format
                              ? static_cast<std::uint8_t>(filter.expected_wire_format)
                              : static_cast<std::uint8_t>(axon::serde::WireFormat::kCompactBinary);
    find_pkt.instance_id = filter.instance_id;
    find_pkt.major_version = filter.min_major;
    find_pkt.minor_version = filter.min_minor;
    find_pkt.provider_pid = axon::osal::CurrentPid();
    find_pkt.service_name = fixed_filter.service_name.View();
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

    {
        axon::osal::UniqueLock lock(state->mutex);
        const std::size_t slot_index = state->FindListenerIndexLocked(handle);
        if (slot_index >= state->listener_table.size()) {
            return axon::core::Result<void>::Ok();
        }
        ListenerSlot& slot = state->listener_table[slot_index];
        if (slot.state == ListenerSlotState::kActive) {
            if (slot.inflight == 0U) {
                ResetListenerSlotLocked(slot);
                return axon::core::Result<void>::Ok();
            }
            slot.state = ListenerSlotState::kDraining;
        }

        const std::size_t self_count = CountSelfInflight(state.get(), handle);
        // 校验 handle == slot.handle 免疫槽位回收后被新监听复用的 ABA 竞态
        state->drain_cv.Wait(lock, [&state, slot_index, handle, self_count]() noexcept {
            const ListenerSlot& cur = state->listener_table[slot_index];
            return cur.state == ListenerSlotState::kFree || cur.handle != handle ||
                   cur.inflight <= self_count;
        });

        ListenerSlot& after = state->listener_table[slot_index];
        if (after.state == ListenerSlotState::kDraining && after.handle == handle &&
            after.inflight == 0U) {
            ResetListenerSlotLocked(after);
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
            if (!FillOwnedSnapshot(slot, ServiceAvailability::kAvailable, snap)) {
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

std::uint64_t ServiceDiscovery::QueryOfferEpoch(OfferHandle handle) const noexcept {
    if (!handle.IsValid()) {
        return 0U;
    }
    std::shared_ptr<Impl> state{};
    {
        axon::osal::LockGuard lock(impl_mutex_);
        state = impl_;
    }
    if (state == nullptr) {
        return 0U;
    }
    axon::osal::LockGuard lock(state->mutex);
    if (!state->running) {
        return 0U;
    }
    for (const LocalOfferEntry& entry : state->local_offers) {
        if (entry.handle == handle) {
            return entry.provider_epoch;
        }
    }
    return 0U;
}

}  // namespace axon::soa
