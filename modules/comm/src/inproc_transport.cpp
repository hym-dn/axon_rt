/**
 * @file inproc_transport.cpp
 * @brief 内置进程内传输后端 `InProcTransport` 实现（热路径零堆分配版本）。
 *
 * 并发与车规级内存核心设计：
 * 1. 路由表（`topic_routes_` / `token_index_`）由 `axon::osal::RwLock` 保护，适配读多写少场景；
 *    `topic_routes_` 按 FNV-1a 64 位主题哈希索引并二次比对 `std::string_view`，消除 `Publish()`
 * 中的临时 `std::string` 分配；
 * 2. 严禁持锁回调：`Publish()` 在读锁内使用栈上 `axon::core::StaticVector`
 * 快照匹配槽位，释放读锁后再派发；
 * 3. 热路径零堆分配（AUTOSAR C++14 A18-5-5）：启动阶段按 `InProcTransportConfig` 一次性预分配
 *    分级 Slab 池（默认 4 KiB / 64 KiB / 1 MiB，可按配置扩展至 `kMaxFramePayloadSize`）与
 *    `DispatchSlot` 异步派发槽位池（拥有型智能指针分离至启动期预分配的并行 `*_owners` 向量）；
 *    投递给 `EventLoop` / `ThreadPool` 的任务 lambda 仅捕获单指针（8B），编译期静态断言保证落入
 *    `std::function` SBO，全尺寸稳态热路径零堆分配；
 * 4. 闭嘴原则：`Unsubscribe()` / `Stop()` 在写锁内将槽位标记失活并移出路由表，释放写锁后等待
 *    该槽位在途回调计数 `inflight_count` 归零，确保返回后不再触发任何回调；
 * 5. 嵌套与自退订保护：通过线程局部 `g_active_callback_token` 支持 `kInline` 嵌套回调，并在
 *    回调自身内调用 `Unsubscribe()` 时跳过等待，避免自死锁。
 */

#include <axon/comm/transport.h>

#include <axon/core/static_vector.h>
#include <axon/io/event_loop.h>
#include <axon/io/thread_pool.h>
#include <axon/osal/clock.h>
#include <axon/osal/sync.h>

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <new>
#include <string>
#include <type_traits>
#include <unordered_map>
#include <utility>
#include <vector>

namespace axon::comm {

namespace {

/// 单主题栈上零堆路由快照物理上限（配置项 `max_subscribers_per_topic` 须位于 `[1, 64]`）。
constexpr std::size_t kInProcStackRouteLimit = 64U;

/// 侵入式空闲链表哨兵索引。
constexpr std::uint32_t kInvalidPoolIndex = std::numeric_limits<std::uint32_t>::max();

/**
 * @brief 无锁原子更新历史峰值水位（High Watermark）。
 *
 * @param hwm 目标高水位原子变量引用。
 * @param current 当前采样占用值。
 */
void UpdateHighWatermark(std::atomic<std::uint32_t>& hwm, std::uint32_t current) noexcept {
    std::uint32_t prev = hwm.load(std::memory_order_relaxed);
    while (current > prev && !hwm.compare_exchange_weak(prev, current, std::memory_order_relaxed,
                                                        std::memory_order_relaxed)) {}
}

/**
 * @brief 校验 `InProcTransportConfig` 配置合法性（含 Slab 档位递增、容量与超时边界）。
 *
 * @param cfg 待校验的进程内传输配置对象。
 * @return 配置合法返回 `true`，存在越界或非法档位返回 `false`。
 */
[[nodiscard]] bool ValidateInProcConfig(const InProcTransportConfig& cfg) noexcept {
    constexpr std::uint32_t kMaxDispatchLimit = 65536U;
    constexpr std::uint32_t kMaxOverflowTimeoutMs = 1000U;
    constexpr std::size_t kMaxTierCount = 16U;

    if (cfg.dispatch_pool_capacity == 0U || cfg.dispatch_pool_capacity > kMaxDispatchLimit ||
        cfg.max_subscribers_per_topic == 0U ||
        cfg.max_subscribers_per_topic > kInProcStackRouteLimit) {
        return false;
    }
    if (cfg.pool_overflow_policy == PoolOverflowPolicy::kBlockWithTimeout &&
        (cfg.pool_overflow_timeout_ms == 0U ||
         cfg.pool_overflow_timeout_ms > kMaxOverflowTimeoutMs)) {
        return false;
    }
    if (cfg.slab_tiers.size() > kMaxTierCount) {
        return false;
    }
    std::uint32_t prev_bytes = 0U;
    for (const auto& tier : cfg.slab_tiers) {
        if (tier.max_bytes == 0U || tier.max_bytes <= prev_bytes ||
            tier.max_bytes > kMaxFramePayloadSize || tier.capacity == 0U) {
            return false;
        }
        prev_bytes = tier.max_bytes;
    }
    return true;
}

class InProcTransport;

/// 当前线程正在执行的订阅回调句柄；用于检测“回调内自退订”以避免 `WaitSlotDrain` 自死锁。
thread_local SubscriptionToken g_active_callback_token = kInvalidToken;
/// 当前线程正在执行回调所属的 InProcTransport 实例，用于并发 Stop() 回调线程防死锁。
thread_local const InProcTransport* g_active_inproc_owner = nullptr;
/// 当前线程正在执行完整 Stop() 的 InProcTransport 实例，用于状态回调重入 Stop/Start 防自死锁。
thread_local const InProcTransport* g_stopping_inproc = nullptr;

struct StoppingInprocGuard {
    const InProcTransport* prev{nullptr};

    /**
     * @brief 构造 RAII 守卫，标记当前线程正在执行目标 `InProcTransport` 的停机排空。
     *
     * @param self 当前正在执行 `Stop()` 的 `InProcTransport` 实例指针。
     */
    explicit StoppingInprocGuard(const InProcTransport* self) noexcept : prev(g_stopping_inproc) {
        g_stopping_inproc = self;
    }

    ~StoppingInprocGuard() noexcept { g_stopping_inproc = prev; }
};

/**
 * @brief 单个订阅条目的运行时状态与在途回调同步控制块。
 *
 * 槽位通过 `std::shared_ptr` 在路由表、异步派发任务与退订等待方之间共享生命周期，
 * 避免路由表删除条目后异步任务持悬垂指针。
 */
struct SubscriptionEntry {
    SubscriptionToken token{kInvalidToken};
    const InProcTransport* owner{nullptr};
    std::uint64_t topic_hash{0U};
    std::string topic{};
    FrameHandler handler{};
    DispatchMode dispatch_mode{DispatchMode::kEventLoop};
    /// 失活标记：退订或停机时以 release 置为 false，派发入口在 `inflight_mutex` 内校验。
    std::atomic<bool> active{true};
    /// 保护 `inflight_count` 并与 `inflight_cv` 配合，实现退订/停机时的同步排空等待。
    axon::osal::Mutex inflight_mutex{};
    axon::osal::ConditionVariable inflight_cv{};
    std::size_t inflight_count{0U};
};

/**
 * @brief 在安全计数与异常隔离保护下执行一次订阅回调。
 *
 * 进入回调前在 `inflight_mutex` 保护下检查 `active` 并递增 `inflight_count`：
 * 该顺序与 `Unsubscribe()` / `Stop()` 的“置 `active = false` → 加锁等待 `inflight_count == 0`”
 * 配对，确保退订排空返回后绝不会再有新回调进入。
 *
 * @param slot 目标订阅槽位共享指针。
 * @param header 待交付的通信帧头元数据。
 * @param payload 待交付的只读载荷字节视图。
 * @param rx_frames 传输层接收帧数原子计数器。
 * @param rx_bytes 传输层接收字节数原子计数器。
 */
void InvokeSlot(const std::shared_ptr<SubscriptionEntry>& slot, const FrameHeader& header,
                axon::core::ConstByteSpan payload, std::atomic<std::uint64_t>& rx_frames,
                std::atomic<std::uint64_t>& rx_bytes) noexcept {
    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(slot->inflight_mutex);
        if (!slot->active.load(std::memory_order_acquire)) {
            return;
        }
        ++slot->inflight_count;
    }

    // 保存并恢复外层 token 与所属实例，兼容 kInline 模式下“回调内再次 Publish 触发嵌套回调”的场景
    const SubscriptionToken prev_token = g_active_callback_token;
    const InProcTransport* prev_owner = g_active_inproc_owner;
    g_active_callback_token = slot->token;
    g_active_inproc_owner = slot->owner;

    rx_frames.fetch_add(1U, std::memory_order_relaxed);
    rx_bytes.fetch_add(payload.Size(), std::memory_order_relaxed);

    try {
        FrameView view{};
        view.header = header;
        view.payload = payload;
        slot->handler(view);
    } catch (...) {
        // 隔离用户回调中的意外异常，防止破坏 EventLoop / ThreadPool 调度线程
    }

    g_active_callback_token = prev_token;
    g_active_inproc_owner = prev_owner;

    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(slot->inflight_mutex);
        --slot->inflight_count;
        if (slot->inflight_count == 0U) {
            slot->inflight_cv.NotifyAll();
        }
    }
}

struct AsyncPools;

/**
 * @brief 预分配异步帧缓冲槽位（带侵入式引用计数，供多异步订阅者零拷贝共享）。
 */
struct FrameBlock {
    FrameHeader header{};
    std::uint8_t* data{nullptr};
    std::size_t capacity{0U};
    std::size_t payload_size{0U};
    std::atomic<std::uint32_t> ref_count{0U};
    std::uint32_t tier_id{0U};
    std::uint32_t pool_index{0U};
    std::uint32_t next_free{kInvalidPoolIndex};

    /**
     * @brief 返回指定长度的可写载荷缓冲区视图。
     *
     * @param req_size 调用方请求写入的字节数。
     * @return 当 `req_size > 0` 且底层缓冲区有效时返回对应 `ByteSpan`，否则返回空视图。
     */
    [[nodiscard]] axon::core::ByteSpan WritableSpan(std::size_t req_size) noexcept {
        if (req_size == 0U || data == nullptr) {
            return axon::core::ByteSpan{};
        }
        return axon::core::ByteSpan(data, req_size);
    }

    /**
     * @brief 返回当前已提交有效载荷的只读字节视图。
     *
     * @return 当 `payload_size > 0` 且底层缓冲区有效时返回 `ConstByteSpan`，否则返回空视图。
     */
    [[nodiscard]] axon::core::ConstByteSpan PayloadSpan() const noexcept {
        if (payload_size == 0U || data == nullptr) {
            return axon::core::ConstByteSpan{};
        }
        return axon::core::ConstByteSpan(data, payload_size);
    }
};

/**
 * @brief [热路径结构体] 预分配异步派发任务槽位（纯 POD，仅存下标与裸指针）。
 *
 * 投递至 `EventLoop` / `ThreadPool` 时仅捕获 `DispatchSlot*`（8 字节），
 * 保证完全落入 `std::function<void()>` 的小对象优化缓冲区（SBO），消除堆分配；
 * 拥有型共享指针统一分离存放于 `AsyncPools` 并行定长 `*_owners` 数组中。
 */
struct DispatchSlot {
    AsyncPools* pools_raw{nullptr};
    FrameBlock* frame{nullptr};
    std::uint32_t pool_index{0U};
    std::uint32_t next_free{kInvalidPoolIndex};
};
static_assert(std::is_trivially_copyable_v<DispatchSlot>,
              "DispatchSlot must be trivially copyable for hot-path zero-heap safety");

thread_local const AsyncPools* g_active_inproc_pool = nullptr;

/**
 * @brief `InProcTransport` 启动时一次性预分配的固定容量异步内存池集合。
 *
 * 包含 `FrameBlock` 载荷池与 `DispatchSlot` 派发槽位池，均采用 O(1) 侵入式空闲链表，
 * 避免稳态发包热路径发生任何动态堆分配；通过并行 `*_owners` 数组中的 `shared_ptr` 保活与
 * `pending_tasks` 计数，保证 `Stop()` 后绝不会对已入队任务产生 UAF。
 */
struct AsyncPools : public std::enable_shared_from_this<AsyncPools> {
    struct SlabTier {
        std::uint32_t free_head{kInvalidPoolIndex};
        std::size_t max_bytes{0U};
    };

    /**
     * @brief 默认构造未初始化的异步内存池集合（实际内存分配延迟至 `Init()`）。
     */
    AsyncPools() = default;

    /**
     * @brief 启动期按配置一次性预分配分级 Slab 载荷缓冲与派发槽位池（运行期零堆分配）。
     *
     * @param cfg 已通过校验的进程内传输配置。
     * @return 预分配并初始化空闲链表成功返回 `true`，内存不足或配置溢出返回 `false`。
     */
    [[nodiscard]] bool Init(const InProcTransportConfig& cfg) noexcept {
        std::vector<InProcSlabTierConfig> effective_tiers{};
        try {
            if (cfg.slab_tiers.empty()) {
                effective_tiers.push_back(InProcSlabTierConfig{4096U, 256U});
                effective_tiers.push_back(InProcSlabTierConfig{65536U, 32U});
                effective_tiers.push_back(
                    InProcSlabTierConfig{static_cast<std::uint32_t>(kInProcMaxPayloadBytes), 4U});
            } else {
                effective_tiers = cfg.slab_tiers;
            }
        } catch (...) {
            return false;
        }

        std::size_t total_arena_bytes = 0U;
        std::size_t total_blocks = 0U;
        for (const auto& t : effective_tiers) {
            const std::size_t tier_bytes =
                static_cast<std::size_t>(t.capacity) * static_cast<std::size_t>(t.max_bytes);
            if (t.capacity > 0U && tier_bytes / t.capacity != t.max_bytes) {
                return false;
            }
            if (total_arena_bytes > std::numeric_limits<std::size_t>::max() - tier_bytes) {
                return false;
            }
            total_arena_bytes += tier_bytes;
            total_blocks += static_cast<std::size_t>(t.capacity);
        }

        tier_count = effective_tiers.size();
        total_frame_blocks = total_blocks;
        max_payload_bytes = effective_tiers.back().max_bytes;
        dispatch_capacity = static_cast<std::size_t>(cfg.dispatch_pool_capacity);
        overflow_policy = cfg.pool_overflow_policy;
        overflow_timeout = axon::osal::Nanoseconds(
            static_cast<std::int64_t>(cfg.pool_overflow_timeout_ms) * 1000000LL);

        try {
            arena.resize(total_arena_bytes);
            tiers = std::make_unique<SlabTier[]>(tier_count);
            frame_slots = std::make_unique<FrameBlock[]>(total_frame_blocks);
            dispatch_slots.resize(dispatch_capacity);
            dispatch_pool_owners.resize(dispatch_capacity);
            dispatch_slot_owners.resize(dispatch_capacity);
        } catch (...) {
            return false;
        }

        std::uint8_t* cursor = arena.data();
        std::uint32_t global_idx = 0U;
        for (std::uint32_t t = 0U; t < static_cast<std::uint32_t>(tier_count); ++t) {
            tiers[t].max_bytes = effective_tiers[t].max_bytes;
            tiers[t].free_head = global_idx;
            for (std::size_t i = 0U; i < effective_tiers[t].capacity; ++i) {
                FrameBlock& slot = frame_slots[global_idx];
                slot.data = cursor;
                slot.capacity = effective_tiers[t].max_bytes;
                slot.payload_size = 0U;
                slot.tier_id = t;
                slot.pool_index = global_idx;
                slot.ref_count.store(0U, std::memory_order_relaxed);
                slot.next_free = (i + 1U < effective_tiers[t].capacity) ? (global_idx + 1U)
                                                                        : kInvalidPoolIndex;
                cursor += effective_tiers[t].max_bytes;
                ++global_idx;
            }
        }

        for (std::uint32_t i = 0U; i < static_cast<std::uint32_t>(dispatch_capacity); ++i) {
            dispatch_slots[i].pools_raw = nullptr;
            dispatch_slots[i].frame = nullptr;
            dispatch_slots[i].pool_index = i;
            dispatch_slots[i].next_free =
                (i + 1U < static_cast<std::uint32_t>(dispatch_capacity)) ? (i + 1U)
                                                                         : kInvalidPoolIndex;
            dispatch_pool_owners[i].reset();
            dispatch_slot_owners[i].reset();
        }
        dispatch_free_head = 0U;
        return true;
    }

    /**
     * @brief 按载荷字节数选择可容纳该帧的最小预分配 Slab 档位编号。
     *
     * @param payload_size 待容纳的载荷字节数。
     * @return 返回匹配的档位索引；超过最大档位容量返回 `kInvalidPoolIndex`。
     */
    [[nodiscard]] std::uint32_t SelectTier(std::size_t payload_size) const noexcept {
        for (std::uint32_t t = 0U; t < static_cast<std::uint32_t>(tier_count); ++t) {
            if (payload_size <= tiers[t].max_bytes) {
                return t;
            }
        }
        return kInvalidPoolIndex;
    }

    /**
     * @brief 在已持有 `frame_mutex` 状态下查找 `>= start_tier` 的首个空闲档位索引。
     *
     * @param start_tier 最小可容纳档位索引。
     * @return 找到返回档位索引，全部档位均满返回 `kInvalidPoolIndex`。
     */
    [[nodiscard]] std::uint32_t FindFreeTierLocked(std::uint32_t start_tier) const noexcept {
        for (std::uint32_t t = start_tier; t < static_cast<std::uint32_t>(tier_count); ++t) {
            if (tiers[t].free_head != kInvalidPoolIndex) {
                return t;
            }
        }
        return kInvalidPoolIndex;
    }

    /**
     * @brief 从匹配档位借用一个空白 `FrameBlock`（支持跨档位池级背压等待与水位统计）。
     *
     * @param payload_size 期望写入的载荷字节数。
     * @param initial_refs 槽位的初始原子引用计数。
     * @param wait_budget 允许的最大背压等待时长（0 表示非阻塞尝试）。
     * @param flow_ctrl_hit 若触发非停机态池满背压等待则置为 `true`。
     * @param woken_by_stop 若因停机信号提前唤醒退出则置为 `true`。
     * @return 成功返回借出的 `FrameBlock*`；载荷超限、停机或池耗尽返回 `nullptr`。
     */
    [[nodiscard]] FrameBlock* AcquireEmptyFrame(std::size_t payload_size,
                                                std::uint32_t initial_refs,
                                                axon::osal::Nanoseconds wait_budget,
                                                bool& flow_ctrl_hit,
                                                bool& woken_by_stop) noexcept {
        flow_ctrl_hit = false;
        woken_by_stop = false;
        const std::uint32_t start_tier = SelectTier(payload_size);
        if (start_tier == kInvalidPoolIndex) {
            return nullptr;
        }
        axon::osal::UniqueLock lock(frame_mutex);
        if (stopping_atomic.load(std::memory_order_acquire)) {
            woken_by_stop = true;
            return nullptr;
        }
        std::uint32_t chosen_tier = FindFreeTierLocked(start_tier);
        if (chosen_tier == kInvalidPoolIndex) {
            if (overflow_policy == PoolOverflowPolicy::kBlockWithTimeout &&
                wait_budget.count() > 0LL) {
                const bool ready =
                    frame_cv.WaitFor(lock, wait_budget, [this, start_tier]() noexcept {
                        return FindFreeTierLocked(start_tier) != kInvalidPoolIndex ||
                               stopping_atomic.load(std::memory_order_acquire);
                    });
                if (stopping_atomic.load(std::memory_order_acquire)) {
                    woken_by_stop = true;
                    return nullptr;
                }
                flow_ctrl_hit = true;
                if (!ready) {
                    return nullptr;
                }
                chosen_tier = FindFreeTierLocked(start_tier);
                if (chosen_tier == kInvalidPoolIndex) {
                    return nullptr;
                }
            } else {
                return nullptr;
            }
        }
        const std::uint32_t idx = tiers[chosen_tier].free_head;
        FrameBlock* slot = &frame_slots[idx];
        tiers[chosen_tier].free_head = slot->next_free;
        slot->next_free = kInvalidPoolIndex;
        slot->payload_size = payload_size;
        slot->ref_count.store(initial_refs, std::memory_order_release);
        const std::uint32_t cur = frame_in_use.fetch_add(1U, std::memory_order_relaxed) + 1U;
        UpdateHighWatermark(frame_high_watermark, cur);
        return slot;
    }

    /**
     * @brief 借用一个 `FrameBlock` 并拷贝写入帧头与只读载荷数据，供异步订阅者共享。
     *
     * @param header 通信帧头元数据。
     * @param payload 待拷贝的只读载荷视图。
     * @param initial_refs 槽位的初始原子引用计数（通常等于异步订阅者数量）。
     * @param wait_budget 允许的最大背压等待时长（0 表示非阻塞尝试）。
     * @param flow_ctrl_hit 若触发非停机态池满背压等待则置为 `true`。
     * @param woken_by_stop 若因停机信号提前唤醒退出则置为 `true`。
     * @return 成功返回已填充的 `FrameBlock*`；槽位不足、停机或载荷超限返回 `nullptr`。
     */
    [[nodiscard]] FrameBlock* AcquireFrame(const FrameHeader& header,
                                           axon::core::ConstByteSpan payload,
                                           std::uint32_t initial_refs,
                                           axon::osal::Nanoseconds wait_budget,
                                           bool& flow_ctrl_hit,
                                           bool& woken_by_stop) noexcept {
        FrameBlock* slot = AcquireEmptyFrame(payload.Size(), initial_refs, wait_budget,
                                             flow_ctrl_hit, woken_by_stop);
        if (slot == nullptr) {
            return nullptr;
        }
        slot->header = header;
        if (!payload.Empty()) {
            std::memcpy(slot->data, payload.Data(), payload.Size());
        }
        return slot;
    }

    /**
     * @brief 根据槽位令牌（索引）查找对应的预分配 `FrameBlock` 指针。
     *
     * @param token 由 `LoanSendBuffer` 编码的槽位索引令牌。
     * @return 索引合法时返回对应 `FrameBlock*`，越界时返回 `nullptr`。
     */
    [[nodiscard]] FrameBlock* FrameFromToken(std::uint64_t token) noexcept {
        if (token >= total_frame_blocks) {
            return nullptr;
        }
        return &frame_slots[static_cast<std::size_t>(token)];
    }

    /**
     * @brief 原子扣减 `FrameBlock` 引用计数，归零时将其归还所属档位空闲链表。
     *
     * @param slot 待释放引用的帧槽位指针（允许为 `nullptr`）。
     */
    void ReleaseFrame(FrameBlock* slot) noexcept {
        if (slot == nullptr) {
            return;
        }
        if (slot->ref_count.fetch_sub(1U, std::memory_order_acq_rel) == 1U) {
            slot->payload_size = 0U;
            ReturnFrameToFreeList(slot);
        }
    }

    /**
     * @brief 按槽位令牌查找并释放对应 `FrameBlock` 的一份引用计数。
     *
     * @param token 待释放帧槽位的索引令牌。
     */
    void ReleaseFrameByToken(std::uint64_t token) noexcept { ReleaseFrame(FrameFromToken(token)); }

    /**
     * @brief 从预分配派发槽位池借用一个 `DispatchSlot` 并递增在途任务计数。
     *
     * @param sub_slot 目标订阅槽位共享指针。
     * @param frame_slot 已持有引用计数的共享帧槽位指针。
     * @param wait_budget 允许的最大背压等待时长（0 表示非阻塞尝试）。
     * @param flow_ctrl_hit 若触发非停机态池满背压等待则置为 `true`。
     * @param woken_by_stop 若因停机信号提前唤醒退出则置为 `true`。
     * @return 成功返回绑定完毕的 `DispatchSlot*`；停机中或槽位池耗尽返回 `nullptr`。
     */
    [[nodiscard]] DispatchSlot* AcquireSlot(const std::shared_ptr<SubscriptionEntry>& sub_slot,
                                            FrameBlock* frame_slot,
                                            axon::osal::Nanoseconds wait_budget,
                                            bool& flow_ctrl_hit,
                                            bool& woken_by_stop) noexcept {
        flow_ctrl_hit = false;
        woken_by_stop = false;
        DispatchSlot* slot = nullptr;
        std::uint32_t idx = kInvalidPoolIndex;
        {
            axon::osal::UniqueLock lock(dispatch_mutex);
            if (stopping) {
                woken_by_stop = true;
                return nullptr;
            }
            if (dispatch_free_head == kInvalidPoolIndex) {
                if (overflow_policy == PoolOverflowPolicy::kBlockWithTimeout &&
                    wait_budget.count() > 0LL) {
                    const bool ready = dispatch_cv.WaitFor(lock, wait_budget, [this]() noexcept {
                        return dispatch_free_head != kInvalidPoolIndex || stopping;
                    });
                    if (stopping) {
                        woken_by_stop = true;
                        return nullptr;
                    }
                    flow_ctrl_hit = true;
                    if (!ready || dispatch_free_head == kInvalidPoolIndex) {
                        return nullptr;
                    }
                } else {
                    return nullptr;
                }
            }
            idx = dispatch_free_head;
            slot = &dispatch_slots[idx];
            dispatch_free_head = slot->next_free;
            slot->next_free = kInvalidPoolIndex;
            ++pending_tasks;
        }
        const std::uint32_t cur = dispatch_in_use.fetch_add(1U, std::memory_order_relaxed) + 1U;
        UpdateHighWatermark(dispatch_high_watermark, cur);
        dispatch_pool_owners[idx] = shared_from_this();
        dispatch_slot_owners[idx] = sub_slot;
        slot->pools_raw = this;
        slot->frame = frame_slot;
        return slot;
    }

    /**
     * @brief 仅归还派发槽位至空闲链表，不递减 `pending_tasks`（用于执行前缩短槽位占用）。
     *
     * @param slot 待归还至空闲链表的派发槽位指针（允许为 `nullptr`）。
     */
    void ReleaseDispatchSlotOnly(DispatchSlot* slot) noexcept {
        if (slot == nullptr) {
            return;
        }
        const std::uint32_t idx = slot->pool_index;
        dispatch_slot_owners[idx].reset();
        dispatch_pool_owners[idx].reset();
        slot->pools_raw = nullptr;
        slot->frame = nullptr;

        {
            axon::osal::LockGuard<axon::osal::Mutex> guard(dispatch_mutex);
            slot->next_free = dispatch_free_head;
            dispatch_free_head = idx;
        }
        dispatch_in_use.fetch_sub(1U, std::memory_order_relaxed);
        if (overflow_policy == PoolOverflowPolicy::kBlockWithTimeout) {
            dispatch_cv.NotifyOne();
        }
    }

    /**
     * @brief 投递失败时回滚已借用派发槽位并递减 `pending_tasks`。
     *
     * @param slot 投递失败需要回滚归还的派发槽位指针（允许为 `nullptr`）。
     */
    void CancelAcquiredSlot(DispatchSlot* slot) noexcept {
        if (slot == nullptr) {
            return;
        }
        const std::uint32_t idx = slot->pool_index;
        dispatch_slot_owners[idx].reset();
        dispatch_pool_owners[idx].reset();
        slot->pools_raw = nullptr;
        slot->frame = nullptr;

        bool notify = false;
        {
            axon::osal::LockGuard<axon::osal::Mutex> guard(dispatch_mutex);
            slot->next_free = dispatch_free_head;
            dispatch_free_head = idx;
            if (pending_tasks > 0U) {
                --pending_tasks;
            }
            notify = (pending_tasks == 0U);
        }
        dispatch_in_use.fetch_sub(1U, std::memory_order_relaxed);
        if (overflow_policy == PoolOverflowPolicy::kBlockWithTimeout) {
            dispatch_cv.NotifyOne();
        }
        if (notify) {
            drain_cv.NotifyAll();
        }
    }

    /// @brief 标记单条异步派发任务彻底执行完毕（含回调与帧释放），归零时唤醒 `Stop()`。
    void OnTaskCompleted() noexcept {
        bool notify = false;
        {
            axon::osal::LockGuard<axon::osal::Mutex> guard(dispatch_mutex);
            if (pending_tasks > 0U) {
                --pending_tasks;
            }
            notify = (pending_tasks == 0U);
        }
        if (notify) {
            drain_cv.NotifyAll();
        }
    }

    /**
     * @brief 重置停机标志，使派发节点池恢复接收新的异步任务借用。
     */
    void ResetForStart() noexcept {
        stopping_atomic.store(false, std::memory_order_release);
        axon::osal::LockGuard<axon::osal::Mutex> guard(dispatch_mutex);
        stopping = false;
    }

    /**
     * @brief 标记派发节点池进入停机态，阻止新借用并唤醒全部背压等待线程。
     */
    void BeginStop() noexcept {
        stopping_atomic.store(true, std::memory_order_release);
        {
            axon::osal::LockGuard<axon::osal::Mutex> guard(dispatch_mutex);
            stopping = true;
        }
        dispatch_cv.NotifyAll();
        {
            axon::osal::LockGuard<axon::osal::Mutex> guard(frame_mutex);
        }
        frame_cv.NotifyAll();
    }

    /**
     * @brief 阻塞等待全部已入队的异步派发任务执行并释放完毕。
     *
     * @param loop 关联的 `EventLoop` 指针，用于检测是否在事件循环线程内以避免自死锁。
     */
    void WaitDrain(const axon::io::EventLoop* loop) noexcept {
        if (g_active_inproc_pool == this || (loop != nullptr && loop->IsInLoopThread())) {
            return;
        }
        axon::osal::UniqueLock lock(dispatch_mutex);
        drain_cv.Wait(lock, [this]() noexcept { return pending_tasks == 0U; });
    }

    /**
     * @brief 将引用计数已归零的帧槽位压回所属 Slab 档位的空闲链表头，并唤醒可借用本档的等待者。
     *
     * @param slot 待回收的帧槽位指针。
     */
    void ReturnFrameToFreeList(FrameBlock* slot) noexcept {
        {
            axon::osal::LockGuard<axon::osal::Mutex> guard(frame_mutex);
            SlabTier& tier = tiers[slot->tier_id];
            slot->next_free = tier.free_head;
            tier.free_head = slot->pool_index;
        }
        frame_in_use.fetch_sub(1U, std::memory_order_relaxed);
        if (overflow_policy == PoolOverflowPolicy::kBlockWithTimeout) {
            frame_cv.NotifyAll();
        }
    }

    std::atomic<std::uint64_t> rx_frames{0U};
    std::atomic<std::uint64_t> rx_bytes{0U};

    std::size_t tier_count{0U};
    std::size_t total_frame_blocks{0U};
    std::size_t max_payload_bytes{kInProcMaxPayloadBytes};
    std::size_t dispatch_capacity{0U};
    PoolOverflowPolicy overflow_policy{PoolOverflowPolicy::kDropNewest};
    axon::osal::Nanoseconds overflow_timeout{0};
    std::atomic<bool> stopping_atomic{false};

    std::atomic<std::uint32_t> frame_in_use{0U};
    std::atomic<std::uint32_t> frame_high_watermark{0U};
    std::atomic<std::uint32_t> dispatch_in_use{0U};
    std::atomic<std::uint32_t> dispatch_high_watermark{0U};

    axon::osal::Mutex frame_mutex{};
    axon::osal::ConditionVariable frame_cv{};
    std::vector<std::uint8_t> arena{};
    std::unique_ptr<SlabTier[]> tiers{};
    std::unique_ptr<FrameBlock[]> frame_slots{};

    axon::osal::Mutex dispatch_mutex{};
    axon::osal::ConditionVariable dispatch_cv{};
    axon::osal::ConditionVariable drain_cv{};
    bool stopping{false};
    std::size_t pending_tasks{0U};
    std::uint32_t dispatch_free_head{kInvalidPoolIndex};
    std::vector<DispatchSlot> dispatch_slots{};
    std::vector<std::shared_ptr<AsyncPools>> dispatch_pool_owners{};
    std::vector<std::shared_ptr<SubscriptionEntry>> dispatch_slot_owners{};
};

/**
 * @brief 在异步调度线程上执行回调交付，提前归还派发槽位并释放帧引用计数。
 *
 * @param slot 待执行的预分配派发槽位指针。
 */
void ExecuteDispatchSlot(DispatchSlot* slot) noexcept {
    if (slot == nullptr || slot->pools_raw == nullptr) {
        return;
    }
    AsyncPools* raw_pools = slot->pools_raw;
    const std::uint32_t idx = slot->pool_index;
    // 先把共享所有权移入局部栈变量，确保即便外层立即析构 InProcTransport，对象池与计数器依然存活
    std::shared_ptr<AsyncPools> p = std::move(raw_pools->dispatch_pool_owners[idx]);
    std::shared_ptr<SubscriptionEntry> sub_slot = std::move(raw_pools->dispatch_slot_owners[idx]);
    FrameBlock* f = slot->frame;

    const AsyncPools* prev_pool = g_active_inproc_pool;
    g_active_inproc_pool = p.get();

    // 先将派发槽位归还空闲链表，缩短槽位占用周期（pending_tasks 保持非零直至本函数收尾）
    if (p != nullptr) {
        p->ReleaseDispatchSlotOnly(slot);
    }

    if (p != nullptr && sub_slot != nullptr && f != nullptr) {
        InvokeSlot(sub_slot, f->header, f->PayloadSpan(), p->rx_frames, p->rx_bytes);
    }

    if (p != nullptr && f != nullptr) {
        p->ReleaseFrame(f);
    }

    g_active_inproc_pool = prev_pool;

    if (p != nullptr) {
        p->OnTaskCompleted();
    }
}

/**
 * @brief 零外部依赖的进程内主题路由传输后端实现。
 *
 * 锁序约束：`route_lock_` → `SubscriptionEntry::inflight_mutex`（绝不在持有 `route_lock_`
 * 时等待 `inflight_cv` 或执行用户回调）。
 */
class InProcTransport final : public ITransport {
public:
    /**
     * @brief 构造进程内传输后端，绑定配置、调度器与传输模式（不自动启动）。
     *
     * @param cfg 已通过校验的进程内传输配置。
     * @param ctx 传输后端创建上下文，提供非拥有 `EventLoop` / `ThreadPool` 指针与工作模式。
     */
    InProcTransport(InProcTransportConfig cfg, const TransportCreateContext& ctx) noexcept
        : config_(std::move(cfg)), loop_(ctx.loop), pool_(ctx.pool), mode_(ctx.mode) {}

    /// @brief 析构函数，确保所有订阅槽位已失活并排空在途回调。
    ~InProcTransport() noexcept override { Stop(); }

    /**
     * @brief 返回当前传输后端类型（固定为 `TransportKind::kInProc`）。
     *
     * @return 始终返回 `TransportKind::kInProc`。
     */
    [[nodiscard]] TransportKind Kind() const noexcept override { return TransportKind::kInProc; }

    /**
     * @brief 返回当前传输工作模式（`kGeneral` 或 `kDirect`）。
     *
     * @return 构造时绑定的 `TransportMode`。
     */
    [[nodiscard]] TransportMode Mode() const noexcept override { return mode_; }

    /**
     * @brief 启动进程内传输后端，一次性预分配异步内存池并允许收发与订阅操作。
     *
     * @return 首次启动返回 `Result<void>::Ok()`；已运行返回 `kAlreadyExists`，
     *         预分配失败返回 `kBufferTooSmall`。
     */
    [[nodiscard]] axon::core::Result<void> Start() noexcept override {
        if (g_stopping_inproc == this || g_active_inproc_owner == this) {
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kInvalidArgument));
        }

        {
            axon::osal::UniqueLock life_lock(lifecycle_mutex_);
            while (true) {
                stop_cv_.Wait(life_lock, [this]() noexcept { return !stopping_; });
                if (running_.load(std::memory_order_acquire)) {
                    return axon::core::Result<void>::Err(
                        MakeCommError(axon::core::StatusCode::kAlreadyExists));
                }
                if (stopped_cleaned_.load(std::memory_order_acquire)) {
                    break;
                }

                // 若此前通过 RequestStopAsync() 停止而未调用过 Stop()，在锁外排空残留路由再重试，
                // 避免持 lifecycle_mutex_ 等待回调导致与回调内 Stop() 互锁。
                stopping_ = true;
                life_lock.Unlock();
                {
                    StoppingInprocGuard stopping_guard(this);
                    std::unordered_map<SubscriptionToken, std::shared_ptr<SubscriptionEntry>>
                        stale{};
                    std::shared_ptr<AsyncPools> pools_ref{};
                    {
                        axon::osal::WriteLockGuard guard(route_lock_);
                        for (auto& kv : token_index_) {
                            kv.second->active.store(false, std::memory_order_release);
                        }
                        stale = std::move(token_index_);
                        token_index_.clear();
                        topic_routes_.clear();
                        pools_ref = async_pools_;
                    }
                    if (pools_ref != nullptr) {
                        pools_ref->BeginStop();
                    }
                    for (const auto& kv : stale) {
                        WaitSlotDrain(*kv.second);
                    }
                    if (pools_ref != nullptr) {
                        pools_ref->WaitDrain(loop_);
                    }
                    stopped_cleaned_.store(true, std::memory_order_release);
                }
                life_lock.Lock();
                stopping_ = false;
                stop_cv_.NotifyAll();
            }

            {
                axon::osal::WriteLockGuard guard(route_lock_);
                if (async_pools_ == nullptr) {
                    try {
                        auto pools = std::make_shared<AsyncPools>();
                        if (!pools->Init(config_)) {
                            return axon::core::Result<void>::Err(
                                MakeCommError(axon::core::StatusCode::kBufferTooSmall));
                        }
                        async_pools_ = std::move(pools);
                    } catch (const std::bad_alloc&) {
                        return axon::core::Result<void>::Err(
                            MakeCommError(axon::core::StatusCode::kInternalError));
                    } catch (...) {
                        return axon::core::Result<void>::Err(
                            MakeCommError(axon::core::StatusCode::kInternalError));
                    }
                }
                async_pools_->ResetForStart();
                stopped_cleaned_.store(false, std::memory_order_release);
            }
            running_.store(true, std::memory_order_release);
        }

        NotifyState(EndpointState::kReady);
        return axon::core::Result<void>::Ok();
    }

    /**
     * @brief 幂等停止传输后端，清空路由表并同步等待所有在途回调排空（闭嘴原则）。
     *
     * @note 先在写锁内将全部槽位标为失活并移出路由表，释放写锁后再逐一 `WaitSlotDrain`，
     *       避免与回调内可能发生的 `Publish()` / `Subscribe()` 形成锁环；并发外部 `Stop()`
     *       通过 `stopping_ + stop_cv_` 串行等待排空彻底完成后返回。
     */
    void Stop() noexcept override {
        if (g_stopping_inproc == this) {
            return;
        }

        {
            axon::osal::UniqueLock life_lock(lifecycle_mutex_);
            while (stopping_) {
                if (g_active_inproc_owner == this) {
                    return;
                }
                stop_cv_.Wait(life_lock, [this]() noexcept { return !stopping_; });
            }
            const bool was_running = running_.exchange(false, std::memory_order_seq_cst);
            if (!was_running && stopped_cleaned_.load(std::memory_order_acquire)) {
                return;
            }
            stopping_ = true;
        }

        StoppingInprocGuard stopping_guard(this);

        std::unordered_map<SubscriptionToken, std::shared_ptr<SubscriptionEntry>> all_slots{};
        std::shared_ptr<AsyncPools> pools_ref{};
        {
            axon::osal::WriteLockGuard guard(route_lock_);
            for (auto& kv : token_index_) {
                kv.second->active.store(false, std::memory_order_release);
            }
            all_slots = std::move(token_index_);
            token_index_.clear();
            topic_routes_.clear();
            pools_ref = async_pools_;
        }

        if (pools_ref != nullptr) {
            pools_ref->BeginStop();
        }

        // 释放路由锁后逐一等待所有在途回调与已入队异步派发任务彻底排空，满足闭嘴原则与零 UAF
        for (const auto& kv : all_slots) {
            WaitSlotDrain(*kv.second);
        }
        if (pools_ref != nullptr) {
            pools_ref->WaitDrain(loop_);
        }

        const bool first_clean = !stopped_cleaned_.exchange(true, std::memory_order_acq_rel);
        if (first_clean) {
            NotifyState(EndpointState::kStopped);
        }

        {
            axon::osal::LockGuard<axon::osal::Mutex> guard(lifecycle_mutex_);
            stopping_ = false;
        }
        stop_cv_.NotifyAll();
    }

    /**
     * @brief 发起非阻塞异步停机信号，立刻失活全部订阅槽位并阻止新的异步任务投递。
     *
     * @note 适用于在回调或受管线程内触发停机，不执行阻塞排空等待，后续仍需外部调用 `Stop()`。
     */
    void RequestStopAsync() noexcept override {
        running_.store(false, std::memory_order_seq_cst);
        std::shared_ptr<AsyncPools> pools_ref{};
        {
            axon::osal::ReadLockGuard guard(route_lock_);
            for (auto& kv : token_index_) {
                kv.second->active.store(false, std::memory_order_release);
            }
            pools_ref = async_pools_;
        }
        if (pools_ref != nullptr) {
            pools_ref->BeginStop();
        }
    }

    /**
     * @brief 查询当前进程内传输后端是否处于运行状态。
     *
     * @return 运行中返回 `true`，已停止或未启动返回 `false`。
     */
    [[nodiscard]] bool IsRunning() const noexcept override {
        return running_.load(std::memory_order_acquire);
    }

    /**
     * @brief 注册或清除链路状态变更监听器（使用 `shared_ptr` 快照，释放锁后零堆拷贝触发）。
     *
     * @param listener 状态变更回调；传入空函数表示取消监听。
     */
    void SetStateListener(TransportStateCallback listener) noexcept override {
        std::shared_ptr<const TransportStateCallback> boxed{};
        if (listener) {
            try {
                boxed = std::make_shared<const TransportStateCallback>(std::move(listener));
            } catch (...) {
                return;
            }
        }
        axon::osal::LockGuard<axon::osal::Mutex> guard(state_listener_mutex_);
        state_listener_ = std::move(boxed);
    }

    /**
     * @brief 两阶段零拷贝第一阶段：从配置化预分配分级 Slab 池借用槽位（热路径零堆分配）。
     *
     * @param topic 目标发布主题名称（不能为空）。
     * @param payload_size 期望写入的业务载荷字节数，上限为配置最大档位（最高 `kMaxFramePayloadSize`）。
     * @return 成功返回独占 RAII 句柄 `LoanedBuffer`；未运行或停机唤醒返回 `kUnavailable`，
     *         主题为空或载荷超限返回 `kInvalidArgument`，预分配槽位耗尽返回 `kBufferTooSmall`。
     */
    [[nodiscard]] axon::core::Result<LoanedBuffer> LoanSendBuffer(
        std::string_view topic, std::size_t payload_size) noexcept override {
        if (!running_.load(std::memory_order_acquire)) {
            return axon::core::Result<LoanedBuffer>::Err(
                MakeCommError(axon::core::StatusCode::kUnavailable));
        }
        if (topic.empty()) {
            return axon::core::Result<LoanedBuffer>::Err(
                MakeCommError(axon::core::StatusCode::kInvalidArgument));
        }

        std::shared_ptr<AsyncPools> pools_ref{};
        {
            axon::osal::ReadLockGuard guard(route_lock_);
            pools_ref = async_pools_;
        }
        if (pools_ref == nullptr) {
            return axon::core::Result<LoanedBuffer>::Err(
                MakeCommError(axon::core::StatusCode::kUnavailable));
        }
        if (payload_size > pools_ref->max_payload_bytes) {
            return axon::core::Result<LoanedBuffer>::Err(
                MakeCommError(axon::core::StatusCode::kInvalidArgument));
        }

        const axon::osal::Nanoseconds budget =
            (pools_ref->overflow_policy == PoolOverflowPolicy::kBlockWithTimeout)
                ? pools_ref->overflow_timeout
                : axon::osal::Nanoseconds(0);
        bool fc_hit = false;
        bool woken_by_stop = false;
        FrameBlock* slot =
            pools_ref->AcquireEmptyFrame(payload_size, 1U, budget, fc_hit, woken_by_stop);
        if (fc_hit) {
            flow_control_triggered_.fetch_add(1U, std::memory_order_relaxed);
        }
        if (slot == nullptr) {
            if (woken_by_stop) {
                return axon::core::Result<LoanedBuffer>::Err(
                    MakeCommError(axon::core::StatusCode::kUnavailable));
            }
            loan_failures_.fetch_add(1U, std::memory_order_relaxed);
            return axon::core::Result<LoanedBuffer>::Err(
                MakeCommError(axon::core::StatusCode::kBufferTooSmall));
        }

        const LoanedBuffer::AbortCallbackFn on_abort = [](void* owner,
                                                          std::uint64_t token) noexcept {
            if (owner != nullptr) {
                static_cast<AsyncPools*>(owner)->ReleaseFrameByToken(token);
            }
        };

        LoanedBuffer loaned(slot->WritableSpan(payload_size),
                            static_cast<std::uint64_t>(slot->pool_index), std::move(pools_ref),
                            on_abort);
        return axon::core::Result<LoanedBuffer>::Ok(std::move(loaned));
    }

    /**
     * @brief 两阶段零拷贝第二阶段：直接将已填充的预分配 Slab 槽位零拷贝扇出给所有订阅者。
     *
     * @param topic 目标主题名，不能为空。
     * @param header 通信帧头元数据。
     * @param buffer 由本实例 `LoanSendBuffer()` 借出的有效发送缓冲区（右值移交所有权）。
     * @return 成功返回 `Result<void>::Ok()`；未运行返回 `kUnavailable`，
     *         主题为空、缓冲无效或归属不匹配返回 `kInvalidArgument`。
     */
    [[nodiscard]] axon::core::Result<void> CommitSendBuffer(
        std::string_view topic, const FrameHeader& header,
        LoanedBuffer&& buffer) noexcept override {
        if (!running_.load(std::memory_order_acquire)) {
            buffer.Abort();
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kUnavailable));
        }
        if (topic.empty() || !buffer.Valid()) {
            buffer.Abort();
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kInvalidArgument));
        }

        std::shared_ptr<AsyncPools> pools_ref{};
        axon::core::StaticVector<std::shared_ptr<SubscriptionEntry>, kInProcStackRouteLimit>
            inline_slots{};
        std::uint32_t async_count = 0U;

        const bool pool_available = (pool_ != nullptr && pool_->IsRunning());
        const bool loop_available = (loop_ != nullptr && loop_->IsRunning());
        auto is_async_slot = [pool_available, loop_available](const SubscriptionEntry& s) noexcept {
            if (s.dispatch_mode == DispatchMode::kInline) {
                return false;
            }
            if (s.dispatch_mode == DispatchMode::kThreadPool && pool_available) {
                return true;
            }
            return loop_available;
        };

        const std::uint64_t topic_hash = ComputeEndpointHash(topic);
        {
            axon::osal::ReadLockGuard guard(route_lock_);
            pools_ref = async_pools_;
            if (pools_ref == nullptr || buffer.OwnerPtr() != pools_ref.get() ||
                buffer.Size() > pools_ref->max_payload_bytes) {
                buffer.Abort();
                return axon::core::Result<void>::Err(
                    MakeCommError(axon::core::StatusCode::kInvalidArgument));
            }
            const auto it = topic_routes_.find(topic_hash);
            if (it != topic_routes_.end()) {
                for (const auto& slot : it->second) {
                    if (slot == nullptr || slot->topic != topic ||
                        !slot->active.load(std::memory_order_acquire)) {
                        continue;
                    }
                    if (is_async_slot(*slot)) {
                        ++async_count;
                    }
                    const auto push_res = inline_slots.PushBack(slot);
                    AXON_ASSERT(push_res.HasValue());
                }
            }
        }

        FrameBlock* owned_frame = pools_ref->FrameFromToken(buffer.SlotToken());
        if (owned_frame == nullptr) {
            buffer.Abort();
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kInvalidArgument));
        }

        const std::size_t payload_size = buffer.Size();
        tx_frames_.fetch_add(1U, std::memory_order_relaxed);
        tx_bytes_.fetch_add(payload_size, std::memory_order_relaxed);

        if (inline_slots.Empty()) {
            buffer.Abort();
            return axon::core::Result<void>::Ok();
        }

        owned_frame->header = header;
        owned_frame->payload_size = payload_size;
        const axon::core::ConstByteSpan payload = owned_frame->PayloadSpan();

        // 若有异步订阅者，把 owned_frame 的所有权直接移交给异步订阅者（零拷贝）；
        // 额外保留 1 份本地引用以确保本函数内同步订阅者访问安全，收尾统一释放。
        if (async_count > 0U) {
            owned_frame->ref_count.fetch_add(async_count, std::memory_order_acq_rel);
        }
        buffer.MarkCommitted();

        const bool allow_block =
            (pools_ref->overflow_policy == PoolOverflowPolicy::kBlockWithTimeout &&
             pools_ref->overflow_timeout.count() > 0LL);
        const std::uint64_t frame_deadline_ns =
            allow_block ? (axon::osal::MonotonicNowNs() +
                           static_cast<std::uint64_t>(pools_ref->overflow_timeout.count()))
                        : 0U;
        bool frame_wait_exhausted = !allow_block;
        auto remaining_budget = [&]() noexcept -> axon::osal::Nanoseconds {
            if (frame_wait_exhausted) {
                return axon::osal::Nanoseconds(0);
            }
            const std::uint64_t now_ns = axon::osal::MonotonicNowNs();
            if (now_ns >= frame_deadline_ns) {
                frame_wait_exhausted = true;
                return axon::osal::Nanoseconds(0);
            }
            return axon::osal::Nanoseconds(static_cast<std::int64_t>(frame_deadline_ns - now_ns));
        };

        for (std::size_t i = 0U; i < inline_slots.Size(); ++i) {
            const auto& slot = inline_slots[i];
            const bool use_pool =
                (slot->dispatch_mode == DispatchMode::kThreadPool && pool_available);
            const bool use_loop =
                (slot->dispatch_mode != DispatchMode::kInline && !use_pool && loop_available);

            if (!use_pool && !use_loop) {
                InvokeSlot(slot, header, payload, pools_ref->rx_frames, pools_ref->rx_bytes);
                continue;
            }

            bool fc_hit = false;
            bool woken_by_stop = false;
            DispatchSlot* dispatch_slot = pools_ref->AcquireSlot(
                slot, owned_frame, remaining_budget(), fc_hit, woken_by_stop);
            if (fc_hit) {
                flow_control_triggered_.fetch_add(1U, std::memory_order_relaxed);
            }
            if (dispatch_slot == nullptr) {
                frame_wait_exhausted = true;
                if (!woken_by_stop) {
                    dispatch_pool_exhausted_.fetch_add(1U, std::memory_order_relaxed);
                }
                pools_ref->ReleaseFrame(owned_frame);
                continue;
            }

            auto task = [dispatch_slot]() noexcept { ExecuteDispatchSlot(dispatch_slot); };
            static_assert(sizeof(task) <= sizeof(void*) * 2U,
                          "Async dispatch lambda must fit inside std::function SBO");
            static_assert(std::is_trivially_copyable_v<decltype(task)>,
                          "Async dispatch lambda must be trivially copyable for libstdc++ SBO");

            const auto res =
                use_pool ? pool_->Submit(std::move(task)) : loop_->Post(std::move(task));
            if (!res.HasValue()) {
                executor_rejected_.fetch_add(1U, std::memory_order_relaxed);
                pools_ref->CancelAcquiredSlot(dispatch_slot);
                pools_ref->ReleaseFrame(owned_frame);
            }
        }

        // 释放 Loan 带来的初始 1 份引用（若有异步订阅者，帧槽由最后一个异步回调释放）
        pools_ref->ReleaseFrame(owned_frame);
        return axon::core::Result<void>::Ok();
    }

    /**
     * @brief 向指定主题广播一帧数据（稳态热路径全尺寸零堆分配）。
     *
     * @param topic 目标主题名，不能为空。
     * @param header 通信帧头元数据。
     * @param payload 只读载荷视图，长度不得超过配置最大档位。
     * @return 成功返回 `Result<void>::Ok()`；未运行返回 `kUnavailable`，入参非法返回
     *         `kInvalidArgument`，预分配缓冲池耗尽返回 `kBufferTooSmall`。
     * @note 线程安全，严禁持锁调用用户回调；无匹配订阅者时静默成功返回。
     */
    [[nodiscard]] axon::core::Result<void> Publish(
        std::string_view topic, const FrameHeader& header,
        axon::core::ConstByteSpan payload) noexcept override {
        if (!running_.load(std::memory_order_acquire)) {
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kUnavailable));
        }
        if (topic.empty()) {
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kInvalidArgument));
        }

        // 第一阶段：按 64 位哈希无分配查表，并使用栈上 StaticVector 快照目标槽位（零堆分配）
        const std::uint64_t topic_hash = ComputeEndpointHash(topic);
        axon::core::StaticVector<std::shared_ptr<SubscriptionEntry>, kInProcStackRouteLimit>
            inline_slots{};
        std::uint32_t async_count = 0U;

        const bool pool_available = (pool_ != nullptr && pool_->IsRunning());
        const bool loop_available = (loop_ != nullptr && loop_->IsRunning());

        auto is_async_slot = [pool_available, loop_available](const SubscriptionEntry& s) noexcept {
            if (s.dispatch_mode == DispatchMode::kInline) {
                return false;
            }
            if (s.dispatch_mode == DispatchMode::kThreadPool && pool_available) {
                return true;
            }
            return loop_available;
        };

        std::shared_ptr<AsyncPools> pools_ref{};
        {
            axon::osal::ReadLockGuard guard(route_lock_);
            pools_ref = async_pools_;
            if (pools_ref == nullptr) {
                return axon::core::Result<void>::Err(
                    MakeCommError(axon::core::StatusCode::kUnavailable));
            }
            if (payload.Size() > pools_ref->max_payload_bytes) {
                return axon::core::Result<void>::Err(
                    MakeCommError(axon::core::StatusCode::kInvalidArgument));
            }
            const auto it = topic_routes_.find(topic_hash);
            if (it == topic_routes_.end() || it->second.empty()) {
                tx_frames_.fetch_add(1U, std::memory_order_relaxed);
                tx_bytes_.fetch_add(payload.Size(), std::memory_order_relaxed);
                return axon::core::Result<void>::Ok();
            }

            for (const auto& slot : it->second) {
                if (slot == nullptr || slot->topic != topic ||
                    !slot->active.load(std::memory_order_acquire)) {
                    continue;
                }
                if (is_async_slot(*slot)) {
                    ++async_count;
                }
                const auto push_res = inline_slots.PushBack(slot);
                AXON_ASSERT(push_res.HasValue());
            }
        }

        if (inline_slots.Empty()) {
            tx_frames_.fetch_add(1U, std::memory_order_relaxed);
            tx_bytes_.fetch_add(payload.Size(), std::memory_order_relaxed);
            return axon::core::Result<void>::Ok();
        }

        const bool allow_block =
            (pools_ref->overflow_policy == PoolOverflowPolicy::kBlockWithTimeout &&
             pools_ref->overflow_timeout.count() > 0LL);
        const std::uint64_t frame_deadline_ns =
            allow_block ? (axon::osal::MonotonicNowNs() +
                           static_cast<std::uint64_t>(pools_ref->overflow_timeout.count()))
                        : 0U;
        bool frame_wait_exhausted = !allow_block;
        auto remaining_budget = [&]() noexcept -> axon::osal::Nanoseconds {
            if (frame_wait_exhausted) {
                return axon::osal::Nanoseconds(0);
            }
            const std::uint64_t now_ns = axon::osal::MonotonicNowNs();
            if (now_ns >= frame_deadline_ns) {
                frame_wait_exhausted = true;
                return axon::osal::Nanoseconds(0);
            }
            return axon::osal::Nanoseconds(static_cast<std::int64_t>(frame_deadline_ns - now_ns));
        };

        // 第二阶段：若存在异步订阅者，从预分配分级 Slab 池申请唯一帧槽位供所有异步订阅者共享
        FrameBlock* shared_frame = nullptr;
        if (async_count > 0U) {
            bool frame_fc_hit = false;
            bool frame_woken_by_stop = false;
            shared_frame = pools_ref->AcquireFrame(header, payload, async_count,
                                                   remaining_budget(), frame_fc_hit,
                                                   frame_woken_by_stop);
            if (frame_fc_hit) {
                flow_control_triggered_.fetch_add(1U, std::memory_order_relaxed);
            }
            if (shared_frame == nullptr) {
                if (frame_woken_by_stop) {
                    return axon::core::Result<void>::Err(
                        MakeCommError(axon::core::StatusCode::kUnavailable));
                }
                loan_failures_.fetch_add(1U, std::memory_order_relaxed);
                return axon::core::Result<void>::Err(
                    MakeCommError(axon::core::StatusCode::kBufferTooSmall));
            }
        }

        // 帧槽申请成功后计入 TX 统计，避免 kUnavailable / kBufferTooSmall 早退污染发送计数
        tx_frames_.fetch_add(1U, std::memory_order_relaxed);
        tx_bytes_.fetch_add(payload.Size(), std::memory_order_relaxed);

        // 第三阶段：无锁按各订阅者的 DispatchMode 派发
        for (std::size_t i = 0U; i < inline_slots.Size(); ++i) {
            const auto& slot = inline_slots[i];
            const bool use_pool =
                (slot->dispatch_mode == DispatchMode::kThreadPool && pool_available);
            const bool use_loop =
                (slot->dispatch_mode != DispatchMode::kInline && !use_pool && loop_available);

            if (!use_pool && !use_loop) {
                InvokeSlot(slot, header, payload, pools_ref->rx_frames, pools_ref->rx_bytes);
                continue;
            }

            bool slot_fc_hit = false;
            bool slot_woken_by_stop = false;
            DispatchSlot* dispatch_slot = pools_ref->AcquireSlot(
                slot, shared_frame, remaining_budget(), slot_fc_hit, slot_woken_by_stop);
            if (slot_fc_hit) {
                flow_control_triggered_.fetch_add(1U, std::memory_order_relaxed);
            }
            if (dispatch_slot == nullptr) {
                frame_wait_exhausted = true;
                if (!slot_woken_by_stop) {
                    dispatch_pool_exhausted_.fetch_add(1U, std::memory_order_relaxed);
                }
                pools_ref->ReleaseFrame(shared_frame);
                continue;
            }

            // 单指针捕获（8B），编译期保证落入 std::function SBO，绝不触发堆分配
            auto task = [dispatch_slot]() noexcept { ExecuteDispatchSlot(dispatch_slot); };
            static_assert(sizeof(task) <= sizeof(void*) * 2U,
                          "Async dispatch lambda must fit inside std::function SBO");
            static_assert(std::is_trivially_copyable_v<decltype(task)>,
                          "Async dispatch lambda must be trivially copyable for libstdc++ SBO");

            const auto res =
                use_pool ? pool_->Submit(std::move(task)) : loop_->Post(std::move(task));
            if (!res.HasValue()) {
                executor_rejected_.fetch_add(1U, std::memory_order_relaxed);
                pools_ref->CancelAcquiredSlot(dispatch_slot);
                pools_ref->ReleaseFrame(shared_frame);
            }
        }

        return axon::core::Result<void>::Ok();
    }

    /**
     * @brief 为指定主题注册一个订阅回调，并写入主题与句柄双索引路由表。
     *
     * @param topic 目标主题名，不能为空。
     * @param handler 收包回调，不能为空。
     * @param dispatch_mode 回调线程派发模式（`kEventLoop` / `kThreadPool` / `kInline`）。
     * @return 成功返回唯一非零 `SubscriptionToken`；未运行返回 `kUnavailable`，
     *         入参非法返回 `kInvalidArgument`。
     */
    [[nodiscard]] axon::core::Result<SubscriptionToken> Subscribe(
        std::string_view topic, FrameHandler handler,
        DispatchMode dispatch_mode) noexcept override {
        if (!running_.load(std::memory_order_acquire)) {
            return axon::core::Result<SubscriptionToken>::Err(
                MakeCommError(axon::core::StatusCode::kUnavailable));
        }
        if (topic.empty() || !handler) {
            return axon::core::Result<SubscriptionToken>::Err(
                MakeCommError(axon::core::StatusCode::kInvalidArgument));
        }

        const SubscriptionToken token = next_token_.fetch_add(1U, std::memory_order_relaxed);
        const std::uint64_t topic_hash = ComputeEndpointHash(topic);
        try {
            auto slot = std::make_shared<SubscriptionEntry>();
            slot->token = token;
            slot->owner = this;
            slot->topic_hash = topic_hash;
            slot->topic = std::string(topic);
            slot->handler = std::move(handler);
            slot->dispatch_mode = dispatch_mode;

            axon::osal::WriteLockGuard guard(route_lock_);
            if (!running_.load(std::memory_order_acquire)) {
                return axon::core::Result<SubscriptionToken>::Err(
                    MakeCommError(axon::core::StatusCode::kUnavailable));
            }
            auto& route_vec = topic_routes_[topic_hash];
            if (route_vec.size() >= config_.max_subscribers_per_topic) {
                return axon::core::Result<SubscriptionToken>::Err(
                    MakeCommError(axon::core::StatusCode::kBufferTooSmall));
            }
            route_vec.push_back(slot);
            token_index_[token] = std::move(slot);
        } catch (const std::bad_alloc&) {
            return axon::core::Result<SubscriptionToken>::Err(
                MakeCommError(axon::core::StatusCode::kInternalError));
        } catch (...) {
            return axon::core::Result<SubscriptionToken>::Err(
                MakeCommError(axon::core::StatusCode::kInternalError));
        }

        return axon::core::Result<SubscriptionToken>::Ok(token);
    }

    /**
     * @brief 按句柄注销订阅，并同步等待该订阅者的在途回调排空（闭嘴原则）。
     *
     * @param token 订阅时返回的非零句柄。
     * @return 成功返回 `Result<void>::Ok()`；句柄为 0 返回 `kInvalidArgument`，
     *         未找到返回 `kNotFound`。
     * @note 先在写锁内移除路由并置 `active = false`，释放写锁后再 `WaitSlotDrain`，
     *       避免与回调内发包死锁。
     */
    [[nodiscard]] axon::core::Result<void> Unsubscribe(SubscriptionToken token) noexcept override {
        if (token == kInvalidToken) {
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kInvalidArgument));
        }

        std::shared_ptr<SubscriptionEntry> target_slot{};
        {
            axon::osal::WriteLockGuard guard(route_lock_);
            const auto it = token_index_.find(token);
            if (it == token_index_.end()) {
                return axon::core::Result<void>::Err(
                    MakeCommError(axon::core::StatusCode::kNotFound));
            }
            target_slot = std::move(it->second);
            token_index_.erase(it);

            target_slot->active.store(false, std::memory_order_release);

            const auto route_it = topic_routes_.find(target_slot->topic_hash);
            if (route_it != topic_routes_.end()) {
                auto& vec = route_it->second;
                for (auto vec_it = vec.begin(); vec_it != vec.end(); ++vec_it) {
                    if ((*vec_it)->token == token) {
                        vec.erase(vec_it);
                        break;
                    }
                }
                if (vec.empty()) {
                    topic_routes_.erase(route_it);
                }
            }
        }

        // 释放路由锁后再等待在途回调归零，避免与回调内发包死锁
        WaitSlotDrain(*target_slot);
        return axon::core::Result<void>::Ok();
    }

    /**
     * @brief 采样当前传输层的无锁统计计数快照（收发帧/字节、分因失败计数、流控次数与池水位）。
     *
     * @return 包含收发统计、细分失败原因、流控次数与 Slab/派发池水位的 `CommMetrics` 快照。
     */
    [[nodiscard]] CommMetrics SnapshotMetrics() const noexcept override {
        CommMetrics m{};
        m.tx_frames = tx_frames_.load(std::memory_order_relaxed);
        m.tx_bytes = tx_bytes_.load(std::memory_order_relaxed);
        m.loan_failures = loan_failures_.load(std::memory_order_relaxed);
        m.dispatch_pool_exhausted = dispatch_pool_exhausted_.load(std::memory_order_relaxed);
        m.executor_rejected = executor_rejected_.load(std::memory_order_relaxed);
        m.flow_control_triggered = flow_control_triggered_.load(std::memory_order_relaxed);
        m.dropped_frames = m.loan_failures + m.dispatch_pool_exhausted + m.executor_rejected;
        std::shared_ptr<AsyncPools> pools_ref{};
        {
            axon::osal::ReadLockGuard guard(route_lock_);
            pools_ref = async_pools_;
        }
        if (pools_ref != nullptr) {
            m.rx_frames = pools_ref->rx_frames.load(std::memory_order_relaxed);
            m.rx_bytes = pools_ref->rx_bytes.load(std::memory_order_relaxed);
            m.lease_pool_in_use = pools_ref->frame_in_use.load(std::memory_order_relaxed);
            m.lease_pool_high_watermark =
                pools_ref->frame_high_watermark.load(std::memory_order_relaxed);
            m.lease_pool_capacity = static_cast<std::uint32_t>(pools_ref->total_frame_blocks);
            m.dispatch_pool_in_use = pools_ref->dispatch_in_use.load(std::memory_order_relaxed);
            m.dispatch_pool_high_watermark =
                pools_ref->dispatch_high_watermark.load(std::memory_order_relaxed);
            m.dispatch_pool_capacity = static_cast<std::uint32_t>(pools_ref->dispatch_capacity);
        }
        return m;
    }

private:
    /**
     * @brief 等待目标槽位所有在途回调执行完毕。
     *
     * 若当前线程正是该槽位的回调执行线程，说明发生了“回调内自退订”；
     * 此时仅依赖上层已置位的 `active = false` 阻止后续派发并直接返回，防止自死锁。
     *
     * @param slot 已被标记失活的订阅槽位引用。
     */
    static void WaitSlotDrain(SubscriptionEntry& slot) noexcept {
        if (g_active_callback_token == slot.token) {
            return;
        }
        axon::osal::UniqueLock lock(slot.inflight_mutex);
        slot.inflight_cv.Wait(lock, [&slot]() noexcept { return slot.inflight_count == 0U; });
    }

    /**
     * @brief 在释放锁后安全通知外部链路状态监听器（零堆分配拷贝，杜绝 noexcept 路径 OOM）。
     *
     * @param state 待通知的最新端点生命周期状态。
     */
    void NotifyState(EndpointState state) noexcept {
        std::shared_ptr<const TransportStateCallback> cb{};
        {
            axon::osal::LockGuard<axon::osal::Mutex> guard(state_listener_mutex_);
            cb = state_listener_;
        }
        if (cb != nullptr && *cb) {
            try {
                (*cb)(state);
            } catch (...) {
                // 隔离状态监听器异常
            }
        }
    }

    InProcTransportConfig config_{};
    // 非拥有调度器指针，生命周期由上层 CommRuntime 托管
    axon::io::EventLoop* loop_{nullptr};
    axon::io::ThreadPool* pool_{nullptr};
    TransportMode mode_{TransportMode::kGeneral};
    axon::osal::Mutex lifecycle_mutex_{};
    axon::osal::ConditionVariable stop_cv_{};
    bool stopping_{false};
    std::atomic<bool> running_{false};
    std::atomic<bool> stopped_cleaned_{true};
    std::atomic<SubscriptionToken> next_token_{1U};
    axon::osal::Mutex state_listener_mutex_{};
    std::shared_ptr<const TransportStateCallback> state_listener_{};

    // 启动阶段一次性预分配的异步载荷池与派发节点池（shared_ptr 保活，杜绝停机后 UAF）
    std::shared_ptr<AsyncPools> async_pools_{};

    // 双索引路由表：topic_routes_ 按 64 位哈希索引（热路径零分配），token_index_ 用于 O(1) 退订
    mutable axon::osal::RwLock route_lock_{};
    std::unordered_map<std::uint64_t, std::vector<std::shared_ptr<SubscriptionEntry>>>
        topic_routes_{};
    std::unordered_map<SubscriptionToken, std::shared_ptr<SubscriptionEntry>> token_index_{};

    // 传输层无锁统计计数器（按根因拆分；rx_frames/rx_bytes 随 AsyncPools 保活）
    std::atomic<std::uint64_t> tx_frames_{0U};
    std::atomic<std::uint64_t> tx_bytes_{0U};
    std::atomic<std::uint64_t> loan_failures_{0U};
    std::atomic<std::uint64_t> dispatch_pool_exhausted_{0U};
    std::atomic<std::uint64_t> executor_rejected_{0U};
    std::atomic<std::uint64_t> flow_control_triggered_{0U};
};

}  // namespace

axon::core::Result<std::unique_ptr<ITransport>> CreateInProcTransport(
    const TransportCreateContext& ctx) noexcept {
    const InProcTransportConfig default_cfg{};
    const InProcTransportConfig& cfg_ref =
        (ctx.inproc_config != nullptr) ? *ctx.inproc_config : default_cfg;
    if (!ValidateInProcConfig(cfg_ref)) {
        return axon::core::Result<std::unique_ptr<ITransport>>::Err(
            MakeCommError(axon::core::StatusCode::kInvalidArgument));
    }
    try {
        InProcTransportConfig cfg_copy = cfg_ref;
        std::unique_ptr<ITransport> ptr =
            std::make_unique<InProcTransport>(std::move(cfg_copy), ctx);
        return axon::core::Result<std::unique_ptr<ITransport>>::Ok(std::move(ptr));
    } catch (const std::bad_alloc&) {
        return axon::core::Result<std::unique_ptr<ITransport>>::Err(
            MakeCommError(axon::core::StatusCode::kInternalError));
    } catch (...) {
        return axon::core::Result<std::unique_ptr<ITransport>>::Err(
            MakeCommError(axon::core::StatusCode::kInternalError));
    }
}

}  // namespace axon::comm
