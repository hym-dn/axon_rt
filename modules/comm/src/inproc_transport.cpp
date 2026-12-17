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
 * 3. 热路径零堆分配（AUTOSAR C++14 A18-5-5）：启动阶段一次性预分配固定容量的 3 档分级 Slab 池
 *    （4 KiB / 64 KiB / 1 MiB）与 `DispatchNodePool`（异步派发节点池）；投递给 `EventLoop` /
 * `ThreadPool` 的任务 lambda 仅捕获单指针（8B），编译期静态断言保证落入 `std::function`
 * SBO，全尺寸稳态热路径零堆分配；
 * 4. 闭嘴原则：`Unsubscribe()` / `Stop()` 在写锁内将槽位标记失活并移出路由表，释放写锁后等待
 *    该槽位在途回调计数 `inflight_count` 归零，确保返回后不再触发任何回调；
 * 5. 嵌套与自退订保护：通过线程局部 `g_active_callback_token` 支持 `kInline` 嵌套回调，并在
 *    回调自身内调用 `Unsubscribe()` 时跳过等待，避免自死锁。
 */

#include <axon/comm/transport.h>

#include <axon/core/static_vector.h>
#include <axon/io/event_loop.h>
#include <axon/io/thread_pool.h>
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
#include <unordered_map>
#include <utility>
#include <vector>

namespace axon::comm {

namespace {

/// 进程内分级预分配 Slab 池配置（启动时一次性连续分配，彻底消除热路径堆分配与 vector 回退）。
constexpr std::size_t kInProcTierCount = 3U;
constexpr std::size_t kTier0Capacity = 256U;
constexpr std::size_t kTier0MaxBytes = 4096U;
constexpr std::size_t kTier1Capacity = 32U;
constexpr std::size_t kTier1MaxBytes = 65536U;
constexpr std::size_t kTier2Capacity = 4U;
constexpr std::size_t kTier2MaxBytes = kInProcMaxPayloadBytes;
constexpr std::size_t kTotalFrameSlots = kTier0Capacity + kTier1Capacity + kTier2Capacity;

/// 预分配异步派发节点池容量（支持多订阅者并发扇出）。
constexpr std::size_t kDispatchPoolCapacity = 512U;

/// 单主题进程内最大订阅者上限（热路径栈上 StaticVector 快照，零堆分配）。
constexpr std::size_t kMaxInlineMatchedSlots = 64U;

/// 侵入式空闲链表哨兵索引。
constexpr std::uint32_t kInvalidPoolIndex = std::numeric_limits<std::uint32_t>::max();

class InProcTransport;

/// 当前线程正在执行的订阅回调句柄；用于检测“回调内自退订”以避免 `WaitSlotDrain` 自死锁。
thread_local SubscriptionToken g_active_callback_token = kInvalidToken;
/// 当前线程正在执行回调所属的 InProcTransport 实例，用于并发 Stop() 回调线程防死锁。
thread_local const InProcTransport* g_active_inproc_owner = nullptr;
/// 当前线程正在执行完整 Stop() 的 InProcTransport 实例，用于状态回调重入 Stop/Start 防自死锁。
thread_local const InProcTransport* g_stopping_inproc = nullptr;

struct StoppingInprocGuard {
    const InProcTransport* prev{nullptr};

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
struct SubscriptionSlot {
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
 */
void InvokeSlot(const std::shared_ptr<SubscriptionSlot>& slot, const FrameHeader& header,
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
struct FrameSlot {
    FrameHeader header{};
    std::uint8_t* data{nullptr};
    std::size_t capacity{0U};
    std::size_t payload_size{0U};
    std::atomic<std::uint32_t> ref_count{0U};
    std::uint32_t tier_id{0U};
    std::uint32_t pool_index{0U};
    std::uint32_t next_free{kInvalidPoolIndex};

    [[nodiscard]] axon::core::ByteSpan WritableSpan(std::size_t req_size) noexcept {
        if (req_size == 0U || data == nullptr) {
            return axon::core::ByteSpan{};
        }
        return axon::core::ByteSpan(data, req_size);
    }

    [[nodiscard]] axon::core::ConstByteSpan PayloadSpan() const noexcept {
        if (payload_size == 0U || data == nullptr) {
            return axon::core::ConstByteSpan{};
        }
        return axon::core::ConstByteSpan(data, payload_size);
    }
};

/**
 * @brief 预分配异步派发任务节点。
 *
 * 投递至 `EventLoop` / `ThreadPool` 时仅捕获 `DispatchNode*`（8 字节），
 * 保证完全落入 `std::function<void()>` 的小对象优化缓冲区（SBO），消除堆分配。
 */
struct DispatchNode {
    std::shared_ptr<AsyncPools> pools{};
    std::shared_ptr<SubscriptionSlot> slot{};
    FrameSlot* frame{nullptr};
    std::uint32_t pool_index{0U};
    std::uint32_t next_free{kInvalidPoolIndex};

    void Execute() noexcept;
};

thread_local const AsyncPools* g_active_inproc_pool = nullptr;

/**
 * @brief `InProcTransport` 启动时一次性预分配的固定容量异步内存池集合。
 *
 * 包含 `FrameSlot` 载荷池与 `DispatchNode` 派发节点池，均采用 O(1) 侵入式空闲链表，
 * 避免稳态发包热路径发生任何动态堆分配；通过 `shared_ptr` 保活与 `pending_tasks` 计数，
 * 保证 `Stop()` 后绝不会对已入队任务产生 UAF。
 */
struct AsyncPools : public std::enable_shared_from_this<AsyncPools> {
    struct SlabTier {
        axon::osal::Mutex mutex{};
        std::uint32_t free_head{kInvalidPoolIndex};
        std::size_t max_bytes{0U};
    };

    AsyncPools() = default;

    /// @brief 启动期一次性预分配全部 3 档 Slab 载荷缓冲与空闲链表（运行期零堆分配）。
    [[nodiscard]] bool Init() noexcept {
        constexpr std::size_t kTotalArenaBytes = kTier0Capacity * kTier0MaxBytes +
                                                 kTier1Capacity * kTier1MaxBytes +
                                                 kTier2Capacity * kTier2MaxBytes;
        try {
            arena.resize(kTotalArenaBytes);
        } catch (...) {
            return false;
        }

        const std::array<std::size_t, kInProcTierCount> counts{kTier0Capacity, kTier1Capacity,
                                                               kTier2Capacity};
        const std::array<std::size_t, kInProcTierCount> sizes{kTier0MaxBytes, kTier1MaxBytes,
                                                              kTier2MaxBytes};

        std::uint8_t* cursor = arena.data();
        std::uint32_t global_idx = 0U;
        for (std::uint32_t t = 0U; t < static_cast<std::uint32_t>(kInProcTierCount); ++t) {
            tiers[t].max_bytes = sizes[t];
            tiers[t].free_head = global_idx;
            for (std::size_t i = 0U; i < counts[t]; ++i) {
                FrameSlot& slot = frame_slots[global_idx];
                slot.data = cursor;
                slot.capacity = sizes[t];
                slot.payload_size = 0U;
                slot.tier_id = t;
                slot.pool_index = global_idx;
                slot.ref_count.store(0U, std::memory_order_relaxed);
                slot.next_free = (i + 1U < counts[t]) ? (global_idx + 1U) : kInvalidPoolIndex;
                cursor += sizes[t];
                ++global_idx;
            }
        }

        for (std::uint32_t i = 0U; i < static_cast<std::uint32_t>(kDispatchPoolCapacity); ++i) {
            dispatch_nodes[i].pool_index = i;
            dispatch_nodes[i].next_free =
                (i + 1U < static_cast<std::uint32_t>(kDispatchPoolCapacity)) ? (i + 1U)
                                                                             : kInvalidPoolIndex;
        }
        dispatch_free_head = 0U;
        return true;
    }

    [[nodiscard]] static std::uint32_t SelectTier(std::size_t payload_size) noexcept {
        if (payload_size <= kTier0MaxBytes) {
            return 0U;
        }
        if (payload_size <= kTier1MaxBytes) {
            return 1U;
        }
        if (payload_size <= kTier2MaxBytes) {
            return 2U;
        }
        return kInvalidPoolIndex;
    }

    /// @brief 从匹配档位借用一个空白 `FrameSlot`（用于两阶段零拷贝 `LoanSendBuffer`）。
    [[nodiscard]] FrameSlot* AcquireEmptyFrame(std::size_t payload_size,
                                               std::uint32_t initial_refs) noexcept {
        const std::uint32_t start_tier = SelectTier(payload_size);
        if (start_tier == kInvalidPoolIndex) {
            return nullptr;
        }
        // 优先命中最小匹配档位；若本档暂满则允许向上借用更大预分配档位（零堆分配）
        for (std::uint32_t t = start_tier; t < static_cast<std::uint32_t>(kInProcTierCount); ++t) {
            axon::osal::LockGuard<axon::osal::Mutex> guard(tiers[t].mutex);
            if (tiers[t].free_head == kInvalidPoolIndex) {
                continue;
            }
            const std::uint32_t idx = tiers[t].free_head;
            FrameSlot* slot = &frame_slots[idx];
            tiers[t].free_head = slot->next_free;
            slot->next_free = kInvalidPoolIndex;
            slot->payload_size = payload_size;
            slot->ref_count.store(initial_refs, std::memory_order_release);
            return slot;
        }
        return nullptr;
    }

    [[nodiscard]] FrameSlot* AcquireFrame(const FrameHeader& header,
                                          axon::core::ConstByteSpan payload,
                                          std::uint32_t initial_refs) noexcept {
        FrameSlot* slot = AcquireEmptyFrame(payload.Size(), initial_refs);
        if (slot == nullptr) {
            return nullptr;
        }
        slot->header = header;
        if (!payload.Empty()) {
            std::memcpy(slot->data, payload.Data(), payload.Size());
        }
        return slot;
    }

    [[nodiscard]] FrameSlot* FrameFromToken(std::uint64_t token) noexcept {
        if (token >= kTotalFrameSlots) {
            return nullptr;
        }
        return &frame_slots[static_cast<std::size_t>(token)];
    }

    void ReleaseFrame(FrameSlot* slot) noexcept {
        if (slot == nullptr) {
            return;
        }
        if (slot->ref_count.fetch_sub(1U, std::memory_order_acq_rel) == 1U) {
            slot->payload_size = 0U;
            ReturnFrameToFreeList(slot);
        }
    }

    void ReleaseFrameByToken(std::uint64_t token) noexcept { ReleaseFrame(FrameFromToken(token)); }

    [[nodiscard]] DispatchNode* AcquireNode(const std::shared_ptr<SubscriptionSlot>& sub_slot,
                                            FrameSlot* frame_slot) noexcept {
        DispatchNode* node = nullptr;
        {
            axon::osal::LockGuard<axon::osal::Mutex> guard(dispatch_mutex);
            if (stopping || dispatch_free_head == kInvalidPoolIndex) {
                return nullptr;
            }
            const std::uint32_t idx = dispatch_free_head;
            node = &dispatch_nodes[idx];
            dispatch_free_head = node->next_free;
            node->next_free = kInvalidPoolIndex;
            ++pending_tasks;
        }

        node->pools = shared_from_this();
        node->slot = sub_slot;
        node->frame = frame_slot;
        return node;
    }

    /// @brief 仅归还派发节点槽位，不递减 `pending_tasks`（用于 `Execute()` 执行前缩短槽位占用）。
    void ReleaseNodeSlotOnly(DispatchNode* node) noexcept {
        if (node == nullptr) {
            return;
        }
        node->slot.reset();
        node->pools.reset();
        node->frame = nullptr;

        axon::osal::LockGuard<axon::osal::Mutex> guard(dispatch_mutex);
        node->next_free = dispatch_free_head;
        dispatch_free_head = node->pool_index;
    }

    /// @brief 投递失败时回滚已借用节点并递减 `pending_tasks`。
    void CancelAcquiredNode(DispatchNode* node) noexcept {
        if (node == nullptr) {
            return;
        }
        node->slot.reset();
        node->pools.reset();
        node->frame = nullptr;

        bool notify = false;
        {
            axon::osal::LockGuard<axon::osal::Mutex> guard(dispatch_mutex);
            node->next_free = dispatch_free_head;
            dispatch_free_head = node->pool_index;
            if (pending_tasks > 0U) {
                --pending_tasks;
            }
            notify = (pending_tasks == 0U);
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

    void ResetForStart() noexcept {
        axon::osal::LockGuard<axon::osal::Mutex> guard(dispatch_mutex);
        stopping = false;
    }

    void BeginStop() noexcept {
        axon::osal::LockGuard<axon::osal::Mutex> guard(dispatch_mutex);
        stopping = true;
    }

    void WaitDrain(const axon::io::EventLoop* loop) noexcept {
        // 若当前线程就是本池正在执行的异步回调线程或 EventLoop 线程，跳过阻塞等待防止自死锁；
        // 仍在途的任务各自持有 shared_ptr<AsyncPools> 保活，绝不产生 UAF。
        if (g_active_inproc_pool == this || (loop != nullptr && loop->IsInLoopThread())) {
            return;
        }
        axon::osal::UniqueLock lock(dispatch_mutex);
        drain_cv.Wait(lock, [this]() noexcept { return pending_tasks == 0U; });
    }

    void ReturnFrameToFreeList(FrameSlot* slot) noexcept {
        SlabTier& tier = tiers[slot->tier_id];
        axon::osal::LockGuard<axon::osal::Mutex> guard(tier.mutex);
        slot->next_free = tier.free_head;
        tier.free_head = slot->pool_index;
    }

    std::atomic<std::uint64_t> rx_frames{0U};
    std::atomic<std::uint64_t> rx_bytes{0U};

    std::vector<std::uint8_t> arena{};
    std::array<SlabTier, kInProcTierCount> tiers{};
    std::array<FrameSlot, kTotalFrameSlots> frame_slots{};

    axon::osal::Mutex dispatch_mutex{};
    axon::osal::ConditionVariable drain_cv{};
    bool stopping{false};
    std::size_t pending_tasks{0U};
    std::uint32_t dispatch_free_head{kInvalidPoolIndex};
    std::array<DispatchNode, kDispatchPoolCapacity> dispatch_nodes{};
};

void DispatchNode::Execute() noexcept {
    // 先把共享所有权移入局部栈变量，确保即便外层立即析构 InProcTransport，对象池与计数器依然存活
    std::shared_ptr<AsyncPools> p = std::move(pools);
    std::shared_ptr<SubscriptionSlot> sub_slot = std::move(slot);
    FrameSlot* f = frame;

    const AsyncPools* prev_pool = g_active_inproc_pool;
    g_active_inproc_pool = p.get();

    // 先将派发节点槽位归还空闲链表，缩短槽位占用周期（pending_tasks 保持非零直至本函数收尾）
    if (p != nullptr) {
        p->ReleaseNodeSlotOnly(this);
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
 * 锁序约束：`route_lock_` → `SubscriptionSlot::inflight_mutex`（绝不在持有 `route_lock_`
 * 时等待 `inflight_cv` 或执行用户回调）。
 */
class InProcTransport final : public ITransport {
public:
    /// @brief 构造进程内传输后端，绑定调度器与传输模式（不自动启动）。
    explicit InProcTransport(const TransportCreateContext& ctx) noexcept
        : loop_(ctx.loop), pool_(ctx.pool), mode_(ctx.mode) {}

    /// @brief 析构函数，确保所有订阅槽位已失活并排空在途回调。
    ~InProcTransport() noexcept override { Stop(); }

    /// @brief 返回传输后端类型（固定为 `TransportKind::kInProc`）。
    [[nodiscard]] TransportKind Kind() const noexcept override { return TransportKind::kInProc; }

    /// @brief 返回当前传输工作模式（`kGeneral` 或 `kDirect`）。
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
                    std::unordered_map<SubscriptionToken, std::shared_ptr<SubscriptionSlot>>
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
                        if (!pools->Init()) {
                            return axon::core::Result<void>::Err(
                                MakeCommError(axon::core::StatusCode::kBufferTooSmall));
                        }
                        async_pools_ = std::move(pools);
                    } catch (const std::bad_alloc&) {
                        return axon::core::Result<void>::Err(
                            MakeCommError(axon::core::StatusCode::kBufferTooSmall));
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

        std::unordered_map<SubscriptionToken, std::shared_ptr<SubscriptionSlot>> all_slots{};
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

    /// @brief 查询当前是否处于运行状态。
    [[nodiscard]] bool IsRunning() const noexcept override {
        return running_.load(std::memory_order_acquire);
    }

    /// @brief 注册链路状态变更回调（使用 shared_ptr 快照，释放内部锁后无堆分配触发）。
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
     * @brief 两阶段零拷贝第一阶段：从预分配 3 档 Slab 池借用槽位（热路径零堆分配）。
     */
    [[nodiscard]] axon::core::Result<LoanedBuffer> LoanSendBuffer(
        std::size_t payload_size) noexcept override {
        if (!running_.load(std::memory_order_acquire)) {
            return axon::core::Result<LoanedBuffer>::Err(
                MakeCommError(axon::core::StatusCode::kUnavailable));
        }
        if (payload_size > kInProcMaxPayloadBytes) {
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

        FrameSlot* slot = pools_ref->AcquireEmptyFrame(payload_size, 1U);
        if (slot == nullptr) {
            dropped_frames_.fetch_add(1U, std::memory_order_relaxed);
            return axon::core::Result<LoanedBuffer>::Err(
                MakeCommError(axon::core::StatusCode::kBufferTooSmall));
        }

        AsyncPools* raw_pools = pools_ref.get();
        auto on_abort = [raw_pools](std::uint64_t token) noexcept {
            raw_pools->ReleaseFrameByToken(token);
        };
        static_assert(sizeof(on_abort) <= sizeof(void*) * 2U,
                      "InProc LoanSendBuffer abort callback must fit inside std::function SBO");

        LoanedBuffer loaned(slot->WritableSpan(payload_size),
                            static_cast<std::uint64_t>(slot->pool_index), std::move(pools_ref),
                            std::move(on_abort));
        return axon::core::Result<LoanedBuffer>::Ok(std::move(loaned));
    }

    /**
     * @brief 两阶段零拷贝第二阶段：直接将已填充的预分配 Slab 槽位零拷贝扇出给所有订阅者。
     */
    [[nodiscard]] axon::core::Result<void> CommitSendBuffer(
        std::string_view topic, const FrameHeader& header,
        LoanedBuffer&& buffer) noexcept override {
        if (!running_.load(std::memory_order_acquire)) {
            buffer.Abort();
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kUnavailable));
        }
        if (topic.empty() || !buffer.Valid() || buffer.Size() > kInProcMaxPayloadBytes) {
            buffer.Abort();
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kInvalidArgument));
        }

        std::shared_ptr<AsyncPools> pools_ref{};
        axon::core::StaticVector<std::shared_ptr<SubscriptionSlot>, kMaxInlineMatchedSlots>
            inline_slots{};
        std::uint32_t async_count = 0U;

        const bool pool_available = (pool_ != nullptr && pool_->IsRunning());
        const bool loop_available = (loop_ != nullptr && loop_->IsRunning());
        auto is_async_slot = [pool_available, loop_available](const SubscriptionSlot& s) noexcept {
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
            if (pools_ref == nullptr || buffer.OwnerPtr() != pools_ref.get()) {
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
                    (void)inline_slots.PushBack(slot);
                }
            }
        }

        FrameSlot* owned_frame = pools_ref->FrameFromToken(buffer.SlotToken());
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

            DispatchNode* node = pools_ref->AcquireNode(slot, owned_frame);
            if (node == nullptr) {
                dropped_frames_.fetch_add(1U, std::memory_order_relaxed);
                pools_ref->ReleaseFrame(owned_frame);
                continue;
            }

            auto task = [node]() noexcept { node->Execute(); };
            static_assert(sizeof(task) <= sizeof(void*) * 2U,
                          "Async dispatch lambda must fit inside std::function SBO");

            const auto res =
                use_pool ? pool_->Submit(std::move(task)) : loop_->Post(std::move(task));
            if (!res.HasValue()) {
                dropped_frames_.fetch_add(1U, std::memory_order_relaxed);
                pools_ref->CancelAcquiredNode(node);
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
     * @param payload 只读载荷视图，长度不得超过 `kInProcMaxPayloadBytes`。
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
        if (topic.empty() || payload.Size() > kInProcMaxPayloadBytes) {
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kInvalidArgument));
        }

        tx_frames_.fetch_add(1U, std::memory_order_relaxed);
        tx_bytes_.fetch_add(payload.Size(), std::memory_order_relaxed);

        // 第一阶段：按 64 位哈希无分配查表，并使用栈上 StaticVector 快照目标槽位（零堆分配）
        const std::uint64_t topic_hash = ComputeEndpointHash(topic);
        axon::core::StaticVector<std::shared_ptr<SubscriptionSlot>, kMaxInlineMatchedSlots>
            inline_slots{};
        std::uint32_t async_count = 0U;

        const bool pool_available = (pool_ != nullptr && pool_->IsRunning());
        const bool loop_available = (loop_ != nullptr && loop_->IsRunning());

        auto is_async_slot = [pool_available, loop_available](const SubscriptionSlot& s) noexcept {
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
            const auto it = topic_routes_.find(topic_hash);
            if (it == topic_routes_.end() || it->second.empty()) {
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
                (void)inline_slots.PushBack(slot);
            }
        }

        if (inline_slots.Empty()) {
            return axon::core::Result<void>::Ok();
        }

        // 第二阶段：若存在异步订阅者，从预分配分级 Slab 池申请唯一帧槽位供所有异步订阅者共享
        FrameSlot* shared_frame = nullptr;
        if (async_count > 0U) {
            shared_frame = pools_ref->AcquireFrame(header, payload, async_count);
            if (shared_frame == nullptr) {
                dropped_frames_.fetch_add(async_count, std::memory_order_relaxed);
                return axon::core::Result<void>::Err(
                    MakeCommError(axon::core::StatusCode::kBufferTooSmall));
            }
        }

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

            DispatchNode* node = pools_ref->AcquireNode(slot, shared_frame);
            if (node == nullptr) {
                dropped_frames_.fetch_add(1U, std::memory_order_relaxed);
                pools_ref->ReleaseFrame(shared_frame);
                continue;
            }

            // 单指针捕获（8B），编译期保证落入 std::function SBO，绝不触发堆分配
            auto task = [node]() noexcept { node->Execute(); };
            static_assert(sizeof(task) <= sizeof(void*) * 2U,
                          "Async dispatch lambda must fit inside std::function SBO");

            const auto res =
                use_pool ? pool_->Submit(std::move(task)) : loop_->Post(std::move(task));
            if (!res.HasValue()) {
                dropped_frames_.fetch_add(1U, std::memory_order_relaxed);
                pools_ref->CancelAcquiredNode(node);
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
            auto slot = std::make_shared<SubscriptionSlot>();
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
            if (route_vec.size() >= kMaxInlineMatchedSlots) {
                return axon::core::Result<SubscriptionToken>::Err(
                    MakeCommError(axon::core::StatusCode::kBufferTooSmall));
            }
            route_vec.push_back(slot);
            token_index_[token] = std::move(slot);
        } catch (const std::bad_alloc&) {
            return axon::core::Result<SubscriptionToken>::Err(
                MakeCommError(axon::core::StatusCode::kBufferTooSmall));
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

        std::shared_ptr<SubscriptionSlot> target_slot{};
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

    /// @brief 采样当前传输层的无锁统计计数快照（收发帧数、字节数与丢帧数）。
    [[nodiscard]] CommMetrics SnapshotMetrics() const noexcept override {
        CommMetrics m{};
        m.tx_frames = tx_frames_.load(std::memory_order_relaxed);
        m.tx_bytes = tx_bytes_.load(std::memory_order_relaxed);
        m.dropped_frames = dropped_frames_.load(std::memory_order_relaxed);
        std::shared_ptr<AsyncPools> pools_ref{};
        {
            axon::osal::ReadLockGuard guard(route_lock_);
            pools_ref = async_pools_;
        }
        if (pools_ref != nullptr) {
            m.rx_frames = pools_ref->rx_frames.load(std::memory_order_relaxed);
            m.rx_bytes = pools_ref->rx_bytes.load(std::memory_order_relaxed);
        }
        return m;
    }

private:
    /**
     * @brief 等待目标槽位所有在途回调执行完毕。
     *
     * 若当前线程正是该槽位的回调执行线程，说明发生了“回调内自退订”；
     * 此时仅依赖上层已置位的 `active = false` 阻止后续派发并直接返回，防止自死锁。
     */
    static void WaitSlotDrain(SubscriptionSlot& slot) noexcept {
        if (g_active_callback_token == slot.token) {
            return;
        }
        axon::osal::UniqueLock lock(slot.inflight_mutex);
        slot.inflight_cv.Wait(lock, [&slot]() noexcept { return slot.inflight_count == 0U; });
    }

    /// @brief 在释放锁后安全通知外部链路状态监听器（零堆分配拷贝，杜绝 noexcept 路径 OOM）。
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
    std::unordered_map<std::uint64_t, std::vector<std::shared_ptr<SubscriptionSlot>>>
        topic_routes_{};
    std::unordered_map<SubscriptionToken, std::shared_ptr<SubscriptionSlot>> token_index_{};

    // 传输层无锁统计计数器（relaxed 语义，仅用于观测快照；rx_frames/rx_bytes 随 AsyncPools 保活）
    std::atomic<std::uint64_t> tx_frames_{0U};
    std::atomic<std::uint64_t> tx_bytes_{0U};
    std::atomic<std::uint64_t> dropped_frames_{0U};
};

}  // namespace

axon::core::Result<std::unique_ptr<ITransport>> CreateInProcTransport(
    const TransportCreateContext& ctx) noexcept {
    try {
        std::unique_ptr<ITransport> ptr = std::make_unique<InProcTransport>(ctx);
        return axon::core::Result<std::unique_ptr<ITransport>>::Ok(std::move(ptr));
    } catch (const std::bad_alloc&) {
        return axon::core::Result<std::unique_ptr<ITransport>>::Err(
            MakeCommError(axon::core::StatusCode::kBufferTooSmall));
    } catch (...) {
        return axon::core::Result<std::unique_ptr<ITransport>>::Err(
            MakeCommError(axon::core::StatusCode::kInternalError));
    }
}

}  // namespace axon::comm
