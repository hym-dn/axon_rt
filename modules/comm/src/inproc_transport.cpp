/**
 * @file inproc_transport.cpp
 * @brief 内置进程内传输后端 `InProcTransport` 实现（热路径零堆分配版本）。
 *
 * 并发与车规级内存核心设计：
 * 1. 路由表（`topic_routes_` / `token_index_`）由 `axon::osal::RwLock` 保护，适配读多写少场景；
 *    `topic_routes_` 按 FNV-1a 64 位主题哈希索引并二次比对 `std::string_view`，消除 `Publish()` 中的临时 `std::string` 分配；
 * 2. 严禁持锁回调：`Publish()` 在读锁内使用栈上 `axon::core::StaticVector` 快照匹配槽位，释放读锁后再派发；
 * 3. 热路径零堆分配（AUTOSAR C++14 A18-5-5）：启动阶段一次性预分配固定容量的 `FrameSlabPool`（4 KiB 定长载荷槽位）
 *    与 `DispatchNodePool`（异步派发节点池）；投递给 `EventLoop` / `ThreadPool` 的任务 lambda 仅捕获单指针（8B），
 *    编译期静态断言保证落入 `std::function` SBO，稳态 `Publish()` 全程零动态堆分配；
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

/// 预分配异步帧池容量（启动时一次性分配，热路径零堆分配）。
constexpr std::size_t kFramePoolCapacity = 256U;

/// 预分配帧池单槽内联载荷上限（4 KiB，覆盖绝大多数控制/状态/RPC 帧）。
constexpr std::size_t kSlabPayloadBytes = 4096U;

/// 预分配异步派发节点池容量（支持多订阅者并发扇出）。
constexpr std::size_t kDispatchPoolCapacity = 512U;

/// 单次 `Publish()` 栈上零分配槽位快照容量上限。
constexpr std::size_t kMaxInlineMatchedSlots = 64U;

/// 侵入式空闲链表哨兵索引。
constexpr std::uint32_t kInvalidPoolIndex = std::numeric_limits<std::uint32_t>::max();

/// 当前线程正在执行的订阅回调句柄；用于检测“回调内自退订”以避免 `WaitSlotDrain` 自死锁。
thread_local SubscriptionToken g_active_callback_token = kInvalidToken;

/**
 * @brief 单个订阅条目的运行时状态与在途回调同步控制块。
 *
 * 槽位通过 `std::shared_ptr` 在路由表、异步派发任务与退订等待方之间共享生命周期，
 * 避免路由表删除条目后异步任务持悬垂指针。
 */
struct SubscriptionSlot {
    SubscriptionToken token{kInvalidToken};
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

    // 保存并恢复外层 token，兼容 kInline 模式下“回调内再次 Publish 触发嵌套回调”的场景
    const SubscriptionToken prev_token = g_active_callback_token;
    g_active_callback_token = slot->token;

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
    std::size_t payload_size{0U};
    std::array<std::uint8_t, kSlabPayloadBytes> inline_data{};
    std::vector<std::uint8_t> overflow_data{};
    std::atomic<std::uint32_t> ref_count{0U};
    std::uint32_t pool_index{0U};
    std::uint32_t next_free{kInvalidPoolIndex};

    [[nodiscard]] axon::core::ConstByteSpan PayloadSpan() const noexcept {
        if (payload_size == 0U) {
            return axon::core::ConstByteSpan{};
        }
        if (payload_size <= kSlabPayloadBytes) {
            return axon::core::ConstByteSpan(inline_data.data(), payload_size);
        }
        return axon::core::ConstByteSpan(overflow_data.data(), payload_size);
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
    AsyncPools() noexcept {
        for (std::uint32_t i = 0U; i < static_cast<std::uint32_t>(kFramePoolCapacity); ++i) {
            frame_slots[i].pool_index = i;
            frame_slots[i].next_free =
                (i + 1U < static_cast<std::uint32_t>(kFramePoolCapacity)) ? (i + 1U)
                                                                           : kInvalidPoolIndex;
        }
        frame_free_head = 0U;

        for (std::uint32_t i = 0U; i < static_cast<std::uint32_t>(kDispatchPoolCapacity); ++i) {
            dispatch_nodes[i].pool_index = i;
            dispatch_nodes[i].next_free =
                (i + 1U < static_cast<std::uint32_t>(kDispatchPoolCapacity)) ? (i + 1U)
                                                                              : kInvalidPoolIndex;
        }
        dispatch_free_head = 0U;
    }

    [[nodiscard]] FrameSlot* AcquireFrame(const FrameHeader& header,
                                          axon::core::ConstByteSpan payload,
                                          std::uint32_t initial_refs) noexcept {
        FrameSlot* slot = nullptr;
        {
            axon::osal::LockGuard<axon::osal::Mutex> guard(frame_mutex);
            if (frame_free_head == kInvalidPoolIndex) {
                return nullptr;
            }
            const std::uint32_t idx = frame_free_head;
            slot = &frame_slots[idx];
            frame_free_head = slot->next_free;
            slot->next_free = kInvalidPoolIndex;
        }

        slot->header = header;
        slot->payload_size = payload.Size();
        if (payload.Size() <= kSlabPayloadBytes) {
            if (!payload.Empty()) {
                std::memcpy(slot->inline_data.data(), payload.Data(), payload.Size());
            }
        } else {
            // 超过 4 KiB 常规槽位上限的超大帧走受控回退缓冲
            try {
                slot->overflow_data.assign(payload.Data(), payload.Data() + payload.Size());
            } catch (...) {
                slot->overflow_data.clear();
                slot->payload_size = 0U;
                ReturnFrameToFreeList(slot);
                return nullptr;
            }
        }

        slot->ref_count.store(initial_refs, std::memory_order_release);
        return slot;
    }

    void ReleaseFrame(FrameSlot* slot) noexcept {
        if (slot == nullptr) {
            return;
        }
        if (slot->ref_count.fetch_sub(1U, std::memory_order_acq_rel) == 1U) {
            if (!slot->overflow_data.empty()) {
                slot->overflow_data.clear();
                slot->overflow_data.shrink_to_fit();
            }
            slot->payload_size = 0U;
            ReturnFrameToFreeList(slot);
        }
    }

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
        axon::osal::LockGuard<axon::osal::Mutex> guard(frame_mutex);
        slot->next_free = frame_free_head;
        frame_free_head = slot->pool_index;
    }

    std::atomic<std::uint64_t> rx_frames{0U};
    std::atomic<std::uint64_t> rx_bytes{0U};

    axon::osal::Mutex frame_mutex{};
    std::uint32_t frame_free_head{kInvalidPoolIndex};
    std::array<FrameSlot, kFramePoolCapacity> frame_slots{};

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
        bool expected = false;
        if (!running_.compare_exchange_strong(expected, true, std::memory_order_acq_rel)) {
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kAlreadyExists));
        }

        {
            axon::osal::WriteLockGuard guard(route_lock_);
            if (async_pools_ == nullptr) {
                try {
                    async_pools_ = std::make_shared<AsyncPools>();
                } catch (const std::bad_alloc&) {
                    running_.store(false, std::memory_order_release);
                    return axon::core::Result<void>::Err(
                        MakeCommError(axon::core::StatusCode::kBufferTooSmall));
                } catch (...) {
                    running_.store(false, std::memory_order_release);
                    return axon::core::Result<void>::Err(
                        MakeCommError(axon::core::StatusCode::kInternalError));
                }
            }
            async_pools_->ResetForStart();
        }

        NotifyState(EndpointState::kReady);
        return axon::core::Result<void>::Ok();
    }

    /**
     * @brief 幂等停止传输后端，清空路由表并同步等待所有在途回调排空（闭嘴原则）。
     *
     * @note 先在写锁内将全部槽位标为失活并移出路由表，释放写锁后再逐一 `WaitSlotDrain`，
     *       避免与回调内可能发生的 `Publish()` / `Subscribe()` 形成锁环。
     */
    void Stop() noexcept override {
        if (!running_.exchange(false, std::memory_order_acq_rel)) {
            return;
        }

        std::vector<std::shared_ptr<SubscriptionSlot>> all_slots{};
        std::shared_ptr<AsyncPools> pools_ref{};
        {
            axon::osal::WriteLockGuard guard(route_lock_);
            for (auto& kv : token_index_) {
                kv.second->active.store(false, std::memory_order_release);
                all_slots.push_back(std::move(kv.second));
            }
            token_index_.clear();
            topic_routes_.clear();
            pools_ref = async_pools_;
        }

        if (pools_ref != nullptr) {
            pools_ref->BeginStop();
        }

        // 释放路由锁后逐一等待所有在途回调与已入队异步派发任务彻底排空，满足闭嘴原则与零 UAF
        for (const auto& slot : all_slots) {
            WaitSlotDrain(*slot);
        }
        if (pools_ref != nullptr) {
            pools_ref->WaitDrain(loop_);
        }
        NotifyState(EndpointState::kStopped);
    }

    /// @brief 查询当前是否处于运行状态。
    [[nodiscard]] bool IsRunning() const noexcept override {
        return running_.load(std::memory_order_acquire);
    }

    /// @brief 注册链路状态变更回调（释放内部锁后触发）。
    void SetStateListener(TransportStateCallback listener) noexcept override {
        axon::osal::LockGuard<axon::osal::Mutex> guard(state_listener_mutex_);
        state_listener_ = std::move(listener);
    }

    /**
     * @brief 向指定主题广播一帧数据（稳态热路径零堆分配）。
     *
     * @param topic 目标主题名，不能为空。
     * @param header 通信帧头元数据。
     * @param payload 只读载荷视图，长度不得超过 `kMaxFramePayloadSize`。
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
        if (topic.empty() || payload.Size() > kMaxFramePayloadSize) {
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kInvalidArgument));
        }

        tx_frames_.fetch_add(1U, std::memory_order_relaxed);
        tx_bytes_.fetch_add(payload.Size(), std::memory_order_relaxed);

        // 第一阶段：按 64 位哈希无分配查表，并使用栈上 StaticVector 快照目标槽位
        const std::uint64_t topic_hash = ComputeEndpointHash(topic);
        axon::core::StaticVector<std::shared_ptr<SubscriptionSlot>, kMaxInlineMatchedSlots>
            inline_slots{};
        std::vector<std::shared_ptr<SubscriptionSlot>> overflow_slots{};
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
                if (!inline_slots.Full()) {
                    (void)inline_slots.PushBack(slot);
                } else {
                    try {
                        overflow_slots.push_back(slot);
                    } catch (...) {
                        dropped_frames_.fetch_add(1U, std::memory_order_relaxed);
                        return axon::core::Result<void>::Err(
                            MakeCommError(axon::core::StatusCode::kBufferTooSmall));
                    }
                }
            }
        }

        if (inline_slots.Empty() && overflow_slots.empty()) {
            return axon::core::Result<void>::Ok();
        }

        // 第二阶段：若存在异步订阅者，从预分配 FrameSlabPool 申请唯一帧槽位供所有异步订阅者共享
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
        auto dispatch_one = [this, &pools_ref, &header, payload, shared_frame, pool_available,
                             loop_available](const std::shared_ptr<SubscriptionSlot>& slot) noexcept {
            const bool use_pool =
                (slot->dispatch_mode == DispatchMode::kThreadPool && pool_available);
            const bool use_loop =
                (slot->dispatch_mode != DispatchMode::kInline && !use_pool && loop_available);

            if (!use_pool && !use_loop) {
                InvokeSlot(slot, header, payload, pools_ref->rx_frames, pools_ref->rx_bytes);
                return;
            }

            DispatchNode* node = pools_ref->AcquireNode(slot, shared_frame);
            if (node == nullptr) {
                dropped_frames_.fetch_add(1U, std::memory_order_relaxed);
                pools_ref->ReleaseFrame(shared_frame);
                return;
            }

            // 单指针捕获（8B），编译期保证落入 std::function SBO，绝不触发堆分配
            auto task = [node]() noexcept { node->Execute(); };
            static_assert(sizeof(task) <= sizeof(void*) * 2U,
                          "Async dispatch lambda must fit inside std::function SBO");

            const auto res = use_pool ? pool_->Submit(std::move(task))
                                      : loop_->Post(std::move(task));
            if (!res.HasValue()) {
                dropped_frames_.fetch_add(1U, std::memory_order_relaxed);
                pools_ref->CancelAcquiredNode(node);
                pools_ref->ReleaseFrame(shared_frame);
            }
        };

        for (std::size_t i = 0U; i < inline_slots.Size(); ++i) {
            dispatch_one(inline_slots[i]);
        }
        for (const auto& slot : overflow_slots) {
            dispatch_one(slot);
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
            slot->topic_hash = topic_hash;
            slot->topic = std::string(topic);
            slot->handler = std::move(handler);
            slot->dispatch_mode = dispatch_mode;

            axon::osal::WriteLockGuard guard(route_lock_);
            if (!running_.load(std::memory_order_acquire)) {
                return axon::core::Result<SubscriptionToken>::Err(
                    MakeCommError(axon::core::StatusCode::kUnavailable));
            }
            topic_routes_[topic_hash].push_back(slot);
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

    /// @brief 在释放锁后安全通知外部链路状态监听器。
    void NotifyState(EndpointState state) noexcept {
        TransportStateCallback cb{};
        {
            axon::osal::LockGuard<axon::osal::Mutex> guard(state_listener_mutex_);
            cb = state_listener_;
        }
        if (cb) {
            try {
                cb(state);
            } catch (...) {
                // 隔离状态监听器异常
            }
        }
    }

    // 非拥有调度器指针，生命周期由上层 CommRuntime 托管
    axon::io::EventLoop* loop_{nullptr};
    axon::io::ThreadPool* pool_{nullptr};
    TransportMode mode_{TransportMode::kGeneral};
    std::atomic<bool> running_{false};
    std::atomic<SubscriptionToken> next_token_{1U};
    axon::osal::Mutex state_listener_mutex_{};
    TransportStateCallback state_listener_{};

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
