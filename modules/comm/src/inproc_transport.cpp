/**
 * @file inproc_transport.cpp
 * @brief 内置进程内传输后端 `InProcTransport` 实现。
 *
 * 并发与生命周期核心设计：
 * 1. 路由表（`topic_routes_` / `token_index_`）由 `axon::osal::RwLock` 保护，适配读多写少场景；
 * 2. 严禁持锁回调：`Publish()` 仅在读锁内快照匹配的 `SubscriptionSlot`，释放读锁后再派发；
 * 3. 闭嘴原则：`Unsubscribe()` / `Stop()` 在写锁内将槽位标记失活并移出路由表，释放写锁后等待
 *    该槽位在途回调计数 `inflight_count` 归零，确保返回后不再触发任何回调；
 * 4. 嵌套与自退订保护：通过线程局部 `g_active_callback_token` 支持 `kInline` 嵌套回调，并在
 *    回调自身内调用 `Unsubscribe()` 时跳过等待，避免自死锁。
 */

#include <axon/comm/transport.h>

#include <axon/io/event_loop.h>
#include <axon/io/thread_pool.h>
#include <axon/osal/sync.h>

#include <atomic>
#include <cstdint>
#include <memory>
#include <new>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

namespace axon::comm {

namespace {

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
        : loop_(ctx.loop),
          pool_(ctx.pool),
          mode_(ctx.mode) {}

    /// @brief 析构函数，确保所有订阅槽位已失活并排空在途回调。
    ~InProcTransport() noexcept override { Stop(); }

    /// @brief 返回传输后端类型（固定为 `TransportKind::kInProc`）。
    [[nodiscard]] TransportKind Kind() const noexcept override { return TransportKind::kInProc; }

    /// @brief 返回当前传输工作模式（`kGeneral` 或 `kDirect`）。
    [[nodiscard]] TransportMode Mode() const noexcept override { return mode_; }

    /**
     * @brief 启动进程内传输后端，允许收发与订阅操作。
     *
     * @return 首次启动返回 `Result<void>::Ok()`；已运行返回 `kAlreadyExists`。
     */
    [[nodiscard]] axon::core::Result<void> Start() noexcept override {
        bool expected = false;
        if (!running_.compare_exchange_strong(expected, true, std::memory_order_acq_rel)) {
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kAlreadyExists));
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
        {
            axon::osal::WriteLockGuard guard(route_lock_);
            for (auto& kv : token_index_) {
                kv.second->active.store(false, std::memory_order_release);
                all_slots.push_back(std::move(kv.second));
            }
            token_index_.clear();
            topic_routes_.clear();
        }

        // 释放路由锁后逐一等待所有在途回调结束，满足闭嘴原则
        for (const auto& slot : all_slots) {
            WaitSlotDrain(*slot);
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
     * @brief 向指定主题广播一帧数据。
     *
     * @param topic 目标主题名，不能为空。
     * @param header 通信帧头元数据。
     * @param payload 只读载荷视图，长度不得超过 `kMaxFramePayloadSize`。
     * @return 成功返回 `Result<void>::Ok()`；未运行返回 `kUnavailable`，入参非法返回
     *         `kInvalidArgument`，内存不足返回 `kBufferTooSmall`。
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

        // 第一阶段：在共享读锁内快照所有仍活跃的目标槽位，避免在持锁期间派发回调
        std::vector<std::shared_ptr<SubscriptionSlot>> matched_slots{};
        bool has_async_subscriber = false;
        try {
            axon::osal::ReadLockGuard guard(route_lock_);
            const auto it = topic_routes_.find(std::string(topic));
            if (it == topic_routes_.end() || it->second.empty()) {
                return axon::core::Result<void>::Ok();
            }
            matched_slots.reserve(it->second.size());
            for (const auto& slot : it->second) {
                if (slot != nullptr && slot->active.load(std::memory_order_acquire)) {
                    matched_slots.push_back(slot);
                    if (slot->dispatch_mode != DispatchMode::kInline) {
                        has_async_subscriber = true;
                    }
                }
            }
        } catch (const std::bad_alloc&) {
            dropped_frames_.fetch_add(1U, std::memory_order_relaxed);
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kBufferTooSmall));
        } catch (...) {
            dropped_frames_.fetch_add(1U, std::memory_order_relaxed);
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kInternalError));
        }

        if (matched_slots.empty()) {
            return axon::core::Result<void>::Ok();
        }

        // 第二阶段：仅当存在异步订阅者时拷贝一次载荷，所有异步订阅者共享同一份只读副本
        std::shared_ptr<std::vector<std::uint8_t>> shared_payload{};
        if (has_async_subscriber) {
            try {
                shared_payload = std::make_shared<std::vector<std::uint8_t>>(
                    payload.Data(), payload.Data() + payload.Size());
            } catch (const std::bad_alloc&) {
                dropped_frames_.fetch_add(1U, std::memory_order_relaxed);
                return axon::core::Result<void>::Err(
                    MakeCommError(axon::core::StatusCode::kBufferTooSmall));
            } catch (...) {
                dropped_frames_.fetch_add(1U, std::memory_order_relaxed);
                return axon::core::Result<void>::Err(
                    MakeCommError(axon::core::StatusCode::kInternalError));
            }
        }

        // 第三阶段：无锁按各订阅者的 DispatchMode 派发（队列满时丢弃并计入 dropped_frames_）
        for (const auto& slot : matched_slots) {
            if (slot->dispatch_mode == DispatchMode::kInline) {
                InvokeSlot(slot, header, payload, rx_frames_, rx_bytes_);
                continue;
            }

            // 注意：this 在 CommRuntime 反序停机中由“先停 Transport 再排空 Loop/Pool”保证有效
            auto task = [slot, header, shared_payload, this]() noexcept {
                const axon::core::ConstByteSpan span =
                    shared_payload->empty()
                        ? axon::core::ConstByteSpan{}
                        : axon::core::ConstByteSpan(shared_payload->data(), shared_payload->size());
                InvokeSlot(slot, header, span, rx_frames_, rx_bytes_);
            };

            if (slot->dispatch_mode == DispatchMode::kThreadPool && pool_ != nullptr &&
                pool_->IsRunning()) {
                auto submit_res = pool_->Submit(std::move(task));
                if (!submit_res.HasValue()) {
                    dropped_frames_.fetch_add(1U, std::memory_order_relaxed);
                }
            } else if (loop_ != nullptr && loop_->IsRunning()) {
                auto post_res = loop_->Post(std::move(task));
                if (!post_res.HasValue()) {
                    dropped_frames_.fetch_add(1U, std::memory_order_relaxed);
                }
            } else {
                // 未配置或未启动异步调度器时，安全退化为调用线程内联执行
                InvokeSlot(slot, header, payload, rx_frames_, rx_bytes_);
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
        try {
            auto slot = std::make_shared<SubscriptionSlot>();
            slot->token = token;
            slot->topic = std::string(topic);
            slot->handler = std::move(handler);
            slot->dispatch_mode = dispatch_mode;

            axon::osal::WriteLockGuard guard(route_lock_);
            topic_routes_[slot->topic].push_back(slot);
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

            const auto route_it = topic_routes_.find(target_slot->topic);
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
        m.rx_frames = rx_frames_.load(std::memory_order_relaxed);
        m.tx_bytes = tx_bytes_.load(std::memory_order_relaxed);
        m.rx_bytes = rx_bytes_.load(std::memory_order_relaxed);
        m.dropped_frames = dropped_frames_.load(std::memory_order_relaxed);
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

    // 双索引路由表：topic_routes_ 用于发布扇出，token_index_ 用于按句柄 O(1) 退订
    mutable axon::osal::RwLock route_lock_{};
    std::unordered_map<std::string, std::vector<std::shared_ptr<SubscriptionSlot>>> topic_routes_{};
    std::unordered_map<SubscriptionToken, std::shared_ptr<SubscriptionSlot>> token_index_{};

    // 传输层无锁统计计数器（relaxed 语义，仅用于观测快照）
    std::atomic<std::uint64_t> tx_frames_{0U};
    std::atomic<std::uint64_t> rx_frames_{0U};
    std::atomic<std::uint64_t> tx_bytes_{0U};
    std::atomic<std::uint64_t> rx_bytes_{0U};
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
