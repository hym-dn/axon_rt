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

thread_local SubscriptionToken g_active_callback_token = kInvalidToken;

struct SubscriptionSlot {
    SubscriptionToken token{kInvalidToken};
    std::string topic{};
    FrameHandler handler{};
    DispatchMode dispatch_mode{DispatchMode::kEventLoop};
    std::atomic<bool> active{true};
    axon::osal::Mutex inflight_mutex{};
    axon::osal::ConditionVariable inflight_cv{};
    std::size_t inflight_count{0U};
};

void InvokeSlot(const std::shared_ptr<SubscriptionSlot>& slot,
                const FrameHeader& header,
                axon::core::ConstByteSpan payload,
                std::atomic<std::uint64_t>& rx_frames,
                std::atomic<std::uint64_t>& rx_bytes) noexcept {
    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(slot->inflight_mutex);
        if (!slot->active.load(std::memory_order_acquire)) {
            return;
        }
        ++slot->inflight_count;
    }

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
        // 隔离用户回调中的意外异常，防止破坏调度线程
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

class InProcTransport final : public ITransport {
public:
    explicit InProcTransport(const TransportCreateContext& ctx) noexcept
        : loop_(ctx.loop),
          pool_(ctx.pool),
          mode_(ctx.config != nullptr ? ctx.config->transport_mode : TransportMode::kGeneral) {}

    ~InProcTransport() noexcept override { Stop(); }

    [[nodiscard]] TransportKind Kind() const noexcept override { return TransportKind::kInProc; }

    [[nodiscard]] TransportMode Mode() const noexcept override { return mode_; }

    [[nodiscard]] axon::core::Result<void> Start() noexcept override {
        bool expected = false;
        if (!running_.compare_exchange_strong(expected, true, std::memory_order_acq_rel)) {
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kAlreadyExists));
        }
        return axon::core::Result<void>::Ok();
    }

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
    }

    [[nodiscard]] bool IsRunning() const noexcept override {
        return running_.load(std::memory_order_acquire);
    }

    [[nodiscard]] axon::core::Result<void> Publish(
        std::string_view topic,
        const FrameHeader& header,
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

        // 所有异步订阅者共享同一份载荷只读副本，避免多订阅者重复拷贝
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

        // 已完全释放 route_lock_，安全派发外部回调
        for (const auto& slot : matched_slots) {
            if (slot->dispatch_mode == DispatchMode::kInline) {
                InvokeSlot(slot, header, payload, rx_frames_, rx_bytes_);
                continue;
            }

            auto task = [slot, header, shared_payload, this]() noexcept {
                const axon::core::ConstByteSpan span =
                    shared_payload->empty()
                        ? axon::core::ConstByteSpan{}
                        : axon::core::ConstByteSpan(shared_payload->data(),
                                                    shared_payload->size());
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
                // 未配置异步调度器时安全退化为内联执行
                InvokeSlot(slot, header, payload, rx_frames_, rx_bytes_);
            }
        }

        return axon::core::Result<void>::Ok();
    }

    [[nodiscard]] axon::core::Result<SubscriptionToken> Subscribe(
        std::string_view topic,
        FrameHandler handler,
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

    [[nodiscard]] axon::core::Result<void> Unsubscribe(
        SubscriptionToken token) noexcept override {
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
    static void WaitSlotDrain(SubscriptionSlot& slot) noexcept {
        // 若在自身回调线程内调用 Unsubscribe，仅标记失活不自等，避免自死锁
        if (g_active_callback_token == slot.token) {
            return;
        }
        axon::osal::UniqueLock lock(slot.inflight_mutex);
        slot.inflight_cv.Wait(lock, [&slot]() noexcept { return slot.inflight_count == 0U; });
    }

    axon::io::EventLoop* loop_{nullptr};
    axon::io::ThreadPool* pool_{nullptr};
    TransportMode mode_{TransportMode::kGeneral};
    std::atomic<bool> running_{false};
    std::atomic<SubscriptionToken> next_token_{1U};

    mutable axon::osal::RwLock route_lock_{};
    std::unordered_map<std::string, std::vector<std::shared_ptr<SubscriptionSlot>>> topic_routes_{};
    std::unordered_map<SubscriptionToken, std::shared_ptr<SubscriptionSlot>> token_index_{};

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
