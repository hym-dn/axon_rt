/**
 * @file shm_transport.cpp
 * @brief 内置跨进程共享内存零拷贝传输后端 `ShmTransport` 实现。
 *
 * 内存与并发核心设计：
 * 1. 基于 `axon::osal::SharedMemory` 映射单段连续 64 字节对齐内存：
 *    [ShmControlBlock (128B)] + [Slot[0] .. Slot[slot_count - 1]]；
 * 2. 多进程首次打开通过 `init_state` 原子 CAS（0 -> 1 -> 2）安全选举唯一初始化者；
 * 3. 两阶段零拷贝发送：`LoanSendBuffer()` 通过 `write_seq.fetch_add(1)` 申请单调票据并直接
 *    返回指向目标共享内存槽位载荷区的 `LoanedBuffer`；`CommitSendBuffer()` 写入规范小端
 *    `FrameHeader`（含 CRC32）并以 Seqlock 偶数序号 `2*s + 2`（release）发布；
 *    若调用方未提交即析构 `LoanedBuffer`，析构回调自动写入空 `kHeartbeat` 墓碑帧以防读端阻塞；
 * 4. 读端后台线程使用预分配接收缓冲零堆轮询，按 `FrameHeader::endpoint_hash` 匹配本地订阅者，
 *    采用与 `InProcTransport` 一致的无持锁派发与 `WaitSlotDrain` 闭嘴原则。
 */

#include <axon/comm/transport.h>

#include <axon/core/bits.h>
#include <axon/io/event_loop.h>
#include <axon/io/thread_pool.h>
#include <axon/osal/clock.h>
#include <axon/osal/shared_memory.h>
#include <axon/osal/sync.h>
#include <axon/osal/thread.h>

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <new>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

namespace axon::comm {

namespace {

constexpr std::uint32_t kShmMagic = 0x4158534DU;  // "AXSM"
constexpr std::uint32_t kShmVersion = 1U;
constexpr std::size_t kCacheLineBytes = axon::core::kCacheLineSize;

/// @brief 共享内存控制块（固定 128 字节，64 字节缓存行对齐）。
struct alignas(kCacheLineBytes) ShmControlBlock {
    std::atomic<std::uint64_t> init_state;  ///< 0=未初始化, 1=初始化中, 2=就绪
    std::uint32_t magic;
    std::uint32_t version;
    std::uint32_t slot_count;
    std::uint32_t slot_stride;
    std::uint32_t max_payload_bytes;
    std::uint32_t reserved;
    std::uint8_t pad0[32];
    // 独立缓存行放置高频写序号与心跳，避免与只读元数据伪共享
    std::atomic<std::uint64_t> write_seq;
    std::atomic<std::uint64_t> writer_heartbeat_ns;
    std::uint8_t pad1[48];
};
static_assert(sizeof(ShmControlBlock) == 128U, "ShmControlBlock must be 128 bytes");

/// @brief 单个环形槽位头部（固定 64 字节，紧随其后为 `max_payload_bytes` 载荷区）。
struct alignas(kCacheLineBytes) ShmSlotHeader {
    std::atomic<std::uint64_t> seq;               ///< 奇数=写入中，偶数=已提交可读（Seqlock）
    std::uint8_t header_bytes[kFrameHeaderSize];  ///< 规范小端编码的 40B FrameHeader + CRC32
    std::uint8_t pad[16];
};
static_assert(sizeof(ShmSlotHeader) == 64U, "ShmSlotHeader must be 64 bytes");

/// @brief 共享内存映射句柄与元数据封装（由 `ShmTransport` 与在途 `LoanedBuffer` 共同持有）。
struct ShmRegion {
    axon::osal::SharedMemory shm{};
    ShmControlBlock* ctrl{nullptr};
    std::uint8_t* slots_base{nullptr};
    std::uint32_t slot_count{0U};
    std::uint32_t slot_stride{0U};
    std::uint32_t max_payload_bytes{0U};

    [[nodiscard]] ShmSlotHeader* SlotAt(std::uint64_t ticket) noexcept {
        const std::uint64_t idx = ticket & static_cast<std::uint64_t>(slot_count - 1U);
        std::uint8_t* ptr = slots_base + static_cast<std::size_t>(idx) * slot_stride;
        // slot_stride 经 AlignUp64 保证 64 字节对齐，满足 ShmSlotHeader 对齐要求
        return reinterpret_cast<ShmSlotHeader*>(ptr);
    }

    [[nodiscard]] std::uint8_t* PayloadAt(ShmSlotHeader* slot) noexcept {
        return reinterpret_cast<std::uint8_t*>(slot) + sizeof(ShmSlotHeader);
    }
};

thread_local SubscriptionToken g_shm_active_callback_token = kInvalidToken;

struct ShmSubscriptionSlot {
    SubscriptionToken token{kInvalidToken};
    std::uint64_t endpoint_hash{0U};
    FrameHandler handler{};
    DispatchMode dispatch_mode{DispatchMode::kEventLoop};
    std::atomic<bool> active{true};
    axon::osal::Mutex inflight_mutex{};
    axon::osal::ConditionVariable inflight_cv{};
    std::size_t inflight_count{0U};
};

void InvokeShmSlot(const std::shared_ptr<ShmSubscriptionSlot>& slot, const FrameHeader& header,
                   axon::core::ConstByteSpan payload, std::atomic<std::uint64_t>& rx_frames,
                   std::atomic<std::uint64_t>& rx_bytes) noexcept {
    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(slot->inflight_mutex);
        if (!slot->active.load(std::memory_order_acquire)) {
            return;
        }
        ++slot->inflight_count;
    }

    const SubscriptionToken prev_token = g_shm_active_callback_token;
    g_shm_active_callback_token = slot->token;

    rx_frames.fetch_add(1U, std::memory_order_relaxed);
    rx_bytes.fetch_add(payload.Size(), std::memory_order_relaxed);

    try {
        FrameView view{};
        view.header = header;
        view.payload = payload;
        slot->handler(view);
    } catch (...) {
        // 隔离用户回调异常
    }

    g_shm_active_callback_token = prev_token;

    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(slot->inflight_mutex);
        --slot->inflight_count;
        if (slot->inflight_count == 0U) {
            slot->inflight_cv.NotifyAll();
        }
    }
}

void CommitTombstone(const std::shared_ptr<ShmRegion>& region, std::uint64_t ticket) noexcept {
    if (region == nullptr || region->ctrl == nullptr) {
        return;
    }
    ShmSlotHeader* slot = region->SlotAt(ticket);
    FrameHeader hb{};
    hb.magic = kFrameMagic;
    hb.version = kFrameVersion;
    hb.type = FrameType::kHeartbeat;
    hb.flags = kFrameFlagNone;
    hb.endpoint_hash = 0U;
    hb.correlation_id = ticket;
    hb.timestamp_ns = axon::osal::MonotonicNowNs();
    hb.payload_size = 0U;
    (void)EncodeFrameHeader(hb, axon::core::ByteSpan(slot->header_bytes, kFrameHeaderSize));
    slot->seq.store(2U * ticket + 2U, std::memory_order_release);
}

/**
 * @brief 基于 `axon::osal::SharedMemory` 的跨进程无锁零拷贝传输后端。
 */
class ShmTransport final : public ITransport {
public:
    /// @brief 构造共享内存传输后端（不立即打开共享内存段，延迟至 `Start()`）。
    explicit ShmTransport(const TransportCreateContext& ctx) noexcept
        : loop_(ctx.loop),
          pool_(ctx.pool),
          mode_(ctx.mode),
          shm_cfg_(ctx.shm_config != nullptr
                       ? *ctx.shm_config
                       : (ctx.config != nullptr ? ctx.config->shm : ShmTransportConfig{})) {}

    /// @brief 析构函数，确保后台轮询线程汇合、在途回调排空并安全解除映射。
    ~ShmTransport() noexcept override { Stop(); }

    /// @brief 返回传输后端类型（固定为 `TransportKind::kShm`）。
    [[nodiscard]] TransportKind Kind() const noexcept override { return TransportKind::kShm; }

    /// @brief 返回当前传输工作模式。
    [[nodiscard]] TransportMode Mode() const noexcept override { return mode_; }

    /**
     * @brief 打开/初始化共享内存环形队列并启动后台自适应轮询线程。
     *
     * @return 成功返回 `Result<void>::Ok()`；配置非法返回 `kInvalidArgument`，已运行返回
     * `kAlreadyExists`。
     */
    [[nodiscard]] axon::core::Result<void> Start() noexcept override {
        if (shm_cfg_.channel_name.empty() || shm_cfg_.slot_count < 2U ||
            !axon::core::IsPowerOfTwo(shm_cfg_.slot_count) ||
            shm_cfg_.max_payload_bytes == 0U || shm_cfg_.max_payload_bytes > kMaxFramePayloadSize) {
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kInvalidArgument));
        }

        bool expected = false;
        if (!running_.compare_exchange_strong(expected, true, std::memory_order_acq_rel)) {
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kAlreadyExists));
        }

        auto stride_res = axon::core::CheckedAlignUp(
            sizeof(ShmSlotHeader) + static_cast<std::size_t>(shm_cfg_.max_payload_bytes),
            kCacheLineBytes);
        if (!stride_res.HasValue()) {
            running_.store(false, std::memory_order_release);
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kInvalidArgument));
        }
        const std::size_t slot_stride = stride_res.Value();
        const std::size_t total_bytes =
            sizeof(ShmControlBlock) + static_cast<std::size_t>(shm_cfg_.slot_count) * slot_stride;

        auto open_res = axon::osal::SharedMemory::Open(shm_cfg_.channel_name, total_bytes,
                                                       axon::osal::ShmOpenMode::kCreateOrOpen);
        if (!open_res.HasValue()) {
            running_.store(false, std::memory_order_release);
            return axon::core::Result<void>::Err(open_res.Error());
        }

        std::shared_ptr<ShmRegion> region{};
        try {
            region = std::make_shared<ShmRegion>();
        } catch (const std::bad_alloc&) {
            running_.store(false, std::memory_order_release);
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kBufferTooSmall));
        }

        region->shm = std::move(open_res.Value());
        std::uint8_t* base = region->shm.View().Data();
        // OS 页对齐映射基址满足 64 字节 ShmControlBlock 对齐要求
        region->ctrl = reinterpret_cast<ShmControlBlock*>(base);
        region->slots_base = base + sizeof(ShmControlBlock);
        region->slot_count = shm_cfg_.slot_count;
        region->slot_stride = static_cast<std::uint32_t>(slot_stride);
        region->max_payload_bytes = shm_cfg_.max_payload_bytes;

        // 多进程安全选举唯一初始化者（0 -> 1 -> 2）
        std::uint64_t expected_init = 0U;
        if (region->ctrl->init_state.compare_exchange_strong(expected_init, 1U,
                                                             std::memory_order_acq_rel)) {
            region->ctrl->magic = kShmMagic;
            region->ctrl->version = kShmVersion;
            region->ctrl->slot_count = shm_cfg_.slot_count;
            region->ctrl->slot_stride = static_cast<std::uint32_t>(slot_stride);
            region->ctrl->max_payload_bytes = shm_cfg_.max_payload_bytes;
            region->ctrl->reserved = 0U;
            region->ctrl->write_seq.store(0U, std::memory_order_relaxed);
            region->ctrl->writer_heartbeat_ns.store(axon::osal::MonotonicNowNs(),
                                                    std::memory_order_relaxed);
            for (std::uint32_t i = 0U; i < shm_cfg_.slot_count; ++i) {
                region->SlotAt(i)->seq.store(0U, std::memory_order_relaxed);
            }
            region->ctrl->init_state.store(2U, std::memory_order_release);
        } else {
            // 等待初始化者完成（最多 2 秒），防止损坏段导致永久卡死
            const std::uint64_t deadline_ns = axon::osal::MonotonicNowNs() + 2'000'000'000ULL;
            while (region->ctrl->init_state.load(std::memory_order_acquire) != 2U) {
                if (axon::osal::MonotonicNowNs() >= deadline_ns) {
                    running_.store(false, std::memory_order_release);
                    return axon::core::Result<void>::Err(
                        MakeCommError(axon::core::StatusCode::kTimeout));
                }
                axon::osal::SleepFor(axon::osal::Microseconds(100));
            }
            if (region->ctrl->magic != kShmMagic || region->ctrl->version != kShmVersion ||
                region->ctrl->slot_count != shm_cfg_.slot_count ||
                region->ctrl->max_payload_bytes != shm_cfg_.max_payload_bytes) {
                running_.store(false, std::memory_order_release);
                return axon::core::Result<void>::Err(
                    MakeCommError(axon::core::StatusCode::kInvalidArgument));
            }
        }

        region_ = std::move(region);
        // 在启动后台线程前同步捕获起始读序号，避免 Start() 返回后立即可见的发布帧被跳过
        initial_read_seq_ = region_->ctrl->write_seq.load(std::memory_order_acquire);

        axon::osal::ThreadConfig th_cfg{};
        th_cfg.name = "axon_shm_rx";
        auto th_res = rx_thread_.Start(th_cfg, [this]() noexcept { PollLoop(); });
        if (!th_res.HasValue()) {
            region_.reset();
            running_.store(false, std::memory_order_release);
            return axon::core::Result<void>::Err(th_res.Error());
        }

        NotifyState(EndpointState::kReady);
        return axon::core::Result<void>::Ok();
    }

    /**
     * @brief 幂等停止后端：停后台轮询线程 → 清空路由并排空在途回调 → 可选 unlink 共享内存。
     */
    void Stop() noexcept override {
        if (!running_.exchange(false, std::memory_order_acq_rel)) {
            return;
        }

        if (rx_thread_.Joinable()) {
            (void)rx_thread_.Join();
        }

        std::vector<std::shared_ptr<ShmSubscriptionSlot>> all_slots{};
        {
            axon::osal::WriteLockGuard guard(route_lock_);
            for (auto& kv : token_index_) {
                kv.second->active.store(false, std::memory_order_release);
                all_slots.push_back(std::move(kv.second));
            }
            token_index_.clear();
            hash_routes_.clear();
        }

        for (const auto& slot : all_slots) {
            WaitSlotDrain(*slot);
        }

        region_.reset();
        if (shm_cfg_.unlink_on_stop && !shm_cfg_.channel_name.empty()) {
            (void)axon::osal::SharedMemory::Unlink(shm_cfg_.channel_name);
        }
        NotifyState(EndpointState::kStopped);
    }

    /// @brief 查询后端是否正在运行。
    [[nodiscard]] bool IsRunning() const noexcept override {
        return running_.load(std::memory_order_acquire);
    }

    /// @brief 注册链路状态变更监听器。
    void SetStateListener(TransportStateCallback listener) noexcept override {
        axon::osal::LockGuard<axon::osal::Mutex> guard(state_listener_mutex_);
        state_listener_ = std::move(listener);
    }

    /**
     * @brief 两阶段零拷贝第一阶段：从共享内存环形队列直接借用目标槽位载荷区。
     *
     * @param payload_size 期望写入的载荷字节数（不得超过 `max_payload_bytes`）。
     * @return 成功返回直接指向共享内存槽位的 `LoanedBuffer`。
     */
    [[nodiscard]] axon::core::Result<LoanedBuffer> LoanSendBuffer(
        std::size_t payload_size) noexcept override {
        if (!running_.load(std::memory_order_acquire) || region_ == nullptr) {
            return axon::core::Result<LoanedBuffer>::Err(
                MakeCommError(axon::core::StatusCode::kUnavailable));
        }
        if (payload_size > region_->max_payload_bytes) {
            return axon::core::Result<LoanedBuffer>::Err(
                MakeCommError(axon::core::StatusCode::kBufferTooSmall));
        }

        auto region_ref = region_;
        const std::uint64_t ticket =
            region_ref->ctrl->write_seq.fetch_add(1U, std::memory_order_acq_rel);
        ShmSlotHeader* slot = region_ref->SlotAt(ticket);
        slot->seq.store(2U * ticket + 1U, std::memory_order_release);

        std::uint8_t* payload_ptr = region_ref->PayloadAt(slot);
        axon::core::ByteSpan span = payload_size == 0U
                                        ? axon::core::ByteSpan{}
                                        : axon::core::ByteSpan(payload_ptr, payload_size);

        auto on_abort = [region_ref](std::uint64_t aborted_ticket) noexcept {
            CommitTombstone(region_ref, aborted_ticket);
        };

        LoanedBuffer loaned(span, ticket, region_ref, std::move(on_abort));
        if (payload_size == 0U) {
            loaned.MarkValidZeroLength();
        }
        return axon::core::Result<LoanedBuffer>::Ok(std::move(loaned));
    }

    /**
     * @brief 两阶段零拷贝第二阶段：编码帧头并以 Seqlock release 语义原子提交共享内存槽位。
     */
    [[nodiscard]] axon::core::Result<void> CommitSendBuffer(
        std::string_view topic, const FrameHeader& header,
        LoanedBuffer&& buffer) noexcept override {
        if (!running_.load(std::memory_order_acquire) || region_ == nullptr) {
            buffer.Abort();
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kUnavailable));
        }
        if (topic.empty() || !buffer.Valid() || buffer.Size() > region_->max_payload_bytes) {
            buffer.Abort();
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kInvalidArgument));
        }

        const std::uint64_t ticket = buffer.SlotToken();
        ShmSlotHeader* slot = region_->SlotAt(ticket);

        FrameHeader wire_header = header;
        if (wire_header.endpoint_hash == 0U) {
            wire_header.endpoint_hash = ComputeEndpointHash(topic);
        }
        wire_header.payload_size = static_cast<std::uint32_t>(buffer.Size());

        auto enc_res = EncodeFrameHeader(
            wire_header, axon::core::ByteSpan(slot->header_bytes, kFrameHeaderSize));
        if (!enc_res.HasValue()) {
            buffer.Abort();
            return enc_res;
        }

        // 原子发布偶数序号使所有跨进程读端立即可见
        slot->seq.store(2U * ticket + 2U, std::memory_order_release);
        region_->ctrl->writer_heartbeat_ns.store(axon::osal::MonotonicNowNs(),
                                                 std::memory_order_relaxed);

        const std::size_t bytes = buffer.Size();
        buffer.MarkCommitted();

        tx_frames_.fetch_add(1U, std::memory_order_relaxed);
        tx_bytes_.fetch_add(bytes, std::memory_order_relaxed);
        return axon::core::Result<void>::Ok();
    }

    /**
     * @brief 向指定主题发布一帧数据（内部复用 `LoanSendBuffer` + `CommitSendBuffer`）。
     */
    [[nodiscard]] axon::core::Result<void> Publish(
        std::string_view topic, const FrameHeader& header,
        axon::core::ConstByteSpan payload) noexcept override {
        if (topic.empty()) {
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kInvalidArgument));
        }
        auto loan_res = LoanSendBuffer(payload.Size());
        if (!loan_res.HasValue()) {
            return axon::core::Result<void>::Err(loan_res.Error());
        }
        LoanedBuffer loaned = std::move(loan_res.Value());
        if (!payload.Empty()) {
            std::memcpy(loaned.PayloadSpan().Data(), payload.Data(), payload.Size());
        }
        return CommitSendBuffer(topic, header, std::move(loaned));
    }

    /**
     * @brief 订阅指定主题，按主题 64 位 FNV-1a 哈希注册到本地路由表。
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
        const std::uint64_t hash = ComputeEndpointHash(topic);
        try {
            auto slot = std::make_shared<ShmSubscriptionSlot>();
            slot->token = token;
            slot->endpoint_hash = hash;
            slot->handler = std::move(handler);
            slot->dispatch_mode = dispatch_mode;

            axon::osal::WriteLockGuard guard(route_lock_);
            hash_routes_[hash].push_back(slot);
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
     * @brief 按句柄退订并同步等待在途回调排空（闭嘴原则）。
     */
    [[nodiscard]] axon::core::Result<void> Unsubscribe(SubscriptionToken token) noexcept override {
        if (token == kInvalidToken) {
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kInvalidArgument));
        }

        std::shared_ptr<ShmSubscriptionSlot> target{};
        {
            axon::osal::WriteLockGuard guard(route_lock_);
            const auto it = token_index_.find(token);
            if (it == token_index_.end()) {
                return axon::core::Result<void>::Err(
                    MakeCommError(axon::core::StatusCode::kNotFound));
            }
            target = std::move(it->second);
            token_index_.erase(it);
            target->active.store(false, std::memory_order_release);

            const auto route_it = hash_routes_.find(target->endpoint_hash);
            if (route_it != hash_routes_.end()) {
                auto& vec = route_it->second;
                for (auto vec_it = vec.begin(); vec_it != vec.end(); ++vec_it) {
                    if ((*vec_it)->token == token) {
                        vec.erase(vec_it);
                        break;
                    }
                }
                if (vec.empty()) {
                    hash_routes_.erase(route_it);
                }
            }
        }

        WaitSlotDrain(*target);
        return axon::core::Result<void>::Ok();
    }

    /// @brief 采样共享内存传输层统计指标快照。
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
    /// @brief 后台自适应退避轮询循环：提取已提交帧并按 `endpoint_hash` 无锁派发。
    void PollLoop() noexcept {
        auto region = region_;
        if (region == nullptr || region->ctrl == nullptr) {
            return;
        }

        // 从 Start() 同步捕获的序号开始消费，确保 Start() 返回后立即可见的帧不丢失
        std::uint64_t next_seq = initial_read_seq_;
        std::vector<std::uint8_t> scratch{};
        try {
            scratch.resize(region->max_payload_bytes);
        } catch (...) {
            NotifyState(EndpointState::kDegraded);
            return;
        }

        std::uint32_t idle_spins = 0U;
        while (running_.load(std::memory_order_acquire)) {
            const std::uint64_t latest = region->ctrl->write_seq.load(std::memory_order_acquire);

            if (latest <= next_seq) {
                if (idle_spins < shm_cfg_.spin_iterations) {
                    ++idle_spins;
                    std::this_thread::yield();
                } else {
                    axon::osal::SleepFor(axon::osal::Microseconds(shm_cfg_.poll_sleep_us));
                }
                continue;
            }

            idle_spins = 0U;

            // 检测慢读者被套圈：快进至最新安全窗口并记录丢帧
            if (latest > next_seq + static_cast<std::uint64_t>(region->slot_count)) {
                const std::uint64_t target =
                    latest - static_cast<std::uint64_t>(region->slot_count);
                dropped_frames_.fetch_add(target - next_seq, std::memory_order_relaxed);
                next_seq = target;
            }

            ShmSlotHeader* slot = region->SlotAt(next_seq);
            const std::uint64_t expected_done = 2U * next_seq + 2U;
            const std::uint64_t seq1 = slot->seq.load(std::memory_order_acquire);

            if (seq1 < expected_done) {
                // 写端正在填充当前槽位，短暂让出等待提交
                std::this_thread::yield();
                continue;
            }
            if (seq1 > expected_done) {
                // 槽位已被更新一轮写覆盖，跳过并记丢帧
                dropped_frames_.fetch_add(1U, std::memory_order_relaxed);
                ++next_seq;
                continue;
            }

            std::uint8_t hdr_copy[kFrameHeaderSize]{};
            std::memcpy(hdr_copy, slot->header_bytes, kFrameHeaderSize);

            FrameHeader header{};
            auto dec_res =
                DecodeFrameHeader(axon::core::ConstByteSpan(hdr_copy, kFrameHeaderSize), header);
            if (!dec_res.HasValue() || header.payload_size > region->max_payload_bytes) {
                // 可能在读取中途被写端覆盖，校验 seq2
                if (slot->seq.load(std::memory_order_acquire) != seq1) {
                    dropped_frames_.fetch_add(1U, std::memory_order_relaxed);
                }
                ++next_seq;
                continue;
            }

            if (header.payload_size > 0U) {
                std::memcpy(scratch.data(), region->PayloadAt(slot), header.payload_size);
            }

            // Seqlock 二次校验：确保拷贝载荷期间槽位未被写端覆写
            const std::uint64_t seq2 = slot->seq.load(std::memory_order_acquire);
            if (seq2 != seq1) {
                dropped_frames_.fetch_add(1U, std::memory_order_relaxed);
                ++next_seq;
                continue;
            }

            ++next_seq;

            if (header.type == FrameType::kHeartbeat) {
                continue;
            }

            DispatchFrame(header, axon::core::ConstByteSpan(scratch.data(), header.payload_size));
        }
    }

    /// @brief 按 `header.endpoint_hash` 快照本地订阅者并无锁派发。
    void DispatchFrame(const FrameHeader& header, axon::core::ConstByteSpan payload) noexcept {
        std::vector<std::shared_ptr<ShmSubscriptionSlot>> matched{};
        bool has_async = false;
        try {
            axon::osal::ReadLockGuard guard(route_lock_);
            const auto it = hash_routes_.find(header.endpoint_hash);
            if (it == hash_routes_.end() || it->second.empty()) {
                return;
            }
            matched.reserve(it->second.size());
            for (const auto& slot : it->second) {
                if (slot != nullptr && slot->active.load(std::memory_order_acquire)) {
                    matched.push_back(slot);
                    if (slot->dispatch_mode != DispatchMode::kInline) {
                        has_async = true;
                    }
                }
            }
        } catch (...) {
            dropped_frames_.fetch_add(1U, std::memory_order_relaxed);
            return;
        }

        if (matched.empty()) {
            return;
        }

        std::shared_ptr<std::vector<std::uint8_t>> shared_payload{};
        if (has_async) {
            try {
                shared_payload = std::make_shared<std::vector<std::uint8_t>>(
                    payload.Data(), payload.Data() + payload.Size());
            } catch (...) {
                dropped_frames_.fetch_add(1U, std::memory_order_relaxed);
                return;
            }
        }

        for (const auto& slot : matched) {
            if (slot->dispatch_mode == DispatchMode::kInline) {
                InvokeShmSlot(slot, header, payload, rx_frames_, rx_bytes_);
                continue;
            }

            auto task = [slot, header, shared_payload, this]() noexcept {
                const axon::core::ConstByteSpan span =
                    shared_payload->empty()
                        ? axon::core::ConstByteSpan{}
                        : axon::core::ConstByteSpan(shared_payload->data(), shared_payload->size());
                InvokeShmSlot(slot, header, span, rx_frames_, rx_bytes_);
            };

            if (slot->dispatch_mode == DispatchMode::kThreadPool && pool_ != nullptr &&
                pool_->IsRunning()) {
                if (!pool_->Submit(std::move(task)).HasValue()) {
                    dropped_frames_.fetch_add(1U, std::memory_order_relaxed);
                }
            } else if (loop_ != nullptr && loop_->IsRunning()) {
                if (!loop_->Post(std::move(task)).HasValue()) {
                    dropped_frames_.fetch_add(1U, std::memory_order_relaxed);
                }
            } else {
                InvokeShmSlot(slot, header, payload, rx_frames_, rx_bytes_);
            }
        }
    }

    static void WaitSlotDrain(ShmSubscriptionSlot& slot) noexcept {
        if (g_shm_active_callback_token == slot.token) {
            return;
        }
        axon::osal::UniqueLock lock(slot.inflight_mutex);
        slot.inflight_cv.Wait(lock, [&slot]() noexcept { return slot.inflight_count == 0U; });
    }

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

    axon::io::EventLoop* loop_{nullptr};
    axon::io::ThreadPool* pool_{nullptr};
    TransportMode mode_{TransportMode::kGeneral};
    ShmTransportConfig shm_cfg_{};
    std::shared_ptr<ShmRegion> region_{};
    std::uint64_t initial_read_seq_{0U};
    axon::osal::Thread rx_thread_{};

    std::atomic<bool> running_{false};
    std::atomic<SubscriptionToken> next_token_{1U};
    axon::osal::Mutex state_listener_mutex_{};
    TransportStateCallback state_listener_{};

    mutable axon::osal::RwLock route_lock_{};
    std::unordered_map<std::uint64_t, std::vector<std::shared_ptr<ShmSubscriptionSlot>>>
        hash_routes_{};
    std::unordered_map<SubscriptionToken, std::shared_ptr<ShmSubscriptionSlot>> token_index_{};

    std::atomic<std::uint64_t> tx_frames_{0U};
    std::atomic<std::uint64_t> rx_frames_{0U};
    std::atomic<std::uint64_t> tx_bytes_{0U};
    std::atomic<std::uint64_t> rx_bytes_{0U};
    std::atomic<std::uint64_t> dropped_frames_{0U};
};

}  // namespace

axon::core::Result<std::unique_ptr<ITransport>> CreateShmTransport(
    const TransportCreateContext& ctx) noexcept {
    try {
        std::unique_ptr<ITransport> ptr = std::make_unique<ShmTransport>(ctx);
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
