/**
 * @file shm_transport.cpp
 * @brief 内置跨进程共享内存零拷贝传输后端 `ShmTransport` 实现（车规级加固版本）。
 *
 * 内存与并发核心设计：
 * 1. 基于 `axon::osal::SharedMemory` 映射单段连续 64 字节对齐内存：
 *    [ShmControlBlock (128B)] + [Slot[0] .. Slot[slot_count - 1]]；
 *    编译期静态断言 `std::atomic<std::uint64_t>::is_always_lock_free`，确保跨进程原子操作硬件无锁；
 * 2. 多进程首次打开通过 `init_state` 原子 CAS（0 -> 1 -> 2）安全选举唯一初始化者；
 * 3. 两阶段零拷贝发送与多写者防倒退保护：
 *    - `LoanSendBuffer()` 通过 `write_seq.fetch_add(1)` 申请单调票据，使用单调递增 CAS 推进
 *      `slot->seq` 至奇数 `2*s + 1`（绝不倒退），并返回指向共享内存载荷区的 `LoanedBuffer`；
 *    - `CommitSendBuffer()` 写入规范小端 `FrameHeader`（含 CRC32）并以 CAS（`2*s+1 -> 2*s+2`）
 *      发布，若已被高速并发写者套圈覆盖则安全拒绝提交，防止序号倒退踩踏；
 *    - 若调用方未提交即析构 `LoanedBuffer`，析构回调自动写入空 `kHeartbeat` 墓碑帧以防读端阻塞；
 * 4. 读端防写进程崩溃队头阻塞（Head-of-Line Protection）：
 *    - 若 `slot->seq < 2*next_seq + 2` 持续超过 `kStalledSlotTimeoutNs`（例如写进程 `SIGKILL`），
 *      读端自动跳过残缺槽位、递增 `dropped_frames_` 并通知 `EndpointState::kDegraded`，绝不永久卡死；
 * 5. 接收派发热路径零堆分配（AUTOSAR C++14 A18-5-5）：
 *    - `DispatchFrame()` 使用栈上 `StaticVector` 快照槽位、启动期预分配 `ShmAsyncPools`（载荷池 +
 *      派发节点池）与 8B 单指针 SBO Lambda，稳态收发全程零动态堆分配。
 */

#include <axon/comm/transport.h>

#include <axon/core/bits.h>
#include <axon/core/static_vector.h>
#include <axon/io/event_loop.h>
#include <axon/io/thread_pool.h>
#include <axon/osal/clock.h>
#include <axon/osal/shared_memory.h>
#include <axon/osal/sync.h>
#include <axon/osal/thread.h>

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <new>
#include <string>
#include <thread>
#include <type_traits>
#include <unordered_map>
#include <utility>
#include <vector>

namespace axon::comm {

namespace {

constexpr std::uint32_t kShmMagic = 0x4158534DU;  // "AXSM"
constexpr std::uint32_t kShmVersion = 1U;
constexpr std::size_t kCacheLineBytes = axon::core::kCacheLineSize;

/// 写端进程异常崩溃（如 SIGKILL）时，读端等待单槽提交的超时上限（50 ms）。
constexpr std::uint64_t kStalledSlotTimeoutNs = 50'000'000ULL;

/// 读端异步派发预分配帧池容量与单槽内联载荷上限（4 KiB，常规帧零堆分配）。
constexpr std::size_t kShmFramePoolCapacity = 256U;
constexpr std::size_t kShmSlabPayloadBytes = 4096U;
constexpr std::size_t kShmDispatchPoolCapacity = 512U;
constexpr std::size_t kShmMaxInlineMatchedSlots = 64U;
constexpr std::uint32_t kShmInvalidPoolIndex = std::numeric_limits<std::uint32_t>::max();

static_assert(std::atomic<std::uint64_t>::is_always_lock_free,
              "Cross-process SHM requires lock-free 64-bit atomics");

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
static_assert(std::is_standard_layout_v<ShmControlBlock>,
              "ShmControlBlock must remain standard-layout for cross-process mapping");

/// @brief 单个环形槽位头部（固定 64 字节，紧随其后为 `max_payload_bytes` 载荷区）。
struct alignas(kCacheLineBytes) ShmSlotHeader {
    std::atomic<std::uint64_t> seq;               ///< 奇数=写入中，偶数=已提交可读（Seqlock）
    std::uint8_t header_bytes[kFrameHeaderSize];  ///< 规范小端编码的 40B FrameHeader + CRC32
    std::uint8_t pad[16];
};
static_assert(sizeof(ShmSlotHeader) == 64U, "ShmSlotHeader must be 64 bytes");
static_assert(std::is_standard_layout_v<ShmSlotHeader>,
              "ShmSlotHeader must remain standard-layout for cross-process mapping");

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
        // slot_stride 经 CheckedAlignUp 保证 64 字节对齐，满足 ShmSlotHeader 对齐要求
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

struct ShmAsyncPools;

/// @brief 读端预分配异步帧缓冲槽位（带侵入式原子引用计数，消除 `DispatchFrame` 堆分配）。
struct ShmFrameSlot {
    FrameHeader header{};
    std::size_t payload_size{0U};
    std::array<std::uint8_t, kShmSlabPayloadBytes> inline_data{};
    std::vector<std::uint8_t> overflow_data{};
    std::atomic<std::uint32_t> ref_count{0U};
    std::uint32_t pool_index{0U};
    std::uint32_t next_free{kShmInvalidPoolIndex};

    [[nodiscard]] axon::core::ConstByteSpan PayloadSpan() const noexcept {
        if (payload_size == 0U) {
            return axon::core::ConstByteSpan{};
        }
        if (payload_size <= kShmSlabPayloadBytes) {
            return axon::core::ConstByteSpan(inline_data.data(), payload_size);
        }
        return axon::core::ConstByteSpan(overflow_data.data(), payload_size);
    }
};

/// @brief 读端预分配异步派发节点（仅捕获 8B 单指针投递至调度器，保证落入 `std::function` SBO）。
struct ShmDispatchNode {
    ShmAsyncPools* pools{nullptr};
    std::shared_ptr<ShmSubscriptionSlot> slot{};
    ShmFrameSlot* frame{nullptr};
    std::atomic<std::uint64_t>* rx_frames{nullptr};
    std::atomic<std::uint64_t>* rx_bytes{nullptr};
    std::uint32_t pool_index{0U};
    std::uint32_t next_free{kShmInvalidPoolIndex};

    void Execute() noexcept;
};

/// @brief `ShmTransport` 启动期一次性预分配的读端异步派发对象池。
struct ShmAsyncPools {
    ShmAsyncPools() noexcept {
        for (std::uint32_t i = 0U; i < static_cast<std::uint32_t>(kShmFramePoolCapacity); ++i) {
            frame_slots[i].pool_index = i;
            frame_slots[i].next_free =
                (i + 1U < static_cast<std::uint32_t>(kShmFramePoolCapacity))
                    ? (i + 1U)
                    : kShmInvalidPoolIndex;
        }
        frame_free_head = 0U;

        for (std::uint32_t i = 0U; i < static_cast<std::uint32_t>(kShmDispatchPoolCapacity); ++i) {
            dispatch_nodes[i].pool_index = i;
            dispatch_nodes[i].next_free =
                (i + 1U < static_cast<std::uint32_t>(kShmDispatchPoolCapacity))
                    ? (i + 1U)
                    : kShmInvalidPoolIndex;
        }
        dispatch_free_head = 0U;
    }

    [[nodiscard]] ShmFrameSlot* AcquireFrame(const FrameHeader& header,
                                             axon::core::ConstByteSpan payload,
                                             std::uint32_t initial_refs) noexcept {
        ShmFrameSlot* slot = nullptr;
        {
            axon::osal::LockGuard<axon::osal::Mutex> guard(frame_mutex);
            if (frame_free_head == kShmInvalidPoolIndex) {
                return nullptr;
            }
            const std::uint32_t idx = frame_free_head;
            slot = &frame_slots[idx];
            frame_free_head = slot->next_free;
            slot->next_free = kShmInvalidPoolIndex;
        }

        slot->header = header;
        slot->payload_size = payload.Size();
        if (payload.Size() <= kShmSlabPayloadBytes) {
            if (!payload.Empty()) {
                std::memcpy(slot->inline_data.data(), payload.Data(), payload.Size());
            }
        } else {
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

    void ReleaseFrame(ShmFrameSlot* slot) noexcept {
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

    [[nodiscard]] ShmDispatchNode* AcquireNode(
        const std::shared_ptr<ShmSubscriptionSlot>& sub_slot, ShmFrameSlot* frame_slot,
        std::atomic<std::uint64_t>* rx_frames_ptr,
        std::atomic<std::uint64_t>* rx_bytes_ptr) noexcept {
        ShmDispatchNode* node = nullptr;
        {
            axon::osal::LockGuard<axon::osal::Mutex> guard(dispatch_mutex);
            if (dispatch_free_head == kShmInvalidPoolIndex) {
                return nullptr;
            }
            const std::uint32_t idx = dispatch_free_head;
            node = &dispatch_nodes[idx];
            dispatch_free_head = node->next_free;
            node->next_free = kShmInvalidPoolIndex;
        }

        node->pools = this;
        node->slot = sub_slot;
        node->frame = frame_slot;
        node->rx_frames = rx_frames_ptr;
        node->rx_bytes = rx_bytes_ptr;
        return node;
    }

    void ReleaseNode(ShmDispatchNode* node) noexcept {
        if (node == nullptr) {
            return;
        }
        node->slot.reset();
        node->pools = nullptr;
        node->frame = nullptr;
        node->rx_frames = nullptr;
        node->rx_bytes = nullptr;

        axon::osal::LockGuard<axon::osal::Mutex> guard(dispatch_mutex);
        node->next_free = dispatch_free_head;
        dispatch_free_head = node->pool_index;
    }

    void ReturnFrameToFreeList(ShmFrameSlot* slot) noexcept {
        axon::osal::LockGuard<axon::osal::Mutex> guard(frame_mutex);
        slot->next_free = frame_free_head;
        frame_free_head = slot->pool_index;
    }

    axon::osal::Mutex frame_mutex{};
    std::uint32_t frame_free_head{kShmInvalidPoolIndex};
    std::array<ShmFrameSlot, kShmFramePoolCapacity> frame_slots{};

    axon::osal::Mutex dispatch_mutex{};
    std::uint32_t dispatch_free_head{kShmInvalidPoolIndex};
    std::array<ShmDispatchNode, kShmDispatchPoolCapacity> dispatch_nodes{};
};

void ShmDispatchNode::Execute() noexcept {
    ShmAsyncPools* p = pools;
    std::shared_ptr<ShmSubscriptionSlot> sub_slot = std::move(slot);
    ShmFrameSlot* f = frame;
    std::atomic<std::uint64_t>* rx_f = rx_frames;
    std::atomic<std::uint64_t>* rx_b = rx_bytes;

    if (p != nullptr) {
        p->ReleaseNode(this);
    }

    if (sub_slot != nullptr && f != nullptr && rx_f != nullptr && rx_b != nullptr) {
        InvokeShmSlot(sub_slot, f->header, f->PayloadSpan(), *rx_f, *rx_b);
    }

    if (p != nullptr && f != nullptr) {
        p->ReleaseFrame(f);
    }
}

/// @brief 单调推进槽位序号至奇数 `target_odd`（防多写者并发套圈导致序号倒退）。
[[nodiscard]] bool AdvanceSlotSeqToOdd(ShmSlotHeader* slot, std::uint64_t target_odd) noexcept {
    std::uint64_t cur = slot->seq.load(std::memory_order_acquire);
    while (cur < target_odd) {
        if (slot->seq.compare_exchange_weak(cur, target_odd, std::memory_order_acq_rel,
                                            std::memory_order_acquire)) {
            return true;
        }
    }
    return false;
}

void CommitTombstone(const std::shared_ptr<ShmRegion>& region, std::uint64_t ticket) noexcept {
    if (region == nullptr || region->ctrl == nullptr) {
        return;
    }
    ShmSlotHeader* slot = region->SlotAt(ticket);
    std::uint64_t expected_odd = 2U * ticket + 1U;
    // 若该槽位已被更高序号的并发写者套圈覆盖，绝不倒退其 seq
    if (slot->seq.load(std::memory_order_acquire) != expected_odd) {
        return;
    }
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
    (void)slot->seq.compare_exchange_strong(expected_odd, 2U * ticket + 2U,
                                            std::memory_order_acq_rel, std::memory_order_acquire);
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
          shm_cfg_(ctx.shm_config != nullptr ? *ctx.shm_config : ShmTransportConfig{}) {}

    /// @brief 析构函数，确保后台轮询线程汇合、在途回调排空并安全解除映射。
    ~ShmTransport() noexcept override { Stop(); }

    /// @brief 返回传输后端类型（固定为 `TransportKind::kShm`）。
    [[nodiscard]] TransportKind Kind() const noexcept override { return TransportKind::kShm; }

    /// @brief 返回当前传输工作模式。
    [[nodiscard]] TransportMode Mode() const noexcept override { return mode_; }

    /**
     * @brief 打开/初始化共享内存环形队列、预分配异步派发池并启动后台自适应轮询线程。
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

        if (async_pools_ == nullptr) {
            try {
                async_pools_ = std::make_unique<ShmAsyncPools>();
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
        if (!AdvanceSlotSeqToOdd(slot, 2U * ticket + 1U)) {
            // 多写者极端突增下该票据槽位已被更高序号套圈覆盖，安全放弃并返回背压错误
            dropped_frames_.fetch_add(1U, std::memory_order_relaxed);
            return axon::core::Result<LoanedBuffer>::Err(
                MakeCommError(axon::core::StatusCode::kBufferTooSmall));
        }

        std::uint8_t* payload_ptr = region_ref->PayloadAt(slot);
        axon::core::ByteSpan span = payload_size == 0U
                                        ? axon::core::ByteSpan{}
                                        : axon::core::ByteSpan(payload_ptr, payload_size);

        auto on_abort = [region_ref](std::uint64_t aborted_ticket) noexcept {
            CommitTombstone(region_ref, aborted_ticket);
        };
        static_assert(sizeof(on_abort) <= sizeof(void*) * 2U,
                      "LoanedBuffer abort callback must fit inside std::function SBO");

        LoanedBuffer loaned(span, ticket, region_ref, std::move(on_abort));
        return axon::core::Result<LoanedBuffer>::Ok(std::move(loaned));
    }

    /**
     * @brief 两阶段零拷贝第二阶段：编码帧头并以 Seqlock CAS 原子提交共享内存槽位。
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
        std::uint64_t expected_odd = 2U * ticket + 1U;
        if (slot->seq.load(std::memory_order_acquire) != expected_odd) {
            // 写端持有租借期间被并发写者套圈覆盖，拒绝提交避免破坏新帧
            buffer.MarkCommitted();
            dropped_frames_.fetch_add(1U, std::memory_order_relaxed);
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kTimeout));
        }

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

        // CAS 原子发布偶数序号：若期间被并发写者套圈覆写，绝不倒退 seq
        if (!slot->seq.compare_exchange_strong(expected_odd, 2U * ticket + 2U,
                                               std::memory_order_acq_rel,
                                               std::memory_order_acquire)) {
            buffer.MarkCommitted();
            dropped_frames_.fetch_add(1U, std::memory_order_relaxed);
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kTimeout));
        }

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
    /// @brief 后台自适应退避轮询循环：提取已提交帧并按 `endpoint_hash` 无锁零堆派发。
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
        std::uint32_t stall_spins = 0U;
        std::uint64_t stalled_seq = 0U;
        std::uint64_t stall_start_ns = 0U;

        while (running_.load(std::memory_order_acquire)) {
            const std::uint64_t latest = region->ctrl->write_seq.load(std::memory_order_acquire);

            if (latest <= next_seq) {
                stall_start_ns = 0U;
                stall_spins = 0U;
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
                stall_start_ns = 0U;
                stall_spins = 0U;
            }

            ShmSlotHeader* slot = region->SlotAt(next_seq);
            const std::uint64_t expected_done = 2U * next_seq + 2U;
            const std::uint64_t seq1 = slot->seq.load(std::memory_order_acquire);

            if (seq1 < expected_done) {
                // 写端正在填充或已异常崩溃（SIGKILL）：限时退避等待，超时自动跳过防队头死锁
                const std::uint64_t now_ns = axon::osal::MonotonicNowNs();
                if (stall_start_ns == 0U || stalled_seq != next_seq) {
                    stalled_seq = next_seq;
                    stall_start_ns = now_ns;
                    stall_spins = 0U;
                } else if (now_ns >= stall_start_ns &&
                           (now_ns - stall_start_ns) >= kStalledSlotTimeoutNs) {
                    dropped_frames_.fetch_add(1U, std::memory_order_relaxed);
                    ++next_seq;
                    stall_start_ns = 0U;
                    stall_spins = 0U;
                    NotifyState(EndpointState::kDegraded);
                    continue;
                }

                if (stall_spins < shm_cfg_.spin_iterations) {
                    ++stall_spins;
                    std::this_thread::yield();
                } else {
                    axon::osal::SleepFor(axon::osal::Microseconds(100));
                }
                continue;
            }

            stall_start_ns = 0U;
            stall_spins = 0U;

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

    /// @brief 按 `header.endpoint_hash` 快照本地订阅者并无锁零堆派发。
    void DispatchFrame(const FrameHeader& header, axon::core::ConstByteSpan payload) noexcept {
        axon::core::StaticVector<std::shared_ptr<ShmSubscriptionSlot>, kShmMaxInlineMatchedSlots>
            inline_slots{};
        std::vector<std::shared_ptr<ShmSubscriptionSlot>> overflow_slots{};
        std::uint32_t async_count = 0U;

        const bool pool_available = (pool_ != nullptr && pool_->IsRunning());
        const bool loop_available = (loop_ != nullptr && loop_->IsRunning());

        auto is_async_slot = [pool_available,
                              loop_available](const ShmSubscriptionSlot& s) noexcept {
            if (s.dispatch_mode == DispatchMode::kInline) {
                return false;
            }
            if (s.dispatch_mode == DispatchMode::kThreadPool && pool_available) {
                return true;
            }
            return loop_available;
        };

        {
            axon::osal::ReadLockGuard guard(route_lock_);
            const auto it = hash_routes_.find(header.endpoint_hash);
            if (it == hash_routes_.end() || it->second.empty()) {
                return;
            }
            for (const auto& slot : it->second) {
                if (slot == nullptr || !slot->active.load(std::memory_order_acquire)) {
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
                        return;
                    }
                }
            }
        }

        if (inline_slots.Empty() && overflow_slots.empty()) {
            return;
        }

        ShmFrameSlot* shared_frame = nullptr;
        if (async_count > 0U) {
            shared_frame = async_pools_->AcquireFrame(header, payload, async_count);
            if (shared_frame == nullptr) {
                dropped_frames_.fetch_add(async_count, std::memory_order_relaxed);
                return;
            }
        }

        auto dispatch_one = [this, &header, payload, shared_frame, pool_available, loop_available](
                                const std::shared_ptr<ShmSubscriptionSlot>& slot) noexcept {
            const bool use_pool =
                (slot->dispatch_mode == DispatchMode::kThreadPool && pool_available);
            const bool use_loop =
                (slot->dispatch_mode != DispatchMode::kInline && !use_pool && loop_available);

            if (!use_pool && !use_loop) {
                InvokeShmSlot(slot, header, payload, rx_frames_, rx_bytes_);
                return;
            }

            ShmDispatchNode* node =
                async_pools_->AcquireNode(slot, shared_frame, &rx_frames_, &rx_bytes_);
            if (node == nullptr) {
                dropped_frames_.fetch_add(1U, std::memory_order_relaxed);
                async_pools_->ReleaseFrame(shared_frame);
                return;
            }

            auto task = [node]() noexcept { node->Execute(); };
            static_assert(sizeof(task) <= sizeof(void*) * 2U,
                          "SHM async dispatch lambda must fit inside std::function SBO");

            const auto res = use_pool ? pool_->Submit(std::move(task))
                                      : loop_->Post(std::move(task));
            if (!res.HasValue()) {
                dropped_frames_.fetch_add(1U, std::memory_order_relaxed);
                async_pools_->ReleaseNode(node);
                async_pools_->ReleaseFrame(shared_frame);
            }
        };

        for (std::size_t i = 0U; i < inline_slots.Size(); ++i) {
            dispatch_one(inline_slots[i]);
        }
        for (const auto& slot : overflow_slots) {
            dispatch_one(slot);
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
    std::unique_ptr<ShmAsyncPools> async_pools_{};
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
