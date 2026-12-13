/**
 * @file shm_transport.cpp
 * @brief 量产级跨进程共享内存端到端零拷贝传输后端 `ShmTransport` 实现（多档分级 Slab MemPool + 内核唤醒）。
 *
 * 核心量产架构：
 * 1. 共享内存连续 64B 对齐物理布局（零三方依赖，硬件无锁原子守门）：
 *    - `ShmControlBlock` (384B = 6 × 64B 缓存行，含全局控制与最多 4 档 Slab 元数据)
 *    - `ShmRingEntry[ring_count]` (16B/项，仅传递 32 位 `ChunkHandle`，不搬运载荷)
 *    - `Tier 0..N-1` 分级 Slab 内存池（默认 256B / 4KB / max_payload_bytes，支持自定义最多 4 档）
 * 2. 多档分级 Slab MemPool（大幅节省内存 + 向上溢出借用）：
 *    - 每档独立维护 64B 缓存行对齐的 ABA-safe 无锁空闲栈（Treiber Stack）；
 *    - 32 位 `ChunkHandle` 编码：高 8 位 = `tier_id`，低 24 位 = `chunk_idx`；
 *    - `LoanSendBuffer(size)` 自动匹配最小可容纳档位，若该档临时耗尽则自动向上一档借用；
 * 3. 端到端真零拷贝（写端 0 拷贝，读端 0 拷贝，全尺寸 0 堆分配）：
 *    - 写端直接序列化进 SHM Chunk 载荷区，未提交析构自动归还所属档位，不污染环形队列；
 *    - 读端经 `TryAddRef()` 获取跨进程原子引用，将直指 SHM 物理页的 `FrameView` 交给同步/异步回调，
 *      所有订阅者完成后原子扣减 `ref_count` 归还对应档位；
 * 4. 按需内核唤醒（0% 空载 CPU + 微秒级响应）：
 *    - 基于 `axon::osal::CrossProcessNotifier` 与共享内存 `waiting_readers` 计数。
 *
 * =================================================================================================
 * 共享内存完整物理布局（单段连续虚拟地址，所有区块起点与单 Chunk 步长均按 64B 缓存行对齐）
 * =================================================================================================
 *
 *  低地址 (base + 0x0000)
 *  +=============================================================================================+
 *  | 1. ShmControlBlock (固定 384B = 6 × 64B 缓存行)                                              |
 *  +---------------------------------------------------------------------------------------------+
 *  | CL0 [0x0000..0x003F] 只读配置与初始化栅栏:                                                    |
 *  |     init_state(0/1/2) | magic("AXSM") | version(3) | ring_count | tier_count | max_payload  |
 *  +---------------------------------------------------------------------------------------------+
 *  | CL1 [0x0040..0x007F] 热路径全局控制 (与 CL0 隔离，消除伪共享):                                 |
 *  |     write_seq (全局发号器) | writer_heartbeat_ns (防写端崩溃卡死) | waiting_readers (休眠计数) |
 *  +---------------------------------------------------------------------------------------------+
 *  | CL2 [0x0080..0x00BF] tiers[0] (ShmSlabTierMeta, 64B):                                       |
 *  |     free_head(tag<<32|idx) | chunks_offset | payload_bytes(256B) | chunk_stride | count     |
 *  | CL3 [0x00C0..0x00FF] tiers[1] (ShmSlabTierMeta, 64B):                                       |
 *  |     free_head(tag<<32|idx) | chunks_offset | payload_bytes(4KB)  | chunk_stride | count     |
 *  | CL4 [0x0100..0x013F] tiers[2] (ShmSlabTierMeta, 64B):                                       |
 *  |     free_head(tag<<32|idx) | chunks_offset | payload_bytes(max)  | chunk_stride | count     |
 *  | CL5 [0x0140..0x017F] tiers[3] (ShmSlabTierMeta, 64B, 预留/自定义第 4 档)                     |
 *  +=============================================================================================+
 *  | 2. ShmRingEntry[ring_count] (起点 0x0180，每项 16B，总大小 AlignUp64(ring_count * 16B))      |
 *  +---------------------------------------------------------------------------------------------+
 *  | [0] { seq(8B) | chunk_handle(4B) | rsv(4B) }  [1] { seq | chunk_handle | rsv }  ... [R-1]   |
 *  |                                                                                             |
 *  |     chunk_handle (uint32_t): [ bit 31..24: tier_id ] | [ bit 23..0: chunk_idx ]             |
 *  |     seq (atomic<uint64_t>) : 奇数 = 写端正在写入索引, 偶数 = 已发布可读                        |
 *  +=============================================================================================+
 *  | 3. Tier 0 Slab 池 (起点 = tiers[0].chunks_offset，示例默认小包档: payload = 256B)             |
 *  +---------------------------------------------------------------------------------------------+
 *  |  Chunk[0] (stride = 320B) | Chunk[1] (stride = 320B) | ... | Chunk[N0 - 1] (stride = 320B)  |
 *  +=============================================================================================+
 *  | 4. Tier 1 Slab 池 (起点 = tiers[1].chunks_offset，示例默认中包档: payload = 4KB)              |
 *  +---------------------------------------------------------------------------------------------+
 *  |  Chunk[0] (stride = 4160B) | Chunk[1] (stride = 4160B) | ... | Chunk[N1 - 1] (4160B)        |
 *  +=============================================================================================+
 *  | 5. Tier 2 Slab 池 (起点 = tiers[2].chunks_offset，示例默认大包档: payload = max_payload)      |
 *  +---------------------------------------------------------------------------------------------+
 *  |  Chunk[0] (stride = AlignUp64(64 + max)) | ... | Chunk[N2 - 1]                              |
 *  +=============================================================================================+
 *  高地址 (base + total_bytes，受 kMaxShmTotalBytes = 256 MiB 上限保护)
 *
 *  单个 Chunk 内部物理布局 (每块大小 = chunk_stride = AlignUp64(64 + payload_bytes)):
 *  +-----------------------------------------------+------------------------------------+--------+
 *  | ShmChunkHeader (固定 64B，1 条缓存行)           | Payload 载荷区 (直接零拷贝读写)      | Pad    |
 *  | ref_count(4B) | next_free(4B) | FrameHdr(40B) | (payload_bytes，写端直接序列化于此，  | (补齐至 |
 *  | pad(16B)      | (空闲栈链指针) | (+CRC32)      |  读端 FrameView::payload 直指此地址) | 64B)   |
 *  +-----------------------------------------------+------------------------------------+--------+
 *
 *  寻址与无锁空闲栈（Treiber Stack）：
 *  - 物理地址: ChunkAddr(tier_id, chunk_idx) = base + tiers[tier_id].chunks_offset
 *                                            + chunk_idx * tiers[tier_id].chunk_stride
 *  - 空闲链表: tiers[t].free_head -> Chunk[i].next_free -> Chunk[j].next_free -> 0x00FFFFFF (END)
 *  - 生命周期: AllocChunk(ref=1) -> 写端直写 Payload -> Commit 发布 chunk_handle 到 Ring
 *             -> 读端 TryAddRef(ref++) -> 回调读完 ReleaseChunk(ref-- == 0) -> 压回本档 free_head
 * =================================================================================================
 */

#include <axon/comm/transport.h>

#include <axon/core/bits.h>
#include <axon/core/static_vector.h>
#include <axon/io/event_loop.h>
#include <axon/io/thread_pool.h>
#include <axon/osal/clock.h>
#include <axon/osal/ipc_notifier.h>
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
constexpr std::uint32_t kShmVersion = 3U;         // v3: 多档分级 Slab MemPool + 内核唤醒
constexpr std::size_t kCacheLineBytes = axon::core::kCacheLineSize;
constexpr std::size_t kMaxShmTotalBytes = 256U * 1024U * 1024U;  // 单段共享内存上限 256 MiB
constexpr std::uint32_t kMaxSlabTiers = 4U;
constexpr std::uint32_t kSmallTierPayloadBytes = 256U;
constexpr std::uint32_t kMediumTierPayloadBytes = 4096U;
constexpr std::uint32_t kInvalidChunkIdx = 0x00FFFFFFU;
constexpr std::uint32_t kInvalidChunkHandle = std::numeric_limits<std::uint32_t>::max();
constexpr std::uint64_t kStalledRingTimeoutNs = 50'000'000ULL;  // 50ms 防对端崩溃队头卡死
constexpr std::size_t kDispatchPoolCapacity = 512U;
constexpr std::size_t kMaxInlineMatchedSlots = 64U;
constexpr std::uint32_t kInvalidNodeIdx = std::numeric_limits<std::uint32_t>::max();

static_assert(std::atomic<std::uint64_t>::is_always_lock_free,
              "Cross-process SHM requires lock-free 64-bit atomics");
static_assert(std::atomic<std::uint32_t>::is_always_lock_free,
              "Cross-process SHM requires lock-free 32-bit atomics");

[[nodiscard]] constexpr std::uint64_t PackTaggedHead(std::uint32_t tag,
                                                     std::uint32_t idx) noexcept {
    return (static_cast<std::uint64_t>(tag) << 32U) | static_cast<std::uint64_t>(idx);
}

[[nodiscard]] constexpr std::uint32_t UnpackTag(std::uint64_t packed) noexcept {
    return static_cast<std::uint32_t>(packed >> 32U);
}

[[nodiscard]] constexpr std::uint32_t UnpackIndex(std::uint64_t packed) noexcept {
    return static_cast<std::uint32_t>(packed & 0xFFFFFFFFULL);
}

[[nodiscard]] constexpr std::uint32_t PackChunkHandle(std::uint8_t tier_id,
                                                      std::uint32_t chunk_idx) noexcept {
    return (static_cast<std::uint32_t>(tier_id) << 24U) | (chunk_idx & 0x00FFFFFFU);
}

[[nodiscard]] constexpr std::uint8_t UnpackTierId(std::uint32_t handle) noexcept {
    return static_cast<std::uint8_t>(handle >> 24U);
}

[[nodiscard]] constexpr std::uint32_t UnpackChunkIdx(std::uint32_t handle) noexcept {
    return handle & 0x00FFFFFFU;
}

/// @brief 单个分级 Slab 档位元数据（独立占 1 条 64B 缓存行，消除不同档位间的伪共享）。
struct alignas(kCacheLineBytes) ShmSlabTierMeta {
    std::atomic<std::uint64_t> free_head;  ///< 本档 ABA-safe 无锁空闲栈顶（tag<<32 | chunk_idx）
    std::uint64_t chunks_offset;           ///< 本档 Chunk 区相对共享内存基址的字节偏移
    std::uint32_t payload_bytes;           ///< 本档单 Chunk 最大载荷字节数
    std::uint32_t chunk_stride;            ///< 本档单 Chunk 总步长（64B 对齐）
    std::uint32_t chunk_count;             ///< 本档 Chunk 总数
    std::uint32_t reserved;
    std::uint8_t pad[32];
};
static_assert(sizeof(ShmSlabTierMeta) == 64U, "ShmSlabTierMeta must be 64 bytes");
static_assert(std::is_standard_layout_v<ShmSlabTierMeta>, "ShmSlabTierMeta must remain standard-layout");

/// @brief 共享内存控制块（384 字节 = 6 条 64B 缓存行：2 条全局控制 + 4 条分级 Slab 元数据）。
struct alignas(kCacheLineBytes) ShmControlBlock {
    // 缓存行 0：初始化与只读配置元数据
    std::atomic<std::uint64_t> init_state;  ///< 0=未初始化, 1=初始化中, 2=就绪
    std::uint32_t magic;
    std::uint32_t version;
    std::uint32_t ring_count;
    std::uint32_t tier_count;
    std::uint32_t max_payload_bytes;
    std::uint32_t reserved;
    std::uint8_t pad0[32];

    // 缓存行 1：环形队列写序号、心跳与休眠读端计数
    std::atomic<std::uint64_t> write_seq;
    std::atomic<std::uint64_t> writer_heartbeat_ns;
    std::atomic<std::uint32_t> waiting_readers;
    std::uint32_t pad1_u32;
    std::uint8_t pad1[40];

    // 缓存行 2..5：最多 4 档分级 Slab 池元数据
    ShmSlabTierMeta tiers[kMaxSlabTiers];
};
static_assert(sizeof(ShmControlBlock) == 384U, "ShmControlBlock must be 384 bytes");
static_assert(std::is_standard_layout_v<ShmControlBlock>,
              "ShmControlBlock must remain standard-layout for cross-process mapping");

/// @brief 共享内存环形索引槽位（16 字节，只传 32 位 `chunk_handle`，不存业务载荷）。
struct ShmRingEntry {
    std::atomic<std::uint64_t> seq;  ///< 奇数=正在写入索引, 偶数=已发布可读
    std::uint32_t chunk_handle;      ///< 高 8 位=tier_id，低 24 位=chunk_idx
    std::uint32_t reserved;
};
static_assert(sizeof(ShmRingEntry) == 16U, "ShmRingEntry must be 16 bytes");
static_assert(std::is_standard_layout_v<ShmRingEntry>,
              "ShmRingEntry must remain standard-layout");

/// @brief 共享内存 MemPool 单个 Chunk 头部（64B 对齐，紧随其后为直接零拷贝载荷区）。
struct alignas(kCacheLineBytes) ShmChunkHeader {
    std::atomic<std::uint32_t> ref_count;         ///< 跨进程原子引用计数（0=空闲在对应档位池中）
    std::uint32_t next_free;                      ///< 本档无锁空闲栈下一节点索引
    std::uint8_t header_bytes[kFrameHeaderSize];  ///< 规范小端 40B FrameHeader + CRC32
    std::uint8_t pad[16];
};
static_assert(sizeof(ShmChunkHeader) == 64U, "ShmChunkHeader must be 64 bytes");
static_assert(std::is_standard_layout_v<ShmChunkHeader>, "ShmChunkHeader must remain standard-layout");

/// @brief 独立托管的传输层统计计数器（供异步任务安全共享，消除裸 `this` 捕获）。
struct ShmCounters {
    std::atomic<std::uint64_t> tx_frames{0U};
    std::atomic<std::uint64_t> rx_frames{0U};
    std::atomic<std::uint64_t> tx_bytes{0U};
    std::atomic<std::uint64_t> rx_bytes{0U};
    std::atomic<std::uint64_t> dropped_frames{0U};
};

/// @brief 本进程缓存的单档 Slab 寻址信息（避免热路径重复读共享内存元数据）。
struct LocalTierView {
    std::uint8_t* chunks_base{nullptr};
    std::uint32_t payload_bytes{0U};
    std::uint32_t chunk_stride{0U};
    std::uint32_t chunk_count{0U};
};

/// @brief 共享内存映射句柄、多档 Slab 寻址与跨进程唤醒器封装。
struct ShmRegion {
    axon::osal::SharedMemory shm{};
    axon::osal::CrossProcessNotifier notifier{};
    ShmControlBlock* ctrl{nullptr};
    ShmRingEntry* ring_base{nullptr};
    std::uint32_t ring_count{0U};
    std::uint32_t tier_count{0U};
    std::uint32_t max_payload_bytes{0U};
    std::array<LocalTierView, kMaxSlabTiers> tiers{};

    [[nodiscard]] ShmRingEntry* RingAt(std::uint64_t ticket) noexcept {
        const std::uint64_t idx = ticket & static_cast<std::uint64_t>(ring_count - 1U);
        return ring_base + idx;
    }

    [[nodiscard]] bool IsValidHandle(std::uint32_t handle) const noexcept {
        if (handle == kInvalidChunkHandle) {
            return false;
        }
        const std::uint8_t tid = UnpackTierId(handle);
        const std::uint32_t idx = UnpackChunkIdx(handle);
        return tid < tier_count && idx < tiers[tid].chunk_count;
    }

    [[nodiscard]] ShmChunkHeader* ChunkAt(std::uint8_t tier_id,
                                          std::uint32_t chunk_idx) noexcept {
        const LocalTierView& tv = tiers[tier_id];
        std::uint8_t* ptr = tv.chunks_base + static_cast<std::size_t>(chunk_idx) * tv.chunk_stride;
        // chunk_stride 经 CheckedAlignUp 保证 64 字节对齐，满足 ShmChunkHeader 对齐要求
        return reinterpret_cast<ShmChunkHeader*>(ptr);
    }

    [[nodiscard]] ShmChunkHeader* ChunkAtHandle(std::uint32_t handle) noexcept {
        return ChunkAt(UnpackTierId(handle), UnpackChunkIdx(handle));
    }

    [[nodiscard]] std::uint32_t TierPayloadCapacity(std::uint32_t handle) const noexcept {
        return tiers[UnpackTierId(handle)].payload_bytes;
    }

    [[nodiscard]] std::uint8_t* PayloadAt(ShmChunkHeader* chunk) noexcept {
        return reinterpret_cast<std::uint8_t*>(chunk) + sizeof(ShmChunkHeader);
    }

    /// @brief 从指定档位的 ABA-safe 无锁空闲栈弹出一个 Chunk，并置 `ref_count = 1`。
    [[nodiscard]] std::uint32_t PopFromTier(std::uint8_t tier_id) noexcept {
        ShmSlabTierMeta& meta = ctrl->tiers[tier_id];
        const std::uint32_t limit = tiers[tier_id].chunk_count;
        std::uint64_t head = meta.free_head.load(std::memory_order_acquire);
        for (;;) {
            const std::uint32_t idx = UnpackIndex(head);
            if (idx == kInvalidChunkIdx || idx >= limit) {
                return kInvalidChunkIdx;
            }
            const std::uint32_t next = ChunkAt(tier_id, idx)->next_free;
            const std::uint64_t desired = PackTaggedHead(UnpackTag(head) + 1U, next);
            if (meta.free_head.compare_exchange_weak(head, desired, std::memory_order_acq_rel,
                                                     std::memory_order_acquire)) {
                ShmChunkHeader* chunk = ChunkAt(tier_id, idx);
                chunk->next_free = kInvalidChunkIdx;
                chunk->ref_count.store(1U, std::memory_order_release);
                return idx;
            }
        }
    }

    /// @brief 将已归零的 Chunk 压回所属档位的无锁空闲栈。
    void PushToTier(std::uint8_t tier_id, std::uint32_t idx) noexcept {
        ShmSlabTierMeta& meta = ctrl->tiers[tier_id];
        ShmChunkHeader* chunk = ChunkAt(tier_id, idx);
        std::uint64_t head = meta.free_head.load(std::memory_order_acquire);
        for (;;) {
            chunk->next_free = UnpackIndex(head);
            const std::uint64_t desired = PackTaggedHead(UnpackTag(head) + 1U, idx);
            if (meta.free_head.compare_exchange_weak(head, desired, std::memory_order_acq_rel,
                                                     std::memory_order_acquire)) {
                return;
            }
        }
    }

    /// @brief 按需分配最小匹配档位 Chunk；若该档临时耗尽则自动向上一档溢出借用。
    [[nodiscard]] std::uint32_t AllocateChunk(std::size_t payload_size) noexcept {
        for (std::uint32_t t = 0U; t < tier_count; ++t) {
            if (tiers[t].payload_bytes < payload_size) {
                continue;
            }
            const std::uint32_t idx = PopFromTier(static_cast<std::uint8_t>(t));
            if (idx != kInvalidChunkIdx) {
                return PackChunkHandle(static_cast<std::uint8_t>(t), idx);
            }
        }
        return kInvalidChunkHandle;
    }

    /// @brief 读端原子尝试增加 Chunk 引用计数（仅当 `ref_count > 0` 时成功）。
    [[nodiscard]] bool TryAddRef(std::uint32_t handle) noexcept {
        if (!IsValidHandle(handle)) {
            return false;
        }
        ShmChunkHeader* chunk = ChunkAtHandle(handle);
        std::uint32_t cur = chunk->ref_count.load(std::memory_order_acquire);
        while (cur > 0U) {
            if (chunk->ref_count.compare_exchange_weak(cur, cur + 1U, std::memory_order_acq_rel,
                                                       std::memory_order_acquire)) {
                return true;
            }
        }
        return false;
    }

    /// @brief 原子扣减 Chunk 引用计数；归零时自动归还至对应分级 Slab 档位。
    void ReleaseChunk(std::uint32_t handle) noexcept {
        if (!IsValidHandle(handle)) {
            return;
        }
        const std::uint8_t tid = UnpackTierId(handle);
        const std::uint32_t idx = UnpackChunkIdx(handle);
        ShmChunkHeader* chunk = ChunkAt(tid, idx);
        if (chunk->ref_count.fetch_sub(1U, std::memory_order_acq_rel) == 1U) {
            PushToTier(tid, idx);
        }
    }
};

struct PlannedTier {
    std::uint32_t payload_bytes{0U};
    std::uint32_t chunk_stride{0U};
    std::uint32_t chunk_count{0U};
    std::uint64_t chunks_offset{0U};
};

/// @brief 根据配置生成多档分级 Slab 布局计划（自动分级或校验用户自定义档位）。
[[nodiscard]] axon::core::Result<std::size_t> BuildSlabPlan(
    const ShmTransportConfig& cfg, std::size_t ring_bytes, 
    axon::core::StaticVector<PlannedTier, kMaxSlabTiers>& out_tiers,
    std::uint32_t& out_max_payload) noexcept {
    const std::uint32_t ring_count = cfg.slot_count;
    axon::core::StaticVector<ShmSlabTierConfig, kMaxSlabTiers> raw_tiers{};
    
    if (!cfg.slab_tiers.empty()) {
        if (cfg.slab_tiers.size() > kMaxSlabTiers) {
            return axon::core::Result<std::size_t>::Err(
                MakeCommError(axon::core::StatusCode::kInvalidArgument));
        }
        std::uint32_t prev_bytes = 0U;
        for (const auto& t : cfg.slab_tiers) {
            if (t.payload_bytes == 0U || t.payload_bytes > kMaxFramePayloadSize ||
                t.payload_bytes <= prev_bytes || t.chunk_count < 2U ||
                t.chunk_count >= kInvalidChunkIdx) {
                return axon::core::Result<std::size_t>::Err(
                    MakeCommError(axon::core::StatusCode::kInvalidArgument));
            }
            prev_bytes = t.payload_bytes;
            (void)raw_tiers.PushBack(t);
        }
        out_max_payload = prev_bytes;
    } else {
        if (cfg.max_payload_bytes == 0U || cfg.max_payload_bytes > kMaxFramePayloadSize) {
            return axon::core::Result<std::size_t>::Err(
                MakeCommError(axon::core::StatusCode::kInvalidArgument));
        }
        out_max_payload = cfg.max_payload_bytes;
        if (cfg.max_payload_bytes <= kSmallTierPayloadBytes) {
            (void)raw_tiers.PushBack(ShmSlabTierConfig{cfg.max_payload_bytes, ring_count * 2U});
        } else if (cfg.max_payload_bytes <= kMediumTierPayloadBytes) {
            (void)raw_tiers.PushBack(ShmSlabTierConfig{kSmallTierPayloadBytes, ring_count * 2U});
            (void)raw_tiers.PushBack(ShmSlabTierConfig{cfg.max_payload_bytes, ring_count * 2U});
        } else {
            const std::uint32_t large_chunks = (ring_count / 2U) >= 4U ? (ring_count / 2U) : 4U;
            (void)raw_tiers.PushBack(ShmSlabTierConfig{kSmallTierPayloadBytes, ring_count * 2U});
            (void)raw_tiers.PushBack(ShmSlabTierConfig{kMediumTierPayloadBytes, ring_count * 2U});
            (void)raw_tiers.PushBack(ShmSlabTierConfig{cfg.max_payload_bytes, large_chunks});
        }
    }

    std::size_t cursor = sizeof(ShmControlBlock) + ring_bytes;
    for (std::size_t i = 0U; i < raw_tiers.Size(); ++i) {
        auto stride_res = axon::core::CheckedAlignUp(
            sizeof(ShmChunkHeader) + static_cast<std::size_t>(raw_tiers[i].payload_bytes),
            kCacheLineBytes);
        if (!stride_res.HasValue()) {
            return axon::core::Result<std::size_t>::Err(
                MakeCommError(axon::core::StatusCode::kInvalidArgument));
        }
        const std::size_t stride = stride_res.Value();
        if (cursor >= kMaxShmTotalBytes ||
            static_cast<std::size_t>(raw_tiers[i].chunk_count) >
                (kMaxShmTotalBytes - cursor) / stride) {
            return axon::core::Result<std::size_t>::Err(
                MakeCommError(axon::core::StatusCode::kInvalidArgument));
        }

        PlannedTier pt{};
        pt.payload_bytes = raw_tiers[i].payload_bytes;
        pt.chunk_stride = static_cast<std::uint32_t>(stride);
        pt.chunk_count = raw_tiers[i].chunk_count;
        pt.chunks_offset = static_cast<std::uint64_t>(cursor);
        (void)out_tiers.PushBack(pt);

        cursor += static_cast<std::size_t>(raw_tiers[i].chunk_count) * stride;
    }

    return axon::core::Result<std::size_t>::Ok(cursor);
}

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
                   axon::core::ConstByteSpan payload,
                   const std::shared_ptr<ShmCounters>& counters) noexcept {
    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(slot->inflight_mutex);
        if (!slot->active.load(std::memory_order_acquire)) {
            return;
        }
        ++slot->inflight_count;
    }

    const SubscriptionToken prev_token
     = g_shm_active_callback_token;
    g_shm_active_callback_token = slot->token;

    if (counters != nullptr) {
        counters->rx_frames.fetch_add(1U, std::memory_order_relaxed);
        counters->rx_bytes.fetch_add(payload.Size(), std::memory_order_relaxed);
    }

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

struct ShmDispatchPool;

/// @brief 预分配异步派发节点（零拷贝直接持有 SHM `chunk_handle`，Lambda 仅捕获 8B 指针落入 SBO）。
struct ShmDispatchNode {
    std::shared_ptr<ShmDispatchPool> pool{};
    std::shared_ptr<ShmRegion> region{};
    std::shared_ptr<ShmSubscriptionSlot> slot{};
    std::shared_ptr<ShmCounters> counters{};
    FrameHeader header{};
    std::uint32_t chunk_handle{kInvalidChunkHandle};
    std::uint32_t pool_index{0U};
    std::uint32_t next_free{kInvalidNodeIdx};

    void Execute() noexcept;
};

/// @brief 启动期一次性预分配的轻量异步派发节点池（帧数据留在共享内存多档 Slab 中，零拷贝）。
struct ShmDispatchPool : public std::enable_shared_from_this<ShmDispatchPool> {
    ShmDispatchPool() noexcept {
        for (std::uint32_t i = 0U; i < static_cast<std::uint32_t>(kDispatchPoolCapacity); ++i) {
            nodes[i].pool_index = i;
            nodes[i].next_free =
                (i + 1U < static_cast<std::uint32_t>(kDispatchPoolCapacity))
                    ? (i + 1U)
                    : kInvalidNodeIdx;
        }
        free_head = 0U;
    }

    [[nodiscard]] ShmDispatchNode* Acquire(std::shared_ptr<ShmRegion> region,
                                           std::uint32_t chunk_handle, const FrameHeader& header,
                                           std::shared_ptr<ShmSubscriptionSlot> sub_slot,
                                           std::shared_ptr<ShmCounters> counters) noexcept {
        ShmDispatchNode* node = nullptr;
        {
            axon::osal::LockGuard<axon::osal::Mutex> guard(mutex);
            if (free_head == kInvalidNodeIdx) {
                return nullptr;
            }
            const std::uint32_t idx = free_head;
            node = &nodes[idx];
            free_head = node->next_free;
            node->next_free = kInvalidNodeIdx;
        }

        node->pool = shared_from_this();
        node->region = std::move(region);
        node->slot = std::move(sub_slot);
        node->counters = std::move(counters);
        node->header = header;
        node->chunk_handle = chunk_handle;
        return node;
    }

    void Release(ShmDispatchNode* node) noexcept {
        if (node == nullptr) {
            return;
        }
        node->pool.reset();
        node->region.reset();
        node->slot.reset();
        node->counters.reset();
        node->chunk_handle = kInvalidChunkHandle;

        axon::osal::LockGuard<axon::osal::Mutex> guard(mutex);
        node->next_free = free_head;
        free_head = node->pool_index;
    }

    axon::osal::Mutex mutex{};
    std::uint32_t free_head{kInvalidNodeIdx};
    std::array<ShmDispatchNode, kDispatchPoolCapacity> nodes{};
};

void ShmDispatchNode::Execute() noexcept {
    auto pool_ref = std::move(pool);
    auto region_ref = std::move(region);
    auto sub_slot = std::move(slot);
    auto counters_ref = std::move(counters);
    const FrameHeader hdr = header;
    const std::uint32_t handle = chunk_handle;

    if (pool_ref != nullptr) {
        pool_ref->Release(this);
    }

    if (region_ref != nullptr && region_ref->IsValidHandle(handle)) {
        if (sub_slot != nullptr) {
            ShmChunkHeader* chunk = region_ref->ChunkAtHandle(handle);
            const axon::core::ConstByteSpan span =
                hdr.payload_size == 0U
                    ? axon::core::ConstByteSpan{}
                    : axon::core::ConstByteSpan(region_ref->PayloadAt(chunk), hdr.payload_size);
            InvokeShmSlot(sub_slot, hdr, span, counters_ref);
        }
        region_ref->ReleaseChunk(handle);
    }
}

/// @brief 单调推进环槽序号至奇数 `target_odd`（防多写者并发套圈导致序号倒退）。
[[nodiscard]] bool AdvanceRingSeqToOdd(ShmRingEntry* entry, std::uint64_t target_odd) noexcept {
    std::uint64_t cur = entry->seq.load(std::memory_order_acquire);
    while (cur < target_odd) {
        if (entry->seq.compare_exchange_weak(cur, target_odd, std::memory_order_acq_rel,
                                             std::memory_order_acquire)) {
            return true;
        }
    }
    return false;
}

/**
 * @brief 量产级共享内存端到端零拷贝传输后端（多档分级 Slab MemPool + 内核唤醒）。
 */
class ShmTransport final : public ITransport {
public:
    /// @brief 构造共享内存传输后端（延迟至 `Start()` 映射共享内存与打开跨进程唤醒器）。
    explicit ShmTransport(const TransportCreateContext& ctx) noexcept
        : loop_(ctx.loop),
          pool_(ctx.pool),
          mode_(ctx.mode),
          shm_cfg_(ctx.shm_config != nullptr ? *ctx.shm_config : ShmTransportConfig{}),
          counters_(std::make_shared<ShmCounters>()) {}

    /// @brief 析构函数，确保后台线程汇合、在途回调排空并安全解除映射。
    ~ShmTransport() noexcept override { Stop(); }

    /// @brief 返回传输后端类型（固定为 `TransportKind::kShm`）。
    [[nodiscard]] TransportKind Kind() const noexcept override { return TransportKind::kShm; }

    /// @brief 返回当前传输工作模式。
    [[nodiscard]] TransportMode Mode() const noexcept override { return mode_; }

    /**
     * @brief 串行化启动后端：规划并打开多档分级 Slab 共享内存与内核唤醒器，启动事件驱动接收线程。
     */
    [[nodiscard]] axon::core::Result<void> Start() noexcept override {
        axon::osal::LockGuard<axon::osal::Mutex> life_guard(lifecycle_mutex_);
        if (running_.load(std::memory_order_acquire)) {
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kAlreadyExists));
        }
        if (shm_cfg_.channel_name.empty() || shm_cfg_.slot_count < 2U ||
            !axon::core::IsPowerOfTwo(shm_cfg_.slot_count)) {
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kInvalidArgument));
        }

        const std::uint32_t ring_count = shm_cfg_.slot_count;
        auto ring_bytes_res = axon::core::CheckedAlignUp(
            static_cast<std::size_t>(ring_count) * sizeof(ShmRingEntry), kCacheLineBytes);
        if (!ring_bytes_res.HasValue()) {
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kInvalidArgument));
        }
        const std::size_t ring_bytes = ring_bytes_res.Value();

        axon::core::StaticVector<PlannedTier, kMaxSlabTiers> planned_tiers{};
        std::uint32_t max_payload = 0U;
        auto total_res = BuildSlabPlan(shm_cfg_, ring_bytes, planned_tiers, max_payload);
        if (!total_res.HasValue()) {
            return axon::core::Result<void>::Err(total_res.Error());
        }
        const std::size_t total_bytes = total_res.Value();
        const std::uint32_t tier_count = static_cast<std::uint32_t>(planned_tiers.Size());

        if (dispatch_pool_ == nullptr) {
            try {
                dispatch_pool_ = std::make_shared<ShmDispatchPool>();
            } catch (const std::bad_alloc&) {
                return axon::core::Result<void>::Err(
                    MakeCommError(axon::core::StatusCode::kBufferTooSmall));
            }
        }

        auto open_res = axon::osal::SharedMemory::Open(shm_cfg_.channel_name, total_bytes,
                                                       axon::osal::ShmOpenMode::kCreateOrOpen);
        if (!open_res.HasValue()) {
            return axon::core::Result<void>::Err(open_res.Error());
        }

        auto ntf_res = axon::osal::CrossProcessNotifier::Open(shm_cfg_.channel_name);
        if (!ntf_res.HasValue()) {
            return axon::core::Result<void>::Err(ntf_res.Error());
        }

        std::shared_ptr<ShmRegion> region{};
        try {
            region = std::make_shared<ShmRegion>();
        } catch (const std::bad_alloc&) {
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kBufferTooSmall));
        }

        region->shm = std::move(open_res.Value());
        region->notifier = std::move(ntf_res.Value());
        std::uint8_t* base = region->shm.View().Data();
        region->ctrl = reinterpret_cast<ShmControlBlock*>(base);
        region->ring_base = reinterpret_cast<ShmRingEntry*>(base + sizeof(ShmControlBlock));
        region->ring_count = ring_count;
        region->tier_count = tier_count;
        region->max_payload_bytes = max_payload;
        for (std::uint32_t t = 0U; t < tier_count; ++t) {
            region->tiers[t].chunks_base = base + planned_tiers[t].chunks_offset;
            region->tiers[t].payload_bytes = planned_tiers[t].payload_bytes;
            region->tiers[t].chunk_stride = planned_tiers[t].chunk_stride;
            region->tiers[t].chunk_count = planned_tiers[t].chunk_count;
        }

        bool we_initialized = false;
        std::uint64_t expected_init = 0U;
        if (region->ctrl->init_state.compare_exchange_strong(expected_init, 1U,
                                                             std::memory_order_acq_rel)) {
            we_initialized = true;
            region->ctrl->magic = kShmMagic;
            region->ctrl->version = kShmVersion;
            region->ctrl->ring_count = ring_count;
            region->ctrl->tier_count = tier_count;
            region->ctrl->max_payload_bytes = max_payload;
            region->ctrl->reserved = 0U;
            region->ctrl->write_seq.store(0U, std::memory_order_relaxed);
            region->ctrl->writer_heartbeat_ns.store(axon::osal::MonotonicNowNs(),
                                                    std::memory_order_relaxed);
            region->ctrl->waiting_readers.store(0U, std::memory_order_relaxed);

            for (std::uint32_t i = 0U; i < ring_count; ++i) {
                region->ring_base[i].seq.store(0U, std::memory_order_relaxed);
                region->ring_base[i].chunk_handle = kInvalidChunkHandle;
                region->ring_base[i].reserved = 0U;
            }

            for (std::uint32_t t = 0U; t < tier_count; ++t) {
                ShmSlabTierMeta& meta = region->ctrl->tiers[t];
                meta.chunks_offset = planned_tiers[t].chunks_offset;
                meta.payload_bytes = planned_tiers[t].payload_bytes;
                meta.chunk_stride = planned_tiers[t].chunk_stride;
                meta.chunk_count = planned_tiers[t].chunk_count;
                meta.reserved = 0U;

                for (std::uint32_t i = 0U; i < meta.chunk_count; ++i) {
                    ShmChunkHeader* chunk = region->ChunkAt(static_cast<std::uint8_t>(t), i);
                    chunk->ref_count.store(0U, std::memory_order_relaxed);
                    chunk->next_free = (i + 1U < meta.chunk_count) ? (i + 1U) : kInvalidChunkIdx;
                }
                meta.free_head.store(PackTaggedHead(0U, 0U), std::memory_order_relaxed);
            }
            for (std::uint32_t t = tier_count; t < kMaxSlabTiers; ++t) {
                region->ctrl->tiers[t].free_head.store(PackTaggedHead(0U, kInvalidChunkIdx),
                                                       std::memory_order_relaxed);
                region->ctrl->tiers[t].chunk_count = 0U;
                region->ctrl->tiers[t].payload_bytes = 0U;
            }

            region->ctrl->init_state.store(2U, std::memory_order_release);
        } else {
            const std::uint64_t deadline_ns = axon::osal::MonotonicNowNs() + 2'000'000'000ULL;
            while (region->ctrl->init_state.load(std::memory_order_acquire) != 2U) {
                if (axon::osal::MonotonicNowNs() >= deadline_ns) {
                    return axon::core::Result<void>::Err(
                        MakeCommError(axon::core::StatusCode::kTimeout));
                }
                axon::osal::SleepFor(axon::osal::Microseconds(100));
            }
            if (region->ctrl->magic != kShmMagic || region->ctrl->version != kShmVersion ||
                region->ctrl->ring_count != ring_count ||
                region->ctrl->tier_count != tier_count ||
                region->ctrl->max_payload_bytes != max_payload) {
                return axon::core::Result<void>::Err(
                    MakeCommError(axon::core::StatusCode::kInvalidArgument));
            }
            for (std::uint32_t t = 0U; t < tier_count; ++t) {
                const ShmSlabTierMeta& meta = region->ctrl->tiers[t];
                if (meta.payload_bytes != planned_tiers[t].payload_bytes ||
                    meta.chunk_count != planned_tiers[t].chunk_count ||
                    meta.chunk_stride != planned_tiers[t].chunk_stride) {
                    return axon::core::Result<void>::Err(
                        MakeCommError(axon::core::StatusCode::kInvalidArgument));
                }
            }
        }

        {
            axon::osal::WriteLockGuard guard(region_lock_);
            region_ = region;
        }
        initial_read_seq_ = region->ctrl->write_seq.load(std::memory_order_acquire);
        running_.store(true, std::memory_order_release);

        axon::osal::ThreadConfig th_cfg{};
        th_cfg.name = "axon_shm_rx";
        auto th_res = rx_thread_.Start(th_cfg, [this, region]() noexcept { PollLoop(region); });
        if (!th_res.HasValue()) {
            running_.store(false, std::memory_order_release);
            {
                axon::osal::WriteLockGuard guard(region_lock_);
                region_.reset();
            }
            if (we_initialized && shm_cfg_.unlink_on_stop) {
                (void)axon::osal::SharedMemory::Unlink(shm_cfg_.channel_name);
                (void)axon::osal::CrossProcessNotifier::Unlink(shm_cfg_.channel_name);
            }
            return axon::core::Result<void>::Err(th_res.Error());
        }

        NotifyState(EndpointState::kReady);
        return axon::core::Result<void>::Ok();
    }

    /**
     * @brief 幂等停机：置停机标志并立即内核唤醒读线程 → Join → 清空路由并排空回调 → 卸载映射。
     */
    void Stop() noexcept override {
        axon::osal::LockGuard<axon::osal::Mutex> life_guard(lifecycle_mutex_);
        if (!running_.exchange(false, std::memory_order_acq_rel)) {
            return;
        }

        std::shared_ptr<ShmRegion> region_ref{};
        {
            axon::osal::WriteLockGuard guard(region_lock_);
            region_ref = std::move(region_);
        }

        if (region_ref != nullptr) {
            region_ref->notifier.Notify(1U);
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

        region_ref.reset();
        if (shm_cfg_.unlink_on_stop && !shm_cfg_.channel_name.empty()) {
            (void)axon::osal::SharedMemory::Unlink(shm_cfg_.channel_name);
            (void)axon::osal::CrossProcessNotifier::Unlink(shm_cfg_.channel_name);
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
     * @brief 两阶段零拷贝第一阶段：按 `payload_size` 从最小匹配分级 Slab 借出 Chunk 载荷区。
     */
    [[nodiscard]] axon::core::Result<LoanedBuffer> LoanSendBuffer(
        std::size_t payload_size) noexcept override {
        auto region_ref = AcquireRegion();
        if (!running_.load(std::memory_order_acquire) || region_ref == nullptr) {
            return axon::core::Result<LoanedBuffer>::Err(
                MakeCommError(axon::core::StatusCode::kUnavailable));
        }
        if (payload_size > region_ref->max_payload_bytes) {
            return axon::core::Result<LoanedBuffer>::Err(
                MakeCommError(axon::core::StatusCode::kBufferTooSmall));
        }

        const std::uint32_t handle = region_ref->AllocateChunk(payload_size);
        if (handle == kInvalidChunkHandle) {
            counters_->dropped_frames.fetch_add(1U, std::memory_order_relaxed);
            return axon::core::Result<LoanedBuffer>::Err(
                MakeCommError(axon::core::StatusCode::kBufferTooSmall));
        }

        ShmChunkHeader* chunk = region_ref->ChunkAtHandle(handle);
        std::uint8_t* payload_ptr = region_ref->PayloadAt(chunk);
        axon::core::ByteSpan span = payload_size == 0U
                                        ? axon::core::ByteSpan{}
                                        : axon::core::ByteSpan(payload_ptr, payload_size);

        auto on_abort = [region_ref](std::uint64_t aborted_handle) noexcept {
            region_ref->ReleaseChunk(static_cast<std::uint32_t>(aborted_handle));
        };
        static_assert(sizeof(on_abort) <= sizeof(void*) * 2U,
                      "LoanedBuffer abort callback must fit inside std::function SBO");

        LoanedBuffer loaned(span, static_cast<std::uint64_t>(handle), region_ref,
                            std::move(on_abort));
        return axon::core::Result<LoanedBuffer>::Ok(std::move(loaned));
    }

    /**
     * @brief 两阶段零拷贝第二阶段：校验归属权、编码帧头、发布 `ChunkHandle` 至环形队列并按需内核唤醒。
     */
    [[nodiscard]] axon::core::Result<void> CommitSendBuffer(
        std::string_view topic, const FrameHeader& header,
        LoanedBuffer&& buffer) noexcept override {
        auto region_ref = AcquireRegion();
        if (!running_.load(std::memory_order_acquire) || region_ref == nullptr) {
            buffer.Abort();
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kUnavailable));
        }
        if (topic.empty() || !buffer.Valid() || buffer.OwnerPtr() != region_ref.get()) {
            buffer.Abort();
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kInvalidArgument));
        }

        const std::uint32_t handle = static_cast<std::uint32_t>(buffer.SlotToken());
        if (!region_ref->IsValidHandle(handle) ||
            buffer.Size() > region_ref->TierPayloadCapacity(handle)) {
            buffer.Abort();
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kInvalidArgument));
        }

        ShmChunkHeader* chunk = region_ref->ChunkAtHandle(handle);
        FrameHeader wire_header = header;
        if (wire_header.endpoint_hash == 0U) {
            wire_header.endpoint_hash = ComputeEndpointHash(topic);
        }
        wire_header.payload_size = static_cast<std::uint32_t>(buffer.Size());

        auto enc_res = EncodeFrameHeader(
            wire_header, axon::core::ByteSpan(chunk->header_bytes, kFrameHeaderSize));
        if (!enc_res.HasValue()) {
            buffer.Abort();
            return enc_res;
        }

        const std::uint64_t ticket =
            region_ref->ctrl->write_seq.fetch_add(1U, std::memory_order_acq_rel);
        ShmRingEntry* ring = region_ref->RingAt(ticket);
        std::uint64_t expected_odd = 2U * ticket + 1U;
        if (!AdvanceRingSeqToOdd(ring, expected_odd)) {
            buffer.Abort();
            counters_->dropped_frames.fetch_add(1U, std::memory_order_relaxed);
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kTimeout));
        }

        const std::uint32_t old_handle = ring->chunk_handle;
        ring->chunk_handle = handle;

        if (!ring->seq.compare_exchange_strong(expected_odd, 2U * ticket + 2U,
                                               std::memory_order_acq_rel,
                                               std::memory_order_acquire)) {
            buffer.Abort();
            counters_->dropped_frames.fetch_add(1U, std::memory_order_relaxed);
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kTimeout));
        }

        const std::size_t bytes = buffer.Size();
        buffer.MarkCommitted();

        if (old_handle != kInvalidChunkHandle) {
            region_ref->ReleaseChunk(old_handle);
        }

        region_ref->ctrl->writer_heartbeat_ns.store(axon::osal::MonotonicNowNs(),
                                                    std::memory_order_relaxed);

        const std::uint32_t waiters =
            region_ref->ctrl->waiting_readers.load(std::memory_order_acquire);
        if (waiters > 0U) {
            region_ref->notifier.Notify(waiters);
        }

        counters_->tx_frames.fetch_add(1U, std::memory_order_relaxed);
        counters_->tx_bytes.fetch_add(bytes, std::memory_order_relaxed);
        return axon::core::Result<void>::Ok();
    }

    /**
     * @brief 向指定主题发布一帧数据（复用 `LoanSendBuffer` + `CommitSendBuffer`）。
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
     * @brief 订阅指定主题，在写锁内二次校验 `running_` 消除与 `Stop()` 的 TOCTOU 竞态。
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
            if (!running_.load(std::memory_order_acquire)) {
                return axon::core::Result<SubscriptionToken>::Err(
                    MakeCommError(axon::core::StatusCode::kUnavailable));
            }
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
        m.tx_frames = counters_->tx_frames.load(std::memory_order_relaxed);
        m.rx_frames = counters_->rx_frames.load(std::memory_order_relaxed);
        m.tx_bytes = counters_->tx_bytes.load(std::memory_order_relaxed);
        m.rx_bytes = counters_->rx_bytes.load(std::memory_order_relaxed);
        m.dropped_frames = counters_->dropped_frames.load(std::memory_order_relaxed);
        return m;
    }

private:
    [[nodiscard]] std::shared_ptr<ShmRegion> AcquireRegion() const noexcept {
        axon::osal::ReadLockGuard guard(region_lock_);
        return region_;
    }

    /// @brief 事件驱动接收循环：短自旋 + 内核阻塞等待（0% 空载 CPU），零拷贝获取多档 Chunk 引用并派发。
    void PollLoop(const std::shared_ptr<ShmRegion>& region) noexcept {
        if (region == nullptr || region->ctrl == nullptr) {
            return;
        }

        std::uint64_t next_seq = initial_read_seq_;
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
                    continue;
                }

                region->ctrl->waiting_readers.fetch_add(1U, std::memory_order_acq_rel);
                if (running_.load(std::memory_order_acquire) &&
                    region->ctrl->write_seq.load(std::memory_order_acquire) <= next_seq) {
                    (void)region->notifier.WaitFor(axon::osal::Milliseconds(50));
                }
                region->ctrl->waiting_readers.fetch_sub(1U, std::memory_order_acq_rel);
                idle_spins = 0U;
                continue;
            }

            idle_spins = 0U;

            if (latest > next_seq + static_cast<std::uint64_t>(region->ring_count)) {
                const std::uint64_t target =
                    latest - static_cast<std::uint64_t>(region->ring_count);
                counters_->dropped_frames.fetch_add(target - next_seq, std::memory_order_relaxed);
                next_seq = target;
                stall_start_ns = 0U;
                stall_spins = 0U;
            }

            ShmRingEntry* ring = region->RingAt(next_seq);
            const std::uint64_t expected_done = 2U * next_seq + 2U;
            const std::uint64_t seq1 = ring->seq.load(std::memory_order_acquire);

            if (seq1 < expected_done) {
                const std::uint64_t now_ns = axon::osal::MonotonicNowNs();
                if (stall_start_ns == 0U || stalled_seq != next_seq) {
                    stalled_seq = next_seq;
                    stall_start_ns = now_ns;
                    stall_spins = 0U;
                } else if (now_ns >= stall_start_ns &&
                           (now_ns - stall_start_ns) >= kStalledRingTimeoutNs) {
                    counters_->dropped_frames.fetch_add(1U, std::memory_order_relaxed);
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
                    (void)region->notifier.WaitFor(axon::osal::Milliseconds(1));
                }
                continue;
            }

            stall_start_ns = 0U;
            stall_spins = 0U;

            if (seq1 > expected_done) {
                counters_->dropped_frames.fetch_add(1U, std::memory_order_relaxed);
                ++next_seq;
                continue;
            }

            const std::uint32_t handle = ring->chunk_handle;
            if (!region->TryAddRef(handle)) {
                counters_->dropped_frames.fetch_add(1U, std::memory_order_relaxed);
                ++next_seq;
                continue;
            }

            if (ring->seq.load(std::memory_order_acquire) != seq1) {
                region->ReleaseChunk(handle);
                counters_->dropped_frames.fetch_add(1U, std::memory_order_relaxed);
                ++next_seq;
                continue;
            }

            ++next_seq;

            ShmChunkHeader* chunk = region->ChunkAtHandle(handle);
            FrameHeader header{};
            auto dec_res = DecodeFrameHeader(
                axon::core::ConstByteSpan(chunk->header_bytes, kFrameHeaderSize), header);
            if (!dec_res.HasValue() || header.payload_size > region->TierPayloadCapacity(handle)) {
                region->ReleaseChunk(handle);
                counters_->dropped_frames.fetch_add(1U, std::memory_order_relaxed);
                continue;
            }

            if (header.type != FrameType::kHeartbeat) {
                DispatchChunkZeroCopy(region, handle, header);
            }

            region->ReleaseChunk(handle);
        }
    }

    /// @brief 端到端零拷贝扇出：同步与异步订阅者直接读取共享内存 Chunk，全程 0 memcpy、0 堆分配。
    void DispatchChunkZeroCopy(const std::shared_ptr<ShmRegion>& region, std::uint32_t handle,
                               const FrameHeader& header) noexcept {
        axon::core::StaticVector<std::shared_ptr<ShmSubscriptionSlot>, kMaxInlineMatchedSlots>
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
                        counters_->dropped_frames.fetch_add(1U, std::memory_order_relaxed);
                        return;
                    }
                }
            }
        }

        if (inline_slots.Empty() && overflow_slots.empty()) {
            return;
        }

        ShmChunkHeader* chunk = region->ChunkAtHandle(handle);
        const axon::core::ConstByteSpan direct_payload =
            header.payload_size == 0U
                ? axon::core::ConstByteSpan{}
                : axon::core::ConstByteSpan(region->PayloadAt(chunk), header.payload_size);

        if (async_count > 0U) {
            chunk->ref_count.fetch_add(async_count, std::memory_order_acq_rel);
        }

        auto dispatch_one = [this, &region, handle, &header, direct_payload, pool_available,
                             loop_available](
                                const std::shared_ptr<ShmSubscriptionSlot>& slot) noexcept {
            const bool use_pool =
                (slot->dispatch_mode == DispatchMode::kThreadPool && pool_available);
            const bool use_loop =
                (slot->dispatch_mode != DispatchMode::kInline && !use_pool && loop_available);

            if (!use_pool && !use_loop) {
                InvokeShmSlot(slot, header, direct_payload, counters_);
                return;
            }

            ShmDispatchNode* node =
                dispatch_pool_->Acquire(region, handle, header, slot, counters_);
            if (node == nullptr) {
                counters_->dropped_frames.fetch_add(1U, std::memory_order_relaxed);
                region->ReleaseChunk(handle);
                return;
            }

            auto task = [node]() noexcept { node->Execute(); };
            static_assert(sizeof(task) <= sizeof(void*) * 2U,
                          "SHM async dispatch lambda must fit inside std::function SBO");

            const auto res =
                use_pool ? pool_->Submit(std::move(task)) : loop_->Post(std::move(task));
            if (!res.HasValue()) {
                counters_->dropped_frames.fetch_add(1U, std::memory_order_relaxed);
                dispatch_pool_->Release(node);
                region->ReleaseChunk(handle);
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
    std::shared_ptr<ShmCounters> counters_{};
    std::shared_ptr<ShmDispatchPool> dispatch_pool_{};

    axon::osal::Mutex lifecycle_mutex_{};
    mutable axon::osal::RwLock region_lock_{};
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
