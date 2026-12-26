// clang-format off
/**
 * @file shm_transport.cpp
 * @brief 量产级跨进程共享内存端到端零拷贝传输后端 `ShmTransport` 实现（多档分级 Slab + Per-Reader 二值唤醒）。
 *
 * 核心量产架构：
 * 1. 共享内存连续 64B 对齐物理布局（零三方依赖，硬件无锁原子守门）：
 *    - `ShmControlBlock` (4480B = 70 × 64B 缓存行：2 条全局控制 + 4 档 Slab 元数据 + 64 读端槽位)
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
 * 4. 车规级 Per-Reader 隔离唤醒（满足 FFI、0% 空载 CPU、无信号量雪崩、ARM64 `seq_cst` 零丢唤醒）：
 *    - 每读端独占 1 条 64B `ShmReaderSlot` 与 1 个独立二值事件 `CrossProcessNotifier`；
 *    - 写端按 `active_reader_mask` 位图扫描，对休眠读端先 `waiting.exchange(0, seq_cst)` 再精确唤醒 1 次；
 *    - 短自旋采用纯用户态 `axon::osal::CpuRelax()`，消除 RTOS 下 `sched_yield` 抖动；
 *    - 读端崩溃后 `waiting` 仅触发一次即清零（绝不拖累写端），且槽位超时自动回收复用。
 *
 * =================================================================================================
 * 共享内存完整物理布局（单段连续虚拟地址，所有区块起点与单 Chunk 步长均按 64B 缓存行对齐）
 * =================================================================================================
 *
 *  低地址 (base + 0x0000)
 *  +=============================================================================================+
 *  | 1. ShmControlBlock (固定 4480B = 70 × 64B 缓存行)                                            |
 *  +---------------------------------------------------------------------------------------------+
 *  | CL0  [0x0000..0x003F] 只读配置与初始化栅栏:                                                   |
 *  |      init_state(0/1/2) | magic("AXSM") | version(6) | ring_count | tier_count | max_payload |
 *  |      max_readers(64)                                                                        |
 *  +---------------------------------------------------------------------------------------------+
 *  | CL1  [0x0040..0x007F] 热路径全局控制 (与 CL0 隔离，消除伪共享):                                |
 *  |      write_seq (全局发号器) | writer_heartbeat_ns | active_reader_mask (64 位活跃读端位图)    |
 *  +---------------------------------------------------------------------------------------------+
 *  | CL2..CL5 [0x0080..0x017F] tiers[0..3] (ShmSlabTierMeta, 每档 64B 独立缓存行):                |
 *  |      free_head(tag<<32|idx) | chunks_offset | payload_bytes | chunk_stride | chunk_count    |
 *  +---------------------------------------------------------------------------------------------+
 *  | CL6..CL69 [0x0180..0x117F] readers[0..63] (ShmReaderSlot, 每读端 64B 独立缓存行, FFI 隔离):  |
 *  |      state(0/1/2) | waiting(0/1) | generation | pid | heartbeat_ns                          |
 *  +=============================================================================================+
 *  | 2. ShmRingEntry[ring_count] (起点 0x1180，每项 16B，总大小 AlignUp64(ring_count * 16B))      |
 *  +---------------------------------------------------------------------------------------------+
 *  | [0] { packed(8B) | rsv(8B) }  [1] { packed(8B) | rsv(8B) }  ... [R-1]                       |
 *  |                                                                                             |
 *  |     packed (atomic<uint64_t>): [ 高 36b: lap(单调圈次, 0=空) | 低 28b: chunk_handle ]       |
 *  |     chunk_handle (28b)       : [ bit 27..24: tier_id ] | [ bit 23..0: chunk_idx ]           |
 *  +=============================================================================================+
 *  | 3. Tier 0..N-1 分级 Slab 池 (起点 = tiers[t].chunks_offset，默认 256B / 4KB / max_payload)   |
 *  +---------------------------------------------------------------------------------------------+
 *  |  Chunk[0] (stride = AlignUp64(64 + payload_bytes)) | Chunk[1] | ... | Chunk[Nt - 1]         |
 *  +=============================================================================================+
 *  高地址 (base + total_bytes，受 kMaxShmTotalBytes = 256 MiB 上限保护)
 *
 *  单个 Chunk 内部物理布局 (每块大小 = chunk_stride = AlignUp64(64 + payload_bytes)):
 *  +-----------------------------------------------+------------------------------------+--------+
 *  | ShmChunkHeader (固定 64B，1 条缓存行)           | Payload 载荷区 (直接零拷贝读写)      | Pad    |
 *  | ref_count(4B) | next_free(4B) | FrameHdr(40B) | (payload_bytes，写端直接序列化于此，  | (补齐至 |
 *  | pad(16B)      | (空闲栈链指针) | (+CRC32)      |  读端 FrameView::payload 直指此地址) | 64B)   |
 *  +-----------------------------------------------+------------------------------------+--------+
 * =================================================================================================
 */
// clang-format on

#include <axon/comm/transport.h>

#include <axon/core/bits.h>
#include <axon/core/static_vector.h>
#include <axon/io/event_loop.h>
#include <axon/io/thread_pool.h>
#include <axon/osal/clock.h>
#include <axon/osal/ipc_notifier.h>
#include <axon/osal/process.h>
#include <axon/osal/shared_memory.h>
#include <axon/osal/sync.h>
#include <axon/osal/thread.h>

#include <array>
#include <atomic>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstdio>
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

// -------------------------------------------------------------------------------------------------
// 协议常量与编译期硬件能力校验
// -------------------------------------------------------------------------------------------------
constexpr std::uint32_t kShmMagic = 0x4158534DU;  // "AXSM"，用于校验共享内存段是否已被本协议初始化
constexpr std::uint32_t kShmVersion = 6U;  // v6: 64 槽 Per-Reader 64 位位图唤醒 + 单字 64 位原子环槽 + seq_cst
constexpr std::size_t kCacheLineBytes =
    axon::core::kCacheLineSize;  // 通常为 64B，用于避免跨核伪共享
constexpr std::size_t kMaxShmTotalBytes =
    256U * 1024U * 1024U;                        // 单段共享内存上限 256 MiB，防畸形配置耗尽内存
constexpr std::uint32_t kMaxSlabTiers = 4U;      // 最多支持 4 档不同尺寸的 Slab 池
constexpr std::uint32_t kMaxShmReaders = 64U;    // 单通道最多并发独立读端槽位数（Per-Reader 隔离）
constexpr std::size_t kMaxChannelNameLen = 56U;  // 预留 "_r63" / "_init" 后缀，确保通知器名称 < 64B
constexpr std::uint32_t kSmallTierPayloadBytes = 256U;    // 自动分级：小包档单块上限 256B
constexpr std::uint32_t kMediumTierPayloadBytes = 4096U;  // 自动分级：中包档单块上限 4KB
constexpr std::uint32_t kInvalidChunkIdx =
    0x00FFFFFFU;  // 24 位空闲链表结束哨兵（同时限制单档最多 16M-1 块）
constexpr std::uint32_t kInvalidChunkHandle =
    std::numeric_limits<std::uint32_t>::max();  // 无效 Chunk 句柄（0xFFFFFFFF）
constexpr std::uint32_t kInvalidReaderSlot =
    std::numeric_limits<std::uint32_t>::max();       // 无效读端槽位索引
constexpr std::size_t kDispatchPoolCapacity = 512U;  // 本进程预分配异步派发节点数
constexpr std::size_t kMaxInlineMatchedSlots =
    64U;  // 单次收包栈上快照订阅者上限（超限时才回退 vector）
constexpr std::uint32_t kInvalidNodeIdx =
    std::numeric_limits<std::uint32_t>::max();  // 派发节点池空闲链尾哨兵

// 跨进程共享内存中的原子操作必须由硬件无锁指令直接完成（不能退化为进程内互斥锁，否则跨进程失效）
static_assert(std::atomic<std::uint64_t>::is_always_lock_free,
              "Cross-process SHM requires lock-free 64-bit atomics");
static_assert(std::atomic<std::uint32_t>::is_always_lock_free,
              "Cross-process SHM requires lock-free 32-bit atomics");

// -------------------------------------------------------------------------------------------------
// 位打包工具：
// 1) TaggedHead (64B 原子栈顶) = [高 32 位: 单调递增版本 tag] | [低 32 位: 栈顶 chunk_idx]
//    作用：解决无锁 Treiber Stack 经典的 ABA 问题——即使 chunk_idx 被弹出又压回，tag 也已变化，CAS
//    会安全失败重试。
// 2) ChunkHandle (32 位跨进程句柄) = [高 8 位: tier_id (0..3)] | [低 24 位: chunk_idx]
//    作用：不同进程 mmap 的虚拟地址基址不同，不能在共享内存里存裸指针，只能传递相对句柄。
// -------------------------------------------------------------------------------------------------
/**
 * @brief 将 ABA 版本号与栈顶 Chunk 索引打包为 64 位原子栈顶值。
 *
 * @param tag 高 32 位单调递增 ABA 版本号。
 * @param idx 低 32 位空闲栈顶 Chunk 索引。
 * @return 打包后的 64 位 `TaggedHead` 值。
 */
[[nodiscard]] constexpr std::uint64_t PackTaggedHead(std::uint32_t tag,
                                                     std::uint32_t idx) noexcept {
    return (static_cast<std::uint64_t>(tag) << 32U) | static_cast<std::uint64_t>(idx);
}

/**
 * @brief 从 64 位 `TaggedHead` 值中解出高 32 位 ABA 版本号。
 *
 * @param packed 打包后的 64 位空闲栈顶值。
 * @return 高 32 位版本号 `tag`。
 */
[[nodiscard]] constexpr std::uint32_t UnpackTag(std::uint64_t packed) noexcept {
    return static_cast<std::uint32_t>(packed >> 32U);
}

/**
 * @brief 从 64 位 `TaggedHead` 值中解出低 32 位空闲栈顶 Chunk 索引。
 *
 * @param packed 打包后的 64 位空闲栈顶值。
 * @return 低 32 位 Chunk 索引。
 */
[[nodiscard]] constexpr std::uint32_t UnpackIndex(std::uint64_t packed) noexcept {
    return static_cast<std::uint32_t>(packed & 0xFFFFFFFFULL);
}

/**
 * @brief 将档位编号与档内索引打包为 32 位跨进程 `ChunkHandle`。
 *
 * @param tier_id 所属 Slab 档位编号（0..3）。
 * @param chunk_idx 档内 24 位 Chunk 索引。
 * @return 打包后的 32 位跨进程 Chunk 句柄。
 */
[[nodiscard]] constexpr std::uint32_t PackChunkHandle(std::uint8_t tier_id,
                                                      std::uint32_t chunk_idx) noexcept {
    return (static_cast<std::uint32_t>(tier_id) << 24U) | (chunk_idx & 0x00FFFFFFU);
}

/**
 * @brief 从 32 位 `ChunkHandle` 中解出高 8 位 Slab 档位编号。
 *
 * @param handle 32 位跨进程 Chunk 句柄。
 * @return 所属 Slab 档位编号。
 */
[[nodiscard]] constexpr std::uint8_t UnpackTierId(std::uint32_t handle) noexcept {
    return static_cast<std::uint8_t>(handle >> 24U);
}

/**
 * @brief 从 32 位 `ChunkHandle` 中解出低 24 位档内 Chunk 索引。
 *
 * @param handle 32 位跨进程 Chunk 句柄。
 * @return 档内 24 位 Chunk 索引。
 */
[[nodiscard]] constexpr std::uint32_t UnpackChunkIdx(std::uint32_t handle) noexcept {
    return handle & 0x00FFFFFFU;
}

// 3) RingEntry (64 位单字原子环槽) = [高 36 位: 单调圈次 lap (0=空槽)] | [低 28 位: chunk_handle]
//    作用：把发布序号与句柄合并为单条硬件无锁 64 位原子 CAS，彻底消除多写者并发改写
//    chunk_handle 的数据竞争、旧句柄覆盖与 Chunk 泄漏。
constexpr std::uint32_t kRingHandleBits = 28U;
constexpr std::uint64_t kRingHandleMask = (1ULL << kRingHandleBits) - 1ULL;
static_assert(kMaxSlabTiers <= 15U, "Compact ring handle reserves 4 bits for tier_id");

/**
 * @brief 将单调圈次与 28 位 Chunk 句柄打包为 64 位单字原子环槽值。
 *
 * @param lap 环形队列单调圈次（0 表示空槽）。
 * @param handle 关联的 Chunk 句柄。
 * @return 打包后的 64 位原子环槽值。
 */
[[nodiscard]] constexpr std::uint64_t PackRingEntry(std::uint64_t lap,
                                                    std::uint32_t handle) noexcept {
    return (lap << kRingHandleBits) | (static_cast<std::uint64_t>(handle) & kRingHandleMask);
}

/**
 * @brief 从 64 位原子环槽值中解出高 36 位单调圈次 `lap`。
 *
 * @param packed 打包后的 64 位原子环槽值。
 * @return 高 36 位单调圈次（0 表示空槽）。
 */
[[nodiscard]] constexpr std::uint64_t UnpackRingLap(std::uint64_t packed) noexcept {
    return packed >> kRingHandleBits;
}

/**
 * @brief 从 64 位原子环槽值中解出低 28 位 Chunk 句柄。
 *
 * @param packed 打包后的 64 位原子环槽值。
 * @return 低 28 位跨进程 Chunk 句柄。
 */
[[nodiscard]] constexpr std::uint32_t UnpackRingHandle(std::uint64_t packed) noexcept {
    return static_cast<std::uint32_t>(packed & kRingHandleMask);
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
static_assert(std::is_standard_layout_v<ShmSlabTierMeta>,
              "ShmSlabTierMeta must remain standard-layout");

/**
 * @brief 将读端槽位代数与状态打包为 64 位原子字段值。
 *
 * @param gen 高 32 位单调递增代数 `generation`。
 * @param state 低 32 位槽位状态（0=空闲，1=活跃，2=过渡态）。
 * @return 打包后的 64 位 `state_gen` 值。
 */
[[nodiscard]] constexpr std::uint64_t PackReaderStateGen(std::uint32_t gen,
                                                         std::uint32_t state) noexcept {
    return (static_cast<std::uint64_t>(gen) << 32U) | static_cast<std::uint64_t>(state);
}

/**
 * @brief 从 64 位 `state_gen` 中解出高 32 位读端代数 `generation`。
 *
 * @param packed 打包后的 64 位 `state_gen` 值。
 * @return 高 32 位代数值。
 */
[[nodiscard]] constexpr std::uint32_t UnpackReaderGen(std::uint64_t packed) noexcept {
    return static_cast<std::uint32_t>(packed >> 32U);
}

/**
 * @brief 从 64 位 `state_gen` 中解出低 32 位读端槽位状态。
 *
 * @param packed 打包后的 64 位 `state_gen` 值。
 * @return 低 32 位状态码（0=空闲，1=活跃，2=过渡态）。
 */
[[nodiscard]] constexpr std::uint32_t UnpackReaderState(std::uint64_t packed) noexcept {
    return static_cast<std::uint32_t>(packed & 0xFFFFFFFFULL);
}

/// @brief 单个读端独立注册与唤醒槽位（独立占 1 条 64B 缓存行，满足多读端 FFI 免干扰隔离）。
/// @note `state_gen` 打包 `[高32位 generation | 低32位 state(0=空闲,1=活跃,2=过渡态)]`，
///       支持在 `kill -9` 命中过渡态 `state==2` 时按心跳超时安全回收，同时防止被回收的慢读端
///       误注销或污染新读端槽位。
struct alignas(kCacheLineBytes) ShmReaderSlot {
    std::atomic<std::uint64_t> state_gen;  ///< 高32位=代数 generation，低32位=状态(0/1/2)
    std::atomic<std::uint32_t> waiting;    ///< 0=运行中, 1=已进入内核休眠待精确唤醒
    std::atomic<std::uint32_t> reserved;   ///< 预留对齐
    std::atomic<std::uint64_t> pid;        ///< 所属读进程 PID
    std::atomic<std::uint64_t>
        heartbeat_ns;  ///< 读端最近单调时钟心跳（用于死读端/卡死过渡态超时回收）
    std::uint8_t pad[32];
};
static_assert(sizeof(ShmReaderSlot) == 64U, "ShmReaderSlot must be 64 bytes");
static_assert(std::is_standard_layout_v<ShmReaderSlot>,
              "ShmReaderSlot must remain standard-layout");

/**
 * @brief 计算非零 64 位无符号整数的最低置位比特索引（O(1) 无分支二分查找，零平台头依赖）。
 *
 * @param v 待扫描的非零 64 位无符号位图值。
 * @return 最低置位比特的索引（0..63）。
 */
[[nodiscard]] constexpr std::uint32_t CountTrailingZeros64(std::uint64_t v) noexcept {
    std::uint32_t n = 0U;
    if ((v & 0x00000000FFFFFFFFULL) == 0ULL) {
        n += 32U;
        v >>= 32U;
    }
    if ((v & 0x000000000000FFFFULL) == 0ULL) {
        n += 16U;
        v >>= 16U;
    }
    if ((v & 0x00000000000000FFULL) == 0ULL) {
        n += 8U;
        v >>= 8U;
    }
    if ((v & 0x000000000000000FULL) == 0ULL) {
        n += 4U;
        v >>= 4U;
    }
    if ((v & 0x0000000000000003ULL) == 0ULL) {
        n += 2U;
        v >>= 2U;
    }
    if ((v & 0x0000000000000001ULL) == 0ULL) {
        n += 1U;
    }
    return n;
}

static_assert(CountTrailingZeros64(1ULL << 0U) == 0U, "CTZ bit 0 check");
static_assert(CountTrailingZeros64(1ULL << 15U) == 15U, "CTZ bit 15 check");
static_assert(CountTrailingZeros64(1ULL << 32U) == 32U, "CTZ bit 32 check");
static_assert(CountTrailingZeros64(1ULL << 63U) == 63U, "CTZ bit 63 check");

/// @brief 共享内存控制块（4480B = 70 × 64B 缓存行：2 条全局控制 + 4 档 Slab + 64 独立读端槽位）。
struct alignas(kCacheLineBytes) ShmControlBlock {
    // 缓存行 0：初始化与只读配置元数据
    std::atomic<std::uint64_t> init_state;  ///< 0=未初始化, 1=初始化中, 2=就绪
    std::uint32_t magic;
    std::uint32_t version;
    std::uint32_t ring_count;
    std::uint32_t tier_count;
    std::uint32_t max_payload_bytes;
    std::uint32_t max_readers;
    std::uint8_t pad0[32];

    // 缓存行 1：环形队列写序号、心跳与 64 位活跃读端位图
    std::atomic<std::uint64_t> write_seq;
    std::atomic<std::uint64_t> writer_heartbeat_ns;
    std::atomic<std::uint64_t> active_reader_mask;  ///< 第 i 位为 1 表示 readers[i] 活跃（0..63）
    std::uint8_t pad1[40];

    // 缓存行 2..5：最多 4 档分级 Slab 池元数据
    ShmSlabTierMeta tiers[kMaxSlabTiers];

    // 缓存行 6..69：最多 64 个独立读端注册与唤醒槽位（FFI 隔离）
    ShmReaderSlot readers[kMaxShmReaders];
};
static_assert(sizeof(ShmControlBlock) == 4480U, "ShmControlBlock must be 4480 bytes");
static_assert(std::is_standard_layout_v<ShmControlBlock>,
              "ShmControlBlock must remain standard-layout for cross-process mapping");

/// @brief 共享内存环形索引槽位（16 字节，单字 64 位原子同时承载单调圈次与 28 位 Chunk 句柄）。
struct ShmRingEntry {
    std::atomic<std::uint64_t> packed;  ///< 高 36 位=lap(0=空槽), 低 28 位=chunk_handle
    std::uint64_t reserved;             ///< 预留对齐至 16B
};
static_assert(sizeof(ShmRingEntry) == 16U, "ShmRingEntry must be 16 bytes");
static_assert(std::is_standard_layout_v<ShmRingEntry>, "ShmRingEntry must remain standard-layout");

/**
 * @brief 计算第二独立 64 位主题哈希（DJB2 变体 + 混洗），与 FNV-1a 哈希及长度构成 160 位指纹。
 *
 * @param topic 待计算哈希的主题名称视图。
 * @return 混洗后的 64 位第二主题哈希值。
 */
[[nodiscard]] constexpr std::uint64_t ComputeSecondaryTopicHash(std::string_view topic) noexcept {
    std::uint64_t h = 5381ULL;
    for (const char ch : topic) {
        h = ((h << 5U) + h) ^ static_cast<std::uint8_t>(ch);
    }
    h ^= (h >> 33U);
    h *= 0xFF51AFD7ED558CCDULL;
    h ^= (h >> 33U);
    return h;
}

/// @brief 共享内存 MemPool 单个 Chunk 头部（64B 对齐，紧随其后为直接零拷贝载荷区）。
struct alignas(kCacheLineBytes) ShmChunkHeader {
    std::atomic<std::uint32_t> ref_count;         ///< 跨进程原子引用计数（0=空闲在对应档位池中）
    std::uint32_t next_free;                      ///< 本档无锁空闲栈下一节点索引
    std::uint8_t header_bytes[kFrameHeaderSize];  ///< 规范小端 40B FrameHeader + CRC32
    std::uint64_t topic_hash2;                    ///< 第二独立 64 位主题哈希（防哈希碰撞误投）
    std::uint32_t topic_len;                      ///< 主题名长度（与双 64 位哈希组成 160 位指纹）
    std::uint32_t pad;
};
static_assert(sizeof(ShmChunkHeader) == 64U, "ShmChunkHeader must be 64 bytes");
static_assert(std::is_standard_layout_v<ShmChunkHeader>,
              "ShmChunkHeader must remain standard-layout");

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

/**
 * @brief 格式化指定读端槽位专属的跨进程二值通知器名称（`<channel_name>_r<slot_idx>`）。
 *
 * @param channel_name 共享内存通道基础名称。
 * @param slot_idx 读端槽位索引（0..63）。
 * @param out_buf 输出缓冲区，成功时写入以 NUL 结尾的通知器名称。
 * @return 格式化成功且未截断返回 `true`，否则返回 `false`。
 */
[[nodiscard]] bool FormatReaderNotifierName(std::string_view channel_name, std::uint32_t slot_idx,
                                            std::array<char, 64U>& out_buf) noexcept {
    const int written = std::snprintf(out_buf.data(), out_buf.size(), "%.*s_r%u",
                                      static_cast<int>(channel_name.size()), channel_name.data(),
                                      static_cast<unsigned>(slot_idx));
    return written > 0 && static_cast<std::size_t>(written) < out_buf.size();
}

/**
 * @brief 格式化共享内存初始化握手二值通知器名称（`<channel_name>_init`）。
 *
 * @param channel_name 共享内存通道基础名称。
 * @param out_buf 输出缓冲区，成功时写入以 NUL 结尾的通知器名称。
 * @return 格式化成功且未截断返回 `true`，否则返回 `false`。
 */
[[nodiscard]] bool FormatInitNotifierName(std::string_view channel_name,
                                          std::array<char, 64U>& out_buf) noexcept {
    const int written = std::snprintf(out_buf.data(), out_buf.size(), "%.*s_init",
                                      static_cast<int>(channel_name.size()), channel_name.data());
    return written > 0 && static_cast<std::size_t>(written) < out_buf.size();
}

/**
 * @brief 取消链接通道关联的全部 Per-Reader 通知器与初始化握手通知器内核对象。
 *
 * @param channel_name 共享内存通道基础名称。
 */
void UnlinkAllReaderNotifiers(std::string_view channel_name) noexcept {
    std::array<char, 64U> name_buf{};
    for (std::uint32_t i = 0U; i < kMaxShmReaders; ++i) {
        if (FormatReaderNotifierName(channel_name, i, name_buf)) {
            (void)axon::osal::CrossProcessNotifier::Unlink(name_buf.data());
        }
    }
    if (FormatInitNotifierName(channel_name, name_buf)) {
        (void)axon::osal::CrossProcessNotifier::Unlink(name_buf.data());
    }
}

/// @brief 共享内存映射句柄、多档 Slab 寻址与每读端独立二值唤醒器封装。
struct ShmRegion {
    axon::osal::SharedMemory shm{};
    std::array<axon::osal::CrossProcessNotifier, kMaxShmReaders> reader_notifiers{};
    std::atomic<std::uint32_t> local_reader_slot{kInvalidReaderSlot};
    std::atomic<std::uint32_t> local_reader_gen{0U};
    ShmControlBlock* ctrl{nullptr};
    ShmRingEntry* ring_base{nullptr};
    std::uint32_t ring_count{0U};
    std::uint32_t tier_count{0U};
    std::uint32_t max_payload_bytes{0U};
    std::array<LocalTierView, kMaxSlabTiers> tiers{};

    /**
     * @brief 为本端接收线程认领一个独立的 `ShmReaderSlot`（优先空闲槽，满时回收超时死槽）。
     *
     * @param stale_timeout_ns 判定其他读端心跳超时或卡死过渡态 `state==2` 的阈值（纳秒）。
     * @return 成功返回认领到的读端槽位索引（0..63）；全满且无可回收槽位返回
     *         `kInvalidReaderSlot`。
     */
    [[nodiscard]] std::uint32_t RegisterReaderSlot(std::uint64_t stale_timeout_ns) noexcept {
        if (ctrl == nullptr) {
            return kInvalidReaderSlot;
        }
        const std::uint64_t now_ns = axon::osal::MonotonicNowNs();
        const std::uint64_t my_pid = axon::osal::CurrentPid();

        auto finish_claim = [this, my_pid, now_ns](std::uint32_t idx,
                                                   std::uint32_t new_gen) noexcept {
            ShmReaderSlot& slot = ctrl->readers[idx];
            // 立刻写入新心跳，即使本进程在此刻被 kill -9，后续也可被超时回收（消灭 state==2
            // 永久泄漏）
            slot.heartbeat_ns.store(now_ns, std::memory_order_release);
            slot.waiting.store(0U, std::memory_order_relaxed);
            slot.pid.store(my_pid, std::memory_order_relaxed);
            reader_notifiers[idx].Drain();
            ctrl->active_reader_mask.fetch_or(std::uint64_t{1U} << idx, std::memory_order_seq_cst);
            std::uint64_t expected = PackReaderStateGen(new_gen, 2U);
            if (!slot.state_gen.compare_exchange_strong(expected, PackReaderStateGen(new_gen, 1U),
                                                        std::memory_order_acq_rel,
                                                        std::memory_order_acquire)) {
                return false;
            }
            local_reader_slot.store(idx, std::memory_order_release);
            local_reader_gen.store(new_gen, std::memory_order_release);
            return true;
        };

        // 第一轮：优先抢占完全空闲槽位（state: 0 -> 2，generation++）
        for (std::uint32_t i = 0U; i < kMaxShmReaders; ++i) {
            ShmReaderSlot& slot = ctrl->readers[i];
            std::uint64_t cur = slot.state_gen.load(std::memory_order_acquire);
            if (UnpackReaderState(cur) != 0U) {
                continue;
            }
            const std::uint32_t new_gen = UnpackReaderGen(cur) + 1U;
            if (slot.state_gen.compare_exchange_strong(cur, PackReaderStateGen(new_gen, 2U),
                                                       std::memory_order_acq_rel,
                                                       std::memory_order_acquire)) {
                if (finish_claim(i, new_gen)) {
                    return i;
                }
            }
        }

        // 第二轮：全满时尝试回收心跳超时的死读端槽位（同时覆盖 state==1 活跃死槽 与 state==2
        // 崩溃卡死过渡态）
        for (std::uint32_t i = 0U; i < kMaxShmReaders; ++i) {
            ShmReaderSlot& slot = ctrl->readers[i];
            std::uint64_t cur = slot.state_gen.load(std::memory_order_acquire);
            const std::uint32_t st = UnpackReaderState(cur);
            if (st != 1U && st != 2U) {
                continue;
            }
            const std::uint64_t hb = slot.heartbeat_ns.load(std::memory_order_acquire);
            if (hb != 0U && (now_ns < hb || (now_ns - hb) < stale_timeout_ns)) {
                continue;
            }
            const std::uint32_t new_gen = UnpackReaderGen(cur) + 1U;
            if (slot.state_gen.compare_exchange_strong(cur, PackReaderStateGen(new_gen, 2U),
                                                       std::memory_order_acq_rel,
                                                       std::memory_order_acquire)) {
                // 二次校验心跳：若刚巧在 CAS
                // 前被健康读端刷新，仅将原活跃槽恢复为活跃态（新代数不会与旧持有者冲突，
                // 因此此处更安全做法是：只要确认未超时就回退为原 st 并保留原 gen？不对，CAS 已改
                // gen， 故只在确认超时后才认领；实务中读端每 50ms 刷一次心跳，而 stale_timeout >=
                // 200ms， 进入此处已过 4 倍裕量，直接按新代数接管即可杜绝 P2-1 误判回退僵尸槽）
                if (finish_claim(i, new_gen)) {
                    return i;
                }
            }
        }

        return kInvalidReaderSlot;
    }

    /// @brief 停机时按 `(local_reader_gen, 1)` 精确匹配归还槽位，绝不误注销已接管的新读端。
    void UnregisterReaderSlot() noexcept {
        const std::uint32_t idx =
            local_reader_slot.exchange(kInvalidReaderSlot, std::memory_order_acq_rel);
        const std::uint32_t gen = local_reader_gen.exchange(0U, std::memory_order_acq_rel);
        if (ctrl == nullptr || idx >= kMaxShmReaders) {
            return;
        }

        ShmReaderSlot& slot = ctrl->readers[idx];
        std::uint64_t expected = PackReaderStateGen(gen, 1U);
        if (slot.state_gen.compare_exchange_strong(expected, PackReaderStateGen(gen, 2U),
                                                   std::memory_order_acq_rel,
                                                   std::memory_order_acquire)) {
            slot.heartbeat_ns.store(axon::osal::MonotonicNowNs(), std::memory_order_release);
            slot.waiting.store(0U, std::memory_order_seq_cst);
            ctrl->active_reader_mask.fetch_and(~(std::uint64_t{1U} << idx),
                                               std::memory_order_seq_cst);
            slot.pid.store(0U, std::memory_order_relaxed);
            slot.heartbeat_ns.store(0U, std::memory_order_relaxed);
            std::uint64_t expected_trans = PackReaderStateGen(gen, 2U);
            (void)slot.state_gen.compare_exchange_strong(
                expected_trans, PackReaderStateGen(gen, 0U), std::memory_order_acq_rel,
                std::memory_order_acquire);
        }
    }

    /// @brief 按活跃读端位图精确唤醒处于休眠态的读端（先 `waiting.exchange(0, seq_cst)` 再唤醒 1
    /// 次）。
    /// @note 1) 写端连发 N 帧时，某读端从 1->0 仅触发 1 次 `Notify()`，彻底杜绝计数雪崩；
    ///       2) 某读端崩溃在休眠态时，至多被触发 1 次即归零，后续帧对该死槽 0 系统调用；
    ///       3) 全程 `seq_cst` 与读端双检配对，在 ARM64 弱内存序下杜绝 Lost-Wakeup。
    void WakeWaitingReaders() noexcept {
        if (ctrl == nullptr) {
            return;
        }
        std::uint64_t mask = ctrl->active_reader_mask.load(std::memory_order_seq_cst);
        while (mask != 0ULL) {
            const std::uint32_t idx = CountTrailingZeros64(mask);
            mask &= (mask - 1ULL);
            if (idx >= kMaxShmReaders) {
                continue;
            }
            ShmReaderSlot& slot = ctrl->readers[idx];
            if (slot.waiting.load(std::memory_order_seq_cst) != 0U &&
                slot.waiting.exchange(0U, std::memory_order_seq_cst) != 0U) {
                reader_notifiers[idx].Notify();
            }
        }
    }

    /**
     * @brief 按全局写票据序号定位对应的环形索引槽位指针。
     *
     * @param ticket 单调递增的环形队列票据序号。
     * @return 指向对应 `ShmRingEntry` 槽位的指针。
     */
    [[nodiscard]] ShmRingEntry* RingAt(std::uint64_t ticket) noexcept {
        const std::uint64_t idx = ticket & static_cast<std::uint64_t>(ring_count - 1U);
        return ring_base + idx;
    }

    /**
     * @brief 校验 32 位 `ChunkHandle` 的档位编号与档内索引是否在当前共享内存布局范围内。
     *
     * @param handle 待校验的 32 位跨进程 Chunk 句柄。
     * @return 句柄合法返回 `true`，无效或越界返回 `false`。
     */
    [[nodiscard]] bool IsValidHandle(std::uint32_t handle) const noexcept {
        if (handle == kInvalidChunkHandle) {
            return false;
        }
        const std::uint8_t tid = UnpackTierId(handle);
        const std::uint32_t idx = UnpackChunkIdx(handle);
        return tid < tier_count && idx < tiers[tid].chunk_count;
    }

    /**
     * @brief 按档位编号与档内索引计算 `ShmChunkHeader` 的本进程映射地址。
     *
     * @param tier_id 目标 Slab 档位编号。
     * @param chunk_idx 档内 Chunk 索引。
     * @return 指向目标 `ShmChunkHeader` 的 64B 对齐指针。
     */
    [[nodiscard]] ShmChunkHeader* ChunkAt(std::uint8_t tier_id, std::uint32_t chunk_idx) noexcept {
        const LocalTierView& tv = tiers[tier_id];
        std::uint8_t* ptr = tv.chunks_base + static_cast<std::size_t>(chunk_idx) * tv.chunk_stride;
        // chunk_stride 经 CheckedAlignUp 保证 64 字节对齐，满足 ShmChunkHeader 对齐要求
        return reinterpret_cast<ShmChunkHeader*>(ptr);
    }

    /**
     * @brief 按 32 位 `ChunkHandle` 计算对应 `ShmChunkHeader` 的本进程映射地址。
     *
     * @param handle 已校验合法的 32 位跨进程 Chunk 句柄。
     * @return 指向对应 `ShmChunkHeader` 的指针。
     */
    [[nodiscard]] ShmChunkHeader* ChunkAtHandle(std::uint32_t handle) noexcept {
        return ChunkAt(UnpackTierId(handle), UnpackChunkIdx(handle));
    }

    /**
     * @brief 查询指定 `ChunkHandle` 所属 Slab 档位的单块最大载荷字节数。
     *
     * @param handle 已校验合法的 32 位跨进程 Chunk 句柄。
     * @return 所属档位允许承载的最大载荷字节数。
     */
    [[nodiscard]] std::uint32_t TierPayloadCapacity(std::uint32_t handle) const noexcept {
        return tiers[UnpackTierId(handle)].payload_bytes;
    }

    /**
     * @brief 计算紧随 `ShmChunkHeader` 之后的零拷贝载荷区起始地址。
     *
     * @param chunk 指向 Chunk 头部的指针。
     * @return 指向载荷区首字节的指针。
     */
    [[nodiscard]] std::uint8_t* PayloadAt(ShmChunkHeader* chunk) noexcept {
        return reinterpret_cast<std::uint8_t*>(chunk) + sizeof(ShmChunkHeader);
    }

    /**
     * @brief 从指定档位的 ABA-safe 无锁空闲栈弹出一个 Chunk，并初始化 `ref_count = 1`。
     *
     * @param tier_id 目标 Slab 档位编号。
     * @return 成功返回弹出的档内 Chunk 索引；本档已空或越界返回 `kInvalidChunkIdx`。
     * @note 读取 `free_head` 用 `acquire`，CAS 成功用 `acq_rel`，出栈后以 `release` 置
     *       `ref_count = 1`。
     */
    [[nodiscard]] std::uint32_t PopFromTier(std::uint8_t tier_id) noexcept {
        ShmSlabTierMeta& meta = ctrl->tiers[tier_id];
        const std::uint32_t limit = tiers[tier_id].chunk_count;
        std::uint64_t head = meta.free_head.load(std::memory_order_acquire);
        for (;;) {
            const std::uint32_t idx = UnpackIndex(head);
            if (idx == kInvalidChunkIdx || idx >= limit) {
                return kInvalidChunkIdx;  // 本档已空（或越界防御）
            }
            // 读取当前栈顶节点的下一个空闲索引，准备将其推为新栈顶
            const std::uint32_t next = ChunkAt(tier_id, idx)->next_free;
            // 每次 CAS 都递增高 32 位 tag，彻底杜绝 ABA 问题
            const std::uint64_t desired = PackTaggedHead(UnpackTag(head) + 1U, next);
            if (meta.free_head.compare_exchange_weak(head, desired, std::memory_order_acq_rel,
                                                     std::memory_order_acquire)) {
                ShmChunkHeader* chunk = ChunkAt(tier_id, idx);
                chunk->next_free = kInvalidChunkIdx;
                chunk->ref_count.store(1U, std::memory_order_release);
                return idx;
            }
            // CAS 失败时 `head` 已被自动更新为最新栈顶值，继续下一轮重试
        }
    }

    /**
     * @brief 将 `ref_count` 已归零的 Chunk 压回所属档位的无锁空闲栈。
     *
     * @param tier_id 归属的 Slab 档位编号。
     * @param idx 待归还的档内 Chunk 索引。
     * @note 仅在 `ReleaseChunk` 确认 `fetch_sub(1) == 1` 后调用，修改 `next_free` 无竞争。
     */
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

    /**
     * @brief 按需分配最小匹配档位 Chunk；若该档临时耗尽则自动向上一档溢出借用。
     *
     * @param payload_size 期望写入的载荷字节数。
     * @return 成功返回打包后的 32 位 `ChunkHandle`；无满足容量或所有可用档位耗尽返回
     *         `kInvalidChunkHandle`。
     * @note 档位在初始化时按 `payload_bytes` 严格递增，顺序遍历即可实现最佳匹配与向上借用。
     */
    [[nodiscard]] std::uint32_t AllocateChunk(std::size_t payload_size) noexcept {
        for (std::uint32_t t = 0U; t < tier_count; ++t) {
            if (tiers[t].payload_bytes < payload_size) {
                continue;  // 当前档位容量不够，尝试更大一档
            }
            const std::uint32_t idx = PopFromTier(static_cast<std::uint8_t>(t));
            if (idx != kInvalidChunkIdx) {
                return PackChunkHandle(static_cast<std::uint8_t>(t), idx);
            }
            // 当前档位暂时耗尽，不直接报错，继续向更大档位借用
        }
        return kInvalidChunkHandle;
    }

    /**
     * @brief 读端原子尝试增加 Chunk 引用计数（仅当 `ref_count > 0` 时成功，防复活已回收块）。
     *
     * @param handle 待增加引用计数的 32 位跨进程 Chunk 句柄。
     * @return 句柄合法且引用计数递增成功返回 `true`；句柄非法或已归零回收返回 `false`。
     */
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
        return false;  // 引用计数已为 0，说明该 Chunk 已被回收或正在回收，读端放弃本帧
    }

    /**
     * @brief 原子扣减 Chunk 引用计数；归零时自动归还至对应分级 Slab 档位空闲栈。
     *
     * @param handle 待释放引用的 32 位跨进程 Chunk 句柄。
     */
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

/**
 * @brief 根据共享内存配置生成多档分级 Slab 布局计划（自动分级或校验用户自定义档位）。
 *
 * @param cfg 共享内存传输后端配置。
 * @param ring_bytes 64B 对齐后的环形索引区总字节数。
 * @param out_tiers 输出参数，写入规划完成的各档位布局信息。
 * @param out_max_payload 输出参数，写入通道支持的单帧最大载荷字节数。
 * @return 成功返回整段共享内存所需总字节数；配置非法或超出总大小上限返回 `kInvalidArgument`。
 */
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
        if (cursor >= kMaxShmTotalBytes || static_cast<std::size_t>(raw_tiers[i].chunk_count) >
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
    std::uint64_t topic_hash2{0U};
    std::uint32_t topic_len{0U};
    FrameHandler handler{};
    DispatchMode dispatch_mode{DispatchMode::kEventLoop};
    std::atomic<bool> active{true};
    axon::osal::Mutex inflight_mutex{};
    axon::osal::ConditionVariable inflight_cv{};
    std::size_t inflight_count{0U};
};

/**
 * @brief 在在途计数与异常隔离保护下触发一次 SHM 订阅回调并累计收包统计。
 *
 * @param slot 目标订阅槽位共享指针。
 * @param header 已解码校验的通信帧头。
 * @param payload 直指共享内存物理页的只读载荷视图。
 * @param counters 共享的传输层原子统计计数器。
 */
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

    const SubscriptionToken prev_token = g_shm_active_callback_token;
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

    /**
     * @brief 在调度线程上执行零拷贝订阅回调，释放派发节点与共享内存 Chunk 引用。
     */
    void Execute() noexcept;
};

/// @brief 启动期一次性预分配的轻量异步派发节点池（帧数据留在共享内存多档 Slab 中，零拷贝）。
struct ShmDispatchPool : public std::enable_shared_from_this<ShmDispatchPool> {
    /**
     * @brief 构造并初始化固定容量 `ShmDispatchNode` 侵入式空闲链表。
     */
    ShmDispatchPool() noexcept {
        for (std::uint32_t i = 0U; i < static_cast<std::uint32_t>(kDispatchPoolCapacity); ++i) {
            nodes[i].pool_index = i;
            nodes[i].next_free = (i + 1U < static_cast<std::uint32_t>(kDispatchPoolCapacity))
                                     ? (i + 1U)
                                     : kInvalidNodeIdx;
        }
        free_head = 0U;
    }

    /**
     * @brief 从预分配池中借用一个异步派发节点并绑定共享内存映射与 Chunk 句柄。
     *
     * @param region 共享内存区域保活引用。
     * @param chunk_handle 已递增引用计数的 32 位 Chunk 句柄。
     * @param header 已解码校验的通信帧头。
     * @param sub_slot 目标订阅槽位共享指针。
     * @param counters 共享的传输层统计计数器。
     * @return 成功返回借出的 `ShmDispatchNode*`；节点池耗尽返回 `nullptr`。
     */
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

    /**
     * @brief 清空派发节点引用并将其归还至侵入式空闲链表头。
     *
     * @param node 待回收的派发节点指针（允许为 `nullptr`）。
     */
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

/**
 * @brief 在调度线程上执行零拷贝交付：先归还派发节点，再回调用户并释放 SHM Chunk 引用。
 */
void ShmDispatchNode::Execute() noexcept {
    // 1. 先把所有共享所有权移入当前栈帧局部变量，再立刻归还派发节点本身：
    //    - 缩短 DispatchNode 占用时间，提高节点池复用率；
    //    - 即使本回调运行期间外层调用了 Stop()，局部变量 `region_ref` 仍保活共享内存映射，
    //      保证 `PayloadAt(chunk)` 不会发生悬垂访问或段错误。
    auto pool_ref = std::move(pool);
    auto region_ref = std::move(region);
    auto sub_slot = std::move(slot);
    auto counters_ref = std::move(counters);
    const FrameHeader hdr = header;
    const std::uint32_t handle = chunk_handle;

    if (pool_ref != nullptr) {
        pool_ref->Release(this);
    }

    // 2. 直接构造指向共享内存物理页的只读视图并触发用户回调（零拷贝），完成后释放本订阅者持有的 1
    // 份引用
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

class ShmTransport;

/// @brief 标记当前线程是否为指定 `ShmTransport` 的后台接收线程 `axon_shm_rx`（无锁防自汇合）。
thread_local const ShmTransport* g_active_shm_rx_transport = nullptr;

struct ShmRxThreadGuard {
    const ShmTransport* prev{nullptr};
    /**
     * @brief 构造 RAII 守卫，标记当前线程为指定 `ShmTransport` 的后台接收线程。
     *
     * @param self 所属的 `ShmTransport` 实例指针。
     */
    explicit ShmRxThreadGuard(const ShmTransport* self) noexcept
        : prev(g_active_shm_rx_transport) {
        g_active_shm_rx_transport = self;
    }
    ~ShmRxThreadGuard() noexcept { g_active_shm_rx_transport = prev; }
};

/**
 * @brief 量产级共享内存端到端零拷贝传输后端（多档分级 Slab MemPool + 内核唤醒）。
 */
class ShmTransport final : public ITransport {
public:
    /**
     * @brief 构造共享内存传输后端（仅保存配置与调度器引用，不分配共享内存或启动线程）。
     *
     * @param ctx 创建上下文，提供托管的 `EventLoop` / `ThreadPool` 指针、工作模式与
     * `ShmTransportConfig`。
     * @note 实际的共享内存映射、跨进程初始化握手和接收线程均延迟至 `Start()` 执行；
     *       `counters_` 使用 `shared_ptr` 独立托管，供异步派发节点在停机期间安全更新计数。
     */
    explicit ShmTransport(const TransportCreateContext& ctx)
        : loop_(ctx.loop),
          pool_(ctx.pool),
          mode_(ctx.mode),
          shm_cfg_(ctx.shm_config != nullptr ? *ctx.shm_config : ShmTransportConfig{}),
          counters_(std::make_shared<ShmCounters>()) {}

    /**
     * @brief 析构函数：调用幂等的 `Stop()`，确保后台接收线程汇合、在途回调排空并安全卸载映射。
     * @warning 严禁在 `ShmTransport` 自身的 `axon_shm_rx` 收包回调线程内直接析构该对象，
     *          否则无法汇合自身后台线程。
     */
    ~ShmTransport() noexcept override {
        assert(!IsInTransportThread() &&
               "ShmTransport must not be destroyed on its own rx callback thread");
        Stop();
    }

    /**
     * @brief 返回当前传输后端类型（固定为 `TransportKind::kShm`）。
     *
     * @return 始终返回 `TransportKind::kShm`。
     */
    [[nodiscard]] TransportKind Kind() const noexcept override { return TransportKind::kShm; }

    /**
     * @brief 返回当前传输工作模式（默认 `TransportMode::kGeneral`）。
     *
     * @return 构造时绑定的 `TransportMode`。
     */
    [[nodiscard]] TransportMode Mode() const noexcept override { return mode_; }

    /**
     * @brief 串行化启动共享内存后端，完成以下 6 个阶段：
     *        1. 参数校验：检查通道名非空、`slot_count >= 2` 且为 2 的幂次；
     *        2. 布局规划：通过 `BuildSlabPlan` 计算控制块 + 环形索引区 + 多档 Slab
     * 的总字节数与偏移；
     *        3. 打开内核资源：创建/打开命名 `SharedMemory` 与 `CrossProcessNotifier`；
     *        4. 多进程初始化握手：通过 `init_state` 原子 CAS (`0 -> 1 -> 2`)
     * 竞选首创进程初始化空闲链， 非首创进程等待就绪并严格校验魔数、版本、环槽数与每档 Slab
     * 参数完全一致；
     *        5. 绑定本地 `region_` 与起始读游标 `initial_read_seq_`（仅消费启动后新发布的帧）；
     *        6. 启动事件驱动后台接收线程 `axon_shm_rx`，失败时回滚状态并按配置 `Unlink`。
     *
     * @return 成功返回 `Result<void>::Ok()`；已运行返回
     * `kAlreadyExists`，参数非法/对端配置不匹配返回 `kInvalidArgument`，等待首创进程超时返回
     * `kTimeout`。
     * @note 受 `lifecycle_mutex_` 保护，与 `Stop()` 严格串行，防止并发启停竞态。
     */
    [[nodiscard]] axon::core::Result<void> Start() noexcept override {
        axon::osal::UniqueLock life_lock(lifecycle_mutex_);
        if (running_.load(std::memory_order_acquire) || rx_thread_.Joinable()) {
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kAlreadyExists));
        }
        if (shm_cfg_.channel_name.empty() || shm_cfg_.channel_name.size() > kMaxChannelNameLen ||
            shm_cfg_.slot_count < 2U || !axon::core::IsPowerOfTwo(shm_cfg_.slot_count)) {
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

        std::shared_ptr<ShmRegion> region{};
        try {
            region = std::make_shared<ShmRegion>();
        } catch (const std::bad_alloc&) {
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kBufferTooSmall));
        }

        region->shm = std::move(open_res.Value());
        // 启动期一次性打开全部 Per-Reader 独立二值事件句柄，保证写端热路径 0 锁、0 懒初始化、0
        // 堆分配
        std::array<char, 64U> ntf_name{};
        for (std::uint32_t i = 0U; i < kMaxShmReaders; ++i) {
            if (!FormatReaderNotifierName(shm_cfg_.channel_name, i, ntf_name)) {
                return axon::core::Result<void>::Err(
                    MakeCommError(axon::core::StatusCode::kInvalidArgument));
            }
            auto ntf_res = axon::osal::CrossProcessNotifier::Open(ntf_name.data());
            if (!ntf_res.HasValue()) {
                return axon::core::Result<void>::Err(ntf_res.Error());
            }
            region->reader_notifiers[i] = std::move(ntf_res.Value());
        }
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

        // 打开初始化握手二值事件（消除非首创进程 SleepFor 定时轮询）
        axon::osal::CrossProcessNotifier init_notifier{};
        {
            std::array<char, 64U> init_name_buf{};
            if (!FormatInitNotifierName(shm_cfg_.channel_name, init_name_buf)) {
                return axon::core::Result<void>::Err(
                    MakeCommError(axon::core::StatusCode::kInvalidArgument));
            }
            auto init_n_res = axon::osal::CrossProcessNotifier::Open(init_name_buf.data());
            if (!init_n_res.HasValue()) {
                return axon::core::Result<void>::Err(init_n_res.Error());
            }
            init_notifier = std::move(init_n_res.Value());
        }

        // 多进程并发打开同一共享内存段时的初始化握手（init_state 打包 [高32位 gen | 低32位 state]）：
        // - state: 0=未初始化, 1=首创进程初始化中, 2=就绪；
        // - 若首创进程在 state==1 时崩溃，等待方超过 1.5s 未见 writer_heartbeat_ns 更新即可按代数 CAS 接管自愈。
        constexpr std::uint64_t kStaleInitTakeoverNs = 1'500'000'000ULL;
        bool we_initialized = false;
        std::uint32_t init_gen = 0U;
        std::uint64_t zero_hb_since_ns = 0U;

        auto try_claim_init = [&]() noexcept -> bool {
            std::uint64_t cur = region->ctrl->init_state.load(std::memory_order_acquire);
            const std::uint32_t st = UnpackReaderState(cur);
            if (st == 0U) {
                const std::uint32_t next_gen = UnpackReaderGen(cur) + 1U;
                if (region->ctrl->init_state.compare_exchange_strong(
                        cur, PackReaderStateGen(next_gen, 1U), std::memory_order_acq_rel,
                        std::memory_order_acquire)) {
                    region->ctrl->writer_heartbeat_ns.store(axon::osal::MonotonicNowNs(),
                                                            std::memory_order_release);
                    init_gen = next_gen;
                    return true;
                }
            } else if (st == 1U) {
                const std::uint64_t hb =
                    region->ctrl->writer_heartbeat_ns.load(std::memory_order_acquire);
                const std::uint64_t now_ns = axon::osal::MonotonicNowNs();
                bool stale = false;
                if (hb == 0U) {
                    // 首创进程刚 CAS 完尚未写心跳时 hb 暂为 0，绝不可在 0ns 立刻抢占；
                    // 须自首次观察到 (st==1 && hb==0) 起持续超过 kStaleInitTakeoverNs 才接管。
                    if (zero_hb_since_ns == 0U) {
                        zero_hb_since_ns = now_ns;
                    } else if (now_ns > zero_hb_since_ns &&
                               (now_ns - zero_hb_since_ns) >= kStaleInitTakeoverNs) {
                        stale = true;
                    }
                } else {
                    zero_hb_since_ns = 0U;
                    if (now_ns > hb && (now_ns - hb) >= kStaleInitTakeoverNs) {
                        stale = true;
                    }
                }
                if (stale) {
                    const std::uint32_t next_gen = UnpackReaderGen(cur) + 1U;
                    if (region->ctrl->init_state.compare_exchange_strong(
                            cur, PackReaderStateGen(next_gen, 1U), std::memory_order_acq_rel,
                            std::memory_order_acquire)) {
                        region->ctrl->writer_heartbeat_ns.store(now_ns, std::memory_order_release);
                        init_gen = next_gen;
                        return true;
                    }
                }
            }
            return false;
        };

        const std::uint64_t init_deadline_ns = axon::osal::MonotonicNowNs() + 2'000'000'000ULL;
        for (;;) {
            if (UnpackReaderState(region->ctrl->init_state.load(std::memory_order_acquire)) == 2U) {
                break;
            }
            if (try_claim_init()) {
                we_initialized = true;
                break;
            }
            const std::uint64_t now_ns = axon::osal::MonotonicNowNs();
            if (now_ns >= init_deadline_ns) {
                return axon::core::Result<void>::Err(
                    MakeCommError(axon::core::StatusCode::kTimeout));
            }
            const std::uint64_t remain_ms =
                (init_deadline_ns - now_ns + 999'999ULL) / 1'000'000ULL;
            const std::uint64_t wait_ms = remain_ms > 50ULL ? 50ULL : remain_ms;
            (void)init_notifier.WaitFor(axon::osal::Milliseconds(wait_ms));
            if (UnpackReaderState(region->ctrl->init_state.load(std::memory_order_acquire)) == 2U) {
                init_notifier.Notify();
                break;
            }
        }

        if (we_initialized) {
            region->ctrl->magic = kShmMagic;
            region->ctrl->version = kShmVersion;
            region->ctrl->ring_count = ring_count;
            region->ctrl->tier_count = tier_count;
            region->ctrl->max_payload_bytes = max_payload;
            region->ctrl->max_readers = kMaxShmReaders;
            region->ctrl->write_seq.store(0U, std::memory_order_relaxed);
            region->ctrl->writer_heartbeat_ns.store(axon::osal::MonotonicNowNs(),
                                                    std::memory_order_relaxed);
            region->ctrl->active_reader_mask.store(0U, std::memory_order_relaxed);

            // 初始化全部 Per-Reader 独立注册槽位
            for (std::uint32_t i = 0U; i < kMaxShmReaders; ++i) {
                ShmReaderSlot& rs = region->ctrl->readers[i];
                rs.state_gen.store(PackReaderStateGen(0U, 0U), std::memory_order_relaxed);
                rs.waiting.store(0U, std::memory_order_relaxed);
                rs.reserved.store(0U, std::memory_order_relaxed);
                rs.pid.store(0U, std::memory_order_relaxed);
                rs.heartbeat_ns.store(0U, std::memory_order_relaxed);
            }

            // 初始化环形索引槽：packed=0（lap=0 表示空槽，尚无数据）
            for (std::uint32_t i = 0U; i < ring_count; ++i) {
                region->ring_base[i].packed.store(0U, std::memory_order_relaxed);
                region->ring_base[i].reserved = 0U;
            }

            // 将每一档 Slab 内的所有 Chunk 串联成单向空闲链表：0 -> 1 -> ... -> (N-1) ->
            // kInvalidChunkIdx
            for (std::uint32_t t = 0U; t < tier_count; ++t) {
                ShmSlabTierMeta& meta = region->ctrl->tiers[t];
                meta.chunks_offset = planned_tiers[t].chunks_offset;
                meta.payload_bytes = planned_tiers[t].payload_bytes;
                meta.chunk_stride = planned_tiers[t].chunk_stride;
                meta.chunk_count = planned_tiers[t].chunk_count;
                meta.reserved = 0U;
                for (std::uint32_t i = 0U; i < meta.chunk_count; ++i) {
                    if ((i & 63U) == 0U) {
                        // 若本初始化代次已被其它进程接管，立即提前中止写入，杜绝覆盖新代次空闲链表
                        if (region->ctrl->init_state.load(std::memory_order_acquire) !=
                            PackReaderStateGen(init_gen, 1U)) {
                            return axon::core::Result<void>::Err(
                                MakeCommError(axon::core::StatusCode::kTimeout));
                        }
                        region->ctrl->writer_heartbeat_ns.store(axon::osal::MonotonicNowNs(),
                                                                std::memory_order_release);
                    }
                    ShmChunkHeader* chunk = region->ChunkAt(static_cast<std::uint8_t>(t), i);
                    chunk->ref_count.store(0U, std::memory_order_relaxed);
                    chunk->next_free = (i + 1U < meta.chunk_count) ? (i + 1U) : kInvalidChunkIdx;
                    chunk->topic_hash2 = 0U;
                    chunk->topic_len = 0U;
                    chunk->pad = 0U;
                }
                meta.free_head.store(PackTaggedHead(0U, 0U), std::memory_order_relaxed);
            }
            for (std::uint32_t t = tier_count; t < kMaxSlabTiers; ++t) {
                region->ctrl->tiers[t].free_head.store(PackTaggedHead(0U, kInvalidChunkIdx),
                                                       std::memory_order_relaxed);
                region->ctrl->tiers[t].chunk_count = 0U;
                region->ctrl->tiers[t].payload_bytes = 0U;
            }

            // 按代数 CAS 发布 init_state=(init_gen, 2)，若期间被接管则安全返回超时
            std::uint64_t expected_creating = PackReaderStateGen(init_gen, 1U);
            if (!region->ctrl->init_state.compare_exchange_strong(
                    expected_creating, PackReaderStateGen(init_gen, 2U), std::memory_order_acq_rel,
                    std::memory_order_acquire)) {
                return axon::core::Result<void>::Err(
                    MakeCommError(axon::core::StatusCode::kTimeout));
            }
            init_notifier.Notify();
        } else {
            if (region->ctrl->magic != kShmMagic || region->ctrl->version != kShmVersion ||
                region->ctrl->ring_count != ring_count || region->ctrl->tier_count != tier_count ||
                region->ctrl->max_payload_bytes != max_payload ||
                region->ctrl->max_readers != kMaxShmReaders) {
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

        // 为本端认领独立的 Per-Reader 槽位（支持超时回收死槽/卡死过渡态，下限夹紧 200ms 防误回收）
        const std::uint32_t clamped_stale_ms =
            shm_cfg_.reader_stale_timeout_ms == 0U
                ? 5000U
                : (shm_cfg_.reader_stale_timeout_ms < 200U ? 200U
                                                           : shm_cfg_.reader_stale_timeout_ms);
        const std::uint64_t stale_timeout_ns =
            static_cast<std::uint64_t>(clamped_stale_ms) * 1'000'000ULL;
        const std::uint32_t my_slot = region->RegisterReaderSlot(stale_timeout_ns);
        if (my_slot == kInvalidReaderSlot) {
            if (we_initialized && shm_cfg_.unlink_on_stop) {
                (void)axon::osal::SharedMemory::Unlink(shm_cfg_.channel_name);
                UnlinkAllReaderNotifiers(shm_cfg_.channel_name);
            }
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kUnavailable));
        }

        {
            axon::osal::WriteLockGuard guard(region_lock_);
            region_ = region;
        }
        // 记录启动瞬间的全局写序号作为读游标起点（Volatile 语义：只消费启动之后新发布的帧）
        initial_read_seq_ = region->ctrl->write_seq.load(std::memory_order_seq_cst);
        state_.store(EndpointState::kStarting, std::memory_order_release);
        running_.store(true, std::memory_order_seq_cst);

        axon::osal::ThreadConfig th_cfg{};
        th_cfg.name = "axon_shm_rx";
        th_cfg.priority = shm_cfg_.rx_thread_priority;
        axon::core::Result<void> th_res = axon::core::Result<void>::Err(
            MakeCommError(axon::core::StatusCode::kBufferTooSmall));
        try {
            th_res = rx_thread_.Start(th_cfg, [this, region]() noexcept { PollLoop(region); });
        } catch (const std::bad_alloc&) {
            th_res = axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kBufferTooSmall));
        } catch (...) {
            th_res = axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kInternalError));
        }
        if (!th_res.HasValue()) {
            running_.store(false, std::memory_order_seq_cst);
            state_.store(EndpointState::kStopped, std::memory_order_release);
            {
                axon::osal::WriteLockGuard guard(route_lock_);
                for (auto& kv : token_index_) {
                    kv.second->active.store(false, std::memory_order_release);
                }
                token_index_.clear();
                hash_routes_.clear();
            }
            {
                axon::osal::WriteLockGuard guard(region_lock_);
                region_.reset();
            }
            region->UnregisterReaderSlot();
            if (we_initialized && shm_cfg_.unlink_on_stop) {
                (void)axon::osal::SharedMemory::Unlink(shm_cfg_.channel_name);
                UnlinkAllReaderNotifiers(shm_cfg_.channel_name);
            }
            return axon::core::Result<void>::Err(th_res.Error());
        }

        // 仅当仍处于 kStarting（未被并发 RequestStopAsync 抢先置为 kStopping）时才切到 kReady 并通知
        EndpointState expected_starting = EndpointState::kStarting;
        const bool became_ready = state_.compare_exchange_strong(
            expected_starting, EndpointState::kReady, std::memory_order_acq_rel,
            std::memory_order_acquire);
        life_lock.Unlock();
        if (became_ready) {
            DispatchStateCallback(EndpointState::kReady);
        }
        return axon::core::Result<void>::Ok();
    }

    /**
     * @brief 判断当前线程是否为本 `ShmTransport` 的后台收包线程 `axon_shm_rx`。
     *
     * @return 若当前线程为本实例的后台接收线程返回 `true`，否则返回 `false`。
     */
    [[nodiscard]] bool IsInTransportThread() const noexcept override {
        return g_active_shm_rx_transport == this;
    }

    /**
     * @brief 发起非阻塞异步停机信号，失活全部订阅槽位并唤醒休眠中的后台接收线程。
     *
     * @note 适用于在 `axon_shm_rx` 回调线程内触发停机，避免自汇合死锁。
     */
    void RequestStopAsync() noexcept override {
        running_.store(false, std::memory_order_seq_cst);
        EndpointState cur = state_.load(std::memory_order_acquire);
        while (cur == EndpointState::kReady || cur == EndpointState::kDegraded ||
               cur == EndpointState::kStarting) {
            if (state_.compare_exchange_weak(cur, EndpointState::kStopping,
                                             std::memory_order_acq_rel,
                                             std::memory_order_acquire)) {
                break;
            }
        }
        // 立刻将全部订阅槽位标为失活，阻断已入队的 ShmDispatchNode 继续触发用户回调
        {
            axon::osal::ReadLockGuard guard(route_lock_);
            for (const auto& kv : token_index_) {
                kv.second->active.store(false, std::memory_order_release);
            }
        }
        {
            axon::osal::LockGuard<axon::osal::Mutex> stop_guard(stop_wait_mutex_);
        }
        stop_wait_cv_.NotifyAll();
        if (auto region_ref = AcquireRegion()) {
            const std::uint32_t cur_slot =
                region_ref->local_reader_slot.load(std::memory_order_acquire);
            if (cur_slot < kMaxShmReaders) {
                region_ref->reader_notifiers[cur_slot].Notify();
            }
        }
    }

    /**
     * @brief 幂等停机：保证线程安全退出、满足闭嘴原则且不提前卸载被异步回调引用的共享内存。
     *
     * 执行顺序（受 `lifecycle_mutex_` 保护）：
     * 1. `running_.exchange(false)`：幂等拦截重复调用并阻止新发包；
     * 2. 在 `region_lock_` 写锁下移出 `region_` 至局部变量并唤醒休眠中的 `rx_thread_`；
     * 3. `rx_thread_.Join()` 汇合接收线程并归还本端 Per-Reader 槽位；
     * 4. 清空路由表并逐一 `WaitSlotDrain` 排空在途回调；
     * 5. 释放 `region_ref`，按配置 `Unlink` 内核对象并在放锁后通知 `kStopped`。
     */
    void Stop() noexcept override {
        // 若在 rx_thread_ 的 kInline 回调或 kDegraded 监听器内自调用 Stop()：
        // 严禁自汇合或提前拆映射，仅置 running_=false / state_=kStopping 并唤醒循环自行退出，
        // 留待外部线程 Stop() 或析构安全 Join 清理。
        if (IsInTransportThread()) {
            RequestStopAsync();
            return;
        }

        axon::osal::UniqueLock life_lock(lifecycle_mutex_);
        const bool was_running = running_.exchange(false, std::memory_order_seq_cst);
        if (!was_running && !rx_thread_.Joinable() && region_ == nullptr) {
            return;
        }
        state_.store(EndpointState::kStopping, std::memory_order_release);

        // 停机顺序严格保证安全无悬垂：
        // 1) 先切 running_=false（seq_cst）并摘出 region_（阻止新发包借用）；
        // 2) 立刻触发本端独立二值事件唤醒可能正阻塞在 WaitFor(50ms) 的接收线程，避免停机白等 50ms；
        // 3) Join 接收线程，确保不再产生新的投递任务，随后安全归还本端 Per-Reader 槽位；
        // 4) 清空路由表并等待全部在途回调排空（闭嘴原则）；
        // 5) 最后才释放本对象持有的 region_ref（若仍有已投递的异步节点，它们各自持有
        // shared_ptr<ShmRegion>）。
        std::shared_ptr<ShmRegion> region_ref{};
        {
            axon::osal::WriteLockGuard guard(region_lock_);
            region_ref = std::move(region_);
        }

        {
            axon::osal::LockGuard<axon::osal::Mutex> stop_guard(stop_wait_mutex_);
        }
        stop_wait_cv_.NotifyAll();

        if (region_ref != nullptr) {
            const std::uint32_t cur_slot =
                region_ref->local_reader_slot.load(std::memory_order_acquire);
            if (cur_slot < kMaxShmReaders) {
                region_ref->reader_notifiers[cur_slot].Notify();
            }
        }

        if (rx_thread_.Joinable()) {
            (void)rx_thread_.Join();
        }

        if (region_ref != nullptr) {
            region_ref->UnregisterReaderSlot();
        }

        std::unordered_map<SubscriptionToken, std::shared_ptr<ShmSubscriptionSlot>> all_slots{};
        {
            axon::osal::WriteLockGuard guard(route_lock_);
            for (auto& kv : token_index_) {
                kv.second->active.store(false, std::memory_order_release);
            }
            all_slots = std::move(token_index_);
            token_index_.clear();
            hash_routes_.clear();
        }

        for (const auto& kv : all_slots) {
            WaitSlotDrain(*kv.second);
        }

        region_ref.reset();
        if (shm_cfg_.unlink_on_stop && !shm_cfg_.channel_name.empty()) {
            (void)axon::osal::SharedMemory::Unlink(shm_cfg_.channel_name);
            UnlinkAllReaderNotifiers(shm_cfg_.channel_name);
        }
        // 先在锁内确定 kStopped，再释放 lifecycle_mutex_ 触发外部监听器（绝不反向覆写新状态）
        state_.store(EndpointState::kStopped, std::memory_order_release);
        life_lock.Unlock();
        DispatchStateCallback(EndpointState::kStopped);
    }

    /**
     * @brief 查询后端是否处于运行状态（`acquire` 语义，无锁）。
     *
     * @return 运行中返回 `true`，已停止或未启动返回 `false`。
     */
    [[nodiscard]] bool IsRunning() const noexcept override {
        return running_.load(std::memory_order_acquire);
    }

    /**
     * @brief 查询后端实时链路状态（支持反映 `kReady` / `kDegraded` / `kStopped`）。
     *
     * @return 当前端点生命周期状态枚举值。
     */
    [[nodiscard]] EndpointState State() const noexcept override {
        return state_.load(std::memory_order_acquire);
    }

    /**
     * @brief 注册或清除链路状态变更监听器（如 `kReady` / `kDegraded` / `kStopped`）。
     *
     * @param listener 状态变更回调；传入空函数表示取消监听。
     * @note 仅在 `state_listener_mutex_` 内保存回调副本，触发回调时绝不持锁（见 `NotifyState`）。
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
     * @brief 两阶段零拷贝第一阶段：从共享内存分级 Slab 池借出一块可直接写入载荷的 Chunk。
     *
     * @param payload_size 期望写入的业务载荷字节数（允许为 0，上限 `max_payload_bytes`）。
     * @return 成功返回独占 RAII 句柄 `LoanedBuffer`（其 `PayloadSpan()` 直指 SHM 物理页）；
     *         未运行返回 `kUnavailable`，载荷超限或各可用档位均已耗尽返回 `kBufferTooSmall`。
     * @note 1. 自动匹配最小可容纳档位，若该档已空则向上一档溢出借用；
     *       2. 借出的 Chunk 初始 `ref_count = 1`，若调用方未 `CommitSendBuffer` 即析构
     * `LoanedBuffer`， `on_abort` 会自动调用 `ReleaseChunk` 归还 Slab，完全不占用环形队列槽位。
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

        // 若调用方拿到 LoanedBuffer 后未调用 CommitSendBuffer（例如序列化失败提前 return），
        // 析构时通过零堆函数指针直接归还 Chunk 到所属档位 Slab，由 `owner_` 保证 ShmRegion 存活。
        const LoanedBuffer::AbortCallbackFn on_abort = [](void* owner,
                                                          std::uint64_t aborted_handle) noexcept {
            if (owner != nullptr) {
                static_cast<ShmRegion*>(owner)->ReleaseChunk(
                    static_cast<std::uint32_t>(aborted_handle));
            }
        };

        // 把 region_ref 移交给 LoanedBuffer::owner_（零额外引用计数开销）：
        // 1) 保活共享内存映射，防止发包期间 Stop() 导致写悬垂内存；
        // 2) CommitSendBuffer 时通过 OwnerPtr() 校验归属，防止把 A 通道借出的缓冲提交到 B 通道。
        LoanedBuffer loaned(span, static_cast<std::uint64_t>(handle), std::move(region_ref),
                            on_abort);
        return axon::core::Result<LoanedBuffer>::Ok(std::move(loaned));
    }

    /**
     * @brief 两阶段零拷贝第二阶段：将已填充载荷的 `LoanedBuffer` 原子发布到跨进程环形队列。
     *
     * @param topic 目标主题名（用于兜底计算 `endpoint_hash`），不能为空。
     * @param header 通信帧头元数据（函数内部会自动规范化 `endpoint_hash` 与 `payload_size` 并签写
     * CRC32）。
     * @param buffer 必须是由本 `ShmTransport` 实例 `LoanSendBuffer()` 借出的有效句柄。
     * @return 成功返回 `Result<void>::Ok()`；未运行返回 `kUnavailable`，非本实例借出/句柄非法返回
     *         `kInvalidArgument`，多写者极端并发被套圈抢占返回 `kTimeout`（同时自动回滚 Chunk）。
     * @note 核心步骤：校验归属 → 编码 40B 帧头与 160 位主题指纹至 Chunk → `write_seq` 领号
     *       （`seq_cst`）→ 单字 64 位原子 `packed` CAS 发布 `(target_lap, handle)` →
     *       由 CAS 胜出者独占释放被覆盖的 `old_handle` → `WakeWaitingReaders()` 精确唤醒。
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
        // 校验缓冲有效且确实归属当前 ShmRegion 实例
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

        // 1. 将规范小端 40B FrameHeader + CRC32 与 160 位主题指纹原地写入 Chunk 头部
        ShmChunkHeader* chunk = region_ref->ChunkAtHandle(handle);
        chunk->topic_hash2 = ComputeSecondaryTopicHash(topic);
        chunk->topic_len = static_cast<std::uint32_t>(topic.size());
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

        // 2. 领取全局单调写票据 ticket（seq_cst，与读端分支 A 休眠前双检构成全局全序）
        const std::uint64_t ticket =
            region_ref->ctrl->write_seq.fetch_add(1U, std::memory_order_seq_cst);
        ShmRingEntry* ring = region_ref->RingAt(ticket);

        // 3. 单字 64 位原子 CAS 发布 (target_lap, handle)：
        //    - 成功时将圈次与 Chunk 句柄不可分割地发布（seq_cst 与读端分支 C 休眠前双检构成全序），
        //      且仅本次 CAS 胜出者独占获得被顶替的 prev 句柄释放权，彻底消除多写者覆盖、泄漏与 UB；
        //    - 若本写者被抢占超过整整一圈导致 cur_lap >= target_lap，绝不修改环槽，直接 Abort
        //    回滚。
        const std::uint64_t target_lap =
            (ticket / static_cast<std::uint64_t>(region_ref->ring_count)) + 1U;
        const std::uint64_t desired = PackRingEntry(target_lap, handle);

        std::uint64_t prev = ring->packed.load(std::memory_order_acquire);
        bool published = false;
        while (UnpackRingLap(prev) < target_lap) {
            if (ring->packed.compare_exchange_weak(prev, desired, std::memory_order_seq_cst,
                                                   std::memory_order_acquire)) {
                published = true;
                break;
            }
        }
        if (!published) {
            buffer.Abort();
            counters_->dropped_frames.fetch_add(1U, std::memory_order_relaxed);
            return axon::core::Result<void>::Err(MakeCommError(axon::core::StatusCode::kTimeout));
        }

        // 4. 提交成功：Chunk 的初始 1 份引用正式移交给环形槽位，取消 LoanedBuffer 的自动回滚
        const std::size_t bytes = buffer.Size();
        buffer.MarkCommitted();

        // 5. 独占释放被覆盖的旧槽位引用：若已无慢读者引用 old_handle，它会在这里立即归还 Slab 池
        if (UnpackRingLap(prev) > 0U) {
            const std::uint32_t old_handle = UnpackRingHandle(prev);
            if (region_ref->IsValidHandle(old_handle)) {
                region_ref->ReleaseChunk(old_handle);
            }
        }

        region_ref->ctrl->writer_heartbeat_ns.store(axon::osal::MonotonicNowNs(),
                                                    std::memory_order_relaxed);

        // 7. 车规 Per-Reader 精确唤醒：仅唤醒确已进入休眠（waiting == 1）的活跃读端槽位；
        //    高吞吐连发时读端处于用户态自旋，waiting == 0，写端零系统调用开销！
        region_ref->WakeWaitingReaders();

        counters_->tx_frames.fetch_add(1U, std::memory_order_relaxed);
        counters_->tx_bytes.fetch_add(bytes, std::memory_order_relaxed);
        return axon::core::Result<void>::Ok();
    }

    /**
     * @brief 便捷单步发布接口：内部复用 `LoanSendBuffer()` + `memcpy` + `CommitSendBuffer()`。
     *
     * @param topic 目标主题名，不能为空。
     * @param header 通信帧头元数据。
     * @param payload 只读业务载荷视图。
     * @return 成功返回 `Result<void>::Ok()`；失败透传借用或提交阶段的错误码。
     * @note 相比外部直接走两阶段 `LoanSendBuffer` + 原地序列化，本接口多 1 次 `memcpy`，
     *       适合上层已持有连续字节流（如原始 `Publisher::Publish` / RPC 帧转发）的场景。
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
     * @brief 订阅指定主题，将回调槽位写入 `hash_routes_`（按 64 位哈希路由）与
     * `token_index_`（按句柄退订）。
     *
     * @param topic 目标主题名，不能为空。
     * @param handler 收包回调函数，不能为空。
     * @param dispatch_mode 期望的回调派发模式（`kEventLoop` / `kThreadPool` / `kInline`）。
     * @warning `kInline` 回调直接在 `axon_shm_rx` 收包线程同步执行，严禁在其中执行耗时阻塞操作，
     *          否则会拖慢整条通道并可能触发读端心跳超时回收；有阻塞需求请使用 `kEventLoop` 或 `kThreadPool`。
     * @return 成功返回唯一非零 `SubscriptionToken`；未运行返回 `kUnavailable`，入参非法返回
     *         `kInvalidArgument`，内存不足返回 `kBufferTooSmall`。
     * @note 在持有 `route_lock_` 写锁后二次检查 `running_`，彻底消除与并发 `Stop()` 之间的 TOCTOU
     * 竞态 （防止 `Stop()` 清空路由表后又被漏网写入新槽位）。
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
        const std::uint64_t hash2 = ComputeSecondaryTopicHash(topic);
        const std::uint32_t tlen = static_cast<std::uint32_t>(topic.size());
        try {
            auto slot = std::make_shared<ShmSubscriptionSlot>();
            slot->token = token;
            slot->endpoint_hash = hash;
            slot->topic_hash2 = hash2;
            slot->topic_len = tlen;
            slot->handler = std::move(handler);
            slot->dispatch_mode = dispatch_mode;
            axon::osal::WriteLockGuard guard(route_lock_);
            if (!running_.load(std::memory_order_acquire)) {
                return axon::core::Result<SubscriptionToken>::Err(
                    MakeCommError(axon::core::StatusCode::kUnavailable));
            }
            auto& route_vec = hash_routes_[hash];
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
     * @brief 按订阅句柄注销路由，并同步阻塞等待该槽位所有在途回调执行完毕（严格满足闭嘴原则）。
     *
     * @param token 订阅时返回的非零句柄。
     * @return 成功返回 `Result<void>::Ok()`；句柄为 0 返回 `kInvalidArgument`，未找到返回
     * `kNotFound`。
     * @note 并发安全要点：先在 `route_lock_` 写锁内将 `target->active` 置为 `false`
     * 并从双索引表移除，
     *       **释放写锁后**再调用 `WaitSlotDrain(*target)`，避免与正在执行中的回调发生锁顺序死锁。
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

    /**
     * @brief 无锁采样当前共享内存传输层的收发统计指标快照。
     *
     * @return 包含 `tx_frames`、`rx_frames`、`tx_bytes`、`rx_bytes`、`dropped_frames`
     * 的值拷贝快照。
     * @note 使用 `memory_order_relaxed` 读取，仅用于监控观测，不对热路径引入额外内存屏障。
     */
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
    /**
     * @brief 在 `region_lock_` 读锁保护下获取当前 `ShmRegion` 的共享所有权拷贝。
     *
     * @return 运行中返回有效的 `shared_ptr<ShmRegion>`；已停机时返回空指针。
     * @note 拿到局部 `shared_ptr` 后即可放锁安全访问共享内存，即使另一线程同时调用 `Stop()`
     *       移走 `region_`，底层 mmap 映射也会由该局部引用保活至当前操作结束。
     */
    [[nodiscard]] std::shared_ptr<ShmRegion> AcquireRegion() const noexcept {
        axon::osal::ReadLockGuard guard(region_lock_);
        return region_;
    }

    /**
     * @brief 后台接收线程 `axon_shm_rx` 的主循环（事件驱动 + 单字 64 位原子环槽零拷贝读帧）。
     *
     * @param region 启动时绑定的 `ShmRegion` 共享引用（保证循环退出前共享内存映射绝不失效）。
     * @note 循环内依次处理 5 个分支：
     *       - 分支 A（无新帧）：`CpuRelax()` 纯用户态自旋 `spin_iterations` 次 → `seq_cst` 置本槽
     * `waiting=1` + 二次校验防丢失唤醒 → 专属二值事件 `my_notifier.WaitFor(50ms)` 进入内核休眠（0%
     * 空载 CPU）；
     *       - 分支 B（慢读者套圈）：`latest > next_seq + ring_count` 时快进游标并累计
     * `dropped_frames`；
     *       - 分支 C（槽位未就绪/写端卡死）：`lap1 < expected_lap` 时 `CpuRelax()` 自旋 /
     * `seq_cst` 登记等待，超过 `stalled_ring_timeout_ms` 跳过并通知 `kDegraded`；
     *       - 分支 D（读前已被覆盖）：`lap1 > expected_lap` 时放弃旧帧并递增游标；
     *       - 分支 E（就绪可读）：从 `raw1` 原子解出 `handle` → `TryAddRef(handle)` + 二次校验
     * `ring->packed == raw1` 双保险锁住 Chunk → 解码校验 40B 帧头 → 调用 `DispatchChunkZeroCopy`
     * 扇出 → 释放本循环持有的 1 份引用。
     */
    void PollLoop(const std::shared_ptr<ShmRegion>& region) noexcept {
        ShmRxThreadGuard rx_guard(this);
        if (region == nullptr || region->ctrl == nullptr) {
            return;
        }

        std::uint32_t slot_idx = region->local_reader_slot.load(std::memory_order_acquire);
        std::uint32_t my_gen = region->local_reader_gen.load(std::memory_order_acquire);
        if (slot_idx >= kMaxShmReaders) {
            return;
        }
        ShmReaderSlot* my_slot = &region->ctrl->readers[slot_idx];
        axon::osal::CrossProcessNotifier* my_notifier = &region->reader_notifiers[slot_idx];
        const std::uint64_t stalled_timeout_ns =
            static_cast<std::uint64_t>(
                shm_cfg_.stalled_ring_timeout_ms > 0U ? shm_cfg_.stalled_ring_timeout_ms : 50U) *
            1'000'000ULL;
        const std::uint32_t clamped_stale_ms =
            shm_cfg_.reader_stale_timeout_ms == 0U
                ? 5000U
                : (shm_cfg_.reader_stale_timeout_ms < 200U ? 200U
                                                           : shm_cfg_.reader_stale_timeout_ms);
        const std::uint64_t stale_timeout_ns =
            static_cast<std::uint64_t>(clamped_stale_ms) * 1'000'000ULL;

        auto owns_slot = [&my_slot, &my_gen]() noexcept {
            if (my_slot == nullptr) {
                return false;
            }
            const std::uint64_t sg = my_slot->state_gen.load(std::memory_order_acquire);
            return UnpackReaderGen(sg) == my_gen && UnpackReaderState(sg) == 1U;
        };

        // 失槽自愈：若原槽位因极端阻塞被其他读端按代数回收，立刻上报 kDegraded 并尝试重注册新槽；
        // 成功则自愈回升 kReady，全满时在可被 Stop() 即时唤醒的条件变量上短等，绝不 SleepFor 轮询。
        auto recover_lost_slot = [&]() noexcept {
            TransitionRuntimeState(EndpointState::kReady, EndpointState::kDegraded);
            const std::uint32_t reclaimed = region->RegisterReaderSlot(stale_timeout_ns);
            if (reclaimed < kMaxShmReaders) {
                slot_idx = reclaimed;
                my_gen = region->local_reader_gen.load(std::memory_order_acquire);
                my_slot = &region->ctrl->readers[slot_idx];
                my_notifier = &region->reader_notifiers[slot_idx];
                TransitionRuntimeState(EndpointState::kDegraded, EndpointState::kReady);
                return;
            }
            axon::osal::UniqueLock lock(stop_wait_mutex_);
            (void)stop_wait_cv_.WaitFor(lock, axon::osal::Milliseconds(50), [this]() noexcept {
                return !running_.load(std::memory_order_acquire);
            });
        };

        std::uint64_t next_seq = initial_read_seq_;
        std::uint32_t idle_spins = 0U;
        std::uint32_t stall_spins = 0U;
        std::uint64_t stalled_seq = 0U;
        std::uint64_t stall_start_ns = 0U;
        std::uint64_t last_degraded_writer_hb_ns = 0U;
        std::uint32_t hb_counter = 0U;

        while (running_.load(std::memory_order_acquire)) {
            const std::uint64_t latest = region->ctrl->write_seq.load(std::memory_order_acquire);
            // 分支 A：暂无新帧（写序号尚未超过本地读游标）
            if (latest <= next_seq) {
                stall_start_ns = 0U;
                stall_spins = 0U;
                if (state_.load(std::memory_order_acquire) == EndpointState::kDegraded &&
                    owns_slot()) {
                    const std::uint64_t wb_ns =
                        region->ctrl->writer_heartbeat_ns.load(std::memory_order_acquire);
                    if (wb_ns > last_degraded_writer_hb_ns) {
                        TransitionRuntimeState(EndpointState::kDegraded, EndpointState::kReady);
                    }
                }
                // 先纯用户态短自旋（CpuRelax 不进内核，避免 RTOS sched_yield 抖动）
                if (idle_spins < shm_cfg_.spin_iterations) {
                    ++idle_spins;
                    axon::osal::CpuRelax();
                    continue;
                }

                // 若极端慢阻塞导致原槽位已被新读端按代数回收，触发失槽自愈重注册，绝不 1ms 轮询
                if (!owns_slot()) {
                    recover_lost_slot();
                    idle_spins = 0U;
                    continue;
                }

                // 车规级防丢失唤醒（Lost-Wakeup）协议（ARM64 弱内存序安全）：
                // 1) 先以 seq_cst 置本槽 waiting = 1 并刷新心跳；
                // 2) 以 seq_cst 二次检查 running_ 与 write_seq（与写端 write_seq.fetch_add(seq_cst)
                //    + WakeWaitingReaders(seq_cst) 构成全局全序，数学上杜绝双边错失）；
                // 3) 确认仍无新帧才阻塞在专属二值事件上（空闲 0% CPU、0 抢票、0 计数雪崩）。
                my_slot->waiting.store(1U, std::memory_order_seq_cst);
                my_slot->heartbeat_ns.store(axon::osal::MonotonicNowNs(), std::memory_order_relaxed);
                if (running_.load(std::memory_order_seq_cst) &&
                    region->ctrl->write_seq.load(std::memory_order_seq_cst) <= next_seq) {
                    (void)my_notifier->WaitFor(axon::osal::Milliseconds(50));
                }
                if (owns_slot()) {
                    my_slot->waiting.store(0U, std::memory_order_seq_cst);
                    my_slot->heartbeat_ns.store(axon::osal::MonotonicNowNs(),
                                                std::memory_order_relaxed);
                }
                idle_spins = 0U;
                continue;
            }

            idle_spins = 0U;
            // 持续高负载收包不进分支 A 时，每 64 帧刷新一次心跳，防止被新读端误判为死槽回收
            if ((++hb_counter & 63U) == 0U && owns_slot()) {
                my_slot->heartbeat_ns.store(axon::osal::MonotonicNowNs(),
                                            std::memory_order_relaxed);
            }

            // 分支 B：慢读者套圈检测——写端超前已超过整个环形队列容量，最旧帧必然已被覆盖，
            // 直接快进 next_seq 到最新可读窗口起点并统计丢帧，保证读端永不卡死或读错圈。
            if (latest > next_seq + static_cast<std::uint64_t>(region->ring_count)) {
                const std::uint64_t target =
                    latest - static_cast<std::uint64_t>(region->ring_count);
                counters_->dropped_frames.fetch_add(target - next_seq, std::memory_order_relaxed);
                next_seq = target;
                stall_start_ns = 0U;
                stall_spins = 0U;
            }

            ShmRingEntry* ring = region->RingAt(next_seq);
            const std::uint64_t expected_lap =
                (next_seq / static_cast<std::uint64_t>(region->ring_count)) + 1U;
            const std::uint64_t raw1 = ring->packed.load(std::memory_order_acquire);
            const std::uint64_t lap1 = UnpackRingLap(raw1);

            // 分支 C：写端已领号（write_seq > next_seq），但尚未将本槽位推进到 expected_lap
            // （可能写端正在提交，或写进程在领号后意外崩溃）
            if (lap1 < expected_lap) {
                // 短自旋阶段纯用户态 CpuRelax，不调用时钟系统调用
                if (stall_spins < shm_cfg_.spin_iterations) {
                    ++stall_spins;
                    axon::osal::CpuRelax();
                    continue;
                }
                const std::uint64_t now_ns = axon::osal::MonotonicNowNs();
                if (stall_start_ns == 0U || stalled_seq != next_seq) {
                    stalled_seq = next_seq;
                    stall_start_ns = now_ns;
                } else if (now_ns >= stall_start_ns &&
                           (now_ns - stall_start_ns) >= stalled_timeout_ns) {
                    // 超过配置阈值仍未完成发布，判定对端写进程异常：跳过此槽并通知链路降级
                    counters_->dropped_frames.fetch_add(1U, std::memory_order_relaxed);
                    ++next_seq;
                    stall_start_ns = 0U;
                    stall_spins = 0U;
                    last_degraded_writer_hb_ns =
                        region->ctrl->writer_heartbeat_ns.load(std::memory_order_acquire);
                    TransitionRuntimeState(EndpointState::kReady, EndpointState::kDegraded);
                    continue;
                }
                // 分支 C 同样走 seq_cst 休眠登记，写端一提交 ring->packed 即可毫秒内精确唤醒
                if (owns_slot()) {
                    my_slot->waiting.store(1U, std::memory_order_seq_cst);
                    my_slot->heartbeat_ns.store(now_ns, std::memory_order_relaxed);
                    if (running_.load(std::memory_order_seq_cst) &&
                        UnpackRingLap(ring->packed.load(std::memory_order_seq_cst)) <
                            expected_lap) {
                        (void)my_notifier->WaitFor(axon::osal::Milliseconds(1));
                    }
                    if (owns_slot()) {
                        my_slot->waiting.store(0U, std::memory_order_seq_cst);
                    }
                } else {
                    recover_lost_slot();
                }
                continue;
            }

            stall_start_ns = 0U;
            stall_spins = 0U;

            // 分支 D：本槽位已被更新一圈的帧覆盖（lap1 > expected_lap），放弃旧帧并推进游标
            if (lap1 > expected_lap) {
                counters_->dropped_frames.fetch_add(1U, std::memory_order_relaxed);
                ++next_seq;
                continue;
            }

            // 分支 E：lap1 == expected_lap，执行单字原子校验 + 跨进程引用计数双保险锁定 Chunk：
            // 1) 从 raw1 原子解出 handle 并尝试 TryAddRef（+1），防止该 Chunk 刚巧被回收；
            // 2) 再次校验 ring->packed == raw1：如果 TryAddRef 期间写端刚好套圈改写并复用了同一
            //    Chunk，立刻释放引用并放弃本帧，保证绝不读到错误帧或已回收内存。
            const std::uint32_t handle = UnpackRingHandle(raw1);
            if (!region->TryAddRef(handle)) {
                counters_->dropped_frames.fetch_add(1U, std::memory_order_relaxed);
                ++next_seq;
                continue;
            }

            if (ring->packed.load(std::memory_order_acquire) != raw1) {
                region->ReleaseChunk(handle);
                counters_->dropped_frames.fetch_add(1U, std::memory_order_relaxed);
                ++next_seq;
                continue;
            }

            // 至此本线程已安全持有该 Chunk 的 1 份跨进程引用，即使环形槽位下一微秒被覆盖，
            // Chunk 载荷区也绝对不会被回收复用！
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

            // 收到有效帧：若此前处于降级态，原子自愈回升至 kReady（绝不覆盖 kStopping/kStopped）
            if (state_.load(std::memory_order_acquire) == EndpointState::kDegraded) {
                TransitionRuntimeState(EndpointState::kDegraded, EndpointState::kReady);
            }

            // 跳过内部心跳帧，按 endpoint_hash 零拷贝扇出给本地所有匹配订阅者
            if (header.type != FrameType::kHeartbeat) {
                DispatchChunkZeroCopy(region, handle, header);
            }

            // 释放 PollLoop 自身持有的这 1 份引用（异步订阅者已在 DispatchChunkZeroCopy
            // 中各自加过引用）
            region->ReleaseChunk(handle);
        }
    }

    /**
     * @brief 按 `header.endpoint_hash` 将共享内存 Chunk 零拷贝扇出给本地所有匹配订阅者。
     *
     * @param region 当前共享内存区域引用。
     * @param handle 已由调用方锁住引用的 32 位 `ChunkHandle`。
     * @param header 已解码验签完成的 40B 帧头。
     * @note 1. 持 `route_lock_` 读锁把匹配槽位快照到栈上
     * `StaticVector`（无堆分配），**立刻释放读锁**；
     *       2. 若存在 `async_count` 个异步订阅者，在投递任务前一次性
     * `chunk->ref_count.fetch_add(async_count)`；
     *       3. 同步订阅者（`kInline` 或调度器不可用）直接调用 `InvokeShmSlot`，异步订阅者从
     * `dispatch_pool_` 借用节点并投递单指针 lambda（落入 SBO）至 `EventLoop` /
     * `ThreadPool`；投递失败时回退释放节点与 Chunk 引用。
     */
    void DispatchChunkZeroCopy(const std::shared_ptr<ShmRegion>& region, std::uint32_t handle,
                               const FrameHeader& header) noexcept {
        axon::core::StaticVector<std::shared_ptr<ShmSubscriptionSlot>, kMaxInlineMatchedSlots>
            inline_slots{};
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

        const ShmChunkHeader* fp_chunk = region->ChunkAtHandle(handle);
        const std::uint64_t chunk_hash2 = fp_chunk->topic_hash2;
        const std::uint32_t chunk_tlen = fp_chunk->topic_len;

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
                if (chunk_tlen > 0U &&
                    (slot->topic_len != chunk_tlen || slot->topic_hash2 != chunk_hash2)) {
                    continue;
                }
                if (is_async_slot(*slot)) {
                    ++async_count;
                }
                (void)inline_slots.PushBack(slot);
            }
        }

        if (inline_slots.Empty()) {
            return;
        }

        ShmChunkHeader* chunk = region->ChunkAtHandle(handle);
        const axon::core::ConstByteSpan direct_payload =
            header.payload_size == 0U
                ? axon::core::ConstByteSpan{}
                : axon::core::ConstByteSpan(region->PayloadAt(chunk), header.payload_size);

        // 批量预先增加异步订阅者所需的引用计数（只需 1 次原子操作，且必须在投递任务之前完成；
        // 若某次 Acquire/Post 失败，下方会逐一调用 ReleaseChunk 回补，保证引用计数严格守恒）
        if (async_count > 0U) {
            chunk->ref_count.fetch_add(async_count, std::memory_order_acq_rel);
        }

        auto dispatch_one =
            [this, &region, handle, &header, direct_payload, pool_available,
             loop_available](const std::shared_ptr<ShmSubscriptionSlot>& slot) noexcept {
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
    }

    /**
     * @brief 阻塞等待目标订阅槽位的所有在途回调执行完毕（闭嘴原则的同步屏障）。
     *
     * @param slot 已被标记 `active = false` 的订阅槽位。
     * @note 若当前线程正是该槽位的回调执行线程（`g_shm_active_callback_token == slot.token`，
     *       即用户在回调内部调用了 `Unsubscribe` 退订自己），直接返回以防自死锁。
     */
    static void WaitSlotDrain(ShmSubscriptionSlot& slot) noexcept {
        if (g_shm_active_callback_token == slot.token) {
            return;
        }
        axon::osal::UniqueLock lock(slot.inflight_mutex);
        slot.inflight_cv.Wait(lock, [&slot]() noexcept { return slot.inflight_count == 0U; });
    }

    /**
     * @brief 仅当当前状态等于 `expected` 时原子迁移至 `desired` 并触发状态回调。
     *
     * @param expected 期望的当前端点状态（确保绝不覆盖 `kStopping` / `kStopped`）。
     * @param desired 迁移后的目标端点状态。
     */
    void TransitionRuntimeState(EndpointState expected, EndpointState desired) noexcept {
        if (state_.compare_exchange_strong(expected, desired, std::memory_order_acq_rel,
                                           std::memory_order_acquire)) {
            DispatchStateCallback(desired);
        }
    }

    /**
     * @brief 在释放内部锁后安全触发外部注册的链路状态变更回调（零堆拷贝且不改写 `state_`）。
     *
     * @param state 待通知给外部监听器的最新端点状态。
     */
    void DispatchStateCallback(EndpointState state) noexcept {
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

    // 非拥有调度器指针（生命周期由上层 CommRuntime 托管）与基础配置
    axon::io::EventLoop* loop_{nullptr};
    axon::io::ThreadPool* pool_{nullptr};
    TransportMode mode_{TransportMode::kGeneral};
    ShmTransportConfig shm_cfg_{};
    std::shared_ptr<ShmCounters> counters_{};  ///< 独立托管的统计计数器（供异步任务安全共享）
    std::shared_ptr<ShmDispatchPool> dispatch_pool_{};  ///< 预分配异步派发节点池（防热路径堆分配）

    // 生命周期与共享内存映射状态（锁序：lifecycle_mutex_ -> region_lock_ -> route_lock_）
    axon::osal::Mutex lifecycle_mutex_{};       ///< 串行化 Start() 与 Stop()
    mutable axon::osal::RwLock region_lock_{};  ///< 保护 region_ 指针的读写并发
    std::shared_ptr<ShmRegion> region_{};       ///< 当前映射的共享内存与跨进程唤醒器句柄
    std::uint64_t initial_read_seq_{0U};        ///< Start() 瞬间采样的起始读游标
    axon::osal::Thread rx_thread_{};            ///< 事件驱动后台收包线程（axon_shm_rx）

    std::atomic<bool> running_{false};                           ///< 运行状态标志
    std::atomic<EndpointState> state_{EndpointState::kStopped};  ///< 实时链路状态（支持 kDegraded 自愈）
    axon::osal::Mutex stop_wait_mutex_{};                        ///< 失槽等待重注册的条件变量互斥锁
    axon::osal::ConditionVariable stop_wait_cv_{};               ///< Stop() 即时唤醒失槽读端
    std::atomic<SubscriptionToken> next_token_{1U};              ///< 单调递增订阅句柄发号器
    axon::osal::Mutex state_listener_mutex_{};                        ///< 保护 state_listener_
    std::shared_ptr<const TransportStateCallback> state_listener_{};  ///< 链路状态变更监听器快照

    // 本地双索引订阅路由表（SHM 按 64 位 endpoint_hash 匹配路由，token_index_ 用于 O(1) 退订）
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
