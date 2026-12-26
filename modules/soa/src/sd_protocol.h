/**
 * @file sd_protocol.h
 * @brief `axon::soa` 内部服务发现控制面二进制协议（零堆编解码、原地回写与代次生成）。
 *
 * @details **热路径全尺寸零堆分配设计**：
 *          - SD 控制面固定采用小端定宽线格式（42B 固定头 + 两个 `[uint32 len][bytes]` 字符串，
 *            最大单帧 `178B <= 256B`），与 `axon::serde::CodecConfig::CompactBinary()` 兼容；
 *          - **收包热路径零堆分配**：`DecodeAndValidateSdPacket()` 直接解析入站 `wire` 缓冲，
 *            输出 `SdPacketView` 中的 `service_name` / `transport_name` 为零拷贝视图，
 *            单帧收包 **0 次 `malloc`/`new`**；
 *          - **发包心跳零堆分配**：所有定宽字段前置（编译期 `static_assert` 锁定 `offer_seq` 偏移
 *            `22B`），上线时预编码至 256B 固定成员缓冲，周期心跳仅原地回写 4B `offer_seq`。
 */

#pragma once

#include <axon/core/endian.h>
#include <axon/core/result.h>
#include <axon/core/span.h>
#include <axon/osal/clock.h>
#include <axon/osal/process.h>
#include <axon/soa/types.h>

#include "validation.h"

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <string_view>
#include <type_traits>

namespace axon::soa::detail {

/// @brief SD 控制面协议魔数 `"AXSD"`（0x41585344），第一时间剔除通道噪声或截断垃圾帧。
inline constexpr std::uint32_t kSdMagic = 0x41585344U;

/// @brief 当前 SD 二进制协议版本号（收端严格校验相等，不匹配直接丢弃）。
inline constexpr std::uint8_t kSdProtocolVersion = 1U;

/// @brief SD 固定头部总字节数（前 13 个定宽整数成员紧凑排列，无结构体填充）。
inline constexpr std::size_t kSdFixedHeaderBytes = 42U;

/// @brief 单帧 SD 报文定长缓冲上限：42B 固定头 + 2 × (4B 长度 + 64B 字符串) = 178B <= 256B。
inline constexpr std::size_t kSdMaxPacketBytes = 256U;

/// @brief 线格式下 `offer_seq` 字段的精确字节偏移（由下方 `static_assert` 编译期强校验）。
inline constexpr std::size_t kSdOfferSeqWireOffset = 22U;

/// @brief 有效 UTC 壁钟判定阈值（2020-01-01T00:00:00Z 毫秒时间戳）；
///        低于该值说明板卡尚未配 RTC 或未完成 gPTP 对时，自动回退单调时钟 + PID 盐值。
inline constexpr std::uint64_t kValidUtcEpochThresholdMs = 1577836800000ULL;

/**
 * @brief SD 控制面消息类型枚举（位于线格式第 5 字节）。
 */
enum class SdMessageKind : std::uint8_t {
    kOffer = 1U,      ///< 服务端上线广播或周期租约续期心跳（发往 `axon/soa/sd/announce`）
    kStopOffer = 2U,  ///< 服务端显式下线通知（发往 `axon/soa/sd/announce`）
    kFind = 3U,       ///< 客户端上线主动探测（发往 `axon/soa/sd/query`）
};

/**
 * @brief SD 控制面报文只读零拷贝视图（收包与发包热路径共用，全尺寸 0 次堆内存分配）。
 *
 * @warning `service_name` 与 `transport_name` 为非拥有 `std::string_view`：
 *          - 解码场景下直接指向入站 `wire` 字节缓冲，生命周期仅限于当前收包回调；
 *          - 严禁调整固定头字段类型或写入顺序，否则将触发下方 `static_assert` 编译失败。
 */
struct SdPacketView {
    std::uint32_t magic{kSdMagic};                      ///< [0..3] 协议魔数 `"AXSD"`
    std::uint8_t protocol_version{kSdProtocolVersion};  ///< [4] 协议版本号（1）
    std::uint8_t kind{0U};                              ///< [5] 消息类型（`SdMessageKind`）
    std::uint8_t wire_codec{0U};                        ///< [6] 业务线格式
    std::uint8_t reserved{0U};                          ///< [7] 对齐保留字节
    std::uint16_t instance_id{0U};                      ///< [8..9] 实例号
    std::uint16_t major_version{0U};                    ///< [10..11] 主版本号
    std::uint16_t minor_version{0U};                    ///< [12..13] 次版本号
    std::uint32_t ttl_ms{0U};                           ///< [14..17] 租约有效期（ms）
    std::uint32_t heartbeat_hint_ms{0U};                ///< [18..21] 发布方广播周期（ms）
    std::uint32_t offer_seq{0U};                        ///< [22..25] 同实例严格自增序号
    std::uint64_t provider_pid{0U};                     ///< [26..33] 发布方进程 PID
    std::uint64_t provider_epoch{0U};                   ///< [34..41] 跨重启递增实例代次
    std::string_view service_name{};                    ///< [42..] 服务逻辑名零拷贝视图
    std::string_view transport_name{};                  ///< [变长] 业务传输名零拷贝视图
};

static_assert(std::is_trivially_copyable_v<SdPacketView>,
              "SdPacketView 严禁含动态容器成员，必须保持平凡可拷贝以确保收发零堆分配");

// 编译期锁定 `offer_seq` 精确偏移与固定头总长，杜绝后续加减字段导致原地回写静默写错字节
static_assert(sizeof(SdPacketView::magic) + sizeof(SdPacketView::protocol_version) +
                      sizeof(SdPacketView::kind) + sizeof(SdPacketView::wire_codec) +
                      sizeof(SdPacketView::reserved) + sizeof(SdPacketView::instance_id) +
                      sizeof(SdPacketView::major_version) + sizeof(SdPacketView::minor_version) +
                      sizeof(SdPacketView::ttl_ms) + sizeof(SdPacketView::heartbeat_hint_ms) ==
                  kSdOfferSeqWireOffset,
              "SdPacketView 字段顺序或类型变更，请同步更新 kSdOfferSeqWireOffset");

static_assert(kSdOfferSeqWireOffset + sizeof(SdPacketView::offer_seq) +
                      sizeof(SdPacketView::provider_pid) + sizeof(SdPacketView::provider_epoch) ==
                  kSdFixedHeaderBytes,
              "SdPacketView 固定头字节总长与 kSdFixedHeaderBytes 不一致");

/**
 * @brief 显式检查返回值的 16 位小端写入辅助函数（杜绝静默丢弃 `Result`）。
 *
 * @param out 目标可写字节视图。
 * @param pos 当前写入游标（成功后递增 2 字节）。
 * @param value 待写入的 16 位无符号整数。
 * @return 剩余空间足够并写入成功返回 `true`，否则返回 `false`。
 */
[[nodiscard]] inline bool WriteLe16(axon::core::ByteSpan out, std::size_t& pos,
                                    std::uint16_t value) noexcept {
    const auto res = axon::core::WriteLittleEndian16(out.Subspan(pos, 2U), value);
    if (!res.HasValue()) {
        return false;
    }
    pos += 2U;
    return true;
}

/**
 * @brief 显式检查返回值的 32 位小端写入辅助函数（杜绝静默丢弃 `Result`）。
 *
 * @param out 目标可写字节视图。
 * @param pos 当前写入游标（成功后递增 4 字节）。
 * @param value 待写入的 32 位无符号整数。
 * @return 剩余空间足够并写入成功返回 `true`，否则返回 `false`。
 */
[[nodiscard]] inline bool WriteLe32(axon::core::ByteSpan out, std::size_t& pos,
                                    std::uint32_t value) noexcept {
    const auto res = axon::core::WriteLittleEndian32(out.Subspan(pos, 4U), value);
    if (!res.HasValue()) {
        return false;
    }
    pos += 4U;
    return true;
}

/**
 * @brief 显式检查返回值的 64 位小端写入辅助函数（杜绝静默丢弃 `Result`）。
 *
 * @param out 目标可写字节视图。
 * @param pos 当前写入游标（成功后递增 8 字节）。
 * @param value 待写入的 64 位无符号整数。
 * @return 剩余空间足够并写入成功返回 `true`，否则返回 `false`。
 */
[[nodiscard]] inline bool WriteLe64(axon::core::ByteSpan out, std::size_t& pos,
                                    std::uint64_t value) noexcept {
    const auto res = axon::core::WriteLittleEndian64(out.Subspan(pos, 8U), value);
    if (!res.HasValue()) {
        return false;
    }
    pos += 8U;
    return true;
}

/**
 * @brief 显式检查返回值的 16 位小端读取辅助函数。
 *
 * @param wire 入站只读字节流视图。
 * @param pos 当前读取游标（成功后递增 2 字节）。
 * @param out_value 输出解码得到的 16 位无符号整数。
 * @return 剩余字节足够并读取成功返回 `true`，否则返回 `false`。
 */
[[nodiscard]] inline bool ReadLe16(axon::core::ConstByteSpan wire, std::size_t& pos,
                                   std::uint16_t& out_value) noexcept {
    const auto res = axon::core::ReadLittleEndian16(wire.Subspan(pos, 2U));
    if (!res.HasValue()) {
        return false;
    }
    out_value = res.Value();
    pos += 2U;
    return true;
}

/**
 * @brief 显式检查返回值的 32 位小端读取辅助函数。
 *
 * @param wire 入站只读字节流视图。
 * @param pos 当前读取游标（成功后递增 4 字节）。
 * @param out_value 输出解码得到的 32 位无符号整数。
 * @return 剩余字节足够并读取成功返回 `true`，否则返回 `false`。
 */
[[nodiscard]] inline bool ReadLe32(axon::core::ConstByteSpan wire, std::size_t& pos,
                                   std::uint32_t& out_value) noexcept {
    const auto res = axon::core::ReadLittleEndian32(wire.Subspan(pos, 4U));
    if (!res.HasValue()) {
        return false;
    }
    out_value = res.Value();
    pos += 4U;
    return true;
}

/**
 * @brief 显式检查返回值的 64 位小端读取辅助函数。
 *
 * @param wire 入站只读字节流视图。
 * @param pos 当前读取游标（成功后递增 8 字节）。
 * @param out_value 输出解码得到的 64 位无符号整数。
 * @return 剩余字节足够并读取成功返回 `true`，否则返回 `false`。
 */
[[nodiscard]] inline bool ReadLe64(axon::core::ConstByteSpan wire, std::size_t& pos,
                                   std::uint64_t& out_value) noexcept {
    const auto res = axon::core::ReadLittleEndian64(wire.Subspan(pos, 8U));
    if (!res.HasValue()) {
        return false;
    }
    out_value = res.Value();
    pos += 8U;
    return true;
}

/**
 * @brief 将 `SdPacketView` 零堆序列化到调用方预分配定长缓冲区（小端定宽）。
 *
 * @param pkt 待编码的 SD 报文视图。
 * @param out 目标可写字节视图（建议容量 `kSdMaxPacketBytes = 256U`）。
 * @return 成功返回编码后的实际字节长度；缓冲不足返回 `kBufferTooSmall`，名称超长返回
 *         `kInvalidArgument`。
 */
[[nodiscard]] inline axon::core::Result<std::size_t> EncodeSdPacket(
    const SdPacketView& pkt, axon::core::ByteSpan out) noexcept {
    if (pkt.service_name.size() > kMaxIdentifierLen ||
        pkt.transport_name.size() > kMaxIdentifierLen) {
        return axon::core::Result<std::size_t>::Err(
            MakeSoaError(axon::core::StatusCode::kInvalidArgument));
    }
    const std::size_t total_size =
        kSdFixedHeaderBytes + 4U + pkt.service_name.size() + 4U + pkt.transport_name.size();
    if (out.Size() < total_size) {
        return axon::core::Result<std::size_t>::Err(
            MakeSoaError(axon::core::StatusCode::kBufferTooSmall));
    }

    std::size_t pos = 0U;
    if (!WriteLe32(out, pos, pkt.magic)) {
        return axon::core::Result<std::size_t>::Err(
            MakeSoaError(axon::core::StatusCode::kBufferTooSmall));
    }
    out[pos++] = pkt.protocol_version;
    out[pos++] = pkt.kind;
    out[pos++] = pkt.wire_codec;
    out[pos++] = pkt.reserved;
    if (!WriteLe16(out, pos, pkt.instance_id) || !WriteLe16(out, pos, pkt.major_version) ||
        !WriteLe16(out, pos, pkt.minor_version) || !WriteLe32(out, pos, pkt.ttl_ms) ||
        !WriteLe32(out, pos, pkt.heartbeat_hint_ms) || !WriteLe32(out, pos, pkt.offer_seq) ||
        !WriteLe64(out, pos, pkt.provider_pid) || !WriteLe64(out, pos, pkt.provider_epoch)) {
        return axon::core::Result<std::size_t>::Err(
            MakeSoaError(axon::core::StatusCode::kBufferTooSmall));
    }

    const auto svc_len = static_cast<std::uint32_t>(pkt.service_name.size());
    if (!WriteLe32(out, pos, svc_len)) {
        return axon::core::Result<std::size_t>::Err(
            MakeSoaError(axon::core::StatusCode::kBufferTooSmall));
    }
    if (svc_len > 0U) {
        std::memcpy(out.Data() + pos, pkt.service_name.data(), svc_len);
        pos += svc_len;
    }

    const auto tr_len = static_cast<std::uint32_t>(pkt.transport_name.size());
    if (!WriteLe32(out, pos, tr_len)) {
        return axon::core::Result<std::size_t>::Err(
            MakeSoaError(axon::core::StatusCode::kBufferTooSmall));
    }
    if (tr_len > 0U) {
        std::memcpy(out.Data() + pos, pkt.transport_name.data(), tr_len);
        pos += tr_len;
    }

    return axon::core::Result<std::size_t>::Ok(pos);
}

/**
 * @brief 在已预编码的 SD 字节缓冲中原地更新 4 字节小端 `offer_seq`（心跳热路径零堆）。
 *
 * @param encoded_pkt 此前由 `EncodeSdPacket()` 生成的完整报文缓冲。
 * @param new_seq 递增后的新报文序号（须 `> 0`）。
 * @return 缓冲长度足够且写入成功返回 `true`，否则返回 `false`。
 */
[[nodiscard]] inline bool PatchSdOfferSeqInPlace(axon::core::ByteSpan encoded_pkt,
                                                 std::uint32_t new_seq) noexcept {
    if (encoded_pkt.Size() < kSdOfferSeqWireOffset + 4U) {
        return false;
    }
    return axon::core::WriteLittleEndian32(encoded_pkt.Subspan(kSdOfferSeqWireOffset, 4U), new_seq)
        .HasValue();
}

/**
 * @brief 零堆零拷贝解码并严格校验入站 SD 报文（收包主路径 0 次堆分配）。
 *
 * @details 输出的 `out.service_name` / `out.transport_name` 直接指向 `wire` 原始字节视图，
 *          收包回调仅在写入定长 `RemoteSlot` 时拷贝至栈内字符槽，全程零堆分配。
 * @param wire 入站原始只读字节流。
 * @param out 零拷贝解码视图输出（入口自动清零）。
 * @return 全部安全校验通过返回 `Result<void>::Ok()`；截断返回 `kSerializationFailed`，
 *         魔数/版本/字段/约束违规返回 `kInvalidArgument`。
 */
[[nodiscard]] inline axon::core::Result<void> DecodeAndValidateSdPacket(
    axon::core::ConstByteSpan wire, SdPacketView& out) noexcept {
    out = SdPacketView{};
    if (wire.Size() < kSdFixedHeaderBytes + 8U) {
        return axon::core::Result<void>::Err(
            MakeSoaError(axon::core::StatusCode::kSerializationFailed));
    }

    std::size_t pos = 0U;
    if (!ReadLe32(wire, pos, out.magic)) {
        return axon::core::Result<void>::Err(
            MakeSoaError(axon::core::StatusCode::kSerializationFailed));
    }
    out.protocol_version = wire[pos++];
    out.kind = wire[pos++];
    out.wire_codec = wire[pos++];
    out.reserved = wire[pos++];
    if (!ReadLe16(wire, pos, out.instance_id) || !ReadLe16(wire, pos, out.major_version) ||
        !ReadLe16(wire, pos, out.minor_version) || !ReadLe32(wire, pos, out.ttl_ms) ||
        !ReadLe32(wire, pos, out.heartbeat_hint_ms) || !ReadLe32(wire, pos, out.offer_seq) ||
        !ReadLe64(wire, pos, out.provider_pid) || !ReadLe64(wire, pos, out.provider_epoch)) {
        return axon::core::Result<void>::Err(
            MakeSoaError(axon::core::StatusCode::kSerializationFailed));
    }

    if (out.magic != kSdMagic || out.protocol_version != kSdProtocolVersion) {
        return axon::core::Result<void>::Err(
            MakeSoaError(axon::core::StatusCode::kInvalidArgument));
    }

    const bool valid_kind = (out.kind == static_cast<std::uint8_t>(SdMessageKind::kOffer)) ||
                            (out.kind == static_cast<std::uint8_t>(SdMessageKind::kStopOffer)) ||
                            (out.kind == static_cast<std::uint8_t>(SdMessageKind::kFind));
    if (!valid_kind ||
        out.wire_codec > static_cast<std::uint8_t>(axon::serde::WireFormat::kSomeIpTlv)) {
        return axon::core::Result<void>::Err(
            MakeSoaError(axon::core::StatusCode::kInvalidArgument));
    }

    // 零拷贝解析 service_name（先校验剩余字节，防截断与越界指针）
    if (wire.Size() - pos < 4U) {
        return axon::core::Result<void>::Err(
            MakeSoaError(axon::core::StatusCode::kSerializationFailed));
    }
    std::uint32_t svc_len = 0U;
    if (!ReadLe32(wire, pos, svc_len) || svc_len > wire.Size() - pos) {
        return axon::core::Result<void>::Err(
            MakeSoaError(axon::core::StatusCode::kSerializationFailed));
    }
    // C++ 标准允许 `const char*` 别名任意字节对象且对齐要求为 1B，零拷贝借用入站 wire 缓冲
    out.service_name =
        svc_len == 0U ? std::string_view{}
                      : std::string_view(reinterpret_cast<const char*>(wire.Data() + pos), svc_len);
    pos += svc_len;

    // 零拷贝解析 transport_name
    if (wire.Size() - pos < 4U) {
        return axon::core::Result<void>::Err(
            MakeSoaError(axon::core::StatusCode::kSerializationFailed));
    }
    std::uint32_t tr_len = 0U;
    if (!ReadLe32(wire, pos, tr_len) || tr_len > wire.Size() - pos) {
        return axon::core::Result<void>::Err(
            MakeSoaError(axon::core::StatusCode::kSerializationFailed));
    }
    // C++ 标准允许 `const char*` 别名任意字节对象且对齐要求为 1B，零拷贝借用入站 wire 缓冲
    out.transport_name =
        tr_len == 0U ? std::string_view{}
                     : std::string_view(reinterpret_cast<const char*>(wire.Data() + pos), tr_len);
    pos += tr_len;

    // 严格拒绝尾部夹带多余垃圾字节的畸形帧（不依赖位置编码的“尾部忽略”行为）
    if (pos != wire.Size()) {
        return axon::core::Result<void>::Err(
            MakeSoaError(axon::core::StatusCode::kSerializationFailed));
    }

    if (!IsValidUserSymbol(out.service_name, kMaxIdentifierLen) ||
        !IsValidTransportName(out.transport_name)) {
        return axon::core::Result<void>::Err(
            MakeSoaError(axon::core::StatusCode::kInvalidArgument));
    }

    const auto kind = static_cast<SdMessageKind>(out.kind);
    switch (kind) {
        case SdMessageKind::kOffer:
            if (out.instance_id == 0U || out.instance_id == kAnyInstanceId ||
                out.major_version == 0U || out.ttl_ms == 0U || out.provider_epoch == 0U ||
                out.offer_seq == 0U) {
                return axon::core::Result<void>::Err(
                    MakeSoaError(axon::core::StatusCode::kInvalidArgument));
            }
            if (out.heartbeat_hint_ms > 0U &&
                static_cast<std::uint64_t>(out.ttl_ms) <
                    static_cast<std::uint64_t>(out.heartbeat_hint_ms) * 3ULL) {
                return axon::core::Result<void>::Err(
                    MakeSoaError(axon::core::StatusCode::kInvalidArgument));
            }
            break;
        case SdMessageKind::kStopOffer:
            if (out.instance_id == 0U || out.instance_id == kAnyInstanceId ||
                out.major_version == 0U || out.provider_epoch == 0U || out.offer_seq == 0U) {
                return axon::core::Result<void>::Err(
                    MakeSoaError(axon::core::StatusCode::kInvalidArgument));
            }
            break;
        case SdMessageKind::kFind:
            if (out.instance_id == 0U) {
                return axon::core::Result<void>::Err(
                    MakeSoaError(axon::core::StatusCode::kInvalidArgument));
            }
            break;
        default:
            return axon::core::Result<void>::Err(
                MakeSoaError(axon::core::StatusCode::kInvalidArgument));
    }

    return axon::core::Result<void>::Ok();
}

/**
 * @brief 生成跨进程重启与跨 ECU 冷重启严格递增且跨进程防碰撞的 64 位非零 `provider_epoch`。
 *
 * @details **双路径生成策略**：
 *          - 有有效壁钟（`>= 2020-01-01`）：`高 42 位 UTC 毫秒 | 低 22 位 (PID ^ 单调时钟混洗)`；
 *          - 无有效壁钟回退路径：`高 48 位单调时钟微秒 (mono_ns >> 10) | 低 16 位 PID 盐值`；
 *          - 同进程连续多次调用经原子 CAS 比较 `high_water` 保证严格递增且永不为 `0`。
 * @param high_water 进程内原子高水位记录引用。
 * @return 非零 64 位单调实例代次。
 */
[[nodiscard]] inline std::uint64_t GenerateProviderEpoch(
    std::atomic<std::uint64_t>& high_water) noexcept {
    const std::uint64_t utc_ms = axon::osal::SystemNowMs();
    const std::uint64_t mono_ns = axon::osal::MonotonicNowNs();
    const std::uint64_t pid = axon::osal::CurrentPid();

    std::uint64_t candidate = 0U;
    if (utc_ms >= kValidUtcEpochThresholdMs) {
        // 高 42 位 UTC 毫秒（可用至公元 2109 年）| 低 22 位进程与单调时钟混洗盐值
        const std::uint64_t salt = ((pid * 2654435761ULL) ^ (mono_ns >> 8U)) & 0x3FFFFFULL;
        candidate = ((utc_ms & 0x3FFFFFFFFFFULL) << 22U) | salt;
    } else {
        // 无壁钟回退：高 48 位单调时间 (~1us 粒度) | 低 16 位 PID 混洗盐 (防多进程同拍冷启碰撞)
        const std::uint64_t mono_tick = (mono_ns >> 10U) & 0x0000FFFFFFFFFFFFULL;
        const std::uint64_t pid_salt = ((pid * 2654435761ULL) ^ (mono_ns & 0xFFFFULL)) & 0xFFFFULL;
        candidate = (mono_tick << 16U) | pid_salt;
    }
    if (candidate == 0U) {
        candidate = 1U;
    }

    std::uint64_t prev = high_water.load(std::memory_order_relaxed);
    for (;;) {
        std::uint64_t next = (candidate > prev) ? candidate : (prev + 1ULL);
        if (next == 0U) {
            next = 1U;
        }
        if (high_water.compare_exchange_weak(prev, next, std::memory_order_acq_rel,
                                             std::memory_order_relaxed)) {
            return next;
        }
    }
}

}  // namespace axon::soa::detail
