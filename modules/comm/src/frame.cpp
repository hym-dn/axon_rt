/**
 * @file frame.cpp
 * @brief 通信帧头编解码、端点哈希计算与 E2E 端到端保护实现。
 */

#include <axon/comm/frame.h>

#include <axon/core/assert.h>
#include <axon/core/crc.h>
#include <axon/core/endian.h>

#include <array>

namespace axon::comm {

namespace {

constexpr std::uint64_t kFnv1aOffsetBasis = 14695981039346656037ULL;
constexpr std::uint64_t kFnv1aPrime = 1099511628211ULL;
constexpr std::size_t kCrcCoveredBytes = 36U;

/**
 * @brief 校验原始帧类型字节是否属于协议已定义的 `FrameType` 枚举值。
 *
 * @param raw_type 帧头中解码得到的原始帧类型字节。
 * @return 若为合法的 `FrameType` 值返回 `true`，否则返回 `false`。
 */
[[nodiscard]] bool IsValidFrameType(std::uint8_t raw_type) noexcept {
    switch (static_cast<FrameType>(raw_type)) {
        case FrameType::kPublish:
        case FrameType::kRpcRequest:
        case FrameType::kRpcResponse:
        case FrameType::kRpcError:
        case FrameType::kHeartbeat:
            return true;
        default:
            return false;
    }
}

/**
 * @brief 将帧头前 36 字节（不含尾部 CRC32）按规范小端序序列化至目标缓冲区。
 *
 * @param header 待序列化的通信帧头结构。
 * @param dst 目标写入缓冲区，调用方须确保长度不少于 `kCrcCoveredBytes`（36 字节）。
 */
void SerializeHeaderPrefix(const FrameHeader& header, axon::core::ByteSpan dst) noexcept {
    AXON_ASSERT(axon::core::WriteLittleEndian32(dst.Subspan(0U, 4U), header.magic).HasValue());
    dst[4] = header.version;
    dst[5] = static_cast<std::uint8_t>(header.type);
    AXON_ASSERT(axon::core::WriteLittleEndian16(dst.Subspan(6U, 2U), header.flags).HasValue());
    AXON_ASSERT(
        axon::core::WriteLittleEndian64(dst.Subspan(8U, 8U), header.endpoint_hash).HasValue());
    AXON_ASSERT(
        axon::core::WriteLittleEndian64(dst.Subspan(16U, 8U), header.correlation_id).HasValue());
    AXON_ASSERT(
        axon::core::WriteLittleEndian64(dst.Subspan(24U, 8U), header.timestamp_ns).HasValue());
    AXON_ASSERT(
        axon::core::WriteLittleEndian32(dst.Subspan(32U, 4U), header.payload_size).HasValue());
}

}  // namespace

std::uint64_t ComputeEndpointHash(std::string_view name) noexcept {
    std::uint64_t hash = kFnv1aOffsetBasis;
    for (const char ch : name) {
        hash ^= static_cast<std::uint8_t>(ch);
        hash *= kFnv1aPrime;
    }
    return hash;
}

std::uint32_t ComputeHeaderCrc32(const FrameHeader& header) noexcept {
    std::array<std::uint8_t, kCrcCoveredBytes> prefix{};
    SerializeHeaderPrefix(header, axon::core::ByteSpan(prefix.data(), prefix.size()));
    return axon::core::Crc32Ieee(axon::core::ConstByteSpan(prefix.data(), prefix.size()));
}

axon::core::Result<void> EncodeFrameHeader(const FrameHeader& header,
                                           axon::core::ByteSpan dst) noexcept {
    if (dst.Size() < kFrameHeaderSize || dst.Data() == nullptr) {
        return axon::core::Result<void>::Err(
            MakeCommError(axon::core::StatusCode::kBufferTooSmall));
    }
    if (header.magic != kFrameMagic || header.version != kFrameVersion ||
        !IsValidFrameType(static_cast<std::uint8_t>(header.type)) ||
        header.payload_size > kMaxFramePayloadSize) {
        return axon::core::Result<void>::Err(
            MakeCommError(axon::core::StatusCode::kInvalidArgument));
    }
    SerializeHeaderPrefix(header, dst.First(kCrcCoveredBytes));
    const std::uint32_t crc =
        axon::core::Crc32Ieee(axon::core::ConstByteSpan(dst.Data(), kCrcCoveredBytes));
    AXON_ASSERT(axon::core::WriteLittleEndian32(dst.Subspan(kCrcCoveredBytes, 4U), crc).HasValue());
    return axon::core::Result<void>::Ok();
}

axon::core::Result<void> DecodeFrameHeader(axon::core::ConstByteSpan src,
                                           FrameHeader& out) noexcept {
    if (src.Size() < kFrameHeaderSize || src.Data() == nullptr) {
        return axon::core::Result<void>::Err(
            MakeCommError(axon::core::StatusCode::kBufferTooSmall));
    }

    const std::uint32_t magic = axon::core::ReadLittleEndian32(src.Subspan(0U, 4U)).Value();
    const std::uint8_t version = src[4];
    const std::uint8_t raw_type = src[5];
    const std::uint16_t flags = axon::core::ReadLittleEndian16(src.Subspan(6U, 2U)).Value();
    const std::uint64_t endpoint_hash = axon::core::ReadLittleEndian64(src.Subspan(8U, 8U)).Value();
    const std::uint64_t correlation_id =
        axon::core::ReadLittleEndian64(src.Subspan(16U, 8U)).Value();
    const std::uint64_t timestamp_ns = axon::core::ReadLittleEndian64(src.Subspan(24U, 8U)).Value();
    const std::uint32_t payload_size = axon::core::ReadLittleEndian32(src.Subspan(32U, 4U)).Value();
    const std::uint32_t expected_crc =
        axon::core::ReadLittleEndian32(src.Subspan(kCrcCoveredBytes, 4U)).Value();

    if (magic != kFrameMagic || version != kFrameVersion || !IsValidFrameType(raw_type) ||
        payload_size > kMaxFramePayloadSize) {
        return axon::core::Result<void>::Err(
            MakeCommError(axon::core::StatusCode::kSerializationFailed));
    }

    const std::uint32_t actual_crc = axon::core::Crc32Ieee(src.First(kCrcCoveredBytes));
    if (actual_crc != expected_crc) {
        return axon::core::Result<void>::Err(
            MakeCommError(axon::core::StatusCode::kSerializationFailed));
    }

    out.magic = magic;
    out.version = version;
    out.type = static_cast<FrameType>(raw_type);
    out.flags = flags;
    out.endpoint_hash = endpoint_hash;
    out.correlation_id = correlation_id;
    out.timestamp_ns = timestamp_ns;
    out.payload_size = payload_size;
    out.header_crc32 = expected_crc;
    return axon::core::Result<void>::Ok();
}

void EncodeE2EHeader(std::uint32_t data_id, std::uint32_t counter,
                     axon::core::ConstByteSpan user_payload,
                     axon::core::ByteSpan dst_12b) noexcept {
    if (dst_12b.Size() < kE2EHeaderBytes || dst_12b.Data() == nullptr) {
        return;
    }
    AXON_ASSERT(axon::core::WriteLittleEndian32(dst_12b.Subspan(0U, 4U), data_id).HasValue());
    AXON_ASSERT(axon::core::WriteLittleEndian32(dst_12b.Subspan(4U, 4U), counter).HasValue());
    std::uint32_t crc = axon::core::Crc32IeeeUpdate(
        0U, axon::core::ConstByteSpan(dst_12b.Data(), 8U));
    crc = axon::core::Crc32IeeeUpdate(crc, user_payload);
    AXON_ASSERT(axon::core::WriteLittleEndian32(dst_12b.Subspan(8U, 4U), crc).HasValue());
}

E2ECheckStatus VerifyE2EPayload(const E2EConfig& cfg, std::uint16_t frame_flags,
                                axon::core::ConstByteSpan wire_payload, E2ECheckState& state,
                                axon::core::ConstByteSpan& out_user_payload) noexcept {
    if (!cfg.enabled) {
        out_user_payload = wire_payload;
        return E2ECheckStatus::kOk;
    }
    if ((frame_flags & kFrameFlagE2EProtected) == 0U || wire_payload.Size() < kE2EHeaderBytes ||
        wire_payload.Data() == nullptr) {
        out_user_payload = {};
        return E2ECheckStatus::kError;
    }

    const std::uint32_t rx_data_id =
        axon::core::ReadLittleEndian32(wire_payload.Subspan(0U, 4U)).Value();
    const std::uint32_t rx_counter =
        axon::core::ReadLittleEndian32(wire_payload.Subspan(4U, 4U)).Value();
    const std::uint32_t rx_crc =
        axon::core::ReadLittleEndian32(wire_payload.Subspan(8U, 4U)).Value();
    const axon::core::ConstByteSpan user_payload = wire_payload.Subspan(kE2EHeaderBytes);

    std::uint32_t actual_crc = axon::core::Crc32IeeeUpdate(0U, wire_payload.First(8U));
    actual_crc = axon::core::Crc32IeeeUpdate(actual_crc, user_payload);

    if (rx_data_id != cfg.data_id || actual_crc != rx_crc) {
        out_user_payload = {};
        return E2ECheckStatus::kError;
    }

    out_user_payload = user_payload;
    if (!state.initialized) {
        state.initialized = true;
        state.last_counter = rx_counter;
        return E2ECheckStatus::kInitial;
    }

    const std::uint32_t delta = rx_counter - state.last_counter;
    if (delta == 0U) {
        return E2ECheckStatus::kRepeated;
    }
    state.last_counter = rx_counter;
    if (delta > static_cast<std::uint32_t>(cfg.max_delta_counter)) {
        return E2ECheckStatus::kWrongSequence;
    }
    return E2ECheckStatus::kOk;
}

}  // namespace axon::comm
