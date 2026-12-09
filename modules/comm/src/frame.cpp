#include <axon/comm/frame.h>

#include <axon/core/crc.h>
#include <axon/core/endian.h>

#include <array>

namespace axon::comm {

namespace {

constexpr std::uint64_t kFnv1aOffsetBasis = 14695981039346656037ULL;
constexpr std::uint64_t kFnv1aPrime = 1099511628211ULL;
constexpr std::size_t kCrcCoveredBytes = 36U;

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

void SerializeHeaderPrefix(const FrameHeader& header, axon::core::ByteSpan dst) noexcept {
    (void)axon::core::WriteLittleEndian32(dst.Subspan(0U, 4U), header.magic);
    dst[4] = header.version;
    dst[5] = static_cast<std::uint8_t>(header.type);
    (void)axon::core::WriteLittleEndian16(dst.Subspan(6U, 2U), header.flags);
    (void)axon::core::WriteLittleEndian64(dst.Subspan(8U, 8U), header.endpoint_hash);
    (void)axon::core::WriteLittleEndian64(dst.Subspan(16U, 8U), header.correlation_id);
    (void)axon::core::WriteLittleEndian64(dst.Subspan(24U, 8U), header.timestamp_ns);
    (void)axon::core::WriteLittleEndian32(dst.Subspan(32U, 4U), header.payload_size);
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
    (void)axon::core::WriteLittleEndian32(dst.Subspan(kCrcCoveredBytes, 4U), crc);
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

}  // namespace axon::comm
