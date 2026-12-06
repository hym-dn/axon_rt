#include <axon/comm/frame.h>

#include <axon/core/endian.h>

#include <array>
#include <cstring>

namespace axon::comm {

namespace {

constexpr std::uint64_t kFnv1aOffsetBasis = 14695981039346656037ULL;
constexpr std::uint64_t kFnv1aPrime = 1099511628211ULL;
constexpr std::size_t kCrcCoveredBytes = 36U;

void WriteLe16(std::uint8_t* dst, std::uint16_t val) noexcept {
    dst[0] = static_cast<std::uint8_t>(val & 0xFFU);
    dst[1] = static_cast<std::uint8_t>((val >> 8U) & 0xFFU);
}

void WriteLe32(std::uint8_t* dst, std::uint32_t val) noexcept {
    dst[0] = static_cast<std::uint8_t>(val & 0xFFU);
    dst[1] = static_cast<std::uint8_t>((val >> 8U) & 0xFFU);
    dst[2] = static_cast<std::uint8_t>((val >> 16U) & 0xFFU);
    dst[3] = static_cast<std::uint8_t>((val >> 24U) & 0xFFU);
}

void WriteLe64(std::uint8_t* dst, std::uint64_t val) noexcept {
    for (std::size_t i = 0U; i < 8U; ++i) {
        dst[i] = static_cast<std::uint8_t>((val >> (i * 8U)) & 0xFFU);
    }
}

[[nodiscard]] std::uint16_t ReadLe16(const std::uint8_t* src) noexcept {
    return static_cast<std::uint16_t>(static_cast<std::uint16_t>(src[0]) |
                                      (static_cast<std::uint16_t>(src[1]) << 8U));
}

[[nodiscard]] std::uint32_t ReadLe32(const std::uint8_t* src) noexcept {
    return static_cast<std::uint32_t>(src[0]) |
           (static_cast<std::uint32_t>(src[1]) << 8U) |
           (static_cast<std::uint32_t>(src[2]) << 16U) |
           (static_cast<std::uint32_t>(src[3]) << 24U);
}

[[nodiscard]] std::uint64_t ReadLe64(const std::uint8_t* src) noexcept {
    std::uint64_t out = 0U;
    for (std::size_t i = 0U; i < 8U; ++i) {
        out |= (static_cast<std::uint64_t>(src[i]) << (i * 8U));
    }
    return out;
}

[[nodiscard]] std::uint32_t CalcCrc32Ieee(const std::uint8_t* data, std::size_t len) noexcept {
    std::uint32_t crc = 0xFFFFFFFFU;
    for (std::size_t i = 0U; i < len; ++i) {
        crc ^= static_cast<std::uint32_t>(data[i]);
        for (std::uint32_t bit = 0U; bit < 8U; ++bit) {
            const std::uint32_t mask = (crc & 1U) != 0U ? 0xEDB88320U : 0U;
            crc = (crc >> 1U) ^ mask;
        }
    }
    return ~crc;
}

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

void SerializeHeaderPrefix(const FrameHeader& header, std::uint8_t* dst) noexcept {
    WriteLe32(dst + 0U, header.magic);
    dst[4] = header.version;
    dst[5] = static_cast<std::uint8_t>(header.type);
    WriteLe16(dst + 6U, header.flags);
    WriteLe64(dst + 8U, header.endpoint_hash);
    WriteLe64(dst + 16U, header.correlation_id);
    WriteLe64(dst + 24U, header.timestamp_ns);
    WriteLe32(dst + 32U, header.payload_size);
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
    SerializeHeaderPrefix(header, prefix.data());
    return CalcCrc32Ieee(prefix.data(), prefix.size());
}

axon::core::Result<void> EncodeFrameHeader(
    const FrameHeader& header, axon::core::ByteSpan dst) noexcept {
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

    SerializeHeaderPrefix(header, dst.Data());
    const std::uint32_t crc = CalcCrc32Ieee(dst.Data(), kCrcCoveredBytes);
    WriteLe32(dst.Data() + kCrcCoveredBytes, crc);
    return axon::core::Result<void>::Ok();
}

axon::core::Result<void> DecodeFrameHeader(
    axon::core::ConstByteSpan src, FrameHeader& out) noexcept {
    if (src.Size() < kFrameHeaderSize || src.Data() == nullptr) {
        return axon::core::Result<void>::Err(
            MakeCommError(axon::core::StatusCode::kBufferTooSmall));
    }

    const std::uint8_t* bytes = src.Data();
    const std::uint32_t magic = ReadLe32(bytes + 0U);
    const std::uint8_t version = bytes[4];
    const std::uint8_t raw_type = bytes[5];
    const std::uint16_t flags = ReadLe16(bytes + 6U);
    const std::uint64_t endpoint_hash = ReadLe64(bytes + 8U);
    const std::uint64_t correlation_id = ReadLe64(bytes + 16U);
    const std::uint64_t timestamp_ns = ReadLe64(bytes + 24U);
    const std::uint32_t payload_size = ReadLe32(bytes + 32U);
    const std::uint32_t expected_crc = ReadLe32(bytes + kCrcCoveredBytes);

    if (magic != kFrameMagic || version != kFrameVersion || !IsValidFrameType(raw_type) ||
        payload_size > kMaxFramePayloadSize) {
        return axon::core::Result<void>::Err(
            MakeCommError(axon::core::StatusCode::kSerializationFailed));
    }

    const std::uint32_t actual_crc = CalcCrc32Ieee(bytes, kCrcCoveredBytes);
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
