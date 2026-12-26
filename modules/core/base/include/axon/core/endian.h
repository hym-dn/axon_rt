/**
 * @file endian.h
 * @brief 定义定宽整数字节序转换与大端/小端安全读写工具函数。
 */

#pragma once

#include <axon/core/error_code.h>
#include <axon/core/result.h>
#include <axon/core/span.h>

#include <cstdint>
#include <cstring>

namespace axon::core {

/**
 * @brief 探测当前主机是否为小端字节序。
 *
 * @return 主机为小端返回 `true`，大端返回 `false`。
 */
[[nodiscard]] inline bool IsLittleEndian() noexcept {
    const std::uint16_t probe = 0x0102U;
    std::uint8_t first_byte = 0U;
    std::memcpy(&first_byte, &probe, sizeof(first_byte));
    return first_byte == 0x02U;
}

/**
 * @brief 翻转 16 位无符号整数字节序。
 *
 * @param value 待翻转的 16 位整数。
 * @return 字节序翻转后的结果。
 */
[[nodiscard]] constexpr std::uint16_t ByteSwap16(std::uint16_t value) noexcept {
    return static_cast<std::uint16_t>((value >> 8U) | (value << 8U));
}

/**
 * @brief 翻转 32 位无符号整数字节序。
 *
 * @param value 待翻转的 32 位整数。
 * @return 字节序翻转后的结果。
 */
[[nodiscard]] constexpr std::uint32_t ByteSwap32(std::uint32_t value) noexcept {
    return ((value & 0x000000FFUL) << 24U) | ((value & 0x0000FF00UL) << 8U) |
           ((value & 0x00FF0000UL) >> 8U) | ((value & 0xFF000000UL) >> 24U);
}

/**
 * @brief 翻转 64 位无符号整数字节序。
 *
 * @param value 待翻转的 64 位整数。
 * @return 字节序翻转后的结果。
 */
[[nodiscard]] constexpr std::uint64_t ByteSwap64(std::uint64_t value) noexcept {
    return ((value & 0x00000000000000FFULL) << 56U) |
           ((value & 0x000000000000FF00ULL) << 40U) |
           ((value & 0x0000000000FF0000ULL) << 24U) |
           ((value & 0x00000000FF000000ULL) << 8U) |
           ((value & 0x000000FF00000000ULL) >> 8U) |
           ((value & 0x0000FF0000000000ULL) >> 24U) |
           ((value & 0x00FF000000000000ULL) >> 40U) |
           ((value & 0xFF00000000000000ULL) >> 56U);
}

/**
 * @brief 将 16 位主机字节序整数转换为网络字节序（大端）。
 *
 * @param value 主机字节序的 16 位无符号整数。
 * @return 大端字节序表示的 16 位无符号整数。
 */
[[nodiscard]] inline std::uint16_t HostToBig16(std::uint16_t value) noexcept {
    return IsLittleEndian() ? ByteSwap16(value) : value;
}

/**
 * @brief 将 32 位主机字节序整数转换为网络字节序（大端）。
 *
 * @param value 主机字节序的 32 位无符号整数。
 * @return 大端字节序表示的 32 位无符号整数。
 */
[[nodiscard]] inline std::uint32_t HostToBig32(std::uint32_t value) noexcept {
    return IsLittleEndian() ? ByteSwap32(value) : value;
}

/**
 * @brief 将 64 位主机字节序整数转换为网络字节序（大端）。
 *
 * @param value 主机字节序的 64 位无符号整数。
 * @return 大端字节序表示的 64 位无符号整数。
 */
[[nodiscard]] inline std::uint64_t HostToBig64(std::uint64_t value) noexcept {
    return IsLittleEndian() ? ByteSwap64(value) : value;
}

/**
 * @brief 将 16 位网络字节序（大端）整数转换为主机字节序。
 *
 * @param value 大端字节序的 16 位无符号整数。
 * @return 主机字节序表示的 16 位无符号整数。
 */
[[nodiscard]] inline std::uint16_t BigToHost16(std::uint16_t value) noexcept {
    return HostToBig16(value);
}

/**
 * @brief 将 32 位网络字节序（大端）整数转换为主机字节序。
 *
 * @param value 大端字节序的 32 位无符号整数。
 * @return 主机字节序表示的 32 位无符号整数。
 */
[[nodiscard]] inline std::uint32_t BigToHost32(std::uint32_t value) noexcept {
    return HostToBig32(value);
}

/**
 * @brief 将 64 位网络字节序（大端）整数转换为主机字节序。
 *
 * @param value 大端字节序的 64 位无符号整数。
 * @return 主机字节序表示的 64 位无符号整数。
 */
[[nodiscard]] inline std::uint64_t BigToHost64(std::uint64_t value) noexcept {
    return HostToBig64(value);
}

/**
 * @brief 将 16 位主机字节序整数转换为小端字节序。
 *
 * @param value 主机字节序的 16 位无符号整数。
 * @return 小端字节序表示的 16 位无符号整数。
 */
[[nodiscard]] inline std::uint16_t HostToLittle16(std::uint16_t value) noexcept {
    return IsLittleEndian() ? value : ByteSwap16(value);
}

/**
 * @brief 将 32 位主机字节序整数转换为小端字节序。
 *
 * @param value 主机字节序的 32 位无符号整数。
 * @return 小端字节序表示的 32 位无符号整数。
 */
[[nodiscard]] inline std::uint32_t HostToLittle32(std::uint32_t value) noexcept {
    return IsLittleEndian() ? value : ByteSwap32(value);
}

/**
 * @brief 将 64 位主机字节序整数转换为小端字节序。
 *
 * @param value 主机字节序的 64 位无符号整数。
 * @return 小端字节序表示的 64 位无符号整数。
 */
[[nodiscard]] inline std::uint64_t HostToLittle64(std::uint64_t value) noexcept {
    return IsLittleEndian() ? value : ByteSwap64(value);
}

/**
 * @brief 将 16 位小端字节序整数转换为主机字节序。
 *
 * @param value 小端字节序的 16 位无符号整数。
 * @return 主机字节序表示的 16 位无符号整数。
 */
[[nodiscard]] inline std::uint16_t LittleToHost16(std::uint16_t value) noexcept {
    return HostToLittle16(value);
}

/**
 * @brief 将 32 位小端字节序整数转换为主机字节序。
 *
 * @param value 小端字节序的 32 位无符号整数。
 * @return 主机字节序表示的 32 位无符号整数。
 */
[[nodiscard]] inline std::uint32_t LittleToHost32(std::uint32_t value) noexcept {
    return HostToLittle32(value);
}

/**
 * @brief 将 64 位小端字节序整数转换为主机字节序。
 *
 * @param value 小端字节序的 64 位无符号整数。
 * @return 主机字节序表示的 64 位无符号整数。
 */
[[nodiscard]] inline std::uint64_t LittleToHost64(std::uint64_t value) noexcept {
    return HostToLittle64(value);
}

/**
 * @brief 将 16 位整数按大端字节序写入目标缓冲区。
 *
 * @param dst 目标可写字节视图，长度须不少于 2 字节。
 * @param value 待写入的主机字节序值。
 * @return 成功返回 `Result<void>::Ok()`；缓冲区不足返回 `StatusCode::kBufferTooSmall`。
 */
[[nodiscard]] inline Result<void> WriteBigEndian16(ByteSpan dst, std::uint16_t value) noexcept {
    if (dst.Size() < sizeof(std::uint16_t) || dst.Data() == nullptr) {
        return Result<void>::Err(MakeError(ErrorDomain::kCore, StatusCode::kBufferTooSmall));
    }
    const std::uint16_t be = HostToBig16(value);
    std::memcpy(dst.Data(), &be, sizeof(be));
    return Result<void>::Ok();
}

/**
 * @brief 将 32 位整数按大端字节序写入目标缓冲区。
 *
 * @param dst 目标可写字节视图，长度须不少于 4 字节。
 * @param value 待写入的主机字节序值。
 * @return 成功返回 `Result<void>::Ok()`；缓冲区不足返回 `StatusCode::kBufferTooSmall`。
 */
[[nodiscard]] inline Result<void> WriteBigEndian32(ByteSpan dst, std::uint32_t value) noexcept {
    if (dst.Size() < sizeof(std::uint32_t) || dst.Data() == nullptr) {
        return Result<void>::Err(MakeError(ErrorDomain::kCore, StatusCode::kBufferTooSmall));
    }
    const std::uint32_t be = HostToBig32(value);
    std::memcpy(dst.Data(), &be, sizeof(be));
    return Result<void>::Ok();
}

/**
 * @brief 将 64 位整数按大端字节序写入目标缓冲区。
 *
 * @param dst 目标可写字节视图，长度须不少于 8 字节。
 * @param value 待写入的主机字节序值。
 * @return 成功返回 `Result<void>::Ok()`；缓冲区不足返回 `StatusCode::kBufferTooSmall`。
 */
[[nodiscard]] inline Result<void> WriteBigEndian64(ByteSpan dst, std::uint64_t value) noexcept {
    if (dst.Size() < sizeof(std::uint64_t) || dst.Data() == nullptr) {
        return Result<void>::Err(MakeError(ErrorDomain::kCore, StatusCode::kBufferTooSmall));
    }
    const std::uint64_t be = HostToBig64(value);
    std::memcpy(dst.Data(), &be, sizeof(be));
    return Result<void>::Ok();
}

/**
 * @brief 从只读缓冲区按大端字节序读取 16 位无符号整数。
 *
 * @param src 源只读字节视图，长度须不少于 2 字节。
 * @return 成功返回主机字节序值；缓冲区不足返回 `StatusCode::kBufferTooSmall`。
 */
[[nodiscard]] inline Result<std::uint16_t> ReadBigEndian16(ConstByteSpan src) noexcept {
    if (src.Size() < sizeof(std::uint16_t) || src.Data() == nullptr) {
        return Result<std::uint16_t>::Err(
            MakeError(ErrorDomain::kCore, StatusCode::kBufferTooSmall));
    }
    std::uint16_t be = 0U;
    std::memcpy(&be, src.Data(), sizeof(be));
    return Result<std::uint16_t>::Ok(BigToHost16(be));
}

/**
 * @brief 从只读缓冲区按大端字节序读取 32 位无符号整数。
 *
 * @param src 源只读字节视图，长度须不少于 4 字节。
 * @return 成功返回主机字节序值；缓冲区不足返回 `StatusCode::kBufferTooSmall`。
 */
[[nodiscard]] inline Result<std::uint32_t> ReadBigEndian32(ConstByteSpan src) noexcept {
    if (src.Size() < sizeof(std::uint32_t) || src.Data() == nullptr) {
        return Result<std::uint32_t>::Err(
            MakeError(ErrorDomain::kCore, StatusCode::kBufferTooSmall));
    }
    std::uint32_t be = 0U;
    std::memcpy(&be, src.Data(), sizeof(be));
    return Result<std::uint32_t>::Ok(BigToHost32(be));
}

/**
 * @brief 从只读缓冲区按大端字节序读取 64 位无符号整数。
 *
 * @param src 源只读字节视图，长度须不少于 8 字节。
 * @return 成功返回主机字节序值；缓冲区不足返回 `StatusCode::kBufferTooSmall`。
 */
[[nodiscard]] inline Result<std::uint64_t> ReadBigEndian64(ConstByteSpan src) noexcept {
    if (src.Size() < sizeof(std::uint64_t) || src.Data() == nullptr) {
        return Result<std::uint64_t>::Err(
            MakeError(ErrorDomain::kCore, StatusCode::kBufferTooSmall));
    }
    std::uint64_t be = 0U;
    std::memcpy(&be, src.Data(), sizeof(be));
    return Result<std::uint64_t>::Ok(BigToHost64(be));
}

/**
 * @brief 将 16 位整数按小端字节序写入目标缓冲区。
 *
 * @param dst 目标可写字节视图，长度须不少于 2 字节。
 * @param value 待写入的主机字节序值。
 * @return 成功返回 `Result<void>::Ok()`；缓冲区不足返回 `StatusCode::kBufferTooSmall`。
 */
[[nodiscard]] inline Result<void> WriteLittleEndian16(ByteSpan dst, std::uint16_t value) noexcept {
    if (dst.Size() < sizeof(std::uint16_t) || dst.Data() == nullptr) {
        return Result<void>::Err(MakeError(ErrorDomain::kCore, StatusCode::kBufferTooSmall));
    }
    const std::uint16_t le = HostToLittle16(value);
    std::memcpy(dst.Data(), &le, sizeof(le));
    return Result<void>::Ok();
}

/**
 * @brief 将 32 位整数按小端字节序写入目标缓冲区。
 *
 * @param dst 目标可写字节视图，长度须不少于 4 字节。
 * @param value 待写入的主机字节序值。
 * @return 成功返回 `Result<void>::Ok()`；缓冲区不足返回 `StatusCode::kBufferTooSmall`。
 */
[[nodiscard]] inline Result<void> WriteLittleEndian32(ByteSpan dst, std::uint32_t value) noexcept {
    if (dst.Size() < sizeof(std::uint32_t) || dst.Data() == nullptr) {
        return Result<void>::Err(MakeError(ErrorDomain::kCore, StatusCode::kBufferTooSmall));
    }
    const std::uint32_t le = HostToLittle32(value);
    std::memcpy(dst.Data(), &le, sizeof(le));
    return Result<void>::Ok();
}

/**
 * @brief 将 64 位整数按小端字节序写入目标缓冲区。
 *
 * @param dst 目标可写字节视图，长度须不少于 8 字节。
 * @param value 待写入的主机字节序值。
 * @return 成功返回 `Result<void>::Ok()`；缓冲区不足返回 `StatusCode::kBufferTooSmall`。
 */
[[nodiscard]] inline Result<void> WriteLittleEndian64(ByteSpan dst, std::uint64_t value) noexcept {
    if (dst.Size() < sizeof(std::uint64_t) || dst.Data() == nullptr) {
        return Result<void>::Err(MakeError(ErrorDomain::kCore, StatusCode::kBufferTooSmall));
    }
    const std::uint64_t le = HostToLittle64(value);
    std::memcpy(dst.Data(), &le, sizeof(le));
    return Result<void>::Ok();
}

/**
 * @brief 从只读缓冲区按小端字节序读取 16 位无符号整数。
 *
 * @param src 源只读字节视图，长度须不少于 2 字节。
 * @return 成功返回主机字节序值；缓冲区不足返回 `StatusCode::kBufferTooSmall`。
 */
[[nodiscard]] inline Result<std::uint16_t> ReadLittleEndian16(ConstByteSpan src) noexcept {
    if (src.Size() < sizeof(std::uint16_t) || src.Data() == nullptr) {
        return Result<std::uint16_t>::Err(
            MakeError(ErrorDomain::kCore, StatusCode::kBufferTooSmall));
    }
    std::uint16_t le = 0U;
    std::memcpy(&le, src.Data(), sizeof(le));
    return Result<std::uint16_t>::Ok(LittleToHost16(le));
}

/**
 * @brief 从只读缓冲区按小端字节序读取 32 位无符号整数。
 *
 * @param src 源只读字节视图，长度须不少于 4 字节。
 * @return 成功返回主机字节序值；缓冲区不足返回 `StatusCode::kBufferTooSmall`。
 */
[[nodiscard]] inline Result<std::uint32_t> ReadLittleEndian32(ConstByteSpan src) noexcept {
    if (src.Size() < sizeof(std::uint32_t) || src.Data() == nullptr) {
        return Result<std::uint32_t>::Err(
            MakeError(ErrorDomain::kCore, StatusCode::kBufferTooSmall));
    }
    std::uint32_t le = 0U;
    std::memcpy(&le, src.Data(), sizeof(le));
    return Result<std::uint32_t>::Ok(LittleToHost32(le));
}

/**
 * @brief 从只读缓冲区按小端字节序读取 64 位无符号整数。
 *
 * @param src 源只读字节视图，长度须不少于 8 字节。
 * @return 成功返回主机字节序值；缓冲区不足返回 `StatusCode::kBufferTooSmall`。
 */
[[nodiscard]] inline Result<std::uint64_t> ReadLittleEndian64(ConstByteSpan src) noexcept {
    if (src.Size() < sizeof(std::uint64_t) || src.Data() == nullptr) {
        return Result<std::uint64_t>::Err(
            MakeError(ErrorDomain::kCore, StatusCode::kBufferTooSmall));
    }
    std::uint64_t le = 0U;
    std::memcpy(&le, src.Data(), sizeof(le));
    return Result<std::uint64_t>::Ok(LittleToHost64(le));
}

}  // namespace axon::core
