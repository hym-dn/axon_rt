/**
 * @file crc.h
 * @brief 定义零依赖、无异常的常用车载校验和算法（IEEE 802.3 CRC32 与 CRC16-CCITT-FALSE）。
 */

#pragma once

#include <axon/core/span.h>

#include <array>
#include <cstddef>
#include <cstdint>

namespace axon::core {

namespace detail {

/// @brief 编译期生成 IEEE 802.3 CRC32（反转多项式 0xEDB88320）256 项查表。
[[nodiscard]] constexpr std::array<std::uint32_t, 256U> MakeCrc32IeeeTable() noexcept {
    std::array<std::uint32_t, 256U> table{};
    for (std::uint32_t i = 0U; i < 256U; ++i) {
        std::uint32_t crc = i;
        for (std::uint32_t bit = 0U; bit < 8U; ++bit) {
            const std::uint32_t mask = (crc & 1U) != 0U ? 0xEDB88320U : 0U;
            crc = (crc >> 1U) ^ mask;
        }
        table[i] = crc;
    }
    return table;
}

inline constexpr std::array<std::uint32_t, 256U> kCrc32IeeeTable = MakeCrc32IeeeTable();

}  // namespace detail

/**
 * @brief 流式增量更新 IEEE 802.3 CRC32 校验值。
 *
 * @param prev_crc 上一段数据的最终 CRC32 值（首段传入 `0U`）。
 * @param data 当前数据段只读字节视图。
 * @return 更新后的 IEEE 802.3 CRC32 校验值。
 * @note 线程安全、无堆分配，适用于分块/大文件/OTA 镜像的流式校验。
 */
[[nodiscard]] inline std::uint32_t Crc32IeeeUpdate(
    std::uint32_t prev_crc, ConstByteSpan data) noexcept {
    if (data.Empty() || data.Data() == nullptr) {
        return prev_crc;
    }
    std::uint32_t crc = ~prev_crc;
    const std::uint8_t* ptr = data.Data();
    const std::size_t len = data.Size();
    for (std::size_t i = 0U; i < len; ++i) {
        const std::uint8_t idx = static_cast<std::uint8_t>((crc ^ ptr[i]) & 0xFFU);
        crc = (crc >> 8U) ^ detail::kCrc32IeeeTable[idx];
    }
    return ~crc;
}

/**
 * @brief 计算单段字节缓冲的 IEEE 802.3 CRC32 校验值（标准测试向量 `"123456789"` -> `0xCBF43926`）。
 *
 * @param data 待校验数据只读字节视图。
 * @return 32 位无符号 CRC32 校验值。
 */
[[nodiscard]] inline std::uint32_t Crc32Ieee(ConstByteSpan data) noexcept {
    return Crc32IeeeUpdate(0U, data);
}

/**
 * @brief 计算单段字节缓冲的 CRC16-CCITT-FALSE 校验值（初值 `0xFFFF`，多项式 `0x1021`，
 *        标准测试向量 `"123456789"` -> `0x29B1`）。
 *
 * @param data 待校验数据只读字节视图。
 * @return 16 位无符号 CRC16 校验值。
 */
[[nodiscard]] inline std::uint16_t Crc16Ccitt(ConstByteSpan data) noexcept {
    std::uint16_t crc = 0xFFFFU;
    if (data.Empty() || data.Data() == nullptr) {
        return crc;
    }
    const std::uint8_t* ptr = data.Data();
    const std::size_t len = data.Size();
    for (std::size_t i = 0U; i < len; ++i) {
        crc ^= static_cast<std::uint16_t>(static_cast<std::uint16_t>(ptr[i]) << 8U);
        for (std::uint32_t bit = 0U; bit < 8U; ++bit) {
            if ((crc & 0x8000U) != 0U) {
                crc = static_cast<std::uint16_t>((crc << 1U) ^ 0x1021U);
            } else {
                crc = static_cast<std::uint16_t>(crc << 1U);
            }
        }
    }
    return crc;
}

}  // namespace axon::core
