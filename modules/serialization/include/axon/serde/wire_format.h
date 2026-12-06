/**
 * @file wire_format.h
 * @brief 定义 AxonRT 序列化线格式、字节序、长度字段宽度与编解码配置。
 */

#pragma once

#include <array>
#include <cstddef>
#include <cstdint>

namespace axon::serde {

/**
 * @brief 支持的序列化线格式类型。
 */
enum class WireFormat : std::uint8_t {
    kCompactBinary = 0,  ///< 紧凑二进制线格式（无冗余嵌套长度前缀，适合同机 IPC/SHM）
    kSomeIp = 1,         ///< SOME/IP 标准线格式（大端网络序、长度前缀回填、UTF-8 BOM+NUL 字符串）
    kSomeIpTlv = 2,      ///< SOME/IP TLV 扩展线格式（预留标签扩展）
};

/**
 * @brief 字节序枚举。
 */
enum class Endianness : std::uint8_t {
    kBig = 0,     ///< 大端序（网络字节序）
    kLittle = 1,  ///< 小端序
};

/**
 * @brief 变长字段（字符串/容器/嵌套结构体）长度前缀字节宽度。
 */
enum class LengthFieldWidth : std::uint8_t {
    kZero = 0,  ///< 无长度前缀
    kOne = 1,   ///< 1 字节无符号长度（上限 255）
    kTwo = 2,   ///< 2 字节无符号长度（上限 65535）
    kFour = 4,  ///< 4 字节无符号长度（默认，上限 4 GiB）
};

/// @brief SOME/IP UTF-8 字符串标准 BOM 字节序列（0xEF, 0xBB, 0xBF）。
inline constexpr std::array<std::uint8_t, 3U> kUtf8Bom{0xEFU, 0xBBU, 0xBFU};

/**
 * @brief 序列化与反序列化编解码配置及安全边界参数。
 */
struct CodecConfig {
    WireFormat format{WireFormat::kSomeIp};                        ///< 线格式
    Endianness endianness{Endianness::kBig};                       ///< 字节序
    LengthFieldWidth default_length_width{LengthFieldWidth::kFour};  ///< 默认长度字段宽度
    bool string_with_utf8_bom{true};     ///< SOME/IP 字符串是否携带 3 字节 UTF-8 BOM 与 1 字节 NUL
    bool top_level_length_prefix{false};  ///< 顶层结构体是否携带外层长度前缀（默认省略）
    std::size_t max_container_elements{65536U};  ///< 变长容器允许的最大元素数（防畸形报文 OOM）
    std::size_t max_nesting_depth{32U};          ///< 最大结构体嵌套深度（防栈溢出）

    /**
     * @brief 返回标准 SOME/IP 编解码预设配置（大端、4 字节长度前缀、UTF-8 BOM+NUL）。
     *
     * @return SOME/IP 默认 `CodecConfig`。
     */
    [[nodiscard]] static constexpr CodecConfig SomeIp() noexcept {
        CodecConfig cfg{};
        cfg.format = WireFormat::kSomeIp;
        cfg.endianness = Endianness::kBig;
        cfg.default_length_width = LengthFieldWidth::kFour;
        cfg.string_with_utf8_bom = true;
        cfg.top_level_length_prefix = false;
        return cfg;
    }

    /**
     * @brief 返回紧凑二进制编解码预设配置（小端、无多余长度前缀与 BOM）。
     *
     * @return CompactBinary 默认 `CodecConfig`。
     */
    [[nodiscard]] static constexpr CodecConfig CompactBinary() noexcept {
        CodecConfig cfg{};
        cfg.format = WireFormat::kCompactBinary;
        cfg.endianness = Endianness::kLittle;
        cfg.default_length_width = LengthFieldWidth::kFour;
        cfg.string_with_utf8_bom = false;
        cfg.top_level_length_prefix = false;
        return cfg;
    }
};

}  // namespace axon::serde
