/**
 * @file serializer.h
 * @brief 定义零堆分配编解码器 `Serializer`/`Deserializer` 及统一顶层序列化函数。
 *
 * @note 线格式速查：
 *   - **SOME/IP 模式（`CodecConfig::SomeIp()`）**：
 *     - 字节序：大端网络序；
 *     - 字符串：`[长度前缀][3B UTF-8 BOM][内容][1B NUL]`（空串写长度 0）；
 *     - 变长容器 / Map：`[总字节长度前缀][元素序列]`（写入时先占位 0，写完回退 `Seek` 回填）；
 *     -
 * 嵌套结构体：`[总字节长度前缀][成员序列]`（支持末尾追加字段的前向/向后兼容；顶层结构体默认无外层长度前缀）。
 *   - **CompactBinary 模式（`CodecConfig::CompactBinary()`）**：
 *     - 字节序：小端；字符串 `[uint32 字节数][原始字节]`；容器 `[uint32
 * 元素个数][元素序列]`；结构体扁平无长度前缀。
 */

#pragma once

#include <axon/core/endian.h>
#include <axon/core/error_code.h>
#include <axon/core/result.h>
#include <axon/core/span.h>
#include <axon/core/static_vector.h>
#include <axon/serde/buffer.h>
#include <axon/serde/reflect.h>
#include <axon/serde/wire_format.h>

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <map>
#include <optional>
#include <string>
#include <string_view>
#include <type_traits>
#include <vector>

namespace axon::serde {

namespace detail {

// --- 编译期容器类型萃取（供 Serializer::Write / Deserializer::Read 的 if constexpr 分派使用）---

template <typename T>
struct IsStdArray : std::false_type {};

template <typename T, std::size_t N>
struct IsStdArray<std::array<T, N>> : std::true_type {};

template <typename T>
struct IsStdVector : std::false_type {};

template <typename T, typename Alloc>
struct IsStdVector<std::vector<T, Alloc>> : std::true_type {};

template <typename T>
struct IsStaticVector : std::false_type {};

template <typename T, std::size_t N>
struct IsStaticVector<axon::core::StaticVector<T, N>> : std::true_type {};

template <typename T>
struct IsStdOptional : std::false_type {};

template <typename T>
struct IsStdOptional<std::optional<T>> : std::true_type {};

template <typename T>
struct IsStdMap : std::false_type {};

template <typename K, typename V, typename Comp, typename Alloc>
struct IsStdMap<std::map<K, V, Comp, Alloc>> : std::true_type {};

/// @brief 单字节标量判定：满足条件的连续容器可直接走整块 memcpy
/// 快路径，无需逐元素循环与字节序转换。
template <typename T>
inline constexpr bool kIsSingleByteScalar =
    std::is_same_v<std::decay_t<T>, std::uint8_t> || std::is_same_v<std::decay_t<T>, std::int8_t> ||
    std::is_same_v<std::decay_t<T>, char>;

// --- 主机字节序 ↔ 线格式字节序转换（当主机序与目标线序不一致时翻转字节）---

[[nodiscard]] inline std::uint16_t HostToWire16(std::uint16_t v, Endianness endian) noexcept {
    const bool need_swap =
        (endian == Endianness::kBig) ? axon::core::IsLittleEndian() : !axon::core::IsLittleEndian();
    return need_swap ? axon::core::ByteSwap16(v) : v;
}

[[nodiscard]] inline std::uint32_t HostToWire32(std::uint32_t v, Endianness endian) noexcept {
    const bool need_swap =
        (endian == Endianness::kBig) ? axon::core::IsLittleEndian() : !axon::core::IsLittleEndian();
    return need_swap ? axon::core::ByteSwap32(v) : v;
}

[[nodiscard]] inline std::uint64_t HostToWire64(std::uint64_t v, Endianness endian) noexcept {
    const bool need_swap =
        (endian == Endianness::kBig) ? axon::core::IsLittleEndian() : !axon::core::IsLittleEndian();
    return need_swap ? axon::core::ByteSwap64(v) : v;
}

[[nodiscard]] inline std::uint16_t WireToHost16(std::uint16_t v, Endianness endian) noexcept {
    return HostToWire16(v, endian);
}

[[nodiscard]] inline std::uint32_t WireToHost32(std::uint32_t v, Endianness endian) noexcept {
    return HostToWire32(v, endian);
}

[[nodiscard]] inline std::uint64_t WireToHost64(std::uint64_t v, Endianness endian) noexcept {
    return HostToWire64(v, endian);
}

}  // namespace detail

/**
 * @brief 强类型、无异常序列化器，支持 SOME/IP 与 CompactBinary 双线格式。
 *
 * @note 不拥有底层 `IByteWriter` 所有权；热路径零隐式堆内存分配。
 */
class Serializer {
public:
    /**
     * @brief 绑定目标写入器与编解码配置构造序列化器。
     *
     * @param writer 目标字节流写入器引用（如 `BufferWriter` 或 `SizingWriter`）。
     * @param config 线格式与安全边界配置，默认 `CodecConfig::SomeIp()`。
     */
    explicit Serializer(IByteWriter& writer, CodecConfig config = CodecConfig::SomeIp()) noexcept
        : writer_(writer), config_(config) {}

    /**
     * @brief 获取当前编解码配置。
     *
     * @return 当前生效的 `CodecConfig` 只读引用。
     */
    [[nodiscard]] const CodecConfig& Config() const noexcept { return config_; }

    /**
     * @brief 获取底层写入器引用。
     *
     * @return 绑定的底层 `IByteWriter` 可变引用。
     */
    [[nodiscard]] IByteWriter& Writer() noexcept { return writer_; }

    /**
     * @brief 写入布尔值（1 字节：`0x00` 或 `0x01`）。
     *
     * @param value 待写入布尔值。
     * @return 成功返回 `Result<void>::Ok()`；缓冲区不足返回 `kBufferTooSmall`。
     */
    [[nodiscard]] axon::core::Result<void> WriteBool(bool value) noexcept {
        const std::uint8_t byte = value ? 1U : 0U;
        return writer_.Write(axon::core::ConstByteSpan(&byte, 1U));
    }

    /**
     * @brief 按配置的字节序写入定宽整数。
     *
     * @tparam T 整数类型（1/2/4/8 字节）。
     * @param value 待写入整数值。
     * @return 成功返回 `Result<void>::Ok()`；失败返回对应错误码。
     */
    template <typename T,
              std::enable_if_t<std::is_integral_v<T> && !std::is_same_v<T, bool>, int> = 0>
    [[nodiscard]] axon::core::Result<void> WriteInt(T value) noexcept {
        using UnsignedT = std::make_unsigned_t<T>;
        const auto raw = static_cast<UnsignedT>(value);

        if constexpr (sizeof(T) == 1U) {
            const auto byte = static_cast<std::uint8_t>(raw);
            return writer_.Write(axon::core::ConstByteSpan(&byte, 1U));
        } else if constexpr (sizeof(T) == 2U) {
            const std::uint16_t wire =
                detail::HostToWire16(static_cast<std::uint16_t>(raw), config_.endianness);
            std::array<std::uint8_t, 2U> bytes{};
            std::memcpy(bytes.data(), &wire, bytes.size());
            return writer_.Write(axon::core::ConstByteSpan(bytes));
        } else if constexpr (sizeof(T) == 4U) {
            const std::uint32_t wire =
                detail::HostToWire32(static_cast<std::uint32_t>(raw), config_.endianness);
            std::array<std::uint8_t, 4U> bytes{};
            std::memcpy(bytes.data(), &wire, bytes.size());
            return writer_.Write(axon::core::ConstByteSpan(bytes));
        } else {
            static_assert(sizeof(T) == 8U, "Only 1/2/4/8-byte integers are supported");
            const std::uint64_t wire =
                detail::HostToWire64(static_cast<std::uint64_t>(raw), config_.endianness);
            std::array<std::uint8_t, 8U> bytes{};
            std::memcpy(bytes.data(), &wire, bytes.size());
            return writer_.Write(axon::core::ConstByteSpan(bytes));
        }
    }

    /**
     * @brief 写入 32 位 IEEE 754 单精度浮点数（通过 `memcpy` 安全转换避免严格别名 UB）。
     *
     * @param value 待写入浮点值。
     * @return 成功返回 `Result<void>::Ok()`；失败返回对应错误码。
     */
    [[nodiscard]] axon::core::Result<void> WriteFloat(float value) noexcept {
        static_assert(sizeof(float) == sizeof(std::uint32_t), "IEEE 754 float must be 4 bytes");
        std::uint32_t bits = 0U;
        std::memcpy(&bits, &value, sizeof(bits));
        return WriteInt(bits);
    }

    /**
     * @brief 写入 64 位 IEEE 754 双精度浮点数。
     *
     * @param value 待写入双精度浮点值。
     * @return 成功返回 `Result<void>::Ok()`；失败返回对应错误码。
     */
    [[nodiscard]] axon::core::Result<void> WriteDouble(double value) noexcept {
        static_assert(sizeof(double) == sizeof(std::uint64_t), "IEEE 754 double must be 8 bytes");
        std::uint64_t bits = 0U;
        std::memcpy(&bits, &value, sizeof(bits));
        return WriteInt(bits);
    }

    /**
     * @brief 按指定宽度写入无符号长度前缀。
     *
     * @param length 待写入的长度值。
     * @param width 长度字段字节宽度。
     * @return 成功返回 `Result<void>::Ok()`；长度溢出宽度上限返回 `kSerializationFailed`。
     */
    [[nodiscard]] axon::core::Result<void> WriteLengthField(std::size_t length,
                                                            LengthFieldWidth width) noexcept {
        using axon::core::ErrorDomain;
        using axon::core::MakeError;
        using axon::core::Result;
        using axon::core::StatusCode;

        switch (width) {
            case LengthFieldWidth::kZero:
                return Result<void>::Ok();
            case LengthFieldWidth::kOne:
                if (length > std::numeric_limits<std::uint8_t>::max()) {
                    return Result<void>::Err(
                        MakeError(ErrorDomain::kSerde, StatusCode::kSerializationFailed));
                }
                return WriteInt(static_cast<std::uint8_t>(length));
            case LengthFieldWidth::kTwo:
                if (length > std::numeric_limits<std::uint16_t>::max()) {
                    return Result<void>::Err(
                        MakeError(ErrorDomain::kSerde, StatusCode::kSerializationFailed));
                }
                return WriteInt(static_cast<std::uint16_t>(length));
            case LengthFieldWidth::kFour:
                if (length > std::numeric_limits<std::uint32_t>::max()) {
                    return Result<void>::Err(
                        MakeError(ErrorDomain::kSerde, StatusCode::kSerializationFailed));
                }
                return WriteInt(static_cast<std::uint32_t>(length));
            default:
                return Result<void>::Err(
                    MakeError(ErrorDomain::kSerde, StatusCode::kInvalidArgument));
        }
    }

    /**
     * @brief 写入字符串（SOME/IP 模式下按配置附加 UTF-8 BOM 与 NUL 终止符）。
     *
     * @param value 待写入字符串视图。
     * @return 成功返回 `Result<void>::Ok()`；失败返回对应错误码。
     */
    [[nodiscard]] axon::core::Result<void> WriteString(std::string_view value) noexcept {
        if (config_.format == WireFormat::kSomeIp || config_.format == WireFormat::kSomeIpTlv) {
            const std::size_t overhead = config_.string_with_utf8_bom ? (kUtf8Bom.size() + 1U) : 0U;
            const std::size_t payload_bytes = value.empty() ? 0U : (value.size() + overhead);
            auto len_res = WriteLengthField(payload_bytes, config_.default_length_width);
            if (!len_res.HasValue()) {
                return len_res;
            }
            if (value.empty()) {
                return axon::core::Result<void>::Ok();
            }
            if (config_.string_with_utf8_bom) {
                auto bom_res = writer_.Write(axon::core::ConstByteSpan(kUtf8Bom));
                if (!bom_res.HasValue()) {
                    return bom_res;
                }
            }
            // 安全转换 char* 至只读字节视图，char 与 uint8_t 满足严格别名规则
            const auto data_span = axon::core::ConstByteSpan(
                reinterpret_cast<const std::uint8_t*>(value.data()), value.size());
            auto body_res = writer_.Write(data_span);
            if (!body_res.HasValue()) {
                return body_res;
            }
            if (config_.string_with_utf8_bom) {
                const std::uint8_t nul = 0U;
                return writer_.Write(axon::core::ConstByteSpan(&nul, 1U));
            }
            return axon::core::Result<void>::Ok();
        }

        // CompactBinary：4 字节长度 + 原始字节
        auto len_res = WriteLengthField(value.size(), LengthFieldWidth::kFour);
        if (!len_res.HasValue()) {
            return len_res;
        }
        if (value.empty()) {
            return axon::core::Result<void>::Ok();
        }
        const auto data_span = axon::core::ConstByteSpan(
            reinterpret_cast<const std::uint8_t*>(value.data()), value.size());
        return writer_.Write(data_span);
    }

    /**
     * @brief 通用类型序列化入口（编译期派发至标量、容器、字符串或反射结构体）。
     *
     * @tparam T 待序列化类型。
     * @param value 待序列化值。
     * @return 成功返回 `Result<void>::Ok()`；失败返回 `ErrorDomain::kSerde` 错误码。
     */
    template <typename T>
    [[nodiscard]] axon::core::Result<void> Write(const T& value) noexcept {
        using DecayT = std::decay_t<T>;
        using axon::core::ErrorDomain;
        using axon::core::MakeError;
        using axon::core::Result;
        using axon::core::StatusCode;

        if constexpr (std::is_same_v<DecayT, bool>) {
            return WriteBool(value);
        } else if constexpr (std::is_integral_v<DecayT>) {
            return WriteInt(value);
        } else if constexpr (std::is_same_v<DecayT, float>) {
            return WriteFloat(value);
        } else if constexpr (std::is_same_v<DecayT, double>) {
            return WriteDouble(value);
        } else if constexpr (std::is_enum_v<DecayT>) {
            return WriteInt(static_cast<std::underlying_type_t<DecayT>>(value));
        } else if constexpr (std::is_same_v<DecayT, std::string> ||
                             std::is_same_v<DecayT, std::string_view>) {
            return WriteString(value);
        } else if constexpr (detail::IsStdArray<DecayT>::value) {
            return WriteFixedArray(value);
        } else if constexpr (detail::IsStaticVector<DecayT>::value) {
            return WriteStaticVector(value);
        } else if constexpr (detail::IsStdVector<DecayT>::value) {
            return WriteStdVector(value);
        } else if constexpr (detail::IsStdOptional<DecayT>::value) {
            auto has_res = WriteBool(value.has_value());
            if (!has_res.HasValue() || !value.has_value()) {
                return has_res;
            }
            return Write(*value);
        } else if constexpr (detail::IsStdMap<DecayT>::value) {
            return WriteMap(value);
        } else if constexpr (kIsReflectable<DecayT>) {
            return WriteStruct(value);
        } else {
            static_assert(!std::is_same_v<T, T>, "Unsupported type for axon::serde::Serializer");
            return Result<void>::Err(MakeError(ErrorDomain::kSerde, StatusCode::kInvalidArgument));
        }
    }

private:
    /// @brief SOME/IP 长度前缀回填锚点，记录占位位置与载荷起始位置。
    struct LengthPatchPoint {
        std::size_t length_field_pos{0U};   ///< 长度字段所在偏移（用于回退写入）
        std::size_t payload_start_pos{0U};  ///< 载荷首字节偏移（用于计算实际载荷长度）
        LengthFieldWidth width{LengthFieldWidth::kFour};  ///< 长度字段字节宽度
    };

    /**
     * @brief 开始一段带长度前缀的写入：先在当前游标处写入 0 占位并记录锚点。
     *
     * 配合 `EndLengthPrefix()` 使用，无需临时中间缓冲即可一趟原地完成变长载荷编码。
     */
    [[nodiscard]] axon::core::Result<LengthPatchPoint> BeginLengthPrefix(
        LengthFieldWidth width) noexcept {
        LengthPatchPoint pt{};
        pt.length_field_pos = writer_.Position();
        pt.width = width;
        auto zero_res = WriteLengthField(0U, width);
        if (!zero_res.HasValue()) {
            return axon::core::Result<LengthPatchPoint>::Err(zero_res.Error());
        }
        pt.payload_start_pos = writer_.Position();
        return axon::core::Result<LengthPatchPoint>::Ok(pt);
    }

    /**
     * @brief 结束带长度前缀的写入：计算实际载荷字节数，回退 `Seek` 填回长度后再跳回末尾。
     */
    [[nodiscard]] axon::core::Result<void> EndLengthPrefix(const LengthPatchPoint& pt) noexcept {
        const std::size_t end_pos = writer_.Position();
        const std::size_t payload_len = end_pos - pt.payload_start_pos;

        // 1. 回退到占位处回填实际字节长度
        auto back_res =
            writer_.Seek(static_cast<std::int64_t>(pt.length_field_pos), SeekOrigin::kBegin);
        if (!back_res.HasValue()) {
            return axon::core::Result<void>::Err(back_res.Error());
        }
        auto patch_res = WriteLengthField(payload_len, pt.width);
        if (!patch_res.HasValue()) {
            return patch_res;
        }
        // 2. 恢复游标到本段载荷末尾，继续写入后续字段
        auto fwd_res = writer_.Seek(static_cast<std::int64_t>(end_pos), SeekOrigin::kBegin);
        if (!fwd_res.HasValue()) {
            return axon::core::Result<void>::Err(fwd_res.Error());
        }
        return axon::core::Result<void>::Ok();
    }

    /// @brief 序列化定长数组（无长度前缀；单字节类型走整块拷贝快路径）。
    template <typename ElemT, std::size_t N>
    [[nodiscard]] axon::core::Result<void> WriteFixedArray(
        const std::array<ElemT, N>& arr) noexcept {
        if constexpr (detail::kIsSingleByteScalar<ElemT>) {
            // 单字节算术数组走整块拷贝快路径
            const auto span =
                axon::core::ConstByteSpan(reinterpret_cast<const std::uint8_t*>(arr.data()), N);
            return writer_.Write(span);
        } else {
            for (const auto& elem : arr) {
                auto res = Write(elem);
                if (!res.HasValue()) {
                    return res;
                }
            }
            return axon::core::Result<void>::Ok();
        }
    }

    /// @brief 序列化 `StaticVector` 变长容器（委托给统一序列写入实现）。
    template <typename ElemT, std::size_t Capacity>
    [[nodiscard]] axon::core::Result<void> WriteStaticVector(
        const axon::core::StaticVector<ElemT, Capacity>& seq) noexcept {
        return WriteSequenceRange(seq.Data(), seq.Size());
    }

    /// @brief 序列化 `std::vector` 变长容器（委托给统一序列写入实现）。
    template <typename ElemT, typename Alloc>
    [[nodiscard]] axon::core::Result<void> WriteStdVector(
        const std::vector<ElemT, Alloc>& seq) noexcept {
        return WriteSequenceRange(seq.data(), seq.size());
    }

    /**
     * @brief 统一序列化连续元素序列。
     *
     * - SOME/IP 模式：前缀为「总字节数」，通过 `BeginLengthPrefix`/`EndLengthPrefix` 回填；
     * - CompactBinary 模式：前缀为「4 字节元素个数」；
     * - 单字节标量类型统一走整块拷贝快路径。
     */
    template <typename ElemT>
    [[nodiscard]] axon::core::Result<void> WriteSequenceRange(const ElemT* data,
                                                              std::size_t count) noexcept {
        if (count > config_.max_container_elements) {
            return axon::core::Result<void>::Err(axon::core::MakeError(
                axon::core::ErrorDomain::kSerde, axon::core::StatusCode::kSerializationFailed));
        }

        const bool is_someip =
            (config_.format == WireFormat::kSomeIp || config_.format == WireFormat::kSomeIpTlv);
        if (is_someip) {
            auto patch_res = BeginLengthPrefix(config_.default_length_width);
            if (!patch_res.HasValue()) {
                return axon::core::Result<void>::Err(patch_res.Error());
            }
            if constexpr (detail::kIsSingleByteScalar<ElemT>) {
                if (count > 0U) {
                    const auto span = axon::core::ConstByteSpan(
                        reinterpret_cast<const std::uint8_t*>(data), count);
                    auto wres = writer_.Write(span);
                    if (!wres.HasValue()) {
                        return wres;
                    }
                }
            } else {
                for (std::size_t i = 0U; i < count; ++i) {
                    auto wres = Write(data[i]);
                    if (!wres.HasValue()) {
                        return wres;
                    }
                }
            }
            return EndLengthPrefix(patch_res.Value());
        }

        // CompactBinary：4 字节元素个数 + 元素序列
        auto cnt_res = WriteLengthField(count, LengthFieldWidth::kFour);
        if (!cnt_res.HasValue()) {
            return cnt_res;
        }
        if constexpr (detail::kIsSingleByteScalar<ElemT>) {
            if (count > 0U) {
                const auto span =
                    axon::core::ConstByteSpan(reinterpret_cast<const std::uint8_t*>(data), count);
                return writer_.Write(span);
            }
            return axon::core::Result<void>::Ok();
        } else {
            for (std::size_t i = 0U; i < count; ++i) {
                auto wres = Write(data[i]);
                if (!wres.HasValue()) {
                    return wres;
                }
            }
            return axon::core::Result<void>::Ok();
        }
    }

    /// @brief 序列化有序字典 `std::map`（SOME/IP 写字节总长，CompactBinary 写键值对数量）。
    template <typename MapT>
    [[nodiscard]] axon::core::Result<void> WriteMap(const MapT& map_obj) noexcept {
        if (map_obj.size() > config_.max_container_elements) {
            return axon::core::Result<void>::Err(axon::core::MakeError(
                axon::core::ErrorDomain::kSerde, axon::core::StatusCode::kSerializationFailed));
        }

        const bool is_someip =
            (config_.format == WireFormat::kSomeIp || config_.format == WireFormat::kSomeIpTlv);
        if (is_someip) {
            auto patch_res = BeginLengthPrefix(config_.default_length_width);
            if (!patch_res.HasValue()) {
                return axon::core::Result<void>::Err(patch_res.Error());
            }
            for (const auto& kv : map_obj) {
                auto kres = Write(kv.first);
                if (!kres.HasValue()) {
                    return kres;
                }
                auto vres = Write(kv.second);
                if (!vres.HasValue()) {
                    return vres;
                }
            }
            return EndLengthPrefix(patch_res.Value());
        }

        auto cnt_res = WriteLengthField(map_obj.size(), LengthFieldWidth::kFour);
        if (!cnt_res.HasValue()) {
            return cnt_res;
        }
        for (const auto& kv : map_obj) {
            auto kres = Write(kv.first);
            if (!kres.HasValue()) {
                return kres;
            }
            auto vres = Write(kv.second);
            if (!vres.HasValue()) {
                return vres;
            }
        }
        return axon::core::Result<void>::Ok();
    }

    /**
     * @brief 序列化可反射结构体：按字段注册顺序递归写入成员。
     *
     * - 校验 `depth_ < max_nesting_depth` 防栈溢出；
     * - SOME/IP 模式下，嵌套结构体（`depth_ > 0`）默认带长度前缀以支持版本兼容，
     *   顶层结构体是否带外层长度前缀由 `config_.top_level_length_prefix` 控制。
     */
    template <typename T>
    [[nodiscard]] axon::core::Result<void> WriteStruct(const T& obj) noexcept {
        if (depth_ >= config_.max_nesting_depth) {
            return axon::core::Result<void>::Err(axon::core::MakeError(
                axon::core::ErrorDomain::kSerde, axon::core::StatusCode::kSerializationFailed));
        }

        const bool is_someip =
            (config_.format == WireFormat::kSomeIp || config_.format == WireFormat::kSomeIpTlv);
        const bool emit_len_prefix =
            is_someip && ((depth_ > 0U) || config_.top_level_length_prefix);

        LengthPatchPoint patch_pt{};
        if (emit_len_prefix) {
            auto pt_res = BeginLengthPrefix(config_.default_length_width);
            if (!pt_res.HasValue()) {
                return axon::core::Result<void>::Err(pt_res.Error());
            }
            patch_pt = pt_res.Value();
        }

        ++depth_;
        auto visit_res =
            VisitStruct(obj, [this](const auto& field) noexcept { return Write(field); });
        --depth_;

        if (!visit_res.HasValue()) {
            return visit_res;
        }
        if (emit_len_prefix) {
            return EndLengthPrefix(patch_pt);
        }
        return axon::core::Result<void>::Ok();
    }

    IByteWriter& writer_;
    CodecConfig config_{};
    std::size_t depth_{0U};
};

/**
 * @brief 强类型、无异常反序列化器，带严格长度边界、容器上限与嵌套深度保护。
 */
class Deserializer {
public:
    /**
     * @brief 绑定源读取器与编解码配置构造反序列化器。
     *
     * @param reader 源字节流读取器引用。
     * @param config 线格式与安全边界配置，默认 `CodecConfig::SomeIp()`。
     */
    explicit Deserializer(IByteReader& reader, CodecConfig config = CodecConfig::SomeIp()) noexcept
        : reader_(reader), config_(config) {}

    /**
     * @brief 获取当前编解码配置。
     *
     * @return 当前生效的 `CodecConfig` 只读引用。
     */
    [[nodiscard]] const CodecConfig& Config() const noexcept { return config_; }

    /**
     * @brief 获取底层读取器引用。
     *
     * @return 绑定的底层 `IByteReader` 可变引用。
     */
    [[nodiscard]] IByteReader& Reader() noexcept { return reader_; }

    /**
     * @brief 读取布尔值并严格校验其值仅为 `0x00` 或 `0x01`。
     *
     * @param out 输出布尔值引用。
     * @return 成功返回 `Result<void>::Ok()`；非法字节值返回 `kSerializationFailed`。
     */
    [[nodiscard]] axon::core::Result<void> ReadBool(bool& out) noexcept {
        std::uint8_t byte = 0U;
        auto res = reader_.Read(axon::core::ByteSpan(&byte, 1U));
        if (!res.HasValue()) {
            return res;
        }
        if (byte > 1U) {
            return axon::core::Result<void>::Err(axon::core::MakeError(
                axon::core::ErrorDomain::kSerde, axon::core::StatusCode::kSerializationFailed));
        }
        out = (byte == 1U);
        return axon::core::Result<void>::Ok();
    }

    /**
     * @brief 按配置的字节序读取定宽整数。
     *
     * @tparam T 整数类型（1/2/4/8 字节）。
     * @param out 输出整数引用。
     * @return 成功返回 `Result<void>::Ok()`；缓冲不足返回 `kBufferTooSmall`。
     */
    template <typename T,
              std::enable_if_t<std::is_integral_v<T> && !std::is_same_v<T, bool>, int> = 0>
    [[nodiscard]] axon::core::Result<void> ReadInt(T& out) noexcept {
        using UnsignedT = std::make_unsigned_t<T>;
        if constexpr (sizeof(T) == 1U) {
            std::uint8_t byte = 0U;
            auto res = reader_.Read(axon::core::ByteSpan(&byte, 1U));
            if (!res.HasValue()) {
                return res;
            }
            out = static_cast<T>(static_cast<UnsignedT>(byte));
            return axon::core::Result<void>::Ok();
        } else if constexpr (sizeof(T) == 2U) {
            std::array<std::uint8_t, 2U> bytes{};
            auto res = reader_.Read(axon::core::ByteSpan(bytes));
            if (!res.HasValue()) {
                return res;
            }
            std::uint16_t wire = 0U;
            std::memcpy(&wire, bytes.data(), bytes.size());
            out = static_cast<T>(detail::WireToHost16(wire, config_.endianness));
            return axon::core::Result<void>::Ok();
        } else if constexpr (sizeof(T) == 4U) {
            std::array<std::uint8_t, 4U> bytes{};
            auto res = reader_.Read(axon::core::ByteSpan(bytes));
            if (!res.HasValue()) {
                return res;
            }
            std::uint32_t wire = 0U;
            std::memcpy(&wire, bytes.data(), bytes.size());
            out = static_cast<T>(detail::WireToHost32(wire, config_.endianness));
            return axon::core::Result<void>::Ok();
        } else {
            static_assert(sizeof(T) == 8U, "Only 1/2/4/8-byte integers are supported");
            std::array<std::uint8_t, 8U> bytes{};
            auto res = reader_.Read(axon::core::ByteSpan(bytes));
            if (!res.HasValue()) {
                return res;
            }
            std::uint64_t wire = 0U;
            std::memcpy(&wire, bytes.data(), bytes.size());
            out = static_cast<T>(detail::WireToHost64(wire, config_.endianness));
            return axon::core::Result<void>::Ok();
        }
    }

    /**
     * @brief 读取 32 位 IEEE 754 单精度浮点数。
     *
     * @param out 输出浮点引用。
     * @return 成功返回 `Result<void>::Ok()`；失败返回对应错误码。
     */
    [[nodiscard]] axon::core::Result<void> ReadFloat(float& out) noexcept {
        std::uint32_t bits = 0U;
        auto res = ReadInt(bits);
        if (!res.HasValue()) {
            return res;
        }
        std::memcpy(&out, &bits, sizeof(out));
        return axon::core::Result<void>::Ok();
    }

    /**
     * @brief 读取 64 位 IEEE 754 双精度浮点数。
     *
     * @param out 输出双精度浮点引用。
     * @return 成功返回 `Result<void>::Ok()`；失败返回对应错误码。
     */
    [[nodiscard]] axon::core::Result<void> ReadDouble(double& out) noexcept {
        std::uint64_t bits = 0U;
        auto res = ReadInt(bits);
        if (!res.HasValue()) {
            return res;
        }
        std::memcpy(&out, &bits, sizeof(out));
        return axon::core::Result<void>::Ok();
    }

    /**
     * @brief 按指定宽度读取无符号长度前缀。
     *
     * @param out 输出长度引用。
     * @param width 长度字段字节宽度。
     * @return 成功返回 `Result<void>::Ok()`；失败返回对应错误码。
     */
    [[nodiscard]] axon::core::Result<void> ReadLengthField(std::size_t& out,
                                                           LengthFieldWidth width) noexcept {
        switch (width) {
            case LengthFieldWidth::kZero:
                out = 0U;
                return axon::core::Result<void>::Ok();
            case LengthFieldWidth::kOne: {
                std::uint8_t v = 0U;
                auto res = ReadInt(v);
                if (res.HasValue()) {
                    out = static_cast<std::size_t>(v);
                }
                return res;
            }
            case LengthFieldWidth::kTwo: {
                std::uint16_t v = 0U;
                auto res = ReadInt(v);
                if (res.HasValue()) {
                    out = static_cast<std::size_t>(v);
                }
                return res;
            }
            case LengthFieldWidth::kFour: {
                std::uint32_t v = 0U;
                auto res = ReadInt(v);
                if (res.HasValue()) {
                    out = static_cast<std::size_t>(v);
                }
                return res;
            }
            default:
                return axon::core::Result<void>::Err(axon::core::MakeError(
                    axon::core::ErrorDomain::kSerde, axon::core::StatusCode::kInvalidArgument));
        }
    }

    /**
     * @brief 读取字符串（按线格式自动校验并剥离 SOME/IP UTF-8 BOM 与 NUL 终止符）。
     *
     * @param out 输出字符串引用。
     * @return 成功返回 `Result<void>::Ok()`；畸形长度或编码错误返回对应错误码。
     */
    [[nodiscard]] axon::core::Result<void> ReadString(std::string& out) noexcept {
        using axon::core::ErrorDomain;
        using axon::core::MakeError;
        using axon::core::Result;
        using axon::core::StatusCode;

        const bool is_someip =
            (config_.format == WireFormat::kSomeIp || config_.format == WireFormat::kSomeIpTlv);
        std::size_t byte_len = 0U;
        auto len_res = ReadLengthField(
            byte_len, is_someip ? config_.default_length_width : LengthFieldWidth::kFour);
        if (!len_res.HasValue()) {
            return len_res;
        }
        if (byte_len > reader_.Remaining()) {
            return Result<void>::Err(MakeError(ErrorDomain::kSerde, StatusCode::kBufferTooSmall));
        }
        if (byte_len > config_.max_container_elements) {
            return Result<void>::Err(
                MakeError(ErrorDomain::kSerde, StatusCode::kSerializationFailed));
        }

        out.clear();
        if (byte_len == 0U) {
            return Result<void>::Ok();
        }

        std::size_t content_len = byte_len;
        bool has_trailing_nul = false;

        if (is_someip && config_.string_with_utf8_bom) {
            if (byte_len < kUtf8Bom.size() + 1U) {
                return Result<void>::Err(
                    MakeError(ErrorDomain::kSerde, StatusCode::kSerializationFailed));
            }
            std::array<std::uint8_t, 3U> bom{};
            auto bom_res = reader_.Read(axon::core::ByteSpan(bom));
            if (!bom_res.HasValue()) {
                return bom_res;
            }
            if (bom != kUtf8Bom) {
                return Result<void>::Err(
                    MakeError(ErrorDomain::kSerde, StatusCode::kSerializationFailed));
            }
            content_len = byte_len - kUtf8Bom.size() - 1U;
            has_trailing_nul = true;
        }

        if (content_len > 0U) {
            try {
                out.resize(content_len);
            } catch (...) {
                return Result<void>::Err(
                    MakeError(ErrorDomain::kSerde, StatusCode::kInternalError));
            }
            // char 与 uint8_t 满足严格别名规则，可直接写入字符串连续内存
            auto dst =
                axon::core::ByteSpan(reinterpret_cast<std::uint8_t*>(out.data()), content_len);
            auto read_res = reader_.Read(dst);
            if (!read_res.HasValue()) {
                return read_res;
            }
        }

        if (has_trailing_nul) {
            std::uint8_t nul = 0U;
            auto nul_res = reader_.Read(axon::core::ByteSpan(&nul, 1U));
            if (!nul_res.HasValue()) {
                return nul_res;
            }
            if (nul != 0U) {
                return Result<void>::Err(
                    MakeError(ErrorDomain::kSerde, StatusCode::kSerializationFailed));
            }
        }

        return Result<void>::Ok();
    }

    /**
     * @brief 通用类型反序列化入口。
     *
     * @tparam T 目标类型。
     * @param out 输出对象引用。
     * @return 成功返回 `Result<void>::Ok()`；失败返回 `ErrorDomain::kSerde` 错误码。
     */
    template <typename T>
    [[nodiscard]] axon::core::Result<void> Read(T& out) noexcept {
        using DecayT = std::decay_t<T>;
        using axon::core::ErrorDomain;
        using axon::core::MakeError;
        using axon::core::Result;
        using axon::core::StatusCode;

        if constexpr (std::is_same_v<DecayT, bool>) {
            return ReadBool(out);
        } else if constexpr (std::is_integral_v<DecayT>) {
            return ReadInt(out);
        } else if constexpr (std::is_same_v<DecayT, float>) {
            return ReadFloat(out);
        } else if constexpr (std::is_same_v<DecayT, double>) {
            return ReadDouble(out);
        } else if constexpr (std::is_enum_v<DecayT>) {
            std::underlying_type_t<DecayT> raw{};
            auto res = ReadInt(raw);
            if (res.HasValue()) {
                out = static_cast<DecayT>(raw);
            }
            return res;
        } else if constexpr (std::is_same_v<DecayT, std::string>) {
            return ReadString(out);
        } else if constexpr (detail::IsStdArray<DecayT>::value) {
            return ReadFixedArray(out);
        } else if constexpr (detail::IsStaticVector<DecayT>::value) {
            return ReadStaticVector(out);
        } else if constexpr (detail::IsStdVector<DecayT>::value) {
            return ReadStdVector(out);
        } else if constexpr (detail::IsStdOptional<DecayT>::value) {
            bool has_val = false;
            auto has_res = ReadBool(has_val);
            if (!has_res.HasValue()) {
                return has_res;
            }
            if (!has_val) {
                out.reset();
                return Result<void>::Ok();
            }
            typename DecayT::value_type inner{};
            auto val_res = Read(inner);
            if (!val_res.HasValue()) {
                return val_res;
            }
            try {
                out.emplace(std::move(inner));
            } catch (...) {
                return Result<void>::Err(
                    MakeError(ErrorDomain::kSerde, StatusCode::kInternalError));
            }
            return Result<void>::Ok();
        } else if constexpr (detail::IsStdMap<DecayT>::value) {
            return ReadMap(out);
        } else if constexpr (kIsReflectable<DecayT>) {
            return ReadStruct(out);
        } else {
            static_assert(!std::is_same_v<T, T>, "Unsupported type for axon::serde::Deserializer");
            return Result<void>::Err(MakeError(ErrorDomain::kSerde, StatusCode::kInvalidArgument));
        }
    }

private:
    /// @brief 反序列化定长数组（单字节类型直接整块读取）。
    template <typename ElemT, std::size_t N>
    [[nodiscard]] axon::core::Result<void> ReadFixedArray(std::array<ElemT, N>& arr) noexcept {
        if constexpr (detail::kIsSingleByteScalar<ElemT>) {
            auto dst = axon::core::ByteSpan(reinterpret_cast<std::uint8_t*>(arr.data()), N);
            return reader_.Read(dst);
        } else {
            for (auto& elem : arr) {
                auto res = Read(elem);
                if (!res.HasValue()) {
                    return res;
                }
            }
            return axon::core::Result<void>::Ok();
        }
    }

    /**
     * @brief 反序列化固定容量 `StaticVector`（零堆分配）。
     *
     * - SOME/IP 模式：先读字节总长并算出 `end_pos`，循环解码元素直至精确抵达 `end_pos`；
     * - CompactBinary 模式：先读元素个数，逐个解码并检查不超过编译期容量 `Capacity`。
     */
    template <typename ElemT, std::size_t Capacity>
    [[nodiscard]] axon::core::Result<void> ReadStaticVector(
        axon::core::StaticVector<ElemT, Capacity>& vec) noexcept {
        using axon::core::ErrorDomain;
        using axon::core::MakeError;
        using axon::core::Result;
        using axon::core::StatusCode;

        vec.Clear();
        const bool is_someip =
            (config_.format == WireFormat::kSomeIp || config_.format == WireFormat::kSomeIpTlv);

        if (is_someip) {
            std::size_t payload_bytes = 0U;
            auto len_res = ReadLengthField(payload_bytes, config_.default_length_width);
            if (!len_res.HasValue()) {
                return len_res;
            }
            if (payload_bytes > reader_.Remaining()) {
                return Result<void>::Err(
                    MakeError(ErrorDomain::kSerde, StatusCode::kBufferTooSmall));
            }
            const std::size_t end_pos = reader_.Position() + payload_bytes;

            if constexpr (detail::kIsSingleByteScalar<ElemT>) {
                if (payload_bytes > Capacity || payload_bytes > config_.max_container_elements) {
                    return Result<void>::Err(
                        MakeError(ErrorDomain::kSerde, StatusCode::kBufferTooSmall));
                }
                for (std::size_t i = 0U; i < payload_bytes; ++i) {
                    ElemT v{};
                    auto r = Read(v);
                    if (!r.HasValue()) {
                        return r;
                    }
                    if (!vec.PushBack(v).HasValue()) {
                        return Result<void>::Err(
                            MakeError(ErrorDomain::kSerde, StatusCode::kBufferTooSmall));
                    }
                }
                return Result<void>::Ok();
            } else {
                while (reader_.Position() < end_pos) {
                    if (vec.Size() >= Capacity || vec.Size() >= config_.max_container_elements) {
                        return Result<void>::Err(
                            MakeError(ErrorDomain::kSerde, StatusCode::kBufferTooSmall));
                    }
                    ElemT elem{};
                    auto r = Read(elem);
                    if (!r.HasValue()) {
                        return r;
                    }
                    if (!vec.PushBack(std::move(elem)).HasValue()) {
                        return Result<void>::Err(
                            MakeError(ErrorDomain::kSerde, StatusCode::kBufferTooSmall));
                    }
                }
                if (reader_.Position() != end_pos) {
                    return Result<void>::Err(
                        MakeError(ErrorDomain::kSerde, StatusCode::kSerializationFailed));
                }
                return Result<void>::Ok();
            }
        }

        // CompactBinary：4 字节元素计数
        std::size_t count = 0U;
        auto cnt_res = ReadLengthField(count, LengthFieldWidth::kFour);
        if (!cnt_res.HasValue()) {
            return cnt_res;
        }
        if (count > Capacity || count > config_.max_container_elements) {
            return Result<void>::Err(MakeError(ErrorDomain::kSerde, StatusCode::kBufferTooSmall));
        }
        for (std::size_t i = 0U; i < count; ++i) {
            ElemT elem{};
            auto r = Read(elem);
            if (!r.HasValue()) {
                return r;
            }
            if (!vec.PushBack(std::move(elem)).HasValue()) {
                return Result<void>::Err(
                    MakeError(ErrorDomain::kSerde, StatusCode::kBufferTooSmall));
            }
        }
        return Result<void>::Ok();
    }

    /**
     * @brief 反序列化 `std::vector`，带两道防长度炸弹保护。
     *
     * 任何 `resize()` / `reserve()` 之前均严格校验：
     * 1. 声明长度不超过 `reader_.Remaining()`（防越界读）；
     * 2. 元素数不超过 `config_.max_container_elements`（防畸形报文 OOM）。
     */
    template <typename ElemT, typename Alloc>
    [[nodiscard]] axon::core::Result<void> ReadStdVector(std::vector<ElemT, Alloc>& vec) noexcept {
        using axon::core::ErrorDomain;
        using axon::core::MakeError;
        using axon::core::Result;
        using axon::core::StatusCode;

        vec.clear();
        const bool is_someip =
            (config_.format == WireFormat::kSomeIp || config_.format == WireFormat::kSomeIpTlv);

        if (is_someip) {
            std::size_t payload_bytes = 0U;
            auto len_res = ReadLengthField(payload_bytes, config_.default_length_width);
            if (!len_res.HasValue()) {
                return len_res;
            }
            if (payload_bytes > reader_.Remaining()) {
                return Result<void>::Err(
                    MakeError(ErrorDomain::kSerde, StatusCode::kBufferTooSmall));
            }
            const std::size_t end_pos = reader_.Position() + payload_bytes;

            if constexpr (detail::kIsSingleByteScalar<ElemT>) {
                if (payload_bytes > config_.max_container_elements) {
                    return Result<void>::Err(
                        MakeError(ErrorDomain::kSerde, StatusCode::kSerializationFailed));
                }
                if (payload_bytes > 0U) {
                    try {
                        vec.resize(payload_bytes);
                    } catch (...) {
                        return Result<void>::Err(
                            MakeError(ErrorDomain::kSerde, StatusCode::kInternalError));
                    }
                    auto dst = axon::core::ByteSpan(reinterpret_cast<std::uint8_t*>(vec.data()),
                                                    payload_bytes);
                    return reader_.Read(dst);
                }
                return Result<void>::Ok();
            } else {
                while (reader_.Position() < end_pos) {
                    if (vec.size() >= config_.max_container_elements) {
                        return Result<void>::Err(
                            MakeError(ErrorDomain::kSerde, StatusCode::kSerializationFailed));
                    }
                    ElemT elem{};
                    auto r = Read(elem);
                    if (!r.HasValue()) {
                        return r;
                    }
                    try {
                        vec.push_back(std::move(elem));
                    } catch (...) {
                        return Result<void>::Err(
                            MakeError(ErrorDomain::kSerde, StatusCode::kInternalError));
                    }
                }
                if (reader_.Position() != end_pos) {
                    return Result<void>::Err(
                        MakeError(ErrorDomain::kSerde, StatusCode::kSerializationFailed));
                }
                return Result<void>::Ok();
            }
        }

        // CompactBinary
        std::size_t count = 0U;
        auto cnt_res = ReadLengthField(count, LengthFieldWidth::kFour);
        if (!cnt_res.HasValue()) {
            return cnt_res;
        }
        if (count > config_.max_container_elements) {
            return Result<void>::Err(
                MakeError(ErrorDomain::kSerde, StatusCode::kSerializationFailed));
        }
        if constexpr (detail::kIsSingleByteScalar<ElemT>) {
            if (count > reader_.Remaining()) {
                return Result<void>::Err(
                    MakeError(ErrorDomain::kSerde, StatusCode::kBufferTooSmall));
            }
            if (count > 0U) {
                try {
                    vec.resize(count);
                } catch (...) {
                    return Result<void>::Err(
                        MakeError(ErrorDomain::kSerde, StatusCode::kInternalError));
                }
                auto dst = axon::core::ByteSpan(reinterpret_cast<std::uint8_t*>(vec.data()), count);
                return reader_.Read(dst);
            }
            return Result<void>::Ok();
        } else {
            // 防止畸形 count 在循环前触发超大预分配
            if (count > reader_.Remaining()) {
                return Result<void>::Err(
                    MakeError(ErrorDomain::kSerde, StatusCode::kBufferTooSmall));
            }
            try {
                vec.reserve(count);
            } catch (...) {
                return Result<void>::Err(
                    MakeError(ErrorDomain::kSerde, StatusCode::kInternalError));
            }
            for (std::size_t i = 0U; i < count; ++i) {
                ElemT elem{};
                auto r = Read(elem);
                if (!r.HasValue()) {
                    return r;
                }
                try {
                    vec.push_back(std::move(elem));
                } catch (...) {
                    return Result<void>::Err(
                        MakeError(ErrorDomain::kSerde, StatusCode::kInternalError));
                }
            }
            return Result<void>::Ok();
        }
    }

    /// @brief 反序列化 `std::map`（SOME/IP 按字节边界 `end_pos` 循环读取，CompactBinary
    /// 按项数读取）。
    template <typename MapT>
    [[nodiscard]] axon::core::Result<void> ReadMap(MapT& map_obj) noexcept {
        using KeyT = typename MapT::key_type;
        using ValT = typename MapT::mapped_type;
        using axon::core::ErrorDomain;
        using axon::core::MakeError;
        using axon::core::Result;
        using axon::core::StatusCode;

        map_obj.clear();
        const bool is_someip =
            (config_.format == WireFormat::kSomeIp || config_.format == WireFormat::kSomeIpTlv);

        if (is_someip) {
            std::size_t payload_bytes = 0U;
            auto len_res = ReadLengthField(payload_bytes, config_.default_length_width);
            if (!len_res.HasValue()) {
                return len_res;
            }
            if (payload_bytes > reader_.Remaining()) {
                return Result<void>::Err(
                    MakeError(ErrorDomain::kSerde, StatusCode::kBufferTooSmall));
            }
            const std::size_t end_pos = reader_.Position() + payload_bytes;
            while (reader_.Position() < end_pos) {
                if (map_obj.size() >= config_.max_container_elements) {
                    return Result<void>::Err(
                        MakeError(ErrorDomain::kSerde, StatusCode::kSerializationFailed));
                }
                KeyT key{};
                ValT val{};
                auto kres = Read(key);
                if (!kres.HasValue()) {
                    return kres;
                }
                auto vres = Read(val);
                if (!vres.HasValue()) {
                    return vres;
                }
                try {
                    map_obj.emplace(std::move(key), std::move(val));
                } catch (...) {
                    return Result<void>::Err(
                        MakeError(ErrorDomain::kSerde, StatusCode::kInternalError));
                }
            }
            if (reader_.Position() != end_pos) {
                return Result<void>::Err(
                    MakeError(ErrorDomain::kSerde, StatusCode::kSerializationFailed));
            }
            return Result<void>::Ok();
        }

        std::size_t count = 0U;
        auto cnt_res = ReadLengthField(count, LengthFieldWidth::kFour);
        if (!cnt_res.HasValue()) {
            return cnt_res;
        }
        if (count > config_.max_container_elements) {
            return Result<void>::Err(
                MakeError(ErrorDomain::kSerde, StatusCode::kSerializationFailed));
        }
        for (std::size_t i = 0U; i < count; ++i) {
            KeyT key{};
            ValT val{};
            auto kres = Read(key);
            if (!kres.HasValue()) {
                return kres;
            }
            auto vres = Read(val);
            if (!vres.HasValue()) {
                return vres;
            }
            try {
                map_obj.emplace(std::move(key), std::move(val));
            } catch (...) {
                return Result<void>::Err(
                    MakeError(ErrorDomain::kSerde, StatusCode::kInternalError));
            }
        }
        return Result<void>::Ok();
    }

    /**
     * @brief 反序列化可反射结构体，支持 SOME/IP 嵌套结构体双向版本兼容。
     *
     * - **向后兼容（旧发新收 V1 → V2）**：访问字段前若游标已抵达
     * `end_pos`，末尾新增字段保留默认值；
     * - **前向兼容（新发旧收 V2 → V1）**：读完已知字段后若游标尚未抵达 `end_pos`，自动 `Skip`
     * 跳过尾部未知字段；
     * - **越界拦截**：若字段读取超出 `end_pos`，立即返回 `kSerializationFailed`。
     */
    template <typename T>
    [[nodiscard]] axon::core::Result<void> ReadStruct(T& obj) noexcept {
        using axon::core::ErrorDomain;
        using axon::core::MakeError;
        using axon::core::Result;
        using axon::core::StatusCode;

        if (depth_ >= config_.max_nesting_depth) {
            return Result<void>::Err(
                MakeError(ErrorDomain::kSerde, StatusCode::kSerializationFailed));
        }

        const bool is_someip =
            (config_.format == WireFormat::kSomeIp || config_.format == WireFormat::kSomeIpTlv);
        const bool has_len_prefix = is_someip && ((depth_ > 0U) || config_.top_level_length_prefix);

        std::size_t end_pos = 0U;
        if (has_len_prefix) {
            std::size_t payload_bytes = 0U;
            auto len_res = ReadLengthField(payload_bytes, config_.default_length_width);
            if (!len_res.HasValue()) {
                return len_res;
            }
            if (payload_bytes > reader_.Remaining()) {
                return Result<void>::Err(
                    MakeError(ErrorDomain::kSerde, StatusCode::kBufferTooSmall));
            }
            end_pos = reader_.Position() + payload_bytes;
        }

        ++depth_;
        auto visit_res = VisitStruct(obj, [this, has_len_prefix, end_pos](auto& field) noexcept {
            // 向后兼容（旧发新收）：若已读至本结构体长度边界，末尾新增字段保留默认值
            if (has_len_prefix && reader_.Position() == end_pos) {
                return Result<void>::Ok();
            }
            return Read(field);
        });
        --depth_;

        if (!visit_res.HasValue()) {
            return visit_res;
        }

        if (has_len_prefix) {
            if (reader_.Position() > end_pos) {
                return Result<void>::Err(
                    MakeError(ErrorDomain::kSerde, StatusCode::kSerializationFailed));
            }
            // 前向兼容：跳过发送端新增的尾部未知扩展字段
            if (reader_.Position() < end_pos) {
                auto skip_res = reader_.Skip(end_pos - reader_.Position());
                if (!skip_res.HasValue()) {
                    return skip_res;
                }
            }
        }
        return Result<void>::Ok();
    }

    IByteReader& reader_;
    CodecConfig config_{};
    std::size_t depth_{0U};
};

/**
 * @brief 两阶段序列化第一阶段：干跑测算对象序列化后的精确字节数（无内存写入、零堆分配）。
 *
 * @tparam T 待测算对象类型。
 * @param value 待测算对象。
 * @param config 线格式配置，默认 `CodecConfig::SomeIp()`。
 * @return 成功返回精确字节数；失败返回对应 `ErrorCode`。
 */
template <typename T>
[[nodiscard]] inline axon::core::Result<std::size_t> CalcSerializedSize(
    const T& value, CodecConfig config = CodecConfig::SomeIp()) noexcept {
    SizingWriter sizing{};
    Serializer ser(sizing, config);
    auto res = ser.Write(value);
    if (!res.HasValue()) {
        return axon::core::Result<std::size_t>::Err(res.Error());
    }
    return axon::core::Result<std::size_t>::Ok(sizing.TotalSize());
}

/**
 * @brief 将对象序列化写入指定 `IByteWriter`（如共享内存消息写入器）。
 *
 * @tparam T 待序列化对象类型。
 * @param value 待序列化对象。
 * @param writer 目标写入器引用。
 * @param config 线格式配置，默认 `CodecConfig::SomeIp()`。
 * @return 成功返回本次写入的总字节数；失败返回对应 `ErrorCode`。
 */
template <typename T>
[[nodiscard]] inline axon::core::Result<std::size_t> SerializeTo(
    const T& value, IByteWriter& writer, CodecConfig config = CodecConfig::SomeIp()) noexcept {
    const std::size_t start_pos = writer.Position();
    Serializer ser(writer, config);
    auto res = ser.Write(value);
    if (!res.HasValue()) {
        return axon::core::Result<std::size_t>::Err(res.Error());
    }
    return axon::core::Result<std::size_t>::Ok(writer.Position() - start_pos);
}

/**
 * @brief 将对象序列化写入调用方提供的固定字节缓冲区（零堆分配）。
 *
 * @tparam T 待序列化对象类型。
 * @param value 待序列化对象。
 * @param dst 目标可写字节视图。
 * @param config 线格式配置，默认 `CodecConfig::SomeIp()`。
 * @return 成功返回写入的总字节数；缓冲区不足返回 `kBufferTooSmall`。
 */
template <typename T>
[[nodiscard]] inline axon::core::Result<std::size_t> SerializeTo(
    const T& value, axon::core::ByteSpan dst, CodecConfig config = CodecConfig::SomeIp()) noexcept {
    BufferWriter writer(dst);
    return SerializeTo(value, writer, config);
}

/**
 * @brief 从指定 `IByteReader` 反序列化对象。
 *
 * @tparam T 目标对象类型。
 * @param reader 源读取器引用。
 * @param out 输出对象引用。
 * @param config 线格式配置，默认 `CodecConfig::SomeIp()`。
 * @return 成功返回消耗的总字节数；报文截断或畸形返回对应 `ErrorCode`。
 */
template <typename T>
[[nodiscard]] inline axon::core::Result<std::size_t> DeserializeFrom(
    IByteReader& reader, T& out, CodecConfig config = CodecConfig::SomeIp()) noexcept {
    const std::size_t start_pos = reader.Position();
    Deserializer de(reader, config);
    auto res = de.Read(out);
    if (!res.HasValue()) {
        return axon::core::Result<std::size_t>::Err(res.Error());
    }
    return axon::core::Result<std::size_t>::Ok(reader.Position() - start_pos);
}

/**
 * @brief 从只读字节缓冲区反序列化对象。
 *
 * @tparam T 目标对象类型。
 * @param src 源只读字节视图。
 * @param out 输出对象引用。
 * @param config 线格式配置，默认 `CodecConfig::SomeIp()`。
 * @return 成功返回消耗的总字节数；报文截断或畸形返回对应 `ErrorCode`。
 */
template <typename T>
[[nodiscard]] inline axon::core::Result<std::size_t> DeserializeFrom(
    axon::core::ConstByteSpan src, T& out, CodecConfig config = CodecConfig::SomeIp()) noexcept {
    BufferReader reader(src);
    return DeserializeFrom(reader, out, config);
}

}  // namespace axon::serde
