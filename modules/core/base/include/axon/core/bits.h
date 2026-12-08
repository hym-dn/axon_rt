/**
 * @file bits.h
 * @brief 定义零 OS 依赖的位运算、2 的幂次判定、缓存行常量与安全内存对齐工具。
 */

#pragma once

#include <axon/core/error_code.h>
#include <axon/core/result.h>

#include <cstddef>
#include <cstdint>
#include <limits>
#include <type_traits>

namespace axon::core {

/// @brief 目标平台默认硬件缓存行大小（字节，覆盖主流 x86-64 / ARM64 车载域控）。
inline constexpr std::size_t kCacheLineSize = 64U;

/**
 * @brief 判断无符号整数是否为 2 的正整数次幂（含 1 = 2^0）。
 *
 * @tparam T 无符号整型（如 `std::uint32_t`、`std::uint64_t`、`std::size_t`）。
 * @param value 待检测的无符号整数。
 * @return 若 `value` 为 2 的幂次返回 `true`，为 0 或非 2 的幂次返回 `false`。
 */
template <typename T, typename = std::enable_if_t<std::is_unsigned_v<T>>>
[[nodiscard]] constexpr bool IsPowerOfTwo(T value) noexcept {
    return value != static_cast<T>(0U) && (value & static_cast<T>(value - static_cast<T>(1U))) == 0U;
}

/**
 * @brief 判断给定数值是否按指定 2 的幂次边界对齐。
 *
 * @param value 待检测的字节数或偏移量。
 * @param alignment 对齐边界（必须为 2 的幂次）。
 * @return 对齐且 `alignment` 合法时返回 `true`，否则返回 `false`。
 */
[[nodiscard]] constexpr bool IsAligned(std::size_t value, std::size_t alignment) noexcept {
    return IsPowerOfTwo(alignment) && ((value & (alignment - 1U)) == 0U);
}

/**
 * @brief 将数值向上对齐到指定 2 的幂次边界（编译期可用，不检查溢出）。
 *
 * @param value 待对齐字节数。
 * @param alignment 对齐边界（调用方须保证为 2 的幂次且 `value + alignment - 1` 不溢出）。
 * @return 向上对齐后的字节数。
 * @note 面向编译期常量或已校验范围的热路径；来自外部配置/不可信输入时请优先使用 `CheckedAlignUp`。
 */
[[nodiscard]] constexpr std::size_t AlignUp(std::size_t value, std::size_t alignment) noexcept {
    return (value + (alignment - 1U)) & ~(alignment - 1U);
}

/**
 * @brief 带参数与溢出安全校验的向上对齐函数。
 *
 * @param value 待对齐字节数。
 * @param alignment 对齐边界（必须为 2 的幂次）。
 * @return 成功返回向上对齐后的字节数；`alignment` 非 2 的幂次或发生算术溢出时返回
 *         `ErrorDomain::kCore` 下的 `StatusCode::kInvalidArgument`。
 */
[[nodiscard]] inline Result<std::size_t> CheckedAlignUp(
    std::size_t value, std::size_t alignment) noexcept {
    if (!IsPowerOfTwo(alignment)) {
        return Result<std::size_t>::Err(
            MakeError(ErrorDomain::kCore, StatusCode::kInvalidArgument));
    }
    const std::size_t mask = alignment - 1U;
    if (value > (std::numeric_limits<std::size_t>::max)() - mask) {
        return Result<std::size_t>::Err(
            MakeError(ErrorDomain::kCore, StatusCode::kInvalidArgument));
    }
    return Result<std::size_t>::Ok((value + mask) & ~mask);
}

}  // namespace axon::core
