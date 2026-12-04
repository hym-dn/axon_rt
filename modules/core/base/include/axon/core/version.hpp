/**
 * @file version.hpp
 * @brief 定义 AxonRT 编译期语义化版本常量。
 */

#pragma once

#include <cstdint>
#include <string_view>

namespace axon::core {

/// @brief 主版本号（不兼容的 API 变更时递增）。
inline constexpr std::uint32_t kVersionMajor = 0;

/// @brief 次版本号（向后兼容的功能新增时递增）。
inline constexpr std::uint32_t kVersionMinor = 1;

/// @brief 修订版本号（向后兼容的问题修复时递增）。
inline constexpr std::uint32_t kVersionPatch = 0;

/// @brief 完整语义化版本字符串。
inline constexpr std::string_view kVersionString = "0.1.0";

}  // namespace axon::core
