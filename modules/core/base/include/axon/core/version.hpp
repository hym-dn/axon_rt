#pragma once

#include <cstdint>
#include <string_view>

namespace axon::core {

inline constexpr std::uint32_t kVersionMajor = 0;
inline constexpr std::uint32_t kVersionMinor = 1;
inline constexpr std::uint32_t kVersionPatch = 0;
inline constexpr std::string_view kVersionString = "0.1.0";

}  // namespace axon::core
