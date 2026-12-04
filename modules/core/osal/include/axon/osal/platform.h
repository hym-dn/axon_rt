/**
 * @file platform.h
 * @brief 定义编译期目标操作系统识别枚举与查询接口。
 */

#pragma once

#include <cstdint>
#include <string_view>

namespace axon::osal {

/**
 * @brief 目标操作系统类型枚举。
 */
enum class OsType : std::uint8_t {
    kUnknown = 0,  ///< 未知操作系统
    kLinux = 1,    ///< GNU/Linux 系统
    kQnx = 2,      ///< QNX Neutrino 实时操作系统
    kAndroid = 3,  ///< Android / AAOS 系统
    kWindows = 4,  ///< Windows 主机开发平台
};

/**
 * @brief 返回当前编译目标的操作系统类型。
 *
 * @return 编译期确定的 `OsType` 枚举值。
 */
[[nodiscard]] constexpr OsType CurrentOs() noexcept {
#if defined(__QNX__)
    return OsType::kQnx;
#elif defined(__ANDROID__)
    return OsType::kAndroid;
#elif defined(__linux__)
    return OsType::kLinux;
#elif defined(_WIN32)
    return OsType::kWindows;
#else
    return OsType::kUnknown;
#endif
}

/**
 * @brief 返回当前编译目标操作系统的可读名称。
 *
 * @return 操作系统名称字符串视图。
 */
[[nodiscard]] constexpr std::string_view CurrentOsName() noexcept {
    switch (CurrentOs()) {
        case OsType::kLinux:
            return "Linux";
        case OsType::kQnx:
            return "QNX";
        case OsType::kAndroid:
            return "Android";
        case OsType::kWindows:
            return "Windows";
        case OsType::kUnknown:
        default:
            return "Unknown";
    }
}

}  // namespace axon::osal
