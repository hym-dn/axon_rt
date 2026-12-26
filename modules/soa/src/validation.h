/**
 * @file validation.h
 * @brief `axon::soa` 内部唯一标识符、服务身份、配置参数与 E2E 边界的统一校验工具。
 *
 * @details 收口在唯一文件供 `ServiceDiscovery`、路由格式化与 SD 报文解码端共享一致的校验规则，
 *          防止注册侧与解码侧口径不一致。
 */

#pragma once

#include <axon/soa/types.h>

#include <cstddef>
#include <cstdint>
#include <limits>
#include <string_view>

namespace axon::soa::detail {

/// @brief 服务名、方法名、事件名、传输名的统一最大字节长度（防过长路由溢出 256B 栈缓冲）。
inline constexpr std::size_t kMaxIdentifierLen = 64U;

/// @brief Field 名称最大字节长度：由于内部会拼接 6 字节 `__get_` / `__set_` 前缀，
///        收紧至 `58B` 可保证最终生成的 RPC 方法名严格 `<= 64B`。
inline constexpr std::size_t kMaxFieldNameLen = 58U;

/// @brief 周期 Offer 广播间隔硬下限（50ms），防止误配高频广播引发 SD 控制面风暴。
inline constexpr std::uint32_t kMinOfferIntervalMs = 50U;

/// @brief 周期 Offer 广播间隔硬上限（`UINT32_MAX / 3`），确保 `3 * interval` 计算不溢出。
inline constexpr std::uint32_t kMaxOfferIntervalMs =
    (std::numeric_limits<std::uint32_t>::max)() / 3U;

/// @brief 消费端 TTL 过期巡检周期硬下限（10ms），防止过密定时器空耗 EventLoop CPU。
inline constexpr std::uint32_t kMinTtlCheckIntervalMs = 10U;

/**
 * @brief 校验单个字符是否属于 SOA 安全字符集 `[A-Za-z0-9_.-]`。
 *
 * @details 显式排除 `/`、空白字符及所有控制字符，从源头杜绝主题路径注入与路由歧义。
 * @param ch 待校验的单字节 ASCII 字符。
 * @return 属于合法字符集返回 `true`，否则返回 `false`。
 */
[[nodiscard]] constexpr bool IsAllowedIdentChar(char ch) noexcept {
    return (ch >= 'A' && ch <= 'Z') || (ch >= 'a' && ch <= 'z') || (ch >= '0' && ch <= '9') ||
           ch == '_' || ch == '.' || ch == '-';
}

/**
 * @brief 校验标识符非空、长度不超过 `max_len`、不以 `.`/`-` 开头、不含 `..` 且字符合法。
 *
 * @param name 待校验字符串视图。
 * @param max_len 允许的最大字节数（默认 `64B`）。
 * @return 合法返回 `true`，否则返回 `false`。
 */
[[nodiscard]] constexpr bool IsValidIdentifier(std::string_view name,
                                               std::size_t max_len = kMaxIdentifierLen) noexcept {
    if (name.empty() || name.size() > max_len) {
        return false;
    }
    if (name[0] == '.' || name[0] == '-') {
        return false;
    }
    char prev = '\0';
    for (const char ch : name) {
        if (!IsAllowedIdentChar(ch)) {
            return false;
        }
        if (prev == '.' && ch == '.') {
            return false;
        }
        prev = ch;
    }
    return true;
}

/**
 * @brief 判断名称是否以框架内部保留前缀 `__` 开头（如 `__get_`、`__set_`）。
 *
 * @param name 待检查的符号名视图。
 * @return 若以 `__` 开头返回 `true`，否则返回 `false`。
 */
[[nodiscard]] constexpr bool HasReservedPrefix(std::string_view name) noexcept {
    return name.size() >= 2U && name[0] == '_' && name[1] == '_';
}

/**
 * @brief 校验用户自定义服务名、方法名、事件名或字段名（合法字符集且禁止 `__` 保留前缀）。
 *
 * @param name 用户传入的符号名。
 * @param max_len 允许的最大长度（字段名传 `kMaxFieldNameLen = 58U`，其余传 `64U`）。
 * @return 合法返回 `true`，否则返回 `false`。
 */
[[nodiscard]] constexpr bool IsValidUserSymbol(std::string_view name,
                                               std::size_t max_len = kMaxIdentifierLen) noexcept {
    return IsValidIdentifier(name, max_len) && !HasReservedPrefix(name);
}

/**
 * @brief 校验传输后端逻辑名（允许空串表示使用 `CommRuntime` 默认后端，非空须满足标识符规则）。
 *
 * @param name 待校验的传输后端逻辑名视图。
 * @return 空串或合法标识符返回 `true`，否则返回 `false`。
 */
[[nodiscard]] constexpr bool IsValidTransportName(std::string_view name) noexcept {
    return name.empty() || IsValidIdentifier(name, kMaxIdentifierLen);
}

/**
 * @brief 校验具体服务实例身份（用于 `OfferService` 等发布入口）。
 *
 * @details 强制禁止：`instance_id == 0`、`instance_id == kAnyInstanceId` 以及 `major == 0`。
 * @param id 待校验的服务实例身份四元组。
 * @return 合法的具体服务实例身份返回 `true`，否则返回 `false`。
 */
[[nodiscard]] inline bool IsValidConcreteServiceId(const ServiceInstanceId& id) noexcept {
    return IsValidUserSymbol(id.service_name, kMaxIdentifierLen) && id.instance_id != 0U &&
           id.instance_id != kAnyInstanceId && id.version.major != 0U;
}

/**
 * @brief 校验 `E2ESmConfig` 各阈值是否位于 `[1, 16]` 与 `max_error <= window_size` 合法区间。
 *
 * @param cfg 待校验的 E2E 状态机配置。
 * @return 所有阈值均满足约束返回 `true`，否则返回 `false`。
 */
[[nodiscard]] constexpr bool IsValidE2ESmConfig(const E2ESmConfig& cfg) noexcept {
    return cfg.window_size >= 1U && cfg.window_size <= E2EStateMachine::kMaxWindowSize &&
           cfg.min_ok_state_init >= 1U &&
           cfg.min_ok_state_init <= E2EStateMachine::kMaxWindowSize &&
           cfg.min_ok_state_invalid >= 1U &&
           cfg.min_ok_state_invalid <= E2EStateMachine::kMaxWindowSize &&
           cfg.max_error_state_valid <= cfg.window_size;
}

/**
 * @brief 校验 `DiscoveryConfig` 启动配置合法性（不合法时 `Start()` 返回 `kInvalidArgument`）。
 *
 * @param cfg 待校验的服务发现配置。
 * @return 各项间隔、传输名与容量上限均合法返回 `true`，否则返回 `false`。
 */
[[nodiscard]] inline bool IsValidDiscoveryConfig(const DiscoveryConfig& cfg) noexcept {
    return IsValidTransportName(cfg.sd_transport_name) &&
           cfg.offer_interval_ms >= kMinOfferIntervalMs &&
           cfg.offer_interval_ms <= kMaxOfferIntervalMs &&
           cfg.ttl_check_interval_ms >= kMinTtlCheckIntervalMs &&
           cfg.max_remote_instances >= 1U && cfg.max_local_offers >= 1U &&
           cfg.max_listeners >= 1U;
}

/**
 * @brief 计算生效的服务租约 TTL（强制保证 `ttl_ms >= 3 * offer_interval_ms`）。
 *
 * @details 车载有损总线允许连续丢失 2 帧周期心跳而不误判服务下线；乘法前先检查 `kMaxU32 / 3U`
 *          防止 32 位无符号整型溢出回绕。
 * @param configured_ttl_ms 用户配置的期望 TTL（毫秒）。
 * @param offer_interval_ms 当前生效的心跳广播间隔（毫秒）。
 * @return 夹紧后的安全生效 TTL（毫秒）。
 */
[[nodiscard]] constexpr std::uint32_t ComputeEffectiveTtlMs(
    std::uint32_t configured_ttl_ms, std::uint32_t offer_interval_ms) noexcept {
    constexpr std::uint32_t kMaxU32 = (std::numeric_limits<std::uint32_t>::max)();
    const std::uint32_t min_ttl =
        (offer_interval_ms > kMaxU32 / 3U) ? kMaxU32 : (offer_interval_ms * 3U);
    return configured_ttl_ms >= min_ttl ? configured_ttl_ms : min_ttl;
}

}  // namespace axon::soa::detail
