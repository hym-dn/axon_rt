/**
 * @file routing.h
 * @brief `axon::soa` 内部确定性路由名格式化器：将 SOA 服务/方法/事件/字段映射为 `axon::comm`
 *        主题与服务名。
 *
 * @details **核心工程约束**：
 *          1. **热路径零堆分配**：全部路由在调用方栈上的 256B `RouteStackBuf` 内拼装
 *             （最长 SOA 路由 `<= 160B`）；
 *          2. **双端格式确定性**：`<instance>` 与 `<major>` 一律按无 `locale` 依赖的无符号
 *             十进制无前导零输出（如 `1`、`65534`），杜绝双端路由不匹配；
 *          3. **前置安全拦截**：所有格式化函数均先调用 `validation.h` 校验入参，非法时统一
 *             返回空 `std::string_view`。
 */

#pragma once

#include <axon/soa/types.h>

#include "validation.h"

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <string_view>

namespace axon::soa::detail {

/// @brief SD 广播控制面主题名（承载 `kOffer` 上线/续租与 `kStopOffer` 下线报文）。
inline constexpr std::string_view kSdAnnounceTopic = "axon/soa/sd/announce";

/// @brief SD 主动探测控制面主题名（承载客户端 `kFind` 查询报文）。
inline constexpr std::string_view kSdQueryTopic = "axon/soa/sd/query";

/// @brief 路由拼装栈缓冲区容量（最长 RPC 全路由 159B，256B 留足安全裕量且零堆分配）。
inline constexpr std::size_t kRouteStackBufSize = 256U;

/// @brief 调用方在栈上分配的定长路由格式化缓冲类型。
using RouteStackBuf = std::array<char, kRouteStackBufSize>;

/**
 * @brief 将无符号整数按无前导零十进制追加到定长缓冲区（不调用 `snprintf`，零 `locale` 开销）。
 *
 * @param buf 目标字符缓冲区首地址。
 * @param cap 目标缓冲区总字节容量。
 * @param pos 当前写入游标（成功后自动推进）。
 * @param value 待格式化的无符号整数。
 * @return 缓冲区空间足够并写入成功返回 `true`，溢出返回 `false`。
 */
[[nodiscard]] inline bool AppendUintDecimal(char* buf, std::size_t cap, std::size_t& pos,
                                            std::uint64_t value) noexcept {
    constexpr std::size_t kMaxUint64DecimalDigits = 20U;
    std::array<char, kMaxUint64DecimalDigits> digits{};
    std::size_t count = 0U;
    do {
        digits[count++] = static_cast<char>('0' + (value % 10U));
        value /= 10U;
    } while (value > 0U && count < digits.size());

    if (pos > cap || count > cap - pos) {
        return false;
    }
    for (std::size_t i = 0U; i < count; ++i) {
        buf[pos++] = digits[count - 1U - i];
    }
    return true;
}

/**
 * @brief 将字符串视图安全拷贝追加到定长缓冲区（先判 `pos > cap` 再判余量，杜绝溢出与下溢）。
 *
 * @param buf 目标字符缓冲区首地址。
 * @param cap 目标缓冲区总字节容量。
 * @param pos 当前写入游标（成功后自动推进）。
 * @param sv 待追加的只读字符串视图。
 * @return 缓冲区空间足够并追加成功返回 `true`，空间不足返回 `false`。
 */
[[nodiscard]] inline bool AppendView(char* buf, std::size_t cap, std::size_t& pos,
                                     std::string_view sv) noexcept {
    if (pos > cap || sv.size() > cap - pos) {
        return false;
    }
    if (!sv.empty()) {
        std::memcpy(buf + pos, sv.data(), sv.size());
        pos += sv.size();
    }
    return true;
}

/**
 * @brief 格式化服务级 RPC 服务名：`soa/<service>/<instance>/v<major>`。
 *
 * @details 示例：`{"BrakeSvc", 1, {2, 0}}` -> `"soa/BrakeSvc/1/v2"`。
 * @param id 具体服务身份四元组。
 * @param buf 调用方栈缓冲（返回的 `string_view` 指向此缓冲）。
 * @return 成功返回格式化结果视图；入参非法返回空视图。
 */
[[nodiscard]] inline std::string_view FormatRpcServiceName(const ServiceInstanceId& id,
                                                           RouteStackBuf& buf) noexcept {
    if (!IsValidConcreteServiceId(id)) {
        return {};
    }
    std::size_t pos = 0U;
    if (!AppendView(buf.data(), buf.size(), pos, "soa/") ||
        !AppendView(buf.data(), buf.size(), pos, id.service_name) ||
        !AppendView(buf.data(), buf.size(), pos, "/") ||
        !AppendUintDecimal(buf.data(), buf.size(), pos, id.instance_id) ||
        !AppendView(buf.data(), buf.size(), pos, "/v") ||
        !AppendUintDecimal(buf.data(), buf.size(), pos, id.version.major)) {
        return {};
    }
    return std::string_view(buf.data(), pos);
}

/**
 * @brief 通用子主题拼装辅助：`soa/<service>/<instance>/v<major>/<kind>/<name>`。
 *
 * @param id 具体服务实例身份四元组。
 * @param kind_seg 主题类别段（如 `"ow"`、`"evt"`、`"fld"`）。
 * @param symbol_name 方法、事件或字段符号名。
 * @param max_symbol_len 允许的最大符号字节长度。
 * @param buf 调用方栈缓冲（返回视图指向此缓冲）。
 * @return 成功返回格式化后的子主题只读视图；入参非法或缓冲不足返回空视图。
 */
[[nodiscard]] inline std::string_view FormatServiceSubTopic(const ServiceInstanceId& id,
                                                            std::string_view kind_seg,
                                                            std::string_view symbol_name,
                                                            std::size_t max_symbol_len,
                                                            RouteStackBuf& buf) noexcept {
    if (!IsValidUserSymbol(symbol_name, max_symbol_len)) {
        return {};
    }
    const std::string_view prefix = FormatRpcServiceName(id, buf);
    if (prefix.empty()) {
        return {};
    }
    std::size_t pos = prefix.size();
    if (!AppendView(buf.data(), buf.size(), pos, "/") ||
        !AppendView(buf.data(), buf.size(), pos, kind_seg) ||
        !AppendView(buf.data(), buf.size(), pos, "/") ||
        !AppendView(buf.data(), buf.size(), pos, symbol_name)) {
        return {};
    }
    return std::string_view(buf.data(), pos);
}

/**
 * @brief 格式化单向（OneWay）Method 底层 Pub/Sub 主题：
 *        `soa/<service>/<instance>/v<major>/ow/<method>`。
 *
 * @param id 具体服务实例身份四元组。
 * @param method_name 单向方法名（`1..64B`，禁止 `__` 前缀）。
 * @param buf 调用方栈缓冲（返回视图指向此缓冲）。
 * @return 成功返回格式化后的主题视图；入参非法返回空视图。
 */
[[nodiscard]] inline std::string_view FormatOneWayTopic(const ServiceInstanceId& id,
                                                        std::string_view method_name,
                                                        RouteStackBuf& buf) noexcept {
    return FormatServiceSubTopic(id, "ow", method_name, kMaxIdentifierLen, buf);
}

/**
 * @brief 格式化 Event 底层 Pub/Sub 主题：`soa/<service>/<instance>/v<major>/evt/<event>`。
 *
 * @param id 具体服务实例身份四元组。
 * @param event_name 事件名（`1..64B`，禁止 `__` 前缀）。
 * @param buf 调用方栈缓冲（返回视图指向此缓冲）。
 * @return 成功返回格式化后的主题视图；入参非法返回空视图。
 */
[[nodiscard]] inline std::string_view FormatEventTopic(const ServiceInstanceId& id,
                                                       std::string_view event_name,
                                                       RouteStackBuf& buf) noexcept {
    return FormatServiceSubTopic(id, "evt", event_name, kMaxIdentifierLen, buf);
}

/**
 * @brief 格式化 Field Notifier 底层 Pub/Sub 主题：
 *        `soa/<service>/<instance>/v<major>/fld/<field>`。
 *
 * @param id 具体服务实例身份四元组。
 * @param field_name 字段名（`1..58B`，禁止 `__` 前缀）。
 * @param buf 调用方栈缓冲（返回视图指向此缓冲）。
 * @return 成功返回格式化后的主题视图；入参非法返回空视图。
 */
[[nodiscard]] inline std::string_view FormatFieldNotifierTopic(const ServiceInstanceId& id,
                                                               std::string_view field_name,
                                                               RouteStackBuf& buf) noexcept {
    return FormatServiceSubTopic(id, "fld", field_name, kMaxFieldNameLen, buf);
}

/**
 * @brief 格式化 Field Getter 内部 RPC 方法名：`__get_<field>`（总长严格 `<= 64B`）。
 *
 * @param field_name 字段名（`1..58B`，禁止 `__` 前缀）。
 * @param buf 调用方栈缓冲（返回视图指向此缓冲）。
 * @return 成功返回格式化后的内部 Getter 方法名视图；字段名非法返回空视图。
 */
[[nodiscard]] inline std::string_view FormatFieldGetterMethod(std::string_view field_name,
                                                              RouteStackBuf& buf) noexcept {
    if (!IsValidUserSymbol(field_name, kMaxFieldNameLen)) {
        return {};
    }
    std::size_t pos = 0U;
    if (!AppendView(buf.data(), buf.size(), pos, "__get_") ||
        !AppendView(buf.data(), buf.size(), pos, field_name)) {
        return {};
    }
    return std::string_view(buf.data(), pos);
}

/**
 * @brief 格式化 Field Setter 内部 RPC 方法名：`__set_<field>`（总长严格 `<= 64B`）。
 *
 * @param field_name 字段名（`1..58B`，禁止 `__` 前缀）。
 * @param buf 调用方栈缓冲（返回视图指向此缓冲）。
 * @return 成功返回格式化后的内部 Setter 方法名视图；字段名非法返回空视图。
 */
[[nodiscard]] inline std::string_view FormatFieldSetterMethod(std::string_view field_name,
                                                              RouteStackBuf& buf) noexcept {
    if (!IsValidUserSymbol(field_name, kMaxFieldNameLen)) {
        return {};
    }
    std::size_t pos = 0U;
    if (!AppendView(buf.data(), buf.size(), pos, "__set_") ||
        !AppendView(buf.data(), buf.size(), pos, field_name)) {
        return {};
    }
    return std::string_view(buf.data(), pos);
}

}  // namespace axon::soa::detail
