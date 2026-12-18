/**
 * @file error_code.h
 * @brief 定义 AxonRT 统一的错误域、状态码与值语义错误码结构体。
 */

#pragma once

#include <cstdint>
#include <string_view>

namespace axon::core {

/**
 * @brief 错误所属的架构分层域标识。
 */
enum class ErrorDomain : std::uint16_t {
    kCore = 0,      ///< 核心基础层（axon::core）
    kOsal = 1,      ///< 操作系统抽象层（axon::osal）
    kIo = 2,        ///< 事件调度与并发层（axon::io）
    kSerde = 3,     ///< 序列化与反序列化层（axon::serde）
    kComm = 4,      ///< 统一通信层（axon::comm）
    kSoa = 5,       ///< SOA 服务框架层（axon::soa）
    kPlatform = 6,  ///< 平台服务层（log / iam / dc / tsync / vm）
    kHal = 7,       ///< 硬件抽象层（axon::hal）
};

/**
 * @brief 通用状态码枚举。
 */
enum class StatusCode : std::uint16_t {
    kOk = 0,                   ///< 执行成功
    kInvalidArgument = 1,      ///< 无效参数
    kNotFound = 2,             ///< 目标资源不存在
    kAlreadyExists = 3,        ///< 目标资源已存在
    kPermissionDenied = 4,     ///< 权限不足或鉴权失败
    kTimeout = 5,              ///< 操作超时
    kUnavailable = 6,          ///< 服务或资源当前不可用
    kBufferTooSmall = 7,       ///< 提供的缓冲区容量不足
    kSerializationFailed = 8,  ///< 序列化或反序列化失败
    kInternalError = 9,        ///< 内部未知错误
    kUnauthorized = 10,        ///< 未认证、令牌过期或非法凭据（区别于无权限 kPermissionDenied）
};

/**
 * @brief 轻量级值语义错误码，由错误域与状态码共同组成。
 */
struct ErrorCode {
    ErrorDomain domain{ErrorDomain::kCore};  ///< 错误所属分层域
    StatusCode code{StatusCode::kOk};        ///< 具体状态码

    /**
     * @brief 判断当前错误码是否表示成功。
     *
     * @return 若状态码为 `StatusCode::kOk` 返回 `true`，否则返回 `false`。
     */
    [[nodiscard]] constexpr bool Ok() const noexcept { return code == StatusCode::kOk; }

    /**
     * @brief 相等比较运算符。
     *
     * @param other 待比较的另一个错误码。
     * @return 当错误域与状态码均相等时返回 `true`。
     */
    [[nodiscard]] constexpr bool operator==(const ErrorCode& other) const noexcept {
        return domain == other.domain && code == other.code;
    }

    /**
     * @brief 不等比较运算符。
     *
     * @param other 待比较的另一个错误码。
     * @return 当错误域或状态码任意一项不相等时返回 `true`。
     */
    [[nodiscard]] constexpr bool operator!=(const ErrorCode& other) const noexcept {
        return !(*this == other);
    }
};

/**
 * @brief 构造指定错误域与状态码的 `ErrorCode` 对象。
 *
 * @param domain 错误所属分层域。
 * @param code 具体状态码。
 * @return 构造完成的 `ErrorCode` 实例。
 */
[[nodiscard]] constexpr ErrorCode MakeError(ErrorDomain domain, StatusCode code) noexcept {
    return ErrorCode{domain, code};
}

}  // namespace axon::core
