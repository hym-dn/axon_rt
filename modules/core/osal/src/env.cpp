/**
 * @file env.cpp
 * @brief 实现跨平台进程环境变量读取、设置与移除接口。
 */

#include <axon/osal/env.h>

#include <cstdlib>

#if defined(_WIN32)
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#include <windows.h>
#endif

namespace axon::osal {

namespace {

/**
 * @brief 校验环境变量名称是否合法（非空且不含 `'='` 与 `'\0'` 字符）。
 *
 * @param name 待校验的环境变量名称视图。
 * @return 名称合法返回 `true`，否则返回 `false`。
 */
bool IsValidEnvName(std::string_view name) noexcept {
    if (name.empty()) {
        return false;
    }
    for (const char ch : name) {
        if (ch == '=' || ch == '\0') {
            return false;
        }
    }
    return true;
}

}  // namespace

axon::core::Result<std::string> GetEnv(std::string_view name) noexcept {
    using axon::core::ErrorDomain;
    using axon::core::MakeError;
    using axon::core::Result;
    using axon::core::StatusCode;

    if (!IsValidEnvName(name)) {
        return Result<std::string>::Err(
            MakeError(ErrorDomain::kOsal, StatusCode::kInvalidArgument));
    }

    try {
        const std::string key(name.data(), name.size());
#if defined(_WIN32)
        const DWORD required = GetEnvironmentVariableA(key.c_str(), nullptr, 0U);
        if (required == 0U) {
            if (GetLastError() == ERROR_ENVVAR_NOT_FOUND) {
                return Result<std::string>::Err(
                    MakeError(ErrorDomain::kOsal, StatusCode::kNotFound));
            }
            // 变量存在但值为空字符串
            return Result<std::string>::Ok(std::string{});
        }
        std::string value(static_cast<std::size_t>(required), '\0');
        const DWORD written = GetEnvironmentVariableA(key.c_str(), value.data(), required);
        if (written == 0U || written >= required) {
            return Result<std::string>::Err(
                MakeError(ErrorDomain::kOsal, StatusCode::kInternalError));
        }
        value.resize(static_cast<std::size_t>(written));
        return Result<std::string>::Ok(std::move(value));
#else
        const char* val = std::getenv(key.c_str());
        if (val == nullptr) {
            return Result<std::string>::Err(MakeError(ErrorDomain::kOsal, StatusCode::kNotFound));
        }
        return Result<std::string>::Ok(std::string(val));
#endif
    } catch (...) {
        return Result<std::string>::Err(MakeError(ErrorDomain::kOsal, StatusCode::kInternalError));
    }
}

std::string GetEnvOr(std::string_view name, std::string_view default_value) noexcept {
    auto res = GetEnv(name);
    if (res.HasValue()) {
        return std::move(res).Value();
    }
    try {
        return std::string(default_value.data(), default_value.size());
    } catch (...) {
        return std::string{};
    }
}

axon::core::Result<void> SetEnv(std::string_view name, std::string_view value) noexcept {
    using axon::core::ErrorDomain;
    using axon::core::MakeError;
    using axon::core::Result;
    using axon::core::StatusCode;

    if (!IsValidEnvName(name)) {
        return Result<void>::Err(MakeError(ErrorDomain::kOsal, StatusCode::kInvalidArgument));
    }

    try {
        const std::string key(name.data(), name.size());
        const std::string val(value.data(), value.size());
#if defined(_WIN32)
        if (SetEnvironmentVariableA(key.c_str(), val.c_str()) == FALSE) {
            return Result<void>::Err(MakeError(ErrorDomain::kOsal, StatusCode::kInternalError));
        }
#else
        if (::setenv(key.c_str(), val.c_str(), 1) != 0) {
            return Result<void>::Err(MakeError(ErrorDomain::kOsal, StatusCode::kInternalError));
        }
#endif
        return Result<void>::Ok();
    } catch (...) {
        return Result<void>::Err(MakeError(ErrorDomain::kOsal, StatusCode::kInternalError));
    }
}

axon::core::Result<void> UnsetEnv(std::string_view name) noexcept {
    using axon::core::ErrorDomain;
    using axon::core::MakeError;
    using axon::core::Result;
    using axon::core::StatusCode;

    if (!IsValidEnvName(name)) {
        return Result<void>::Err(MakeError(ErrorDomain::kOsal, StatusCode::kInvalidArgument));
    }

    try {
        const std::string key(name.data(), name.size());
#if defined(_WIN32)
        if (SetEnvironmentVariableA(key.c_str(), nullptr) == FALSE &&
            GetLastError() != ERROR_ENVVAR_NOT_FOUND) {
            return Result<void>::Err(MakeError(ErrorDomain::kOsal, StatusCode::kInternalError));
        }
#else
        if (::unsetenv(key.c_str()) != 0) {
            return Result<void>::Err(MakeError(ErrorDomain::kOsal, StatusCode::kInternalError));
        }
#endif
        return Result<void>::Ok();
    } catch (...) {
        return Result<void>::Err(MakeError(ErrorDomain::kOsal, StatusCode::kInternalError));
    }
}

}  // namespace axon::osal
