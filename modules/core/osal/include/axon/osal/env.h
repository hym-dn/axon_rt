/**
 * @file env.h
 * @brief 定义跨平台环境变量读写接口（用于读取 `AXON_*` 运行期配置契约）。
 */

#pragma once

#include <axon/core/error_code.h>
#include <axon/core/result.h>

#include <string>
#include <string_view>

namespace axon::osal {

/**
 * @brief 读取指定环境变量的值。
 *
 * @param name 环境变量名（如 `"AXON_ROOT_PATH"`），不能为空。
 * @return 成功返回变量值字符串；变量未定义返回 `StatusCode::kNotFound`，
 *         名称非法返回 `StatusCode::kInvalidArgument`。
 */
[[nodiscard]] axon::core::Result<std::string> GetEnv(std::string_view name) noexcept;

/**
 * @brief 读取指定环境变量的值，若未定义或读取失败则返回默认值。
 *
 * @param name 环境变量名。
 * @param default_value 环境变量缺失时的回退默认值。
 * @return 实际变量值或默认值字符串。
 */
[[nodiscard]] std::string GetEnvOr(std::string_view name, std::string_view default_value) noexcept;

/**
 * @brief 设置或覆盖当前进程的环境变量。
 *
 * @param name 环境变量名，不能为空且不得包含 `'='`。
 * @param value 环境变量值。
 * @return 成功返回 `Result<void>::Ok()`；失败返回对应错误码。
 */
[[nodiscard]] axon::core::Result<void> SetEnv(std::string_view name,
                                              std::string_view value) noexcept;

/**
 * @brief 移除当前进程的指定环境变量。
 *
 * @param name 环境变量名，不能为空。
 * @return 成功返回 `Result<void>::Ok()`；失败返回对应错误码。
 */
[[nodiscard]] axon::core::Result<void> UnsetEnv(std::string_view name) noexcept;

}  // namespace axon::osal
