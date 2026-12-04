/**
 * @file {{MODULE_NAME}}.hpp
 * @brief {{CLASS_NAME}} 模块对外接口声明。
 */

#pragma once

#include <axon/core/result.hpp>

namespace {{NAMESPACE}} {

/**
 * @brief {{MODULE_NAME}} 模块主入口类。
 */
class {{CLASS_NAME}} {
public:
    /// @brief 默认构造函数。
    {{CLASS_NAME}}() = default;

    /// @brief 默认析构函数。
    ~{{CLASS_NAME}}() = default;

    /**
     * @brief 初始化模块运行环境。
     *
     * @return 成功返回 `axon::core::Result<void>::Ok()`；失败返回对应错误码。
     */
    [[nodiscard]] axon::core::Result<void> Initialize() noexcept;
};

}  // namespace {{NAMESPACE}}
