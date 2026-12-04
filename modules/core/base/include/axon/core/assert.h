/**
 * @file assert.h
 * @brief 定义无异常环境下的契约断言与快速失败（Fail-Fast）处理函数。
 */

#pragma once

#include <cstdint>
#include <cstdio>
#include <cstdlib>

namespace axon::core {

/**
 * @brief 触发契约断言失败并立即中止当前进程。
 *
 * @param expr 失败的断言表达式文本。
 * @param file 触发断言的源文件路径。
 * @param line 触发断言的源码行号。
 * @note 适用于 `-fno-exceptions` 场景下的不可恢复前置条件违背。
 */
[[noreturn]] inline void FailFast(const char* expr, const char* file, std::int32_t line) noexcept {
    std::fprintf(stderr, "[AxonRT][ASSERT] 契约断言失败: (%s) @ %s:%d\n",
                 expr != nullptr ? expr : "", file != nullptr ? file : "", line);
    std::fflush(stderr);
    std::abort();
}

}  // namespace axon::core

/**
 * @brief 运行期契约断言宏（C++17 捕获 `__FILE__` 与 `__LINE__` 所需）。
 *
 * @param expr 待校验的布尔条件表达式。
 */
#define AXON_ASSERT(expr)                                                            \
    do {                                                                             \
        if (!(expr)) {                                                               \
            ::axon::core::FailFast(#expr, __FILE__, static_cast<std::int32_t>(__LINE__)); \
        }                                                                            \
    } while (false)
