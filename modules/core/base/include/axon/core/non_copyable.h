/**
 * @file non_copyable.h
 * @brief 定义禁止拷贝与禁止移动的 RAII 工具基类。
 */

#pragma once

namespace axon::core {

/**
 * @brief 禁止拷贝但允许移动的基类，适用于独占资源句柄类。
 */
class NonCopyable {
protected:
    /// @brief 默认构造函数。
    constexpr NonCopyable() noexcept = default;

    /// @brief 默认析构函数。
    ~NonCopyable() noexcept = default;

    /// @brief 默认移动构造函数。
    NonCopyable(NonCopyable&&) noexcept = default;

    /// @brief 默认移动赋值运算符。
    NonCopyable& operator=(NonCopyable&&) noexcept = default;

public:
    NonCopyable(const NonCopyable&) = delete;
    NonCopyable& operator=(const NonCopyable&) = delete;
};

/**
 * @brief 同时禁止拷贝与移动的基类，适用于固定地址的锁、事件循环与运行期上下文。
 */
class NonMovable {
protected:
    /// @brief 默认构造函数。
    constexpr NonMovable() noexcept = default;

    /// @brief 默认析构函数。
    ~NonMovable() noexcept = default;

public:
    NonMovable(const NonMovable&) = delete;
    NonMovable& operator=(const NonMovable&) = delete;
    NonMovable(NonMovable&&) = delete;
    NonMovable& operator=(NonMovable&&) = delete;
};

}  // namespace axon::core
