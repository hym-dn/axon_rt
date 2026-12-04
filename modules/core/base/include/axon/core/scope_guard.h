/**
 * @file scope_guard.h
 * @brief 定义零堆分配的作用域退出守卫（RAII ScopeGuard）。
 */

#pragma once

#include <type_traits>
#include <utility>

namespace axon::core {

/**
 * @brief 在作用域退出时自动执行清理回调的 RAII 守卫对象。
 *
 * @tparam F 可调用清理函数类型，必须支持无参调用。
 * @note 栈上构造、零堆分配，禁止拷贝，支持移动并可通过 `Dismiss()` 取消执行。
 */
template <typename F>
class [[nodiscard]] ScopeGuard {
public:
    /**
     * @brief 使用清理回调构造作用域守卫。
     *
     * @param fn 退出作用域时待执行的清理回调。
     */
    explicit ScopeGuard(F&& fn) noexcept(std::is_nothrow_move_constructible_v<F>)
        : fn_(std::move(fn)), active_(true) {}

    /**
     * @brief 移动构造函数，接管原守卫的执行所有权并使其失效。
     *
     * @param other 被移动的源守卫对象。
     */
    ScopeGuard(ScopeGuard&& other) noexcept(std::is_nothrow_move_constructible_v<F>)
        : fn_(std::move(other.fn_)), active_(other.active_) {
        other.active_ = false;
    }

    ScopeGuard(const ScopeGuard&) = delete;
    ScopeGuard& operator=(const ScopeGuard&) = delete;
    ScopeGuard& operator=(ScopeGuard&&) = delete;

    /**
     * @brief 析构函数；若守卫处于激活状态则执行清理回调。
     */
    ~ScopeGuard() noexcept {
        if (active_) {
            fn_();
        }
    }

    /**
     * @brief 取消清理回调执行（提交成功路径调用）。
     */
    void Dismiss() noexcept { active_ = false; }

    /**
     * @brief 查询守卫当前是否仍处于激活状态。
     *
     * @return 激活返回 `true`，已取消或被移走返回 `false`。
     */
    [[nodiscard]] bool Active() const noexcept { return active_; }

private:
    F fn_;
    bool active_{false};
};

/**
 * @brief 便捷工厂函数，推导回调类型并构造 `ScopeGuard`。
 *
 * @tparam F 可调用类型。
 * @param fn 清理回调对象。
 * @return 构造完成的 `ScopeGuard` 实例。
 */
template <typename F>
[[nodiscard]] ScopeGuard<std::decay_t<F>> MakeScopeGuard(F&& fn) noexcept(
    std::is_nothrow_constructible_v<std::decay_t<F>, F&&>) {
    return ScopeGuard<std::decay_t<F>>(std::forward<F>(fn));
}

}  // namespace axon::core
