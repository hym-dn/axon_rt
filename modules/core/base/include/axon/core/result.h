/**
 * @file result.h
 * @brief 定义无异常核心返回类型 `Result<T, E>` 及其 `void` 特化版本。
 */

#pragma once

#include <axon/core/assert.h>
#include <axon/core/error_code.h>

#include <type_traits>
#include <utility>
#include <variant>

namespace axon::core {

/**
 * @brief 表示可失败操作返回值的无异常结果容器。
 *
 * @tparam T 成功时携带的值类型。
 * @tparam E 失败时携带的错误类型，默认为 `ErrorCode`。
 * @note 标有 `[[nodiscard]]`，调用方不得忽略返回结果。
 */
template <typename T, typename E = ErrorCode>
class [[nodiscard]] Result {
public:
    /**
     * @brief 构造包含有效结果的成功 `Result`。
     *
     * @param value 成功结果值。
     * @return 持有有效值的 `Result` 实例。
     */
    static Result Ok(T value) noexcept(std::is_nothrow_move_constructible_v<T>) {
        return Result(std::move(value));
    }

    /**
     * @brief 构造包含错误信息的失败 `Result`。
     *
     * @param error 错误对象。
     * @return 持有错误的 `Result` 实例。
     */
    static Result Err(E error) noexcept(std::is_nothrow_move_constructible_v<E>) {
        return Result(std::move(error));
    }

    /**
     * @brief 判断当前是否持有有效值。
     *
     * @return 持有有效值返回 `true`，持有错误返回 `false`。
     */
    [[nodiscard]] bool HasValue() const noexcept { return std::holds_alternative<T>(storage_); }

    /**
     * @brief 布尔显式转换运算符，等价于 `HasValue()`。
     *
     * @return 持有有效值返回 `true`，否则返回 `false`。
     */
    [[nodiscard]] explicit operator bool() const noexcept { return HasValue(); }

    /**
     * @brief 获取有效值的可变左值引用。
     *
     * @return 有效值的引用。
     * @warning 调用前必须确保 `HasValue() == true`，否则触发契约断言中止。
     */
    [[nodiscard]] T& Value() & noexcept {
        T* ptr = std::get_if<T>(&storage_);
        AXON_ASSERT(ptr != nullptr);
        return *ptr;
    }

    /**
     * @brief 获取有效值的只读左值引用。
     *
     * @return 有效值的常量引用。
     * @warning 调用前必须确保 `HasValue() == true`，否则触发契约断言中止。
     */
    [[nodiscard]] const T& Value() const& noexcept {
        const T* ptr = std::get_if<T>(&storage_);
        AXON_ASSERT(ptr != nullptr);
        return *ptr;
    }

    /**
     * @brief 以右值引用方式移出有效值。
     *
     * @return 有效值的右值引用。
     * @warning 调用前必须确保 `HasValue() == true`，否则触发契约断言中止。
     */
    [[nodiscard]] T&& Value() && noexcept {
        T* ptr = std::get_if<T>(&storage_);
        AXON_ASSERT(ptr != nullptr);
        return std::move(*ptr);
    }

    /**
     * @brief 获取错误对象的只读引用。
     *
     * @return 错误对象的常量引用。
     * @warning 调用前必须确保 `HasValue() == false`，否则触发契约断言中止。
     */
    [[nodiscard]] const E& Error() const& noexcept {
        const E* ptr = std::get_if<E>(&storage_);
        AXON_ASSERT(ptr != nullptr);
        return *ptr;
    }

    /**
     * @brief 获取有效值；若当前为错误状态则返回指定默认值。
     *
     * @tparam U 可转换为 `T` 的默认值类型。
     * @param default_value 错误状态下返回的默认值。
     * @return 有效值或转换后的默认值。
     */
    template <typename U>
    [[nodiscard]] T ValueOr(U&& default_value) const& {
        const T* ptr = std::get_if<T>(&storage_);
        if (ptr != nullptr) {
            return *ptr;
        }
        return static_cast<T>(std::forward<U>(default_value));
    }

private:
    explicit Result(T value) : storage_(std::in_place_type<T>, std::move(value)) {}
    explicit Result(E error) : storage_(std::in_place_type<E>, std::move(error)) {}

    std::variant<T, E> storage_;
};

/**
 * @brief 无返回值（`void`）可失败操作的 `Result` 特化版本。
 *
 * @tparam E 失败时携带的错误类型。
 */
template <typename E>
class [[nodiscard]] Result<void, E> {
public:
    /**
     * @brief 构造成功状态的 `Result<void, E>`。
     *
     * @return 成功状态实例。
     */
    static Result Ok() noexcept { return Result(true, E{}); }

    /**
     * @brief 构造失败状态的 `Result<void, E>`。
     *
     * @param error 错误对象。
     * @return 持有错误的实例。
     */
    static Result Err(E error) noexcept(std::is_nothrow_move_constructible_v<E>) {
        return Result(false, std::move(error));
    }

    /**
     * @brief 判断操作是否成功。
     *
     * @return 成功返回 `true`，失败返回 `false`。
     */
    [[nodiscard]] bool HasValue() const noexcept { return has_value_; }

    /**
     * @brief 布尔显式转换运算符，等价于 `HasValue()`。
     *
     * @return 成功返回 `true`，否则返回 `false`。
     */
    [[nodiscard]] explicit operator bool() const noexcept { return HasValue(); }

    /**
     * @brief 获取错误对象的只读引用。
     *
     * @return 错误对象的常量引用。
     */
    [[nodiscard]] const E& Error() const& noexcept { return error_; }

private:
    Result(bool ok, E error) : has_value_(ok), error_(std::move(error)) {}

    bool has_value_{false};
    E error_{};
};

}  // namespace axon::core
