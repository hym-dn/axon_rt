/**
 * @file span.h
 * @brief 定义 C++17 非拥有连续内存视图 `Span<T>` 及字节视图别名。
 */

#pragma once

#include <axon/core/assert.h>

#include <array>
#include <cstddef>
#include <cstdint>
#include <type_traits>

namespace axon::core {

/**
 * @brief 轻量级非拥有连续元素序列视图（对标 C++20 `std::span`）。
 *
 * @tparam T 元素类型（可带 `const` 修饰）。
 * @note 零堆分配，仅持有指针与长度，不管理底层内存生命周期。
 */
template <typename T>
class Span {
public:
    using ElementType = T;                  ///< 元素类型
    using ValueType = std::remove_cv_t<T>;  ///< 去除 cv 限定后的值类型
    using SizeType = std::size_t;           ///< 长度类型
    using Pointer = T*;                     ///< 元素指针类型
    using Reference = T&;                   ///< 元素引用类型
    using Iterator = T*;                    ///< 随机访问迭代器类型

    /// @brief 构造空视图。
    constexpr Span() noexcept = default;

    /**
     * @brief 使用首元素指针与元素个数构造视图。
     *
     * @param data 连续内存起始指针；当 `size > 0` 时不得为空。
     * @param size 元素个数。
     */
    constexpr Span(Pointer data, SizeType size) noexcept : data_(data), size_(size) {}

    /**
     * @brief 从定长 C 数组构造视图。
     *
     * @tparam N 数组长度。
     * @param arr 目标 C 数组引用。
     */
    template <std::size_t N>
    constexpr Span(T (&arr)[N]) noexcept : data_(arr), size_(N) {}

    /**
     * @brief 从 `std::array` 构造视图。
     *
     * @tparam N 数组长度。
     * @param arr 目标 `std::array` 引用。
     */
    template <std::size_t N>
    constexpr Span(std::array<ValueType, N>& arr) noexcept : data_(arr.data()), size_(N) {}

    /**
     * @brief 从只读 `std::array` 构造只读视图。
     *
     * @tparam N 数组长度。
     * @tparam U 辅助类型参数（仅当 `T` 带 `const` 修饰时启用）。
     * @param arr 目标常量 `std::array` 引用。
     */
    template <std::size_t N, typename U = T, std::enable_if_t<std::is_const_v<U>, int> = 0>
    constexpr Span(const std::array<ValueType, N>& arr) noexcept : data_(arr.data()), size_(N) {}

    /**
     * @brief 允许从 `Span<U>` 隐式转换为 `Span<const U>`。
     *
     * @tparam U 源元素类型。
     * @param other 源视图。
     */
    template <typename U, std::enable_if_t<std::is_convertible_v<U (*)[], T (*)[]>, int> = 0>
    constexpr Span(const Span<U>& other) noexcept : data_(other.Data()), size_(other.Size()) {}

    /**
     * @brief 获取底层连续内存起始指针。
     *
     * @return 指向首元素的指针；空视图可能返回 `nullptr`。
     */
    [[nodiscard]] constexpr Pointer Data() const noexcept { return data_; }

    /**
     * @brief 获取视图包含的元素数量。
     *
     * @return 视图覆盖的元素个数。
     */
    [[nodiscard]] constexpr SizeType Size() const noexcept { return size_; }

    /**
     * @brief 获取视图覆盖的总字节数。
     *
     * @return `Size() * sizeof(T)` 计算得到的总字节长度。
     */
    [[nodiscard]] constexpr SizeType SizeBytes() const noexcept { return size_ * sizeof(T); }

    /**
     * @brief 判断视图是否为空。
     *
     * @return 元素数量为 0 返回 `true`，否则返回 `false`。
     */
    [[nodiscard]] constexpr bool Empty() const noexcept { return size_ == 0U; }

    /**
     * @brief 按索引访问元素（带契约越界断言）。
     *
     * @param index 元素下标，必须满足 `index < Size()`。
     * @return 对应元素的引用。
     */
    [[nodiscard]] Reference operator[](SizeType index) const noexcept {
        AXON_ASSERT(index < size_);
        return data_[index];
    }

    /**
     * @brief 截取从指定偏移开始的子视图。
     *
     * @param offset 起始元素偏移量，必须满足 `offset <= Size()`。
     * @param count 截取元素数量；超过剩余长度时按剩余长度截断。
     * @return 截取得到的子视图。
     */
    [[nodiscard]] Span Subspan(SizeType offset, SizeType count) const noexcept {
        AXON_ASSERT(offset <= size_);
        const SizeType remaining = size_ - offset;
        const SizeType actual = (count < remaining) ? count : remaining;
        return Span(data_ != nullptr ? data_ + offset : nullptr, actual);
    }

    /**
     * @brief 截取从指定偏移到末尾的子视图。
     *
     * @param offset 起始元素偏移量，必须满足 `offset <= Size()`。
     * @return 截取得到的子视图。
     */
    [[nodiscard]] Span Subspan(SizeType offset) const noexcept {
        AXON_ASSERT(offset <= size_);
        return Span(data_ != nullptr ? data_ + offset : nullptr, size_ - offset);
    }

    /**
     * @brief 截取前 `count` 个元素的子视图。
     *
     * @param count 前缀元素个数，必须满足 `count <= Size()`。
     * @return 前缀子视图。
     */
    [[nodiscard]] Span First(SizeType count) const noexcept {
        AXON_ASSERT(count <= size_);
        return Span(data_, count);
    }

    /**
     * @brief 截取后 `count` 个元素的子视图。
     *
     * @param count 后缀元素个数，必须满足 `count <= Size()`。
     * @return 后缀子视图。
     */
    [[nodiscard]] Span Last(SizeType count) const noexcept {
        AXON_ASSERT(count <= size_);
        return Subspan(size_ - count, count);
    }

    /**
     * @brief 返回指向首元素的迭代器（支持范围 for 循环）。
     *
     * @return 指向视图起始位置的随机访问迭代器。
     */
    [[nodiscard]] constexpr Iterator begin() const noexcept { return data_; }

    /**
     * @brief 返回尾后迭代器（支持范围 for 循环）。
     *
     * @return 指向视图末尾之后位置的随机访问迭代器；底层指针为空时返回 `nullptr`。
     */
    [[nodiscard]] constexpr Iterator end() const noexcept {
        return data_ != nullptr ? data_ + size_ : nullptr;
    }

private:
    Pointer data_{nullptr};
    SizeType size_{0U};
};

/// @brief 可写原始字节视图别名。
using ByteSpan = Span<std::uint8_t>;

/// @brief 只读原始字节视图别名。
using ConstByteSpan = Span<const std::uint8_t>;

}  // namespace axon::core
