/**
 * @file static_vector.h
 * @brief 定义固定容量、零堆内存分配的栈上连续容器 `StaticVector<T, kCapacity>`。
 */

#pragma once

#include <axon/core/assert.h>
#include <axon/core/error_code.h>
#include <axon/core/result.h>

#include <array>
#include <cstddef>
#include <new>
#include <type_traits>
#include <utility>

namespace axon::core {

/**
 * @brief 固定容量顺序容器，底层使用对齐栈缓冲区存储元素，全程无动态堆分配。
 *
 * @tparam T 存储的元素类型。
 * @tparam kCapacity 容器最大容量（须大于 0）。
 * @note 适用于通信/序列化热路径与确定性实时任务。
 */
template <typename T, std::size_t kCapacity>
class StaticVector {
    static_assert(kCapacity > 0U, "StaticVector capacity must be greater than 0");

public:
    /// @brief 构造空容器。
    StaticVector() noexcept = default;

    /// @brief 析构函数，依次析构所有已构造元素。
    ~StaticVector() noexcept { Clear(); }

    StaticVector(const StaticVector&) = delete;
    StaticVector& operator=(const StaticVector&) = delete;

    /**
     * @brief 移动构造函数，将源容器中的元素逐一移入新容器。
     *
     * @param other 源容器，移动后将被清空。
     */
    StaticVector(StaticVector&& other) noexcept(std::is_nothrow_move_constructible_v<T>) {
        for (std::size_t i = 0U; i < other.size_; ++i) {
            (void)EmplaceBack(std::move(*other.PtrAt(i)));
        }
        other.Clear();
    }

    /**
     * @brief 移动赋值运算符。
     *
     * @param other 源容器，移动后将被清空。
     * @return 当前容器引用。
     */
    StaticVector& operator=(StaticVector&& other) noexcept(
        std::is_nothrow_move_constructible_v<T>) {
        if (this != &other) {
            Clear();
            for (std::size_t i = 0U; i < other.size_; ++i) {
                (void)EmplaceBack(std::move(*other.PtrAt(i)));
            }
            other.Clear();
        }
        return *this;
    }

    /**
     * @brief 在尾部原地构造一个元素。
     *
     * @tparam Args 构造参数类型包。
     * @param args 传递给 `T` 构造函数的参数。
     * @return 成功返回 `Result<void>::Ok()`；容量已满返回 `StatusCode::kBufferTooSmall`。
     */
    template <typename... Args>
    [[nodiscard]] Result<void> EmplaceBack(Args&&... args) noexcept(
        std::is_nothrow_constructible_v<T, Args&&...>) {
        if (size_ >= kCapacity) {
            return Result<void>::Err(MakeError(ErrorDomain::kCore, StatusCode::kBufferTooSmall));
        }
        // 在已满足 alignof(T) 对齐要求的内部缓冲区槽位上原地构造对象，无堆分配
        ::new (static_cast<void*>(&storage_[size_])) T(std::forward<Args>(args)...);
        ++size_;
        return Result<void>::Ok();
    }

    /**
     * @brief 在尾部拷贝追加一个元素。
     *
     * @param value 待追加元素的只读引用。
     * @return 成功返回 `Result<void>::Ok()`；容量已满返回 `StatusCode::kBufferTooSmall`。
     */
    [[nodiscard]] Result<void> PushBack(const T& value) noexcept(
        std::is_nothrow_copy_constructible_v<T>) {
        return EmplaceBack(value);
    }

    /**
     * @brief 在尾部移动追加一个元素。
     *
     * @param value 待追加元素的右值引用。
     * @return 成功返回 `Result<void>::Ok()`；容量已满返回 `StatusCode::kBufferTooSmall`。
     */
    [[nodiscard]] Result<void> PushBack(T&& value) noexcept(
        std::is_nothrow_move_constructible_v<T>) {
        return EmplaceBack(std::move(value));
    }

    /**
     * @brief 移除并析构尾部元素。
     *
     * @return 成功返回 `Result<void>::Ok()`；容器为空返回 `StatusCode::kNotFound`。
     */
    [[nodiscard]] Result<void> PopBack() noexcept {
        if (size_ == 0U) {
            return Result<void>::Err(MakeError(ErrorDomain::kCore, StatusCode::kNotFound));
        }
        --size_;
        PtrAt(size_)->~T();
        return Result<void>::Ok();
    }

    /**
     * @brief 清空所有元素并逆序调用其析构函数。
     */
    void Clear() noexcept {
        while (size_ > 0U) {
            --size_;
            PtrAt(size_)->~T();
        }
    }

    /**
     * @brief 获取当前元素个数。
     *
     * @return 容器中当前有效元素数量。
     */
    [[nodiscard]] std::size_t Size() const noexcept { return size_; }

    /**
     * @brief 获取编译期固定最大容量。
     *
     * @return 容器可容纳的最大元素数量 `kCapacity`。
     */
    [[nodiscard]] constexpr std::size_t Capacity() const noexcept { return kCapacity; }

    /**
     * @brief 判断容器是否为空。
     *
     * @return 元素个数为 0 返回 `true`，否则返回 `false`。
     */
    [[nodiscard]] bool Empty() const noexcept { return size_ == 0U; }

    /**
     * @brief 判断容器是否已满。
     *
     * @return 元素个数达到 `kCapacity` 返回 `true`，否则返回 `false`。
     */
    [[nodiscard]] bool Full() const noexcept { return size_ >= kCapacity; }

    /**
     * @brief 按下标访问可变元素（带契约越界断言）。
     *
     * @param index 元素下标，必须满足 `index < Size()`。
     * @return 对应元素引用。
     */
    [[nodiscard]] T& operator[](std::size_t index) noexcept {
        AXON_ASSERT(index < size_);
        return *PtrAt(index);
    }

    /**
     * @brief 按下标访问只读元素（带契约越界断言）。
     *
     * @param index 元素下标，必须满足 `index < Size()`。
     * @return 对应元素常量引用。
     */
    [[nodiscard]] const T& operator[](std::size_t index) const noexcept {
        AXON_ASSERT(index < size_);
        return *PtrAt(index);
    }

    /**
     * @brief 获取首元素可变指针（容器为空时指针不可解引用）。
     *
     * @return 指向底层连续存储起始位置的可变指针。
     */
    [[nodiscard]] T* Data() noexcept { return PtrAt(0U); }

    /**
     * @brief 获取首元素只读指针（容器为空时指针不可解引用）。
     *
     * @return 指向底层连续存储起始位置的只读指针。
     */
    [[nodiscard]] const T* Data() const noexcept { return PtrAt(0U); }

    /**
     * @brief 返回可变起始迭代器。
     *
     * @return 指向首元素的可变指针迭代器。
     */
    [[nodiscard]] T* begin() noexcept { return Data(); }

    /**
     * @brief 返回可变尾后迭代器。
     *
     * @return 指向尾后位置的可变指针迭代器。
     */
    [[nodiscard]] T* end() noexcept { return Data() + size_; }

    /**
     * @brief 返回只读起始迭代器。
     *
     * @return 指向首元素的只读指针迭代器。
     */
    [[nodiscard]] const T* begin() const noexcept { return Data(); }

    /**
     * @brief 返回只读尾后迭代器。
     *
     * @return 指向尾后位置的只读指针迭代器。
     */
    [[nodiscard]] const T* end() const noexcept { return Data() + size_; }

private:
    using StorageSlot = std::aligned_storage_t<sizeof(T), alignof(T)>;

    [[nodiscard]] T* PtrAt(std::size_t index) noexcept {
        // StorageSlot 保证满足 sizeof(T) 与 alignof(T) 对齐要求，经 std::launder 保证别名合法
        return std::launder(reinterpret_cast<T*>(&storage_[index]));
    }

    [[nodiscard]] const T* PtrAt(std::size_t index) const noexcept {
        // StorageSlot 保证满足 sizeof(T) 与 alignof(T) 对齐要求，经 std::launder 保证别名合法
        return std::launder(reinterpret_cast<const T*>(&storage_[index]));
    }

    std::array<StorageSlot, kCapacity> storage_{};
    std::size_t size_{0U};
};

}  // namespace axon::core
