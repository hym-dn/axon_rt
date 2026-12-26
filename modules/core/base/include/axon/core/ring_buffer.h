/**
 * @file ring_buffer.h
 * @brief 定义固定容量、零堆内存分配的环形队列 `RingBuffer<T, kCapacity>`。
 */

#pragma once

#include <axon/core/error_code.h>
#include <axon/core/non_copyable.h>
#include <axon/core/result.h>

#include <array>
#include <cstddef>
#include <new>
#include <type_traits>
#include <utility>

namespace axon::core {

/**
 * @brief 固定容量先进先出（FIFO）环形队列，全程无动态堆内存分配。
 *
 * @tparam T 队列元素类型。
 * @tparam kCapacity 队列最大容量（须大于 0）。
 * @note 本类非线程安全；多线程并发访问须由外层互斥锁或同步原语保护。
 */
template <typename T, std::size_t kCapacity>
class RingBuffer : private NonCopyable {
    static_assert(kCapacity > 0U, "RingBuffer capacity must be greater than 0");

public:
    /// @brief 构造空环形队列。
    RingBuffer() noexcept = default;

    /// @brief 析构函数，释放所有仍在队列中的元素。
    ~RingBuffer() noexcept { Clear(); }

    /**
     * @brief 在队尾原地构造并压入元素。
     *
     * @tparam Args 构造参数类型包。
     * @param args 传递给 `T` 构造函数的参数。
     * @return 成功返回 `Result<void>::Ok()`；队列已满返回 `StatusCode::kBufferTooSmall`。
     */
    template <typename... Args>
    [[nodiscard]] Result<void> Emplace(Args&&... args) noexcept(
        std::is_nothrow_constructible_v<T, Args&&...>) {
        if (count_ >= kCapacity) {
            return Result<void>::Err(MakeError(ErrorDomain::kCore, StatusCode::kBufferTooSmall));
        }
        // 在已按 alignof(T) 对齐的槽位原地构造对象，无堆分配
        ::new (static_cast<void*>(&storage_[tail_])) T(std::forward<Args>(args)...);
        tail_ = (tail_ + 1U) % kCapacity;
        ++count_;
        return Result<void>::Ok();
    }

    /**
     * @brief 将元素拷贝压入队尾。
     *
     * @param value 待压入元素的只读引用。
     * @return 成功返回 `Result<void>::Ok()`；队列已满返回 `StatusCode::kBufferTooSmall`。
     */
    [[nodiscard]] Result<void> Push(const T& value) noexcept(
        std::is_nothrow_copy_constructible_v<T>) {
        return Emplace(value);
    }

    /**
     * @brief 将元素移动压入队尾。
     *
     * @param value 待压入元素的右值引用。
     * @return 成功返回 `Result<void>::Ok()`；队列已满返回 `StatusCode::kBufferTooSmall`。
     */
    [[nodiscard]] Result<void> Push(T&& value) noexcept(std::is_nothrow_move_constructible_v<T>) {
        return Emplace(std::move(value));
    }

    /**
     * @brief 弹出队首元素并返回其值。
     *
     * @return 成功返回移出的队首元素；队列为空返回 `StatusCode::kNotFound`。
     */
    [[nodiscard]] Result<T> Pop() noexcept(std::is_nothrow_move_constructible_v<T>) {
        if (count_ == 0U) {
            return Result<T>::Err(MakeError(ErrorDomain::kCore, StatusCode::kNotFound));
        }
        T* slot = PtrAt(head_);
        T value(std::move(*slot));
        slot->~T();
        head_ = (head_ + 1U) % kCapacity;
        --count_;
        return Result<T>::Ok(std::move(value));
    }

    /**
     * @brief 清空队列并析构所有尚未弹出的元素。
     */
    void Clear() noexcept {
        while (count_ > 0U) {
            PtrAt(head_)->~T();
            head_ = (head_ + 1U) % kCapacity;
            --count_;
        }
        head_ = 0U;
        tail_ = 0U;
    }

    /**
     * @brief 获取当前队列元素个数。
     *
     * @return 当前队列中的有效元素数量。
     */
    [[nodiscard]] std::size_t Size() const noexcept { return count_; }

    /**
     * @brief 获取编译期固定最大容量。
     *
     * @return 队列可容纳的最大元素数量 `kCapacity`。
     */
    [[nodiscard]] constexpr std::size_t Capacity() const noexcept { return kCapacity; }

    /**
     * @brief 判断队列是否为空。
     *
     * @return 元素个数为 0 返回 `true`，否则返回 `false`。
     */
    [[nodiscard]] bool Empty() const noexcept { return count_ == 0U; }

    /**
     * @brief 判断队列是否已满。
     *
     * @return 元素个数达到 `kCapacity` 返回 `true`，否则返回 `false`。
     */
    [[nodiscard]] bool Full() const noexcept { return count_ >= kCapacity; }

private:
    using StorageSlot = std::aligned_storage_t<sizeof(T), alignof(T)>;

    [[nodiscard]] T* PtrAt(std::size_t index) noexcept {
        // StorageSlot 保证满足 sizeof(T) 与 alignof(T) 对齐要求，经 std::launder 保证别名合法
        return std::launder(reinterpret_cast<T*>(&storage_[index]));
    }

    std::array<StorageSlot, kCapacity> storage_{};
    std::size_t head_{0U};
    std::size_t tail_{0U};
    std::size_t count_{0U};
};

}  // namespace axon::core
