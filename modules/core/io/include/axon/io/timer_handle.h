/**
 * @file timer_handle.h
 * @brief 定义带代际防误删机制的定时器句柄类型。
 */

#pragma once

#include <cstdint>

namespace axon::io {

/**
 * @brief 唯一标识一次定时任务注册的轻量句柄。
 *
 * @note 通过递增编号与代际计数共同校验，防止已取消或失效句柄误删新任务。
 */
struct TimerHandle {
    std::uint64_t id{0U};          ///< 定时任务唯一标识（0 表示无效）
    std::uint32_t generation{0U};  ///< 代际校验号

    /**
     * @brief 判断当前句柄是否指向有效注册。
     *
     * @return 有效返回 `true`，无效返回 `false`。
     */
    [[nodiscard]] constexpr bool Valid() const noexcept { return id != 0U; }

    /**
     * @brief 相等比较运算符。
     *
     * @param other 待比较的另一句柄。
     * @return 当 `id` 与 `generation` 均相等时返回 `true`。
     */
    [[nodiscard]] constexpr bool operator==(const TimerHandle& other) const noexcept {
        return id == other.id && generation == other.generation;
    }

    /**
     * @brief 不等比较运算符。
     *
     * @param other 待比较的另一句柄。
     * @return 任意字段不相等时返回 `true`。
     */
    [[nodiscard]] constexpr bool operator!=(const TimerHandle& other) const noexcept {
        return !(*this == other);
    }
};

}  // namespace axon::io
