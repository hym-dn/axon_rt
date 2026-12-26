/**
 * @file thread.h
 * @brief 定义跨平台 RAII 线程封装与当前线程命名工具。
 */

#pragma once

#include <axon/core/error_code.h>
#include <axon/core/non_copyable.h>
#include <axon/core/result.h>

#include <cstdint>
#include <functional>
#include <string_view>
#include <thread>

namespace axon::osal {

/**
 * @brief 线程启动配置参数。
 */
struct ThreadConfig {
    std::string_view name{};    ///< 线程可读名称（Linux/QNX 建议不超过 15 字符）
    std::int32_t priority{0};   ///< 相对调度优先级（0 表示使用系统默认优先级）
};

/**
 * @brief 设置当前调用线程的可读名称，便于调试与性能分析。
 *
 * @param name 线程名称字符串视图；为空时忽略。
 */
void SetCurrentThreadName(std::string_view name) noexcept;

/**
 * @brief 禁止 `detach` 的 RAII 托管线程封装。
 *
 * @note 析构时若线程仍处于可汇合状态，将自动执行 `Join()`，杜绝孤儿线程。
 */
class Thread : private axon::core::NonCopyable {
public:
    /// @brief 构造未启动的空线程对象。
    Thread() noexcept = default;

    /**
     * @brief 移动构造函数，接管源线程对象的执行句柄。
     *
     * @param other 源线程对象，移动后置为不可汇合状态。
     */
    Thread(Thread&& other) noexcept = default;

    /**
     * @brief 移动赋值运算符；若当前对象仍持有活跃线程，会先执行 `Join()`。
     *
     * @param other 源线程对象。
     * @return 当前对象引用。
     */
    Thread& operator=(Thread&& other) noexcept;

    /// @brief 析构函数，若线程仍在运行则自动 `Join()` 等待其退出。
    ~Thread() noexcept;

    /**
     * @brief 启动后台线程执行指定入口函数。
     *
     * @param config 线程名称与优先级配置。
     * @param entry 线程执行入口回调，不能为空。
     * @return 成功返回 `Result<void>::Ok()`；若已在运行返回 `kAlreadyExists`，
     *         入参无效返回 `kInvalidArgument`，系统创建失败返回 `kInternalError`。
     */
    [[nodiscard]] axon::core::Result<void> Start(const ThreadConfig& config,
                                                 std::function<void()> entry) noexcept;

    /**
     * @brief 阻塞等待线程执行完毕并回收资源。
     */
    void Join() noexcept;

    /**
     * @brief 查询线程当前是否可汇合（处于运行或待回收状态）。
     *
     * @return 可汇合返回 `true`，否则返回 `false`。
     */
    [[nodiscard]] bool Joinable() const noexcept;

    /**
     * @brief 判断当前调用上下文是否正处于本线程内部。
     *
     * @return 若调用者即本线程自身返回 `true`，否则返回 `false`。
     */
    [[nodiscard]] bool IsCurrentThread() const noexcept;

private:
    std::thread thread_{};
};

}  // namespace axon::osal
