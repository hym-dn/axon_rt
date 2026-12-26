/**
 * @file sync.h
 * @brief 定义跨平台互斥锁、超时互斥锁、RAII 锁守卫与条件变量。
 */

#pragma once

#include <axon/core/non_copyable.h>
#include <axon/osal/clock.h>

#include <atomic>
#include <condition_variable>
#include <mutex>
#include <shared_mutex>

#if defined(_MSC_VER) && (defined(_M_IX86) || defined(_M_X64))
#include <immintrin.h>
#elif defined(_MSC_VER) && defined(_M_ARM64)
#include <intrin.h>
#endif

namespace axon::osal {

/**
 * @brief 基础互斥锁封装，禁止拷贝与移动。
 */
class Mutex : private axon::core::NonMovable {
public:
    /// @brief 默认构造函数。
    Mutex() noexcept = default;

    /// @brief 默认析构函数。
    ~Mutex() noexcept = default;

    /// @brief 阻塞加锁。
    void Lock() noexcept;

    /**
     * @brief 非阻塞尝试加锁。
     *
     * @return 成功获取锁返回 `true`，否则返回 `false`。
     */
    [[nodiscard]] bool TryLock() noexcept;

    /// @brief 解锁。
    void Unlock() noexcept;

    /**
     * @brief 获取底层标准库互斥锁引用（仅供 `UniqueLock` 与 `ConditionVariable` 使用）。
     *
     * @return 底层 `std::mutex` 引用。
     */
    [[nodiscard]] std::mutex& NativeHandle() noexcept { return mutex_; }

private:
    std::mutex mutex_{};
};

/**
 * @brief 支持相对超时加锁的互斥锁封装。
 */
class TimedMutex : private axon::core::NonMovable {
public:
    /// @brief 默认构造函数。
    TimedMutex() noexcept = default;

    /// @brief 默认析构函数。
    ~TimedMutex() noexcept = default;

    /// @brief 阻塞加锁。
    void Lock() noexcept;

    /**
     * @brief 非阻塞尝试加锁。
     *
     * @return 成功获取锁返回 `true`，否则返回 `false`。
     */
    [[nodiscard]] bool TryLock() noexcept;

    /**
     * @brief 在指定相对超时时间内尝试加锁。
     *
     * @param timeout 最大等待毫秒数。
     * @return 超时前成功获取锁返回 `true`，超时返回 `false`。
     */
    [[nodiscard]] bool TryLockFor(Milliseconds timeout) noexcept;

    /// @brief 解锁。
    void Unlock() noexcept;

private:
    std::timed_mutex mutex_{};
};

/**
 * @brief 作用域自动加锁/解锁守卫（RAII）。
 *
 * @tparam Lockable 支持 `Lock()` 与 `Unlock()` 的互斥锁类型。
 */
template <typename Lockable>
class LockGuard : private axon::core::NonMovable {
public:
    /**
     * @brief 构造时立即对互斥锁加锁。
     *
     * @param lock 待保护的互斥锁引用。
     */
    explicit LockGuard(Lockable& lock) noexcept : lock_(lock) { lock_.Lock(); }

    /// @brief 析构时自动释放锁。
    ~LockGuard() noexcept { lock_.Unlock(); }

private:
    Lockable& lock_;
};

/**
 * @brief 可配合条件变量使用的灵活 RAII 锁守卫。
 */
class UniqueLock : private axon::core::NonMovable {
public:
    /**
     * @brief 构造并立即锁定目标 `Mutex`。
     *
     * @param mutex 待锁定的互斥锁引用。
     */
    explicit UniqueLock(Mutex& mutex) noexcept : lock_(mutex.NativeHandle()) {}

    /// @brief 析构时若仍持锁则自动释放。
    ~UniqueLock() noexcept = default;

    /// @brief 手动加锁。
    void Lock() noexcept { lock_.lock(); }

    /// @brief 手动解锁（常用于触发外部回调前主动释放锁）。
    void Unlock() noexcept { lock_.unlock(); }

    /**
     * @brief 查询当前是否持有锁。
     *
     * @return 当前处于持锁状态返回 `true`，否则返回 `false`。
     */
    [[nodiscard]] bool OwnsLock() const noexcept { return lock_.owns_lock(); }

    /**
     * @brief 获取底层标准库锁对象引用（供 `ConditionVariable` 内部使用）。
     *
     * @return 底层 `std::unique_lock<std::mutex>` 引用。
     */
    [[nodiscard]] std::unique_lock<std::mutex>& NativeLock() noexcept { return lock_; }

private:
    std::unique_lock<std::mutex> lock_;
};

/**
 * @brief 支持谓词等待与单调相对超时的条件变量封装。
 */
class ConditionVariable : private axon::core::NonMovable {
public:
    /// @brief 默认构造函数。
    ConditionVariable() noexcept = default;

    /// @brief 默认析构函数。
    ~ConditionVariable() noexcept = default;

    /// @brief 唤醒一个等待线程。
    void NotifyOne() noexcept { cv_.notify_one(); }

    /// @brief 唤醒所有等待线程。
    void NotifyAll() noexcept { cv_.notify_all(); }

    /**
     * @brief 阻塞等待直到谓词条件满足。
     *
     * @tparam Predicate 返回 `bool` 的可调用条件谓词类型。
     * @param lock 已锁定的 `UniqueLock` 引用。
     * @param pred 唤醒条件谓词，防止虚假唤醒。
     */
    template <typename Predicate>
    void Wait(UniqueLock& lock, Predicate&& pred) noexcept {
        cv_.wait(lock.NativeLock(), std::forward<Predicate>(pred));
    }

    /**
     * @brief 在指定相对超时时间内等待谓词条件满足。
     *
     * @tparam Predicate 返回 `bool` 的可调用条件谓词类型。
     * @param lock 已锁定的 `UniqueLock` 引用。
     * @param timeout 最大等待相对时长（单调时钟）。
     * @param pred 唤醒条件谓词。
     * @return 超时前谓词满足返回 `true`，超时返回 `false`。
     */
    template <typename Predicate>
    [[nodiscard]] bool WaitFor(UniqueLock& lock, Nanoseconds timeout, Predicate&& pred) noexcept {
        return cv_.wait_for(lock.NativeLock(), timeout, std::forward<Predicate>(pred));
    }

private:
    std::condition_variable cv_{};
};

/**
 * @brief 读写锁封装（支持多读者并发共享与单写者独占），适用于读多写少场景。
 */
class RwLock : private axon::core::NonMovable {
public:
    /// @brief 默认构造函数。
    RwLock() noexcept = default;

    /// @brief 默认析构函数。
    ~RwLock() noexcept = default;

    /// @brief 获取共享读锁（阻塞）。
    void LockShared() noexcept;

    /**
     * @brief 非阻塞尝试获取共享读锁。
     *
     * @return 成功获取返回 `true`，否则返回 `false`。
     */
    [[nodiscard]] bool TryLockShared() noexcept;

    /// @brief 释放共享读锁。
    void UnlockShared() noexcept;

    /// @brief 获取独占写锁（阻塞）。
    void LockExclusive() noexcept;

    /**
     * @brief 非阻塞尝试获取独占写锁。
     *
     * @return 成功获取返回 `true`，否则返回 `false`。
     */
    [[nodiscard]] bool TryLockExclusive() noexcept;

    /// @brief 释放独占写锁。
    void UnlockExclusive() noexcept;

private:
    std::shared_mutex mutex_{};
};

/**
 * @brief `RwLock` 共享读锁的 RAII 守卫。
 */
class ReadLockGuard : private axon::core::NonMovable {
public:
    /**
     * @brief 构造时立即获取共享读锁。
     *
     * @param lock 目标读写锁引用。
     */
    explicit ReadLockGuard(RwLock& lock) noexcept : lock_(lock) { lock_.LockShared(); }

    /// @brief 析构时自动释放共享读锁。
    ~ReadLockGuard() noexcept { lock_.UnlockShared(); }

private:
    RwLock& lock_;
};

/**
 * @brief `RwLock` 独占写锁的 RAII 守卫。
 */
class WriteLockGuard : private axon::core::NonMovable {
public:
    /**
     * @brief 构造时立即获取独占写锁。
     *
     * @param lock 目标读写锁引用。
     */
    explicit WriteLockGuard(RwLock& lock) noexcept : lock_(lock) { lock_.LockExclusive(); }

    /// @brief 析构时自动释放独占写锁。
    ~WriteLockGuard() noexcept { lock_.UnlockExclusive(); }

private:
    RwLock& lock_;
};

/**
 * @brief 纯用户态短自旋让步指令（不触发内核 `sched_yield` 系统调用，避免 RTOS 优先级抖动）。
 *
 * @note x86/x64 下发射 `pause`（`_mm_pause`），ARM64/ARM 下发射 `yield` 硬件提示指令，
 *       降低自旋功耗并避免流水线内存序清空惩罚。
 */
inline void CpuRelax() noexcept {
#if defined(_MSC_VER) && (defined(_M_IX86) || defined(_M_X64))
    _mm_pause();
#elif defined(_MSC_VER) && defined(_M_ARM64)
    __yield();
#elif defined(__x86_64__) || defined(__i386__)
    __asm__ __volatile__("pause" ::: "memory");
#elif defined(__aarch64__) || defined(__arm__)
    __asm__ __volatile__("yield" ::: "memory");
#else
    std::atomic_signal_fence(std::memory_order_seq_cst);
#endif
}

}  // namespace axon::osal
