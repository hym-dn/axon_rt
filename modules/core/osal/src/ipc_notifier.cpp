/**
 * @file ipc_notifier.cpp
 * @brief `CrossProcessNotifier` 跨平台二值事件实现（Win32 Auto-Reset Event / POSIX & QNX
 * 二值限幅信号量）。
 */

#include <axon/osal/ipc_notifier.h>

#include <array>
#include <atomic>
#include <cstdio>

#if defined(_WIN32)
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#include <windows.h>
#else
#include <fcntl.h>
#include <semaphore.h>
#include <sys/stat.h>
#include <cerrno>
#include <ctime>
#endif

namespace axon::osal {

namespace {

/**
 * @brief 校验跨进程通知器逻辑名称是否合法（长度 1~63 且不含路径分隔符与空字符）。
 *
 * @param name 待校验的通知器逻辑名称视图。
 * @return 名称合法返回 `true`，否则返回 `false`。
 */
bool IsValidNotifierName(std::string_view name) noexcept {
    if (name.empty() || name.size() >= 64U) {
        return false;
    }
    for (const char ch : name) {
        if (ch == '/' || ch == '\\' || ch == '\0') {
            return false;
        }
    }
    return true;
}

/**
 * @brief 将逻辑通知器名称格式化为带平台前缀的底层内核对象名。
 *
 * @param name 已通过合法性校验的通知器逻辑名称。
 * @param out_buf 输出定长字符缓冲区，用于存放以 `'\0'` 结尾的平台对象名。
 * @return 格式化成功且未截断返回 `true`，否则返回 `false`。
 */
bool FormatPlatformNotifierName(std::string_view name, std::array<char, 96U>& out_buf) noexcept {
#if defined(_WIN32)
    const int written = std::snprintf(out_buf.data(), out_buf.size(), "Local\\axon_evt_%.*s",
                                      static_cast<int>(name.size()), name.data());
#else
    const int written = std::snprintf(out_buf.data(), out_buf.size(), "/axon_evt_%.*s",
                                      static_cast<int>(name.size()), name.data());
#endif
    return written > 0 && static_cast<std::size_t>(written) < out_buf.size();
}

}  // namespace

CrossProcessNotifier::CrossProcessNotifier(std::intptr_t handle) noexcept : handle_(handle) {}

CrossProcessNotifier::CrossProcessNotifier(CrossProcessNotifier&& other) noexcept
    : handle_(other.handle_) {
    other.handle_ = 0;
}

CrossProcessNotifier& CrossProcessNotifier::operator=(CrossProcessNotifier&& other) noexcept {
    if (this != &other) {
        Close();
        handle_ = other.handle_;
        other.handle_ = 0;
    }
    return *this;
}

CrossProcessNotifier::~CrossProcessNotifier() noexcept {
    Close();
}

axon::core::Result<CrossProcessNotifier> CrossProcessNotifier::Open(
    std::string_view name) noexcept {
    if (!IsValidNotifierName(name)) {
        return axon::core::Result<CrossProcessNotifier>::Err(axon::core::MakeError(
            axon::core::ErrorDomain::kOsal, axon::core::StatusCode::kInvalidArgument));
    }

    std::array<char, 96U> platform_name{};
    if (!FormatPlatformNotifierName(name, platform_name)) {
        return axon::core::Result<CrossProcessNotifier>::Err(axon::core::MakeError(
            axon::core::ErrorDomain::kOsal, axon::core::StatusCode::kInvalidArgument));
    }

#if defined(_WIN32)
    // Auto-Reset Event：连续 SetEvent 幂等保持二值状态（0/1），WaitForSingleObject 唤醒后自动复位
    HANDLE h = CreateEventA(nullptr, FALSE, FALSE, platform_name.data());
    if (h == nullptr) {
        return axon::core::Result<CrossProcessNotifier>::Err(axon::core::MakeError(
            axon::core::ErrorDomain::kOsal, axon::core::StatusCode::kInternalError));
    }
    return axon::core::Result<CrossProcessNotifier>::Ok(
        CrossProcessNotifier(reinterpret_cast<std::intptr_t>(h)));
#else
    sem_t* sem = sem_open(platform_name.data(), O_CREAT, 0600, 0U);
    if (sem == SEM_FAILED) {
        return axon::core::Result<CrossProcessNotifier>::Err(axon::core::MakeError(
            axon::core::ErrorDomain::kOsal, axon::core::StatusCode::kInternalError));
    }
    return axon::core::Result<CrossProcessNotifier>::Ok(
        CrossProcessNotifier(reinterpret_cast<std::intptr_t>(sem)));
#endif
}

axon::core::Result<void> CrossProcessNotifier::Unlink(std::string_view name) noexcept {
    if (!IsValidNotifierName(name)) {
        return axon::core::Result<void>::Err(axon::core::MakeError(
            axon::core::ErrorDomain::kOsal, axon::core::StatusCode::kInvalidArgument));
    }

#if defined(_WIN32)
    return axon::core::Result<void>::Ok();
#else
    std::array<char, 96U> platform_name{};
    if (!FormatPlatformNotifierName(name, platform_name)) {
        return axon::core::Result<void>::Err(axon::core::MakeError(
            axon::core::ErrorDomain::kOsal, axon::core::StatusCode::kInvalidArgument));
    }
    if (sem_unlink(platform_name.data()) != 0 && errno != ENOENT) {
        return axon::core::Result<void>::Err(axon::core::MakeError(
            axon::core::ErrorDomain::kOsal, axon::core::StatusCode::kInternalError));
    }
    return axon::core::Result<void>::Ok();
#endif
}

void CrossProcessNotifier::Close() noexcept {
    if (handle_ == 0) {
        return;
    }
#if defined(_WIN32)
    (void)CloseHandle(reinterpret_cast<HANDLE>(handle_));
#else
    (void)sem_close(reinterpret_cast<sem_t*>(handle_));
#endif
    handle_ = 0;
}

void CrossProcessNotifier::Notify() noexcept {
    if (handle_ == 0) {
        return;
    }
#if defined(_WIN32)
    (void)SetEvent(reinterpret_cast<HANDLE>(handle_));
#else
    std::atomic_thread_fence(std::memory_order_release);
    sem_t* sem = reinterpret_cast<sem_t*>(handle_);
    int val = 0;
    if (sem_getvalue(sem, &val) == 0 && val > 0) {
        return;  // 二值限幅：已有待消费信号时不重复递增，杜绝计数雪崩
    }
    (void)sem_post(sem);
#endif
}

void CrossProcessNotifier::Drain() noexcept {
    if (handle_ == 0) {
        return;
    }
#if defined(_WIN32)
    (void)ResetEvent(reinterpret_cast<HANDLE>(handle_));
#else
    sem_t* sem = reinterpret_cast<sem_t*>(handle_);
    while (sem_trywait(sem) == 0) {
        // 排空历史残留信号
    }
#endif
}

bool CrossProcessNotifier::WaitFor(Milliseconds timeout) noexcept {
    if (handle_ == 0) {
        return false;
    }
#if defined(_WIN32)
    DWORD ms = 0UL;
    if (timeout.count() > 0) {
        const auto raw = static_cast<std::uint64_t>(timeout.count());
        ms = raw >= static_cast<std::uint64_t>(INFINITE) ? (INFINITE - 1UL)
                                                         : static_cast<DWORD>(raw);
    }
    const DWORD rc = WaitForSingleObject(reinterpret_cast<HANDLE>(handle_), ms);
    return rc == WAIT_OBJECT_0;
#else
    sem_t* sem = reinterpret_cast<sem_t*>(handle_);
    if (timeout.count() <= 0) {
        if (sem_trywait(sem) != 0) {
            return false;
        }
        while (sem_trywait(sem) == 0) {
        }
        return true;
    }

    struct timespec ts{};
#if defined(__QNX__) || (defined(__linux__) && defined(__GLIBC__) && \
                         (__GLIBC__ > 2 || (__GLIBC__ == 2 && __GLIBC_MINOR__ >= 30)))
    if (clock_gettime(CLOCK_MONOTONIC, &ts) != 0) {
        return false;
    }
#else
    if (clock_gettime(CLOCK_REALTIME, &ts) != 0) {
        return false;
    }
#endif
    const std::int64_t add_ns = static_cast<std::int64_t>(timeout.count()) * 1'000'000LL;
    const std::int64_t total_ns = static_cast<std::int64_t>(ts.tv_nsec) + add_ns;
    ts.tv_sec += static_cast<time_t>(total_ns / 1'000'000'000LL);
    ts.tv_nsec = static_cast<long>(total_ns % 1'000'000'000LL);

    for (;;) {
#if defined(__QNX__)
        const int rc = sem_timedwait_monotonic(sem, &ts);
#elif defined(__linux__) && defined(__GLIBC__) && \
    (__GLIBC__ > 2 || (__GLIBC__ == 2 && __GLIBC_MINOR__ >= 30))
        const int rc = sem_clockwait(sem, CLOCK_MONOTONIC, &ts);
#else
        const int rc = sem_timedwait(sem, &ts);
#endif
        if (rc == 0) {
            // 排空并发竞争产生的偶发多余计数，保持严格二值事件语义
            while (sem_trywait(sem) == 0) {
            }
            return true;
        }
        if (errno != EINTR) {
            return false;
        }
    }
#endif
}

}  // namespace axon::osal
