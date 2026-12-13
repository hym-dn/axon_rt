/**
 * @file ipc_notifier.cpp
 * @brief `CrossProcessNotifier` 跨平台实现（Win32 命名信号量 / POSIX & QNX 命名信号量）。
 */

#include <axon/osal/ipc_notifier.h>

#include <array>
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

constexpr std::uint32_t kMaxWakeBatch = 1024U;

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

bool FormatPlatformNotifierName(std::string_view name, std::array<char, 96U>& out_buf) noexcept {
#if defined(_WIN32)
    const int written = std::snprintf(out_buf.data(), out_buf.size(), "Local\\axon_ipc_%.*s",
                                      static_cast<int>(name.size()), name.data());
#else
    const int written = std::snprintf(out_buf.data(), out_buf.size(), "/axon_ipc_%.*s",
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
    HANDLE h = CreateSemaphoreA(nullptr, 0, 0x7FFFFFFF, platform_name.data());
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

void CrossProcessNotifier::Notify(std::uint32_t wake_count) noexcept {
    if (handle_ == 0 || wake_count == 0U) {
        return;
    }
    const std::uint32_t clamped = wake_count > kMaxWakeBatch ? kMaxWakeBatch : wake_count;
#if defined(_WIN32)
    (void)ReleaseSemaphore(reinterpret_cast<HANDLE>(handle_), static_cast<LONG>(clamped), nullptr);
#else
    sem_t* sem = reinterpret_cast<sem_t*>(handle_);
    for (std::uint32_t i = 0U; i < clamped; ++i) {
        (void)sem_post(sem);
    }
#endif
}

bool CrossProcessNotifier::WaitFor(Milliseconds timeout) noexcept {
    if (handle_ == 0) {
        return false;
    }
#if defined(_WIN32)
    const DWORD ms = timeout.count() <= 0 ? 0UL : static_cast<DWORD>(timeout.count());
    const DWORD rc = WaitForSingleObject(reinterpret_cast<HANDLE>(handle_), ms);
    return rc == WAIT_OBJECT_0;
#else
    sem_t* sem = reinterpret_cast<sem_t*>(handle_);
    if (timeout.count() <= 0) {
        return sem_trywait(sem) == 0;
    }

    struct timespec ts{};
#if defined(__QNX__)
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
#else
        const int rc = sem_timedwait(sem, &ts);
#endif
        if (rc == 0) {
            return true;
        }
        if (errno != EINTR) {
            return false;
        }
    }
#endif
}

}  // namespace axon::osal
