/**
 * @file thread.cpp
 * @brief 实现跨平台受管线程 RAII 封装 `Thread` 及线程命名/优先级辅助接口。
 */

#include <axon/osal/thread.h>

#include <algorithm>
#include <array>
#include <cstring>

#if defined(_WIN32)
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#include <windows.h>
#else
#include <pthread.h>
#include <sched.h>
#endif

namespace axon::osal {

namespace {

/**
 * @brief 按相对优先级偏移量尽力调整当前线程的操作系统调度优先级。
 *
 * @param priority 相对优先级偏移量（`0` 表示保持默认，正值提高、负值降低）。
 */
void ApplyCurrentThreadPriority(std::int32_t priority) noexcept {
    if (priority == 0) {
        return;
    }
#if defined(_WIN32)
    int win_prio = THREAD_PRIORITY_NORMAL;
    if (priority >= 2) {
        win_prio = THREAD_PRIORITY_HIGHEST;
    } else if (priority == 1) {
        win_prio = THREAD_PRIORITY_ABOVE_NORMAL;
    } else if (priority == -1) {
        win_prio = THREAD_PRIORITY_BELOW_NORMAL;
    } else {
        win_prio = THREAD_PRIORITY_LOWEST;
    }
    (void)SetThreadPriority(GetCurrentThread(), win_prio);
#else
    int policy = 0;
    struct sched_param param{};
    if (pthread_getschedparam(pthread_self(), &policy, &param) == 0) {
        const int min_p = sched_get_priority_min(policy);
        const int max_p = sched_get_priority_max(policy);
        if (min_p <= max_p) {
            const int target = std::clamp(param.sched_priority + priority, min_p, max_p);
            param.sched_priority = target;
            // 无特权时可能返回 EPERM，按尽力而为策略静默降级
            (void)pthread_setschedparam(pthread_self(), policy, &param);
        }
    }
#endif
}

}  // namespace

void SetCurrentThreadName(std::string_view name) noexcept {
    if (name.empty()) {
        return;
    }

#if defined(_WIN32)
    std::array<wchar_t, 64U> wide_buf{};
    const int src_len = static_cast<int>(std::min<std::size_t>(name.size(), wide_buf.size() - 1U));
    const int converted = MultiByteToWideChar(CP_UTF8, 0, name.data(), src_len, wide_buf.data(),
                                              static_cast<int>(wide_buf.size() - 1U));
    if (converted > 0) {
        wide_buf[static_cast<std::size_t>(converted)] = L'\0';
        (void)SetThreadDescription(GetCurrentThread(), wide_buf.data());
    }
#elif defined(__linux__) || defined(__QNX__) || defined(__ANDROID__)
    // POSIX pthread_setname_np 限制线程名最多 15 字节 + '\0'
    std::array<char, 16U> trunc_buf{};
    const std::size_t copy_len = std::min<std::size_t>(name.size(), trunc_buf.size() - 1U);
    std::memcpy(trunc_buf.data(), name.data(), copy_len);
    trunc_buf[copy_len] = '\0';
    (void)pthread_setname_np(pthread_self(), trunc_buf.data());
#endif
}

Thread& Thread::operator=(Thread&& other) noexcept {
    if (this != &other) {
        Join();
        thread_ = std::move(other.thread_);
    }
    return *this;
}

Thread::~Thread() noexcept {
    Join();
}

axon::core::Result<void> Thread::Start(const ThreadConfig& config,
                                       std::function<void()> entry) noexcept {
    using axon::core::ErrorDomain;
    using axon::core::MakeError;
    using axon::core::Result;
    using axon::core::StatusCode;

    if (thread_.joinable()) {
        return Result<void>::Err(MakeError(ErrorDomain::kOsal, StatusCode::kAlreadyExists));
    }
    if (!entry) {
        return Result<void>::Err(MakeError(ErrorDomain::kOsal, StatusCode::kInvalidArgument));
    }

    // 使用定长栈数组拷贝线程名，避免后台线程访问已失效的 string_view
    std::array<char, 32U> name_copy{};
    const std::size_t name_len = std::min<std::size_t>(config.name.size(), name_copy.size() - 1U);
    if (name_len > 0U) {
        std::memcpy(name_copy.data(), config.name.data(), name_len);
    }
    name_copy[name_len] = '\0';

    const std::int32_t priority = config.priority;

    try {
        thread_ = std::thread([name_copy, name_len, priority, fn = std::move(entry)]() noexcept {
            if (name_len > 0U) {
                SetCurrentThreadName(std::string_view(name_copy.data(), name_len));
            }
            ApplyCurrentThreadPriority(priority);
            try {
                fn();
            } catch (...) {
                // 线程入口异常不得穿透出线程边界导致意外行为
            }
        });
    } catch (...) {
        return Result<void>::Err(MakeError(ErrorDomain::kOsal, StatusCode::kInternalError));
    }

    return Result<void>::Ok();
}

void Thread::Join() noexcept {
    if (thread_.joinable()) {
        try {
            thread_.join();
        } catch (...) {
            // 析构与回收路径保持 noexcept
        }
    }
}

bool Thread::Joinable() const noexcept {
    return thread_.joinable();
}

bool Thread::IsCurrentThread() const noexcept {
    return thread_.joinable() && thread_.get_id() == std::this_thread::get_id();
}

}  // namespace axon::osal
