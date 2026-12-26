/**
 * @file process.cpp
 * @brief 实现跨平台进程/线程标识查询与优雅停机信号等待机制。
 */

#include <axon/osal/process.h>

#include <atomic>
#include <csignal>
#include <cstdint>

#if defined(_WIN32)
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#include <windows.h>
#else
#include <cerrno>
#include <fcntl.h>
#include <mutex>
#include <poll.h>
#include <pthread.h>
#include <signal.h>
#include <unistd.h>
#if defined(__linux__) && !defined(__ANDROID__)
#include <sys/syscall.h>
#endif
#endif

namespace axon::osal {

namespace {

/**
 * @brief 构造 `ErrorDomain::kOsal` 域的统一错误码对象。
 *
 * @param code OSAL 状态码枚举值。
 * @return 对应的 `axon::core::ErrorCode` 实例。
 */
[[nodiscard]] constexpr axon::core::ErrorCode MakeOsalError(axon::core::StatusCode code) noexcept {
    return axon::core::MakeError(axon::core::ErrorDomain::kOsal, code);
}

std::atomic<bool> g_shutdown_requested{false};

#if defined(_WIN32)

// Windows 后端：手动重置 Event，与原子标志协同实现电平触发多等待者零 CPU 唤醒。
std::atomic<void*> g_shutdown_event{nullptr};
std::atomic<bool> g_console_handler_installed{false};

/**
 * @brief 懒初始化并获取进程级手动重置停机事件句柄（线程安全）。
 *
 * @return 有效的 Win32 `HANDLE`；创建内核事件失败时返回 `nullptr`。
 */
[[nodiscard]] HANDLE EnsureShutdownEvent() noexcept {
    void* existing = g_shutdown_event.load(std::memory_order_acquire);
    if (existing != nullptr) {
        return static_cast<HANDLE>(existing);
    }

    HANDLE created = CreateEventW(nullptr, TRUE, FALSE, nullptr);
    if (created == nullptr) {
        return nullptr;
    }

    void* expected = nullptr;
    if (!g_shutdown_event.compare_exchange_strong(expected, static_cast<void*>(created),
                                                  std::memory_order_acq_rel,
                                                  std::memory_order_acquire)) {
        (void)CloseHandle(created);
        created = static_cast<HANDLE>(expected);
    }

    if (g_shutdown_requested.load(std::memory_order_acquire)) {
        (void)SetEvent(created);
    }
    return created;
}

/**
 * @brief 若停机事件句柄已初始化，则将其置为有信号状态以唤醒所有等待者。
 */
void SignalShutdownEvent() noexcept {
    void* ev = g_shutdown_event.load(std::memory_order_acquire);
    if (ev != nullptr) {
        (void)SetEvent(static_cast<HANDLE>(ev));
    }
}

/**
 * @brief Windows CRT 停机信号回调，置位停机标志并触发停机事件。
 *
 * @param signum 收到的 POSIX/CRT 信号编号（如 `SIGINT`、`SIGTERM`）。
 */
void OnShutdownSignal(int signum) noexcept {
    // Windows CRT 触发信号后会复位为 SIG_DFL，重新挂载防连续信号直接强杀进程
    (void)std::signal(signum, OnShutdownSignal);
    g_shutdown_requested.store(true, std::memory_order_release);
    SignalShutdownEvent();
}

/**
 * @brief Windows 控制台控制事件回调，拦截中断/关闭类事件并转为优雅停机请求。
 *
 * @param ctrl_type Win32 控制台控制事件类型编码。
 * @return 已拦截并转为优雅停机返回 `TRUE`，其他事件返回 `FALSE` 交由默认处理。
 */
BOOL WINAPI OnConsoleCtrlEvent(DWORD ctrl_type) noexcept {
    switch (ctrl_type) {
        case CTRL_C_EVENT:
        case CTRL_BREAK_EVENT:
        case CTRL_CLOSE_EVENT:
        case CTRL_SHUTDOWN_EVENT:
            g_shutdown_requested.store(true, std::memory_order_release);
            SignalShutdownEvent();
            return TRUE;
        default:
            return FALSE;
    }
}

#else

// POSIX / QNX 后端：async-signal-safe self-pipe，信号处理函数仅执行非阻塞 1 字节 write，绝不持锁。
std::mutex g_pipe_init_mutex{};
std::atomic<int> g_pipe_read_fd{-1};
std::atomic<int> g_pipe_write_fd{-1};

/**
 * @brief 为指定文件描述符设置 `O_NONBLOCK` 与 `FD_CLOEXEC` 标志。
 *
 * @param fd 待配置文件状态与执行时关闭标志的文件描述符。
 */
void SetNonBlockAndCloexec(int fd) noexcept {
    const int flags = ::fcntl(fd, F_GETFL, 0);
    if (flags >= 0) {
        (void)::fcntl(fd, F_SETFL, flags | O_NONBLOCK);
    }
    const int fd_flags = ::fcntl(fd, F_GETFD, 0);
    if (fd_flags >= 0) {
        (void)::fcntl(fd, F_SETFD, fd_flags | FD_CLOEXEC);
    }
}

/**
 * @brief 向自唤醒管道写端非阻塞写入单个唤醒字节（async-signal-safe）。
 *
 * @param wr_fd 停机自唤醒管道的写端文件描述符；小于 0 时直接返回。
 */
void WriteWakeByteNonBlocking(int wr_fd) noexcept {
    if (wr_fd < 0) {
        return;
    }
    const std::uint8_t byte = 1U;
    const ssize_t ignored = ::write(wr_fd, &byte, 1U);
    (void)ignored;
}

/**
 * @brief 懒初始化用于信号唤醒的 POSIX 自管道（线程安全）。
 *
 * @return 管道已就绪或创建成功返回 `true`，系统调用失败返回 `false`。
 */
[[nodiscard]] bool EnsureShutdownPipe() noexcept {
    if (g_pipe_read_fd.load(std::memory_order_acquire) >= 0 &&
        g_pipe_write_fd.load(std::memory_order_acquire) >= 0) {
        return true;
    }

    std::lock_guard<std::mutex> guard(g_pipe_init_mutex);
    if (g_pipe_read_fd.load(std::memory_order_acquire) >= 0 &&
        g_pipe_write_fd.load(std::memory_order_acquire) >= 0) {
        return true;
    }

    int fds[2] = {-1, -1};
    if (::pipe(fds) != 0) {
        return false;
    }
    SetNonBlockAndCloexec(fds[0]);
    SetNonBlockAndCloexec(fds[1]);
    g_pipe_read_fd.store(fds[0], std::memory_order_release);
    g_pipe_write_fd.store(fds[1], std::memory_order_release);

    if (g_shutdown_requested.load(std::memory_order_acquire)) {
        WriteWakeByteNonBlocking(fds[1]);
    }
    return true;
}

/**
 * @brief POSIX/QNX 停机信号回调，以 async-signal-safe 方式置位标志并唤醒等待者。
 *
 * @param signum 收到的信号编号（如 `SIGINT`、`SIGTERM`，当前实现不区分具体编号）。
 */
void OnShutdownSignal([[maybe_unused]] int signum) noexcept {
    g_shutdown_requested.store(true, std::memory_order_release);
    const int wr_fd = g_pipe_write_fd.load(std::memory_order_acquire);
    WriteWakeByteNonBlocking(wr_fd);
}

#endif

}  // namespace

std::uint64_t CurrentPid() noexcept {
#if defined(_WIN32)
    return static_cast<std::uint64_t>(GetCurrentProcessId());
#else
    return static_cast<std::uint64_t>(::getpid());
#endif
}

std::uint64_t CurrentTid() noexcept {
#if defined(_WIN32)
    return static_cast<std::uint64_t>(GetCurrentThreadId());
#elif defined(__linux__) && !defined(__ANDROID__)
    return static_cast<std::uint64_t>(::syscall(SYS_gettid));
#else
    return static_cast<std::uint64_t>(reinterpret_cast<std::uintptr_t>(pthread_self()));
#endif
}

void InstallShutdownSignalHandler() noexcept {
#if defined(_WIN32)
    (void)EnsureShutdownEvent();
    bool expected = false;
    if (g_console_handler_installed.compare_exchange_strong(expected, true,
                                                            std::memory_order_acq_rel,
                                                            std::memory_order_acquire)) {
        (void)SetConsoleCtrlHandler(OnConsoleCtrlEvent, TRUE);
    }
    (void)std::signal(SIGINT, OnShutdownSignal);
    (void)std::signal(SIGTERM, OnShutdownSignal);
#else
    (void)EnsureShutdownPipe();
    struct sigaction sa {};
    sa.sa_handler = OnShutdownSignal;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = 0;
    (void)::sigaction(SIGINT, &sa, nullptr);
    (void)::sigaction(SIGTERM, &sa, nullptr);
#endif
}

bool IsShutdownRequested() noexcept {
    return g_shutdown_requested.load(std::memory_order_acquire);
}

axon::core::Result<bool> WaitForShutdown(Milliseconds timeout) noexcept {
    if (g_shutdown_requested.load(std::memory_order_acquire)) {
        return axon::core::Result<bool>::Ok(true);
    }

#if defined(_WIN32)
    HANDLE ev = EnsureShutdownEvent();
    if (ev == nullptr) {
        return axon::core::Result<bool>::Err(MakeOsalError(axon::core::StatusCode::kInternalError));
    }
    if (g_shutdown_requested.load(std::memory_order_acquire)) {
        return axon::core::Result<bool>::Ok(true);
    }

    DWORD wait_ms = INFINITE;
    if (timeout.count() >= 0) {
        constexpr std::int64_t kMaxFiniteMs = static_cast<std::int64_t>(INFINITE - 1U);
        const std::int64_t clamped =
            timeout.count() > kMaxFiniteMs ? kMaxFiniteMs : timeout.count();
        wait_ms = static_cast<DWORD>(clamped);
    }

    const DWORD rc = WaitForSingleObject(ev, wait_ms);
    if (rc == WAIT_OBJECT_0) {
        return axon::core::Result<bool>::Ok(true);
    }
    if (rc == WAIT_TIMEOUT) {
        return axon::core::Result<bool>::Ok(g_shutdown_requested.load(std::memory_order_acquire));
    }
    return axon::core::Result<bool>::Err(MakeOsalError(axon::core::StatusCode::kInternalError));
#else
    if (!EnsureShutdownPipe()) {
        return axon::core::Result<bool>::Err(MakeOsalError(axon::core::StatusCode::kInternalError));
    }
    if (g_shutdown_requested.load(std::memory_order_acquire)) {
        return axon::core::Result<bool>::Ok(true);
    }

    const int rd_fd = g_pipe_read_fd.load(std::memory_order_acquire);
    if (rd_fd < 0) {
        return axon::core::Result<bool>::Err(MakeOsalError(axon::core::StatusCode::kInternalError));
    }

    const bool infinite = timeout.count() < 0;
    const std::uint64_t deadline_ns =
        infinite ? 0U
                 : (MonotonicNowNs() + static_cast<std::uint64_t>(timeout.count()) * 1'000'000ULL);

    for (;;) {
        if (g_shutdown_requested.load(std::memory_order_acquire)) {
            return axon::core::Result<bool>::Ok(true);
        }

        int poll_timeout_ms = -1;
        if (!infinite) {
            const std::uint64_t now_ns = MonotonicNowNs();
            if (now_ns >= deadline_ns) {
                return axon::core::Result<bool>::Ok(
                    g_shutdown_requested.load(std::memory_order_acquire));
            }
            const std::uint64_t remain_ms = (deadline_ns - now_ns + 999'999ULL) / 1'000'000ULL;
            constexpr std::uint64_t kMaxPollMs = 2'147'483'647ULL;
            poll_timeout_ms = static_cast<int>(remain_ms > kMaxPollMs ? kMaxPollMs : remain_ms);
        }

        struct pollfd pfd {};
        pfd.fd = rd_fd;
        pfd.events = POLLIN;
        pfd.revents = 0;

        const int rc = ::poll(&pfd, 1U, poll_timeout_ms);
        if (rc > 0) {
            return axon::core::Result<bool>::Ok(true);
        }
        if (rc == 0) {
            return axon::core::Result<bool>::Ok(
                g_shutdown_requested.load(std::memory_order_acquire));
        }
        if (errno == EINTR) {
            continue;
        }
        return axon::core::Result<bool>::Err(MakeOsalError(axon::core::StatusCode::kInternalError));
    }
#endif
}

void RequestShutdown() noexcept {
#if defined(_WIN32)
    HANDLE ev = EnsureShutdownEvent();
    g_shutdown_requested.store(true, std::memory_order_seq_cst);
    if (ev != nullptr) {
        (void)SetEvent(ev);
    }
#else
    (void)EnsureShutdownPipe();
    g_shutdown_requested.store(true, std::memory_order_seq_cst);
    WriteWakeByteNonBlocking(g_pipe_write_fd.load(std::memory_order_acquire));
#endif
}

void ResetShutdownRequest() noexcept {
    g_shutdown_requested.store(false, std::memory_order_seq_cst);
#if defined(_WIN32)
    void* ev = g_shutdown_event.load(std::memory_order_acquire);
    if (ev != nullptr) {
        (void)ResetEvent(static_cast<HANDLE>(ev));
        if (g_shutdown_requested.load(std::memory_order_seq_cst)) {
            (void)SetEvent(static_cast<HANDLE>(ev));
        }
    }
#else
    const int rd_fd = g_pipe_read_fd.load(std::memory_order_acquire);
    if (rd_fd >= 0) {
        std::uint8_t drain_buf[64]{};
        while (::read(rd_fd, drain_buf, sizeof(drain_buf)) > 0) {
        }
        if (g_shutdown_requested.load(std::memory_order_seq_cst)) {
            WriteWakeByteNonBlocking(g_pipe_write_fd.load(std::memory_order_acquire));
        }
    }
#endif
}

}  // namespace axon::osal
