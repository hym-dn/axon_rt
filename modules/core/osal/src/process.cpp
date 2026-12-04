#include <axon/osal/process.h>

#include <atomic>
#include <csignal>

#if defined(_WIN32)
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#include <windows.h>
#else
#include <pthread.h>
#include <unistd.h>
#if defined(__linux__) && !defined(__ANDROID__)
#include <sys/syscall.h>
#endif
#endif

namespace axon::osal {

namespace {

std::atomic<bool> g_shutdown_requested{false};

void OnShutdownSignal(int /*signum*/) noexcept {
    g_shutdown_requested.store(true, std::memory_order_relaxed);
}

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
    (void)std::signal(SIGINT, OnShutdownSignal);
    (void)std::signal(SIGTERM, OnShutdownSignal);
}

bool IsShutdownRequested() noexcept {
    return g_shutdown_requested.load(std::memory_order_acquire);
}

void RequestShutdown() noexcept {
    g_shutdown_requested.store(true, std::memory_order_release);
}

void ResetShutdownRequest() noexcept {
    g_shutdown_requested.store(false, std::memory_order_release);
}

}  // namespace axon::osal
