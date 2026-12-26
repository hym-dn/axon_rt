/**
 * @file shared_memory.cpp
 * @brief 实现跨进程共享内存 RAII 封装 `SharedMemory`（Win32 FileMapping / POSIX shm_open）。
 */

#include <axon/osal/shared_memory.h>

#include <array>
#include <cstdio>

#if defined(_WIN32)
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#include <windows.h>
#else
#include <cerrno>
#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>
#endif

namespace axon::osal {

namespace {

/**
 * @brief 校验共享内存逻辑名称是否合法（长度 1~63 且不含路径分隔符与空字符）。
 *
 * @param name 待校验的共享内存逻辑名称视图。
 * @return 名称合法返回 `true`，否则返回 `false`。
 */
bool IsValidShmName(std::string_view name) noexcept {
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
 * @brief 将逻辑共享内存名称格式化为带平台前缀的底层内核对象名。
 *
 * @param name 已通过合法性校验的共享内存逻辑名称。
 * @param out_buf 输出定长字符缓冲区，用于存放以 `'\0'` 结尾的平台对象名。
 * @return 格式化成功且未截断返回 `true`，否则返回 `false`。
 */
bool FormatPlatformShmName(std::string_view name, std::array<char, 96U>& out_buf) noexcept {
#if defined(_WIN32)
    const int written = std::snprintf(out_buf.data(), out_buf.size(), "Local\\axon_shm_%.*s",
                                      static_cast<int>(name.size()), name.data());
#else
    const int written = std::snprintf(out_buf.data(), out_buf.size(), "/axon_shm_%.*s",
                                      static_cast<int>(name.size()), name.data());
#endif
    return written > 0 && static_cast<std::size_t>(written) < out_buf.size();
}

}  // namespace

/**
 * @brief 私有构造函数，由 `Open()` 成功后以映射地址、大小及底层句柄构造实例。
 *
 * @param address 已映射到当前进程地址空间的共享内存起始地址。
 * @param size 共享内存映射区域的字节长度。
 * @param handle 底层平台对象句柄（Win32 `HANDLE` 或 POSIX 文件描述符）。
 */
SharedMemory::SharedMemory(void* address, std::size_t size, std::intptr_t handle) noexcept
    : address_(address), size_(size), handle_(handle) {}

SharedMemory::SharedMemory(SharedMemory&& other) noexcept
    : address_(other.address_), size_(other.size_), handle_(other.handle_) {
    other.address_ = nullptr;
    other.size_ = 0U;
    other.handle_ = -1;
}

SharedMemory& SharedMemory::operator=(SharedMemory&& other) noexcept {
    if (this != &other) {
        Close();
        address_ = other.address_;
        size_ = other.size_;
        handle_ = other.handle_;
        other.address_ = nullptr;
        other.size_ = 0U;
        other.handle_ = -1;
    }
    return *this;
}

SharedMemory::~SharedMemory() noexcept {
    Close();
}

axon::core::Result<SharedMemory> SharedMemory::Open(std::string_view name,
                                                    std::size_t size,
                                                    ShmOpenMode mode) noexcept {
    using axon::core::ErrorDomain;
    using axon::core::MakeError;
    using axon::core::Result;
    using axon::core::StatusCode;

    if (!IsValidShmName(name) || size == 0U) {
        return Result<SharedMemory>::Err(
            MakeError(ErrorDomain::kOsal, StatusCode::kInvalidArgument));
    }

    std::array<char, 96U> platform_name{};
    if (!FormatPlatformShmName(name, platform_name)) {
        return Result<SharedMemory>::Err(
            MakeError(ErrorDomain::kOsal, StatusCode::kInvalidArgument));
    }

#if defined(_WIN32)
    HANDLE mapping = nullptr;
    if (mode == ShmOpenMode::kCreateOrOpen) {
        const std::uint64_t size64 = static_cast<std::uint64_t>(size);
        const DWORD size_high = static_cast<DWORD>((size64 >> 32U) & 0xFFFFFFFFULL);
        const DWORD size_low = static_cast<DWORD>(size64 & 0xFFFFFFFFULL);
        mapping = CreateFileMappingA(INVALID_HANDLE_VALUE, nullptr, PAGE_READWRITE, size_high,
                                     size_low, platform_name.data());
    } else {
        mapping = OpenFileMappingA(FILE_MAP_ALL_ACCESS, FALSE, platform_name.data());
    }

    if (mapping == nullptr) {
        const DWORD err = GetLastError();
        if (err == ERROR_FILE_NOT_FOUND) {
            return Result<SharedMemory>::Err(MakeError(ErrorDomain::kOsal, StatusCode::kNotFound));
        }
        if (err == ERROR_ACCESS_DENIED) {
            return Result<SharedMemory>::Err(
                MakeError(ErrorDomain::kOsal, StatusCode::kPermissionDenied));
        }
        return Result<SharedMemory>::Err(MakeError(ErrorDomain::kOsal, StatusCode::kInternalError));
    }

    void* view = MapViewOfFile(mapping, FILE_MAP_ALL_ACCESS, 0U, 0U, size);
    if (view == nullptr) {
        (void)CloseHandle(mapping);
        return Result<SharedMemory>::Err(MakeError(ErrorDomain::kOsal, StatusCode::kInternalError));
    }

    return Result<SharedMemory>::Ok(
        SharedMemory(view, size, reinterpret_cast<std::intptr_t>(mapping)));
#else
    const int flags = (mode == ShmOpenMode::kCreateOrOpen) ? (O_CREAT | O_RDWR) : O_RDWR;
    const int fd = shm_open(platform_name.data(), flags, static_cast<mode_t>(0600));
    if (fd < 0) {
        if (errno == ENOENT) {
            return Result<SharedMemory>::Err(MakeError(ErrorDomain::kOsal, StatusCode::kNotFound));
        }
        if (errno == EACCES) {
            return Result<SharedMemory>::Err(
                MakeError(ErrorDomain::kOsal, StatusCode::kPermissionDenied));
        }
        return Result<SharedMemory>::Err(MakeError(ErrorDomain::kOsal, StatusCode::kInternalError));
    }

    if (mode == ShmOpenMode::kCreateOrOpen) {
        struct stat st {};
        if (fstat(fd, &st) != 0) {
            (void)close(fd);
            return Result<SharedMemory>::Err(
                MakeError(ErrorDomain::kOsal, StatusCode::kInternalError));
        }
        // QNX 上对已分配大小的 POSIX 共享内存重复 ftruncate 可能失败，仅在新建（size==0）时设置大小
        if (st.st_size == 0) {
            if (ftruncate(fd, static_cast<off_t>(size)) != 0) {
                (void)close(fd);
                return Result<SharedMemory>::Err(
                    MakeError(ErrorDomain::kOsal, StatusCode::kInternalError));
            }
        } else if (static_cast<std::size_t>(st.st_size) < size) {
            (void)close(fd);
            return Result<SharedMemory>::Err(
                MakeError(ErrorDomain::kOsal, StatusCode::kBufferTooSmall));
        }
    }

    void* view = mmap(nullptr, size, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    if (view == MAP_FAILED) {
        (void)close(fd);
        return Result<SharedMemory>::Err(MakeError(ErrorDomain::kOsal, StatusCode::kInternalError));
    }

    return Result<SharedMemory>::Ok(SharedMemory(view, size, static_cast<std::intptr_t>(fd)));
#endif
}

axon::core::Result<void> SharedMemory::Unlink(std::string_view name) noexcept {
    using axon::core::ErrorDomain;
    using axon::core::MakeError;
    using axon::core::Result;
    using axon::core::StatusCode;

    if (!IsValidShmName(name)) {
        return Result<void>::Err(MakeError(ErrorDomain::kOsal, StatusCode::kInvalidArgument));
    }

#if defined(_WIN32)
    // Windows 内核文件映射对象由句柄引用计数自动回收，无需显式 unlink
    return Result<void>::Ok();
#else
    std::array<char, 96U> platform_name{};
    if (!FormatPlatformShmName(name, platform_name)) {
        return Result<void>::Err(MakeError(ErrorDomain::kOsal, StatusCode::kInvalidArgument));
    }
    if (shm_unlink(platform_name.data()) != 0 && errno != ENOENT) {
        return Result<void>::Err(MakeError(ErrorDomain::kOsal, StatusCode::kInternalError));
    }
    return Result<void>::Ok();
#endif
}

void SharedMemory::Close() noexcept {
#if defined(_WIN32)
    if (address_ != nullptr) {
        (void)UnmapViewOfFile(address_);
        address_ = nullptr;
    }
    if (handle_ != -1 && handle_ != 0) {
        // handle_ 源自 Open() 中有效的 Windows HANDLE，经 intptr_t 无损往返转换
        (void)CloseHandle(reinterpret_cast<HANDLE>(handle_));
        handle_ = -1;
    }
#else
    if (address_ != nullptr && size_ > 0U) {
        (void)munmap(address_, size_);
        address_ = nullptr;
    }
    if (handle_ >= 0) {
        (void)close(static_cast<int>(handle_));
        handle_ = -1;
    }
#endif
    size_ = 0U;
}

}  // namespace axon::osal
