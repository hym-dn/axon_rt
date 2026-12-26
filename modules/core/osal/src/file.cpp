/**
 * @file file.cpp
 * @brief 实现跨平台文件 RAII 句柄 `File` 及基础文件系统辅助接口。
 */

#include <axon/osal/file.h>

#include <filesystem>
#include <limits>
#include <string>

#if defined(_WIN32)
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#else
#include <cerrno>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>
#endif

namespace axon::osal {

namespace {

#if defined(_WIN32)
/**
 * @brief 将 Win32 文件系统错误码映射为 `ErrorDomain::kOsal` 统一错误码。
 *
 * @param err `GetLastError()` 返回的 Win32 错误码。
 * @return 映射后的 `axon::core::ErrorCode`。
 */
axon::core::ErrorCode MapWin32FileError(DWORD err) noexcept {
    using axon::core::ErrorDomain;
    using axon::core::MakeError;
    using axon::core::StatusCode;

    switch (err) {
        case ERROR_FILE_NOT_FOUND:
        case ERROR_PATH_NOT_FOUND:
            return MakeError(ErrorDomain::kOsal, StatusCode::kNotFound);
        case ERROR_ACCESS_DENIED:
        case ERROR_SHARING_VIOLATION:
            return MakeError(ErrorDomain::kOsal, StatusCode::kPermissionDenied);
        case ERROR_FILE_EXISTS:
        case ERROR_ALREADY_EXISTS:
            return MakeError(ErrorDomain::kOsal, StatusCode::kAlreadyExists);
        case ERROR_INVALID_PARAMETER:
        case ERROR_INVALID_NAME:
            return MakeError(ErrorDomain::kOsal, StatusCode::kInvalidArgument);
        default:
            return MakeError(ErrorDomain::kOsal, StatusCode::kInternalError);
    }
}
#else
/**
 * @brief 将 POSIX `errno` 文件错误码映射为 `ErrorDomain::kOsal` 统一错误码。
 *
 * @param err 系统调用失败时的 POSIX `errno` 值。
 * @return 映射后的 `axon::core::ErrorCode`。
 */
axon::core::ErrorCode MapPosixFileError(int err) noexcept {
    using axon::core::ErrorDomain;
    using axon::core::MakeError;
    using axon::core::StatusCode;

    switch (err) {
        case ENOENT:
            return MakeError(ErrorDomain::kOsal, StatusCode::kNotFound);
        case EACCES:
        case EPERM:
            return MakeError(ErrorDomain::kOsal, StatusCode::kPermissionDenied);
        case EEXIST:
            return MakeError(ErrorDomain::kOsal, StatusCode::kAlreadyExists);
        case EINVAL:
            return MakeError(ErrorDomain::kOsal, StatusCode::kInvalidArgument);
        default:
            return MakeError(ErrorDomain::kOsal, StatusCode::kInternalError);
    }
}
#endif

}  // namespace

File::File(File&& other) noexcept : handle_(other.handle_) {
    other.handle_ = -1;
}

File& File::operator=(File&& other) noexcept {
    if (this != &other) {
        Close();
        handle_ = other.handle_;
        other.handle_ = -1;
    }
    return *this;
}

File::~File() noexcept {
    Close();
}

axon::core::Result<File> File::Open(std::string_view path, FileOpenMode mode) noexcept {
    using axon::core::ErrorDomain;
    using axon::core::MakeError;
    using axon::core::Result;
    using axon::core::StatusCode;

    if (path.empty()) {
        return Result<File>::Err(MakeError(ErrorDomain::kOsal, StatusCode::kInvalidArgument));
    }

    std::string path_str;
    try {
        path_str.assign(path.data(), path.size());
    } catch (...) {
        return Result<File>::Err(MakeError(ErrorDomain::kOsal, StatusCode::kInternalError));
    }

#if defined(_WIN32)
    DWORD access = 0U;
    DWORD creation = 0U;
    switch (mode) {
        case FileOpenMode::kReadOnly:
            access = GENERIC_READ;
            creation = OPEN_EXISTING;
            break;
        case FileOpenMode::kWriteTruncate:
            access = GENERIC_WRITE;
            creation = CREATE_ALWAYS;
            break;
        case FileOpenMode::kWriteAppend:
            access = FILE_APPEND_DATA | SYNCHRONIZE;
            creation = OPEN_ALWAYS;
            break;
        case FileOpenMode::kReadWrite:
            access = GENERIC_READ | GENERIC_WRITE;
            creation = OPEN_ALWAYS;
            break;
        default:
            return Result<File>::Err(MakeError(ErrorDomain::kOsal, StatusCode::kInvalidArgument));
    }

    const HANDLE h = CreateFileA(path_str.c_str(), access, FILE_SHARE_READ | FILE_SHARE_WRITE,
                                 nullptr, creation, FILE_ATTRIBUTE_NORMAL, nullptr);
    if (h == INVALID_HANDLE_VALUE) {
        return Result<File>::Err(MapWin32FileError(GetLastError()));
    }
    return Result<File>::Ok(File(reinterpret_cast<std::intptr_t>(h)));
#else
    int flags = 0;
    switch (mode) {
        case FileOpenMode::kReadOnly:
            flags = O_RDONLY;
            break;
        case FileOpenMode::kWriteTruncate:
            flags = O_WRONLY | O_CREAT | O_TRUNC;
            break;
        case FileOpenMode::kWriteAppend:
            flags = O_WRONLY | O_CREAT | O_APPEND;
            break;
        case FileOpenMode::kReadWrite:
            flags = O_RDWR | O_CREAT;
            break;
        default:
            return Result<File>::Err(MakeError(ErrorDomain::kOsal, StatusCode::kInvalidArgument));
    }

    const int fd = ::open(path_str.c_str(), flags, static_cast<mode_t>(0644));
    if (fd < 0) {
        return Result<File>::Err(MapPosixFileError(errno));
    }
    return Result<File>::Ok(File(static_cast<std::intptr_t>(fd)));
#endif
}

axon::core::Result<std::size_t> File::Read(axon::core::ByteSpan dst) noexcept {
    using axon::core::ErrorDomain;
    using axon::core::MakeError;
    using axon::core::Result;
    using axon::core::StatusCode;

    if (!IsOpen()) {
        return Result<std::size_t>::Err(MakeError(ErrorDomain::kOsal, StatusCode::kUnavailable));
    }
    if (dst.Empty()) {
        return Result<std::size_t>::Ok(0U);
    }
    if (dst.Data() == nullptr) {
        return Result<std::size_t>::Err(
            MakeError(ErrorDomain::kOsal, StatusCode::kInvalidArgument));
    }

#if defined(_WIN32)
    const DWORD to_read = (dst.Size() > static_cast<std::size_t>(std::numeric_limits<DWORD>::max()))
                              ? std::numeric_limits<DWORD>::max()
                              : static_cast<DWORD>(dst.Size());
    DWORD bytes_read = 0U;
    // handle_ 来自 Open() 返回的有效 Windows HANDLE
    if (ReadFile(reinterpret_cast<HANDLE>(handle_), dst.Data(), to_read, &bytes_read, nullptr) ==
        FALSE) {
        return Result<std::size_t>::Err(MapWin32FileError(GetLastError()));
    }
    return Result<std::size_t>::Ok(static_cast<std::size_t>(bytes_read));
#else
    for (;;) {
        const ssize_t n = ::read(static_cast<int>(handle_), dst.Data(), dst.Size());
        if (n >= 0) {
            return Result<std::size_t>::Ok(static_cast<std::size_t>(n));
        }
        if (errno == EINTR) {
            continue;
        }
        return Result<std::size_t>::Err(MapPosixFileError(errno));
    }
#endif
}

axon::core::Result<std::size_t> File::Write(axon::core::ConstByteSpan src) noexcept {
    using axon::core::ErrorDomain;
    using axon::core::MakeError;
    using axon::core::Result;
    using axon::core::StatusCode;

    if (!IsOpen()) {
        return Result<std::size_t>::Err(MakeError(ErrorDomain::kOsal, StatusCode::kUnavailable));
    }
    if (src.Empty()) {
        return Result<std::size_t>::Ok(0U);
    }
    if (src.Data() == nullptr) {
        return Result<std::size_t>::Err(
            MakeError(ErrorDomain::kOsal, StatusCode::kInvalidArgument));
    }

#if defined(_WIN32)
    const DWORD to_write =
        (src.Size() > static_cast<std::size_t>(std::numeric_limits<DWORD>::max()))
            ? std::numeric_limits<DWORD>::max()
            : static_cast<DWORD>(src.Size());
    DWORD bytes_written = 0U;
    if (WriteFile(reinterpret_cast<HANDLE>(handle_), src.Data(), to_write, &bytes_written,
                  nullptr) == FALSE) {
        return Result<std::size_t>::Err(MapWin32FileError(GetLastError()));
    }
    return Result<std::size_t>::Ok(static_cast<std::size_t>(bytes_written));
#else
    for (;;) {
        const ssize_t n = ::write(static_cast<int>(handle_), src.Data(), src.Size());
        if (n >= 0) {
            return Result<std::size_t>::Ok(static_cast<std::size_t>(n));
        }
        if (errno == EINTR) {
            continue;
        }
        return Result<std::size_t>::Err(MapPosixFileError(errno));
    }
#endif
}

axon::core::Result<void> File::WriteAll(axon::core::ConstByteSpan src) noexcept {
    std::size_t offset = 0U;
    while (offset < src.Size()) {
        auto res = Write(src.Subspan(offset));
        if (!res.HasValue()) {
            return axon::core::Result<void>::Err(res.Error());
        }
        if (res.Value() == 0U) {
            return axon::core::Result<void>::Err(axon::core::MakeError(
                axon::core::ErrorDomain::kOsal, axon::core::StatusCode::kInternalError));
        }
        offset += res.Value();
    }
    return axon::core::Result<void>::Ok();
}

axon::core::Result<std::uint64_t> File::Seek(std::int64_t offset, SeekOrigin origin) noexcept {
    using axon::core::ErrorDomain;
    using axon::core::MakeError;
    using axon::core::Result;
    using axon::core::StatusCode;

    if (!IsOpen()) {
        return Result<std::uint64_t>::Err(MakeError(ErrorDomain::kOsal, StatusCode::kUnavailable));
    }

#if defined(_WIN32)
    DWORD move_method = FILE_BEGIN;
    switch (origin) {
        case SeekOrigin::kBegin:
            move_method = FILE_BEGIN;
            break;
        case SeekOrigin::kCurrent:
            move_method = FILE_CURRENT;
            break;
        case SeekOrigin::kEnd:
            move_method = FILE_END;
            break;
        default:
            return Result<std::uint64_t>::Err(
                MakeError(ErrorDomain::kOsal, StatusCode::kInvalidArgument));
    }
    LARGE_INTEGER dist{};
    dist.QuadPart = offset;
    LARGE_INTEGER new_pos{};
    if (SetFilePointerEx(reinterpret_cast<HANDLE>(handle_), dist, &new_pos, move_method) == FALSE) {
        return Result<std::uint64_t>::Err(MapWin32FileError(GetLastError()));
    }
    return Result<std::uint64_t>::Ok(static_cast<std::uint64_t>(new_pos.QuadPart));
#else
    int whence = SEEK_SET;
    switch (origin) {
        case SeekOrigin::kBegin:
            whence = SEEK_SET;
            break;
        case SeekOrigin::kCurrent:
            whence = SEEK_CUR;
            break;
        case SeekOrigin::kEnd:
            whence = SEEK_END;
            break;
        default:
            return Result<std::uint64_t>::Err(
                MakeError(ErrorDomain::kOsal, StatusCode::kInvalidArgument));
    }
    const off_t pos = ::lseek(static_cast<int>(handle_), static_cast<off_t>(offset), whence);
    if (pos < 0) {
        return Result<std::uint64_t>::Err(MapPosixFileError(errno));
    }
    return Result<std::uint64_t>::Ok(static_cast<std::uint64_t>(pos));
#endif
}

axon::core::Result<std::uint64_t> File::Size() const noexcept {
    using axon::core::ErrorDomain;
    using axon::core::MakeError;
    using axon::core::Result;
    using axon::core::StatusCode;

    if (!IsOpen()) {
        return Result<std::uint64_t>::Err(MakeError(ErrorDomain::kOsal, StatusCode::kUnavailable));
    }

#if defined(_WIN32)
    LARGE_INTEGER file_size{};
    if (GetFileSizeEx(reinterpret_cast<HANDLE>(handle_), &file_size) == FALSE) {
        return Result<std::uint64_t>::Err(MapWin32FileError(GetLastError()));
    }
    return Result<std::uint64_t>::Ok(static_cast<std::uint64_t>(file_size.QuadPart));
#else
    struct stat st {};
    if (::fstat(static_cast<int>(handle_), &st) != 0) {
        return Result<std::uint64_t>::Err(MapPosixFileError(errno));
    }
    return Result<std::uint64_t>::Ok(static_cast<std::uint64_t>(st.st_size));
#endif
}

axon::core::Result<void> File::Sync() noexcept {
    using axon::core::ErrorDomain;
    using axon::core::MakeError;
    using axon::core::Result;
    using axon::core::StatusCode;

    if (!IsOpen()) {
        return Result<void>::Err(MakeError(ErrorDomain::kOsal, StatusCode::kUnavailable));
    }

#if defined(_WIN32)
    if (FlushFileBuffers(reinterpret_cast<HANDLE>(handle_)) == FALSE) {
        return Result<void>::Err(MapWin32FileError(GetLastError()));
    }
    return Result<void>::Ok();
#else
    if (::fsync(static_cast<int>(handle_)) != 0) {
        return Result<void>::Err(MapPosixFileError(errno));
    }
    return Result<void>::Ok();
#endif
}

void File::Close() noexcept {
    if (handle_ == -1) {
        return;
    }
#if defined(_WIN32)
    (void)CloseHandle(reinterpret_cast<HANDLE>(handle_));
#else
    (void)::close(static_cast<int>(handle_));
#endif
    handle_ = -1;
}

bool FileExists(std::string_view path) noexcept {
    if (path.empty()) {
        return false;
    }
    try {
        std::error_code ec;
        return std::filesystem::exists(std::filesystem::path(path), ec) && !ec;
    } catch (...) {
        return false;
    }
}

axon::core::Result<void> RemoveFile(std::string_view path) noexcept {
    using axon::core::ErrorDomain;
    using axon::core::MakeError;
    using axon::core::Result;
    using axon::core::StatusCode;

    if (path.empty()) {
        return Result<void>::Err(MakeError(ErrorDomain::kOsal, StatusCode::kInvalidArgument));
    }
    try {
        std::error_code ec;
        (void)std::filesystem::remove(std::filesystem::path(path), ec);
        if (ec) {
            return Result<void>::Err(MakeError(ErrorDomain::kOsal, StatusCode::kInternalError));
        }
        return Result<void>::Ok();
    } catch (...) {
        return Result<void>::Err(MakeError(ErrorDomain::kOsal, StatusCode::kInternalError));
    }
}

axon::core::Result<void> CreateDirectories(std::string_view path) noexcept {
    using axon::core::ErrorDomain;
    using axon::core::MakeError;
    using axon::core::Result;
    using axon::core::StatusCode;

    if (path.empty()) {
        return Result<void>::Err(MakeError(ErrorDomain::kOsal, StatusCode::kInvalidArgument));
    }
    try {
        std::error_code ec;
        (void)std::filesystem::create_directories(std::filesystem::path(path), ec);
        if (ec) {
            return Result<void>::Err(MakeError(ErrorDomain::kOsal, StatusCode::kInternalError));
        }
        return Result<void>::Ok();
    } catch (...) {
        return Result<void>::Err(MakeError(ErrorDomain::kOsal, StatusCode::kInternalError));
    }
}

}  // namespace axon::osal
