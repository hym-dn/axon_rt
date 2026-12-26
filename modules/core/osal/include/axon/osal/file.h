/**
 * @file file.h
 * @brief 定义跨平台无异常 RAII 文件句柄与常用文件系统操作工具。
 */

#pragma once

#include <axon/core/error_code.h>
#include <axon/core/non_copyable.h>
#include <axon/core/result.h>
#include <axon/core/span.h>

#include <cstddef>
#include <cstdint>
#include <string_view>

namespace axon::osal {

/**
 * @brief 文件打开模式枚举。
 */
enum class FileOpenMode : std::uint8_t {
    kReadOnly = 0,       ///< 只读打开（文件不存在时返回 `kNotFound`）
    kWriteTruncate = 1,  ///< 只写打开（不存在则创建，已存在则截断为 0）
    kWriteAppend = 2,    ///< 追加写打开（不存在则创建，写入始终追加到文件尾）
    kReadWrite = 3,      ///< 读写打开（不存在则创建，不截断原有内容）
};

/**
 * @brief 文件定位基准位置枚举。
 */
enum class SeekOrigin : std::uint8_t {
    kBegin = 0,    ///< 相对文件起始位置
    kCurrent = 1,  ///< 相对当前读写偏移
    kEnd = 2,      ///< 相对文件末尾位置
};

/**
 * @brief 跨平台文件句柄的独占 RAII 封装，支持断电安全刷盘（`Sync`）。
 *
 * @note 仅支持移动语义，析构时自动关闭底层系统句柄。
 */
class File : private axon::core::NonCopyable {
public:
    /// @brief 构造未打开的空文件对象。
    File() noexcept = default;

    /**
     * @brief 移动构造函数，接管底层文件句柄所有权。
     *
     * @param other 源文件对象，移动后置为关闭状态。
     */
    File(File&& other) noexcept;

    /**
     * @brief 移动赋值运算符，先关闭当前句柄再接管源对象。
     *
     * @param other 源文件对象。
     * @return 当前对象引用。
     */
    File& operator=(File&& other) noexcept;

    /// @brief 析构函数，自动关闭文件句柄。
    ~File() noexcept;

    /**
     * @brief 按指定模式打开文件。
     *
     * @param path 目标文件路径，不能为空。
     * @param mode 文件打开模式。
     * @return 成功返回已打开的 `File` 实例；失败返回 `ErrorDomain::kOsal` 对应错误码。
     */
    [[nodiscard]] static axon::core::Result<File> Open(std::string_view path,
                                                       FileOpenMode mode) noexcept;

    /**
     * @brief 从当前文件偏移读取最多 `dst.Size()` 字节到目标缓冲区。
     *
     * @param dst 可写目标字节视图。
     * @return 成功返回实际读取字节数（到达 EOF 时返回 0）；失败返回对应错误码。
     */
    [[nodiscard]] axon::core::Result<std::size_t> Read(axon::core::ByteSpan dst) noexcept;

    /**
     * @brief 将源缓冲区数据写入文件（单次系统调用，可能部分写入）。
     *
     * @param src 待写入的只读字节视图。
     * @return 成功返回实际写入字节数；失败返回对应错误码。
     */
    [[nodiscard]] axon::core::Result<std::size_t> Write(axon::core::ConstByteSpan src) noexcept;

    /**
     * @brief 循环写入源缓冲区的全部字节，直到全部写完或发生错误。
     *
     * @param src 待写入的只读字节视图。
     * @return 全部写入成功返回 `Result<void>::Ok()`；失败返回对应错误码。
     */
    [[nodiscard]] axon::core::Result<void> WriteAll(axon::core::ConstByteSpan src) noexcept;

    /**
     * @brief 调整文件当前读写偏移量。
     *
     * @param offset 相对基准位置的字节偏移量。
     * @param origin 定位基准。
     * @return 成功返回新的绝对文件偏移量；失败返回对应错误码。
     */
    [[nodiscard]] axon::core::Result<std::uint64_t> Seek(std::int64_t offset,
                                                         SeekOrigin origin) noexcept;

    /**
     * @brief 查询文件当前总字节大小。
     *
     * @return 成功返回文件大小（字节）；失败返回对应错误码。
     */
    [[nodiscard]] axon::core::Result<std::uint64_t> Size() const noexcept;

    /**
     * @brief 将内核页缓存中的脏数据强制刷盘到持久化存储介质（`fsync` / `FlushFileBuffers`）。
     *
     * @return 成功返回 `Result<void>::Ok()`；失败返回对应错误码。
     * @note 用于日志、黑匣子数据采集与 OTA 状态落盘等断电敏感场景。
     */
    [[nodiscard]] axon::core::Result<void> Sync() noexcept;

    /// @brief 显式关闭底层文件句柄（幂等）。
    void Close() noexcept;

    /**
     * @brief 查询文件当前是否处于打开状态。
     *
     * @return 持有有效底层句柄返回 `true`，否则返回 `false`。
     */
    [[nodiscard]] bool IsOpen() const noexcept { return handle_ != -1; }

private:
    explicit File(std::intptr_t handle) noexcept : handle_(handle) {}

    std::intptr_t handle_{-1};
};

/**
 * @brief 判断指定路径的文件或目录是否存在。
 *
 * @param path 目标路径。
 * @return 存在返回 `true`，不存在或路径非法返回 `false`。
 */
[[nodiscard]] bool FileExists(std::string_view path) noexcept;

/**
 * @brief 删除指定路径的文件（文件不存在时视为成功）。
 *
 * @param path 待删除文件路径。
 * @return 成功或文件不存在返回 `Result<void>::Ok()`；失败返回对应错误码。
 */
[[nodiscard]] axon::core::Result<void> RemoveFile(std::string_view path) noexcept;

/**
 * @brief 递归创建多级目录（目录已存在时视为成功）。
 *
 * @param path 目标目录路径。
 * @return 成功返回 `Result<void>::Ok()`；失败返回对应错误码。
 */
[[nodiscard]] axon::core::Result<void> CreateDirectories(std::string_view path) noexcept;

}  // namespace axon::osal
