/**
 * @file shared_memory.h
 * @brief 定义跨进程共享内存（POSIX shm_open/mmap 与 Win32 FileMapping）RAII 封装。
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
 * @brief 共享内存打开模式。
 */
enum class ShmOpenMode : std::uint8_t {
    kCreateOrOpen = 0,  ///< 若不存在则创建并设置容量，已存在则直接打开
    kOpenExisting = 1,  ///< 仅打开已存在的共享内存段，不存在时返回 `kNotFound`
};

/**
 * @brief 跨进程共享内存映射对象的独占 RAII 封装。
 *
 * @note 仅支持移动语义，析构时自动解除内存映射并关闭底层系统句柄。
 */
class SharedMemory : private axon::core::NonCopyable {
public:
    /// @brief 构造未映射的空对象。
    SharedMemory() noexcept = default;

    /**
     * @brief 移动构造函数，接管映射地址与系统句柄所有权。
     *
     * @param other 源共享内存对象，移动后置为空状态。
     */
    SharedMemory(SharedMemory&& other) noexcept;

    /**
     * @brief 移动赋值运算符，先释放当前映射再接管源对象。
     *
     * @param other 源共享内存对象。
     * @return 当前对象引用。
     */
    SharedMemory& operator=(SharedMemory&& other) noexcept;

    /// @brief 析构函数，自动解除内存映射并释放系统句柄。
    ~SharedMemory() noexcept;

    /**
     * @brief 打开或创建指定名称与大小的共享内存段并映射到当前进程地址空间。
     *
     * @param name 共享内存逻辑名称（不含路径分隔符，内部自动适配平台命名规则）。
     * @param size 期望映射字节数，必须大于 0。
     * @param mode 打开模式（创建/打开或仅打开已有）。
     * @return 成功返回已映射的 `SharedMemory` 实例；失败返回 `ErrorDomain::kOsal` 对应错误码。
     */
    [[nodiscard]] static axon::core::Result<SharedMemory> Open(std::string_view name,
                                                               std::size_t size,
                                                               ShmOpenMode mode) noexcept;

    /**
     * @brief 从系统中移除指定名称的共享内存对象（Windows 平台由句柄引用计数自动回收，返回成功）。
     *
     * @param name 共享内存逻辑名称。
     * @return 成功或对象已不存在返回 `Result<void>::Ok()`；入参非法或系统调用失败返回对应错误码。
     */
    [[nodiscard]] static axon::core::Result<void> Unlink(std::string_view name) noexcept;

    /**
     * @brief 显式解除映射并关闭底层句柄。
     */
    void Close() noexcept;

    /**
     * @brief 查询当前是否已成功映射。
     *
     * @return 已建立有效映射返回 `true`，否则返回 `false`。
     */
    [[nodiscard]] bool IsOpen() const noexcept { return address_ != nullptr && size_ > 0U; }

    /**
     * @brief 获取共享内存映射字节大小。
     *
     * @return 已映射区域的字节长度；未映射时返回 `0`。
     */
    [[nodiscard]] std::size_t Size() const noexcept { return size_; }

    /**
     * @brief 获取可写原始字节视图。
     *
     * @return 覆盖整个映射区域的可写 `ByteSpan`；未映射时返回空视图。
     */
    [[nodiscard]] axon::core::ByteSpan View() noexcept {
        return axon::core::ByteSpan(static_cast<std::uint8_t*>(address_), size_);
    }

    /**
     * @brief 获取只读原始字节视图。
     *
     * @return 覆盖整个映射区域的只读 `ConstByteSpan`；未映射时返回空视图。
     */
    [[nodiscard]] axon::core::ConstByteSpan View() const noexcept {
        return axon::core::ConstByteSpan(static_cast<const std::uint8_t*>(address_), size_);
    }

private:
    SharedMemory(void* address, std::size_t size, std::intptr_t handle) noexcept;

    void* address_{nullptr};
    std::size_t size_{0U};
    std::intptr_t handle_{-1};
};

}  // namespace axon::osal
