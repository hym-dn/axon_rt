/**
 * @file buffer.h
 * @brief 定义零堆分配字节流抽象接口 `IByteWriter`/`IByteReader` 及其内存/测算实现。
 */

#pragma once

#include <axon/core/error_code.h>
#include <axon/core/non_copyable.h>
#include <axon/core/result.h>
#include <axon/core/span.h>

#include <cstddef>
#include <cstdint>

namespace axon::serde {

/**
 * @brief 字节流游标定位基准。
 */
enum class SeekOrigin : std::uint8_t {
    kBegin = 0,    ///< 相对于起始位置 0
    kCurrent = 1,  ///< 相对于当前游标位置
    kEnd = 2,      ///< 相对于有效内容末尾（写入器为最高写入水位，读取器为总长度）
};

/**
 * @brief 字节流写入抽象接口（可供上层共享内存消息对象直接实现以消除中间拷贝）。
 */
class IByteWriter {
public:
    /// @brief 虚析构函数。
    virtual ~IByteWriter() noexcept = default;

    /**
     * @brief 向当前游标位置写入连续字节序列并推进游标。
     *
     * @param data 待写入的只读字节视图。
     * @return 成功返回 `Result<void>::Ok()`；容量不足返回 `kBufferTooSmall`。
     */
    [[nodiscard]] virtual axon::core::Result<void> Write(axon::core::ConstByteSpan data) noexcept = 0;

    /**
     * @brief 获取当前写入游标位置（字节偏移）。
     *
     * @return 当前游标偏移量。
     */
    [[nodiscard]] virtual std::size_t Position() const noexcept = 0;

    /**
     * @brief 移动写入游标（常用于回退至预留位置回填长度前缀）。
     *
     * @param offset 相对基准的有符号偏移字节数。
     * @param origin 定位基准。
     * @return 成功返回定位后的新游标位置；越界返回 `kInvalidArgument` 或 `kBufferTooSmall`。
     */
    [[nodiscard]] virtual axon::core::Result<std::size_t> Seek(
        std::int64_t offset, SeekOrigin origin) noexcept = 0;

    /**
     * @brief 获取自当前游标起到缓冲区末尾的剩余可写字节数。
     *
     * @return 剩余可写字节数。
     */
    [[nodiscard]] virtual std::size_t Remaining() const noexcept = 0;

    /**
     * @brief 获取历史上到达的最高写入水位（总有效字节长度）。
     *
     * @return 已写入的总有效字节数。
     */
    [[nodiscard]] virtual std::size_t WrittenSize() const noexcept = 0;
};

/**
 * @brief 字节流读取抽象接口。
 */
class IByteReader {
public:
    /// @brief 虚析构函数。
    virtual ~IByteReader() noexcept = default;

    /**
     * @brief 从当前游标位置读取指定长度字节到目标缓冲区并推进游标。
     *
     * @param dst 目标可写字节视图。
     * @return 成功返回 `Result<void>::Ok()`；剩余数据不足返回 `kBufferTooSmall`。
     */
    [[nodiscard]] virtual axon::core::Result<void> Read(axon::core::ByteSpan dst) noexcept = 0;

    /**
     * @brief 跳过指定字节数并推进游标。
     *
     * @param count 待跳过的字节数。
     * @return 成功返回 `Result<void>::Ok()`；剩余数据不足返回 `kBufferTooSmall`。
     */
    [[nodiscard]] virtual axon::core::Result<void> Skip(std::size_t count) noexcept = 0;

    /**
     * @brief 获取当前读取游标位置（字节偏移）。
     *
     * @return 当前游标偏移量。
     */
    [[nodiscard]] virtual std::size_t Position() const noexcept = 0;

    /**
     * @brief 移动读取游标。
     *
     * @param offset 相对基准的有符号偏移字节数。
     * @param origin 定位基准。
     * @return 成功返回定位后的新游标位置；越界返回 `kInvalidArgument` 或 `kBufferTooSmall`。
     */
    [[nodiscard]] virtual axon::core::Result<std::size_t> Seek(
        std::int64_t offset, SeekOrigin origin) noexcept = 0;

    /**
     * @brief 获取当前剩余可读字节数。
     *
     * @return 剩余可读字节数。
     */
    [[nodiscard]] virtual std::size_t Remaining() const noexcept = 0;
};

/**
 * @brief 基于外部固定内存视图的零堆分配字节写入器。
 *
 * @note 不拥有底层缓冲区所有权；支持 `Seek` 回填长度前缀且自动维护最高写入水位。
 */
class BufferWriter final : public IByteWriter, private axon::core::NonCopyable {
public:
    /**
     * @brief 绑定外部可写字节缓冲区构造写入器。
     *
     * @param buffer 外部可写字节视图。
     */
    explicit BufferWriter(axon::core::ByteSpan buffer) noexcept : buffer_(buffer) {}

    /**
     * @brief 默认移动构造函数，接管源写入器缓冲视图与游标状态。
     *
     * @param other 源写入器对象。
     */
    BufferWriter(BufferWriter&& other) noexcept = default;

    /**
     * @brief 默认移动赋值运算符，接管源写入器缓冲视图与游标状态。
     *
     * @param other 源写入器对象。
     * @return 当前写入器对象自身引用。
     */
    BufferWriter& operator=(BufferWriter&& other) noexcept = default;

    /// @copydoc IByteWriter::Write
    [[nodiscard]] axon::core::Result<void> Write(axon::core::ConstByteSpan data) noexcept override;

    /// @copydoc IByteWriter::Position
    [[nodiscard]] std::size_t Position() const noexcept override { return cursor_; }

    /// @copydoc IByteWriter::Seek
    [[nodiscard]] axon::core::Result<std::size_t> Seek(
        std::int64_t offset, SeekOrigin origin) noexcept override;

    /// @copydoc IByteWriter::Remaining
    [[nodiscard]] std::size_t Remaining() const noexcept override {
        return buffer_.Size() - cursor_;
    }

    /// @copydoc IByteWriter::WrittenSize
    [[nodiscard]] std::size_t WrittenSize() const noexcept override { return high_water_mark_; }

    /**
     * @brief 返回已写入有效字节的只读视图（`[0, WrittenSize())`）。
     *
     * @return 已写入字节视图。
     */
    [[nodiscard]] axon::core::ConstByteSpan WrittenSpan() const noexcept {
        return axon::core::ConstByteSpan(buffer_.Data(), high_water_mark_);
    }

    /// @brief 重置游标与最高写入水位为 0，便于复用缓冲区。
    void Reset() noexcept {
        cursor_ = 0U;
        high_water_mark_ = 0U;
    }

private:
    axon::core::ByteSpan buffer_{};
    std::size_t cursor_{0U};
    std::size_t high_water_mark_{0U};
};

/**
 * @brief 干跑测算写入器（不写入任何内存，仅统计两阶段序列化所需的精确字节数）。
 */
class SizingWriter final : public IByteWriter {
public:
    /// @brief 默认构造函数。
    SizingWriter() noexcept = default;

    /// @copydoc IByteWriter::Write
    [[nodiscard]] axon::core::Result<void> Write(axon::core::ConstByteSpan data) noexcept override;

    /// @copydoc IByteWriter::Position
    [[nodiscard]] std::size_t Position() const noexcept override { return cursor_; }

    /// @copydoc IByteWriter::Seek
    [[nodiscard]] axon::core::Result<std::size_t> Seek(
        std::int64_t offset, SeekOrigin origin) noexcept override;

    /// @copydoc IByteWriter::Remaining
    [[nodiscard]] std::size_t Remaining() const noexcept override;

    /// @copydoc IByteWriter::WrittenSize
    [[nodiscard]] std::size_t WrittenSize() const noexcept override { return high_water_mark_; }

    /**
     * @brief 获取测算出的总字节数（等价于 `WrittenSize()`）。
     *
     * @return 历史到达的最高写入水位（字节数）。
     */
    [[nodiscard]] std::size_t TotalSize() const noexcept { return high_water_mark_; }

    /// @brief 重置测算游标与水位为 0。
    void Reset() noexcept {
        cursor_ = 0U;
        high_water_mark_ = 0U;
    }

private:
    std::size_t cursor_{0U};
    std::size_t high_water_mark_{0U};
};

/**
 * @brief 基于外部只读内存视图的零堆分配字节读取器。
 */
class BufferReader final : public IByteReader {
public:
    /**
     * @brief 绑定外部只读字节缓冲区构造读取器。
     *
     * @param buffer 外部只读字节视图。
     */
    explicit BufferReader(axon::core::ConstByteSpan buffer) noexcept : buffer_(buffer) {}

    /// @copydoc IByteReader::Read
    [[nodiscard]] axon::core::Result<void> Read(axon::core::ByteSpan dst) noexcept override;

    /// @copydoc IByteReader::Skip
    [[nodiscard]] axon::core::Result<void> Skip(std::size_t count) noexcept override;

    /// @copydoc IByteReader::Position
    [[nodiscard]] std::size_t Position() const noexcept override { return cursor_; }

    /// @copydoc IByteReader::Seek
    [[nodiscard]] axon::core::Result<std::size_t> Seek(
        std::int64_t offset, SeekOrigin origin) noexcept override;

    /// @copydoc IByteReader::Remaining
    [[nodiscard]] std::size_t Remaining() const noexcept override {
        return buffer_.Size() - cursor_;
    }

    /**
     * @brief 零拷贝窥视当前游标起的指定长度子视图（不推进游标）。
     *
     * @param count 期望窥视的字节数。
     * @return 成功返回只读子视图；剩余数据不足返回 `kBufferTooSmall`。
     */
    [[nodiscard]] axon::core::Result<axon::core::ConstByteSpan> Peek(
        std::size_t count) const noexcept;

    /// @brief 重置读取游标至起始位置 0。
    void Reset() noexcept { cursor_ = 0U; }

private:
    axon::core::ConstByteSpan buffer_{};
    std::size_t cursor_{0U};
};

}  // namespace axon::serde
