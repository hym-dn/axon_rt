/**
 * @file buffer.cpp
 * @brief 实现序列化缓冲区读写游标 `BufferWriter`、`SizingWriter` 与 `BufferReader`。
 */

#include <axon/serde/buffer.h>

#include <cstring>
#include <limits>

namespace axon::serde {

namespace {

using axon::core::ErrorDomain;
using axon::core::MakeError;
using axon::core::Result;
using axon::core::StatusCode;

/**
 * @brief 根据基准位置与有符号偏移计算目标游标位置，并校验不发生下溢或越界。
 *
 * @param base 偏移计算的起始基准字节位置。
 * @param offset 相对基准的有符号字节偏移量（可为正、零或负）。
 * @param limit 允许到达的最大有效字节位置上限。
 * @return 合法时返回目标字节位置；超出上限返回 `kBufferTooSmall`，低于 0 返回 `kInvalidArgument`。
 */
[[nodiscard]] Result<std::size_t> ComputeSeekTarget(std::size_t base, std::int64_t offset,
                                                    std::size_t limit) noexcept {
    if (offset >= 0) {
        const std::uint64_t delta = static_cast<std::uint64_t>(offset);
        if (delta > static_cast<std::uint64_t>(limit) ||
            base > limit - static_cast<std::size_t>(delta)) {
            return Result<std::size_t>::Err(
                MakeError(ErrorDomain::kSerde, StatusCode::kBufferTooSmall));
        }
        return Result<std::size_t>::Ok(base + static_cast<std::size_t>(delta));
    }
    // 处理负偏移（兼容 INT64_MIN 避免有符号取反溢出）
    const std::uint64_t abs_delta = static_cast<std::uint64_t>(-(offset + 1)) + 1ULL;
    if (abs_delta > static_cast<std::uint64_t>(base)) {
        return Result<std::size_t>::Err(
            MakeError(ErrorDomain::kSerde, StatusCode::kInvalidArgument));
    }
    return Result<std::size_t>::Ok(base - static_cast<std::size_t>(abs_delta));
}

}  // namespace

Result<void> BufferWriter::Write(axon::core::ConstByteSpan data) noexcept {
    if (data.Empty()) {
        return Result<void>::Ok();
    }
    if (data.Data() == nullptr) {
        return Result<void>::Err(MakeError(ErrorDomain::kSerde, StatusCode::kInvalidArgument));
    }
    if (buffer_.Data() == nullptr || data.Size() > Remaining()) {
        return Result<void>::Err(MakeError(ErrorDomain::kSerde, StatusCode::kBufferTooSmall));
    }

    std::memcpy(buffer_.Data() + cursor_, data.Data(), data.Size());
    cursor_ += data.Size();
    if (cursor_ > high_water_mark_) {
        high_water_mark_ = cursor_;
    }
    return Result<void>::Ok();
}

Result<std::size_t> BufferWriter::Seek(std::int64_t offset, SeekOrigin origin) noexcept {
    std::size_t base = 0U;
    switch (origin) {
        case SeekOrigin::kBegin:
            base = 0U;
            break;
        case SeekOrigin::kCurrent:
            base = cursor_;
            break;
        case SeekOrigin::kEnd:
            base = high_water_mark_;
            break;
        default:
            return Result<std::size_t>::Err(
                MakeError(ErrorDomain::kSerde, StatusCode::kInvalidArgument));
    }

    auto target_res = ComputeSeekTarget(base, offset, buffer_.Size());
    if (!target_res.HasValue()) {
        return target_res;
    }

    cursor_ = target_res.Value();
    if (cursor_ > high_water_mark_) {
        high_water_mark_ = cursor_;
    }
    return Result<std::size_t>::Ok(cursor_);
}

Result<void> SizingWriter::Write(axon::core::ConstByteSpan data) noexcept {
    if (data.Size() > Remaining()) {
        return Result<void>::Err(MakeError(ErrorDomain::kSerde, StatusCode::kBufferTooSmall));
    }
    cursor_ += data.Size();
    if (cursor_ > high_water_mark_) {
        high_water_mark_ = cursor_;
    }
    return Result<void>::Ok();
}

Result<std::size_t> SizingWriter::Seek(std::int64_t offset, SeekOrigin origin) noexcept {
    std::size_t base = 0U;
    switch (origin) {
        case SeekOrigin::kBegin:
            base = 0U;
            break;
        case SeekOrigin::kCurrent:
            base = cursor_;
            break;
        case SeekOrigin::kEnd:
            base = high_water_mark_;
            break;
        default:
            return Result<std::size_t>::Err(
                MakeError(ErrorDomain::kSerde, StatusCode::kInvalidArgument));
    }

    auto target_res = ComputeSeekTarget(base, offset, std::numeric_limits<std::size_t>::max());
    if (!target_res.HasValue()) {
        return target_res;
    }

    cursor_ = target_res.Value();
    if (cursor_ > high_water_mark_) {
        high_water_mark_ = cursor_;
    }
    return Result<std::size_t>::Ok(cursor_);
}

std::size_t SizingWriter::Remaining() const noexcept {
    return std::numeric_limits<std::size_t>::max() - cursor_;
}

Result<void> BufferReader::Read(axon::core::ByteSpan dst) noexcept {
    if (dst.Empty()) {
        return Result<void>::Ok();
    }
    if (dst.Data() == nullptr) {
        return Result<void>::Err(MakeError(ErrorDomain::kSerde, StatusCode::kInvalidArgument));
    }
    if (buffer_.Data() == nullptr || dst.Size() > Remaining()) {
        return Result<void>::Err(MakeError(ErrorDomain::kSerde, StatusCode::kBufferTooSmall));
    }

    std::memcpy(dst.Data(), buffer_.Data() + cursor_, dst.Size());
    cursor_ += dst.Size();
    return Result<void>::Ok();
}

Result<void> BufferReader::Skip(std::size_t count) noexcept {
    if (count > Remaining()) {
        return Result<void>::Err(MakeError(ErrorDomain::kSerde, StatusCode::kBufferTooSmall));
    }
    cursor_ += count;
    return Result<void>::Ok();
}

Result<std::size_t> BufferReader::Seek(std::int64_t offset, SeekOrigin origin) noexcept {
    std::size_t base = 0U;
    switch (origin) {
        case SeekOrigin::kBegin:
            base = 0U;
            break;
        case SeekOrigin::kCurrent:
            base = cursor_;
            break;
        case SeekOrigin::kEnd:
            base = buffer_.Size();
            break;
        default:
            return Result<std::size_t>::Err(
                MakeError(ErrorDomain::kSerde, StatusCode::kInvalidArgument));
    }

    auto target_res = ComputeSeekTarget(base, offset, buffer_.Size());
    if (!target_res.HasValue()) {
        return target_res;
    }

    cursor_ = target_res.Value();
    return Result<std::size_t>::Ok(cursor_);
}

Result<axon::core::ConstByteSpan> BufferReader::Peek(std::size_t count) const noexcept {
    if (count == 0U) {
        return Result<axon::core::ConstByteSpan>::Ok(axon::core::ConstByteSpan{});
    }
    if (buffer_.Data() == nullptr || count > Remaining()) {
        return Result<axon::core::ConstByteSpan>::Err(
            MakeError(ErrorDomain::kSerde, StatusCode::kBufferTooSmall));
    }
    return Result<axon::core::ConstByteSpan>::Ok(
        axon::core::ConstByteSpan(buffer_.Data() + cursor_, count));
}

}  // namespace axon::serde
