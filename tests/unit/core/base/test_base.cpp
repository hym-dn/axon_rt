#include <axon/core/assert.h>
#include <axon/core/bits.h>
#include <axon/core/crc.h>
#include <axon/core/endian.h>
#include <axon/core/non_copyable.h>
#include <axon/core/result.h>
#include <axon/core/ring_buffer.h>
#include <axon/core/scope_guard.h>
#include <axon/core/span.h>
#include <axon/core/static_vector.h>
#include <axon/core/version.h>

#include <array>
#include <cstdint>
#include <iostream>
#include <string>
#include <type_traits>

namespace {

struct LifetimeTracker {
    static inline std::int32_t alive_count = 0;
    std::int32_t id{0};

    explicit LifetimeTracker(std::int32_t v) noexcept : id(v) { ++alive_count; }
    LifetimeTracker(const LifetimeTracker& other) noexcept : id(other.id) { ++alive_count; }
    LifetimeTracker(LifetimeTracker&& other) noexcept : id(other.id) {
        other.id = -1;
        ++alive_count;
    }
    ~LifetimeTracker() noexcept { --alive_count; }
};

void TestResult() {
    using axon::core::ErrorDomain;
    using axon::core::MakeError;
    using axon::core::Result;
    using axon::core::StatusCode;

    auto ok = Result<int>::Ok(42);
    AXON_ASSERT(ok.HasValue());
    AXON_ASSERT(static_cast<bool>(ok));
    AXON_ASSERT(ok.Value() == 42);
    AXON_ASSERT(ok.ValueOr(0) == 42);

    auto err = Result<int>::Err(MakeError(ErrorDomain::kComm, StatusCode::kTimeout));
    AXON_ASSERT(!err.HasValue());
    AXON_ASSERT(!static_cast<bool>(err));
    AXON_ASSERT(err.Error().domain == ErrorDomain::kComm);
    AXON_ASSERT(err.Error().code == StatusCode::kTimeout);
    AXON_ASSERT(err.ValueOr(-1) == -1);

    auto void_ok = Result<void>::Ok();
    AXON_ASSERT(void_ok.HasValue());

    auto void_err = Result<void>::Err(MakeError(ErrorDomain::kOsal, StatusCode::kPermissionDenied));
    AXON_ASSERT(!void_err.HasValue());
    AXON_ASSERT(void_err.Error().code == StatusCode::kPermissionDenied);

    // 校验 kUnauthorized 与 kPermissionDenied 正交分离
    static_assert(static_cast<std::uint16_t>(StatusCode::kUnauthorized) == 10U);
    const auto unauth_err = MakeError(ErrorDomain::kSoa, StatusCode::kUnauthorized);
    const auto denied_err = MakeError(ErrorDomain::kSoa, StatusCode::kPermissionDenied);
    AXON_ASSERT(!unauth_err.Ok());
    AXON_ASSERT(unauth_err != denied_err);
    AXON_ASSERT(unauth_err.domain == ErrorDomain::kSoa);
    AXON_ASSERT(unauth_err.code == StatusCode::kUnauthorized);
}

void TestSpanAndEndian() {
    using namespace axon::core;

    std::array<std::uint8_t, 8> buf{};
    ByteSpan writer(buf);
    AXON_ASSERT(writer.Size() == 8U);
    AXON_ASSERT(writer.SizeBytes() == 8U);
    AXON_ASSERT(!writer.Empty());

    AXON_ASSERT(WriteBigEndian16(writer.First(2U), 0x1234U).HasValue());
    AXON_ASSERT(buf[0] == 0x12U && buf[1] == 0x34U);

    auto r16 = ReadBigEndian16(ConstByteSpan(writer).First(2U));
    AXON_ASSERT(r16.HasValue() && r16.Value() == 0x1234U);

    AXON_ASSERT(WriteBigEndian32(writer.Subspan(2U, 4U), 0xDEADBEEFUL).HasValue());
    auto r32 = ReadBigEndian32(ConstByteSpan(writer).Subspan(2U, 4U));
    AXON_ASSERT(r32.HasValue() && r32.Value() == 0xDEADBEEFUL);

    AXON_ASSERT(WriteBigEndian64(writer, 0x0102030405060708ULL).HasValue());
    auto r64 = ReadBigEndian64(ConstByteSpan(writer));
    AXON_ASSERT(r64.HasValue() && r64.Value() == 0x0102030405060708ULL);

    // 缓冲区不足边界校验
    auto small_write = WriteBigEndian32(writer.First(2U), 1U);
    AXON_ASSERT(!small_write.HasValue() && small_write.Error().code == StatusCode::kBufferTooSmall);
    auto small_read = ReadBigEndian64(ConstByteSpan(writer).Last(4U));
    AXON_ASSERT(!small_read.HasValue() && small_read.Error().code == StatusCode::kBufferTooSmall);

    // 小端读写校验
    AXON_ASSERT(WriteLittleEndian16(writer.First(2U), 0x1234U).HasValue());
    AXON_ASSERT(buf[0] == 0x34U && buf[1] == 0x12U);
    auto lr16 = ReadLittleEndian16(ConstByteSpan(writer).First(2U));
    AXON_ASSERT(lr16.HasValue() && lr16.Value() == 0x1234U);

    AXON_ASSERT(WriteLittleEndian32(writer.Subspan(2U, 4U), 0xDEADBEEFUL).HasValue());
    AXON_ASSERT(buf[2] == 0xEFU && buf[3] == 0xBEU && buf[4] == 0xADU && buf[5] == 0xDEU);
    auto lr32 = ReadLittleEndian32(ConstByteSpan(writer).Subspan(2U, 4U));
    AXON_ASSERT(lr32.HasValue() && lr32.Value() == 0xDEADBEEFUL);

    AXON_ASSERT(WriteLittleEndian64(writer, 0x0102030405060708ULL).HasValue());
    AXON_ASSERT(buf[0] == 0x08U && buf[7] == 0x01U);
    auto lr64 = ReadLittleEndian64(ConstByteSpan(writer));
    AXON_ASSERT(lr64.HasValue() && lr64.Value() == 0x0102030405060708ULL);

    auto small_le_write = WriteLittleEndian32(writer.First(2U), 1U);
    AXON_ASSERT(!small_le_write.HasValue() &&
                small_le_write.Error().code == StatusCode::kBufferTooSmall);
    auto small_le_read = ReadLittleEndian64(ConstByteSpan(writer).Last(4U));
    AXON_ASSERT(!small_le_read.HasValue() &&
                small_le_read.Error().code == StatusCode::kBufferTooSmall);

    // CRC32 (IEEE 802.3) 与 CRC16-CCITT-FALSE 标准测试向量校验（"123456789"）
    const std::array<std::uint8_t, 9U> vec{'1', '2', '3', '4', '5', '6', '7', '8', '9'};
    const ConstByteSpan vec_span(vec.data(), vec.size());
    AXON_ASSERT(Crc32Ieee(vec_span) == 0xCBF43926UL);
    // 流式分块计算与整块一致
    const std::uint32_t part1 = Crc32IeeeUpdate(0U, vec_span.First(4U));
    const std::uint32_t part2 = Crc32IeeeUpdate(part1, vec_span.Subspan(4U));
    AXON_ASSERT(part2 == 0xCBF43926UL);
    AXON_ASSERT(Crc16Ccitt(vec_span) == 0x29B1U);
}

void TestScopeGuardAndTraits() {
    using namespace axon::core;

    struct MoveOnlySample : private NonCopyable {};
    struct PinnedSample : private NonMovable {};

    static_assert(!std::is_copy_constructible_v<MoveOnlySample>);
    static_assert(std::is_move_constructible_v<MoveOnlySample>);
    static_assert(!std::is_copy_constructible_v<PinnedSample>);
    static_assert(!std::is_move_constructible_v<PinnedSample>);

    std::int32_t counter = 0;
    {
        auto guard = MakeScopeGuard([&counter]() noexcept { ++counter; });
        AXON_ASSERT(guard.Active());
    }
    AXON_ASSERT(counter == 1);

    {
        auto guard = MakeScopeGuard([&counter]() noexcept { ++counter; });
        guard.Dismiss();
        AXON_ASSERT(!guard.Active());
    }
    AXON_ASSERT(counter == 1);
}

void TestStaticVector() {
    using namespace axon::core;

    LifetimeTracker::alive_count = 0;
    {
        StaticVector<LifetimeTracker, 3U> vec;
        AXON_ASSERT(vec.Empty());
        AXON_ASSERT(vec.EmplaceBack(10).HasValue());
        AXON_ASSERT(vec.EmplaceBack(20).HasValue());
        AXON_ASSERT(vec.EmplaceBack(30).HasValue());
        AXON_ASSERT(vec.Full());
        AXON_ASSERT(LifetimeTracker::alive_count == 3);

        auto overflow = vec.EmplaceBack(40);
        AXON_ASSERT(!overflow.HasValue() && overflow.Error().code == StatusCode::kBufferTooSmall);

        AXON_ASSERT(vec[0].id == 10 && vec[2].id == 30);
        AXON_ASSERT(vec.PopBack().HasValue());
        AXON_ASSERT(vec.Size() == 2U);
        AXON_ASSERT(LifetimeTracker::alive_count == 2);
    }
    AXON_ASSERT(LifetimeTracker::alive_count == 0);
}

void TestRingBuffer() {
    using namespace axon::core;

    LifetimeTracker::alive_count = 0;
    {
        RingBuffer<LifetimeTracker, 3U> rb;
        AXON_ASSERT(rb.Empty());
        AXON_ASSERT(!rb.Pop().HasValue());

        AXON_ASSERT(rb.Emplace(1).HasValue());
        AXON_ASSERT(rb.Emplace(2).HasValue());
        AXON_ASSERT(rb.Emplace(3).HasValue());
        AXON_ASSERT(rb.Full());
        AXON_ASSERT(!rb.Emplace(4).HasValue());

        auto p1 = rb.Pop();
        AXON_ASSERT(p1.HasValue() && p1.Value().id == 1);
        AXON_ASSERT(rb.Emplace(4).HasValue());  // 回绕写入

        auto p2 = rb.Pop();
        auto p3 = rb.Pop();
        auto p4 = rb.Pop();
        AXON_ASSERT(p2.HasValue() && p2.Value().id == 2);
        AXON_ASSERT(p3.HasValue() && p3.Value().id == 3);
        AXON_ASSERT(p4.HasValue() && p4.Value().id == 4);
        AXON_ASSERT(rb.Empty());
    }
    AXON_ASSERT(LifetimeTracker::alive_count == 0);
}

void TestBitsAndAlignment() {
    using namespace axon::core;

    static_assert(!IsPowerOfTwo(0U));
    static_assert(IsPowerOfTwo(1U));
    static_assert(IsPowerOfTwo(2U));
    static_assert(!IsPowerOfTwo(3U));
    static_assert(IsPowerOfTwo(64U));
    static_assert(AlignUp(0U, kCacheLineSize) == 0U);
    static_assert(AlignUp(1U, kCacheLineSize) == 64U);
    static_assert(AlignUp(64U, kCacheLineSize) == 64U);
    static_assert(AlignUp(65U, kCacheLineSize) == 128U);
    static_assert(IsAligned(128U, kCacheLineSize));
    static_assert(!IsAligned(127U, kCacheLineSize));

    auto ok = CheckedAlignUp(65U, kCacheLineSize);
    AXON_ASSERT(ok.HasValue() && ok.Value() == 128U);

    auto bad_align = CheckedAlignUp(65U, 48U);
    AXON_ASSERT(!bad_align.HasValue());
    AXON_ASSERT(bad_align.Error().code == StatusCode::kInvalidArgument);

    auto overflow = CheckedAlignUp((std::numeric_limits<std::size_t>::max)(), kCacheLineSize);
    AXON_ASSERT(!overflow.HasValue());
    AXON_ASSERT(overflow.Error().code == StatusCode::kInvalidArgument);
}

}  // namespace

int main() {
    TestResult();
    TestSpanAndEndian();
    TestScopeGuardAndTraits();
    TestStaticVector();
    TestRingBuffer();
    TestBitsAndAlignment();
    std::cout << "AxonRT " << axon::core::kVersionString << " base tests passed.\n";
    return 0;
}
