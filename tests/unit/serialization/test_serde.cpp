#include <axon/core/assert.h>
#include <axon/core/static_vector.h>
#include <axon/serde/buffer.h>
#include <axon/serde/reflect.h>
#include <axon/serde/serializer.h>
#include <axon/serde/wire_format.h>

#include <array>
#include <cmath>
#include <cstdint>
#include <iostream>
#include <map>
#include <optional>
#include <string>
#include <vector>

// 非侵入式反射测试用外部结构体（需在全局命名空间特化 ReflectTraits）
struct ExternalPose {
    float x{0.0F};
    float y{0.0F};
    double heading{0.0};
};

AXON_SERDE_EXTERNAL_FIELDS(ExternalPose, &ExternalPose::x, &ExternalPose::y, &ExternalPose::heading)

namespace {

enum class GearState : std::uint8_t {
    kPark = 0,
    kReverse = 1,
    kNeutral = 2,
    kDrive = 3,
};

struct WheelSpeeds {
    std::uint16_t fl{0U};
    std::uint16_t fr{0U};
    std::uint16_t rl{0U};
    std::uint16_t rr{0U};

    AXON_SERDE_FIELDS(fl, fr, rl, rr)
};

// 用于测试前向兼容：比 WheelSpeeds 多一个尾部字段
struct WheelSpeedsV2 {
    std::uint16_t fl{0U};
    std::uint16_t fr{0U};
    std::uint16_t rl{0U};
    std::uint16_t rr{0U};
    std::uint32_t quality_flags{0U};

    AXON_SERDE_FIELDS(fl, fr, rl, rr, quality_flags)
};

struct ChassisFrame {
    std::uint32_t seq_id{0U};
    std::int16_t steering_deg{0};
    bool brake_pressed{false};
    GearState gear{GearState::kPark};
    ExternalPose pose{};
    WheelSpeeds wheels{};
    std::array<std::uint8_t, 4U> raw_tag{};
    axon::core::StaticVector<std::uint16_t, 8U> fault_codes{};
    std::vector<std::uint8_t> payload_bytes{};
    std::string ecu_name{};
    std::optional<std::int32_t> optional_temp{};
    std::map<std::uint16_t, std::string> labels{};

    AXON_SERDE_FIELDS(seq_id,
                      steering_deg,
                      brake_pressed,
                      gear,
                      pose,
                      wheels,
                      raw_tag,
                      fault_codes,
                      payload_bytes,
                      ecu_name,
                      optional_temp,
                      labels)
};

struct NestedV1 {
    std::uint32_t header{0U};
    WheelSpeeds wheels{};
    std::uint16_t tail_crc{0U};

    AXON_SERDE_FIELDS(header, wheels, tail_crc)
};

struct NestedV2 {
    std::uint32_t header{0U};
    WheelSpeedsV2 wheels{};
    std::uint16_t tail_crc{0U};

    AXON_SERDE_FIELDS(header, wheels, tail_crc)
};

void TestBufferPrimitives() {
    using namespace axon::serde;

    std::array<std::uint8_t, 16U> storage{};
    BufferWriter writer{axon::core::ByteSpan(storage)};

    const std::array<std::uint8_t, 4U> hdr{0x00U, 0x00U, 0x00U, 0x00U};
    const std::array<std::uint8_t, 6U> body{0x11U, 0x22U, 0x33U, 0x44U, 0x55U, 0x66U};
    AXON_ASSERT(writer.Write(axon::core::ConstByteSpan(hdr)).HasValue());
    AXON_ASSERT(writer.Write(axon::core::ConstByteSpan(body)).HasValue());
    AXON_ASSERT(writer.Position() == 10U);
    AXON_ASSERT(writer.WrittenSize() == 10U);

    // Seek 回退回填长度，验证 high_water_mark 不丢失
    auto pos_res = writer.Seek(0, SeekOrigin::kBegin);
    AXON_ASSERT(pos_res.HasValue() && pos_res.Value() == 0U);
    const std::array<std::uint8_t, 4U> patched{0x00U, 0x00U, 0x00U, 0x06U};
    AXON_ASSERT(writer.Write(axon::core::ConstByteSpan(patched)).HasValue());
    AXON_ASSERT(writer.Position() == 4U);
    AXON_ASSERT(writer.WrittenSize() == 10U);

    auto end_res = writer.Seek(0, SeekOrigin::kEnd);
    AXON_ASSERT(end_res.HasValue() && end_res.Value() == 10U);

    // 越界写入返回 kBufferTooSmall
    std::array<std::uint8_t, 8U> too_big{};
    auto ovf_res = writer.Write(axon::core::ConstByteSpan(too_big));
    AXON_ASSERT(!ovf_res.HasValue());
    AXON_ASSERT(ovf_res.Error().code == axon::core::StatusCode::kBufferTooSmall);

    // 负越界 Seek 返回 kInvalidArgument
    auto bad_seek = writer.Seek(-100, SeekOrigin::kCurrent);
    AXON_ASSERT(!bad_seek.HasValue());
    AXON_ASSERT(bad_seek.Error().code == axon::core::StatusCode::kInvalidArgument);

    // BufferReader 读取与 Peek
    BufferReader reader(writer.WrittenSpan());
    auto peek_res = reader.Peek(4U);
    AXON_ASSERT(peek_res.HasValue() && peek_res.Value().Size() == 4U);
    AXON_ASSERT(peek_res.Value()[3] == 0x06U);
    AXON_ASSERT(reader.Position() == 0U);

    AXON_ASSERT(reader.Skip(4U).HasValue());
    std::array<std::uint8_t, 6U> out_body{};
    AXON_ASSERT(reader.Read(axon::core::ByteSpan(out_body)).HasValue());
    AXON_ASSERT(out_body == body);
    AXON_ASSERT(reader.Remaining() == 0U);
}

void TestScalarEndianness() {
    using namespace axon::serde;

    std::array<std::uint8_t, 16U> buf{};
    const std::uint32_t sample_u32 = 0x12345678UL;

    // SOME/IP 大端字节序校验
    auto n_be = SerializeTo(sample_u32, axon::core::ByteSpan(buf), CodecConfig::SomeIp());
    AXON_ASSERT(n_be.HasValue() && n_be.Value() == 4U);
    AXON_ASSERT(buf[0] == 0x12U && buf[1] == 0x34U && buf[2] == 0x56U && buf[3] == 0x78U);

    std::uint32_t decoded_be = 0U;
    auto r_be = DeserializeFrom(axon::core::ConstByteSpan(buf.data(), 4U), decoded_be,
                                CodecConfig::SomeIp());
    AXON_ASSERT(r_be.HasValue() && r_be.Value() == 4U && decoded_be == sample_u32);

    // CompactBinary 小端字节序校验
    auto n_le = SerializeTo(sample_u32, axon::core::ByteSpan(buf), CodecConfig::CompactBinary());
    AXON_ASSERT(n_le.HasValue() && n_le.Value() == 4U);
    AXON_ASSERT(buf[0] == 0x78U && buf[1] == 0x56U && buf[2] == 0x34U && buf[3] == 0x12U);

    std::uint32_t decoded_le = 0U;
    auto r_le = DeserializeFrom(axon::core::ConstByteSpan(buf.data(), 4U), decoded_le,
                                CodecConfig::CompactBinary());
    AXON_ASSERT(r_le.HasValue() && r_le.Value() == 4U && decoded_le == sample_u32);
}

void TestRoundTripForConfig(const axon::serde::CodecConfig& cfg) {
    using namespace axon::serde;

    ChassisFrame src{};
    src.seq_id = 0xCAFEBABEUL;
    src.steering_deg = -425;
    src.brake_pressed = true;
    src.gear = GearState::kDrive;
    src.pose = ExternalPose{12.5F, -3.25F, 3.14159265358979};
    src.wheels = WheelSpeeds{100U, 102U, 99U, 101U};
    src.raw_tag = {0xAAU, 0xBBU, 0xCCU, 0xDDU};
    AXON_ASSERT(src.fault_codes.PushBack(1001U).HasValue());
    AXON_ASSERT(src.fault_codes.PushBack(2002U).HasValue());
    AXON_ASSERT(src.fault_codes.PushBack(3003U).HasValue());
    src.payload_bytes = {1U, 2U, 3U, 4U, 5U};
    src.ecu_name = "ADAS_CTRL_01";
    src.optional_temp = -15;
    src.labels[1U] = "front_radar";
    src.labels[2U] = "";  // 空串往返校验

    // 第一阶段：SizingWriter 干跑测算
    auto size_res = CalcSerializedSize(src, cfg);
    AXON_ASSERT(size_res.HasValue() && size_res.Value() > 0U);
    const std::size_t expected_size = size_res.Value();

    // 目标缓冲小 1 字节时必须返回 kBufferTooSmall
    std::vector<std::uint8_t> tight_buf(expected_size - 1U, 0U);
    auto too_small =
        SerializeTo(src, axon::core::ByteSpan(tight_buf.data(), tight_buf.size()), cfg);
    AXON_ASSERT(!too_small.HasValue());
    AXON_ASSERT(too_small.Error().code == axon::core::StatusCode::kBufferTooSmall);

    // 第二阶段：精确尺寸原地写入
    std::vector<std::uint8_t> exact_buf(expected_size, 0U);
    auto ser_res =
        SerializeTo(src, axon::core::ByteSpan(exact_buf.data(), exact_buf.size()), cfg);
    AXON_ASSERT(ser_res.HasValue() && ser_res.Value() == expected_size);

    // 反序列化并逐字段核对
    ChassisFrame dst{};
    auto de_res = DeserializeFrom(
        axon::core::ConstByteSpan(exact_buf.data(), exact_buf.size()), dst, cfg);
    AXON_ASSERT(de_res.HasValue() && de_res.Value() == expected_size);

    AXON_ASSERT(dst.seq_id == src.seq_id);
    AXON_ASSERT(dst.steering_deg == src.steering_deg);
    AXON_ASSERT(dst.brake_pressed == src.brake_pressed);
    AXON_ASSERT(dst.gear == src.gear);
    AXON_ASSERT(std::fabs(dst.pose.x - src.pose.x) < 1e-6F);
    AXON_ASSERT(std::fabs(dst.pose.y - src.pose.y) < 1e-6F);
    AXON_ASSERT(std::fabs(dst.pose.heading - src.pose.heading) < 1e-12);
    AXON_ASSERT(dst.wheels.fl == src.wheels.fl && dst.wheels.rr == src.wheels.rr);
    AXON_ASSERT(dst.raw_tag == src.raw_tag);
    AXON_ASSERT(dst.fault_codes.Size() == src.fault_codes.Size());
    for (std::size_t i = 0U; i < src.fault_codes.Size(); ++i) {
        AXON_ASSERT(dst.fault_codes[i] == src.fault_codes[i]);
    }
    AXON_ASSERT(dst.payload_bytes == src.payload_bytes);
    AXON_ASSERT(dst.ecu_name == src.ecu_name);
    AXON_ASSERT(dst.optional_temp.has_value() && *dst.optional_temp == -15);
    AXON_ASSERT(dst.labels == src.labels);
}

void TestSomeIpVersionCompatibility() {
    using namespace axon::serde;

    // 1. 前向兼容（新发旧收 V2 -> V1）：跳过嵌套结构体末尾多出的 quality_flags，后续 tail_crc 不错位
    {
        NestedV2 v2{};
        v2.header = 0xAABBCCDDUL;
        v2.wheels = WheelSpeedsV2{10U, 20U, 30U, 40U, 0x99887766UL};
        v2.tail_crc = 0x55AAU;

        std::array<std::uint8_t, 64U> buf{};
        auto ser_res = SerializeTo(v2, axon::core::ByteSpan(buf), CodecConfig::SomeIp());
        AXON_ASSERT(ser_res.HasValue());

        NestedV1 v1{};
        auto de_res = DeserializeFrom(axon::core::ConstByteSpan(buf.data(), ser_res.Value()), v1,
                                      CodecConfig::SomeIp());
        AXON_ASSERT(de_res.HasValue() && de_res.Value() == ser_res.Value());
        AXON_ASSERT(v1.header == v2.header);
        AXON_ASSERT(v1.wheels.fl == 10U && v1.wheels.fr == 20U && v1.wheels.rl == 30U &&
                    v1.wheels.rr == 40U);
        AXON_ASSERT(v1.tail_crc == v2.tail_crc);
    }

    // 2. 向后兼容（旧发新收 V1 -> V2）：末尾新增字段 quality_flags 保留默认值，后续 tail_crc 正确解码
    {
        NestedV1 v1{};
        v1.header = 0x11223344UL;
        v1.wheels = WheelSpeeds{1U, 2U, 3U, 4U};
        v1.tail_crc = 0xBEEFU;

        std::array<std::uint8_t, 64U> buf{};
        auto ser_res = SerializeTo(v1, axon::core::ByteSpan(buf), CodecConfig::SomeIp());
        AXON_ASSERT(ser_res.HasValue());

        NestedV2 v2{};
        v2.wheels.quality_flags = 0xCAFEBABEUL;  // 预置默认值，验证未被脏数据覆盖
        auto de_res = DeserializeFrom(axon::core::ConstByteSpan(buf.data(), ser_res.Value()), v2,
                                      CodecConfig::SomeIp());
        AXON_ASSERT(de_res.HasValue() && de_res.Value() == ser_res.Value());
        AXON_ASSERT(v2.header == v1.header);
        AXON_ASSERT(v2.wheels.fl == 1U && v2.wheels.fr == 2U && v2.wheels.rl == 3U &&
                    v2.wheels.rr == 4U);
        AXON_ASSERT(v2.wheels.quality_flags == 0xCAFEBABEUL);
        AXON_ASSERT(v2.tail_crc == v1.tail_crc);
    }
}

void TestMalformedPacketsAndSecurityLimits() {
    using namespace axon::serde;

    // 1. 非法 bool 值（0x02）必须拒绝
    {
        const std::array<std::uint8_t, 1U> bad_bool{0x02U};
        bool out = false;
        auto res = DeserializeFrom(axon::core::ConstByteSpan(bad_bool), out, CodecConfig::SomeIp());
        AXON_ASSERT(!res.HasValue());
        AXON_ASSERT(res.Error().code == axon::core::StatusCode::kSerializationFailed);
    }

    // 2. 截断报文必须返回 kBufferTooSmall
    {
        const std::array<std::uint8_t, 2U> truncated{0x01U, 0x02U};
        std::uint32_t out = 0U;
        auto res =
            DeserializeFrom(axon::core::ConstByteSpan(truncated), out, CodecConfig::SomeIp());
        AXON_ASSERT(!res.HasValue());
        AXON_ASSERT(res.Error().code == axon::core::StatusCode::kBufferTooSmall);
    }

    // 3. 畸形超大长度炸弹（声明 100 MB 但实际只有 4 字节）必须拒绝
    {
        const std::array<std::uint8_t, 4U> length_bomb{0x06U, 0x00U, 0x00U, 0x00U};
        std::vector<std::uint8_t> out{};
        auto res =
            DeserializeFrom(axon::core::ConstByteSpan(length_bomb), out, CodecConfig::SomeIp());
        AXON_ASSERT(!res.HasValue());
        AXON_ASSERT(res.Error().code == axon::core::StatusCode::kBufferTooSmall);
    }

    // 4. 超过 max_container_elements 上限必须拒绝
    {
        CodecConfig strict = CodecConfig::CompactBinary();
        strict.max_container_elements = 2U;

        std::vector<std::uint16_t> big_vec{1U, 2U, 3U};
        std::array<std::uint8_t, 32U> buf{};
        auto ser_res = SerializeTo(big_vec, axon::core::ByteSpan(buf), CodecConfig::CompactBinary());
        AXON_ASSERT(ser_res.HasValue());

        std::vector<std::uint16_t> decoded{};
        auto de_res = DeserializeFrom(axon::core::ConstByteSpan(buf.data(), ser_res.Value()),
                                      decoded, strict);
        AXON_ASSERT(!de_res.HasValue());
        AXON_ASSERT(de_res.Error().code == axon::core::StatusCode::kSerializationFailed);
    }

    // 5. StaticVector 超出编译期固定容量必须返回 kBufferTooSmall
    {
        std::vector<std::uint16_t> five{1U, 2U, 3U, 4U, 5U};
        std::array<std::uint8_t, 32U> buf{};
        auto ser_res = SerializeTo(five, axon::core::ByteSpan(buf), CodecConfig::SomeIp());
        AXON_ASSERT(ser_res.HasValue());

        axon::core::StaticVector<std::uint16_t, 3U> small_static{};
        auto de_res = DeserializeFrom(axon::core::ConstByteSpan(buf.data(), ser_res.Value()),
                                      small_static, CodecConfig::SomeIp());
        AXON_ASSERT(!de_res.HasValue());
        AXON_ASSERT(de_res.Error().code == axon::core::StatusCode::kBufferTooSmall);
    }

    // 6. 超过最大嵌套深度必须拒绝
    {
        CodecConfig shallow = CodecConfig::SomeIp();
        shallow.max_nesting_depth = 1U;
        NestedV1 obj{};
        std::array<std::uint8_t, 64U> buf{};
        auto ser_res = SerializeTo(obj, axon::core::ByteSpan(buf), shallow);
        AXON_ASSERT(!ser_res.HasValue());
        AXON_ASSERT(ser_res.Error().code == axon::core::StatusCode::kSerializationFailed);
    }
}

}  // namespace

int main() {
    TestBufferPrimitives();
    TestScalarEndianness();
    TestRoundTripForConfig(axon::serde::CodecConfig::SomeIp());
    TestRoundTripForConfig(axon::serde::CodecConfig::CompactBinary());
    TestSomeIpVersionCompatibility();
    TestMalformedPacketsAndSecurityLimits();
    std::cout << "AxonRT serde tests passed.\n";
    return 0;
}
