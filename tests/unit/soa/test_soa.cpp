#include <axon/core/assert.h>
#include <axon/osal/thread.h>
#include <axon/serde/serializer.h>
#include <axon/soa/access_control.h>
#include <axon/soa/types.h>

#include "routing.h"
#include "sd_protocol.h"
#include "validation.h"

#include <array>
#include <atomic>
#include <cstdint>
#include <cstdio>
#include <limits>
#include <set>
#include <string>
#include <unordered_set>
#include <vector>

namespace {

int g_failures = 0;

#define AXON_EXPECT(cond)                                                                         \
    do {                                                                                          \
        if (!(cond)) {                                                                            \
            std::fprintf(stderr, "[FAIL] %s:%d: expectation failed: %s\n", __FILE__, __LINE__,    \
                         #cond);                                                                  \
            ++g_failures;                                                                         \
        }                                                                                         \
    } while (false)

void TestVersionAndIdentityOrdering() {
    using namespace axon::soa;

    constexpr ServiceVersion v1_0{1U, 0U};
    constexpr ServiceVersion v1_2{1U, 2U};
    constexpr ServiceVersion v2_0{2U, 0U};

    static_assert(v1_2.IsCompatibleWith(v1_0));
    static_assert(v1_2.IsCompatibleWith(v1_2));
    static_assert(!v1_0.IsCompatibleWith(v1_2));
    static_assert(!v2_0.IsCompatibleWith(v1_0));
    static_assert(v1_0 < v1_2 && v1_2 < v2_0);

    const ServiceInstanceId a{"BrakeSvc", 1U, {1U, 0U}};
    const ServiceInstanceId b{"BrakeSvc", 1U, {1U, 1U}};
    const ServiceInstanceId c{"BrakeSvc", 2U, {1U, 0U}};
    const ServiceInstanceId d{"SteerSvc", 1U, {1U, 0U}};

    const ServiceInstanceId a_copy{"BrakeSvc", 1U, {1U, 0U}};
    AXON_EXPECT(a < b && b < c && c < d);
    AXON_EXPECT(a == a_copy);
    AXON_EXPECT(a != b);

    std::set<ServiceInstanceId> ordered{d, b, c, a};
    AXON_EXPECT(ordered.size() == 4U);
    AXON_EXPECT(*ordered.begin() == a);

    // 错误域与 FieldValue<T> 序列化往返校验
    const auto err = MakeSoaError(axon::core::StatusCode::kUnauthorized);
    AXON_EXPECT(err.domain == axon::core::ErrorDomain::kSoa);
    AXON_EXPECT(err.code == axon::core::StatusCode::kUnauthorized);

    FieldValue<std::int32_t> fv{42, 7U};
    std::array<std::uint8_t, 32U> buf{};
    auto ser = axon::serde::SerializeTo(fv, axon::core::ByteSpan(buf.data(), buf.size()),
                                        axon::serde::CodecConfig::CompactBinary());
    AXON_EXPECT(ser.HasValue());
    FieldValue<std::int32_t> decoded{};
    auto de = axon::serde::DeserializeFrom(axon::core::ConstByteSpan(buf.data(), ser.Value()),
                                           decoded, axon::serde::CodecConfig::CompactBinary());
    AXON_EXPECT(de.HasValue());
    AXON_EXPECT(decoded.value == 42 && decoded.version == 7U);
}

void TestValidationRules() {
    using namespace axon::soa;
    using namespace axon::soa::detail;

    AXON_EXPECT(IsValidIdentifier("Brake.Svc_1-A"));
    AXON_EXPECT(!IsValidIdentifier(""));
    AXON_EXPECT(!IsValidIdentifier(".leading_dot"));
    AXON_EXPECT(!IsValidIdentifier("-leading_dash"));
    AXON_EXPECT(!IsValidIdentifier("has..double_dot"));
    AXON_EXPECT(!IsValidIdentifier("bad/name"));
    AXON_EXPECT(!IsValidIdentifier("bad name"));
    AXON_EXPECT(!IsValidIdentifier("bad\tname"));
    AXON_EXPECT(IsValidIdentifier(std::string(64U, 'a')));
    AXON_EXPECT(!IsValidIdentifier(std::string(65U, 'a')));

    // 保留前缀 __ 与字段名 58B 上限校验
    AXON_EXPECT(!IsValidUserSymbol("__get_speed"));
    AXON_EXPECT(!IsValidUserSymbol("__auth"));
    AXON_EXPECT(IsValidUserSymbol("_single_ok"));
    AXON_EXPECT(IsValidUserSymbol(std::string(58U, 'f'), kMaxFieldNameLen));
    AXON_EXPECT(!IsValidUserSymbol(std::string(59U, 'f'), kMaxFieldNameLen));

    // 服务身份校验
    const ServiceInstanceId id_ok{"BrakeSvc", 1U, {1U, 0U}};
    const ServiceInstanceId id_zero_inst{"BrakeSvc", 0U, {1U, 0U}};
    const ServiceInstanceId id_any_inst{"BrakeSvc", kAnyInstanceId, {1U, 0U}};
    const ServiceInstanceId id_zero_maj{"BrakeSvc", 1U, {0U, 1U}};
    const ServiceInstanceId id_reserved{"__internal", 1U, {1U, 0U}};
    AXON_EXPECT(IsValidConcreteServiceId(id_ok));
    AXON_EXPECT(!IsValidConcreteServiceId(id_zero_inst));
    AXON_EXPECT(!IsValidConcreteServiceId(id_any_inst));
    AXON_EXPECT(!IsValidConcreteServiceId(id_zero_maj));
    AXON_EXPECT(!IsValidConcreteServiceId(id_reserved));

    // DiscoveryConfig 与 TTL 夹紧
    DiscoveryConfig dcfg{};
    AXON_EXPECT(IsValidDiscoveryConfig(dcfg));
    dcfg.offer_interval_ms = 49U;
    AXON_EXPECT(!IsValidDiscoveryConfig(dcfg));
    dcfg.offer_interval_ms = 50U;
    dcfg.ttl_check_interval_ms = 9U;
    AXON_EXPECT(!IsValidDiscoveryConfig(dcfg));
    dcfg.ttl_check_interval_ms = 10U;
    dcfg.max_remote_instances = 0U;
    AXON_EXPECT(!IsValidDiscoveryConfig(dcfg));
    dcfg.max_remote_instances = 16U;
    AXON_EXPECT(IsValidDiscoveryConfig(dcfg));

    AXON_EXPECT(ComputeEffectiveTtlMs(100U, 500U) == 1500U);
    AXON_EXPECT(ComputeEffectiveTtlMs(2000U, 500U) == 2000U);
    AXON_EXPECT(ComputeEffectiveTtlMs(10U, (std::numeric_limits<std::uint32_t>::max)()) ==
                (std::numeric_limits<std::uint32_t>::max)());

    // E2ESmConfig 边界校验
    E2ESmConfig sm{};
    AXON_EXPECT(IsValidE2ESmConfig(sm));
    sm.window_size = 0U;
    AXON_EXPECT(!IsValidE2ESmConfig(sm));
    sm.window_size = 17U;
    AXON_EXPECT(!IsValidE2ESmConfig(sm));
    sm.window_size = 4U;
    sm.max_error_state_valid = 5U;
    AXON_EXPECT(!IsValidE2ESmConfig(sm));
}

void TestDeterministicRouting() {
    using namespace axon::soa;
    using namespace axon::soa::detail;

    const ServiceInstanceId id{"BrakeSvc", 65534U, {10U, 3U}};
    RouteStackBuf buf{};

    AXON_EXPECT(FormatRpcServiceName(id, buf) == "soa/BrakeSvc/65534/v10");
    AXON_EXPECT(FormatOneWayTopic(id, "ResetFault", buf) == "soa/BrakeSvc/65534/v10/ow/ResetFault");
    AXON_EXPECT(FormatEventTopic(id, "WheelSpeed", buf) == "soa/BrakeSvc/65534/v10/evt/WheelSpeed");
    AXON_EXPECT(FormatFieldNotifierTopic(id, "DriveMode", buf) ==
                "soa/BrakeSvc/65534/v10/fld/DriveMode");
    AXON_EXPECT(FormatFieldGetterMethod("DriveMode", buf) == "__get_DriveMode");
    AXON_EXPECT(FormatFieldSetterMethod("DriveMode", buf) == "__set_DriveMode");

    // 极限长度校验（64B 服务名 + 64B 事件名 / 58B 字段名）
    const ServiceInstanceId max_id{std::string(64U, 'S'), 65534U, {65535U, 0U}};
    const std::string max_evt(64U, 'E');
    const std::string max_fld(58U, 'F');
    AXON_EXPECT(!FormatEventTopic(max_id, max_evt, buf).empty());
    AXON_EXPECT(FormatFieldGetterMethod(max_fld, buf).size() == 64U);
    AXON_EXPECT(FormatFieldSetterMethod(max_fld, buf).size() == 64U);
    AXON_EXPECT(FormatFieldGetterMethod(std::string(59U, 'F'), buf).empty());
    AXON_EXPECT(FormatOneWayTopic(id, "__reserved", buf).empty());
}

void TestSdProtocolCodecAndEpoch() {
    using namespace axon::soa;
    using namespace axon::soa::detail;

    std::atomic<std::uint64_t> high_water{0U};
    const std::uint64_t ep1 = GenerateProviderEpoch(high_water);
    const std::uint64_t ep2 = GenerateProviderEpoch(high_water);
    const std::uint64_t ep3 = GenerateProviderEpoch(high_water);
    AXON_EXPECT(ep1 > 0U && ep2 > ep1 && ep3 > ep2);

    // 并发多线程 GenerateProviderEpoch 严格唯一无碰撞测试
    {
        static constexpr std::size_t kThreads = 4U;
        static constexpr std::size_t kPerThread = 256U;
        std::array<std::vector<std::uint64_t>, kThreads> buckets{};
        std::array<axon::osal::Thread, kThreads> workers{};
        for (std::size_t t = 0U; t < kThreads; ++t) {
            buckets[t].resize(kPerThread, 0U);
            axon::osal::ThreadConfig tcfg{};
            tcfg.name = "soa_epoch_ut";
            AXON_EXPECT(workers[t]
                            .Start(tcfg,
                                   [&high_water, &buckets, t]() noexcept {
                                       for (std::size_t i = 0U; i < kPerThread; ++i) {
                                           buckets[t][i] = GenerateProviderEpoch(high_water);
                                       }
                                   })
                            .HasValue());
        }
        std::unordered_set<std::uint64_t> all_epochs{};
        for (std::size_t t = 0U; t < kThreads; ++t) {
            workers[t].Join();
            for (const std::uint64_t ep : buckets[t]) {
                AXON_EXPECT(ep != 0U);
                all_epochs.insert(ep);
            }
        }
        AXON_EXPECT(all_epochs.size() == kThreads * kPerThread);
    }

    // 1. 零堆零拷贝 kOffer 编码、原地 4B offer_seq 回写与解码视图校验
    SdPacketView offer{};
    offer.kind = static_cast<std::uint8_t>(SdMessageKind::kOffer);
    offer.wire_codec = static_cast<std::uint8_t>(axon::serde::WireFormat::kSomeIp);
    offer.instance_id = 2U;
    offer.major_version = 1U;
    offer.minor_version = 3U;
    offer.ttl_ms = 2000U;
    offer.heartbeat_hint_ms = 500U;
    offer.offer_seq = 1U;
    offer.provider_pid = 12345U;
    offer.provider_epoch = ep1;
    offer.service_name = "Chassis.Brake";
    offer.transport_name = "shm_ctrl";

    std::array<std::uint8_t, kSdMaxPacketBytes> wire{};
    auto enc = EncodeSdPacket(offer, axon::core::ByteSpan(wire.data(), wire.size()));
    AXON_EXPECT(enc.HasValue());
    const std::size_t wire_len = enc.Value();

    // PatchSdOfferSeqInPlace 缓冲不足边界测试
    AXON_EXPECT(!PatchSdOfferSeqInPlace(axon::core::ByteSpan{}, 99U));
    AXON_EXPECT(!PatchSdOfferSeqInPlace(
        axon::core::ByteSpan(wire.data(), kSdOfferSeqWireOffset + 3U), 99U));

    // 原地更新 offer_seq -> 99（零堆分配路径）
    AXON_EXPECT(PatchSdOfferSeqInPlace(axon::core::ByteSpan(wire.data(), wire_len), 99U));

    SdPacketView parsed{};
    AXON_EXPECT(DecodeAndValidateSdPacket(axon::core::ConstByteSpan(wire.data(), wire_len), parsed)
                    .HasValue());
    AXON_EXPECT(parsed.kind == static_cast<std::uint8_t>(SdMessageKind::kOffer));
    AXON_EXPECT(parsed.wire_codec == static_cast<std::uint8_t>(axon::serde::WireFormat::kSomeIp));
    AXON_EXPECT(parsed.offer_seq == 99U);
    AXON_EXPECT(parsed.provider_epoch == ep1);
    AXON_EXPECT(parsed.service_name == "Chassis.Brake");
    AXON_EXPECT(parsed.transport_name == "shm_ctrl");

    // 确认真零拷贝：解码出的视图指针直接落在入站 wire 缓冲区内部（0 次堆分配）
    const auto* wire_begin = reinterpret_cast<const char*>(wire.data());
    const auto* wire_end = wire_begin + wire_len;
    AXON_EXPECT(parsed.service_name.data() >= wire_begin && parsed.service_name.data() < wire_end);
    AXON_EXPECT(parsed.transport_name.data() >= wire_begin &&
                parsed.transport_name.data() < wire_end);

    // 2. kFind 允许 kAnyInstanceId
    SdPacketView find{};
    find.kind = static_cast<std::uint8_t>(SdMessageKind::kFind);
    find.instance_id = kAnyInstanceId;
    find.major_version = 0U;
    find.minor_version = 0U;
    find.service_name = "Chassis.Brake";
    auto fenc = EncodeSdPacket(find, axon::core::ByteSpan(wire.data(), wire.size()));
    AXON_EXPECT(fenc.HasValue());
    AXON_EXPECT(
        DecodeAndValidateSdPacket(axon::core::ConstByteSpan(wire.data(), fenc.Value()), parsed)
            .HasValue());

    // 3. 畸形与非法报文防御测试
    auto expect_invalid = [&wire, &parsed](const SdPacketView& bad) {
        auto r = EncodeSdPacket(bad, axon::core::ByteSpan(wire.data(), wire.size()));
        AXON_EXPECT(r.HasValue());
        if (r.HasValue()) {
            AXON_EXPECT(
                !DecodeAndValidateSdPacket(axon::core::ConstByteSpan(wire.data(), r.Value()),
                                           parsed)
                     .HasValue());
        }
    };

    {
        SdPacketView bad = offer;
        bad.magic = 0xDEADBEEFU;
        expect_invalid(bad);
    }
    {
        SdPacketView bad = offer;
        bad.protocol_version = 99U;
        expect_invalid(bad);
    }
    {
        SdPacketView bad = offer;
        bad.kind = 9U;
        expect_invalid(bad);
    }
    {
        SdPacketView bad = offer;
        bad.wire_codec = 9U;
        expect_invalid(bad);
    }
    {
        SdPacketView bad = offer;
        bad.instance_id = kAnyInstanceId;
        expect_invalid(bad);
    }
    {
        SdPacketView bad = offer;
        bad.ttl_ms = 1000U;
        bad.heartbeat_hint_ms = 500U;  // ttl < 3 * hb
        expect_invalid(bad);
    }
    {
        SdPacketView bad = offer;
        bad.offer_seq = 0U;
        expect_invalid(bad);
    }
    {
        SdPacketView bad = offer;
        bad.provider_epoch = 0U;
        expect_invalid(bad);
    }
    {
        SdPacketView bad = offer;
        bad.service_name = "bad/svc";
        expect_invalid(bad);
    }
    // 截断报文
    AXON_EXPECT(!DecodeAndValidateSdPacket(axon::core::ConstByteSpan(wire.data(), 10U), parsed)
                     .HasValue());
}

void TestE2EStateMachineTransitions() {
    using axon::comm::E2ECheckStatus;
    using namespace axon::soa;

    // 默认构造 Sample<T> 必须处于 kNoData / value_valid == false
    Sample<int> default_sample{};
    AXON_EXPECT(default_sample.sm_state == E2ESmState::kNoData);
    AXON_EXPECT(default_sample.check_status == E2ECheckStatus::kError);
    AXON_EXPECT(!default_sample.value_valid);

    // 场景 1：min_ok_state_init = 2, max_error_state_valid = 1, min_ok_state_invalid = 2, window = 4
    E2ESmConfig cfg{};
    cfg.min_ok_state_init = 2U;
    cfg.max_error_state_valid = 1U;
    cfg.min_ok_state_invalid = 2U;
    cfg.window_size = 4U;

    E2EStateMachine sm(cfg);
    AXON_EXPECT(sm.State() == E2ESmState::kNoData);

    // kNoData 遇错保持 kNoData
    AXON_EXPECT(sm.OnCheck(E2ECheckStatus::kError) == E2ESmState::kNoData);
    AXON_EXPECT(sm.OnCheck(E2ECheckStatus::kRepeated) == E2ESmState::kNoData);

    // kNoData -> kInit -> kValid
    AXON_EXPECT(sm.OnCheck(E2ECheckStatus::kInitial) == E2ESmState::kInit);
    AXON_EXPECT(sm.OnCheck(E2ECheckStatus::kOk) == E2ESmState::kValid);

    // kValid 容忍 1 次错误（<= max_error_state_valid），第 2 次超限转 kInvalid
    AXON_EXPECT(sm.OnCheck(E2ECheckStatus::kWrongSequence) == E2ESmState::kValid);
    AXON_EXPECT(sm.OnCheck(E2ECheckStatus::kError) == E2ESmState::kInvalid);

    // kInvalid 期间单次正常后又遇错，连续计数归零保持 kInvalid
    AXON_EXPECT(sm.OnCheck(E2ECheckStatus::kOk) == E2ESmState::kInvalid);
    AXON_EXPECT(sm.OnCheck(E2ECheckStatus::kRepeated) == E2ESmState::kInvalid);

    // kInvalid 连续 2 次正常恢复至 kValid
    AXON_EXPECT(sm.OnCheck(E2ECheckStatus::kOk) == E2ESmState::kInvalid);
    AXON_EXPECT(sm.OnCheck(E2ECheckStatus::kOk) == E2ESmState::kValid);

    // 恢复后的 kValid 再次容忍 1 次错误而不立即抖回 kInvalid
    AXON_EXPECT(sm.OnCheck(E2ECheckStatus::kError) == E2ESmState::kValid);

    // 场景 2：kInit 阶段连续超限错误直接转 kInvalid
    sm.Reset();
    AXON_EXPECT(sm.State() == E2ESmState::kNoData);
    AXON_EXPECT(sm.OnCheck(E2ECheckStatus::kInitial) == E2ESmState::kInit);
    AXON_EXPECT(sm.OnCheck(E2ECheckStatus::kError) == E2ESmState::kInit);
    AXON_EXPECT(sm.OnCheck(E2ECheckStatus::kError) == E2ESmState::kInvalid);

    // 场景 3：min_ok_state_init == 1 时 kNoData 首帧正常直达 kValid
    E2ESmConfig fast_cfg{};
    fast_cfg.min_ok_state_init = 1U;
    E2EStateMachine fast_sm(fast_cfg);
    AXON_EXPECT(fast_sm.OnCheck(E2ECheckStatus::kInitial) == E2ESmState::kValid);
}

}  // namespace

int main() {
    TestVersionAndIdentityOrdering();
    TestValidationRules();
    TestDeterministicRouting();
    TestSdProtocolCodecAndEpoch();
    TestE2EStateMachineTransitions();

    if (g_failures == 0) {
        std::printf("[PASS] axon_soa_test (Batch 1 foundation) all checks passed.\n");
        return 0;
    }
    std::fprintf(stderr, "[FAIL] axon_soa_test failed with %d error(s).\n", g_failures);
    return 1;
}
