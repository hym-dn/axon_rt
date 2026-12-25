#include <axon/comm/runtime.h>
#include <axon/core/assert.h>
#include <axon/osal/clock.h>
#include <axon/osal/env.h>
#include <axon/osal/process.h>
#include <axon/osal/sync.h>
#include <axon/osal/thread.h>
#include <axon/serde/reflect.h>
#include <axon/soa/access_control.h>
#include <axon/soa/application.h>
#include <axon/soa/framework.h>
#include <axon/soa/proxy.h>
#include <axon/soa/service_discovery.h>
#include <axon/soa/skeleton.h>
#include <axon/soa/types.h>

#include "routing.h"
#include "sd_protocol.h"
#include "validation.h"

#include <array>
#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <limits>
#include <new>
#include <set>
#include <stdexcept>
#include <string>
#include <thread>
#include <unordered_set>
#include <vector>

namespace {

thread_local bool g_track_thread_allocs = false;
thread_local std::uint64_t g_thread_alloc_count = 0U;
std::atomic<bool> g_track_global_allocs{false};
std::atomic<std::uint64_t> g_global_alloc_count{0U};

}  // namespace

void* operator new(std::size_t size) {
    if (g_track_thread_allocs) {
        ++g_thread_alloc_count;
    }
    if (g_track_global_allocs.load(std::memory_order_relaxed)) {
        g_global_alloc_count.fetch_add(1U, std::memory_order_relaxed);
    }
    void* ptr = std::malloc(size == 0U ? 1U : size);
    if (ptr == nullptr) {
        throw std::bad_alloc();
    }
    return ptr;
}

void operator delete(void* ptr) noexcept { std::free(ptr); }
void operator delete(void* ptr, std::size_t) noexcept { std::free(ptr); }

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

template <typename Fn>
[[nodiscard]] axon::soa::FindServiceCallback WrapFindCallback(Fn& fn) noexcept {
    axon::soa::FindServiceCallback cb{};
    cb.fn = [](void* user_data, axon::soa::ServiceAvailability avail,
               const axon::soa::DiscoveredServiceView& info) {
        (*static_cast<Fn*>(user_data))(avail, info);
    };
    cb.user_data = &fn;
    return cb;
}

template <typename Fn>
[[nodiscard]] axon::soa::AvailabilityCallback WrapAvailCallback(Fn& fn) noexcept {
    axon::soa::AvailabilityCallback cb{};
    cb.fn = [](void* user_data, axon::soa::ServiceAvailability avail,
               const axon::soa::DiscoveredServiceView& info) {
        (*static_cast<Fn*>(user_data))(avail, info);
    };
    cb.user_data = &fn;
    return cb;
}

template <typename Fn>
[[nodiscard]] axon::soa::SubscriptionStateCallback WrapSubStateCallback(Fn& fn) noexcept {
    axon::soa::SubscriptionStateCallback cb{};
    cb.fn = [](void* user_data, axon::soa::SubscriptionState state) {
        (*static_cast<Fn*>(user_data))(state);
    };
    cb.user_data = &fn;
    return cb;
}

[[nodiscard]] axon::soa::DiscoveredService CopyFromView(
    const axon::soa::DiscoveredServiceView& view) {
    axon::soa::DiscoveredService owned{};
    owned.id.service_name.assign(view.service_name.data(), view.service_name.size());
    owned.id.instance_id = view.instance_id;
    owned.id.version = view.version;
    owned.transport_name.assign(view.transport_name.data(), view.transport_name.size());
    owned.provider_pid = view.provider_pid;
    owned.provider_epoch = view.provider_epoch;
    owned.heartbeat_hint_ms = view.heartbeat_hint_ms;
    owned.wire_format = view.wire_format;
    owned.availability = view.availability;
    return owned;
}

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
    static_assert(v1_0 != v1_2 && v1_0 == ServiceVersion{1U, 0U});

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

    const auto err = MakeSoaError(axon::core::StatusCode::kUnauthorized);
    AXON_EXPECT(err.domain == axon::core::ErrorDomain::kSoa);
    AXON_EXPECT(err.code == axon::core::StatusCode::kUnauthorized);

    // 句柄与非拥有回调描述符基础语义校验
    constexpr FindHandle fh_invalid{};
    constexpr FindHandle fh_valid{7U};
    static_assert(!fh_invalid.IsValid() && fh_valid.IsValid());
    static_assert(fh_invalid != fh_valid && fh_valid == FindHandle{7U});
    constexpr OfferHandle oh_invalid{};
    constexpr OfferHandle oh_valid{9U};
    static_assert(!oh_invalid.IsValid() && oh_valid.IsValid());
    static_assert(oh_invalid != oh_valid && oh_valid == OfferHandle{9U});
    constexpr FindServiceCallback cb_invalid{};
    static_assert(!cb_invalid.IsValid());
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
    dcfg.max_local_offers = 0U;
    AXON_EXPECT(!IsValidDiscoveryConfig(dcfg));
    dcfg.max_local_offers = 8U;
    dcfg.max_listeners = 0U;
    AXON_EXPECT(!IsValidDiscoveryConfig(dcfg));
    dcfg.max_listeners = 16U;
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

    AXON_EXPECT(!PatchSdOfferSeqInPlace(axon::core::ByteSpan{}, 99U));
    AXON_EXPECT(!PatchSdOfferSeqInPlace(
        axon::core::ByteSpan(wire.data(), kSdOfferSeqWireOffset + 3U), 99U));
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
        bad.heartbeat_hint_ms = 500U;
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
    AXON_EXPECT(!DecodeAndValidateSdPacket(axon::core::ConstByteSpan(wire.data(), 10U), parsed)
                     .HasValue());
    auto good_enc = EncodeSdPacket(offer, axon::core::ByteSpan(wire.data(), wire.size()));
    AXON_EXPECT(good_enc.HasValue());
    if (good_enc.HasValue() && good_enc.Value() + 1U <= wire.size()) {
        wire[good_enc.Value()] = 0xAAU;
        AXON_EXPECT(!DecodeAndValidateSdPacket(
                         axon::core::ConstByteSpan(wire.data(), good_enc.Value() + 1U), parsed)
                         .HasValue());
    }
}

void TestE2EStateMachineTransitions() {
    using axon::comm::E2ECheckStatus;
    using namespace axon::soa;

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

    // kValid 容忍 1 次错误，第 2 次超限转 kInvalid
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

    // kInit 阶段连续超限错误直接转 kInvalid
    sm.Reset();
    AXON_EXPECT(sm.State() == E2ESmState::kNoData);
    AXON_EXPECT(sm.OnCheck(E2ECheckStatus::kInitial) == E2ESmState::kInit);
    AXON_EXPECT(sm.OnCheck(E2ECheckStatus::kError) == E2ESmState::kInit);
    AXON_EXPECT(sm.OnCheck(E2ECheckStatus::kError) == E2ESmState::kInvalid);

    // min_ok_state_init == 1 时 kNoData 首帧正常直达 kValid
    E2ESmConfig fast_cfg{};
    fast_cfg.min_ok_state_init = 1U;
    E2EStateMachine fast_sm(fast_cfg);
    AXON_EXPECT(fast_sm.OnCheck(E2ECheckStatus::kInitial) == E2ESmState::kValid);
}

// =================================================================================================
// Batch 2 单元测试：ServiceDiscovery 去中心化服务发现、崩溃自愈、乱序/脑裂收敛与 CallbackGate 排空
// =================================================================================================

struct SdEventRecord {
    axon::soa::ServiceAvailability availability{axon::soa::ServiceAvailability::kUnavailable};
    axon::soa::DiscoveredService info{};
};

class SdEventCollector {
public:
    void Push(axon::soa::ServiceAvailability avail, const axon::soa::DiscoveredServiceView& info) {
        {
            axon::osal::LockGuard lock(mutex_);
            events_.push_back(SdEventRecord{avail, CopyFromView(info)});
        }
        cv_.NotifyAll();
    }

    [[nodiscard]] axon::soa::FindServiceCallback AsCallback() noexcept {
        axon::soa::FindServiceCallback cb{};
        cb.fn = [](void* user_data, axon::soa::ServiceAvailability avail,
                   const axon::soa::DiscoveredServiceView& info) {
            static_cast<SdEventCollector*>(user_data)->Push(avail, info);
        };
        cb.user_data = this;
        return cb;
    }

    [[nodiscard]] bool WaitCount(std::size_t expected, std::int64_t timeout_ms) {
        axon::osal::UniqueLock lock(mutex_);
        return cv_.WaitFor(lock, axon::osal::Milliseconds(timeout_ms),
                           [this, expected]() noexcept { return events_.size() >= expected; });
    }

    [[nodiscard]] std::vector<SdEventRecord> Snapshot() const {
        axon::osal::LockGuard lock(mutex_);
        return events_;
    }

private:
    mutable axon::osal::Mutex mutex_{};
    axon::osal::ConditionVariable cv_{};
    std::vector<SdEventRecord> events_{};
};

[[nodiscard]] bool PublishRawSdPacket(axon::comm::Publisher& pub,
                                      const axon::soa::detail::SdPacketView& pkt) {
    std::array<std::uint8_t, axon::soa::detail::kSdMaxPacketBytes> buf{};
    auto enc =
        axon::soa::detail::EncodeSdPacket(pkt, axon::core::ByteSpan(buf.data(), buf.size()));
    if (!enc.HasValue()) {
        return false;
    }
    return pub.Publish(axon::core::ConstByteSpan(buf.data(), enc.Value())).HasValue();
}

void TestSdBasicOfferFindAndResetInterval() {
    using namespace axon::soa;

    axon::comm::CommRuntime runtime{};
    axon::comm::CommConfig ccfg{};
    AXON_EXPECT(runtime.Start(ccfg).HasValue());

    DiscoveryConfig dcfg{};
    dcfg.offer_interval_ms = 60U;
    dcfg.offer_ttl_ms = 240U;
    dcfg.ttl_check_interval_ms = 20U;

    ServiceDiscovery server_sd{};
    ServiceDiscovery client_sd{};
    AXON_EXPECT(server_sd.Start(runtime, dcfg).HasValue());
    AXON_EXPECT(client_sd.Start(runtime, dcfg).HasValue());
    AXON_EXPECT(server_sd.IsRunning() && client_sd.IsRunning());

    // 0. 空回调必须返回 kInvalidArgument
    ServiceFilter filter{};
    filter.service_name = "BrakeSvc";
    filter.instance_id = 1U;
    filter.min_major = 1U;
    filter.min_minor = 1U;
    filter.enforce_wire_format = true;
    filter.expected_wire_format = axon::serde::WireFormat::kCompactBinary;

    auto bad_cb_res = client_sd.StartFindService(filter, FindServiceCallback{});
    AXON_EXPECT(!bad_cb_res.HasValue() &&
                bad_cb_res.Error().code == axon::core::StatusCode::kInvalidArgument);

    // 1. 客户端先启动监听，服务端后上线 -> 触发 kAvailable
    SdEventCollector collector{};
    const std::thread::id caller_tid = std::this_thread::get_id();
    std::atomic<bool> in_start_find{false};
    std::atomic<bool> reentered_sync{false};

    auto on_event = [&collector, caller_tid, &in_start_find, &reentered_sync](
                        ServiceAvailability avail, const DiscoveredServiceView& info) {
        if (in_start_find.load(std::memory_order_acquire) &&
            std::this_thread::get_id() == caller_tid) {
            reentered_sync.store(true, std::memory_order_release);
        }
        collector.Push(avail, info);
    };

    in_start_find.store(true, std::memory_order_release);
    auto fh_res = client_sd.StartFindService(filter, WrapFindCallback(on_event));
    in_start_find.store(false, std::memory_order_release);
    AXON_EXPECT(fh_res.HasValue() && fh_res.Value().IsValid());
    AXON_EXPECT(!reentered_sync.load(std::memory_order_acquire));

    OfferRequest req{};
    req.id = ServiceInstanceId{"BrakeSvc", 1U, {1U, 2U}};
    req.wire_format = axon::serde::WireFormat::kCompactBinary;
    auto oh_res = server_sd.OfferService(req);
    AXON_EXPECT(oh_res.HasValue() && oh_res.Value().IsValid());

    auto dup_res = server_sd.OfferService(req);
    AXON_EXPECT(!dup_res.HasValue() &&
                dup_res.Error().code == axon::core::StatusCode::kAlreadyExists);

    AXON_EXPECT(collector.WaitCount(1U, 1000));
    axon::osal::SleepFor(axon::osal::Milliseconds(200));
    auto events = collector.Snapshot();
    AXON_EXPECT(events.size() == 1U);
    if (!events.empty()) {
        AXON_EXPECT(events[0].availability == ServiceAvailability::kAvailable);
        AXON_EXPECT(events[0].info.id.version.minor == 2U);
        AXON_EXPECT(events[0].info.heartbeat_hint_ms == 60U);
    }

    // 2. 服务端已在线时，新监听必须异步投递一次初始 kAvailable 且绝不在调用线程内同步重入
    SdEventCollector late_collector{};
    std::atomic<bool> in_late_start{true};
    std::atomic<bool> late_sync_reentry{false};
    auto on_late = [&late_collector, caller_tid, &in_late_start, &late_sync_reentry](
                       ServiceAvailability avail, const DiscoveredServiceView& info) {
        if (in_late_start.load(std::memory_order_acquire) &&
            std::this_thread::get_id() == caller_tid) {
            late_sync_reentry.store(true, std::memory_order_release);
        }
        late_collector.Push(avail, info);
    };
    auto late_fh = client_sd.StartFindService(filter, WrapFindCallback(on_late));
    in_late_start.store(false, std::memory_order_release);
    AXON_EXPECT(late_fh.HasValue());
    AXON_EXPECT(!late_sync_reentry.load(std::memory_order_acquire));
    AXON_EXPECT(late_collector.WaitCount(1U, 1000));
    axon::osal::SleepFor(axon::osal::Milliseconds(120));
    AXON_EXPECT(late_collector.Snapshot().size() == 1U);

    // 3. QueryAvailableServices 返回常驻态 kAvailable
    auto query_res = client_sd.QueryAvailableServices(filter);
    AXON_EXPECT(query_res.HasValue() && query_res.Value().size() == 1U);
    if (query_res.HasValue() && !query_res.Value().empty()) {
        AXON_EXPECT(query_res.Value()[0].availability == ServiceAvailability::kAvailable);
    }

    // 4. ResetOfferInterval 边界与生效校验
    auto bad_reset = server_sd.ResetOfferInterval(oh_res.Value(), axon::osal::Milliseconds(49));
    AXON_EXPECT(!bad_reset.HasValue() &&
                bad_reset.Error().code == axon::core::StatusCode::kInvalidArgument);
    auto over_reset = server_sd.ResetOfferInterval(
        oh_res.Value(),
        axon::osal::Milliseconds(static_cast<std::int64_t>(axon::soa::detail::kMaxOfferIntervalMs) +
                                 1));
    AXON_EXPECT(!over_reset.HasValue() &&
                over_reset.Error().code == axon::core::StatusCode::kInvalidArgument);
    AXON_EXPECT(
        server_sd.ResetOfferInterval(oh_res.Value(), axon::osal::Milliseconds(90)).HasValue());
    axon::osal::SleepFor(axon::osal::Milliseconds(60));
    auto q2 = client_sd.QueryAvailableServices(filter);
    AXON_EXPECT(q2.HasValue() && q2.Value().size() == 1U);
    if (q2.HasValue() && !q2.Value().empty()) {
        AXON_EXPECT(q2.Value()[0].heartbeat_hint_ms == 90U);
    }
    AXON_EXPECT(client_sd.SnapshotDiagnostics().find_probes_sent >= 2U);

    // 5. 正常下线 StopOfferService -> 立即通知 kUnavailable
    AXON_EXPECT(server_sd.StopOfferService(oh_res.Value()).HasValue());
    auto stop_again = server_sd.StopOfferService(oh_res.Value());
    AXON_EXPECT(!stop_again.HasValue() &&
                stop_again.Error().code == axon::core::StatusCode::kNotFound);

    AXON_EXPECT(collector.WaitCount(2U, 1000));
    events = collector.Snapshot();
    AXON_EXPECT(events.size() == 2U);
    if (events.size() >= 2U) {
        AXON_EXPECT(events[1].availability == ServiceAvailability::kUnavailable);
    }

    AXON_EXPECT(client_sd.StopFindService(fh_res.Value()).HasValue());
    AXON_EXPECT(client_sd.StopFindService(late_fh.Value()).HasValue());
    client_sd.Stop();
    server_sd.Stop();
    runtime.Stop();
}

void TestSdTtlExpirationAndEpochSplitBrain() {
    using namespace axon::soa;
    using namespace axon::soa::detail;

    axon::comm::CommRuntime runtime{};
    axon::comm::CommConfig ccfg{};
    AXON_EXPECT(runtime.Start(ccfg).HasValue());

    DiscoveryConfig dcfg{};
    dcfg.offer_interval_ms = 50U;
    dcfg.offer_ttl_ms = 180U;
    dcfg.ttl_check_interval_ms = 20U;

    ServiceDiscovery sd{};
    AXON_EXPECT(sd.Start(runtime, dcfg).HasValue());

    axon::comm::QosPolicy sd_qos{};
    sd_qos.codec = axon::serde::CodecConfig::CompactBinary();
    auto raw_pub_res = runtime.CreatePublisher(kSdAnnounceTopic, sd_qos);
    AXON_EXPECT(raw_pub_res.HasValue());
    axon::comm::Publisher raw_pub = std::move(raw_pub_res.Value());

    // 场景 A：TTL 崩溃自愈
    SdEventCollector ttl_collector{};
    ServiceFilter ttl_filter{};
    ttl_filter.service_name = "CrashSvc";
    ttl_filter.instance_id = 1U;
    auto ttl_fh = sd.StartFindService(ttl_filter, ttl_collector.AsCallback());
    AXON_EXPECT(ttl_fh.HasValue());
    axon::osal::SleepFor(axon::osal::Milliseconds(20));

    SdPacketView crash_offer{};
    crash_offer.kind = static_cast<std::uint8_t>(SdMessageKind::kOffer);
    crash_offer.instance_id = 1U;
    crash_offer.major_version = 1U;
    crash_offer.minor_version = 0U;
    crash_offer.ttl_ms = 180U;
    crash_offer.heartbeat_hint_ms = 50U;
    crash_offer.offer_seq = 1U;
    crash_offer.provider_pid = 9001U;
    crash_offer.provider_epoch = 1000U;
    crash_offer.service_name = "CrashSvc";
    AXON_EXPECT(PublishRawSdPacket(raw_pub, crash_offer));

    AXON_EXPECT(ttl_collector.WaitCount(1U, 500));
    AXON_EXPECT(ttl_collector.WaitCount(2U, 800));
    auto ttl_events = ttl_collector.Snapshot();
    AXON_EXPECT(ttl_events.size() == 2U);
    if (ttl_events.size() >= 2U) {
        AXON_EXPECT(ttl_events[0].availability == ServiceAvailability::kAvailable);
        AXON_EXPECT(ttl_events[1].availability == ServiceAvailability::kUnavailable);
    }

    // 场景 B：乱序旧帧、低 epoch、同 epoch 异 PID、错误 StopOffer 与双提供者脑裂收敛
    SdEventCollector sb_collector{};
    ServiceFilter sb_filter{};
    sb_filter.service_name = "SteerSvc";
    sb_filter.instance_id = 1U;
    auto sb_fh = sd.StartFindService(sb_filter, sb_collector.AsCallback());
    AXON_EXPECT(sb_fh.HasValue());
    axon::osal::SleepFor(axon::osal::Milliseconds(20));

    SdPacketView p1{};
    p1.kind = static_cast<std::uint8_t>(SdMessageKind::kOffer);
    p1.instance_id = 1U;
    p1.major_version = 1U;
    p1.minor_version = 0U;
    p1.ttl_ms = 2000U;
    p1.heartbeat_hint_ms = 500U;
    p1.offer_seq = 1U;
    p1.provider_pid = 100U;
    p1.provider_epoch = 5000U;
    p1.service_name = "SteerSvc";
    AXON_EXPECT(PublishRawSdPacket(raw_pub, p1));
    AXON_EXPECT(sb_collector.WaitCount(1U, 500));

    AXON_EXPECT(PublishRawSdPacket(raw_pub, p1));
    p1.offer_seq = 2U;
    AXON_EXPECT(PublishRawSdPacket(raw_pub, p1));

    SdPacketView low_ep = p1;
    low_ep.provider_pid = 200U;
    low_ep.provider_epoch = 4999U;
    low_ep.offer_seq = 10U;
    AXON_EXPECT(PublishRawSdPacket(raw_pub, low_ep));

    SdPacketView same_ep_diff_pid = p1;
    same_ep_diff_pid.provider_pid = 200U;
    same_ep_diff_pid.offer_seq = 10U;
    AXON_EXPECT(PublishRawSdPacket(raw_pub, same_ep_diff_pid));

    SdPacketView bad_stop = p1;
    bad_stop.kind = static_cast<std::uint8_t>(SdMessageKind::kStopOffer);
    bad_stop.ttl_ms = 0U;
    bad_stop.heartbeat_hint_ms = 0U;
    bad_stop.offer_seq = 2U;
    AXON_EXPECT(PublishRawSdPacket(raw_pub, bad_stop));
    bad_stop.offer_seq = 9U;
    bad_stop.provider_pid = 999U;
    AXON_EXPECT(PublishRawSdPacket(raw_pub, bad_stop));

    SdPacketView p2 = p1;
    p2.provider_pid = 200U;
    p2.provider_epoch = 6000U;
    p2.offer_seq = 1U;
    AXON_EXPECT(PublishRawSdPacket(raw_pub, p2));
    AXON_EXPECT(sb_collector.WaitCount(2U, 500));

    for (std::uint32_t s = 3U; s <= 6U; ++s) {
        p1.offer_seq = s;
        AXON_EXPECT(PublishRawSdPacket(raw_pub, p1));
    }
    axon::osal::SleepFor(axon::osal::Milliseconds(50));

    auto sb_events = sb_collector.Snapshot();
    AXON_EXPECT(sb_events.size() == 2U);
    if (sb_events.size() >= 2U) {
        AXON_EXPECT(sb_events[0].availability == ServiceAvailability::kAvailable);
        AXON_EXPECT(sb_events[1].availability == ServiceAvailability::kRestarted);
        AXON_EXPECT(sb_events[1].info.provider_epoch == 6000U);
        AXON_EXPECT(sb_events[1].info.provider_pid == 200U);
    }

    auto snap_q = sd.QueryAvailableServices(sb_filter);
    AXON_EXPECT(snap_q.HasValue() && snap_q.Value().size() == 1U);
    if (snap_q.HasValue() && !snap_q.Value().empty()) {
        AXON_EXPECT(snap_q.Value()[0].availability == ServiceAvailability::kAvailable);
        AXON_EXPECT(snap_q.Value()[0].provider_epoch == 6000U);
    }

    SdPacketView good_stop = p2;
    good_stop.kind = static_cast<std::uint8_t>(SdMessageKind::kStopOffer);
    good_stop.ttl_ms = 0U;
    good_stop.heartbeat_hint_ms = 0U;
    good_stop.offer_seq = 2U;
    AXON_EXPECT(PublishRawSdPacket(raw_pub, good_stop));
    AXON_EXPECT(sb_collector.WaitCount(3U, 500));

    const DiscoveryDiagnostics diag = sd.SnapshotDiagnostics();
    AXON_EXPECT(diag.conflict_offers == 1U);
    AXON_EXPECT(diag.stale_packets_ignored >= 9U);

    AXON_EXPECT(sd.StopFindService(ttl_fh.Value()).HasValue());
    AXON_EXPECT(sd.StopFindService(sb_fh.Value()).HasValue());
    raw_pub.Stop();
    sd.Stop();
    runtime.Stop();
}

void TestSdDefenseMalformedOverflowCodecAndAntiFlood() {
    using namespace axon::soa;
    using namespace axon::soa::detail;

    axon::comm::CommRuntime runtime{};
    axon::comm::CommConfig ccfg{};
    AXON_EXPECT(runtime.Start(ccfg).HasValue());

    DiscoveryConfig dcfg{};
    dcfg.offer_interval_ms = 500U;
    dcfg.offer_ttl_ms = 2000U;
    dcfg.ttl_check_interval_ms = 50U;
    dcfg.max_remote_instances = 2U;

    ServiceDiscovery sd{};
    AXON_EXPECT(sd.Start(runtime, dcfg).HasValue());

    axon::comm::QosPolicy sd_qos{};
    sd_qos.codec = axon::serde::CodecConfig::CompactBinary();
    auto ann_pub_res = runtime.CreatePublisher(kSdAnnounceTopic, sd_qos);
    auto qry_pub_res = runtime.CreatePublisher(kSdQueryTopic, sd_qos);
    AXON_EXPECT(ann_pub_res.HasValue() && qry_pub_res.HasValue());
    axon::comm::Publisher ann_pub = std::move(ann_pub_res.Value());
    axon::comm::Publisher qry_pub = std::move(qry_pub_res.Value());

    SdEventCollector codec_collector{};
    ServiceFilter cb_filter{};
    cb_filter.service_name = "CodecSvc";
    cb_filter.instance_id = 1U;
    cb_filter.enforce_wire_format = true;
    cb_filter.expected_wire_format = axon::serde::WireFormat::kCompactBinary;
    auto fh = sd.StartFindService(cb_filter, codec_collector.AsCallback());
    AXON_EXPECT(fh.HasValue());
    axon::osal::SleepFor(axon::osal::Milliseconds(20));

    const std::array<std::uint8_t, 6U> garbage{0xDE, 0xAD, 0xBE, 0xEF, 0x00, 0x01};
    AXON_EXPECT(
        ann_pub.Publish(axon::core::ConstByteSpan(garbage.data(), garbage.size())).HasValue());

    SdPacketView wrong_kind{};
    wrong_kind.kind = static_cast<std::uint8_t>(SdMessageKind::kFind);
    wrong_kind.instance_id = kAnyInstanceId;
    wrong_kind.service_name = "CodecSvc";
    AXON_EXPECT(PublishRawSdPacket(ann_pub, wrong_kind));

    SdPacketView bad_tr{};
    bad_tr.kind = static_cast<std::uint8_t>(SdMessageKind::kOffer);
    bad_tr.instance_id = 1U;
    bad_tr.major_version = 1U;
    bad_tr.ttl_ms = 2000U;
    bad_tr.heartbeat_hint_ms = 500U;
    bad_tr.offer_seq = 1U;
    bad_tr.provider_pid = 300U;
    bad_tr.provider_epoch = 100U;
    bad_tr.service_name = "CodecSvc";
    bad_tr.transport_name = "other_domain";
    AXON_EXPECT(PublishRawSdPacket(ann_pub, bad_tr));

    SdPacketView someip_offer = bad_tr;
    someip_offer.transport_name = "";
    someip_offer.wire_codec = static_cast<std::uint8_t>(axon::serde::WireFormat::kSomeIp);
    AXON_EXPECT(PublishRawSdPacket(ann_pub, someip_offer));

    SdPacketView svc2 = someip_offer;
    svc2.service_name = "FillSvc2";
    AXON_EXPECT(PublishRawSdPacket(ann_pub, svc2));
    SdPacketView svc3 = someip_offer;
    svc3.service_name = "OverflowSvc3";
    AXON_EXPECT(PublishRawSdPacket(ann_pub, svc3));
    axon::osal::SleepFor(axon::osal::Milliseconds(30));

    const DiscoveryDiagnostics mid_diag = sd.SnapshotDiagnostics();
    AXON_EXPECT(mid_diag.malformed_packets >= 2U);
    AXON_EXPECT(mid_diag.transport_mismatch_drops == 1U);
    AXON_EXPECT(mid_diag.codec_mismatch_drops == 1U);
    AXON_EXPECT(mid_diag.table_overflow_drops == 1U);
    AXON_EXPECT(codec_collector.Snapshot().empty());

    OfferRequest local_req{};
    local_req.id = ServiceInstanceId{"FloodTarget", 1U, {1U, 0U}};
    auto oh = sd.OfferService(local_req);
    AXON_EXPECT(oh.HasValue());
    axon::osal::SleepFor(axon::osal::Milliseconds(20));
    const std::uint64_t before_burst = sd.SnapshotDiagnostics().offers_published;

    SdPacketView find_flood{};
    find_flood.kind = static_cast<std::uint8_t>(SdMessageKind::kFind);
    find_flood.instance_id = 1U;
    find_flood.major_version = 1U;
    find_flood.service_name = "FloodTarget";
    for (std::uint32_t i = 0U; i < 10U; ++i) {
        AXON_EXPECT(PublishRawSdPacket(qry_pub, find_flood));
    }
    axon::osal::SleepFor(axon::osal::Milliseconds(40));

    const DiscoveryDiagnostics diag = sd.SnapshotDiagnostics();
    const std::uint64_t burst_replies = diag.offers_published - before_burst;
    AXON_EXPECT(burst_replies >= 1U && burst_replies <= 4U);

    AXON_EXPECT(sd.StopFindService(fh.Value()).HasValue());
    AXON_EXPECT(sd.StopOfferService(oh.Value()).HasValue());
    ann_pub.Stop();
    qry_pub.Stop();
    sd.Stop();
    runtime.Stop();
}

void TestSdCallbackGateDrainAndSelfReentrantStop() {
    using namespace axon::soa;

    axon::comm::CommRuntime runtime{};
    axon::comm::CommConfig ccfg{};
    AXON_EXPECT(runtime.Start(ccfg).HasValue());

    DiscoveryConfig dcfg{};
    dcfg.offer_interval_ms = 200U;
    dcfg.offer_ttl_ms = 1000U;
    dcfg.ttl_check_interval_ms = 50U;

    ServiceDiscovery sd{};
    AXON_EXPECT(sd.Start(runtime, dcfg).HasValue());

    // 场景 A：外部线程调用 StopFindService 必须同步阻塞直到在途慢回调彻底结束，返回后零幽灵回调
    {
        axon::osal::Mutex gate_mtx{};
        axon::osal::ConditionVariable gate_cv{};
        bool cb_entered = false;
        bool allow_exit = false;
        std::atomic<bool> cb_finished{false};
        std::atomic<int> cb_count{0};

        auto slow_cb = [&](ServiceAvailability, const DiscoveredServiceView&) {
            cb_count.fetch_add(1, std::memory_order_relaxed);
            {
                axon::osal::UniqueLock lock(gate_mtx);
                cb_entered = true;
                gate_cv.NotifyAll();
                gate_cv.Wait(lock, [&allow_exit]() noexcept { return allow_exit; });
            }
            cb_finished.store(true, std::memory_order_release);
        };

        ServiceFilter filter{};
        filter.service_name = "SlowDrainSvc";
        filter.instance_id = 1U;
        auto fh_res = sd.StartFindService(filter, WrapFindCallback(slow_cb));
        AXON_EXPECT(fh_res.HasValue());
        axon::osal::SleepFor(axon::osal::Milliseconds(20));

        OfferRequest req{};
        req.id = ServiceInstanceId{"SlowDrainSvc", 1U, {1U, 0U}};
        auto oh = sd.OfferService(req);
        AXON_EXPECT(oh.HasValue());

        {
            axon::osal::UniqueLock lock(gate_mtx);
            AXON_EXPECT(gate_cv.WaitFor(lock, axon::osal::Milliseconds(1000),
                                        [&cb_entered]() noexcept { return cb_entered; }));
        }

        std::atomic<bool> stop_returned{false};
        axon::osal::Thread stopper{};
        axon::osal::ThreadConfig tcfg{};
        tcfg.name = "sd_drain_ut";
        AXON_EXPECT(stopper
                        .Start(tcfg,
                               [&sd, h = fh_res.Value(), &stop_returned]() noexcept {
                                   const auto r = sd.StopFindService(h);
                                   AXON_ASSERT(r.HasValue());
                                   stop_returned.store(true, std::memory_order_release);
                               })
                        .HasValue());

        axon::osal::SleepFor(axon::osal::Milliseconds(40));
        AXON_EXPECT(!stop_returned.load(std::memory_order_acquire));

        {
            axon::osal::LockGuard lock(gate_mtx);
            allow_exit = true;
        }
        gate_cv.NotifyAll();
        stopper.Join();
        AXON_EXPECT(cb_finished.load(std::memory_order_acquire));
        AXON_EXPECT(stop_returned.load(std::memory_order_acquire));

        AXON_EXPECT(sd.StopOfferService(oh.Value()).HasValue());
        axon::osal::SleepFor(axon::osal::Milliseconds(40));
        AXON_EXPECT(cb_count.load(std::memory_order_acquire) == 1);
    }

    // 场景 B：在回调内部自重入 StopFindService(self) 无死锁，且同批后续条目不再回调
    {
        for (std::uint16_t inst = 1U; inst <= 3U; ++inst) {
            OfferRequest req{};
            req.id = ServiceInstanceId{"RadarSvc", inst, {1U, 0U}};
            AXON_EXPECT(sd.OfferService(req).HasValue());
        }
        axon::osal::SleepFor(axon::osal::Milliseconds(30));

        axon::osal::Mutex h_mtx{};
        FindHandle self_handle{};
        axon::osal::ConditionVariable done_cv{};
        std::atomic<int> call_count{0};
        bool stopped_ok = false;

        auto self_stop_cb = [&](ServiceAvailability, const DiscoveredServiceView&) {
            call_count.fetch_add(1, std::memory_order_relaxed);
            FindHandle h{};
            {
                axon::osal::LockGuard inner(h_mtx);
                h = self_handle;
            }
            const bool ok = sd.StopFindService(h).HasValue();
            {
                axon::osal::LockGuard inner(h_mtx);
                stopped_ok = ok;
            }
            done_cv.NotifyAll();
        };

        ServiceFilter wildcard{};
        wildcard.service_name = "RadarSvc";
        wildcard.instance_id = kAnyInstanceId;

        {
            axon::osal::LockGuard lock(h_mtx);
            auto fh_res = sd.StartFindService(wildcard, WrapFindCallback(self_stop_cb));
            AXON_EXPECT(fh_res.HasValue());
            self_handle = fh_res.Value();
        }

        {
            axon::osal::UniqueLock lock(h_mtx);
            AXON_EXPECT(done_cv.WaitFor(lock, axon::osal::Milliseconds(1000),
                                        [&stopped_ok]() noexcept { return stopped_ok; }));
        }
        axon::osal::SleepFor(axon::osal::Milliseconds(40));
        AXON_EXPECT(call_count.load(std::memory_order_acquire) == 1);
    }

    sd.Stop();
    sd.Stop();
    AXON_EXPECT(!sd.IsRunning());
    runtime.Stop();
}

void TestSdRedTeamHardeningConcurrentStopAndNoGhostUnavailable() {
    using namespace axon::soa;
    using namespace axon::soa::detail;

    axon::comm::CommRuntime runtime{};
    axon::comm::CommConfig ccfg{};
    AXON_EXPECT(runtime.Start(ccfg).HasValue());

    // 场景 1：并发 Stop() + StopFindService(h) 同步排空（零 UAF），且 "default" 与 "" 传输名互通
    {
        DiscoveryConfig dcfg{};
        dcfg.sd_transport_name = "default";
        dcfg.offer_interval_ms = 200U;
        dcfg.offer_ttl_ms = 1000U;
        dcfg.ttl_check_interval_ms = 50U;

        ServiceDiscovery sd{};
        AXON_EXPECT(sd.Start(runtime, dcfg).HasValue());

        axon::osal::Mutex gate_mtx{};
        axon::osal::ConditionVariable gate_cv{};
        bool cb_entered = false;
        bool allow_exit = false;
        std::atomic<bool> cb_exited{false};

        auto blocking_cb = [&](ServiceAvailability, const DiscoveredServiceView&) {
            {
                axon::osal::UniqueLock lock(gate_mtx);
                cb_entered = true;
                gate_cv.NotifyAll();
                gate_cv.Wait(lock, [&allow_exit]() noexcept { return allow_exit; });
            }
            cb_exited.store(true, std::memory_order_release);
        };

        ServiceFilter filter{};
        filter.service_name = "ConcurrentStopSvc";
        filter.instance_id = 1U;
        auto fh_res = sd.StartFindService(filter, WrapFindCallback(blocking_cb));
        AXON_EXPECT(fh_res.HasValue());
        axon::osal::SleepFor(axon::osal::Milliseconds(20));

        OfferRequest req{};
        req.id = ServiceInstanceId{"ConcurrentStopSvc", 1U, {1U, 0U}};
        req.transport_name = "";
        AXON_EXPECT(sd.OfferService(req).HasValue());

        {
            axon::osal::UniqueLock lock(gate_mtx);
            AXON_EXPECT(gate_cv.WaitFor(lock, axon::osal::Milliseconds(1000),
                                        [&cb_entered]() noexcept { return cb_entered; }));
        }

        std::atomic<bool> stop_done{false};
        std::atomic<bool> stop_find_done{false};
        axon::osal::Thread t_stop{};
        axon::osal::Thread t_stop_find{};
        axon::osal::ThreadConfig cfg1{};
        cfg1.name = "sd_cstop1";
        axon::osal::ThreadConfig cfg2{};
        cfg2.name = "sd_cstop2";

        AXON_EXPECT(t_stop
                        .Start(cfg1,
                               [&sd, &stop_done]() noexcept {
                                   sd.Stop();
                                   stop_done.store(true, std::memory_order_release);
                               })
                        .HasValue());
        axon::osal::SleepFor(axon::osal::Milliseconds(15));
        AXON_EXPECT(t_stop_find
                        .Start(cfg2,
                               [&sd, h = fh_res.Value(), &stop_find_done]() noexcept {
                                   const auto r = sd.StopFindService(h);
                                   AXON_ASSERT(r.HasValue());
                                   stop_find_done.store(true, std::memory_order_release);
                               })
                        .HasValue());

        axon::osal::SleepFor(axon::osal::Milliseconds(40));
        AXON_EXPECT(!stop_done.load(std::memory_order_acquire));
        AXON_EXPECT(!stop_find_done.load(std::memory_order_acquire));

        {
            axon::osal::LockGuard lock(gate_mtx);
            allow_exit = true;
        }
        gate_cv.NotifyAll();
        t_stop.Join();
        t_stop_find.Join();
        AXON_EXPECT(cb_exited.load(std::memory_order_acquire));
        AXON_EXPECT(stop_done.load(std::memory_order_acquire));
        AXON_EXPECT(stop_find_done.load(std::memory_order_acquire));
    }

    // 场景 2：槽位刚过 TTL 但尚未被 TTL 定时器巡检时注册 StartFindService -> 零幽灵 kUnavailable
    {
        DiscoveryConfig dcfg{};
        dcfg.offer_interval_ms = 50U;
        dcfg.offer_ttl_ms = 150U;
        dcfg.ttl_check_interval_ms = 500U;

        ServiceDiscovery sd{};
        AXON_EXPECT(sd.Start(runtime, dcfg).HasValue());

        axon::comm::QosPolicy sd_qos{};
        sd_qos.codec = axon::serde::CodecConfig::CompactBinary();
        auto raw_pub = runtime.CreatePublisher(kSdAnnounceTopic, sd_qos).Value();

        SdPacketView expiring{};
        expiring.kind = static_cast<std::uint8_t>(SdMessageKind::kOffer);
        expiring.instance_id = 1U;
        expiring.major_version = 1U;
        expiring.ttl_ms = 150U;
        expiring.heartbeat_hint_ms = 50U;
        expiring.offer_seq = 1U;
        expiring.provider_pid = 8888U;
        expiring.provider_epoch = 7777U;
        expiring.service_name = "ExpiringSvc";
        AXON_EXPECT(PublishRawSdPacket(raw_pub, expiring));

        axon::osal::SleepFor(axon::osal::Milliseconds(180));

        SdEventCollector ghost_check{};
        ServiceFilter filter{};
        filter.service_name = "ExpiringSvc";
        filter.instance_id = 1U;
        auto fh = sd.StartFindService(filter, ghost_check.AsCallback());
        AXON_EXPECT(fh.HasValue());

        axon::osal::SleepFor(axon::osal::Milliseconds(400));
        AXON_EXPECT(ghost_check.Snapshot().empty());

        AXON_EXPECT(sd.StopFindService(fh.Value()).HasValue());
        raw_pub.Stop();
        sd.Stop();
    }

    // 场景 3：同进程快速 Stop() + Start() 跨重启 provider_epoch 严格单调递增
    {
        DiscoveryConfig dcfg{};
        dcfg.offer_interval_ms = 100U;
        dcfg.offer_ttl_ms = 400U;
        dcfg.ttl_check_interval_ms = 40U;

        ServiceDiscovery obs{};
        AXON_EXPECT(obs.Start(runtime, dcfg).HasValue());
        SdEventCollector obs_events{};
        ServiceFilter filter{};
        filter.service_name = "RapidRestartSvc";
        filter.instance_id = 1U;
        auto obs_fh = obs.StartFindService(filter, obs_events.AsCallback());
        AXON_EXPECT(obs_fh.HasValue());
        axon::osal::SleepFor(axon::osal::Milliseconds(20));

        ServiceDiscovery srv{};
        OfferRequest req{};
        req.id = ServiceInstanceId{"RapidRestartSvc", 1U, {1U, 0U}};

        AXON_EXPECT(srv.Start(runtime, dcfg).HasValue());
        AXON_EXPECT(srv.OfferService(req).HasValue());
        AXON_EXPECT(obs_events.WaitCount(1U, 500));

        srv.Stop();
        AXON_EXPECT(srv.Start(runtime, dcfg).HasValue());
        AXON_EXPECT(srv.OfferService(req).HasValue());
        AXON_EXPECT(obs_events.WaitCount(3U, 500));

        auto snaps = obs_events.Snapshot();
        AXON_EXPECT(snaps.size() >= 3U);
        if (snaps.size() >= 3U) {
            AXON_EXPECT(snaps[0].availability == ServiceAvailability::kAvailable);
            AXON_EXPECT(snaps[1].availability == ServiceAvailability::kUnavailable);
            AXON_EXPECT(snaps[2].availability == ServiceAvailability::kAvailable);
            AXON_EXPECT(snaps[2].info.provider_epoch > snaps[0].info.provider_epoch);
        }

        srv.Stop();
        AXON_EXPECT(obs.StopFindService(obs_fh.Value()).HasValue());
        obs.Stop();
    }

    // 场景 4：max_local_offers / max_listeners 有界防 DoS + 槽位复用后超 16 监听者栈分批零丢通知
    {
        DiscoveryConfig cap_cfg{};
        cap_cfg.offer_interval_ms = 100U;
        cap_cfg.offer_ttl_ms = 400U;
        cap_cfg.ttl_check_interval_ms = 40U;
        cap_cfg.max_local_offers = 2U;
        cap_cfg.max_listeners = 2U;

        ServiceDiscovery cap_sd{};
        AXON_EXPECT(cap_sd.Start(runtime, cap_cfg).HasValue());

        OfferRequest r1{ServiceInstanceId{"CapSvc", 1U, {1U, 0U}}, "",
                        axon::serde::WireFormat::kCompactBinary};
        OfferRequest r2{ServiceInstanceId{"CapSvc", 2U, {1U, 0U}}, "",
                        axon::serde::WireFormat::kCompactBinary};
        OfferRequest r3{ServiceInstanceId{"CapSvc", 3U, {1U, 0U}}, "",
                        axon::serde::WireFormat::kCompactBinary};
        AXON_EXPECT(cap_sd.OfferService(r1).HasValue());
        AXON_EXPECT(cap_sd.OfferService(r2).HasValue());
        auto r3_res = cap_sd.OfferService(r3);
        AXON_EXPECT(!r3_res.HasValue() &&
                    r3_res.Error().code == axon::core::StatusCode::kUnavailable);

        ServiceFilter f{};
        f.service_name = "CapSvc";
        const FindServiceCallback noop{
            [](void*, ServiceAvailability, const DiscoveredServiceView&) {}, nullptr};
        AXON_EXPECT(cap_sd.StartFindService(f, noop).HasValue());
        AXON_EXPECT(cap_sd.StartFindService(f, noop).HasValue());
        auto l3_res = cap_sd.StartFindService(f, noop);
        AXON_EXPECT(!l3_res.HasValue() &&
                    l3_res.Error().code == axon::core::StatusCode::kUnavailable);
        cap_sd.Stop();

        // 槽位乱序复用 + 超 16 监听者（20 个）全量零丢通知验证
        DiscoveryConfig batch_cfg{};
        batch_cfg.offer_interval_ms = 100U;
        batch_cfg.offer_ttl_ms = 400U;
        batch_cfg.ttl_check_interval_ms = 40U;
        batch_cfg.max_listeners = 32U;

        ServiceDiscovery batch_sd{};
        AXON_EXPECT(batch_sd.Start(runtime, batch_cfg).HasValue());

        static constexpr std::size_t kListenerCount = 20U;
        std::atomic<std::size_t> avail_hits{0U};
        std::atomic<std::size_t> unavail_hits{0U};
        axon::osal::Mutex b_mtx{};
        axon::osal::ConditionVariable b_cv{};
        ServiceFilter bf{};
        bf.service_name = "BatchFanoutSvc";
        bf.instance_id = 1U;

        auto batch_cb = [&avail_hits, &unavail_hits, &b_mtx, &b_cv](
                            ServiceAvailability avail, const DiscoveredServiceView&) {
            if (avail == ServiceAvailability::kAvailable) {
                avail_hits.fetch_add(1U, std::memory_order_relaxed);
            } else if (avail == ServiceAvailability::kUnavailable) {
                unavail_hits.fetch_add(1U, std::memory_order_relaxed);
            }
            axon::osal::LockGuard lock(b_mtx);
            b_cv.NotifyAll();
        };

        // 先注册 5 个再注销前 3 个以打乱槽位内 handle 顺序，再补足至 20 个活跃监听者
        std::vector<FindHandle> handles{};
        for (std::size_t i = 0U; i < 5U; ++i) {
            auto h = batch_sd.StartFindService(bf, WrapFindCallback(batch_cb));
            AXON_EXPECT(h.HasValue());
            if (h.HasValue()) {
                handles.push_back(h.Value());
            }
        }
        for (std::size_t i = 0U; i < 3U && i < handles.size(); ++i) {
            AXON_EXPECT(batch_sd.StopFindService(handles[i]).HasValue());
        }
        for (std::size_t i = 0U; i < kListenerCount - 2U; ++i) {
            auto h = batch_sd.StartFindService(bf, WrapFindCallback(batch_cb));
            AXON_EXPECT(h.HasValue());
        }
        axon::osal::SleepFor(axon::osal::Milliseconds(30));

        OfferRequest bo{ServiceInstanceId{"BatchFanoutSvc", 1U, {1U, 0U}}, "",
                        axon::serde::WireFormat::kCompactBinary};
        auto boh = batch_sd.OfferService(bo);
        AXON_EXPECT(boh.HasValue());

        {
            axon::osal::UniqueLock lock(b_mtx);
            AXON_EXPECT(
                b_cv.WaitFor(lock, axon::osal::Milliseconds(1000), [&avail_hits]() noexcept {
                    return avail_hits.load(std::memory_order_acquire) == kListenerCount;
                }));
        }

        AXON_EXPECT(batch_sd.StopOfferService(boh.Value()).HasValue());
        {
            axon::osal::UniqueLock lock(b_mtx);
            AXON_EXPECT(
                b_cv.WaitFor(lock, axon::osal::Milliseconds(1000), [&unavail_hits]() noexcept {
                    return unavail_hits.load(std::memory_order_acquire) == kListenerCount;
                }));
        }
        batch_sd.Stop();
    }

    runtime.Stop();
}

/**
 * @brief 零堆回调分派验证上下文（全程仅使用原子变量与栈同步原语，绝不触发任何堆分配）。
 */
struct ZeroHeapDispatchProbe {
    std::string_view expected_service{};
    std::string_view expected_transport{};
    axon::osal::Mutex mutex{};
    axon::osal::ConditionVariable cv{};
    std::atomic<std::uint32_t> avail_count{0U};
    std::atomic<std::uint32_t> restarted_count{0U};
    std::atomic<std::uint32_t> unavail_count{0U};
    std::atomic<std::uint32_t> bad_view_count{0U};

    static void OnCallback(void* user_data, axon::soa::ServiceAvailability avail,
                           const axon::soa::DiscoveredServiceView& info) noexcept {
        auto* self = static_cast<ZeroHeapDispatchProbe*>(user_data);
        if (info.service_name != self->expected_service ||
            info.transport_name != self->expected_transport) {
            self->bad_view_count.fetch_add(1U, std::memory_order_relaxed);
        }
        if (avail == axon::soa::ServiceAvailability::kAvailable) {
            self->avail_count.fetch_add(1U, std::memory_order_release);
        } else if (avail == axon::soa::ServiceAvailability::kRestarted) {
            self->restarted_count.fetch_add(1U, std::memory_order_release);
        } else if (avail == axon::soa::ServiceAvailability::kUnavailable) {
            self->unavail_count.fetch_add(1U, std::memory_order_release);
        }
        axon::osal::LockGuard lock(self->mutex);
        self->cv.NotifyAll();
    }

    [[nodiscard]] bool WaitAvail(std::uint32_t target, std::int64_t timeout_ms) noexcept {
        axon::osal::UniqueLock lock(mutex);
        return cv.WaitFor(lock, axon::osal::Milliseconds(timeout_ms), [this, target]() noexcept {
            return avail_count.load(std::memory_order_acquire) >= target;
        });
    }

    [[nodiscard]] bool WaitRestarted(std::uint32_t target, std::int64_t timeout_ms) noexcept {
        axon::osal::UniqueLock lock(mutex);
        return cv.WaitFor(lock, axon::osal::Milliseconds(timeout_ms), [this, target]() noexcept {
            return restarted_count.load(std::memory_order_acquire) >= target;
        });
    }

    [[nodiscard]] bool WaitUnavail(std::uint32_t target, std::int64_t timeout_ms) noexcept {
        axon::osal::UniqueLock lock(mutex);
        return cv.WaitFor(lock, axon::osal::Milliseconds(timeout_ms), [this, target]() noexcept {
            return unavail_count.load(std::memory_order_acquire) >= target;
        });
    }
};

void TestHotPathZeroHeapAllocationsAndDrainingBudget() {
    using namespace axon::soa;
    using namespace axon::soa::detail;

    // 1. 超过 32B 的长字符串（绕过全部平台 SSO），验证基础热路径原语严格 0 堆分配
    const std::string long_service = "Chassis.AutonomousDriving.BrakeControlService_01";  // 48B
    const std::string long_transport = "shm_vehicle_control_plane_channel_alpha";        // 39B
    const std::string long_event = "WheelSpeedAndSlipAngleTelemetrySampleEvent_01";      // 45B
    const std::string long_field = "VehicleAutonomousDrivingActiveOperatingMode";        // 43B
    AXON_EXPECT(long_service.size() > 32U && long_transport.size() > 32U);
    AXON_EXPECT(long_event.size() > 32U && long_field.size() > 32U);

    const ServiceInstanceId long_id{long_service, 42U, {2U, 5U}};
    std::array<std::uint8_t, kSdMaxPacketBytes> wire{};
    RouteStackBuf route_buf{};
    E2EStateMachine sm(E2ESmConfig{2U, 1U, 2U, 4U});

    g_thread_alloc_count = 0U;
    g_track_thread_allocs = true;
    for (std::uint32_t seq = 1U; seq <= 32U; ++seq) {
        SdPacketView pkt{};
        pkt.kind = static_cast<std::uint8_t>(SdMessageKind::kOffer);
        pkt.wire_codec = static_cast<std::uint8_t>(axon::serde::WireFormat::kCompactBinary);
        pkt.instance_id = 42U;
        pkt.major_version = 2U;
        pkt.minor_version = 5U;
        pkt.ttl_ms = 2000U;
        pkt.heartbeat_hint_ms = 500U;
        pkt.offer_seq = seq;
        pkt.provider_pid = 12345U;
        pkt.provider_epoch = 999999ULL;
        pkt.service_name = long_service;
        pkt.transport_name = long_transport;

        auto enc = EncodeSdPacket(pkt, axon::core::ByteSpan(wire.data(), wire.size()));
        if (!enc.HasValue() ||
            !PatchSdOfferSeqInPlace(axon::core::ByteSpan(wire.data(), enc.Value()), seq + 1U)) {
            g_track_thread_allocs = false;
            AXON_EXPECT(false);
            return;
        }
        SdPacketView parsed{};
        if (!DecodeAndValidateSdPacket(axon::core::ConstByteSpan(wire.data(), enc.Value()), parsed)
                 .HasValue() ||
            parsed.service_name != long_service || parsed.transport_name != long_transport ||
            parsed.offer_seq != seq + 1U) {
            g_track_thread_allocs = false;
            AXON_EXPECT(false);
            return;
        }

        const std::string_view r1 = FormatRpcServiceName(long_id, route_buf);
        const std::string_view r2 = FormatOneWayTopic(long_id, long_event, route_buf);
        const std::string_view r3 = FormatEventTopic(long_id, long_event, route_buf);
        const std::string_view r4 = FormatFieldNotifierTopic(long_id, long_field, route_buf);
        const std::string_view r5 = FormatFieldGetterMethod(long_field, route_buf);
        const std::string_view r6 = FormatFieldSetterMethod(long_field, route_buf);
        if (r1.empty() || r2.empty() || r3.empty() || r4.empty() || r5.empty() || r6.empty()) {
            g_track_thread_allocs = false;
            AXON_EXPECT(false);
            return;
        }

        const auto st1 = sm.OnCheck(axon::comm::E2ECheckStatus::kOk);
        const auto st2 = sm.OnCheck(axon::comm::E2ECheckStatus::kError);
        AXON_ASSERT(st1 != E2ESmState::kNoData && st2 != E2ESmState::kNoData);
    }
    g_track_thread_allocs = false;
    AXON_EXPECT(g_thread_alloc_count == 0U);

    // 2. 全链路回调分派 + 初始快照 + 状态跃迁（上线/重启/StopOffer/TTL 过期）+ 稳态心跳全尺寸零堆验证
    //    同时使用 48B 长服务名与 39B 长传输名，彻底绕过全平台 SSO
    axon::comm::CommRuntime runtime{};
    axon::comm::CommConfig ccfg{};
    ccfg.default_transport_name = long_transport;
    axon::comm::TransportEntryConfig named_inproc{};
    named_inproc.name = long_transport;
    named_inproc.kind = axon::comm::TransportKind::kInProc;
    named_inproc.mode = axon::comm::TransportMode::kGeneral;
    ccfg.transports.push_back(named_inproc);
    AXON_EXPECT(runtime.Start(ccfg).HasValue());

    DiscoveryConfig dcfg{};
    dcfg.sd_transport_name = long_transport;
    dcfg.offer_interval_ms = 50U;
    dcfg.offer_ttl_ms = 180U;
    dcfg.ttl_check_interval_ms = 20U;

    ServiceDiscovery server_sd{};
    ServiceDiscovery client_sd{};
    AXON_EXPECT(server_sd.Start(runtime, dcfg).HasValue());
    AXON_EXPECT(client_sd.Start(runtime, dcfg).HasValue());

    axon::comm::QosPolicy raw_qos{};
    raw_qos.transport_name = long_transport;
    raw_qos.codec = axon::serde::CodecConfig::CompactBinary();
    auto raw_pub_res = runtime.CreatePublisher(kSdAnnounceTopic, raw_qos);
    AXON_EXPECT(raw_pub_res.HasValue());
    axon::comm::Publisher raw_pub = std::move(raw_pub_res.Value());

    ServiceFilter long_filter{};
    long_filter.service_name = long_service;
    long_filter.instance_id = 1U;
    long_filter.min_major = 1U;
    long_filter.min_minor = 0U;

    ZeroHeapDispatchProbe transition_probe{};
    transition_probe.expected_service = long_service;
    transition_probe.expected_transport = long_transport;
    auto fh_trans = client_sd.StartFindService(
        long_filter, FindServiceCallback{&ZeroHeapDispatchProbe::OnCallback, &transition_probe});
    AXON_EXPECT(fh_trans.HasValue());
    // 预热 EventLoop 队列，确保后续零堆窗口只测 SD 与回调分派本身
    axon::osal::SleepFor(axon::osal::Milliseconds(30));

    // 开启全局 + 当前线程堆分配守卫，覆盖：
    // (a) kAvailable 状态跃迁回调（48B service_name + 39B transport_name）
    // (b) 新监听者 StartFindService + DeliverInitialSnapshot 初始快照回调
    // (c) kRestarted 高 epoch 跃迁回调
    // (d) kUnavailable (StopOffer) 跃迁回调
    // (e) kAvailable + TTL 过期 kUnavailable 巡检驱逐回调
    ZeroHeapDispatchProbe init_snap_probe{};
    init_snap_probe.expected_service = long_service;
    init_snap_probe.expected_transport = long_transport;

    g_thread_alloc_count = 0U;
    g_global_alloc_count.store(0U, std::memory_order_release);
    g_track_thread_allocs = true;
    g_track_global_allocs.store(true, std::memory_order_release);

    SdPacketView pkt{};
    pkt.kind = static_cast<std::uint8_t>(SdMessageKind::kOffer);
    pkt.wire_codec = static_cast<std::uint8_t>(axon::serde::WireFormat::kCompactBinary);
    pkt.instance_id = 1U;
    pkt.major_version = 1U;
    pkt.minor_version = 0U;
    pkt.ttl_ms = 2000U;
    pkt.heartbeat_hint_ms = 50U;
    pkt.offer_seq = 1U;
    pkt.provider_pid = 4001U;
    pkt.provider_epoch = 10000U;
    pkt.service_name = long_service;
    pkt.transport_name = long_transport;

    // (a) kAvailable 状态跃迁
    const bool pub1_ok = PublishRawSdPacket(raw_pub, pkt);
    const bool got_avail = transition_probe.WaitAvail(1U, 1000);

    // (b) 已在线状态下注册新监听者 -> DeliverInitialSnapshot 异步初始快照回调
    auto fh_init = client_sd.StartFindService(
        long_filter, FindServiceCallback{&ZeroHeapDispatchProbe::OnCallback, &init_snap_probe});
    const bool got_init_snap = init_snap_probe.WaitAvail(1U, 1000);

    // (c) 高 epoch 重启 -> kRestarted 跃迁回调
    pkt.provider_epoch = 20000U;
    pkt.offer_seq = 1U;
    const bool pub2_ok = PublishRawSdPacket(raw_pub, pkt);
    const bool got_restarted =
        transition_probe.WaitRestarted(1U, 1000) && init_snap_probe.WaitRestarted(1U, 1000);

    // (d) 显式 kStopOffer -> kUnavailable 跃迁回调
    SdPacketView stop_pkt = pkt;
    stop_pkt.kind = static_cast<std::uint8_t>(SdMessageKind::kStopOffer);
    stop_pkt.ttl_ms = 0U;
    stop_pkt.heartbeat_hint_ms = 0U;
    stop_pkt.offer_seq = 2U;
    const bool pub3_ok = PublishRawSdPacket(raw_pub, stop_pkt);
    const bool got_stop_unavail =
        transition_probe.WaitUnavail(1U, 1000) && init_snap_probe.WaitUnavail(1U, 1000);

    // (e) 短 TTL 报文上线后崩溃 -> TTL 巡检驱逐触发 kUnavailable 回调
    pkt.provider_epoch = 30000U;
    pkt.ttl_ms = 160U;
    pkt.offer_seq = 1U;
    const bool pub4_ok = PublishRawSdPacket(raw_pub, pkt);
    const bool got_ttl_avail = transition_probe.WaitAvail(2U, 1000);
    const bool got_ttl_unavail = transition_probe.WaitUnavail(2U, 1000);

    g_track_global_allocs.store(false, std::memory_order_release);
    g_track_thread_allocs = false;

    const std::uint64_t dispatch_thread_allocs = g_thread_alloc_count;
    const std::uint64_t dispatch_global_allocs =
        g_global_alloc_count.load(std::memory_order_acquire);

    AXON_EXPECT(pub1_ok && pub2_ok && pub3_ok && pub4_ok);
    AXON_EXPECT(fh_init.HasValue());
    AXON_EXPECT(got_avail && got_init_snap && got_restarted && got_stop_unavail);
    AXON_EXPECT(got_ttl_avail && got_ttl_unavail);
    AXON_EXPECT(transition_probe.bad_view_count.load(std::memory_order_acquire) == 0U);
    AXON_EXPECT(init_snap_probe.bad_view_count.load(std::memory_order_acquire) == 0U);
    AXON_EXPECT(dispatch_thread_allocs == 0U);
    AXON_EXPECT(dispatch_global_allocs == 0U);

    // (f) 稳态周期心跳 + kFind 命中本地 Offer 即时回播（OnQueryFrame）+ 续租收包 + TTL 巡检 0 堆验证
    OfferRequest offer_req{};
    offer_req.id = ServiceInstanceId{long_service, 1U, {1U, 0U}};
    offer_req.transport_name = long_transport;
    auto oh = server_sd.OfferService(offer_req);
    AXON_EXPECT(oh.HasValue());
    AXON_EXPECT(transition_probe.WaitAvail(3U, 1000));

    auto qry_pub_res = runtime.CreatePublisher(kSdQueryTopic, raw_qos);
    AXON_EXPECT(qry_pub_res.HasValue());
    axon::comm::Publisher qry_pub = std::move(qry_pub_res.Value());

    const std::uint64_t pub_before = server_sd.SnapshotDiagnostics().offers_published;
    g_thread_alloc_count = 0U;
    g_global_alloc_count.store(0U, std::memory_order_release);
    g_track_thread_allocs = true;
    g_track_global_allocs.store(true, std::memory_order_release);

    SdPacketView query_pkt{};
    query_pkt.kind = static_cast<std::uint8_t>(SdMessageKind::kFind);
    query_pkt.instance_id = 1U;
    query_pkt.major_version = 1U;
    query_pkt.minor_version = 0U;
    query_pkt.service_name = long_service;
    query_pkt.transport_name = long_transport;
    const bool query_ok = PublishRawSdPacket(qry_pub, query_pkt);

    axon::osal::SleepFor(axon::osal::Milliseconds(180));
    const DiscoveryDiagnostics steady_diag = server_sd.SnapshotDiagnostics();

    g_track_global_allocs.store(false, std::memory_order_release);
    g_track_thread_allocs = false;

    AXON_EXPECT(query_ok);
    AXON_EXPECT(steady_diag.offers_published > pub_before);
    AXON_EXPECT(g_thread_alloc_count == 0U);
    AXON_EXPECT(g_global_alloc_count.load(std::memory_order_acquire) == 0U);

    qry_pub.Stop();

    AXON_EXPECT(server_sd.StopOfferService(oh.Value()).HasValue());
    AXON_EXPECT(client_sd.StopFindService(fh_trans.Value()).HasValue());
    if (fh_init.HasValue()) {
        AXON_EXPECT(client_sd.StopFindService(fh_init.Value()).HasValue());
    }
    raw_pub.Stop();
    client_sd.Stop();
    server_sd.Stop();

    // 3. 验证 kDraining 槽位计入 max_listeners 总预算：慢回调排空期间不可突破预留容量
    {
        DiscoveryConfig cap_cfg{};
        cap_cfg.sd_transport_name = long_transport;
        cap_cfg.offer_interval_ms = 200U;
        cap_cfg.offer_ttl_ms = 1000U;
        cap_cfg.ttl_check_interval_ms = 50U;
        cap_cfg.max_listeners = 1U;

        ServiceDiscovery sd{};
        AXON_EXPECT(sd.Start(runtime, cap_cfg).HasValue());

        axon::osal::Mutex gate_mtx{};
        axon::osal::ConditionVariable gate_cv{};
        bool entered = false;
        bool release_cb = false;

        auto slow_drain_cb = [&](ServiceAvailability, const DiscoveredServiceView&) {
            axon::osal::UniqueLock lock(gate_mtx);
            entered = true;
            gate_cv.NotifyAll();
            gate_cv.Wait(lock, [&release_cb]() noexcept { return release_cb; });
        };

        ServiceFilter f{};
        f.service_name = "DrainBudgetSvc";
        f.instance_id = 1U;
        auto h1 = sd.StartFindService(f, WrapFindCallback(slow_drain_cb));
        AXON_EXPECT(h1.HasValue());
        axon::osal::SleepFor(axon::osal::Milliseconds(20));

        OfferRequest r{};
        r.id = ServiceInstanceId{"DrainBudgetSvc", 1U, {1U, 0U}};
        r.transport_name = long_transport;
        AXON_EXPECT(sd.OfferService(r).HasValue());

        {
            axon::osal::UniqueLock lock(gate_mtx);
            AXON_EXPECT(gate_cv.WaitFor(lock, axon::osal::Milliseconds(1000),
                                        [&entered]() noexcept { return entered; }));
        }

        axon::osal::Thread stopper{};
        axon::osal::ThreadConfig tcfg{};
        tcfg.name = "sd_dbudget";
        AXON_EXPECT(stopper
                        .Start(tcfg,
                               [&sd, h = h1.Value()]() noexcept {
                                   const auto res = sd.StopFindService(h);
                                   AXON_ASSERT(res.HasValue());
                               })
                        .HasValue());
        axon::osal::SleepFor(axon::osal::Milliseconds(30));

        const FindServiceCallback noop{
            [](void*, ServiceAvailability, const DiscoveredServiceView&) {}, nullptr};
        auto h2 = sd.StartFindService(f, noop);
        AXON_EXPECT(!h2.HasValue() && h2.Error().code == axon::core::StatusCode::kUnavailable);

        {
            axon::osal::LockGuard lock(gate_mtx);
            release_cb = true;
        }
        gate_cv.NotifyAll();
        stopper.Join();

        auto h3 = sd.StartFindService(f, noop);
        AXON_EXPECT(h3.HasValue());
        if (h3.HasValue()) {
            AXON_EXPECT(sd.StopFindService(h3.Value()).HasValue());
        }
        sd.Stop();
    }

    runtime.Stop();
}

struct SkeletonAddReq {
    std::int32_t lhs{0};
    std::int32_t rhs{0};
    AXON_SERDE_FIELDS(lhs, rhs)
};

struct SkeletonAddResp {
    std::int32_t sum{0};
    AXON_SERDE_FIELDS(sum)
};

struct SkeletonAuthReq {
    std::uint32_t token{0U};
    AXON_SERDE_FIELDS(token)
};

struct SkeletonPing {
    std::uint32_t seq{0U};
    std::uint32_t value{0U};
    AXON_SERDE_FIELDS(seq, value)
};

class MockAccessController final : public axon::soa::IServiceAccessController {
public:
    bool IsAuthMethod(std::string_view method_name) const noexcept override {
        return method_name == "login";
    }

    axon::soa::AuthDecision Authorize(const axon::soa::AccessRequest& req) noexcept override {
        last_peer_id.store(req.peer_id, std::memory_order_relaxed);
        last_request_id.store(req.request_id, std::memory_order_relaxed);
        if (force_expired_peer.load(std::memory_order_relaxed) == req.peer_id) {
            return axon::soa::AuthDecision::kTokenExpired;
        }
        if (deny_perm_peer.load(std::memory_order_relaxed) == req.peer_id) {
            return axon::soa::AuthDecision::kNoPermission;
        }
        if (authorized_peer.load(std::memory_order_acquire) == req.peer_id && req.peer_id != 0U) {
            return axon::soa::AuthDecision::kAllow;
        }
        return axon::soa::AuthDecision::kIllegalToken;
    }

    void BindPeer(std::uint64_t peer_id) noexcept {
        authorized_peer.store(peer_id, std::memory_order_release);
    }

    std::atomic<std::uint64_t> authorized_peer{0U};
    std::atomic<std::uint64_t> force_expired_peer{0U};
    std::atomic<std::uint64_t> deny_perm_peer{0U};
    std::atomic<std::uint64_t> last_peer_id{0U};
    std::atomic<std::uint64_t> last_request_id{0U};
};

void TestSkeletonLifecycleMethodsAndThreadPoolDispatch() {
    using namespace axon::soa;

    // 1. 空骨架句柄防御行为
    ServiceSkeleton empty{};
    AXON_EXPECT(!empty.IsOffered());
    AXON_EXPECT(empty.Id().service_name.empty());
    auto empty_offer = empty.OfferService();
    AXON_EXPECT(!empty_offer.HasValue() &&
                empty_offer.Error().code == axon::core::StatusCode::kUnavailable);
    auto empty_stop_offer = empty.StopOfferService();
    AXON_EXPECT(!empty_stop_offer.HasValue() &&
                empty_stop_offer.Error().code == axon::core::StatusCode::kUnavailable);
    auto empty_reset = empty.ResetOfferInterval(axon::osal::Milliseconds(100));
    AXON_EXPECT(!empty_reset.HasValue() &&
                empty_reset.Error().code == axon::core::StatusCode::kUnavailable);
    empty.Stop();

    axon::comm::CommRuntime runtime{};
    ServiceDiscovery sd{};
    const ServiceInstanceId svc_id{"BrakeCtrlSvc", 2U, {1U, 3U}};

    // 2. 未启动 runtime/sd 时 Create 返回 kUnavailable
    auto uninit_res = ServiceSkeleton::Create(runtime, sd, svc_id);
    AXON_EXPECT(!uninit_res.HasValue() &&
                uninit_res.Error().code == axon::core::StatusCode::kUnavailable);

    axon::comm::CommConfig comm_cfg{};
    comm_cfg.io.worker_threads = 2U;
    AXON_EXPECT(runtime.Start(comm_cfg).HasValue());

    DiscoveryConfig sd_cfg{};
    sd_cfg.offer_interval_ms = 60U;
    sd_cfg.offer_ttl_ms = 300U;
    sd_cfg.ttl_check_interval_ms = 25U;
    sd_cfg.max_local_offers = 1U;
    AXON_EXPECT(sd.Start(runtime, sd_cfg).HasValue());

    // 非法身份与非法传输名被拒绝
    AXON_EXPECT(!ServiceSkeleton::Create(runtime, sd, ServiceInstanceId{"__bad", 1U, {1U, 0U}})
                     .HasValue());
    SkeletonOptions bad_opt{};
    bad_opt.rpc_qos.transport_name = "bad/transport";
    AXON_EXPECT(!ServiceSkeleton::Create(runtime, sd, svc_id, nullptr, bad_opt).HasValue());

    auto skel_res = ServiceSkeleton::Create(runtime, sd, svc_id);
    AXON_EXPECT(skel_res.HasValue());
    ServiceSkeleton skel = std::move(skel_res.Value());
    AXON_EXPECT(skel.Id() == svc_id);
    AXON_EXPECT(!skel.IsOffered());

    // 非法方法名与空回调拦截
    const auto bad_m_res = skel.RegisterMethod<SkeletonAddReq, SkeletonAddResp>(
        "__get_speed", [](const CallContext&, const SkeletonAddReq&) {
            return axon::core::Result<SkeletonAddResp>::Ok(SkeletonAddResp{0});
        });
    AXON_EXPECT(!bad_m_res.HasValue());
    AXON_EXPECT(!skel.RegisterRawMethod("raw_empty", nullptr).HasValue());
    AXON_EXPECT(!skel.RegisterOneWayMethod<SkeletonPing>("ow_empty", nullptr).HasValue());

    std::atomic<std::uint64_t> captured_peer{0U};
    std::atomic<std::uint64_t> captured_req_id{0U};
    std::atomic<bool> ctx_meta_ok{false};

    auto reg_add = skel.RegisterMethod<SkeletonAddReq, SkeletonAddResp>(
        "add", [&](const CallContext& ctx, const SkeletonAddReq& req) {
            captured_peer.store(ctx.peer_id, std::memory_order_relaxed);
            captured_req_id.store(ctx.request_id, std::memory_order_relaxed);
            const bool ok = (ctx.service_name == "BrakeCtrlSvc" && ctx.instance_id == 2U &&
                             ctx.version == ServiceVersion{1U, 3U} && ctx.method_name == "add");
            ctx_meta_ok.store(ok, std::memory_order_relaxed);
            if (req.lhs < 0) {
                return axon::core::Result<SkeletonAddResp>::Err(
                    MakeSoaError(axon::core::StatusCode::kInvalidArgument));
            }
            if (req.rhs < 0) {
                throw std::runtime_error("unexpected handler exception");
            }
            return axon::core::Result<SkeletonAddResp>::Ok(SkeletonAddResp{req.lhs + req.rhs});
        });
    AXON_EXPECT(reg_add.HasValue());
    // 重复注册返回 kAlreadyExists
    auto dup_add = skel.RegisterMethod<SkeletonAddReq, SkeletonAddResp>(
        "add", [](const CallContext&, const SkeletonAddReq&) {
            return axon::core::Result<SkeletonAddResp>::Ok(SkeletonAddResp{0});
        });
    AXON_EXPECT(!dup_add.HasValue() &&
                dup_add.Error().code == axon::core::StatusCode::kAlreadyExists);

    // Raw Method（正常与抛异常隔离）
    AXON_EXPECT(skel.RegisterRawMethod("raw_echo", [](axon::comm::RpcContext& ctx) {
                        if (ctx.RequestPayload().Empty()) {
                            throw std::runtime_error("raw boom");
                        }
                        AXON_EXPECT(ctx.Reply(ctx.RequestPayload()).HasValue());
                    })
                    .HasValue());

    // 慢 Handler 验证默认 ThreadPool 派发不阻塞 EventLoop 上的 SD
    axon::osal::Mutex slow_mtx{};
    axon::osal::ConditionVariable slow_cv{};
    bool slow_entered = false;
    bool slow_release = false;
    const auto reg_slow = skel.RegisterMethod<SkeletonAddReq, SkeletonAddResp>(
        "slow_op", [&](const CallContext&, const SkeletonAddReq& req) {
            {
                axon::osal::UniqueLock lock(slow_mtx);
                slow_entered = true;
                slow_cv.NotifyAll();
                slow_cv.Wait(lock, [&slow_release]() noexcept { return slow_release; });
            }
            return axon::core::Result<SkeletonAddResp>::Ok(SkeletonAddResp{req.lhs + req.rhs});
        });
    AXON_EXPECT(reg_slow.HasValue());

    // OneWay Method
    std::atomic<std::uint32_t> oneway_sum{0U};
    std::atomic<std::uint32_t> oneway_count{0U};
    AXON_EXPECT(skel.RegisterOneWayMethod<SkeletonPing>(
                        "fire_ping",
                        [&](const SkeletonPing& p) {
                            oneway_sum.fetch_add(p.value, std::memory_order_relaxed);
                            oneway_count.fetch_add(1U, std::memory_order_release);
                        })
                    .HasValue());

    detail::RouteStackBuf rpc_buf{};
    const std::string rpc_svc(detail::FormatRpcServiceName(svc_id, rpc_buf));
    detail::RouteStackBuf ow_buf{};
    const std::string ow_topic(detail::FormatOneWayTopic(svc_id, "fire_ping", ow_buf));

    auto cli_res = runtime.CreateRpcClient();
    auto ow_pub_res = runtime.CreateTypedPublisher<SkeletonPing>(ow_topic);
    AXON_EXPECT(cli_res.HasValue() && ow_pub_res.HasValue());
    auto cli = std::move(cli_res.Value());
    auto ow_pub = std::move(ow_pub_res.Value());

    // 未 Offer 前：StopOffer 返回 kNotOffered，RPC 返回 kUnavailable，OneWay 丢弃
    auto not_off = skel.StopOfferService();
    AXON_EXPECT(not_off.HasValue() && not_off.Value() == ServiceOpStatus::kNotOffered);
    auto pre_rpc = cli.TypedCall<SkeletonAddReq, SkeletonAddResp>(
        rpc_svc, "add", SkeletonAddReq{1, 2}, axon::osal::Milliseconds(500));
    AXON_EXPECT(!pre_rpc.HasValue() &&
                pre_rpc.Error().code == axon::core::StatusCode::kUnavailable);
    AXON_EXPECT(ow_pub.Publish(SkeletonPing{1U, 77U}).HasValue());
    axon::osal::SleepFor(axon::osal::Milliseconds(25));
    AXON_EXPECT(oneway_count.load(std::memory_order_acquire) == 0U);

    // 上线后：重复 Offer 返回 kAlreadyOffered，上线后再注册方法返回 kInvalidArgument
    auto off1 = skel.OfferService();
    AXON_EXPECT(off1.HasValue() && off1.Value() == ServiceOpStatus::kOk);
    AXON_EXPECT(skel.IsOffered());
    auto off2 = skel.OfferService();
    AXON_EXPECT(off2.HasValue() && off2.Value() == ServiceOpStatus::kAlreadyOffered);
    AXON_EXPECT(!skel.RegisterRawMethod("late_method", [](axon::comm::RpcContext&) {}).HasValue());

    // SD 槽位已满（max_local_offers=1）时，第二个骨架 Offer 返回 ServiceOpStatus::kResourceFailed
    auto skel2_res =
        ServiceSkeleton::Create(runtime, sd, ServiceInstanceId{"OverflowSvc", 1U, {1U, 0U}});
    AXON_EXPECT(skel2_res.HasValue());
    auto overflow_offer = skel2_res.Value().OfferService();
    AXON_EXPECT(overflow_offer.HasValue() &&
                overflow_offer.Value() == ServiceOpStatus::kResourceFailed);
    skel2_res.Value().Stop();

    // 正常 Typed RPC + 业务错误透传 + 异常隔离 + Raw Method + OneWay
    auto ok_rpc = cli.TypedCall<SkeletonAddReq, SkeletonAddResp>(
        rpc_svc, "add", SkeletonAddReq{19, 23}, axon::osal::Milliseconds(500));
    AXON_EXPECT(ok_rpc.HasValue() && ok_rpc.Value().sum == 42);
    AXON_EXPECT(captured_peer.load(std::memory_order_relaxed) != 0U);
    AXON_EXPECT(captured_req_id.load(std::memory_order_relaxed) != 0U);
    AXON_EXPECT(ctx_meta_ok.load(std::memory_order_relaxed));

    auto biz_err = cli.TypedCall<SkeletonAddReq, SkeletonAddResp>(
        rpc_svc, "add", SkeletonAddReq{-1, 5}, axon::osal::Milliseconds(500));
    AXON_EXPECT(!biz_err.HasValue() &&
                biz_err.Error().code == axon::core::StatusCode::kInvalidArgument);

    auto exc_err = cli.TypedCall<SkeletonAddReq, SkeletonAddResp>(
        rpc_svc, "add", SkeletonAddReq{1, -5}, axon::osal::Milliseconds(500));
    AXON_EXPECT(!exc_err.HasValue() &&
                exc_err.Error().code == axon::core::StatusCode::kInternalError);

    const std::array<std::uint8_t, 4U> raw_in{0x11U, 0x22U, 0x33U, 0x44U};
    std::array<std::uint8_t, 8U> raw_out{};
    auto raw_ok = cli.Call(rpc_svc, "raw_echo", axon::core::ConstByteSpan(raw_in.data(), 4U),
                           axon::core::ByteSpan(raw_out.data(), raw_out.size()),
                           axon::osal::Milliseconds(500));
    AXON_EXPECT(raw_ok.HasValue() && raw_ok.Value() == 4U && raw_out[0] == 0x11U &&
                raw_out[3] == 0x44U);
    auto raw_exc = cli.Call(rpc_svc, "raw_echo", axon::core::ConstByteSpan{},
                            axon::core::ByteSpan(raw_out.data(), raw_out.size()),
                            axon::osal::Milliseconds(500));
    AXON_EXPECT(!raw_exc.HasValue() &&
                raw_exc.Error().code == axon::core::StatusCode::kInternalError);

    AXON_EXPECT(ow_pub.Publish(SkeletonPing{2U, 99U}).HasValue());
    for (std::uint32_t i = 0U; i < 50U && oneway_count.load(std::memory_order_acquire) == 0U; ++i) {
        axon::osal::SleepFor(axon::osal::Milliseconds(5));
    }
    AXON_EXPECT(oneway_count.load(std::memory_order_acquire) == 1U &&
                oneway_sum.load(std::memory_order_relaxed) == 99U);

    // 慢 Handler 在 ThreadPool 阻塞期间，EventLoop 上的 ServiceDiscovery 仍可毫秒级发现服务
    std::atomic<bool> slow_done{false};
    const auto slow_async = cli.TypedAsyncCall<SkeletonAddReq, SkeletonAddResp>(
        rpc_svc, "slow_op", SkeletonAddReq{3, 4}, axon::osal::Milliseconds(1000),
        [&slow_done](axon::core::Result<SkeletonAddResp> r) {
            if (r.HasValue() && r.Value().sum == 7) {
                slow_done.store(true, std::memory_order_release);
            }
        });
    AXON_EXPECT(slow_async.HasValue());
    {
        axon::osal::UniqueLock lock(slow_mtx);
        AXON_EXPECT(slow_cv.WaitFor(lock, axon::osal::Milliseconds(500),
                                    [&slow_entered]() noexcept { return slow_entered; }));
    }

    std::atomic<bool> found_while_slow{false};
    auto find_cb = [&](ServiceAvailability avail, const DiscoveredServiceView& info) {
        if (avail == ServiceAvailability::kAvailable && info.service_name == "BrakeCtrlSvc") {
            found_while_slow.store(true, std::memory_order_release);
        }
    };
    ServiceFilter flt{};
    flt.service_name = "BrakeCtrlSvc";
    flt.instance_id = 2U;
    auto fh = sd.StartFindService(flt, WrapFindCallback(find_cb));
    AXON_EXPECT(fh.HasValue());
    for (std::uint32_t i = 0U; i < 40U && !found_while_slow.load(std::memory_order_acquire); ++i) {
        axon::osal::SleepFor(axon::osal::Milliseconds(5));
    }
    AXON_EXPECT(found_while_slow.load(std::memory_order_acquire));
    AXON_EXPECT(sd.StopFindService(fh.Value()).HasValue());

    {
        axon::osal::LockGuard lock(slow_mtx);
        slow_release = true;
    }
    slow_cv.NotifyAll();
    for (std::uint32_t i = 0U; i < 50U && !slow_done.load(std::memory_order_acquire); ++i) {
        axon::osal::SleepFor(axon::osal::Milliseconds(5));
    }
    AXON_EXPECT(slow_done.load(std::memory_order_acquire));

    // ResetOfferInterval 边界与正常调整
    AXON_EXPECT(!skel.ResetOfferInterval(axon::osal::Milliseconds(10)).HasValue());
    AXON_EXPECT(skel.ResetOfferInterval(axon::osal::Milliseconds(120)).HasValue());

    // StopOfferService 下线后拒绝 RPC，重新 Offer 后恢复
    auto stop_off = skel.StopOfferService();
    AXON_EXPECT(stop_off.HasValue() && stop_off.Value() == ServiceOpStatus::kOk);
    AXON_EXPECT(!skel.IsOffered());
    auto mid_rpc = cli.TypedCall<SkeletonAddReq, SkeletonAddResp>(
        rpc_svc, "add", SkeletonAddReq{1, 1}, axon::osal::Milliseconds(500));
    AXON_EXPECT(!mid_rpc.HasValue() &&
                mid_rpc.Error().code == axon::core::StatusCode::kUnavailable);
    AXON_EXPECT(skel.OfferService().HasValue());
    auto after_reoffer = cli.TypedCall<SkeletonAddReq, SkeletonAddResp>(
        rpc_svc, "add", SkeletonAddReq{10, 20}, axon::osal::Milliseconds(500));
    AXON_EXPECT(after_reoffer.HasValue() && after_reoffer.Value().sum == 30);

    skel.Stop();
    cli.Stop();
    ow_pub.Stop();
    sd.Stop();
    runtime.Stop();
}

void TestSkeletonAccessControlAuthFlow() {
    using namespace axon::soa;

    axon::comm::CommRuntime runtime{};
    AXON_EXPECT(runtime.Start().HasValue());
    ServiceDiscovery sd{};
    AXON_EXPECT(sd.Start(runtime).HasValue());

    auto acl = std::make_shared<MockAccessController>();
    const ServiceInstanceId svc_id{"AuthProtectedSvc", 1U, {1U, 0U}};
    auto skel_res = ServiceSkeleton::Create(runtime, sd, svc_id, acl);
    AXON_EXPECT(skel_res.HasValue());
    ServiceSkeleton skel = std::move(skel_res.Value());

    std::atomic<std::uint32_t> secret_calls{0U};
    std::atomic<std::uint32_t> raw_calls{0U};

    const auto reg_login = skel.RegisterMethod<SkeletonAuthReq, SkeletonAddResp>(
        "login", [acl](const CallContext& ctx, const SkeletonAuthReq& req) {
            if (req.token != 0xA5A5U) {
                return axon::core::Result<SkeletonAddResp>::Err(
                    MakeSoaError(axon::core::StatusCode::kUnauthorized));
            }
            acl->BindPeer(ctx.peer_id);
            return axon::core::Result<SkeletonAddResp>::Ok(SkeletonAddResp{1});
        });
    AXON_EXPECT(reg_login.HasValue());
    const auto reg_secret = skel.RegisterMethod<SkeletonAddReq, SkeletonAddResp>(
        "secret", [&secret_calls](const CallContext&, const SkeletonAddReq& req) {
            secret_calls.fetch_add(1U, std::memory_order_relaxed);
            return axon::core::Result<SkeletonAddResp>::Ok(SkeletonAddResp{req.lhs + req.rhs});
        });
    AXON_EXPECT(reg_secret.HasValue());
    AXON_EXPECT(skel.RegisterRawMethod("raw_secret", [&raw_calls](axon::comm::RpcContext& ctx) {
                        raw_calls.fetch_add(1U, std::memory_order_relaxed);
                        AXON_EXPECT(ctx.Reply(ctx.RequestPayload()).HasValue());
                    })
                    .HasValue());
    AXON_EXPECT(skel.OfferService().HasValue());

    detail::RouteStackBuf rpc_buf{};
    const std::string rpc_svc(detail::FormatRpcServiceName(svc_id, rpc_buf));

    auto cli1_res = runtime.CreateRpcClient();
    auto cli2_res = runtime.CreateRpcClient();
    AXON_EXPECT(cli1_res.HasValue() && cli2_res.HasValue());
    auto cli1 = std::move(cli1_res.Value());
    auto cli2 = std::move(cli2_res.Value());

    // 1. 未认证调用 secret -> kIllegalToken -> 短路返回 kUnauthorized（401），业务 Handler 0 执行
    auto r_illegal = cli1.TypedCall<SkeletonAddReq, SkeletonAddResp>(
        rpc_svc, "secret", SkeletonAddReq{1, 2}, axon::osal::Milliseconds(500));
    AXON_EXPECT(!r_illegal.HasValue() &&
                r_illegal.Error().code == axon::core::StatusCode::kUnauthorized);
    AXON_EXPECT(secret_calls.load(std::memory_order_relaxed) == 0U);
    const std::uint64_t cli1_peer = acl->last_peer_id.load(std::memory_order_relaxed);
    AXON_EXPECT(cli1_peer != 0U);

    // 2. 令牌过期 -> kTokenExpired -> 短路返回 kUnauthorized（401）
    acl->force_expired_peer.store(cli1_peer, std::memory_order_relaxed);
    auto r_expired = cli1.TypedCall<SkeletonAddReq, SkeletonAddResp>(
        rpc_svc, "secret", SkeletonAddReq{1, 2}, axon::osal::Milliseconds(500));
    AXON_EXPECT(!r_expired.HasValue() &&
                r_expired.Error().code == axon::core::StatusCode::kUnauthorized);
    AXON_EXPECT(secret_calls.load(std::memory_order_relaxed) == 0U);
    acl->force_expired_peer.store(0U, std::memory_order_relaxed);

    // 3. 无权限 -> kNoPermission -> 短路返回 kPermissionDenied（403）
    acl->deny_perm_peer.store(cli1_peer, std::memory_order_relaxed);
    auto r_denied = cli1.TypedCall<SkeletonAddReq, SkeletonAddResp>(
        rpc_svc, "secret", SkeletonAddReq{1, 2}, axon::osal::Milliseconds(500));
    AXON_EXPECT(!r_denied.HasValue() &&
                r_denied.Error().code == axon::core::StatusCode::kPermissionDenied);
    AXON_EXPECT(secret_calls.load(std::memory_order_relaxed) == 0U);
    acl->deny_perm_peer.store(0U, std::memory_order_relaxed);

    // 4. 认证方法 login 跳过前置 Authorize 并按 peer_id 绑定会话
    auto r_login = cli1.TypedCall<SkeletonAuthReq, SkeletonAddResp>(
        rpc_svc, "login", SkeletonAuthReq{0xA5A5U}, axon::osal::Milliseconds(500));
    AXON_EXPECT(r_login.HasValue() && r_login.Value().sum == 1);

    // 5. 认证后的 cli1 调用 secret 与 raw_secret 均放行；未认证的 cli2 仍被 401 拒绝
    auto r_ok = cli1.TypedCall<SkeletonAddReq, SkeletonAddResp>(
        rpc_svc, "secret", SkeletonAddReq{7, 8}, axon::osal::Milliseconds(500));
    AXON_EXPECT(r_ok.HasValue() && r_ok.Value().sum == 15);
    AXON_EXPECT(secret_calls.load(std::memory_order_relaxed) == 1U);

    const std::uint8_t byte_in = 0x5AU;
    std::uint8_t byte_out = 0U;
    auto r_raw_ok = cli1.Call(rpc_svc, "raw_secret", axon::core::ConstByteSpan(&byte_in, 1U),
                              axon::core::ByteSpan(&byte_out, 1U), axon::osal::Milliseconds(500));
    AXON_EXPECT(r_raw_ok.HasValue() && r_raw_ok.Value() == 1U && byte_out == 0x5AU);
    AXON_EXPECT(raw_calls.load(std::memory_order_relaxed) == 1U);

    auto r_cli2 = cli2.TypedCall<SkeletonAddReq, SkeletonAddResp>(
        rpc_svc, "secret", SkeletonAddReq{1, 2}, axon::osal::Milliseconds(500));
    AXON_EXPECT(!r_cli2.HasValue() && r_cli2.Error().code == axon::core::StatusCode::kUnauthorized);
    AXON_EXPECT(secret_calls.load(std::memory_order_relaxed) == 1U);

    skel.Stop();
    cli1.Stop();
    cli2.Stop();
    sd.Stop();
    runtime.Stop();
}

void TestSkeletonOneWayE2EAndStopDrain() {
    using namespace axon::soa;

    axon::comm::CommRuntime runtime{};
    AXON_EXPECT(runtime.Start().HasValue());
    ServiceDiscovery sd{};
    AXON_EXPECT(sd.Start(runtime).HasValue());

    const ServiceInstanceId svc_id{"SafetyBrakeSvc", 1U, {1U, 0U}};
    auto skel_res = ServiceSkeleton::Create(runtime, sd, svc_id);
    AXON_EXPECT(skel_res.HasValue());
    ServiceSkeleton skel = std::move(skel_res.Value());

    // 1. OneWay 入站 E2E 正常与异常上报
    axon::comm::QosPolicy e2e_qos{};
    e2e_qos.e2e.enabled = true;
    e2e_qos.e2e.data_id = 0x4242U;
    e2e_qos.e2e.max_delta_counter = 1U;

    std::atomic<std::uint32_t> good_count{0U};
    std::atomic<std::uint32_t> err_count{0U};
    std::atomic<std::uint32_t> err_data_id{0U};
    std::atomic<std::uint8_t> err_status{0U};
    std::atomic<bool> err_topic_ok{false};

    struct E2ECapture {
        std::atomic<std::uint32_t>* count{nullptr};
        std::atomic<std::uint32_t>* data_id{nullptr};
        std::atomic<std::uint8_t>* status{nullptr};
        std::atomic<bool>* topic_ok{nullptr};
        std::string expected_topic{};
    };

    detail::RouteStackBuf ow_buf{};
    const std::string ow_topic(detail::FormatOneWayTopic(svc_id, "brake_cmd", ow_buf));

    E2ECapture cap{&err_count, &err_data_id, &err_status, &err_topic_ok, ow_topic};
    E2EErrorCallback e2e_cb{};
    e2e_cb.fn = [](void* ud, const E2EErrorView& view) {
        auto* c = static_cast<E2ECapture*>(ud);
        c->data_id->store(view.data_id, std::memory_order_relaxed);
        c->status->store(static_cast<std::uint8_t>(view.status), std::memory_order_relaxed);
        c->topic_ok->store(view.topic_or_event == c->expected_topic, std::memory_order_relaxed);
        c->count->fetch_add(1U, std::memory_order_release);
    };
    e2e_cb.user_data = &cap;
    skel.SetE2EErrorHandler(e2e_cb);

    AXON_EXPECT(skel.RegisterOneWayMethod<SkeletonPing>(
                        "brake_cmd",
                        [&good_count](const SkeletonPing&) {
                            good_count.fetch_add(1U, std::memory_order_release);
                        },
                        e2e_qos)
                    .HasValue());

    // 2. 外部 Stop() 同步排空在途 Handler，及回调内自重入 Stop() 不死锁
    axon::osal::Mutex gate_mtx{};
    axon::osal::ConditionVariable gate_cv{};
    bool handler_entered = false;
    bool release_handler = false;
    std::atomic<bool> handler_finished{false};

    const auto reg_block = skel.RegisterMethod<SkeletonAddReq, SkeletonAddResp>(
        "blocking_drain", [&](const CallContext&, const SkeletonAddReq& req) {
            {
                axon::osal::UniqueLock lock(gate_mtx);
                handler_entered = true;
                gate_cv.NotifyAll();
                gate_cv.Wait(lock, [&release_handler]() noexcept { return release_handler; });
            }
            handler_finished.store(true, std::memory_order_release);
            return axon::core::Result<SkeletonAddResp>::Ok(SkeletonAddResp{req.lhs + req.rhs});
        });
    AXON_EXPECT(reg_block.HasValue());
    AXON_EXPECT(skel.OfferService().HasValue());

    auto valid_pub = runtime.CreateTypedPublisher<SkeletonPing>(ow_topic, e2e_qos);
    axon::comm::QosPolicy bad_e2e_qos{};
    bad_e2e_qos.e2e.enabled = true;
    bad_e2e_qos.e2e.data_id = 0x9999U;  // 错误 DataID 触发 E2E kError
    auto bad_pub = runtime.CreateTypedPublisher<SkeletonPing>(ow_topic, bad_e2e_qos);
    AXON_EXPECT(valid_pub.HasValue() && bad_pub.HasValue());

    AXON_EXPECT(valid_pub.Value().Publish(SkeletonPing{1U, 10U}).HasValue());
    for (std::uint32_t i = 0U; i < 40U && good_count.load(std::memory_order_acquire) == 0U; ++i) {
        axon::osal::SleepFor(axon::osal::Milliseconds(5));
    }
    AXON_EXPECT(good_count.load(std::memory_order_acquire) == 1U);
    AXON_EXPECT(err_count.load(std::memory_order_acquire) == 0U);

    AXON_EXPECT(bad_pub.Value().Publish(SkeletonPing{2U, 20U}).HasValue());
    for (std::uint32_t i = 0U; i < 40U && err_count.load(std::memory_order_acquire) == 0U; ++i) {
        axon::osal::SleepFor(axon::osal::Milliseconds(5));
    }
    AXON_EXPECT(err_count.load(std::memory_order_acquire) == 1U);
    AXON_EXPECT(good_count.load(std::memory_order_acquire) == 1U);
    AXON_EXPECT(err_data_id.load(std::memory_order_relaxed) == 0x4242U);
    AXON_EXPECT(err_status.load(std::memory_order_relaxed) ==
                static_cast<std::uint8_t>(axon::comm::E2ECheckStatus::kError));
    AXON_EXPECT(err_topic_ok.load(std::memory_order_relaxed));

    // 外部 Stop() 必须等待在途 blocking_drain Handler 完成才返回
    detail::RouteStackBuf rpc_buf{};
    const std::string rpc_svc(detail::FormatRpcServiceName(svc_id, rpc_buf));
    auto cli = runtime.CreateRpcClient().Value();
    const auto async_blk = cli.TypedAsyncCall<SkeletonAddReq, SkeletonAddResp>(
        rpc_svc, "blocking_drain", SkeletonAddReq{1, 2}, axon::osal::Milliseconds(1000),
        [](axon::core::Result<SkeletonAddResp>) {});
    AXON_EXPECT(async_blk.HasValue());
    {
        axon::osal::UniqueLock lock(gate_mtx);
        AXON_EXPECT(gate_cv.WaitFor(lock, axon::osal::Milliseconds(500),
                                    [&handler_entered]() noexcept { return handler_entered; }));
    }

    std::atomic<bool> stop_returned{false};
    axon::osal::Thread stopper{};
    axon::osal::ThreadConfig tcfg{};
    tcfg.name = "skel_stop";
    AXON_EXPECT(stopper
                    .Start(tcfg,
                           [&skel, &stop_returned]() noexcept {
                               skel.Stop();
                               stop_returned.store(true, std::memory_order_release);
                           })
                    .HasValue());
    axon::osal::SleepFor(axon::osal::Milliseconds(30));
    AXON_EXPECT(!stop_returned.load(std::memory_order_acquire));

    {
        axon::osal::LockGuard lock(gate_mtx);
        release_handler = true;
    }
    gate_cv.NotifyAll();
    stopper.Join();
    AXON_EXPECT(stop_returned.load(std::memory_order_acquire));
    AXON_EXPECT(handler_finished.load(std::memory_order_acquire));

    // 3. 回调内自重入调用 Stop() 不死锁
    const ServiceInstanceId self_id{"SelfStopSvc", 1U, {1U, 0U}};
    auto self_skel_res = ServiceSkeleton::Create(runtime, sd, self_id);
    AXON_EXPECT(self_skel_res.HasValue());
    ServiceSkeleton self_skel = std::move(self_skel_res.Value());
    std::atomic<bool> self_stopped{false};
    const auto reg_self = self_skel.RegisterMethod<SkeletonAddReq, SkeletonAddResp>(
        "suicide", [&self_skel, &self_stopped](const CallContext&, const SkeletonAddReq&) {
            self_skel.Stop();
            self_stopped.store(true, std::memory_order_release);
            return axon::core::Result<SkeletonAddResp>::Ok(SkeletonAddResp{9});
        });
    AXON_EXPECT(reg_self.HasValue());
    AXON_EXPECT(self_skel.OfferService().HasValue());
    detail::RouteStackBuf self_buf{};
    const std::string self_rpc_svc(detail::FormatRpcServiceName(self_id, self_buf));
    auto r_self = cli.TypedCall<SkeletonAddReq, SkeletonAddResp>(
        self_rpc_svc, "suicide", SkeletonAddReq{1, 1}, axon::osal::Milliseconds(500));
    AXON_EXPECT(r_self.HasValue() && r_self.Value().sum == 9);
    AXON_EXPECT(self_stopped.load(std::memory_order_acquire));
    AXON_EXPECT(!self_skel.IsOffered());

    cli.Stop();
    valid_pub.Value().Stop();
    bad_pub.Value().Stop();
    sd.Stop();
    runtime.Stop();
}

void TestSkeletonHotPathZeroHeapGuard() {
    using namespace axon::soa;

    // 所有服务名/方法名/OneWay 名均 > 32B，彻底绕过全平台 SSO
    const std::string long_svc = "LongZeroHeapAutomotiveSkeletonService_1234567890";
    const std::string long_method = "LongZeroHeapComputeTorqueMethod_1234567890";
    const std::string long_oneway = "LongZeroHeapBrakeAlertOneWay_1234567890";
    AXON_EXPECT(long_svc.size() > 32U && long_method.size() > 32U && long_oneway.size() > 32U);

    axon::comm::CommConfig cfg{};
    cfg.io.worker_threads = 2U;
    axon::comm::CommRuntime runtime{};
    AXON_EXPECT(runtime.Start(cfg).HasValue());

    ServiceDiscovery sd{};
    DiscoveryConfig sd_cfg{};
    sd_cfg.offer_interval_ms = 5000U;
    sd_cfg.offer_ttl_ms = 20000U;
    sd_cfg.ttl_check_interval_ms = 5000U;
    AXON_EXPECT(sd.Start(runtime, sd_cfg).HasValue());

    auto acl = std::make_shared<MockAccessController>();
    const ServiceInstanceId svc_id{long_svc, 1U, {1U, 0U}};
    SkeletonOptions opt{};
    opt.handler_dispatch_mode = axon::comm::DispatchMode::kThreadPool;
    auto skel_res = ServiceSkeleton::Create(runtime, sd, svc_id, acl, opt);
    AXON_EXPECT(skel_res.HasValue());
    ServiceSkeleton skel = std::move(skel_res.Value());

    const auto reg_long = skel.RegisterMethod<SkeletonAddReq, SkeletonAddResp>(
        long_method, [](const CallContext&, const SkeletonAddReq& req) {
            return axon::core::Result<SkeletonAddResp>::Ok(SkeletonAddResp{req.lhs + req.rhs});
        });
    AXON_EXPECT(reg_long.HasValue());

    axon::comm::QosPolicy e2e_qos{};
    e2e_qos.e2e.enabled = true;
    e2e_qos.e2e.data_id = 0x7777U;
    e2e_qos.e2e.max_delta_counter = 1U;
    std::atomic<std::uint32_t> ow_ok_cnt{0U};
    std::atomic<std::uint32_t> ow_err_cnt{0U};
    E2EErrorCallback e2e_cb{
        [](void* ud, const E2EErrorView&) {
            static_cast<std::atomic<std::uint32_t>*>(ud)->fetch_add(1U, std::memory_order_release);
        },
        &ow_err_cnt};
    skel.SetE2EErrorHandler(e2e_cb);
    AXON_EXPECT(skel.RegisterOneWayMethod<SkeletonPing>(
                        long_oneway,
                        [&ow_ok_cnt](const SkeletonPing&) {
                            ow_ok_cnt.fetch_add(1U, std::memory_order_release);
                        },
                        e2e_qos)
                    .HasValue());
    AXON_EXPECT(skel.OfferService().HasValue());

    detail::RouteStackBuf rpc_buf{};
    const std::string rpc_svc(detail::FormatRpcServiceName(svc_id, rpc_buf));
    detail::RouteStackBuf ow_buf{};
    const std::string ow_topic(detail::FormatOneWayTopic(svc_id, long_oneway, ow_buf));

    auto cli = runtime.CreateRpcClient().Value();
    auto ok_pub = runtime.CreateTypedPublisher<SkeletonPing>(ow_topic, e2e_qos).Value();
    axon::comm::QosPolicy bad_qos = e2e_qos;
    bad_qos.e2e.data_id = 0x8888U;
    auto bad_pub = runtime.CreateTypedPublisher<SkeletonPing>(ow_topic, bad_qos).Value();

    // 预热一次（完成首次探测与 peer_id 获取）
    auto warm = cli.TypedCall<SkeletonAddReq, SkeletonAddResp>(
        rpc_svc, long_method, SkeletonAddReq{1, 2}, axon::osal::Milliseconds(500));
    AXON_EXPECT(!warm.HasValue() && warm.Error().code == axon::core::StatusCode::kUnauthorized);
    const std::uint64_t peer_id = acl->last_peer_id.load(std::memory_order_relaxed);
    AXON_EXPECT(peer_id != 0U);
    acl->BindPeer(peer_id);
    auto warm_ok = cli.TypedCall<SkeletonAddReq, SkeletonAddResp>(
        rpc_svc, long_method, SkeletonAddReq{2, 3}, axon::osal::Milliseconds(500));
    AXON_EXPECT(warm_ok.HasValue() && warm_ok.Value().sum == 5);
    AXON_EXPECT(ok_pub.Publish(SkeletonPing{1U, 1U}).HasValue());
    for (std::uint32_t i = 0U; i < 40U && ow_ok_cnt.load(std::memory_order_acquire) == 0U; ++i) {
        axon::osal::SleepFor(axon::osal::Milliseconds(5));
    }

    // 开启全局 operator new 零堆守卫：覆盖正常 RPC、401/403 短路、OneWay 正常与 E2E 异常上报
    g_global_alloc_count.store(0U, std::memory_order_release);
    g_track_global_allocs.store(true, std::memory_order_release);

    for (std::uint32_t i = 0U; i < 10U; ++i) {
        auto r = cli.TypedCall<SkeletonAddReq, SkeletonAddResp>(
            rpc_svc, long_method, SkeletonAddReq{static_cast<std::int32_t>(i), 10},
            axon::osal::Milliseconds(500));
        AXON_EXPECT(r.HasValue() && r.Value().sum == static_cast<std::int32_t>(i) + 10);
    }

    acl->deny_perm_peer.store(peer_id, std::memory_order_relaxed);
    for (std::uint32_t i = 0U; i < 4U; ++i) {
        auto r = cli.TypedCall<SkeletonAddReq, SkeletonAddResp>(
            rpc_svc, long_method, SkeletonAddReq{1, 1}, axon::osal::Milliseconds(500));
        AXON_EXPECT(!r.HasValue() && r.Error().code == axon::core::StatusCode::kPermissionDenied);
    }
    acl->deny_perm_peer.store(0U, std::memory_order_relaxed);

    const std::uint32_t target_ok = ow_ok_cnt.load(std::memory_order_acquire) + 5U;
    const std::uint32_t target_err = ow_err_cnt.load(std::memory_order_acquire) + 5U;
    for (std::uint32_t i = 0U; i < 5U; ++i) {
        AXON_EXPECT(ok_pub.Publish(SkeletonPing{i + 10U, i}).HasValue());
        AXON_EXPECT(bad_pub.Publish(SkeletonPing{i + 20U, i}).HasValue());
    }
    for (std::uint32_t i = 0U;
         i < 80U && (ow_ok_cnt.load(std::memory_order_acquire) < target_ok ||
                     ow_err_cnt.load(std::memory_order_acquire) < target_err);
         ++i) {
        axon::osal::SleepFor(axon::osal::Milliseconds(5));
    }

    g_track_global_allocs.store(false, std::memory_order_release);
    const std::uint64_t hot_allocs = g_global_alloc_count.load(std::memory_order_acquire);
    AXON_EXPECT(ow_ok_cnt.load(std::memory_order_acquire) >= target_ok);
    AXON_EXPECT(ow_err_cnt.load(std::memory_order_acquire) >= target_err);
    AXON_EXPECT(hot_allocs == 0U);

    skel.Stop();
    cli.Stop();
    ok_pub.Stop();
    bad_pub.Stop();
    sd.Stop();
    runtime.Stop();
}

struct LargeZeroHeapResp {
    std::uint32_t tag{0U};
    std::array<std::uint8_t, 8192U> payload{};
    AXON_SERDE_FIELDS(tag, payload)
};

void TestSkeletonLargePayloadZeroHeapAndEdgeCases() {
    using namespace axon::soa;

    // 1. >4KB 大载荷两阶段零拷贝（LoanReplyBuffer -> CommitReply）全尺寸零堆守卫 + SomeIp
    axon::comm::CommConfig cfg{};
    cfg.io.worker_threads = 2U;
    axon::comm::CommRuntime runtime{};
    AXON_EXPECT(runtime.Start(cfg).HasValue());
    AXON_EXPECT(runtime.AddTransport("domain_b", axon::comm::TransportKind::kInProc).HasValue());

    ServiceDiscovery sd{};
    DiscoveryConfig sd_cfg{};
    sd_cfg.offer_interval_ms = 5000U;
    sd_cfg.offer_ttl_ms = 20000U;
    sd_cfg.ttl_check_interval_ms = 5000U;
    AXON_EXPECT(sd.Start(runtime, sd_cfg).HasValue());

    const ServiceInstanceId svc_id{"SomeIpLargeFrameService_12345678901234567890", 1U, {1U, 0U}};
    SkeletonOptions opt{};
    opt.rpc_qos.codec = axon::serde::CodecConfig::SomeIp();
    opt.handler_dispatch_mode = axon::comm::DispatchMode::kThreadPool;
    auto skel_res = ServiceSkeleton::Create(runtime, sd, svc_id, nullptr, opt);
    AXON_EXPECT(skel_res.HasValue());
    ServiceSkeleton skel = std::move(skel_res.Value());

    const auto reg_big = skel.RegisterMethod<SkeletonAddReq, LargeZeroHeapResp>(
        "fetch_large_frame_12345678901234567890",
        [](const CallContext&, const SkeletonAddReq& req) {
            LargeZeroHeapResp resp{};
            resp.tag = static_cast<std::uint32_t>(req.lhs + req.rhs);
            resp.payload[0] = 0xAAU;
            resp.payload[8191U] = 0x55U;
            return axon::core::Result<LargeZeroHeapResp>::Ok(resp);
        });
    AXON_EXPECT(reg_big.HasValue());

    // OneWay 边界校验：非法保留前缀、传输域失配、重复注册、畸形帧静默丢弃
    AXON_EXPECT(!skel.RegisterOneWayMethod<SkeletonPing>("__bad_ow", [](const SkeletonPing&) {})
                     .HasValue());
    axon::comm::QosPolicy mismatch_qos{};
    mismatch_qos.transport_name = "domain_b";
    auto ow_mismatch = skel.RegisterOneWayMethod<SkeletonPing>(
        "ow_bad_domain", [](const SkeletonPing&) {}, mismatch_qos);
    AXON_EXPECT(!ow_mismatch.HasValue() &&
                ow_mismatch.Error().code == axon::core::StatusCode::kInvalidArgument);

    std::atomic<std::uint32_t> ow_valid_cnt{0U};
    auto ow_ok = skel.RegisterOneWayMethod<SkeletonPing>(
        "ow_someip",
        [&ow_valid_cnt](const SkeletonPing&) {
            ow_valid_cnt.fetch_add(1U, std::memory_order_release);
        });
    AXON_EXPECT(ow_ok.HasValue());
    auto ow_dup = skel.RegisterOneWayMethod<SkeletonPing>("ow_someip", [](const SkeletonPing&) {});
    AXON_EXPECT(!ow_dup.HasValue() &&
                ow_dup.Error().code == axon::core::StatusCode::kAlreadyExists);

    // 未 Offer 前 ResetOfferInterval 返回 kUnavailable；超大间隔溢出返回 kInvalidArgument
    auto reset_pre = skel.ResetOfferInterval(axon::osal::Milliseconds(100));
    AXON_EXPECT(!reset_pre.HasValue() &&
                reset_pre.Error().code == axon::core::StatusCode::kUnavailable);
    const std::int64_t overflow_ms =
        static_cast<std::int64_t>(detail::kMaxOfferIntervalMs) + 10;
    auto reset_over = skel.ResetOfferInterval(axon::osal::Milliseconds(overflow_ms));
    AXON_EXPECT(!reset_over.HasValue() &&
                reset_over.Error().code == axon::core::StatusCode::kInvalidArgument);

    AXON_EXPECT(skel.OfferService().HasValue());
    // 上线后注册 OneWay 返回 kInvalidArgument
    AXON_EXPECT(!skel.RegisterOneWayMethod<SkeletonPing>("ow_late", [](const SkeletonPing&) {})
                     .HasValue());

    // 跨传输域骨架 OfferService 返回 Err(kInvalidArgument)
    SkeletonOptions domain_b_opt{};
    domain_b_opt.rpc_qos.transport_name = "domain_b";
    auto domain_b_skel = ServiceSkeleton::Create(
        runtime, sd, ServiceInstanceId{"WrongDomainSvc", 1U, {1U, 0U}}, nullptr, domain_b_opt);
    AXON_EXPECT(domain_b_skel.HasValue());
    auto bad_domain_offer = domain_b_skel.Value().OfferService();
    AXON_EXPECT(!bad_domain_offer.HasValue() &&
                bad_domain_offer.Error().code == axon::core::StatusCode::kInvalidArgument);
    domain_b_skel.Value().Stop();

    detail::RouteStackBuf rpc_buf{};
    const std::string rpc_svc(detail::FormatRpcServiceName(svc_id, rpc_buf));
    axon::comm::QosPolicy cli_qos{};
    cli_qos.codec = axon::serde::CodecConfig::SomeIp();
    auto cli = runtime.CreateRpcClient(cli_qos).Value();

    // 畸形截断 RPC 载荷返回反序列化错误，畸形 OneWay 载荷静默丢弃
    const std::array<std::uint8_t, 2U> trunc_bytes{0x01U, 0x02U};
    std::array<std::uint8_t, 16U> err_out{};
    auto bad_rpc = cli.Call(rpc_svc, "fetch_large_frame_12345678901234567890",
                            axon::core::ConstByteSpan(trunc_bytes.data(), trunc_bytes.size()),
                            axon::core::ByteSpan(err_out.data(), err_out.size()),
                            axon::osal::Milliseconds(500));
    AXON_EXPECT(!bad_rpc.HasValue() &&
                (bad_rpc.Error().code == axon::core::StatusCode::kBufferTooSmall ||
                 bad_rpc.Error().code == axon::core::StatusCode::kSerializationFailed));

    detail::RouteStackBuf ow_buf{};
    const std::string ow_topic(detail::FormatOneWayTopic(svc_id, "ow_someip", ow_buf));
    auto raw_ow_pub = runtime.CreatePublisher(ow_topic).Value();
    AXON_EXPECT(raw_ow_pub.Publish(axon::core::ConstByteSpan(trunc_bytes.data(), 2U)).HasValue());
    axon::osal::SleepFor(axon::osal::Milliseconds(25));
    AXON_EXPECT(ow_valid_cnt.load(std::memory_order_acquire) == 0U);

    // 预热一次 8KB 大响应
    auto warm_big = cli.TypedCall<SkeletonAddReq, LargeZeroHeapResp>(
        rpc_svc, "fetch_large_frame_12345678901234567890", SkeletonAddReq{5, 6},
        axon::osal::Milliseconds(500));
    AXON_EXPECT(warm_big.HasValue() && warm_big.Value().tag == 11U &&
                warm_big.Value().payload[0] == 0xAAU && warm_big.Value().payload[8191U] == 0x55U);

    // >4KB 大响应热路径零堆守卫
    g_global_alloc_count.store(0U, std::memory_order_release);
    g_track_global_allocs.store(true, std::memory_order_release);
    for (std::uint32_t i = 0U; i < 6U; ++i) {
        auto r = cli.TypedCall<SkeletonAddReq, LargeZeroHeapResp>(
            rpc_svc, "fetch_large_frame_12345678901234567890",
            SkeletonAddReq{static_cast<std::int32_t>(i), 100}, axon::osal::Milliseconds(500));
        AXON_EXPECT(r.HasValue() && r.Value().tag == 100U + i && r.Value().payload[8191U] == 0x55U);
    }
    g_track_global_allocs.store(false, std::memory_order_release);
    AXON_EXPECT(g_global_alloc_count.load(std::memory_order_acquire) == 0U);

    // 移动赋值自动停止原有已上线骨架
    auto replacement_res =
        ServiceSkeleton::Create(runtime, sd, ServiceInstanceId{"ReplaceTargetSvc", 1U, {1U, 0U}});
    AXON_EXPECT(replacement_res.HasValue());
    skel = std::move(replacement_res.Value());
    AXON_EXPECT(!skel.IsOffered());
    AXON_EXPECT(skel.Id().service_name == "ReplaceTargetSvc");

    skel.Stop();
    raw_ow_pub.Stop();
    cli.Stop();
    sd.Stop();
    runtime.Stop();
}

void TestSkeletonRedTeamConcurrencyAndDrainHardening() {
    using namespace axon::soa;

    axon::comm::CommConfig cfg{};
    cfg.io.worker_threads = 2U;
    axon::comm::CommRuntime runtime{};
    AXON_EXPECT(runtime.Start(cfg).HasValue());

    ServiceDiscovery sd{};
    DiscoveryConfig sd_cfg{};
    sd_cfg.offer_interval_ms = 60U;
    sd_cfg.offer_ttl_ms = 300U;
    sd_cfg.ttl_check_interval_ms = 25U;
    AXON_EXPECT(sd.Start(runtime, sd_cfg).HasValue());

    auto cli = runtime.CreateRpcClient().Value();

    // 1. P0-1 回归：回调内自重入 Stop() + 外部并发 Stop()，外部必须等回调真正退出后才返回（0 UAF）
    {
        const ServiceInstanceId id{"ReentrantDrainSvc", 1U, {1U, 0U}};
        ServiceSkeleton skel = ServiceSkeleton::Create(runtime, sd, id).Value();

        axon::osal::Mutex mtx{};
        axon::osal::ConditionVariable cv{};
        bool after_self_stop = false;
        bool release_cb = false;
        std::atomic<bool> cb_exited{false};

        const auto reg = skel.RegisterMethod<SkeletonAddReq, SkeletonAddResp>(
            "self_stop_then_hold", [&](const CallContext&, const SkeletonAddReq&) {
                skel.Stop();
                {
                    axon::osal::UniqueLock lock(mtx);
                    after_self_stop = true;
                    cv.NotifyAll();
                    cv.Wait(lock, [&release_cb]() noexcept { return release_cb; });
                }
                cb_exited.store(true, std::memory_order_release);
                return axon::core::Result<SkeletonAddResp>::Ok(SkeletonAddResp{7});
            });
        AXON_EXPECT(reg.HasValue());
        AXON_EXPECT(skel.OfferService().HasValue());

        detail::RouteStackBuf buf{};
        const std::string rpc_svc(detail::FormatRpcServiceName(id, buf));
        const auto async_res = cli.TypedAsyncCall<SkeletonAddReq, SkeletonAddResp>(
            rpc_svc, "self_stop_then_hold", SkeletonAddReq{1, 2}, axon::osal::Milliseconds(1000),
            [](axon::core::Result<SkeletonAddResp>) {});
        AXON_EXPECT(async_res.HasValue());

        {
            axon::osal::UniqueLock lock(mtx);
            AXON_EXPECT(cv.WaitFor(lock, axon::osal::Milliseconds(500),
                                   [&after_self_stop]() noexcept { return after_self_stop; }));
        }

        std::atomic<bool> ext_stop_done{false};
        axon::osal::Thread ext_stopper{};
        axon::osal::ThreadConfig tcfg{};
        tcfg.name = "ext_stop";
        AXON_EXPECT(ext_stopper
                        .Start(tcfg,
                               [&skel, &ext_stop_done]() noexcept {
                                   skel.Stop();
                                   ext_stop_done.store(true, std::memory_order_release);
                               })
                        .HasValue());
        axon::osal::SleepFor(axon::osal::Milliseconds(35));
        // 自重入 Stop() 已返回，但回调尚未退出，外部 Stop() 绝不能提前返回！
        AXON_EXPECT(!ext_stop_done.load(std::memory_order_acquire));

        {
            axon::osal::LockGuard lock(mtx);
            release_cb = true;
        }
        cv.NotifyAll();
        ext_stopper.Join();
        AXON_EXPECT(ext_stop_done.load(std::memory_order_acquire));
        AXON_EXPECT(cb_exited.load(std::memory_order_acquire));
    }

    // 2. P0-2 回归：SetE2EErrorHandler({}) 同步排空在途 E2E 回调 + 回调抛异常隔离 + 回调内自重入 Stop
    {
        const ServiceInstanceId id{"E2EDrainSvc", 1U, {1U, 0U}};
        ServiceSkeleton skel = ServiceSkeleton::Create(runtime, sd, id).Value();
        axon::comm::QosPolicy e2e_qos{};
        e2e_qos.e2e.enabled = true;
        e2e_qos.e2e.data_id = 0x1111U;
        e2e_qos.e2e.max_delta_counter = 1U;

        AXON_EXPECT(skel.RegisterOneWayMethod<SkeletonPing>(
                            "cmd", [](const SkeletonPing&) {}, e2e_qos)
                        .HasValue());

        struct E2EBlockCtx {
            axon::osal::Mutex mtx{};
            axon::osal::ConditionVariable cv{};
            bool entered{false};
            bool release{false};
            std::atomic<std::uint32_t> calls{0U};
        } block_ctx{};

        E2EErrorCallback blocking_cb{
            [](void* ud, const E2EErrorView&) {
                auto* ctx = static_cast<E2EBlockCtx*>(ud);
                ctx->calls.fetch_add(1U, std::memory_order_release);
                axon::osal::UniqueLock lock(ctx->mtx);
                ctx->entered = true;
                ctx->cv.NotifyAll();
                ctx->cv.Wait(lock, [ctx]() noexcept { return ctx->release; });
                throw std::runtime_error("e2e cb exception must be isolated");
            },
            &block_ctx};
        skel.SetE2EErrorHandler(blocking_cb);
        AXON_EXPECT(skel.OfferService().HasValue());

        detail::RouteStackBuf ow_buf{};
        const std::string ow_topic(detail::FormatOneWayTopic(id, "cmd", ow_buf));
        axon::comm::QosPolicy bad_qos = e2e_qos;
        bad_qos.e2e.data_id = 0x2222U;
        auto bad_pub = runtime.CreateTypedPublisher<SkeletonPing>(ow_topic, bad_qos).Value();
        AXON_EXPECT(bad_pub.Publish(SkeletonPing{1U, 1U}).HasValue());

        {
            axon::osal::UniqueLock lock(block_ctx.mtx);
            AXON_EXPECT(block_ctx.cv.WaitFor(lock, axon::osal::Milliseconds(500),
                                             [&block_ctx]() noexcept {
                                                 return block_ctx.entered;
                                             }));
        }

        std::atomic<bool> clear_done{false};
        axon::osal::Thread clearer{};
        axon::osal::ThreadConfig tcfg{};
        tcfg.name = "e2e_clear";
        AXON_EXPECT(clearer
                        .Start(tcfg,
                               [&skel, &clear_done]() noexcept {
                                   skel.SetE2EErrorHandler({});
                                   clear_done.store(true, std::memory_order_release);
                               })
                        .HasValue());
        axon::osal::SleepFor(axon::osal::Milliseconds(30));
        AXON_EXPECT(!clear_done.load(std::memory_order_acquire));

        {
            axon::osal::LockGuard lock(block_ctx.mtx);
            block_ctx.release = true;
        }
        block_ctx.cv.NotifyAll();
        clearer.Join();
        AXON_EXPECT(clear_done.load(std::memory_order_acquire));

        // 清除后再发异常帧，旧回调不再进入
        AXON_EXPECT(bad_pub.Publish(SkeletonPing{2U, 2U}).HasValue());
        axon::osal::SleepFor(axon::osal::Milliseconds(25));
        AXON_EXPECT(block_ctx.calls.load(std::memory_order_acquire) == 1U);

        // E2E 回调内自重入 Stop() 不死锁
        E2EErrorCallback self_stop_e2e{
            [](void* ud, const E2EErrorView&) { static_cast<ServiceSkeleton*>(ud)->Stop(); },
            &skel};
        skel.SetE2EErrorHandler(self_stop_e2e);
        AXON_EXPECT(bad_pub.Publish(SkeletonPing{3U, 3U}).HasValue());
        for (std::uint32_t i = 0U; i < 40U && skel.IsOffered(); ++i) {
            axon::osal::SleepFor(axon::osal::Milliseconds(5));
        }
        AXON_EXPECT(!skel.IsOffered());
        skel.Stop();
        bad_pub.Stop();
    }

    // 3. P1-1 & P1-3 回归：OfferService 广播首跳即刻接单 + StopOffer/ResetOfferInterval 并发无竞态
    {
        const ServiceInstanceId id{"RaceHardeningSvc", 1U, {1U, 0U}};
        ServiceSkeleton skel = ServiceSkeleton::Create(runtime, sd, id).Value();
        const auto reg = skel.RegisterMethod<SkeletonAddReq, SkeletonAddResp>(
            "echo_sum", [](const CallContext&, const SkeletonAddReq& req) {
                return axon::core::Result<SkeletonAddResp>::Ok(SkeletonAddResp{req.lhs + req.rhs});
            });
        AXON_EXPECT(reg.HasValue());

        detail::RouteStackBuf buf{};
        const std::string rpc_svc(detail::FormatRpcServiceName(id, buf));
        std::atomic<bool> early_rpc_ok{false};
        std::atomic<bool> early_rpc_done{false};
        auto find_cb = [&](ServiceAvailability avail, const DiscoveredServiceView&) {
            if (avail == ServiceAvailability::kAvailable && !early_rpc_done.exchange(true)) {
                const auto ares = cli.TypedAsyncCall<SkeletonAddReq, SkeletonAddResp>(
                    rpc_svc, "echo_sum", SkeletonAddReq{11, 22}, axon::osal::Milliseconds(500),
                    [&early_rpc_ok](axon::core::Result<SkeletonAddResp> r) {
                        if (r.HasValue() && r.Value().sum == 33) {
                            early_rpc_ok.store(true, std::memory_order_release);
                        }
                    });
                AXON_EXPECT(ares.HasValue());
            }
        };
        ServiceFilter flt{};
        flt.service_name = id.service_name;
        flt.instance_id = id.instance_id;
        auto fh = sd.StartFindService(flt, WrapFindCallback(find_cb));
        AXON_EXPECT(fh.HasValue());

        AXON_EXPECT(skel.OfferService().HasValue());
        for (std::uint32_t i = 0U; i < 60U && !early_rpc_ok.load(std::memory_order_acquire); ++i) {
            axon::osal::SleepFor(axon::osal::Milliseconds(5));
        }
        AXON_EXPECT(early_rpc_ok.load(std::memory_order_acquire));
        AXON_EXPECT(sd.StopFindService(fh.Value()).HasValue());

        // 并发 ResetOfferInterval 与 StopOfferService/OfferService 循环压力测试
        std::atomic<bool> stop_flag{false};
        axon::osal::Thread resetter{};
        axon::osal::ThreadConfig tcfg{};
        tcfg.name = "reset_race";
        AXON_EXPECT(resetter
                        .Start(tcfg,
                               [&skel, &stop_flag]() noexcept {
                                   while (!stop_flag.load(std::memory_order_acquire)) {
                                       const auto r =
                                           skel.ResetOfferInterval(axon::osal::Milliseconds(80));
                                       AXON_EXPECT(
                                           r.HasValue() ||
                                           r.Error().code == axon::core::StatusCode::kUnavailable);
                                   }
                               })
                        .HasValue());
        for (std::uint32_t i = 0U; i < 12U; ++i) {
            AXON_EXPECT(skel.StopOfferService().HasValue());
            AXON_EXPECT(skel.OfferService().HasValue());
        }
        stop_flag.store(true, std::memory_order_release);
        resetter.Join();
        skel.Stop();
    }

    cli.Stop();
    sd.Stop();
    runtime.Stop();
}

struct Batch3BEventSample {
    std::uint32_t seq{0U};
    std::int32_t value{0};
    AXON_SERDE_FIELDS(seq, value)
};

struct Batch3BLargeEvent {
    std::uint32_t tag{0U};
    std::array<std::uint8_t, 5120U> bytes{};
    AXON_SERDE_FIELDS(tag, bytes)
};

class Batch3BIamController final : public axon::soa::IServiceAccessController {
public:
    bool IsAuthMethod(std::string_view method_name) const noexcept override {
        return method_name == "login";
    }

    axon::soa::AuthDecision Authorize(const axon::soa::AccessRequest& req) noexcept override {
        if (req.method_name == "need_token") {
            return axon::soa::AuthDecision::kTokenExpired;
        }
        if (req.method_name == "admin_only") {
            return axon::soa::AuthDecision::kNoPermission;
        }
        return axon::soa::AuthDecision::kAllow;
    }
};

void TestProxyCreationValidationAndDiscoveryBinding() {
    using namespace axon::soa;

    axon::comm::CommRuntime runtime{};
    ServiceDiscovery sd{};
    const ServiceInstanceId valid_id{"ChassisProxySvc", 1U, {1U, 2U}};

    // 1. 未运行与非法参数校验
    AXON_EXPECT(ServiceProxy::Create(runtime, sd, valid_id).Error().code ==
                axon::core::StatusCode::kUnavailable);
    axon::comm::CommConfig cfg{};
    cfg.io.worker_threads = 2U;
    AXON_EXPECT(runtime.Start(cfg).HasValue());
    AXON_EXPECT(ServiceProxy::Create(runtime, sd, valid_id).Error().code ==
                axon::core::StatusCode::kUnavailable);

    DiscoveryConfig sd_cfg{};
    sd_cfg.offer_interval_ms = 60U;
    sd_cfg.offer_ttl_ms = 240U;
    sd_cfg.ttl_check_interval_ms = 25U;
    AXON_EXPECT(sd.Start(runtime, sd_cfg).HasValue());

    AXON_EXPECT(ServiceProxy::Create(runtime, sd, ServiceInstanceId{"", 1U, {1U, 0U}})
                    .Error()
                    .code == axon::core::StatusCode::kInvalidArgument);
    AXON_EXPECT(ServiceProxy::Create(runtime, sd, ServiceInstanceId{"BadSvc", 0U, {1U, 0U}})
                    .Error()
                    .code == axon::core::StatusCode::kInvalidArgument);
    AXON_EXPECT(
        ServiceProxy::Create(runtime, sd, ServiceInstanceId{"BadSvc", kAnyInstanceId, {1U, 0U}})
            .Error()
            .code == axon::core::StatusCode::kInvalidArgument);
    AXON_EXPECT(ServiceProxy::Create(runtime, sd, ServiceInstanceId{"BadSvc", 1U, {0U, 0U}})
                    .Error()
                    .code == axon::core::StatusCode::kInvalidArgument);

    ProxyOptions bad_opt{};
    bad_opt.default_rpc_timeout_ms = 0U;
    AXON_EXPECT(ServiceProxy::Create(runtime, sd, valid_id, bad_opt).Error().code ==
                axon::core::StatusCode::kInvalidArgument);

    ProxyOptions bad_tr{};
    bad_tr.rpc_qos.transport_name = "no_such_bus";
    AXON_EXPECT(ServiceProxy::Create(runtime, sd, valid_id, bad_tr).Error().code ==
                axon::core::StatusCode::kNotFound);

    // 2. 先建 Proxy 后建 Skeleton：初始快照 kUnavailable → Offer 后 kAvailable → 重启 kRestarted
    auto proxy_res = ServiceProxy::Create(runtime, sd, valid_id);
    AXON_EXPECT(proxy_res.HasValue());
    ServiceProxy proxy = std::move(proxy_res.Value());
    AXON_EXPECT(proxy.Availability() == ServiceAvailability::kUnavailable);
    AXON_EXPECT(proxy.Id() == valid_id);
    AXON_EXPECT(proxy.WaitForAvailable(axon::osal::Milliseconds(0)).Error().code ==
                axon::core::StatusCode::kTimeout);
    AXON_EXPECT(proxy.WaitForAvailable(axon::osal::Milliseconds(25)).Error().code ==
                axon::core::StatusCode::kTimeout);
    AXON_EXPECT(proxy.WaitForAvailable(axon::osal::Milliseconds(-1)).Error().code ==
                axon::core::StatusCode::kInvalidArgument);

    axon::osal::Mutex mtx{};
    axon::osal::ConditionVariable cv{};
    std::vector<ServiceAvailability> events{};
    auto avail_fn = [&](ServiceAvailability avail, const DiscoveredServiceView& view) {
        AXON_EXPECT(view.service_name == valid_id.service_name);
        AXON_EXPECT(view.instance_id == valid_id.instance_id);
        {
            axon::osal::LockGuard lock(mtx);
            events.push_back(avail);
        }
        cv.NotifyAll();
    };
    proxy.SetAvailabilityCallback(WrapAvailCallback(avail_fn));

    {
        axon::osal::UniqueLock lock(mtx);
        AXON_EXPECT(cv.WaitFor(lock, axon::osal::Milliseconds(500),
                               [&events]() noexcept { return !events.empty(); }));
        AXON_EXPECT(events[0] == ServiceAvailability::kUnavailable);
    }

    // 3. 线格式不匹配（SomeIp vs CompactBinary）不触发 kAvailable
    ProxyOptions someip_opt{};
    someip_opt.rpc_qos.codec = axon::serde::CodecConfig::SomeIp();
    ServiceProxy someip_proxy = ServiceProxy::Create(runtime, sd, valid_id, someip_opt).Value();

    ServiceSkeleton skel =
        ServiceSkeleton::Create(runtime, sd, ServiceInstanceId{"ChassisProxySvc", 1U, {1U, 3U}})
            .Value();
    AXON_EXPECT(skel.OfferService().HasValue());
    AXON_EXPECT(proxy.WaitForAvailable(axon::osal::Milliseconds(500)).HasValue());
    AXON_EXPECT(proxy.Availability() == ServiceAvailability::kAvailable);

    {
        axon::osal::UniqueLock lock(mtx);
        AXON_EXPECT(cv.WaitFor(lock, axon::osal::Milliseconds(500),
                               [&events]() noexcept { return events.size() >= 2U; }));
        AXON_EXPECT(events[1] == ServiceAvailability::kAvailable);
    }
    AXON_EXPECT(someip_proxy.Availability() == ServiceAvailability::kUnavailable);
    AXON_EXPECT(sd.SnapshotDiagnostics().codec_mismatch_drops >= 1U);

    // 4. 模拟服务原地重启（直接发布更高 epoch Offer）：回调收 kRestarted，快照仍为 kAvailable
    detail::SdPacketView restart_pkt{};
    restart_pkt.kind = static_cast<std::uint8_t>(detail::SdMessageKind::kOffer);
    restart_pkt.wire_codec = static_cast<std::uint8_t>(axon::serde::WireFormat::kCompactBinary);
    restart_pkt.instance_id = 1U;
    restart_pkt.major_version = 1U;
    restart_pkt.minor_version = 3U;
    restart_pkt.ttl_ms = 500U;
    restart_pkt.heartbeat_hint_ms = 60U;
    restart_pkt.offer_seq = 1U;
    restart_pkt.provider_pid = 88888U;
    restart_pkt.provider_epoch = (std::numeric_limits<std::uint64_t>::max)() - 10U;
    restart_pkt.service_name = valid_id.service_name;
    std::array<std::uint8_t, detail::kSdMaxPacketBytes> wire{};
    const auto enc = detail::EncodeSdPacket(
        restart_pkt, axon::core::ByteSpan(wire.data(), wire.size()));
    AXON_EXPECT(enc.HasValue());
    auto announce_pub = runtime.CreatePublisher(detail::kSdAnnounceTopic).Value();
    AXON_EXPECT(announce_pub
                    .Publish(axon::core::ConstByteSpan(wire.data(), enc.Value()))
                    .HasValue());

    {
        axon::osal::UniqueLock lock(mtx);
        AXON_EXPECT(cv.WaitFor(lock, axon::osal::Milliseconds(500),
                               [&events]() noexcept { return events.size() >= 3U; }));
        AXON_EXPECT(events[2] == ServiceAvailability::kRestarted);
    }
    AXON_EXPECT(proxy.Availability() == ServiceAvailability::kAvailable);

    // 5. 清除回调与异常隔离
    auto throwing_cb = [](ServiceAvailability, const DiscoveredServiceView&) {
        throw std::runtime_error("availability cb exception must be isolated");
    };
    proxy.SetAvailabilityCallback(WrapAvailCallback(throwing_cb));
    axon::osal::SleepFor(axon::osal::Milliseconds(25));
    proxy.SetAvailabilityCallback({});

    announce_pub.Stop();
    someip_proxy.Stop();
    proxy.Stop();
    skel.Stop();
    sd.Stop();
    runtime.Stop();
}

void TestProxyRpcSyncAsyncOneWayAndManagedThreadGuard() {
    using namespace axon::soa;

    axon::comm::CommConfig cfg{};
    cfg.io.worker_threads = 2U;
    axon::comm::CommRuntime runtime{};
    AXON_EXPECT(runtime.Start(cfg).HasValue());

    ServiceDiscovery sd{};
    DiscoveryConfig sd_cfg{};
    sd_cfg.offer_interval_ms = 60U;
    sd_cfg.offer_ttl_ms = 300U;
    sd_cfg.ttl_check_interval_ms = 25U;
    AXON_EXPECT(sd.Start(runtime, sd_cfg).HasValue());

    const ServiceInstanceId id{"RpcProxySvc", 2U, {1U, 0U}};
    auto iam = std::make_shared<Batch3BIamController>();
    ServiceSkeleton skel = ServiceSkeleton::Create(runtime, sd, id, iam).Value();

    ProxyOptions opt{};
    opt.default_rpc_timeout_ms = 400U;
    ServiceProxy proxy = ServiceProxy::Create(runtime, sd, id, opt).Value();

    // 离线状态：Call/AsyncCall 返回 kUnavailable，CallOneWay 静默丢弃返回 Ok
    std::atomic<std::uint32_t> ow_count{0U};
    std::atomic<std::uint32_t> async_cb_count{0U};
    const auto offline_call =
        proxy.Call<SkeletonAddReq, SkeletonAddResp>("add", SkeletonAddReq{1, 2});
    AXON_EXPECT(offline_call.Error().code == axon::core::StatusCode::kUnavailable);
    const auto offline_async = proxy.AsyncCall<SkeletonAddReq, SkeletonAddResp>(
        "add", SkeletonAddReq{1, 2}, [&async_cb_count](axon::core::Result<SkeletonAddResp>) {
            async_cb_count.fetch_add(1U, std::memory_order_relaxed);
        });
    AXON_EXPECT(offline_async.Error().code == axon::core::StatusCode::kUnavailable);
    AXON_EXPECT(async_cb_count.load() == 0U);
    AXON_EXPECT(proxy.CallOneWay<SkeletonPing>("notify", SkeletonPing{1U, 10U}).HasValue());

    // 在 ThreadPool Handler 内尝试调用 proxy.Call / proxy.WaitForAvailable → 必须被拦截防死锁
    std::atomic<bool> tp_call_blocked{false};
    std::atomic<bool> tp_wait_blocked{false};
    const auto reg_add = skel.RegisterMethod<SkeletonAddReq, SkeletonAddResp>(
        "add", [&](const CallContext&, const SkeletonAddReq& req) {
            const auto self_call = proxy.Call<SkeletonAddReq, SkeletonAddResp>(
                "add", req, axon::osal::Milliseconds(100));
            if (!self_call.HasValue() &&
                self_call.Error().code == axon::core::StatusCode::kInvalidArgument) {
                tp_call_blocked.store(true, std::memory_order_release);
            }
            const auto self_wait = proxy.WaitForAvailable(axon::osal::Milliseconds(50));
            if (!self_wait.HasValue() &&
                self_wait.Error().code == axon::core::StatusCode::kInvalidArgument) {
                tp_wait_blocked.store(true, std::memory_order_release);
            }
            return axon::core::Result<SkeletonAddResp>::Ok(SkeletonAddResp{req.lhs + req.rhs});
        });
    AXON_EXPECT(reg_add.HasValue());
    const auto reg_slow = skel.RegisterMethod<SkeletonAddReq, SkeletonAddResp>(
        "slow", [](const CallContext&, const SkeletonAddReq& req) {
            axon::osal::SleepFor(axon::osal::Milliseconds(120));
            return axon::core::Result<SkeletonAddResp>::Ok(SkeletonAddResp{req.lhs + req.rhs});
        });
    AXON_EXPECT(reg_slow.HasValue());
    const auto reg_tok = skel.RegisterMethod<SkeletonAddReq, SkeletonAddResp>(
        "need_token", [](const CallContext&, const SkeletonAddReq&) {
            return axon::core::Result<SkeletonAddResp>::Ok(SkeletonAddResp{0});
        });
    AXON_EXPECT(reg_tok.HasValue());
    const auto reg_adm = skel.RegisterMethod<SkeletonAddReq, SkeletonAddResp>(
        "admin_only", [](const CallContext&, const SkeletonAddReq&) {
            return axon::core::Result<SkeletonAddResp>::Ok(SkeletonAddResp{0});
        });
    AXON_EXPECT(reg_adm.HasValue());

    axon::comm::QosPolicy ow_e2e_qos{};
    ow_e2e_qos.e2e.enabled = true;
    ow_e2e_qos.e2e.data_id = 0x7788U;
    ow_e2e_qos.e2e.max_delta_counter = 2U;
    std::atomic<std::uint64_t> ow_last_val{0U};
    AXON_EXPECT(skel.RegisterOneWayMethod<SkeletonPing>(
                        "notify",
                        [&](const SkeletonPing& p) {
                            ow_last_val.store(p.value, std::memory_order_release);
                            ow_count.fetch_add(1U, std::memory_order_release);
                        },
                        ow_e2e_qos)
                    .HasValue());

    AXON_EXPECT(skel.OfferService().HasValue());
    AXON_EXPECT(proxy.WaitForAvailable(axon::osal::Milliseconds(500)).HasValue());
    AXON_EXPECT(ow_count.load() == 0U);

    // 1. 同步 Call + 默认超时 + ThreadPool 受管线程防死锁验证
    const auto sum_res = proxy.Call<SkeletonAddReq, SkeletonAddResp>("add", SkeletonAddReq{19, 23});
    AXON_EXPECT(sum_res.HasValue() && sum_res.Value().sum == 42);
    AXON_EXPECT(skel.ReplyErrorCount() == 0U);
    AXON_EXPECT(tp_call_blocked.load(std::memory_order_acquire));
    AXON_EXPECT(tp_wait_blocked.load(std::memory_order_acquire));

    // 2. 非法参数与超时、IAM 401/403 透传
    const auto bad_name_call =
        proxy.Call<SkeletonAddReq, SkeletonAddResp>("__reserved", SkeletonAddReq{1, 2});
    AXON_EXPECT(bad_name_call.Error().code == axon::core::StatusCode::kInvalidArgument);
    const auto neg_to_call = proxy.Call<SkeletonAddReq, SkeletonAddResp>(
        "add", SkeletonAddReq{1, 2}, axon::osal::Milliseconds(-5));
    AXON_EXPECT(neg_to_call.Error().code == axon::core::StatusCode::kInvalidArgument);
    const auto slow_call = proxy.Call<SkeletonAddReq, SkeletonAddResp>(
        "slow", SkeletonAddReq{1, 2}, axon::osal::Milliseconds(25));
    AXON_EXPECT(slow_call.Error().code == axon::core::StatusCode::kTimeout);
    const auto unauth_call =
        proxy.Call<SkeletonAddReq, SkeletonAddResp>("need_token", SkeletonAddReq{1, 2});
    AXON_EXPECT(unauth_call.Error().code == axon::core::StatusCode::kUnauthorized);
    const auto denied_call =
        proxy.Call<SkeletonAddReq, SkeletonAddResp>("admin_only", SkeletonAddReq{1, 2});
    AXON_EXPECT(denied_call.Error().code == axon::core::StatusCode::kPermissionDenied);

    // 3. 异步 AsyncCall + EventLoop 受管线程防死锁验证 + 回调异常隔离
    axon::osal::Mutex amtx{};
    axon::osal::ConditionVariable acv{};
    bool async_done = false;
    std::int32_t async_sum = 0;
    std::atomic<bool> el_call_blocked{false};
    std::atomic<bool> el_wait_blocked{false};
    const auto async_req = proxy.AsyncCall<SkeletonAddReq, SkeletonAddResp>(
        "add", SkeletonAddReq{30, 12}, [&](axon::core::Result<SkeletonAddResp> r) {
            const auto el_c = proxy.Call<SkeletonAddReq, SkeletonAddResp>(
                "add", SkeletonAddReq{1, 1}, axon::osal::Milliseconds(50));
            if (!el_c.HasValue() &&
                el_c.Error().code == axon::core::StatusCode::kInvalidArgument) {
                el_call_blocked.store(true, std::memory_order_release);
            }
            const auto el_w = proxy.WaitForAvailable(axon::osal::Milliseconds(50));
            if (!el_w.HasValue() &&
                el_w.Error().code == axon::core::StatusCode::kInvalidArgument) {
                el_wait_blocked.store(true, std::memory_order_release);
            }
            {
                axon::osal::LockGuard lock(amtx);
                if (r.HasValue()) {
                    async_sum = r.Value().sum;
                }
                async_done = true;
            }
            acv.NotifyAll();
            throw std::runtime_error("async cb exception must be isolated");
        });
    AXON_EXPECT(async_req.HasValue());
    {
        axon::osal::UniqueLock lock(amtx);
        AXON_EXPECT(acv.WaitFor(lock, axon::osal::Milliseconds(500),
                                [&async_done]() noexcept { return async_done; }));
    }
    AXON_EXPECT(async_sum == 42);
    AXON_EXPECT(el_call_blocked.load(std::memory_order_acquire));
    AXON_EXPECT(el_wait_blocked.load(std::memory_order_acquire));

    // 4. 在线 CallOneWay（带 E2E）与非法传输域拦截
    axon::comm::QosPolicy bad_ow_qos{};
    bad_ow_qos.transport_name = "other_bus";
    AXON_EXPECT(proxy.CallOneWay<SkeletonPing>("notify", SkeletonPing{1U, 1U}, bad_ow_qos)
                    .Error()
                    .code == axon::core::StatusCode::kInvalidArgument);

    AXON_EXPECT(
        proxy.CallOneWay<SkeletonPing>("notify", SkeletonPing{7U, 999U}, ow_e2e_qos).HasValue());
    for (std::uint32_t i = 0U; i < 60U && ow_count.load(std::memory_order_acquire) < 1U; ++i) {
        axon::osal::SleepFor(axon::osal::Milliseconds(5));
    }
    AXON_EXPECT(ow_count.load(std::memory_order_acquire) == 1U);
    AXON_EXPECT(ow_last_val.load(std::memory_order_acquire) == 999U);

    // 5. 外部阻塞 WaitForAvailable 在并发 proxy.Stop() 时立即被唤醒并返回 kUnavailable
    AXON_EXPECT(skel.StopOfferService().HasValue());
    for (std::uint32_t i = 0U;
         i < 60U && proxy.Availability() != ServiceAvailability::kUnavailable; ++i) {
        axon::osal::SleepFor(axon::osal::Milliseconds(5));
    }
    AXON_EXPECT(proxy.Availability() == ServiceAvailability::kUnavailable);

    axon::core::StatusCode wait_status = axon::core::StatusCode::kOk;
    axon::osal::Thread waiter{};
    axon::osal::ThreadConfig tcfg{};
    tcfg.name = "wait_avail";
    AXON_EXPECT(waiter
                    .Start(tcfg,
                           [&proxy, &wait_status]() noexcept {
                               const auto wr =
                                   proxy.WaitForAvailable(axon::osal::Milliseconds(2000));
                               wait_status = wr.HasValue() ? axon::core::StatusCode::kOk
                                                           : wr.Error().code;
                           })
                    .HasValue());
    axon::osal::SleepFor(axon::osal::Milliseconds(30));
    proxy.Stop();
    waiter.Join();
    AXON_EXPECT(wait_status == axon::core::StatusCode::kUnavailable);

    skel.Stop();
    sd.Stop();
    runtime.Stop();
}

void TestEventPublisherAndProxyEventSampleE2E() {
    using namespace axon::soa;

    axon::comm::CommConfig cfg{};
    cfg.io.worker_threads = 2U;
    axon::comm::CommRuntime runtime{};
    AXON_EXPECT(runtime.Start(cfg).HasValue());

    ServiceDiscovery sd{};
    DiscoveryConfig sd_cfg{};
    sd_cfg.offer_interval_ms = 60U;
    sd_cfg.offer_ttl_ms = 300U;
    sd_cfg.ttl_check_interval_ms = 25U;
    AXON_EXPECT(sd.Start(runtime, sd_cfg).HasValue());

    const ServiceInstanceId id{"VehicleSpeedSvc", 1U, {1U, 0U}};
    ServiceSkeleton skel = ServiceSkeleton::Create(runtime, sd, id).Value();
    ServiceProxy proxy = ServiceProxy::Create(runtime, sd, id).Value();

    // 1. CreateEvent 参数与重名校验
    AXON_EXPECT(skel.CreateEvent<Batch3BEventSample>("__bad_evt").Error().code ==
                axon::core::StatusCode::kInvalidArgument);
    axon::comm::QosPolicy bad_dom{};
    bad_dom.transport_name = "mismatch_bus";
    AXON_EXPECT(skel.CreateEvent<Batch3BEventSample>("speed", bad_dom).Error().code ==
                axon::core::StatusCode::kInvalidArgument);

    axon::comm::QosPolicy e2e_qos{};
    e2e_qos.e2e.enabled = true;
    e2e_qos.e2e.data_id = 0x5A5AU;
    e2e_qos.e2e.max_delta_counter = 1U;

    auto pub_res = skel.CreateEvent<Batch3BEventSample>("speed", e2e_qos);
    AXON_EXPECT(pub_res.HasValue());
    EventPublisher<Batch3BEventSample> ev_pub = std::move(pub_res.Value());
    AXON_EXPECT(skel.CreateEvent<Batch3BEventSample>("speed", e2e_qos).Error().code ==
                axon::core::StatusCode::kAlreadyExists);

    detail::RouteStackBuf tbuf{};
    AXON_EXPECT(ev_pub.Topic() == detail::FormatEventTopic(id, "speed", tbuf));

    // 未 Offer 前不可发布
    AXON_EXPECT(!ev_pub.IsReady());
    AXON_EXPECT(ev_pub.Publish(Batch3BEventSample{1U, 10}).Error().code ==
                axon::core::StatusCode::kUnavailable);

    // 2. 非法 E2ESmConfig 校验
    E2ESmConfig bad_sm{};
    bad_sm.window_size = 0U;
    AXON_EXPECT(proxy
                    .SubscribeEventSample<Batch3BEventSample>(
                        "speed", [](const Sample<Batch3BEventSample>&) {}, e2e_qos, bad_sm)
                    .Error()
                    .code == axon::core::StatusCode::kInvalidArgument);
    AXON_EXPECT(proxy.GetE2EState("speed") == E2ESmState::kNoData);

    // 3. 离线期订阅：SubscribeEvent（值回调）+ SubscribeEventSample（E2E 状态机）
    axon::osal::Mutex smtx{};
    axon::osal::ConditionVariable scv{};
    std::vector<SubscriptionState> state_trace{};
    auto state_fn = [&](SubscriptionState st) {
        AXON_EXPECT(st != SubscriptionState::kNotSubscribed);
        {
            axon::osal::LockGuard lock(smtx);
            state_trace.push_back(st);
        }
        scv.NotifyAll();
    };

    std::vector<Batch3BEventSample> val_received{};
    auto val_sub_res = proxy.SubscribeEvent<Batch3BEventSample>(
        "speed",
        [&](const Batch3BEventSample& sample) {
            {
                axon::osal::LockGuard lock(smtx);
                val_received.push_back(sample);
            }
            scv.NotifyAll();
        },
        e2e_qos, WrapSubStateCallback(state_fn));
    AXON_EXPECT(val_sub_res.HasValue());
    EventSubscription val_sub = std::move(val_sub_res.Value());
    AXON_EXPECT(val_sub.State() == SubscriptionState::kSubscribing);
    AXON_EXPECT(val_sub.EventName() == "speed");

    {
        axon::osal::UniqueLock lock(smtx);
        AXON_EXPECT(scv.WaitFor(lock, axon::osal::Milliseconds(500),
                                [&state_trace]() noexcept { return !state_trace.empty(); }));
        AXON_EXPECT(state_trace[0] == SubscriptionState::kSubscribing);
    }

    E2ESmConfig sm_cfg{};
    sm_cfg.min_ok_state_init = 2U;
    sm_cfg.max_error_state_valid = 1U;
    sm_cfg.min_ok_state_invalid = 2U;
    sm_cfg.window_size = 4U;

    std::vector<Sample<Batch3BEventSample>> samples{};
    auto sample_sub_res = proxy.SubscribeEventSample<Batch3BEventSample>(
        "speed",
        [&](const Sample<Batch3BEventSample>& s) {
            {
                axon::osal::LockGuard lock(smtx);
                samples.push_back(s);
            }
            scv.NotifyAll();
        },
        e2e_qos, sm_cfg);
    AXON_EXPECT(sample_sub_res.HasValue());
    EventSubscription sample_sub = std::move(sample_sub_res.Value());
    AXON_EXPECT(proxy.GetE2EState("speed") == E2ESmState::kNoData);

    // 4. 上线后状态跃迁 kSubscribing -> kSubscribed，已上线禁止继续 CreateEvent
    AXON_EXPECT(skel.OfferService().HasValue());
    AXON_EXPECT(skel.CreateEvent<Batch3BEventSample>("late_evt").Error().code ==
                axon::core::StatusCode::kInvalidArgument);
    AXON_EXPECT(proxy.WaitForAvailable(axon::osal::Milliseconds(500)).HasValue());
    AXON_EXPECT(ev_pub.IsReady());
    {
        axon::osal::UniqueLock lock(smtx);
        AXON_EXPECT(scv.WaitFor(lock, axon::osal::Milliseconds(500), [&state_trace]() noexcept {
            return state_trace.size() >= 2U;
        }));
        AXON_EXPECT(state_trace[1] == SubscriptionState::kSubscribed);
    }
    AXON_EXPECT(val_sub.State() == SubscriptionState::kSubscribed);

    // 5. 连续 2 帧正常事件：E2E SM 经 kNoData -> kInit -> kValid，值回调与 Sample 均收到
    AXON_EXPECT(ev_pub.Publish(Batch3BEventSample{1U, 100}).HasValue());
    AXON_EXPECT(ev_pub.Publish(Batch3BEventSample{2U, 120}).HasValue());
    {
        axon::osal::UniqueLock lock(smtx);
        AXON_EXPECT(scv.WaitFor(lock, axon::osal::Milliseconds(500), [&]() noexcept {
            return val_received.size() >= 2U && samples.size() >= 2U;
        }));
        AXON_EXPECT(val_received[0].value == 100 && val_received[1].value == 120);
        AXON_EXPECT(samples[0].value_valid && samples[0].sm_state == E2ESmState::kInit);
        AXON_EXPECT(samples[1].value_valid && samples[1].sm_state == E2ESmState::kValid &&
                    samples[1].value.value == 120 && samples[1].timestamp_ns > 0U);
    }
    AXON_EXPECT(proxy.GetE2EState("speed") == E2ESmState::kValid);

    // 6. 注入 2 帧错误 DataID 异常帧：简洁值回调过滤丢弃，Sample 回调收到 value_valid=false 且转
    // kInvalid
    axon::comm::QosPolicy bad_e2e_qos = e2e_qos;
    bad_e2e_qos.e2e.data_id = 0xDEADU;
    auto bad_pub = runtime.CreateTypedPublisher<Batch3BEventSample>(ev_pub.Topic(), bad_e2e_qos)
                       .Value();
    AXON_EXPECT(bad_pub.Publish(Batch3BEventSample{99U, -1}).HasValue());
    AXON_EXPECT(bad_pub.Publish(Batch3BEventSample{100U, -2}).HasValue());
    {
        axon::osal::UniqueLock lock(smtx);
        AXON_EXPECT(scv.WaitFor(lock, axon::osal::Milliseconds(500),
                                [&samples]() noexcept { return samples.size() >= 4U; }));
        AXON_EXPECT(val_received.size() == 2U);
        AXON_EXPECT(!samples[2].value_valid && samples[2].value.seq == 0U &&
                    samples[2].check_status == axon::comm::E2ECheckStatus::kError &&
                    samples[2].sm_state == E2ESmState::kValid);
        AXON_EXPECT(!samples[3].value_valid &&
                    samples[3].check_status == axon::comm::E2ECheckStatus::kError &&
                    samples[3].sm_state == E2ESmState::kInvalid);
    }
    AXON_EXPECT(proxy.GetE2EState("speed") == E2ESmState::kInvalid);

    // 7. 连续 2 帧正常事件：状态机自愈恢复至 kValid
    AXON_EXPECT(ev_pub.Publish(Batch3BEventSample{3U, 130}).HasValue());
    AXON_EXPECT(ev_pub.Publish(Batch3BEventSample{4U, 140}).HasValue());
    {
        axon::osal::UniqueLock lock(smtx);
        AXON_EXPECT(scv.WaitFor(lock, axon::osal::Milliseconds(500), [&]() noexcept {
            return val_received.size() >= 4U && samples.size() >= 6U;
        }));
        AXON_EXPECT(samples[4].value_valid && samples[4].sm_state == E2ESmState::kInvalid);
        AXON_EXPECT(samples[5].value_valid && samples[5].sm_state == E2ESmState::kValid &&
                    samples[5].value.value == 140);
    }
    AXON_EXPECT(proxy.GetE2EState("speed") == E2ESmState::kValid);

    // 8. StopOfferService 后订阅回调收到 kSubscribing，EventPublisher 暂不可发；再 Offer 后恢复
    AXON_EXPECT(skel.StopOfferService().HasValue());
    AXON_EXPECT(!ev_pub.IsReady());
    AXON_EXPECT(ev_pub.Publish(Batch3BEventSample{5U, 150}).Error().code ==
                axon::core::StatusCode::kUnavailable);
    {
        axon::osal::UniqueLock lock(smtx);
        AXON_EXPECT(scv.WaitFor(lock, axon::osal::Milliseconds(500), [&state_trace]() noexcept {
            return state_trace.size() >= 3U;
        }));
        AXON_EXPECT(state_trace[2] == SubscriptionState::kSubscribing);
    }

    // 9. 退订后 State() == kNotSubscribed 且 GetE2EState 回归 kNoData
    sample_sub.Stop();
    AXON_EXPECT(sample_sub.State() == SubscriptionState::kNotSubscribed);
    AXON_EXPECT(proxy.GetE2EState("speed") == E2ESmState::kNoData);
    val_sub.Stop();
    AXON_EXPECT(val_sub.State() == SubscriptionState::kNotSubscribed);
    AXON_EXPECT(state_trace.size() == 3U);

    // 10. EventPublisher 存活期长于 ServiceSkeleton 时安全返回 kUnavailable（无悬垂）
    skel.Stop();
    AXON_EXPECT(!ev_pub.IsReady());
    AXON_EXPECT(ev_pub.Publish(Batch3BEventSample{6U, 160}).Error().code ==
                axon::core::StatusCode::kUnavailable);
    ev_pub.Stop();

    bad_pub.Stop();
    proxy.Stop();
    sd.Stop();
    runtime.Stop();
}

void TestProxyAndEventHotPathZeroHeapGuard() {
    using namespace axon::soa;

    const std::string long_bus = "domain_zero_heap_transport_bus_12345678901234567890";
    const std::string long_svc = "LongZeroHeapProxyServiceName_12345678901234567890";
    const std::string long_rpc = "long_zero_heap_rpc_method_12345678901234567890";
    const std::string long_ow = "long_zero_heap_oneway_method_123456789012345678";
    const std::string long_evt = "long_zero_heap_event_signal_1234567890123456789";
    AXON_EXPECT(long_bus.size() > 32U && long_svc.size() > 32U && long_rpc.size() > 32U &&
                long_ow.size() > 32U && long_evt.size() > 32U);

    axon::comm::CommConfig cfg{};
    cfg.io.worker_threads = 2U;
    axon::comm::CommRuntime runtime{};
    AXON_EXPECT(runtime.Start(cfg).HasValue());
    AXON_EXPECT(runtime.AddTransport(long_bus, axon::comm::TransportKind::kInProc).HasValue());

    ServiceDiscovery sd{};
    DiscoveryConfig sd_cfg{};
    sd_cfg.sd_transport_name = long_bus;
    sd_cfg.offer_interval_ms = 60U;
    sd_cfg.offer_ttl_ms = 300U;
    sd_cfg.ttl_check_interval_ms = 25U;
    AXON_EXPECT(sd.Start(runtime, sd_cfg).HasValue());

    const ServiceInstanceId id{long_svc, 7U, {1U, 0U}};
    SkeletonOptions skel_opt{};
    skel_opt.rpc_qos.transport_name = long_bus;
    ServiceSkeleton skel = ServiceSkeleton::Create(runtime, sd, id, nullptr, skel_opt).Value();

    const auto reg_large = skel.RegisterMethod<SkeletonAddReq, LargeZeroHeapResp>(
        long_rpc, [](const CallContext&, const SkeletonAddReq& req) {
            LargeZeroHeapResp resp{};
            resp.tag = static_cast<std::uint32_t>(req.lhs + req.rhs);
            resp.payload[0] = 0xABU;
            resp.payload[8191U] = 0xCDU;
            return axon::core::Result<LargeZeroHeapResp>::Ok(resp);
        });
    AXON_EXPECT(reg_large.HasValue());

    std::atomic<std::uint32_t> ow_rx{0U};
    AXON_EXPECT(skel.RegisterOneWayMethod<SkeletonPing>(
                        long_ow, [&](const SkeletonPing&) {
                            ow_rx.fetch_add(1U, std::memory_order_release);
                        })
                    .HasValue());

    axon::comm::QosPolicy ev_qos{};
    ev_qos.transport_name = long_bus;
    ev_qos.e2e.enabled = true;
    ev_qos.e2e.data_id = 0xCAFEU;
    ev_qos.e2e.max_delta_counter = 2U;
    auto ev_pub = skel.CreateEvent<Batch3BLargeEvent>(long_evt, ev_qos).Value();

    ProxyOptions proxy_opt{};
    proxy_opt.rpc_qos.transport_name = long_bus;
    ServiceProxy proxy = ServiceProxy::Create(runtime, sd, id, proxy_opt).Value();

    std::atomic<std::uint32_t> avail_hits{0U};
    auto avail_fn = [&](ServiceAvailability, const DiscoveredServiceView&) {
        avail_hits.fetch_add(1U, std::memory_order_release);
    };
    proxy.SetAvailabilityCallback(WrapAvailCallback(avail_fn));

    std::atomic<std::uint32_t> state_hits{0U};
    auto state_fn = [&](SubscriptionState) {
        state_hits.fetch_add(1U, std::memory_order_release);
    };

    std::atomic<std::uint32_t> evt_rx{0U};
    auto sample_sub = proxy
                          .SubscribeEventSample<Batch3BLargeEvent>(
                              long_evt,
                              [&](const Sample<Batch3BLargeEvent>& s) {
                                  if (s.value_valid && s.value.bytes[5119U] == 0x7EU) {
                                      evt_rx.fetch_add(1U, std::memory_order_release);
                                  }
                              },
                              ev_qos, E2ESmConfig{}, WrapSubStateCallback(state_fn))
                          .Value();

    AXON_EXPECT(skel.OfferService().HasValue());
    AXON_EXPECT(proxy.WaitForAvailable(axon::osal::Milliseconds(500)).HasValue());

    // 预热 OneWay 缓存、RPC、Event 与 EventLoop 队列首个 chunk
    AXON_EXPECT(proxy.CallOneWay<SkeletonPing>(long_ow, SkeletonPing{1U, 1U}).HasValue());
    const auto warm_rpc = proxy.Call<SkeletonAddReq, LargeZeroHeapResp>(
        long_rpc, SkeletonAddReq{10, 20}, axon::osal::Milliseconds(500));
    AXON_EXPECT(warm_rpc.HasValue() && warm_rpc.Value().tag == 30U);

    Batch3BLargeEvent warm_evt{};
    warm_evt.tag = 1U;
    warm_evt.bytes[5119U] = 0x7EU;
    AXON_EXPECT(ev_pub.Publish(warm_evt).HasValue());
    for (std::uint32_t i = 0U;
         i < 60U && (ow_rx.load(std::memory_order_acquire) < 1U ||
                     evt_rx.load(std::memory_order_acquire) < 1U ||
                     avail_hits.load(std::memory_order_acquire) < 1U ||
                     state_hits.load(std::memory_order_acquire) < 1U);
         ++i) {
        axon::osal::SleepFor(axon::osal::Milliseconds(5));
    }
    AXON_EXPECT(ow_rx.load() >= 1U && evt_rx.load() >= 1U);

    // 开启全局 operator new 计数守卫：大载荷 RPC + 稳态 OneWay + 大载荷 Event + GetE2EState +
    // 服务下线/上线状态跃迁与回调派发全程 0 次堆分配！
    g_global_alloc_count.store(0U, std::memory_order_release);
    g_track_global_allocs.store(true, std::memory_order_release);

    for (std::uint32_t i = 0U; i < 6U; ++i) {
        const auto r = proxy.Call<SkeletonAddReq, LargeZeroHeapResp>(
            long_rpc, SkeletonAddReq{static_cast<std::int32_t>(i), 50},
            axon::osal::Milliseconds(500));
        AXON_EXPECT(r.HasValue() && r.Value().tag == 50U + i && r.Value().payload[8191U] == 0xCDU);

        AXON_EXPECT(proxy.CallOneWay<SkeletonPing>(long_ow, SkeletonPing{i, i}).HasValue());

        warm_evt.tag = 10U + i;
        AXON_EXPECT(ev_pub.Publish(warm_evt).HasValue());
        AXON_EXPECT(proxy.GetE2EState(long_evt) == E2ESmState::kValid);
    }

    for (std::uint32_t i = 0U;
         i < 80U && (ow_rx.load(std::memory_order_acquire) < 7U ||
                     evt_rx.load(std::memory_order_acquire) < 7U);
         ++i) {
        axon::osal::SleepFor(axon::osal::Milliseconds(5));
    }

    // 触发下线再上线：验证 AvailabilityCallback + SubscriptionStateCallback 跃迁派发 0 堆分配
    const std::uint32_t avail_before = avail_hits.load(std::memory_order_acquire);
    const std::uint32_t state_before = state_hits.load(std::memory_order_acquire);
    AXON_EXPECT(skel.StopOfferService().HasValue());
    for (std::uint32_t i = 0U;
         i < 60U && (avail_hits.load(std::memory_order_acquire) <= avail_before ||
                     state_hits.load(std::memory_order_acquire) <= state_before);
         ++i) {
        axon::osal::SleepFor(axon::osal::Milliseconds(5));
    }
    const std::uint32_t avail_mid = avail_hits.load(std::memory_order_acquire);
    const std::uint32_t state_mid = state_hits.load(std::memory_order_acquire);
    AXON_EXPECT(proxy.Availability() == ServiceAvailability::kUnavailable);
    AXON_EXPECT(sample_sub.State() == SubscriptionState::kSubscribing);

    g_track_global_allocs.store(false, std::memory_order_release);
    AXON_EXPECT(g_global_alloc_count.load(std::memory_order_acquire) == 0U);
    AXON_EXPECT(avail_mid > avail_before && state_mid > state_before);

    // P2-5 补齐：在全局零堆守卫下覆盖 kUnavailable -> kAvailable、kRestarted 与
    // SubscriptionStateCallback 跃迁派发（预编码 SD 帧发包，全程 0 堆分配）
    axon::comm::QosPolicy sd_pub_qos{};
    sd_pub_qos.transport_name = long_bus;
    auto sd_pub = runtime.CreatePublisher(detail::kSdAnnounceTopic, sd_pub_qos).Value();
    detail::SdPacketView offer_pkt{};
    offer_pkt.kind = static_cast<std::uint8_t>(detail::SdMessageKind::kOffer);
    offer_pkt.wire_codec = static_cast<std::uint8_t>(axon::serde::WireFormat::kCompactBinary);
    offer_pkt.instance_id = id.instance_id;
    offer_pkt.major_version = id.version.major;
    offer_pkt.minor_version = id.version.minor;
    offer_pkt.ttl_ms = 500U;
    offer_pkt.heartbeat_hint_ms = 60U;
    offer_pkt.offer_seq = 1U;
    offer_pkt.provider_pid = 91001U;
    offer_pkt.provider_epoch = (std::numeric_limits<std::uint64_t>::max)() - 20U;
    offer_pkt.service_name = id.service_name;
    offer_pkt.transport_name = long_bus;
    std::array<std::uint8_t, detail::kSdMaxPacketBytes> avail_wire{};
    const auto enc_avail = detail::EncodeSdPacket(
        offer_pkt, axon::core::ByteSpan(avail_wire.data(), avail_wire.size()));
    AXON_EXPECT(enc_avail.HasValue());

    offer_pkt.provider_pid = 91002U;
    offer_pkt.provider_epoch = (std::numeric_limits<std::uint64_t>::max)() - 10U;
    std::array<std::uint8_t, detail::kSdMaxPacketBytes> restart_wire{};
    const auto enc_restart = detail::EncodeSdPacket(
        offer_pkt, axon::core::ByteSpan(restart_wire.data(), restart_wire.size()));
    AXON_EXPECT(enc_restart.HasValue());

    g_global_alloc_count.store(0U, std::memory_order_release);
    g_track_global_allocs.store(true, std::memory_order_release);
    AXON_EXPECT(sd_pub
                    .Publish(axon::core::ConstByteSpan(avail_wire.data(), enc_avail.Value()))
                    .HasValue());
    for (std::uint32_t i = 0U;
         i < 60U && (avail_hits.load(std::memory_order_acquire) <= avail_mid ||
                     state_hits.load(std::memory_order_acquire) <= state_mid);
         ++i) {
        axon::osal::SleepFor(axon::osal::Milliseconds(5));
    }
    const std::uint32_t avail_after_up = avail_hits.load(std::memory_order_acquire);
    AXON_EXPECT(sd_pub
                    .Publish(axon::core::ConstByteSpan(restart_wire.data(), enc_restart.Value()))
                    .HasValue());
    for (std::uint32_t i = 0U;
         i < 60U && avail_hits.load(std::memory_order_acquire) <= avail_after_up; ++i) {
        axon::osal::SleepFor(axon::osal::Milliseconds(5));
    }
    g_track_global_allocs.store(false, std::memory_order_release);
    AXON_EXPECT(avail_hits.load(std::memory_order_acquire) > avail_after_up);
    AXON_EXPECT(sample_sub.State() == SubscriptionState::kSubscribed);
    AXON_EXPECT(g_global_alloc_count.load(std::memory_order_acquire) == 0U);
    sd_pub.Stop();

    // 单独验证 SetAvailabilityCallback 异步初始快照投递零堆
    std::atomic<std::uint32_t> snap_hits{0U};
    auto snap_fn = [&](ServiceAvailability, const DiscoveredServiceView&) {
        snap_hits.fetch_add(1U, std::memory_order_release);
    };
    g_global_alloc_count.store(0U, std::memory_order_release);
    g_track_global_allocs.store(true, std::memory_order_release);
    proxy.SetAvailabilityCallback(WrapAvailCallback(snap_fn));
    for (std::uint32_t i = 0U; i < 60U && snap_hits.load(std::memory_order_acquire) == 0U; ++i) {
        axon::osal::SleepFor(axon::osal::Milliseconds(5));
    }
    g_track_global_allocs.store(false, std::memory_order_release);
    AXON_EXPECT(snap_hits.load(std::memory_order_acquire) == 1U);
    AXON_EXPECT(g_global_alloc_count.load(std::memory_order_acquire) == 0U);

    // 单独验证初始订阅状态快照（SubStateSnapshotTask / DeliverInitialStateSnapshot）全程 0 堆分配：
    // 先用 EventLoop 屏障暂停派发线程，在外部完成冷路径 SubscribeEvent 注册后开启全局零堆守卫并
    // 放行屏障，机械证明初始订阅状态快照任务执行与 SubscriptionStateCallback 派发严格 0 堆分配
    {
        axon::osal::Mutex bmtx{};
        axon::osal::ConditionVariable bcv{};
        bool barrier_entered = false;
        bool barrier_release = false;
        auto loop = runtime.EventLoop().lock();
        AXON_EXPECT(loop != nullptr);
        AXON_EXPECT(loop->Post([&]() noexcept {
                            axon::osal::UniqueLock lock(bmtx);
                            barrier_entered = true;
                            bcv.NotifyAll();
                            bcv.Wait(lock, [&barrier_release]() noexcept {
                                return barrier_release;
                            });
                        })
                        .HasValue());
        {
            axon::osal::UniqueLock lock(bmtx);
            AXON_EXPECT(bcv.WaitFor(lock, axon::osal::Milliseconds(500),
                                    [&barrier_entered]() noexcept { return barrier_entered; }));
        }

        std::atomic<std::uint32_t> init_sub_hits{0U};
        std::atomic<SubscriptionState> init_sub_state{SubscriptionState::kNotSubscribed};
        auto init_sub_fn = [&](SubscriptionState st) {
            init_sub_state.store(st, std::memory_order_release);
            init_sub_hits.fetch_add(1U, std::memory_order_release);
        };
        auto init_sub =
            proxy
                .SubscribeEvent<Batch3BEventSample>(
                    long_evt, [](const Batch3BEventSample&) {}, ev_qos,
                    WrapSubStateCallback(init_sub_fn))
                .Value();

        g_global_alloc_count.store(0U, std::memory_order_release);
        g_track_global_allocs.store(true, std::memory_order_release);
        {
            axon::osal::LockGuard lock(bmtx);
            barrier_release = true;
        }
        bcv.NotifyAll();
        for (std::uint32_t i = 0U;
             i < 60U && init_sub_hits.load(std::memory_order_acquire) == 0U; ++i) {
            axon::osal::SleepFor(axon::osal::Milliseconds(5));
        }
        g_track_global_allocs.store(false, std::memory_order_release);
        AXON_EXPECT(init_sub_hits.load(std::memory_order_acquire) == 1U);
        AXON_EXPECT(init_sub_state.load(std::memory_order_acquire) ==
                    SubscriptionState::kSubscribed);
        AXON_EXPECT(g_global_alloc_count.load(std::memory_order_acquire) == 0U);
        init_sub.Stop();
    }

    sample_sub.Stop();
    ev_pub.Stop();
    proxy.Stop();
    skel.Stop();
    sd.Stop();
    runtime.Stop();
}

void TestProxyAndEventRedTeamConcurrencyDrainAndSelfReentrantStop() {
    using namespace axon::soa;

    axon::comm::CommConfig cfg{};
    cfg.io.worker_threads = 2U;
    axon::comm::CommRuntime runtime{};
    AXON_EXPECT(runtime.Start(cfg).HasValue());

    ServiceDiscovery sd{};
    DiscoveryConfig sd_cfg{};
    sd_cfg.offer_interval_ms = 60U;
    sd_cfg.offer_ttl_ms = 300U;
    sd_cfg.ttl_check_interval_ms = 25U;
    AXON_EXPECT(sd.Start(runtime, sd_cfg).HasValue());

    // 1. 事件回调内自重入 sub.Stop() + 外部并发 sub.Stop()：外部必等回调真正退出（0 UAF）
    {
        const ServiceInstanceId id{"SubSelfStopSvc", 1U, {1U, 0U}};
        ServiceSkeleton skel = ServiceSkeleton::Create(runtime, sd, id).Value();
        auto ev_pub = skel.CreateEvent<Batch3BEventSample>("tick").Value();
        AXON_EXPECT(skel.OfferService().HasValue());

        ServiceProxy proxy = ServiceProxy::Create(runtime, sd, id).Value();
        AXON_EXPECT(proxy.WaitForAvailable(axon::osal::Milliseconds(500)).HasValue());

        axon::osal::Mutex mtx{};
        axon::osal::ConditionVariable cv{};
        bool after_self_stop = false;
        bool release_cb = false;
        std::atomic<bool> cb_exited{false};
        EventSubscription sub{};
        sub = proxy
                  .SubscribeEvent<Batch3BEventSample>(
                      "tick",
                      [&](const Batch3BEventSample&) {
                          sub.Stop();
                          {
                              axon::osal::UniqueLock lock(mtx);
                              after_self_stop = true;
                              cv.NotifyAll();
                              cv.Wait(lock, [&release_cb]() noexcept { return release_cb; });
                          }
                          cb_exited.store(true, std::memory_order_release);
                      })
                  .Value();

        AXON_EXPECT(ev_pub.Publish(Batch3BEventSample{1U, 7}).HasValue());
        {
            axon::osal::UniqueLock lock(mtx);
            AXON_EXPECT(cv.WaitFor(lock, axon::osal::Milliseconds(500),
                                   [&after_self_stop]() noexcept { return after_self_stop; }));
        }

        std::atomic<bool> ext_stop_done{false};
        axon::osal::Thread ext_stopper{};
        axon::osal::ThreadConfig tcfg{};
        tcfg.name = "sub_ext_stop";
        AXON_EXPECT(ext_stopper
                        .Start(tcfg,
                               [&sub, &ext_stop_done]() noexcept {
                                   sub.Stop();
                                   ext_stop_done.store(true, std::memory_order_release);
                               })
                        .HasValue());
        axon::osal::SleepFor(axon::osal::Milliseconds(35));
        AXON_EXPECT(!ext_stop_done.load(std::memory_order_acquire));

        {
            axon::osal::LockGuard lock(mtx);
            release_cb = true;
        }
        cv.NotifyAll();
        ext_stopper.Join();
        AXON_EXPECT(ext_stop_done.load(std::memory_order_acquire));
        AXON_EXPECT(cb_exited.load(std::memory_order_acquire));
        AXON_EXPECT(sub.State() == SubscriptionState::kNotSubscribed);

        proxy.Stop();
        ev_pub.Stop();
        skel.Stop();
    }

    // 2. AvailabilityCallback 内自重入 proxy.Stop() + 外部并发 proxy.Stop()（0 死锁、0 UAF）
    {
        const ServiceInstanceId id{"ProxySelfStopAvailSvc", 1U, {1U, 0U}};
        ServiceSkeleton skel = ServiceSkeleton::Create(runtime, sd, id).Value();
        AXON_EXPECT(skel.OfferService().HasValue());

        ServiceProxy proxy = ServiceProxy::Create(runtime, sd, id).Value();
        AXON_EXPECT(proxy.WaitForAvailable(axon::osal::Milliseconds(500)).HasValue());

        axon::osal::Mutex mtx{};
        axon::osal::ConditionVariable cv{};
        bool entered = false;
        bool release = false;
        std::atomic<bool> cb_exited{false};
        auto avail_fn = [&](ServiceAvailability, const DiscoveredServiceView&) {
            proxy.Stop();
            {
                axon::osal::UniqueLock lock(mtx);
                entered = true;
                cv.NotifyAll();
                cv.Wait(lock, [&release]() noexcept { return release; });
            }
            cb_exited.store(true, std::memory_order_release);
        };
        proxy.SetAvailabilityCallback(WrapAvailCallback(avail_fn));

        {
            axon::osal::UniqueLock lock(mtx);
            AXON_EXPECT(cv.WaitFor(lock, axon::osal::Milliseconds(500),
                                   [&entered]() noexcept { return entered; }));
        }

        std::atomic<bool> ext_done{false};
        axon::osal::Thread ext_t{};
        axon::osal::ThreadConfig tcfg{};
        tcfg.name = "proxy_ext_stop";
        AXON_EXPECT(ext_t
                        .Start(tcfg,
                               [&proxy, &ext_done]() noexcept {
                                   proxy.Stop();
                                   ext_done.store(true, std::memory_order_release);
                               })
                        .HasValue());
        axon::osal::SleepFor(axon::osal::Milliseconds(35));
        AXON_EXPECT(!ext_done.load(std::memory_order_acquire));

        {
            axon::osal::LockGuard lock(mtx);
            release = true;
        }
        cv.NotifyAll();
        ext_t.Join();
        AXON_EXPECT(ext_done.load(std::memory_order_acquire));
        AXON_EXPECT(cb_exited.load(std::memory_order_acquire));
        AXON_EXPECT(proxy.Availability() == ServiceAvailability::kUnavailable);
        skel.Stop();
    }

    // 3. proxy.Stop() 联动停掉全部 EventSubscription 并以 kUnavailable 取消挂起 AsyncCall
    {
        const ServiceInstanceId id{"ProxyCascadeStopSvc", 1U, {1U, 0U}};
        ServiceSkeleton skel = ServiceSkeleton::Create(runtime, sd, id).Value();
        auto ev_pub = skel.CreateEvent<Batch3BEventSample>("pulse").Value();
        const auto reg_hang = skel.RegisterMethod<SkeletonAddReq, SkeletonAddResp>(
            "hang", [](const CallContext&, const SkeletonAddReq& req) {
                axon::osal::SleepFor(axon::osal::Milliseconds(200));
                return axon::core::Result<SkeletonAddResp>::Ok(SkeletonAddResp{req.lhs + req.rhs});
            });
        AXON_EXPECT(reg_hang.HasValue());
        AXON_EXPECT(skel.OfferService().HasValue());

        ServiceProxy proxy = ServiceProxy::Create(runtime, sd, id).Value();
        AXON_EXPECT(proxy.WaitForAvailable(axon::osal::Milliseconds(500)).HasValue());

        std::atomic<std::uint32_t> pulse_rx{0U};
        EventSubscription sub =
            proxy
                .SubscribeEvent<Batch3BEventSample>(
                    "pulse",
                    [&pulse_rx](const Batch3BEventSample&) {
                        pulse_rx.fetch_add(1U, std::memory_order_release);
                    })
                .Value();
        AXON_EXPECT(sub.State() == SubscriptionState::kSubscribed);

        std::atomic<axon::core::StatusCode> cancelled_code{axon::core::StatusCode::kOk};
        const auto hang_async = proxy.AsyncCall<SkeletonAddReq, SkeletonAddResp>(
            "hang", SkeletonAddReq{1, 2},
            [&cancelled_code](axon::core::Result<SkeletonAddResp> r) {
                cancelled_code.store(r.HasValue() ? axon::core::StatusCode::kOk : r.Error().code,
                                     std::memory_order_release);
            },
            axon::osal::Milliseconds(1000));
        AXON_EXPECT(hang_async.HasValue());

        proxy.Stop();
        AXON_EXPECT(sub.State() == SubscriptionState::kNotSubscribed);
        AXON_EXPECT(cancelled_code.load(std::memory_order_acquire) ==
                    axon::core::StatusCode::kUnavailable);

        // 停机后再发事件，严禁幽灵回调进入
        AXON_EXPECT(ev_pub.Publish(Batch3BEventSample{1U, 99}).HasValue());
        axon::osal::SleepFor(axon::osal::Milliseconds(30));
        AXON_EXPECT(pulse_rx.load(std::memory_order_acquire) == 0U);

        // 移动赋值清理旧句柄
        ServiceProxy replacement =
            ServiceProxy::Create(runtime, sd, ServiceInstanceId{"ReplaceProxySvc", 1U, {1U, 0U}})
                .Value();
        proxy = std::move(replacement);
        AXON_EXPECT(proxy.Id().service_name == "ReplaceProxySvc");
        proxy.Stop();
        ev_pub.Stop();
        skel.Stop();
    }

    // 4. P0-1 回归：同注册 AvailabilityCallback + SubscriptionStateCallback，在
    //    SubscriptionStateCallback 内自重入 proxy.Stop() / SetAvailabilityCallback({}) 零死锁且
    //    旧 AvailabilityCallback 严禁滞后触发
    {
        const ServiceInstanceId id{"P01SubStopsProxySvc", 1U, {1U, 0U}};
        ServiceSkeleton skel = ServiceSkeleton::Create(runtime, sd, id).Value();
        ServiceProxy proxy = ServiceProxy::Create(runtime, sd, id).Value();

        std::atomic<std::uint32_t> stale_avail_after_stop{0U};
        std::atomic<bool> sub_triggered_stop{false};
        auto avail_fn = [&](ServiceAvailability avail, const DiscoveredServiceView&) {
            if (avail == ServiceAvailability::kAvailable) {
                stale_avail_after_stop.fetch_add(1U, std::memory_order_release);
            }
        };
        proxy.SetAvailabilityCallback(WrapAvailCallback(avail_fn));

        auto sub_state_fn = [&](SubscriptionState st) {
            if (st == SubscriptionState::kSubscribed) {
                proxy.Stop();
                sub_triggered_stop.store(true, std::memory_order_release);
            }
        };
        auto sub = proxy
                       .SubscribeEvent<Batch3BEventSample>(
                           "evt", [](const Batch3BEventSample&) {}, {},
                           WrapSubStateCallback(sub_state_fn))
                       .Value();
        axon::osal::SleepFor(axon::osal::Milliseconds(25));
        AXON_EXPECT(skel.OfferService().HasValue());
        for (std::uint32_t i = 0U;
             i < 60U && !sub_triggered_stop.load(std::memory_order_acquire); ++i) {
            axon::osal::SleepFor(axon::osal::Milliseconds(5));
        }
        AXON_EXPECT(sub_triggered_stop.load(std::memory_order_acquire));
        AXON_EXPECT(stale_avail_after_stop.load(std::memory_order_acquire) == 0U);
        sub.Stop();
        skel.Stop();
    }
    {
        const ServiceInstanceId id{"P01SubClearsAvailSvc", 1U, {1U, 0U}};
        ServiceSkeleton skel = ServiceSkeleton::Create(runtime, sd, id).Value();
        ServiceProxy proxy = ServiceProxy::Create(runtime, sd, id).Value();

        std::atomic<std::uint32_t> stale_avail_after_clear{0U};
        std::atomic<bool> sub_cleared_avail{false};
        auto avail_fn = [&](ServiceAvailability avail, const DiscoveredServiceView&) {
            if (avail == ServiceAvailability::kAvailable) {
                stale_avail_after_clear.fetch_add(1U, std::memory_order_release);
            }
        };
        proxy.SetAvailabilityCallback(WrapAvailCallback(avail_fn));

        auto sub_state_fn = [&](SubscriptionState st) {
            if (st == SubscriptionState::kSubscribed) {
                proxy.SetAvailabilityCallback({});
                sub_cleared_avail.store(true, std::memory_order_release);
            }
        };
        auto sub = proxy
                       .SubscribeEvent<Batch3BEventSample>(
                           "evt", [](const Batch3BEventSample&) {}, {},
                           WrapSubStateCallback(sub_state_fn))
                       .Value();
        axon::osal::SleepFor(axon::osal::Milliseconds(25));
        AXON_EXPECT(skel.OfferService().HasValue());
        for (std::uint32_t i = 0U;
             i < 60U && !sub_cleared_avail.load(std::memory_order_acquire); ++i) {
            axon::osal::SleepFor(axon::osal::Milliseconds(5));
        }
        AXON_EXPECT(sub_cleared_avail.load(std::memory_order_acquire));
        AXON_EXPECT(stale_avail_after_clear.load(std::memory_order_acquire) == 0U);
        sub.Stop();
        proxy.Stop();
        skel.Stop();
    }

    // 5. P0-2 + P1-1 回归：真实 OnDiscoveryEvent 回调内自重入清空 + 外部并发清空必须等待排空，
    //    以及自重入 Stop() 后外部立即析构 ServiceProxy 零 UAF
    {
        const ServiceInstanceId id{"P02P11DrainAndDtorSvc", 1U, {1U, 0U}};
        ServiceSkeleton skel = ServiceSkeleton::Create(runtime, sd, id).Value();
        auto proxy_ptr = std::make_unique<ServiceProxy>(
            ServiceProxy::Create(runtime, sd, id).Value());

        axon::osal::Mutex mtx{};
        axon::osal::ConditionVariable cv{};
        bool after_self_clear = false;
        bool release = false;
        std::atomic<bool> cb_done{false};
        auto avail_fn = [&](ServiceAvailability avail, const DiscoveredServiceView&) {
            if (avail == ServiceAvailability::kAvailable) {
                proxy_ptr->SetAvailabilityCallback({});
                {
                    axon::osal::UniqueLock lock(mtx);
                    after_self_clear = true;
                    cv.NotifyAll();
                    cv.Wait(lock, [&release]() noexcept { return release; });
                }
                cb_done.store(true, std::memory_order_release);
            }
        };
        proxy_ptr->SetAvailabilityCallback(WrapAvailCallback(avail_fn));
        axon::osal::SleepFor(axon::osal::Milliseconds(25));
        AXON_EXPECT(skel.OfferService().HasValue());

        {
            axon::osal::UniqueLock lock(mtx);
            AXON_EXPECT(cv.WaitFor(lock, axon::osal::Milliseconds(500),
                                   [&after_self_clear]() noexcept { return after_self_clear; }));
        }

        // P1-1：即便回调内已将 avail_cb 清空，外部 SetAvailabilityCallback({}) 仍须等到回调真正退出
        std::atomic<bool> ext_clear_done{false};
        axon::osal::Thread clearer{};
        axon::osal::ThreadConfig tcfg{};
        tcfg.name = "avail_clear";
        AXON_EXPECT(clearer
                        .Start(tcfg,
                               [&proxy_ptr, &ext_clear_done]() noexcept {
                                   proxy_ptr->SetAvailabilityCallback({});
                                   ext_clear_done.store(true, std::memory_order_release);
                               })
                        .HasValue());
        axon::osal::SleepFor(axon::osal::Milliseconds(30));
        AXON_EXPECT(!ext_clear_done.load(std::memory_order_acquire));

        {
            axon::osal::LockGuard lock(mtx);
            release = true;
        }
        cv.NotifyAll();
        clearer.Join();
        AXON_EXPECT(ext_clear_done.load(std::memory_order_acquire));
        AXON_EXPECT(cb_done.load(std::memory_order_acquire));

        // P0-2：真实 OnDiscoveryEvent 触发 kUnavailable 时回调内自重入 Stop()，外部同时析构对象
        bool dtor_entered = false;
        bool dtor_release = false;
        auto stop_on_unavail = [&](ServiceAvailability avail, const DiscoveredServiceView&) {
            if (avail == ServiceAvailability::kUnavailable) {
                proxy_ptr->Stop();
                axon::osal::UniqueLock lock(mtx);
                dtor_entered = true;
                cv.NotifyAll();
                cv.Wait(lock, [&dtor_release]() noexcept { return dtor_release; });
            }
        };
        proxy_ptr->SetAvailabilityCallback(WrapAvailCallback(stop_on_unavail));
        axon::osal::SleepFor(axon::osal::Milliseconds(25));
        AXON_EXPECT(skel.StopOfferService().HasValue());
        {
            axon::osal::UniqueLock lock(mtx);
            AXON_EXPECT(cv.WaitFor(lock, axon::osal::Milliseconds(500),
                                   [&dtor_entered]() noexcept { return dtor_entered; }));
        }
        axon::osal::Thread destroyer{};
        axon::osal::ThreadConfig dcfg{};
        dcfg.name = "proxy_dtor";
        AXON_EXPECT(destroyer.Start(dcfg, [&proxy_ptr]() noexcept { proxy_ptr.reset(); })
                        .HasValue());
        axon::osal::SleepFor(axon::osal::Milliseconds(25));
        {
            axon::osal::LockGuard lock(mtx);
            dtor_release = true;
        }
        cv.NotifyAll();
        destroyer.Join();
        skel.Stop();
    }

    // 6. P1-2 + P1-3 + P2-3 回归：EventPublisher 并发 Publish/Stop、无 state_cb 订阅与上下线
    //    并发收敛一致、截断载荷反序列化失败复位 Sample::value 为默认值
    {
        const ServiceInstanceId id{"P12P13P23HardeningSvc", 1U, {1U, 0U}};
        ServiceSkeleton skel = ServiceSkeleton::Create(runtime, sd, id).Value();
        auto ev_pub = skel.CreateEvent<Batch3BEventSample>("sig").Value();
        AXON_EXPECT(skel.OfferService().HasValue());

        // P1-2：多线程并发 Publish 与 Stop 零数据竞争
        std::atomic<bool> stop_pub_loop{false};
        axon::osal::Thread pub_worker{};
        axon::osal::ThreadConfig pcfg{};
        pcfg.name = "pub_race";
        AXON_EXPECT(pub_worker
                        .Start(pcfg,
                               [&ev_pub, &stop_pub_loop]() noexcept {
                                   std::uint32_t n = 0U;
                                   while (!stop_pub_loop.load(std::memory_order_acquire)) {
                                       const auto r = ev_pub.Publish(Batch3BEventSample{++n, 1});
                                       AXON_EXPECT(
                                           r.HasValue() ||
                                           r.Error().code == axon::core::StatusCode::kUnavailable);
                                   }
                               })
                        .HasValue());
        axon::osal::SleepFor(axon::osal::Milliseconds(15));
        ev_pub.Stop();
        axon::osal::SleepFor(axon::osal::Milliseconds(15));
        stop_pub_loop.store(true, std::memory_order_release);
        pub_worker.Join();
        AXON_EXPECT(!ev_pub.IsReady());

        // P2-3：截断载荷触发反序列化中途失败时 sample.value 必须复位为默认构造值
        ServiceProxy proxy = ServiceProxy::Create(runtime, sd, id).Value();
        AXON_EXPECT(proxy.WaitForAvailable(axon::osal::Milliseconds(500)).HasValue());
        std::atomic<bool> trunc_checked{false};
        auto trunc_sub =
            proxy
                .SubscribeEventSample<Batch3BEventSample>(
                    "sig",
                    [&trunc_checked](const Sample<Batch3BEventSample>& s) {
                        AXON_EXPECT(!s.value_valid);
                        AXON_EXPECT(s.value.seq == 0U && s.value.value == 0);
                        trunc_checked.store(true, std::memory_order_release);
                    })
                .Value();
        detail::RouteStackBuf tbuf{};
        auto raw_pub = runtime.CreatePublisher(detail::FormatEventTopic(id, "sig", tbuf)).Value();
        // 仅发送前 4B（seq=0x12345678）截断后 4B，使 DeserializeFrom 在第 2 字段失败
        const std::array<std::uint8_t, 4U> truncated = {0x78U, 0x56U, 0x34U, 0x12U};
        AXON_EXPECT(
            raw_pub.Publish(axon::core::ConstByteSpan(truncated.data(), truncated.size()))
                .HasValue());
        for (std::uint32_t i = 0U; i < 60U && !trunc_checked.load(std::memory_order_acquire); ++i) {
            axon::osal::SleepFor(axon::osal::Milliseconds(5));
        }
        AXON_EXPECT(trunc_checked.load(std::memory_order_acquire));
        trunc_sub.Stop();
        raw_pub.Stop();

        // P1-3：无 state_cb 的 SubscribeEvent 与高频上下线并发，收敛后状态严格与 Availability 一致
        for (std::uint32_t round = 0U; round < 6U; ++round) {
            AXON_EXPECT(skel.StopOfferService().HasValue());
            auto no_cb_sub =
                proxy
                    .SubscribeEvent<Batch3BEventSample>("sig", [](const Batch3BEventSample&) {})
                    .Value();
            AXON_EXPECT(skel.OfferService().HasValue());
            AXON_EXPECT(proxy.WaitForAvailable(axon::osal::Milliseconds(500)).HasValue());
            for (std::uint32_t w = 0U;
                 w < 40U && no_cb_sub.State() != SubscriptionState::kSubscribed; ++w) {
                axon::osal::SleepFor(axon::osal::Milliseconds(5));
            }
            AXON_EXPECT(no_cb_sub.State() == SubscriptionState::kSubscribed);
            no_cb_sub.Stop();
        }

        proxy.Stop();
        skel.Stop();
    }

    sd.Stop();
    runtime.Stop();
}

// =================================================================================================
// Batch 3C：FieldSkeleton / FieldProxy / FieldValue 单元测试
// =================================================================================================

struct HvacTempValue {
    std::int32_t celsius_x10{220};
    std::uint8_t fan_level{1U};

    AXON_SERDE_FIELDS(celsius_x10, fan_level)
};

class FieldIamController final : public axon::soa::IServiceAccessController {
public:
    [[nodiscard]] bool IsAuthMethod(std::string_view) const noexcept override { return false; }

    [[nodiscard]] axon::soa::AuthDecision Authorize(
        const axon::soa::AccessRequest& req) noexcept override {
        if (deny_set.load(std::memory_order_acquire) && req.method_name == "__set_target_temp") {
            return axon::soa::AuthDecision::kNoPermission;
        }
        if (expire_get.load(std::memory_order_acquire) && req.method_name == "__get_target_temp") {
            return axon::soa::AuthDecision::kTokenExpired;
        }
        return axon::soa::AuthDecision::kAllow;
    }

    std::atomic<bool> deny_set{false};
    std::atomic<bool> expire_get{false};
};

void TestFieldFullDuplexGetSetUpdateAndReadOnly() {
    using namespace axon::soa;

    axon::comm::CommConfig cfg{};
    cfg.io.worker_threads = 2U;
    axon::comm::CommRuntime runtime{};
    AXON_EXPECT(runtime.Start(cfg).HasValue());

    ServiceDiscovery sd{};
    DiscoveryConfig sd_cfg{};
    sd_cfg.offer_interval_ms = 60U;
    sd_cfg.offer_ttl_ms = 300U;
    sd_cfg.ttl_check_interval_ms = 25U;
    AXON_EXPECT(sd.Start(runtime, sd_cfg).HasValue());

    const ServiceInstanceId id{"HvacFieldSvc", 1U, {1U, 0U}};
    auto iam = std::make_shared<FieldIamController>();
    ServiceSkeleton skel = ServiceSkeleton::Create(runtime, sd, id, iam).Value();

    // 1. CreateField 名称/长度（58B 上限与 __ 保留前缀）/域校验
    AXON_EXPECT(skel.CreateField<HvacTempValue>("__reserved", HvacTempValue{}).Error().code ==
                axon::core::StatusCode::kInvalidArgument);
    const std::string name_59(59U, 'f');
    AXON_EXPECT(skel.CreateField<HvacTempValue>(name_59, HvacTempValue{}).Error().code ==
                axon::core::StatusCode::kInvalidArgument);
    axon::comm::QosPolicy bad_qos{};
    bad_qos.transport_name = "other_domain";
    AXON_EXPECT(
        skel.CreateField<HvacTempValue>("target_temp", HvacTempValue{}, {}, bad_qos).Error().code ==
        axon::core::StatusCode::kInvalidArgument);

    axon::comm::QosPolicy e2e_qos{};
    e2e_qos.e2e.enabled = true;
    e2e_qos.e2e.data_id = 0x4242U;
    e2e_qos.e2e.max_delta_counter = 2U;

    auto writable_res = skel.CreateField<HvacTempValue>(
        "target_temp", HvacTempValue{220, 2U},
        [](const HvacTempValue& req) -> axon::core::Result<HvacTempValue> {
            if (req.celsius_x10 < 160 || req.celsius_x10 > 320) {
                return axon::core::Result<HvacTempValue>::Err(
                    MakeSoaError(axon::core::StatusCode::kInvalidArgument));
            }
            HvacTempValue accepted = req;
            if (accepted.fan_level > 5U) {
                accepted.fan_level = 5U;
            }
            return axon::core::Result<HvacTempValue>::Ok(accepted);
        },
        e2e_qos);
    AXON_EXPECT(writable_res.HasValue());
    FieldSkeleton<HvacTempValue> temp_field = std::move(writable_res.Value());

    // 重名注册拦截
    AXON_EXPECT(skel.CreateField<HvacTempValue>("target_temp", HvacTempValue{}).Error().code ==
                axon::core::StatusCode::kAlreadyExists);

    // 只读字段（无 validator）
    auto ro_res = skel.CreateField<HvacTempValue>("ambient_temp", HvacTempValue{255, 0U});
    AXON_EXPECT(ro_res.HasValue());
    FieldSkeleton<HvacTempValue> ro_field = std::move(ro_res.Value());

    // 未 Offer 前可本地 Get 初值（version==1），但不可 Update 广播
    const auto init_snap = temp_field.Get();
    AXON_EXPECT(init_snap.HasValue() && init_snap.Value().version == 1U &&
                init_snap.Value().value.celsius_x10 == 220);
    AXON_EXPECT(!temp_field.IsReady());
    AXON_EXPECT(temp_field.Update(HvacTempValue{230, 3U}).Error().code ==
                axon::core::StatusCode::kUnavailable);

    // 创建 Proxy 与 FieldProxy，并在受管线程中检查 Get/Set 防死锁拦截
    ProxyOptions p_opt{};
    p_opt.default_rpc_timeout_ms = 400U;
    ServiceProxy proxy = ServiceProxy::Create(runtime, sd, id, p_opt).Value();

    // 非法 FieldProxy 校验
    FieldProxy<HvacTempValue> bad_fp = proxy.Field<HvacTempValue>("__bad_field");
    AXON_EXPECT(bad_fp.Get().Error().code == axon::core::StatusCode::kInvalidArgument);
    AXON_EXPECT(bad_fp.Set(HvacTempValue{}).Error().code ==
                axon::core::StatusCode::kInvalidArgument);

    FieldProxy<HvacTempValue> temp_proxy = proxy.Field<HvacTempValue>("target_temp", e2e_qos);
    FieldProxy<HvacTempValue> ro_proxy = proxy.Field<HvacTempValue>("ambient_temp");
    AXON_EXPECT(temp_proxy.FieldName() == "target_temp");

    std::atomic<bool> tp_get_blocked{false};
    std::atomic<bool> tp_set_blocked{false};
    const auto reg_probe = skel.RegisterMethod<SkeletonAddReq, SkeletonAddResp>(
        "probe_guard", [&](const CallContext&, const SkeletonAddReq&) {
            if (temp_proxy.Get(axon::osal::Milliseconds(50)).Error().code ==
                axon::core::StatusCode::kInvalidArgument) {
                tp_get_blocked.store(true, std::memory_order_release);
            }
            if (temp_proxy.Set(HvacTempValue{240, 2U}, axon::osal::Milliseconds(50)).Error().code ==
                axon::core::StatusCode::kInvalidArgument) {
                tp_set_blocked.store(true, std::memory_order_release);
            }
            return axon::core::Result<SkeletonAddResp>::Ok(SkeletonAddResp{1});
        });
    AXON_EXPECT(reg_probe.HasValue());

    AXON_EXPECT(skel.OfferService().HasValue());
    AXON_EXPECT(proxy.WaitForAvailable(axon::osal::Milliseconds(500)).HasValue());
    AXON_EXPECT(temp_field.IsReady());

    // 2. 订阅 Notifier（值回调 + Sample E2E 回调）并验证 Get / Set / Update 全闭环
    axon::osal::Mutex mtx{};
    axon::osal::ConditionVariable cv{};
    std::vector<FieldValue<HvacTempValue>> notified{};
    std::vector<Sample<FieldValue<HvacTempValue>>> sample_notified{};

    auto sub1 = temp_proxy
                    .Subscribe([&](const FieldValue<HvacTempValue>& fv) {
                        {
                            axon::osal::LockGuard lock(mtx);
                            notified.push_back(fv);
                        }
                        cv.NotifyAll();
                    })
                    .Value();
    E2ESmConfig sm_cfg{};
    sm_cfg.min_ok_state_init = 1U;
    sm_cfg.window_size = 4U;
    auto sub2 = temp_proxy
                    .SubscribeSample(
                        [&](const Sample<FieldValue<HvacTempValue>>& s) {
                            {
                                axon::osal::LockGuard lock(mtx);
                                sample_notified.push_back(s);
                            }
                            cv.NotifyAll();
                        },
                        e2e_qos, sm_cfg)
                    .Value();

    // 初值 Get（version == 1）
    const auto g1 = temp_proxy.Get();
    AXON_EXPECT(g1.HasValue() && g1.Value().version == 1U && g1.Value().value.celsius_x10 == 220);

    // 合法 Set（fan_level 9 被 validator 夹紧为 5，version -> 2，并触发 Notifier）
    const auto s1 = temp_proxy.Set(HvacTempValue{245, 9U});
    AXON_EXPECT(s1.HasValue() && s1.Value().version == 2U && s1.Value().value.celsius_x10 == 245 &&
                s1.Value().value.fan_level == 5U);

    // 非法 Set（超出范围被 validator 拒绝，缓存与版本不变）
    const auto s_bad = temp_proxy.Set(HvacTempValue{400, 1U});
    AXON_EXPECT(!s_bad.HasValue() &&
                s_bad.Error().code == axon::core::StatusCode::kInvalidArgument);
    const auto g_after_bad = temp_proxy.Get();
    AXON_EXPECT(g_after_bad.HasValue() && g_after_bad.Value().version == 2U &&
                g_after_bad.Value().value.celsius_x10 == 245);

    // 服务端主动 Update（version -> 3，触发 Notifier 到达 sub1/sub2）
    AXON_EXPECT(temp_field.Update(HvacTempValue{260, 4U}).HasValue());
    {
        axon::osal::UniqueLock lock(mtx);
        const bool got_both = cv.WaitFor(lock, axon::osal::Milliseconds(500), [&]() noexcept {
            return !notified.empty() && !sample_notified.empty() &&
                   notified.back().version == 3U && sample_notified.back().value.version == 3U;
        });
        AXON_EXPECT(got_both);
        if (!notified.empty()) {
            AXON_EXPECT(notified.back().value.celsius_x10 == 260);
        }
        if (!sample_notified.empty()) {
            AXON_EXPECT(sample_notified.back().value_valid);
            AXON_EXPECT(sample_notified.back().sm_state == E2ESmState::kValid);
        }
    }

    // 只读字段 Get 成功、Set 返回 kPermissionDenied
    const auto ro_get = ro_proxy.Get();
    AXON_EXPECT(ro_get.HasValue() && ro_get.Value().value.celsius_x10 == 255);
    AXON_EXPECT(ro_proxy.Set(HvacTempValue{180, 1U}).Error().code ==
                axon::core::StatusCode::kPermissionDenied);

    // 3. IAM 鉴权自动覆盖 __get_ / __set_
    iam->deny_set.store(true, std::memory_order_release);
    AXON_EXPECT(temp_proxy.Set(HvacTempValue{210, 1U}).Error().code ==
                axon::core::StatusCode::kPermissionDenied);
    iam->deny_set.store(false, std::memory_order_release);
    iam->expire_get.store(true, std::memory_order_release);
    AXON_EXPECT(temp_proxy.Get().Error().code == axon::core::StatusCode::kUnauthorized);
    iam->expire_get.store(false, std::memory_order_release);

    // 4. 受管回调线程内 Get/Set 防死锁拦截
    const auto probe = proxy.Call<SkeletonAddReq, SkeletonAddResp>("probe_guard", {1, 2});
    AXON_EXPECT(probe.HasValue());
    AXON_EXPECT(tp_get_blocked.load(std::memory_order_acquire));
    AXON_EXPECT(tp_set_blocked.load(std::memory_order_acquire));

    // 5. Stop 语义校验
    temp_proxy.Stop();
    AXON_EXPECT(temp_proxy.Get().Error().code == axon::core::StatusCode::kUnavailable);
    temp_field.Stop();
    AXON_EXPECT(temp_field.Get().Error().code == axon::core::StatusCode::kUnavailable);
    AXON_EXPECT(temp_field.Update(HvacTempValue{200, 1U}).Error().code ==
                axon::core::StatusCode::kUnavailable);

    sub2.Stop();
    sub1.Stop();
    ro_proxy.Stop();
    ro_field.Stop();
    proxy.Stop();
    skel.Stop();
    sd.Stop();
    runtime.Stop();
}

void TestFieldOutOfOrderVersionDropAndRestartResync() {
    using namespace axon::soa;

    axon::comm::CommConfig cfg{};
    cfg.io.worker_threads = 2U;
    axon::comm::CommRuntime runtime{};
    AXON_EXPECT(runtime.Start(cfg).HasValue());

    ServiceDiscovery sd{};
    DiscoveryConfig sd_cfg{};
    sd_cfg.offer_interval_ms = 60U;
    sd_cfg.offer_ttl_ms = 400U;
    sd_cfg.ttl_check_interval_ms = 25U;
    AXON_EXPECT(sd.Start(runtime, sd_cfg).HasValue());

    const ServiceInstanceId id{"FieldOrderSvc", 3U, {1U, 0U}};
    ServiceSkeleton skel1 = ServiceSkeleton::Create(runtime, sd, id).Value();
    FieldSkeleton<HvacTempValue> f1 =
        skel1.CreateField<HvacTempValue>("temp", HvacTempValue{200, 1U}).Value();
    AXON_EXPECT(skel1.OfferService().HasValue());

    ServiceProxy proxy = ServiceProxy::Create(runtime, sd, id).Value();
    AXON_EXPECT(proxy.WaitForAvailable(axon::osal::Milliseconds(500)).HasValue());

    FieldProxy<HvacTempValue> fp = proxy.Field<HvacTempValue>("temp");

    axon::osal::Mutex mtx{};
    axon::osal::ConditionVariable cv{};
    std::vector<std::uint64_t> seen_versions{};
    auto sub = fp.Subscribe([&](const FieldValue<HvacTempValue>& fv) {
                     {
                         axon::osal::LockGuard lock(mtx);
                         seen_versions.push_back(fv.version);
                     }
                     cv.NotifyAll();
                 })
                   .Value();

    // 手工向 Field Notifier 主题注入乱序版本：5 -> 3(丢) -> 5(丢) -> 6(收)
    detail::RouteStackBuf tbuf{};
    const std::string_view fld_topic = detail::FormatFieldNotifierTopic(id, "temp", tbuf);
    auto raw_pub = runtime.CreateTypedPublisher<FieldValue<HvacTempValue>>(fld_topic).Value();

    AXON_EXPECT(raw_pub.Publish(FieldValue<HvacTempValue>{HvacTempValue{210, 1U}, 5U}).HasValue());
    AXON_EXPECT(raw_pub.Publish(FieldValue<HvacTempValue>{HvacTempValue{205, 1U}, 3U}).HasValue());
    AXON_EXPECT(raw_pub.Publish(FieldValue<HvacTempValue>{HvacTempValue{210, 1U}, 5U}).HasValue());
    AXON_EXPECT(raw_pub.Publish(FieldValue<HvacTempValue>{HvacTempValue{225, 2U}, 6U}).HasValue());

    {
        axon::osal::UniqueLock lock(mtx);
        AXON_EXPECT(cv.WaitFor(lock, axon::osal::Milliseconds(500),
                               [&]() noexcept { return seen_versions.size() >= 2U; }));
        AXON_EXPECT(seen_versions.size() == 2U);
        AXON_EXPECT(seen_versions[0] == 5U);
        AXON_EXPECT(seen_versions[1] == 6U);
    }

    // 风险 1 回归：新代次 Notifier 抢先于服务发现 kRestarted 到达（客户端 provider_epoch_atomic
    // 尚未更新），凭借帧内自描述 provider_epoch 必须立即重置水位接收 version=1，并拒绝滞后旧代次
    const auto g_cur = fp.Get();
    AXON_EXPECT(g_cur.HasValue() && g_cur.Value().provider_epoch > 0U);
    const std::uint64_t old_epoch = g_cur.Value().provider_epoch;
    const std::uint64_t ahead_epoch = old_epoch + 100U;
    AXON_EXPECT(
        raw_pub.Publish(FieldValue<HvacTempValue>{HvacTempValue{175, 1U}, 1U, ahead_epoch})
            .HasValue());
    // 注入一条旧代次更高版本号（old_epoch, version=99）的延迟帧，必须被严格拒绝
    AXON_EXPECT(
        raw_pub.Publish(FieldValue<HvacTempValue>{HvacTempValue{299, 5U}, 99U, old_epoch})
            .HasValue());
    AXON_EXPECT(
        raw_pub.Publish(FieldValue<HvacTempValue>{HvacTempValue{176, 2U}, 2U, ahead_epoch})
            .HasValue());
    {
        axon::osal::UniqueLock lock(mtx);
        AXON_EXPECT(cv.WaitFor(lock, axon::osal::Milliseconds(500), [&]() noexcept {
            return seen_versions.size() >= 4U && seen_versions.back() == 2U;
        }));
        AXON_EXPECT(seen_versions.size() == 4U);
        AXON_EXPECT(seen_versions[2] == 1U);
        AXON_EXPECT(seen_versions[3] == 2U);
    }

    // 模拟服务端进程重启（新 Skeleton 重新 Offer 产生更高 provider_epoch，版本重置回 1）
    std::atomic<bool> saw_restarted{false};
    auto avail_fn = [&saw_restarted](ServiceAvailability av, const DiscoveredServiceView&) {
        if (av == ServiceAvailability::kRestarted) {
            saw_restarted.store(true, std::memory_order_release);
        }
    };
    proxy.SetAvailabilityCallback(WrapAvailCallback(avail_fn));

    // 先下线旧实例但不等待过期，立即启动新实例产生更高 epoch
    f1.Stop();
    skel1.Stop();

    ServiceSkeleton skel2 = ServiceSkeleton::Create(runtime, sd, id).Value();
    FieldSkeleton<HvacTempValue> f2 =
        skel2.CreateField<HvacTempValue>("temp", HvacTempValue{190, 1U}).Value();
    AXON_EXPECT(skel2.OfferService().HasValue());
    AXON_EXPECT(proxy.WaitForAvailable(axon::osal::Milliseconds(500)).HasValue());

    // 重建 FieldProxy 验证真实新实例（高于原 old_epoch）的 Get(version==1) 与 Notifier(version==2)
    sub.Stop();
    fp.Stop();
    FieldProxy<HvacTempValue> fp2 = proxy.Field<HvacTempValue>("temp");
    std::vector<std::uint64_t> seen_v2{};
    auto sub2 = fp2.Subscribe([&](const FieldValue<HvacTempValue>& fv) {
                       {
                           axon::osal::LockGuard lock(mtx);
                           seen_v2.push_back(fv.version);
                       }
                       cv.NotifyAll();
                   })
                    .Value();
    const auto g_new = fp2.Get();
    AXON_EXPECT(g_new.HasValue() && g_new.Value().version == 1U &&
                g_new.Value().value.celsius_x10 == 190 && g_new.Value().provider_epoch > old_epoch);
    AXON_EXPECT(f2.Update(HvacTempValue{195, 2U}).HasValue());
    {
        axon::osal::UniqueLock lock(mtx);
        AXON_EXPECT(cv.WaitFor(lock, axon::osal::Milliseconds(500), [&]() noexcept {
            return !seen_v2.empty() && seen_v2.back() == 2U;
        }));
    }

    raw_pub.Stop();
    sub2.Stop();
    fp2.Stop();
    proxy.Stop();
    f2.Stop();
    skel2.Stop();
    sd.Stop();
    runtime.Stop();
}

void TestFieldHotPathZeroHeapGuard() {
    using namespace axon::soa;

    const std::string long_bus = "long_field_zero_heap_transport_domain_over32_bytes";
    const std::string long_svc = "LongFieldZeroHeapVehicleServiceName_Over32Bytes";
    const std::string long_fld = "long_field_name_exceeding_32_bytes_sso_limit";
    AXON_EXPECT(long_bus.size() > 32U && long_svc.size() > 32U && long_fld.size() > 32U &&
                long_fld.size() <= detail::kMaxFieldNameLen);

    axon::comm::CommConfig cfg{};
    cfg.io.worker_threads = 2U;
    cfg.default_transport_name = long_bus;
    axon::comm::TransportEntryConfig tr{};
    tr.name = long_bus;
    tr.kind = axon::comm::TransportKind::kInProc;
    cfg.transports.push_back(tr);

    axon::comm::CommRuntime runtime{};
    AXON_EXPECT(runtime.Start(cfg).HasValue());

    ServiceDiscovery sd{};
    DiscoveryConfig sd_cfg{};
    sd_cfg.sd_transport_name = long_bus;
    sd_cfg.offer_interval_ms = 60U;
    sd_cfg.offer_ttl_ms = 300U;
    sd_cfg.ttl_check_interval_ms = 25U;
    AXON_EXPECT(sd.Start(runtime, sd_cfg).HasValue());

    const ServiceInstanceId id{long_svc, 1U, {1U, 0U}};
    auto iam = std::make_shared<FieldIamController>();
    SkeletonOptions skel_opt{};
    skel_opt.rpc_qos.transport_name = long_bus;
    ServiceSkeleton skel = ServiceSkeleton::Create(runtime, sd, id, iam, skel_opt).Value();

    axon::comm::QosPolicy e2e_qos{};
    e2e_qos.transport_name = long_bus;
    e2e_qos.e2e.enabled = true;
    e2e_qos.e2e.data_id = 0x5151U;
    e2e_qos.e2e.max_delta_counter = 2U;

    FieldSkeleton<HvacTempValue> field =
        skel.CreateField<HvacTempValue>(
                long_fld, HvacTempValue{220, 2U},
                [](const HvacTempValue& req) -> axon::core::Result<HvacTempValue> {
                    if (req.celsius_x10 > 300) {
                        return axon::core::Result<HvacTempValue>::Err(
                            MakeSoaError(axon::core::StatusCode::kInvalidArgument));
                    }
                    return axon::core::Result<HvacTempValue>::Ok(req);
                },
                e2e_qos)
            .Value();
    AXON_EXPECT(skel.OfferService().HasValue());

    ProxyOptions px_opt{};
    px_opt.rpc_qos.transport_name = long_bus;
    px_opt.default_rpc_timeout_ms = 500U;
    ServiceProxy proxy = ServiceProxy::Create(runtime, sd, id, px_opt).Value();
    AXON_EXPECT(proxy.WaitForAvailable(axon::osal::Milliseconds(500)).HasValue());

    FieldProxy<HvacTempValue> fp = proxy.Field<HvacTempValue>(long_fld, e2e_qos);

    std::atomic<std::uint32_t> val_hits{0U};
    std::atomic<std::uint32_t> sample_valid_hits{0U};
    std::atomic<std::uint32_t> sample_err_hits{0U};

    auto sub_val = fp.Subscribe([&val_hits](const FieldValue<HvacTempValue>&) {
                         val_hits.fetch_add(1U, std::memory_order_release);
                     })
                       .Value();
    E2ESmConfig sm_cfg{};
    sm_cfg.min_ok_state_init = 1U;
    sm_cfg.window_size = 4U;
    auto sub_smp = fp.SubscribeSample(
                         [&](const Sample<FieldValue<HvacTempValue>>& s) {
                             if (s.value_valid) {
                                 sample_valid_hits.fetch_add(1U, std::memory_order_release);
                             } else {
                                 sample_err_hits.fetch_add(1U, std::memory_order_release);
                             }
                         },
                         e2e_qos, sm_cfg)
                       .Value();

    // 预建无 E2E 原始发布器以构造 0 堆 E2E 异常帧与乱序旧版本帧
    detail::RouteStackBuf tbuf{};
    const std::string_view fld_topic = detail::FormatFieldNotifierTopic(id, long_fld, tbuf);
    axon::comm::QosPolicy raw_qos{};
    raw_qos.transport_name = long_bus;
    auto bad_e2e_pub = runtime.CreatePublisher(fld_topic, raw_qos).Value();
    auto stale_e2e_pub = runtime.CreateTypedPublisher<FieldValue<HvacTempValue>>(fld_topic, e2e_qos)
                             .Value();

    // 预热冷路径一次，确保 RPC/EventLoop 线程和初始快照已就绪
    AXON_EXPECT(fp.Get().HasValue());
    AXON_EXPECT(field.Update(HvacTempValue{221, 2U}).HasValue());
    for (std::uint32_t i = 0U;
         i < 60U && (val_hits.load(std::memory_order_acquire) < 1U ||
                     sample_valid_hits.load(std::memory_order_acquire) < 1U);
         ++i) {
        axon::osal::SleepFor(axon::osal::Milliseconds(5));
    }
    AXON_EXPECT(val_hits.load(std::memory_order_acquire) >= 1U);
    AXON_EXPECT(sample_valid_hits.load(std::memory_order_acquire) >= 1U);

    // 停掉 SD 周期心跳外的干扰：开启全局 operator new 守卫，覆盖全部 Field 热路径严格 0 堆
    const std::uint32_t val_before = val_hits.load(std::memory_order_acquire);
    const std::uint32_t smp_before = sample_valid_hits.load(std::memory_order_acquire);
    const std::uint32_t err_before = sample_err_hits.load(std::memory_order_acquire);
    const std::array<std::uint8_t, 4U> corrupt_bytes = {0xFFU, 0x00U, 0xAAU, 0x55U};

    g_global_alloc_count.store(0U, std::memory_order_release);
    g_track_global_allocs.store(true, std::memory_order_release);

    // 1. FieldSkeleton::IsReady / Topic / Get / Update
    AXON_EXPECT(field.IsReady());
    AXON_EXPECT(!field.Topic().empty());
    const auto sk_get = field.Get();
    AXON_EXPECT(sk_get.HasValue() && sk_get.Value().provider_epoch > 0U);
    AXON_EXPECT(field.Update(HvacTempValue{230, 3U}).HasValue());

    // 2. FieldProxy::Get / Set（接受 + validator 拒绝）
    const auto px_get = fp.Get();
    AXON_EXPECT(px_get.HasValue() && px_get.Value().value.celsius_x10 == 230);
    const auto px_set_ok = fp.Set(HvacTempValue{240, 4U});
    AXON_EXPECT(px_set_ok.HasValue() && px_set_ok.Value().value.celsius_x10 == 240);
    const auto px_set_rej = fp.Set(HvacTempValue{500, 1U});
    AXON_EXPECT(!px_set_rej.HasValue() &&
                px_set_rej.Error().code == axon::core::StatusCode::kInvalidArgument);

    // 3. 乱序旧版本 Notifier 丢弃（version=1 < 当前水位）
    const FieldValue<HvacTempValue> stale_fv{HvacTempValue{180, 1U}, 1U,
                                             sk_get.Value().provider_epoch};
    AXON_EXPECT(stale_e2e_pub.Publish(stale_fv).HasValue());

    // 4. E2E 异常帧交付 SubscribeSample（value_valid == false）
    AXON_EXPECT(
        bad_e2e_pub.Publish(axon::core::ConstByteSpan(corrupt_bytes.data(), corrupt_bytes.size()))
            .HasValue());

    for (std::uint32_t i = 0U;
         i < 80U && (val_hits.load(std::memory_order_acquire) < val_before + 2U ||
                     sample_valid_hits.load(std::memory_order_acquire) < smp_before + 2U ||
                     sample_err_hits.load(std::memory_order_acquire) < err_before + 1U);
         ++i) {
        axon::osal::SleepFor(axon::osal::Milliseconds(5));
    }

    g_track_global_allocs.store(false, std::memory_order_release);
    AXON_EXPECT(val_hits.load(std::memory_order_acquire) == val_before + 2U);
    AXON_EXPECT(sample_valid_hits.load(std::memory_order_acquire) == smp_before + 2U);
    AXON_EXPECT(sample_err_hits.load(std::memory_order_acquire) >= err_before + 1U);
    AXON_EXPECT(g_global_alloc_count.load(std::memory_order_acquire) == 0U);

    stale_e2e_pub.Stop();
    bad_e2e_pub.Stop();
    sub_smp.Stop();
    sub_val.Stop();
    fp.Stop();
    proxy.Stop();
    field.Stop();
    skel.Stop();
    sd.Stop();
    runtime.Stop();
}

void TestFieldConcurrencyDrainAndSelfReentrantStop() {
    using namespace axon::soa;

    axon::comm::CommConfig cfg{};
    cfg.io.worker_threads = 2U;
    axon::comm::CommRuntime runtime{};
    AXON_EXPECT(runtime.Start(cfg).HasValue());

    ServiceDiscovery sd{};
    DiscoveryConfig sd_cfg{};
    sd_cfg.offer_interval_ms = 60U;
    sd_cfg.offer_ttl_ms = 300U;
    sd_cfg.ttl_check_interval_ms = 25U;
    AXON_EXPECT(sd.Start(runtime, sd_cfg).HasValue());

    // 1. set_validator 内自重入 FieldSkeleton::Stop() 零死锁；慢 validator 外部 Stop() 同步排空
    {
        const ServiceInstanceId id{"FieldDrainSkelSvc", 1U, {1U, 0U}};
        ServiceSkeleton skel = ServiceSkeleton::Create(runtime, sd, id).Value();
        FieldSkeleton<HvacTempValue> self_stop_fld{};
        self_stop_fld =
            skel.CreateField<HvacTempValue>(
                    "self_stop", HvacTempValue{200, 1U},
                    [&self_stop_fld](
                        const HvacTempValue& req) -> axon::core::Result<HvacTempValue> {
                        self_stop_fld.Stop();
                        return axon::core::Result<HvacTempValue>::Ok(req);
                    })
                .Value();

        axon::osal::Mutex gate_mtx{};
        axon::osal::ConditionVariable gate_cv{};
        bool validator_entered = false;
        std::atomic<bool> validator_finished{false};
        FieldSkeleton<HvacTempValue> slow_fld =
            skel.CreateField<HvacTempValue>(
                    "slow_val", HvacTempValue{200, 1U},
                    [&](const HvacTempValue& req) -> axon::core::Result<HvacTempValue> {
                        {
                            axon::osal::LockGuard lock(gate_mtx);
                            validator_entered = true;
                        }
                        gate_cv.NotifyAll();
                        axon::osal::SleepFor(axon::osal::Milliseconds(80));
                        validator_finished.store(true, std::memory_order_release);
                        return axon::core::Result<HvacTempValue>::Ok(req);
                    })
                .Value();

        AXON_EXPECT(skel.OfferService().HasValue());
        ServiceProxy proxy = ServiceProxy::Create(runtime, sd, id).Value();
        AXON_EXPECT(proxy.WaitForAvailable(axon::osal::Milliseconds(500)).HasValue());

        // 自重入 Stop：Set 返回 kUnavailable 且绝不死锁
        FieldProxy<HvacTempValue> fp_self = proxy.Field<HvacTempValue>("self_stop");
        const auto self_res = fp_self.Set(HvacTempValue{210, 2U});
        AXON_EXPECT(!self_res.HasValue() &&
                    self_res.Error().code == axon::core::StatusCode::kUnavailable);

        // 并发慢 validator + 外部 FieldSkeleton::Stop()：Stop 必须阻塞至 validator 完全退出
        FieldProxy<HvacTempValue> fp_slow = proxy.Field<HvacTempValue>("slow_val");
        axon::osal::Thread caller{};
        axon::osal::ThreadConfig tcfg{};
        tcfg.name = "fld_slow_set";
        AXON_EXPECT(caller
                        .Start(tcfg,
                               [&fp_slow]() noexcept {
                                   const auto r = fp_slow.Set(HvacTempValue{250, 2U});
                                   AXON_EXPECT(!r.HasValue());
                               })
                        .HasValue());
        {
            axon::osal::UniqueLock lock(gate_mtx);
            AXON_EXPECT(gate_cv.WaitFor(lock, axon::osal::Milliseconds(1000),
                                        [&validator_entered]() noexcept {
                                            return validator_entered;
                                        }));
        }
        slow_fld.Stop();
        AXON_EXPECT(validator_finished.load(std::memory_order_acquire));
        caller.Join();

        fp_slow.Stop();
        fp_self.Stop();
        proxy.Stop();
        self_stop_fld.Stop();
        skel.Stop();
    }

    // 2. Notifier 回调自重入 FieldProxy::Stop() 零死锁 + 慢回调外部 Stop() 排空 + 同名 Event/Field
    //    在 ServiceProxy::GetE2EState() 互不冲突（P1-2）
    {
        const ServiceInstanceId id{"FieldDrainProxySvc", 1U, {1U, 0U}};
        ServiceSkeleton skel = ServiceSkeleton::Create(runtime, sd, id).Value();
        axon::comm::QosPolicy e2e_qos{};
        e2e_qos.e2e.enabled = true;
        e2e_qos.e2e.data_id = 0x6262U;
        e2e_qos.e2e.max_delta_counter = 2U;

        EventPublisher<Batch3BEventSample> ev_same =
            skel.CreateEvent<Batch3BEventSample>("temp", e2e_qos).Value();
        FieldSkeleton<HvacTempValue> fld_same =
            skel.CreateField<HvacTempValue>("temp", HvacTempValue{200, 1U}, {}, e2e_qos).Value();
        AXON_EXPECT(skel.OfferService().HasValue());

        ServiceProxy proxy = ServiceProxy::Create(runtime, sd, id).Value();
        AXON_EXPECT(proxy.WaitForAvailable(axon::osal::Milliseconds(500)).HasValue());

        FieldProxy<HvacTempValue> fp = proxy.Field<HvacTempValue>("temp", e2e_qos);
        E2ESmConfig sm_cfg{};
        sm_cfg.min_ok_state_init = 1U;
        sm_cfg.window_size = 4U;

        // 先订阅同名 Field Sample 并推进到 kValid；Event 未收到帧时 GetE2EState("temp") 须仍为 kNoData
        std::atomic<bool> fld_smp_got{false};
        auto fld_sub = fp.SubscribeSample(
                             [&fld_smp_got](const Sample<FieldValue<HvacTempValue>>& s) {
                                 if (s.value_valid && s.sm_state == E2ESmState::kValid) {
                                     fld_smp_got.store(true, std::memory_order_release);
                                 }
                             },
                             e2e_qos, sm_cfg)
                           .Value();
        auto ev_sub = proxy
                          .SubscribeEventSample<Batch3BEventSample>(
                              "temp", [](const Sample<Batch3BEventSample>&) {}, e2e_qos, sm_cfg)
                          .Value();
        AXON_EXPECT(fld_same.Update(HvacTempValue{215, 2U}).HasValue());
        for (std::uint32_t i = 0U; i < 60U && !fld_smp_got.load(std::memory_order_acquire); ++i) {
            axon::osal::SleepFor(axon::osal::Milliseconds(5));
        }
        AXON_EXPECT(fld_smp_got.load(std::memory_order_acquire));
        AXON_EXPECT(proxy.GetE2EState("temp") == E2ESmState::kNoData);

        // Notifier 回调自重入 fp.Stop() 零死锁
        std::atomic<bool> self_stopped{false};
        auto reent_sub = fp.Subscribe([&](const FieldValue<HvacTempValue>&) {
                               fp.Stop();
                               self_stopped.store(true, std::memory_order_release);
                           })
                             .Value();
        AXON_EXPECT(fld_same.Update(HvacTempValue{225, 3U}).HasValue());
        for (std::uint32_t i = 0U; i < 60U && !self_stopped.load(std::memory_order_acquire); ++i) {
            axon::osal::SleepFor(axon::osal::Milliseconds(5));
        }
        AXON_EXPECT(self_stopped.load(std::memory_order_acquire));

        reent_sub.Stop();
        ev_sub.Stop();
        fld_sub.Stop();
        fp.Stop();
        proxy.Stop();
        fld_same.Stop();
        ev_same.Stop();
        skel.Stop();
    }

    sd.Stop();
    runtime.Stop();
}

// =================================================================================================
// Batch 4A：ServiceFramework 与 Application 单元测试
// =================================================================================================

void TestServiceFrameworkLifecycleEnvMergeAndFactories() {
    using namespace axon::soa;

    // 1. 环境变量优先级合并：显式 SoaConfig > 环境变量 > 代码默认值，非法环境变量回退默认值
    AXON_EXPECT(axon::osal::SetEnv("AXON_APP_NAME", "env_cockpit_swc").HasValue());
    AXON_EXPECT(axon::osal::SetEnv("AXON_SOA_OFFER_INTERVAL_MS", "120").HasValue());
    AXON_EXPECT(axon::osal::SetEnv("AXON_SOA_OFFER_TTL_MS", "900").HasValue());

    {
        ServiceFramework fw{};
        AXON_EXPECT(!fw.IsRunning());
        // 未 Start 时工厂返回 kUnavailable
        const ServiceInstanceId tmp_id{"S", 1U, {1U, 0U}};
        AXON_EXPECT(fw.CreateSkeleton(tmp_id).Error().code ==
                    axon::core::StatusCode::kUnavailable);
        AXON_EXPECT(fw.CreateProxy(tmp_id).Error().code == axon::core::StatusCode::kUnavailable);

        SoaConfig default_cfg{};
        default_cfg.comm.io.worker_threads = 2U;
        AXON_EXPECT(fw.Start(default_cfg).HasValue());
        AXON_EXPECT(fw.IsRunning());
        AXON_EXPECT(fw.Identity().app_name == "env_cockpit_swc");
        const auto eff1 = fw.EffectiveConfig();
        AXON_EXPECT(eff1.HasValue() && eff1.Value().discovery.offer_interval_ms == 120U &&
                    eff1.Value().discovery.offer_ttl_ms == 900U);
        // 重复 Start 返回 kAlreadyExists
        AXON_EXPECT(fw.Start(default_cfg).Error().code == axon::core::StatusCode::kAlreadyExists);

        // 默认编码格式（SomeIp）与框架工厂全链路测试
        fw.Stop();
        AXON_EXPECT(!fw.IsRunning());
        fw.Stop();  // 幂等
    }

    // 显式字段优先于环境变量
    {
        ServiceFramework fw{};
        SoaConfig explicit_cfg{};
        explicit_cfg.identity.app_id = 77U;
        explicit_cfg.identity.app_name = "explicit_hmi_swc";
        explicit_cfg.discovery.offer_interval_ms = 80U;
        explicit_cfg.discovery.offer_ttl_ms = 320U;
        explicit_cfg.default_rpc_timeout_ms = 500U;
        explicit_cfg.default_codec = axon::serde::CodecConfig::SomeIp();
        explicit_cfg.comm.io.worker_threads = 2U;
        AXON_EXPECT(fw.Start(explicit_cfg).HasValue());
        AXON_EXPECT(fw.Identity().app_id == 77U);
        AXON_EXPECT(fw.Identity().app_name == "explicit_hmi_swc");
        const auto eff2 = fw.EffectiveConfig();
        AXON_EXPECT(eff2.HasValue() && eff2.Value().discovery.offer_interval_ms == 80U &&
                    eff2.Value().discovery.offer_ttl_ms == 320U);

        // 显式传不匹配的 transport_name 须快速拒绝（P2-3）
        SkeletonOptions bad_tr_opt{};
        bad_tr_opt.rpc_qos.transport_name = "other_bus";
        AXON_EXPECT(fw.CreateSkeleton({"BadTrSvc", 1U, {1U, 0U}}, nullptr, bad_tr_opt)
                        .Error()
                        .code == axon::core::StatusCode::kInvalidArgument);
        axon::comm::QosPolicy bad_px_qos{};
        bad_px_qos.transport_name = "other_bus";
        AXON_EXPECT(fw.CreateProxy({"BadTrSvc", 1U, {1U, 0U}}, bad_px_qos).Error().code ==
                    axon::core::StatusCode::kInvalidArgument);

        const ServiceInstanceId svc_id{"FwSomeIpSvc", 1U, {1U, 0U}};
        ServiceSkeleton skel = fw.CreateSkeleton(svc_id).Value();
        FieldSkeleton<HvacTempValue> fld =
            skel.CreateField<HvacTempValue>("cabin", HvacTempValue{215, 2U}).Value();
        const auto reg_sum = skel.RegisterMethod<SkeletonAddReq, SkeletonAddResp>(
            "sum", [](const CallContext&, const SkeletonAddReq& r) {
                return axon::core::Result<SkeletonAddResp>::Ok({r.lhs + r.rhs});
            });
        AXON_EXPECT(reg_sum.HasValue());
        AXON_EXPECT(skel.OfferService().HasValue());

        ServiceProxy proxy = fw.CreateProxy(svc_id).Value();
        AXON_EXPECT(proxy.WaitForAvailable(axon::osal::Milliseconds(500)).HasValue());
        const auto rpc_res = proxy.Call<SkeletonAddReq, SkeletonAddResp>("sum", {11, 31});
        AXON_EXPECT(rpc_res.HasValue() && rpc_res.Value().sum == 42);
        FieldProxy<HvacTempValue> fp = proxy.Field<HvacTempValue>("cabin");
        const auto fld_res = fp.Get();
        AXON_EXPECT(fld_res.HasValue() && fld_res.Value().value.celsius_x10 == 215);

        fp.Stop();
        proxy.Stop();
        fld.Stop();
        skel.Stop();
        fw.Stop();
    }

    // 非法环境变量静默回退默认值；kThreadPool + worker_threads==0 在 CreateSkeleton 拒绝
    AXON_EXPECT(axon::osal::SetEnv("AXON_SOA_OFFER_INTERVAL_MS", "not_a_num").HasValue());
    AXON_EXPECT(axon::osal::SetEnv("AXON_SOA_OFFER_TTL_MS", "0").HasValue());
    {
        ServiceFramework fw{};
        SoaConfig zero_worker_cfg{};
        zero_worker_cfg.comm.io.worker_threads = 0U;
        AXON_EXPECT(fw.Start(zero_worker_cfg).HasValue());
        const auto eff3 = fw.EffectiveConfig();
        AXON_EXPECT(eff3.HasValue() && eff3.Value().discovery.offer_interval_ms == 500U &&
                    eff3.Value().discovery.offer_ttl_ms == 2000U);

        // TTL < 3*interval 在 EffectiveConfig() 中与 SD 保持一致夹紧（P1-4）
        fw.Stop();
        SoaConfig clamp_cfg{};
        clamp_cfg.comm.io.worker_threads = 1U;
        clamp_cfg.discovery.offer_interval_ms = 100U;
        clamp_cfg.discovery.offer_ttl_ms = 120U;
        AXON_EXPECT(fw.Start(clamp_cfg).HasValue());
        const auto eff_clamp = fw.EffectiveConfig();
        AXON_EXPECT(eff_clamp.HasValue() && eff_clamp.Value().discovery.offer_ttl_ms == 300U);
        fw.Stop();
        AXON_EXPECT(fw.Start(zero_worker_cfg).HasValue());

        // 默认 kThreadPool 在 worker_threads==0 时必须被拒绝
        const ServiceInstanceId zw_id{"ZeroWorkerSvc", 1U, {1U, 0U}};
        AXON_EXPECT(fw.CreateSkeleton(zw_id).Error().code ==
                    axon::core::StatusCode::kInvalidArgument);

        // 显式切 kEventLoop 则允许创建
        SkeletonOptions el_opt{};
        el_opt.handler_dispatch_mode = axon::comm::DispatchMode::kEventLoop;
        auto el_skel = fw.CreateSkeleton(zw_id, nullptr, el_opt);
        AXON_EXPECT(el_skel.HasValue());
        el_skel.Value().Stop();
        fw.Stop();
    }

    // 非法 SoaConfig 校验
    {
        ServiceFramework fw{};
        SoaConfig bad_cfg{};
        bad_cfg.default_rpc_timeout_ms = 0U;
        AXON_EXPECT(fw.Start(bad_cfg).Error().code == axon::core::StatusCode::kInvalidArgument);
    }

    AXON_EXPECT(axon::osal::UnsetEnv("AXON_APP_NAME").HasValue());
    AXON_EXPECT(axon::osal::UnsetEnv("AXON_SOA_OFFER_INTERVAL_MS").HasValue());
    AXON_EXPECT(axon::osal::UnsetEnv("AXON_SOA_OFFER_TTL_MS").HasValue());
}

void TestApplicationStateMachineAndEventDrivenShutdown() {
    using namespace axon::soa;

    // 1. InitHook 失败自动回滚到 kStopped 并停止底层框架
    {
        SoaConfig cfg{};
        cfg.comm.io.worker_threads = 1U;
        bool shutdown_called = false;
        Application app(
            cfg,
            [](ServiceFramework& fw) -> axon::core::Result<void> {
                AXON_EXPECT(fw.IsRunning());
                return axon::core::Result<void>::Err(
                    MakeSoaError(axon::core::StatusCode::kPermissionDenied));
            },
            [&shutdown_called](ServiceFramework&) { shutdown_called = true; });
        AXON_EXPECT(app.GetState() == Application::State::kCreated);
        const auto start_res = app.Start();
        AXON_EXPECT(!start_res.HasValue() &&
                    start_res.Error().code == axon::core::StatusCode::kPermissionDenied);
        AXON_EXPECT(app.GetState() == Application::State::kStopped);
        AXON_EXPECT(!app.Framework().IsRunning());
        AXON_EXPECT(!shutdown_called);
        // Start() 失败后再调 Run() 必须返回非零退出码 1（P0-4）
        AXON_EXPECT(app.Run() == 1);
    }

    // 1b. InitHook 内自重入 Stop() 返回 kInvalidArgument 不死锁（P0-4）
    {
        SoaConfig cfg{};
        cfg.comm.io.worker_threads = 1U;
        Application* app_ptr = nullptr;
        axon::core::StatusCode reentrant_stop_code = axon::core::StatusCode::kOk;
        Application app(cfg, [&](ServiceFramework&) -> axon::core::Result<void> {
            const auto r = app_ptr->Stop();
            reentrant_stop_code = r.HasValue() ? axon::core::StatusCode::kOk : r.Error().code;
            return axon::core::Result<void>::Ok();
        });
        app_ptr = &app;
        AXON_EXPECT(app.Start().HasValue());
        AXON_EXPECT(reentrant_stop_code == axon::core::StatusCode::kInvalidArgument);
        AXON_EXPECT(app.Stop().HasValue());
    }

    // 1c. ShutdownHook 内自重入 Stop() 返回 kInvalidArgument 不死锁（风险 2.1）
    {
        SoaConfig cfg{};
        cfg.comm.io.worker_threads = 1U;
        Application* app_ptr = nullptr;
        axon::core::StatusCode shutdown_reentrant_code = axon::core::StatusCode::kOk;
        Application app(
            cfg, {}, [&](ServiceFramework&) {
                const auto r = app_ptr->Stop();
                shutdown_reentrant_code =
                    r.HasValue() ? axon::core::StatusCode::kOk : r.Error().code;
            });
        app_ptr = &app;
        AXON_EXPECT(app.Start().HasValue());
        AXON_EXPECT(app.Stop().HasValue());
        AXON_EXPECT(shutdown_reentrant_code == axon::core::StatusCode::kInvalidArgument);
        AXON_EXPECT(app.GetState() == Application::State::kStopped);
    }

    // 1d. 并发 Run() + Stop() 启动窗口竞态与立即析构压测（风险 2.2，零 UAF / 零死锁）
    for (std::uint32_t round = 0U; round < 6U; ++round) {
        axon::osal::ResetShutdownRequest();
        axon::osal::Mutex init_mtx{};
        axon::osal::ConditionVariable init_cv{};
        bool in_init = false;
        SoaConfig cfg{};
        cfg.comm.io.worker_threads = 1U;
        auto app = std::make_unique<Application>(
            cfg, [&](ServiceFramework&) -> axon::core::Result<void> {
                {
                    axon::osal::LockGuard lock(init_mtx);
                    in_init = true;
                }
                init_cv.NotifyAll();
                axon::osal::SleepFor(axon::osal::Milliseconds(10));
                return axon::core::Result<void>::Ok();
            });
        axon::osal::Thread run_thr{};
        axon::osal::ThreadConfig rcfg{};
        rcfg.name = "app_race_run";
        int run_rc = -1;
        Application* raw_app = app.get();
        AXON_EXPECT(run_thr
                        .Start(rcfg, [raw_app, &run_rc]() noexcept { run_rc = raw_app->Run(); })
                        .HasValue());
        {
            axon::osal::UniqueLock lock(init_mtx);
            AXON_EXPECT(init_cv.WaitFor(lock, axon::osal::Milliseconds(1000),
                                        [&in_init]() noexcept { return in_init; }));
        }
        // 在 Run() 刚进入 Start()/InitHook 窗口内发起 Stop()：Stop() 须等 Run() 完全退出再返回
        AXON_EXPECT(app->Stop().HasValue());
        app.reset();
        run_thr.Join();
        AXON_EXPECT(run_rc == 0);
    }

    // 2. InitHook 异常隔离回滚
    {
        SoaConfig cfg{};
        cfg.comm.io.worker_threads = 1U;
        Application app(cfg, [](ServiceFramework&) -> axon::core::Result<void> {
            throw std::runtime_error("init failure");
        });
        AXON_EXPECT(app.Start().Error().code == axon::core::StatusCode::kInternalError);
        AXON_EXPECT(app.GetState() == Application::State::kStopped);
        AXON_EXPECT(!app.Framework().IsRunning());
    }

    // 3. Application::Run() 事件驱动退出 + 反序停机（OnShutdown 在 Framework::Stop 之前）
    axon::osal::ResetShutdownRequest();
    {
        SoaConfig cfg{};
        cfg.identity.app_name = "swc_run_test";
        cfg.comm.io.worker_threads = 2U;
        cfg.discovery.offer_interval_ms = 60U;
        cfg.discovery.offer_ttl_ms = 300U;
        cfg.discovery.ttl_check_interval_ms = 25U;

        std::vector<std::string> order{};
        ServiceSkeleton managed_skel{};
        axon::osal::Mutex ready_mtx{};
        axon::osal::ConditionVariable ready_cv{};
        bool init_done = false;

        Application app(
            cfg,
            [&](ServiceFramework& fw) -> axon::core::Result<void> {
                order.push_back("init");
                auto skel_res = fw.CreateSkeleton({"AppRunSvc", 1U, {1U, 0U}});
                if (!skel_res.HasValue()) {
                    return axon::core::Result<void>::Err(skel_res.Error());
                }
                managed_skel = std::move(skel_res.Value());
                const auto offer_res = managed_skel.OfferService();
                if (!offer_res.HasValue()) {
                    return axon::core::Result<void>::Err(offer_res.Error());
                }
                {
                    axon::osal::LockGuard lock(ready_mtx);
                    init_done = true;
                }
                ready_cv.NotifyAll();
                return axon::core::Result<void>::Ok();
            },
            [&](ServiceFramework& fw) {
                // OnShutdown 执行时 Framework 仍必须在线，确保业务可发 StopOffer
                AXON_EXPECT(fw.IsRunning());
                order.push_back("shutdown");
                managed_skel.Stop();
                throw std::runtime_error("shutdown exception must be isolated");
            });

        axon::osal::Thread trigger{};
        axon::osal::ThreadConfig tcfg{};
        tcfg.name = "app_shutdown";
        AXON_EXPECT(trigger
                        .Start(tcfg,
                               [&]() noexcept {
                                   {
                                       axon::osal::UniqueLock lock(ready_mtx);
                                       const bool ok = ready_cv.WaitFor(
                                           lock, axon::osal::Milliseconds(1000),
                                           [&init_done]() noexcept { return init_done; });
                                       if (ok) {
                                           axon::osal::SleepFor(axon::osal::Milliseconds(30));
                                       }
                                   }
                                   app.RequestShutdown();
                               })
                        .HasValue());

        const int exit_code = app.Run();
        trigger.Join();

        AXON_EXPECT(exit_code == 0);
        AXON_EXPECT(app.GetState() == Application::State::kStopped);
        AXON_EXPECT(!app.Framework().IsRunning());
        AXON_EXPECT(order.size() == 2U && order[0] == "init" && order[1] == "shutdown");
        AXON_EXPECT(app.Stop().HasValue());  // 幂等
    }

    // 4. 同进程顺序运行第二个 Application::Run()（不手工调用 ResetShutdownRequest）无标志残留
    {
        SoaConfig cfg{};
        cfg.comm.io.worker_threads = 1U;
        axon::osal::Mutex m2{};
        axon::osal::ConditionVariable cv2{};
        bool ready2 = false;
        Application app2(cfg, [&](ServiceFramework&) -> axon::core::Result<void> {
            {
                axon::osal::LockGuard lock(m2);
                ready2 = true;
            }
            cv2.NotifyAll();
            return axon::core::Result<void>::Ok();
        });
        axon::osal::Thread stop_thr{};
        axon::osal::ThreadConfig tcfg2{};
        tcfg2.name = "app2_stop";
        AXON_EXPECT(stop_thr
                        .Start(tcfg2,
                               [&]() noexcept {
                                   {
                                       axon::osal::UniqueLock lock(m2);
                                       const bool ok = cv2.WaitFor(
                                           lock, axon::osal::Milliseconds(1000),
                                           [&ready2]() noexcept { return ready2; });
                                       if (ok) {
                                           axon::osal::SleepFor(axon::osal::Milliseconds(25));
                                       }
                                   }
                                   const auto stop_r = app2.Stop();
                                   AXON_EXPECT(stop_r.HasValue());
                               })
                        .HasValue());
        AXON_EXPECT(app2.Run() == 0);
        stop_thr.Join();
        AXON_EXPECT(app2.GetState() == Application::State::kStopped);
    }
    axon::osal::ResetShutdownRequest();
}

}  // namespace

int main() {
    TestVersionAndIdentityOrdering();
    TestValidationRules();
    TestDeterministicRouting();
    TestSdProtocolCodecAndEpoch();
    TestE2EStateMachineTransitions();
    TestSdBasicOfferFindAndResetInterval();
    TestSdTtlExpirationAndEpochSplitBrain();
    TestSdDefenseMalformedOverflowCodecAndAntiFlood();
    TestSdCallbackGateDrainAndSelfReentrantStop();
    TestSdRedTeamHardeningConcurrentStopAndNoGhostUnavailable();
    TestHotPathZeroHeapAllocationsAndDrainingBudget();
    TestSkeletonLifecycleMethodsAndThreadPoolDispatch();
    TestSkeletonAccessControlAuthFlow();
    TestSkeletonOneWayE2EAndStopDrain();
    TestSkeletonHotPathZeroHeapGuard();
    TestSkeletonLargePayloadZeroHeapAndEdgeCases();
    TestSkeletonRedTeamConcurrencyAndDrainHardening();
    TestProxyCreationValidationAndDiscoveryBinding();
    TestProxyRpcSyncAsyncOneWayAndManagedThreadGuard();
    TestEventPublisherAndProxyEventSampleE2E();
    TestProxyAndEventHotPathZeroHeapGuard();
    TestProxyAndEventRedTeamConcurrencyDrainAndSelfReentrantStop();
    TestFieldFullDuplexGetSetUpdateAndReadOnly();
    TestFieldOutOfOrderVersionDropAndRestartResync();
    TestFieldHotPathZeroHeapGuard();
    TestFieldConcurrencyDrainAndSelfReentrantStop();
    TestServiceFrameworkLifecycleEnvMergeAndFactories();
    TestApplicationStateMachineAndEventDrivenShutdown();

    if (g_failures == 0) {
        std::printf(
            "[PASS] axon_soa_test (Batch 1 + 2 + 3A + 3B + 3C + 4A complete SOA suite) all "
            "checks passed.\n");
        return 0;
    }
    std::fprintf(stderr, "[FAIL] axon_soa_test failed with %d error(s).\n", g_failures);
    return 1;
}
