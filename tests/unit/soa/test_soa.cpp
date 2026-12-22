#include <axon/comm/runtime.h>
#include <axon/core/assert.h>
#include <axon/osal/clock.h>
#include <axon/osal/sync.h>
#include <axon/osal/thread.h>
#include <axon/serde/reflect.h>
#include <axon/soa/access_control.h>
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

    if (g_failures == 0) {
        std::printf(
            "[PASS] axon_soa_test (Batch 1 + 2 + 3A ServiceSkeleton) all checks passed.\n");
        return 0;
    }
    std::fprintf(stderr, "[FAIL] axon_soa_test failed with %d error(s).\n", g_failures);
    return 1;
}
