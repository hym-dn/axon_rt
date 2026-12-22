#include <axon/comm/runtime.h>
#include <axon/core/assert.h>
#include <axon/osal/clock.h>
#include <axon/osal/sync.h>
#include <axon/osal/thread.h>
#include <axon/soa/service_discovery.h>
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

    if (g_failures == 0) {
        std::printf(
            "[PASS] axon_soa_test (Batch 1 + Batch 2 ServiceDiscovery) all checks passed.\n");
        return 0;
    }
    std::fprintf(stderr, "[FAIL] axon_soa_test failed with %d error(s).\n", g_failures);
    return 1;
}
