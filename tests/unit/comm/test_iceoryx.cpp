/**
 * @file test_iceoryx.cpp
 * @brief `IceoryxTransport` 嵌入式 RouDi 单元测试（含 TOML 配置加载、热路径零堆守卫、并发防死锁与对抗回归）。
 */

#include <axon/comm/runtime.h>
#include <axon/comm/transport.h>
#include <axon/io/event_loop.h>
#include <axon/io/thread_pool.h>
#include <axon/osal/clock.h>
#include <axon/osal/process.h>
#include <axon/serde/reflect.h>

#include "iceoryx_hoofs/log/logmanager.hpp"
#include "iceoryx_posh/iceoryx_posh_types.hpp"
#include "iceoryx_posh/internal/roudi/roudi.hpp"
#include "iceoryx_posh/internal/runtime/ipc_interface_user.hpp"
#include "iceoryx_posh/roudi/cmd_line_args.hpp"
#include "iceoryx_posh/roudi/iceoryx_roudi_components.hpp"
#include "iceoryx_posh/roudi/roudi_config.hpp"
#include "iceoryx_posh/roudi/roudi_config_toml_file_provider.hpp"

#include <array>
#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <functional>
#include <memory>
#include <new>
#include <string>
#include <thread>
#include <vector>

namespace {

thread_local bool g_count_thread_allocs = false;
thread_local std::size_t g_thread_alloc_count = 0U;
std::atomic<bool> g_count_global_allocs{false};
std::atomic<std::size_t> g_global_alloc_count{0U};

void RecordAllocation() noexcept {
    if (g_count_thread_allocs) {
        ++g_thread_alloc_count;
    }
    if (g_count_global_allocs.load(std::memory_order_acquire)) {
        g_global_alloc_count.fetch_add(1U, std::memory_order_relaxed);
    }
}

struct ScopedZeroHeapProbe {
    bool prev_enabled{false};
    std::size_t start_count{0U};

    ScopedZeroHeapProbe() noexcept
        : prev_enabled(g_count_thread_allocs), start_count(g_thread_alloc_count) {
        g_count_thread_allocs = true;
    }

    ~ScopedZeroHeapProbe() noexcept { g_count_thread_allocs = prev_enabled; }

    [[nodiscard]] std::size_t Allocations() const noexcept {
        return g_thread_alloc_count - start_count;
    }
};

struct ScopedGlobalZeroHeapProbe {
    ScopedGlobalZeroHeapProbe() noexcept {
        g_global_alloc_count.store(0U, std::memory_order_release);
        g_count_global_allocs.store(true, std::memory_order_release);
    }

    ~ScopedGlobalZeroHeapProbe() noexcept {
        g_count_global_allocs.store(false, std::memory_order_release);
    }

    [[nodiscard]] std::size_t Allocations() const noexcept {
        return g_global_alloc_count.load(std::memory_order_acquire);
    }
};

}  // namespace

void* operator new(std::size_t size) {
    RecordAllocation();
    void* ptr = std::malloc(size == 0U ? 1U : size);
    if (ptr == nullptr) {
        throw std::bad_alloc();
    }
    return ptr;
}

void* operator new(std::size_t size, const std::nothrow_t&) noexcept {
    RecordAllocation();
    return std::malloc(size == 0U ? 1U : size);
}

void* operator new[](std::size_t size) {
    RecordAllocation();
    void* ptr = std::malloc(size == 0U ? 1U : size);
    if (ptr == nullptr) {
        throw std::bad_alloc();
    }
    return ptr;
}

void* operator new[](std::size_t size, const std::nothrow_t&) noexcept {
    RecordAllocation();
    return std::malloc(size == 0U ? 1U : size);
}

#if defined(__cpp_aligned_new)
void* operator new(std::size_t size, std::align_val_t al) {
    RecordAllocation();
    const std::size_t align = static_cast<std::size_t>(al);
    const std::size_t padded = (size == 0U ? align : ((size + align - 1U) / align) * align);
    void* ptr = std::aligned_alloc(align, padded);
    if (ptr == nullptr) {
        throw std::bad_alloc();
    }
    return ptr;
}

void* operator new[](std::size_t size, std::align_val_t al) {
    RecordAllocation();
    const std::size_t align = static_cast<std::size_t>(al);
    const std::size_t padded = (size == 0U ? align : ((size + align - 1U) / align) * align);
    void* ptr = std::aligned_alloc(align, padded);
    if (ptr == nullptr) {
        throw std::bad_alloc();
    }
    return ptr;
}

void operator delete(void* ptr, std::align_val_t) noexcept {
    std::free(ptr);
}

void operator delete(void* ptr, std::size_t, std::align_val_t) noexcept {
    std::free(ptr);
}

void operator delete[](void* ptr, std::align_val_t) noexcept {
    std::free(ptr);
}

void operator delete[](void* ptr, std::size_t, std::align_val_t) noexcept {
    std::free(ptr);
}
#endif

void operator delete(void* ptr) noexcept {
    std::free(ptr);
}

void operator delete(void* ptr, std::size_t) noexcept {
    std::free(ptr);
}

void operator delete[](void* ptr) noexcept {
    std::free(ptr);
}

void operator delete[](void* ptr, std::size_t) noexcept {
    std::free(ptr);
}

namespace {

int g_failures = 0;

#define AXON_IOX_EXPECT(...)                                                                 \
    do {                                                                                     \
        if (!(__VA_ARGS__)) {                                                                \
            std::fprintf(stderr, "[FAIL] %s:%d: %s\n", __FILE__, __LINE__, #__VA_ARGS__);    \
            ++g_failures;                                                                    \
        }                                                                                    \
    } while (false)

struct SensorSample {
    std::uint32_t seq{0U};
    std::int32_t temp_c{0};
    std::string label{};

    AXON_SERDE_FIELDS(seq, temp_c, label)
};

struct AddReq {
    std::int32_t a{0};
    std::int32_t b{0};

    AXON_SERDE_FIELDS(a, b)
};

struct AddResp {
    std::int32_t sum{0};

    AXON_SERDE_FIELDS(sum)
};

/// @brief 进程内嵌入式 RouDi 夹具（加载真实 `runtime/configs/roudi_config.toml` 配置模板）。
class EmbeddedRouDiFixture {
public:
    EmbeddedRouDiFixture() {
        iox::log::LogManager::GetLogManager().SetDefaultLogLevel(
            iox::log::LogLevel::kWarn, iox::log::LogLevelOutput::kHideLogLevel);

        const std::string_view cfg_path(AXON_ROUDI_CONFIG_PATH);
        iox::config::CmdLineArgs_t args{};
        args.configFilePath = iox::roudi::ConfigFilePathString_t(
            iox::cxx::TruncateToCapacity, cfg_path.data(),
            static_cast<std::uint64_t>(cfg_path.size()));
        iox::config::TomlRouDiConfigFileProvider provider(args);
        auto parsed = provider.parse();
        if (parsed.has_error()) {
            std::fprintf(stderr, "[FAIL] Failed to parse %s (err=%d)\n", AXON_ROUDI_CONFIG_PATH,
                         static_cast<int>(parsed.get_error()));
            std::abort();
        }
        const iox::RouDiConfig_t cfg = parsed.value();
        components_ = std::make_unique<iox::roudi::IceOryxRouDiComponents>(cfg);
        roudi_ = std::make_unique<iox::roudi::RouDi>(
            components_->rouDiMemoryManager, components_->portManager,
            iox::roudi::RouDi::RoudiStartupParameters(iox::roudi::MonitoringMode::OFF, false));

        // RouDi 构造后在异步 IPC-msg-process 线程中创建并绑定控制通道，等待其就绪后再放行用例
        const std::string_view roudi_sv(iox::roudi::IPC_CHANNEL_ROUDI_NAME);
        const iox::IpcChannelName_t roudi_name(iox::cxx::TruncateToCapacity, roudi_sv.data(),
                                               static_cast<std::uint64_t>(roudi_sv.size()));
        for (int elapsed = 0; elapsed < 2000; elapsed += 2) {
            auto ch_res = iox::platform::IoxIpcChannelType::create(
                roudi_name, iox::posix::IpcChannelSide::CLIENT, iox::ROUDI_MESSAGE_SIZE,
                iox::ROUDI_MAX_MESSAGES);
            if (!ch_res.has_error()) {
                break;
            }
            axon::osal::SleepFor(axon::osal::Milliseconds(2));
        }
    }

    ~EmbeddedRouDiFixture() {
        roudi_.reset();
        components_.reset();
    }

private:
    std::unique_ptr<iox::roudi::IceOryxRouDiComponents> components_{};
    std::unique_ptr<iox::roudi::RouDi> roudi_{};
};

template <typename Pred>
void WaitUntil(Pred&& pred, int timeout_ms = 2000) {
    int elapsed = 0;
    while (!pred() && elapsed < timeout_ms) {
        axon::osal::SleepFor(axon::osal::Milliseconds(5));
        elapsed += 5;
    }
}

void PublishUntil(const std::function<void()>& publish_fn, const std::function<bool()>& pred,
                  int timeout_ms = 2000) {
    int elapsed = 0;
    while (!pred() && elapsed < timeout_ms) {
        publish_fn();
        axon::osal::SleepFor(axon::osal::Milliseconds(15));
        elapsed += 15;
    }
}

void TestConfigValidation() {
    axon::comm::IceoryxTransportConfig bad_svc{};
    bad_svc.service_name.clear();
    axon::comm::TransportCreateContext ctx{};
    ctx.iceoryx_config = &bad_svc;
    auto res = axon::comm::CreateIceoryxTransport(ctx);
    AXON_IOX_EXPECT(!res.HasValue());
    AXON_IOX_EXPECT(res.Error().code == axon::core::StatusCode::kInvalidArgument);

    // P1-3 回归：app_name 严禁以 '/' 开头或包含 '/' / 空白字符（防止 Iceoryx FATAL abort）
    axon::comm::IceoryxTransportConfig slash_app{};
    slash_app.app_name = "/bad_leading_slash";
    ctx.iceoryx_config = &slash_app;
    res = axon::comm::CreateIceoryxTransport(ctx);
    AXON_IOX_EXPECT(!res.HasValue());
    AXON_IOX_EXPECT(res.Error().code == axon::core::StatusCode::kInvalidArgument);

    axon::comm::IceoryxTransportConfig space_app{};
    space_app.app_name = "bad app";
    ctx.iceoryx_config = &space_app;
    res = axon::comm::CreateIceoryxTransport(ctx);
    AXON_IOX_EXPECT(!res.HasValue());
    AXON_IOX_EXPECT(res.Error().code == axon::core::StatusCode::kInvalidArgument);

    axon::comm::IceoryxTransportConfig bad_queue{};
    bad_queue.subscriber_queue_capacity = 0U;
    ctx.iceoryx_config = &bad_queue;
    res = axon::comm::CreateIceoryxTransport(ctx);
    AXON_IOX_EXPECT(!res.HasValue());
    AXON_IOX_EXPECT(res.Error().code == axon::core::StatusCode::kInvalidArgument);

    axon::comm::IceoryxTransportConfig bad_lru{};
    bad_lru.max_cached_publishers = 0U;
    ctx.iceoryx_config = &bad_lru;
    res = axon::comm::CreateIceoryxTransport(ctx);
    AXON_IOX_EXPECT(!res.HasValue());
    AXON_IOX_EXPECT(res.Error().code == axon::core::StatusCode::kInvalidArgument);

    axon::comm::IceoryxTransportConfig over_max_pub{};
    over_max_pub.max_cached_publishers = static_cast<std::size_t>(iox::MAX_PUBLISHERS) + 1U;
    ctx.iceoryx_config = &over_max_pub;
    res = axon::comm::CreateIceoryxTransport(ctx);
    AXON_IOX_EXPECT(!res.HasValue());
    AXON_IOX_EXPECT(res.Error().code == axon::core::StatusCode::kInvalidArgument);

    axon::comm::IceoryxTransportConfig ok_cfg{};
    ctx.iceoryx_config = &ok_cfg;
    ctx.mode = axon::comm::TransportMode::kDirect;
    res = axon::comm::CreateIceoryxTransport(ctx);
    AXON_IOX_EXPECT(!res.HasValue());
    AXON_IOX_EXPECT(res.Error().code == axon::core::StatusCode::kInvalidArgument);

    AXON_IOX_EXPECT(
        axon::comm::TransportRegistry::IsRegistered(axon::comm::TransportKind::kIceoryx));
}

void TestPubSubLoanAbortAndOwnership() {
    axon::comm::CommConfig cfg{};
    cfg.default_transport_name = "iox";
    axon::comm::TransportEntryConfig entry{};
    entry.name = "iox";
    entry.kind = axon::comm::TransportKind::kIceoryx;
    entry.iceoryx.app_name = "axon_ut_iox_" + std::to_string(axon::osal::CurrentPid());
    entry.iceoryx.service_name = "AxonUtSvc";
    entry.iceoryx.instance_name = "PubSub";
    entry.iceoryx.history_capacity = 4U;
    entry.iceoryx.history_request = 4U;
    cfg.transports.push_back(entry);

    axon::comm::CommRuntime rt;
    AXON_IOX_EXPECT(rt.Start(cfg).HasValue());

    std::atomic<std::uint32_t> rx_a{0U};
    std::atomic<std::uint32_t> rx_b{0U};
    std::atomic<std::int32_t> last_temp{0};

    axon::comm::QosPolicy qos{};
    qos.e2e.enabled = true;
    qos.e2e.data_id = 0x1234U;
    qos.e2e.max_delta_counter = 1U;

    auto sub_a = rt.CreateTypedSubscriber<SensorSample>(
        "veh/chassis/sensor",
        [&](const SensorSample& s) {
            last_temp.store(s.temp_c, std::memory_order_release);
            rx_a.fetch_add(1U, std::memory_order_acq_rel);
        },
        qos);
    auto sub_b = rt.CreateTypedSubscriber<SensorSample>(
        "veh/chassis/sensor",
        [&](const SensorSample&) { rx_b.fetch_add(1U, std::memory_order_acq_rel); }, qos);
    AXON_IOX_EXPECT(sub_a.HasValue());
    AXON_IOX_EXPECT(sub_b.HasValue());

    auto pub = rt.CreateTypedPublisher<SensorSample>("veh/chassis/sensor", qos);
    AXON_IOX_EXPECT(pub.HasValue());

    std::uint32_t seq = 1U;
    PublishUntil(
        [&]() {
            SensorSample s{seq++, 88, "front_radar_payload_longer_than_32_bytes_sso"};
            (void)pub.Value().Publish(s);
        },
        [&]() {
            return rx_a.load(std::memory_order_acquire) >= 1U &&
                   rx_b.load(std::memory_order_acquire) >= 1U &&
                   last_temp.load(std::memory_order_acquire) == 88;
        });
    AXON_IOX_EXPECT(rx_a.load(std::memory_order_acquire) >= 1U);
    AXON_IOX_EXPECT(rx_b.load(std::memory_order_acquire) >= 1U);
    AXON_IOX_EXPECT(last_temp.load(std::memory_order_acquire) == 88);

    axon::comm::TransportCreateContext direct_ctx{};
    direct_ctx.iceoryx_config = &entry.iceoryx;
    auto tr1_res = axon::comm::CreateIceoryxTransport(direct_ctx);
    auto tr2_res = axon::comm::CreateIceoryxTransport(direct_ctx);
    AXON_IOX_EXPECT(tr1_res.HasValue() && tr2_res.HasValue());
    auto tr1 = std::move(tr1_res.Value());
    auto tr2 = std::move(tr2_res.Value());
    AXON_IOX_EXPECT(tr1->Start().HasValue() && tr2->Start().HasValue());

    auto empty_res = tr1->LoanSendBuffer("", 32U);
    AXON_IOX_EXPECT(!empty_res.HasValue());
    AXON_IOX_EXPECT(empty_res.Error().code == axon::core::StatusCode::kInvalidArgument);

    auto loan1 = tr1->LoanSendBuffer("topic/alpha", 64U);
    AXON_IOX_EXPECT(loan1.HasValue());
    if (loan1.HasValue()) {
        axon::comm::FrameHeader hdr{};
        auto wrong_topic = tr1->CommitSendBuffer("topic/beta", hdr, std::move(loan1.Value()));
        AXON_IOX_EXPECT(!wrong_topic.HasValue());
        AXON_IOX_EXPECT(wrong_topic.Error().code == axon::core::StatusCode::kInvalidArgument);
    }

    auto loan2 = tr1->LoanSendBuffer("topic/alpha", 64U);
    AXON_IOX_EXPECT(loan2.HasValue());
    if (loan2.HasValue()) {
        axon::comm::FrameHeader hdr{};
        auto wrong_owner = tr2->CommitSendBuffer("topic/alpha", hdr, std::move(loan2.Value()));
        AXON_IOX_EXPECT(!wrong_owner.HasValue());
        AXON_IOX_EXPECT(wrong_owner.Error().code == axon::core::StatusCode::kInvalidArgument);
    }

    tr2->Stop();
    tr1->Stop();
    rt.Stop();
}

void TestLongTopicAndDomainIsolation() {
    axon::comm::CommConfig cfg{};
    cfg.default_transport_name = "dom_a";

    axon::comm::TransportEntryConfig dom_a{};
    dom_a.name = "dom_a";
    dom_a.kind = axon::comm::TransportKind::kIceoryx;
    dom_a.iceoryx.service_name = "DomainA";
    dom_a.iceoryx.instance_name = "Inst1";
    dom_a.iceoryx.history_capacity = 2U;
    dom_a.iceoryx.history_request = 2U;

    axon::comm::TransportEntryConfig dom_b = dom_a;
    dom_b.name = "dom_b";
    dom_b.iceoryx.service_name = "DomainB";

    cfg.transports.push_back(dom_a);
    cfg.transports.push_back(dom_b);

    axon::comm::CommRuntime rt;
    AXON_IOX_EXPECT(rt.Start(cfg).HasValue());

    const std::string long_topic(140U, 'x');
    std::atomic<std::uint32_t> rx_a{0U};
    std::atomic<std::uint32_t> rx_b{0U};

    axon::comm::QosPolicy qos_a{};
    qos_a.transport_name = "dom_a";
    axon::comm::QosPolicy qos_b{};
    qos_b.transport_name = "dom_b";

    auto sub_a = rt.CreateSubscriber(
        long_topic, [&](const axon::comm::FrameView&) { rx_a.fetch_add(1U); }, qos_a);
    auto sub_b = rt.CreateSubscriber(
        long_topic, [&](const axon::comm::FrameView&) { rx_b.fetch_add(1U); }, qos_b);
    auto pub_a = rt.CreatePublisher(long_topic, qos_a);
    AXON_IOX_EXPECT(sub_a.HasValue() && sub_b.HasValue() && pub_a.HasValue());

    const std::array<std::uint8_t, 4U> payload{1U, 2U, 3U, 4U};
    const axon::core::ConstByteSpan payload_span(payload.data(), payload.size());
    PublishUntil(
        [&]() { (void)pub_a.Value().Publish(payload_span); },
        [&]() { return rx_a.load(std::memory_order_acquire) >= 1U; });

    axon::osal::SleepFor(axon::osal::Milliseconds(50));
    AXON_IOX_EXPECT(rx_a.load(std::memory_order_acquire) >= 1U);
    AXON_IOX_EXPECT(rx_b.load(std::memory_order_acquire) == 0U);

    rt.Stop();
}

void TestRpcAndZeroCopyReply() {
    axon::comm::CommConfig cfg{};
    cfg.default_transport_name = "iox";
    axon::comm::TransportEntryConfig entry{};
    entry.name = "iox";
    entry.kind = axon::comm::TransportKind::kIceoryx;
    entry.iceoryx.service_name = "AxonUtSvc";
    entry.iceoryx.instance_name = "Rpc";
    entry.iceoryx.history_capacity = 4U;
    entry.iceoryx.history_request = 4U;
    cfg.transports.push_back(entry);

    axon::comm::CommRuntime rt;
    AXON_IOX_EXPECT(rt.Start(cfg).HasValue());

    auto srv_res = rt.CreateRpcServer("calc");
    auto cli_res = rt.CreateRpcClient();
    AXON_IOX_EXPECT(srv_res.HasValue() && cli_res.HasValue());

    auto& srv = srv_res.Value();
    auto& cli = cli_res.Value();
    const auto reg = srv.RegisterMethod(
        "add", [](axon::comm::RpcContext& ctx) noexcept {
            const auto codec = axon::serde::CodecConfig::CompactBinary();
            AddReq req{};
            if (!axon::serde::DeserializeFrom(ctx.RequestPayload(), req, codec).HasValue()) {
                (void)ctx.ReplyError(axon::comm::MakeCommError(
                    axon::core::StatusCode::kSerializationFailed));
                return;
            }
            AddResp resp{req.a + req.b};
            auto sz = axon::serde::CalcSerializedSize(resp, codec);
            if (!sz.HasValue()) {
                return;
            }
            auto loan = ctx.LoanReplyBuffer(sz.Value());
            if (!loan.HasValue()) {
                return;
            }
            if (!axon::serde::SerializeTo(resp, loan.Value().PayloadSpan(), codec).HasValue()) {
                loan.Value().Abort();
                return;
            }
            (void)ctx.CommitReply(std::move(loan.Value()));
        });
    AXON_IOX_EXPECT(reg.HasValue());

    bool got_ok = false;
    for (int attempt = 0; attempt < 15; ++attempt) {
        auto r = cli.TypedCall<AddReq, AddResp>("calc", "add", AddReq{19, 23},
                                                axon::osal::Milliseconds(150));
        if (r.HasValue()) {
            AXON_IOX_EXPECT(r.Value().sum == 42);
            got_ok = true;
            break;
        }
        axon::osal::SleepFor(axon::osal::Milliseconds(30));
    }
    AXON_IOX_EXPECT(got_ok);

    rt.Stop();
}

void TestPublisherLruEviction() {
    axon::comm::IceoryxTransportConfig iox_cfg{};
    iox_cfg.service_name = "AxonUtSvc";
    iox_cfg.instance_name = "Lru";
    iox_cfg.max_cached_publishers = 4U;

    axon::comm::TransportCreateContext ctx{};
    ctx.iceoryx_config = &iox_cfg;
    auto tr_res = axon::comm::CreateIceoryxTransport(ctx);
    AXON_IOX_EXPECT(tr_res.HasValue());
    auto tr = std::move(tr_res.Value());
    AXON_IOX_EXPECT(tr->Start().HasValue());

    const std::array<std::uint8_t, 8U> data{1U, 2U, 3U, 4U, 5U, 6U, 7U, 8U};
    for (std::uint32_t i = 0U; i < 12U; ++i) {
        axon::comm::FrameHeader hdr{};
        auto pub_res = tr->Publish("lru/topic_" + std::to_string(i), hdr,
                                   axon::core::ConstByteSpan(data.data(), data.size()));
        AXON_IOX_EXPECT(pub_res.HasValue());
    }

    std::vector<axon::comm::LoanedBuffer> active_loans{};
    for (std::uint32_t i = 0U; i < 4U; ++i) {
        auto loan = tr->LoanSendBuffer("lru/pinned_" + std::to_string(i), 32U);
        AXON_IOX_EXPECT(loan.HasValue());
        if (loan.HasValue()) {
            active_loans.push_back(std::move(loan.Value()));
        }
    }
    auto blocked = tr->LoanSendBuffer("lru/pinned_overflow", 32U);
    AXON_IOX_EXPECT(!blocked.HasValue());
    AXON_IOX_EXPECT(blocked.Error().code == axon::core::StatusCode::kBufferTooSmall);

    active_loans.pop_back();
    auto recovered = tr->LoanSendBuffer("lru/pinned_overflow", 32U);
    AXON_IOX_EXPECT(recovered.HasValue());
    if (recovered.HasValue()) {
        recovered.Value().Abort();
    }
    active_loans.clear();

    tr->Stop();
}

void TestStopFromRxThreadAndManagedDetection() {
    axon::comm::CommConfig cfg{};
    cfg.default_transport_name = "iox";
    axon::comm::TransportEntryConfig entry{};
    entry.name = "iox";
    entry.kind = axon::comm::TransportKind::kIceoryx;
    entry.iceoryx.service_name = "AxonUtSvc";
    entry.iceoryx.instance_name = "StopRx";
    entry.iceoryx.history_capacity = 2U;
    entry.iceoryx.history_request = 2U;
    cfg.transports.push_back(entry);

    axon::comm::CommRuntime rt;
    AXON_IOX_EXPECT(rt.Start(cfg).HasValue());

    std::atomic<bool> ran{false};
    std::atomic<bool> was_managed{false};
    axon::comm::QosPolicy inline_qos{};
    inline_qos.dispatch_mode = axon::comm::DispatchMode::kInline;

    auto sub = rt.CreateSubscriber(
        "iox/stop_from_rx",
        [&rt, &ran, &was_managed](const axon::comm::FrameView&) noexcept {
            was_managed.store(rt.IsOnManagedThread(), std::memory_order_release);
            rt.Stop();
            ran.store(true, std::memory_order_release);
        },
        inline_qos);
    auto pub = rt.CreatePublisher("iox/stop_from_rx");
    AXON_IOX_EXPECT(sub.HasValue() && pub.HasValue());

    const std::uint8_t b = 0x77U;
    PublishUntil(
        [&]() { (void)pub.Value().Publish(axon::core::ConstByteSpan(&b, 1U)); },
        [&]() { return ran.load(std::memory_order_acquire); });
    AXON_IOX_EXPECT(ran.load(std::memory_order_acquire));
    AXON_IOX_EXPECT(was_managed.load(std::memory_order_acquire));
    AXON_IOX_EXPECT(!rt.IsRunning());
}

void TestCrossTransportLoanAndRestartAfterAsyncStop() {
    axon::comm::IceoryxTransportConfig iox_cfg{};
    iox_cfg.service_name = "AxonUtSvc";
    iox_cfg.instance_name = "RedTeamLoan";
    iox_cfg.poll_timeout_ms = 0U;

    axon::comm::TransportCreateContext iox_ctx{};
    iox_ctx.iceoryx_config = &iox_cfg;
    auto iox_res = axon::comm::CreateIceoryxTransport(iox_ctx);
    AXON_IOX_EXPECT(iox_res.HasValue());
    auto iox = std::move(iox_res.Value());

    axon::comm::TransportCreateContext inproc_ctx{};
    auto inproc_res = axon::comm::CreateInProcTransport(inproc_ctx);
    AXON_IOX_EXPECT(inproc_res.HasValue());
    auto inproc = std::move(inproc_res.Value());

    AXON_IOX_EXPECT(iox->Start().HasValue());
    AXON_IOX_EXPECT(inproc->Start().HasValue());

    auto foreign_loan = inproc->LoanSendBuffer("topic/foreign", 64U);
    AXON_IOX_EXPECT(foreign_loan.HasValue());
    if (foreign_loan.HasValue()) {
        axon::comm::FrameHeader hdr{};
        auto commit_res =
            iox->CommitSendBuffer("topic/foreign", hdr, std::move(foreign_loan.Value()));
        AXON_IOX_EXPECT(!commit_res.HasValue());
        AXON_IOX_EXPECT(commit_res.Error().code == axon::core::StatusCode::kInvalidArgument);
    }

    iox->RequestStopAsync();
    AXON_IOX_EXPECT(!iox->IsRunning());
    AXON_IOX_EXPECT(iox->Start().HasValue());
    AXON_IOX_EXPECT(iox->IsRunning());

    inproc->Stop();
    iox->Stop();
}

void TestInlineUnsubscribeAndStopFromEventLoopAndPool() {
    axon::io::EventLoop loop;
    AXON_IOX_EXPECT(loop.Start().HasValue());

    axon::io::ThreadPool pool;
    axon::io::ThreadPoolConfig pool_cfg{};
    pool_cfg.worker_count = 2U;
    pool_cfg.max_queue_size = 64U;
    pool_cfg.name_prefix = "ut_iox_pool";
    AXON_IOX_EXPECT(pool.Start(pool_cfg).HasValue());

    axon::comm::IceoryxTransportConfig iox_cfg{};
    iox_cfg.service_name = "AxonUtSvc";
    iox_cfg.instance_name = "RedTeamCb";
    iox_cfg.poll_timeout_ms = 0U;
    iox_cfg.history_capacity = 2U;
    iox_cfg.history_request = 2U;

    axon::comm::TransportCreateContext ctx{};
    ctx.iceoryx_config = &iox_cfg;
    ctx.loop = &loop;
    ctx.pool = &pool;

    {
        auto tr_res = axon::comm::CreateIceoryxTransport(ctx);
        AXON_IOX_EXPECT(tr_res.HasValue());
        auto tr = std::move(tr_res.Value());
        AXON_IOX_EXPECT(tr->Start().HasValue());

        std::atomic<axon::comm::SubscriptionToken> tok{axon::comm::kInvalidToken};
        std::atomic<bool> unsub_ok{false};
        std::atomic<std::uint32_t> hits{0U};

        auto sub = tr->Subscribe(
            "iox/unsub_inline",
            [&](const axon::comm::FrameView&) noexcept {
                hits.fetch_add(1U, std::memory_order_acq_rel);
                const auto t = tok.load(std::memory_order_acquire);
                if (t != axon::comm::kInvalidToken) {
                    const auto r = tr->Unsubscribe(t);
                    unsub_ok.store(r.HasValue(), std::memory_order_release);
                }
            },
            axon::comm::DispatchMode::kInline);
        AXON_IOX_EXPECT(sub.HasValue());
        tok.store(sub.Value(), std::memory_order_release);

        const std::uint8_t byte_val = 0x5AU;
        axon::comm::FrameHeader hdr{};
        PublishUntil(
            [&]() {
                (void)tr->Publish("iox/unsub_inline", hdr,
                                  axon::core::ConstByteSpan(&byte_val, 1U));
            },
            [&]() { return unsub_ok.load(std::memory_order_acquire); });
        AXON_IOX_EXPECT(unsub_ok.load(std::memory_order_acquire));
        AXON_IOX_EXPECT(hits.load(std::memory_order_acquire) == 1U);

        (void)tr->Publish("iox/unsub_inline", hdr, axon::core::ConstByteSpan(&byte_val, 1U));
        axon::osal::SleepFor(axon::osal::Milliseconds(50));
        AXON_IOX_EXPECT(hits.load(std::memory_order_acquire) == 1U);
        tr->Stop();
    }

    const std::array<axon::comm::DispatchMode, 2U> async_modes{
        axon::comm::DispatchMode::kEventLoop, axon::comm::DispatchMode::kThreadPool};
    for (std::size_t idx = 0U; idx < async_modes.size(); ++idx) {
        auto tr_res = axon::comm::CreateIceoryxTransport(ctx);
        AXON_IOX_EXPECT(tr_res.HasValue());
        auto tr = std::move(tr_res.Value());
        AXON_IOX_EXPECT(tr->Start().HasValue());

        std::atomic<bool> ran{false};
        const std::string topic = "iox/stop_async_" + std::to_string(idx);
        auto sub = tr->Subscribe(
            topic,
            [&tr, &ran](const axon::comm::FrameView&) noexcept {
                tr->Stop();
                ran.store(true, std::memory_order_release);
            },
            async_modes[idx]);
        AXON_IOX_EXPECT(sub.HasValue());

        const std::uint8_t byte_val = 0xA5U;
        axon::comm::FrameHeader hdr{};
        PublishUntil(
            [&]() { (void)tr->Publish(topic, hdr, axon::core::ConstByteSpan(&byte_val, 1U)); },
            [&]() { return ran.load(std::memory_order_acquire); });
        AXON_IOX_EXPECT(ran.load(std::memory_order_acquire));
        AXON_IOX_EXPECT(!tr->IsRunning());
        tr->Stop();
    }

    pool.Stop(true);
    loop.Stop();
}

void TestConcurrentExternalSubscribeAndInlineCallbacks() {
    axon::io::EventLoop loop;
    AXON_IOX_EXPECT(loop.Start().HasValue());

    axon::io::ThreadPool pool;
    axon::io::ThreadPoolConfig pool_cfg{};
    pool_cfg.worker_count = 2U;
    pool_cfg.max_queue_size = 128U;
    pool_cfg.name_prefix = "ut_iox_conc";
    AXON_IOX_EXPECT(pool.Start(pool_cfg).HasValue());

    axon::comm::IceoryxTransportConfig iox_cfg{};
    iox_cfg.service_name = "AxonUtSvc";
    iox_cfg.instance_name = "DeadlockReg";
    iox_cfg.poll_timeout_ms = 0U;

    axon::comm::TransportCreateContext ctx{};
    ctx.iceoryx_config = &iox_cfg;
    ctx.loop = &loop;
    ctx.pool = &pool;
    auto tr_res = axon::comm::CreateIceoryxTransport(ctx);
    AXON_IOX_EXPECT(tr_res.HasValue());
    auto tr = std::move(tr_res.Value());
    AXON_IOX_EXPECT(tr->Start().HasValue());

    // P1-1 回归：外部线程高频 Subscribe/Unsubscribe 与 kInline/EventLoop/ThreadPool 回调并发零死锁
    std::atomic<bool> stop_pub{false};
    std::atomic<std::uint32_t> inline_ops{0U};
    std::atomic<bool> inline_new_topic_rejected{false};
    std::atomic<bool> inline_same_topic_ok{false};
    std::atomic<axon::comm::SubscriptionToken> inline_tok{axon::comm::kInvalidToken};
    std::atomic<bool> evloop_sub_ok{false};
    std::atomic<bool> pool_sub_ok{false};

    auto sub_inline = tr->Subscribe(
        "iox/p1/inline_trigger",
        [&](const axon::comm::FrameView&) noexcept {
            const std::uint32_t seq = inline_ops.fetch_add(1U, std::memory_order_acq_rel);
            // kInline 回调内订阅全新未绑定主题必须同步返回 kInvalidArgument（杜绝隐式失败）
            const std::string new_topic = "iox/p1/inline_new_" + std::to_string(seq);
            auto new_res = tr->Subscribe(
                new_topic, [](const axon::comm::FrameView&) noexcept {},
                axon::comm::DispatchMode::kInline);
            if (!new_res.HasValue() &&
                new_res.Error().code == axon::core::StatusCode::kInvalidArgument) {
                inline_new_topic_rejected.store(true, std::memory_order_release);
            }
            // 同主题已绑定通道下二次订阅与退订可同步完成且零死锁
            auto same_res = tr->Subscribe(
                "iox/p1/inline_trigger", [](const axon::comm::FrameView&) noexcept {},
                axon::comm::DispatchMode::kInline);
            if (same_res.HasValue() && tr->Unsubscribe(same_res.Value()).HasValue()) {
                inline_same_topic_ok.store(true, std::memory_order_release);
            }
            if (seq == 10U) {
                const auto self_tok = inline_tok.load(std::memory_order_acquire);
                if (self_tok != axon::comm::kInvalidToken) {
                    (void)tr->Unsubscribe(self_tok);
                }
            }
        },
        axon::comm::DispatchMode::kInline);
    AXON_IOX_EXPECT(sub_inline.HasValue());
    inline_tok.store(sub_inline.Value(), std::memory_order_release);

    // kEventLoop 与 kThreadPool 回调内并发 Subscribe / Unsubscribe
    auto sub_ev = tr->Subscribe(
        "iox/p1/inline_trigger",
        [&](const axon::comm::FrameView&) noexcept {
            if (!evloop_sub_ok.load(std::memory_order_acquire)) {
                auto r = tr->Subscribe(
                    "iox/p1/from_evloop", [](const axon::comm::FrameView&) noexcept {},
                    axon::comm::DispatchMode::kEventLoop);
                if (r.HasValue() && tr->Unsubscribe(r.Value()).HasValue()) {
                    evloop_sub_ok.store(true, std::memory_order_release);
                }
            }
        },
        axon::comm::DispatchMode::kEventLoop);
    auto sub_tp = tr->Subscribe(
        "iox/p1/inline_trigger",
        [&](const axon::comm::FrameView&) noexcept {
            if (!pool_sub_ok.load(std::memory_order_acquire)) {
                auto r = tr->Subscribe(
                    "iox/p1/from_pool", [](const axon::comm::FrameView&) noexcept {},
                    axon::comm::DispatchMode::kThreadPool);
                if (r.HasValue() && tr->Unsubscribe(r.Value()).HasValue()) {
                    pool_sub_ok.store(true, std::memory_order_release);
                }
            }
        },
        axon::comm::DispatchMode::kThreadPool);
    AXON_IOX_EXPECT(sub_ev.HasValue() && sub_tp.HasValue());

    std::thread pub_thread([&]() {
        const std::uint8_t byte_val = 0x33U;
        axon::comm::FrameHeader hdr{};
        while (!stop_pub.load(std::memory_order_acquire)) {
            (void)tr->Publish("iox/p1/inline_trigger", hdr,
                              axon::core::ConstByteSpan(&byte_val, 1U));
            axon::osal::SleepFor(axon::osal::Milliseconds(2));
        }
    });

    std::atomic<std::uint32_t> ext_done{0U};
    auto ext_worker = [&](int wid) {
        for (int i = 0; i < 30; ++i) {
            const std::string topic =
                "iox/p1/ext_" + std::to_string(wid) + "_" + std::to_string(i % 5);
            auto r = tr->Subscribe(
                topic, [](const axon::comm::FrameView&) noexcept {},
                axon::comm::DispatchMode::kEventLoop);
            if (r.HasValue()) {
                (void)tr->Unsubscribe(r.Value());
            }
        }
        ext_done.fetch_add(1U, std::memory_order_acq_rel);
    };

    std::thread ext1(ext_worker, 1);
    std::thread ext2(ext_worker, 2);
    ext1.join();
    ext2.join();

    WaitUntil([&]() {
        return inline_ops.load(std::memory_order_acquire) >= 10U &&
               evloop_sub_ok.load(std::memory_order_acquire) &&
               pool_sub_ok.load(std::memory_order_acquire);
    });
    stop_pub.store(true, std::memory_order_release);
    pub_thread.join();

    AXON_IOX_EXPECT(ext_done.load(std::memory_order_acquire) == 2U);
    AXON_IOX_EXPECT(inline_ops.load(std::memory_order_acquire) >= 10U);
    AXON_IOX_EXPECT(inline_new_topic_rejected.load(std::memory_order_acquire));
    AXON_IOX_EXPECT(inline_same_topic_ok.load(std::memory_order_acquire));
    AXON_IOX_EXPECT(evloop_sub_ok.load(std::memory_order_acquire));
    AXON_IOX_EXPECT(pool_sub_ok.load(std::memory_order_acquire));

    tr->Stop();
    pool.Stop(true);
    loop.Stop();
}

void TestHotPathZeroHeapAllocations() {
    axon::io::EventLoop loop;
    AXON_IOX_EXPECT(loop.Start().HasValue());

    axon::io::ThreadPool pool;
    axon::io::ThreadPoolConfig pool_cfg{};
    pool_cfg.worker_count = 1U;
    pool_cfg.max_queue_size = 256U;
    pool_cfg.name_prefix = "ut_iox_zh";
    AXON_IOX_EXPECT(pool.Start(pool_cfg).HasValue());

    axon::comm::IceoryxTransportConfig iox_cfg{};
    iox_cfg.service_name = "AxonUtSvc";
    iox_cfg.instance_name = "ZeroHeap";
    iox_cfg.subscriber_queue_capacity = 256U;
    iox_cfg.poll_timeout_ms = 0U;

    axon::comm::TransportCreateContext ctx{};
    ctx.iceoryx_config = &iox_cfg;
    ctx.loop = &loop;
    ctx.pool = &pool;
    auto tr_res = axon::comm::CreateIceoryxTransport(ctx);
    AXON_IOX_EXPECT(tr_res.HasValue());
    auto tr = std::move(tr_res.Value());
    AXON_IOX_EXPECT(tr->Start().HasValue());

    // 长度 > 32B 绕过 SSO，防止任何隐式 std::string 拷贝逃逸检测
    const std::string long_topic =
        "axon/zero_heap/steady_state_telemetry_channel_over_32_bytes_sso_guard";
    std::array<std::uint8_t, 128U> payload{};
    payload.fill(0x42U);

    std::atomic<bool> measure_rx{false};
    std::atomic<std::uint32_t> rx_ev_cnt{0U};
    std::atomic<std::uint32_t> rx_tp_cnt{0U};
    std::atomic<std::uint32_t> rx_in_cnt{0U};
    std::atomic<std::size_t> rx_heap_allocs{0U};

    auto make_cb = [&](std::atomic<std::uint32_t>& cnt) {
        return [&measure_rx, &cnt, &rx_heap_allocs](const axon::comm::FrameView& fv) noexcept {
            if (measure_rx.load(std::memory_order_acquire)) {
                ScopedZeroHeapProbe probe{};
                if (fv.payload.Size() == 128U) {
                    cnt.fetch_add(1U, std::memory_order_acq_rel);
                }
                rx_heap_allocs.fetch_add(probe.Allocations(), std::memory_order_relaxed);
            } else {
                cnt.fetch_add(1U, std::memory_order_acq_rel);
            }
        };
    };

    AXON_IOX_EXPECT(
        tr->Subscribe(long_topic, make_cb(rx_ev_cnt), axon::comm::DispatchMode::kEventLoop)
            .HasValue());
    AXON_IOX_EXPECT(
        tr->Subscribe(long_topic, make_cb(rx_tp_cnt), axon::comm::DispatchMode::kThreadPool)
            .HasValue());
    AXON_IOX_EXPECT(
        tr->Subscribe(long_topic, make_cb(rx_in_cnt), axon::comm::DispatchMode::kInline)
            .HasValue());

    // 预热首帧（完成 PublisherChannel 懒创建与 RouDi 发现）
    axon::comm::FrameHeader hdr{};
    PublishUntil(
        [&]() {
            (void)tr->Publish(long_topic, hdr,
                              axon::core::ConstByteSpan(payload.data(), payload.size()));
        },
        [&]() {
            return rx_ev_cnt.load(std::memory_order_acquire) >= 1U &&
                   rx_tp_cnt.load(std::memory_order_acquire) >= 1U &&
                   rx_in_cnt.load(std::memory_order_acquire) >= 1U;
        });

    rx_ev_cnt.store(0U, std::memory_order_release);
    rx_tp_cnt.store(0U, std::memory_order_release);
    rx_in_cnt.store(0U, std::memory_order_release);
    measure_rx.store(true, std::memory_order_release);

    // 全局全线程零堆守卫：同时覆盖发送线程（Loan/Commit/Publish）、axon_iox_rx 接收与扇出线程
    // （TakeSample/DispatchSample/AcquireLease/AcquireDispatchSlot/Post/Submit）
    // 以及 EventLoop/ThreadPool 执行 ExecuteDispatchSlot 与归还租约的全路径（拦截全部 new）。
    {
        ScopedGlobalZeroHeapProbe global_probe{};
        for (int i = 0; i < 64; ++i) {
            auto loan = tr->LoanSendBuffer(long_topic, payload.size());
            AXON_IOX_EXPECT(loan.HasValue());
            if (loan.HasValue()) {
                std::memcpy(loan.Value().PayloadSpan().Data(), payload.data(), payload.size());
                AXON_IOX_EXPECT(
                    tr->CommitSendBuffer(long_topic, hdr, std::move(loan.Value())).HasValue());
            }
        }
        for (int i = 0; i < 64; ++i) {
            AXON_IOX_EXPECT(
                tr->Publish(long_topic, hdr,
                            axon::core::ConstByteSpan(payload.data(), payload.size()))
                    .HasValue());
        }

        WaitUntil([&]() {
            return rx_ev_cnt.load(std::memory_order_acquire) >= 128U &&
                   rx_tp_cnt.load(std::memory_order_acquire) >= 128U &&
                   rx_in_cnt.load(std::memory_order_acquire) >= 128U;
        });
        AXON_IOX_EXPECT(global_probe.Allocations() == 0U);
    }
    AXON_IOX_EXPECT(rx_ev_cnt.load(std::memory_order_acquire) >= 128U);
    AXON_IOX_EXPECT(rx_tp_cnt.load(std::memory_order_acquire) >= 128U);
    AXON_IOX_EXPECT(rx_in_cnt.load(std::memory_order_acquire) >= 128U);
    AXON_IOX_EXPECT(rx_heap_allocs.load(std::memory_order_acquire) == 0U);

    // Stop() 路径全线程零堆分配
    {
        ScopedGlobalZeroHeapProbe stop_probe{};
        tr->Stop();
        AXON_IOX_EXPECT(stop_probe.Allocations() == 0U);
    }

    pool.Stop(true);
    loop.Stop();
}

void TestMultiWriterContentionAndTimedWait() {
    axon::io::EventLoop loop;
    AXON_IOX_EXPECT(loop.Start().HasValue());

    axon::comm::IceoryxTransportConfig iox_cfg{};
    iox_cfg.service_name = "AxonUtSvc";
    iox_cfg.instance_name = "MultiWriter";
    iox_cfg.subscriber_queue_capacity = 256U;
    iox_cfg.poll_timeout_ms = 20U;

    axon::comm::TransportCreateContext ctx{};
    ctx.iceoryx_config = &iox_cfg;
    ctx.loop = &loop;
    auto tr_res = axon::comm::CreateIceoryxTransport(ctx);
    AXON_IOX_EXPECT(tr_res.HasValue());
    auto tr = std::move(tr_res.Value());
    AXON_IOX_EXPECT(tr->Start().HasValue());

    constexpr std::uint32_t kWriters = 4U;
    constexpr std::uint32_t kFramesPerWriter = 50U;
    std::atomic<std::uint32_t> rx_total{0U};
    std::atomic<std::uint32_t> bad_payloads{0U};
    std::atomic<bool> ready_probe_seen{false};

    AXON_IOX_EXPECT(tr->Subscribe(
                          "iox/stress/multi_writer",
                          [&](const axon::comm::FrameView& fv) noexcept {
                              if (fv.payload.Size() == 1U && fv.payload.Data()[0] == 0xFFU) {
                                  ready_probe_seen.store(true, std::memory_order_release);
                                  return;
                              }
                              if (fv.payload.Size() != 16U) {
                                  bad_payloads.fetch_add(1U, std::memory_order_relaxed);
                                  return;
                              }
                              const std::uint8_t tag = fv.payload.Data()[0];
                              for (std::size_t k = 1U; k < 16U; ++k) {
                                  if (fv.payload.Data()[k] != tag) {
                                      bad_payloads.fetch_add(1U, std::memory_order_relaxed);
                                      return;
                                  }
                              }
                              rx_total.fetch_add(1U, std::memory_order_acq_rel);
                          },
                          axon::comm::DispatchMode::kEventLoop)
                        .HasValue());

    const std::uint8_t probe_byte = 0xFFU;
    axon::comm::FrameHeader probe_hdr{};
    PublishUntil(
        [&]() {
            (void)tr->Publish("iox/stress/multi_writer", probe_hdr,
                              axon::core::ConstByteSpan(&probe_byte, 1U));
        },
        [&]() { return ready_probe_seen.load(std::memory_order_acquire); });
    AXON_IOX_EXPECT(ready_probe_seen.load(std::memory_order_acquire));

    std::vector<std::thread> writers{};
    for (std::uint32_t w = 0U; w < kWriters; ++w) {
        writers.emplace_back([&, w]() {
            std::array<std::uint8_t, 16U> buf{};
            buf.fill(static_cast<std::uint8_t>(0x10U + w));
            axon::comm::FrameHeader hdr{};
            for (std::uint32_t i = 0U; i < kFramesPerWriter; ++i) {
                AXON_IOX_EXPECT(
                    tr->Publish("iox/stress/multi_writer", hdr,
                                axon::core::ConstByteSpan(buf.data(), buf.size()))
                        .HasValue());
            }
        });
    }
    for (auto& th : writers) {
        th.join();
    }

    WaitUntil(
        [&]() { return rx_total.load(std::memory_order_acquire) >= kWriters * kFramesPerWriter; },
        3000);
    AXON_IOX_EXPECT(rx_total.load(std::memory_order_acquire) == kWriters * kFramesPerWriter);
    AXON_IOX_EXPECT(bad_payloads.load(std::memory_order_acquire) == 0U);

    tr->Stop();
    loop.Stop();
}

void TestResiliencePoolsPrewarmAndWatermarks() {
    axon::io::EventLoop loop{};
    AXON_IOX_EXPECT(loop.Start().HasValue());

    axon::comm::IceoryxTransportConfig cfg{};
    cfg.service_name = "AxonIoxResil";
    cfg.instance_name = "resil_01";
    cfg.max_cached_publishers = 2U;
    cfg.rx_lease_pool_capacity = 32U;
    cfg.rx_dispatch_pool_capacity = 32U;
    cfg.max_subscribers_per_topic = 8U;
    cfg.max_batch_per_channel = 4U;
    cfg.queue_full_policy = axon::comm::IceoryxQueueFullPolicy::kDiscardOldest;
    cfg.consumer_too_slow_policy = axon::comm::IceoryxConsumerTooSlowPolicy::kDiscardOldest;
    cfg.pool_overflow_policy = axon::comm::PoolOverflowPolicy::kBlockWithTimeout;
    cfg.pool_overflow_timeout_ms = 5U;
    cfg.roudi_health_check_interval_ms = 100U;

    axon::comm::IceoryxTopicConfig prewarm_ov{};
    prewarm_ov.topic = "iox/resil/prewarm_pinned_topic_longer_than_32_bytes";
    prewarm_ov.override_subscriber_queue_capacity = true;
    prewarm_ov.subscriber_queue_capacity = 16U;
    prewarm_ov.override_history_request = true;
    prewarm_ov.history_request = 0U;
    prewarm_ov.override_history_capacity = true;
    prewarm_ov.history_capacity = 1U;
    prewarm_ov.override_queue_full_policy = true;
    prewarm_ov.queue_full_policy = axon::comm::IceoryxQueueFullPolicy::kDiscardOldest;
    prewarm_ov.override_consumer_too_slow_policy = true;
    prewarm_ov.consumer_too_slow_policy = axon::comm::IceoryxConsumerTooSlowPolicy::kDiscardOldest;
    prewarm_ov.prewarm_publisher = true;
    cfg.topic_overrides.push_back(prewarm_ov);

    axon::comm::TransportCreateContext ctx{};
    ctx.iceoryx_config = &cfg;
    ctx.loop = &loop;
    auto tr_res = axon::comm::CreateIceoryxTransport(ctx);
    AXON_IOX_EXPECT(tr_res.HasValue());
    auto tr = std::move(tr_res.Value());
    AXON_IOX_EXPECT(tr->Start().HasValue());

    // P1-2 回归：在 kInline 接收线程回调内调用 Start() 必须直接返回 kInvalidArgument（防自 join）
    std::atomic<bool> inline_start_rejected{false};
    AXON_IOX_EXPECT(tr->Subscribe(
                          "iox/resil/inline_start_guard",
                          [&](const axon::comm::FrameView&) noexcept {
                              const auto st = tr->Start();
                              if (!st.HasValue() &&
                                  st.Error().code == axon::core::StatusCode::kInvalidArgument) {
                                  inline_start_rejected.store(true, std::memory_order_release);
                              }
                          },
                          axon::comm::DispatchMode::kInline)
                        .HasValue());

    std::atomic<std::uint32_t> rx_count{0U};
    AXON_IOX_EXPECT(tr->Subscribe(
                          prewarm_ov.topic,
                          [&](const axon::comm::FrameView&) noexcept {
                              rx_count.fetch_add(1U, std::memory_order_acq_rel);
                          },
                          axon::comm::DispatchMode::kEventLoop)
                        .HasValue());

    // 触发其他临时主题的 LRU 淘汰，验证 pinned prewarm 通道不被驱逐且仍可正常零堆收发
    const std::array<std::uint8_t, 8U> payload{1U, 2U, 3U, 4U, 5U, 6U, 7U, 8U};
    axon::comm::FrameHeader hdr{};
    PublishUntil(
        [&]() {
            (void)tr->Publish("iox/resil/inline_start_guard", hdr,
                              axon::core::ConstByteSpan(payload.data(), payload.size()));
        },
        [&]() { return inline_start_rejected.load(std::memory_order_acquire); });
    AXON_IOX_EXPECT(inline_start_rejected.load(std::memory_order_acquire));

    AXON_IOX_EXPECT(
        tr->Publish("iox/resil/ephemeral_a", hdr,
                    axon::core::ConstByteSpan(payload.data(), payload.size()))
            .HasValue());
    AXON_IOX_EXPECT(
        tr->Publish("iox/resil/ephemeral_b", hdr,
                    axon::core::ConstByteSpan(payload.data(), payload.size()))
            .HasValue());

    PublishUntil(
        [&]() {
            (void)tr->Publish(prewarm_ov.topic, hdr,
                              axon::core::ConstByteSpan(payload.data(), payload.size()));
        },
        [&]() { return rx_count.load(std::memory_order_acquire) >= 1U; });
    AXON_IOX_EXPECT(rx_count.load(std::memory_order_acquire) >= 1U);

    const axon::comm::CommMetrics metrics = tr->SnapshotMetrics();
    AXON_IOX_EXPECT(metrics.lease_pool_capacity == 32U);
    AXON_IOX_EXPECT(metrics.dispatch_pool_capacity == 32U);
    AXON_IOX_EXPECT(metrics.lease_pool_high_watermark >= 1U);
    AXON_IOX_EXPECT(metrics.dispatch_pool_high_watermark >= 1U);
    AXON_IOX_EXPECT(metrics.dropped_frames ==
                    metrics.loan_failures + metrics.lease_pool_exhausted +
                        metrics.dispatch_pool_exhausted + metrics.executor_rejected +
                        metrics.header_decode_errors);
    AXON_IOX_EXPECT(tr->State() == axon::comm::EndpointState::kReady);

    // 验证同进程多实例传入不同显式 app_name 时返回 kInvalidArgument（禁止静默忽略）
    axon::comm::IceoryxTransportConfig conflict_cfg{};
    conflict_cfg.app_name = "conflicting_explicit_app_name";
    axon::comm::TransportCreateContext conflict_ctx{};
    conflict_ctx.iceoryx_config = &conflict_cfg;
    conflict_ctx.loop = &loop;
    auto conflict_tr = axon::comm::CreateIceoryxTransport(conflict_ctx);
    AXON_IOX_EXPECT(conflict_tr.HasValue());
    const auto conflict_start = conflict_tr.Value()->Start();
    AXON_IOX_EXPECT(!conflict_start.HasValue() &&
                    conflict_start.Error().code == axon::core::StatusCode::kInvalidArgument);

    tr->Stop();
    loop.Stop();
}

void TestBackpressureExhaustionAndStopWakeup() {
    axon::io::EventLoop loop{};
    AXON_IOX_EXPECT(loop.Start().HasValue());

    axon::comm::IceoryxTransportConfig cfg{};
    cfg.service_name = "AxonIoxBp";
    cfg.instance_name = "bp_01";
    cfg.rx_lease_pool_capacity = 1U;
    cfg.rx_dispatch_pool_capacity = 1U;
    cfg.max_batch_per_channel = 2U;
    cfg.pool_overflow_policy = axon::comm::PoolOverflowPolicy::kBlockWithTimeout;
    cfg.pool_overflow_timeout_ms = 20U;

    axon::comm::TransportCreateContext ctx{};
    ctx.iceoryx_config = &cfg;
    ctx.loop = &loop;
    auto tr_res = axon::comm::CreateIceoryxTransport(ctx);
    AXON_IOX_EXPECT(tr_res.HasValue());
    auto tr = std::move(tr_res.Value());
    AXON_IOX_EXPECT(tr->Start().HasValue());

    std::atomic<bool> hold_gate{true};
    std::atomic<bool> first_entered{false};
    AXON_IOX_EXPECT(tr->Subscribe(
                          "iox/bp/block_test",
                          [&](const axon::comm::FrameView&) noexcept {
                              first_entered.store(true, std::memory_order_release);
                              while (hold_gate.load(std::memory_order_acquire)) {
                                  axon::osal::SleepFor(axon::osal::Milliseconds(1));
                              }
                          },
                          axon::comm::DispatchMode::kEventLoop)
                        .HasValue());

    const std::array<std::uint8_t, 8U> payload{9U, 8U, 7U, 6U, 5U, 4U, 3U, 2U};
    axon::comm::FrameHeader hdr{};
    PublishUntil(
        [&]() {
            (void)tr->Publish("iox/bp/block_test", hdr,
                              axon::core::ConstByteSpan(payload.data(), payload.size()));
        },
        [&]() { return first_entered.load(std::memory_order_acquire); });
    AXON_IOX_EXPECT(first_entered.load(std::memory_order_acquire));

    // 首帧卡住唯一租约槽，继续灌包触发 kBlockWithTimeout 流控与池耗尽分因统计
    for (std::uint32_t i = 0U; i < 4U; ++i) {
        (void)tr->Publish("iox/bp/block_test", hdr,
                          axon::core::ConstByteSpan(payload.data(), payload.size()));
    }
    WaitUntil(
        [&]() {
            const auto m = tr->SnapshotMetrics();
            return m.flow_control_triggered >= 1U && m.lease_pool_exhausted >= 1U;
        },
        1500);
    const auto bp_m = tr->SnapshotMetrics();
    AXON_IOX_EXPECT(bp_m.flow_control_triggered >= 1U);
    AXON_IOX_EXPECT(bp_m.lease_pool_exhausted >= 1U);
    AXON_IOX_EXPECT(bp_m.dropped_frames ==
                    bp_m.loan_failures + bp_m.lease_pool_exhausted + bp_m.dispatch_pool_exhausted +
                        bp_m.executor_rejected + bp_m.header_decode_errors);

    // 先释放首用例回调并停止 tr，避免复用被 hold_gate 占满的 EventLoop 线程造成死锁
    hold_gate.store(false, std::memory_order_release);
    tr->Stop();
    loop.Stop();

    // P2-3/P3 回归：独立 EventLoop + 较长超时(500ms)卡住唯一租约槽后触发 RequestStopAsync()，
    // 断言 NotifyStop() 在远低于 500ms 内完成停机唤醒（非等待超时结束）
    axon::io::EventLoop wloop{};
    AXON_IOX_EXPECT(wloop.Start().HasValue());
    axon::comm::IceoryxTransportConfig wakeup_cfg{};
    wakeup_cfg.service_name = "AxonIoxBpWake";
    wakeup_cfg.instance_name = "bp_wake_01";
    wakeup_cfg.rx_lease_pool_capacity = 1U;
    wakeup_cfg.rx_dispatch_pool_capacity = 1U;
    wakeup_cfg.pool_overflow_policy = axon::comm::PoolOverflowPolicy::kBlockWithTimeout;
    wakeup_cfg.pool_overflow_timeout_ms = 500U;
    axon::comm::TransportCreateContext wctx{};
    wctx.iceoryx_config = &wakeup_cfg;
    wctx.loop = &wloop;
    auto wtr_res = axon::comm::CreateIceoryxTransport(wctx);
    AXON_IOX_EXPECT(wtr_res.HasValue());
    auto wtr = std::move(wtr_res.Value());
    AXON_IOX_EXPECT(wtr->Start().HasValue());

    std::atomic<bool> wake_hold{true};
    std::atomic<bool> wake_entered{false};
    AXON_IOX_EXPECT(wtr->Subscribe(
                           "iox/bp/wake_stop",
                           [&](const axon::comm::FrameView&) noexcept {
                               wake_entered.store(true, std::memory_order_release);
                               while (wake_hold.load(std::memory_order_acquire)) {
                                   axon::osal::SleepFor(axon::osal::Milliseconds(1));
                               }
                           },
                           axon::comm::DispatchMode::kEventLoop)
                        .HasValue());
    PublishUntil(
        [&]() {
            (void)wtr->Publish("iox/bp/wake_stop", hdr,
                               axon::core::ConstByteSpan(payload.data(), payload.size()));
        },
        [&]() { return wake_entered.load(std::memory_order_acquire); });
    AXON_IOX_EXPECT(wake_entered.load(std::memory_order_acquire));

    // 发送第二帧让 RX 线程卡在 500ms AcquireLease WaitFor，随后异步触发停机并计时
    (void)wtr->Publish("iox/bp/wake_stop", hdr,
                       axon::core::ConstByteSpan(payload.data(), payload.size()));
    axon::osal::SleepFor(axon::osal::Milliseconds(20));
    const std::uint64_t t_stop_begin_ns = axon::osal::MonotonicNowNs();
    wtr->RequestStopAsync();
    wake_hold.store(false, std::memory_order_release);
    wtr->Stop();
    const std::uint64_t stop_elapsed_ms =
        (axon::osal::MonotonicNowNs() - t_stop_begin_ns) / 1000000ULL;
    AXON_IOX_EXPECT(stop_elapsed_ms < 250U);
    wloop.Stop();

    // P3 回归：独立 EventLoop 定向触发 dispatch_pool_exhausted（租约充足但派发槽仅 1 个）
    axon::io::EventLoop dploop{};
    AXON_IOX_EXPECT(dploop.Start().HasValue());
    axon::comm::IceoryxTransportConfig dp_cfg{};
    dp_cfg.service_name = "AxonIoxDp";
    dp_cfg.instance_name = "dp_01";
    dp_cfg.rx_lease_pool_capacity = 8U;
    dp_cfg.rx_dispatch_pool_capacity = 1U;
    dp_cfg.pool_overflow_policy = axon::comm::PoolOverflowPolicy::kDropNewest;
    axon::comm::TransportCreateContext dp_ctx{};
    dp_ctx.iceoryx_config = &dp_cfg;
    dp_ctx.loop = &dploop;
    auto dp_tr_res = axon::comm::CreateIceoryxTransport(dp_ctx);
    AXON_IOX_EXPECT(dp_tr_res.HasValue());
    auto dp_tr = std::move(dp_tr_res.Value());
    AXON_IOX_EXPECT(dp_tr->Start().HasValue());
    std::atomic<bool> dp_hold{true};
    std::atomic<bool> dp_entered{false};
    AXON_IOX_EXPECT(dp_tr->Subscribe(
                             "iox/bp/dp_exhaust",
                             [&](const axon::comm::FrameView&) noexcept {
                                 dp_entered.store(true, std::memory_order_release);
                                 while (dp_hold.load(std::memory_order_acquire)) {
                                     axon::osal::SleepFor(axon::osal::Milliseconds(1));
                                 }
                             },
                             axon::comm::DispatchMode::kEventLoop)
                        .HasValue());
    AXON_IOX_EXPECT(dp_tr->Subscribe(
                             "iox/bp/dp_exhaust", [](const axon::comm::FrameView&) noexcept {},
                             axon::comm::DispatchMode::kEventLoop)
                        .HasValue());
    PublishUntil(
        [&]() {
            (void)dp_tr->Publish("iox/bp/dp_exhaust", hdr,
                                 axon::core::ConstByteSpan(payload.data(), payload.size()));
        },
        [&]() { return dp_entered.load(std::memory_order_acquire); });
    WaitUntil([&]() { return dp_tr->SnapshotMetrics().dispatch_pool_exhausted >= 1U; }, 1000);
    AXON_IOX_EXPECT(dp_tr->SnapshotMetrics().dispatch_pool_exhausted >= 1U);
    dp_hold.store(false, std::memory_order_release);
    dp_tr->Stop();
    dploop.Stop();
}

}  // namespace

int main() {
    // 静态声明确保在 PoshRuntime 之前构造、在 PoshRuntime 之后析构（LIFO），退出零报错
    static EmbeddedRouDiFixture roudi_env;

    TestConfigValidation();
    TestPubSubLoanAbortAndOwnership();
    TestLongTopicAndDomainIsolation();
    TestRpcAndZeroCopyReply();
    TestPublisherLruEviction();
    TestStopFromRxThreadAndManagedDetection();
    TestCrossTransportLoanAndRestartAfterAsyncStop();
    TestInlineUnsubscribeAndStopFromEventLoopAndPool();
    TestConcurrentExternalSubscribeAndInlineCallbacks();
    TestHotPathZeroHeapAllocations();
    TestMultiWriterContentionAndTimedWait();
    TestResiliencePoolsPrewarmAndWatermarks();
    TestBackpressureExhaustionAndStopWakeup();

    if (g_failures != 0) {
        std::fprintf(stderr, "[FAIL] axon_iceoryx_test failed with %d error(s).\n", g_failures);
        return 1;
    }
    std::printf("[PASS] axon_iceoryx_test all checks passed.\n");
    return 0;
}
