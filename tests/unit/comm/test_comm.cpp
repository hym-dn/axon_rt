#include <axon/comm/frame.h>
#include <axon/comm/monitor.h>
#include <axon/comm/pubsub.h>
#include <axon/comm/rpc.h>
#include <axon/comm/runtime.h>
#include <axon/comm/transport.h>
#include <axon/comm/types.h>
#include <axon/io/event_loop.h>
#include <axon/io/thread_pool.h>
#include <axon/osal/clock.h>
#include <axon/osal/process.h>
#include <axon/osal/sync.h>
#include <axon/serde/reflect.h>

#include <array>
#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <new>
#include <string>
#include <vector>

namespace {
thread_local bool g_track_thread_allocs = false;
thread_local std::uint64_t g_thread_alloc_count = 0U;
}  // namespace

void* operator new(std::size_t size) {
    if (g_track_thread_allocs) {
        ++g_thread_alloc_count;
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

void Check(bool cond, const char* expr, int line) noexcept {
    if (!cond) {
        std::fprintf(stderr, "[FAIL] line %d: %s\n", line, expr);
        ++g_failures;
    }
}

#define AXON_EXPECT(expr) Check((expr), #expr, __LINE__)

struct VehicleSpeed {
    std::uint32_t speed_kmh{0U};
    std::uint64_t timestamp_ns{0U};
    std::string source{};

    AXON_SERDE_FIELDS(speed_kmh, timestamp_ns, source)
};

struct AddRequest {
    std::int32_t lhs{0};
    std::int32_t rhs{0};

    AXON_SERDE_FIELDS(lhs, rhs)
};

struct AddResponse {
    std::int32_t sum{0};

    AXON_SERDE_FIELDS(sum)
};

void TestFrameHeaderCodecAndSafety() {
    axon::comm::FrameHeader in{};
    in.type = axon::comm::FrameType::kRpcRequest;
    in.flags = 0x1234U;
    in.endpoint_hash = axon::comm::ComputeEndpointHash("vehicle/chassis/speed");
    in.correlation_id = 987654321ULL;
    in.timestamp_ns = 1234567890123ULL;
    in.payload_size = 256U;

    std::array<std::uint8_t, axon::comm::kFrameHeaderSize> wire{};
    auto enc = axon::comm::EncodeFrameHeader(
        in, axon::core::ByteSpan(wire.data(), wire.size()));
    AXON_EXPECT(enc.HasValue());

    axon::comm::FrameHeader out{};
    auto dec = axon::comm::DecodeFrameHeader(
        axon::core::ConstByteSpan(wire.data(), wire.size()), out);
    AXON_EXPECT(dec.HasValue());
    AXON_EXPECT(out.magic == axon::comm::kFrameMagic);
    AXON_EXPECT(out.version == axon::comm::kFrameVersion);
    AXON_EXPECT(out.type == in.type);
    AXON_EXPECT(out.flags == in.flags);
    AXON_EXPECT(out.endpoint_hash == in.endpoint_hash);
    AXON_EXPECT(out.correlation_id == in.correlation_id);
    AXON_EXPECT(out.timestamp_ns == in.timestamp_ns);
    AXON_EXPECT(out.payload_size == in.payload_size);
    AXON_EXPECT(out.header_crc32 == axon::comm::ComputeHeaderCrc32(in));

    // 截断缓冲检测
    auto trunc = axon::comm::DecodeFrameHeader(
        axon::core::ConstByteSpan(wire.data(), axon::comm::kFrameHeaderSize - 1U), out);
    AXON_EXPECT(!trunc.HasValue());
    AXON_EXPECT(trunc.Error().code == axon::core::StatusCode::kBufferTooSmall);

    // 篡改载荷字节触发 CRC32 校验失败
    std::array<std::uint8_t, axon::comm::kFrameHeaderSize> tampered = wire;
    tampered[10] ^= 0x01U;
    auto bad_crc = axon::comm::DecodeFrameHeader(
        axon::core::ConstByteSpan(tampered.data(), tampered.size()), out);
    AXON_EXPECT(!bad_crc.HasValue());
    AXON_EXPECT(bad_crc.Error().code == axon::core::StatusCode::kSerializationFailed);

    // 篡改魔数触发失败
    std::array<std::uint8_t, axon::comm::kFrameHeaderSize> bad_magic = wire;
    bad_magic[0] = 0x00U;
    auto bad_magic_res = axon::comm::DecodeFrameHeader(
        axon::core::ConstByteSpan(bad_magic.data(), bad_magic.size()), out);
    AXON_EXPECT(!bad_magic_res.HasValue());

    // 超大载荷上限拦截
    axon::comm::FrameHeader oversized = in;
    oversized.payload_size = axon::comm::kMaxFramePayloadSize + 1U;
    auto oversized_res = axon::comm::EncodeFrameHeader(
        oversized, axon::core::ByteSpan(wire.data(), wire.size()));
    AXON_EXPECT(!oversized_res.HasValue());
    AXON_EXPECT(oversized_res.Error().code == axon::core::StatusCode::kInvalidArgument);
}

void TestInProcPubSubAndBroadcast() {
    axon::comm::CommRuntime runtime{};
    AXON_EXPECT(runtime.Start().HasValue());
    AXON_EXPECT(runtime.IsRunning());
    AXON_EXPECT(runtime.ActiveTransportKind() == axon::comm::TransportKind::kInProc);

    axon::osal::Mutex mu{};
    axon::osal::ConditionVariable cv{};
    int sub1_count = 0;
    int sub2_count = 0;
    std::string last_payload{};

    auto sub1_res = runtime.CreateSubscriber(
        "sensor/imu",
        [&](const axon::comm::FrameView& frame) {
            axon::osal::LockGuard<axon::osal::Mutex> guard(mu);
            ++sub1_count;
            last_payload.assign(reinterpret_cast<const char*>(frame.payload.Data()),
                                frame.payload.Size());
            cv.NotifyAll();
        });
    AXON_EXPECT(sub1_res.HasValue());

    axon::comm::QosPolicy pool_qos{};
    pool_qos.dispatch_mode = axon::comm::DispatchMode::kThreadPool;
    auto sub2_res = runtime.CreateSubscriber(
        "sensor/imu",
        [&](const axon::comm::FrameView& frame) {
            axon::osal::LockGuard<axon::osal::Mutex> guard(mu);
            if (frame.payload.Size() == 5U) {
                ++sub2_count;
            }
            cv.NotifyAll();
        },
        pool_qos);
    AXON_EXPECT(sub2_res.HasValue());

    auto pub_res = runtime.CreatePublisher("sensor/imu");
    AXON_EXPECT(pub_res.HasValue());

    const char msg[] = "hello";
    const axon::core::ConstByteSpan span(reinterpret_cast<const std::uint8_t*>(msg), 5U);
    AXON_EXPECT(pub_res.Value().Publish(span).HasValue());
    AXON_EXPECT(pub_res.Value().Publish(span).HasValue());

    {
        axon::osal::UniqueLock lock(mu);
        const bool ok = cv.WaitFor(lock, axon::osal::Milliseconds(1000), [&]() noexcept {
            return sub1_count == 2 && sub2_count == 2;
        });
        AXON_EXPECT(ok);
        AXON_EXPECT(last_payload == "hello");
    }

    // 退订 sub1 后继续发布，验证闭嘴原则（sub1 不再收到新消息）
    sub1_res.Value().Stop();
    AXON_EXPECT(pub_res.Value().Publish(span).HasValue());

    {
        axon::osal::UniqueLock lock(mu);
        const bool ok = cv.WaitFor(lock, axon::osal::Milliseconds(1000), [&]() noexcept {
            return sub2_count == 3;
        });
        AXON_EXPECT(ok);
        AXON_EXPECT(sub1_count == 2);
    }

    sub2_res.Value().Stop();
    pub_res.Value().Stop();
    runtime.Stop();
    // 重复 Stop 幂等
    runtime.Stop();
    AXON_EXPECT(!runtime.IsRunning());
}

void TestTypedPubSubWithSerde() {
    axon::comm::CommRuntime runtime{};
    AXON_EXPECT(runtime.Start().HasValue());

    axon::comm::QosPolicy someip_qos{};
    someip_qos.dispatch_mode = axon::comm::DispatchMode::kInline;
    someip_qos.codec = axon::serde::CodecConfig::SomeIp();

    VehicleSpeed received{};
    int recv_count = 0;
    int err_count = 0;

    auto sub_res = runtime.CreateTypedSubscriber<VehicleSpeed>(
        "vehicle/speed",
        [&](const VehicleSpeed& speed) {
            received = speed;
            ++recv_count;
        },
        someip_qos,
        [&](axon::core::ErrorCode) { ++err_count; });
    AXON_EXPECT(sub_res.HasValue());

    auto pub_res = runtime.CreateTypedPublisher<VehicleSpeed>("vehicle/speed", someip_qos);
    AXON_EXPECT(pub_res.HasValue());

    VehicleSpeed expected{};
    expected.speed_kmh = 128U;
    expected.timestamp_ns = 9988776655ULL;
    expected.source = "wheel_fl";

    AXON_EXPECT(pub_res.Value().Publish(expected).HasValue());
    AXON_EXPECT(recv_count == 1);
    AXON_EXPECT(err_count == 0);
    AXON_EXPECT(received.speed_kmh == expected.speed_kmh);
    AXON_EXPECT(received.timestamp_ns == expected.timestamp_ns);
    AXON_EXPECT(received.source == expected.source);

    // 发送畸形载荷触发反序列化错误回调与指标递增
    auto raw_pub = runtime.CreatePublisher("vehicle/speed", someip_qos);
    AXON_EXPECT(raw_pub.HasValue());
    const std::array<std::uint8_t, 2U> garbage{0xFFU, 0xFFU};
    AXON_EXPECT(raw_pub.Value()
                    .Publish(axon::core::ConstByteSpan(garbage.data(), garbage.size()))
                    .HasValue());
    AXON_EXPECT(err_count == 1);
    AXON_EXPECT(runtime.SnapshotMetrics().serialize_errors == 1U);

    sub_res.Value().Stop();
    pub_res.Value().Stop();
    raw_pub.Value().Stop();
    runtime.Stop();
}

void TestRpcSyncAsyncTimeoutAndErrors() {
    axon::comm::CommRuntime runtime{};
    AXON_EXPECT(runtime.Start().HasValue());

    auto server_res = runtime.CreateRpcServer("math_svc");
    AXON_EXPECT(server_res.HasValue());
    auto& server = server_res.Value();

    // 注册 echo 方法
    auto reg_echo = server.RegisterMethod("echo", [](axon::comm::RpcContext& ctx) {
        AXON_EXPECT(ctx.Reply(ctx.RequestPayload()).HasValue());
        // 重复回复返回 kAlreadyExists
        auto dup = ctx.Reply(ctx.RequestPayload());
        AXON_EXPECT(!dup.HasValue());
        AXON_EXPECT(dup.Error().code == axon::core::StatusCode::kAlreadyExists);
    });
    AXON_EXPECT(reg_echo.HasValue());

    // 重复注册同名方法返回 kAlreadyExists
    auto dup_reg = server.RegisterMethod("echo", [](axon::comm::RpcContext&) {});
    AXON_EXPECT(!dup_reg.HasValue());
    AXON_EXPECT(dup_reg.Error().code == axon::core::StatusCode::kAlreadyExists);

    // 注册强类型 add 方法
    auto reg_add = server.RegisterMethod("add", [](axon::comm::RpcContext& ctx) {
        AddRequest req{};
        auto de = axon::serde::DeserializeFrom(
            ctx.RequestPayload(), req, axon::serde::CodecConfig::CompactBinary());
        if (!de.HasValue()) {
            (void)ctx.ReplyError(de.Error());
            return;
        }
        AddResponse resp{req.lhs + req.rhs};
        std::array<std::uint8_t, 32U> buf{};
        auto ser = axon::serde::SerializeTo(
            resp,
            axon::core::ByteSpan(buf.data(), buf.size()),
            axon::serde::CodecConfig::CompactBinary());
        if (!ser.HasValue()) {
            (void)ctx.ReplyError(ser.Error());
            return;
        }
        (void)ctx.Reply(axon::core::ConstByteSpan(buf.data(), ser.Value()));
    });
    AXON_EXPECT(reg_add.HasValue());

    // 注册返回业务错误的方法
    auto reg_fail = server.RegisterMethod("fail", [](axon::comm::RpcContext& ctx) {
        (void)ctx.ReplyError(
            axon::core::MakeError(axon::core::ErrorDomain::kSoa,
                                  axon::core::StatusCode::kPermissionDenied));
    });
    AXON_EXPECT(reg_fail.HasValue());

    // 注册慢响应方法（用于测试超时 + 迟到响应丢弃）
    axon::comm::QosPolicy pool_qos{};
    pool_qos.dispatch_mode = axon::comm::DispatchMode::kThreadPool;
    auto slow_server_res = runtime.CreateRpcServer("slow_svc", pool_qos);
    AXON_EXPECT(slow_server_res.HasValue());
    auto reg_slow =
        slow_server_res.Value().RegisterMethod("delay", [](axon::comm::RpcContext& ctx) {
        axon::osal::SleepFor(axon::osal::Milliseconds(80));
        (void)ctx.Reply(ctx.RequestPayload());
    });
    AXON_EXPECT(reg_slow.HasValue());

    auto client_res = runtime.CreateRpcClient();
    AXON_EXPECT(client_res.HasValue());
    auto& client = client_res.Value();

    // 1. 同步原始字节 Call 成功
    const char ping[] = "axon_rpc";
    std::array<std::uint8_t, 32U> resp_buf{};
    auto call_ok = client.Call(
        "math_svc",
        "echo",
        axon::core::ConstByteSpan(reinterpret_cast<const std::uint8_t*>(ping), 8U),
        axon::core::ByteSpan(resp_buf.data(), resp_buf.size()),
        axon::osal::Milliseconds(500));
    AXON_EXPECT(call_ok.HasValue());
    AXON_EXPECT(call_ok.Value() == 8U);
    AXON_EXPECT(std::memcmp(resp_buf.data(), ping, 8U) == 0);

    // 2. 同步 Call 接收缓冲不足返回 kBufferTooSmall
    std::array<std::uint8_t, 4U> small_buf{};
    auto call_small = client.Call(
        "math_svc",
        "echo",
        axon::core::ConstByteSpan(reinterpret_cast<const std::uint8_t*>(ping), 8U),
        axon::core::ByteSpan(small_buf.data(), small_buf.size()),
        axon::osal::Milliseconds(500));
    AXON_EXPECT(!call_small.HasValue());
    AXON_EXPECT(call_small.Error().code == axon::core::StatusCode::kBufferTooSmall);

    // 3. 强类型同步 TypedCall
    auto add_res = client.TypedCall<AddRequest, AddResponse>(
        "math_svc", "add", AddRequest{17, 25}, axon::osal::Milliseconds(500));
    AXON_EXPECT(add_res.HasValue());
    AXON_EXPECT(add_res.Value().sum == 42);

    // 4. 强类型异步 TypedAsyncCall
    {
        axon::osal::Mutex mu{};
        axon::osal::ConditionVariable cv{};
        bool done = false;
        std::int32_t async_sum = 0;

        auto async_res = client.TypedAsyncCall<AddRequest, AddResponse>(
            "math_svc",
            "add",
            AddRequest{-10, 99},
            axon::osal::Milliseconds(500),
            [&](axon::core::Result<AddResponse> r) {
                axon::osal::LockGuard<axon::osal::Mutex> guard(mu);
                if (r.HasValue()) {
                    async_sum = r.Value().sum;
                }
                done = true;
                cv.NotifyOne();
            });
        AXON_EXPECT(async_res.HasValue());

        axon::osal::UniqueLock lock(mu);
        AXON_EXPECT(cv.WaitFor(lock, axon::osal::Milliseconds(500), [&]() noexcept {
            return done;
        }));
        AXON_EXPECT(async_sum == 89);
    }

    // 5. 服务端业务错误码透传
    auto fail_res = client.Call(
        "math_svc",
        "fail",
        {},
        axon::core::ByteSpan(resp_buf.data(), resp_buf.size()),
        axon::osal::Milliseconds(500));
    AXON_EXPECT(!fail_res.HasValue());
    AXON_EXPECT(fail_res.Error().domain == axon::core::ErrorDomain::kSoa);
    AXON_EXPECT(fail_res.Error().code == axon::core::StatusCode::kPermissionDenied);

    // 6. 超时与迟到响应丢弃
    auto slow_res = client.Call(
        "slow_svc",
        "delay",
        axon::core::ConstByteSpan(reinterpret_cast<const std::uint8_t*>(ping), 4U),
        axon::core::ByteSpan(resp_buf.data(), resp_buf.size()),
        axon::osal::Milliseconds(20));
    AXON_EXPECT(!slow_res.HasValue());
    AXON_EXPECT(slow_res.Error().code == axon::core::StatusCode::kTimeout);

    // 等待慢响应到达并被客户端安全丢弃
    axon::osal::SleepFor(axon::osal::Milliseconds(120));
    const axon::comm::CommMetrics metrics = runtime.SnapshotMetrics();
    AXON_EXPECT(metrics.rpc_timeouts >= 1U);
    AXON_EXPECT(metrics.rpc_late_responses_dropped >= 1U);

    client.Stop();
    slow_server_res.Value().Stop();
    server.Stop();
    runtime.Stop();
}

void TestCommMonitorPeriodicSnapshot() {
    axon::comm::CommRuntime runtime{};
    AXON_EXPECT(runtime.Start().HasValue());

    auto pub_res = runtime.CreatePublisher("diag/heartbeat");
    AXON_EXPECT(pub_res.HasValue());
    const std::array<std::uint8_t, 4U> bytes{1U, 2U, 3U, 4U};
    AXON_EXPECT(pub_res.Value()
                    .Publish(axon::core::ConstByteSpan(bytes.data(), bytes.size()))
                    .HasValue());

    auto mon_res = runtime.CreateMonitor();
    AXON_EXPECT(mon_res.HasValue());

    axon::osal::Mutex mu{};
    axon::osal::ConditionVariable cv{};
    int tick_count = 0;
    std::uint64_t observed_tx = 0U;

    auto start_mon = mon_res.Value().Start(
        axon::osal::Milliseconds(15), [&](const axon::comm::CommMetrics& m) {
            axon::osal::LockGuard<axon::osal::Mutex> guard(mu);
            ++tick_count;
            observed_tx = m.tx_frames;
            cv.NotifyAll();
        });
    AXON_EXPECT(start_mon.HasValue());

    {
        axon::osal::UniqueLock lock(mu);
        const bool ok = cv.WaitFor(lock, axon::osal::Milliseconds(500), [&]() noexcept {
            return tick_count >= 2;
        });
        AXON_EXPECT(ok);
        AXON_EXPECT(observed_tx >= 1U);
    }

    mon_res.Value().Stop();
    pub_res.Value().Stop();
    runtime.Stop();
}

void TestMultiTransportAndLifetimeSafety() {
    axon::comm::CommConfig cfg{};
    axon::comm::TransportEntryConfig inproc_entry{};
    inproc_entry.name = "default";
    inproc_entry.kind = axon::comm::TransportKind::kInProc;
    cfg.transports.push_back(inproc_entry);

    axon::comm::TransportEntryConfig fast_entry{};
    fast_entry.name = "inproc_fast";
    fast_entry.kind = axon::comm::TransportKind::kInProc;
    cfg.transports.push_back(fast_entry);

    axon::comm::Publisher surviving_pub{};
    axon::comm::Subscriber surviving_sub{};
    axon::comm::RpcClient surviving_cli{};
    axon::comm::CommMonitor surviving_mon{};
    std::atomic<bool> saw_stopped_state{false};

    {
        axon::comm::CommRuntime runtime{};
        AXON_EXPECT(runtime.Start(cfg).HasValue());

        AXON_EXPECT(runtime
                        .SetTransportStateListener(
                            "inproc_fast",
                            [&](axon::comm::EndpointState st) {
                                if (st == axon::comm::EndpointState::kStopped) {
                                    saw_stopped_state.store(true, std::memory_order_relaxed);
                                }
                            })
                        .HasValue());

        axon::comm::QosPolicy fast_qos{};
        fast_qos.transport_name = "inproc_fast";

        axon::osal::Mutex mu{};
        axon::osal::ConditionVariable cv{};
        bool got_msg = false;
        std::size_t got_size = 0U;

        auto sub_res = runtime.CreateSubscriber(
            "sensor/lidar",
            [&](const axon::comm::FrameView& frame) {
                axon::osal::LockGuard<axon::osal::Mutex> guard(mu);
                got_msg = true;
                got_size = frame.payload.Size();
                cv.NotifyAll();
            },
            fast_qos);
        AXON_EXPECT(sub_res.HasValue());
        surviving_sub = std::move(sub_res.Value());

        auto pub_res = runtime.CreatePublisher("sensor/lidar", fast_qos);
        AXON_EXPECT(pub_res.HasValue());
        surviving_pub = std::move(pub_res.Value());

        // 测试 Loan 后未 Commit（Abort）自动归还槽位，不阻塞后续帧
        {
            auto aborted_loan = surviving_pub.Loan(64U);
            AXON_EXPECT(aborted_loan.HasValue());
        }

        // 测试两阶段零拷贝 Loan -> 写入 -> Commit
        auto loan_res = surviving_pub.Loan(128U);
        AXON_EXPECT(loan_res.HasValue());
        auto loaned = std::move(loan_res.Value());
        std::memset(loaned.PayloadSpan().Data(), 0x5A, 128U);
        AXON_EXPECT(surviving_pub.Commit(std::move(loaned)).HasValue());

        {
            axon::osal::UniqueLock lock(mu);
            const bool ok = cv.WaitFor(lock, axon::osal::Milliseconds(1000), [&]() noexcept {
                return got_msg;
            });
            AXON_EXPECT(ok);
            AXON_EXPECT(got_size == 128U);
        }

        // 验证单后端指标与默认后端隔离
        auto fast_metrics = runtime.SnapshotTransportMetrics("inproc_fast");
        auto def_metrics = runtime.SnapshotTransportMetrics("");
        AXON_EXPECT(fast_metrics.HasValue());
        AXON_EXPECT(def_metrics.HasValue());
        AXON_EXPECT(fast_metrics.Value().tx_frames == 1U);
        AXON_EXPECT(fast_metrics.Value().rx_frames == 1U);
        AXON_EXPECT(def_metrics.Value().tx_frames == 0U);

        auto cli_res = runtime.CreateRpcClient();
        AXON_EXPECT(cli_res.HasValue());
        surviving_cli = std::move(cli_res.Value());

        auto mon_res = runtime.CreateMonitor();
        AXON_EXPECT(mon_res.HasValue());
        surviving_mon = std::move(mon_res.Value());

        // 故意先销毁 runtime，测试端点弱引用防悬垂保护
    }

    AXON_EXPECT(saw_stopped_state.load(std::memory_order_relaxed));
    AXON_EXPECT(surviving_pub.State() == axon::comm::EndpointState::kStopped);
    AXON_EXPECT(surviving_sub.State() == axon::comm::EndpointState::kStopped);
    AXON_EXPECT(surviving_cli.State() == axon::comm::EndpointState::kStopped);

    const std::array<std::uint8_t, 4U> dummy{1U, 2U, 3U, 4U};
    auto pub_after_stop =
        surviving_pub.Publish(axon::core::ConstByteSpan(dummy.data(), dummy.size()));
    AXON_EXPECT(!pub_after_stop.HasValue());
    AXON_EXPECT(pub_after_stop.Error().code == axon::core::StatusCode::kUnavailable);
}

void TestInProcZeroAllocHotPath() {
    axon::comm::CommRuntime runtime{};
    axon::comm::CommConfig cfg{};
    cfg.io.worker_threads = 1U;
    cfg.io.max_queue_size = 256U;
    AXON_EXPECT(runtime.Start(cfg).HasValue());

    // 刻意使用超过 SSO 阈值的长主题名（52 字节），验证查表不会构造临时 std::string
    constexpr std::string_view kLongTopic =
        "vehicle/chassis/adas/perception/high_freq_imu_stream";

    std::atomic<std::uint32_t> inline_rx{0U};
    std::atomic<std::uint32_t> pool_rx{0U};

    axon::comm::QosPolicy inline_qos{};
    inline_qos.dispatch_mode = axon::comm::DispatchMode::kInline;
    auto sub_inline = runtime.CreateSubscriber(
        kLongTopic,
        [&inline_rx](const axon::comm::FrameView& frame) noexcept {
            if (frame.payload.Size() == 256U) {
                inline_rx.fetch_add(1U, std::memory_order_relaxed);
            }
        },
        inline_qos);
    AXON_EXPECT(sub_inline.HasValue());

    axon::comm::QosPolicy pool_qos{};
    pool_qos.dispatch_mode = axon::comm::DispatchMode::kThreadPool;
    auto sub_pool = runtime.CreateSubscriber(
        kLongTopic,
        [&pool_rx](const axon::comm::FrameView& frame) noexcept {
            if (frame.payload.Size() == 256U) {
                pool_rx.fetch_add(1U, std::memory_order_relaxed);
            }
        },
        pool_qos);
    AXON_EXPECT(sub_pool.HasValue());

    auto pub_res = runtime.CreatePublisher(kLongTopic);
    AXON_EXPECT(pub_res.HasValue());

    std::array<std::uint8_t, 256U> payload{};
    payload.fill(0x5AU);
    const axon::core::ConstByteSpan span(payload.data(), payload.size());

    // 预热：让 ThreadPool 内部 queue_ vector 完成首次容量分配
    for (int i = 0; i < 8; ++i) {
        AXON_EXPECT(pub_res.Value().Publish(span).HasValue());
    }
    while (pool_rx.load(std::memory_order_acquire) < 8U) {
        axon::osal::SleepFor(axon::osal::Milliseconds(1));
    }

    // 稳态热路径：连续发布 100 帧（同时命中 kInline + kThreadPool），严格校验 0 次堆分配
    inline_rx.store(0U, std::memory_order_relaxed);
    pool_rx.store(0U, std::memory_order_relaxed);

    g_thread_alloc_count = 0U;
    g_track_thread_allocs = true;
    for (int i = 0; i < 100; ++i) {
        auto res = pub_res.Value().Publish(span);
        if (!res.HasValue()) {
            g_track_thread_allocs = false;
            AXON_EXPECT(false);
            break;
        }
    }
    g_track_thread_allocs = false;
    const std::uint64_t publish_allocs = g_thread_alloc_count;

    // 等待异步订阅者消费完 100 帧
    int wait_ms = 0;
    while (pool_rx.load(std::memory_order_acquire) < 100U && wait_ms < 2000) {
        axon::osal::SleepFor(axon::osal::Milliseconds(2));
        wait_ms += 2;
    }

    AXON_EXPECT(publish_allocs == 0U);
    AXON_EXPECT(inline_rx.load(std::memory_order_acquire) == 100U);
    AXON_EXPECT(pool_rx.load(std::memory_order_acquire) == 100U);

    sub_inline.Value().Stop();
    sub_pool.Value().Stop();
    pub_res.Value().Stop();
    runtime.Stop();
}

struct FixedRpcPing {
    std::uint32_t seq{0U};
    std::uint32_t payload{0U};

    AXON_SERDE_FIELDS(seq, payload)
};

void TestRpcFixedSlotPoolZeroAllocAndAbaSafety() {
    axon::comm::CommConfig cfg{};
    cfg.io.worker_threads = 2U;
    axon::comm::CommRuntime rt{};
    AXON_EXPECT(rt.Start(cfg).HasValue());

    // 1. max_pending_rpc == 0 必须被拒绝
    axon::comm::QosPolicy zero_qos{};
    zero_qos.max_pending_rpc = 0U;
    auto bad_client = rt.CreateRpcClient(zero_qos);
    AXON_EXPECT(!bad_client.HasValue());
    AXON_EXPECT(bad_client.Error().code == axon::core::StatusCode::kInvalidArgument);

    // 2. 验证定长槽位池 + Call + TypedCall 在热路径真正零堆分配
    axon::comm::QosPolicy direct_qos{};
    direct_qos.dispatch_mode = axon::comm::DispatchMode::kInline;
    direct_qos.max_pending_rpc = 8U;

    auto direct_srv_res = rt.CreateRpcServer("zero_alloc_svc", direct_qos);
    AXON_EXPECT(direct_srv_res.HasValue());
    auto direct_srv = std::move(direct_srv_res.Value());
    AXON_EXPECT(direct_srv
                    .RegisterMethod("echo",
                                    [](axon::comm::RpcContext& ctx) {
                                        (void)ctx.Reply(ctx.RequestPayload());
                                    })
                    .HasValue());

    auto direct_cli_res = rt.CreateRpcClient(direct_qos);
    AXON_EXPECT(direct_cli_res.HasValue());
    auto direct_cli = std::move(direct_cli_res.Value());

    // 预热一次
    std::array<std::uint8_t, 16U> req_bytes{1U, 2U, 3U, 4U};
    std::array<std::uint8_t, 32U> resp_bytes{};
    AXON_EXPECT(direct_cli
                    .Call("zero_alloc_svc", "echo",
                          axon::core::ConstByteSpan(req_bytes.data(), 4U),
                          axon::core::ByteSpan(resp_bytes.data(), resp_bytes.size()),
                          axon::osal::Milliseconds(200))
                    .HasValue());

    g_thread_alloc_count = 0U;
    g_track_thread_allocs = true;
    for (std::uint32_t i = 0U; i < 50U; ++i) {
        auto r = direct_cli.Call("zero_alloc_svc", "echo",
                                 axon::core::ConstByteSpan(req_bytes.data(), 4U),
                                 axon::core::ByteSpan(resp_bytes.data(), resp_bytes.size()),
                                 axon::osal::Milliseconds(200));
        AXON_EXPECT(r.HasValue() && r.Value() == 4U);

        FixedRpcPing ping{i, i * 10U};
        auto tr = direct_cli.TypedCall<FixedRpcPing, FixedRpcPing>(
            "zero_alloc_svc", "echo", ping, axon::osal::Milliseconds(200));
        AXON_EXPECT(tr.HasValue() && tr.Value().seq == i && tr.Value().payload == i * 10U);
    }
    g_track_thread_allocs = false;
    AXON_EXPECT(g_thread_alloc_count == 0U);

    // 3. 验证定长槽位满背压（闭嘴原则）+ generation 代次防迟到包 ABA 污染
    axon::comm::QosPolicy pool_srv_qos{};
    pool_srv_qos.dispatch_mode = axon::comm::DispatchMode::kThreadPool;
    auto pool_srv_res = rt.CreateRpcServer("aba_svc", pool_srv_qos);
    AXON_EXPECT(pool_srv_res.HasValue());
    auto pool_srv = std::move(pool_srv_res.Value());

    std::atomic<int> slow_finished{0};
    AXON_EXPECT(pool_srv
                    .RegisterMethod("slow",
                                    [&slow_finished](axon::comm::RpcContext& ctx) {
                                        axon::osal::SleepFor(axon::osal::Milliseconds(100));
                                        const std::uint8_t late_tag = 0xAAU;
                                        (void)ctx.Reply(axon::core::ConstByteSpan(&late_tag, 1U));
                                        slow_finished.fetch_add(1, std::memory_order_release);
                                    })
                    .HasValue());
    AXON_EXPECT(pool_srv
                    .RegisterMethod("fast",
                                    [](axon::comm::RpcContext& ctx) {
                                        const std::uint8_t ok_tag = 0xBBU;
                                        (void)ctx.Reply(axon::core::ConstByteSpan(&ok_tag, 1U));
                                    })
                    .HasValue());
    AXON_EXPECT(pool_srv
                    .RegisterMethod("bad_payload",
                                    [](axon::comm::RpcContext& ctx) {
                                        const std::uint8_t broken = 0xFFU;
                                        (void)ctx.Reply(axon::core::ConstByteSpan(&broken, 1U));
                                    })
                    .HasValue());
    AXON_EXPECT(pool_srv
                    .RegisterMethod("never_reply",
                                    [](axon::comm::RpcContext&) {
                                        // 刻意不回包，用于验证 Stop() 唤醒阻塞 TypedCall
                                    })
                    .HasValue());

    axon::comm::QosPolicy small_cli_qos{};
    small_cli_qos.dispatch_mode = axon::comm::DispatchMode::kEventLoop;
    small_cli_qos.max_pending_rpc = 2U;
    auto small_cli_res = rt.CreateRpcClient(small_cli_qos);
    AXON_EXPECT(small_cli_res.HasValue());
    auto small_cli = std::move(small_cli_res.Value());

    std::atomic<int> timeout_count{0};
    std::atomic<int> rejected_cb_count{0};
    for (int i = 0; i < 2; ++i) {
        auto ar = small_cli.AsyncCall(
            "aba_svc", "slow", axon::core::ConstByteSpan(req_bytes.data(), 1U),
            axon::osal::Milliseconds(25),
            [&timeout_count](axon::core::Result<axon::core::ConstByteSpan> resp) {
                if (!resp.HasValue() && resp.Error().code == axon::core::StatusCode::kTimeout) {
                    timeout_count.fetch_add(1, std::memory_order_release);
                }
            });
        AXON_EXPECT(ar.HasValue());
    }

    // 第 3 个并发请求应立刻因槽位满同步报错，且绝不触发回调（闭嘴原则）
    auto full_res = small_cli.AsyncCall(
        "aba_svc", "fast", axon::core::ConstByteSpan(req_bytes.data(), 1U),
        axon::osal::Milliseconds(100),
        [&rejected_cb_count](axon::core::Result<axon::core::ConstByteSpan>) {
            rejected_cb_count.fetch_add(1, std::memory_order_release);
        });
    AXON_EXPECT(!full_res.HasValue());
    AXON_EXPECT(full_res.Error().code == axon::core::StatusCode::kBufferTooSmall);

    // 等前 2 个请求超时并释放槽位
    for (int w = 0; w < 200 && timeout_count.load(std::memory_order_acquire) < 2; ++w) {
        axon::osal::SleepFor(axon::osal::Milliseconds(5));
    }
    AXON_EXPECT(timeout_count.load(std::memory_order_acquire) == 2);
    AXON_EXPECT(rejected_cb_count.load(std::memory_order_acquire) == 0);

    // 复用同一批槽位（新 generation），即使旧 slow 请求迟到回包也绝不污染新请求
    for (int i = 0; i < 6; ++i) {
        std::array<std::uint8_t, 4U> out{};
        auto r = small_cli.Call("aba_svc", "fast", axon::core::ConstByteSpan(req_bytes.data(), 1U),
                                axon::core::ByteSpan(out.data(), out.size()),
                                axon::osal::Milliseconds(200));
        AXON_EXPECT(r.HasValue() && r.Value() == 1U && out[0] == 0xBBU);
    }

    // 等 slow 迟到回包全部发出并被丢弃
    for (int w = 0; w < 200 && slow_finished.load(std::memory_order_acquire) < 2; ++w) {
        axon::osal::SleepFor(axon::osal::Milliseconds(5));
    }
    axon::osal::SleepFor(axon::osal::Milliseconds(20));
    const auto metrics_after_late = rt.SnapshotMetrics();
    AXON_EXPECT(metrics_after_late.rpc_late_responses_dropped >= 2U);

    // 4. 验证 TypedAsyncCall 反序列化失败会递增 serialize_errors
    const std::uint64_t ser_err_before = rt.SnapshotMetrics().serialize_errors;
    std::atomic<bool> bad_de_done{false};
    auto bad_de_res = small_cli.TypedAsyncCall<FixedRpcPing, FixedRpcPing>(
        "aba_svc", "bad_payload", FixedRpcPing{1U, 2U}, axon::osal::Milliseconds(200),
        [&bad_de_done](axon::core::Result<FixedRpcPing> resp) {
            AXON_EXPECT(!resp.HasValue());
            bad_de_done.store(true, std::memory_order_release);
        });
    AXON_EXPECT(bad_de_res.HasValue());
    for (int w = 0; w < 200 && !bad_de_done.load(std::memory_order_acquire); ++w) {
        axon::osal::SleepFor(axon::osal::Milliseconds(5));
    }
    AXON_EXPECT(bad_de_done.load(std::memory_order_acquire));
    AXON_EXPECT(rt.SnapshotMetrics().serialize_errors > ser_err_before);

    // 5. 验证 Stop() 能安全唤醒阻塞中的栈化 TypedCall，返回 kUnavailable 无 UAF
    std::atomic<bool> call_started{false};
    std::atomic<int> stop_err_code{0};
    axon::osal::Thread blocked_thread;
    axon::osal::ThreadConfig tcfg{};
    tcfg.name = "rpc_stop_test";
    AXON_EXPECT(blocked_thread
                    .Start(tcfg,
                           [&small_cli, &call_started, &stop_err_code]() {
                               call_started.store(true, std::memory_order_release);
                               auto r = small_cli.TypedCall<FixedRpcPing, FixedRpcPing>(
                                   "aba_svc", "never_reply", FixedRpcPing{7U, 8U},
                                   axon::osal::Milliseconds(5000));
                               if (!r.HasValue()) {
                                   stop_err_code.store(static_cast<int>(r.Error().code),
                                                       std::memory_order_release);
                               }
                           })
                    .HasValue());
    while (!call_started.load(std::memory_order_acquire)) {
        axon::osal::SleepFor(axon::osal::Milliseconds(1));
    }
    axon::osal::SleepFor(axon::osal::Milliseconds(25));
    small_cli.Stop();
    blocked_thread.Join();
    AXON_EXPECT(stop_err_code.load(std::memory_order_acquire) ==
                static_cast<int>(axon::core::StatusCode::kUnavailable));

    direct_cli.Stop();
    direct_srv.Stop();
    pool_srv.Stop();
    rt.Stop();
}

void TestRpcSyncCallRejectedInEventLoopThread() {
    axon::comm::CommRuntime rt{};
    AXON_EXPECT(rt.Start().HasValue());

    auto srv_res = rt.CreateRpcServer("loop_guard_svc");
    AXON_EXPECT(srv_res.HasValue());
    auto srv = std::move(srv_res.Value());
    AXON_EXPECT(srv.RegisterMethod("echo",
                                   [](axon::comm::RpcContext& ctx) {
                                       (void)ctx.Reply(ctx.RequestPayload());
                                   })
                    .HasValue());

    auto cli_res = rt.CreateRpcClient();
    AXON_EXPECT(cli_res.HasValue());
    auto cli = std::move(cli_res.Value());

    std::atomic<bool> in_loop_checked{false};
    std::atomic<bool> call_rejected{false};
    std::atomic<bool> typed_call_rejected{false};
    std::atomic<bool> async_ok{false};

    axon::comm::QosPolicy sub_qos{};
    sub_qos.dispatch_mode = axon::comm::DispatchMode::kEventLoop;
    auto sub_res = rt.CreateSubscriber(
        "trigger/sync_rpc_in_loop",
        [&cli, &in_loop_checked, &call_rejected, &typed_call_rejected,
         &async_ok](const axon::comm::FrameView&) {
            std::array<std::uint8_t, 4U> req{1U, 2U, 3U, 4U};
            std::array<std::uint8_t, 16U> resp{};
            auto r1 = cli.Call("loop_guard_svc", "echo",
                               axon::core::ConstByteSpan(req.data(), req.size()),
                               axon::core::ByteSpan(resp.data(), resp.size()),
                               axon::osal::Milliseconds(1000));
            if (!r1.HasValue() && r1.Error().code == axon::core::StatusCode::kInvalidArgument) {
                call_rejected.store(true, std::memory_order_release);
            }

            auto r2 = cli.TypedCall<FixedRpcPing, FixedRpcPing>(
                "loop_guard_svc", "echo", FixedRpcPing{11U, 22U}, axon::osal::Milliseconds(1000));
            if (!r2.HasValue() && r2.Error().code == axon::core::StatusCode::kInvalidArgument) {
                typed_call_rejected.store(true, std::memory_order_release);
            }

            // 异步 RPC 在 EventLoop 线程内必须依然正常可用
            auto r3 = cli.AsyncCall(
                "loop_guard_svc", "echo", axon::core::ConstByteSpan(req.data(), req.size()),
                axon::osal::Milliseconds(500),
                [&async_ok](axon::core::Result<axon::core::ConstByteSpan> ar) {
                    if (ar.HasValue() && ar.Value().Size() == 4U) {
                        async_ok.store(true, std::memory_order_release);
                    }
                });
            AXON_EXPECT(r3.HasValue());
            in_loop_checked.store(true, std::memory_order_release);
        },
        sub_qos);
    AXON_EXPECT(sub_res.HasValue());

    auto pub_res = rt.CreatePublisher("trigger/sync_rpc_in_loop");
    AXON_EXPECT(pub_res.HasValue());
    const std::uint8_t ping = 1U;
    AXON_EXPECT(pub_res.Value().Publish(axon::core::ConstByteSpan(&ping, 1U)).HasValue());

    for (int w = 0; w < 200 && !async_ok.load(std::memory_order_acquire); ++w) {
        axon::osal::SleepFor(axon::osal::Milliseconds(5));
    }
    AXON_EXPECT(in_loop_checked.load(std::memory_order_acquire));
    AXON_EXPECT(call_rejected.load(std::memory_order_acquire));
    AXON_EXPECT(typed_call_rejected.load(std::memory_order_acquire));
    AXON_EXPECT(async_ok.load(std::memory_order_acquire));

    // 主线程（非 EventLoop 线程）正常同步调用仍成功
    auto ok_typed = cli.TypedCall<FixedRpcPing, FixedRpcPing>(
        "loop_guard_svc", "echo", FixedRpcPing{33U, 44U}, axon::osal::Milliseconds(500));
    AXON_EXPECT(ok_typed.HasValue() && ok_typed.Value().seq == 33U &&
                ok_typed.Value().payload == 44U);

    cli.Stop();
    srv.Stop();
    rt.Stop();
}

void TestInProcStopDrainsQueuedTasksNoUaf() {
    axon::io::EventLoop loop{};
    axon::io::ThreadPool pool{};
    AXON_EXPECT(loop.Start("inproc_uaf_loop").HasValue());
    AXON_EXPECT(pool.Start(axon::io::ThreadPoolConfig{1U, 256U, "inproc_uaf_pool"}).HasValue());

    for (int round = 0; round < 5; ++round) {
        axon::comm::TransportCreateContext ctx{};
        ctx.loop = &loop;
        ctx.pool = &pool;
        auto tr_res =
            axon::comm::TransportRegistry::Create(axon::comm::TransportKind::kInProc, ctx);
        AXON_EXPECT(tr_res.HasValue());
        auto tr = std::move(tr_res.Value());
        AXON_EXPECT(tr->Start().HasValue());

        std::atomic<int> cb_after_stop{0};
        std::atomic<bool> stopped{false};

        auto sub_loop = tr->Subscribe(
            "vehicle/inproc/uaf_test",
            [&stopped, &cb_after_stop](const axon::comm::FrameView&) noexcept {
                if (stopped.load(std::memory_order_acquire)) {
                    cb_after_stop.fetch_add(1, std::memory_order_relaxed);
                }
            },
            axon::comm::DispatchMode::kEventLoop);
        auto sub_pool = tr->Subscribe(
            "vehicle/inproc/uaf_test",
            [&stopped, &cb_after_stop](const axon::comm::FrameView&) noexcept {
                if (stopped.load(std::memory_order_acquire)) {
                    cb_after_stop.fetch_add(1, std::memory_order_relaxed);
                }
            },
            axon::comm::DispatchMode::kThreadPool);
        AXON_EXPECT(sub_loop.HasValue() && sub_pool.HasValue());

        // 故意先在 EventLoop 里塞一个 20ms 阻塞任务，迫使后续 64 条 DispatchNode 全部积压在队列中
        std::atomic<bool> blocker_entered{false};
        AXON_EXPECT(loop.Post([&blocker_entered]() noexcept {
                            blocker_entered.store(true, std::memory_order_release);
                            axon::osal::SleepFor(axon::osal::Milliseconds(20));
                        })
                        .HasValue());
        while (!blocker_entered.load(std::memory_order_acquire)) {
            axon::osal::CpuRelax();
        }

        std::array<std::uint8_t, 32U> payload{};
        payload.fill(0x5AU);
        axon::comm::FrameHeader hdr{};
        hdr.magic = axon::comm::kFrameMagic;
        hdr.version = axon::comm::kFrameVersion;
        hdr.type = axon::comm::FrameType::kPublish;
        hdr.endpoint_hash = axon::comm::ComputeEndpointHash("vehicle/inproc/uaf_test");
        hdr.payload_size = static_cast<std::uint32_t>(payload.size());
        hdr.header_crc32 = axon::comm::ComputeHeaderCrc32(hdr);

        for (int i = 0; i < 64; ++i) {
            AXON_EXPECT(tr->Publish("vehicle/inproc/uaf_test", hdr,
                                    axon::core::ConstByteSpan(payload.data(), payload.size()))
                            .HasValue());
        }

        // 队列中仍有大量未执行 DispatchNode 时立刻 Stop() 并销毁 transport
        tr->Stop();
        stopped.store(true, std::memory_order_release);
        tr.reset();

        // 再等一会儿确保底层调度器没有任何延迟触发的回调或 UAF
        axon::osal::SleepFor(axon::osal::Milliseconds(15));
        AXON_EXPECT(cb_after_stop.load(std::memory_order_acquire) == 0);
    }

    pool.Stop();
    loop.Stop();
}

void TestFullSizeZeroAllocHotPaths() {
    axon::comm::CommConfig cfg{};
    cfg.io.worker_threads = 1U;
    axon::comm::CommRuntime rt{};
    AXON_EXPECT(rt.Start(cfg).HasValue());

    // 1. TypedPublisher on InProcTransport 热路径零堆分配（覆盖 LoanSendBuffer -> SerializeTo -> Commit）
    std::atomic<std::uint32_t> typed_rx{0U};
    axon::comm::QosPolicy tp_qos{};
    tp_qos.dispatch_mode = axon::comm::DispatchMode::kThreadPool;
    auto tsub_res = rt.CreateTypedSubscriber<FixedRpcPing>(
        "vehicle/inproc/typed_zero_alloc",
        [&typed_rx](const FixedRpcPing& v) noexcept {
            if (v.payload == v.seq * 3U) {
                typed_rx.fetch_add(1U, std::memory_order_relaxed);
            }
        },
        tp_qos);
    AXON_EXPECT(tsub_res.HasValue());
    auto tpub_res = rt.CreateTypedPublisher<FixedRpcPing>("vehicle/inproc/typed_zero_alloc");
    AXON_EXPECT(tpub_res.HasValue());

    // 预热
    AXON_EXPECT(tpub_res.Value().Publish(FixedRpcPing{1U, 3U}).HasValue());
    for (int w = 0; w < 200 && typed_rx.load(std::memory_order_acquire) < 1U; ++w) {
        axon::osal::SleepFor(axon::osal::Milliseconds(2));
    }
    AXON_EXPECT(typed_rx.load(std::memory_order_acquire) == 1U);

    g_thread_alloc_count = 0U;
    g_track_thread_allocs = true;
    for (std::uint32_t i = 0U; i < 32U; ++i) {
        AXON_EXPECT(tpub_res.Value().Publish(FixedRpcPing{i, i * 3U}).HasValue());
    }
    g_track_thread_allocs = false;
    AXON_EXPECT(g_thread_alloc_count == 0U);

    for (int w = 0; w < 200 && typed_rx.load(std::memory_order_acquire) < 33U; ++w) {
        axon::osal::SleepFor(axon::osal::Milliseconds(2));
    }
    AXON_EXPECT(typed_rx.load(std::memory_order_acquire) == 33U);

    // 2. >4 KiB 大包（16 KiB + 128 KiB）在 InProcTransport 异步扇出下全尺寸零堆分配
    std::atomic<std::uint32_t> large_rx{0U};
    auto lsub_res = rt.CreateSubscriber(
        "vehicle/inproc/large_zero_alloc",
        [&large_rx](const axon::comm::FrameView& frame) noexcept {
            if (frame.payload.Size() == 16384U || frame.payload.Size() == 131072U) {
                large_rx.fetch_add(1U, std::memory_order_relaxed);
            }
        },
        tp_qos);
    AXON_EXPECT(lsub_res.HasValue());
    auto lpub_res = rt.CreatePublisher("vehicle/inproc/large_zero_alloc");
    AXON_EXPECT(lpub_res.HasValue());

    std::vector<std::uint8_t> buf_16k(16384U, 0x42U);
    std::vector<std::uint8_t> buf_128k(131072U, 0x24U);

    g_thread_alloc_count = 0U;
    g_track_thread_allocs = true;
    for (int i = 0; i < 8; ++i) {
        AXON_EXPECT(
            lpub_res.Value()
                .Publish(axon::core::ConstByteSpan(buf_16k.data(), buf_16k.size()))
                .HasValue());
    }
    for (int i = 0; i < 2; ++i) {
        auto loan = lpub_res.Value().Loan(buf_128k.size());
        AXON_EXPECT(loan.HasValue());
        if (loan.HasValue()) {
            std::memcpy(loan.Value().PayloadSpan().Data(), buf_128k.data(), buf_128k.size());
            AXON_EXPECT(lpub_res.Value().Commit(std::move(loan.Value())).HasValue());
        }
    }
    g_track_thread_allocs = false;
    AXON_EXPECT(g_thread_alloc_count == 0U);

    for (int w = 0; w < 200 && large_rx.load(std::memory_order_acquire) < 10U; ++w) {
        axon::osal::SleepFor(axon::osal::Milliseconds(2));
    }
    AXON_EXPECT(large_rx.load(std::memory_order_acquire) == 10U);

    // 3. >4 KiB（16 KiB）大载荷 RPC Call 在 kInline 下零堆分配（走 LoanSendBuffer + CommitSendBuffer）
    axon::comm::QosPolicy inline_qos{};
    inline_qos.dispatch_mode = axon::comm::DispatchMode::kInline;
    auto srv_res = rt.CreateRpcServer("large_rpc_zero_alloc", inline_qos);
    AXON_EXPECT(srv_res.HasValue());
    auto srv = std::move(srv_res.Value());
    AXON_EXPECT(srv.RegisterMethod("echo_len",
                                   [](axon::comm::RpcContext& ctx) {
                                       const std::uint32_t sz =
                                           static_cast<std::uint32_t>(ctx.RequestPayload().Size());
                                       (void)ctx.Reply(axon::core::ConstByteSpan(
                                           reinterpret_cast<const std::uint8_t*>(&sz), sizeof(sz)));
                                   })
                    .HasValue());
    auto cli_res = rt.CreateRpcClient(inline_qos);
    AXON_EXPECT(cli_res.HasValue());
    auto cli = std::move(cli_res.Value());

    std::array<std::uint8_t, 8U> rpc_resp{};
    g_thread_alloc_count = 0U;
    g_track_thread_allocs = true;
    for (int i = 0; i < 10; ++i) {
        auto r = cli.Call("large_rpc_zero_alloc", "echo_len",
                          axon::core::ConstByteSpan(buf_16k.data(), buf_16k.size()),
                          axon::core::ByteSpan(rpc_resp.data(), rpc_resp.size()),
                          axon::osal::Milliseconds(200));
        AXON_EXPECT(r.HasValue() && r.Value() == 4U);
    }
    g_track_thread_allocs = false;
    AXON_EXPECT(g_thread_alloc_count == 0U);

    // 4. 验证单主题 64 订阅上限：第 65 个订阅返回 kBufferTooSmall（热路径无 overflow_slots 堆分配）
    std::vector<axon::comm::Subscriber> cap_subs{};
    cap_subs.reserve(64U);
    for (int i = 0; i < 64; ++i) {
        auto s = rt.CreateSubscriber(
            "vehicle/inproc/cap_topic", [](const axon::comm::FrameView&) noexcept {}, inline_qos);
        AXON_EXPECT(s.HasValue());
        if (s.HasValue()) {
            cap_subs.push_back(std::move(s.Value()));
        }
    }
    auto s65 = rt.CreateSubscriber(
        "vehicle/inproc/cap_topic", [](const axon::comm::FrameView&) noexcept {}, inline_qos);
    AXON_EXPECT(!s65.HasValue());
    AXON_EXPECT(s65.Error().code == axon::core::StatusCode::kBufferTooSmall);

    cap_subs.clear();
    cli.Stop();
    srv.Stop();
    rt.Stop();
}

void TestNoexceptStopAndUnregisterZeroAlloc() {
    axon::comm::CommRuntime rt{};
    AXON_EXPECT(rt.Start().HasValue());

    auto srv_res = rt.CreateRpcServer("noexcept_stop_svc");
    AXON_EXPECT(srv_res.HasValue());
    auto srv = std::move(srv_res.Value());
    AXON_EXPECT(srv.RegisterMethod("m1", [](axon::comm::RpcContext&) {}).HasValue());
    AXON_EXPECT(srv.RegisterMethod("m2", [](axon::comm::RpcContext&) {}).HasValue());

    auto cli_res = rt.CreateRpcClient();
    AXON_EXPECT(cli_res.HasValue());
    auto cli = std::move(cli_res.Value());

    // 挂起 2 条未响应的异步请求，验证 RpcClient::Stop() 逐槽排空零堆分配
    std::atomic<int> cancelled_cnt{0};
    const std::uint8_t dummy = 1U;
    for (int i = 0; i < 2; ++i) {
        AXON_EXPECT(cli.AsyncCall(
                           "noexcept_stop_svc", "m1", axon::core::ConstByteSpan(&dummy, 1U),
                           axon::osal::Milliseconds(5000),
                           [&cancelled_cnt](axon::core::Result<axon::core::ConstByteSpan> r) {
                               if (!r.HasValue() &&
                                   r.Error().code == axon::core::StatusCode::kUnavailable) {
                                   cancelled_cnt.fetch_add(1, std::memory_order_relaxed);
                               }
                           })
                        .HasValue());
    }

    // 实测 UnregisterMethod + RpcClient::Stop + RpcServer::Stop + CommRuntime::Stop 全程 0 堆分配
    g_thread_alloc_count = 0U;
    g_track_thread_allocs = true;
    AXON_EXPECT(srv.UnregisterMethod("m1").HasValue());
    cli.Stop();
    srv.Stop();
    rt.Stop();
    g_track_thread_allocs = false;

    AXON_EXPECT(g_thread_alloc_count == 0U);
    AXON_EXPECT(cancelled_cnt.load(std::memory_order_acquire) == 2);
}

void TestE2EProtectionAndLifespanQos() {
    // 1. 直接验证 E2E 全状态机：kInitial -> kOk -> kRepeated -> kWrongSequence -> kError
    axon::comm::E2EConfig e2e_cfg{};
    e2e_cfg.enabled = true;
    e2e_cfg.data_id = 0x12345678U;
    e2e_cfg.max_delta_counter = 2U;

    axon::comm::E2ECheckState st{};
    std::array<std::uint8_t, 20U> wire{};
    for (std::size_t i = axon::comm::kE2EHeaderBytes; i < wire.size(); ++i) {
        wire[i] = static_cast<std::uint8_t>(i);
    }
    const axon::core::ConstByteSpan raw_user(wire.data() + axon::comm::kE2EHeaderBytes,
                                             wire.size() - axon::comm::kE2EHeaderBytes);
    axon::core::ConstByteSpan out_user{};

    // 首帧 -> kInitial
    axon::comm::EncodeE2EHeader(e2e_cfg.data_id, 10U, raw_user,
                                axon::core::ByteSpan(wire.data(), axon::comm::kE2EHeaderBytes));
    AXON_EXPECT(axon::comm::VerifyE2EPayload(
                    e2e_cfg, axon::comm::kFrameFlagE2EProtected,
                    axon::core::ConstByteSpan(wire.data(), wire.size()), st, out_user) ==
                axon::comm::E2ECheckStatus::kInitial);
    AXON_EXPECT(out_user.Size() == raw_user.Size());

    // 连续帧 (10 -> 11, delta=1 <= 2) -> kOk
    axon::comm::EncodeE2EHeader(e2e_cfg.data_id, 11U, raw_user,
                                axon::core::ByteSpan(wire.data(), axon::comm::kE2EHeaderBytes));
    AXON_EXPECT(axon::comm::VerifyE2EPayload(
                    e2e_cfg, axon::comm::kFrameFlagE2EProtected,
                    axon::core::ConstByteSpan(wire.data(), wire.size()), st, out_user) ==
                axon::comm::E2ECheckStatus::kOk);

    // 重复帧 (11 -> 11, delta=0) -> kRepeated
    AXON_EXPECT(axon::comm::VerifyE2EPayload(
                    e2e_cfg, axon::comm::kFrameFlagE2EProtected,
                    axon::core::ConstByteSpan(wire.data(), wire.size()), st, out_user) ==
                axon::comm::E2ECheckStatus::kRepeated);

    // 跳变超限 (11 -> 15, delta=4 > 2) -> kWrongSequence
    axon::comm::EncodeE2EHeader(e2e_cfg.data_id, 15U, raw_user,
                                axon::core::ByteSpan(wire.data(), axon::comm::kE2EHeaderBytes));
    AXON_EXPECT(axon::comm::VerifyE2EPayload(
                    e2e_cfg, axon::comm::kFrameFlagE2EProtected,
                    axon::core::ConstByteSpan(wire.data(), wire.size()), st, out_user) ==
                axon::comm::E2ECheckStatus::kWrongSequence);

    // 比特翻转篡改 -> kError
    wire[axon::comm::kE2EHeaderBytes] ^= 0x01U;
    AXON_EXPECT(axon::comm::VerifyE2EPayload(
                    e2e_cfg, axon::comm::kFrameFlagE2EProtected,
                    axon::core::ConstByteSpan(wire.data(), wire.size()), st, out_user) ==
                axon::comm::E2ECheckStatus::kError);

    // 2. 端到端 Publisher / TypedPublisher / Subscriber E2E 透明加解包 + DataID 错配检测
    axon::comm::CommRuntime rt{};
    AXON_EXPECT(rt.Start().HasValue());

    axon::comm::QosPolicy e2e_qos{};
    e2e_qos.dispatch_mode = axon::comm::DispatchMode::kInline;
    e2e_qos.e2e = e2e_cfg;

    std::vector<axon::comm::E2ECheckStatus> rx_statuses{};
    std::atomic<int> rx_valid_typed{0};
    auto sub_ok = rt.CreateSubscriber(
        "vehicle/e2e/brake",
        [&rx_statuses](const axon::comm::FrameView& fv) {
            rx_statuses.push_back(fv.e2e_status);
            AXON_EXPECT(fv.payload.Size() > 0U);
        },
        e2e_qos);
    AXON_EXPECT(sub_ok.HasValue());

    // DataID 不匹配的订阅端应全部收到 kError
    axon::comm::QosPolicy wrong_id_qos = e2e_qos;
    wrong_id_qos.e2e.data_id = 0xDEADBEEFU;
    int wrong_id_errors = 0;
    auto sub_bad = rt.CreateSubscriber(
        "vehicle/e2e/brake",
        [&wrong_id_errors](const axon::comm::FrameView& fv) {
            if (fv.e2e_status == axon::comm::E2ECheckStatus::kError) {
                ++wrong_id_errors;
            }
        },
        wrong_id_qos);
    AXON_EXPECT(sub_bad.HasValue());

    auto tsub = rt.CreateTypedSubscriber<FixedRpcPing>(
        "vehicle/e2e/brake",
        [&rx_valid_typed](const FixedRpcPing& p) {
            if (p.payload == p.seq * 7U) {
                rx_valid_typed.fetch_add(1, std::memory_order_relaxed);
            }
        },
        e2e_qos);
    AXON_EXPECT(tsub.HasValue());

    auto tpub = rt.CreateTypedPublisher<FixedRpcPing>("vehicle/e2e/brake", e2e_qos);
    AXON_EXPECT(tpub.HasValue());

    AXON_EXPECT(tpub.Value().Publish(FixedRpcPing{1U, 7U}).HasValue());
    AXON_EXPECT(tpub.Value().Publish(FixedRpcPing{2U, 14U}).HasValue());
    AXON_EXPECT(tpub.Value().Publish(FixedRpcPing{3U, 21U}).HasValue());

    AXON_EXPECT(rx_statuses.size() == 3U);
    AXON_EXPECT(rx_statuses[0] == axon::comm::E2ECheckStatus::kInitial);
    AXON_EXPECT(rx_statuses[1] == axon::comm::E2ECheckStatus::kOk);
    AXON_EXPECT(rx_statuses[2] == axon::comm::E2ECheckStatus::kOk);
    AXON_EXPECT(wrong_id_errors == 3);
    AXON_EXPECT(rx_valid_typed.load(std::memory_order_acquire) == 3);

    // 3. 验证 lifespan_ms 真实消费：EventLoop 被慢任务短暂堵住后，超期帧自动丢弃
    axon::comm::QosPolicy slow_qos{};
    slow_qos.dispatch_mode = axon::comm::DispatchMode::kEventLoop;
    auto blocker_sub = rt.CreateSubscriber(
        "vehicle/qos/blocker",
        [](const axon::comm::FrameView&) { axon::osal::SleepFor(axon::osal::Milliseconds(45)); },
        slow_qos);
    AXON_EXPECT(blocker_sub.HasValue());

    axon::comm::QosPolicy life_qos{};
    life_qos.dispatch_mode = axon::comm::DispatchMode::kEventLoop;
    life_qos.lifespan_ms = 15U;
    std::atomic<int> life_rx{0};
    auto life_sub = rt.CreateSubscriber(
        "vehicle/qos/lifespan",
        [&life_rx](const axon::comm::FrameView&) {
            life_rx.fetch_add(1, std::memory_order_relaxed);
        },
        life_qos);
    AXON_EXPECT(life_sub.HasValue());

    auto blocker_pub = rt.CreatePublisher("vehicle/qos/blocker");
    auto life_pub = rt.CreatePublisher("vehicle/qos/lifespan");
    AXON_EXPECT(blocker_pub.HasValue() && life_pub.HasValue());

    const std::uint8_t byte = 0x11U;
    AXON_EXPECT(blocker_pub.Value().Publish(axon::core::ConstByteSpan(&byte, 1U)).HasValue());
    // 紧随慢任务发出 1 帧，等到 EventLoop 轮到它时已经超过 15ms 有效期，应被自动丢弃
    AXON_EXPECT(life_pub.Value().Publish(axon::core::ConstByteSpan(&byte, 1U)).HasValue());
    axon::osal::SleepFor(axon::osal::Milliseconds(70));
    AXON_EXPECT(life_rx.load(std::memory_order_acquire) == 0);

    // 恢复畅通后再发 1 帧，未超期应正常送达
    AXON_EXPECT(life_pub.Value().Publish(axon::core::ConstByteSpan(&byte, 1U)).HasValue());
    for (int w = 0; w < 100 && life_rx.load(std::memory_order_acquire) < 1; ++w) {
        axon::osal::SleepFor(axon::osal::Milliseconds(2));
    }
    AXON_EXPECT(life_rx.load(std::memory_order_acquire) == 1);

    rt.Stop();
}

void TestWarningsMultiRuntimeClientIdAndMonitorDrain() {
    // 1. Iceoryx 工厂与注册表行为校验（含空主题 LoanSendBuffer 拒绝验证）
    {
        axon::comm::TransportCreateContext ctx{};
        auto tr_res = axon::comm::CreateInProcTransport(ctx);
        AXON_EXPECT(tr_res.HasValue() && tr_res.Value()->Start().HasValue());
        auto bad_loan = tr_res.Value()->LoanSendBuffer("", 32U);
        AXON_EXPECT(!bad_loan.HasValue());
        AXON_EXPECT(bad_loan.Error().code == axon::core::StatusCode::kInvalidArgument);
        tr_res.Value()->Stop();

#if !defined(AXON_WITH_ICEORYX)
        AXON_EXPECT(!axon::comm::TransportRegistry::IsRegistered(
            axon::comm::TransportKind::kIceoryx));
        auto iox_res = axon::comm::CreateIceoryxTransport(ctx);
        AXON_EXPECT(!iox_res.HasValue());
        AXON_EXPECT(iox_res.Error().code == axon::core::StatusCode::kUnavailable);
#endif
        // 跨平台配置合法性校验（无论是否启用 AXON_WITH_ICEORYX 均编译并执行）
        {
            axon::comm::TransportCreateContext iox_ctx{};
            axon::comm::IceoryxTransportConfig bad_cfg{};
            bad_cfg.rx_lease_pool_capacity = 0U;
            iox_ctx.iceoryx_config = &bad_cfg;
            auto r1 = axon::comm::CreateIceoryxTransport(iox_ctx);
            AXON_EXPECT(!r1.HasValue() &&
                        r1.Error().code == axon::core::StatusCode::kInvalidArgument);

            bad_cfg = axon::comm::IceoryxTransportConfig{};
            bad_cfg.max_batch_per_channel = 0U;
            auto r2 = axon::comm::CreateIceoryxTransport(iox_ctx);
            AXON_EXPECT(!r2.HasValue() &&
                        r2.Error().code == axon::core::StatusCode::kInvalidArgument);

            bad_cfg = axon::comm::IceoryxTransportConfig{};
            bad_cfg.pool_overflow_policy = axon::comm::PoolOverflowPolicy::kBlockWithTimeout;
            bad_cfg.pool_overflow_timeout_ms = 0U;
            auto r3 = axon::comm::CreateIceoryxTransport(iox_ctx);
            AXON_EXPECT(!r3.HasValue() &&
                        r3.Error().code == axon::core::StatusCode::kInvalidArgument);

            bad_cfg = axon::comm::IceoryxTransportConfig{};
            bad_cfg.pool_overflow_policy = axon::comm::PoolOverflowPolicy::kBlockWithTimeout;
            bad_cfg.pool_overflow_timeout_ms = 5000U;
            auto r3b = axon::comm::CreateIceoryxTransport(iox_ctx);
            AXON_EXPECT(!r3b.HasValue() &&
                        r3b.Error().code == axon::core::StatusCode::kInvalidArgument);

            bad_cfg = axon::comm::IceoryxTransportConfig{};
            bad_cfg.roudi_health_check_interval_ms = 1U;
            auto r3c = axon::comm::CreateIceoryxTransport(iox_ctx);
            AXON_EXPECT(!r3c.HasValue() &&
                        r3c.Error().code == axon::core::StatusCode::kInvalidArgument);

            bad_cfg = axon::comm::IceoryxTransportConfig{};
            axon::comm::IceoryxTopicConfig ov{};
            ov.topic = "dup/topic";
            ov.prewarm_publisher = true;
            bad_cfg.topic_overrides.push_back(ov);
            bad_cfg.topic_overrides.push_back(ov);
            auto r4 = axon::comm::CreateIceoryxTransport(iox_ctx);
            AXON_EXPECT(!r4.HasValue() &&
                        r4.Error().code == axon::core::StatusCode::kInvalidArgument);

            bad_cfg = axon::comm::IceoryxTransportConfig{};
            bad_cfg.max_cached_publishers = 1U;
            axon::comm::IceoryxTopicConfig ov1{};
            ov1.topic = "prewarm/a";
            ov1.prewarm_publisher = true;
            axon::comm::IceoryxTopicConfig ov2{};
            ov2.topic = "prewarm/b";
            ov2.prewarm_publisher = true;
            bad_cfg.topic_overrides.push_back(ov1);
            bad_cfg.topic_overrides.push_back(ov2);
            auto r5 = axon::comm::CreateIceoryxTransport(iox_ctx);
            AXON_EXPECT(!r5.HasValue() &&
                        r5.Error().code == axon::core::StatusCode::kInvalidArgument);

            bad_cfg = axon::comm::IceoryxTransportConfig{};
            axon::comm::IceoryxTopicConfig ov_zero_q{};
            ov_zero_q.topic = "zero/q";
            ov_zero_q.override_subscriber_queue_capacity = true;
            ov_zero_q.subscriber_queue_capacity = 0U;
            bad_cfg.topic_overrides.push_back(ov_zero_q);
            auto r6 = axon::comm::CreateIceoryxTransport(iox_ctx);
            AXON_EXPECT(!r6.HasValue() &&
                        r6.Error().code == axon::core::StatusCode::kInvalidArgument);

            bad_cfg = axon::comm::IceoryxTransportConfig{};
            axon::comm::IceoryxTopicConfig ov_bad_hist{};
            ov_bad_hist.topic = "bad/hist";
            ov_bad_hist.override_subscriber_queue_capacity = true;
            ov_bad_hist.subscriber_queue_capacity = 4U;
            ov_bad_hist.override_history_request = true;
            ov_bad_hist.history_request = 8U;
            bad_cfg.topic_overrides.push_back(ov_bad_hist);
            auto r7 = axon::comm::CreateIceoryxTransport(iox_ctx);
            AXON_EXPECT(!r7.HasValue() &&
                        r7.Error().code == axon::core::StatusCode::kInvalidArgument);
        }

        // InProcTransport 配置化 Slab（含自定义大帧档位）、跨档位背压唤醒、停机免污染与细分指标
        {
            axon::comm::InProcTransportConfig bad_ip{};
            bad_ip.dispatch_pool_capacity = 0U;
            axon::comm::TransportCreateContext ip_ctx{};
            ip_ctx.inproc_config = &bad_ip;
            auto bad_ip_res = axon::comm::CreateInProcTransport(ip_ctx);
            AXON_EXPECT(!bad_ip_res.HasValue() &&
                        bad_ip_res.Error().code == axon::core::StatusCode::kInvalidArgument);

            // 非法 Slab 非递增档位、订阅上限超 64、超时超上限拦截
            bad_ip = axon::comm::InProcTransportConfig{};
            bad_ip.slab_tiers = {{4096U, 2U}, {256U, 2U}};
            AXON_EXPECT(!axon::comm::CreateInProcTransport(ip_ctx).HasValue());

            bad_ip = axon::comm::InProcTransportConfig{};
            bad_ip.max_subscribers_per_topic = 65U;
            AXON_EXPECT(!axon::comm::CreateInProcTransport(ip_ctx).HasValue());

            bad_ip = axon::comm::InProcTransportConfig{};
            bad_ip.pool_overflow_policy = axon::comm::PoolOverflowPolicy::kBlockWithTimeout;
            bad_ip.pool_overflow_timeout_ms = 2000U;
            AXON_EXPECT(!axon::comm::CreateInProcTransport(ip_ctx).HasValue());

            axon::comm::InProcTransportConfig custom_ip{};
            custom_ip.slab_tiers = {{256U, 2U}, {2U * 1024U * 1024U, 1U}};
            custom_ip.dispatch_pool_capacity = 4U;
            custom_ip.pool_overflow_policy = axon::comm::PoolOverflowPolicy::kBlockWithTimeout;
            custom_ip.pool_overflow_timeout_ms = 5U;
            ip_ctx.inproc_config = &custom_ip;
            auto ip_res = axon::comm::CreateInProcTransport(ip_ctx);
            AXON_EXPECT(ip_res.HasValue());
            auto ip_tr = std::move(ip_res.Value());
            AXON_EXPECT(ip_tr->Start().HasValue());

            // 支持按配置扩展 2 MiB 大帧档位
            auto big_loan = ip_tr->LoanSendBuffer("inproc/big", 2U * 1024U * 1024U);
            AXON_EXPECT(big_loan.HasValue());
            // 耗尽大帧档位，触发背压等待与 loan_failures 细分计数
            auto second_big = ip_tr->LoanSendBuffer("inproc/big", 2U * 1024U * 1024U);
            AXON_EXPECT(!second_big.HasValue() &&
                        second_big.Error().code == axon::core::StatusCode::kBufferTooSmall);
            const auto ip_m = ip_tr->SnapshotMetrics();
            AXON_EXPECT(ip_m.lease_pool_capacity == 3U);
            AXON_EXPECT(ip_m.lease_pool_in_use == 1U);
            AXON_EXPECT(ip_m.lease_pool_high_watermark >= 1U);
            AXON_EXPECT(ip_m.dispatch_pool_capacity == 4U);
            AXON_EXPECT(ip_m.loan_failures == 1U);
            AXON_EXPECT(ip_m.flow_control_triggered >= 1U);
            AXON_EXPECT(ip_m.dropped_frames == ip_m.loan_failures +
                                                   ip_m.lease_pool_exhausted +
                                                   ip_m.dispatch_pool_exhausted +
                                                   ip_m.executor_rejected +
                                                   ip_m.header_decode_errors);
            big_loan.Value().Abort();
            ip_tr->Stop();

            // P1-1 回归：多档 Slab 阻塞等待 tier0，释放 tier1 应立刻跨档位唤醒借用成功
            axon::comm::InProcTransportConfig xtier_cfg{};
            xtier_cfg.slab_tiers = {{256U, 1U}, {4096U, 1U}};
            xtier_cfg.pool_overflow_policy = axon::comm::PoolOverflowPolicy::kBlockWithTimeout;
            xtier_cfg.pool_overflow_timeout_ms = 500U;
            ip_ctx.inproc_config = &xtier_cfg;
            auto xtr_res = axon::comm::CreateInProcTransport(ip_ctx);
            AXON_EXPECT(xtr_res.HasValue());
            auto xtr = std::move(xtr_res.Value());
            AXON_EXPECT(xtr->Start().HasValue());
            auto hold_t0 = xtr->LoanSendBuffer("inproc/xt", 128U);
            auto hold_t1 = xtr->LoanSendBuffer("inproc/xt", 1024U);
            AXON_EXPECT(hold_t0.HasValue() && hold_t1.HasValue());
            std::thread releaser([&]() {
                axon::osal::SleepFor(axon::osal::Milliseconds(15));
                hold_t1.Value().Abort();
            });
            auto borrowed_from_t1 = xtr->LoanSendBuffer("inproc/xt", 128U);
            releaser.join();
            AXON_EXPECT(borrowed_from_t1.HasValue());
            borrowed_from_t1.Value().Abort();
            hold_t0.Value().Abort();

            // P2-3 回归：LoanSendBuffer 阻塞等待中被 RequestStopAsync() 唤醒返回 kUnavailable
            auto stop_t0 = xtr->LoanSendBuffer("inproc/stop", 128U);
            auto stop_t1 = xtr->LoanSendBuffer("inproc/stop", 1024U);
            AXON_EXPECT(stop_t0.HasValue() && stop_t1.HasValue());
            const auto before_stop_m = xtr->SnapshotMetrics();
            std::thread stopper([&]() {
                axon::osal::SleepFor(axon::osal::Milliseconds(15));
                xtr->RequestStopAsync();
            });
            auto woken_res = xtr->LoanSendBuffer("inproc/stop", 128U);
            stopper.join();
            AXON_EXPECT(!woken_res.HasValue() &&
                        woken_res.Error().code == axon::core::StatusCode::kUnavailable);
            const auto after_stop_m = xtr->SnapshotMetrics();
            AXON_EXPECT(after_stop_m.loan_failures == before_stop_m.loan_failures);
            AXON_EXPECT(after_stop_m.flow_control_triggered ==
                        before_stop_m.flow_control_triggered);
            stop_t0.Value().Abort();
            stop_t1.Value().Abort();
            xtr->Stop();

            // P3 回归：Publish() 阻塞等待中被 RequestStopAsync() 唤醒返回 kUnavailable 且不计 tx_frames
            axon::io::EventLoop pub_loop{};
            AXON_EXPECT(pub_loop.Start().HasValue());
            axon::comm::TransportCreateContext pub_ctx{};
            pub_ctx.inproc_config = &xtier_cfg;
            pub_ctx.loop = &pub_loop;
            auto pub_tr_res = axon::comm::CreateInProcTransport(pub_ctx);
            AXON_EXPECT(pub_tr_res.HasValue());
            auto pub_tr = std::move(pub_tr_res.Value());
            AXON_EXPECT(pub_tr->Start().HasValue());
            AXON_EXPECT(pub_tr->Subscribe(
                                  "inproc/pub_stop", [](const axon::comm::FrameView&) noexcept {},
                                  axon::comm::DispatchMode::kEventLoop)
                            .HasValue());
            auto pt0 = pub_tr->LoanSendBuffer("inproc/pub_stop", 128U);
            auto pt1 = pub_tr->LoanSendBuffer("inproc/pub_stop", 1024U);
            AXON_EXPECT(pt0.HasValue() && pt1.HasValue());
            const auto before_pub_m = pub_tr->SnapshotMetrics();
            std::thread pub_stopper([&]() {
                axon::osal::SleepFor(axon::osal::Milliseconds(15));
                pub_tr->RequestStopAsync();
            });
            const std::array<std::uint8_t, 8U> pdata{1U, 2U, 3U, 4U, 5U, 6U, 7U, 8U};
            axon::comm::FrameHeader phdr{};
            auto pub_woken = pub_tr->Publish(
                "inproc/pub_stop", phdr, axon::core::ConstByteSpan(pdata.data(), pdata.size()));
            pub_stopper.join();
            AXON_EXPECT(!pub_woken.HasValue() &&
                        pub_woken.Error().code == axon::core::StatusCode::kUnavailable);
            const auto after_pub_m = pub_tr->SnapshotMetrics();
            AXON_EXPECT(after_pub_m.tx_frames == before_pub_m.tx_frames);
            AXON_EXPECT(after_pub_m.loan_failures == before_pub_m.loan_failures);
            AXON_EXPECT(after_pub_m.flow_control_triggered ==
                        before_pub_m.flow_control_triggered);
            pt0.Value().Abort();
            pt1.Value().Abort();
            pub_tr->Stop();
            pub_loop.Stop();
        }
    }

    // 2. Warning 2 & 3: CommMonitor::Stop() 排空在途回调（闭嘴原则）且长于 CommRuntime 生命周期无 UAF
    {
        axon::comm::CommMonitor dangling_mon{};
        {
            axon::comm::CommRuntime rt{};
            AXON_EXPECT(rt.Start().HasValue());
            auto mon_res = rt.CreateMonitor();
            AXON_EXPECT(mon_res.HasValue());
            auto mon = std::move(mon_res.Value());

            std::atomic<bool> in_cb{false};
            std::atomic<bool> cb_done{false};
            std::atomic<int> cb_after_stop{0};
            std::atomic<bool> stop_returned{false};

            AXON_EXPECT(
                mon.Start(axon::osal::Milliseconds(5),
                          [&in_cb, &cb_done, &cb_after_stop,
                           &stop_returned](const axon::comm::CommMetrics&) noexcept {
                              if (stop_returned.load(std::memory_order_acquire)) {
                                  cb_after_stop.fetch_add(1, std::memory_order_relaxed);
                              }
                              if (!in_cb.exchange(true, std::memory_order_acq_rel)) {
                                  axon::osal::SleepFor(axon::osal::Milliseconds(30));
                                  cb_done.store(true, std::memory_order_release);
                              }
                          })
                    .HasValue());

            for (int w = 0; w < 200 && !in_cb.load(std::memory_order_acquire); ++w) {
                axon::osal::SleepFor(axon::osal::Milliseconds(2));
            }
            AXON_EXPECT(in_cb.load(std::memory_order_acquire));

            // Stop() 必须等待正在执行的 30ms 回调完成后才返回
            mon.Stop();
            stop_returned.store(true, std::memory_order_release);
            AXON_EXPECT(cb_done.load(std::memory_order_acquire));

            axon::osal::SleepFor(axon::osal::Milliseconds(15));
            AXON_EXPECT(cb_after_stop.load(std::memory_order_acquire) == 0);

            // 把 monitor 移到外层，让 CommRuntime 先析构
            dangling_mon = std::move(mon);
            rt.Stop();
        }
        // CommRuntime 已析构，此时操作或析构 dangling_mon 绝不 UAF
        dangling_mon.Stop();
    }
}

void TestRuntimeStopFromAllCallbackThreadsAndWarnings() {
    // 1. B1 场景 A: 在 kEventLoop 订阅回调内直接调用 rt.Stop()，绝不 UAF / terminate
    {
        axon::comm::CommRuntime rt{};
        AXON_EXPECT(rt.Start().HasValue());
        std::atomic<bool> ran{false};
        axon::comm::QosPolicy qos{};
        qos.dispatch_mode = axon::comm::DispatchMode::kEventLoop;
        auto sub = rt.CreateSubscriber(
            "vehicle/stop_from_loop",
            [&rt, &ran](const axon::comm::FrameView&) noexcept {
                rt.Stop();
                ran.store(true, std::memory_order_release);
            },
            qos);
        auto pub = rt.CreatePublisher("vehicle/stop_from_loop");
        AXON_EXPECT(sub.HasValue() && pub.HasValue());
        const std::uint8_t b = 1U;
        AXON_EXPECT(pub.Value().Publish(axon::core::ConstByteSpan(&b, 1U)).HasValue());
        for (int w = 0; w < 200 && !ran.load(std::memory_order_acquire); ++w) {
            axon::osal::SleepFor(axon::osal::Milliseconds(2));
        }
        AXON_EXPECT(ran.load(std::memory_order_acquire));
        AXON_EXPECT(!rt.IsRunning());
        // 作用域结束时由主线程 ~CommRuntime() -> Stop() 完成最终 Join 清理
    }

    // 2. B1 场景 B: 在 kThreadPool 订阅回调内直接调用 rt.Stop()，绝不自汇合 / terminate
    {
        axon::comm::CommConfig cfg{};
        cfg.io.worker_threads = 2U;
        axon::comm::CommRuntime rt{};
        AXON_EXPECT(rt.Start(cfg).HasValue());
        std::atomic<bool> ran{false};
        axon::comm::QosPolicy qos{};
        qos.dispatch_mode = axon::comm::DispatchMode::kThreadPool;
        auto sub = rt.CreateSubscriber(
            "vehicle/stop_from_pool",
            [&rt, &ran](const axon::comm::FrameView&) noexcept {
                rt.Stop();
                ran.store(true, std::memory_order_release);
            },
            qos);
        auto pub = rt.CreatePublisher("vehicle/stop_from_pool");
        AXON_EXPECT(sub.HasValue() && pub.HasValue());
        const std::uint8_t b = 2U;
        AXON_EXPECT(pub.Value().Publish(axon::core::ConstByteSpan(&b, 1U)).HasValue());
        for (int w = 0; w < 200 && !ran.load(std::memory_order_acquire); ++w) {
            axon::osal::SleepFor(axon::osal::Milliseconds(2));
        }
        AXON_EXPECT(ran.load(std::memory_order_acquire));
        AXON_EXPECT(!rt.IsRunning());
    }

    // 4. W4 & W6: E2E + kThreadPool 自动强制保序（0 kWrongSequence）且 header.payload_size 一致
    {
        axon::comm::CommConfig cfg{};
        cfg.io.worker_threads = 2U;
        axon::comm::CommRuntime rt{};
        AXON_EXPECT(rt.Start(cfg).HasValue());

        axon::comm::QosPolicy e2e_qos{};
        e2e_qos.dispatch_mode = axon::comm::DispatchMode::kThreadPool;
        e2e_qos.e2e.enabled = true;
        e2e_qos.e2e.data_id = 0x55AAU;
        e2e_qos.e2e.max_delta_counter = 1U;

        std::atomic<int> rx_cnt{0};
        std::atomic<int> wrong_seq_cnt{0};
        std::atomic<int> size_mismatch_cnt{0};
        auto sub = rt.CreateSubscriber(
            "vehicle/e2e/ordered",
            [&rx_cnt, &wrong_seq_cnt,
             &size_mismatch_cnt](const axon::comm::FrameView& fv) noexcept {
                if (fv.e2e_status == axon::comm::E2ECheckStatus::kWrongSequence ||
                    fv.e2e_status == axon::comm::E2ECheckStatus::kError) {
                    wrong_seq_cnt.fetch_add(1, std::memory_order_relaxed);
                }
                if (fv.header.payload_size != fv.payload.Size()) {
                    size_mismatch_cnt.fetch_add(1, std::memory_order_relaxed);
                }
                rx_cnt.fetch_add(1, std::memory_order_relaxed);
            },
            e2e_qos);
        auto pub = rt.CreatePublisher("vehicle/e2e/ordered", e2e_qos);
        AXON_EXPECT(sub.HasValue() && pub.HasValue());

        std::array<std::uint8_t, 8U> data{1U, 2U, 3U, 4U, 5U, 6U, 7U, 8U};
        for (int i = 0; i < 40; ++i) {
            AXON_EXPECT(pub.Value()
                            .Publish(axon::core::ConstByteSpan(data.data(), data.size()))
                            .HasValue());
        }
        for (int w = 0; w < 200 && rx_cnt.load(std::memory_order_acquire) < 40; ++w) {
            axon::osal::SleepFor(axon::osal::Milliseconds(2));
        }
        AXON_EXPECT(rx_cnt.load(std::memory_order_acquire) == 40);
        AXON_EXPECT(wrong_seq_cnt.load(std::memory_order_acquire) == 0);
        AXON_EXPECT(size_mismatch_cnt.load(std::memory_order_acquire) == 0);

        // 5. W3: InProc > kInProcMaxPayloadBytes (1 MiB) 返回一致的 kInvalidArgument
        auto over_loan = pub.Value().Loan(axon::comm::kInProcMaxPayloadBytes + 1U);
        AXON_EXPECT(!over_loan.HasValue());
        AXON_EXPECT(over_loan.Error().code == axon::core::StatusCode::kInvalidArgument);

        // 6. W7: RpcClient::Stop() 同步等待在途 OnTimeout 回调彻底完成（闭嘴原则）
        auto cli_res = rt.CreateRpcClient();
        AXON_EXPECT(cli_res.HasValue());
        auto cli = std::move(cli_res.Value());
        std::atomic<bool> timeout_entered{false};
        std::atomic<bool> timeout_done{false};
        const std::uint8_t req_b = 0x01U;
        AXON_EXPECT(cli.AsyncCall(
                           "no_such_svc", "no_such_method", axon::core::ConstByteSpan(&req_b, 1U),
                           axon::osal::Milliseconds(15),
                           [&timeout_entered,
                            &timeout_done](axon::core::Result<axon::core::ConstByteSpan>) noexcept {
                               timeout_entered.store(true, std::memory_order_release);
                               axon::osal::SleepFor(axon::osal::Milliseconds(30));
                               timeout_done.store(true, std::memory_order_release);
                           })
                        .HasValue());
        for (int w = 0; w < 200 && !timeout_entered.load(std::memory_order_acquire); ++w) {
            axon::osal::SleepFor(axon::osal::Milliseconds(2));
        }
        AXON_EXPECT(timeout_entered.load(std::memory_order_acquire));
        cli.Stop();
        AXON_EXPECT(timeout_done.load(std::memory_order_acquire));

        rt.Stop();
    }

    // 7. 回归 P0-1 / P0-2：kThreadPool 有多条在队任务时在 worker 回调内触发 rt.Stop()，
    //    排空不得丢弃队列任务导致 pending_tasks 永久死锁，且后续 rt.Start() 重启正常。
    {
        axon::comm::CommConfig cfg{};
        cfg.io.worker_threads = 1U;
        axon::comm::CommRuntime rt{};
        AXON_EXPECT(rt.Start(cfg).HasValue());

        std::atomic<int> cb_cnt{0};
        axon::comm::QosPolicy qos{};
        qos.dispatch_mode = axon::comm::DispatchMode::kThreadPool;
        auto sub = rt.CreateSubscriber(
            "vehicle/pool_drain_self_stop",
            [&rt, &cb_cnt](const axon::comm::FrameView&) noexcept {
                if (cb_cnt.fetch_add(1, std::memory_order_acq_rel) == 0) {
                    axon::osal::SleepFor(axon::osal::Milliseconds(10));
                    rt.Stop();
                }
            },
            qos);
        auto pub = rt.CreatePublisher("vehicle/pool_drain_self_stop");
        AXON_EXPECT(sub.HasValue() && pub.HasValue());
        const std::uint8_t b = 7U;
        for (int i = 0; i < 12; ++i) {
            (void)pub.Value().Publish(axon::core::ConstByteSpan(&b, 1U));
        }
        for (int w = 0; w < 200 && cb_cnt.load(std::memory_order_acquire) == 0; ++w) {
            axon::osal::SleepFor(axon::osal::Milliseconds(2));
        }
        AXON_EXPECT(cb_cnt.load(std::memory_order_acquire) >= 1);
        // 外部完整 Stop() + 重启必须顺利完成且绝不死锁
        rt.Stop();
        AXON_EXPECT(rt.Start(cfg).HasValue());
        rt.Stop();
    }

    // 8. 回归 P1-6：外部线程执行 rt.Stop() 排空期间，受管回调线程并发重入 rt.Stop() 绝不死锁
    {
        axon::comm::CommRuntime rt{};
        AXON_EXPECT(rt.Start().HasValue());

        std::atomic<bool> in_cb{false};
        std::atomic<bool> external_stop_started{false};
        std::atomic<bool> cb_stop_returned{false};
        axon::comm::QosPolicy qos{};
        qos.dispatch_mode = axon::comm::DispatchMode::kEventLoop;
        auto sub = rt.CreateSubscriber(
            "vehicle/concurrent_ext_and_cb_stop",
            [&rt, &in_cb, &external_stop_started,
             &cb_stop_returned](const axon::comm::FrameView&) noexcept {
                in_cb.store(true, std::memory_order_release);
                for (int w = 0; w < 200 && !external_stop_started.load(std::memory_order_acquire);
                     ++w) {
                    axon::osal::SleepFor(axon::osal::Milliseconds(1));
                }
                axon::osal::SleepFor(axon::osal::Milliseconds(10));
                rt.Stop();
                cb_stop_returned.store(true, std::memory_order_release);
            },
            qos);
        auto pub = rt.CreatePublisher("vehicle/concurrent_ext_and_cb_stop");
        AXON_EXPECT(sub.HasValue() && pub.HasValue());
        const std::uint8_t b = 9U;
        AXON_EXPECT(pub.Value().Publish(axon::core::ConstByteSpan(&b, 1U)).HasValue());
        for (int w = 0; w < 200 && !in_cb.load(std::memory_order_acquire); ++w) {
            axon::osal::SleepFor(axon::osal::Milliseconds(2));
        }
        AXON_EXPECT(in_cb.load(std::memory_order_acquire));
        external_stop_started.store(true, std::memory_order_release);
        rt.Stop();
        AXON_EXPECT(cb_stop_returned.load(std::memory_order_acquire));
    }

    // 9. 回归 P1-2 & P0-2：TransportStateCallback(kStopped) 内重入 rt.Stop()/rt.Start() 绝不自死锁；
    //    并发外部调用 EventLoop::Stop() / ThreadPool::Stop() 绝不并发 Join/terminate。
    {
        axon::comm::CommRuntime rt{};
        AXON_EXPECT(rt.Start().HasValue());
        std::atomic<bool> listener_reentered{false};
        std::atomic<bool> start_rejected{false};
        AXON_EXPECT(rt.SetTransportStateListener(
                          "",
                          [&rt, &listener_reentered, &start_rejected](axon::comm::EndpointState s) {
                              if (s == axon::comm::EndpointState::kStopped) {
                                  rt.Stop();
                                  auto sr = rt.Start();
                                  start_rejected.store(!sr.HasValue(), std::memory_order_release);
                                  listener_reentered.store(true, std::memory_order_release);
                              }
                          })
                        .HasValue());
        rt.Stop();
        AXON_EXPECT(listener_reentered.load(std::memory_order_acquire));
        AXON_EXPECT(start_rejected.load(std::memory_order_acquire));

        // 并发外部 EventLoop::Stop() & ThreadPool::Stop() 压测
        axon::io::EventLoop loop{};
        AXON_EXPECT(loop.Start("ut_conc_loop").HasValue());
        axon::io::ThreadPool pool{};
        axon::io::ThreadPoolConfig pcfg{};
        pcfg.worker_count = 2U;
        pcfg.max_queue_size = 32U;
        AXON_EXPECT(pool.Start(pcfg).HasValue());

        axon::osal::Thread stopper_a{};
        axon::osal::Thread stopper_b{};
        AXON_EXPECT(stopper_a
                        .Start(axon::osal::ThreadConfig{"ut_stop_a", 0},
                               [&loop, &pool]() noexcept {
                                   loop.Stop();
                                   pool.Stop(true);
                               })
                        .HasValue());
        AXON_EXPECT(stopper_b
                        .Start(axon::osal::ThreadConfig{"ut_stop_b", 0},
                               [&loop, &pool]() noexcept {
                                   loop.Stop();
                                   pool.Stop(true);
                               })
                        .HasValue());
        stopper_a.Join();
        stopper_b.Join();
        AXON_EXPECT(!loop.IsRunning());
        AXON_EXPECT(!pool.IsRunning());
    }

    // 10. 回归边界 Warning 3：RpcClient 在自身回调线程 A 调用 Stop() 时，扣除自身计数并等待另一线程 B 的并发回调完成
    {
        axon::comm::CommConfig cfg{};
        cfg.io.worker_threads = 2U;
        axon::comm::CommRuntime rt{};
        AXON_EXPECT(rt.Start(cfg).HasValue());

        axon::comm::QosPolicy tp_qos{};
        tp_qos.dispatch_mode = axon::comm::DispatchMode::kThreadPool;
        auto srv_res = rt.CreateRpcServer("concurrent_rpc_cb_stop_svc", tp_qos);
        auto cli_res = rt.CreateRpcClient(tp_qos);
        AXON_EXPECT(srv_res.HasValue() && cli_res.HasValue());
        auto srv = std::move(srv_res.Value());
        auto cli = std::move(cli_res.Value());

        AXON_EXPECT(srv.RegisterMethod("echo", [](axon::comm::RpcContext& ctx) {
                           (void)ctx.Reply(ctx.RequestPayload());
                       })
                        .HasValue());

        std::atomic<bool> slow_cb_entered{false};
        std::atomic<bool> slow_cb_done{false};
        std::atomic<bool> stop_waited_for_other_cb{false};
        const std::uint8_t p1 = 1U;
        const std::uint8_t p2 = 2U;

        AXON_EXPECT(cli.AsyncCall(
                           "concurrent_rpc_cb_stop_svc", "echo", axon::core::ConstByteSpan(&p1, 1U),
                           axon::osal::Milliseconds(500),
                           [&slow_cb_entered,
                            &slow_cb_done](axon::core::Result<axon::core::ConstByteSpan>) noexcept {
                               slow_cb_entered.store(true, std::memory_order_release);
                               axon::osal::SleepFor(axon::osal::Milliseconds(35));
                               slow_cb_done.store(true, std::memory_order_release);
                           })
                        .HasValue());
        for (int w = 0; w < 200 && !slow_cb_entered.load(std::memory_order_acquire); ++w) {
            axon::osal::SleepFor(axon::osal::Milliseconds(2));
        }
        AXON_EXPECT(slow_cb_entered.load(std::memory_order_acquire));

        AXON_EXPECT(cli.AsyncCall(
                           "concurrent_rpc_cb_stop_svc", "echo", axon::core::ConstByteSpan(&p2, 1U),
                           axon::osal::Milliseconds(500),
                           [&cli, &slow_cb_done, &stop_waited_for_other_cb](
                               axon::core::Result<axon::core::ConstByteSpan>) noexcept {
                               cli.Stop();
                               stop_waited_for_other_cb.store(
                                   slow_cb_done.load(std::memory_order_acquire),
                                   std::memory_order_release);
                           })
                        .HasValue());

        for (int w = 0; w < 200 && !slow_cb_done.load(std::memory_order_acquire); ++w) {
            axon::osal::SleepFor(axon::osal::Milliseconds(2));
        }
        cli.Stop();
        AXON_EXPECT(stop_waited_for_other_cb.load(std::memory_order_acquire));
        srv.Stop();
        rt.Stop();
    }
}

void TestSoaPrerequisites() {
    // RpcContext::PeerClientId()、CommRuntime::EventLoop() 与 IsOnManagedThread() 全路径验证
    {
        axon::comm::CommConfig cfg{};
        cfg.io.worker_threads = 2U;

        axon::comm::CommRuntime rt{};
        AXON_EXPECT(rt.EventLoop().expired());
        AXON_EXPECT(!rt.IsOnManagedThread());

        AXON_EXPECT(rt.Start(cfg).HasValue());
        AXON_EXPECT(!rt.IsOnManagedThread());

        // EventLoop() 返回有效弱引用且可调度定时器任务
        auto weak_loop = rt.EventLoop();
        auto loop = weak_loop.lock();
        AXON_EXPECT(loop != nullptr);
        std::atomic<bool> loop_task_managed{false};
        std::atomic<bool> loop_task_ran{false};
        AXON_EXPECT(loop->Post([&rt, &loop_task_managed, &loop_task_ran]() noexcept {
                            loop_task_managed.store(rt.IsOnManagedThread(),
                                                    std::memory_order_release);
                            loop_task_ran.store(true, std::memory_order_release);
                        })
                        .HasValue());
        for (int w = 0; w < 200 && !loop_task_ran.load(std::memory_order_acquire); ++w) {
            axon::osal::SleepFor(axon::osal::Milliseconds(2));
        }
        AXON_EXPECT(loop_task_ran.load(std::memory_order_acquire));
        AXON_EXPECT(loop_task_managed.load(std::memory_order_acquire));
        loop.reset();

        // ThreadPool 回调线程被 IsOnManagedThread() 识别
        std::atomic<bool> pool_managed{false};
        std::atomic<bool> pool_ran{false};
        axon::comm::QosPolicy tp_qos{};
        tp_qos.dispatch_mode = axon::comm::DispatchMode::kThreadPool;
        auto sub_tp = rt.CreateSubscriber(
            "ut/managed/pool",
            [&rt, &pool_managed, &pool_ran](const axon::comm::FrameView&) noexcept {
                pool_managed.store(rt.IsOnManagedThread(), std::memory_order_release);
                pool_ran.store(true, std::memory_order_release);
            },
            tp_qos);

        auto pub_tp = rt.CreatePublisher("ut/managed/pool");
        AXON_EXPECT(sub_tp.HasValue() && pub_tp.HasValue());

        const std::uint8_t dummy = 0x5AU;
        AXON_EXPECT(pub_tp.Value().Publish(axon::core::ConstByteSpan(&dummy, 1U)).HasValue());
        for (int w = 0; w < 200 && !pool_ran.load(std::memory_order_acquire); ++w) {
            axon::osal::SleepFor(axon::osal::Milliseconds(2));
        }
        AXON_EXPECT(pool_ran.load(std::memory_order_acquire) &&
                    pool_managed.load(std::memory_order_acquire));

        // RpcContext::PeerClientId() 稳定性与跨客户端唯一性验证
        auto srv_res = rt.CreateRpcServer("peer_id_svc", tp_qos);
        auto cli1_res = rt.CreateRpcClient();
        auto cli2_res = rt.CreateRpcClient();
        AXON_EXPECT(srv_res.HasValue() && cli1_res.HasValue() && cli2_res.HasValue());
        auto srv = std::move(srv_res.Value());
        auto cli1 = std::move(cli1_res.Value());
        auto cli2 = std::move(cli2_res.Value());

        std::atomic<bool> handler_on_managed{false};
        AXON_EXPECT(srv.RegisterMethod("whoami",
                                       [&rt, &handler_on_managed](axon::comm::RpcContext& ctx) {
                                           handler_on_managed.store(rt.IsOnManagedThread(),
                                                                    std::memory_order_release);
                                           const std::uint64_t pid = ctx.PeerClientId();
                                           std::array<std::uint8_t, 8U> out{};
                                           (void)axon::core::WriteLittleEndian64(
                                               axon::core::ByteSpan(out.data(), out.size()), pid);
                                           (void)ctx.Reply(
                                               axon::core::ConstByteSpan(out.data(), out.size()));
                                       })
                        .HasValue());

        auto call_whoami = [](axon::comm::RpcClient& cli) -> std::uint64_t {
            std::array<std::uint8_t, 8U> resp{};
            auto r = cli.Call("peer_id_svc", "whoami", axon::core::ConstByteSpan{},
                              axon::core::ByteSpan(resp.data(), resp.size()),
                              axon::osal::Milliseconds(500));
            AXON_EXPECT(r.HasValue() && r.Value() == 8U);
            if (!r.HasValue() || r.Value() != 8U) {
                return 0U;
            }
            return axon::core::ReadLittleEndian64(
                       axon::core::ConstByteSpan(resp.data(), resp.size()))
                .Value();
        };

        const std::uint64_t id1_a = call_whoami(cli1);
        const std::uint64_t id1_b = call_whoami(cli1);
        const std::uint64_t id2_a = call_whoami(cli2);
        AXON_EXPECT(handler_on_managed.load(std::memory_order_acquire));
        AXON_EXPECT(id1_a != 0U && id1_a == id1_b);
        AXON_EXPECT(id2_a != 0U && id2_a != id1_a);

        cli2.Stop();
        cli1.Stop();
        srv.Stop();
        sub_tp.Value().Stop();
        rt.Stop();
        AXON_EXPECT(rt.EventLoop().expired());
        AXON_EXPECT(!rt.IsOnManagedThread());
    }
}

void TestRpcContextLoanReplyAndCommit() {
    using namespace axon::comm;

    // 1. 直连模式 RpcContext：SupportsLoanReply() == false，Loan/Commit 返回 kUnavailable
    {
        FrameHeader hdr{};
        bool direct_ok_called = false;
        RpcContext direct_ctx(
            hdr, axon::core::ConstByteSpan{},
            [&direct_ok_called](axon::core::ConstByteSpan) {
                direct_ok_called = true;
                return axon::core::Result<void>::Ok();
            },
            [](axon::core::ErrorCode) { return axon::core::Result<void>::Ok(); });
        AXON_EXPECT(!direct_ctx.SupportsLoanReply());
        auto loan_direct = direct_ctx.LoanReplyBuffer(16U);
        AXON_EXPECT(!loan_direct.HasValue() &&
                    loan_direct.Error().code == axon::core::StatusCode::kUnavailable);
        LoanedBuffer empty_buf{};
        auto commit_direct = direct_ctx.CommitReply(std::move(empty_buf));
        AXON_EXPECT(!commit_direct.HasValue() &&
                    commit_direct.Error().code == axon::core::StatusCode::kUnavailable);
        AXON_EXPECT(!direct_ctx.HasReplied() && !direct_ok_called);
    }

    // 2. 通用通道模式：8 KiB 零拷贝应答、防重复提交、非法/带前缀缓冲拒绝且 HasReplied 不误置
    CommRuntime rt{};
    AXON_EXPECT(rt.Start().HasValue());

    auto srv_res = rt.CreateRpcServer("loan_reply_svc");
    auto cli_res = rt.CreateRpcClient();
    AXON_EXPECT(srv_res.HasValue() && cli_res.HasValue());
    auto srv = std::move(srv_res.Value());
    auto cli = std::move(cli_res.Value());

    static constexpr std::size_t kLargeBytes = 8192U;
    auto reg_large = srv.RegisterMethod("large_loan", [](RpcContext& ctx) {
        AXON_EXPECT(ctx.SupportsLoanReply());
        auto too_big = ctx.LoanReplyBuffer(kMaxFramePayloadSize + 1U);
        AXON_EXPECT(!too_big.HasValue() &&
                    too_big.Error().code == axon::core::StatusCode::kInvalidArgument);

        auto loan = ctx.LoanReplyBuffer(kLargeBytes);
        AXON_EXPECT(loan.HasValue() && loan.Value().Size() == kLargeBytes);
        if (!loan.HasValue()) {
            return;
        }
        auto buf = std::move(loan.Value());
        for (std::size_t i = 0U; i < kLargeBytes; ++i) {
            buf.PayloadSpan()[i] = static_cast<std::uint8_t>(i & 0xFFU);
        }
        AXON_EXPECT(ctx.CommitReply(std::move(buf)).HasValue());
        AXON_EXPECT(ctx.HasReplied());

        auto dup_loan = ctx.LoanReplyBuffer(8U);
        AXON_EXPECT(!dup_loan.HasValue() &&
                    dup_loan.Error().code == axon::core::StatusCode::kAlreadyExists);
    });
    AXON_EXPECT(reg_large.HasValue());

    auto reg_bad = srv.RegisterMethod("bad_commit_fallback", [](RpcContext& ctx) {
        LoanedBuffer invalid{};
        auto bad1 = ctx.CommitReply(std::move(invalid));
        AXON_EXPECT(!bad1.HasValue() &&
                    bad1.Error().code == axon::core::StatusCode::kInvalidArgument);
        AXON_EXPECT(!ctx.HasReplied());

        auto loan = ctx.LoanReplyBuffer(32U);
        AXON_EXPECT(loan.HasValue());
        if (loan.HasValue()) {
            auto prefixed = std::move(loan.Value());
            prefixed.ReservePrefix(12U);
            auto bad2 = ctx.CommitReply(std::move(prefixed));
            AXON_EXPECT(!bad2.HasValue() &&
                        bad2.Error().code == axon::core::StatusCode::kInvalidArgument);
            AXON_EXPECT(!ctx.HasReplied());
        }

        auto err_res = ctx.ReplyError(MakeCommError(axon::core::StatusCode::kPermissionDenied));
        AXON_EXPECT(err_res.HasValue() && ctx.HasReplied());
    });
    AXON_EXPECT(reg_bad.HasValue());

    std::vector<std::uint8_t> out(kLargeBytes, 0U);
    auto r1 = cli.Call("loan_reply_svc", "large_loan", axon::core::ConstByteSpan{},
                       axon::core::ByteSpan(out.data(), out.size()), axon::osal::Milliseconds(500));
    AXON_EXPECT(r1.HasValue() && r1.Value() == kLargeBytes && out[0] == 0U && out[255] == 255U &&
                out[kLargeBytes - 1U] == static_cast<std::uint8_t>((kLargeBytes - 1U) & 0xFFU));

    std::array<std::uint8_t, 16U> small_out{};
    auto r2 = cli.Call("loan_reply_svc", "bad_commit_fallback", axon::core::ConstByteSpan{},
                       axon::core::ByteSpan(small_out.data(), small_out.size()),
                       axon::osal::Milliseconds(500));
    AXON_EXPECT(!r2.HasValue() && r2.Error().code == axon::core::StatusCode::kPermissionDenied);

    cli.Stop();
    srv.Stop();
    rt.Stop();

    // 3. Reply / ReplyError / CommitReply 失败统一回滚 replied_（同时保持同步重入防重发守卫）
    {
        FrameHeader hdr{};
        bool saw_replied_during_direct = false;
        bool nested_reply_rejected = false;
        int direct_err_attempts = 0;
        RpcContext* self_ptr = nullptr;
        RpcContext direct_ctx(
            hdr, axon::core::ConstByteSpan{},
            [&](axon::core::ConstByteSpan) {
                saw_replied_during_direct = self_ptr->HasReplied();
                auto nested = self_ptr->Reply(axon::core::ConstByteSpan{});
                nested_reply_rejected =
                    (!nested.HasValue() &&
                     nested.Error().code == axon::core::StatusCode::kAlreadyExists);
                return axon::core::Result<void>::Err(
                    MakeCommError(axon::core::StatusCode::kBufferTooSmall));
            },
            [&](axon::core::ErrorCode) {
                ++direct_err_attempts;
                if (direct_err_attempts == 1) {
                    return axon::core::Result<void>::Err(
                        MakeCommError(axon::core::StatusCode::kUnavailable));
                }
                return axon::core::Result<void>::Ok();
            });
        self_ptr = &direct_ctx;

        auto r_ok_fail = direct_ctx.Reply(axon::core::ConstByteSpan{});
        AXON_EXPECT(!r_ok_fail.HasValue() &&
                    r_ok_fail.Error().code == axon::core::StatusCode::kBufferTooSmall);
        AXON_EXPECT(saw_replied_during_direct && nested_reply_rejected);
        AXON_EXPECT(!direct_ctx.HasReplied());

        auto r_err_fail = direct_ctx.ReplyError(MakeCommError(axon::core::StatusCode::kTimeout));
        AXON_EXPECT(!r_err_fail.HasValue() &&
                    r_err_fail.Error().code == axon::core::StatusCode::kUnavailable);
        AXON_EXPECT(!direct_ctx.HasReplied());

        auto r_err_ok = direct_ctx.ReplyError(MakeCommError(axon::core::StatusCode::kTimeout));
        AXON_EXPECT(r_err_ok.HasValue() && direct_ctx.HasReplied());
    }

    {
        TransportCreateContext tr_ctx{};
        auto tr_res = TransportRegistry::Create(TransportKind::kInProc, tr_ctx);
        AXON_EXPECT(tr_res.HasValue());
        if (tr_res.HasValue()) {
            std::shared_ptr<ITransport> tr(std::move(tr_res.Value()));
            FrameHeader hdr{};
            RpcContext ctx(tr, hdr, axon::core::ConstByteSpan{}, "axon/rpc/rep/999");

            // 未启动的 Transport 导致 Publish 失败，Reply 与 ReplyError 均不得污染 replied_
            auto r1_fail = ctx.Reply(axon::core::ConstByteSpan{});
            AXON_EXPECT(!r1_fail.HasValue() &&
                        r1_fail.Error().code == axon::core::StatusCode::kUnavailable);
            AXON_EXPECT(!ctx.HasReplied());

            auto r2_fail = ctx.ReplyError(MakeCommError(axon::core::StatusCode::kInternalError));
            AXON_EXPECT(!r2_fail.HasValue() &&
                        r2_fail.Error().code == axon::core::StatusCode::kUnavailable);
            AXON_EXPECT(!ctx.HasReplied());

            // 恢复启动后可正常应答，且成功后防重复
            AXON_EXPECT(tr->Start().HasValue());
            auto r3_ok = ctx.Reply(axon::core::ConstByteSpan{});
            AXON_EXPECT(r3_ok.HasValue() && ctx.HasReplied());
            auto r4_dup = ctx.ReplyError(MakeCommError(axon::core::StatusCode::kInternalError));
            AXON_EXPECT(!r4_dup.HasValue() &&
                        r4_dup.Error().code == axon::core::StatusCode::kAlreadyExists);
            tr->Stop();
        }
    }
}

}  // namespace

int main() {
    TestFrameHeaderCodecAndSafety();
    TestInProcPubSubAndBroadcast();
    TestTypedPubSubWithSerde();
    TestRpcSyncAsyncTimeoutAndErrors();
    TestCommMonitorPeriodicSnapshot();
    TestMultiTransportAndLifetimeSafety();
    TestInProcZeroAllocHotPath();
    TestRpcFixedSlotPoolZeroAllocAndAbaSafety();
    TestRpcSyncCallRejectedInEventLoopThread();
    TestInProcStopDrainsQueuedTasksNoUaf();
    TestFullSizeZeroAllocHotPaths();
    TestNoexceptStopAndUnregisterZeroAlloc();
    TestE2EProtectionAndLifespanQos();
    TestWarningsMultiRuntimeClientIdAndMonitorDrain();
    TestRuntimeStopFromAllCallbackThreadsAndWarnings();
    TestSoaPrerequisites();
    TestRpcContextLoanReplyAndCommit();

    if (g_failures == 0) {
        std::printf("[PASS] axon_comm_test all checks passed.\n");
        return 0;
    }
    std::fprintf(stderr, "[FAIL] axon_comm_test failed with %d error(s).\n", g_failures);
    return 1;
}
