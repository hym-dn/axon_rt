#include <axon/comm/frame.h>
#include <axon/comm/monitor.h>
#include <axon/comm/pubsub.h>
#include <axon/comm/rpc.h>
#include <axon/comm/runtime.h>
#include <axon/comm/transport.h>
#include <axon/comm/types.h>
#include <axon/osal/clock.h>
#include <axon/osal/sync.h>
#include <axon/serde/reflect.h>

#include <array>
#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <string>
#include <vector>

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
    auto reg_slow = slow_server_res.Value().RegisterMethod("delay", [](axon::comm::RpcContext& ctx) {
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

}  // namespace

int main() {
    TestFrameHeaderCodecAndSafety();
    TestInProcPubSubAndBroadcast();
    TestTypedPubSubWithSerde();
    TestRpcSyncAsyncTimeoutAndErrors();
    TestCommMonitorPeriodicSnapshot();

    if (g_failures == 0) {
        std::printf("[PASS] axon_comm_test all checks passed.\n");
        return 0;
    }
    std::fprintf(stderr, "[FAIL] axon_comm_test failed with %d error(s).\n", g_failures);
    return 1;
}
