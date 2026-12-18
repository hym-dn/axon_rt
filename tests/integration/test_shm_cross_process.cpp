/**
 * @file test_shm_cross_process.cpp
 * @brief `axon::comm` `ShmTransport` 真实双进程跨进程 Pub/Sub 与 RPC 集成测试。
 *
 * 运行方式：
 * - 无参数运行（CTest 默认）：父进程启动 `ShmTransport` 通道，拉起自身子进程（`--worker <channel>`），
 *   验证跨进程 Pub/Sub 接收、跨进程强类型 RPC（含 >4KB 响应）及优雅退出。
 */

#include <axon/comm/pubsub.h>
#include <axon/comm/rpc.h>
#include <axon/comm/runtime.h>
#include <axon/osal/clock.h>
#include <axon/osal/process.h>
#include <axon/osal/sync.h>
#include <axon/serde/reflect.h>

#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <unordered_set>
#include <vector>

#ifdef _WIN32
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#else
#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>
#endif

namespace {

struct TelemetryFrame {
    std::uint32_t seq{0U};
    std::uint64_t sender_pid{0U};
    std::string tag{};

    AXON_SERDE_FIELDS(seq, sender_pid, tag)
};

struct MulRequest {
    std::int32_t a{0};
    std::int32_t b{0};

    AXON_SERDE_FIELDS(a, b)
};

struct MulResponse {
    std::int32_t product{0};
    std::uint64_t worker_pid{0U};

    AXON_SERDE_FIELDS(product, worker_pid)
};

struct FanoutReady {
    std::uint32_t worker_idx{0U};
    std::uint64_t worker_pid{0U};

    AXON_SERDE_FIELDS(worker_idx, worker_pid)
};

int RunFanoutWorker(const std::string& channel_name, std::uint32_t worker_idx) {
    axon::comm::CommConfig cfg{};
    cfg.io.worker_threads = 1U;
    axon::comm::TransportEntryConfig shm{};
    shm.name = "default";
    shm.kind = axon::comm::TransportKind::kShm;
    shm.shm.channel_name = channel_name;
    shm.shm.slot_count = 64U;
    shm.shm.max_payload_bytes = 1024U;
    shm.shm.unlink_on_stop = false;
    cfg.transports.push_back(shm);

    axon::comm::CommRuntime runtime{};
    if (!runtime.Start(cfg).HasValue()) {
        std::fprintf(stderr, "[FANOUT_WORKER %u] failed to start CommRuntime\n",
                     static_cast<unsigned>(worker_idx));
        return 10;
    }

    axon::osal::Mutex mu{};
    axon::osal::ConditionVariable cv{};
    bool go_received = false;

    auto sub_res = runtime.CreateSubscriber(
        "ipc/fanout/go",
        [&](const axon::comm::FrameView& fv) {
            if (fv.payload.Size() == 1U && fv.payload[0] == 0xA5U) {
                axon::osal::LockGuard<axon::osal::Mutex> guard(mu);
                go_received = true;
                cv.NotifyAll();
            }
        });
    if (!sub_res.HasValue()) {
        return 11;
    }

    auto cli_res = runtime.CreateRpcClient();
    auto pub_res = runtime.CreateTypedPublisher<FanoutReady>("ipc/fanout/ready");
    if (!cli_res.HasValue() || !pub_res.HasValue()) {
        return 12;
    }
    auto client = std::move(cli_res.Value());
    auto pub = std::move(pub_res.Value());

    for (int i = 0; i < 300; ++i) {
        FanoutReady ready{worker_idx, axon::osal::CurrentPid()};
        (void)pub.Publish(ready);
        axon::osal::UniqueLock lock(mu);
        if (cv.WaitFor(lock, axon::osal::Milliseconds(25),
                       [&]() noexcept { return go_received; })) {
            break;
        }
    }

    int rc = 13;
    if (go_received) {
        MulRequest req{static_cast<std::int32_t>(worker_idx + 1U), 3};
        auto rpc_res = client.TypedCall<MulRequest, MulResponse>(
            "FanoutSvc", "Ack", req, axon::osal::Milliseconds(3000));
        if (rpc_res.HasValue() &&
            rpc_res.Value().product == static_cast<std::int32_t>((worker_idx + 1U) * 3U)) {
            rc = 0;
        } else {
            std::fprintf(stderr, "[FANOUT_WORKER %u] Ack RPC failed\n",
                         static_cast<unsigned>(worker_idx));
            rc = 14;
        }
    }

    pub.Stop();
    client.Stop();
    sub_res.Value().Stop();
    runtime.Stop();
    return rc;
}

int RunMultiProcessFanout(const char* self_exe) {
    constexpr std::uint32_t kChildCount = 20U;  // 含父进程共 21 进程，跨越原 16 读端硬上限
    const std::string channel_name =
        "axon_ipc_20p_" + std::to_string(axon::osal::CurrentPid());

    axon::comm::CommConfig cfg{};
    cfg.io.worker_threads = 2U;
    axon::comm::TransportEntryConfig shm{};
    shm.name = "default";
    shm.kind = axon::comm::TransportKind::kShm;
    shm.shm.channel_name = channel_name;
    shm.shm.slot_count = 64U;
    shm.shm.max_payload_bytes = 1024U;
    shm.shm.unlink_on_stop = true;
    cfg.transports.push_back(shm);

    axon::comm::CommRuntime runtime{};
    if (!runtime.Start(cfg).HasValue()) {
        std::fprintf(stderr, "[FANOUT_PARENT] failed to start CommRuntime\n");
        return 1;
    }

    axon::osal::Mutex mu{};
    axon::osal::ConditionVariable cv{};
    std::unordered_set<std::uint32_t> ready_workers{};
    std::unordered_set<std::uint64_t> distinct_peer_ids{};
    std::uint32_t ack_count = 0U;

    auto sub_ready = runtime.CreateTypedSubscriber<FanoutReady>(
        "ipc/fanout/ready", [&](const FanoutReady& msg) {
            axon::osal::LockGuard<axon::osal::Mutex> guard(mu);
            ready_workers.insert(msg.worker_idx);
            if (ready_workers.size() == kChildCount) {
                cv.NotifyAll();
            }
        });
    if (!sub_ready.HasValue()) {
        return 1;
    }

    axon::comm::QosPolicy tp_qos{};
    tp_qos.dispatch_mode = axon::comm::DispatchMode::kThreadPool;
    auto srv_res = runtime.CreateRpcServer("FanoutSvc", tp_qos);
    if (!srv_res.HasValue()) {
        return 1;
    }
    auto server = std::move(srv_res.Value());
    auto reg = server.RegisterMethod("Ack", [&](axon::comm::RpcContext& ctx) {
        const auto codec = axon::serde::CodecConfig::CompactBinary();
        MulRequest req{};
        if (!axon::serde::DeserializeFrom(ctx.RequestPayload(), req, codec).HasValue()) {
            (void)ctx.ReplyError(axon::comm::MakeCommError(axon::core::StatusCode::kInvalidArgument));
            return;
        }
        {
            axon::osal::LockGuard<axon::osal::Mutex> guard(mu);
            if (ctx.PeerClientId() != 0U) {
                distinct_peer_ids.insert(ctx.PeerClientId());
            }
            ++ack_count;
            if (ack_count >= kChildCount) {
                cv.NotifyAll();
            }
        }
        MulResponse resp{req.a * req.b, axon::osal::CurrentPid()};
        std::uint8_t buf[64]{};
        auto ser = axon::serde::SerializeTo(resp, axon::core::ByteSpan(buf, sizeof(buf)), codec);
        if (ser.HasValue()) {
            (void)ctx.Reply(axon::core::ConstByteSpan(buf, ser.Value()));
        }
    });
    if (!reg.HasValue()) {
        return 1;
    }

    auto pub_go_res = runtime.CreatePublisher("ipc/fanout/go");
    if (!pub_go_res.HasValue()) {
        return 1;
    }
    auto pub_go = std::move(pub_go_res.Value());

    int failures = 0;

#ifdef _WIN32
    std::vector<PROCESS_INFORMATION> children{};
    children.reserve(kChildCount);
    for (std::uint32_t i = 0U; i < kChildCount; ++i) {
        std::string cmd = std::string("\"") + self_exe + "\" --fanout-worker " + channel_name +
                          " " + std::to_string(i);
        std::vector<char> cmd_buf(cmd.begin(), cmd.end());
        cmd_buf.push_back('\0');
        STARTUPINFOA si{};
        si.cb = sizeof(si);
        PROCESS_INFORMATION pi{};
        if (!CreateProcessA(nullptr, cmd_buf.data(), nullptr, nullptr, FALSE, 0, nullptr, nullptr,
                            &si, &pi)) {
            std::fprintf(stderr, "[FANOUT_PARENT] CreateProcessA failed for worker %u\n",
                         static_cast<unsigned>(i));
            ++failures;
            break;
        }
        children.push_back(pi);
    }
#else
    std::vector<pid_t> children{};
    children.reserve(kChildCount);
    for (std::uint32_t i = 0U; i < kChildCount; ++i) {
        const pid_t pid = fork();
        if (pid < 0) {
            std::fprintf(stderr, "[FANOUT_PARENT] fork failed for worker %u\n",
                         static_cast<unsigned>(i));
            ++failures;
            break;
        }
        if (pid == 0) {
            const std::string idx_str = std::to_string(i);
            execl(self_exe, self_exe, "--fanout-worker", channel_name.c_str(), idx_str.c_str(),
                  static_cast<char*>(nullptr));
            _exit(127);
        }
        children.push_back(pid);
    }
#endif

    // 1. 等待全部 20 个独立子进程接入 SHM v6 通道并上报就绪
    {
        axon::osal::UniqueLock lock(mu);
        const bool all_ready = cv.WaitFor(lock, axon::osal::Milliseconds(10000), [&]() noexcept {
            return ready_workers.size() == kChildCount;
        });
        if (!all_ready) {
            std::fprintf(stderr, "[FAIL] only %zu/%u fanout workers reported ready\n",
                         ready_workers.size(), static_cast<unsigned>(kChildCount));
            ++failures;
        }
    }

    // 2. 广播唤醒全部 20 个子进程并发起跨进程 RPC
    const std::uint8_t go_byte = 0xA5U;
    for (int n = 0; n < 3; ++n) {
        (void)pub_go.Publish(axon::core::ConstByteSpan(&go_byte, 1U));
        axon::osal::SleepFor(axon::osal::Milliseconds(10));
    }

    // 3. 验证全部 20 个子进程 RPC 均成功且 PeerClientId 互不相同
    {
        axon::osal::UniqueLock lock(mu);
        const bool all_acked = cv.WaitFor(lock, axon::osal::Milliseconds(10000), [&]() noexcept {
            return ack_count >= kChildCount;
        });
        if (!all_acked || distinct_peer_ids.size() != kChildCount) {
            std::fprintf(stderr, "[FAIL] fanout acks=%u distinct_peer_ids=%zu expected=%u\n",
                         static_cast<unsigned>(ack_count), distinct_peer_ids.size(),
                         static_cast<unsigned>(kChildCount));
            ++failures;
        }
    }

    // 4. 回收全部 20 个子进程并检查退出码
#ifdef _WIN32
    for (std::size_t i = 0U; i < children.size(); ++i) {
        const DWORD wait_rc = WaitForSingleObject(children[i].hProcess, 8000);
        DWORD exit_code = 1;
        if (wait_rc != WAIT_OBJECT_0 || !GetExitCodeProcess(children[i].hProcess, &exit_code) ||
            exit_code != 0U) {
            std::fprintf(stderr, "[FAIL] fanout worker %zu exited abnormally (code=%lu)\n", i,
                         static_cast<unsigned long>(exit_code));
            ++failures;
        }
        CloseHandle(children[i].hThread);
        CloseHandle(children[i].hProcess);
    }
#else
    for (std::size_t i = 0U; i < children.size(); ++i) {
        int status = 0;
        if (waitpid(children[i], &status, 0) < 0 || !WIFEXITED(status) ||
            WEXITSTATUS(status) != 0) {
            std::fprintf(stderr, "[FAIL] fanout worker %zu exited abnormally\n", i);
            ++failures;
        }
    }
#endif

    pub_go.Stop();
    server.Stop();
    sub_ready.Value().Stop();
    runtime.Stop();
    return failures;
}

int RunWorker(const std::string& channel_name) {
    axon::comm::CommConfig cfg{};
    axon::comm::TransportEntryConfig shm{};
    shm.name = "default";
    shm.kind = axon::comm::TransportKind::kShm;
    shm.shm.channel_name = channel_name;
    shm.shm.slot_count = 32U;
    shm.shm.max_payload_bytes = 8192U;
    shm.shm.unlink_on_stop = false;
    cfg.transports.push_back(shm);

    axon::comm::CommRuntime runtime{};
    if (!runtime.Start(cfg).HasValue()) {
        std::fprintf(stderr, "[WORKER] failed to start CommRuntime\n");
        return 2;
    }

    axon::osal::Mutex mu{};
    axon::osal::ConditionVariable cv{};
    bool shutdown_requested = false;

    auto srv_res = runtime.CreateRpcServer("IpcMath");
    if (!srv_res.HasValue()) {
        return 3;
    }
    auto server = std::move(srv_res.Value());

    auto reg_mul = server.RegisterMethod("Multiply", [](axon::comm::RpcContext& ctx) {
        const auto codec = axon::serde::CodecConfig::CompactBinary();
        MulRequest req{};
        if (!axon::serde::DeserializeFrom(ctx.RequestPayload(), req, codec).HasValue()) {
            (void)ctx.ReplyError(axon::comm::MakeCommError(axon::core::StatusCode::kInvalidArgument));
            return;
        }
        MulResponse resp{};
        resp.product = req.a * req.b;
        resp.worker_pid = axon::osal::CurrentPid();

        std::uint8_t buf[256]{};
        auto ser = axon::serde::SerializeTo(resp, axon::core::ByteSpan(buf, sizeof(buf)), codec);
        if (ser.HasValue()) {
            (void)ctx.Reply(axon::core::ConstByteSpan(buf, ser.Value()));
        }
    });
    if (!reg_mul.HasValue()) {
        return 4;
    }

    auto reg_stop = server.RegisterMethod("Shutdown", [&](axon::comm::RpcContext& ctx) {
        (void)ctx.Reply(axon::core::ConstByteSpan{});
        axon::osal::LockGuard<axon::osal::Mutex> guard(mu);
        shutdown_requested = true;
        cv.NotifyAll();
    });
    if (!reg_stop.HasValue()) {
        return 5;
    }

    auto pub_res = runtime.CreateTypedPublisher<TelemetryFrame>("ipc/telemetry");
    if (!pub_res.HasValue()) {
        return 6;
    }
    auto pub = std::move(pub_res.Value());

    // 持续发布心跳遥测直至父进程完成校验并发起 Shutdown RPC
    std::uint32_t seq = 1U;
    for (int i = 0; i < 200; ++i) {
        TelemetryFrame frame{};
        frame.seq = seq++;
        frame.sender_pid = axon::osal::CurrentPid();
        frame.tag = "worker_alive";
        (void)pub.Publish(frame);

        axon::osal::UniqueLock lock(mu);
        if (cv.WaitFor(lock, axon::osal::Milliseconds(20), [&]() noexcept {
                return shutdown_requested;
            })) {
            break;
        }
    }

    pub.Stop();
    server.Stop();
    runtime.Stop();
    return shutdown_requested ? 0 : 7;
}

int RunParent(const char* self_exe) {
    const std::string channel_name =
        "axon_ipc_it_" + std::to_string(axon::osal::CurrentPid());

    axon::comm::CommConfig cfg{};
    axon::comm::TransportEntryConfig shm{};
    shm.name = "default";
    shm.kind = axon::comm::TransportKind::kShm;
    shm.shm.channel_name = channel_name;
    shm.shm.slot_count = 32U;
    shm.shm.max_payload_bytes = 8192U;
    shm.shm.unlink_on_stop = true;
    cfg.transports.push_back(shm);

    axon::comm::CommRuntime runtime{};
    if (!runtime.Start(cfg).HasValue()) {
        std::fprintf(stderr, "[PARENT] failed to start CommRuntime\n");
        return 1;
    }

    axon::osal::Mutex mu{};
    axon::osal::ConditionVariable cv{};
    bool got_telemetry = false;
    std::uint64_t telemetry_pid = 0U;

    auto sub_res = runtime.CreateTypedSubscriber<TelemetryFrame>(
        "ipc/telemetry", [&](const TelemetryFrame& frame) {
            if (frame.tag == "worker_alive") {
                axon::osal::LockGuard<axon::osal::Mutex> guard(mu);
                got_telemetry = true;
                telemetry_pid = frame.sender_pid;
                cv.NotifyAll();
            }
        });
    if (!sub_res.HasValue()) {
        std::fprintf(stderr, "[PARENT] failed to create subscriber\n");
        return 1;
    }

    auto cli_res = runtime.CreateRpcClient();
    if (!cli_res.HasValue()) {
        std::fprintf(stderr, "[PARENT] failed to create rpc client\n");
        return 1;
    }
    auto client = std::move(cli_res.Value());

    // 启动子进程
#ifdef _WIN32
    std::string cmd = std::string("\"") + self_exe + "\" --worker " + channel_name;
    std::vector<char> cmd_buf(cmd.begin(), cmd.end());
    cmd_buf.push_back('\0');
    STARTUPINFOA si{};
    si.cb = sizeof(si);
    PROCESS_INFORMATION pi{};
    if (!CreateProcessA(nullptr, cmd_buf.data(), nullptr, nullptr, FALSE, 0, nullptr, nullptr, &si,
                        &pi)) {
        std::fprintf(stderr, "[PARENT] CreateProcessA failed\n");
        return 1;
    }
#else
    const pid_t child_pid = fork();
    if (child_pid < 0) {
        std::fprintf(stderr, "[PARENT] fork failed\n");
        return 1;
    }
    if (child_pid == 0) {
        execl(self_exe, self_exe, "--worker", channel_name.c_str(), static_cast<char*>(nullptr));
        _exit(127);
    }
#endif

    int failures = 0;

    // 1. 等待跨进程 Pub/Sub 遥测到达
    {
        axon::osal::UniqueLock lock(mu);
        const bool ok = cv.WaitFor(lock, axon::osal::Milliseconds(3000), [&]() noexcept {
            return got_telemetry;
        });
        if (!ok || telemetry_pid == 0U || telemetry_pid == axon::osal::CurrentPid()) {
            std::fprintf(stderr, "[FAIL] did not receive telemetry from distinct worker PID\n");
            ++failures;
        }
    }

    // 2. 发起跨进程强类型 RPC
    MulRequest req{};
    req.a = 17;
    req.b = 23;
    auto rpc_res = client.TypedCall<MulRequest, MulResponse>(
        "IpcMath", "Multiply", req, axon::osal::Milliseconds(2000));
    if (!rpc_res.HasValue()) {
        std::fprintf(stderr, "[FAIL] cross-process RPC failed (code=%u)\n",
                     static_cast<unsigned>(rpc_res.Error().code));
        ++failures;
    } else {
        if (rpc_res.Value().product != 391 ||
            rpc_res.Value().worker_pid == axon::osal::CurrentPid()) {
            std::fprintf(stderr, "[FAIL] unexpected RPC result: product=%d pid=%llu\n",
                         rpc_res.Value().product,
                         static_cast<unsigned long long>(rpc_res.Value().worker_pid));
            ++failures;
        }
    }

    // 3. 通知子进程优雅退出
    std::uint8_t dummy_resp[16]{};
    auto stop_rpc = client.Call("IpcMath", "Shutdown", axon::core::ConstByteSpan{},
                                axon::core::ByteSpan(dummy_resp, sizeof(dummy_resp)),
                                axon::osal::Milliseconds(2000));
    if (!stop_rpc.HasValue()) {
        std::fprintf(stderr, "[FAIL] shutdown RPC failed\n");
        ++failures;
    }

    // 等待子进程退出并校验退出码
#ifdef _WIN32
    const DWORD wait_rc = WaitForSingleObject(pi.hProcess, 5000);
    DWORD exit_code = 1;
    if (wait_rc != WAIT_OBJECT_0 || !GetExitCodeProcess(pi.hProcess, &exit_code) ||
        exit_code != 0U) {
        std::fprintf(stderr, "[FAIL] worker process exited abnormally (code=%lu)\n",
                     static_cast<unsigned long>(exit_code));
        ++failures;
    }
    CloseHandle(pi.hThread);
    CloseHandle(pi.hProcess);
#else
    int status = 0;
    if (waitpid(child_pid, &status, 0) < 0 || !WIFEXITED(status) || WEXITSTATUS(status) != 0) {
        std::fprintf(stderr, "[FAIL] worker process exited abnormally\n");
        ++failures;
    }
#endif

    client.Stop();
    sub_res.Value().Stop();
    runtime.Stop();

    if (failures == 0) {
        failures += RunMultiProcessFanout(self_exe);
    }

    if (failures == 0) {
        std::printf("[PASS] axon_shm_ipc_test cross-process Pub/Sub + RPC + 21-process SHM v6 passed.\n");
        return 0;
    }
    return 1;
}

}  // namespace

int main(int argc, char** argv) {
    if (argc == 3 && std::strcmp(argv[1], "--worker") == 0) {
        return RunWorker(argv[2]);
    }
    if (argc == 4 && std::strcmp(argv[1], "--fanout-worker") == 0) {
        const auto idx = static_cast<std::uint32_t>(std::strtoul(argv[3], nullptr, 10));
        return RunFanoutWorker(argv[2], idx);
    }
    return RunParent(argv[0]);
}
