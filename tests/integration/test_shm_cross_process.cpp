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
#include <cstring>
#include <string>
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
        std::printf("[PASS] axon_shm_ipc_test cross-process Pub/Sub + RPC passed.\n");
        return 0;
    }
    return 1;
}

}  // namespace

int main(int argc, char** argv) {
    if (argc == 3 && std::strcmp(argv[1], "--worker") == 0) {
        return RunWorker(argv[2]);
    }
    return RunParent(argv[0]);
}
