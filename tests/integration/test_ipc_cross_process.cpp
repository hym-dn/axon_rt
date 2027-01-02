/**
 * @file test_ipc_cross_process.cpp
 * @brief `axon::comm` `IceoryxTransport` 真实多进程跨进程 Pub/Sub、大载荷 RPC、21 进程扇出与
 *        `SIGKILL` 崩溃 Chunk 自动回收集成测试。
 */

#include <axon/comm/pubsub.h>
#include <axon/comm/rpc.h>
#include <axon/comm/runtime.h>
#include <axon/osal/clock.h>
#include <axon/osal/process.h>
#include <axon/osal/sync.h>
#include <axon/serde/reflect.h>

#include "iceoryx_hoofs/log/logmanager.hpp"
#include "iceoryx_posh/iceoryx_posh_types.hpp"
#include "iceoryx_posh/internal/roudi/roudi.hpp"
#include "iceoryx_posh/internal/runtime/ipc_interface_user.hpp"
#include "iceoryx_posh/roudi/cmd_line_args.hpp"
#include "iceoryx_posh/roudi/iceoryx_roudi_components.hpp"
#include "iceoryx_posh/roudi/roudi_config.hpp"
#include "iceoryx_posh/roudi/roudi_config_toml_file_provider.hpp"

#include <atomic>
#include <csignal>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <string>
#include <unordered_set>
#include <vector>

#include <poll.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>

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
    std::string big_payload{};

    AXON_SERDE_FIELDS(product, worker_pid, big_payload)
};

struct FanoutReady {
    std::uint32_t worker_idx{0U};
    std::uint64_t worker_pid{0U};

    AXON_SERDE_FIELDS(worker_idx, worker_pid)
};

axon::comm::CommConfig MakeIoxCommConfig(const std::string& service_name,
                                         const std::string& instance_name,
                                         const std::string& app_tag,
                                         std::size_t worker_threads = 2U) {
    axon::comm::CommConfig cfg{};
    cfg.io.worker_threads = worker_threads;
    axon::comm::TransportEntryConfig entry{};
    entry.name = "default";
    entry.kind = axon::comm::TransportKind::kIceoryx;
    entry.iceoryx.app_name = app_tag + "_" + std::to_string(axon::osal::CurrentPid());
    entry.iceoryx.service_name = service_name;
    entry.iceoryx.instance_name = instance_name;
    entry.iceoryx.history_capacity = 4U;
    entry.iceoryx.history_request = 4U;
    cfg.transports.push_back(entry);
    cfg.default_transport_name = "default";
    return cfg;
}

iox::RouDiConfig_t LoadAxonRouDiConfig() {
    const std::string_view cfg_path(AXON_ROUDI_CONFIG_PATH);
    iox::config::CmdLineArgs_t args{};
    args.configFilePath = iox::roudi::ConfigFilePathString_t(
        iox::cxx::TruncateToCapacity, cfg_path.data(), static_cast<std::uint64_t>(cfg_path.size()));
    iox::config::TomlRouDiConfigFileProvider provider(args);
    auto parsed = provider.parse();
    if (parsed.has_error()) {
        std::fprintf(stderr, "[FAIL] Failed to parse %s (err=%d)\n", AXON_ROUDI_CONFIG_PATH,
                     static_cast<int>(parsed.get_error()));
        std::abort();
    }
    return parsed.value();
}

int RunRouDiChild(int ready_fd) {
    iox::log::LogManager::GetLogManager().SetDefaultLogLevel(
        iox::log::LogLevel::kWarn, iox::log::LogLevelOutput::kHideLogLevel);
    (void)axon::osal::InstallShutdownSignalHandler();

    const iox::RouDiConfig_t cfg = LoadAxonRouDiConfig();
    iox::roudi::IceOryxRouDiComponents components(cfg);
    iox::roudi::RouDi roudi(
        components.rouDiMemoryManager, components.portManager,
        iox::roudi::RouDi::RoudiStartupParameters(iox::roudi::MonitoringMode::ON, false));

    // 等待 RouDi 异步 IPC-msg-process 线程完成控制通道绑定后再向父进程发送就绪字节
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

    if (ready_fd >= 0) {
        const char ready_byte = 'R';
        const ssize_t wr = write(ready_fd, &ready_byte, 1U);
        close(ready_fd);
        if (wr != 1) {
            return 1;
        }
    }

    (void)axon::osal::WaitForShutdown();
    return 0;
}

int RunNoRouDiCheckChild() {
    const std::uint64_t t0 = axon::osal::MonotonicNowNs();
    axon::comm::IceoryxTransportConfig iox_cfg{};
    iox_cfg.app_name = "ipc_noroudi_" + std::to_string(axon::osal::CurrentPid());
    iox_cfg.service_name = "NoRouDiSvc";
    iox_cfg.instance_name = "Probe";
    axon::comm::TransportCreateContext ctx{};
    ctx.iceoryx_config = &iox_cfg;
    auto tr_res = axon::comm::CreateIceoryxTransport(ctx);
    if (!tr_res.HasValue()) {
        return 40;
    }
    auto start_res = tr_res.Value()->Start();
    const std::uint64_t elapsed_ms = (axon::osal::MonotonicNowNs() - t0) / 1000000ULL;
    if (start_res.HasValue() ||
        start_res.Error().code != axon::core::StatusCode::kUnavailable || elapsed_ms > 1500ULL) {
        std::fprintf(stderr, "[NO_ROUDI] unexpected result ok=%d code=%d elapsed=%llu ms\n",
                     start_res.HasValue() ? 1 : 0,
                     start_res.HasValue() ? 0 : static_cast<int>(start_res.Error().code),
                     static_cast<unsigned long long>(elapsed_ms));
        return 41;
    }
    return 0;
}

pid_t SpawnSelf(const char* self_exe, const std::vector<std::string>& args) {
    const pid_t pid = fork();
    if (pid == 0) {
        std::vector<char*> argv{};
        argv.push_back(const_cast<char*>(self_exe));
        for (const auto& a : args) {
            argv.push_back(const_cast<char*>(a.c_str()));
        }
        argv.push_back(nullptr);
        execv(self_exe, argv.data());
        _exit(127);
    }
    return pid;
}

bool WaitPidTimeout(pid_t pid, std::uint32_t timeout_ms, int& out_code) {
    out_code = -1;
    const std::uint64_t deadline = axon::osal::MonotonicNowNs() +
                                   static_cast<std::uint64_t>(timeout_ms) * 1000000ULL;
    int status = 0;
    while (axon::osal::MonotonicNowNs() < deadline) {
        const pid_t r = waitpid(pid, &status, WNOHANG);
        if (r == pid) {
            out_code = WIFEXITED(status) ? WEXITSTATUS(status) : -1;
            return true;
        }
        axon::osal::SleepFor(axon::osal::Milliseconds(10));
    }
    kill(pid, SIGKILL);
    waitpid(pid, &status, 0);
    return false;
}

class RouDiChildGuard {
public:
    explicit RouDiChildGuard(const char* self_exe) {
        int fds[2]{-1, -1};
        if (pipe(fds) != 0) {
            return;
        }
        const pid_t pid = fork();
        if (pid == 0) {
            close(fds[0]);
            const std::string fd_arg = std::to_string(fds[1]);
            std::vector<char*> argv{const_cast<char*>(self_exe), const_cast<char*>("--roudi"),
                                    const_cast<char*>(fd_arg.c_str()), nullptr};
            execv(self_exe, argv.data());
            _exit(127);
        }
        close(fds[1]);
        pid_ = pid;
        if (pid_ > 0) {
            char ready = 0;
            const ssize_t n = read(fds[0], &ready, 1U);
            ready_ = (n == 1 && ready == 'R');
        }
        close(fds[0]);
    }

    ~RouDiChildGuard() {
        if (pid_ > 0) {
            kill(pid_, SIGTERM);
            int code = -1;
            (void)WaitPidTimeout(pid_, 5000U, code);
            pid_ = -1;
        }
    }

    /// @brief 强杀 `--roudi` 子进程（不触发 ~RouDi 卸载共享内存段，模拟真实守护进程崩溃）。
    void KillNow() noexcept {
        if (pid_ > 0) {
            kill(pid_, SIGKILL);
            int st = 0;
            waitpid(pid_, &st, 0);
            pid_ = -1;
        }
    }

    [[nodiscard]] bool Valid() const noexcept { return pid_ > 0 && ready_; }

private:
    pid_t pid_{-1};
    bool ready_{false};
};

// =================================================================================================
// 场景 1：双进程跨进程 Pub/Sub + >4KB 强类型 RPC
// =================================================================================================

int RunDualWorker(const std::string& svc_name) {
    auto cfg = MakeIoxCommConfig(svc_name, "Dual", "ipc_dual_worker", 2U);
    axon::comm::CommRuntime rt{};
    if (!rt.Start(cfg).HasValue()) {
        return 10;
    }

    axon::osal::Mutex mu{};
    axon::osal::ConditionVariable cv{};
    std::uint32_t rx_count = 0U;
    bool quit_requested = false;

    auto sub_res = rt.CreateTypedSubscriber<TelemetryFrame>(
        "ipc/telemetry", [&](const TelemetryFrame& f) {
            axon::osal::LockGuard<axon::osal::Mutex> guard(mu);
            if (f.tag == "hello_from_parent") {
                ++rx_count;
                cv.NotifyAll();
            }
        });
    if (!sub_res.HasValue()) {
        return 11;
    }

    auto srv_res = rt.CreateRpcServer("MathSvc");
    if (!srv_res.HasValue()) {
        return 12;
    }
    auto& srv = srv_res.Value();
    auto reg1 = srv.RegisterMethod("Mul", [](axon::comm::RpcContext& ctx) noexcept {
        const auto codec = axon::serde::CodecConfig::CompactBinary();
        MulRequest req{};
        if (!axon::serde::DeserializeFrom(ctx.RequestPayload(), req, codec).HasValue()) {
            (void)ctx.ReplyError(
                axon::comm::MakeCommError(axon::core::StatusCode::kInvalidArgument));
            return;
        }
        MulResponse resp{req.a * req.b, axon::osal::CurrentPid(), std::string(6144U, 'Z')};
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
    auto reg2 = srv.RegisterMethod("Shutdown", [&](axon::comm::RpcContext& ctx) noexcept {
        const std::uint8_t ok = 1U;
        (void)ctx.Reply(axon::core::ConstByteSpan(&ok, 1U));
        axon::osal::LockGuard<axon::osal::Mutex> guard(mu);
        quit_requested = true;
        cv.NotifyAll();
    });
    if (!reg1.HasValue() || !reg2.HasValue()) {
        return 13;
    }

    {
        axon::osal::UniqueLock lock(mu);
        (void)cv.WaitFor(lock, axon::osal::Milliseconds(10000),
                         [&]() noexcept { return quit_requested; });
    }

    const int rc = (quit_requested && rx_count >= 1U) ? 0 : 14;
    srv.Stop();
    sub_res.Value().Stop();
    rt.Stop();
    return rc;
}

int RunDualProcessParent(const char* self_exe) {
    const std::string svc_name = "IpcDual_" + std::to_string(axon::osal::CurrentPid());
    auto cfg = MakeIoxCommConfig(svc_name, "Dual", "ipc_dual_parent", 2U);
    axon::comm::CommRuntime rt{};
    if (!rt.Start(cfg).HasValue()) {
        std::fprintf(stderr, "[DUAL_PARENT] CommRuntime::Start failed\n");
        return 1;
    }

    const pid_t child = SpawnSelf(self_exe, {"--dual-worker", svc_name});
    if (child <= 0) {
        rt.Stop();
        return 1;
    }

    auto pub_res = rt.CreateTypedPublisher<TelemetryFrame>("ipc/telemetry");
    auto cli_res = rt.CreateRpcClient();
    if (!pub_res.HasValue() || !cli_res.HasValue()) {
        kill(child, SIGKILL);
        rt.Stop();
        return 1;
    }

    axon::osal::SleepFor(axon::osal::Milliseconds(250));
    TelemetryFrame frame{1U, axon::osal::CurrentPid(), "hello_from_parent"};
    (void)pub_res.Value().Publish(frame);
    axon::osal::SleepFor(axon::osal::Milliseconds(100));
    (void)pub_res.Value().Publish(frame);

    bool rpc_ok = false;
    for (int attempt = 0; attempt < 20; ++attempt) {
        auto r = cli_res.Value().TypedCall<MulRequest, MulResponse>(
            "MathSvc", "Mul", MulRequest{7, 9}, axon::osal::Milliseconds(400));
        if (r.HasValue()) {
            const auto expected_pid = static_cast<std::uint64_t>(child);
            if (r.Value().product == 63 && r.Value().worker_pid == expected_pid &&
                r.Value().big_payload.size() == 6144U) {
                rpc_ok = true;
                break;
            }
        }
        axon::osal::SleepFor(axon::osal::Milliseconds(80));
    }

    std::uint8_t ack = 0U;
    (void)cli_res.Value().Call("MathSvc", "Shutdown", axon::core::ConstByteSpan{},
                               axon::core::ByteSpan(&ack, 1U), axon::osal::Milliseconds(1500));

    int child_rc = -1;
    const bool exited = WaitPidTimeout(child, 5000U, child_rc);
    cli_res.Value().Stop();
    pub_res.Value().Stop();
    rt.Stop();

    if (!rpc_ok || !exited || child_rc != 0) {
        std::fprintf(stderr, "[DUAL_PARENT] failed: rpc_ok=%d exited=%d child_rc=%d\n",
                     rpc_ok ? 1 : 0, exited ? 1 : 0, child_rc);
        return 1;
    }
    return 0;
}

// =================================================================================================
// 场景 2：21 独立进程跨进程扇出（1 父进程 + 20 独立子进程）
// =================================================================================================

int RunFanoutWorker(const std::string& svc_name, std::uint32_t worker_idx) {
    auto cfg = MakeIoxCommConfig(svc_name, "Fanout", "ipc_fo_w" + std::to_string(worker_idx), 1U);
    axon::comm::CommRuntime rt{};
    if (!rt.Start(cfg).HasValue()) {
        return 20;
    }

    axon::osal::Mutex mu{};
    axon::osal::ConditionVariable cv{};
    bool go_received = false;

    auto sub_res = rt.CreateSubscriber("ipc/fanout/go", [&](const axon::comm::FrameView& fv) {
        if (fv.payload.Size() == 1U && fv.payload[0] == 0xA5U) {
            axon::osal::LockGuard<axon::osal::Mutex> guard(mu);
            go_received = true;
            cv.NotifyAll();
        }
    });
    auto cli_res = rt.CreateRpcClient();
    auto pub_res = rt.CreateTypedPublisher<FanoutReady>("ipc/fanout/ready");
    if (!sub_res.HasValue() || !cli_res.HasValue() || !pub_res.HasValue()) {
        return 21;
    }

    for (int i = 0; i < 200; ++i) {
        FanoutReady ready{worker_idx, axon::osal::CurrentPid()};
        (void)pub_res.Value().Publish(ready);
        axon::osal::UniqueLock lock(mu);
        if (cv.WaitFor(lock, axon::osal::Milliseconds(30),
                       [&]() noexcept { return go_received; })) {
            break;
        }
    }

    int rc = 22;
    if (go_received) {
        for (int attempt = 0; attempt < 10; ++attempt) {
            MulRequest req{static_cast<std::int32_t>(worker_idx + 1U), 3};
            auto r = cli_res.Value().TypedCall<MulRequest, MulResponse>(
                "FanoutSvc", "Ack", req, axon::osal::Milliseconds(500));
            if (r.HasValue() &&
                r.Value().product == static_cast<std::int32_t>((worker_idx + 1U) * 3U)) {
                rc = 0;
                break;
            }
            axon::osal::SleepFor(axon::osal::Milliseconds(60));
        }
    }

    pub_res.Value().Stop();
    cli_res.Value().Stop();
    sub_res.Value().Stop();
    rt.Stop();
    return rc;
}

int RunMultiProcessFanout(const char* self_exe) {
    constexpr std::uint32_t kChildCount = 20U;
    const std::string svc_name = "IpcFo_" + std::to_string(axon::osal::CurrentPid());
    auto cfg = MakeIoxCommConfig(svc_name, "Fanout", "ipc_fo_parent", 4U);
    axon::comm::CommRuntime rt{};
    if (!rt.Start(cfg).HasValue()) {
        return 1;
    }

    axon::osal::Mutex mu{};
    axon::osal::ConditionVariable cv{};
    std::unordered_set<std::uint32_t> ready_workers{};
    std::unordered_set<std::uint64_t> distinct_peers{};
    std::uint32_t ack_count = 0U;

    auto sub_ready = rt.CreateTypedSubscriber<FanoutReady>(
        "ipc/fanout/ready", [&](const FanoutReady& msg) {
            axon::osal::LockGuard<axon::osal::Mutex> guard(mu);
            ready_workers.insert(msg.worker_idx);
            if (ready_workers.size() == kChildCount) {
                cv.NotifyAll();
            }
        });
    axon::comm::QosPolicy tp_qos{};
    tp_qos.dispatch_mode = axon::comm::DispatchMode::kThreadPool;
    auto srv_res = rt.CreateRpcServer("FanoutSvc", tp_qos);
    auto pub_go_res = rt.CreatePublisher("ipc/fanout/go");
    if (!sub_ready.HasValue() || !srv_res.HasValue() || !pub_go_res.HasValue()) {
        return 1;
    }

    auto reg = srv_res.Value().RegisterMethod("Ack", [&](axon::comm::RpcContext& ctx) {
        const auto codec = axon::serde::CodecConfig::CompactBinary();
        MulRequest req{};
        if (!axon::serde::DeserializeFrom(ctx.RequestPayload(), req, codec).HasValue()) {
            return;
        }
        {
            axon::osal::LockGuard<axon::osal::Mutex> guard(mu);
            if (ctx.PeerClientId() != 0U) {
                distinct_peers.insert(ctx.PeerClientId());
            }
            ++ack_count;
            if (ack_count >= kChildCount) {
                cv.NotifyAll();
            }
        }
        MulResponse resp{req.a * req.b, axon::osal::CurrentPid(), {}};
        std::uint8_t buf[64]{};
        auto ser = axon::serde::SerializeTo(resp, axon::core::ByteSpan(buf, sizeof(buf)), codec);
        if (ser.HasValue()) {
            (void)ctx.Reply(axon::core::ConstByteSpan(buf, ser.Value()));
        }
    });
    if (!reg.HasValue()) {
        return 1;
    }

    std::vector<pid_t> children{};
    children.reserve(kChildCount);
    for (std::uint32_t i = 0U; i < kChildCount; ++i) {
        const pid_t pid = SpawnSelf(self_exe, {"--fanout-worker", svc_name, std::to_string(i)});
        if (pid <= 0) {
            return 1;
        }
        children.push_back(pid);
    }

    {
        axon::osal::UniqueLock lock(mu);
        (void)cv.WaitFor(lock, axon::osal::Milliseconds(10000),
                         [&]() noexcept { return ready_workers.size() == kChildCount; });
    }

    const std::uint8_t go_byte = 0xA5U;
    for (int i = 0; i < 4; ++i) {
        (void)pub_go_res.Value().Publish(axon::core::ConstByteSpan(&go_byte, 1U));
        axon::osal::SleepFor(axon::osal::Milliseconds(40));
    }

    int failures = 0;
    for (pid_t pid : children) {
        int rc = -1;
        if (!WaitPidTimeout(pid, 10000U, rc) || rc != 0) {
            std::fprintf(stderr, "[FANOUT_PARENT] worker pid=%d failed rc=%d\n",
                         static_cast<int>(pid), rc);
            ++failures;
        }
    }

    if (distinct_peers.size() != kChildCount || ack_count != kChildCount) {
        std::fprintf(stderr, "[FANOUT_PARENT] distinct_peers=%zu ack_count=%u\n",
                     distinct_peers.size(), static_cast<unsigned>(ack_count));
        ++failures;
    }

    pub_go_res.Value().Stop();
    srv_res.Value().Stop();
    sub_ready.Value().Stop();
    rt.Stop();
    return failures == 0 ? 0 : 1;
}

// =================================================================================================
// 场景 3：子进程借用共享内存 Chunk 后被 SIGKILL 强杀，验证 RouDi 自动回收不泄漏
// =================================================================================================

// 对应 runtime/configs/roudi_config.toml 中 4 MiB 档位总量（16 块），全量占满以验证真实回收
constexpr std::size_t kCrashTestTierChunks = 16U;

int RunCrashLoanWorker(const std::string& svc_name, int ready_fd) {
    axon::comm::IceoryxTransportConfig iox_cfg{};
    iox_cfg.app_name = "ipc_crash_w_" + std::to_string(axon::osal::CurrentPid());
    iox_cfg.service_name = svc_name;
    iox_cfg.instance_name = "Crash";

    axon::comm::TransportCreateContext ctx{};
    ctx.iceoryx_config = &iox_cfg;
    auto tr_res = axon::comm::CreateIceoryxTransport(ctx);
    if (!tr_res.HasValue() || !tr_res.Value()->Start().HasValue()) {
        return 30;
    }

    // 占满全部 16 个 4 MiB 档 Chunk（按每 Publisher 并发上限 8 块分摊至 2 个主题）且绝不归还
    std::vector<axon::comm::LoanedBuffer> leaked{};
    leaked.reserve(kCrashTestTierChunks);
    for (std::size_t i = 0U; i < kCrashTestTierChunks; ++i) {
        const std::string topic = (i < 8U) ? "ipc/crash/big_0" : "ipc/crash/big_1";
        auto loan = tr_res.Value()->LoanSendBuffer(topic, 1024U * 1024U);
        if (!loan.HasValue()) {
            return 31;
        }
        leaked.push_back(std::move(loan.Value()));
    }
    // 确认 4 MiB 池确实已 100% 耗尽（使用第 3 个主题尝试第 17 次借用必须失败，杜绝假阳性）
    auto extra = tr_res.Value()->LoanSendBuffer("ipc/crash/big_extra", 1024U * 1024U);
    if (extra.HasValue()) {
        return 32;
    }

    if (ready_fd >= 0) {
        const char ready_byte = 'L';
        const ssize_t wr = write(ready_fd, &ready_byte, 1U);
        close(ready_fd);
        if (wr != 1) {
            return 34;
        }
    }

    // 带 15s 自退出看门狗，等待父进程 SIGKILL（防测试异常遗留孤儿进程）
    const std::uint64_t deadline = axon::osal::MonotonicNowNs() + 15000000000ULL;
    while (axon::osal::MonotonicNowNs() < deadline) {
        axon::osal::SleepFor(axon::osal::Milliseconds(50));
    }
    return 33;
}

int RunCrashReclaimTest(const char* self_exe) {
    const std::string svc_name = "IpcCrash_" + std::to_string(axon::osal::CurrentPid());
    int fds[2]{-1, -1};
    if (pipe(fds) != 0) {
        return 1;
    }
    const pid_t child = fork();
    if (child == 0) {
        close(fds[0]);
        const std::string fd_arg = std::to_string(fds[1]);
        std::vector<char*> argv{const_cast<char*>(self_exe),
                                const_cast<char*>("--crash-loan-worker"),
                                const_cast<char*>(svc_name.c_str()),
                                const_cast<char*>(fd_arg.c_str()), nullptr};
        execv(self_exe, argv.data());
        _exit(127);
    }
    close(fds[1]);
    if (child <= 0) {
        close(fds[0]);
        return 1;
    }

    char ready = 0;
    const ssize_t n = read(fds[0], &ready, 1U);
    close(fds[0]);
    if (n != 1 || ready != 'L') {
        kill(child, SIGKILL);
        int st = 0;
        waitpid(child, &st, 0);
        std::fprintf(stderr, "[CRASH_PARENT] crash worker failed to hold all chunks\n");
        return 1;
    }

    axon::comm::IceoryxTransportConfig iox_cfg{};
    iox_cfg.app_name = "ipc_crash_parent_" + std::to_string(axon::osal::CurrentPid());
    iox_cfg.service_name = svc_name;
    iox_cfg.instance_name = "Crash";
    axon::comm::TransportCreateContext ctx{};
    ctx.iceoryx_config = &iox_cfg;
    auto tr_res = axon::comm::CreateIceoryxTransport(ctx);
    if (!tr_res.HasValue() || !tr_res.Value()->Start().HasValue()) {
        kill(child, SIGKILL);
        int st = 0;
        waitpid(child, &st, 0);
        return 1;
    }

    // 在 SIGKILL 之前先验证父进程确实无法借到 1 MiB Chunk（证明 4 MiB 池已 100% 耗尽）
    auto pre_kill_loan = tr_res.Value()->LoanSendBuffer("ipc/crash/big", 1024U * 1024U);
    if (pre_kill_loan.HasValue()) {
        pre_kill_loan.Value().Abort();
        kill(child, SIGKILL);
        int st = 0;
        waitpid(child, &st, 0);
        tr_res.Value()->Stop();
        std::fprintf(stderr, "[CRASH_PARENT] expected pool exhaustion before SIGKILL\n");
        return 1;
    }

    // 模拟业务进程强杀崩溃（此时子进程持有全部 16 个未归还 Chunk）
    kill(child, SIGKILL);
    int status = 0;
    waitpid(child, &status, 0);

    // 等待 RouDi Monitoring 探测到僵尸进程并自动回收全部 16 个 Chunk（默认约 3~4s）
    bool reclaimed = false;
    for (int attempt = 0; attempt < 30; ++attempt) {
        std::vector<axon::comm::LoanedBuffer> probe{};
        probe.reserve(kCrashTestTierChunks);
        bool all_ok = true;
        for (std::size_t i = 0U; i < kCrashTestTierChunks; ++i) {
            const std::string topic = (i < 8U) ? "ipc/crash/big_0" : "ipc/crash/big_1";
            auto loan = tr_res.Value()->LoanSendBuffer(topic, 1024U * 1024U);
            if (!loan.HasValue()) {
                all_ok = false;
                break;
            }
            probe.push_back(std::move(loan.Value()));
        }
        probe.clear();
        if (all_ok) {
            reclaimed = true;
            break;
        }
        axon::osal::SleepFor(axon::osal::Milliseconds(250));
    }

    tr_res.Value()->Stop();
    if (!reclaimed) {
        std::fprintf(stderr, "[CRASH_PARENT] RouDi did not reclaim all 16 chunks after SIGKILL\n");
        return 1;
    }
    return 0;
}

// =================================================================================================
// 场景 4：RouDi 强杀崩溃后健康巡检触发单向 kReady -> kDegraded 迁移与状态监听器上报
// =================================================================================================

int RunDegradedWorker(int ready_fd) {
    iox::log::LogManager::GetLogManager().SetDefaultLogLevel(
        iox::log::LogLevel::kWarn, iox::log::LogLevelOutput::kHideLogLevel);

    axon::comm::IceoryxTransportConfig cfg{};
    cfg.app_name = "ipc_degraded_" + std::to_string(axon::osal::CurrentPid());
    cfg.service_name = "AxonIpcDeg";
    cfg.instance_name = "Degraded";
    cfg.roudi_health_check_interval_ms = 100U;

    axon::comm::TransportCreateContext ctx{};
    ctx.iceoryx_config = &cfg;
    auto tr_res = axon::comm::CreateIceoryxTransport(ctx);
    if (!tr_res.HasValue()) {
        return 60;
    }
    auto tr = std::move(tr_res.Value());

    std::atomic<bool> degraded_notified{false};
    tr->SetStateListener([&](axon::comm::EndpointState st) noexcept {
        if (st == axon::comm::EndpointState::kDegraded) {
            degraded_notified.store(true, std::memory_order_release);
        }
    });
    if (!tr->Start().HasValue() || tr->State() != axon::comm::EndpointState::kReady) {
        return 61;
    }

    if (ready_fd >= 0) {
        const char ready_byte = 'R';
        const ssize_t wr = write(ready_fd, &ready_byte, 1U);
        close(ready_fd);
        if (wr != 1) {
            tr->Stop();
            return 62;
        }
    }

    // 等待父进程 SIGKILL RouDi 后健康巡检触发单向 kReady -> kDegraded
    for (int elapsed = 0; elapsed < 3000; elapsed += 10) {
        if (degraded_notified.load(std::memory_order_acquire) &&
            tr->State() == axon::comm::EndpointState::kDegraded) {
            break;
        }
        axon::osal::SleepFor(axon::osal::Milliseconds(10));
    }

    const bool ok = degraded_notified.load(std::memory_order_acquire) &&
                    tr->State() == axon::comm::EndpointState::kDegraded;
    tr->Stop();
    // P1-1 回归：RouDi 失联后同进程再次 Start() 须快速返回 kUnavailable（不落入 iceoryx 异常）
    const auto restart_res = tr->Start();
    const bool restart_rejected =
        !restart_res.HasValue() &&
        restart_res.Error().code == axon::core::StatusCode::kUnavailable;
    return (ok && restart_rejected) ? 0 : 63;
}

int RunRouDiDegradedTest(const char* self_exe, RouDiChildGuard& roudi_guard) {
    int fds[2]{-1, -1};
    if (pipe(fds) != 0) {
        return 1;
    }
    const pid_t child = fork();
    if (child == 0) {
        close(fds[0]);
        const std::string fd_arg = std::to_string(fds[1]);
        std::vector<char*> argv{const_cast<char*>(self_exe),
                                const_cast<char*>("--degraded-worker"),
                                const_cast<char*>(fd_arg.c_str()), nullptr};
        execv(self_exe, argv.data());
        _exit(127);
    }
    close(fds[1]);
    if (child < 0) {
        close(fds[0]);
        return 1;
    }

    char ready = 0;
    struct pollfd pfd{};
    pfd.fd = fds[0];
    pfd.events = POLLIN;
    const int pr = poll(&pfd, 1U, 5000);
    const ssize_t n = (pr > 0) ? read(fds[0], &ready, 1U) : -1;
    close(fds[0]);
    if (n != 1 || ready != 'R') {
        kill(child, SIGKILL);
        int st = 0;
        waitpid(child, &st, 0);
        return 1;
    }

    // 强杀独立的 --roudi 子进程：共享内存页在 worker 进程仍保持映射，控制通道 socket 消失
    roudi_guard.KillNow();

    int rc = -1;
    if (!WaitPidTimeout(child, 5000U, rc) || rc != 0) {
        std::fprintf(stderr, "[DEGRADED_PARENT] degraded worker failed (rc=%d)\n", rc);
        return 1;
    }
    return 0;
}

}  // namespace

int main(int argc, char* argv[]) {
    if (argc >= 2 && std::strcmp(argv[1], "--roudi") == 0) {
        const int ready_fd = (argc >= 3) ? std::atoi(argv[2]) : -1;
        return RunRouDiChild(ready_fd);
    }
    if (argc >= 2 && std::strcmp(argv[1], "--no-roudi-check") == 0) {
        return RunNoRouDiCheckChild();
    }
    if (argc >= 3 && std::strcmp(argv[1], "--dual-worker") == 0) {
        return RunDualWorker(argv[2]);
    }
    if (argc >= 4 && std::strcmp(argv[1], "--fanout-worker") == 0) {
        return RunFanoutWorker(argv[2], static_cast<std::uint32_t>(std::atoi(argv[3])));
    }
    if (argc >= 3 && std::strcmp(argv[1], "--crash-loan-worker") == 0) {
        const int ready_fd = (argc >= 4) ? std::atoi(argv[3]) : -1;
        return RunCrashLoanWorker(argv[2], ready_fd);
    }
    if (argc >= 2 && std::strcmp(argv[1], "--degraded-worker") == 0) {
        const int ready_fd = (argc >= 3) ? std::atoi(argv[2]) : -1;
        return RunDegradedWorker(ready_fd);
    }

    // 场景 0（P1-3 回归）：无 RouDi 运行时，Start() 须在 <1.5s 内返回 kUnavailable 而不阻塞 60s/abort
    {
        const pid_t probe_child = SpawnSelf(argv[0], {"--no-roudi-check"});
        int rc = -1;
        if (probe_child <= 0 || !WaitPidTimeout(probe_child, 5000U, rc) || rc != 0) {
            std::fprintf(stderr, "[FAIL] no-RouDi fast-fail check failed (rc=%d)\n", rc);
            return 1;
        }
    }

    RouDiChildGuard roudi_guard(argv[0]);
    if (!roudi_guard.Valid()) {
        std::fprintf(stderr, "[FAIL] failed to launch --roudi child\n");
        return 1;
    }

    if (RunDualProcessParent(argv[0]) != 0) {
        return 1;
    }
    if (RunMultiProcessFanout(argv[0]) != 0) {
        return 1;
    }
    if (RunCrashReclaimTest(argv[0]) != 0) {
        return 1;
    }
    if (RunRouDiDegradedTest(argv[0], roudi_guard) != 0) {
        return 1;
    }

    std::printf("[PASS] axon_ipc_test (no-RouDi fast-fail + dual-process + 21-process fanout + "
                "SIGKILL 16-chunk reclaim + RouDi SIGKILL kDegraded) all passed.\n");
    return 0;
}
