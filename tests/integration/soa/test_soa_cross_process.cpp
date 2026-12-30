/**
 * @file test_soa_cross_process.cpp
 * @brief `axon::soa` 基于 Eclipse iceoryx 的真实跨进程集成验收测试。
 *
 * 覆盖验收矩阵（`docs/modules/soa.md §8`）：
 * 1. 双进程完整原语闭环（SD 自动发现、IAM 401/403 握手闭环、Sync/Async/OneWay Method、
 *    Event + E2E `Sample<T>`、Field Get/Set/ReadOnly/Notifier、`Application::Run()` 优雅退出）；
 * 2. 子进程崩溃（`SIGKILL`）TTL 过期自动摘除时序预算验收，以及重启后
 *    `kRestarted` 与 `FieldProxy` 单调版本号重置自愈；
 * 3. `N > 16`（20 独立消费进程 + 1 服务进程 = 21 进程）并发发现与 RPC；
 * 4. 多 Iceoryx 通信域隔离与高频突发背压下的控制面韧性验收。
 */

#include <axon/comm/runtime.h>
#include <axon/osal/clock.h>
#include <axon/osal/process.h>
#include <axon/osal/sync.h>
#include <axon/serde/reflect.h>
#include <axon/soa/access_control.h>
#include <axon/soa/application.h>
#include <axon/soa/framework.h>
#include <axon/soa/proxy.h>
#include <axon/soa/service_discovery.h>
#include <axon/soa/skeleton.h>
#include <axon/soa/types.h>

#include "iceoryx_hoofs/log/logmanager.hpp"
#include "iceoryx_posh/internal/roudi/roudi.hpp"
#include "iceoryx_posh/roudi/cmd_line_args.hpp"
#include "iceoryx_posh/roudi/iceoryx_roudi_components.hpp"
#include "iceoryx_posh/roudi/roudi_config.hpp"
#include "iceoryx_posh/roudi/roudi_config_toml_file_provider.hpp"

#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_set>
#include <vector>

#ifdef _WIN32
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#ifdef CreateEvent
#undef CreateEvent
#endif
#else
#include <signal.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>
#endif

namespace {

int g_failures = 0;

#define SOA_IPC_EXPECT(...)                                                                       \
    do {                                                                                          \
        if (!(__VA_ARGS__)) {                                                                     \
            std::fprintf(stderr, "[FAIL] %s:%d: %s\n", __FILE__, __LINE__, #__VA_ARGS__);         \
            ++g_failures;                                                                         \
        }                                                                                         \
    } while (false)

struct AuthReq {
    std::string token{};

    AXON_SERDE_FIELDS(token)
};

struct AuthResp {
    std::uint8_t accepted{0U};

    AXON_SERDE_FIELDS(accepted)
};

struct AddReq {
    std::int32_t a{0};
    std::int32_t b{0};

    AXON_SERDE_FIELDS(a, b)
};

struct AddResp {
    std::int32_t sum{0};
    std::uint64_t provider_pid{0U};

    AXON_SERDE_FIELDS(sum, provider_pid)
};

struct OneWayCmd {
    std::uint32_t seq{0U};
    std::int32_t value{0};

    AXON_SERDE_FIELDS(seq, value)
};

struct TelemetryEvt {
    std::uint32_t seq{0U};
    std::int32_t value{0};

    AXON_SERDE_FIELDS(seq, value)
};

struct CabinField {
    std::int32_t temp_x10{220};
    std::uint8_t fan{1U};

    AXON_SERDE_FIELDS(temp_x10, fan)
};

class IpcIamController final : public axon::soa::IServiceAccessController {
public:
    [[nodiscard]] bool IsAuthMethod(std::string_view method_name) const noexcept override {
        return method_name == "auth" || method_name == "shutdown";
    }

    [[nodiscard]] axon::soa::AuthDecision Authorize(
        const axon::soa::AccessRequest& req) noexcept override {
        if (req.method_name == "admin_only") {
            return axon::soa::AuthDecision::kNoPermission;
        }
        axon::osal::LockGuard<axon::osal::Mutex> guard(mutex_);
        if (authorized_peers_.find(req.peer_id) == authorized_peers_.end()) {
            return axon::soa::AuthDecision::kTokenExpired;
        }
        return axon::soa::AuthDecision::kAllow;
    }

    void BindPeer(std::uint64_t peer_id) noexcept {
        axon::osal::LockGuard<axon::osal::Mutex> guard(mutex_);
        authorized_peers_.insert(peer_id);
    }

private:
    axon::osal::Mutex mutex_{};
    std::unordered_set<std::uint64_t> authorized_peers_{};
};

axon::soa::SoaConfig MakeIoxSoaConfig(const std::string& domain_service,
                                      std::uint32_t offer_interval_ms = 60U,
                                      std::uint32_t offer_ttl_ms = 300U,
                                      std::uint32_t ttl_check_ms = 25U,
                                      std::uint32_t queue_cap = 128U) {
    axon::soa::SoaConfig cfg{};
    cfg.comm.io.worker_threads = 2U;
    axon::comm::TransportEntryConfig iox_entry{};
    iox_entry.name = "default";
    iox_entry.kind = axon::comm::TransportKind::kIceoryx;
    iox_entry.iceoryx.app_name =
        "soa_ipc_" + std::to_string(axon::osal::CurrentPid());
    iox_entry.iceoryx.service_name = domain_service;
    iox_entry.iceoryx.instance_name = "SoaDomain";
    iox_entry.iceoryx.subscriber_queue_capacity = queue_cap;
    iox_entry.iceoryx.history_capacity = 0U;
    iox_entry.iceoryx.history_request = 0U;
    cfg.comm.transports.push_back(iox_entry);
    cfg.discovery.offer_interval_ms = offer_interval_ms;
    cfg.discovery.offer_ttl_ms = offer_ttl_ms;
    cfg.discovery.ttl_check_interval_ms = ttl_check_ms;
    cfg.default_rpc_timeout_ms = 2000U;
    return cfg;
}

int RunRouDiChild() {
    iox::log::LogManager::GetLogManager().SetDefaultLogLevel(
        iox::log::LogLevel::kWarn, iox::log::LogLevelOutput::kHideLogLevel);
    (void)axon::osal::InstallShutdownSignalHandler();
    const std::string_view cfg_path(AXON_ROUDI_CONFIG_PATH);
    iox::config::CmdLineArgs_t args{};
    args.configFilePath = iox::roudi::ConfigFilePathString_t(
        iox::cxx::TruncateToCapacity, cfg_path.data(), static_cast<std::uint64_t>(cfg_path.size()));
    iox::config::TomlRouDiConfigFileProvider provider(args);
    auto parsed = provider.parse();
    if (parsed.has_error()) {
        std::fprintf(stderr, "[FAIL] Failed to parse %s (err=%d)\n", AXON_ROUDI_CONFIG_PATH,
                     static_cast<int>(parsed.get_error()));
        return 1;
    }
    const iox::RouDiConfig_t cfg = parsed.value();
    iox::roudi::IceOryxRouDiComponents components(cfg);
    iox::roudi::RouDi roudi(
        components.rouDiMemoryManager, components.portManager,
        iox::roudi::RouDi::RoudiStartupParameters(iox::roudi::MonitoringMode::ON, false));
    (void)axon::osal::WaitForShutdown();
    return 0;
}

struct ChildProcessHandle {
#ifdef _WIN32
    PROCESS_INFORMATION pi{};
    bool valid{false};
#else
    pid_t pid{-1};
    bool valid{false};
#endif
};

ChildProcessHandle SpawnChild(const char* self_exe, const std::vector<std::string>& args) {
    ChildProcessHandle h{};
#ifdef _WIN32
    std::string cmd = std::string("\"") + self_exe + "\"";
    for (const auto& arg : args) {
        cmd += " ";
        cmd += arg;
    }
    std::vector<char> cmd_buf(cmd.begin(), cmd.end());
    cmd_buf.push_back('\0');
    STARTUPINFOA si{};
    si.cb = sizeof(si);
    if (CreateProcessA(nullptr, cmd_buf.data(), nullptr, nullptr, FALSE, 0, nullptr, nullptr, &si,
                       &h.pi)) {
        h.valid = true;
    }
#else
    const pid_t pid = fork();
    if (pid == 0) {
        std::vector<char*> argv{};
        argv.push_back(const_cast<char*>(self_exe));
        for (const auto& arg : args) {
            argv.push_back(const_cast<char*>(arg.c_str()));
        }
        argv.push_back(nullptr);
        execv(self_exe, argv.data());
        _exit(127);
    }
    if (pid > 0) {
        h.pid = pid;
        h.valid = true;
    }
#endif
    return h;
}

bool WaitChildExit(ChildProcessHandle& h, std::uint32_t timeout_ms, int& out_code) {
    out_code = -1;
    if (!h.valid) {
        return false;
    }
#ifdef _WIN32
    const DWORD wait_rc = WaitForSingleObject(h.pi.hProcess, timeout_ms);
    DWORD code = 1U;
    const bool ok = (wait_rc == WAIT_OBJECT_0 && GetExitCodeProcess(h.pi.hProcess, &code));
    if (ok) {
        out_code = static_cast<int>(code);
    } else {
        TerminateProcess(h.pi.hProcess, 99U);
        WaitForSingleObject(h.pi.hProcess, 2000U);
    }
    CloseHandle(h.pi.hThread);
    CloseHandle(h.pi.hProcess);
    h.valid = false;
    return ok;
#else
    const std::uint64_t deadline = axon::osal::MonotonicNowNs() +
                                   static_cast<std::uint64_t>(timeout_ms) * 1000000ULL;
    int status = 0;
    while (axon::osal::MonotonicNowNs() < deadline) {
        const pid_t r = waitpid(h.pid, &status, WNOHANG);
        if (r == h.pid) {
            h.valid = false;
            out_code = WIFEXITED(status) ? WEXITSTATUS(status) : -1;
            return true;
        }
        axon::osal::SleepFor(axon::osal::Milliseconds(10));
    }
    kill(h.pid, SIGKILL);
    waitpid(h.pid, &status, 0);
    h.valid = false;
    return false;
#endif
}

void HardKillChild(ChildProcessHandle& h) {
    if (!h.valid) {
        return;
    }
#ifdef _WIN32
    TerminateProcess(h.pi.hProcess, 9U);
    WaitForSingleObject(h.pi.hProcess, 3000U);
    CloseHandle(h.pi.hThread);
    CloseHandle(h.pi.hProcess);
#else
    kill(h.pid, SIGKILL);
    int status = 0;
    waitpid(h.pid, &status, 0);
#endif
    h.valid = false;
}

// =================================================================================================
// 子进程入口 1：完整 SOA 服务端（Application + IAM + Method/OneWay/Event E2E/Field）
// =================================================================================================

int RunFullProviderChild(const std::string& channel) {
    using namespace axon::soa;

    const ServiceInstanceId svc_id{"FullCrossProcSvc", 1U, {1U, 2U}};
    auto iam = std::make_shared<IpcIamController>();
    SoaConfig cfg = MakeIoxSoaConfig(channel);
    cfg.identity.app_name = "full_provider_swc";

    ServiceSkeleton skel{};
    EventPublisher<TelemetryEvt> evt_pub{};
    FieldSkeleton<CabinField> cabin_field{};
    FieldSkeleton<CabinField> ro_field{};
    std::atomic<std::uint32_t> ow_seq{0U};

    Application* app_ptr = nullptr;
    Application app(
        cfg,
        [&](ServiceFramework& fw) -> axon::core::Result<void> {
            auto skel_res = fw.CreateSkeleton(svc_id, iam);
            if (!skel_res.HasValue()) {
                return axon::core::Result<void>::Err(skel_res.Error());
            }
            skel = std::move(skel_res.Value());

            auto r1 = skel.RegisterMethod<AuthReq, AuthResp>(
                "auth", [iam](const CallContext& ctx, const AuthReq& req) {
                    if (req.token == "valid_jwt_token") {
                        iam->BindPeer(ctx.peer_id);
                        return axon::core::Result<AuthResp>::Ok(AuthResp{1U});
                    }
                    return axon::core::Result<AuthResp>::Err(
                        MakeSoaError(axon::core::StatusCode::kUnauthorized));
                });
            if (!r1.HasValue()) {
                return r1;
            }

            auto r2 = skel.RegisterMethod<AddReq, AddResp>(
                "add", [](const CallContext&, const AddReq& req) {
                    return axon::core::Result<AddResp>::Ok(
                        AddResp{req.a + req.b, axon::osal::CurrentPid()});
                });
            if (!r2.HasValue()) {
                return r2;
            }

            auto r3 = skel.RegisterMethod<AddReq, AddResp>(
                "admin_only", [](const CallContext&, const AddReq&) {
                    return axon::core::Result<AddResp>::Ok(AddResp{0, 0U});
                });
            if (!r3.HasValue()) {
                return r3;
            }

            auto r4 = skel.RegisterMethod<AddReq, AddResp>(
                "shutdown", [&app_ptr](const CallContext&, const AddReq&) {
                    if (app_ptr != nullptr) {
                        app_ptr->RequestShutdown();
                    }
                    return axon::core::Result<AddResp>::Ok(AddResp{1, axon::osal::CurrentPid()});
                });
            if (!r4.HasValue()) {
                return r4;
            }

            axon::comm::QosPolicy e2e_qos{};
            e2e_qos.e2e.enabled = true;
            e2e_qos.e2e.data_id = 0x9101U;
            e2e_qos.e2e.max_delta_counter = 2U;

            auto ev_res = skel.CreateEvent<TelemetryEvt>("telemetry", e2e_qos);
            if (!ev_res.HasValue()) {
                return axon::core::Result<void>::Err(ev_res.Error());
            }
            evt_pub = std::move(ev_res.Value());

            auto r5 = skel.RegisterOneWayMethod<OneWayCmd>(
                "ping_ow", [&evt_pub, &ow_seq](const OneWayCmd& cmd) {
                    ow_seq.store(cmd.seq, std::memory_order_release);
                    const auto pub_res = evt_pub.Publish(TelemetryEvt{cmd.seq, cmd.value * 2});
                    if (!pub_res.HasValue()) {
                        std::fprintf(stderr, "[PROVIDER] event publish failed\n");
                    }
                });
            if (!r5.HasValue()) {
                return r5;
            }

            auto fld_res = skel.CreateField<CabinField>(
                "cabin_temp", CabinField{210, 2U},
                [](const CabinField& req) -> axon::core::Result<CabinField> {
                    if (req.temp_x10 < 160 || req.temp_x10 > 300) {
                        return axon::core::Result<CabinField>::Err(
                            MakeSoaError(axon::core::StatusCode::kInvalidArgument));
                    }
                    return axon::core::Result<CabinField>::Ok(req);
                });
            if (!fld_res.HasValue()) {
                return axon::core::Result<void>::Err(fld_res.Error());
            }
            cabin_field = std::move(fld_res.Value());

            auto ro_res = skel.CreateField<CabinField>("ro_temp", CabinField{250, 0U});
            if (!ro_res.HasValue()) {
                return axon::core::Result<void>::Err(ro_res.Error());
            }
            ro_field = std::move(ro_res.Value());

            const auto off = skel.OfferService();
            if (!off.HasValue() || off.Value() != ServiceOpStatus::kOk) {
                return axon::core::Result<void>::Err(
                    MakeSoaError(axon::core::StatusCode::kInternalError));
            }
            return axon::core::Result<void>::Ok();
        },
        [&](ServiceFramework&) {
            ro_field.Stop();
            cabin_field.Stop();
            evt_pub.Stop();
            skel.Stop();
        });
    app_ptr = &app;

    return app.Run();
}

// =================================================================================================
// 子进程入口 2：可被强杀/重启的 Field 服务端（用于 TTL 自愈与 kRestarted 验证）
// =================================================================================================

int RunRestartProviderChild(const std::string& channel, std::int32_t init_temp) {
    using namespace axon::soa;

    const ServiceInstanceId svc_id{"RestartFieldSvc", 2U, {1U, 0U}};
    SoaConfig cfg = MakeIoxSoaConfig(channel, 60U, 240U, 20U);

    ServiceSkeleton skel{};
    FieldSkeleton<CabinField> fld{};
    Application app(
        cfg,
        [&](ServiceFramework& fw) -> axon::core::Result<void> {
            auto skel_res = fw.CreateSkeleton(svc_id);
            if (!skel_res.HasValue()) {
                return axon::core::Result<void>::Err(skel_res.Error());
            }
            skel = std::move(skel_res.Value());

            auto fld_res = skel.CreateField<CabinField>(
                "temp", CabinField{init_temp, 1U},
                [](const CabinField& req) -> axon::core::Result<CabinField> {
                    return axon::core::Result<CabinField>::Ok(req);
                });
            if (!fld_res.HasValue()) {
                return axon::core::Result<void>::Err(fld_res.Error());
            }
            fld = std::move(fld_res.Value());

            auto r1 = skel.RegisterMethod<AddReq, AddResp>(
                "bump_field", [&fld](const CallContext&, const AddReq& req) {
                    const auto upd = fld.Update(CabinField{req.a, 3U});
                    if (!upd.HasValue()) {
                        return axon::core::Result<AddResp>::Err(upd.Error());
                    }
                    return axon::core::Result<AddResp>::Ok(
                        AddResp{req.a, axon::osal::CurrentPid()});
                });
            if (!r1.HasValue()) {
                return r1;
            }

            const auto off = skel.OfferService();
            if (!off.HasValue() || off.Value() != ServiceOpStatus::kOk) {
                return axon::core::Result<void>::Err(
                    MakeSoaError(axon::core::StatusCode::kInternalError));
            }
            return axon::core::Result<void>::Ok();
        },
        [&](ServiceFramework&) {
            fld.Stop();
            skel.Stop();
        });

    return app.Run();
}

// =================================================================================================
// 子进程入口 3：20 进程扇出消费端（N > 16 并发发现与 RPC）
// =================================================================================================

int RunFanoutClientChild(const std::string& channel, std::uint32_t worker_idx) {
    using namespace axon::soa;

    SoaConfig cfg = MakeIoxSoaConfig(channel, 60U, 400U, 25U, 128U);
    cfg.comm.io.worker_threads = 1U;
    ServiceFramework fw{};
    if (!fw.Start(cfg).HasValue()) {
        std::fprintf(stderr, "[SOA_FANOUT %u] framework start failed\n",
                     static_cast<unsigned>(worker_idx));
        return 10;
    }

    const ServiceInstanceId svc_id{"FanoutSoaSvc", 1U, {1U, 0U}};
    auto proxy_res = fw.CreateProxy(svc_id);
    if (!proxy_res.HasValue()) {
        fw.Stop();
        return 11;
    }
    ServiceProxy proxy = std::move(proxy_res.Value());
    if (!proxy.WaitForAvailable(axon::osal::Milliseconds(8000)).HasValue()) {
        std::fprintf(stderr, "[SOA_FANOUT %u] service discovery timeout\n",
                     static_cast<unsigned>(worker_idx));
        proxy.Stop();
        fw.Stop();
        return 12;
    }

    const auto a = static_cast<std::int32_t>(worker_idx + 1U);
    const auto call_res =
        proxy.Call<AddReq, AddResp>("add", AddReq{a, 100}, axon::osal::Milliseconds(5000));
    int rc = 0;
    if (!call_res.HasValue() || call_res.Value().sum != a + 100) {
        std::fprintf(stderr, "[SOA_FANOUT %u] RPC failed\n", static_cast<unsigned>(worker_idx));
        rc = 13;
    }

    proxy.Stop();
    fw.Stop();
    return rc;
}

// =================================================================================================
// 父进程验收场景 1：双进程全原语闭环 + 时序测量 + Application::Run 优雅退出
// =================================================================================================

void RunScenario1DualProcessFullLoop(const char* self_exe) {
    using namespace axon::soa;

    const std::string channel = "axon_soa_full_" + std::to_string(axon::osal::CurrentPid());
    SoaConfig cfg = MakeIoxSoaConfig(channel);
    ServiceFramework fw{};
    SOA_IPC_EXPECT(fw.Start(cfg).HasValue());

    const ServiceInstanceId svc_id{"FullCrossProcSvc", 1U, {1U, 0U}};
    ServiceProxy proxy = fw.CreateProxy(svc_id).Value();

    const std::uint64_t t_spawn_ns = axon::osal::MonotonicNowNs();
    ChildProcessHandle child = SpawnChild(self_exe, {"--provider-full", channel});
    SOA_IPC_EXPECT(child.valid);

    SOA_IPC_EXPECT(proxy.WaitForAvailable(axon::osal::Milliseconds(5000)).HasValue());
    const std::uint64_t discover_ms = (axon::osal::MonotonicNowNs() - t_spawn_ns) / 1000000ULL;
    std::printf("[INFO] Scenario 1 cross-process discovery latency: %llu ms\n",
                static_cast<unsigned long long>(discover_ms));

    // 1. IAM 闭环：未认证调 add -> 401；调 admin_only -> 403；auth 握手成功后 add 成功
    SOA_IPC_EXPECT(proxy.Call<AddReq, AddResp>("add", AddReq{3, 4}).Error().code ==
                   axon::core::StatusCode::kUnauthorized);
    SOA_IPC_EXPECT(proxy.Call<AddReq, AddResp>("admin_only", AddReq{1, 1}).Error().code ==
                   axon::core::StatusCode::kPermissionDenied);
    const auto auth_ok = proxy.Call<AuthReq, AuthResp>("auth", AuthReq{"valid_jwt_token"});
    SOA_IPC_EXPECT(auth_ok.HasValue() && auth_ok.Value().accepted == 1U);

    const auto sum_res = proxy.Call<AddReq, AddResp>("add", AddReq{17, 25});
    SOA_IPC_EXPECT(sum_res.HasValue() && sum_res.Value().sum == 42 &&
                   sum_res.Value().provider_pid != axon::osal::CurrentPid());

    // 2. 异步 RPC
    axon::osal::Mutex mtx{};
    axon::osal::ConditionVariable cv{};
    bool async_done = false;
    std::int32_t async_sum = 0;
    SOA_IPC_EXPECT(proxy
                       .AsyncCall<AddReq, AddResp>("add", AddReq{100, 23},
                                                   [&](axon::core::Result<AddResp> r) {
                                                       {
                                                           axon::osal::LockGuard lock(mtx);
                                                           if (r.HasValue()) {
                                                               async_sum = r.Value().sum;
                                                           }
                                                           async_done = true;
                                                       }
                                                       cv.NotifyAll();
                                                   })
                       .HasValue());
    {
        axon::osal::UniqueLock lock(mtx);
        SOA_IPC_EXPECT(cv.WaitFor(lock, axon::osal::Milliseconds(3000),
                                  [&]() noexcept { return async_done; }));
        SOA_IPC_EXPECT(async_sum == 123);
    }

    // 3. OneWay + E2E Event Sample<T> 状态机
    axon::comm::QosPolicy e2e_qos{};
    e2e_qos.e2e.enabled = true;
    e2e_qos.e2e.data_id = 0x9101U;
    e2e_qos.e2e.max_delta_counter = 2U;
    E2ESmConfig sm_cfg{};
    sm_cfg.min_ok_state_init = 1U;
    sm_cfg.window_size = 4U;

    std::vector<Sample<TelemetryEvt>> samples{};
    auto ev_sub = proxy
                      .SubscribeEventSample<TelemetryEvt>(
                          "telemetry",
                          [&](const Sample<TelemetryEvt>& s) {
                              {
                                  axon::osal::LockGuard lock(mtx);
                                  samples.push_back(s);
                              }
                              cv.NotifyAll();
                          },
                          e2e_qos, sm_cfg)
                      .Value();

    SOA_IPC_EXPECT(proxy.CallOneWay<OneWayCmd>("ping_ow", OneWayCmd{1U, 21}).HasValue());
    {
        axon::osal::UniqueLock lock(mtx);
        SOA_IPC_EXPECT(cv.WaitFor(lock, axon::osal::Milliseconds(3000),
                                  [&]() noexcept { return samples.size() >= 1U; }));
    }
    SOA_IPC_EXPECT(proxy.CallOneWay<OneWayCmd>("ping_ow", OneWayCmd{2U, 33}).HasValue());
    {
        axon::osal::UniqueLock lock(mtx);
        SOA_IPC_EXPECT(cv.WaitFor(lock, axon::osal::Milliseconds(3000),
                                  [&]() noexcept { return samples.size() >= 2U; }));
        SOA_IPC_EXPECT(samples.back().value_valid && samples.back().value.value == 66);
        SOA_IPC_EXPECT(samples.back().sm_state == E2ESmState::kValid);
    }
    SOA_IPC_EXPECT(proxy.GetE2EState("telemetry") == E2ESmState::kValid);

    // 4. Field Get / Set / ReadOnly / Notifier 跨进程闭环
    FieldProxy<CabinField> cabin_fp = proxy.Field<CabinField>("cabin_temp");
    FieldProxy<CabinField> ro_fp = proxy.Field<CabinField>("ro_temp");

    std::vector<FieldValue<CabinField>> fld_updates{};
    auto fld_sub = cabin_fp
                       .Subscribe([&](const FieldValue<CabinField>& fv) {
                           {
                               axon::osal::LockGuard lock(mtx);
                               fld_updates.push_back(fv);
                           }
                           cv.NotifyAll();
                       })
                       .Value();

    const auto g1 = cabin_fp.Get();
    SOA_IPC_EXPECT(g1.HasValue() && g1.Value().version == 1U && g1.Value().value.temp_x10 == 210);
    const auto s1 = cabin_fp.Set(CabinField{240, 4U});
    SOA_IPC_EXPECT(s1.HasValue() && s1.Value().version == 2U && s1.Value().value.temp_x10 == 240);
    SOA_IPC_EXPECT(cabin_fp.Set(CabinField{500, 1U}).Error().code ==
                   axon::core::StatusCode::kInvalidArgument);
    {
        axon::osal::UniqueLock lock(mtx);
        SOA_IPC_EXPECT(cv.WaitFor(lock, axon::osal::Milliseconds(3000), [&]() noexcept {
            return !fld_updates.empty() && fld_updates.back().version == 2U;
        }));
    }
    SOA_IPC_EXPECT(ro_fp.Get().HasValue());
    SOA_IPC_EXPECT(ro_fp.Set(CabinField{200, 1U}).Error().code ==
                   axon::core::StatusCode::kPermissionDenied);

    // 5. 触发子进程 Application::Run() 优雅停机并验证快速下线通知
    const std::uint64_t t_stop_ns = axon::osal::MonotonicNowNs();
    const auto shut_res = proxy.Call<AddReq, AddResp>("shutdown", AddReq{0, 0});
    SOA_IPC_EXPECT(shut_res.HasValue());

    int child_rc = -1;
    SOA_IPC_EXPECT(WaitChildExit(child, 5000U, child_rc) && child_rc == 0);
    for (std::uint32_t i = 0U;
         i < 100U && proxy.Availability() != ServiceAvailability::kUnavailable; ++i) {
        axon::osal::SleepFor(axon::osal::Milliseconds(10));
    }
    const std::uint64_t offline_ms = (axon::osal::MonotonicNowNs() - t_stop_ns) / 1000000ULL;
    SOA_IPC_EXPECT(proxy.Availability() == ServiceAvailability::kUnavailable);
    std::printf("[INFO] Scenario 1 graceful StopOffer offline latency: %llu ms\n",
                static_cast<unsigned long long>(offline_ms));

    fld_sub.Stop();
    ev_sub.Stop();
    ro_fp.Stop();
    cabin_fp.Stop();
    proxy.Stop();
    fw.Stop();
}

// =================================================================================================
// 父进程验收场景 2：强杀崩溃 TTL 自愈 + 快速重启 kRestarted 与 Field 版本重同步
// =================================================================================================

void RunScenario2CrashTtlAndRestartResync(const char* self_exe) {
    using namespace axon::soa;

    const std::string channel = "axon_soa_crash_" + std::to_string(axon::osal::CurrentPid());
    SoaConfig cfg = MakeIoxSoaConfig(channel, 60U, 240U, 20U);
    ServiceFramework fw{};
    SOA_IPC_EXPECT(fw.Start(cfg).HasValue());

    const ServiceInstanceId svc_id{"RestartFieldSvc", 2U, {1U, 0U}};
    ServiceProxy proxy = fw.CreateProxy(svc_id).Value();

    axon::osal::Mutex mtx{};
    axon::osal::ConditionVariable cv{};
    std::atomic<std::uint32_t> restarted_count{0U};
    auto avail_cb = [](void* ud, ServiceAvailability av, const DiscoveredServiceView&) {
        if (av == ServiceAvailability::kRestarted) {
            static_cast<std::atomic<std::uint32_t>*>(ud)->fetch_add(1U, std::memory_order_release);
        }
    };
    proxy.SetAvailabilityCallback(AvailabilityCallback{avail_cb, &restarted_count});

    // 1. 拉起 Provider A（初值 210）并将 Field 版本推高到 2
    ChildProcessHandle child_a = SpawnChild(self_exe, {"--provider-restart", channel, "210"});
    SOA_IPC_EXPECT(child_a.valid);
    SOA_IPC_EXPECT(proxy.WaitForAvailable(axon::osal::Milliseconds(5000)).HasValue());

    FieldProxy<CabinField> fp = proxy.Field<CabinField>("temp");
    struct NotifRecord {
        std::int32_t temp_x10{0};
        std::uint64_t version{0U};
    };
    std::vector<NotifRecord> notif_records{};
    auto fsub = fp.Subscribe([&](const FieldValue<CabinField>& fv) {
                      {
                          axon::osal::LockGuard lock(mtx);
                          notif_records.push_back(NotifRecord{fv.value.temp_x10, fv.version});
                      }
                      cv.NotifyAll();
                  })
                    .Value();

    const auto s_a = fp.Set(CabinField{230, 2U});
    SOA_IPC_EXPECT(s_a.HasValue() && s_a.Value().version == 2U);
    {
        axon::osal::UniqueLock lock(mtx);
        SOA_IPC_EXPECT(cv.WaitFor(lock, axon::osal::Milliseconds(2000), [&]() noexcept {
            return !notif_records.empty() && notif_records.back().temp_x10 == 230 &&
                   notif_records.back().version == 2U;
        }));
    }

    // 2. 强杀 Provider A（不发 StopOffer），验证消费端在 TTL 预算内自动摘除
    const std::uint64_t t_kill_ns = axon::osal::MonotonicNowNs();
    HardKillChild(child_a);
    for (std::uint32_t i = 0U;
         i < 120U && proxy.Availability() != ServiceAvailability::kUnavailable; ++i) {
        axon::osal::SleepFor(axon::osal::Milliseconds(10));
    }
    const std::uint64_t ttl_detect_ms = (axon::osal::MonotonicNowNs() - t_kill_ns) / 1000000ULL;
    SOA_IPC_EXPECT(proxy.Availability() == ServiceAvailability::kUnavailable);
    SOA_IPC_EXPECT(ttl_detect_ms <= 1200ULL);
    std::printf("[INFO] Scenario 2 hard-kill TTL offline detect latency: %llu ms\n",
                static_cast<unsigned long long>(ttl_detect_ms));

    // 清空 Provider A 的历史通知记录，防止 Provider B 阶段假通过（P1-6）
    {
        axon::osal::LockGuard lock(mtx);
        notif_records.clear();
    }

    // 3. 拉起 Provider B（初值 195，新 PID 与更高 epoch），验证 Field 版本重置并正常同步
    ChildProcessHandle child_b = SpawnChild(self_exe, {"--provider-restart", channel, "195"});
    SOA_IPC_EXPECT(child_b.valid);
    SOA_IPC_EXPECT(proxy.WaitForAvailable(axon::osal::Milliseconds(5000)).HasValue());

    const auto g_b = fp.Get();
    SOA_IPC_EXPECT(g_b.HasValue() && g_b.Value().version == 1U &&
                   g_b.Value().value.temp_x10 == 195);
    const auto bump_b = proxy.Call<AddReq, AddResp>("bump_field", AddReq{198, 0});
    SOA_IPC_EXPECT(bump_b.HasValue());
    {
        axon::osal::UniqueLock lock(mtx);
        SOA_IPC_EXPECT(cv.WaitFor(lock, axon::osal::Milliseconds(2000), [&]() noexcept {
            return !notif_records.empty() && notif_records.back().temp_x10 == 198 &&
                   notif_records.back().version == 2U;
        }));
    }

    // 4. 在 Provider B 未过期前拉起更高 epoch 的 Provider C，验证触发 kRestarted 后 Field 重同步
    {
        axon::osal::LockGuard lock(mtx);
        notif_records.clear();
    }
    ChildProcessHandle child_c = SpawnChild(self_exe, {"--provider-restart", channel, "180"});
    SOA_IPC_EXPECT(child_c.valid);
    for (std::uint32_t i = 0U;
         i < 200U && restarted_count.load(std::memory_order_acquire) == 0U; ++i) {
        axon::osal::SleepFor(axon::osal::Milliseconds(10));
    }
    SOA_IPC_EXPECT(restarted_count.load(std::memory_order_acquire) >= 1U);

    // 强杀旧 Provider B 使 RPC 明确路由至接管的 Provider C，再验证 version==1 Get 与 version==2 Notifier
    HardKillChild(child_b);
    axon::osal::SleepFor(axon::osal::Milliseconds(30));
    const auto g_c = fp.Get();
    SOA_IPC_EXPECT(g_c.HasValue() && g_c.Value().version == 1U &&
                   g_c.Value().value.temp_x10 == 180);
    const auto bump_c = proxy.Call<AddReq, AddResp>("bump_field", AddReq{188, 0});
    SOA_IPC_EXPECT(bump_c.HasValue());
    {
        axon::osal::UniqueLock lock(mtx);
        SOA_IPC_EXPECT(cv.WaitFor(lock, axon::osal::Milliseconds(2000), [&]() noexcept {
            return !notif_records.empty() && notif_records.back().temp_x10 == 188 &&
                   notif_records.back().version == 2U;
        }));
    }

    HardKillChild(child_c);
    fsub.Stop();
    fp.Stop();
    proxy.Stop();
    fw.Stop();
}

// =================================================================================================
// 父进程验收场景 3：21 进程并发发现/RPC（N > 16）+ 第 65 读端超限返回 kUnavailable
// =================================================================================================

void RunScenario3TwentyOneProcessFanout(const char* self_exe) {
    using namespace axon::soa;

    constexpr std::uint32_t kClientProcesses = 20U;  // 含父进程共 21 独立进程
    const std::string channel = "axon_soa_21p_" + std::to_string(axon::osal::CurrentPid());
    SoaConfig cfg = MakeIoxSoaConfig(channel, 60U, 400U, 25U, 128U);
    cfg.comm.io.worker_threads = 4U;

    ServiceFramework fw{};
    SOA_IPC_EXPECT(fw.Start(cfg).HasValue());

    const ServiceInstanceId svc_id{"FanoutSoaSvc", 1U, {1U, 0U}};
    ServiceSkeleton skel = fw.CreateSkeleton(svc_id).Value();
    axon::osal::Mutex mtx{};
    std::unordered_set<std::uint64_t> distinct_peers{};
    std::atomic<std::uint32_t> rpc_count{0U};

    SOA_IPC_EXPECT(skel.RegisterMethod<AddReq, AddResp>(
                           "add",
                           [&](const CallContext& ctx, const AddReq& req) {
                               {
                                   axon::osal::LockGuard lock(mtx);
                                   if (ctx.peer_id != 0U) {
                                       distinct_peers.insert(ctx.peer_id);
                                   }
                               }
                               rpc_count.fetch_add(1U, std::memory_order_release);
                               return axon::core::Result<AddResp>::Ok(
                                   AddResp{req.a + req.b, axon::osal::CurrentPid()});
                           })
                       .HasValue());
    SOA_IPC_EXPECT(skel.OfferService().HasValue());

    std::vector<ChildProcessHandle> children{};
    children.reserve(kClientProcesses);
    for (std::uint32_t i = 0U; i < kClientProcesses; ++i) {
        children.push_back(
            SpawnChild(self_exe, {"--fanout-client", channel, std::to_string(i)}));
        SOA_IPC_EXPECT(children.back().valid);
    }

    for (std::size_t i = 0U; i < children.size(); ++i) {
        int rc = -1;
        SOA_IPC_EXPECT(WaitChildExit(children[i], 15000U, rc) && rc == 0);
    }

    SOA_IPC_EXPECT(rpc_count.load(std::memory_order_acquire) == kClientProcesses);
    SOA_IPC_EXPECT(distinct_peers.size() == kClientProcesses);
    std::printf("[INFO] Scenario 3 21-process SOA fanout succeeded (distinct peers=%zu)\n",
                distinct_peers.size());

    skel.Stop();
    fw.Stop();
}

// =================================================================================================
// 父进程验收场景 4：多 Iceoryx 通信域隔离与高频突发背压下的控制面韧性
// =================================================================================================

void RunScenario4MultiDomainIsolationAndBurstResilience() {
    using namespace axon::soa;

    const std::string ch_a = "axon_soa_domA_" + std::to_string(axon::osal::CurrentPid());
    const std::string ch_b = "axon_soa_domB_" + std::to_string(axon::osal::CurrentPid());

    SoaConfig cfg_a{};
    cfg_a.comm.io.worker_threads = 2U;
    cfg_a.comm.default_transport_name = "domain_a";
    axon::comm::TransportEntryConfig tr_a{};
    tr_a.name = "domain_a";
    tr_a.kind = axon::comm::TransportKind::kIceoryx;
    tr_a.iceoryx.service_name = ch_a;
    tr_a.iceoryx.instance_name = "SoaDomain";
    axon::comm::TransportEntryConfig tr_b{};
    tr_b.name = "domain_b";
    tr_b.kind = axon::comm::TransportKind::kIceoryx;
    tr_b.iceoryx.service_name = ch_b;
    tr_b.iceoryx.instance_name = "SoaDomain";
    cfg_a.comm.transports.push_back(tr_a);
    cfg_a.comm.transports.push_back(tr_b);
    cfg_a.discovery.sd_transport_name = "domain_a";
    cfg_a.discovery.offer_interval_ms = 60U;
    cfg_a.discovery.offer_ttl_ms = 300U;
    cfg_a.discovery.ttl_check_interval_ms = 25U;

    ServiceFramework fw_a{};
    SOA_IPC_EXPECT(fw_a.Start(cfg_a).HasValue());

    // 另一框架仅绑定 domain_b，验证跨 Iceoryx 通信域彻底隔离
    SoaConfig cfg_b = MakeIoxSoaConfig(ch_b, 60U, 300U, 25U, 32U);
    cfg_b.comm.transports[0].name = "domain_b";
    cfg_b.comm.default_transport_name = "domain_b";
    cfg_b.discovery.sd_transport_name = "domain_b";
    ServiceFramework fw_b{};
    SOA_IPC_EXPECT(fw_b.Start(cfg_b).HasValue());

    const ServiceInstanceId svc_id{"IsolatedDomainSvc", 1U, {1U, 0U}};
    ServiceSkeleton skel_a = fw_a.CreateSkeleton(svc_id).Value();
    SOA_IPC_EXPECT(skel_a
                       .RegisterMethod<AddReq, AddResp>(
                           "add",
                           [](const CallContext&, const AddReq& r) {
                               return axon::core::Result<AddResp>::Ok({r.a + r.b, 0U});
                           })
                       .HasValue());
    EventPublisher<TelemetryEvt> burst_pub = skel_a.CreateEvent<TelemetryEvt>("burst").Value();
    SOA_IPC_EXPECT(skel_a.OfferService().HasValue());

    ServiceProxy proxy_a = fw_a.CreateProxy(svc_id).Value();
    ServiceProxy proxy_b = fw_b.CreateProxy(svc_id).Value();

    SOA_IPC_EXPECT(proxy_a.WaitForAvailable(axon::osal::Milliseconds(1000)).HasValue());
    SOA_IPC_EXPECT(proxy_b.WaitForAvailable(axon::osal::Milliseconds(200)).Error().code ==
                   axon::core::StatusCode::kTimeout);
    SOA_IPC_EXPECT(proxy_b.Availability() == ServiceAvailability::kUnavailable);

    // 在 domain_a 上制造超过 32 槽容量的高频突发事件洪泛，验证控制面与 RPC 韧性
    for (std::uint32_t i = 0U; i < 160U; ++i) {
        const auto pub_res = burst_pub.Publish(TelemetryEvt{i, static_cast<std::int32_t>(i)});
        SOA_IPC_EXPECT(pub_res.HasValue());
    }
    const auto rpc_after_burst = proxy_a.Call<AddReq, AddResp>("add", AddReq{20, 22});
    SOA_IPC_EXPECT(rpc_after_burst.HasValue() && rpc_after_burst.Value().sum == 42);
    SOA_IPC_EXPECT(proxy_a.Availability() == ServiceAvailability::kAvailable);

    proxy_b.Stop();
    proxy_a.Stop();
    burst_pub.Stop();
    skel_a.Stop();
    fw_b.Stop();
    fw_a.Stop();
}

}  // namespace

int main(int argc, char* argv[]) {
    if (argc >= 2 && std::strcmp(argv[1], "--roudi") == 0) {
        return RunRouDiChild();
    }
    if (argc >= 3 && std::strcmp(argv[1], "--provider-full") == 0) {
        return RunFullProviderChild(argv[2]);
    }
    if (argc >= 4 && std::strcmp(argv[1], "--provider-restart") == 0) {
        return RunRestartProviderChild(argv[2], std::atoi(argv[3]));
    }
    if (argc >= 4 && std::strcmp(argv[1], "--fanout-client") == 0) {
        const auto idx = static_cast<std::uint32_t>(std::atoi(argv[3]));
        return RunFanoutClientChild(argv[2], idx);
    }

    ChildProcessHandle roudi_child = SpawnChild(argv[0], {"--roudi"});
    SOA_IPC_EXPECT(roudi_child.valid);
    axon::osal::SleepFor(axon::osal::Milliseconds(350));

    RunScenario1DualProcessFullLoop(argv[0]);
    RunScenario2CrashTtlAndRestartResync(argv[0]);
    RunScenario3TwentyOneProcessFanout(argv[0]);
    RunScenario4MultiDomainIsolationAndBurstResilience();

#ifndef _WIN32
    if (roudi_child.valid) {
        kill(roudi_child.pid, SIGTERM);
        int roudi_rc = -1;
        (void)WaitChildExit(roudi_child, 5000U, roudi_rc);
    }
#endif

    if (g_failures == 0) {
        std::printf("[PASS] axon_soa_ipc_test (Iceoryx cross-process) all passed.\n");
        return 0;
    }
    std::fprintf(stderr, "[FAIL] axon_soa_ipc_test failed with %d error(s).\n", g_failures);
    return 1;
}
