/**
 * @file types.h
 * @brief 定义 axon::comm 统一通信层的基础枚举、QoS 策略、配置结构与链路指标快照。
 */

#pragma once

#include <axon/core/error_code.h>
#include <axon/serde/wire_format.h>

#include <cstddef>
#include <cstdint>
#include <string>

namespace axon::comm {

/**
 * @brief 构造 `ErrorDomain::kComm` 通信层错误码的便捷辅助函数。
 *
 * @param code 通用状态码。
 * @return 归属于 `ErrorDomain::kComm` 的 `ErrorCode`。
 */
[[nodiscard]] constexpr axon::core::ErrorCode MakeCommError(
    axon::core::StatusCode code) noexcept {
    return axon::core::MakeError(axon::core::ErrorDomain::kComm, code);
}

/**
 * @brief 传输后端类型枚举。
 */
enum class TransportKind : std::uint8_t {
    kInProc = 0U,       ///< 进程内直接路由（Phase 2.2a，零外部依赖）
    kShm = 1U,          ///< 跨进程共享内存无锁环形队列（Phase 2.2a，零外部依赖）
    kTcp = 2U,          ///< 原生 TCP 跨主机传输（Phase 2.2b）
    kLocalSocket = 3U,  ///< 本地套接字（预留）
    kZmq = 4U,          ///< ZeroMQ 可选插件（Phase 2.2b）
    kSomeIp = 5U,       ///< SOME/IP 可选插件（Phase 3 后期）
    kFdbus = 6U,        ///< FDBus 可选插件（Phase 3 后期 / 按需）
    kIceoryx = 7U,      ///< Iceoryx 大帧零拷贝插件（Phase 5）
    kDds = 8U,          ///< DDS 可选插件（Phase 5）
};

/**
 * @brief 传输工作模式枚举。
 */
enum class TransportMode : std::uint8_t {
    kGeneral = 0U,  ///< 通用封装模式：携带统一 FrameHeader（InProc / SHM / TCP / ZMQ）
    kDirect = 1U,   ///< 直连原生栈模式：绕过 FrameHeader 直接映射原生协议端点（SOME/IP / FDBus / DDS）
};

/**
 * @brief 通信端点（Publisher / Subscriber / RpcServer / RpcClient）生命周期状态。
 */
enum class EndpointState : std::uint8_t {
    kStopped = 0U,   ///< 已停止或未初始化
    kStarting = 1U,  ///< 正在启动与注册
    kReady = 2U,     ///< 就绪，可正常收发
    kDegraded = 3U,  ///< 底层链路异常，正在透明自愈
    kStopping = 4U,  ///< 正在停止并排空在途回调
};

/**
 * @brief 收包回调线程派发模式。
 */
enum class DispatchMode : std::uint8_t {
    kEventLoop = 0U,   ///< 默认：投递至 CommRuntime 托管的 EventLoop 保序回调
    kThreadPool = 1U,  ///< 投递至 CommRuntime 托管的 ThreadPool 并发执行
    kInline = 2U,      ///< 发送线程直接同步触发（仅限 InProc 极速路径或单元测试）
};

/**
 * @brief 队列满或资源紧张时的背压处理策略。
 */
enum class BackpressurePolicy : std::uint8_t {
    kReturnBusy = 0U,  ///< 立即返回 `kBufferTooSmall` / `kUnavailable`
    kDropOldest = 1U,  ///< 覆盖最旧未读帧（适合传感器最新状态流）
    kDropNewest = 2U,  ///< 丢弃当前帧并递增 `dropped_frames` 计数
};

/**
 * @brief 共享内存传输后端配置（预留给 Phase 2.2a SHM 后端）。
 */
struct ShmTransportConfig {
    std::string channel_name{"axon_default_shm"};  ///< 共享内存通道逻辑名
    std::uint32_t slot_count{64U};                 ///< 环形槽位数量（须为 2 的幂次）
    std::uint32_t max_payload_bytes{4096U};        ///< 单帧最大业务载荷字节数
    std::uint32_t spin_iterations{200U};           ///< 读端自适应自旋次数
    std::uint32_t poll_sleep_us{200U};             ///< 读端空闲退避休眠微秒数
    bool unlink_on_stop{false};                    ///< 停机时是否清理共享内存对象
};

/**
 * @brief `CommRuntime` 托管的 IO 调度资源配置。
 */
struct IoRuntimeConfig {
    std::string event_loop_thread{"axon_comm_loop"};  ///< 事件循环后台线程名
    std::size_t worker_threads{2U};                   ///< 线程池工作线程数（0 表示不启动线程池）
    std::size_t max_queue_size{1024U};                ///< 线程池最大排队任务数
};

/**
 * @brief `CommRuntime` 启动总配置。
 */
struct CommConfig {
    std::string node_name{"axon_node"};                       ///< 节点逻辑名称
    TransportKind default_transport{TransportKind::kInProc};  ///< 默认传输后端类型
    TransportMode transport_mode{TransportMode::kGeneral};    ///< 传输工作模式
    DispatchMode default_dispatch{DispatchMode::kEventLoop};  ///< 默认回调派发模式
    IoRuntimeConfig io{};                                     ///< IO 事件循环与线程池配置
    ShmTransportConfig shm{};                                 ///< 共享内存后端配置
};

/**
 * @brief 单个通信端点的 QoS 与序列化策略配置。
 */
struct QosPolicy {
    DispatchMode dispatch_mode{DispatchMode::kEventLoop};                     ///< 回调派发模式
    BackpressurePolicy backpressure{BackpressurePolicy::kReturnBusy};         ///< 背压策略
    axon::serde::CodecConfig codec{axon::serde::CodecConfig::CompactBinary()};  ///< 默认线格式
    std::size_t max_pending_rpc{256U};  ///< 单 RpcClient 最大并发在途请求数
};

/**
 * @brief 通信层可观测性统计指标快照（值语义）。
 */
struct CommMetrics {
    std::uint64_t tx_frames{0U};                   ///< 累计发送帧数
    std::uint64_t rx_frames{0U};                   ///< 累计接收帧数
    std::uint64_t tx_bytes{0U};                    ///< 累计发送载荷字节数
    std::uint64_t rx_bytes{0U};                    ///< 累计接收载荷字节数
    std::uint64_t dropped_frames{0U};              ///< 因背压或通道满丢弃的帧数
    std::uint64_t serialize_errors{0U};            ///< 序列化或反序列化失败次数
    std::uint64_t rpc_requests{0U};                ///< 累计发起的 RPC 请求数
    std::uint64_t rpc_timeouts{0U};                ///< RPC 超时次数
    std::uint64_t rpc_late_responses_dropped{0U};  ///< 超时后到达并被丢弃的迟到响应数
    std::uint64_t last_rpc_rtt_ns{0U};             ///< 最近一次成功 RPC 往返时延（纳秒）
};

}  // namespace axon::comm
