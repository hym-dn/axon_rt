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
#include <vector>

namespace axon::comm {

/**
 * @brief 构造 `ErrorDomain::kComm` 通信层错误码的便捷辅助函数。
 *
 * @param code 通用状态码。
 * @return 归属于 `ErrorDomain::kComm` 的 `ErrorCode`。
 */
[[nodiscard]] constexpr axon::core::ErrorCode MakeCommError(axon::core::StatusCode code) noexcept {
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
    kDirect =
        1U,  ///< 直连原生栈模式：绕过 FrameHeader 直接映射原生协议端点（SOME/IP / FDBus / DDS）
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
 * @brief 共享内存分级 Slab 档位配置。
 */
struct ShmSlabTierConfig {
    std::uint32_t payload_bytes{0U};  ///< 本档单 Chunk 最大业务载荷字节数
    std::uint32_t chunk_count{0U};    ///< 本档预分配 Chunk 数量（须 >= 2）
};

/**
 * @brief 共享内存传输后端配置（支持自动多档分级或自定义 Slab 档位）。
 */
struct ShmTransportConfig {
    std::string channel_name{"axon_default_shm"};  ///< 共享内存通道逻辑名（长度 <= 56 字符）
    std::uint32_t slot_count{64U};                 ///< 环形索引队列容量（须为 2 的幂次）
    std::uint32_t max_payload_bytes{4096U};        ///< 单帧最大业务载荷字节数
    std::uint32_t spin_iterations{200U};           ///< 读端进入内核阻塞前的纯用户态短自旋次数（0=纯事件唤醒）
    std::uint32_t stalled_ring_timeout_ms{50U};    ///< 写端未提交槽位超时跳过阈值（毫秒，防写进程崩溃卡死）
    std::uint32_t reader_stale_timeout_ms{5000U};  ///< 死读端槽位心跳超时回收阈值（毫秒）
    std::int32_t rx_thread_priority{0};            ///< 后台接收线程相对调度优先级（0=系统默认）
    bool unlink_on_stop{false};                    ///< 停机时是否清理共享内存与每槽唤醒事件对象
    std::vector<ShmSlabTierConfig> slab_tiers{};   ///< 可选自定义分级 Slab（为空时按 max_payload_bytes 自动分级）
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
 * @brief 车规 E2E（端到端）保护校验状态（对齐 AUTOSAR E2E Profile 状态语义）。
 */
enum class E2ECheckStatus : std::uint8_t {
    kOk = 0U,             ///< 校验通过（CRC 与 Counter 均正常，或未启用 E2E）
    kRepeated = 1U,       ///< 收到重复 Counter 帧
    kWrongSequence = 2U,  ///< Counter 跳变超过允许阈值
    kError = 3U,          ///< CRC / DataID / 长度校验失败
    kNotAvailable = 4U,   ///< 尚未收到有效数据
    kNoNewData = 5U,      ///< 本周期无新数据到达
    kInitial = 6U,        ///< 初始化后的首帧（仅 CRC 通过，尚无法校验 Counter 连续性）
};

/**
 * @brief 端点级可选 E2E 端到端保护配置（关闭时热路径零开销）。
 */
struct E2EConfig {
    bool enabled{false};                 ///< 是否启用 E2E 校验与保护
    std::uint32_t data_id{0U};           ///< 信号/消息唯一 DataID
    std::uint8_t max_delta_counter{1U};  ///< 允许的最大 Alive Counter 跳变步长
};

/**
 * @brief 命名传输后端实例配置（用于在单个 `CommRuntime` 内统一声明一个或多个后端）。
 */
struct TransportEntryConfig {
    std::string name{"default"};                  ///< 传输实例逻辑名（默认后端为 "default"）
    TransportKind kind{TransportKind::kInProc};   ///< 后端类型
    TransportMode mode{TransportMode::kGeneral};  ///< 工作模式
    ShmTransportConfig shm{};                     ///< 当 kind == kShm 时生效的配置
};

/**
 * @brief `CommRuntime` 启动总配置。
 *
 * @note 当 `transports` 为空时，运行时自动挂载一个名为 `"default"` 的 `InProc` 后端；
 *       当显式配置了 `transports` 时，可通过 `default_transport_name` 指定默认路由后端
 *       （若 `default_transport_name` 为空则默认取 `transports` 第一项）。
 */
struct CommConfig {
    std::string node_name{"axon_node"};  ///< 节点逻辑名称
    IoRuntimeConfig io{};                ///< IO 事件循环与线程池配置
    std::string default_transport_name{
        "default"};  ///< 默认传输实例名（对应 `QosPolicy::transport_name` 为空）
    std::vector<TransportEntryConfig> transports{};  ///< 传输后端列表（为空时自动创建默认 InProc）
};

/**
 * @brief 通用传输可靠性策略（跨 SHM / TCP / DDS / SOME/IP / FDBus 最小公倍数）。
 */
enum class ReliabilityKind : std::uint8_t {
    kReliable = 0U,    ///< 可靠送达（默认，适合控制指令与 RPC）
    kBestEffort = 1U,  ///< 尽力而为（适合高频传感器/图像流，允许丢弃旧帧换取低延迟）
};

/**
 * @brief 通用数据持久性策略（决定晚加入的订阅者能否收到历史数据）。
 */
enum class DurabilityKind : std::uint8_t {
    kVolatile = 0U,        ///< 仅接收订阅后新发布的数据（默认）
    kTransientLocal = 1U,  ///< 缓存最近历史帧供晚加入订阅者立即获取（如车辆档位/配置状态）
};

/**
 * @brief 通用历史缓存策略。
 */
enum class HistoryKind : std::uint8_t {
    kKeepLast = 0U,  ///< 仅保留最近 `history_depth` 帧（默认）
    kKeepAll = 1U,   ///< 尽量保留全部未消费帧（受限于底层队列/内存池上限）
};

/**
 * @brief 单个通信端点的 QoS 与序列化策略配置。
 *
 * @note 采用“通用便携 QoS + 后端配置 Profile 引用”两层设计：
 *       - 本结构体仅承载跨传输层通用的最小公倍数参数，不绑定任何三方协议栈类型；
 *       - DDS（XML QoS / Partition / Liveliness / Ownership 等）、SOME/IP（VLAN / SD）、
 *         FDBus 与流控/内存池等深度参数统一通过 `transport_profile` 引用外部配置驱动装配。
 */
struct QosPolicy {
    DispatchMode dispatch_mode{DispatchMode::kEventLoop};              ///< 回调派发模式
    BackpressurePolicy backpressure{BackpressurePolicy::kReturnBusy};  ///< 背压策略
    ReliabilityKind reliability{ReliabilityKind::kReliable};           ///< 可靠性策略
    DurabilityKind durability{DurabilityKind::kVolatile};              ///< 持久性策略
    HistoryKind history{HistoryKind::kKeepLast};                       ///< 历史缓存策略
    std::uint32_t history_depth{16U};                                  ///< `kKeepLast` 保留深度
    std::uint32_t deadline_ms{0U};  ///< 期望数据周期上限（0 表示不限）
    std::uint32_t lifespan_ms{0U};  ///< 数据有效期上限（0 表示不限）
    axon::serde::CodecConfig codec{axon::serde::CodecConfig::CompactBinary()};  ///< 默认线格式
    std::size_t max_pending_rpc{256U};  ///< 单 RpcClient 最大并发在途请求数
    std::string transport_name{};       ///< 目标传输实例名（空串表示使用默认传输 "default"）
    E2EConfig e2e{};                    ///< 可选 E2E 端到端保护配置
    std::string transport_profile{};    ///< 可选后端专属配置 Profile 名称（如 DDS XML Profile /
                                        ///< SOME/IP 实例配置名）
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
