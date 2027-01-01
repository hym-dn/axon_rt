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
    kInProc = 0U,       ///< 进程内直接路由（零外部依赖，适合同进程与快速回归测试）
    kTcp = 2U,          ///< 原生 TCP 跨主机传输（预留）
    kLocalSocket = 3U,  ///< 本地套接字（预留）
    kZmq = 4U,          ///< ZeroMQ 可选插件（选配，动态链接隔离）
    kSomeIp = 5U,       ///< SOME/IP 可选插件（vsomeip3，选配）
    kFdbus = 6U,        ///< FDBus 可选插件（预留）
    kIceoryx = 7U,      ///< Eclipse iceoryx 车规级同机零拷贝共享内存后端（Linux / QNX）
    kDds = 8U,          ///< DDS 可选插件（FastDDS，Step 2 引入）
};

/**
 * @brief 传输工作模式枚举。
 */
enum class TransportMode : std::uint8_t {
    kGeneral = 0U,  ///< 通用封装模式：携带统一 FrameHeader（InProc / Iceoryx / FastDDS / ZMQ）
    kDirect = 1U,   ///< 直连原生栈模式：绕过 FrameHeader 直接映射原生协议端点（SOME/IP / FDBus）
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
 * @brief Iceoryx 订阅端队列满策略（直接映射底层 `iox::popo::QueueFullPolicy`）。
 */
enum class IceoryxQueueFullPolicy : std::uint8_t {
    kDiscardOldest = 0U,  ///< 队列满时丢弃最旧样本保最新
    kBlockProducer = 1U,  ///< 队列满时阻塞发布者等待消费（背压）
};

/**
 * @brief Iceoryx 发布端慢消费者策略（映射 `iox::popo::ConsumerTooSlowPolicy`）。
 */
enum class IceoryxConsumerTooSlowPolicy : std::uint8_t {
    kDiscardOldest = 0U,    ///< 订阅端消费过慢时丢弃最旧样本
    kWaitForConsumer = 1U,  ///< 订阅端消费过慢时阻塞等待消费（背压）
};

/**
 * @brief 传输后端内部异步对象池（租约池 / 派发槽位池）满时的过载策略。
 */
enum class PoolOverflowPolicy : std::uint8_t {
    kDropNewest = 0U,        ///< 池满时立即丢弃当前新到达帧并计入细分失败指标
    kBlockWithTimeout = 1U,  ///< 池满时阻塞等待空闲槽位，超时后仍无槽位则丢弃并记流控
};

/**
 * @brief `InProcTransport` 单档 Slab 预分配缓冲池配置项。
 */
struct InProcSlabTierConfig {
    std::uint32_t max_bytes{0U};  ///< 本档单帧最大承载字节数（须递增且 `<= kMaxFramePayloadSize`）
    std::uint32_t capacity{0U};   ///< 本档预分配槽位数量（须大于 0）
};

/**
 * @brief 内置进程内传输后端 `InProcTransport` 运行期容量与背压配置（启动期预分配，热路径零堆）。
 *
 * @note 当 `slab_tiers` 为空时，自动采用默认 3 档预分配（`256×4KiB` / `32×64KiB` / `4×1MiB`）；
 *       业务可按需扩展大帧档位（最高支持单帧 `kMaxFramePayloadSize = 16 MiB`）。
 */
struct InProcTransportConfig {
    std::vector<InProcSlabTierConfig> slab_tiers{};  ///< 自定义分级 Slab 档位列表（空=默认 3 档）
    std::uint32_t dispatch_pool_capacity{512U};      ///< 启动期预分配异步派发槽位池容量
    std::uint32_t max_subscribers_per_topic{64U};    ///< 单主题最大并发订阅者数（上限 64）
    PoolOverflowPolicy pool_overflow_policy{
        PoolOverflowPolicy::kDropNewest};        ///< Slab 池或派发池满过载策略
    std::uint32_t pool_overflow_timeout_ms{5U};  ///< `kBlockWithTimeout` 单帧最大等待超时（ms）
};

/**
 * @brief Iceoryx 单主题（Per-Topic）精细化配置覆盖项。
 *
 * @note 对应 `override_*` 为 `true` 时使用本条目的字段值覆盖全局默认配置（支持显式覆写为 0）；
 *       为 `false` 时沿用 `IceoryxTransportConfig` 的全局默认配置。
 */
struct IceoryxTopicConfig {
    std::string topic{};                                ///< 目标逻辑主题名（非空且不可重复）
    bool override_subscriber_queue_capacity{false};     ///< 是否覆写订阅队列容量
    std::uint32_t subscriber_queue_capacity{0U};        ///< 订阅队列容量（覆写生效时须大于 0）
    bool override_history_request{false};               ///< 是否覆写订阅历史请求帧数
    std::uint32_t history_request{0U};                  ///< 订阅时请求的历史帧数（可覆写为 0）
    bool override_history_capacity{false};              ///< 是否覆写发布端历史保留帧数
    std::uint32_t history_capacity{0U};                 ///< 发布端保留的历史帧数（可覆写为 0）
    bool override_queue_full_policy{false};             ///< 是否覆写订阅端队列满策略
    IceoryxQueueFullPolicy queue_full_policy{
        IceoryxQueueFullPolicy::kDiscardOldest};        ///< 订阅端队列满策略
    bool override_consumer_too_slow_policy{false};      ///< 是否覆写发布端慢消费者策略
    IceoryxConsumerTooSlowPolicy consumer_too_slow_policy{
        IceoryxConsumerTooSlowPolicy::kDiscardOldest};  ///< 发布端慢消费者策略
    bool prewarm_publisher{false};  ///< `Start()` 时预建并钉住发布者（防首帧丢失与 LRU 淘汰）
};

/**
 * @brief Eclipse iceoryx 零拷贝共享内存传输后端配置（Linux / QNX）。
 *
 * @note 依赖运行面 `iox-roudi` 守护进程管理跨进程共享内存池与崩溃租约回收，天然提供
 *       Per-Topic 独立队列、无跨 Topic 误唤醒与读端数据页只读隔离（MMU FFI）。
 */
struct IceoryxTransportConfig {
    std::string app_name{};                        ///< 运行时应用名（空串按 PID 唯一生成）
    std::string service_name{"AxonComm"};          ///< Iceoryx Service 分组名（通信域隔离）
    std::string instance_name{"default"};          ///< Iceoryx Instance 逻辑实例名
    std::uint32_t subscriber_queue_capacity{64U};  ///< 单主题默认订阅队列容量
    std::uint32_t history_request{0U};             ///< 订阅时向发布端请求的默认历史帧数
    std::uint32_t history_capacity{0U};            ///< 发布端保留的默认历史帧数
    std::uint32_t max_cached_publishers{128U};     ///< 缓存 Publisher 上限（超限按 LRU 淘汰）
    std::uint32_t poll_timeout_ms{0U};             ///< WaitSet 等待超时（0=纯事件阻塞）
    std::uint32_t rx_lease_pool_capacity{512U};    ///< 启动期预分配读端样本租约池容量
    std::uint32_t rx_dispatch_pool_capacity{512U};  ///< 启动期预分配异步派发槽位池容量
    std::uint32_t max_subscribers_per_topic{64U};  ///< 单主题最大本地并发订阅者数
    std::uint32_t max_batch_per_channel{64U};      ///< 单通道单轮最大抽干帧数（防队头阻塞）
    IceoryxQueueFullPolicy queue_full_policy{
        IceoryxQueueFullPolicy::kDiscardOldest};  ///< 全局默认订阅端队列满策略
    IceoryxConsumerTooSlowPolicy consumer_too_slow_policy{
        IceoryxConsumerTooSlowPolicy::kDiscardOldest};  ///< 全局默认发布端慢消费者策略
    PoolOverflowPolicy pool_overflow_policy{
        PoolOverflowPolicy::kDropNewest};        ///< 内部异步租约/派发池满过载策略
    std::uint32_t pool_overflow_timeout_ms{5U};  ///< `kBlockWithTimeout` 单帧总等待上限（ms）
    std::uint32_t roudi_health_check_interval_ms{0U};  ///< RouDi 巡检间隔（ms，0=关闭，>=100）
    std::vector<IceoryxTopicConfig> topic_overrides{};  ///< Per-Topic 队列/背压/预热覆盖列表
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
    kInitial = 4U,        ///< 初始化后的首帧（仅 CRC 通过，尚无法校验 Counter 连续性）
};

/**
 * @brief 端点级可选 E2E 端到端保护配置（适用于 Pub/Sub 端点，关闭时热路径零开销）。
 *
 * @note 启用 E2E 时，订阅端 Alive Counter 校验需要严格保序；若同时配置了
 *       `DispatchMode::kThreadPool`，`CommRuntime::CreateSubscriber` 将自动切回 `kEventLoop`
 * 保序执行。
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
    InProcTransportConfig inproc{};               ///< 当 kind == kInProc 时生效的配置
    IceoryxTransportConfig iceoryx{};             ///< 当 kind == kIceoryx 时生效的配置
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
 * @brief 单个通信端点的 QoS 与序列化策略配置（全部字段均有明确消费路径，无空壳配置）。
 *
 * @note 适用范围说明：
 *       - `dispatch_mode` / `codec` / `transport_name`：Pub/Sub 与 RPC 均消费；
 *       - `lifespan_ms` / `e2e`：适用于 Pub/Sub 端点（`CreatePublisher` / `CreateSubscriber`）；
 *       - `max_pending_rpc`：适用于 RPC 客户端（`CreateRpcClient`）。
 */
struct QosPolicy {
    DispatchMode dispatch_mode{DispatchMode::kEventLoop};  ///< 回调派发模式
    std::uint32_t lifespan_ms{0U};  ///< 数据有效期上限（毫秒，0 表示不限；超期帧在订阅端丢弃）
    axon::serde::CodecConfig codec{axon::serde::CodecConfig::CompactBinary()};  ///< 默认线格式
    std::size_t max_pending_rpc{256U};  ///< 单 RpcClient 最大并发在途请求数
    std::string transport_name{};       ///< 目标传输实例名（空串表示使用默认传输 "default"）
    E2EConfig e2e{};                    ///< 可选 E2E 端到端保护配置（CRC32 + DataID + Counter）
};

/**
 * @brief 通信层可观测性统计指标快照（值语义）。
 */
struct CommMetrics {
    std::uint64_t tx_frames{0U};                   ///< 累计发送帧数
    std::uint64_t rx_frames{0U};                   ///< 累计接收帧数
    std::uint64_t tx_bytes{0U};                    ///< 累计发送载荷字节数
    std::uint64_t rx_bytes{0U};                    ///< 累计接收载荷字节数
    std::uint64_t dropped_frames{0U};              ///< 累计丢弃帧数总计（各分因之和）
    std::uint64_t loan_failures{0U};               ///< 底层共享内存/Slab 借用失败次数
    std::uint64_t lease_pool_exhausted{0U};        ///< 读端样本租约池耗尽丢帧次数
    std::uint64_t dispatch_pool_exhausted{0U};     ///< 异步派发槽位池耗尽丢帧次数
    std::uint64_t executor_rejected{0U};           ///< EventLoop/ThreadPool 拒收丢帧次数
    std::uint64_t header_decode_errors{0U};        ///< 线格式/帧头/长度校验失败丢帧次数
    std::uint64_t flow_control_triggered{0U};      ///< 池满背压等待触发次数
    std::uint32_t lease_pool_in_use{0U};           ///< 帧/样本租约池当前占用槽位数
    std::uint32_t lease_pool_high_watermark{0U};   ///< 帧/样本租约池历史峰值（跨后端取最大）
    std::uint32_t lease_pool_capacity{0U};         ///< 帧/样本租约池总容量
    std::uint32_t dispatch_pool_in_use{0U};        ///< 异步派发池当前占用槽位数
    std::uint32_t dispatch_pool_high_watermark{0U};  ///< 异步派发池历史峰值（跨后端取最大）
    std::uint32_t dispatch_pool_capacity{0U};      ///< 异步派发池总容量
    std::uint64_t serialize_errors{0U};            ///< 序列化或反序列化失败次数
    std::uint64_t rpc_requests{0U};                ///< 累计发起的 RPC 请求数
    std::uint64_t rpc_timeouts{0U};                ///< RPC 超时次数
    std::uint64_t rpc_late_responses_dropped{0U};  ///< 超时后到达并被丢弃的迟到响应数
    std::uint64_t last_rpc_rtt_ns{0U};             ///< 最近一次成功 RPC 往返时延（纳秒）
};

}  // namespace axon::comm
