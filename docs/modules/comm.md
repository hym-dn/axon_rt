# `axon::comm` 模块详细设计文档

> 目标分层：Phase 2 — 统一通信层（`modules/comm`）  
> CMake Target：`axon::comm`（库名 `axon_comm`）  
> 命名空间：`axon::comm`  
> 依赖：`axon::base`、`axon::osal`、`axon::io`、`axon::serde`（严格遵守单向依赖矩阵，严禁依赖 `axon::soa` 及在公开头文件暴露三方库）

---

## 1. 设计目标与职责边界

`axon::comm` 是 AxonRT 的统一通信枢纽，面向量产级车载域控（Linux / QNX）设计，承上衔接 `axon::soa`（Proxy / Skeleton / ServiceManager）与平台服务（`log`、`datacollect`、`iam`、`tsync`、`vm`），启下屏蔽进程内、共享内存及网络传输协议差异。

核心设计原则：
1. **多传输共存与业务解耦**：对上提供统一的 `SimpleAPI`（`Publisher` / `Subscriber` / `RpcClient` / `RpcServer` / `CommMonitor`），`CommRuntime` 内部支持**同时挂载多个命名 `ITransport` 实例**并按 `QosPolicy::transport_name` 路由（例如同一进程内高频数据走 `SHM`、跨板服务走 `SOME/IP`），业务代码零改动。
2. **与 `axon::serde` 两阶段零拷贝衔接**：发送路径通过 `SizingWriter` 预计算精确载荷长度 → `ITransport::LoanSendBuffer` 借用目标槽位/缓冲（`LoanedBuffer` RAII 句柄，未提交自动回滚防泄漏）→ `BufferWriter` 原地写入 → `ITransport::CommitSendBuffer` 原子发布。
3. **无异常、确定性生命周期与防悬垂**：全部公开 API 标记 `[[nodiscard]]` 与 `noexcept`，统一返回 `axon::core::Result<T, ErrorCode>`；端点通过弱引用（`std::weak_ptr`）绑定底层传输与事件循环，即使业务侧析构顺序晚于 `CommRuntime::Stop()` 也不会发生悬垂解引用；严格遵守**“闭嘴原则”**（同步调用返回错误时绝不触发异步回调；`Stop()` / 析构返回后保证不再触发任何回调）。
4. **跨平台零系统头泄漏**：所有线程、同步原语与共享内存操作均通过 `axon::osal` 与 `axon::io` 完成，`modules/comm/` 内部禁止直接出现 `#ifdef _WIN32` / `#ifdef __QNX__` 或原生系统调用。
5. **能力分层与双模式演进**：
   - `ITransport` 提供基础主题收发、**两阶段零拷贝（`LoanSendBuffer`/`CommitSendBuffer`）**与**链路状态变更回调（`SetStateListener`）**；
   - 支持 **`General`（通用封装模式）** 与 **`Direct`（协议栈直连模式）**：内置后端（`InProc` / `SHM` / `TCP` / `ZeroMQ`）走 `General` 统一 `FrameHeader` 封装；未来原生自带 RPC 与服务发现的协议栈（`SOME/IP` / `FDBus` / `DDS`）通过可选能力子接口 **`IDirectRpcTransport`**（`ITransport::AsDirectRpc()`）接入，绕过冗余帧头获得最低延迟。
   - 在 `FrameHeader::flags` 与 `FrameView` 预留车规 **E2E 保护状态（`E2ECheckStatus`）**、大帧分片标志与压缩标志，支持按 QoS 零开销开关。
   - 按阶段增量引入后端：Phase 2.2a 落地零三方依赖的 **`InProc` + `SHM`**；Phase 2.2b 补齐 **`TCP`（含连接式 `IStreamTransport`）+ 可选 `ZeroMQ`**；Phase 3 后期配合 `axon::soa` 接入 **`SOME/IP`（`vsomeip3`）** 与可选 **`FDBus`**；Phase 5 按需接入 **`Iceoryx`** 与 **`DDS`（Fast-DDS）**。全部三方后端通过 `conanfile.py` 的 `options` 开关隔离。

---

## 2. 目录结构

```text
modules/comm/
├── CMakeLists.txt
├── include/axon/comm/
│   ├── types.h                  # EndpointState、TransportKind、QosPolicy、CommMetrics、错误辅助与配置结构
│   ├── frame.h                  # 固定 40B 通信帧头（FrameHeader）、FrameView 与零拷贝借用缓冲（LoanedBuffer）
│   ├── transport.h              # ITransport / ITransportFactory 插件接口与后端注册表
│   ├── pubsub.h                 # Publisher / Subscriber 与基于 axon::serde 的 TypedPublisher / TypedSubscriber
│   ├── rpc.h                    # RpcServer / RpcClient、RpcContext 与强类型 TypedRpc 辅助封装
│   ├── monitor.h                # CommMonitor 周期链路指标采集与观测回调
│   └── runtime.h                # CommRuntime 统一门面（装配 Transport、调度器托管与确定性启停）
└── src/
    ├── frame.cpp                # FrameHeader 校验与编解码辅助
    ├── transport_registry.cpp   # Transport 工厂注册与查找
    ├── inproc_transport.cpp     # 内置进程内低延迟路由后端
    ├── shm_transport.cpp        # 内置跨进程共享内存无锁环形队列后端（基于 axon::osal::SharedMemory）
    ├── pubsub.cpp               # Publisher / Subscriber 核心实现
    ├── rpc.cpp                  # RpcServer / RpcClient、CorrelationId 匹配与超时清理实现
    ├── monitor.cpp              # CommMonitor 定时采样与指标聚合
    └── runtime.cpp              # CommRuntime 生命周期与对象管理
```

---

## 3. 统一通信帧格式与零拷贝流转（`frame.h`）

### 3.1 固定帧头 `FrameHeader`（40 字节定宽）

所有内置后端（`InProc` / `SHM` / 未来通用网络传输）在传输层载荷前统一封装定宽 `FrameHeader`，便于分路由、超时丢弃、版本校验与端到端延迟观测：

```cpp
namespace axon::comm {

inline constexpr std::uint32_t kFrameMagic = 0x4158434DU;  // "AXCM"
inline constexpr std::uint8_t kFrameVersion = 1U;

enum class FrameType : std::uint8_t {
    kPublish = 1U,      ///< Pub/Sub 单向数据帧
    kRpcRequest = 2U,   ///< RPC 请求帧
    kRpcResponse = 3U,  ///< RPC 正常响应帧
    kRpcError = 4U,     ///< RPC 错误响应帧（载荷携带序列化 ErrorCode）
    kHeartbeat = 5U,    ///< 链路保活/探活帧
};

struct FrameHeader {
    std::uint32_t magic{kFrameMagic};       ///< 协议魔数，用于防错读与畸形帧拦截
    std::uint8_t version{kFrameVersion};    ///< 协议版本号
    FrameType type{FrameType::kPublish};    ///< 帧类型
    std::uint16_t flags{0U};                ///< 保留标志位（如线格式标识、压缩标志）
    std::uint64_t endpoint_hash{0U};        ///< Topic 或 "service/method" 的 FNV-1a 64 位路由哈希
    std::uint64_t correlation_id{0U};       ///< RPC 请求关联号（Pub/Sub 可复用为单调消息序号）
    std::uint64_t timestamp_ns{0U};         ///< 发送端单调时钟时间戳（纳秒），用于延迟统计
    std::uint32_t payload_size{0U};         ///< 紧随帧头之后的业务载荷字节数
    std::uint32_t header_crc32{0U};         ///< 帧头校验和（覆盖前 36 字节，可选快速校验）
};
static_assert(sizeof(FrameHeader) == 40U, "FrameHeader layout must remain fixed-width");

}  // namespace axon::comm
```

> **说明**：跨进程/跨主机传输时，线格式字段严格按定宽小端（或经 `axon::core::endian` 显式转换）读写，严禁直接依赖未定义的编译器结构体填充。

### 3.2 与 `axon::serde` 的两阶段零拷贝发送流

```mermaid
sequenceDiagram
    participant App as 业务代码 / axon::soa
    participant Pub as TypedPublisher<T>
    participant Serde as axon::serde
    participant Tr as ITransport (InProc / SHM)

    App->>Pub: Publish(const T& data)
    Pub->>Serde: CalcSerializedSize(data, codec_cfg)
    Serde-->>Pub: Result<size_t> payload_len
    Pub->>Tr: LoanSendBuffer(payload_len)
    Tr-->>Pub: Result<LoanedBuffer> (指向 SHM 槽位或预分配缓冲)
    Pub->>Serde: SerializeTo(data, loaned.PayloadSpan(), codec_cfg)
    Serde-->>Pub: Result<size_t> written
    Pub->>Tr: CommitSendBuffer(header, std::move(loaned))
    Tr-->>App: Result<void>::Ok()
```

- **发送侧零拷贝**：当后端为 `SHM` 时，`LoanedBuffer` 直接指向共享内存环形队列的待写入数据区；序列化结果原地落盘至共享内存，再经一次原子序号发布（`std::memory_order_release`）对读端可见。
- **接收侧零拷贝视图**：`Subscriber` / `RpcServer` 回调收到 `FrameView`（包含 `const FrameHeader&` 与 `axon::core::ConstByteSpan payload`），直接交由 `axon::serde::DeserializeFrom` 反序列化，生命周期仅限于当前回调调用期；若用户需异步保存，必须显式拷贝。

---

## 4. 公开 C++17 API 契约

### 4.1 基础类型与策略（`types.h`）

```cpp
namespace axon::comm {

enum class TransportKind : std::uint8_t {
    kInProc = 0U,       ///< 进程内直接路由（Phase 2.2a，零外部依赖）
    kShm = 1U,          ///< 跨进程共享内存无锁环形队列（Phase 2.2a，零外部依赖）
    kTcp = 2U,          ///< 原生 TCP 跨主机传输（Phase 2.2b，依赖 axon::osal Socket）
    kLocalSocket = 3U,  ///< 本地 Unix Domain / 命名套接字（预留）
    kZmq = 4U,          ///< ZeroMQ 可选插件（Phase 2.2b，with_zmq）
    kSomeIp = 5U,       ///< SOME/IP 可选插件（Phase 3 后期，with_someip / vsomeip3）
    kFdbus = 6U,        ///< FDBus 可选插件（Phase 3 后期 / 按需，with_fdbus，座舱/跨 OS 分布式服务总线）
    kIceoryx = 7U,      ///< Iceoryx 大帧零拷贝插件（Phase 5，with_iceoryx）
    kDds = 8U,          ///< DDS 可选插件（Phase 5，with_dds / Fast-DDS）
};

enum class TransportMode : std::uint8_t {
    kGeneral = 0U,      ///< 通用封装模式：携带统一 FrameHeader（InProc / SHM / TCP / ZMQ）
    kDirect = 1U,       ///< 直连原生栈模式：绕过 FrameHeader 直接映射原生协议端点（SOME/IP / FDBus / DDS）
};

enum class EndpointState : std::uint8_t {
    kStopped = 0U,
    kStarting = 1U,
    kReady = 2U,
    kDegraded = 3U,     ///< 底层链路异常，正在透明自愈
    kStopping = 4U,
};

enum class DispatchMode : std::uint8_t {
    kEventLoop = 0U,    ///< 默认：投递至 CommRuntime 托管的 axon::io::EventLoop 保序回调
    kThreadPool = 1U,   ///< 投递至 axon::io::ThreadPool 并发执行（高吞吐场景）
    kInline = 2U,       ///< 发送线程直接同步触发（仅限 InProc 极速路径或单元测试）
};

enum class BackpressurePolicy : std::uint8_t {
    kReturnBusy = 0U,   ///< 队列满时立即返回 StatusCode::kBufferTooSmall / kUnavailable
    kDropOldest = 1U,   ///< 覆盖最旧未读帧（适用于传感器高频最新状态流）
    kDropNewest = 2U,   ///< 丢弃当前帧并递增 dropped_frames 计数
};

struct ShmTransportConfig {
    std::string channel_name{"axon_default_shm"};
    std::uint32_t slot_count{64U};          ///< 必须为 2 的幂次，便于位掩码取模
    std::uint32_t max_payload_bytes{4096U}; ///< 单帧最大载荷字节数
    std::uint32_t spin_iterations{200U};    ///< 自适应轮询自旋次数
    std::uint32_t poll_sleep_us{200U};      ///< 空闲退避休眠微秒数
    bool unlink_on_stop{false};             ///< 停止时是否清理共享内存段（单测/宿主进程可开启）
};

enum class ReliabilityKind : std::uint8_t {
    kReliable = 0U,
    kBestEffort = 1U,
};

enum class DurabilityKind : std::uint8_t {
    kVolatile = 0U,
    kTransientLocal = 1U,
};

enum class HistoryKind : std::uint8_t {
    kKeepLast = 0U,
    kKeepAll = 1U,
};

struct QosPolicy {
    DispatchMode dispatch_mode{DispatchMode::kEventLoop};
    BackpressurePolicy backpressure{BackpressurePolicy::kReturnBusy};
    ReliabilityKind reliability{ReliabilityKind::kReliable};
    DurabilityKind durability{DurabilityKind::kVolatile};
    HistoryKind history{HistoryKind::kKeepLast};
    std::uint32_t history_depth{16U};
    std::uint32_t deadline_ms{0U};
    std::uint32_t lifespan_ms{0U};
    axon::serde::CodecConfig codec{axon::serde::CodecConfig::CompactBinary()};
    std::size_t max_pending_rpc{256U};      ///< 单 RpcClient 最大并发在途请求数
    std::string transport_profile{};        ///< 可选后端专属配置 Profile 名称（用于 DDS XML / SOME/IP / FDBus 深度调优）
};

struct CommMetrics {
    std::uint64_t tx_frames{0U};
    std::uint64_t rx_frames{0U};
    std::uint64_t tx_bytes{0U};
    std::uint64_t rx_bytes{0U};
    std::uint64_t dropped_frames{0U};
    std::uint64_t serialize_errors{0U};
    std::uint64_t rpc_requests{0U};
    std::uint64_t rpc_timeouts{0U};
    std::uint64_t rpc_late_responses_dropped{0U};
    std::uint64_t last_rpc_rtt_ns{0U};
};

}  // namespace axon::comm
```

### 4.2 可插拔传输接口与能力分层（`transport.h`）

- **`LoanedBuffer`**（独占移动 RAII 句柄）：持有可写 `ByteSpan PayloadSpan()` 与内部槽位令牌；若调用方在 `CommitSendBuffer` 前提前析构（例如序列化失败），析构函数自动触发回滚/释放（在 `SHM` 后端中提交空 `kHeartbeat` 墓碑帧以防止环形队列阻塞读端）。
- **`ITransport`**（所有传输后端的基础接口）：
  - `Kind()` / `Mode()` / `State()` / `IsRunning()`
  - `Start()` / `Stop()`
  - `SetStateListener(TransportStateCallback)`（链路状态变更通知，支撑上层 `kReady ↔ kDegraded` 透明自愈）
  - `Publish(topic, header, payload)`
  - `LoanSendBuffer(payload_size) -> Result<LoanedBuffer>`（默认提供受控托管缓冲实现，`SHM` / `Iceoryx` 覆写为真实共享内存槽位零拷贝）
  - `CommitSendBuffer(topic, header, LoanedBuffer&&)`
  - `Subscribe(topic, handler, dispatch_mode) -> Result<SubscriptionToken>`
  - `Unsubscribe(token)`（同步等待在途回调排空，满足闭嘴原则）
  - `SnapshotMetrics() -> CommMetrics`
  - `AsDirectRpc() -> IDirectRpcTransport*`（默认返回 `nullptr`；原生 RPC 协议栈覆写返回自身）
- **`IDirectRpcTransport`**（面向 `SOME/IP` / `FDBus` / `DDS` 的可选原生 RPC 能力子接口）：
  - 提供 `RegisterMethod` / `UnregisterMethod` / `AsyncCall`；当 `ITransport::AsDirectRpc()` 非空时，`RpcServer` / `RpcClient` 自动走原生直连路径，否则透明走 `General` 主题通道（`axon/rpc/req/<service>/<method>` 与 `axon/rpc/rep/<client_id>`，其中 `client_id` 融合 `CurrentPid()` 确保跨进程全局唯一）。

### 4.3 Pub/Sub 接口（`pubsub.h`）

- **`Publisher`**（不可拷贝、支持移动）：
  - `[[nodiscard]] axon::core::Result<void> Publish(axon::core::ConstByteSpan payload) noexcept;`
  - `[[nodiscard]] std::string_view Topic() const noexcept;`
  - `[[nodiscard]] EndpointState State() const noexcept;`
- **`TypedPublisher<T>`**（零成本模板包装，编译期静态校验 `axon::serde::IsReflectable<T>` 或支持的基础类型）：
  - `[[nodiscard]] axon::core::Result<void> Publish(const T& value) noexcept;`
  - 内部优先使用栈上定长缓冲（如 4KB 栈缓冲，超出时安全回退受控缓冲或返回 `kBufferTooSmall`）结合 `axon::serde::SerializeTo` 完成零堆序列化。
- **`Subscriber`**（不可拷贝、支持移动，RAII 析构自动退订）：
  - 回调签名：`using MessageCallback = std::function<void(const FrameView&)>;`
  - `void Stop() noexcept;`（幂等、同步阻塞直至在途回调完成，严格满足闭嘴原则）
  - `[[nodiscard]] EndpointState State() const noexcept;`
- **`TypedSubscriber<T>`**：
  - 自动调用 `axon::serde::DeserializeFrom(frame.payload, obj, codec_cfg)`；反序列化失败时递增 `serialize_errors` 计数并触发可选错误回调，不崩溃、不抛异常。

### 4.4 RPC 接口（`rpc.h`）

- **`RpcContext`**（传递给服务端处理回调的上下文）：
  - `[[nodiscard]] const FrameHeader& RequestHeader() const noexcept;`
  - `[[nodiscard]] axon::core::ConstByteSpan RequestPayload() const noexcept;`
  - `[[nodiscard]] axon::core::Result<void> Reply(axon::core::ConstByteSpan response_payload) noexcept;`
  - `[[nodiscard]] axon::core::Result<void> ReplyError(axon::core::ErrorCode error) noexcept;`
- **`RpcServer`**（管理指定服务的多个 Method 注册）：
  - `[[nodiscard]] axon::core::Result<void> RegisterMethod(std::string_view method, RpcMethodHandler handler) noexcept;`
  - `[[nodiscard]] axon::core::Result<void> UnregisterMethod(std::string_view method) noexcept;`
  - `void Stop() noexcept;`
- **`RpcClient`**：
  - 同步调用（带单调时钟超时）：
    ```cpp
    [[nodiscard]] axon::core::Result<std::size_t> Call(
        std::string_view service,
        std::string_view method,
        axon::core::ConstByteSpan request,
        axon::core::ByteSpan response_buffer,
        axon::osal::Milliseconds timeout) noexcept;
    ```
  - 异步调用（受 `EventLoop::ScheduleOnce` 超时保护）：
    ```cpp
    using RpcResponseCallback = std::function<void(
        axon::core::Result<axon::core::ConstByteSpan> response)>;

    [[nodiscard]] axon::core::Result<void> AsyncCall(
        std::string_view service,
        std::string_view method,
        axon::core::ConstByteSpan request,
        axon::osal::Milliseconds timeout,
        RpcResponseCallback callback) noexcept;
    ```
  - 强类型模板辅助：`TypedCall<Req, Resp>(service, method, req, timeout) -> Result<Resp>`、`TypedAsyncCall<Req, Resp>(...)`。

### 4.5 统一运行时门面（`runtime.h`）与监控（`monitor.h`）

- **`CommRuntime`**（不可拷贝、不可移动，统一托管 `EventLoop`、`ThreadPool` 与多个命名 `ITransport` 实例）：
  - `[[nodiscard]] axon::core::Result<void> Start(const CommConfig& config) noexcept;`（按 `config.transports` 统一挂载全部命名后端；列表为空时自动创建默认 `"default"` `InProc` 后端，并以 `config.default_transport_name` 作为默认路由目标）
  - `[[nodiscard]] axon::core::Result<void> AddTransport(std::string_view name, TransportKind kind, const ShmTransportConfig* shm_override = nullptr) noexcept;`（运行期动态挂载额外命名传输后端）
  - `void Stop() noexcept;`（严格按反序停机：先停全部 `ITransport` → 排空 `ThreadPool` → 停 `EventLoop`）
  - `[[nodiscard]] axon::core::Result<Publisher> CreatePublisher(std::string_view topic, const QosPolicy& qos = {}) noexcept;`（按 `qos.transport_name` 路由到对应后端，空串走 `"default"`）
  - `[[nodiscard]] axon::core::Result<Subscriber> CreateSubscriber(std::string_view topic, MessageCallback callback, const QosPolicy& qos = {}) noexcept;`
  - `[[nodiscard]] axon::core::Result<RpcServer> CreateRpcServer(std::string_view service, const QosPolicy& qos = {}) noexcept;`
  - `[[nodiscard]] axon::core::Result<RpcClient> CreateRpcClient(const QosPolicy& qos = {}) noexcept;`（`client_id` 融合 `CurrentPid()` 高 32 位 + 进程内递增序号，保证跨进程共享总线无冲突；`TypedCall` 直接基于 `AsyncCall` 反序列化，无 4KB 响应上限）
  - `[[nodiscard]] CommMetrics SnapshotMetrics() const noexcept;`（全局聚合指标）与 `[[nodiscard]] axon::core::Result<CommMetrics> SnapshotTransportMetrics(std::string_view name) const noexcept;`（单后端指标）
- **`CommMonitor`**：
  - `[[nodiscard]] axon::core::Result<void> Start(axon::osal::Milliseconds period, MonitorCallback callback) noexcept;`
  - `void Stop() noexcept;`

---

## 5. 内置传输后端详细设计

### 5.1 `InProcTransport`（进程内后端）

- **定位**：零外部依赖、全平台（Windows / Linux / QNX）可直接跑通所有单元测试与单进程集成测试。
- **路由表**：以 `topic` 哈希/字符串为键维护订阅者列表，使用 `axon::osal::RwLock` 实现读多写少并发访问。
- **无持锁回调**：`Publish()` 在持共享读锁期间仅拷贝目标订阅者回调引用与必要缓冲视图，**立即释放读锁**后再根据 `DispatchMode` 投递至 `EventLoop`、`ThreadPool` 或内联执行。
- **退订安全性**：`Unsubscribe(token)` 标记目标槽位失效并等待该槽位在途引用计数归零，确保返回后彻底不再回调已销毁的订阅对象。

### 5.2 `ShmTransport`（跨进程共享内存零拷贝后端）

- **定位**：同机多进程高频通信与零拷贝 IPC 底座，完全基于 `axon::osal::SharedMemory` 实现，支持**多写多读（N Writers / M Readers）**并发广播与跨进程 RPC。
- **共享内存内存布局**（单段连续映射，64 字节缓存行对齐）：

```text
+-------------------------------------------------------------------+
| ShmControlBlock (128B, alignas(64))                               |
|  - atomic<uint64_t> init_state (0=未初始化, 1=初始化中, 2=就绪)    |
|  - uint32_t magic (0x4158534D "AXSM") / version (1)               |
|  - uint32_t slot_count (2^k) / slot_stride / max_payload_bytes    |
|  - atomic<uint64_t> write_seq (全局单调递增写序号)                 |
|  - atomic<uint64_t> writer_heartbeat_ns                           |
+-------------------------------------------------------------------+
| Slot[0] (alignas(64))                                             |
|  - atomic<uint64_t> seq (偶数=稳定可读，奇数=正在写入，Seqlock)    |
|  - uint8_t header_bytes[40] (规范小端编码 FrameHeader + CRC32)    |
|  - uint8_t payload[max_payload_bytes]                             |
+-------------------------------------------------------------------+
| Slot[1] ... Slot[slot_count - 1]                                  |
+-------------------------------------------------------------------+
```

- **两阶段零拷贝无锁并发读写协议**：
  1. **首次打开安全初始化**：多进程同时打开同一共享内存段时，通过 `init_state` 原子 CAS（`0 -> 1`）选出唯一初始化者写入魔数、槽位参数后以 `release` 置为 `2`；其余进程短暂自旋等待 `init_state == 2` 并校验参数一致性。
  2. **写端（`LoanSendBuffer` + `CommitSendBuffer`）**：
     - `LoanSendBuffer(size)` 通过 `write_seq.fetch_add(1, acq_rel)` 获取单调递增票据 `s`，定位槽位 `idx = s & (slot_count - 1)`，将 `slot.seq` 置为 `2*s + 1`（奇数，release），直接返回指向 `slot.payload` 的 `LoanedBuffer`；
     - `CommitSendBuffer` 将 `FrameHeader` 规范小端编码（含 `endpoint_hash` 与 CRC32）写入 `slot.header_bytes`，最后将 `slot.seq` 置为 `2*s + 2`（偶数，release）完成发布；
     - 若调用方未提交即析构 `LoanedBuffer`（如序列化失败），析构回调自动写入空 `kHeartbeat` 墓碑帧并置 `2*s + 2`，避免读端卡死。
  3. **读端（按 `endpoint_hash` 路由）**：后台轮询线程维护本地游标 `next_seq`（初始化为当前 `write_seq`）：
     - 若 `slot.seq.load(acquire) == 2*next_seq + 2`，拷贝帧头与载荷到复用接收缓冲后再次校验 `slot.seq.load(acquire)` 未变化（防写端套圈覆盖），经 `DecodeFrameHeader` 验签后跳过 `kHeartbeat`，按 `header.endpoint_hash` 匹配本地订阅者派发。
     - 若检测到写端超前超过 `slot_count`（慢读者被套圈），递增 `dropped_frames` 并将 `next_seq` 快进至最新可读窗口，保证读端永不死锁。
- **跨进程唤醒与 OSAL 缺口处理**：
  - **首期默认方案**：后台接收线程采用**自适应退避策略**（先自旋 `spin_iterations` 次 → `std::this_thread::yield()` → 空闲时 `axon::osal::SleepFor(Microseconds(poll_sleep_us))`），无需新增任何 OSAL 原语即可在 Windows / Linux / QNX 稳定运行。
  - **后续零空转扩展**：预留内部 `IShmWakeup` 抽象；后续可在 `axon::osal` 增量补充 `NamedSemaphore`（POSIX `sem_open` / Win32 `CreateSemaphoreW`）以替换空闲休眠，做到零 CPU 空转且微秒级唤醒，上层 `ShmTransport` 协议布局保持不变。

### 5.3 后续传输后端与扩展能力预留

为确保后续平滑演进且不破坏 Phase 2.2a 的公开 API，架构层面预留以下扩展点：

| 扩展项 | 计划引入阶段 | Conan 开关 | 架构对接方式 |
| :--- | :--- | :---: | :--- |
| **`TcpTransport` + 连接式 `Client`/`Server`** | Phase 2.2b | 内置 | 先在 `axon::osal` 补齐跨平台 `Socket`，再于 `modules/comm` 补充 `connection.h`（`StreamClient` / `StreamServer`）与 `TcpTransport`（`kGeneral` 模式，支持帧边界定界） |
| **`ZmqTransport`** | Phase 2.2b | `with_zmq` | 以可选动态/静态插件形式注册至 `TransportRegistry`，验证三方依赖隔离与异常捕获边界 |
| **`SomeIpTransport`（`vsomeip3`）** | Phase 3 后期 | `with_someip` | 采用 `TransportMode::kDirect`，将 `ServiceId/InstanceId/MethodId/EventId` 直接映射至原生栈，与 `axon::serde` 的 `CodecConfig::SomeIp()` 及 `axon::soa` SD 无缝对接 |
| **`FdbusTransport`（`FDBus`）** | Phase 3 后期 / 按需 | `with_fdbus` | 采用 `TransportMode::kDirect`，依托 FDBus 原生 Name Server 完成跨进程/跨节点（Linux/QNX/Android）服务发现、RPC 与事件广播映射 |
| **`IceoryxTransport`** | Phase 5 | `with_iceoryx` | 面向图像/点云等 MB 级超大帧零拷贝，借助 `LoanedBuffer` 租借语义对接 `RouDi` 共享内存池 |
| **`DdsTransport`（Fast-DDS）** | Phase 5 | `with_dds` | 采用 `TransportMode::kDirect`，按需支撑跨芯片高吞吐数据总线 |
| **大报文分片重组与流控** | Phase 2.2b / 按需 | 内置 | 在 `FrameHeader::flags` 预留分片标志，在 `ITransport` 与端点之间可透明插入 `Channel` 适配层承载分片与令牌桶限流，不改动 `SimpleAPI` |

---

## 6. 状态机、线程模型与锁序约定

### 6.1 端点生命周期状态机

```mermaid
stateDiagram-v2
    [*] --> kStopped
    kStopped --> kStarting: Start / Create
    kStarting --> kReady: Transport 就绪
    kReady --> kDegraded: 检测到后端异常 / 对端失联
    kDegraded --> kReady: 自动重连 / 恢复成功
    kReady --> kStopping: Stop / 析构
    kDegraded --> kStopping: Stop / 析构
    kStopping --> kStopped: 排空在途回调并注销完成
```

### 6.2 线程模型与全局锁序

1. **线程角色划分**：
   - **业务调用线程**：执行 `Publish`、`Call`、`AsyncCall`、`Start`、`Stop`。
   - **IO 调度线程**：由 `CommRuntime` 托管的 `axon::io::EventLoop`（保序回调、RPC 超时定时器、`CommMonitor` 周期采样）与可选 `axon::io::ThreadPool`。
   - **Transport 接收线程**（如 `ShmTransport` 轮询线程）：仅负责从共享内存提取帧并投递到调度器，**严禁在接收线程直接执行耗时业务逻辑**。
2. **严格锁序（自上而下，严禁逆向加锁）**：
   `CommRuntime::lifecycle_mutex_` → `RpcClient::pending_mutex_` → `ITransport::route_lock_`
3. **禁止持锁回调**：任何用户提供的 `MessageCallback`、`RpcMethodHandler`、`RpcResponseCallback`、`MonitorCallback` 均必须在完全释放内部锁之后执行。
4. **RPC 超时与迟到响应防竞态**：
   - 每个 `AsyncCall` 在 `pending_map_` 中登记唯一 `correlation_id` 及对应 `EventLoop::TimerHandle`。
   - 响应到达与超时触发**竞争从 `pending_map_` 中 `extract/erase` 同一条目**；只有成功摘除条目的那一方有权执行回调（并取消另一方的定时器），彻底杜绝双重回调或悬垂回调。

---

## 7. 配置与环境变量约定

### 7.1 环境变量（统一 `AXON_*` 前缀）

| 环境变量 | 说明 | 默认值 |
| :--- | :--- | :--- |
| `AXON_COMM_DEFAULT_TRANSPORT` | 默认传输后端（`inproc` / `shm`） | `inproc` |
| `AXON_COMM_SHM_PREFIX` | 共享内存段命名前缀（用于多实例/多测试隔离） | `axon_comm` |
| `AXON_COMM_CONFIG` | 可选外部 JSON 配置文件路径（启用 `with_json` 时解析） | 空 |
| `AXON_ECU_NAME` | 当前节点/ECU 逻辑标识 | `local_ecu` |

### 7.2 可选 JSON 配置模板（配置驱动装配与协议栈 Profile）

> **两层 QoS 装配约定**：C++ `QosPolicy` 仅保留跨传输通用的最小公倍数参数，不引入 DDS/SOME/IP 等三方协议栈类型；协议栈深度参数（如 DDS 的 XML QoS Profile、Partition/Liveliness/Ownership、SOME/IP VLAN/SD 路由参数、FDBus Name Server 策略与流控参数）统一通过 `transport_profile` 或外部配置段按需装配，保证业务代码零修改。

```json
{
  "node_name": "body_controller",
  "default_transport": "shm",
  "io": {
    "event_loop_thread": "axon_comm_loop",
    "worker_threads": 2,
    "max_queue_size": 1024
  },
  "transports": {
    "shm": {
      "channel_name": "axon_comm_bus_0",
      "slot_count": 64,
      "max_payload_bytes": 4096,
      "spin_iterations": 200,
      "poll_sleep_us": 200
    }
  },
  "profiles": {
    "dds_camera_stream": {
      "transport": "dds",
      "native_profile_file": "configs/dds_profiles.xml",
      "native_profile_name": "camera_best_effort"
    },
    "someip_body_ctrl": {
      "transport": "someip",
      "native_config_file": "configs/someip_vlan205.json"
    }
  }
}
```

---

## 8. 分步实现与测试验证矩阵

### 8.1 分步落地节奏
1. **Milestone A（核心框架 + `InProc`）**：完成 `modules/comm` 骨架、`FrameHeader`、`ITransport`、`InProcTransport`、`Publisher`/`Subscriber`、`RpcServer`/`RpcClient`、`CommMonitor`、`CommRuntime`、CMake/Conan 集成与全部单元测试。
2. **Milestone B（`SHM` 后端 + 跨进程集成）**：落地 `ShmTransport` 无锁环形队列与双进程集成测试（`tests/integration/`）。
3. **Milestone C（端到端示例 + 性能基线）**：在 `examples/` 落地可无缝切换 `InProc`/`SHM` 的 Pub/Sub + RPC 示例，并在 `tests/benchmarks/` 记录 P50/P99 延迟与吞吐基线，完成 Phase 2 DoD 验收。

### 8.2 验证矩阵

| 层次 | 测试项 | 覆盖场景 |
| :--- | :--- | :--- |
| 单元测试（`tests/unit/comm/`） | 帧头与安全边界 | `FrameHeader` 魔数/版本/CRC 校验、截断帧与超大 `payload_size` 拦截 |
| 单元测试（`tests/unit/comm/`） | `InProc` Pub/Sub | 单发布多订阅广播、`TypedPublisher`/`TypedSubscriber` 与 `axon::serde` 往返、退订后零回调、背压丢弃统计 |
| 单元测试（`tests/unit/comm/`） | `InProc` RPC | 同步 `Call` 成功/超时/缓冲不足、异步 `AsyncCall` 成功/超时/并发乱序响应、迟到响应安全丢弃、服务端返回业务错误码 |
| 单元测试（`tests/unit/comm/`） | 生命周期与并发 | 高并发收发期间调用 `Stop()` 确定性退出、无死锁、无悬垂回调、重复 `Stop()` 幂等 |
| 单元测试（`tests/unit/comm/`） | `CommMonitor` | 周期快照准确反映 `tx_frames`/`rx_frames`/`rpc_timeouts`/`dropped_frames` |
| 集成测试（`tests/integration/`） | `SHM` 跨进程通信 | 独立双进程 Pub/Sub 广播与 RPC 往返、慢读者套圈恢复、异常退出后共享内存段清理 |
| 基准测试（`tests/benchmarks/`） | 延迟与吞吐基线 | `InProc` 与 `SHM` 在 64B / 1KB / 4KB 载荷下的 P50 / P99 单向与 RPC 往返延迟、吞吐量（msg/s） |
