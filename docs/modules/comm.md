# `axon::comm` 模块详细设计文档

> **目标分层**：Phase 2 — 统一通信层（`modules/comm`）  
> **CMake Target**：`axon::comm`（共享/静态库名 `axon_comm`）  
> **C++ 命名空间**：`axon::comm`  
> **依赖**：`axon::base`、`axon::osal`、`axon::io`、`axon::serde` 及按 `conanfile.py` 选项隔离的三方传输栈（严格遵守单向依赖矩阵，严禁依赖 `axon::soa` 及在公开头文件暴露任何三方类型或系统头）  
> **文档状态**：v2.0 架构升级定稿版（明确弃用自研跨进程 `ShmTransport` v6，切换至 `InProc` + `FastDDS` + `Iceoryx` 车规量产传输矩阵；`ZeroMQ` / `SOME/IP` / `FDBus` 均为按需选配插件；升级 `ITransport::LoanSendBuffer(topic, size)` 支持 Per-Topic 真零拷贝）

---

## 1. 设计目标与总体架构

`axon::comm` 是 AxonRT 的统一通信枢纽，面向量产级车载域控（Linux / QNX，兼顾 Windows 本机开发与 CI 闭环）设计，承上衔接 `axon::soa` 与平台服务（`log`、`datacollect`、`iam`、`tsync`、`vm`），启下屏蔽进程内、同机零拷贝 IPC、DDS 总线及车载以太网协议栈差异。

### 1.1 分层组件架构图

```mermaid
flowchart TB
    subgraph Upper["上层调用方 (业务 SWC / axon::soa / axon::platform)"]
        App["业务代码 / Typed API / SOA"]
    end

    subgraph RuntimeLayer["统一装配与可观测门面"]
        RT["CommRuntime<br/>多传输路由 / 进程唯一 client_id / 反序确定性停机"]
        Hub["RuntimeSnapshotHub<br/>弱引用聚合中心 (防悬垂)"]
        Mon["CommMonitor<br/>CallbackGate 周期闭嘴采样"]
        RT --- Hub
        Mon -.weak_ptr.-> Hub
    end

    subgraph EndpointLayer["SimpleAPI 端点层 (RAII 移动句柄, weak_ptr 绑定)"]
        Pub["Publisher / TypedPublisher(T)<br/>两阶段零拷贝 Loan(topic,size)→Serialize→Commit + E2E"]
        Sub["Subscriber / TypedSubscriber(T)<br/>E2E 校验 / lifespan_ms 过滤 / 自动保序"]
        RpcS["RpcServer<br/>Method 路由 / RpcContext 两阶段零拷贝应答"]
        RpcC["RpcClient<br/>预分配定长挂起池 / 防 ABA / 防 Loop 线程死锁"]
    end

    subgraph TransportLayer["可插拔传输抽象层 (TransportRegistry + Conan Options 隔离)"]
        ITr["ITransport (必选统一主接口)<br/>Start/Stop / Publish/Subscribe / LoanSendBuffer(topic, size) / CommitSendBuffer"]
        IDir["IDirectRpcExtension (可选原生 RPC 扩展能力, AsDirectRpc 暴露)"]
        InProc["InProcTransport (内置零依赖)<br/>3档 Slab (4K/64K/1M) + 8B SBO 异步派发池"]
        FastDds["FastDdsTransport (默认全平台跨进程/跨主机主力)<br/>fast-dds 2.14 LTS / Apache-2.0 / 免 Broker / 同机SHM+跨机UDP"]
        Iceoryx["IceoryxTransport (Linux/QNX 车规零拷贝主力)<br/>iceoryx 2.0.8 / Apache-2.0 / iox-roudi / MMU 只读 FFI"]
        OptPlugins["选配插件 (默认关闭, 按需开启)<br/>ZmqTransport(with_zmq, LGPLv3 动态隔离)<br/>SomeIpTransport(with_vsomeip, MPL-2.0) / Fdbus / TCP"]
        ITr --> InProc
        ITr --> FastDds
        ITr --> Iceoryx
        ITr -.选配.-> OptPlugins
        IDir -.kDirect 原生 RPC 扩展.-> OptPlugins
    end

    subgraph CoreLayer["Phase 1 基础调度与序列化层"]
        IO["axon::io<br/>EventLoop (单线程保序+定时器) / ThreadPool (优先级排空)"]
        OSAL["axon::osal<br/>Thread / Sync / Clock (通用跨平台原语)"]
        Serde["axon::serde<br/>编译期反射 / CompactBinary / SomeIp 零堆编解码"]
    end

    App --> RT
    RT --> Pub & Sub & RpcS & RpcC & Mon
    Pub & Sub & RpcS & RpcC --> ITr
    RpcS & RpcC -.可选.-> IDir
    InProc --> IO
    FastDds --> IO & OSAL
    Iceoryx --> IO & OSAL
    OptPlugins -.-> IO & OSAL
    Pub & Sub & RpcC --> Serde
```

### 1.2 传输后端定位矩阵与开源合规边界

| 传输后端 | 枚举值 | 底层三方库与版本 | 开源协议 | Conan 开关与分步启用策略 | 核心定位与适用场景 |
| :--- | :--- | :--- | :---: | :--- | :--- |
| **`InProcTransport`** | `kInProc` | 无（内置零依赖） | Apache-2.0 | 始终内置 | 同进程极速零堆通信与轻量单元测试 |
| **`IceoryxTransport`** | `kIceoryx` | `iceoryx/2.0.8`（配套 `iox-roudi`） | **Apache-2.0** | `with_iceoryx`（**Step 1 优先落地**：Linux/QNX 默认 `True`，Windows 默认 `False`） | **同 ECU 车规级真零拷贝主力（自研 SHM 直接替代品）**：中心化崩溃租约回收、MMU 只读页表（`PROT_READ`）FFI 隔离、Per-Topic 独立队列、MB 级图像/点云/高频感知帧端到端零拷贝 |
| **`FastDdsTransport`** | `kFastDds` | `fast-dds/2.14.3`（LTS） | **Apache-2.0** | `with_fastdds`（**Step 2 引入**：Step 1 暂默认 `False`，Step 2 落地后全平台默认 `True`） | **跨平台跨进程/跨主机主力**：去中心化免 Broker（PDP/EDP）、同机自动走 SHM / 跨机自动切 UDP/TCP、原生一等支持 Windows MSVC / Linux / QNX、对齐 AUTOSAR AP DDS 绑定 |
| **`SomeIpTransport`** | `kSomeIp` | `vsomeip/3.5.3`（按需拉起 `boost`） | MPL-2.0 | `with_vsomeip`（默认 `False`，Step 3 选配） | 跨 ECU / 跨 VLAN 传统车载以太网 SOA（`kDirect` + `IDirectRpcExtension`） |
| **`ZmqTransport`** | `kZmq` | `zeromq/4.3.5` + `cppzmq/4.11.0` | **LGPLv3**（带静态链接例外） | `with_zmq`（默认 `False`，**Step 3 选配**） | 轻量跨主机桥接、调试工具或特殊拓扑兜底；**必须严格作为动态链接选配插件隔离**，不进入默认核心构建 |
| **`TcpTransport` / `FdbusTransport`** | `kTcp` / `kFdbus` | OSAL Socket / FDBus | Apache-2.0 / MIT | 预留扩展 | 跨主机轻量点对点连接或特定座舱分布式总线 |

### 1.3 核心工程设计红线

1. **多传输共存与业务解耦**：`CommRuntime` 支持同进程同时挂载多个命名 `ITransport`（如 `"default"` 走 `FastDDS`，`"zero_copy"` 走 `Iceoryx`，`"inproc"` 走 `InProc`），端点按 `QosPolicy::transport_name` 路由，上层 `axon::soa` 与业务代码零改动。
2. **Per-Topic 两阶段零拷贝与热路径零堆分配**：
   - `ITransport::LoanSendBuffer(std::string_view topic, std::size_t payload_size)` 在借用阶段即传入目标 `topic`；
   - `InProcTransport` 启动期预分配 3 档 Slab（`256×4 KiB` / `32×64 KiB` / `4×1 MiB`，上限 `kInProcMaxPayloadBytes = 1 MiB`）+ `512` 异步派发节点池（8B 单指针 SBO 投递）；
   - `IceoryxTransport` 直接映射到目标 Topic 对应的 `UntypedPublisher::loan()`，发送端原地序列化落共享内存、读端经只读共享内存页零拷贝扇出，`LoanedBuffer` 析构未提交时经零堆 `on_abort` 函数指针直接调用 `release()`；
   - `RpcClient` 启动期预分配定长挂起槽位池 `slots[max_pending_rpc]`，大载荷请求经 `LoanRequestBuffer` / `AsyncCallLoaned` 零堆提交。
3. **无异常（`noexcept`）与适配器边界隔离**：全部公开 API 返回 `[[nodiscard]] axon::core::Result<T>`；三方库（FastDDS / Iceoryx / ZeroMQ / vsomeip3）的任何 C++ 异常、类型与头文件必须完全收敛在各自 `.cpp` 适配器内部并转换为 `ErrorCode`，严禁泄漏到 `include/axon/comm/`。
4. **空闲零轮询与严格闭嘴原则**：`FastDdsTransport` 基于原生事件回调、`IceoryxTransport` 基于 `iox::popo::WaitSet` 阻塞等待、`ZmqTransport` 基于 `zmq_poll` 阻塞等待，全路径严禁 `SleepFor` 空转轮询，空闲态 CPU 占用 0%；所有 `Stop()` / `Unsubscribe()` 均同步排空在途回调，返回后不再触发任何业务回调，严禁持锁调用外部回调。
5. **跨平台零系统头泄漏与依赖克制**：`modules/comm` 公开头文件禁止包含平台系统头与三方头；`conanfile.py` 声明全部三方选项但遵循“按 OS 与实际消费按需开启”原则（例如 `Boost` 仅在开启 `with_vsomeip=True` 时作为传递依赖引入，核心层不依赖 Boost）。

---

## 2. 目录结构

```text
modules/comm/
├── CMakeLists.txt               # 按 AXON_WITH_FASTDDS / AXON_WITH_ICEORYX / AXON_WITH_ZMQ / AXON_WITH_VSOMEIP 条件编入后端
├── include/axon/comm/
│   ├── types.h                  # EndpointState、TransportKind、E2EConfig/Status、QosPolicy、CommMetrics、各后端配置结构
│   ├── frame.h                  # 固定 40B FrameHeader、12B E2E 编解码与校验、FrameView、160 位主题哈希辅助
│   ├── transport.h              # ITransport（含 LoanSendBuffer(topic, size)）、IDirectRpcExtension、LoanedBuffer、TransportRegistry
│   ├── pubsub.h                 # Publisher / Subscriber 与 TypedPublisher<T> / TypedSubscriber<T>
│   ├── rpc.h                    # RpcServer / RpcClient、RpcContext（LoanReplyBuffer/CommitReply）与 TypedCall / TypedAsyncCall
│   ├── monitor.h                # CommMonitor 周期链路指标采样器
│   └── runtime.h                # CommRuntime 统一门面（多后端装配、调度器托管与确定性反序停机）
└── src/
    ├── frame.cpp                # FrameHeader 定宽小端编解码、CRC32 与 E2E 状态机校验实现
    ├── transport_registry.cpp   # Transport 创建器注册与按编译宏条件装配
    ├── inproc_transport.cpp     # 进程内 3 档 Slab 零堆传输与共享生命周期异步派发池（始终内置）
    ├── fastdds_transport.cpp    # [AXON_WITH_FASTDDS] FastDDS 2.14 LTS 跨平台跨进程/跨主机后端
    ├── iceoryx_transport.cpp    # [AXON_WITH_ICEORYX] Eclipse iceoryx 车规 FFI 零拷贝共享内存后端
    ├── zmq_transport.cpp        # [AXON_WITH_ZMQ, 选配] ZeroMQ 轻量消息后端（动态插件隔离）
    ├── someip_transport.cpp     # [AXON_WITH_VSOMEIP, 选配] vsomeip3 SOME/IP 直连后端
    ├── pubsub.cpp               # Publisher / Subscriber 原子并发状态管理与 E2E 封装
    ├── rpc.cpp                  # RpcServer / RpcClient 预分配定长槽位池、防 ABA 与在途回调排空
    ├── monitor.cpp              # CommMonitor CallbackGate 闭嘴排空采样实现
    └── runtime.cpp              # CommRuntime 并发启停串行化、回调线程延迟停机与 E2E/lifespan 装配

runtime/configs/
└── roudi_config.toml            # Iceoryx iox-roudi 目标板分级 MemPool 配置模板（Linux / QNX）
```

> **分步落地说明**：采用**先单点打透 `Iceoryx`、再依次引入其他后端**的节奏：先仅落地 `iceoryx_transport.cpp`、`LoanSendBuffer(topic, size)` 与 `roudi_config.toml`，完成跨进程验收并清退 `shm_transport.cpp` 后，再依次落地 `fastdds_transport.cpp`、`someip_transport.cpp` 与选配 `zmq_transport.cpp`（详见 §4.5）。

---

## 3. 统一帧协议、E2E 端到端保护与两阶段零拷贝流转

### 3.1 固定 40 字节 `FrameHeader` 与 12 字节 E2E 保护头

```text
+================================================================================+
| FrameHeader (固定 40B, 严格定宽小端显式编解码, 禁止依赖结构体内存填充)            |
+-----------+---------+-------+-------+---------------+----------------+---------+
| magic(4B) | ver(1B) |type(1)|flag(2)|endpoint_hash8 |correlation_id8 |ts_ns(8B)|
|  "AXCM"   |   1U    | 1..5  | bit0= |  FNV-1a 64b   | RPC关联号/序号  | 单调时钟 |
|           |         |       | E2E   |               |                |         |
+-----------+---------+-------+-------+---------------+----------------+---------+
| payload_size (4B, <= 16 MiB)        | header_crc32 (4B, 覆盖前 36B)            |
+================================================================================+
| [可选] E2E Header (12B, 仅当 flags & kFrameFlagE2EProtected 时存在)             |
+-----------------------+-----------------------+-----------------------+--------+
| e2e_crc32 (4B)        | data_id (4B)          | counter(1B)+rsv(3B)   |        |
| 覆盖 data_id+cnt+载荷  | 信号唯一标识           | Alive Counter (0..255)|        |
+-----------------------+-----------------------+-----------------------+--------+
| Business Payload (0 .. kMaxFramePayloadSize)                                   |
+================================================================================+
```

- **线格式校验**：读端收到帧后依次验证 `magic == 0x4158434DU`、`version == 1U`、`payload_size <= 16 MiB` 与 `header_crc32`。
- **E2E 保护与 `lifespan_ms` 过滤**：
  - 启用 `QosPolicy::e2e.enabled` 时，发送端通过 `Loan(kE2EHeaderBytes + user_len)` 一次性借用缓冲，写入 12B E2E 头与业务载荷并置 `kFrameFlagE2EProtected`；
  - 订阅端若同时配置了 `DispatchMode::kThreadPool`，`CommRuntime::CreateSubscriber` 自动强制切回单线程 `kEventLoop` 保序执行，消除多线程乱序导致的 `kWrongSequence` 误报；
  - 接收端在校验 `lifespan_ms`（若 `now_ns - header.timestamp_ns > lifespan_ms * 1e6` 则丢弃）与 E2E 后，将 `FrameView::payload` 切片剥离 12B E2E 头，并同步更新 `FrameView::header.payload_size = user_payload.Size()` 与 `FrameView::e2e_status`（`kInitial` / `kOk` / `kRepeated` / `kWrongSequence` / `kError`）。

### 3.2 `ITransport::LoanSendBuffer` 接口升级（Per-Topic 零拷贝契约）

为消除 `IceoryxTransport` 等 Per-Topic 内存池后端在借用阶段无法定位目标发布者的接口瓶颈，将两阶段借用契约升级为携带 `topic`：

```cpp
// 目标主接口（v2）：借用阶段明确目标 topic，使 Per-Topic 零拷贝后端可直接从对应 Publisher 借出 Chunk
[[nodiscard]] virtual axon::core::Result<LoanedBuffer> LoanSendBuffer(
    std::string_view topic, std::size_t payload_size) noexcept;
```

- **调用方天然持有所需 `topic`**：
  - `Publisher::Loan(size)` 已知自身 `topic_`；
  - `RpcClient::LoanRequestBuffer(method, size)` 已知目标请求主题 `axon/rpc/req/{svc}/{mtd}`；
  - `RpcContext::LoanReplyBuffer(size)` 已知回复主题 `axon/rpc/rep/{client_id}`。
- **各后端适配语义**：
  - `InProcTransport`：忽略 `topic`（非空校验后），直接从 3 档预分配 Slab 借槽；
  - `IceoryxTransport`：按 `topic` 定位或获取对应 `UntypedPublisher`，调用 `publisher.loan(kFrameHeaderSize + payload_size)`，返回偏移 `kFrameHeaderSize` 后的可写 `ByteSpan`；`CommitSendBuffer` 在头部回填 40B `FrameHeader` 后原地 `publisher.publish()`，全程零拷贝零堆；未提交析构时 `on_abort` 零堆调用 `publisher.release()`；
  - `FastDdsTransport` / `ZmqTransport`：从预分配发送缓冲池（或默认托管缓冲）借出，提交时组装帧并发送。

### 3.3 `TypedPublisher<T>` → `TypedSubscriber<T>` 端到端零拷贝与 E2E 时序图

```mermaid
sequenceDiagram
    autonumber
    participant App as 发送业务线程
    participant Pub as TypedPublisher(T)
    participant Serde as axon::serde
    participant Tr as ITransport (InProc / Iceoryx / FastDDS)
    participant EvLoop as EventLoop / 回调线程
    participant Sub as Subscriber 适配器 (E2E/Lifespan)
    participant Recv as 接收业务回调

    App->>Pub: Publish(const T& data)
    Pub->>Serde: CalcSerializedSize(data, codec)
    Serde-->>Pub: user_len
    Pub->>Tr: LoanSendBuffer(topic, user_len + 12B E2E)
    Note right of Tr: InProc 从 4K/64K/1M Slab 借槽<br/>Iceoryx 调 UntypedPublisher::loan() 原地借 Chunk<br/>FastDDS 从发送池借出
    Tr-->>Pub: LoanedBuffer (RAII, 失败经零堆 on_abort 自动归还)
    Pub->>Serde: SerializeTo(data, user_span, codec)
    opt E2E 启用
        Pub->>Pub: EncodeE2EHeader(data_id, ++counter, user_span)
    end
    Pub->>Tr: CommitSendBuffer(topic, header, std::move(loaned))
    Tr-->>App: Result::Ok()

    Tr->>EvLoop: 异步投递派发节点 (InProc/Iceoryx 零拷贝视图)
    EvLoop->>Sub: FrameView
    opt lifespan_ms > 0 且超期
        Sub-->>EvLoop: 直接丢弃帧 (不触发回调)
    end
    opt E2E 启用
        Sub->>Sub: VerifyE2EPayload → 剥离 12B 头 + 更新 payload_size & e2e_status
    end
    Sub->>Recv: DeserializeFrom(view.payload) → callback(obj)
    EvLoop->>Tr: 归还派发节点 / 释放 Slab 或 Iceoryx Sample 租约
```

---

## 4. 传输后端架构与详细设计

### 4.1 `InProcTransport`（内置进程内 3 档零堆后端）

#### 内部结构设计

```mermaid
flowchart LR
    subgraph Route["路由表 (RwLock 保护)"]
        TR["topic_routes_[hash64] → SubscriptionSlot (<=64/主题)"]
        TI["token_index_[token] → SubscriptionSlot"]
    end

    subgraph Pools["AsyncPools (std::shared_ptr 保活, 杜绝停机 UAF)"]
        S0["Slab Tier 0: 256 × 4 KiB"]
        S1["Slab Tier 1: 32 × 64 KiB"]
        S2["Slab Tier 2: 4 × 1 MiB (kInProcMaxPayloadBytes)"]
        DP["DispatchNodePool: 512 节点 (单指针 8B SBO 投递)"]
        PT["pending_tasks + drain_cv (停机严格排空)"]
    end

    Pub["Publish / CommitSendBuffer"] -->|"读锁栈上 StaticVector(64) 快照 → 解锁"| Route
    Pub -->|"按载荷选最小档位"| Pools
    DP -->|"kEventLoop"| EL["EventLoop"]
    DP -->|"kThreadPool"| TP["ThreadPool"]
    Pub -->|"kInline"| Inline["同步直调 InvokeSlot"]
```

- **全尺寸零堆**：最大单帧载荷 `kInProcMaxPayloadBytes = 1 MiB`（超限统一返回 `kInvalidArgument`）；单主题上限 `64` 订阅者（超限返回 `kBufferTooSmall`，无 `std::vector` 溢出分配）。
- **零 UAF 共享保活**：每个已入队的 `DispatchNode` 均持有 `std::shared_ptr<AsyncPools>` 与 `std::shared_ptr<SubscriptionSlot>`，并计入 `pending_tasks`；`Stop()` 串行化于 `lifecycle_mutex_ + stopping_ + stop_cv_`，支持回调线程重入与状态监听器重入不死锁。

---

### 4.2 `FastDdsTransport`（跨平台默认跨进程/跨主机主力，`fast-dds/2.14.3` LTS）

`FastDdsTransport` 基于 eProsima Fast DDS 2.14 LTS（**Apache-2.0**）实现，是 AxonRT 在 **Windows MSVC / Linux / QNX 全平台**的默认跨进程与跨主机通信主力，彻底消除中心 Broker 单点瓶颈与 Slow Joiner 丢首包问题。

#### 4.2.1 架构与通道复用设计

```mermaid
flowchart TB
    subgraph FastDdsTr["FastDdsTransport (单进程 1 个 DomainParticipant)"]
        DP["DomainParticipant (domain_id)<br/>自动传输: 同机 Builtin SHM + 跨机 UDPv4/TCP"]
        PubM["WriterCache (按 DDS Topic 缓存 DataWriter)<br/>杜绝临时建删引发 EDP 发现抖动"]
        SubM["ReaderMap (按订阅 Topic 绑定 DataReaderListener)<br/>on_data_available → 投递 EventLoop/ThreadPool"]
        CtrlBus["共享控制/RPC 通道策略 (可选聚合)<br/>避免动态 rpc/rep/{client_id} 触发频繁 EDP"]
        DP --> PubM
        DP --> SubM
        DP --> CtrlBus
    end

    subgraph Wire["RTPS 线格式载体 (General 模式)"]
        Raw["OctetSeq / RawFrameType<br/>[40B FrameHeader | 160b Topic 指纹 | Optional E2E | Payload]"]
    end

    PubM --> Raw
    Raw --> SubM
```

#### 4.2.2 关键车规工程设计要点

1. **EDP 发现延迟与动态 Topic 治理（核心防坑设计）**：
   - FastDDS 新建 `DataWriter` / `DataReader` 需要经过 RTPS EDP（Endpoint Discovery Protocol）元信息交换（通常耗时数毫秒至数十毫秒），匹配完成前发送会丢帧；
   - **静态/长生命周期业务 Topic（Event / Field / SD / RPC 请求）**：按 `topic` 缓存并复用 `DataWriter` 与 `DataReader`，支持配置 `reliability`（`kReliable` / `kBestEffort`）与 `durability`（`kVolatile` / `kTransientLocal`，配合 `history_depth` 消除晚加入丢首帧）；
   - **高动态 RPC 回复主题（`axon/rpc/rep/{client_id}`）**：在 `General` 模式下默认路由至预创建的共享回复 DDS Topic（如 `axon_rpc_reply_bus`）并借助 `FrameHeader::endpoint_hash`（或 DDS Partition / ContentFilteredTopic）在本地 O(1) 精准分发，彻底消除“每个新 `RpcClient` 首次调用必须等待 EDP 匹配几十毫秒”的延迟抖动。
2. **同机 SHM + 跨机 UDP 透明切换与多进程资源预算**：
   - 通过 `FastDdsTransportConfig::enable_shm` / `enable_udp` / `whitelist_interfaces` 显式配置传输描述符：
     - 本机多进程默认优先走 FastDDS 内置 SHM + Loopback UDP（用于 PDP 发现），调优 `shm_segment_size`（默认 512 KiB ~ 4 MiB 可配，避免 20+ 进程同机测试时默认大段占用过高内存）；
     - 跨机/多 ECU 部署开启指定网卡白名单（如车载以太网 VLAN 接口 IP）并支持初始对等节点列表 `initial_peers`（在禁用组播的交换机网络中切换单播发现）。
3. **回调线程隔离与停机闭嘴**：
   - FastDDS 内部接收线程（`DataReaderListener::on_data_available`）严禁直接执行上层业务回调或重入 FastDDS 实体销毁；
   - 监听回调仅完成 `take_next_sample`、校验 40B `FrameHeader` 与 `CallbackGate` 守卫后，投递至 `axon::io::EventLoop` 或 `ThreadPool` 执行；
   - `Stop()` 采用“先置 `stopping_` 阻断新回调 → 注销全部 Listener 指针（`set_listener(nullptr)`）→ 等待在途派发排空 → 逆序销毁 `DataReader` / `DataWriter` / `Topic` / `Subscriber` / `Publisher` / `DomainParticipant`”的确定性停机序，避免回调线程与销毁线程死锁。
4. **后续 `kDirect` 模式演进**：
   - 预留 `TransportMode::kDirect` 路径，后续可对接 FastDDS 原生 CDR 类型（IDL 代码生成）与 DDS-RPC，省去 `General` 模式 40B 封装头。

---

### 4.3 `IceoryxTransport`（Linux / QNX 车规级同机 FFI 真零拷贝主力，`iceoryx/2.0.8`）

`IceoryxTransport` 基于 Eclipse iceoryx（**Apache-2.0**）实现，面向 Linux / QNX 域控内需要 **ISO 26262 FFI 只读内存隔离、进程强杀自动回收 Chunk 以及 MB 级图像/点云端到端真零拷贝** 的核心场景。

#### 4.3.1 架构与 `iox-roudi` 协同模型

```mermaid
flowchart TB
    subgraph Daemon["目标板运行面守护进程 (runtime/)"]
        RouDi["iox-roudi 守护进程<br/>加载 runtime/configs/roudi_config.toml<br/>管理 Management Segment + 分级 Data MemPool<br/>监控进程心跳并在崩溃时自动回收全部租约 Chunk"]
    end

    subgraph ProcA["发布进程 A (只写本组 Data Segment)"]
        TrA["IceoryxTransport A<br/>PoshRuntime(app_name)"]
        PubMap["UntypedPublisher 缓存池<br/>(Service, Instance, Event) + 动态回复 LRU 淘汰"]
        Loan["LoanSendBuffer(topic, size)<br/>→ publisher.loan(40B + size)<br/>→ 原地序列化 → publish()"]
        TrA --- PubMap --- Loan
    end

    subgraph ProcB["订阅进程 B (MMU PROT_READ 只读映射 Data Segment)"]
        TrB["IceoryxTransport B<br/>PoshRuntime(app_name)"]
        WS["iox::popo::WaitSet 专用阻塞线程<br/>(0% 空闲 CPU, Per-Topic 精准唤醒)"]
        SubMap["UntypedSubscriber 表<br/>take() 零拷贝只读视图 → 投递 EventLoop/ThreadPool<br/>回调结束 release() 归还租约"]
        TrB --- WS --- SubMap
    end

    RouDi -. "Unix Socket 控制面 / 崩溃回收" .-> ProcA
    RouDi -. "Unix Socket 控制面 / 崩溃回收" .-> ProcB
    Loan == "共享内存物理页零拷贝 (发布者可写 / 订阅者只读)" ==> SubMap
```

#### 4.3.2 关键车规工程设计要点（v2.1 量产韧性增强）

1. **双基线能力对齐与容量配置化（启动预分配、热路径零堆）**：
   - 取消 `kRxLeasePoolCapacity` / `kRxDispatchPoolCapacity` / `kMaxMatchedSubRoutes` 等硬编码魔法数，统一由 `IceoryxTransportConfig` 驱动并在 `Start()` 阶段一次性预分配，稳态热路径仍保持 100% 零堆分配；
   - 支持全局默认 + `topic_overrides`（`IceoryxTopicConfig`）按主题精细覆写 `subscriber_queue_capacity`、`history_request`、`history_capacity`、原生背压策略与 `prewarm_publisher`。
2. **Per-Topic 真零拷贝、预热发布者与低争用读锁路径**：
   - 逻辑 `topic` 确定性映射为 iceoryx 三元组 `{service_name, instance_name, Event = sanitize(topic)}`（长度超 iceoryx 100B `IdString` 上限时采用固定前缀 + 双 64 位十六进制指纹，零堆无冲突）；
   - `Start()` 阶段为 `prewarm_publisher = true` 的主题提前创建 `UntypedPublisher` 并钉住（LRU 淘汰永不驱逐预热通道），避免首帧发现蒸发与热路径懒创建；
   - `pub_cache_lock_` 采用 `axon::osal::RwLock`，稳态 `LoanSendBuffer` 与 `CommitSendBuffer` 归属核验均只持共享读锁，消除跨主题全局互斥锁争用；未提交析构时 `LoanedBuffer` 经零堆 `on_abort` 直接 `release()`。
3. **显式背压透传、防队头阻塞公平配额与读端生命周期保活**：
   - 透传 Iceoryx 原生 `SubscriberOptions::queueFullPolicy`（`kDiscardOldest` / `kBlockProducer`）与 `PublisherOptions::subscriberTooSlowPolicy`（`kDiscardOldest` / `kWaitForConsumer`）；
   - 读端异步池（`RxAsyncPools`）支持 `PoolOverflowPolicy`（默认 `kDropNewest` 零阻塞；可选 `kBlockWithTimeout` + `pool_overflow_timeout_ms` 上限 `1000ms`），按**单帧总等待预算 + 首次超时即终止本帧阻塞**执行；**适用边界**：开启 `kBlockWithTimeout` 时单帧最多在 `axon_iox_rx` 线程阻塞至 `pool_overflow_timeout_ms`（期间延迟同实例其他 topic 与控制命令），高实时控制通道建议保持 `kDropNewest` 或独立传输实例；
   - `WaitSet` 接收线程对单通道单轮唤醒施加 `max_batch_per_channel` 批处理上限，控制面 `SendRxCommand()` 同步等待受 5s `WaitFor` 超时保护（超时返回 `kTimeout`）；
   - `Stop()` 前排空全部已借出读端样本，防止 `UntypedSubscriber` 析构时仍有未归还 Sample。
4. **细分 Monitor 指标与 `kDegraded` 故障降级语义**：
   - `CommMetrics` 在保留 `dropped_frames` 总计（`InProc` 与 `Iceoryx` 均严格满足 `dropped_frames == 各分因之和`）的同时，拆分记录 `loan_failures`、`lease_pool_exhausted`、`dispatch_pool_exhausted`、`executor_rejected`、`header_decode_errors`、`flow_control_triggered` 以及租约/帧池与派发池的 `in_use` / `high_watermark` / `capacity`（多后端聚合时 `high_watermark` 取最大值，单后端精确水位走 `SnapshotTransportMetrics(name)`）；注：当前池/端口上限错误复用 `StatusCode::kBufferTooSmall`（后续跨模块在 `axon::core` 引入 `kResourceExhausted` 后再细拆）；
   - `RxLoop` 按 `roudi_health_check_interval_ms`（默认 `0`=关闭以保持 0% 空闲 CPU；开启时须 `>= 100ms`，按该周期执行低频 UDS 静默探测）探测 `IsRouDiReachable()` 与控制通道代际指纹 `(st_dev, st_ino, st_mtime)`：连续 3 次探活失败（去抖防偶发抖动误锁）或检测到 RouDi 代际变更（含关闭巡检期间 RouDi 重启后再次 `Start()`）时，置位进程级失联闭锁标志 `g_posh_runtime_lost` 并单向迁移至 `EndpointState::kDegraded` 上报监听器；由于 iceoryx `PoshRuntime` 为不可重注册的进程级单例，**失联后同进程后续 `Start()` 直接返回 `kUnavailable`，须由运维/看门狗重启业务进程恢复**；
   - 同进程多实例共享 `PoshRuntime` 时校验 `app_name` 一致性：若首个实例已按显式名或默认 `axon_iox_<pid>` 初始化，后续实例传入空串或同名可正常共享，传入不同显式 `app_name` 返回 `kInvalidArgument`（杜绝静默忽略）。
5. **运行面 `roudi_config.toml`、前置条件与测试环境**：
   - 目标板运行面提供 `runtime/configs/roudi_config.toml`（已随 CMake 安装至 `share/axon_rt/configs/`），按典型车载消息尺寸分 4 档规划 MemPool（`2 KiB / 8 KiB / 256 KiB / 4 MiB`，单帧最大载荷受最高档位 4 MiB 约束；如需发送 4–16 MiB 帧须在目标板配置中追加 16 MiB 档位）；默认模板省略 `reader/writer` 便于开发与 CI，实车部署时按 POSIX Group 拆段启用硬件 MMU `PROT_READ` FFI 隔离；
   - **前置条件与不可恢复错误边界**：业务进程启动前须先启动 `iox-roudi`；`IceoryxTransport::Start()` 在调用 `PoshRuntime::initRuntime()` 前通过 `IoxIpcChannelType::isOutdated()` 静默探测 RouDi 控制通道（零未知进程心跳日志），未检测到 RouDi 时快速返回 `StatusCode::kUnavailable`；在 `kInline` 接收线程回调内禁止订阅尚未绑定 `WaitSet` 的全新主题（返回 `kInvalidArgument`）；
   - 单元测试与跨进程集成测试（`test_iceoryx.cpp`、`test_ipc_cross_process.cpp`、`test_soa_cross_process.cpp`）均通过 `TomlRouDiConfigFileProvider` 真实解析加载 `runtime/configs/roudi_config.toml`。
6. **跨平台边界与目标平台验收状态**：
   - 仅在 Linux / QNX（QNX 当前为**待目标板实测验证**状态）启用（`AXON_WITH_ICEORYX`，CMake 在 UNIX 默认 `ON`、Windows 默认 `OFF`）；未启用编译宏时，`TransportRegistry::Create(TransportKind::kIceoryx)` 返回 `StatusCode::kNotFound`（未注册），直接调用 `CreateIceoryxTransport()` 返回 `StatusCode::kUnavailable`。

#### 4.3.3 双参考基线能力对照矩阵（`InProcTransport` + `IceoryxTransport` 专项签核）

| 能力域 | 双参考基线能力摘要 | AxonRT 洁净室映射 | 落地结论 | 未对齐项说明 |
| :--- | :--- | :--- | :--- | :--- |
| 容量与分级配置 | 全局默认 + 按服务/主题覆写队列深度、Slab 大帧档位与池容量 | `InProcTransportConfig` + `IceoryxTransportConfig` + `IceoryxTopicConfig`（启动预分配零堆） | 完整对齐 | — |
| 背压与过载策略 | `QueueFullPolicy`（Block/NonBlock）+ 带宽速率流控 + 拥塞窗口 | `IceoryxQueueFullPolicy` / `IceoryxConsumerTooSlowPolicy` / `PoolOverflowPolicy`（单帧总预算） | **部分对齐** | 带宽/速率流控（`bytes/s`）、拥塞窗口及发布条件（`kValueChanged`/`kCycle`/`kJitter`）待后续 Phase 补齐 |
| 可观测性监控 | 分因失败计数、池峰值/当前水位、流控触发计数、方法级时延分布 | `CommMetrics` 细分失败计数 + 租约/派发池水位与高水位 | **部分对齐** | 按 MethodID 维度的处理时延/闭环时延直方图待后续扩展 |
| 公平调度与预热 | 防单通道队头阻塞 + 避免热路径懒建发现抖动 | `max_batch_per_channel` + `prewarm_publisher` + `RwLock` 读锁路径 | 洁净室等价增强 | — |
| 生命周期降级 | 底层通道失活进入降级态并上报监听器，支持故障恢复 | `roudi_health_check_interval_ms` 触发 `kReady → kDegraded` 上报 + 进程级 `g_posh_runtime_lost` 闭锁（后续 `Start()` 返回 `kUnavailable`） | **部分对齐** | iceoryx `PoshRuntime` 单例不可重注册，RouDi 失活/重启后须重启业务进程恢复（不支持进程内无重启重连） |

---

### 4.4 可选扩展传输插件（按需选配，默认关闭）

#### 4.4.1 `ZmqTransport`（**选配**，`with_zmq=False`，LGPLv3 动态插件隔离）

- **定位**：作为**纯选配后端**保留，适用于轻量跨主机调试桥接、脚本/工具链互通或特殊受限网络环境，**不作为默认跨进程主力**（默认主力为 `FastDDS` + `Iceoryx`）。
- **合规隔离红线**：由于 `libzmq` 采用 LGPLv3（带静态链接例外），`with_zmq` 默认关闭；启用时须保持共享库动态链接（`shared=True`），且严禁在核心公共头文件中暴露任何 ZeroMQ 类型。
- **拓扑能力**：支持点对点/星型直连（`pub_endpoint` / `sub_endpoints`）及内置可选 `zmq_proxy_steerable(XSUB, XPUB)` 多节点转发代理；收包线程基于 `zmq_poll(poll_timeout_ms)` 阻塞等待（空闲 0% CPU），支持 `snd_hwm` / `rcv_hwm` 高水位背压防 OOM。

#### 4.4.2 `SomeIpTransport`（**选配**，`with_vsomeip=False`，MPL-2.0）

- **定位**：面向跨 ECU / 跨 VLAN 传统车载以太网 SOA（配合 `axon::serde` 的 `CodecConfig::SomeIp()`），实现 `TransportMode::kDirect` 与 `IDirectRpcExtension` 能力查询接口；
- **依赖隔离**：`Boost`（`Asio`/`System`/`Thread`）仅在开启 `with_vsomeip=True` 时作为传递依赖接入，避免污染默认核心构建。

#### 4.4.3 `FdbusTransport` / `TcpTransport`（预留扩展）

- 保留 `TransportKind::kFdbus` 与 `TransportKind::kTcp` 枚举位，后续按需作为插件注册至 `TransportRegistry`。

---

### 4.5 架构决策记录（ADR）：弃用自研 `ShmTransport` v6 与 Strangler 迁移路径

#### 弃用原因（为何不再继续演进自研 SHM v6）

| 维度 | 自研 `ShmTransport` v6 的结构性天花板 | 切换至 `Iceoryx` + `FastDDS` 后的根治效果 |
| :--- | :--- | :--- |
| **进程崩溃资源回收** | 无中心守护进程，裸 `ref_count` 无归属记录；进程在 `Loan` 后或 `TryAddRef` 后被 `kill -9` 将导致 Chunk 永久泄漏，长期运行必然 Slab 耗尽 | `iox-roudi` 追踪每进程租约，崩溃时自动安全回收全部 Chunk；FastDDS 节点退出自动清理对端状态 |
| **MMU 级 FFI 隔离** | 控制块、环形队列与所有 Slab 混在同一 `PROT_READ \| PROT_WRITE` 段，QM 读端越界可破坏全局元数据与其他发布者数据 | Iceoryx 按 Segment + POSIX Group 分离权限，读端对数据页为硬件 `PROT_READ` 只读映射 |
| **跨主题隔离** | 单全局环导致高频主题唤醒全部无关读端（惊群），溢环时数据面直接冲刷控制面/SD 心跳 | Iceoryx 与 FastDDS 均为 Per-Topic 独立队列与精准唤醒，高低频彻底隔离 |
| **规模与内核对象** | 受 64 位位图限制硬上限 64 读端；单通道创建 65 个具名信号量，多通道时 `/dev/shm` 与句柄膨胀 | 跨进程读端无 64 硬编码上限（进程内单主题本地路由扇出上限由 `max_subscribers_per_topic` 配置，默认 64），控制面统一复用 |
| **验证与维护成本** | 2400+ 行自研跨进程无锁栈/环槽在 ARM64 弱内存序下形式化验证与长稳审计成本极高 | 复用业界广泛量产验证的 Apache-2.0 成熟协议栈 |

#### 分步演进与迁移路径（Iceoryx 优先打透 → 清退自研 SHM → 依次引入其他后端）

采用**“一次只引入一个三方库、先打透对接口要求最严苛的 `Iceoryx`、彻底清退自研 SHM 后再依次扩展其他后端”**的串行收敛节奏：

1. **Step 1（Phase 2.2b-1，当前 P0：`Iceoryx` 全量闭环 + 清退自研 SHM）**：
   - 更新 `conanfile.py`：仅先启用 `with_iceoryx`（`iceoryx/2.0.8`，Linux/QNX 默认 `True`，Windows 默认 `False`），其余三方传输选项暂保持默认 `False`；
   - 升级 `ITransport::LoanSendBuffer(topic, size)` 及全部调用点（`Publisher` / `RpcClient` / `RpcContext`），用最严苛的 Per-Topic 零拷贝需求一次定型接口；
   - 完成 `IceoryxTransport`、`runtime/configs/roudi_config.toml` 与单测；
   - 在 Linux/QNX 环境将 `tests/integration/test_shm_cross_process.cpp`（重命名为 `test_ipc_cross_process.cpp`）与 `tests/integration/soa/test_soa_cross_process.cpp` 切换至 `Iceoryx` 并验收通过（**过渡期边界**：Windows MSVC 在 Step 1 仅编入 `InProc` 跑同进程全量单测，跨进程测试按 `AXON_WITH_ICEORYX` 条件编译，待 Step 2 引入 `FastDDS` 后补齐 Windows 跨进程闭环）；
   - 验收全绿后一次性彻底删除 `modules/comm/src/shm_transport.cpp`、`TransportKind::kShm`、`ShmTransportConfig`、`ShmSlabTierConfig` 与 `CreateShmTransport()`；
   - **保留 `axon::osal` 底层原语**：`SharedMemory` 与 `CrossProcessNotifier` 属于 OSAL 通用能力（后续服务于 Phase 4 `axon::log` 共享内存日志通道、`axon::datacollect` 与跨进程工具），**不予删除**。
2. **Step 2（Phase 2.2b-2：`Iceoryx` 稳定后引入 `FastDdsTransport`）**：
   - 接入 `fast-dds/2.14.3` LTS（全平台默认 `True`），实现 `FastDdsTransport`（去中心化跨机数据总线 + 同步恢复 Windows MSVC 全量跨进程 Comm/SOA 集成测试闭环）。
3. **Step 3（后续按需依次引入选配后端）**：
   - 按需接入 `SomeIpTransport`（`vsomeip/3.5.3` + 联动 `boost`，面向跨 ECU / 跨 VLAN）与选配 `ZmqTransport`（`with_zmq=False` 默认关闭，LGPLv3 严格动态链接隔离）。

---

## 5. RPC、CommMonitor 与 CommRuntime 核心时序

### 5.1 `RpcClient` / `RpcServer` 端到端时序（预分配定长槽位池 + 防 ABA + 防死锁）

```mermaid
sequenceDiagram
    autonumber
    participant Caller as 调用线程
    participant Cli as RpcClient (定长 slots[N])
    participant EvLoop as EventLoop (定时器/回调)
    participant Tr as ITransport (InProc / FastDDS / Iceoryx)
    participant Srv as RpcServer / Handler

    alt Caller 位于 EventLoop 线程且调用同步 Call()
        Caller->>Cli: Call() / TypedCall()
        Cli->>EvLoop: IsInLoopThread() == true
        Cli-->>Caller: 立即返回 kInvalidArgument (杜绝同步自死锁)
    end

    Caller->>Cli: AsyncCall / TypedCall (大包走 LoanRequestBuffer 零堆)
    Cli->>Cli: O(1) 从空闲链表领槽 slot[idx]，生成 cid = [32b gen | 32b idx]
    Cli->>EvLoop: ScheduleOnce(timeout, OnTimeout(cid))
    Cli->>Tr: LoanSendBuffer("axon/rpc/req/{svc}/{mtd}", 8B+len) → CommitSendBuffer
    Tr->>Srv: 派发请求 → 构造 RpcContext(header, payload, reply_topic)
    Srv->>Tr: ctx.Reply(resp) / ctx.ReplyError(err) / LoanReplyBuffer→SerializeTo→CommitReply → 发往 "axon/rpc/rep/{client_id}"

    par 正常响应到达 vs 超时触发 (竞争 TakeSlotLocked 原子摘除)
        Tr->>Cli: OnReplyFrame(frame) → TakeSlotLocked(cid)
        Note over Cli: 仅成功摘除者递增 inflight_callbacks、<br/>CancelTimer 并执行回调；迟到响应直接丢弃计入指标
        Cli->>Caller: InvokeCallbackGuarded(Ok(resp)) → FinishInflightCallback()
    and 超时定时器先触发
        EvLoop->>Cli: OnTimeout(cid) → TakeSlotLocked(cid)
        Cli->>Caller: InvokeCallbackGuarded(Err(kTimeout)) → FinishInflightCallback()
    end

    Note over Caller,Cli: RpcClient::Stop() 严格闭嘴排空:
    Caller->>Cli: Stop()
    Cli->>Tr: Unsubscribe(reply_token) 阻断新响应
    Cli->>Cli: 零堆遍历 slots[] 取消定时器并回 Err(kUnavailable)
    Cli->>Cli: 等待 inflight_callbacks <= own_inflight (支持回调线程扣除自身后等待其他并发回调)
```

#### 5.1.1 `RpcContext` 应答契约与两阶段零拷贝（`rpc.h` / `rpc.cpp`）

- `PeerClientId()`：读取通用通道请求前缀中携带的调用方 `client_id`（0 表示未知），供 `IServiceAccessController` 授权与 `CallContext` 会话绑定。
- `Reply(payload)` / `ReplyError(error)`：常规一次性应答；底层发布失败时回滚 `replied_`，允许调用方安全回退到错误应答；重复应答返回 `kAlreadyExists`。
- `SupportsLoanReply()`：通用通道（`InProc` / `FastDDS` / `Iceoryx` / `ZMQ`）返回 `true`；直连模式（`IDirectRpcExtension`）返回 `false`。
- `LoanReplyBuffer(payload_size)`：两阶段零拷贝第一阶段，向底层 `ITransport::LoanSendBuffer(reply_topic_, payload_size)` 借用可写响应缓冲；直连模式/通道不可用返回 `kUnavailable`，超限返回 `kInvalidArgument`。
- `CommitReply(std::move(buffer))`：第二阶段，提交 `LoanedBuffer` 并发布响应；提交失败回滚 `replied_` 并归还缓冲；成功或回滚后均可用 `HasReplied()` 查询状态。
- 契约：单次请求至多一次最终应答；仅当 `!ctx.HasReplied()` 时可发送正常或错误应答。

### 5.2 `CommMonitor` 周期采样与闭嘴排空时序

```mermaid
sequenceDiagram
    autonumber
    participant App as 业务线程
    participant Mon as CommMonitor (CallbackGate)
    participant EvLoop as EventLoop
    participant Hub as RuntimeSnapshotHub (weak_ptr)
    participant Cb as MonitorCallback

    App->>Mon: Start(period, cb)
    Mon->>EvLoop: SchedulePeriodic(period, OnTick)
    loop 每 period 周期
        EvLoop->>Mon: OnTick()
        Mon->>Mon: gate->TryEnter() (stopping? 拒绝进入 : ++inflight)
        Mon->>Hub: weak_hub.lock() → 聚合全部存活 Transport + RuntimeMetricsStore
        Mon->>Cb: 锁外触发 cb(CommMetrics)
        Mon->>Mon: gate->Leave() (--inflight，若归零则唤醒 drain_cv)
    end
    App->>Mon: Stop()
    Mon->>Mon: gate->stopping = true
    Mon->>EvLoop: CancelTimer(handle)
    Mon->>Mon: WaitDrain() (若在回调自身线程跳过，否则等 inflight == 0)
    Mon-->>App: 返回 (保证之后零回调，且 CommRuntime 先析构亦无 UAF)
```

### 5.3 `CommRuntime` 确定性反序停机与回调线程延迟停机时序

```mermaid
sequenceDiagram
    autonumber
    participant Ext as 外部主线程 / ~CommRuntime
    participant CbTh as 受管回调线程 (EventLoop / ThreadPool / Transport rx)
    participant RT as CommRuntime
    participant Tr as ITransport 实例列表
    participant TP as ThreadPool
    participant EL as EventLoop

    alt 场景 A: 回调线程内直接调用 rt.Stop() (防自汇合/UAF/terminate)
        CbTh->>RT: Stop()
        RT->>RT: IsOnManagedThreadLocked() == true → 置 running_=false
        RT->>Tr: RequestStopAsync() (非阻塞标失活并唤醒接收/WaitSet线程)
        RT->>TP: RequestStopAsync() (保持 drain_on_stop_=true 释放已入队节点)
        RT->>EL: RequestStopAsync() (停机后跳过周期定时器，仅排空即时队列)
        RT-->>CbTh: 立即返回，保留对象存活
        Note over Ext,RT: 随后外部线程调用 rt.Stop() / ~CommRuntime() / rt.Start() 完成最终 Join
    end

    Note over Ext,EL: 场景 B: 外部线程执行完整确定性反序停机 (并发外部 Stop 由 stopping_ + stop_cv_ 串行化)
    Ext->>RT: Stop()
    RT->>RT: 锁内移出 transports_/pool_/loop_ 并登记只读 stopping_* 观察指针，置 stopping_=true
    RT->>RT: 安装 thread_local StoppingRuntimeGuard (防 TransportStateCallback(kStopped) 重入自死锁)
    RT->>Tr: 1. 逐一 Stop() (注销三方 Listener / 停 WaitSet 线程 + 排空全部在途回调)
    RT->>TP: 2. Stop(true) (排空全部已入队节点归还池与零拷贝样本，汇合全部 worker)
    RT->>EL: 3. Stop() (汇合 EventLoop 线程并清空队列)
    RT->>RT: 4. 锁内清除 stopping_* 观察指针 → 锁外销毁 pool/loop/transports → stopping_=false + NotifyAll()
    RT-->>Ext: 返回 (0 线程残留, 0 回调残留, 0 样本租约泄漏)
```

---

## 6. 状态机、全局锁序与使用红线

### 6.1 传输与端点生命周期状态机

```mermaid
stateDiagram-v2
    [*] --> kStopped
    kStopped --> kStarting: Start()
    kStarting --> kReady: 资源与底层栈就绪 / CAS kStarting→kReady
    kStarting --> kStopping: 启动并发 RequestStopAsync()
    kReady --> kDegraded: 底层链路断开 / 对端不可达 (保留供 Step 2/3 有状态后端)
    kDegraded --> kReady: 底层自动重连或对端重新匹配恢复
    kReady --> kStopping: Stop() / RequestStopAsync()
    kDegraded --> kStopping: Stop() / RequestStopAsync()
    kStopping --> kStopped: 线程汇合 + 在途回调归零 + 状态通知完成
```

> **后端状态覆盖说明**：`InProcTransport` 迁移路径为 `kStopped ↔ kStarting ↔ kReady ↔ kStopping ↔ kStopped`；`IceoryxTransport` 在开启 `roudi_health_check_interval_ms >= 100` 时支持 `kReady → kDegraded` 故障降级上报并置位进程级 `g_posh_runtime_lost`（iceoryx `PoshRuntime` 单例不可重注册，同进程后续 `Start()` 直接返回 `kUnavailable`，须重启业务进程恢复）。

### 6.2 全局锁序与严禁事项

1. **严格锁序（自上而下，严禁逆向加锁）**：
   `CommRuntime::lifecycle_mutex_` → `RpcClient::pending_mutex_` / `RpcServer::mutex_` → `ITransport::lifecycle_mutex_` → `ITransport::route_lock_` → `Slot::inflight_mutex` / `AsyncPools::dispatch_mutex`
2. **禁止持锁回调与三方线程直调业务**：
   - 任何用户回调（`MessageCallback`、`RpcMethodHandler`、`RpcResponseCallback`、`MonitorCallback`、`TransportStateCallback`）均在释放内部锁后触发；
   - 三方栈自有后台线程（如 FastDDS 内部监听线程、vsomeip 派发线程）必须经 `EventLoop` / `ThreadPool` 中转，避免三方内部锁与业务锁发生逆向死锁。
3. **析构与线程池契约**：
   - 允许在受管回调线程内调用 `CommRuntime::Stop()` 触发非阻塞停机，但**严禁**在受管回调线程内直接析构 `CommRuntime` / `ITransport` 实例本身（Debug 下 `assert` 拦截）；
   - 承载 `axon::comm` 派发节点的 `ThreadPool` 必须通过 `Stop(true)` 或 `RequestStopAsync()` 排空，禁止裸用 `Stop(false)` 丢弃队列导致池节点或零拷贝样本租约泄漏。

---

## 7. 公开配置项、Conan 依赖治理与环境变量

### 7.1 公开核心配置速查（零空壳字段）

| 配置结构 | 字段 | 真实消费路径与约束 |
| :--- | :--- | :--- |
| `QosPolicy` | `dispatch_mode` | Pub/Sub 与 RPC 均消费；启用 E2E 时 `kThreadPool` 自动切回 `kEventLoop` 保序 |
| `QosPolicy` | `lifespan_ms` | Pub/Sub 消费；0 不限，超期帧在订阅端丢弃 |
| `QosPolicy` | `codec` | `TypedPublisher`/`TypedSubscriber`/`RpcClient` 序列化线格式（`CompactBinary` / `SomeIp`） |
| `QosPolicy` | `max_pending_rpc` | `RpcClient` 预分配定长挂起槽位池容量 |
| `QosPolicy` | `transport_name` | `CommRuntime` 路由到对应命名后端，空串走 `default_transport_name` |
| `QosPolicy` | `e2e` | Pub/Sub 端到端 CRC32 + DataID + Alive Counter 保护 |
| `FastDdsTransportConfig` | `domain_id` / `participant_name` / `enable_shm` / `enable_udp` / `shm_segment_size` | FastDDS 域隔离、同机 SHM 与跨机 UDP 传输描述符及内存预算配置 |
| `FastDdsTransportConfig` | `reliable` / `transient_local` / `history_depth` / `whitelist_interfaces` / `initial_peers` / `shared_rpc_reply_topic` | QoS 可靠性/历史缓存、网卡白名单、单播初始对等列表与动态 RPC 回复通道复用开关 |
| `InProcTransportConfig` | `slab_tiers` / `dispatch_pool_capacity` / `max_subscribers_per_topic` / `pool_overflow_policy` / `pool_overflow_timeout_ms` | 进程内分级 Slab 容量与大帧档位扩展（上限 16 MiB）、派发池容量、背压超时与水位指标 |
| `IceoryxTransportConfig` | `app_name` / `service_name` / `instance_name` | Iceoryx `PoshRuntime` 进程唯一名与通信域分组标识 |
| `IceoryxTransportConfig` | `subscriber_queue_capacity` / `history_request` / `history_capacity` / `max_cached_publishers` / `poll_timeout_ms` | Per-Topic 默认队列深度、晚加入历史帧、动态 Publisher LRU 上限与 `WaitSet` 阻塞超时 |
| `IceoryxTransportConfig` | `rx_lease_pool_capacity` / `rx_dispatch_pool_capacity` / `max_subscribers_per_topic` / `max_batch_per_channel` | 启动期预分配租约池/派发槽容量、单主题路由上限与防队头阻塞单轮抽干配额 |
| `IceoryxTransportConfig` | `queue_full_policy` / `consumer_too_slow_policy` / `pool_overflow_policy` / `pool_overflow_timeout_ms` / `roudi_health_check_interval_ms` / `topic_overrides` | 原生背压透传、异步池满背压超时、RouDi 健康巡检（驱动 `kDegraded`）与按主题独立配置/预热覆盖 |
| `ZmqTransportConfig`（**选配**） | `pub_endpoint` / `sub_endpoints` / `bind_pub` / `bind_sub` / `enable_proxy` / `proxy_frontend_endpoint` / `proxy_backend_endpoint` / `io_threads` / `snd_hwm` / `rcv_hwm` / `poll_timeout_ms` | 仅在 `with_zmq=True` 时生效，配置点对点或内置 XSUB/XPUB 代理拓扑与高水位背压 |
| `SomeIpTransportConfig`（**选配**） | `app_name` / `config_file` | 仅在 `with_vsomeip=True` 时生效，指定 vsomeip 应用名与 JSON 路由配置 |

### 7.2 `conanfile.py` 三方依赖分层与按平台默认开关

为避免依赖膨胀与跨平台构建失败，三方库统一在 `conanfile.py` 声明版本锚点，并按“当前阶段是否消费 + OS 兼容性”控制默认值：

| Conan Option | 三方依赖版本 | 协议 | 默认值（Linux/QNX） | 默认值（Windows） | 引入批次 / 说明 |
| :--- | :--- | :---: | :---: | :---: | :--- |
| `with_iceoryx` | `iceoryx/2.0.8` | Apache-2.0 | **`True`** | `False` | **Step 1（当前 P0）** Linux/QNX 车规 FFI 真零拷贝主力，直接替代自研 SHM（MSVC 默认关） |
| `with_fastdds` | `fast-dds/2.14.3` | Apache-2.0 | `False`（Step 2 升 `True`） | `False`（Step 2 升 `True`） | **Step 2** 引入，待 `Iceoryx` 全量验收完成后接入，补齐跨机总线与 Windows 跨进程闭环 |
| `with_zmq` | `zeromq/4.3.5` + `cppzmq/4.11.0` | LGPLv3 | `False` | `False` | **Step 3 选配**轻量消息插件，启用时严格动态链接隔离 |
| `with_vsomeip` | `vsomeip/3.5.3`（联动 `boost`） | MPL-2.0 | `False` | `False` | **Step 3 选配**跨 ECU 车载以太网 SOME/IP（仅开启时引入 `boost`） |
| `with_fmt` / `with_json` / `with_openssl` / `with_zstd` | 对应稳定版（`nlohmann_json/3.11.3` 等） | 友好开源协议 | `False` | `False` | 既有基础选配（Phase 4 按模块逐一启用，Step 1 不擅自变更已有选项名） |

### 7.3 环境变量约定（Phase 4 配置中心规划约定，统一 `AXON_*` 前缀）

> **当前状态说明**：下表为 Phase 4 配置中心与部署工具链的统一命名约定；当前 Phase 2/3 核心运行时（`CommRuntime` / `SoaFramework`）由业务通过 `CommConfig` 结构体显式配置，尚未直接读取以下环境变量。

| 环境变量 | 说明 | 默认值 |
| :--- | :--- | :--- |
| `AXON_COMM_DEFAULT_TRANSPORT` | 默认传输后端（`inproc` / `fastdds` / `iceoryx` / 选配 `zmq`） | `inproc` |
| `AXON_COMM_DDS_DOMAIN_ID` | 覆写 FastDDS 默认通信域 ID（多实例/多测试隔离） | `0` |
| `AXON_COMM_ICEORYX_SERVICE` | 覆写 Iceoryx 默认 Service 通信域前缀 | `AxonComm` |
| `AXON_COMM_CONFIG` | 可选外部配置文件路径 | 空 |
| `AXON_ECU_NAME` | 当前节点/ECU 逻辑标识 | `local_ecu` |

---

## 8. 验证与迁移验收矩阵

| 测试套件 | 测试项 | 状态 |
| :--- | :--- | :---: |
| `tests/unit/comm/test_comm.cpp`（核心通用项） | 帧头 CRC/魔数/截断拦截、`InProc` 3 档全尺寸零堆（4K/16K/128K/1M）、单主题 64 订阅上限、Typed Serde 往返、RPC 同步/异步/超时/两阶段 `RpcContext::LoanReplyBuffer`、车规 E2E 全状态机、`lifespan_ms`、并发停机防死锁对抗、`CommMonitor` 闭嘴排空 | **已通过（基线）** |
| `tests/unit/comm/test_iceoryx.cpp`（`axon_iceoryx_test`，Linux/QNX） | `roudi_config.toml` 真实加载、配置与非法 `app_name` 拦截、`LoanSendBuffer(topic, size)` 端到端真零拷贝与跨后端混交拒绝、`RxLeaseSlot`/`RxDispatchSlot` POD 热路径 `operator new` 零堆守卫（>32B 绕过 SSO）、Publisher LRU 淘汰、外部并发 `Subscribe` + `kInline` 重入无死锁、4 写者高竞争与 `timedWait`、回调线程 `Stop()` | **已通过（Step 1）** |
| `tests/integration/test_ipc_cross_process.cpp`（`axon_ipc_test`） | 原 `test_shm_cross_process.cpp` 迁移：无 RouDi 快速返回 `kUnavailable`、双进程 Pub/Sub + 6 KiB 零拷贝 RPC、21 进程扇出、`SIGKILL` 强杀占满 16×4 MiB 档后 `iox-roudi` 自动全量回收验收；Step 2 扩展 `FastDDS` 全平台验收 | **已通过（Step 1 Linux）** |
| `tests/integration/soa/test_soa_cross_process.cpp`（`axon_soa_ipc_test`） | 21 进程跨进程 SOA 扇出、强杀 TTL 自愈、重启 Field 重同步、多域隔离与高频突发背压控制面韧性（加载 `roudi_config.toml`；Step 2 扩展全平台 `FastDDS`） | **已通过（Step 1 Linux）** |
| `tests/unit/comm/test_comm.cpp`（`FastDDS` 专项） | `LoanSendBuffer(topic, size)` 接口契约、EDP 匹配与 `TRANSIENT_LOCAL` 防丢首包、共享 RPC 回复通道低延迟闭环、同机多域 `domain_id` 隔离、并发 `Stop()` 确定性排空无 Listener UAF | **Step 2 验收** |
| `tests/unit/comm/test_comm.cpp`（`ZMQ` 选配专项） | `with_zmq=True` 时点对点与内置 `XSUB/XPUB` Proxy 收发、HWM 背压、优雅停机（默认关时不编入） | **Step 3 选配验收** |
| 质量门禁 | 洁净室合规扫描（0 违规）、MSVC/GCC/QNX Release 0 告警、独立 Red-Team 审计（0 P0 / 0 P1） | **持续门禁** |
