# `axon::comm` 模块详细设计文档

> **目标分层**：Phase 2 — 统一通信层（`modules/comm`）  
> **CMake Target**：`axon::comm`（共享/静态库名 `axon_comm`）  
> **C++ 命名空间**：`axon::comm`  
> **依赖**：`axon::base`、`axon::osal`、`axon::io`、`axon::serde`（严格遵守单向依赖矩阵，严禁依赖 `axon::soa` 及在公开头文件暴露三方库）  
> **文档状态**：与当前量产级实现（SHM v6 64 读端 / 全尺寸零堆 / 车规 E2E / 确定性停机 / `RpcContext` 两阶段零拷贝应答）100% 同步

---

## 1. 设计目标与总体架构

`axon::comm` 是 AxonRT 的统一通信枢纽，面向量产级车载域控（Linux / QNX，兼顾 Windows 本机开发）设计，承上衔接 `axon::soa` 与平台服务（`log`、`datacollect`、`iam`、`tsync`、`vm`），启下屏蔽进程内、共享内存及网络协议栈差异。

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
        Pub["Publisher / TypedPublisher(T)<br/>两阶段零拷贝 Loan→Serialize→Commit + E2E 封装"]
        Sub["Subscriber / TypedSubscriber(T)<br/>E2E 校验 / lifespan_ms 过滤 / 自动保序"]
        RpcS["RpcServer<br/>Method 路由 / RpcContext 零拷贝应答"]
        RpcC["RpcClient<br/>预分配定长挂起池 / 防 ABA / 防 Loop 线程死锁"]
    end

    subgraph TransportLayer["可插拔传输抽象层 (TransportRegistry)"]
        ITr["ITransport (General 模式)<br/>LoanSendBuffer / CommitSendBuffer / RequestStopAsync"]
        IDir["IDirectRpcTransport (可选 Direct 模式扩展)"]
        InProc["InProcTransport<br/>3档 Slab (4K/64K/1M) + 8B SBO 异步派发池"]
        Shm["ShmTransport (v6 协议)<br/>64b 单字原子环槽 + 4档无锁 Slab + 64槽 Per-Reader 唤醒"]
        Future["后续扩展插件 (conan options 隔离)<br/>TCP / ZeroMQ / SOME/IP / FDBus / Iceoryx / DDS"]
        ITr --> InProc
        ITr --> Shm
        ITr -.-> Future
        IDir -.-> Future
    end

    subgraph CoreLayer["Phase 1 基础调度与序列化层"]
        IO["axon::io<br/>EventLoop (单线程保序+定时器) / ThreadPool (优先级排空)"]
        OSAL["axon::osal<br/>SharedMemory / CrossProcessNotifier / Thread / Sync"]
        Serde["axon::serde<br/>编译期反射 / CompactBinary / SomeIp 零堆编解码"]
    end

    App --> RT
    RT --> Pub & Sub & RpcS & RpcC & Mon
    Pub & Sub & RpcS & RpcC --> ITr
    RpcS & RpcC -.可选.-> IDir
    InProc --> IO
    Shm --> IO & OSAL
    Pub & Sub & RpcC --> Serde
```

### 1.2 核心工程设计红线

1. **多传输共存与业务解耦**：`CommRuntime` 支持同进程同时挂载多个命名 `ITransport`（如 `"default"` 走 `InProc`，`"shm"` 走 `ShmTransport`），端点按 `QosPolicy::transport_name` 路由，业务代码零改动。
2. **全尺寸热路径零堆分配与两阶段零拷贝**：
   - `InProcTransport` 启动期预分配 3 档 Slab（`256×4 KiB` / `32×64 KiB` / `4×1 MiB`，上限 `kInProcMaxPayloadBytes = 1 MiB`）+ `512` 异步派发节点池（投递 lambda 仅捕获 8B 单指针，稳落 `std::function` SBO）；
   - `ShmTransport` 启动期映射共享内存 4 档无锁 Slab + 单字 64 位原子环槽，发送端原地序列化落盘、读端直接引用共享内存零拷贝扇出；
   - `RpcClient` 启动期预分配定长挂起槽位池 `slots[max_pending_rpc]`，大载荷请求经 `LoanRequestBuffer` / `AsyncCallLoaned` 零堆提交。
3. **无异常（`noexcept`）与严格闭嘴原则**：全部公开 API 返回 `[[nodiscard]] axon::core::Result<T>`；所有 `Stop()` / `Unsubscribe()` 均同步排空在途回调并保证返回后不再触发任何业务回调；严禁持锁调用外部回调。
4. **空闲零轮询**：`ShmTransport` 收包与初始化握手完全基于 `CrossProcessNotifier` 跨进程二值事件与条件变量，全路径无 `SleepFor` 轮询，空闲态 CPU 为 0%。
5. **跨平台零系统头泄漏**：`modules/comm` 内禁止包含 `<windows.h>` / `<pthread.h>` / `<unistd.h>` 等系统头，全部平台差异收敛在 `axon::osal`。

---

## 2. 目录结构

```text
modules/comm/
├── CMakeLists.txt
├── include/axon/comm/
│   ├── types.h                  # EndpointState、TransportKind、E2EConfig/Status、QosPolicy、CommMetrics、配置结构
│   ├── frame.h                  # 固定 40B FrameHeader、12B E2E 编解码与校验、FrameView、160 位主题哈希辅助
│   ├── transport.h              # ITransport、IDirectRpcTransport、LoanedBuffer、TransportRegistry、kInProcMaxPayloadBytes
│   ├── pubsub.h                 # Publisher / Subscriber 与 TypedPublisher<T> / TypedSubscriber<T>
│   ├── rpc.h                    # RpcServer / RpcClient、RpcContext（LoanReplyBuffer/CommitReply）与 TypedCall / TypedAsyncCall
│   ├── monitor.h                # CommMonitor 周期链路指标采样器
│   └── runtime.h                # CommRuntime 统一门面（多后端装配、调度器托管与确定性反序停机）
└── src/
    ├── frame.cpp                # FrameHeader 定宽小端编解码、CRC32 与 E2E 状态机校验实现
    ├── transport_registry.cpp   # Transport 创建器注册与查找
    ├── inproc_transport.cpp     # 进程内 3 档 Slab 零堆传输与共享生命周期异步派发池
    ├── shm_transport.cpp        # 跨进程共享内存 v6 无锁环形队列 + 64 槽 Per-Reader 二值事件唤醒
    ├── pubsub.cpp               # Publisher / Subscriber 原子并发状态管理与 E2E 封装
    ├── rpc.cpp                  # RpcServer / RpcClient 预分配定长槽位池、防 ABA 与在途回调排空
    ├── monitor.cpp              # CommMonitor CallbackGate 闭嘴排空采样实现
    └── runtime.cpp              # CommRuntime 并发启停串行化、回调线程延迟停机与 E2E/lifespan 装配
```

---

## 3. 统一帧协议、E2E 端到端保护与零拷贝流转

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

### 3.2 `TypedPublisher<T>` → `TypedSubscriber<T>` 端到端零拷贝与 E2E 时序图

```mermaid
sequenceDiagram
    autonumber
    participant App as 发送业务线程
    participant Pub as TypedPublisher(T)
    participant Serde as axon::serde
    participant Tr as ITransport (InProc / SHM)
    participant EvLoop as EventLoop / 回调线程
    participant Sub as Subscriber 适配器 (E2E/Lifespan)
    participant Recv as 接收业务回调

    App->>Pub: Publish(const T& data)
    Pub->>Serde: CalcSerializedSize(data, codec)
    Serde-->>Pub: user_len
    Pub->>Tr: LoanSendBuffer(user_len + 12B E2E)
    Note right of Tr: InProc 从 4K/64K/1M Slab 借槽<br/>SHM 从共享内存无锁 Slab 弹 Chunk
    Tr-->>Pub: LoanedBuffer (RAII, 失败自动归还)
    Pub->>Serde: SerializeTo(data, user_span, codec)
    opt E2E 启用
        Pub->>Pub: EncodeE2EHeader(data_id, ++counter, user_span)
    end
    Pub->>Tr: CommitSendBuffer(topic, header, std::move(loaned))
    Tr-->>App: Result::Ok() (全程 0 堆分配)

    Tr->>EvLoop: 投递 8B 单指针异步派发节点 (SBO 零堆)
    EvLoop->>Sub: FrameView (零拷贝视图)
    opt lifespan_ms > 0 且超期
        Sub-->>EvLoop: 直接丢弃帧 (不触发回调)
    end
    opt E2E 启用
        Sub->>Sub: VerifyE2EPayload → 剥离 12B 头 + 更新 payload_size & e2e_status
    end
    Sub->>Recv: DeserializeFrom(view.payload) → callback(obj)
    EvLoop->>Tr: 归还派发节点 & 释放 Slab/SHM Chunk ref_count
```

---

## 4. 内置传输后端架构与核心时序

### 4.1 `InProcTransport`（进程内 3 档零堆后端）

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
- **零 UAF 共享保活**：每个已入队的 `DispatchNode` 均持有 `std::shared_ptr<AsyncPools>` 与 `std::shared_ptr<SubscriptionSlot>`，并计入 `pending_tasks`；`Stop()` 串行化于 `lifecycle_mutex_ + stopping_ + stop_cv_`，先在写锁内标失活并移出路由，再在锁外逐一 `WaitSlotDrain` 与 `WaitDrain(loop_)`，支持回调线程重入与状态监听器重入不死锁。

---

### 4.2 `ShmTransport`（跨进程共享内存 v6 无锁零拷贝后端）

#### 4.2.1 共享内存物理内存布局（64B 缓存行对齐，单段连续映射）

```text
低地址 (base + 0x0000)
+======================================================================================+
| 1. ShmControlBlock (固定 4480B = 70 × 64B 缓存行，彻底消除核间伪共享)                  |
+--------------------------------------------------------------------------------------+
| CL0  [0x0000..0x003F] 只读配置与初始化栅栏:                                            |
|      init_state([32b gen | 32b state: 0=空/1=初始化中/2=就绪]) | magic("AXSM") |       |
|      version(6) | ring_count | tier_count | max_payload_bytes | max_readers(64)      |
+--------------------------------------------------------------------------------------+
| CL1  [0x0040..0x007F] 热路径全局写控 (与 CL0 隔离):                                    |
|      write_seq (全局发号器) | writer_heartbeat_ns | active_reader_mask (64 位位图)     |
+--------------------------------------------------------------------------------------+
| CL2..CL5 [0x0080..0x017F] tiers[0..3] (ShmSlabTierMeta, 每档独占 64B 缓存行):         |
|      free_head([32b ABA tag | 32b idx]) | chunks_offset | payload_bytes | stride | N |
+--------------------------------------------------------------------------------------+
| CL6..CL69 [0x0180..0x117F] readers[0..63] (ShmReaderSlot, 每读端独占 64B 缓存行):     |
|      state_gen([32b gen | 32b state: 0=空/1=活跃/2=过渡]) | waiting(0/1) | pid | hb   |
+======================================================================================+
| 2. ShmRingEntry[ring_count] (每槽 16B，无锁单字 64 位原子发布)                          |
|    atomic<uint64_t> packed: [高36位 lap (0=空, >=1有效) | 低28位 chunk_handle]         |
|    (chunk_handle = [高4位 tier_id | 低24位 chunk_idx])                                |
+======================================================================================+
| 3. Tier 0..N-1 分级 Slab MemPool (按 64B 对齐，写端原地写、读端零拷贝引用计数共享)       |
|    每个 Chunk = ShmChunkHeader(64B) + Payload[payload_bytes]:                         |
|      - atomic<uint32_t> ref_count (0=空闲, >=1 被环槽/在途读端引用)                     |
|      - uint32_t next_free (无锁空闲单链表索引)                                         |
|      - uint8_t  header_bytes[40] (序列化后的 40B FrameHeader)                          |
|      - uint64_t topic_hash2 + uint32_t topic_len (与 endpoint_hash 组成 160 位指纹)    |
+======================================================================================+
```

#### 4.2.2 首次打开初始化与首创者崩溃接管时序

```mermaid
sequenceDiagram
    autonumber
    participant P1 as 进程 A (首创者)
    participant SHM as ShmControlBlock.init_state
    participant Ev as CrossProcessNotifier (ch_init)
    participant P2 as 进程 B (并发打开者)

    P1->>SHM: CAS (0,0) → (gen=1, state=1) 胜出
    P2->>SHM: 读取 (gen=1, state=1) → 进入等待
    P2->>Ev: WaitFor(50ms) 阻塞等待 (零 SleepFor 轮询)

    loop 初始化各档 Slab 空闲链表 (每 64 个 Chunk)
        P1->>SHM: 校验 init_state == (1,1) (若被接管立即中止)
        P1->>SHM: 刷新 writer_heartbeat_ns = MonotonicNowNs()
    end

    alt 正常路径: 进程 A 完成初始化
        P1->>SHM: CAS (1,1) → (1,2) 发布就绪
        P1->>Ev: Notify() 唤醒等待进程
        P2->>SHM: 读取 state == 2 → 校验元数据匹配 → 注册 ReaderSlot
    else 异常路径: 进程 A 初始化中途 kill -9 崩溃
        P2->>SHM: 检测心跳停滞 >= 1.5s (含 hb==0 持续 1.5s)
        P2->>SHM: CAS (1,1) → (gen=2, state=1) 代次接管成功
        P2->>SHM: 重建全部控制块与空闲链表 → CAS (2,1) → (2,2) + Notify()
    end
```

#### 4.2.3 多写者单字原子提交 + Per-Reader 二值事件精准唤醒时序（v6，64 读端槽位）

```mermaid
sequenceDiagram
    autonumber
    participant W1 as 写进程 1
    participant W2 as 写进程 2 (并发同槽竞争)
    participant Ring as ShmRingEntry[idx].packed
    participant Slab as Slab Tier FreeList / ref_count
    participant RSlot as ShmReaderSlot[i] + Notifier[i]
    participant Rx as 读进程 i (axon_shm_rx)

    Note over Rx,RSlot: 读端空闲态：短自旋后通过双边 seq_cst Dekker 进入零 CPU 休眠
    Rx->>Rx: CpuRelax() × spin_iterations
    Rx->>RSlot: waiting.store(1, seq_cst)
    Rx->>Ring: 二次检查 write_seq <= next_seq (seq_cst)
    Rx->>RSlot: my_notifier.WaitFor(50ms) 阻塞休眠 (0% CPU)

    W1->>Slab: PopFreeChunk() → handle=A (ref_count=1)
    W1->>W1: 原地写 FrameHeader + 160 位主题指纹 + Payload
    W1->>Ring: ticket = write_seq.fetch_add(1, seq_cst)<br/>计算 slot_idx = ticket & mask, lap = (ticket/R) + 1
    Note over W1,W2: 即使 W1 领号后暂停、W2 领到同槽位 (ticket+R) 抢先发布 B:<br/>单字 64b CAS 保证仅胜出者替换并释放 old_handle，绝无数据竞争与 Chunk 泄漏
    W1->>Ring: CAS packed: old_raw (lap < target_lap) → Pack(target_lap, A) [seq_cst]
    alt CAS 胜出
        W1->>Slab: ReleaseChunk(old_handle) (独占释放被顶替旧帧)
    else 已被更高 lap 覆盖
        W1->>Slab: ReleaseChunk(A) (安全释放自身未入环 Chunk)
    end

    W1->>RSlot: 扫描 active_reader_mask 位图 (仅活跃读端)
    opt reader[i].waiting.exchange(0, seq_cst) == 1
        W1->>RSlot: notifier[i].Notify() (严格二值事件精准唤醒)
    end

    RSlot-->>Rx: 内核唤醒
    Rx->>Ring: raw1 = packed.load(acquire) → 校验 lap1 == expected_lap
    Rx->>Slab: TryAddRef(handle) (CAS ref_count > 0 → +1)
    Rx->>Ring: 二次校验 packed.load(acquire) == raw1 (防读取瞬间被覆盖)
    Rx->>Rx: 校验 40B FrameHeader + 160 位主题指纹 → 零拷贝投递 EventLoop/ThreadPool
    Note over Rx: 若读端槽位因长期卡顿被回收，PollLoop 自动重注册新槽位自愈，全程无 SleepFor
```

---

## 5. RPC、CommMonitor 与 CommRuntime 核心时序

### 5.1 `RpcClient` / `RpcServer` 端到端时序（预分配定长槽位池 + 防 ABA + 防死锁）

```mermaid
sequenceDiagram
    autonumber
    participant Caller as 调用线程
    participant Cli as RpcClient (定长 slots[N])
    participant EvLoop as EventLoop (定时器/回调)
    participant Tr as ITransport (InProc / SHM)
    participant Srv as RpcServer / Handler

    alt Caller 位于 EventLoop 线程且调用同步 Call()
        Caller->>Cli: Call() / TypedCall()
        Cli->>EvLoop: IsInLoopThread() == true
        Cli-->>Caller: 立即返回 kInvalidArgument (杜绝同步自死锁)
    end

    Caller->>Cli: AsyncCall / TypedCall (大包走 LoanRequestBuffer 零堆)
    Cli->>Cli: O(1) 从空闲链表领槽 slot[idx]，生成 cid = [32b gen | 32b idx]
    Cli->>EvLoop: ScheduleOnce(timeout, OnTimeout(cid))
    Cli->>Tr: Publish/CommitSendBuffer("axon/rpc/req/{svc}/{mtd}", 8B client_id + payload)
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
- `SupportsLoanReply()`：通用通道（InProc / SHM）返回 `true`；直连模式（`IDirectRpcTransport`）返回 `false`。
- `LoanReplyBuffer(payload_size)`：两阶段零拷贝第一阶段，从预分配 Slab 借用可写响应缓冲；直连模式/通道不可用返回 `kUnavailable`，超限返回 `kInvalidArgument`。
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
    participant CbTh as 受管回调线程 (EventLoop / ThreadPool / SHM rx)
    participant RT as CommRuntime
    participant Tr as ITransport 实例列表
    participant TP as ThreadPool
    participant EL as EventLoop

    alt 场景 A: 回调线程内直接调用 rt.Stop() (防自汇合/UAF/terminate)
        CbTh->>RT: Stop()
        RT->>RT: IsOnManagedThreadLocked() == true → 置 running_=false
        RT->>Tr: RequestStopAsync() (非阻塞标失活并唤醒 rx 线程)
        RT->>TP: RequestStopAsync() (保持 drain_on_stop_=true 释放已入队节点)
        RT->>EL: RequestStopAsync() (停机后跳过周期定时器，仅排空即时队列)
        RT-->>CbTh: 立即返回，保留对象存活
        Note over Ext,RT: 随后外部线程调用 rt.Stop() / ~CommRuntime() / rt.Start() 完成最终 Join
    end

    Note over Ext,EL: 场景 B: 外部线程执行完整确定性反序停机 (并发外部 Stop 由 stopping_ + stop_cv_ 串行化)
    Ext->>RT: Stop()
    RT->>RT: 锁内移出 transports_/pool_/loop_ 并登记只读 stopping_* 观察指针，置 stopping_=true
    RT->>RT: 安装 thread_local StoppingRuntimeGuard (防 TransportStateCallback(kStopped) 重入自死锁)
    RT->>Tr: 1. 逐一 Stop() (停 SHM rx 线程 + 排空全部 kInline/异步回调)
    RT->>TP: 2. Stop(true) (排空全部已入队节点归还池与 SHM Chunk，汇合全部 worker)
    RT->>EL: 3. Stop() (汇合 EventLoop 线程并清空队列)
    RT->>RT: 4. 锁内清除 stopping_* 观察指针 → 锁外销毁 pool/loop/transports → stopping_=false + NotifyAll()
    RT-->>Ext: 返回 (0 线程残留, 0 回调残留, 0 Chunk 泄漏)
```

---

## 6. 状态机、全局锁序与使用红线

### 6.1 传输与端点生命周期状态机

```mermaid
stateDiagram-v2
    [*] --> kStopped
    kStopped --> kStarting: Start()
    kStarting --> kReady: 资源就绪 / CAS kStarting→kReady
    kStarting --> kStopping: 启动并发 RequestStopAsync()
    kReady --> kDegraded: SHM 写端卡死超时 / 读端失槽
    kDegraded --> kReady: 收到有效帧或写端心跳恢复 / 失槽重注册自愈
    kReady --> kStopping: Stop() / RequestStopAsync()
    kDegraded --> kStopping: Stop() / RequestStopAsync()
    kStopping --> kStopped: 线程汇合 + 在途回调归零 + 状态通知完成
```

### 6.2 全局锁序与严禁事项

1. **严格锁序（自上而下，严禁逆向加锁）**：
   `CommRuntime::lifecycle_mutex_` → `RpcClient::pending_mutex_` / `RpcServer::mutex_` → `ITransport::lifecycle_mutex_` → `ITransport::route_lock_` → `Slot::inflight_mutex` / `AsyncPools::dispatch_mutex`
2. **禁止持锁回调**：任何用户回调（`MessageCallback`、`RpcMethodHandler`、`RpcResponseCallback`、`MonitorCallback`、`TransportStateCallback`）均在释放内部锁后触发；`TransportStateCallback` 通过 `std::shared_ptr<const TransportStateCallback>` 快照实现零堆拷贝。
3. **析构与线程池契约**：
   - 允许在受管回调线程内调用 `CommRuntime::Stop()` 触发非阻塞停机，但**严禁**在受管回调线程内直接析构 `CommRuntime` / `ITransport` 实例本身（Debug 下 `assert` 拦截）；
   - 承载 `axon::comm` 派发节点的 `ThreadPool` 必须通过 `Stop(true)` 或 `RequestStopAsync()` 排空，禁止裸用 `Stop(false)` 丢弃队列导致池节点/Chunk 泄漏。

---

## 7. 公开配置项、环境变量与后续扩展

### 7.1 公开核心配置速查（零空壳字段）

| 配置结构 | 字段 | 真实消费路径与约束 |
| :--- | :--- | :--- |
| `QosPolicy` | `dispatch_mode` | Pub/Sub 与 RPC 均消费；启用 E2E 时 `kThreadPool` 自动切回 `kEventLoop` 保序 |
| `QosPolicy` | `lifespan_ms` | Pub/Sub 消费；0 不限，超期帧在订阅端丢弃 |
| `QosPolicy` | `codec` | `TypedPublisher`/`TypedSubscriber`/`RpcClient` 序列化线格式（`CompactBinary` / `SomeIp`） |
| `QosPolicy` | `max_pending_rpc` | `RpcClient` 预分配定长挂起槽位池容量 |
| `QosPolicy` | `transport_name` | `CommRuntime` 路由到对应命名后端，空串走 `default_transport_name` |
| `QosPolicy` | `e2e` | Pub/Sub 端到端 CRC32 + DataID + Alive Counter 保护 |
| `ShmTransportConfig` | `channel_name` / `slot_count` / `max_payload_bytes` / `slab_tiers` | SHM 段映射与多档 Slab 规划（`slot_count` 须为 2 的幂次） |
| `ShmTransportConfig` | `spin_iterations` / `stalled_ring_timeout_ms` / `reader_stale_timeout_ms` / `rx_thread_priority` / `unlink_on_stop` | 短自旋次数、卡死降级阈值、死读端槽位回收（下限 200ms）、线程优先级、停机清理 |

### 7.2 环境变量约定（统一 `AXON_*` 前缀）

| 环境变量 | 说明 | 默认值 |
| :--- | :--- | :--- |
| `AXON_COMM_DEFAULT_TRANSPORT` | 默认传输后端（`inproc` / `shm`） | `inproc` |
| `AXON_COMM_SHM_PREFIX` | 共享内存段命名前缀（用于多实例/多测试隔离） | `axon_comm` |
| `AXON_COMM_CONFIG` | 可选外部配置文件路径 | 空 |
| `AXON_ECU_NAME` | 当前节点/ECU 逻辑标识 | `local_ecu` |

### 7.3 后续传输后端扩展路线

| 扩展后端 | 计划阶段 | Conan 开关 | 模式与对接方式 |
| :--- | :--- | :---: | :--- |
| **`TcpTransport`** | Phase 2.2b | 内置 | 基于 `axon::osal` Socket，`kGeneral` 模式帧边界定界 |
| **`ZmqTransport`** | Phase 2.2b | `with_zmq` | 插件注册至 `TransportRegistry`，异常在适配器边界捕获转换 |
| **`SomeIpTransport`（`vsomeip3`）** | Phase 3 后期 | `with_someip` | `kDirect` + `IDirectRpcTransport`，衔接 `CodecConfig::SomeIp()` 与 `axon::soa` |
| **`FdbusTransport`** | Phase 3 后期 | `with_fdbus` | `kDirect` + `IDirectRpcTransport`，支撑跨 OS 分布式服务总线 |
| **`IceoryxTransport` / `DdsTransport`** | Phase 5 | `with_iceoryx` / `with_dds` | 分别面向 MB 级图像/点云超大帧与跨芯片高吞吐数据总线 |

---

## 8. 实测验证矩阵（全部通过）

| 测试套件 | 测试项（20+ 用例） | 验证结论 |
| :--- | :--- | :---: |
| `tests/unit/comm/test_comm.cpp` | 帧头 CRC/魔数/截断拦截、InProc Pub/Sub & 广播、Typed Serde 往返、RPC 同步/异步/超时/错误码、CommMonitor 周期采样与闭嘴排空 | **通过** |
| `tests/unit/comm/test_comm.cpp` | 全尺寸零堆热路径（4K/16K/128K `TypedPublisher` & 大载荷 RPC、`kInProcMaxPayloadBytes = 1 MiB` 边界、单主题 64 订阅上限） | **通过** |
| `tests/unit/comm/test_comm.cpp` | SHM v6 多写者高并发竞争 0 Chunk 泄漏、64 槽 Per-Reader 精准广播唤醒与死槽回收、卡死槽降级 `kDegraded` 与自愈 `kReady` | **通过** |
| `tests/unit/comm/test_comm.cpp` | 车规 E2E 全状态机（`kInitial`/`kOk`/`kRepeated`/`kWrongSequence`/`kError`）、`E2E + kThreadPool` 自动保序、`lifespan_ms` 过期丢弃 | **通过** |
| `tests/unit/comm/test_comm.cpp` | 并发与防死锁对抗：EventLoop 线程同步 RPC 拒回、三种受管回调线程内调用 `rt.Stop()`、外部并发 `Stop()` 竞态、状态回调重入 `Stop()`/`Start()`、`RpcClient::Stop()` 双 worker 并发回调排空、`noexcept` 停机/注销 0 堆分配 | **通过** |
| `tests/unit/comm/test_comm.cpp` | `RpcContext` 两阶段零拷贝应答（`TestRpcContextLoanReplyAndCommit`）：直连模式 `SupportsLoanReply()==false` 拒绝借用、通用通道 8KiB 借用/序列化/提交、超大与前缀缓冲拒绝、`Reply`/`ReplyError`/`CommitReply` 发布失败统一回滚 `replied_` 防重发守卫 | **通过** |
| `tests/integration/test_shm_cross_process.cpp` | 双独立进程基于 SHM v6 的跨进程 Pub/Sub 广播与强类型 RPC 端到端闭环 | **通过** |
| 质量门禁 | 洁净室合规扫描（0 违规）、MSVC Release 0 警告、多轮独立 Red-Team 审计（0 P0 / 0 P1） | **通过** |
