# `axon::soa` — 车载 SOA 服务框架与应用生命周期详细设计

> **模块路径**：`modules/soa`  
> **CMake Target**：`axon::soa`（共享/静态库名 `axon_soa`）  
> **C++ 命名空间**：`axon::soa`  
> **所属阶段**：Phase 3（SOA 服务框架层）  
> **文档状态**：量产定稿版 v2.4（Batch 1+2 `ServiceDiscovery` + `E2EStateMachine`、Batch 3A `IServiceAccessController` + `ServiceSkeleton`、Batch 3B `EventPublisher<T>` + `ServiceProxy` + `EventSubscription` + `Sample<T>`、Batch 3C `FieldValue<T>` + `FieldSkeleton<T>` + `FieldProxy<T>`、Batch 4A `ServiceFramework` + `Application` 及 Batch 4B `tests/integration/soa/test_soa_cross_process.cpp` 跨进程 SHM v6 验收均已全量落地并通过独立 Red-Team 审计与 8/8 CTest 套件）

---

## 1. 模块定位与设计目标

`axon::soa` 构建于 `axon::comm`（统一通信层）与 `axon::serde`（编译期反射序列化层）之上，将底层的“原始主题 / 点对点 RPC 通道”升维为面向量产车载 SWC（Software Component）的**服务化编程模型与生命周期治理框架**。

### 1.1 核心职责边界

| 能力维度 | `axon::comm`（下层通道层） | `axon::soa`（本层服务框架） |
| :--- | :--- | :--- |
| **寻址模型** | 原始 `topic` / `service` 字符串 | 强身份四元组 `(service_name, instance_id, major_version, minor_version)` 与版本/线格式兼容契约 |
| **上下线治理** | 无服务发现与租约概念 | 去中心化 `ServiceDiscovery`（Offer / StopOffer / Find / TTL 租约 / epoch 变更检测 / 冲突收敛 / 有界发现表 / 动态心跳） |
| **交互原语** | 原始 Pub/Sub + 同步/异步 RPC | SOA 三元原语：**Method**（Sync / Async / OneWay）、**Event**（值回调 & `Sample<T>`）、**Field**（带版本号的权威缓存 + Notifier + Getter + Optional Setter） |
| **功能安全（E2E）** | 单帧 CRC32 + DataID + Alive Counter 校验 | 按主题维护 AUTOSAR 风格 `E2EStateMachine`（`kNoData`/`kInit`/`kValid`/`kInvalid`）、`Sample<T>` 状态透出与 Skeleton 入站异常上报 |
| **访问控制（IAM 钩子）** | 仅透出跨进程唯一 `peer_id` | Skeleton 侧 Method 级前置 `IServiceAccessController` 授权钩子（认证握手方法由 IAM Handler 自行解析凭据并绑定 `peer_id` 会话）；**明确仅覆盖 RPC 方法，不覆盖 Event / OneWay / SD 广播** |
| **进程生命周期** | 托管 `EventLoop` / `ThreadPool` / `ITransport` | `ServiceFramework` 同进程共享总装 + `Application` SWC 状态机 + OSAL 事件化退出信号 + 反序确定性停机 |

### 1.2 核心设计红线（量产约束）

1. **严格单向依赖**：仅依赖 `axon::base`、`axon::osal`、`axon::io`、`axon::serde`、`axon::comm`；**严禁**直接引用任何具体传输实现头文件（如 `InProc` / `FastDDS` / `Iceoryx` / `SOME/IP` / `ZMQ` / `FDBus`），底层切换传输后端时上层业务代码零改动。
2. **无异常核心路径**：所有公开 API 均标记 `noexcept` 并返回 `[[nodiscard]] axon::core::Result<T>`（错误域 `ErrorDomain::kSoa`）；用户回调与三方扩展中的意外异常全部在框架边界捕获隔离，内部可能分配的实现路径必须自行捕获 `std::bad_alloc` 并转换为错误码。
3. **纯值 DTO 与零虚基类热路径**：业务消息结构体直接复用 `axon::serde` 编译期反射（`AXON_SERDE_FIELDS`），**不强制继承多态基类**，不做每帧 `new` 工厂实例化；Event / Field / Method 热路径全程透传 `axon::comm` 两阶段零拷贝 `LoanSendBuffer` / `CommitSendBuffer`。
4. **全传输通用 E2E 与零空壳配置**：`E2EStateMachine` 与 `Sample<T>` 在 `InProc`、`FastDDS`、`Iceoryx` 及选配 `ZMQ`/`SOME/IP` 后端上均真实生效；所有公开配置字段、枚举值与错误码均有真实消费路径和单元测试覆盖。
5. **并发安全与严格闭嘴原则**：
   - 严禁持锁调用外部业务回调（发现回调、订阅回调、Method Handler、Field SetHandler、鉴权控制器、E2E 异常回调）；
   - 退订/停机（`StopFindService` / `StopOfferService` / `EventSubscription::Stop` / `ServiceProxy::Stop` / `ServiceSkeleton::Stop` / `Application::Stop`）均满足“返回后不再有回调进入”；
   - 禁止全局静态超时变量（按次显式传参，消除多线程超时覆盖竞态）；
   - 统一 `std::shared_ptr<IServiceAccessController>` 强引用托管，消除所有权不对称导致的鉴权静默失效风险。
6. **禁止空闲轮询与确定性派发**：
   - 服务发现 TTL 巡检与 Offer 心跳复用 `EventLoop` 定时器，退出信号通过 OSAL 事件化原语阻塞等待，**严禁**任何形式的 `SleepFor` / 低频轮询兜底；
   - 业务 Method Handler 默认派发至 `CommRuntime::ThreadPool`，避免单个慢 Handler 阻塞同进程服务发现心跳与 TTL 定时器。
7. **信任边界、容量边界与功能安全边界显式化**：
   - **安全信任边界**：`peer_id` 在通用通道模式下来自请求载荷前缀，**不是**传输层认证身份；IAM 授权钩子仅适用于可信总线域且仅覆盖 RPC 方法（不覆盖 Event / OneWay / SD 广播），跨域/不可信网络或事件保密诉求必须由传输后端提供认证与加密（如 `SO_PEERCRED` / QNX `ConnectClientInfo` / TLS / SecOC）并配合 Phase 4 `axon::iam`；
   - **容量与隔离边界**：`axon::comm` v2 规划以 **`FastDDS`**（全平台默认跨进程/跨主机，去中心化无固定 64 进程上限）与 **`Iceoryx`**（Linux/QNX 同机 MMU 只读 FFI 真零拷贝，受编译期 `MAX_PUBLISHERS`/`MAX_SUBSCRIBERS` 全局端口池约束）替代原自研 `ShmTransport` v6（64 读端原型），详见第 7 章与 `docs/modules/comm.md §4.5`；
   - **功能安全合规边界**：当前 E2E 为**车规风格 QM 级自研保护**（`axon::comm` CRC32-IEEE + 32b DataID + 8b Counter + `E2EStateMachine`），**并非**经认证的 AUTOSAR E2E Profile 1/2/4/7 合规实现（如 Profile 4 要求的 `CRC32P4` 多项式、Length 字段与标准偏移），亦不含 ISO 26262 安全手册与形式化安全论证；若目标服务承载 ASIL 信号，须按目标 Profile 4/7 扩展线格式插件并补齐故障注入测试报告与安全手册。

---

## 2. 目录结构与底层最小增量依赖

### 2.1 `modules/soa` 目录结构与分批交付状态

> **当前交付范围说明（Batch 1 ~ 4B 全量落地，严守零空壳配置与死字段红线）**：
> - **已落地（Batch 1 + Batch 2）**：`types.h`（服务身份、`ServiceAvailability`、`DiscoveryConfig`、零拷贝 `DiscoveredServiceView`、`DiscoveredService`、`DiscoveryDiagnostics`、`E2ESmState`/`E2ESmConfig`/`E2EStateMachine`）、`service_discovery.h` / `service_discovery.cpp`、`e2e_state_machine.cpp`、`routing.h`、`sd_protocol.h`、`validation.h`。
> - **已落地（Batch 3A）**：`access_control.h`（`AuthDecision`/`CallContext`/`AccessRequest`/`IServiceAccessController`）、`skeleton.h` / `skeleton.cpp` 核心（`E2EErrorView`/`E2EErrorCallback`、`ServiceSkeleton` 静态工厂 `Create`、Method Sync/Raw/OneWay、IAM 401/403 授权闭环、Offer/StopOffer/ResetOfferInterval、入站 E2E 上报、`ReplyErrorCount()` 与停机闭嘴排空）及底层 `RpcContext::LoanReplyBuffer`/`CommitReply`。
> - **已落地（Batch 3B）**：`types.h` 新增 `SubscriptionState`、`Sample<T>`、`ProxyOptions`；`skeleton.h` / `skeleton.cpp` 补齐 `EventPublisher<T>` 与 `ServiceSkeleton::CreateEvent<T>()`；新建 `proxy.h` / `proxy.cpp` 落地 `AvailabilityCallback`、`SubscriptionStateCallback`、`EventSubscription` 与 `ServiceProxy` 核心（发现绑定与初始快照异步投递、受管线程防死锁拦截、Method Sync/Async/OneWay、Event 值回调 & `Sample<T>` E2E 状态机联动、停机闭嘴排空）。
> - **已落地（Batch 3C）**：`types.h` 新增 `FieldValue<T>`；`skeleton.h` / `skeleton.cpp` 补齐 `FieldSkeleton<T>`（含 `Update`/`Get`/`Stop`/`IsReady`/`Topic`、单调版本号、在途 `set_validator` 排空）与 `ServiceSkeleton::CreateField<T>()`；`proxy.h` / `proxy.cpp` 补齐 `FieldProxy<T>`（含 `Get`/`Set`/`Subscribe`/`SubscribeSample`/`Stop`/`FieldName`、按订阅独立防乱序版本水位、防 RPC 飞行期重启 epoch 污染、在途回调排空）与 `ServiceProxy::Field<T>()`。
> - **已落地（Batch 4A + 4B）**：`types.h` 新增 `AppIdentity`、`SoaConfig`；新建 `framework.h` / `framework.cpp`（`ServiceFramework`、`AXON_*` 环境变量三级优先级合并、TTL 同步夹紧、线程安全值快照 `Identity()` / `EffectiveConfig()`、双形态 `CreateSkeleton` / `CreateProxy` 与反序停机）、`application.h` / `application.cpp`（`Application` 五态状态机、受管/初始化线程防死锁、`WaitForShutdown()` 事件化退出）及 `tests/integration/soa/test_soa_cross_process.cpp`（4 大跨进程 SHM v6 集成验收场景）。

```text
modules/soa/
├── CMakeLists.txt
├── include/axon/soa/
│   ├── types.h                 # [已落地] 全量公共类型（服务身份、DiscoveryConfig、DiscoveredServiceView/DiscoveredService、
│   │                           #          DiscoveryDiagnostics、E2EStateMachine、ServiceOpStatus、SkeletonOptions、
│   │                           #          SubscriptionState、Sample<T>、ProxyOptions、FieldValue<T>、AppIdentity、SoaConfig）
│   ├── service_discovery.h     # [已落地] ServiceDiscovery（Offer/StopOffer/Find/TTL/心跳调频/诊断，零堆回调视图与非拥有回调）
│   ├── access_control.h        # [已落地] AuthDecision、CallContext、AccessRequest、IServiceAccessController（平凡零堆视图）
│   ├── skeleton.h              # [已落地] E2EErrorView、E2EErrorCallback、ServiceSkeleton、EventPublisher<T>、FieldSkeleton<T>
│   ├── proxy.h                 # [已落地] AvailabilityCallback、SubscriptionStateCallback、EventSubscription、ServiceProxy、FieldProxy<T>
│   ├── framework.h             # [已落地] ServiceFramework（同进程共享总装上下文，创建 Skeleton / Proxy）
│   └── application.h           # [已落地] Application（SWC 生命周期状态机、OSAL 退出信号事件托管与反序停机）
└── src/
    ├── e2e_state_machine.cpp   # [已落地] E2EStateMachine 定长环形滑动窗口实现
    ├── routing.h               # [已落地] 内部确定性路由名格式化器（栈缓冲零分配优先）
    ├── sd_protocol.h           # [已落地] 内部 SD 控制面二进制报文定义与零堆小端定宽编解码
    ├── validation.h            # [已落地] 统一名称/版本/配置校验与预留前缀规则
    ├── service_discovery.cpp   # [已落地] ServiceDiscovery 实现（零堆预分配槽位表、心跳、TTL 巡检、CallbackGate）
    ├── skeleton.cpp            # [已落地] ServiceSkeleton 核心、EventPublisher 与 FieldSkeleton 支撑实现
    ├── proxy.cpp               # [已落地] ServiceProxy、EventSubscription 与 FieldProxy 支撑实现
    ├── framework.cpp           # [已落地] ServiceFramework 生命周期、环境变量合并与对象工厂实现
    └── application.cpp         # [已落地] Application 五态状态机与事件化退出实现
```

### 2.2 对底层模块的 5 处最小增量补齐（均已落地并通过单元测试与 21 进程跨进程验收）

遵循“缺少底层原语时先干净下沉、严禁上层写临时 workaround”原则，在进入 `modules/soa` 编码前已对 `axon::base`、`axon::osal` 与 `axon::comm` 完成以下 5 处向后兼容的底层补齐并全量通过 CTest：

1. **`axon::core::StatusCode`（`modules/core/base/include/axon/core/error_code.h`）**：
   - 已新增 `kUnauthorized = 10`（未认证 / 令牌过期 / 非法令牌），与现有 `kPermissionDenied = 4`（身份合法但无权限）正交分离，使 `ServiceProxy` 能够精准区分“应触发重鉴权（401）”与“永久无权限禁止重试（403）”。
2. **`axon::osal` 事件化退出信号桥（`modules/core/osal/include/axon/osal/process.h` & `src/process.cpp`）**：
   - 已新增 `[[nodiscard]] axon::core::Result<bool> WaitForShutdown(Milliseconds timeout = Milliseconds(-1)) noexcept;`，并与 `InstallShutdownSignalHandler()` / `RequestShutdown()` / `ResetShutdownRequest()` 协同：
     - **POSIX / QNX**：采用异步信号安全 `self-pipe`（`O_NONBLOCK | O_CLOEXEC`）+ `sigaction` + `poll()`（抗 `EINTR`），信号处理函数仅执行 1 字节非阻塞 `write`；
     - **Windows**：采用 `SetConsoleCtrlHandler` + 手动重置 Win32 `Event` + `std::signal` 自动重挂，电平触发广播唤醒全部等待线程，空闲 CPU 占用 0%，彻底杜绝任何轮询兜底。
3. **`axon::comm::RpcContext`（`modules/comm/include/axon/comm/rpc.h` & `src/rpc.cpp`）**：
   - 已新增只读方法 `[[nodiscard]] std::uint64_t PeerClientId() const noexcept;`。
   - 通用通道模式在解包请求前缀 8B `client_id` 时直接存入成员（零解析开销、零堆分配）；直连模式由传输插件填充，供 `CallContext` 与 `IServiceAccessController` 识别跨进程调用方身份。
4. **`axon::comm::CommRuntime`（`modules/comm/include/axon/comm/runtime.h` & `src/runtime.cpp`）**：
   - 已新增只读方法 `[[nodiscard]] std::weak_ptr<axon::io::EventLoop> EventLoop() const noexcept;`，供 `ServiceDiscovery` 复用运行时事件循环执行周期 Offer 心跳与 TTL 巡检定时器（整进程零额外后台线程）；
   - 已新增只读方法 `[[nodiscard]] bool IsOnManagedThread() const noexcept;`（覆盖 EventLoop、ThreadPool 与全部已挂载 Transport 接收线程，含停机排空期），供 SOA 阻塞调用入口统一防死锁检测。
5. **`axon::comm` 跨进程后端演进衔接**：
   - Phase 3 初版验收已基于自研 `ShmTransport` v6（`kMaxShmReaders = 64U`）跑通 21 独立进程跨进程 SOA 全原语闭环；
   - 按 `docs/modules/comm.md` v2 决策，先专注完成 `IceoryxTransport` 全量闭环并清退自研 `ShmTransport` v6，再依次引入 `FastDdsTransport` 及选配 `SomeIpTransport`/`ZmqTransport`；`axon::soa` 层代码无需任何改动，仅切换 `SoaConfig::comm.transports` 配置并迁移集成测试即可。

---

## 3. 确定性路由命名规范与版本/线格式兼容规则

### 3.1 服务身份、名称校验与版本兼容

```cpp
namespace axon::soa {

struct ServiceVersion {
    std::uint16_t major{1U};  ///< 主版本号：破坏性变更递增，必须严格一致
    std::uint16_t minor{0U};  ///< 次版本号：兼容性变更递增，服务端须 >= 客户端期望值

    [[nodiscard]] constexpr bool IsCompatibleWith(const ServiceVersion& required) const noexcept {
        return major == required.major && minor >= required.minor;
    }
};

struct ServiceInstanceId {
    std::string service_name{};  ///< 逻辑服务名（1..64B，字符集 [A-Za-z0-9_.-]）
    std::uint16_t instance_id{1U};  ///< 实例编号（1..0xFFFE；0xFFFF 表示任意实例通配符，仅用于 Find）
    ServiceVersion version{};       ///< 接口版本
};

inline constexpr std::uint16_t kAnyInstanceId = 0xFFFFU;

}  // namespace axon::soa
```

- **`ServiceInstanceId` 严格全序比较**：`operator<` / `operator==` 完整比较 `(service_name, instance_id, version.major, version.minor)` 四元组；发现表键为 `(service_name, instance_id, version.major)`（minor 不参与键，未命中兼容版本时视为不可用）。
- **统一名称校验（`validation.h` 唯一实现）**：
  - `service_name`、`method_name`、`event_name`、`field_name` 均须非空且长度上限 64 字节；
  - 字符集统一限定为 `[A-Za-z0-9_.-]`，**禁止** `/`、空白及控制字符；保留前缀 `__` 禁止用于用户自定义方法名/事件名/字段名；
  - 由于内部 `__get_<field>` / `__set_<field>` 会占用 6 字节前缀，`field_name` 长度上限收紧为 **58 字节**；
  - 校验失败在注册/创建入口直接返回 `kInvalidArgument`；发现报文中的非法名称静默丢弃并计入诊断。

### 3.2 底层 `axon::comm` 路由映射表

所有 SOA 语义到 `axon::comm` 通道的映射在内部 `routing.h` 中唯一定义，采用栈缓冲格式化（长度 `<= 256B` 零堆分配）；`<instance>` 与 `<major>` 固定为**十进制无前导零**格式：

| SOA 原语 | 底层 `axon::comm` 载体 | 路由名格式 |
| :--- | :--- | :--- |
| **Method（Sync / Async）** | `RpcServer` / `RpcClient` | 服务名：`soa/<service>/<instance>/v<major>`；方法名：`<method>` |
| **Method（OneWay）** | `Publisher` / `Subscriber` | 主题名：`soa/<service>/<instance>/v<major>/ow/<method>` |
| **Event** | `Publisher` / `Subscriber` | 主题名：`soa/<service>/<instance>/v<major>/evt/<event>` |
| **Field Notifier** | `Publisher` / `Subscriber` | 主题名：`soa/<service>/<instance>/v<major>/fld/<field>` |
| **Field Getter** | `RpcServer` / `RpcClient` | 同服务 RPC；方法名：`__get_<field>` |
| **Field Setter** | `RpcServer` / `RpcClient` | 同服务 RPC；方法名：`__set_<field>` |
| **SD 广播（Offer / StopOffer）** | `Publisher` / `Subscriber` | 主题名：`axon/soa/sd/announce` |
| **SD 主动探测（Find）** | `Publisher` / `Subscriber` | 主题名：`axon/soa/sd/query` |

> **说明**：Method（Sync / Async）与 Field Getter / Setter 共用同一个 `ServiceSkeleton` 的 `RpcServer` 实例，因此 **Field Getter / Setter 同样自动受访问控制钩子保护**；最长路由 `axon/rpc/req/` + 服务名（81B）+ `/` + 方法名（64B）= 159B，小于 comm 的 256B 栈缓冲上限。

### 3.3 线格式兼容硬约束（IDL 与版本治理）

1. **`minor` 兼容的充要条件**：在默认 `CompactBinary` 与 `SomeIp` 两种线格式下，结构体成员均按声明顺序依次编码（无字段标签）。因此 `minor` 递增被允许的变更**仅限**：
   - 在结构体**尾部追加**新字段（旧读端解析完已知字段后忽略尾部多余字节）；
   - 新增 Method / Event / Field 接口；
   - **严禁**删除字段、重排字段、修改字段类型或语义、修改已有枚举值数值、修改容器元素类型。
   - 该规则由 Phase 3 Step 2 的 IDL 代码生成器在 schema 比对阶段强制校验，不满足即拒绝生成并报错。
2. **编解码配置一致性**：业务载荷的 `CodecConfig`（`CompactBinary` / `SomeIp`）属于接口契约的一部分，由 IDL 生成代码显式写入 Proxy/Skeleton 的 `QosPolicy::codec`，并通过 SD 报文的 `wire_codec` 字段在发现阶段交叉校验；发现到的 `wire_codec` 与本端期望不一致时视为不兼容服务（不上报 `kAvailable`，计入 `transport_mismatch_drops` 以外的 `codec_mismatch_drops`）。
3. **默认线格式**：SD 控制面固定使用 `CompactBinary`（不受 `SoaConfig::default_codec` 影响）；`SoaConfig::default_codec` 仅作为未显式指定业务 `QosPolicy::codec` 时的缺省值。
4. **SD 报文演进**：`SdPacketView::protocol_version` 不匹配的报文一律静默丢弃并计入诊断；未来升级协议版本时，新版本代码必须显式支持解析旧版本报文，不得依赖位置编码的“尾部忽略”行为（收端严格校验 `pos == wire.Size()` 拒绝尾部垃圾字节）。

---

## 4. 服务发现协议与治理机制（`ServiceDiscovery`）

### 4.1 SD 控制面二进制线格式（`sd_protocol.h`）

控制面报文采用与 `axon::serde::CodecConfig::CompactBinary()`（小端定宽）字节级完全一致的零堆手写编解码（支持 `std::string_view` 零拷贝解码与固定偏移原地回写 `offer_seq`，不引入 JSON 解析开销）：

```cpp
/// @brief [热路径/协议视图] SD 控制面消息类型枚举
enum class SdMessageKind : std::uint8_t {
    kOffer = 1U,      ///< 服务端上线通知或周期租约续期
    kStopOffer = 2U,  ///< 服务端显式下线通知
    kFind = 3U,       ///< 客户端主动探测在线服务
};

/// @brief [热路径/协议视图] 零拷贝 SD 报文视图（严禁含 std::string/std::vector，须保持 trivially copyable）
struct SdPacketView {
    std::uint32_t magic{0x41585344U};       ///< 魔数 "AXSD"
    std::uint8_t protocol_version{1U};      ///< SD 协议版本（当前为 1）
    std::uint8_t kind{0U};                  ///< SdMessageKind
    std::uint8_t wire_codec{0U};            ///< 业务载荷线格式（0=CompactBinary,1=SomeIp,2=SomeIpTlv）
    std::uint8_t reserved{0U};              ///< 对齐保留，发送必须置 0，接收必须忽略
    std::uint16_t instance_id{0U};          ///< 实例号（kFind 允许 kAnyInstanceId）
    std::uint16_t major_version{0U};        ///< 主版本
    std::uint16_t minor_version{0U};        ///< 次版本（kFind 表示最低要求版本）
    std::uint32_t ttl_ms{0U};               ///< 租约有效期（毫秒，仅 kOffer 有效；0 表示无效）
    std::uint32_t heartbeat_hint_ms{0U};    ///< 发布方当前 Offer 广播周期（毫秒），接收端校验 ttl_ms >= 3*heartbeat_hint_ms 并透出到 DiscoveredService 供监控
    std::uint32_t offer_seq{0U};            ///< 同实例生命周期内严格自增的报文序号（从 1 开始；过滤同实例网络乱序旧帧，周期发包仅原地回写 4B 零堆分配）
    std::uint64_t provider_pid{0U};         ///< 发布方进程 PID
    std::uint64_t provider_epoch{0U};       ///< 跨进程重启与跨 ECU 冷重启递增代次（见 §4.3）
    std::string_view service_name{};        ///< 服务逻辑名只读零拷贝视图（1..64B，生命周期绑定入站 wire 缓冲）
    std::string_view transport_name{};      ///< 服务业务通道所在传输名只读零拷贝视图（空串表示默认传输）
};
static_assert(std::is_trivially_copyable_v<SdPacketView>);
```

- **畸形报文防护**：收包端严格校验 `magic == 0x41585344U`、`protocol_version == 1U`、`kind ∈ {1,2,3}`、`wire_codec <= 2`、`service_name` 非空且合法、`kOffer`/`kStopOffer` 时 `provider_epoch > 0 && offer_seq > 0`；非法帧静默丢弃并计入 `malformed_packets` 诊断，不崩溃、不污染发现表。
- **有界发现表**：远端实例表容量上限由 `DiscoveryConfig::max_remote_instances`（默认 256）控制；表满且收到新实例时丢弃该 Offer 并计入 `table_overflow_drops`，禁止无界增长。
- **零堆心跳**：Offer 报文按配置预编码到固定成员缓冲（无 `std::string` 重复构造），周期心跳仅在固定偏移原地写入递增后的 4B `offer_seq` 后直接 `Publisher::Publish(ConstByteSpan)` 发布。

### 4.2 服务发现交互与崩溃自愈时序

```mermaid
sequenceDiagram
    autonumber
    participant Skel as ServiceSkeleton (进程 A)
    participant SDA as ServiceDiscovery A
    participant Bus as axon::comm (InProc / FastDDS / Iceoryx)
    participant SDB as ServiceDiscovery B
    participant Prox as ServiceProxy (进程 B)

    Note over Prox,SDB: 场景 1：客户端先启动，服务端后上线
    Prox->>SDB: StartFindService(svc_id, on_avail)
    SDB->>Bus: Publish(sd/query, kFind{svc_id})
    Skel->>SDA: OfferService()
    SDA->>SDA: 生成严格递增 provider_epoch，登记本地 Offer 表
    SDA->>Bus: Publish(sd/announce, kOffer{svc_id, ttl=2000ms, epoch=E1})
    Bus-->>SDB: OnAnnounce(kOffer)
    SDB->>SDB: 畸形/版本/线格式校验 → 写入远端实例表(deadline=now+ttl)
    SDB->>Prox: 锁外回调 on_avail(kAvailable, endpoint_info)

    Note over Prox,SDB: 场景 2：服务端已在线，新客户端上线秒级发现
    Prox->>SDB: StartFindService(svc_id, on_avail)
    SDB->>Bus: Publish(sd/query, kFind{svc_id})
    Bus-->>SDA: OnQuery(kFind)
    SDA->>Bus: 立即回播 kOffer{svc_id, ttl, epoch=E1}
    Bus-->>SDB: OnAnnounce(kOffer) → 毫秒级触发 on_avail(kAvailable)

    Note over Prox,SDB: 场景 3：服务端正常下线 vs 进程崩溃 (kill -9)
    alt 正常下线
        Skel->>SDA: StopOfferService()
        SDA->>Bus: Publish(sd/announce, kStopOffer{svc_id, epoch=E1})
        Bus-->>SDB: epoch 匹配当前记录 → 立即摘除并回调 on_avail(kUnavailable)
    else 进程 A 崩溃 (kill -9)
        SDB->>SDB: EventLoop 周期 TTL 巡检发现 now > deadline
        SDB->>Prox: 摘除僵尸记录并回调 on_avail(kUnavailable)
    end

    Note over Prox,SDB: 场景 4：进程 A 重启重新上线 (epoch=E2 > E1)
    SDA->>Bus: Publish(sd/announce, kOffer{svc_id, epoch=E2})
    Bus-->>SDB: 检测 epoch 严格增大 → 更新记录并回调 on_avail(kRestarted)
```

### 4.3 `provider_epoch` 生成、同实例 `offer_seq` 保序、乱序与冲突收敛规则

1. **`provider_epoch` 生成（兼顾同机重启与跨 ECU 冷重启）**：
   - 每次 `OfferService()`（本地新上线）生成 64 位非零 `provider_epoch`：
     - 若系统壁钟有效（`SystemNowNs()` 晚于 2020-01-01，即具备 RTC 或 gPTP 校时）：构造 `candidate = ((utc_ms & 0x3FFFFFFFFFFULL) << 22U) | salt_22b`（高 42 位 UTC 毫秒可用至公元 2109 年，低 22 位混入 `pid ^ MonotonicNowNs() ^ seq`），确保**即使单台 ECU 单独冷重启导致单调时钟归零，新实例的 `provider_epoch` 仍严格大于重启前旧值**；
     - 若无有效壁钟（嵌入式板卡未配 RTC 且未完成 gPTP 同步）：自动回退使用 `MonotonicNowNs()`（满足同机 SHM 同次上电周期内进程重启严格递增）；
     - 无论哪条路径，进程内均与原子高水位比较取 `epoch = std::max(candidate, last_epoch + 1ULL)` 且跳过 `0`；
   - **禁止**使用“进程内从 1 自增的计数器”或纯 PID 作为 epoch；
   - **多 ECU 无时钟场景演进说明**：若未来跨 ECU 网络域部署在既无 RTC/gPTP 又无持久化 `boot_counter` 的节点上，接入 SOME/IP / FDBus 时需改用高熵随机 `boot_session_id`（解耦重启识别与大小比较）并继续依赖 `offer_seq` 过滤同实例乱序旧包。
2. **同键去重、同实例 `offer_seq` 保序与乱序处理**：以 `(service_name, instance_id, major)` 为键维护 `entry{provider_pid, provider_epoch, last_offer_seq, deadline_ns, ...}`：
   - `kOffer` 且 `epoch > entry.epoch`：视为发布方重启/更高代次接管，更新记录（含 `last_offer_seq = pkt.offer_seq`）并触发 `kRestarted`（若此前可用）或 `kAvailable`；若此前记录尚未过期且 `provider_pid` 不同，额外计入 `conflict_offers` 诊断（仍只接受高 epoch 方，不抖动）；
   - `kOffer` 且 `epoch == entry.epoch` 且 `provider_pid` 一致：仅当 `pkt.offer_seq > entry.last_offer_seq` 时接受续租并更新 `last_offer_seq` 与 `deadline_ns`（**不重复触发回调**）；`pkt.offer_seq <= entry.last_offer_seq` 视为网络乱序/重放旧帧，忽略并计入 `stale_packets_ignored`；
   - `kOffer` 且 `epoch < entry.epoch`，或 `epoch == entry.epoch` 但 `provider_pid` 不同：**忽略**并计入 `stale_packets_ignored`（防止旧代次延迟报文或伪造报文回写）；
   - `kStopOffer` 仅当 `epoch == entry.epoch` 且 `provider_pid` 一致且 `pkt.offer_seq > entry.last_offer_seq` 时生效，立即摘除并回调 `kUnavailable`；否则忽略并计入 `stale_packets_ignored`。
   - 该规则保证双提供者冲突（脑裂）时**只按最高 epoch 收敛一次**，旧提供者后续广播因 epoch 较低被持续忽略，不会产生每周期 `kRestarted` 抖动。
3. **回调去重规则**：仅在 `kUnavailable -> kAvailable`、`kAvailable -> kUnavailable` 或更高 epoch 接管时触发 `FindServiceCallback`；相同 `(pid, epoch)` 的周期 `kOffer` 只刷新 TTL。
4. **动态调整心跳周期**：`ServiceSkeleton::ResetOfferInterval(Milliseconds)`（内部委托 `ServiceDiscovery::ResetOfferInterval(OfferHandle, Milliseconds)`，`OfferHandle` 为 Discovery 内部句柄）支持运行期动态调整指定 Offer 的广播周期；`OfferService` 入口强制校验 `offer_interval_ms >= 50ms`（且 `<= UINT32_MAX / 3`），并在内部保证实际 `ttl_ms = max(configured_ttl, 3 * offer_interval_ms)`，同步写入 `SdPacketView::ttl_ms` 与 `heartbeat_hint_ms`，避免心跳间隔大于 TTL 造成误摘除。
5. **防错过初始就绪事件**：
   - `StartFindService()` 若本地缓存表已存在匹配的在线服务，会在登记监听后**异步投递到 `EventLoop`** 触发一次初始 `kAvailable` 通知（不持锁同步重入调用线程）；
   - `SetAvailabilityCallback()` 同样在登记后异步投递一次当前快照（`kAvailable` 或 `kUnavailable`），消除“查询 `Availability()` 与注册回调之间状态变化”的漏事件窗口；
   - 提供同步查询 `QueryAvailableServices(filter)` 随时获取当前在线快照。
6. **时序预算**：
   - 正常上线发现延迟：`Find` 触发的即时 Offer 为毫秒级；周期心跳上限为 `offer_interval_ms`；
   - 正常下线（StopOffer 未丢失）：毫秒级；StopOffer 因底层有损通道丢失时，最坏下线检测延迟 ≤ `offer_ttl_ms + ttl_check_interval_ms + 调度抖动`；
   - 以上预算在集成测试中实测记录，作为验收指标之一。
7. **诊断快照**：`ServiceDiscovery::SnapshotDiagnostics()` 返回：
   ```cpp
   struct DiscoveryDiagnostics {
       std::uint64_t malformed_packets{0U};       ///< 魔数/版本/字段非法丢弃数
       std::uint64_t stale_packets_ignored{0U};   ///< 低 epoch/不匹配 pid 的 Offer/StopOffer 忽略数
       std::uint64_t conflict_offers{0U};         ///< 未过期记录被更高 epoch 且不同 pid 接管的冲突数
       std::uint64_t table_overflow_drops{0U};    ///< 发现表满导致的新实例丢弃数
       std::uint64_t transport_mismatch_drops{0U};///< transport_name 与本端不匹配的 Offer 丢弃数
       std::uint64_t codec_mismatch_drops{0U};    ///< wire_codec 与本端期望不一致的 Offer 丢弃数
       std::uint64_t find_probes_sent{0U};        ///< 已发送 kFind 探测数
       std::uint64_t offers_published{0U};        ///< 已发布 kOffer/kStopOffer 总数
   };
   ```

### 4.4 `ServiceDiscovery` 公开查询与监听接口（`service_discovery.h`）

```cpp
/// @brief 非拥有服务可用性变更回调函数指针（热路径零堆分配；info 视图仅在回调期间有效）
using FindServiceCallbackFn = void (*)(void* user_data, ServiceAvailability availability,
                                       const DiscoveredServiceView& info);

/// @brief 非拥有回调描述符（平凡可拷贝，监听表预分配槽位完全零动态成员、零堆分配）
struct FindServiceCallback {
    FindServiceCallbackFn fn{nullptr};
    void* user_data{nullptr};
    [[nodiscard]] constexpr bool IsValid() const noexcept { return fn != nullptr; }
};
static_assert(std::is_trivially_copyable_v<FindServiceCallback>);

struct FindHandle {
    std::uint64_t value{0U};  ///< 0 表示无效句柄
};

struct OfferHandle {
    std::uint64_t value{0U};  ///< 0 表示无效句柄（由 ServiceDiscovery 内部 Offer 登记分配，通常经 ServiceSkeleton 间接使用）
};

struct ServiceFilter {
    std::string service_name{};                ///< 目标服务名（必须精确匹配）
    std::uint16_t instance_id{kAnyInstanceId}; ///< 实例号，kAnyInstanceId 表示任意实例
    std::uint16_t min_major{0U};               ///< 0 表示任意主版本；非 0 要求 major 精确相等
    std::uint16_t min_minor{0U};               ///< 客户端要求的最低次版本（服务端 minor >= 该值）
    bool enforce_wire_format{false};           ///< 是否强校验远端业务线格式
    axon::serde::WireFormat expected_wire_format{
        axon::serde::WireFormat::kCompactBinary};  ///< 开启强校验时要求的远端线格式
};

struct OfferRequest {
    ServiceInstanceId id{};                    ///< 具体服务身份四元组（instance_id 1..0xFFFE，major>=1）
    std::string transport_name{};              ///< 业务通道传输名（空串或 "default" 表示默认传输）
    axon::serde::WireFormat wire_format{
        axon::serde::WireFormat::kCompactBinary};  ///< 本服务使用的业务线格式
};

class ServiceDiscovery : private axon::core::NonMovable {
public:
    /// @brief 绑定运行中的 CommRuntime 并启动 SD 控制面（创建收发端点与 TTL 定时器）
    [[nodiscard]] axon::core::Result<void> Start(
        axon::comm::CommRuntime& runtime, const DiscoveryConfig& config = {}) noexcept;

    /// @brief 停止服务发现引擎（幂等）：取消定时器、发布 kStopOffer、停订阅并排空回调
    void Stop() noexcept;

    /// @brief 查询引擎是否处于运行态
    [[nodiscard]] bool IsRunning() const noexcept;

    /// @brief 在本地登记并对外广播一个服务实例，同时启动周期续租心跳定时器
    [[nodiscard]] axon::core::Result<OfferHandle> OfferService(
        const OfferRequest& request) noexcept;

    /// @brief 停止指定本地服务广播并立即发布一次 kStopOffer 通知对端摘除
    [[nodiscard]] axon::core::Result<void> StopOfferService(OfferHandle handle) noexcept;

    /// @brief 注册发现监听；若缓存已有匹配服务，异步投递一次初始 kAvailable（不持锁同步回调）
    [[nodiscard]] axon::core::Result<FindHandle> StartFindService(
        const ServiceFilter& filter, FindServiceCallback callback) noexcept;

    /// @brief 停止监听并同步排空在途回调；返回后不再有回调进入（幂等）
    [[nodiscard]] axon::core::Result<void> StopFindService(FindHandle handle) noexcept;

    /// @brief 同步查询当前匹配的在线/兼容服务快照（值拷贝，非热路径 API）
    [[nodiscard]] axon::core::Result<std::vector<DiscoveredService>> QueryAvailableServices(
        const ServiceFilter& filter) const noexcept;

    /// @brief 运行期调整指定本地 Offer 心跳周期（由 ServiceSkeleton 委托调用）
    [[nodiscard]] axon::core::Result<void> ResetOfferInterval(
        OfferHandle handle, axon::osal::Milliseconds interval) noexcept;

    /// @brief 查询指定本地活跃 Offer 句柄的跨重启单调 `provider_epoch` 代次
    [[nodiscard]] std::uint64_t QueryOfferEpoch(OfferHandle handle) const noexcept;

    /// @brief 诊断计数快照（用于监控/验收测试）
    [[nodiscard]] DiscoveryDiagnostics SnapshotDiagnostics() const noexcept;
};
```

---

## 5. 公开 C++17 API 契约

### 5.1 基础类型与配置（`types.h`）

```cpp
namespace axon::soa {

[[nodiscard]] constexpr axon::core::ErrorCode MakeSoaError(axon::core::StatusCode code) noexcept {
    return axon::core::MakeError(axon::core::ErrorDomain::kSoa, code);
}

enum class ServiceAvailability : std::uint8_t {
    kUnavailable = 0U,  ///< 服务离线或 TTL 过期（快照/回调均可能出现）
    kAvailable = 1U,    ///< 服务在线且兼容（快照/回调均可能出现）
    kRestarted = 2U,    ///< 仅回调事件：服务实例以更高 epoch 重启（快照查询永不返回该值，仍返回 kAvailable）
};

enum class SubscriptionState : std::uint8_t {
    kNotSubscribed = 0U,  ///< 未订阅或已 Stop（仅通过 EventSubscription::State() 查询观察，不作为回调事件）
    kSubscribing = 1U,    ///< 订阅已受理，但目标服务当前不可用/未发现（回调事件）
    kSubscribed = 2U,     ///< 订阅已生效且目标服务在线（回调事件；不等待首帧）
};

enum class ServiceOpStatus : std::uint8_t {
    kOk = 0U,               ///< 操作成功
    kAlreadyOffered = 1U,   ///< 逻辑状态错误：重复 Offer（无需重试）
    kNotOffered = 2U,       ///< 逻辑状态错误：未 Offer 时调用 StopOffer（无需重试）
    kResourceFailed = 3U,   ///< 不可恢复资源错误（通道/池初始化失败，应上报故障）
};

/// @brief 应用身份标识（同进程内由 ServiceFramework 统一持有；令牌凭据由 IAM 实现自行托管，不在此处保存）
struct AppIdentity {
    std::uint32_t app_id{0U};       ///< 应用数字 ID
    std::string app_name{"axon_app"};  ///< 应用逻辑名
};

/// @brief 服务发现治理配置（全部字段均被 ServiceDiscovery 真实消费）
struct DiscoveryConfig {
    std::string sd_transport_name{};     ///< SD 控制面使用的传输名（空串走 CommRuntime 默认后端）
    std::uint32_t offer_interval_ms{500U};   ///< 周期 Offer 广播间隔（毫秒，下限 50ms，非法配置在 Start 返回 kInvalidArgument）
    std::uint32_t offer_ttl_ms{2000U};       ///< 租约 TTL（毫秒，运行时自动夹紧为 >= 3 * offer_interval_ms）
    std::uint32_t ttl_check_interval_ms{200U};  ///< 消费端 TTL 过期巡检周期（毫秒，下限 10ms）
    std::uint32_t max_remote_instances{256U};   ///< 远端发现表容量上限（有界内存）
    std::uint32_t max_local_offers{64U};        ///< 本地 Offer 表容量上限（Start 一次性预留，防滥用 DoS）
    std::uint32_t max_listeners{128U};          ///< 发现监听器容量上限（Start 一次性预留，防滥用 DoS）
};

/// @brief SOA 框架总配置（无空壳字段）
struct SoaConfig {
    AppIdentity identity{};                               ///< 应用身份信息
    axon::comm::CommConfig comm{};                        ///< 底层通信运行时配置
    DiscoveryConfig discovery{};                          ///< 服务发现配置
    std::uint32_t default_rpc_timeout_ms{1000U};          ///< Proxy 默认 RPC 超时（毫秒）
    axon::serde::CodecConfig default_codec{
        axon::serde::CodecConfig::CompactBinary()};       ///< 默认业务线格式（支持切换 SomeIp()）
};

/// @brief Skeleton 创建选项；显式区分 RPC 端点 QoS 与 Handler 执行线程，消除默认事件循环阻塞风险
struct SkeletonOptions {
    axon::comm::QosPolicy rpc_qos{};  ///< RPC 端点 QoS（codec/transport/max_pending_rpc 等；dispatch_mode 由 handler_dispatch_mode 覆盖）
    axon::comm::DispatchMode handler_dispatch_mode{
        axon::comm::DispatchMode::kThreadPool};  ///< Handler 执行线程（默认 ThreadPool；选 kEventLoop 时 Handler 必须极短且非阻塞）
};

/// @brief Proxy 创建选项（显式配置业务域 RPC QoS 与默认超时，供 ServiceProxy::Create 与 ServiceFramework 复用）
struct ProxyOptions {
    axon::comm::QosPolicy rpc_qos{};             ///< RPC 端点 QoS（codec/transport_name/max_pending_rpc 等）
    std::uint32_t default_rpc_timeout_ms{1000U}; ///< Call/AsyncCall 传入 0ms 时的默认超时（毫秒，须 >= 1）
};

/// @brief 带单调版本号与发布代次的字段值快照（Field Getter/Setter/Notifier 共用载荷）
template <typename T>
struct FieldValue {
    T value{};                         ///< 字段值
    std::uint64_t version{0U};         ///< Skeleton 实例内单调递增版本号（从 1 开始，重启后重置）
    std::uint64_t provider_epoch{0U};  ///< 发布方当前 Offer 代次（消除重启后 Notifier 抢跑 SD 事件的误丢帧）
};

/// @brief 回调分派交付的远端服务只读零拷贝视图（平凡可拷贝，全尺寸零堆分配；生命周期限于同步回调期）
struct DiscoveredServiceView {
    std::string_view service_name{};
    std::uint16_t instance_id{0U};
    ServiceVersion version{};
    std::string_view transport_name{};
    std::uint64_t provider_pid{0U};
    std::uint64_t provider_epoch{0U};
    std::uint32_t heartbeat_hint_ms{0U};
    axon::serde::WireFormat wire_format{axon::serde::WireFormat::kCompactBinary};
    ServiceAvailability availability{ServiceAvailability::kUnavailable};
};
static_assert(std::is_trivially_copyable_v<DiscoveredServiceView>);

/// @brief 同步快照查询返回的远端在线服务持有型“名片”（仅用于非热路径 QueryAvailableServices）
struct DiscoveredService {
    ServiceInstanceId id{};
    std::string transport_name{};
    std::uint64_t provider_pid{0U};
    std::uint64_t provider_epoch{0U};
    std::uint32_t heartbeat_hint_ms{0U};                  ///< 发布方当前心跳周期（监控/诊断用）
    axon::serde::WireFormat wire_format{axon::serde::WireFormat::kCompactBinary};
    ServiceAvailability availability{ServiceAvailability::kUnavailable};
};

}  // namespace axon::soa
```

- **错误契约总则**：未 `Start()`/已 `Stop()` 的框架句柄调用返回 `kUnavailable`；服务未发现/不可用时 `Call/AsyncCall/Get/Set` 返回 `kUnavailable`；超时返回 `kTimeout`；命名非法/阻塞回调线程内调用同步接口/配置非法返回 `kInvalidArgument`；服务端 `ReplyError` 透传其 `ErrorCode`（含 `kUnauthorized` / `kPermissionDenied`）。

### 5.2 全传输 E2E 状态机与 `Sample<T>`（`types.h` & `proxy.h`）

参考 AUTOSAR E2E SM 的四态模型给出 AxonRT 精确转移语义（**QM 级车规风格自研实现，非认证 AUTOSAR E2E Profile 1/2/4/7 合规库**；若业务涉及 ASIL 安全信号，须按目标 Profile 4/7 在 `axon::comm` 扩展标准 CRC 多项式/布局插件并补充独立故障注入报告与安全手册），所有字段严格默认值初始化，在 `InProc` / `FastDDS` / `Iceoryx` / 选配后端统一生效：

```cpp
enum class E2ESmState : std::uint8_t {
    kNoData = 0U,   ///< 尚未收到任何帧（初始态）
    kInit = 1U,     ///< 已收到有效帧，正在积累连续正常窗口
    kValid = 2U,    ///< 达到连续正常阈值，数据可信
    kInvalid = 3U,  ///< 窗口内异常计数超限，链路数据不可信
};

struct E2ESmConfig {
    std::uint8_t min_ok_state_init{1U};      ///< kInit -> kValid 所需连续 kOk/kInitial 帧数（1..16）
    std::uint8_t max_error_state_valid{1U};  ///< 任意状态允许的窗口内最大错误帧数（0..16，且 <= window_size）
    std::uint8_t min_ok_state_invalid{2U};   ///< kInvalid -> kValid 恢复所需连续正常帧数（1..16）
    std::uint8_t window_size{4U};            ///< 滑动统计窗口长度（1..16，固定数组零堆分配）
};

template <typename T>
struct Sample {
    T value{};                                                      ///< 反序列化后的业务值（无效帧保持默认构造值）
    std::uint64_t timestamp_ns{0U};                                 ///< 发送端单调时间戳（纳秒）
    std::uint64_t sequence{0U};                                     ///< 帧序号（FrameHeader::correlation_id）
    axon::comm::E2ECheckStatus check_status{axon::comm::E2ECheckStatus::kError};  ///< 单帧 E2E 校验状态
    E2ESmState sm_state{E2ESmState::kNoData};                       ///< 当前主题 E2E 状态机状态
    bool value_valid{false};                                        ///< 载荷是否成功通过校验并反序列化
};
```

**配置校验**：`SubscribeEventSample` / `FieldProxy::SubscribeSample` 入口校验 `window_size ∈ [1,16]`、`min_ok_state_init ∈ [1,16]`、`min_ok_state_invalid ∈ [1,16]`、`max_error_state_valid <= window_size`，非法返回 `kInvalidArgument`。

**精确状态转移表**（窗口为定长 `std::array<bool, 16>` 环形记录最近 `window_size` 帧，`ok` 表示 `kOk`/`kInitial`）：

| 当前状态 | 本帧正常（`ok`） | 本帧异常（`kError`/`kRepeated`/`kWrongSequence`） |
| :--- | :--- | :--- |
| `kNoData` | 连续正常数 +1；`min_ok_state_init <= 1` 直接 `kValid`，否则 `kInit` | 保持 `kNoData` |
| `kInit` | 连续正常数 +1；达到 `min_ok_state_init` → `kValid` | 连续正常数清零；窗口异常数 `> max_error_state_valid` → `kInvalid`，否则保持 `kInit` |
| `kValid` | 保持 `kValid`（窗口滑入 `ok`） | 窗口异常数 `> max_error_state_valid` → `kInvalid`，否则保持 `kValid` |
| `kInvalid` | 连续正常数 +1；达到 `min_ok_state_invalid` → `kValid` | 连续正常数清零；保持 `kInvalid` |

- `kOk` 与 `kInitial` 帧正常反序列化并置 `value_valid = true`；
- `kError`（CRC/DataID/长度损坏）、`kRepeated`、`kWrongSequence` 帧**不反序列化**，置 `value_valid = false`，仍触发 `SampleCallback`（通知业务降级）与 `E2EErrorHandler`（若注册）；
- **简洁值回调版本 `SubscribeEvent`**：当订阅 `qos.e2e.enabled == true` 时，仅向业务值回调交付校验状态为 `kOk`/`kInitial` 且反序列化成功的帧，其余帧静默丢弃（不交付旧值）；`qos.e2e.enabled == false` 时不做 E2E 过滤；
- **E2E 配置契约**：事件/字段的 `E2EConfig`（`enabled`/`data_id`/`max_delta_counter`）属于接口契约，IDL 生成代码自动写入双端 `QosPolicy::e2e`；手工 API 必须由调用方保证双端一致，不一致会表现为 `kError` 帧被过滤并计入诊断。

### 5.3 访问控制与调用上下文（`access_control.h`）

```cpp
namespace axon::soa {

enum class AuthDecision : std::uint8_t {
    kAllow = 0U,          ///< 授权通过，放行至业务 Handler
    kTokenExpired = 1U,   ///< 令牌过期 → 短路回 kUnauthorized（401）
    kIllegalToken = 2U,   ///< 非法/缺失令牌 → 短路回 kUnauthorized（401）
    kNoPermission = 3U,   ///< 身份合法但无该方法权限 → 短路回 kPermissionDenied（403）
};

/// @brief 传递给业务 Method Handler 的调用上下文（审计、日志与 IAM 会话建立使用）
/// @note 全部字段为非拥有视图/值语义，不拷贝 std::string，保证 RPC 热路径零堆分配；
///       生命周期仅限于本次 Handler 调用期，禁止跨线程/异步持有。
struct CallContext {
    std::uint64_t peer_id{0U};       ///< 远端 RpcClient 跨进程唯一 ID（来自 RpcContext::PeerClientId()）
    std::uint64_t request_id{0U};    ///< 本次请求 correlation_id（仅用于日志/追踪，禁止作为会话键）
    std::string_view service_name{}; ///< 目标服务逻辑名（指向 Skeleton 持有的稳定存储）
    std::uint16_t instance_id{0U};   ///< 目标服务实例号
    ServiceVersion version{};        ///< 目标服务接口版本
    std::string_view method_name{};  ///< 目标方法名（含 __get_*/__set_*）
};

/// @brief 传给 IServiceAccessController::Authorize 的只读授权请求（session 绑定与凭据由 IAM 侧维护）
/// @note 与 CallContext 同为非拥有视图，单次请求零堆分配。
struct AccessRequest {
    std::uint64_t peer_id{0U};       ///< 远端 RpcClient 跨进程唯一 ID（不可信总线域内可被伪造）
    std::uint64_t request_id{0U};    ///< 本次请求 correlation_id（仅用于日志/追踪，禁止作为会话键）
    std::string_view service_name{}; ///< 目标服务逻辑名
    std::uint16_t instance_id{0U};   ///< 目标服务实例号
    ServiceVersion version{};        ///< 目标服务接口版本
    std::string_view method_name{};  ///< 目标方法名（含 __get_*/__set_*）
};

/**
 * @brief Skeleton 侧服务访问控制插件接口（纯虚，由应用层或 Phase 4 axon::iam 实现）。
 * @note Skeleton 统一持有 `std::shared_ptr<IServiceAccessController>`；实现类所有方法必须线程安全且 noexcept。
 *       授权作用域仅限 RPC 方法（Method/Field Get/Set）；Event/OneWay/SD 广播不受本接口保护，
 *       不可信传输必须由传输层提供认证与加密。
 */
class IServiceAccessController {
public:
    virtual ~IServiceAccessController() noexcept = default;

    /// @brief 判断是否为认证握手方法。返回 true 时跳过 Authorize 前置拦截，
    ///        由 IAM 自身注册的业务 Handler 解析 Req 中的凭据并完成内部会话绑定（如 BindSession(peer_id, ...)）。
    [[nodiscard]] virtual bool IsAuthMethod(std::string_view method_name) const noexcept = 0;

    /// @brief 对普通业务方法执行授权；实现必须按 peer_id 查已绑定会话，禁止依赖 request_id 建立会话。
    [[nodiscard]] virtual AuthDecision Authorize(const AccessRequest& req) noexcept = 0;
};

}  // namespace axon::soa
```

**Skeleton 入站 RPC 授权闭环**：
1. 收到远端 RPC 请求，构造 `CallContext` 与 `AccessRequest`（同一 `peer_id` 取自 `RpcContext::PeerClientId()`，`request_id` 取自请求帧 `correlation_id`）；
2. 若挂载了 `access_controller_` 且 `IsAuthMethod(method_name) == false`，调用 `Authorize(req)`：
   - `kAllow` → 反序列化并进入业务 Handler（Handler 同时收到 `CallContext`）；
   - `kTokenExpired` / `kIllegalToken` → **立即短路** `ctx.ReplyError(MakeSoaError(StatusCode::kUnauthorized))`，不执行反序列化与业务 Handler；
   - `kNoPermission` → **立即短路** `ctx.ReplyError(MakeSoaError(StatusCode::kPermissionDenied))`，不执行反序列化与业务 Handler；
3. 若 `IsAuthMethod(method_name) == true` → 不做前置 `Authorize`，直接反序列化并进入认证 Handler；认证 Handler 校验凭据成功后由 IAM 实现内部把 `peer_id` 与令牌/会话绑定（例如 IAM 控制器提供的 `BindSession(peer_id, credential)`），后续普通方法通过 `Authorize` 查同一 `peer_id` 的会话；
4. **安全边界声明**：通用通道下 `peer_id` 来自请求载荷前缀，可被同总线任意进程伪造，因此本授权机制只在可信域内起“防误调/权限隔离”作用；跨域或不可信节点必须启用传输层认证（如 SOME/IP 安全机制）或由 IAM 在认证握手中签发不可伪造会话凭据并在业务载荷中校验。

### 5.4 `ServiceSkeleton`、`EventPublisher<T>`、`FieldSkeleton<T>`（`skeleton.h`）

```cpp
struct E2EErrorView {
    std::string_view topic_or_event{};   ///< 发生 E2E 异常的事件/字段/OneWay 主题只读视图（生命周期限于同步回调期）
    std::uint32_t data_id{0U};
    std::uint64_t sequence{0U};
    axon::comm::E2ECheckStatus status{axon::comm::E2ECheckStatus::kOk};
};
static_assert(std::is_trivially_copyable_v<E2EErrorView>);

using E2EErrorCallbackFn = void (*)(void* user_data, const E2EErrorView& error);
struct E2EErrorCallback {
    E2EErrorCallbackFn fn{nullptr};
    void* user_data{nullptr};
    [[nodiscard]] constexpr bool IsValid() const noexcept { return fn != nullptr; }
};
static_assert(std::is_trivially_copyable_v<E2EErrorCallback>);

class ServiceSkeleton : private axon::core::NonCopyable {
public:
    ServiceSkeleton() noexcept = default;
    ServiceSkeleton(ServiceSkeleton&&) noexcept;
    ServiceSkeleton& operator=(ServiceSkeleton&&) noexcept;
    ~ServiceSkeleton() noexcept;

    /// @brief 静态工厂：绑定运行中的 CommRuntime 与 ServiceDiscovery 创建服务骨架（Batch 4A ServiceFramework 直接复用）
    [[nodiscard]] static axon::core::Result<ServiceSkeleton> Create(
        axon::comm::CommRuntime& runtime,
        ServiceDiscovery& discovery,
        const ServiceInstanceId& id,
        std::shared_ptr<IServiceAccessController> access_controller = nullptr,
        const SkeletonOptions& options = {}) noexcept;

    /// @brief 注册强类型同步/应答 Method（必须在 OfferService 前注册；Handler 默认在 ThreadPool 执行）
    template <typename Req, typename Resp>
    [[nodiscard]] axon::core::Result<void> RegisterMethod(
        std::string_view method_name,
        std::function<axon::core::Result<Resp>(const CallContext&, const Req&)> handler) noexcept;

    /// @brief 注册原始字节 Method（面向代码生成或自定义零拷贝处理）
    [[nodiscard]] axon::core::Result<void> RegisterRawMethod(
        std::string_view method_name,
        axon::comm::RpcMethodHandler handler) noexcept;

    /// @brief 注册 Fire-and-Forget 单向 Method（无应答，不占客户端 RPC 挂起槽）
    template <typename Req>
    [[nodiscard]] axon::core::Result<void> RegisterOneWayMethod(
        std::string_view method_name,
        std::function<void(const Req&)> handler,
        const axon::comm::QosPolicy& qos = {}) noexcept;

    /// @brief 创建强类型 Event 发布器（复用 TypedPublisher<T> 两阶段零拷贝）
    template <typename T>
    [[nodiscard]] axon::core::Result<EventPublisher<T>> CreateEvent(
        std::string_view event_name,
        const axon::comm::QosPolicy& qos = {}) noexcept;

    /// @brief 创建强类型 Field 服务端属性（含带版本初始值、Notifier、自动 __get_ 与 __set_）
    /// @param set_validator 为空表示字段只读：__set_ 仍注册并立即回 kPermissionDenied（不进业务校验）
    template <typename T>
    [[nodiscard]] axon::core::Result<FieldSkeleton<T>> CreateField(
        std::string_view field_name,
        T initial_value,
        std::function<axon::core::Result<T>(const T& requested)> set_validator = {},
        const axon::comm::QosPolicy& notifier_qos = {}) noexcept;

    /// @brief 注册入站 E2E 异常上报回调（OneWay / 订阅路径触发）
    void SetE2EErrorHandler(E2EErrorCallback cb) noexcept;

    /// @brief 幂等上线服务并向 ServiceDiscovery 发布 Offer 广播
    [[nodiscard]] axon::core::Result<ServiceOpStatus> OfferService() noexcept;

    /// @brief 幂等下线服务：广播 StopOffer 并保持可再次 Offer 或随后 Stop()；未 Offer 时返回 kNotOffered
    [[nodiscard]] axon::core::Result<ServiceOpStatus> StopOfferService() noexcept;

    /// @brief 运行期调整 Offer 广播周期（毫秒，下限 50ms；未 Offer 返回 kUnavailable，非法值返回 kInvalidArgument）
    [[nodiscard]] axon::core::Result<void> ResetOfferInterval(
        axon::osal::Milliseconds interval) noexcept;

    /// @brief 完全停机：若在线先广播 StopOffer，再停 RpcServer 与全部内部订阅并排空在途回调
    void Stop() noexcept;

    [[nodiscard]] bool IsOffered() const noexcept;
    [[nodiscard]] const ServiceInstanceId& Id() const noexcept;
    [[nodiscard]] std::uint64_t ReplyErrorCount() const noexcept;
};

template <typename T>
class EventPublisher : private axon::core::NonCopyable {
public:
    EventPublisher() noexcept = default;
    EventPublisher(EventPublisher&&) noexcept;
    EventPublisher& operator=(EventPublisher&&) noexcept;
    ~EventPublisher() noexcept;

    /// @brief 发布事件（零拷贝 Loan→Serialize→Commit；服务未 Offer 时返回 kUnavailable）
    [[nodiscard]] axon::core::Result<void> Publish(const T& value) noexcept;
    void Stop() noexcept;
    [[nodiscard]] bool IsReady() const noexcept;
    [[nodiscard]] std::string_view Topic() const noexcept;
};

template <typename T>
class FieldSkeleton : private axon::core::NonCopyable {
public:
    FieldSkeleton() noexcept = default;
    FieldSkeleton(FieldSkeleton&&) noexcept;
    FieldSkeleton& operator=(FieldSkeleton&&) noexcept;
    ~FieldSkeleton() noexcept;

    /// @brief 更新权威值：锁内递增 version 并写入缓存，锁外广播 FieldValue<T> 到 Notifier 主题
    [[nodiscard]] axon::core::Result<void> Update(const T& new_value) noexcept;

    /// @brief 读取当前权威值快照（含 version）
    [[nodiscard]] axon::core::Result<FieldValue<T>> Get() const noexcept;
    void Stop() noexcept;
    [[nodiscard]] bool IsReady() const noexcept;
    [[nodiscard]] std::string_view Topic() const noexcept;
};
```

- **`FieldSkeleton<T>` 关键语义**：
  - 版本号 `version` 在 Skeleton 实例内从 1 单调递增，`Update` 与远端 `__set_` 采纳均在**同一把锁内**写入 `(value, ++version)`，该点即线性化点；
  - Notifier 载荷与 `__get_` / `__set_` 响应统一为 `FieldValue<T>{value, version, provider_epoch}`；`provider_epoch` 由 `ServiceSkeleton::OfferService()` 向 `ServiceDiscovery::QueryOfferEpoch()` 取得并随帧自描述，Proxy 侧按 `(provider_epoch, version)` 字典序判代，旧代次帧与同代次旧版本帧均丢弃，彻底消除重启后 Notifier 抢先于 SD 事件到达导致的误丢帧；`Update` 在锁外发布，多个并发更新可能乱序到达 Notifier，Proxy 侧按上述规则丢弃旧值；
  - 远端调用 `__set_<field>`：Skeleton 先过授权钩子 → 反序列化请求值 → 锁外调用 `set_validator(requested)` → 返回 `Ok(accepted_val)` 则锁内写入新值与更高版本、锁外广播 Notifier 并回传 `FieldValue<T>`；返回 `Err(e)` 则回传错误码且不修改缓存；未提供 validator 时直接回 `kPermissionDenied`；
  - 本地 `Update()` 与远端 `Set` 并发时，以各自在锁内提交的先后决定线性化顺序，后提交者版本更高。

### 5.5 `ServiceProxy`、`EventSubscription`、`FieldProxy<T>` 与 `E2EStateMachine`（`proxy.h`）

```cpp
using AvailabilityCallbackFn = void (*)(void* user_data, ServiceAvailability availability,
                                        const DiscoveredServiceView& info);
struct AvailabilityCallback {
    AvailabilityCallbackFn fn{nullptr};
    void* user_data{nullptr};
    [[nodiscard]] constexpr bool IsValid() const noexcept { return fn != nullptr; }
};
static_assert(std::is_trivially_copyable_v<AvailabilityCallback>);

using SubscriptionStateCallbackFn = void (*)(void* user_data, SubscriptionState state);
struct SubscriptionStateCallback {
    SubscriptionStateCallbackFn fn{nullptr};
    void* user_data{nullptr};
    [[nodiscard]] constexpr bool IsValid() const noexcept { return fn != nullptr; }
};
static_assert(std::is_trivially_copyable_v<SubscriptionStateCallback>);

class EventSubscription : private axon::core::NonCopyable {
public:
    EventSubscription() noexcept = default;
    EventSubscription(EventSubscription&&) noexcept;
    EventSubscription& operator=(EventSubscription&&) noexcept;
    ~EventSubscription() noexcept;  // 自动 Stop()

    /// @brief 停止订阅并同步排空在途回调；返回后不再触发任何回调（幂等）
    void Stop() noexcept;

    /// @brief 查询当前订阅状态（kNotSubscribed 仅在此查询中可见）
    [[nodiscard]] SubscriptionState State() const noexcept;

    /// @brief 获取绑定的事件名只读视图
    [[nodiscard]] std::string_view EventName() const noexcept;
};

class ServiceProxy : private axon::core::NonCopyable {
public:
    ServiceProxy() noexcept = default;
    ServiceProxy(ServiceProxy&&) noexcept;
    ServiceProxy& operator=(ServiceProxy&&) noexcept;
    ~ServiceProxy() noexcept;

    /// @brief 静态工厂：绑定运行中的 CommRuntime 与 ServiceDiscovery 创建服务代理（Batch 4A ServiceFramework 直接复用）
    [[nodiscard]] static axon::core::Result<ServiceProxy> Create(
        axon::comm::CommRuntime& runtime,
        ServiceDiscovery& discovery,
        const ServiceInstanceId& id,
        const ProxyOptions& options = {}) noexcept;

    /// @brief 注册服务上下线与重启监听；登记后异步投递一次当前状态快照，后续仅在状态变化时回调
    void SetAvailabilityCallback(AvailabilityCallback cb) noexcept;
    [[nodiscard]] ServiceAvailability Availability() const noexcept;
    [[nodiscard]] const ServiceInstanceId& Id() const noexcept;

    /// @brief 同步阻塞等待服务上线（禁止在任意 CommRuntime 受管回调线程中调用，否则立即返回 kInvalidArgument）
    [[nodiscard]] axon::core::Result<void> WaitForAvailable(
        axon::osal::Milliseconds timeout) noexcept;

    /// @brief 强类型同步 Method 调用（timeout 为 0 使用框架默认超时；受管回调线程内调用立即拒回 kInvalidArgument；全尺寸零拷贝、稳态零堆分配）
    template <typename Req, typename Resp>
    [[nodiscard]] axon::core::Result<Resp> Call(
        std::string_view method_name,
        const Req& req,
        axon::osal::Milliseconds timeout = axon::osal::Milliseconds(0)) noexcept;

    /// @brief 强类型异步 Method 调用（callback 在 EventLoop 线程执行，必须短时非阻塞；采用 std::function 回调，定位于控制面/低频异步调用，允许回调闭包堆分配）
    template <typename Req, typename Resp>
    [[nodiscard]] axon::core::Result<void> AsyncCall(
        std::string_view method_name,
        const Req& req,
        std::function<void(axon::core::Result<Resp>)> callback,
        axon::osal::Milliseconds timeout = axon::osal::Milliseconds(0)) noexcept;

    /// @brief Fire-and-Forget 单向 Method 调用（无 ACK；服务不在线时静默丢弃，仅承载可丢失语义）
    template <typename Req>
    [[nodiscard]] axon::core::Result<void> CallOneWay(
        std::string_view method_name,
        const Req& req,
        const axon::comm::QosPolicy& qos = {}) noexcept;

    /// @brief 简洁值回调订阅：服务当前不可用时进入 kSubscribing，上线后异步回调 kSubscribed；启 E2E 时异常帧被过滤
    template <typename T>
    [[nodiscard]] axon::core::Result<EventSubscription> SubscribeEvent(
        std::string_view event_name,
        std::function<void(const T&)> callback,
        const axon::comm::QosPolicy& qos = {},
        SubscriptionStateCallback state_cb = {}) noexcept;

    /// @brief 完整 Sample<T> + E2EStateMachine 订阅（异常帧仍回调 Sample，value_valid=false）
    template <typename T>
    [[nodiscard]] axon::core::Result<EventSubscription> SubscribeEventSample(
        std::string_view event_name,
        std::function<void(const Sample<T>&)> callback,
        const axon::comm::QosPolicy& qos = {},
        E2ESmConfig sm_cfg = {},
        SubscriptionStateCallback state_cb = {}) noexcept;

    /// @brief 查询指定事件当前 E2E 状态机状态（旁路查询，未订阅或未收到帧返回 kNoData）
    [[nodiscard]] E2ESmState GetE2EState(std::string_view event_name) const noexcept;

    /// @brief 获取强类型 FieldProxy<T> 句柄
    template <typename T>
    [[nodiscard]] FieldProxy<T> Field(std::string_view field_name,
                                      const axon::comm::QosPolicy& notifier_qos = {}) noexcept;

    /// @brief 停机：停止发现监听、停止 RpcClient 并排空全部在途回调（幂等）
    void Stop() noexcept;
};

template <typename T>
class FieldProxy : private axon::core::NonCopyable {
public:
    FieldProxy() noexcept = default;
    FieldProxy(FieldProxy&&) noexcept;
    FieldProxy& operator=(FieldProxy&&) noexcept;
    ~FieldProxy() noexcept;  // 自动 Stop()

    /// @brief 拉取最新 FieldValue<T>（返回后更新本地最新版本；受管回调线程内调用拒回 kInvalidArgument）
    [[nodiscard]] axon::core::Result<FieldValue<T>> Get(
        axon::osal::Milliseconds timeout = axon::osal::Milliseconds(0)) noexcept;

    /// @brief 请求写字段，成功返回服务端采纳后的 FieldValue<T>（无 Setter 时服务端回 kPermissionDenied）
    [[nodiscard]] axon::core::Result<FieldValue<T>> Set(
        const T& requested,
        axon::osal::Milliseconds timeout = axon::osal::Milliseconds(0)) noexcept;

    /// @brief 订阅 Field Notifier；就绪后先建订阅再可配合 Get 获得一致初值，旧版本通知自动丢弃
    [[nodiscard]] axon::core::Result<EventSubscription> Subscribe(
        std::function<void(const FieldValue<T>&)> callback,
        const axon::comm::QosPolicy& qos = {},
        SubscriptionStateCallback state_cb = {}) noexcept;

    /// @brief 带 E2E 状态机的 Field Notifier 订阅
    [[nodiscard]] axon::core::Result<EventSubscription> SubscribeSample(
        std::function<void(const Sample<FieldValue<T>>&)> callback,
        const axon::comm::QosPolicy& qos = {},
        E2ESmConfig sm_cfg = {},
        SubscriptionStateCallback state_cb = {}) noexcept;

    void Stop() noexcept;
    [[nodiscard]] std::string_view FieldName() const noexcept;
};

/// @brief E2E 状态机（零堆分配定长环形窗口），按 5.2 转移表推进
class E2EStateMachine {
public:
    explicit E2EStateMachine(const E2ESmConfig& cfg = {}) noexcept;
    [[nodiscard]] E2ESmState OnCheck(axon::comm::E2ECheckStatus status) noexcept;
    [[nodiscard]] E2ESmState State() const noexcept;
    void Reset() noexcept;
};
```

- **订阅状态语义**：`SubscribeEvent*` 成功受理后异步回调当前状态（目标服务在线 → `kSubscribed`，否则 → `kSubscribing`）；服务上线回调 `kSubscribed`、下线回调 `kSubscribing`；`Stop()` 后状态查询返回 `kNotSubscribed` 且不再有任何回调。
- **`FieldProxy<T>` 版本合并**：订阅 Notifier 后调用 `Get()`；本地记录已见最高 `version`，Notifier 帧与 `Get`/`Set` 响应中 `version <= 已见版本` 的旧快照一律丢弃；收到 `kRestarted` 时清空本地版本记录并重新 `Get()`。

### 5.6 `ServiceFramework` 与 `Application`（`framework.h` & `application.h`）

```cpp
class ServiceFramework : private axon::core::NonMovable {
public:
    ServiceFramework() noexcept;
    ~ServiceFramework() noexcept;

    [[nodiscard]] axon::core::Result<void> Start(const SoaConfig& config = {}) noexcept;
    void Stop() noexcept;
    [[nodiscard]] bool IsRunning() const noexcept;

    /// @brief 使用框架缺省选项创建 Skeleton（继承 default_codec 与 sd_transport_name）
    [[nodiscard]] axon::core::Result<ServiceSkeleton> CreateSkeleton(
        const ServiceInstanceId& id,
        std::shared_ptr<IServiceAccessController> access_controller = nullptr) noexcept;

    /// @brief 使用显式选项创建 Skeleton；handler_dispatch_mode 为 kThreadPool 时要求 worker_threads >= 1
    [[nodiscard]] axon::core::Result<ServiceSkeleton> CreateSkeleton(
        const ServiceInstanceId& id,
        std::shared_ptr<IServiceAccessController> access_controller,
        const SkeletonOptions& options) noexcept;

    /// @brief 使用框架缺省选项创建 Proxy（继承 default_codec、default_rpc_timeout_ms 与 sd_transport_name）
    [[nodiscard]] axon::core::Result<ServiceProxy> CreateProxy(
        const ServiceInstanceId& id) noexcept;

    /// @brief 使用显式 RPC QoS 创建 Proxy（校验与 SD 传输域一致）
    [[nodiscard]] axon::core::Result<ServiceProxy> CreateProxy(
        const ServiceInstanceId& id,
        const axon::comm::QosPolicy& rpc_qos) noexcept;

    [[nodiscard]] ServiceDiscovery& Discovery() noexcept;
    [[nodiscard]] axon::comm::CommRuntime& Runtime() noexcept;
    [[nodiscard]] AppIdentity Identity() const noexcept;
    [[nodiscard]] axon::core::Result<SoaConfig> EffectiveConfig() const noexcept;
};
```

**`Application` SWC 生命周期状态机与公开 API**：

```cpp
class Application : private axon::core::NonCopyable {
public:
    enum class State : std::uint8_t {
        kCreated = 0U,
        kInitializing = 1U,
        kRunning = 2U,
        kStopping = 3U,
        kStopped = 4U,
    };

    using InitHook = std::function<axon::core::Result<void>(ServiceFramework&)>;
    using ShutdownHook = std::function<void(ServiceFramework&)>;

    explicit Application(SoaConfig config = {}, InitHook on_initialize = {},
                         ShutdownHook on_shutdown = {}) noexcept;
    ~Application() noexcept;

    /// @brief 启动框架并执行 OnInitialize；失败自动回滚至 kStopped（幂等）
    [[nodiscard]] axon::core::Result<void> Start() noexcept;

    /// @brief 安装退出信号事件并阻塞等待（事件驱动、空闲 0% CPU），收到 SIGINT/SIGTERM 或 RequestShutdown() 后反序停机并返回进程退出码
    [[nodiscard]] int Run() noexcept;

    /// @brief 主动请求退出（线程安全，可唤醒 Run()）
    void RequestShutdown() noexcept;

    /// @brief 显式停机：OnShutdown → StopOffer → 停 Skeleton → 停 Proxy → 停 Framework（幂等）
    [[nodiscard]] axon::core::Result<void> Stop() noexcept;

    [[nodiscard]] State GetState() const noexcept;
    [[nodiscard]] ServiceFramework& Framework() noexcept;
};
```

```mermaid
stateDiagram-v2
    [*] --> kCreated
    kCreated --> kInitializing: Start() / Run()
    kInitializing --> kRunning: ServiceFramework 启动 + OnInitialize() 成功 + 托管 Skeleton Offer
    kInitializing --> kStopped: 初始化失败自动回滚
    kRunning --> kStopping: RequestShutdown() / 退出信号事件触发
    kStopping --> kStopped: OnShutdown() → StopOffer → 停 Skeleton → 停 Proxy → 停 Framework (SD → CommRuntime)
```

- `Application::Run()` 安装 `axon::osal::InstallShutdownSignalHandler()` 后调用 `axon::osal::WaitForShutdown()` 阻塞等待退出事件（**严禁**高频率空转轮询或低频 `SleepFor` 巡检兜底）；`RequestShutdown()` 通过 `axon::osal::RequestShutdown()` 唤醒同一事件，`Start()` 的异常自动回滚路径与 `Stop()` 均幂等。
- `Application::Stop()` 在 `ShutdownHook` 内部自重入调用会立即返回 `kInvalidArgument`（由 `stop_thread_tid_` 识别，防自死锁）；`Run()` 在 `kCreated` 分支调用 `Start()` 前即占位 `run_active_` / `run_thread_tid_`，并发 `Stop()` 会等待 `Run()` 退出后再返回，避免析构 UAF。

---

## 6. 并发线程模型、锁序与停机闭嘴原则

### 6.1 全局锁序（自上而下，严禁逆向加锁）

```text
Application::state_mutex_
  → ServiceFramework::lifecycle_mutex_
    → ServiceDiscovery::mutex_
      → ServiceSkeleton::mutex_ / ServiceProxy::mutex_
        → axon::comm 层锁（CommRuntime::lifecycle_mutex_ → RpcClient::pending_mutex_ → ITransport::route_lock_）
```

### 6.2 六大并发防线

1. **严格锁外回调**：`ServiceDiscovery`、`ServiceSkeleton`、`ServiceProxy` 在触发任何用户回调（`AvailabilityCallback`、`SubscriptionStateCallback`、`E2EErrorCallback`、`set_validator`、`IServiceAccessController`、`CallContext` Handler）前，**必须先拷贝回调/目标对象到栈局部变量并释放内部锁**。
2. **闭嘴排空（`CallbackGate`）**：`ServiceDiscovery::StopFindService()`、`EventSubscription::Stop()`、`ServiceSkeleton::Stop()`、`ServiceProxy::Stop()` 均追踪 `inflight_callbacks` + `drain_cv`，并支持线程局部自身回调重入检测（扣除自身计数后等待其他线程并发回调归零），确保 `Stop()` 返回后零幽灵回调、零 UAF。
3. **阻塞 API 受管线程统一拦截**：`ServiceProxy::Call()`、`ServiceProxy::WaitForAvailable()`、`FieldProxy::Get()` / `Set()` 在入口检测 `CommRuntime::IsOnManagedThread()`（覆盖 EventLoop / ThreadPool / 全部已挂载 Transport 接收线程），命中直接返回 `MakeSoaError(StatusCode::kInvalidArgument)`，杜绝自死锁与线程池饿死。
4. **默认 Handler 派发与短时约束**：
   - Skeleton 的 Method / Field Get / Field Set Handler 默认经 `SkeletonOptions::handler_dispatch_mode = kThreadPool` 派发到 `CommRuntime::ThreadPool`，避免阻塞服务发现定时器与其他服务；
   - 若业务显式选择 `kEventLoop`，Handler、`Authorize`、`set_validator` 必须短时非阻塞（禁止阻塞 I/O、同步 RPC、长临界区），设计文档与代码注释强制标注；
   - `ServiceDiscovery` 定时器与 Pub/Sub 回调仍运行在 `CommRuntime::EventLoop` 单线程，不得在其上做耗时操作。
5. **反序确定性停机**：
   `StopOfferService`（广播下线）→ 停全部 `ServiceSkeleton`（先停 `RpcServer` 与 OneWay 订阅并排空 Handler）→ 停全部 `ServiceProxy`（先取消发现监听再停 `RpcClient` 与 Event 订阅）→ 停 `ServiceDiscovery`（先取消 `EventLoop` 定时器并排空在途发现回调，再退订 `sd/announce` & `sd/query`）→ 停 `CommRuntime`。
6. **所有权与析构契约**：所有句柄通过 `std::shared_ptr<Impl>` / `weak_ptr` 解耦，即使 `ServiceSkeleton` / `ServiceProxy` 存活期长于 `ServiceFramework`，调用方操作也仅安全返回 `kUnavailable`；`ServiceFramework` / `Application` 严禁在其受管回调线程内直接析构（Debug 下 `assert` 拦截）。

---

## 7. 容量、QoS、传输域与信任边界

### 7.1 多后端通信域、容量与隔离规划

- **SOA 通信域定义**：一个命名 `transport` 实例（`QosPolicy::transport_name`）即一个通信域；`ServiceDiscovery` 只在同一通信域内广播 `sd/announce` / `sd/query`。`axon::soa` 层完全解耦具体传输实现，底层按部署场景选用：
  - **`FastDdsTransport`（全平台默认跨进程/跨主机主力）**：基于 `domain_id` 划分通信域，去中心化免 Broker、无 64 进程上限，同机自动走内置 SHM、跨机自动切 UDP/TCP；多进程部署时通过 `FastDdsTransportConfig::shm_segment_size` 与 `whitelist_interfaces` 控制资源与网卡隔离，高动态 RPC 回复通过共享回复通道避免频繁 EDP 匹配抖动；
  - **`IceoryxTransport`（Linux/QNX 同机 FFI 真零拷贝主力）**：基于 `{service_name, instance_name}` 划分通信域，由 `iox-roudi` 集中回收崩溃进程租约并以 MMU `PROT_READ` 实现读端只读隔离；规划时需关注编译期全局 `MAX_PUBLISHERS`/`MAX_SUBSCRIBERS` 上限及 `roudi_config.toml` 分级 MemPool 容量，高频传感器大帧建议独立划分到专用 Iceoryx 通信域与控制面隔离；
  - **`SomeIpTransport` / `ZmqTransport`（选配插件）**：跨 ECU / 跨 VLAN 传统车载以太网 SOA 走 `vsomeip3`（`kDirect`）；轻量跨主机工具或特殊拓扑按需启用选配 `ZmqTransport`（`with_zmq=True`，动态链接隔离）；
  - *（过渡说明）* 当前仓库中自研 `ShmTransport` v6（单通道 64 读端上限、单全局环共享）仅作为 Step 1 替换完成前的历史回归基线，待 `Iceoryx` 全量闭环与跨进程测试迁移通过后即彻底清退，随后再依次引入 `FastDDS` 及选配后端（详见 `docs/modules/comm.md §4.5`）。
- **传输一致性**：Skeleton/Proxy 的业务端点必须与 `ServiceDiscovery` 位于同一通信域（`rpc_qos.transport_name` 与 `DiscoveryConfig::sd_transport_name` 解析后一致）；Proxy 收到 `transport_name` 或 `wire_codec` 与本端期望不一致的 Offer 时不上报 `kAvailable` 并计入对应 `*_mismatch_drops` 诊断。
- **有损/背压语义**：当底层选择 Best-Effort QoS 或遇到极端高频突发背压时，Pub/Sub、OneWay 与 RPC 仍可能发生丢帧（RPC 丢失表现为超时，框架不自动重试，业务须保证幂等）；`StopOffer` 丢失时最坏下线延迟为 TTL 窗口。建议高吞吐大帧事件与控制面分域或按后端启用 `RELIABLE` QoS。

### 7.2 默认 QoS 与载荷约束

- 默认 `SoaConfig::default_codec` 为 `CompactBinary`；业务 DTO 超过链路 `max_payload_bytes` 时底层返回 `kInvalidArgument` / `kBufferTooSmall`，由调用方显式配置更大档位或拆分接口；
- Event / Field Notifier 的 `lifespan_ms` 由业务按语义配置（默认 0 表示不过期）；安全相关事件必须在 IDL 与运行配置中显式启用 `E2EConfig`，不得依赖默认关闭状态；
- `RpcClient` 的 `max_pending_rpc`（默认 256）与 Proxy 生命周期绑定，`CreateProxy` 时由 `rpc_qos` 决定。

### 7.3 环境变量约定（统一 `AXON_*` 前缀）

优先级固定为：**显式 `SoaConfig` 字段 > 环境变量覆盖 > 代码默认值**；非法环境变量值忽略并回退到默认值。

| 环境变量 | 说明 | 默认值 |
| :--- | :--- | :--- |
| `AXON_APP_NAME` | 覆写默认应用逻辑名 | `axon_app` |
| `AXON_SOA_OFFER_INTERVAL_MS` | 覆写默认 Offer 广播周期（毫秒，下限 50ms） | `500` |
| `AXON_SOA_OFFER_TTL_MS` | 覆写默认服务租约 TTL（毫秒，自动夹紧 >= 3*offer_interval） | `2000` |

### 7.4 与 Phase 3 Step 2 / Phase 4 的无缝对接

- **IDL 代码生成器与 Execution Manifest（`tools/`，Phase 3 Step 2）**：生成三件套 `*_types.h`（纯值 struct + `AXON_SERDE_FIELDS`）、`*_proxy.h`（薄包装 `axon::soa::ServiceProxy` 的强类型方法/事件/属性 API）、`*_skeleton.h`（纯虚业务接口 + 自动注册至 `ServiceSkeleton`），**强制校验 3.3 的尾部追加兼容规则与默认 E2E/Codec 契约**，并补齐 Execution Manifest 配置文件解析与 schema 校验治理（Phase 3 Step 1 由强类型 `SoaConfig` + `AXON_*` 环境变量承担配置装配）。
- **平台鉴权服务（`axon::iam`，Phase 4）**：提供实现 `IServiceAccessController` 的控制器与认证握手 Handler；IAM 内部维护 `peer_id -> 会话/权限` 表（凭据由认证 Handler 的 `Req` 承载并校验），不依赖 `request_id` 会话键；跨域安全由传输层认证补齐。
- **SOME/IP / FDBus 后端接入（Phase 3 后期）**：当 `CommConfig` 切换为 `kSomeIp` / `kFdbus`（`kDirect` 模式）时，上层 `ServiceSkeleton` / `ServiceProxy` / `Field` 业务代码零改动。

---

## 8. 测试验证矩阵

| 层次 | 测试套件 | 必测核心场景 |
| :--- | :--- | :--- |
| **单元测试** | `tests/unit/soa/test_soa.cpp` | 1. `ServiceVersion` 兼容矩阵、`ServiceInstanceId` 全序比较、名称/字段长度（含 58B 上限与 `__` 保留前缀）/配置非法校验<br>2. `ServiceDiscovery`：先开后启、后开先启（Find 秒级发现）、`StopOffer` 下线、TTL 超时摘除、`provider_epoch` 递增重启检测（含有效壁钟跨冷重启路径）、同实例低 `offer_seq` 乱序 Offer/StopOffer 忽略、低 epoch 旧 Offer/旧 StopOffer 忽略、双提供者冲突仅收敛一次不抖动、发现表容量上限溢出丢包与诊断计数、畸形/截断/非法名称 SD 报文模糊测试<br>3. `ServiceSkeleton` / `ServiceProxy`：同步 `Call`、异步 `AsyncCall`、超时 `kTimeout`、单向 `CallOneWay`、未 Offer/未发现/已 Stop 错误码透传、服务 `transport_name`/`wire_codec` 不匹配不上报可用<br>4. `Event`：值回调与 `Sample<T>` 回调、`E2EStateMachine` 精确转移表全覆盖（含 `kNoData` 遇错保持、`kInit` 超限转 `kInvalid`、`kInvalid` 连续正常恢复）、E2E 配置边界校验、简洁回调整帧过滤、`SubscriptionState` 状态机（`kSubscribing/kSubscribed` 回调与 `kNotSubscribed` 查询）<br>5. `Field`：`Update` 广播 + `Get` 拉取初值 + `Set` 合法采纳/非法拒绝/无 Setter 返回 `kPermissionDenied`、并发 Update/Set/Get 版本单调与乱序 Notifier 丢弃旧值、重启后版本重置与重新 Get（含新代次 Notifier 抢先于 SD 事件到达回归）、Field 热路径 `operator new` 零堆守卫（>32B 名称、validator 拒绝、E2E 异常帧、乱序旧版本丢弃）、validator / Notifier 回调自重入 `Stop()` 与并发排空<br>6. `IServiceAccessController`：认证方法跳过前置 Authorize 并由 Handler 通过 `CallContext` 绑定 `peer_id` 会话、`kTokenExpired`/`kIllegalToken` 短路返回 `kUnauthorized`、`kNoPermission` 短路返回 `kPermissionDenied`（业务 Handler 0 执行）、`Authorize` 不依赖 `request_id`<br>7. 并发与生命周期：EventLoop 与 ThreadPool 两种受管回调线程内同步 `Call`/`WaitForAvailable`/`Field::Get`/`Set` 均拒回防死锁（`IsOnManagedThread()`）；慢 Handler 不阻塞 SD 心跳（ThreadPool 默认派发验证）；退订/停机闭嘴排空与回调重入；`SetAvailabilityCallback` 初始快照不漏事件；`Application` 完整状态机与事件化退出（`WaitForShutdown()` 零空闲轮询）、`ShutdownHook` 自重入 `Stop()` 拒回、并发 `Run()/Stop()` 启动窗口与立即析构压测、OOM/`noexcept` 与无空壳字段验证<br>8. 兼容性：尾部追加字段旧读端忽略、尾部外变更被 schema 检查拒绝、Codec mismatch 检测 |
| **跨进程集成测试** | `tests/integration/soa/test_soa_cross_process.cpp` | 双独立进程完成跨进程 `ServiceDiscovery` 自动发现、强类型 Method RPC、OneWay、Event（含 E2E `Sample<T>`）、Field `Get`/`Set`/Notifier 闭环、子进程异常退出后的 TTL 过期自动下线检测、进程重启 epoch 变化触发 `kRestarted` 与 Field 重新同步；覆盖 **20+ 独立进程并发发现与 RPC**、多通信域隔离运行、高频突发背压下发现与调用韧性、`StopOffer` 丢失时下线延迟满足 TTL 上界实测（初版已于 SHM v6 验证通过；Step 1 先于 Linux/QNX `Iceoryx` 迁移验收，Step 2 再扩展全平台 `FastDDS`） |
| **性能与质量门禁** | `tools/build_win.ps1` + `tests/benchmarks/` + Sanitizer/长稳压测 + Red-Team 审计 | 0 洁净室违规、0 编译器告警、全量 CTest 100% 通过、ASan/TSan/UBSan 回归通过、实测并记录发现延迟/下线延迟与 RPC/Event P99/P999 基线、长稳压测达标、独立 Red-Team 复审 0 P0 / 0 P1 |

---

## 9. 后续性能待优化项（Performance Backlog）

> 记录在 Batch 3A/3B 评审中识别、常规车身/控制面负载（< 10k QPS）无感但在高并发多核（50k–100k+ QPS）或高频传感器事件流压测下具备优化空间的项，留待 Phase 3 基准测试（`tests/benchmarks/`）阶段结合火焰图与 P99/P999 基线统一收口。

| 编号 | 模块与位置 | 现状开销 | 建议优化方案 | 预期收益 |
| :--- | :--- | :--- | :--- | :--- |
| **OPT-SOA-1** | `ServiceSkeleton::Impl::ScopedCallbackGuard`（`modules/soa/src/skeleton.cpp`） | 每次入站 RPC / OneWay 回调进出各加 1 次 `impl_->mutex`（共 2 次），多核 `ThreadPool` 并发打同一 Skeleton 时存在锁争用 | 升级为单字 64 位原子门卫（高 1 位 `kStoppingBit` + 低 63 位 `inflight`）；稳态进出仅原子 CAS/`fetch_sub`，仅 `kStoppingBit` 置位且归零时才加 `mutex` 唤醒 `drain_cv` | 高并发 RPC 回调路径 2 次互斥锁 → **0 次互斥锁** |
| **OPT-SOA-2** | `EventSubscription` 收包门卫 `ScopedProxyGuard` + `ScopedSubGuard`（`modules/soa/src/proxy.cpp`） | 每帧入站 Event 进出各加 2 次 `proxy->mutex` 与 2 次 `sub->mutex`（共 4 次） | 与 `OPT-SOA-1` 复用同一套 64 位原子门卫快路径 + 停机慢路径唤醒机制 | 高频事件收包路径 4 次互斥锁 → **0 次互斥锁** |
| **OPT-SOA-3** | `ServiceProxy::PrepareRpcCall` 与 `ResolveOneWayPublisher`（`modules/soa/src/proxy.cpp`） | 每次 `Call` 在原子读后再加 1 次 `impl->mutex`；每次 `CallOneWay` 加 1 次 `impl->mutex` + 1 次 `oneway_mutex` | 将 `running + availability` 合成单原子状态消除 `impl->mutex`；`oneway_mutex` 读多写少路径改为 `axon::osal::RwLock` 或单调追加原子计数无锁读 | 稳态 `Call` / `CallOneWay` 消除调用入口互斥锁争用 |
| **OPT-SOA-4** | `ServiceProxy::AsyncCall`（`modules/soa/include/axon/soa/proxy.h`） | 当前封装 `RpcClient::TypedAsyncCall` 并使用 `std::function` 回调，定位于控制面异步调用（允许闭包堆分配） | 若后续性能基准或智驾域要求高频异步 RPC 全路径零堆，可配套下沉 `RpcClient` 非拥有回调描述符重载 `{fn_ptr, void* user_data}` 并纳入 `operator new == 0` 守卫 | 异步 RPC 入口实现端到端 0 堆分配 |
