# `axon::soa` — 车载 SOA 服务框架与应用生命周期详细设计

> **模块路径**：`modules/soa`  
> **CMake Target**：`axon::soa`（共享/静态库名 `axon_soa`）  
> **C++ 命名空间**：`axon::soa`  
> **所属阶段**：Phase 3（SOA 服务框架层）  
> **文档状态**：设计定稿（待实现验收）

---

## 1. 模块定位与设计目标

`axon::soa` 构建于 `axon::comm`（统一通信层）与 `axon::serde`（编译期反射序列化层）之上，将底层的“原始主题 / 点对点 RPC 通道”升维为面向量产车载 SWC（Software Component）的**服务化编程模型与生命周期治理框架**。

### 1.1 核心职责边界

| 能力维度 | `axon::comm`（下层通道层） | `axon::soa`（本层服务框架） |
| :--- | :--- | :--- |
| **寻址模型** | 原始 `topic` / `service` 字符串 | 强身份四元组 `(service_name, instance_id, major_version, minor_version)` 与版本兼容契约 |
| **上下线治理** | 无服务发现与租约概念 | 去中心化 `ServiceDiscovery`（Offer / StopOffer / Find / TTL 租约 / Epoch 变更检测 / 动态心跳） |
| **交互原语** | 原始 Pub/Sub + 同步/异步 RPC | SOA 三元原语：**Method**（Sync / Async / OneWay）、**Event**（值回调 & `Sample<T>`）、**Field**（权威缓存 + Notifier + Getter + Optional Setter） |
| **功能安全（E2E）** | 单帧 CRC32 + DataID + Alive Counter 校验 | 按主题维护 AUTOSAR 风格 `E2EStateMachine`（`kInit`/`kValid`/`kNoData`/`kInvalid`）、`Sample<T>` 状态透出与 Skeleton 入站异常上报 |
| **访问控制（IAM 钩子）** | 仅透出跨进程唯一 `peer_id` | Skeleton 侧前置 `IServiceAccessController` 拦截（认证方法会话绑定 + 普通方法鉴权短路），为 `axon::iam` 预留插件口 |
| **进程生命周期** | 托管 `EventLoop` / `ThreadPool` / `ITransport` | `ServiceFramework` 同进程共享总装 + `Application` SWC 状态机 + OSAL 退出信号 + 反序确定性停机 |

### 1.2 核心设计红线（量产约束）

1. **严格单向依赖**：仅依赖 `axon::base`、`axon::osal`、`axon::io`、`axon::serde`、`axon::comm`；**严禁**直接引用任何具体传输实现头文件（如 `InProc` / `SHM` / `SOME/IP` / `FDBus`），底层切换传输后端时上层业务代码零改动。
2. **无异常核心路径**：所有公开 API 均标记 `noexcept` 并返回 `[[nodiscard]] axon::core::Result<T>`（错误域 `ErrorDomain::kSoa`）；用户回调与三方扩展中的意外异常全部在框架边界捕获隔离。
3. **纯值 DTO 与零虚基类热路径**：业务消息结构体直接复用 `axon::serde` 编译期反射（`AXON_SERDE_FIELDS`），**不强制继承多态基类**，不做每帧 `new` 工厂实例化；Event / Field / Method 热路径全程透传 `axon::comm` 两阶段零拷贝 `LoanSendBuffer` / `CommitSendBuffer`。
4. **全传输通用 E2E 与零空壳配置**：`E2EStateMachine` 与 `Sample<T>` 在 `InProc`、`SHM` 及未来所有后端上均真实生效；所有公开配置字段、枚举值与错误码均有真实消费路径和单元测试覆盖。
5. **并发安全与严格闭嘴原则**：
   - 严禁持锁调用外部业务回调（发现回调、订阅回调、Method Handler、Field SetHandler、鉴权控制器、E2E 异常回调）；
   - 退订/停机（`StopFindService` / `StopOfferService` / `EventSubscription::Stop` / `ServiceProxy::Stop` / `ServiceSkeleton::Stop` / `Application::Stop`）均满足“返回后不再有回调进入”；
   - 禁止全局静态超时变量（按次显式传参，消除多线程超时覆盖竞态）；
   - 统一 `std::shared_ptr<IServiceAccessController>` 强引用托管，消除所有权不对称导致的鉴权静默失效风险。

---

## 2. 目录结构与底层最小增量依赖

### 2.1 `modules/soa` 目录结构

```text
modules/soa/
├── CMakeLists.txt
├── include/axon/soa/
│   ├── types.h                 # ServiceVersion、ServiceInstanceId、ServiceAvailability、SubscriptionState、
│   │                           # ServiceOpStatus、E2ESmConfig/State、Sample<T>、SoaConfig、MakeSoaError
│   ├── access_control.h        # IServiceAccessController（认证放行与方法级访问控制插件接口）
│   ├── service_discovery.h     # ServiceDiscovery（Offer / StopOffer / Find / TTL / 心跳调频 / 状态查询）
│   ├── skeleton.h              # ServiceSkeleton、EventPublisher<T>、FieldSkeleton<T>、E2EErrorInfo
│   ├── proxy.h                 # ServiceProxy、EventSubscription、FieldProxy<T>、E2EStateMachine
│   ├── framework.h             # ServiceFramework（同进程共享总装上下文，创建 Skeleton / Proxy）
│   └── application.h           # Application（SWC 生命周期状态机、OSAL 退出信号托管与反序停机）
└── src/
    ├── routing.h               # 内部确定性路由名格式化器（栈缓冲零分配优先）
    ├── sd_protocol.h           # 内部 SD 控制面二进制报文定义与 axon::serde 定宽编解码
    ├── service_discovery.cpp   # ServiceDiscovery 实现（Offer 周期广播、Find 探测、TTL 巡检、CallbackGate）
    ├── skeleton.cpp            # ServiceSkeleton 核心实现（Method 派发、IAM 短路、OneWay 接收、Offer 协同）
    ├── proxy.cpp               # ServiceProxy 核心实现（Sync/Async/OneWay、E2EStateMachine、服务状态跟踪）
    ├── framework.cpp           # ServiceFramework 生命周期与对象工厂实现
    └── application.cpp         # Application 状态机与信号循环实现
```

### 2.2 对底层模块的 3 处最小增量补齐

遵循“缺少底层原语时先干净下沉、严禁上层写临时 workaround”原则，在进入 `modules/soa` 编码前需先对 `axon::base` 与 `axon::comm` 做 3 处向后兼容的最小补齐：

1. **`axon::core::StatusCode`（`modules/core/base/include/axon/core/error_code.h`）**：
   - 新增 `kUnauthorized = 10`（未认证 / 令牌过期 / 非法令牌），与现有 `kPermissionDenied = 4`（身份合法但无权限）正交分离，使 `ServiceProxy` 能够精准区分“应触发重鉴权（401）”与“永久无权限禁止重试（403）”。
2. **`axon::comm::RpcContext`（`modules/comm/include/axon/comm/rpc.h` & `src/rpc.cpp`）**：
   - 新增只读方法 `[[nodiscard]] std::uint64_t PeerClientId() const noexcept;`。
   - 通用通道模式在解包请求前缀 8B `client_id` 时直接存入成员（零解析开销、零堆分配）；直连模式由传输插件填充，供 `IServiceAccessController` 识别跨进程调用方身份。
3. **`axon::comm::CommRuntime`（`modules/comm/include/axon/comm/runtime.h` & `src/runtime.cpp`）**：
   - 新增只读方法 `[[nodiscard]] std::weak_ptr<axon::io::EventLoop> EventLoop() const noexcept;`。
   - 供 `ServiceDiscovery` 复用 `CommRuntime` 托管的事件循环执行周期 `Offer` 心跳与 TTL 巡检定时器，**整进程零额外后台线程**，且与 `CommRuntime` 共享 `IsInLoopThread()` 防自死锁保护。

---

## 3. 确定性路由命名规范与版本兼容规则

### 3.1 服务身份与版本兼容

```cpp
namespace axon::soa {

struct ServiceVersion {
    std::uint16_t major{1U};  ///< 主版本号：破坏性变更递增，必须严格一致
    std::uint16_t minor{0U};  ///< 次版本号：向后兼容递增，服务端须 >= 客户端期望值

    [[nodiscard]] constexpr bool IsCompatibleWith(const ServiceVersion& required) const noexcept {
        return major == required.major && minor >= required.minor;
    }
};

struct ServiceInstanceId {
    std::string service_name{};  ///< 逻辑服务名（仅允许 [A-Za-z0-9_.-]，长度 1..64）
    std::uint16_t instance_id{1U};  ///< 实例编号（1..0xFFFE；0xFFFF 表示任意实例通配符，仅用于 Find）
    ServiceVersion version{};       ///< 接口版本
};

inline constexpr std::uint16_t kAnyInstanceId = 0xFFFFU;

}  // namespace axon::soa
```

- **`ServiceInstanceId` 严格全序比较**：`operator<` / `operator==` 完整比较 `(service_name, instance_id, version.major, version.minor)` 四元组，杜绝哈希表/有序容器键冲突。
- **名称字符约束**：`service_name`、`method_name`、`event_name`、`field_name` 均禁止为空、禁止包含 `/` 或空白字符，且长度上限 64 字节，防止路径注入与路由歧义。

### 3.2 底层 `axon::comm` 路由映射表

所有 SOA 语义到 `axon::comm` 通道的映射在内部 `routing.h` 中唯一定义，采用栈缓冲格式化（长度 `<= 256B` 零堆分配）：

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

> **说明**：Method（Sync / Async）与 Field Getter / Setter 共用同一个 `ServiceSkeleton` 的 `RpcServer` 实例，因此 **Field Getter / Setter 同样自动受 `IServiceAccessController` 鉴权保护**；同时禁止用户自定义方法名以 `__` 开头，避免与内部 Field/Auth 保留方法冲突。

---

## 4. 服务发现协议与治理机制（`ServiceDiscovery`）

### 4.1 SD 控制面二进制线格式（`sd_protocol.h`）

控制面报文通过 `axon::serde` 的 `CodecConfig::CompactBinary()`（小端定宽、零填充依赖）编解码，不引入 JSON 解析开销：

```cpp
enum class SdMessageKind : std::uint8_t {
    kOffer = 1U,      ///< 服务端上线通知或周期租约续期
    kStopOffer = 2U,  ///< 服务端显式下线通知
    kFind = 3U,       ///< 客户端主动探测在线服务
};

struct SdPacket {
    std::uint32_t magic{0x41585344U};       ///< 魔数 "AXSD"
    std::uint8_t protocol_version{1U};      ///< SD 协议版本（当前为 1）
    std::uint8_t kind{0U};                  ///< SdMessageKind
    std::uint16_t instance_id{0U};          ///< 实例号（kFind 允许 kAnyInstanceId）
    std::uint16_t major_version{0U};        ///< 主版本
    std::uint16_t minor_version{0U};        ///< 次版本（kFind 表示最低要求版本）
    std::uint32_t ttl_ms{0U};               ///< 租约有效期（毫秒，仅 kOffer 有效；0 表示无效）
    std::uint32_t heartbeat_hint_ms{0U};    ///< 建议/当前心跳周期（毫秒）
    std::uint64_t provider_pid{0U};         ///< 发布方进程 PID
    std::uint64_t provider_epoch{0U};       ///< 发布方实例启动单调代次（识别崩溃重启）
    std::string service_name{};             ///< 服务逻辑名（1..64B）
    std::string transport_name{};           ///< 服务业务通道所在传输名（空串表示默认传输）
};
```

- **畸形报文防护**：收包端严格校验 `magic == 0x41585344U`、`protocol_version == 1U`、`service_name` 非空且合法、`kind` 合法；非法帧静默丢弃并计入诊断统计，不崩溃、不污染发现表。

### 4.2 服务发现交互与崩溃自愈时序

```mermaid
sequenceDiagram
    autonumber
    participant Skel as ServiceSkeleton (进程 A)
    participant SDA as ServiceDiscovery A
    participant Bus as axon::comm (InProc / SHM)
    participant SDB as ServiceDiscovery B
    participant Prox as ServiceProxy (进程 B)

    Note over Prox,SDB: 场景 1：客户端先启动，服务端后上线
    Prox->>SDB: StartFindService(svc_id, on_avail)
    SDB->>Bus: Publish(sd/query, kFind{svc_id})
    Skel->>SDA: OfferService()
    SDA->>SDA: 生成单调 provider_epoch，登记本地 Offer 表
    SDA->>Bus: Publish(sd/announce, kOffer{svc_id, ttl=3000ms, epoch=E1})
    Bus-->>SDB: OnAnnounce(kOffer)
    SDB->>SDB: 版本兼容检查 → 写入远端实例表(deadline=now+ttl)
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
        Bus-->>SDB: 立即摘除并回调 on_avail(kUnavailable)
    else 进程 A 崩溃 (kill -9)
        SDB->>SDB: EventLoop 周期 TTL 巡检发现 now > deadline
        SDB->>Prox: 摘除僵尸记录并回调 on_avail(kUnavailable)
    end

    Note over Prox,SDB: 场景 4：进程 A 重启重新上线 (epoch=E2 != E1)
    SDA->>Bus: Publish(sd/announce, kOffer{svc_id, epoch=E2})
    Bus-->>SDB: 检测同实例 epoch 变化 → 更新记录并回调 on_avail(kRestarted / kAvailable)
```

### 4.3 服务实例状态与去重规则

- `ServiceAvailability` 枚举：
  - `kUnavailable = 0U`：目标服务当前不可用（未发现、已 `StopOffer` 或 TTL 超时失联）；
  - `kAvailable = 1U`：目标服务在线且版本兼容；
  - `kRestarted = 2U`：同一 `(service_name, instance_id, major)` 的 `provider_epoch` 发生变化（服务端重启，供 Proxy 触发重鉴权或重新 `Get()` 拉取 Field 初值）。
- **状态去重**：同一 `(service_name, instance_id, major)` 在相同 `provider_epoch` 下重复收到周期 `kOffer` 仅刷新 `deadline_ns`，**不重复触发** `FindServiceCallback`；仅在 `kUnavailable -> kAvailable`、`kAvailable -> kUnavailable` 或 `epoch` 变更（`kRestarted`）时触发回调。
- **动态调整心跳周期**：`ServiceDiscovery::ResetOfferInterval(OfferHandle, Milliseconds)` 支持运行期动态调整指定 Offer 的心跳周期（与 `ttl_ms >= 3 * offer_interval` 校验联动，避免心跳间隔大于 TTL 造成抖动误摘除）。
- **防错过初始就绪事件**：`StartFindService()` 若本地缓存表已存在匹配的在线服务，会在登记监听后**异步投递到 `EventLoop`** 触发一次初始 `kAvailable` 通知（不持锁同步重入调用线程）；同时提供同步查询 `QueryAvailableServices(filter)` 随时获取当前在线快照。

---

## 5. 公开 C++17 API 契约

### 5.1 基础类型与配置（`types.h`）

```cpp
namespace axon::soa {

[[nodiscard]] constexpr axon::core::ErrorCode MakeSoaError(axon::core::StatusCode code) noexcept {
    return axon::core::MakeError(axon::core::ErrorDomain::kSoa, code);
}

enum class ServiceAvailability : std::uint8_t {
    kUnavailable = 0U,  ///< 服务离线或 TTL 过期
    kAvailable = 1U,    ///< 服务在线且版本兼容
    kRestarted = 2U,    ///< 服务实例重启（provider_epoch 变化，仍在线）
};

enum class SubscriptionState : std::uint8_t {
    kNotSubscribed = 0U,  ///< 未订阅或已退订
    kSubscribing = 1U,    ///< 订阅已注册，等待服务就绪或首帧
    kSubscribed = 2U,     ///< 已完成订阅并处于活跃接收态
};

enum class ServiceOpStatus : std::uint8_t {
    kOk = 0U,               ///< 操作成功
    kAlreadyOffered = 1U,   ///< 逻辑状态错误：重复 Offer（无需重试）
    kNotOffered = 2U,       ///< 逻辑状态错误：未 Offer 时调用 StopOffer（无需重试）
    kTimeout = 3U,          ///< 可恢复超时（可加大超时重试）
    kResourceFailed = 4U,   ///< 不可恢复资源错误（通道/池初始化失败，应上报故障）
};

/// @brief 应用身份标识（同进程内由 ServiceFramework 统一持有）
struct AppIdentity {
    std::uint32_t app_id{0U};       ///< 应用数字 ID
    std::string app_name{"axon_app"};  ///< 应用逻辑名
    std::string auth_token{};       ///< 可选身份令牌（由未来 axon::iam 或配置注入）
};

/// @brief 服务发现治理配置（全部字段均被 ServiceDiscovery 真实消费）
struct DiscoveryConfig {
    std::string sd_transport_name{};     ///< SD 控制面使用的传输名（空串走 CommRuntime 默认后端）
    std::uint32_t offer_interval_ms{500U};   ///< 周期 Offer 广播间隔（毫秒，下限 50ms）
    std::uint32_t offer_ttl_ms{2000U};       ///< 租约 TTL（毫秒，自动保证 >= 3 * offer_interval_ms）
    std::uint32_t ttl_check_interval_ms{200U};  ///< 消费端 TTL 过期巡检周期（毫秒）
};

/// @brief SOA 框架总配置（无空壳字段）
struct SoaConfig {
    AppIdentity identity{};                               ///< 应用身份信息
    axon::comm::CommConfig comm{};                        ///< 底层通信运行时配置
    DiscoveryConfig discovery{};                          ///< 服务发现配置
    std::uint32_t default_rpc_timeout_ms{1000U};          ///< Proxy 默认 RPC 超时（毫秒）
    axon::serde::CodecConfig default_codec{
        axon::serde::CodecConfig::CompactBinary()};       ///< 默认线格式（支持切换 SomeIp()）
};

/// @brief 发现到的远端服务实例快照
struct DiscoveredService {
    ServiceInstanceId id{};
    std::string transport_name{};
    std::uint64_t provider_pid{0U};
    std::uint64_t provider_epoch{0U};
    ServiceAvailability availability{ServiceAvailability::kUnavailable};
};

}  // namespace axon::soa
```

### 5.2 全传输 E2E 状态机与 `Sample<T>`（`types.h` & `proxy.h`）

对齐 AUTOSAR E2E State Machine 规范，所有字段严格默认值初始化，在 `InProc` / `SHM` / 未来 `SOME/IP` 下统一生效：

```cpp
enum class E2ESmState : std::uint8_t {
    kNoData = 0U,   ///< 尚未收到任何有效帧（初始态）
    kInit = 1U,     ///< 收到首批有效帧，正在积累连续正常窗口
    kValid = 2U,    ///< 达到连续正常阈值，数据可信
    kInvalid = 3U,  ///< 窗口内异常计数超限，链路数据不可信
};

struct E2ESmConfig {
    std::uint8_t min_ok_state_init{1U};           ///< kInit -> kValid 所需连续 kOk/kInitial 帧数
    std::uint8_t max_error_state_valid{1U};       ///< kValid 态允许的窗口内最大错误帧数
    std::uint8_t min_ok_state_invalid{2U};        ///< kInvalid -> kValid 恢复所需连续正常帧数
    std::uint8_t window_size{4U};                 ///< 滑动统计窗口长度（1..16，固定数组零堆分配）
};

template <typename T>
struct Sample {
    T value{};                                                      ///< 反序列化后的业务值
    std::uint64_t timestamp_ns{0U};                                 ///< 发送端单调时间戳（纳秒）
    std::uint64_t sequence{0U};                                     ///< 帧序号
    axon::comm::E2ECheckStatus check_status{
        axon::comm::E2ECheckStatus::kOk};                           ///< 单帧 E2E 校验状态
    E2ESmState sm_state{E2ESmState::kValid};                        ///< 当前主题 E2E 状态机状态
    bool value_valid{false};                                        ///< 载荷是否成功通过校验并反序列化
};
```

**`E2EStateMachine` 状态转移规则（零堆分配定长环形窗口 `std::array<bool, 16>`）**：
- 初始态：`kNoData`。
- 收到 `kInitial` 或 `kOk`：计为有效样本（`ok = true`）：
  - `kNoData` → `kInit`（若 `min_ok_state_init <= 1` 直接进入 `kValid`）；
  - `kInit`：连续有效数达到 `min_ok_state_init` → `kValid`；
  - `kInvalid`：连续有效数达到 `min_ok_state_invalid` → `kValid`。
- 收到 `kError`、`kWrongSequence` 或 `kRepeated`：计为异常样本（`ok = false`，连续有效数清零）：
  - 滑动窗口内异常数 `> max_error_state_valid` → `kInvalid`；
  - `kError`（CRC/DataID 损坏）时 `Sample<T>::value_valid = false`，跳过反序列化但仍触发 `SampleCallback` 通知业务层降级，并在 Skeleton/Proxy 侧按需回调 `E2EErrorHandler`。

### 5.3 访问控制插件接口（`access_control.h`）

```cpp
namespace axon::soa {

enum class AuthDecision : std::uint8_t {
    kAllow = 0U,          ///< 鉴权通过，放行至业务 Handler
    kTokenExpired = 1U,   ///< 令牌过期 → 短路回 kUnauthorized（401）
    kIllegalToken = 2U,   ///< 非法/缺失令牌 → 短路回 kUnauthorized（401）
    kNoPermission = 3U,   ///< 身份合法但无该方法权限 → 短路回 kPermissionDenied（403）
};

struct AccessRequest {
    std::uint64_t peer_id{0U};       ///< 远端 RpcClient 跨进程唯一 ID（来自 RpcContext::PeerClientId()）
    std::uint64_t request_id{0U};    ///< 本次请求 correlation_id
    ServiceInstanceId service{};     ///< 目标服务实例
    std::string_view method_name{};  ///< 目标方法名（含 __get_*/__set_*）
};

/**
 * @brief Skeleton 侧服务访问控制插件接口（纯虚，由应用层或 Phase 4 axon::iam 实现）。
 * @note ServiceSkeleton 统一持有 `std::shared_ptr<IServiceAccessController>`，无所有权不对称隐患；
 *       实现类所有方法必须是线程安全且 noexcept 的。
 */
class IServiceAccessController {
public:
    virtual ~IServiceAccessController() noexcept = default;

    /// @brief 判断指定方法是否为认证握手方法本身（若是则放行并调用 OnAuthMethodAccepted）。
    [[nodiscard]] virtual bool IsAuthMethod(std::string_view method_name) const noexcept {
        (void)method_name;
        return false;
    }

    /// @brief 认证方法被放行前回调，用于记录 (peer_id, request_id) 会话绑定。
    virtual void OnAuthMethodAccepted(const AccessRequest& req) noexcept { (void)req; }

    /// @brief 对普通业务方法执行访问控制校验。
    [[nodiscard]] virtual AuthDecision Authorize(const AccessRequest& req) noexcept = 0;
};

}  // namespace axon::soa
```

**Skeleton 入站 RPC 鉴权闭环**：
1. 收到远端 RPC 请求，构造 `AccessRequest{ctx.PeerClientId(), ctx.RequestHeader().correlation_id, id_, method_name}`；
2. 若挂载了 `access_controller_`：
   - 若 `IsAuthMethod(method_name) == true` → 调用 `OnAuthMethodAccepted(req)` 后放行进入业务 Handler；
   - 否则调用 `Authorize(req)`：
     - `kAllow` → 放行；
     - `kTokenExpired` / `kIllegalToken` → **立即短路** `ctx.ReplyError(MakeSoaError(StatusCode::kUnauthorized))`，不执行反序列化与业务 Handler；
     - `kNoPermission` → **立即短路** `ctx.ReplyError(MakeSoaError(StatusCode::kPermissionDenied))`，不执行反序列化与业务 Handler。

### 5.4 `ServiceSkeleton`、`EventPublisher<T>` 与 `FieldSkeleton<T>`（`skeleton.h`）

```cpp
struct E2EErrorInfo {
    std::string topic_or_event{};
    std::uint32_t data_id{0U};
    std::uint64_t sequence{0U};
    axon::comm::E2ECheckStatus status{axon::comm::E2ECheckStatus::kOk};
};
using E2EErrorCallback = std::function<void(const E2EErrorInfo&)>;

class ServiceSkeleton : private axon::core::NonCopyable {
public:
    // 移动语义 RAII 句柄；析构自动调用 Stop()（严禁在受管回调线程内直接析构）
    ServiceSkeleton() noexcept = default;
    ServiceSkeleton(ServiceSkeleton&&) noexcept;
    ServiceSkeleton& operator=(ServiceSkeleton&&) noexcept;
    ~ServiceSkeleton() noexcept;

    /// @brief 注册强类型同步/应答 Method（必须在 OfferService 前注册，零虚基类）
    template <typename Req, typename Resp>
    [[nodiscard]] axon::core::Result<void> RegisterMethod(
        std::string_view method_name,
        std::function<axon::core::Result<Resp>(const Req&)> handler) noexcept;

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

    /// @brief 创建强类型 Field 服务端属性（含线程安全初始值、Notifier、自动 __get_<name> 与可选 __set_<name>）
    template <typename T>
    [[nodiscard]] axon::core::Result<FieldSkeleton<T>> CreateField(
        std::string_view field_name,
        T initial_value,
        std::function<axon::core::Result<T>(const T& requested)> set_validator = {},
        const axon::comm::QosPolicy& notifier_qos = {}) noexcept;

    /// @brief 注册入站 E2E 异常上报回调（OneWay / 订阅路径触发）
    void SetE2EErrorHandler(E2EErrorCallback cb) noexcept;

    /// @brief 幂等上线服务并向 ServiceDiscovery 发布 Offer 广播（区分可恢复与不可恢复状态）
    [[nodiscard]] axon::core::Result<ServiceOpStatus> OfferService() noexcept;

    /// @brief 幂等下线服务：广播 StopOffer 并保持可再次 Offer 或随后 Stop()
    [[nodiscard]] axon::core::Result<ServiceOpStatus> StopOfferService() noexcept;

    /// @brief 完全停机：若在线先广播 StopOffer，再停 RpcServer 与全部内部订阅并排空在途回调
    void Stop() noexcept;

    [[nodiscard]] bool IsOffered() const noexcept;
    [[nodiscard]] const ServiceInstanceId& Id() const noexcept;
};
```

- **`FieldSkeleton<T>` 关键语义**：
  - `Update(const T& new_value)`：锁内更新当前值并递增版本号，**锁外**通过 Notifier 主题发布新值（避免持锁回调与 I/O 阻塞）；
  - `Get()`：线程安全返回当前权威值拷贝；
  - 当远端调用 `__set_<field>`：Skeleton 先过 `IServiceAccessController` → 反序列化请求值 → 锁外调用 `set_validator(requested)`（允许业务校验范围/状态机或改写归一化后的最终值）→ 若返回 `Ok(accepted_val)` 则更新缓存、广播 Notifier 并向调用方回传 `accepted_val`；若返回 `Err(e)` 则直接回传错误码且不修改缓存。

### 5.5 `ServiceProxy`、`EventSubscription` 与 `FieldProxy<T>`（`proxy.h`）

```cpp
using AvailabilityCallback = std::function<void(ServiceAvailability availability,
                                                const DiscoveredService& info)>;
using SubscriptionStateCallback = std::function<void(SubscriptionState state)>;

class ServiceProxy : private axon::core::NonCopyable {
public:
    ServiceProxy() noexcept = default;
    ServiceProxy(ServiceProxy&&) noexcept;
    ServiceProxy& operator=(ServiceProxy&&) noexcept;
    ~ServiceProxy() noexcept;

    /// @brief 注册服务上下线与重启监听（尽早注册，配合 Availability() 主动查询防漏首事件）
    void SetAvailabilityCallback(AvailabilityCallback cb) noexcept;
    [[nodiscard]] ServiceAvailability Availability() const noexcept;

    /// @brief 同步阻塞等待服务上线（严禁在 EventLoop 回调线程中调用，否则立即返回 kInvalidArgument）
    [[nodiscard]] axon::core::Result<void> WaitForAvailable(
        axon::osal::Milliseconds timeout) noexcept;

    /// @brief 强类型同步 Method 调用（按次可覆写超时，0 表示使用框架默认超时；回调线程内调用直接拒回防死锁）
    template <typename Req, typename Resp>
    [[nodiscard]] axon::core::Result<Resp> Call(
        std::string_view method_name,
        const Req& req,
        axon::osal::Milliseconds timeout = axon::osal::Milliseconds(0)) noexcept;

    /// @brief 强类型异步 Method 调用
    template <typename Req, typename Resp>
    [[nodiscard]] axon::core::Result<void> AsyncCall(
        std::string_view method_name,
        const Req& req,
        std::function<void(axon::core::Result<Resp>)> callback,
        axon::osal::Milliseconds timeout = axon::osal::Milliseconds(0)) noexcept;

    /// @brief Fire-and-Forget 单向 Method 调用（零挂起槽开销）
    template <typename Req>
    [[nodiscard]] axon::core::Result<void> CallOneWay(
        std::string_view method_name,
        const Req& req,
        const axon::comm::QosPolicy& qos = {}) noexcept;

    /// @brief 订阅强类型 Event（简洁值回调版本）
    template <typename T>
    [[nodiscard]] axon::core::Result<EventSubscription> SubscribeEvent(
        std::string_view event_name,
        std::function<void(const T&)> callback,
        const axon::comm::QosPolicy& qos = {},
        SubscriptionStateCallback state_cb = {}) noexcept;

    /// @brief 订阅强类型 Event（完整 Sample<T> + E2EStateMachine 版本，全传输生效）
    template <typename T>
    [[nodiscard]] axon::core::Result<EventSubscription> SubscribeEventSample(
        std::string_view event_name,
        std::function<void(const Sample<T>&)> callback,
        const axon::comm::QosPolicy& qos = {},
        E2ESmConfig sm_cfg = {},
        SubscriptionStateCallback state_cb = {}) noexcept;

    /// @brief 查询指定事件当前 E2E 状态机状态（旁路查询）
    [[nodiscard]] E2ESmState GetE2EState(std::string_view event_name) const noexcept;

    /// @brief 获取强类型 FieldProxy<T> 句柄（提供 Get / Set / Subscribe / SubscribeSample）
    template <typename T>
    [[nodiscard]] FieldProxy<T> Field(std::string_view field_name,
                                      const axon::comm::QosPolicy& notifier_qos = {}) noexcept;

    /// @brief 停机：停止服务发现监听、停止 RpcClient 并排空全部在途回调（幂等）
    void Stop() noexcept;
};
```

### 5.6 `ServiceFramework` 与 `Application`（`framework.h` & `application.h`）

```cpp
/**
 * @brief 同进程共享的 SOA 服务总装上下文（聚合 CommRuntime + ServiceDiscovery）。
 * @warning 允许在回调线程内调用 Stop() 触发非阻塞停机，但严禁在受管回调线程内直接析构本对象。
 */
class ServiceFramework : private axon::core::NonMovable {
public:
    ServiceFramework() noexcept;
    ~ServiceFramework() noexcept;

    [[nodiscard]] axon::core::Result<void> Start(const SoaConfig& config = {}) noexcept;
    void Stop() noexcept;
    [[nodiscard]] bool IsRunning() const noexcept;

    [[nodiscard]] axon::core::Result<ServiceSkeleton> CreateSkeleton(
        const ServiceInstanceId& id,
        std::shared_ptr<IServiceAccessController> access_controller = nullptr,
        const axon::comm::QosPolicy& rpc_qos = {}) noexcept;

    [[nodiscard]] axon::core::Result<ServiceProxy> CreateProxy(
        const ServiceInstanceId& id,
        const axon::comm::QosPolicy& rpc_qos = {}) noexcept;

    [[nodiscard]] ServiceDiscovery& Discovery() noexcept;
    [[nodiscard]] axon::comm::CommRuntime& Runtime() noexcept;
    [[nodiscard]] const AppIdentity& Identity() const noexcept;
};
```

**`Application` SWC 生命周期状态机**：

```mermaid
stateDiagram-v2
    [*] --> kCreated
    kCreated --> kInitializing: Start() / Run()
    kInitializing --> kRunning: ServiceFramework 启动 + 用户 OnInitialize() 成功 + 托管 Skeleton Offer
    kInitializing --> kStopped: 初始化失败自动回滚
    kRunning --> kStopping: RequestShutdown() / SIGINT / SIGTERM
    kStopping --> kStopped: OnShutdown() → StopOffer → 停 Skeleton → 停 Framework (SD → CommRuntime)
```

- `Application` 接受用户生命周期钩子（`OnInitialize(ServiceFramework&)`、`OnShutdown(ServiceFramework&)`）或派生覆写；
- `Run()` 安装 `axon::osal::InstallShutdownSignalHandler()` 后，使用条件变量等待 `RequestShutdown()` 或退出信号唤醒（**严禁高频率空转轮询**；收到 OS 信号可通过极低频检查或统一由 `EventLoop` / `ConditionVariable` 配合事件驱动收敛，Windows/POSIX 行为一致）。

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

### 6.2 五大并发防线

1. **严格锁外回调**：`ServiceDiscovery`、`ServiceSkeleton`、`ServiceProxy` 在触发任何用户回调（`AvailabilityCallback`、`SubscriptionStateCallback`、`E2EErrorCallback`、`set_validator`、`IServiceAccessController`）前，**必须先拷贝回调/目标对象到栈局部变量并释放内部锁**。
2. **闭嘴排空（`CallbackGate`）**：`ServiceDiscovery::StopFindService()`、`EventSubscription::Stop()`、`ServiceSkeleton::Stop()`、`ServiceProxy::Stop()` 均追踪 `inflight_callbacks` + `drain_cv`，并支持线程局部自身回调重入检测（扣除自身计数后等待其他线程并发回调归零），确保 `Stop()` 返回后零幽灵回调、零 UAF。
3. **回调线程同步阻塞拦截**：`ServiceProxy::Call()`、`ServiceProxy::WaitForAvailable()`、`FieldProxy::Get()` / `Set()` 在入口检测 `EventLoop::IsInLoopThread()`，若在事件循环线程调用直接返回 `MakeSoaError(StatusCode::kInvalidArgument)`，杜绝自死锁。
4. **反序确定性停机**：
   `StopOfferService`（广播下线）→ 停全部 `ServiceSkeleton`（先停 `RpcServer` 与 OneWay 订阅并排空 Handler）→ 停全部 `ServiceProxy`（先取消发现监听再停 `RpcClient` 与 Event 订阅）→ 停 `ServiceDiscovery`（先取消 `EventLoop` 定时器并排空在途发现回调，再退订 `sd/announce` & `sd/query`）→ 停 `CommRuntime`。
5. **所有权与析构契约**：所有句柄通过 `std::shared_ptr<Impl>` / `weak_ptr` 解耦，即使 `ServiceSkeleton` / `ServiceProxy` 存活期长于 `ServiceFramework`，调用方操作也仅安全返回 `kUnavailable`；`ServiceFramework` / `Application` 严禁在其受管回调线程内直接析构（Debug 下 `assert` 拦截）。

---

## 7. 环境变量与后续扩展演进

### 7.1 环境变量约定（统一 `AXON_*` 前缀）

| 环境变量 | 说明 | 默认值 |
| :--- | :--- | :--- |
| `AXON_APP_NAME` | 覆写默认应用逻辑名 | `axon_app` |
| `AXON_ECU_NAME` | 当前 ECU / 节点逻辑标识 | `local_ecu` |
| `AXON_SOA_OFFER_INTERVAL_MS` | 覆写默认 Offer 广播周期（毫秒） | `500` |
| `AXON_SOA_OFFER_TTL_MS` | 覆写默认服务租约 TTL（毫秒） | `2000` |

### 7.2 与 Phase 3 Step 2 / Phase 4 的无缝对接

- **IDL 代码生成器（`tools/`，Phase 3 Step 2）**：生成三件套 `*_types.h`（纯值 struct + `AXON_SERDE_FIELDS`）、`*_proxy.h`（薄包装 `axon::soa::ServiceProxy` 的强类型方法/事件/属性 API）、`*_skeleton.h`（纯虚业务接口 + 自动注册至 `ServiceSkeleton`），实现零样板代码开发。
- **平台鉴权服务（`axon::iam`，Phase 4）**：只需提供一个实现 `IServiceAccessController` 的类并注入 `ServiceFramework::CreateSkeleton()`，零改动即可升级为全车令牌鉴权。
- **SOME/IP / FDBus 后端接入（Phase 3 后期）**：当 `CommConfig` 切换为 `kSomeIp` / `kFdbus`（`kDirect` 模式）时，上层 `ServiceSkeleton` / `ServiceProxy` / `Field` 业务代码零改动。

---

## 8. 测试验证矩阵

| 层次 | 测试套件 | 必测核心场景 |
| :--- | :--- | :--- |
| **单元测试** | `tests/unit/soa/test_soa.cpp` | 1. `ServiceVersion` 兼容矩阵与 `ServiceInstanceId` 全序比较<br>2. `ServiceDiscovery` 先开后启、后开先启（`Find` 秒级发现）、`StopOffer` 下线、TTL 超时摘除与 `provider_epoch` 重启检测<br>3. `ServiceSkeleton` / `ServiceProxy` 同步 `Call`、异步 `AsyncCall`、超时、单向 `CallOneWay`<br>4. `Event` 值回调与 `Sample<T>` 回调、`E2EStateMachine` 完整转移（`kNoData→kInit→kValid→kInvalid→kValid`）与 `SubscriptionState` 状态机<br>5. `Field`（`Update` 广播 + `Get` 拉取初值 + `Set` 合法采纳 / 非法拒绝）<br>6. `IServiceAccessController` 闭环：认证方法放行、`kTokenExpired`/`kIllegalToken` 短路返回 `kUnauthorized`、`kNoPermission` 短路返回 `kPermissionDenied`（验证业务 Handler 0 执行）<br>7. 并发与边界：回调线程内同步 `Call`/`WaitForAvailable` 拒回防死锁、退订/停机闭嘴排空、`Application` 完整状态机与优雅退出、OOM / `noexcept` 与无空壳字段验证 |
| **跨进程集成测试** | `tests/integration/soa/test_soa_cross_process.cpp` | 双独立进程基于 `SHM` 传输完成跨进程 `ServiceDiscovery` 自动发现、强类型 Method RPC、OneWay、Event（含 E2E `Sample<T>`）、Field `Get`/`Set`/Notifier 闭环，以及子进程异常退出后的 TTL 过期自动下线检测 |
| **质量门禁** | `tools/build_win.ps1` + Red-Team 审计 | 0 洁净室违规、0 编译器告警、全量 CTest 100% 通过、独立 Red-Team 复审 0 P0 / 0 P1 |
