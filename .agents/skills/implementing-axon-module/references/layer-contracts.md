# AxonRT 各层 C++ 接口契约与约定

## 1. 错误处理契约（`axon::core`）

- 所有可能失败的公开 API 统一标记 `noexcept` 并返回 `[[nodiscard]] axon::core::Result<T, axon::core::ErrorCode>`（无返回值时用 `Result<void>`）。
- 内部 `catch (const std::bad_alloc&)` 统一映射为所属错误域的 `StatusCode::kInternalError`（禁止映射为 `kBufferTooSmall`），并在公开 API 的 `@return` 中同步说明。
- 调用返回 `Result` / `ErrorCode` 的函数必须显式检查，**严禁使用 `static_cast<void>(...)` 或 `(void)...` 丢弃返回值**；已由前置边界保证必成功的内部调用统一经 `AXON_ASSERT(res.HasValue())` 或 `*Checked` 辅助函数校验。
- 各分层使用独立的错误域 `ErrorDomain`：
  - `ErrorDomain::kCore`：基础容器、断言与通用工具错误。
  - `ErrorDomain::kOsal`：线程、同步原语、共享内存、事件通知、文件句柄与进程信号错误。
  - `ErrorDomain::kIo`：事件循环、定时器与线程池调度错误。
  - `ErrorDomain::kSerde`：序列化 / 反序列化与缓冲区越界错误。
  - `ErrorDomain::kComm`：传输层连接、路由、发送、E2E 帧校验与 RPC 超时错误。
  - `ErrorDomain::kSoa`：服务发现、Proxy/Skeleton 生命周期、鉴权短路与服务调用错误。
  - `ErrorDomain::kPlatform`：日志、IAM 鉴权、数据采集与时钟同步错误。
  - `ErrorDomain::kHal`：存储、OTA 槽位、外设与网络策略错误。

## 2. 基础层契约（`axon::osal` / `axon::io`）

- **`axon::osal`**：统一封装跨 OS 差异（`posix/` 覆盖 Linux & QNX，`win32/` 支撑主机开发单测）；所有系统句柄使用独占 RAII 封装，超时接口统一使用单调时钟相对超时，跨进程/退出等待必须事件驱动（0% 空闲 CPU，严禁 `SleepFor` 轮询）。
- **`axon::io`**：`EventLoop` 定时器句柄携带代际计数防 ABA 误删，支持 `<= 16B` 平凡可拷贝 SBO 任务零堆投递；`ThreadPool` 与 `EventLoop` 保证 `Stop()` 后排空并 `join()` 工作线程。

## 3. 序列化契约（`axon::serde`）

- 基于编译期反射（`AXON_SERDE_FIELDS`）纯值 DTO 编解码，不强制继承多态虚基类：
  - `SerializeTo(const T& obj, ByteSpan out_buf, CodecConfig) -> Result<std::size_t>`
  - `DeserializeFrom(ConstByteSpan in_buf, T& out_obj, CodecConfig) -> Result<void>`
- 同时支持 **`CompactBinary`**（同机 IPC 小端定宽）与 **`SomeIp` / `SomeIpTlv`** 线格式。

## 4. 统一通信契约（`axon::comm`）

- **上层统一接口（`CommRuntime`）**：
  - `Publisher` / `Subscriber` 及强类型 `TypedPublisher<T>` / `TypedSubscriber<T>`（支持 `Loan`/`Commit` 两阶段零拷贝发送）。
  - `RpcClient` / `RpcServer`（`RpcContext::PeerClientId()` 透出调用方唯一标识）。
  - `CommRuntime::EventLoop()` 供上层控制面复用定时器（零额外后台线程）；`CommRuntime::IsOnManagedThread()` 供阻塞接口统一防自死锁检测。
- **底层传输插件（`ITransport`）**：
  - 各类后端（`InProcTransport`、`ShmTransport` 等）通过统一抽象接入；上层 SOA 代码**只能**依赖 `axon::comm` 公开接口，严禁直接包含任何具体传输后端头文件。

## 5. SOA 服务框架契约（`axon::soa`）

- **按批零死符号原则**：分批交付时，仅合入当批 `src/` 已有真实生产消费路径的公开头文件与类型（Batch 1+2 为 `types.h` 核心发现/E2E 子集 + `service_discovery.h`；Batch 3/4 随 `Skeleton`/`Proxy`/`Framework`/`Application` 实现一并合入）。
- **去中心化服务发现（`ServiceDiscovery`）**：
  - `OfferService()` / `StopOfferService()` / `ResetOfferInterval()`：预编码心跳缓冲原地回写 `offer_seq`。
  - `StartFindService()` / `StopFindService()`：采用**非拥有回调描述符 `FindServiceCallback{fn, user_data}`** + **只读零拷贝视图 `DiscoveredServiceView`**（预分配 `ListenerSlot` 平凡可拷贝，注册与回调分派全尺寸零堆分配）；持有型 `DiscoveredService` 仅用于非热路径 `QueryAvailableServices()`。
- **服务提供方与消费方（Batch 3/4 `ServiceSkeleton` / `ServiceProxy` / `ServiceFramework` / `Application`）**：
  - 方法调用支持 `Call`（同步）、`AsyncCall`（异步回调）、`CallOneWay`（单向）；属性支持带版本号 `FieldValue<T>`；事件支持 `E2EStateMachine` 与 `Sample<T>`。
  - 访问控制插件接口 `IServiceAccessController`（配合只读平凡视图 `CallContext` / `AccessRequest`）仅在 `ServiceSkeleton` 入站 RPC 方法派发前执行零堆鉴权短路。
