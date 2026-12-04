# AxonRT 各层 C++ 接口契约与约定

## 1. 错误处理契约（`axon::core`）

- 所有可能失败的公开 API 统一返回 `axon::core::Result<T, axon::core::ErrorCode>`（无返回值时用 `Result<void>`）。
- 各分层使用独立的错误域 `ErrorDomain`：
  - `ErrorDomain::kCore`：基础容器、断言与通用工具错误。
  - `ErrorDomain::kOsal`：线程、同步原语、共享内存、文件句柄与 Socket 系统调用错误。
  - `ErrorDomain::kIo`：事件循环、定时器与线程池调度错误。
  - `ErrorDomain::kSerde`：序列化 / 反序列化与缓冲区越界错误。
  - `ErrorDomain::kComm`：传输层连接、路由、发送与超时错误。
  - `ErrorDomain::kSoa`：服务发现、Proxy/Skeleton 生命周期与 RPC 调用错误。
  - `ErrorDomain::kPlatform`：日志、IAM 鉴权、数据采集与时钟同步错误。
  - `ErrorDomain::kHal`：存储、OTA 槽位、外设与网络策略错误。

## 2. 基础层契约（`axon::osal` / `axon::io`）

- **`axon::osal`**：统一封装跨 OS 差异（`posix/` 覆盖 Linux & QNX，`win32/` 支撑主机开发单测）；所有系统句柄使用独占 RAII 封装，超时接口统一使用单调时钟相对超时。
- **`axon::io`**：`EventLoop / Reactor` 回调句柄须携带代际计数防误删，支持跨线程安全唤醒；`ThreadPool` 与定时器须保证 `Stop()` 后排空并 `join()` 所有工作线程。

## 3. 序列化契约（`axon::serde`）

- 线格式编解码器遵循无状态或可复用编解码概念：
  - `Encode(const T& obj, ByteSpan out_buf) -> Result<std::size_t>`
  - `Decode(ConstByteSpan in_buf, T& out_obj) -> Result<std::size_t>`
- 同时支持 **二进制 / SOME/IP 线格式** 以及面向共享内存传输的 **零拷贝 POD / 定长布局** 快速路径。

## 4. 统一通信契约（`axon::comm`）

- **上层统一接口（`SimpleAPI`）**：
  - `Publisher<T>` / `Subscriber<T>`：面向主题的发布/订阅模型。
  - `RpcClient` / `RpcServer`：面向请求/响应的远程过程调用模型。
  - `ServiceMonitor`：端到端在线状态与可用性回调。
- **底层传输插件（`ITransport`）**：
  - 各类后端（`ShmTransport`、`SomeIpTransport`、`DdsTransport`、`ZmqTransport`、`TcpTransport`）通过 `TransportFactory` 注册接入。
  - 上层 SOA 代码**只能**依赖 `axon::comm` 抽象，严禁直接包含任何传输后端头文件。

## 5. SOA 服务框架契约（`axon::soa`）

- **服务提供方（`Skeleton`）**：
  - `OfferService()`：注册服务端点并开始接收请求。
  - `StopOfferService()`：排空在途请求并安全注销服务。
- **服务消费方（`Proxy`）**：
  - `FindService()`：同时支持带超时的同步等待与异步可用性回调。
  - 方法调用同时支持同步（`Call(...) -> Result<Resp>`）与异步（`CallAsync(...) -> Future<Result<Resp>>`）。
- **鉴权拦截钩子（IAM Hook）**：
  - 提供可选的 `IAuthInterceptor` 接口，在 `Skeleton` 分发业务回调前执行身份令牌与权限校验。
