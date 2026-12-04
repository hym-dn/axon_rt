# AxonRT 架构设计总览

## 1. 设计目标

AxonRT 是一个面向量产级嵌入式/车载环境（Linux / QNX）的开源 C++17 **SOA 中间件平台**，遵循以下核心原则：

1. **洁净室开源实现（Clean-Room）**：仅吸收成熟的车载 SOA 架构范式与分层思想，所有接口、数据结构、协议实现、配置格式与代码均从零编写，不引入任何闭源 SDK 的头文件、宏、命名空间或专有品牌标识。
2. **开发面与运行面分离**：SDK 库（`modules/`）聚焦接口与运行期链接，平台守护进程与部署配置（`runtime/`）独立组织，支持按需裁剪。
3. **无异常（Exception-Free）核心路径**：关键路径统一使用 `axon::core::Result<T, ErrorCode>` 表达错误，满足车载功能安全与实时确定性要求。
4. **多传输解耦**：上层 SOA 框架与业务逻辑不绑定具体传输协议，通过 `axon::comm` 统一抽象无缝切换共享内存（零拷贝）、SOME/IP、DDS、ZMQ 或 TCP。

---

## 2. 分层模块与演进路线

| 阶段 | 分层 | 模块路径 | CMake Target | 命名空间 | 核心职责 |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Phase 1** | 基础层 | `modules/core/base` | `axon::base` | `axon::core` | `Result<T, E>`、`ErrorCode`、基础工具、版本信息 |
| **Phase 1** | 基础层 | `modules/core/osal` | `axon::osal` | `axon::osal` | 屏蔽 Linux / QNX 线程、同步原语、共享内存、Socket 差异 |
| **Phase 1** | 基础层 | `modules/core/io` | `axon::io` | `axon::io` | 事件循环（Reactor）、线程池、高精度定时器 |
| **Phase 2** | 序列化层 | `modules/serialization` | `axon::serde` | `axon::serde` | 编译期反射（Struct Metadata）与 SOME/IP / 二进制编解码 |
| **Phase 2** | 通信层 | `modules/comm` | `axon::comm` | `axon::comm` | SimpleAPI（Pub/Sub/RPC/Monitor）与可插拔 Transport 后端 |
| **Phase 3** | SOA 框架 | `modules/soa` | `axon::soa` | `axon::soa` | ServiceManager、Proxy / Skeleton 基类、应用生命周期管理 |
| **Phase 4** | 平台服务 | `modules/platform/log` | `axon::log` | `axon::log` | 结构化日志与 DLT 适配 |
| **Phase 4** | 平台服务 | `modules/platform/datacollect` | `axon::datacollect` | `axon::dc` | 时序数据环形缓存、压缩与落盘 |
| **Phase 4** | 平台服务 | `modules/platform/iam` | `axon::iam` | `axon::iam` | 服务调用身份令牌与策略鉴权 |
| **Phase 4** | 平台服务 | `modules/platform/tsync` | `axon::tsync` | `axon::tsync` | gPTP / 时钟同步客户端与守护服务 |
| **Phase 4** | 平台服务 | `modules/platform/vm` | `axon::vm` | `axon::vm` | 部件版本注册、查询与升级协同 |
| **Phase 5** | 硬件抽象 | `modules/hal` | `axon::hal` | `axon::hal` | A/B 槽升级、存储、网络路由/防火墙、外设抽象 |

---

## 3. 层间依赖规则（单向无环）

```text
Application / SWC
       ↓
   axon_soa  ──→  axon_platform (log / iam / datacollect / tsync / vm)
       ↓                  ↓
   axon_comm ─────────────┘
       ↓
   axon_serde
       ↓
   axon_io  ──→  axon_osal  ──→  axon_base
```

- **禁止反向依赖**：底层模块绝不允许引用上层模块头文件。
- **跨平台隔离**：任何 `#ifdef __QNX__` 或 POSIX 特有系统调用必须收敛在 `axon_osal` 或 `axon_hal` 中，禁止散落到 `axon_comm`、`axon_soa` 等上层模块。
