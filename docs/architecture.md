# AxonRT 架构设计总览

## 1. 设计目标

AxonRT 是一个面向量产级嵌入式/车载环境（Linux / QNX）的开源 C++17 **SOA 中间件平台**，遵循以下核心原则：

1. **洁净室开源实现（Clean-Room）**：仅吸收成熟的车载 SOA 架构范式与分层思想，所有接口、数据结构、协议实现、配置格式与代码均从零编写，不引入任何闭源 SDK 的头文件、宏、命名空间或专有品牌标识。
2. **开发面与运行面分离**：SDK 库（`modules/`）聚焦接口与运行期链接，平台守护进程与部署配置（`runtime/`）独立组织，支持按需裁剪。
3. **无异常（Exception-Free）核心路径**：关键路径统一使用 `axon::core::Result<T, ErrorCode>` 表达错误，满足车载功能安全与实时确定性要求。
4. **多传输解耦**：上层 SOA 框架与业务逻辑不绑定具体传输协议，通过 `axon::comm` 统一抽象无缝切换进程内（`InProc`）、`FastDDS`（全平台默认跨进程/跨主机）、`Iceoryx`（Linux/QNX 同机 FFI 真零拷贝）、`SOME/IP`（`vsomeip3`）、`FDBus` 或选配 `ZeroMQ` / `TCP`。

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
    ↓      ↓
axon_serde axon_io ──→ axon_osal ──→ axon_base
    └───────────────────────────────────↗
                 axon_hal ──→ axon_osal ──→ axon_base
```

- **禁止反向依赖**：底层模块绝不允许引用上层模块头文件。
- **跨平台隔离**：任何 `#ifdef __QNX__` 或 POSIX / Win32 特有系统调用必须收敛在 `axon_osal` 或 `axon_hal` 中，禁止散落到 `axon_comm`、`axon_soa` 等上层模块。

### 单向依赖矩阵

| 模块 | 允许依赖 | 严禁依赖 |
| :--- | :--- | :--- |
| `axon::base` | 仅 C++17 标准库 | 其他任何 `axon::*` 或三方库 |
| `axon::osal` | `axon::base`、OS 原生接口（POSIX/QNX/Win32） | `io` 及以上各层 |
| `axon::io` | `axon::base`、`axon::osal` | `serde`、`comm`、`soa` |
| `axon::serde` | `axon::base` | `io`、`comm`、`soa`、`platform` |
| `axon::comm` | `axon::base`、`axon::osal`、`axon::io`、`axon::serde` | `soa` |
| `axon::soa` | `axon::comm`、`axon::serde`、`axon::io`、`axon::platform`（可选接口） | 直接引用具体传输后端头文件 |
| `axon::platform/*` | `axon::base`、`axon::osal`、`axon::io`、`axon::comm` | `soa` 业务应用层 |
| `axon::hal` | `axon::base`、`axon::osal` | `comm`、`soa` |

---

## 4. 顶层目录职责边界

| 目录 / 文件 | 类别 | 核心职责 | 放置原则 |
| :--- | :--- | :--- | :--- |
| `modules/` | 开发面（SDK） | 全部一方 C++ 核心库源码与对外头文件 | 按分层组织，每个模块独立 `CMakeLists.txt`，对外暴露 `axon::<name>` |
| `runtime/` | 运行面（Target） | 目标板运行的系统守护进程源码与部署配置模板 | 存放 `iox-roudi` 共享内存配置（`roudi_config.toml`）、路由进程、日志引擎、IAM 服务、时钟同步等守护程序及配置 |
| `cmake/` | 构建基础设施 | 公共 CMake 宏、工具链配置与打包辅助脚本 | 统一由 `AxonModule.cmake` 管控编译选项与导出规范 |
| `conanfile.py` | 依赖与打包 | Conan 2 配方、第三方依赖开关、跨平台 Profile 适配 | 所有三方开源库必须在此声明并按批次/平台按需启用（先专注启用 `Iceoryx` 完成同机零拷贝闭环，再依次启用 `FastDDS` 及选配 `SOME/IP`/`ZeroMQ`），禁止手动拷贝三方源码入库 |
| `tools/` | 开发工具链 | IDL 代码生成器、协议调试与开发脚本 | 独立于目标板运行时，仅用于主机开发与 CI |
| `docs/` | 设计与规范文档 | 架构总览（`architecture.md`）、演进路线（`roadmap.md`）、编码规范（`coding-standard.md`）、技能架构（`agent-skills.md`）与模块设计（`docs/modules/`） | 全仓唯一事实来源，与代码同步演进 |
| `tests/` | 质量验证 | 按 `unit/<layer>/<module>/`（与 `modules/` 镜像）、`integration/`（跨进程/SOA 集成）、`benchmarks/`（延迟/吞吐基准）分层组织 | 允许在断言边界适度放宽核心库无异常约束 |
| `examples/` | 使用示例 | 端到端 Pub/Sub、RPC、SOA 服务调用示例 | 面向外部开源用户，保持最小依赖与可运行 |
| `.agents/skills/` | AI 协作技能 | 遵循 Agent Skills 规范的项目专属工作流与脚本 | 渐进披露，主 `SKILL.md` 精简，按需加载资源 |
| `AGENTS.md` | AI 全局宪章 | 洁净室红线、核心编码红线摘要、构建与提交约定 | 仅保留高频常驻规则，细则指向 `docs/` |
