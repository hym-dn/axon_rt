# AxonRT 完整目录结构与职责手册

本手册定义 `axon_rt` 仓库每个顶层目录与子目录的准确用途、归属边界及维护约定。

## 1. 顶层目录职责表

| 目录 / 文件 | 类别 | 核心职责 | 放置原则 |
| :--- | :--- | :--- | :--- |
| `modules/` | 开发面（SDK） | 全部一方 C++ 核心库源码与对外头文件 | 按分层组织，每个模块独立 `CMakeLists.txt`，对外暴露 `axon::<name>` |
| `runtime/` | 运行面（Target） | 目标板运行的系统守护进程源码与部署配置模板 | 存放路由进程、日志引擎、IAM 服务、时钟同步等守护程序及 JSON/YAML 配置 |
| `cmake/` | 构建基础设施 | 公共 CMake 宏、工具链配置与打包辅助脚本 | 统一由 `AxonModule.cmake` 管控编译选项与导出规范 |
| `conanfile.py` | 依赖与打包 | Conan 2 配方、第三方依赖开关、跨平台 Profile 适配 | 所有三方开源库必须在此声明，禁止手动拷贝三方源码入库 |
| `tools/` | 开发工具链 | IDL 代码生成器（Proxy/Skeleton 生成）、协议调试与脚本工具 | 独立于目标板运行时，仅用于主机开发与 CI |
| `docs/` | 设计文档 | 顶层架构文档（`architecture.md`）、模块详细设计（`docs/modules/`）、RFC | 与代码同步演进，保持洁净室原创 |
| `tests/` | 质量验证 | 单元测试、集成测试、并发压测与基准测试 | 允许适度放宽车载无异常限制以方便断言 |
| `examples/` | 使用示例 | 端到端 Pub/Sub、RPC、SOA 服务调用示例 | 面向外部开源用户，保持最小依赖与可运行 |
| `.agents/skills/` | AI 协作技能 | 遵循 Agent Skills 规范的项目专属工作流与参考手册 | 渐进披露，主 `SKILL.md` 精简，长文档放 `references/` |
| `AGENTS.md` | AI 全局规则 | 洁净室红线、AUTOSAR AP 对齐原则、车载 C++/C 规范 | 仅保留高频必守规则，避免上下文膨胀 |

## 2. `modules/` 分层目录详解

```text
modules/
├── core/                    # Phase 1：基础底座（零上层依赖）
│   ├── base/                # axon::base  — Result<T, E>、ErrorCode、版本、基础工具
│   ├── osal/                # axon::osal  — Linux / QNX 线程、锁、共享内存、Socket 抽象
│   └── io/                  # axon::io    — Reactor 事件循环、线程池、高精度定时器
├── serialization/           # Phase 2：axon::serde — 编译期反射与 SOME/IP / 二进制编解码
├── comm/                    # Phase 2：axon::comm  — 统一通信抽象 + SHM/SOMEIP/DDS/ZMQ/TCP 插件
├── soa/                     # Phase 3：axon::soa   — ServiceManager、Proxy/Skeleton、生命周期管理
├── platform/                # Phase 4：平台公共服务客户端与核心库
│   ├── log/                 # axon::log         — 结构化日志与 DLT 适配
│   ├── datacollect/         # axon::datacollect — 时序数据环形缓存、压缩与落盘
│   ├── iam/                 # axon::iam         — 身份令牌与调用权限校验
│   ├── tsync/               # axon::tsync       — gPTP / 全局时钟同步客户端
│   └── vm/                  # axon::vm          — 软件版本注册与查询
└── hal/                     # Phase 5：axon::hal — OTA A/B 槽、存储、网络路由/防火墙、外设抽象
```

## 3. 单向依赖矩阵

| 模块 | 允许依赖 | 严禁依赖 |
| :--- | :--- | :--- |
| `axon::base` | 仅 C++17 标准库 | 其他任何 `axon::*` 或三方库 |
| `axon::osal` | `axon::base`、OS 原生接口（POSIX/QNX） | `io` 及以上各层 |
| `axon::io` | `axon::base`、`axon::osal` | `serde`、`comm`、`soa` |
| `axon::serde` | `axon::base` | `comm`、`soa`、`platform` |
| `axon::comm` | `axon::base`、`axon::osal`、`axon::io`、`axon::serde` | `soa` |
| `axon::soa` | `axon::comm`、`axon::serde`、`axon::io`、`axon::platform`（可选接口） | 直接引用具体传输后端头文件 |
| `axon::platform/*` | `axon::base`、`axon::osal`、`axon::io`、`axon::comm` | `soa` 业务应用层 |
| `axon::hal` | `axon::base`、`axon::osal` | `comm`、`soa` |
