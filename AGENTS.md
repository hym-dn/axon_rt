# AxonRT — AI Agent 项目协作规范

本文件定义 `axon_rt` 项目的全局协作规范，所有参与开发的 Agent 必须遵守。

## 1. 洁净室开源红线（Clean-Room Guardrails）

- **严禁拷贝闭源实现**：参考外部文档或设计时，只吸收架构分层、交互模式与工程需求，所有代码与头文件必须从零原创实现。
- **严禁引入原厂标识**：代码、注释、文件名、CMake Target、环境变量、日志标签中**禁止**出现原厂或闭源平台前缀（如 `zkos`、`zeekr`、`zkac`、`zmessage`、`zmsg`、`zkrt`、`ara::` 等）。
- **统一使用 AxonRT 命名**：
  - 命名空间：`axon::core`、`axon::osal`、`axon::io`、`axon::serde`、`axon::comm`、`axon::soa`、`axon::log`、`axon::iam`、`axon::dc`、`axon::hal`
  - 头文件：`include/axon/<module>/<file>.hpp`
  - 环境变量：`AXON_*`
  - CMake Target：`axon::<module>`（真实库名 `axon_<module>`）

## 2. 编码规范与 AUTOSAR AP 对齐（单一事实来源）

完整细则统一维护于 [`docs/coding-standard.md`](docs/coding-standard.md)，所有涉及 `modules/` 与 `runtime/` 的设计与编码工作必须严格遵守。核心常驻红线摘要如下：

- **AUTOSAR AP 范式对齐但命名解耦**：架构对齐 Proxy/Skeleton、Execution Manifest、DLT/IAM/gPTP，内核统一使用 C++17 `axon::*` 命名空间。
- **无异常核心路径**：公开 API 禁止抛异常，统一返回 `[[nodiscard]] axon::core::Result<T, ErrorCode>`，三方异常必须在适配器边界捕获并转换。
- **内存与并发确定性**：禁止裸 `new`/`delete`/`malloc`/`free` 与 `std::thread::detach()`；热路径禁止隐式堆分配，析构前必须显式 `Stop()` 并 `join()`。
- **类型与安全门禁**：协议字段使用定宽整数，禁止 C 风格强转与不安全 C 字符串函数；以 `.clang-format` / `.clang-tidy` 及高严格告警为准。
- **中文 Doxygen 注释**：所有公开头文件（`include/axon/**`）必须具备规范的中文 Doxygen 注释（`@file`/`@brief`/`@param`/`@return`/`@note`）。

## 3. 构建与依赖管理

- 每个模块必须具备独立的 `CMakeLists.txt` 与单元测试，禁止破坏单向分层依赖（参见 `docs/architecture.md`）。
- 依赖管理与构建统一使用 **Conan 2 + CMake**（`conanfile.py` + `CMakeToolchain` + `CMakeDeps`），新增第三方依赖必须通过 `conanfile.py` 的 `options` 与 `requirements()` 接入，禁止手动把三方源码或二进制拷入仓库。
- Git Commit 提交信息统一使用**中文**（Conventional Commits 前缀 + 中文说明，如 `feat: 新增 axon_osal 共享内存封装`、`chore: 更新构建配置`）。

## 4. 项目专属 Agent Skills

本项目的可复用工作流位于 `.agents/skills/`，严格遵循 Anthropic *Introduction to Agent Skills* 渐进披露规范：

- `navigating-axon-architecture`：目录结构说明、分层架构解读、模块归属判定与架构文档同步
- `designing-cleanroom-architecture`：基于参考架构做洁净室需求提炼与模块详细设计
- `scaffolding-axon-module`：创建新的 AxonRT 模块与标准目录/CMake 骨架
- `authoring-idl-and-codegen`：定义 SOA 服务接口（IDL）、驱动代码生成与版本兼容性检查
- `implementing-axon-module`：按车载规范实现各分层模块（`core`/`serde`/`comm`/`soa`/`platform`/`hal`）的 C++17/C 代码与单元测试
- `reviewing-automotive-code`：量产级车载代码评审（MISRA、并发锁序、热路径内存、ABI 与洁净室审计）
- `verifying-axon-quality`：执行洁净室合规扫描、静态分析、Conan + CMake 构建与单元测试验证
- `benchmarking-and-stress-testing`：性能基准（P99/P999 延迟、零拷贝吞吐）、Sanitizer 与长稳压测
- `cross-compiling-target-sdk`：ARM64 Linux / QNX / Android NDK 交叉编译与 SDK/Runtime 打包
