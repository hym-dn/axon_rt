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

## 2. AUTOSAR AP 架构对齐原则

- **架构范式强对齐**：SOA（Proxy / Skeleton、Method / Event / Field、Service Discovery）、无异常核心返回类型（`Result<T, E>` / `ErrorDomain`）、应用生命周期管理（Execution Manifest）、DLT 日志、IAM 鉴权、gPTP 时钟同步均对标 AUTOSAR Adaptive Platform 的工程范式。
- **内核命名空间解耦**：核心库统一使用现代 C++17 的 `axon::*` 命名空间，不直接硬绑定 `ara::*`；如需兼容 AP 生态，通过独立的可选适配模块（如 `axon_ap_compat`）在上层桥接。

## 3. 车载 C++/C 编程规范（分级执行）

核心运行库（`modules/`、`runtime/`）严格遵循 **MISRA C++:2023 / AUTOSAR C++14 / MISRA C:2012 核心安全子集**；单元测试、示例与第三方适配器（`tests/`、`examples/`、`tools/`）允许在边界处适当放宽：

1. **无异常与无 RTTI 友好**：公开 API 禁止抛异常，可失败接口统一返回 `[[nodiscard]] axon::core::Result<T, ErrorCode>`，严禁忽略返回值；适配器边界捕获三方异常并映射为 `ErrorCode`。
2. **内存与资源确定性**：禁止裸 `new`/`delete` 与 `malloc`/`free`；通信收发、序列化等热路径禁止隐式动态内存分配，优先使用栈缓冲、固定容量容器或预分配内存池。
3. **定宽类型与类型安全**：协议字段与跨边界数据结构必须使用定宽整数（`std::uint8_t`、`std::uint32_t`、`std::int64_t` 等）；禁止 C 风格强转与有符号/无符号隐式混算。
4. **初始化与边界安全**：变量与类成员声明时必须初始化；缓冲区访问显式校验长度；`switch` 必须提供 `default` 分支。
5. **并发与生命周期安全**：线程、锁、FD 统一 RAII 管理；析构前显式 `Stop()` 排空并 `join`，禁止 `detach()` 孤儿线程。
6. **C 语言边界安全（`axon_osal` / `axon_hal`）**：检查所有系统调用返回值；禁用 `strcpy`/`sprintf`/`strcat`，改用带长度上限的 `snprintf`/`memcpy`；严禁未判空解引用。
7. **宏与头文件纪律**：禁止用宏定义常量或函数（改用 `constexpr` / `inline`）；头文件使用 `#pragma once` 且自包含，禁止在头文件中 `using namespace`。
8. **自动化静态门禁**：代码风格以 `.clang-format` 为准，静态检查以 `.clang-tidy` 与编译器高严格告警为准。
9. **Doxygen 中文注释规范**：公开头文件（`include/axon/**`）的文件头、类/结构体、枚举、常量与公开接口必须使用**中文 Doxygen 格式**注释（`/** ... */` 或 `///`，规范使用 `@file`、`@brief`、`@tparam`、`@param`、`@return`、`@note`/`@warning` 说明职责、错误码语义、所有权与线程安全性）；实现文件在复杂算法、并发锁序与边界处理处补充中文注释。

## 4. 构建与依赖管理

- 每个模块必须具备独立的 `CMakeLists.txt` 与单元测试，禁止破坏单向分层依赖（参见 `docs/architecture.md`）。
- 依赖管理与构建统一使用 **Conan 2 + CMake**（`conanfile.py` + `CMakeToolchain` + `CMakeDeps`），新增第三方依赖必须通过 `conanfile.py` 的 `options` 与 `requirements()` 接入，禁止手动把三方源码或二进制拷入仓库。
- Git Commit 提交信息统一使用**中文**（Conventional Commits 前缀 + 中文说明，如 `feat: 新增 axon_osal 共享内存封装`、`chore: 更新构建配置`）。

## 5. 项目专属 Agent Skills

本项目的可复用工作流位于 `.agents/skills/`，严格遵循 Anthropic *Introduction to Agent Skills* 渐进披露规范：

- `navigating-axon-architecture`：目录结构说明、分层架构解读、模块归属判定与架构文档同步
- `designing-cleanroom-architecture`：基于参考架构做洁净室需求提炼与模块详细设计
- `scaffolding-axon-module`：创建新的 AxonRT 模块与标准目录/CMake 骨架
- `authoring-idl-and-codegen`：定义 SOA 服务接口（IDL）、驱动代码生成与版本兼容性检查
- `implementing-soa-component`：按车载规范实现序列化、多传输后端、SOA Proxy/Skeleton 与平台服务
- `reviewing-automotive-code`：量产级车载代码评审（MISRA、并发锁序、热路径内存、ABI 与洁净室审计）
- `verifying-axon-quality`：执行洁净室合规扫描、静态分析、Conan + CMake 构建与单元测试验证
- `benchmarking-and-stress-testing`：性能基准（P99/P999 延迟、零拷贝吞吐）、Sanitizer 与长稳压测
- `cross-compiling-target-sdk`：ARM64 Linux / QNX / Android NDK 交叉编译与 SDK/Runtime 打包
