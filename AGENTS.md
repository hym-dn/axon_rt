# AxonRT — AI Agent 项目协作规范

本文件定义 `axon_rt` 项目的全局协作规范，所有参与开发的 Agent 必须遵守。

## 1. 洁净室开源红线（Clean-Room Guardrails）

- **严禁拷贝闭源实现**：参考外部文档或设计时，只吸收架构分层、交互模式与工程需求，所有代码与头文件必须从零原创实现。
- **严禁引入原厂标识**：代码、注释、文件名、CMake Target、环境变量、日志标签中**禁止**出现原厂或闭源平台前缀（如 `zkos`、`zeekr`、`zkac`、`zmessage`、`zmsg`、`zkrt`、`ara::` 等）。
- **统一使用 AxonRT 命名**：
  - 命名空间：`axon::core`、`axon::osal`、`axon::io`、`axon::serde`、`axon::comm`、`axon::soa`、`axon::log`、`axon::iam`、`axon::dc`、`axon::hal`
  - 头文件：`include/axon/<module>/<file>.h`
  - 环境变量：`AXON_*`
  - CMake Target：`axon::<module>`（真实库名 `axon_<module>`）

## 2. 编码规范与 AUTOSAR AP 对齐（单一事实来源）

完整细则统一维护于 [`docs/coding-standard.md`](docs/coding-standard.md)，所有涉及 `modules/` 与 `runtime/` 的设计与编码工作必须严格遵守。核心常驻红线摘要如下：

- **AUTOSAR AP 范式对齐但命名解耦**：架构对齐 Proxy/Skeleton、Execution Manifest、DLT/IAM/gPTP，内核统一使用 C++17 `axon::*` 命名空间。
- **无异常核心路径**：公开 API 禁止抛异常，统一返回 `[[nodiscard]] axon::core::Result<T, ErrorCode>`，三方异常必须在适配器边界捕获并转换。
- **内存与并发确定性**：禁止裸 `new`/`delete`/`malloc`/`free` 与 `std::thread::detach()`；热路径禁止隐式堆分配，析构前必须显式 `Stop()` 并 `join()`。
- **类型与安全门禁**：协议字段使用定宽整数，禁止 C 风格强转与不安全 C 字符串函数；以 `.clang-format` / `.clang-tidy` 及高严格告警为准。
- **中文 Doxygen 注释**：`modules/` 与 `runtime/` 下所有公开头文件（`include/axon/**`）与实现源码（`src/**`）均必须具备规范的中文 Doxygen 注释（`@file`/`@brief`/`@tparam`/`@param`/`@return`/`@note`；已在公开头文件文档化的类外定义不在 `.cpp` 重复 `@param`/`@return`）。

## 2.5 量产级交付硬红线（严禁过渡凑合方案）

本项目以**车规量产**为直接目标，所有模块设计与编码必须遵守以下硬约束：

- **禁止以“MVP / 首期先凑合 / 后续再补”为由省略底层原语**：若实现上层能力时发现 `axon::base` 或 `axon::osal` 缺少所需基础原语（如跨进程唤醒、原子对齐等），必须**先下沉补齐底层原语**，严禁在上层写临时 workaround。
- **禁止空闲轮询**：任何等待或收包线程严禁使用定时 `SleepFor` 空转轮询，必须基于内核阻塞/事件驱动或“短自旋 + 有等待者才内核唤醒”机制，确保空闲态 CPU 占用为 0%。
- **热路径真零拷贝与全尺寸零堆（类型级 + 单测双门禁）**：宣称零拷贝的传输路径必须做到端到端零拷贝（禁止读端多余 `memcpy`）；热路径（含编解码、收发、控制面周期心跳/巡检、表续租、路由与回调分发）必须全尺寸走预分配对象池/栈缓冲/定长槽，**热路径与协议结构体严禁含 `std::string`/`std::vector` 等拥有型动态成员**，并须以 `static_assert(std::is_trivially_copyable_v<T>)` 与单测 `operator new` 计数守卫（`> 32B` 字符串绕过 SSO）双重验证，严禁“小包走池、大包退化 `std::vector`”或寄望 SSO 的偷懒方案。
- **禁止空壳配置与死字段**：新增的枚举、配置项、状态值必须在代码中具备真实消费路径与对应单元测试。
- **先独立自审再交付**：每次提交前必须拉起**独立只读子 Agent（干净上下文）**完成量产级 Red-Team 自审（类型成员堆分配表、并发数据竞争、停机反序排空、跨进程崩溃容错），清零全部 P0/P1 隐患。

## 3. 构建与依赖管理

- 每个模块必须具备独立的 `CMakeLists.txt` 与单元测试，禁止破坏单向分层依赖（参见 `docs/architecture.md`）。
- 依赖管理与构建统一使用 **Conan 2 + CMake**（`conanfile.py` + `CMakeToolchain` + `CMakeDeps`），新增第三方依赖必须通过 `conanfile.py` 的 `options` 与 `requirements()` 接入，禁止手动把三方源码或二进制拷入仓库。
- Git Commit 提交信息统一使用**中文**（Conventional Commits 前缀 + 中文说明，如 `feat: 新增 axon_osal 共享内存封装`、`chore: 更新构建配置`）。

## 4. 项目专属 Agent Skills

本项目的可复用工作流位于 `.agents/skills/`，严格遵循 Anthropic *Introduction to Agent Skills* 渐进披露规范：

- `navigating-axon-architecture`：目录结构说明、分层架构解读、模块归属判定与架构文档同步
- `designing-cleanroom-architecture`：基于双参考基线做洁净室需求提炼、能力对照矩阵与模块详细设计
- `auditing-sdk-parity-and-resilience`：双参考基线功能完整性（禁止静默删减）与生产级系统韧性（容量配置化、背压流控、细分监控水位、调度公平、降级闭环）专项审计
- `scaffolding-axon-module`：创建新的 AxonRT 模块与标准目录/CMake 骨架
- `authoring-idl-and-codegen`：定义 SOA 服务接口（IDL）、驱动代码生成与版本兼容性检查
- `implementing-axon-module`：按车载规范实现各分层模块（`core`/`serde`/`comm`/`soa`/`platform`/`hal`）的 C++17/C 代码与单元测试
- `reviewing-automotive-code`：量产级车载代码评审（MISRA、并发锁序、热路径内存、ABI 与洁净室审计）
- `verifying-axon-quality`：执行洁净室合规扫描、静态分析、Conan + CMake 构建与单元测试验证
- `benchmarking-and-stress-testing`：性能基准（P99/P999 延迟、零拷贝吞吐）、Sanitizer 与长稳压测
- `cross-compiling-target-sdk`：ARM64 Linux / QNX / Android NDK 交叉编译与 SDK/Runtime 打包
