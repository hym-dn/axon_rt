# AxonRT 演进路线与当前进展

> 文档定位：记录 AxonRT 的分阶段里程碑、模块进度、验收标准（DoD）及近期行动项。  
> 静态架构蓝图与层间依赖约束请参阅 [architecture.md](architecture.md)。

---

## 1. 当前状态总览

- **当前阶段**：**Phase 3 — `axon::soa` 核心框架与跨进程 SHM v6 验收全量完成 → 推进 IDL 代码生成与性能压测**
- **最近完成**：
  - Phase 0 工程骨架、Conan 2 + CMake 构建体系、中文 Doxygen 编码规范（`docs/coding-standard.md`）及 Agent Skills 架构梳理完成。
  - **Phase 1 全部核心基础层落地**：`axon::base`、`axon::osal`、`axon::io` 均已完成洁净室设计文档、跨平台实现与单元测试。
  - **Phase 2.1 `axon::serde` 落地**：完成 `docs/modules/serde.md`、零堆分配字节流、编译期结构体反射、SOME/IP 与 CompactBinary 双线格式及畸形报文安全测试。
  - **Phase 2.2a `axon::comm` 落地并通过量产评审**：完成 `InProc`（3 档零堆 Slab）+ `SHM v6`（64 位原子活跃读端位图 + 64 并发读端）+ 车规 E2E + `lifespan_ms` + 预分配定长 RPC 槽位池 + 回调线程安全停机。
  - **Phase 3 `axon::soa` 全量落地并通过量产 Red-Team 审计与 8/8 CTest 验收**：完成 `ServiceDiscovery`、`E2EStateMachine`、`IServiceAccessController`、`ServiceSkeleton`、`EventPublisher<T>`、`ServiceProxy`、`EventSubscription`、`FieldValue<T>`/`FieldSkeleton<T>`/`FieldProxy<T>`、`ServiceFramework`、`Application` 及 `tests/integration/soa/test_soa_cross_process.cpp`（21 进程扇出、强杀 TTL 自愈、重启 Field 重同步、65 读端超限与多域隔离）。
- **当前聚焦**：
  1. **[P0]** 落地 `tools/` 最小可用 IDL 代码生成器原型（含 `minor` 兼容检查与 E2E `data_id` 生成）与 `examples/` 端到端 SOA 示例。
  2. **[P1]** 开展 `tests/benchmarks/` 性能基准压测并按 `docs/modules/soa.md §9` 收口 `OPT-SOA-1` ~ `OPT-SOA-4`；推进 `SOME/IP` / `FDBus` 后端接入与 Phase 4 `axon::log`。

---

## 2. 模块进度看板

状态图例：`已完成` / `进行中` / `待设计` / `规划中`

| 阶段 | 模块 | CMake Target | 命名空间 | 设计文档 | 代码实现 | 单元测试 | 当前状态 |
| :--- | :--- | :--- | :--- | :---: | :---: | :---: | :--- |
| **Phase 0** | 工程骨架 / 构建 / 规范 | — | — | `docs/architecture.md` | 已完成 | — | **已完成** |
| **Phase 1** | `modules/core/base` | `axon::base` | `axon::core` | — | 已完成 | 已通过 | **已完成** |
| **Phase 1** | `modules/core/osal` | `axon::osal` | `axon::osal` | `docs/modules/osal.md` | 已完成 | 已通过 | **已完成** |
| **Phase 1** | `modules/core/io` | `axon::io` | `axon::io` | `docs/modules/io.md` | 已完成 | 已通过 | **已完成** |
| **Phase 2** | `modules/serialization` | `axon::serde` | `axon::serde` | `docs/modules/serde.md` | 已完成 | 已通过 | **已完成** |
| **Phase 2** | `modules/comm` | `axon::comm` | `axon::comm` | `docs/modules/comm.md` | 已完成（`InProc` + `SHM v6` 64 读端） | 已通过（单测 + 21 进程跨进程） | **已完成（2.2a）** |
| **Phase 3** | `modules/soa` | `axon::soa` | `axon::soa` | `docs/modules/soa.md`（v2.4 量产定稿） | 已完成（Batch 1~4B） | 已通过（单测 + 21 进程跨进程） | **已完成** |
| **Phase 3** | `tools/`（IDL 与代码生成） | — | — | `docs/modules/idl-codegen.md`（待写） | 未开始 | 未开始 | **规划中** |
| **Phase 4** | `modules/platform/log` | `axon::log` | `axon::log` | `docs/modules/log.md`（待写） | 未开始 | 未开始 | **规划中** |
| **Phase 4** | `modules/platform/datacollect` | `axon::datacollect` | `axon::dc` | `docs/modules/datacollect.md`（待写） | 未开始 | 未开始 | **规划中** |
| **Phase 4** | `modules/platform/iam` | `axon::iam` | `axon::iam` | `docs/modules/iam.md`（待写） | 未开始 | 未开始 | **规划中** |
| **Phase 4** | `modules/platform/tsync` | `axon::tsync` | `axon::tsync` | `docs/modules/tsync.md`（待写） | 未开始 | 未开始 | **规划中** |
| **Phase 4** | `modules/platform/vm` | `axon::vm` | `axon::vm` | `docs/modules/vm.md`（待写） | 未开始 | 未开始 | **规划中** |
| **Phase 5** | `modules/hal` | `axon::hal` | `axon::hal` | `docs/modules/hal.md`（待写） | 未开始 | 未开始 | **规划中** |

---

## 3. 分阶段详细计划与验收标准

### Phase 0：工程骨架与质量基线（已完成）
- [x] 建立分层目录结构、`CMakeLists.txt` 与 `cmake/AxonModule.cmake` 公共宏
- [x] 接入 Conan 2（`conanfile.py`）与 CMake Preset 构建流程
- [x] 固化 `.clang-format`、`.clang-tidy`、`AGENTS.md` 与项目专属 Agent Skills
- [x] 编写总体架构文档 `docs/architecture.md`

---

### Phase 1：核心基础层（`base` → `osal` → `io`）

**阶段目标**：提供无异常、零隐式堆分配的基础设施，完成跨 OS 隔离与事件/并发调度底座。

#### 1.1 `axon::base`（`modules/core/base`）
- [x] `ErrorCode` / `ErrorDomain` / `StatusCode` 与 `Result<T, E>`、`Result<void, E>`
- [x] 版本信息常量（`version.h`）
- [x] `Result<T, E>` 适配 `-fno-exceptions`（使用 `std::get_if` + 契约断言替代可能抛异常的 `std::get`）
- [x] 补充高频基础工具：`Span<T>`（C++17 非拥有视图）、固定容量容器（`StaticVector` / `RingBuffer`）、`NonCopyable`/`NonMovable`、`ScopeGuard`、字节序转换工具
- [x] 补全边界、对象生命周期与静态契约单元测试

#### 1.2 `axon::osal`（`modules/core/osal`）
- [x] 输出洁净室设计文档 `docs/modules/osal.md`
- [x] 确定后端隔离实现（POSIX/QNX 与 Win32 后端完全隔离在 `src/`）
- [x] 实现 MVP 能力集：
  - 平台探测与多时钟源（`Monotonic` / `Realtime` / `Boottime` / `MonotonicRaw`、分辨率查询、`SleepFor`/`SleepUntil`、零堆分配日历/ISO-8601 格式化、`Stopwatch`）
  - 线程封装（线程名、优先级、显式 `Stop`/`Join` RAII，禁止 `detach`）
  - 互斥锁、超时互斥锁、读写锁（`RwLock`）与条件变量（支持单调相对超时；上板 Linux/QNX 时显式绑定 `CLOCK_MONOTONIC`）
  - 跨进程共享内存（`SharedMemory`）
  - 文件与路径操作（RAII `File` 含 `Sync` 断电刷盘、`FileExists`、`RemoveFile`、`CreateDirectories`）
  - 环境变量读写（`env.h`）与进程/线程 ID 及优雅退出信号（`process.h`）
- [x] 同步更新顶层 `CMakeLists.txt`、`conanfile.py` 的 `components` 声明与单元测试

#### 1.3 `axon::io`（`modules/core/io`）
- [x] 输出洁净室设计文档 `docs/modules/io.md`
- [x] 实现事件循环 `EventLoop`（单线程调度、跨线程唤醒与代际句柄定时器）
- [x] 实现单次与周期定时器调度及安全取消
- [x] 实现线程池 `ThreadPool`（优先级任务队列、背压保护、析构前排空停机）
- [x] 编写并发、优先级与生命周期安全单元测试

**Phase 1 验收标准（DoD）**：
- `axon::base`、`axon::osal`、`axon::io` 均通过单向依赖检查、高严格编译告警（零 Warning）与全部单元测试。
- 关键基础容器与热路径接口无隐式堆分配、无未处理返回值。

---

### Phase 2：序列化与统一通信层（`serde` → `comm`）

**阶段目标**：打通第一个垂直业务切片，跑通进程内与跨进程 Pub/Sub + RPC 端到端 Demo。

#### 2.1 `axon::serde`（`modules/serialization`）
- [x] 输出设计文档 `docs/modules/serde.md`
- [x] 实现零堆分配 `BufferWriter` / `BufferReader` / `SizingWriter`（定宽整数、大小端对齐、严格长度边界校验与 `Seek` 回填）
- [x] 实现编译期结构体反射/序列化 Trait（侵入式 `AXON_SERDE_FIELDS` 与非侵入式 `AXON_SERDE_EXTERNAL_FIELDS`），支持紧凑二进制线格式与 SOME/IP 线格式
- [x] 补充编解码往返测试、前向兼容测试与畸形/截断报文安全边界测试

#### 2.2 `axon::comm`（`modules/comm`）
- [x] 输出设计文档 `docs/modules/comm.md`
- [x] 定义统一 `SimpleAPI`（`Publisher` / `Subscriber` / `RpcClient` / `RpcServer` / `CommMonitor`）与可插拔 `ITransport` 接口（支持 `General` / `Direct` 双模式）
- [x] **Phase 2.2a（零三方依赖闭环）**：
  1. [x] `InProc`（进程内 3 档预分配 Slab 路由，全平台回归测试）
  2. [x] `SHM`（基于 `axon::osal::SharedMemory` + `CrossProcessNotifier` 的 v5 跨进程无锁零拷贝后端）
- [ ] **Phase 2.2b（跨主机网络与首个三方插件）**：
  1. 在 `axon::osal` 补齐跨平台 `Socket` 后落地原生 `TCP` 后端及连接式 `Client`/`Server`
  2. 通过 `conanfile.py` 的 `with_zmq` 开关落地可选 `ZeroMQ` 插件，验证三方后端按需加载机制
- [ ] 在 `examples/` 新增首个端到端 Pub/Sub + RPC 示例

**Phase 2 验收标准（DoD）**：
- `examples/` 端到端示例在本地与 Linux 环境下稳定跑通（支持切换至少 2 种 Transport 后端且业务代码零改动）。
- 完成基础延迟与吞吐基准测试（记录 P50/P99 延迟基线）。

---

### Phase 3：SOA 服务框架与工具链（`soa` + `tools`）

**阶段目标**：提供面向量产域控的服务化编程模型、生命周期治理与自动化代码生成能力。

- [x] 输出并完成 `docs/modules/soa.md`（v2 量产评审收口；`docs/modules/idl-codegen.md` 待 Step 2 补充）
- [x] **底层前置增量（5 项，已全部落地并通过单测与 21 进程 SHM 集成测试）**：
  - [x] `axon::base`：`StatusCode::kUnauthorized = 10`
  - [x] `axon::osal`：事件驱动退出信号等待原语 `WaitForShutdown()`（POSIX self-pipe / Win32 Event，0% 空闲 CPU）
  - [x] `axon::comm`：`RpcContext::PeerClientId()`、`CommRuntime::EventLoop()` 与 `CommRuntime::IsOnManagedThread()`
  - [x] `axon::comm`：`ShmTransport` v6 升级至 64 读端槽位（64 位 `active_reader_mask` 按位迭代唤醒 + 35 读端单测 & 21 进程跨进程验证）
- [x] 实现 `ServiceDiscovery`（预编码零堆心跳、跨重启单调 `provider_epoch`、乱序 `Offer`/`StopOffer` 过滤、双提供者脑裂收敛、Codec/Transport 强校验与表上限/限速防洪）
- [x] 实现 `ServiceSkeleton` / `ServiceProxy`（Method Sync/Async/OneWay、默认 `ThreadPool` 派发、带 `CallContext` 闭环 IAM 授权、Event 值回调 & `Sample<T>` E2E 状态机、带单调版本号防乱序 `FieldSkeleton<T>` / `FieldProxy<T>` 全双工闭环）
- [x] 实现 `ServiceFramework` 与 `Application`（SWC 五态状态机、`AXON_*` 环境变量三级优先级合并、OSAL 信号事件优雅反序停机）与 `tests/integration/soa/test_soa_cross_process.cpp` 跨进程 SHM v6 验收
- [ ] **性能压测与热路径无锁化收口**（结合 `tests/benchmarks/` P99/P999 基线落实 `docs/modules/soa.md §9` 待优化项：`OPT-SOA-1` ~ `OPT-SOA-4` 原子门卫与无锁读快路径）
- [ ] 落地最小可用 IDL 定义格式与代码生成器原型（`tools/`），自动生成类型安全的 `Proxy` / `Skeleton`、序列化代码与 `minor` 兼容性静态检查
- [ ] **SOME/IP 与 FDBus 车载服务总线后端（`with_someip` / `with_fdbus`）**：以 `Direct` 模式接入 `axon::comm`，分别对接 `vsomeip3`（联动 `axon::serde` SOME/IP 线格式、`axon::soa` SD 及 `runtime/` 路由配置）与 `FDBus`（跨 Linux/QNX/Android 座舱分布式服务总线）

**Phase 3 验收标准（DoD）**：
- 完成全部 5 项底层前置增量单测、`modules/soa` 全量单测（含 epoch 回退、旧 `StopOffer`、双提供者脑裂、Codec/Transport 失配、洪泛/超表容、Field 版本乱序、全受管线程防死锁、IAM 401/403 短路与 OOM `noexcept`）。
- 跨进程 SHM 集成测试覆盖双进程全原语闭环、`N > 16`（20+ 并发读端）跨进程发现与 RPC、高频 Event 溢环下的控制面隔离、真实 `SIGINT`/`SIGTERM` 信号退出，且满足发现/离线检测确定性时序预算与 Sanitizer（ASan/TSan/UBSan）零报错。
- 可通过一份 IDL 文件自动生成服务双端代码，并基于 `axon::soa` 完成跨进程服务发现、事件订阅与 RPC 调用示例。

---

### Phase 4：平台服务层（按需增量落地）

**阶段目标**：补齐车载量产所需的可观测性、安全、时钟与版本治理能力。建议优先实现 `axon::log`，以支撑全栈调试。

- [ ] **`axon::log`**（优先）：结构化日志前端、异步环形队列落盘、可选 DLT 后端适配
- [ ] **`axon::datacollect`**：时序数据环形缓存、可选 `zstd` 压缩与异步持久化
- [ ] **`axon::iam`**：服务调用身份令牌与策略鉴权框架（含跨进程校验钩子）
- [ ] **`axon::tsync`**：gPTP / 时钟同步客户端抽象与守护服务对接接口
- [ ] **`axon::vm`**：组件版本注册、查询与升级协同接口

---

### Phase 5：硬件抽象层与工程化交付

**阶段目标**：完善目标板运行面（`runtime/`）、交叉编译与长稳质量门禁。

- [ ] **`axon::hal`**：抽象存储/OTA A/B 槽、网络路由/防火墙、外设（GPIO/SPI）与系统信息接口，提供 Mock 后端便于主机侧测试
- [ ] **交叉编译与打包**：补齐 ARM64 Linux / QNX Conan Profile，完善 SDK（开发面）与 Runtime（运行面）分离打包脚本
- [ ] **高性能扩展传输插件（按需启用）**：通过 `conanfile.py` 可选开关接入 **`Iceoryx`**（配合 `runtime/` 守护进程支撑图像/点云等超大帧零拷贝）与 **`DDS`（Fast-DDS）** 插件后端
- [ ] **质量与性能门禁**：接入洁净室合规扫描、ASan/TSan/UBSan 回归、长稳压测与 P99/P999 延迟报告

---

## 4. 关键工程决策与约定

| 决策项 | 当前约定 | 说明 |
| :--- | :--- | :--- |
| **跨平台策略** | 运行目标为 Linux / QNX；`axon::osal` 额外提供轻量 Windows 后端 | 确保在 Windows 本机开发环境下也能持续运行 `ctest` 与快速迭代 |
| **错误处理** | 核心库公开 API 禁用异常，统一返回 `Result<T, E>` | 适配器边界捕获三方异常并映射为 `ErrorCode`，核心路径兼容 `-fno-exceptions` |
| **三方依赖** | 严格通过 `conanfile.py` 的 `options` 可选接入 | 禁止三方类型泄漏到 `axon::` 核心公开头文件 |
| **开发节奏** | 先写洁净室模块设计文档，再写代码与单测 | 每个模块落盘前须先在 `docs/modules/<module>.md` 对齐接口、线程模型与内存所有权 |

---

## 5. 近期行动项（Next Up）

1. **[P0]** 落地 `tools/` 最小可用 IDL 代码生成器原型（含 `minor` 尾部追加兼容检查与 E2E `data_id` 生成）与 `examples/` 端到端 SOA 示例。
2. **[P1 · 性能压测阶段收口]** 在 `tests/benchmarks/` 实测 SOA RPC/Event P99/P999 基线时，按 `docs/modules/soa.md §9` 逐项落地 `OPT-SOA-1` ~ `OPT-SOA-4`（原子门卫去热路径互斥锁、无锁状态/OneWay 缓存读快路径及可选零堆 `AsyncCall` 重载）。
3. **[P2]** 为 `ITransport` 补齐 `AsDirectDiscovery()` 并通过 `conanfile.py` 可选插件开关接入 `SOME/IP`（`vsomeip3`）/ `FDBus`，同步启动 Phase 4 `axon::log`。
