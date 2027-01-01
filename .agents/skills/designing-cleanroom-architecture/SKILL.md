---
name: designing-cleanroom-architecture
description: >-
  从双参考车载中间件基线（`zkos-sdk` 与 `diagsdk/gos`）中完整提炼功能需求、
  架构模式、容量/背压/监控体系与接口契约，并输出完全洁净室化的 AxonRT 模块设计文档。
  当需要参考双基线 SDK 设计新的 AxonRT 子系统、重构传输/诊断/平台模块或规划阶段
  实现方案时使用本技能。
---

# AxonRT 洁净室架构设计

## 快速开始

参考 `zkos-sdk` 与 `diagsdk/gos`（`gos_sdk`）设计任何 AxonRT 模块时，必须严格遵守**两阶段洁净室隔离 + 功能不删减铁律**：
1. 从双参考基线中完整提炼**业务需求、容量/背压/流控/监控能力、状态机与数据流**，转化为抽象工程规格（**严禁随意删减参考能力**）。
2. 在 `axon_rt/docs/modules/<module>.md` 中完全使用 `axon::` 抽象与原创接口编写设计文档，并联动 `auditing-sdk-parity-and-resilience` 完成能力对照矩阵与生产韧性签核。

## 执行步骤

1. **定位双基线模块映射**：查阅 [references/module-mapping.md](references/module-mapping.md)，同时定位 `../zkos-sdk/` 与 `../diagsdk/gos/` 对应的设计文档、头文件与配置样例。
2. **完整提炼能力并编制对照矩阵（严禁静默删减）**：
   - 按 `auditing-sdk-parity-and-resilience/references/parity-matrix-template.md` 逐项盘点双参考基线的核心能力、配置项、QoS/背压策略、Monitor 指标、生命周期状态机、故障降级模式与层间依赖；
   - 每项能力必须明确标注 `完整对齐` / `洁净室等价增强` / `经用户书面批准推迟`，**严禁擅自删减**。
3. **编写洁净室设计文档**：对照 `docs/coding-standard.md` 与 `auditing-sdk-parity-and-resilience/references/production-resilience-rules.md` 输出 `axon_rt/docs/modules/<module>.md`，内容必须包含：
   - 模块边界、公开 C++ API 签名（使用 `axon::<ns>`，返回 `[[nodiscard]] axon::core::Result<T>`）与《参考基线能力对照矩阵》；
   - **生产级容量、背压与可观测性设计（强制五问签核）**：
     - 所有池/队列/槽位/大帧档位必须配置化（支持全局默认 + 按服务/主题覆盖，启动预分配、热路径零堆），**禁止在设计中写死固定容量魔法数**；
     - 显式定义过载与背压策略（阻塞超时 / 丢旧保新 / 立即拒绝，并透传底层原生背压）；
     - 显式定义细分 Monitor 指标（池水位/高水位、分因失败计数、时延统计），禁止单一 `dropped_frames` 桶；
     - 显式定义调度公平配额（防队头阻塞）、服务发现预热策略与 `kDegraded` 故障降级自愈路径。
   - **数据结构内存所有权分级与回调视图分离（防热路径堆分配源头污染）**：
     - 文档中每个 `struct` 必须显式标注归属 `[控制面/非热路径查询]` 还是 `[热路径/协议/槽位/回调视图]`；
     - **回调参数与查询 DTO 强制解耦**：凡通过回调分发（发现通知、状态跃迁、事件样本、RPC 上下文）交付的数据，必须单独设计为平凡可拷贝只读视图 `*View`（采用 `std::string_view` / `Span` + `static_assert(std::is_trivially_copyable_v<T>)` + `@warning` 明确仅同步回调期有效），**严禁**把含 `std::string` / `std::vector` 的查询快照结构体直接用作回调入参；
     - **预分配槽位零 `std::function`**：若回调需存入预分配定长表槽位（如监听表、路由表），接口签名阶段即应设计为平凡可拷贝的**非拥有回调描述符 `{fn_ptr, void* user_data}`**（配 `Stop*()` 同步排空契约），异步投递任务体控制在 `<= 16B` 平凡可拷贝 SBO 内，严禁在预分配槽位设计 `std::function` / `std::string` / `std::vector`。
   - **分批交付边界显式标注（防空壳头文件偷渡）**：若模块计划分多个 Batch 落地，目录树与公开类型章节必须按批次标注 `[Batch N 落地]` / `[Batch M 规划，随实现合入]`，明确禁止在早期批次提前合入尚无生产 `.cpp` 消费方的公开头文件、枚举与配置结构体。
   - 线程模型、无环锁序层级、停机排空（`CallbackGate`）与内存所有权约定。
   - 配置格式（JSON/YAML，环境变量统一以 `AXON_*` 开头，所有配置字段须指明唯一生产消费方）。
   - 单元测试与集成验证矩阵（`operator new` 零堆守卫须明确覆盖：**稳态心跳/续租/巡检 + 查询回播 + 初始快照回调 + 全部状态边沿跃迁回调**，且全部变长字符串字段 `> 32B`）。
4. **洁净室与功能完整性双重自审**：确认设计文档中未残留任何原厂标识、原厂头文件名或照搬文本，同时确认双基线关键能力零静默删减、热路径/协议/回调视图/预分配槽位零拥有型动态成员。

## 红线与约束

- **严禁**从 `zkos-sdk/` 或 `diagsdk/gos/` 原样复制头文件、类布局、宏定义或专有 JSON Schema。
- **严禁**以洁净室或“首期简化”为由随意删减参考基线的容量配置、背压流控、监控指标、诊断或持久化能力。
- **严禁**使用 `zkos_*`、`zkac::`、`zmessage`、`ara::`、`gos_*` 或厂商 ECU 代号（如 `uxca`/`uxcb`）来命名 AxonRT 类型或配置。
- 当参考特性依赖闭源硬件或专有守护进程时，应在 `axon_rt` 中设计抽象插件接口，并询问用户是否提供 Mock 实现或接入主流开源后端（如 `vsomeip`、`iceoryx`、`Fast-DDS`、`DLT`）。

## 参考资料

- 双参考基线模块对照表及洁净室审查清单：[references/module-mapping.md](references/module-mapping.md)
- 双基线能力对照矩阵与生产韧性铁律：`../auditing-sdk-parity-and-resilience/SKILL.md`
