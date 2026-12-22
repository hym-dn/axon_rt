---
name: designing-cleanroom-architecture
description: >-
  从参考车载中间件文档（如 zkos-sdk/docs/详细设计.md）中提炼功能需求、
  架构模式与接口契约，并输出完全洁净室化的 AxonRT 模块设计文档。当需要
  参考 zkos_sdk 设计新的 AxonRT 子系统、梳理分层架构或规划阶段实现方案时
  使用本技能。
---

# AxonRT 洁净室架构设计

## 快速开始

参考 `zkos-sdk` 设计任何 AxonRT 模块时，必须严格遵守**两阶段洁净室隔离**：
1. 从参考文档中仅提炼**业务需求、状态机与数据流**，转化为抽象工程规格。
2. 在 `axon_rt/docs/modules/<module>.md` 中完全使用 `axon::` 抽象与原创接口编写设计文档。

## 执行步骤

1. **定位模块映射**：查阅 [references/module-mapping.md](references/module-mapping.md)，找到 `../zkos-sdk/docs/详细设计.md` 对应的章节以及 AxonRT 目标模块。
2. **提炼能力而非拷贝代码**：阅读参考文档对应章节，整理出：
   - 核心职责与非功能指标（低延迟、零拷贝、线程安全、Linux/QNX 跨平台）。
   - 关键抽象、生命周期状态转换与典型故障模式。
   - 层间依赖关系（必须符合 `docs/architecture.md` 的单向无环规则）。
3. **编写洁净室设计文档**：对照 `docs/coding-standard.md` 输出 `axon_rt/docs/modules/<module>.md`，内容包含：
   - 模块边界与公开 C++ API 签名（使用 `axon::<ns>`，返回 `[[nodiscard]] axon::core::Result<T>`）。
   - **数据结构内存所有权分级与回调视图分离（防热路径堆分配源头污染）**：
     - 文档中每个 `struct` 必须显式标注归属 `[控制面/非热路径查询]` 还是 `[热路径/协议/槽位/回调视图]`；
     - **回调参数与查询 DTO 强制解耦**：凡通过回调分发（发现通知、状态跃迁、事件样本、RPC 上下文）交付的数据，必须单独设计为平凡可拷贝只读视图 `*View`（采用 `std::string_view` / `Span` + `static_assert(std::is_trivially_copyable_v<T>)` + `@warning` 明确仅同步回调期有效），**严禁**把含 `std::string` / `std::vector` 的查询快照结构体直接用作回调入参；
     - **预分配槽位零 `std::function`**：若回调需存入预分配定长表槽位（如监听表、路由表），接口签名阶段即应设计为平凡可拷贝的**非拥有回调描述符 `{fn_ptr, void* user_data}`**（配 `Stop*()` 同步排空契约），异步投递任务体控制在 `<= 16B` 平凡可拷贝 SBO 内，严禁在预分配槽位设计 `std::function` / `std::string` / `std::vector`。
   - **分批交付边界显式标注（防空壳头文件偷渡）**：若模块计划分多个 Batch 落地，目录树与公开类型章节必须按批次标注 `[Batch N 落地]` / `[Batch M 规划，随实现合入]`，明确禁止在早期批次提前合入尚无生产 `.cpp` 消费方的公开头文件、枚举与配置结构体。
   - 线程模型、无环锁序层级、停机排空（`CallbackGate`）与内存所有权约定。
   - 配置格式（JSON/YAML，环境变量统一以 `AXON_*` 开头，所有配置字段须指明唯一生产消费方）。
   - 单元测试与集成验证矩阵（`operator new` 零堆守卫须明确覆盖：**稳态心跳/续租/巡检 + 查询回播 + 初始快照回调 + 全部状态边沿跃迁回调**，且全部变长字符串字段 `> 32B`）。
4. **洁净室与规范双重自审**：确认设计文档中未残留任何原厂标识、原厂头文件名或照搬文本，且全部热路径/协议/回调视图/预分配槽位结构体无任何拥有型动态成员（杜绝“文档先写 `std::string`/`std::function` 污染下游编码”）。

## 红线与约束

- **严禁**从 `zkos-sdk/include/` 或 `zkos-sdk/runtime/` 原样复制头文件、类布局、宏定义或专有 JSON Schema。
- **严禁**使用 `zkos_*`、`zkac::`、`zmessage`、`ara::` 或厂商 ECU 代号（如 `uxca`/`uxcb`）来命名 AxonRT 类型或配置。
- 当参考特性依赖闭源硬件或专有守护进程时，应在 `axon_rt` 中设计抽象插件接口，并询问用户是否提供 Mock 实现或接入主流开源后端（如 `vsomeip`、`iceoryx`、`Fast-DDS`、`DLT`）。

## 参考资料

- 参考模块与 AxonRT 对照表及洁净室审查清单：[references/module-mapping.md](references/module-mapping.md)
