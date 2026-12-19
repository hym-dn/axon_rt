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
   - 模块边界与公开 C++ API 签名（使用 `axon::<ns>`，返回 `axon::core::Result<T>`）。
   - **数据结构内存所有权分级**：文档中每个 `struct` 必须显式标注归属 `[控制面/初始化]` 还是 `[热路径/协议/收发]`；后者在设计签名阶段即禁止出现 `std::string` / `std::vector` / `std::map` 等拥有型动态成员，必须直接设计为 `std::string_view` / `Span` / 定长槽 / `StaticVector`。
   - 线程模型、锁序层级与内存所有权约定。
   - 配置格式（JSON/YAML，环境变量统一以 `AXON_*` 开头）。
   - 单元测试与集成验证矩阵（含热路径零堆分配断言要求）。
4. **洁净室与规范双重自审**：确认设计文档中未残留任何原厂标识、原厂头文件名或照搬文本，且全部热路径/协议结构体无隐式堆分配成员（杜绝“文档先写 `std::string` 污染下游实现”）。

## 红线与约束

- **严禁**从 `zkos-sdk/include/` 或 `zkos-sdk/runtime/` 原样复制头文件、类布局、宏定义或专有 JSON Schema。
- **严禁**使用 `zkos_*`、`zkac::`、`zmessage`、`ara::` 或厂商 ECU 代号（如 `uxca`/`uxcb`）来命名 AxonRT 类型或配置。
- 当参考特性依赖闭源硬件或专有守护进程时，应在 `axon_rt` 中设计抽象插件接口，并询问用户是否提供 Mock 实现或接入主流开源后端（如 `vsomeip`、`iceoryx`、`Fast-DDS`、`DLT`）。

## 参考资料

- 参考模块与 AxonRT 对照表及洁净室审查清单：[references/module-mapping.md](references/module-mapping.md)
