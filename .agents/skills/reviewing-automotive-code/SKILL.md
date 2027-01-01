---
name: reviewing-automotive-code
description: >-
  以量产级车载中间件标准对 AxonRT 代码变更执行深度评审，重点审计 MISRA
  C++/C 核心安全规则、多线程锁序与死锁风险、热路径与回调分派零堆分配、
  分批交付零空壳类型、Result 返回值完整性、ABI 兼容性以及洁净室合规性。
  当用户要求 Code Review、审查 PR/Diff 或做提交前 Red-Team 审计时使用本技能。
---

# AxonRT 车载级代码评审

## 快速开始

对任意变更集或模块执行代码评审时，先运行 `verifying-axon-quality` 的静态门禁脚本（`check_cleanroom.py` + `check_coding_redlines.py`）与 `auditing-sdk-parity-and-resilience` 的生产韧性扫描脚本（`check_production_resilience.py`）获取机械基线，再对照 [references/review-checklist.md](references/review-checklist.md) 逐项深度审计，按 **Blocker（P0/P1 阻塞合并）/ Warning（P2 建议修复）/ Suggestion（优化建议）** 分级输出结论。

## 执行步骤

1. **划定评审范围与文档对齐核查**：明确本次评审涉及的文件、所属分层（核心库 `modules/`、`runtime/` vs 测试/工具 `tests/`、`tools/`）以及分批交付阶段；核对 `docs/modules/<module>.md` 列出的文件树、API 签名与当前实际落地范围是否严格一致。
2. **分层架构与空壳符号审计（Blocker 级）**：
   - 检查是否出现反向依赖、跨层包含或 OS 特有调用泄漏到 `axon_osal`/`axon_hal` 之外。
   - **逐符号盘点公开头文件**：逐一核对 `include/axon/<module>/**` 中每个公开 `struct`/`class`/`enum`/配置字段在 `src/` 生产代码中的真实读写消费路径；**凡无生产消费方（含“仅在单测中构造一次”）一律判为 Blocker**。
3. **车载安全、热路径零堆与并发审计**：按 [references/review-checklist.md](references/review-checklist.md) 重点排查：
   - **返回值丢弃**：公开 API 是否 `noexcept` + `[[nodiscard]] Result<T>`；实现内部是否存在 **`static_cast<void>(...)` 或 `(void)...` 丢弃 `Result`/`ErrorCode`** 的违规写法。
   - **全路径零堆（含回调分派与预分配表槽位）**：除了周期心跳/收发包外，重点核查**回调交付参数（是否误用含 `std::string` 的 DTO 而非 `*View`）**与**预分配表槽位（是否误含 `std::function`/`std::string`/`std::vector` 并试图用注释自我豁免）**；同时审计单测 `operator new` 守卫是否覆盖了**初始快照回调、状态迁移回调与查询回播**（且所有字符串 `> 32B`）。
   - **并发、ABA 与排空**：锁序是否无环、锁外执行回调/发包/`CancelTimer`、槽位复用是否校验 `(slot_index, handle)` 防 ABA、分批游标在满批截断时是否重复累加诊断计数、停机与自重入注销是否安全排空。
   - **类型、格式与 Doxygen 严格完整性**：定宽整型（禁循环混用裸 `int`）、`<= 100` 列宽、零行尾空白、Doxygen `*` 缩进对齐，以及**公开头文件单行内联方法与比较运算符（`IsValid()`、`operator==`/`!=`/`<`）是否补齐 `@param` 与 `@return`**。
4. **输出结构化评审报告**：每条问题必须标注「文件路径 + 行号 + 严重级别 + 风险说明 + 可直接落地的修改建议」；用于分批开发前置 Red-Team 自审时，必须清零全部 Blocker（P0/P1）方可交付用户。

## 红线与约束

- **禁止**泛泛而谈的“代码不错”，每条结论必须对应具体代码位置与工程证据。
- **禁止**接受代码注释对硬红线的“自我豁免”（如注释声称“此处 `std::function` / `std::string` 仅注册期或低频回调可忽略”），除非 `docs/coding-standard.md` 已有正式豁免条款。
- 发现以下任一情况必须标记为 **Blocker**：公开 API 抛异常、热路径或回调分派存在堆分配/预分配槽位含动态成员、存在无生产消费方的空壳公开类型/死配置字段、`static_cast<void>` 丢弃 `Result`、数据竞争/死锁/UAF/ABA、缓冲区越界、破坏单向依赖、洁净室违规、**未经用户批准静默删减双参考基线能力**、**硬编码不可配池容量/缺失背压策略/单一丢帧桶/单通道无上限抽干队头阻塞/热路径懒创建 LRU 抖动/空壳 `kDegraded` 状态**。

## 参考资料

- 车载中间件专项 Code Review 清单：[references/review-checklist.md](references/review-checklist.md)
- 车载 C++/C 编程规范与中文 Doxygen 细则：`docs/coding-standard.md`
