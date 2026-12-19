---
name: reviewing-automotive-code
description: >-
  以量产级车载中间件标准对 AxonRT 代码变更执行深度评审，重点审计 MISRA
  C++/C 核心安全规则、多线程锁序与死锁风险、热路径内存分配、ABI 兼容性
  以及洁净室合规性。当用户要求 Code Review、审查 PR/Diff 或做上线前代码
  质量审计时使用本技能。
---

# AxonRT 车载级代码评审

## 快速开始

对任意变更集或模块执行代码评审时，对照 [references/review-checklist.md](references/review-checklist.md) 逐项审计，并按 **Blocker（阻塞合并）/ Warning（建议修复）/ Suggestion（优化建议）** 分级输出结论。

## 执行步骤

1. **划定评审范围与半小时分批节奏**：明确本次评审涉及的文件、所属分层（核心库 `modules/` vs 测试/工具 `tests/`/`tools/`）以及是否涉及公开头文件或 ABI 变更；若单次改动超出约 30 分钟人工评审体量（约 400~650 行实现代码），应拆分为多站引导逐行评审，并辅以架构/锁序框图降低心智负担。
2. **分层架构与依赖审计**：检查是否出现反向依赖、跨层包含或将 OS 特有调用泄漏到 `axon_osal`/`axon_hal` 之外。
3. **车载安全与并发审计**：按 [references/review-checklist.md](references/review-checklist.md) 重点排查：
   - 异常与返回值遗漏（`[[nodiscard]]` / `Result<T>`、`noexcept` 边界未捕获 `std::bad_alloc`）。
   - 热路径隐式堆分配（收包/心跳/查询路径构造 `std::string` 或动态扩容 `std::vector`）、裸指针所有权模糊、缓冲区越界风险。
   - 锁序不一致、持锁回调/持锁发包导致死锁、析构未 `Stop()`/`join()` 线程或在途回调未排空。
   - 定宽类型、符号转换、未初始化变量、`reinterpret_cast` 缺失中文对齐/别名注释、`switch` 缺失 `default:` 或静默吞掉新增枚举值。
4. **洁净室与可测性审计**：确认无原厂标识、无拷贝代码、无空壳配置/枚举字段，且关键错误路径与对抗场景具备单元测试覆盖。
5. **输出结构化评审报告**：每条问题必须标注「文件路径 + 行号 + 严重级别 + 风险说明 + 可直接落地的修改建议」；当用于分批开发前置自审时，须先修复全部 Blocker 与 Warning 再交付人工评审。

## 红线与约束

- **禁止**只给泛泛而谈的“代码不错/建议优化”，每条结论必须对应具体代码位置与工程风险。
- 发现以下任一情况必须标记为 **Blocker**：公开 API 抛异常、明显数据竞争/死锁、缓冲区越界、破坏分层单向依赖、洁净室标识符违规。

## 参考资料

- 车载中间件专项 Code Review 清单：[references/review-checklist.md](references/review-checklist.md)
- 车载 C++/C 编程规范与中文 Doxygen 细则：`docs/coding-standard.md`
