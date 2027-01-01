---
name: auditing-sdk-parity-and-resilience
description: >-
  对标双参考基线 SDK（通信/平台基线与诊断/SOA/持久化基线）执行功能完整性（Feature Parity）
  与生产级系统韧性（容量配置化、背压流控、细分监控水位、调度公平性、故障降级自愈）专项审计。
  当设计新模块、重构传输后端或运行时组件、或执行提交前架构级 Red-Team 自审，需要防止
  “随意删减参考能力”和“硬编码原型凑合实现”时使用本技能。
---

# 双基线功能完整性与生产韧性审计

## 快速开始

本技能用于填补“微观 C++ 红线通过，但系统级容量/背压/可观测性/功能完整性被随意删减”的架构盲区。
所有模块设计、重构与代码评审阶段，均须先按本技能核对**功能不删减**与**生产韧性六大铁律**。

## 执行步骤

1. **锁定双参考基线范围**：查阅 `designing-cleanroom-architecture/references/module-mapping.md`，定位当前目标模块对应的双参考基线文档、头文件与运行时配置样例。
2. **编制《参考基线能力对照矩阵》**：按 [references/parity-matrix-template.md](references/parity-matrix-template.md) 逐项列出参考基线的能力（配置项、QoS/背压、状态机、错误码、监控指标、生命周期钩子）。
   - 每项能力必须诚实标注：`完整对齐`、`洁净室等价增强`、`部分对齐（须列明未实现项）` 或 `经用户书面批准推迟`；
   - **严禁静默删减**，亦**严禁将只实现了一半的能力夸大标为“完整对齐”**。
3. **执行生产韧性六大铁律逐项核查**：对照 [references/production-resilience-rules.md](references/production-resilience-rules.md)，重点核查：
   - **容量配置化与分级覆盖**：无匿名命名空间拍脑袋魔法数，支持全局默认 + Per-Topic/Per-Service 覆盖，启动预分配且热路径零堆；
   - **显式背压与过载策略**：池/队列满时禁止仅静默丢帧，须提供可配策略并透传底层原生背压；
   - **细分监控与水位指标**：禁止把多类失败揉成单一 `dropped_frames` 或单一错误码，须提供分因计数与当前/高水位；
   - **调度公平性与防队头阻塞**：单事件循环/接收线程严禁无上限抽干单通道，须带 `max_batch_budget`；
   - **协议语义与锁粒度一致**：带服务发现语义的传输后端严禁热路径懒创建 + LRU 淘汰抖动，热路径锁粒度不得跨通道全局串行化；
   - **运行态故障与降级闭环**：已定义的 `kDegraded` 等异常态必须有真实触发、恢复路径，禁止进程级单例静默忽略多实例配置冲突。
4. **运行整模块确定性静态扫描并核对兄弟实现一致性**：执行以下命令扫描**整个目标模块目录**（严禁仅传单个 `.cpp` 文件绕过同模块兄弟后端的 FAIL），并核对同一抽象接口下所有兄弟实现与聚合中心的指标恒等式：
   ```bash
   python3 .agents/skills/auditing-sdk-parity-and-resilience/scripts/check_production_resilience.py modules/comm
   ```
5. **输出审计结论与阻断判定**：将所有“静默删减项”“夸大对齐项”“违反六大铁律项”与“面向门禁的假实现（如无句柄重建的假恢复、无总预算的背压阻塞）”标为 **Blocker**，在修复或获得用户显式书面批准前禁止进入编码合入或交付评审。

## 红线与约束

- **禁止静默删减与夸大对齐**：参考基线中存在的量产能力未经用户明确批准不得删减；未实现子项须诚实标为 `部分对齐` 并列明缺口。
- **禁止面向门禁写假实现**：严禁为了通过脚本正则而写无底层重建能力的假恢复、无上限等待预算的阻塞背压或仅扫描单文件掩盖兄弟实现问题。
- **禁止以洁净室名义阉割能力**：洁净室隔离只禁止拷贝原厂代码与标识，**不等于可以省略架构能力与工程健壮性**。
- **严禁把本技能脚本报错当作可选建议**：命中硬编码池容量、无上限抽干或单一丢帧桶反模式时，必须重构或附带书面豁免依据。

## 参考资料

- 双参考基线能力对照矩阵模板：[references/parity-matrix-template.md](references/parity-matrix-template.md)
- 生产级系统韧性六大铁律与反模式黑名单：[references/production-resilience-rules.md](references/production-resilience-rules.md)
- 自动化静态检查脚本：[scripts/check_production_resilience.py](scripts/check_production_resilience.py)
