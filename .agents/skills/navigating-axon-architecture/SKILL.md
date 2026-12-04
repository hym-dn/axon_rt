---
name: navigating-axon-architecture
description: >-
  解读 AxonRT 的顶层目录结构、分层架构、模块职责与单向依赖规则，并在
  新增或调整模块后同步维护架构文档。当用户询问目录说明、架构说明、某功能
  应该放在哪个目录、模块间能否互相依赖，或需要更新架构文档与目录树时使用
  本技能。
---

# AxonRT 目录结构与架构导航

## 快速开始

需要快速定位代码归属、核对分层依赖或向协作者解释 `axon_rt` 整体设计时，按需查阅 [references/directory-layout.md](references/directory-layout.md) 与 `docs/architecture.md`，不要凭猜测放置新文件。

## 执行步骤

1. **判定定位与归属**：
   - 查阅 [references/directory-layout.md](references/directory-layout.md)，确认目标内容属于**开发面库**（`modules/`）、**运行面守护进程与配置**（`runtime/`）、**工具链**（`tools/`）还是**验证/示例**（`tests/`、`examples/`）。
   - 若为新模块，依据分层图确认其唯一所属层（`core` / `serialization` / `comm` / `soa` / `platform` / `hal`）。
2. **核对单向依赖红线**：
   - 验证依赖方向严格遵循 `soa -> platform/comm -> serde -> io -> osal -> base`，禁止跨层反向引用或循环依赖。
   - 验证平台差异（Linux / QNX 系统调用）仅收敛在 `axon_osal` 与 `axon_hal`。
3. **输出架构/目录说明**：
   - 结合 `docs/architecture.md` 与实际目录树，用清晰的表格或分层图向用户解释模块边界、接口流向与当前阶段状态。
4. **同步维护架构文档**：
   - 每当新增、重命名或移动模块目录时，同步更新 `README.md`、`docs/architecture.md`、`docs/roadmap.md` 以及 [references/directory-layout.md](references/directory-layout.md)，保持文档与真实目录树一致。

## 红线与约束

- **禁止**在仓库根目录散落业务源码或未归层的临时目录。
- **禁止**将运行期守护进程可执行文件与 SDK 头文件库混放在同一 `modules/` 子目录中（必须保持开发面与运行面分离）。
- **禁止**在架构说明中照搬原厂闭源目录命名或专有术语。

## 参考资料

- 完整目录结构说明与各目录职责手册：[references/directory-layout.md](references/directory-layout.md)
- 项目架构总览与演进路线：`docs/architecture.md`、`docs/roadmap.md`
