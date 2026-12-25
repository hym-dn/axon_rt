---
name: implementing-axon-module
description: >-
  使用 C++17/C 按车载安全规范实现 AxonRT 各分层模块，覆盖核心基础层（base/osal/io）、
  序列化层（serde）、统一通信层（comm 多传输后端）、SOA 服务框架（soa）、平台服务
  （log/datacollect/iam/tsync/vm）与硬件抽象层（hal）。当需要在 axon_rt 中编写或
  重构任意核心模块实现代码与单元测试时使用本技能。
---

# 实现 AxonRT 分层模块

## 快速开始

在编写任意模块代码前，先阅读 `docs/coding-standard.md` 与 [references/layer-contracts.md](references/layer-contracts.md)，对齐无异常 `Result<T>`、热路径平凡类型门禁、按批零死符号合入、中文 Doxygen 注释与跨层契约。

## 执行步骤

1. **核对设计与层间契约**：阅读 `axon_rt/docs/modules/<module>.md`（若尚不存在，先使用 `designing-cleanroom-architecture` 输出设计文档）以及 [references/layer-contracts.md](references/layer-contracts.md)。若发现设计文档中的热路径/回调参数/预分配槽位误用了 `std::string` / `std::vector` / `std::function`，**必须先修正设计文档再编码，严禁照抄缺陷签名**。
2. **按半小时人工评审量切分批次（严守按批零死符号铁律）**：
   - 将模块拆分为多个独立可验证的批次，**每批严格控制在 1~2 个高内聚组件、约 400~650 行有效实现代码**（匹配约 30 分钟人工深度评审节奏），严禁一次性倾倒整个大模块。
   - **按批剪裁公开头文件**：每一批**只能**在 `include/axon/<module>/` 中合入本批 `src/` 生产代码已有真实读写消费路径的公开头文件、类型、枚举与配置字段（**仅在 `tests/` 单测中构造或序列化不算生产消费**）。后续批次才消费的类型必须暂缓合入，并在 `docs/modules/<module>.md` 目录树中显式标注 `[Batch N 已落地]` / `[Batch M 规划，随实现合入]`。
   - **必须等当前批次获用户明确评审通过后，方可进入下一批次编码**（严禁抢跑）。
3. **定义当批公开接口与严格完整的中文 Doxygen**：
   - 将当批公开头文件置于 `include/axon/<module>/`（统一 `.h` 后缀、`#pragma once`、禁 `using namespace`）。
   - **Doxygen 零缺口与声明诚实**：所有公开类、结构体、枚举、字段及**每一个非 `void` 公开方法/单行 `constexpr` 内联方法/比较运算符/移动构造与移动赋值**都必须写齐 `@brief`、`@param`（凡有入参必填）与 `@return`（凡非 `void` 必填），并保持多行注释 ` * ` 缩进对齐与 `<= 100` 列宽。凡入参含 `std::function` 的控制面异步 API（如 `AsyncCall`），**严禁**与零堆热路径 API 混写在同一句“稳态零堆”声明中，必须显式注明允许回调闭包堆分配。
   - 对外 API 统一 `noexcept` 并返回 `[[nodiscard]] axon::core::Result<T, axon::core::ErrorCode>`；`noexcept` 边界内拦截 `std::bad_alloc` 时统一映射为 `StatusCode::kInternalError`（禁止映为 `kBufferTooSmall`）并在 `@return` 中同步注明，外部回调异常一律在边界隔离。
4. **实现核心逻辑与零堆确定性门禁**：
   - **全路径零堆与平凡槽位（命名与所有权分离）**：编解码、收发包、周期心跳/巡检、查询回播、路由拼装、**初始快照及状态跃迁回调分发**全尺寸零堆分配：
     - 协议视图、**回调交付视图（`*View`）**、收发帧、**所有预分配查找/缓存表槽位（强制命名 `*Slot`，禁止改名 `*Entry` 绕过门禁）**、定时器与异步投递任务体**严禁持有 `std::string`、`std::vector`、`std::map`、`std::function`、`std::shared_ptr`**，必须使用 `std::string_view`、`Span`、定长字符槽、`StaticVector`、**非拥有回调描述符 `{fn_ptr, void* user_data}`** 或 `<= 16B` 平凡 SBO 任务体，并紧跟 `static_assert(std::is_trivially_copyable_v<T>)`；若缓存表需要持有对象所有权，必须拆至独立并行定长拥有数组（如 `std::array<std::shared_ptr<T>, N>`）按同下标寻址；
     - **严禁在代码注释中自行宣布豁免硬红线**；若槽位复用可能引发 ABA，须以 `(slot_index, monotonic_handle)` 双键校验。
   - **严禁 `static_cast<void>` 吞返回值**：禁止对任何返回 `Result`、`ErrorCode` 或状态布尔值的调用使用 `static_cast<void>(...)` 或 `(void)...`；容量已前置校验的 `StaticVector::PushBack` 等统一封装 `AppendChecked`（`AXON_ASSERT(res.HasValue())`），`CancelTimer` 等仅在 `CancelTimerChecked` 中断言放行文档化的预期竞态码（如 `kNotFound`）。
   - **定宽类型与格式纪律**：循环下标、重试次数与协议字段统一使用 `std::size_t` / `<cstdint>` 定宽整型（禁混入裸 `int`）；所有文件保持 `<= 100` 列、4 空格缩进、0 Tab、0 行尾空白。
   - **确定性停机排空**：析构前显式 `Stop()`，锁外回调并通过 `CallbackGate`（支持 `thread_local` 自重入识别）同步排空在途回调。
5. **编写无盲区单元测试**：
   - 覆盖正常路径、参数边界、超时/错误码、畸形/截断/乱序/脑裂对抗输入、槽位乱序复用分批派发以及并发 `Stop()` + `Stop*()` 排空。
   - **零堆守卫全路径 1:1 覆盖（杜绝单测盲区）**：凡头文件或设计文档宣称“零堆”的 API 与异步任务，均须在 `operator new` 计数守卫（全局 + 线程级）中有对应断言；所有变长字段（服务名、传输名、方法名、事件名）均须同时传入 `> 32B` 长字符串绕过全平台 SSO，并完整覆盖：**编解码/路由 + 稳态心跳/续租/TTL 巡检 + 查询即时回播 + 初始快照回调 + 全部状态边沿跃迁回调（上线/重启/显式下线/超时驱逐）**，断言分配次数严格为 `0`。对于冷路径注册后投递到 `EventLoop` 的异步初始快照任务（`*SnapshotTask`），须采用 **`EventLoop` 屏障暂停 → 外部完成冷路径注册 → 开启全局 `operator new` 守卫 → 放行屏障** 的测法，防止快照任务在预热期被提前消费导致漏测。
6. **执行自动化红线门禁与独立 Red-Team 自审**：
   - 调用 `verifying-axon-quality` 依次运行 `check_cleanroom.py`、**`check_coding_redlines.py`**（拦截列宽/空白/`static_cast<void>`/缺失 `@return`/死公开类型/热路径动态成员）、CMake 零告警构建与 CTest。
   - 交付人工评审前，**必须拉起独立只读子 Agent（干净上下文）**按 `reviewing-automotive-code` 完成量产 Red-Team 自审，清零全部 P0/P1（Blocker/Warning）。
7. **交付人工评审材料并暂停等待审批**：
   - 向用户提供本批改动的**架构/并发框图（Mermaid）、设计说明、关键风险自查结论与逐行评审导航**，暂停等待用户审批通过后再开启下一批。

## 红线与约束

- **半小时评审量与零空壳硬约束**：单批控制在约 30 分钟可审完的体量；本批无生产消费方的公开类型一律不得提前合入头文件。
- **禁止跨 ABI 边界抛异常与禁止丢弃 `Result`**：公开 `axon::` 接口不得抛异常，内部严禁用 `static_cast<void>` 吞掉 `Result`。
- **禁止隐藏全局状态与反向依赖**：严格遵守 `docs/architecture.md` 的单向依赖矩阵，所有 OS 系统调用隔离在 `axon_osal` / `axon_hal`。

## 参考资料

- 各层 C++ 接口契约与错误处理规范：[references/layer-contracts.md](references/layer-contracts.md)
- 车载 C++/C 编程规范与中文 Doxygen 细则：`docs/coding-standard.md`
