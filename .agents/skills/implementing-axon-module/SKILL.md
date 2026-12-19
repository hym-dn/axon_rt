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

在编写任意模块代码前，先阅读 `docs/coding-standard.md` 与 [references/layer-contracts.md](references/layer-contracts.md)，对齐无异常 `Result<T>`、缓冲区所有权、中文 Doxygen 注释与跨层契约。

## 执行步骤

1. **核对设计与层间契约**：阅读 `axon_rt/docs/modules/<module>.md`（若尚不存在，先使用 `designing-cleanroom-architecture` 输出设计文档）以及 [references/layer-contracts.md](references/layer-contracts.md)。
2. **按半小时人工评审量切分批次**：
   - 将模块拆分为多个独立可验证的批次，**每批严格控制在 1~2 个高内聚组件、约 400~650 行有效实现代码**（匹配约 30 分钟人工深度评审节奏），严禁一次性实现并倾倒整个大模块。
   - **必须等当前批次获用户明确评审通过后，方可进入下一批次编码**（严禁抢跑）。
3. **先定义公开接口与详尽注释**：
   - 将公开头文件置于 `include/axon/<module>/`，补齐**详尽的中文 Doxygen 注释**（每个类、结构体、枚举、字段须讲清“做什么用、车载典型场景、谁生产/谁消费、生命周期与线程安全约束”）。
   - 对外 API 采用无异常设计，统一返回 `[[nodiscard]] axon::core::Result<T, axon::core::ErrorCode>`；`noexcept` 边界内须拦截潜在 `std::bad_alloc`。
   - 所有平台相关系统调用（Linux / QNX / Win32）必须隔离在 `axon_osal` 或 `axon_hal` 中，不得泄漏到上层。
4. **实现核心逻辑与后端适配**：
   - 实现文件放在 `src/` 下，内部头文件保持私有；`axon_osal`/`axon_hal` 按 `posix/`、`win32/` 等后端目录隔离。
   - 收发包、编解码、定时心跳/巡检、路由与回调分发等热路径严格做到**全尺寸零堆分配**：协议视图、内部表槽位、定时器任务结构体禁止含 `std::string` / `std::vector` 成员，须配 `static_assert(std::is_trivially_copyable_v<T>)` 编译期锁死；若发现上游设计文档中的热路径结构体误写了 `std::string`/`std::vector`，须先修正设计文档再编码，严禁照抄。
   - `axon_comm` 的各类传输后端必须实现统一的 `ITransport` 抽象接口，保证上层 SOA 对传输协议无感知。
   - 保证确定性退出（RAII 资源句柄，析构前显式 `Stop()` 并同步排空在途回调/回收工作线程）。
5. **编写完备单元测试**：在 `axon_rt/tests/` 中覆盖正常路径、超时/错误路径、畸形/乱序对抗输入以及并发启停退出场景；**对所有热路径（编解码、心跳、收包续租、巡检）必须用 `operator new` 计数守卫 + `> 32B` 长字符串（绕过 SSO）做 0 堆分配硬断言**。
6. **执行质量校验与独立 Red-Team 自审**：
   - 调用 `verifying-axon-quality` 完成洁净室扫描、CMake 构建（0 warning）与 CTest 验收（含重复运行防偶发）。
   - 交付人工评审前，**必须拉起独立只读子 Agent（干净上下文，避免自我确认偏差）**按 `reviewing-automotive-code` 执行一轮量产 Red-Team 自审并修完全部 Blocker/Warning。
7. **交付人工评审材料并暂停等待审批**：
   - 向用户提供本批改动的**架构/并发框图（Mermaid）、通俗设计思路说明、关键风险自查结论与逐行评审导航**，暂停等待用户逐行评审通过后再开启下一批。

## 红线与约束

- **半小时评审量硬约束**：单批有效代码量控制在约 30 分钟可逐行审完的规模；未经用户评审确认，严禁提前编写下一批次代码。
- **禁止跨 ABI 边界抛出异常**：公开 `axon::` 接口不得向外抛 C++ 异常；第三方库异常必须在适配器边界捕获并转换为 `axon::core::ErrorCode`。
- **禁止隐藏全局状态**：避免静态初始化顺序问题，显式注入 `IoContext`、`Logger` 或 `TransportRegistry`。
- **禁止反向包含上层头文件**：严格遵守 `docs/architecture.md` 的单向依赖矩阵（例如 `axon_serde` 仅依赖 `axon_base`，`axon_comm` 不得依赖 `axon_soa`）。

## 参考资料

- 各层 C++ 接口契约与错误处理规范：[references/layer-contracts.md](references/layer-contracts.md)
- 车载 C++/C 编程规范与中文 Doxygen 细则：`docs/coding-standard.md`
