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

1. **核对设计与层间契约**：阅读 `axon_rt/docs/modules/<module>.md`（若尚不存在，先使用 `designing-cleanroom-architecture` 输出含《参考基线能力对照矩阵》的设计文档）以及 [references/layer-contracts.md](references/layer-contracts.md)。若发现设计文档存在以下任一缺陷，**必须先修正设计文档再编码，严禁照抄缺陷签名或静默删减能力**：
   - 热路径/回调参数/预分配槽位误用了 `std::string` / `std::vector` / `std::function`；
   - 缺少双参考基线能力对照矩阵，或擅自删减了参考基线的配置化容量、背压流控、细分监控指标或故障降级路径。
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
     - 协议视图、**回调交付视图（`*View`）**、收发帧、**所有预分配查找/缓存/租约/派发表槽位（强制命名 `*Slot`，禁止改名 `*Entry` / `*Record` / `*Item` 绕过门禁）**、定时器与异步投递任务体**严禁持有 `std::string`、`std::vector`、`std::map`、`std::function`、`std::shared_ptr`**，必须使用 `std::string_view`、`Span`、定长字符槽、`StaticVector`、**非拥有回调描述符 `{fn_ptr, void* user_data}`** 或 `<= 16B` 平凡 SBO 任务体，并紧跟 `static_assert(std::is_trivially_copyable_v<T>)`；若缓存/异步池需要持有对象所有权，必须拆至独立并行定长拥有数组（如 `std::array<std::shared_ptr<T>, N>`）按同下标寻址；
     - **跨标准库 `std::function` SBO 与 `std::deque` 陷阱铁律**：
       - GCC `libstdc++` 仅对**同时满足 `sizeof(F) <= 2 * sizeof(void*)` 且 `std::is_trivially_copyable_v<F>`** 的可调用体启用 SBO（捕获 `std::shared_ptr`/`std::weak_ptr` 会触发隐式堆分配）；热路径投递至 `EventLoop` / `ThreadPool` / 定时器的 Lambda 必须仅捕获 `8B` 裸指针/定长槽指针，并同时断言 `static_assert(sizeof(cb) <= sizeof(void*) * 2U)` 与 `static_assert(std::is_trivially_copyable_v<decltype(cb)>)`；
       - 严禁在事件循环、收包循环或热路径队列中使用 `std::deque`（`libstdc++` 默认构造空 `std::deque` 即分配 512B Map 且 `pop_front` 跨块频繁释放/重分配），须使用启动期 `reserve` 的 `std::vector` + O(1) `swap()` 或定长环形队列；
     - **严禁在代码注释中自行宣布豁免硬红线**；若槽位复用可能引发 ABA，须以 `(slot_index, monotonic_handle)` 双键校验。
   - **三方传输栈集成、锁序与边界防护铁律**：
     - **绝不持锁跨线程等待接收线程回复**：外部线程调用 `Subscribe()` / `Unsubscribe()` 等控制面操作时，严禁持路由/操作互斥锁同步等待后台 `rx` 线程处理命令（防 `rx` 线程内联回调重入同类接口形成确定性 AB-BA 死锁）；`rx` 线程内联回调（`kInline`）若无法同步完成新通道绑定（如 `WaitSet` 遍历期），必须明确返回 `kInvalidArgument`，禁止静默异步失败；
     - **嵌套回调自重入与跨后端归属校验**：线程局部重入检测严禁使用单指针覆盖（须用栈链表 `thread_local Scope*` 支持嵌套 `A → B → Unsubscribe(A)`，且按具体实例/池指针精确比对）；`CommitSendBuffer` 等接收不透明 `const void* OwnerPtr` 的接口严禁盲目 `static_cast` 解引用，必须先在本实例缓存中以原始指针地址核验归属；
     - **三方库 FATAL / 长阻塞与端口上限前置拦截**：凡三方库在守护进程未启动、非法标识符（如 `/leading_slash`）或端口超限时可能阻塞数十秒或触发 `FATAL`/`std::terminate`，必须在入口校验全部非法字符与真实容量上限（如 `min(MAX_SUBSCRIBERS, MAX_NUMBER_OF_ATTACHMENTS_PER_WAITSET - 1)`），并以静默非阻塞方式探测守护进程存活（如 `isOutdated()`，严禁发送未知进程心跳包污染守护进程日志），缺失时快速返回 `kUnavailable`；
     - **启动并发停机与缓存停机阻断**：`Start()` 须在进入 `kStarting` 前清停机标记并在初始化后复核，严禁吞掉启动并发的 `RequestStopAsync()`；`Stop()` 须在缓存锁内置停机标志阻断并发懒创建。
   - **生产级容量、背压、可观测性与调度韧性铁律（详见 `auditing-sdk-parity-and-resilience`）**：
     - **容量配置化与启动预分配**：严禁在 `.cpp` 匿名命名空间拍脑袋写死内存池、租约池、派发槽、大帧档位或路由容量；必须由配置结构体驱动并在 `Start()`/`Init()` 一次性预分配（热路径仍零堆），支持全局默认 + Per-Topic/Per-Service 覆盖；
     - **显式背压与原生能力透传**：队列/池满禁止仅静默 drop，须提供可配过载策略（`BlockWithTimeout` / `DiscardOldest` / `RejectImmediate`）并透传底层传输栈原生背压选项；
     - **细分监控指标与错误语义**：禁止把 MemPool 满、本地租约/派发池满、执行器拒收、帧头校验失败全揉进同一个 `dropped_frames` 或 `kBufferTooSmall`，须提供分因失败计数与池当前/高水位指标；
     - **公平调度、服务发现预热与降级闭环**：单接收线程/事件循环严禁对单通道无上限 `while(Take())` 抽干（必须设 `max_batch_per_channel` 防队头阻塞）；带服务发现的后端禁止热路径懒创建 + LRU 淘汰且热路径不得跨通道争抢全局锁；已定义的 `kDegraded` 等故障态须具备真实检测与恢复迁移路径。
   - **Conan / CMake 依赖卫生**：`conanfile.py` 严禁擅改既有选项名或合入当前阶段无消费方的选项；平台不兼容的依赖须在 `requirements()` 中按 OS 过滤以确保 `validate()` 报错真实可达；运行面配置模板（如 `roudi_config.toml`）须同时接入 CMake `install()` 与测试真实解析加载（禁止测试跳过模板改用 `setDefaults()`）。
   - **严禁 `static_cast<void>` 吞返回值**：禁止对任何返回 `Result`、`ErrorCode` 或状态布尔值的调用使用 `static_cast<void>(...)` 或 `(void)...`；容量已前置校验的 `StaticVector::PushBack` 等统一封装 `AppendChecked`（`AXON_ASSERT(res.HasValue())`），`CancelTimer` 等仅在 `CancelTimerChecked` 中断言放行文档化的预期竞态码（如 `kNotFound`）。
   - **定宽类型与格式纪律**：循环下标、重试次数与协议字段统一使用 `std::size_t` / `<cstdint>` 定宽整型（禁混入裸 `int`）；所有文件保持 `<= 100` 列、4 空格缩进、0 Tab、0 行尾空白。
   - **确定性停机排空**：析构前显式 `Stop()`，锁外回调并通过 `CallbackGate`（支持 `thread_local` 栈自重入识别）同步排空在途回调。
5. **编写无盲区单元测试与跨进程测试**：
   - 覆盖正常路径、参数边界、超时/错误码、无守护进程快速失败、畸形/截断/乱序/脑裂对抗输入、槽位乱序复用分批派发以及并发 `Stop()` + 外部线程/内联回调并发 `Subscribe`/`Unsubscribe` 排空。
   - **零堆守卫全路径 1:1 覆盖（杜绝单测盲区）**：凡头文件或设计文档宣称“零堆”的 API 与异步任务，均须在 `operator new` 计数守卫中有对应断言：
     - 必须重载全部 6 种全局 `operator new`（`new`、`new(nothrow)`、`new[]`、`new[](nothrow)`、C++17 对齐 `new`/`new[]`）及对应 `delete`，采用**全局全线程原子计数器**同时包住完整发送热路径 + 接收/派发线程 + `EventLoop`/`ThreadPool` + `Stop()`（严禁只包用户回调体，且 `WaitUntil` 等等待辅助必须为模板以避免自身 `std::function` 堆分配）；
     - 所有变长字段（服务名、传输名、方法名、事件名、主题名）均须同时传入 `> 32B` 长字符串绕过全平台 SSO，并完整覆盖：**编解码/路由 + 稳态收发/心跳/续租/TTL 巡检 + 查询即时回播 + 初始快照回调 + 全部状态边沿跃迁回调**，断言分配次数严格为 `0`。对于冷路径注册后投递到 `EventLoop` 的异步初始快照任务（`*SnapshotTask`），须采用 **`EventLoop` 屏障暂停 → 外部完成冷路径注册 → 开启全局 `operator new` 守卫 → 放行屏障** 的测法。
   - **跨进程测试健壮性**：进程就绪同步须用 `pipe` 等显式握手替代固定 `SleepFor`；强杀回收测试须先严格校验全部借用成功并实证目标内存池已 100% 耗尽（杜绝假阳性），子进程须带自退出看门狗防测试异常遗留孤儿进程。
6. **执行自动化红线门禁与独立 Red-Team 自审**：
   - 调用 `verifying-axon-quality` 依次运行 `check_cleanroom.py`、**`check_coding_redlines.py`**（拦截列宽/空白/`static_cast<void>`/缺失 `@return`/死公开类型/热路径动态成员）、**`check_production_resilience.py`**（拦截硬编码池容量/无界抽干循环/单一丢帧桶/缺失降级路径）、CMake 零告警构建与 CTest。
   - 交付人工评审前，**必须拉起独立只读子 Agent（干净上下文）**按 `reviewing-automotive-code` 与 `auditing-sdk-parity-and-resilience` 完成量产 Red-Team 自审，清零全部 P0/P1（Blocker/Warning）。
7. **交付人工评审材料并暂停等待审批**：
   - 向用户提供本批改动的**架构/并发框图（Mermaid）、设计说明、关键风险自查结论与逐行评审导航**，暂停等待用户审批通过后再开启下一批。

## 红线与约束

- **半小时评审量与零空壳硬约束**：单批控制在约 30 分钟可审完的体量；本批无生产消费方的公开类型一律不得提前合入头文件。
- **禁止跨 ABI 边界抛异常与禁止丢弃 `Result`**：公开 `axon::` 接口不得抛异常，内部严禁用 `static_cast<void>` 吞掉 `Result`。
- **禁止隐藏全局状态与反向依赖**：严格遵守 `docs/architecture.md` 的单向依赖矩阵，所有 OS 系统调用隔离在 `axon_osal` / `axon_hal`。

## 参考资料

- 各层 C++ 接口契约与错误处理规范：[references/layer-contracts.md](references/layer-contracts.md)
- 车载 C++/C 编程规范与中文 Doxygen 细则：`docs/coding-standard.md`
