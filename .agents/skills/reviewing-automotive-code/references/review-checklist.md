# AxonRT 车载中间件 Code Review 专项清单

评审时逐条核查，并按 **Blocker / Warning / Suggestion** 标注严重级别。

## 1. 架构、分层与零空壳符号合规（Blocker 级）
- [ ] 是否严格遵守单向依赖（`soa -> platform/comm -> serde -> io -> osal -> base`），无跨层包含具体传输后端或 OS 原生头文件？
- [ ] 是否零洁净室违规（无原厂标识、专有宏/枚举/配置名）？
- [ ] **公开符号生产消费矩阵（强制逐项盘点）**：列出 `include/axon/<module>/**` 中每一个公开 `struct`、`class`、`enum` 及配置结构体字段，核实其在 `src/` 生产代码中均具备真实读写消费路径（**仅在 `tests/` 构造不算消费**；分批交付未消费类型必须暂缓合入）；同步排查内部**只写不读的统计字段**、**恒定不变的内部布尔分支参数**与**未调用 `shared_from_this()` 的冗余基类继承**。
- [ ] `docs/modules/<module>.md` 中的目录树、分批落地状态说明、状态机迁移路径、环境变量状态、错误码枚举（禁止引用不存在的枚举如 `kUnsupported`）与公开 API 签名是否与当前代码 100% 一致？
- [ ] **Conan / CMake 与目标平台实跑证据（Blocker 级）**：`conanfile.py` 是否未擅改既有选项名且不含当前阶段无消费方的冗余选项、不兼容 OS 的 `validate()` 分支是否真实可达、配置模板（如 `roudi_config.toml`）是否同时接入 CMake `install()` 与测试真实加载？凡含平台条件编译的主路径代码（如 Linux/QNX `AXON_WITH_ICEORYX`），是否已附上**目标平台真实编译 + 全量 `ctest` 通过日志**（严禁以“仅编译通过”或“本机未运行”放行合并）？

## 2. 错误处理与异常安全（Blocker 级）
- [ ] 核心库公开 API 是否全部标记 `noexcept` 并返回 `[[nodiscard]] axon::core::Result<T, ErrorCode>`？
- [ ] **零 `Result` 丢弃核查**：全模块 `src/` 与头文件中是否 **0 处**用 `static_cast<void>(...)` 或 `(void)...` 丢弃 `Result` / `ErrorCode` 返回值？（前置必成功调用须用 `AXON_ASSERT(res.HasValue())` 或带预期状态码断言的 `*Checked` 封装）。
- [ ] `noexcept` 边界与外部用户回调调用点是否完整隔离了 `std::bad_alloc` 及意外异常，且 `std::bad_alloc` 统一映射为 `StatusCode::kInternalError`（非 `kBufferTooSmall`）并与 `@return` 一致？
- [ ] **三方库 FATAL/阻塞与跨后端归属安全（Blocker 级）**：三方库在守护进程缺失、非法标识符（如 `/leading_slash`）或端口超限时是否均已前置拦截并返回 `Result`（无 60s 长阻塞、无 `std::terminate`、无向守护进程发未知心跳包引发 WARN 日志）？跨后端不透明指针（如 `LoanedBuffer::OwnerPtr()`）是否先以原始 `const void*` 在本实例缓存中核验归属再转型（严禁先 `static_cast` 再读成员引发 UB）？

## 3. 内存与热路径全尺寸零堆确定性（Blocker 级）
- [ ] 是否完全避免裸 `new`/`delete`、`malloc`/`free`？
- [ ] **类型成员表审计（强制）**：逐一列出所有协议视图、**回调交付视图（`*View`）**、收发帧、**所有预分配查找/缓存/租约/派发表槽位（强制命名 `*Slot`，禁止借 `*Entry`/`*Record`/`*Item` 绕过门禁；拥有型智能指针须拆至并行定长 `*_owners` 数组）**、定时器与异步投递任务体，确认其**完全不含** `std::string`、`std::vector`、`std::map`、`std::deque`、**`std::function`**、`std::shared_ptr`，且紧跟 `static_assert(std::is_trivially_copyable_v<T>)`（**严禁接受代码注释自行豁免**）。
- [ ] **跨标准库 SBO 与容器陷阱核查**：热路径投递至 `std::function`（`EventLoop::Post` / `ThreadPool::Submit` / `ScheduleOnce`）的 Lambda 是否同时断言 `sizeof(cb) <= sizeof(void*) * 2U` 与 `std::is_trivially_copyable_v<decltype(cb)>`（严禁捕获 `std::shared_ptr`/`std::weak_ptr`，在 `libstdc++` 下必定堆分配）？事件循环/收包循环与热路径队列是否杜绝了 `std::deque`（`libstdc++` 默认构造即分配 512B Map）？
- [ ] **零堆声明 ↔ 单测 1:1 对齐**：逐一核对文件头与方法 Doxygen 中宣称“零堆”的 API，确认每个宣称均无含 `std::function` 的控制面异步入口混写其中，且在 `operator new == 0` 单测中有对应断言；非零堆异步 API 须显式声明允许闭包堆分配。
- [ ] **回调分派零堆核查**：初始快照交付与状态迁移回调是否通过只读 `*View`（指向栈/定长槽）传递，完全无 `std::string::assign` 或临时持有型对象拷贝？
- [ ] **零堆单测无盲区核查**：`operator new` 守卫是否重载了全部 6 种 `operator new`（含 `new[]` 与 C++17 对齐 `new`）并使用**全局全线程计数器**覆盖 TX + 接收/派发线程 + `EventLoop`/`ThreadPool` + `Stop()`（`WaitUntil` 等辅助须为模板），对全部变长字段同时使用 `> 32B` 长字符串绕过 SSO，完整包裹**稳态收发/心跳/续租/巡检 + 查询回播 + 初始快照回调（含 `EventLoop` 屏障） + 全部状态跃迁回调**？

## 4. 并发、ABA 与生命周期安全（Blocker 级）
- [ ] 是否禁止 `std::thread::detach()` 与 `SleepFor` 空闲轮询？析构前是否确定性 `Stop()` 并排空在途回调？
- [ ] 是否严格在**释放内部锁之后**才执行外部用户回调、`Publish()` 与 `CancelTimer()`？多级锁序是否严格有向无环？
- [ ] **高频并发陷阱专项核查**：
  - 严禁在触发中间用户回调之前提前递增后续回调的 `inflight` 计数或预快照回调（防止中间回调内自重入 `Stop()` / 清除回调导致永久自死锁或旧回调 UAF）；
  - 经 `void* user_data` 进入的静态桥接回调（`*Static`）必须在入口立即以 `shared_from_this()` 钉住强引用，防止自重入 `Stop()` + 并发析构导致 `drain_cv.NotifyAll()` UAF；
  - 回调清除/替换的排空条件必须为 `cb.IsValid() || inflight > self`（不可仅判 `had_prev`），防止自重入清除或双线程并发清除绕过等待引发 `user_data` UAF；
  - 跨线程并发读（如 `Publish()`/`IsReady()`）的 `std::weak_ptr` 成员在 `Stop()` 中严禁 `reset()`（防标准数据竞争，改以原子状态位阻断）；
  - **严禁持路由/操作互斥锁同步等待后台接收线程回复**（防止 `rx` 线程内联回调重入 `Subscribe`/`Unsubscribe` 触发确定性 AB-BA 死锁）；`kInline` 回调内若无法同步完成新主题绑定须明确返回 `kInvalidArgument`，禁止静默异步失败；
  - 线程局部自重入检测必须使用栈链表 `thread_local Scope*` 并按具体实例/池指针精确比对（禁止单指针覆盖或跨实例误判）；`Start()` 不可吞掉启动并发的 `RequestStopAsync()`，`Stop()` 须置停机标志阻断并发缓存懒创建。
- [ ] 定长预分配槽位表在注销后复用时，是否通过 `(slot_index, monotonic_handle)` 双键免疫 ABA？栈分批游标在 `batch.Full()` 截断续批时，是否避免了跳过槽位、重复通知或**重复累加诊断计数器**？
- [ ] 是否支持在回调内部自重入调用 `Stop*()` 而不自死锁，且并发 `Stop()` + `Stop*()` 均同步阻塞至在途慢回调退出（零 UAF）？

## 5. 类型安全、格式与 MISRA 核心规则（Warning / Blocker）
- [ ] 协议、内部状态与循环计数器是否统一使用 `<cstdint>` / `std::size_t` 定宽类型（无裸 `int` 混用、无有符号/无符号隐式混算、无 C 风格强转）？
- [ ] `reinterpret_cast` 是否附带中文对齐与别名安全性注释？所有分支是否带 `{}`，`switch` 是否含 `default:`？
- [ ] 所有文件是否严格满足 `.clang-format`：**行宽 `<= 100` 列**、4 空格无 Tab、**0 行尾空白**、Doxygen 多行段落 ` * ` 对齐？

## 6. Doxygen 文档严格完整性与测试质量（Warning）
- [ ] `modules/` 与 `runtime/` 下所有公开头文件（`include/axon/**`）及 `src/**` 中所有内部头文件函数、匿名命名空间辅助函数、`.cpp` 内定义类方法及未在头文件文档化的私有实现函数（**含单行 `constexpr` 内联方法、比较运算符与移动构造/赋值**）是否都具备 `@file`、`@brief`、`@tparam`（如有模板参数）、逐名匹配的 `@param`（如有入参）与 `@return`（如非 `void`）？
- [ ] 非拥有回调描述符与 `*View` 只读视图是否在头文件 `@warning` 中清晰声明了 `user_data` 存活契约与视图同步生命周期边界？

## 7. 双参考基线功能完整性与生产级系统韧性（Blocker 级，联动 `auditing-sdk-parity-and-resilience`）
- [ ] **双基线零静默删减与诚实对齐**：模块设计文档是否附带《能力对照矩阵》，未实现子项是否诚实标为 `部分对齐` 并列明缺口（严禁夸大为 `完整对齐`），且已全文检索清零已删常量与跨章节矛盾？
- [ ] **整模块门禁与兄弟实现一致**：是否对**整模块目录**（`modules/<module>`，禁单文件绕过）通过 `check_production_resilience.py`？修改公共契约（如 `CommMetrics`）时，是否已同步审计同接口全部兄弟实现（如 `InProc` + `Iceoryx`）及聚合中心的恒等式与 `high_watermark` 聚合语义？
- [ ] **配置物理边界与启动 Fail-Fast**：池容量、超时上限、健康巡检下限（`>= 100ms` 防空转）是否均已校验？可置零覆写项是否用显式 `override_*` 消除“0=继承”歧义？热路径依赖的预分配缓冲是否在 `Start()` 同步分配并 Fail-Fast（禁止后台线程 `catch(...)` 吞异常后 0 容量静默丢帧）？
- [ ] **Red-Team 反向攻防（专防面向门禁假实现）**：
  - **最坏背压阻塞时长**：`kBlockWithTimeout` 在单线程 `RxLoop`/`EventLoop` 多订阅者扇出时是否具备单帧总等待预算 + 首次超时止损（严禁乘法放大卡死接收线程）？
  - **降级恢复真伪**：`kDegraded` 是否避免了“未重建失效端口就假翻回 `kReady`”？
  - **条件编译测试盲区**：跨平台配置校验等纯逻辑用例是否严禁放在 `#if !defined(AXON_WITH_*)` 分支内导致目标平台零覆盖？
- [ ] **公平调度与协议语义一致**：单接收线程/事件循环是否具备每通道单轮最大批处理预算（杜绝 `while(TakeSample())` 无上限抽干队头阻塞）？带服务发现的传输后端是否支持预热注册且避免热路径懒创建 + LRU 淘汰及跨通道全局锁争用？
