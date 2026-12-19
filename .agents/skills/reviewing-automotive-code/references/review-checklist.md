# AxonRT 车载中间件 Code Review 专项清单

评审时逐类核查，并按 **Blocker / Warning / Suggestion** 标注严重级别。

## 1. 架构与分层合规（Blocker 级）
- [ ] 是否严格遵守单向依赖（`soa -> platform/comm -> serde -> io -> osal -> base`）？
- [ ] 是否存在直接包含传输后端或 OS 原生头文件的越界行为？
- [ ] 是否触发洁净室红线（原厂标识、专有宏/枚举/配置名）？

## 2. 错误处理与异常安全（Blocker 级）
- [ ] 核心库公开 API 是否全部无异常并返回 `[[nodiscard]] axon::core::Result<T, ErrorCode>`？
- [ ] 调用方是否显式处理了每个 `Result` / 系统调用返回值？
- [ ] 第三方适配器边界是否拦截了所有可能抛出的异常并转换为 `ErrorCode`？

## 3. 内存与实时确定性（Blocker / Warning）
- [ ] 是否完全避免裸 `new`/`delete`、`malloc`/`free`？
- [ ] **类型成员表审计（强制）**：逐一列出本次新增/修改的 `struct`/`class` 及其调用路径归属（控制面 vs 热路径/协议/收发/定时）；协议视图、内部槽位、定时器任务体是否**完全不含** `std::string`/`std::vector`/`std::map`/`std::function`，且附 `static_assert(std::is_trivially_copyable_v<T>)`？
- [ ] 通信收发、编解码、心跳/巡检、回调分发等热路径是否存在隐式堆分配（如临时 `std::string`、`std::vector` 扩容、`std::function` 大捕获对象、或寄望 15B SSO）？单测是否用 `operator new` 计数守卫 + `> 32B` 字符串验证 0 堆分配？
- [ ] 缓冲区读写是否全部具备显式长度与边界校验？

## 4. 并发与生命周期安全（Blocker 级）
- [ ] 是否存在 `std::thread::detach()`？析构前是否保证 `Stop()` 并 `join()`？
- [ ] 是否存在持锁状态下执行外部回调（可能引发死锁或优先级反转）？
- [ ] 多把锁的获取顺序是否全局一致？共享状态原子操作内存序是否正确？

## 5. 类型安全与 MISRA C++/C 核心规则（Warning / Blocker）
- [ ] 协议与跨进程结构体是否统一使用定宽整数（`std::uint32_t` 等）？
- [ ] 是否存在 C 风格强转、有符号/无符号混算或隐式窄化转换？
- [ ] 变量/成员是否全部初始化？`switch` 是否有 `default:`？C 边界是否禁用 `strcpy`/`sprintf`？

## 6. 测试与可维护性（Warning / Suggestion）
- [ ] 是否补充了覆盖正常路径、超时/错误路径及并发启停的单元测试？
- [ ] 公开头文件（`include/axon/**`）是否全部包含规范的**中文 Doxygen 注释**（`@file`、`@brief`、`@tparam`/`@param`/`@return` 及线程安全/所有权 `@note`）？
- [ ] 若变更涉及目录或公共接口，是否同步更新了 `docs/` 架构或模块文档？
