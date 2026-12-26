# AxonRT 车载 C++/C 编程规范与 AUTOSAR AP 对齐细则

> 本文档为 AxonRT 全仓库的**唯一编码规范来源（Single Source of Truth）**。  
> 分级执行策略：核心运行库（`modules/`、`runtime/`）严格遵循 **MISRA C++:2023 / AUTOSAR C++14 / MISRA C:2012 核心安全子集**；单元测试、示例与第三方适配器（`tests/`、`examples/`、`tools/`）允许在边界处适当放宽。

---

## 1. AUTOSAR AP 架构对齐原则

- **架构范式强对齐**：SOA（Proxy / Skeleton、Method / Event / Field、Service Discovery）、无异常核心返回类型（`Result<T, E>` / `ErrorDomain`）、应用生命周期管理（Execution Manifest）、DLT 日志、IAM 鉴权、gPTP 时钟同步均对标 AUTOSAR Adaptive Platform 的工程范式。
- **内核命名空间解耦**：核心库统一使用现代 C++17 的 `axon::*` 命名空间，不直接硬绑定标准外部命名空间；如需兼容 AP 生态，通过独立的可选适配模块（如 `axon_ap_compat`）在上层桥接。

| 维度 | AUTOSAR AP 范式 | AxonRT 落地方式 |
| :--- | :--- | :--- |
| 错误处理 | `Result<T, E>` + `ErrorDomain` + `ErrorCode` | `axon::core::Result<T, ErrorCode>`（标有 `[[nodiscard]]`） |
| 服务通信 | Proxy / Skeleton、Method / Event / Field、SD | `axon::soa` 提供强类型 Proxy/Skeleton 基类与 `ServiceManager` |
| 执行管理 | Application State + Execution Manifest | `axon::soa` / `axon_app` 提供生命周期状态机与 JSON/YAML Manifest |
| 诊断日志 | DLT（AppId / CtxId / LogLevel） | `axon::log` 提供结构化日志接口，后端可插拔 DLT 适配器 |
| 身份鉴权 | IAM 策略拦截 | `axon::iam` + `axon::soa::IAuthInterceptor` 拦截链 |
| 时钟同步 | gPTP / StbM 同步时间源 | `axon::tsync` 提供单调时钟与全局同步时钟抽象 |

---

## 2. 核心 C++17 安全规则（MISRA C++:2023 / AUTOSAR C++14 子集）

### 2.1 错误与异常
- **强制**：核心库公开函数不得抛出 C++ 异常，统一返回 `[[nodiscard]] axon::core::Result<T, ErrorCode>`，并对 `-fno-exceptions` / `-fno-rtti` 保持友好。
- **强制**：调用返回 `Result` 或 `ErrorCode` 的函数时必须显式检查，不得丢弃返回值；**严禁**使用 `static_cast<void>(...)` 或 `(void)...` 静默压制 `[[nodiscard]]` 告警。前置条件已保证必成功的调用须使用 `AXON_ASSERT(res.HasValue())`（或封装 `*Checked` 辅助函数显式断言唯一允许的预期状态码，如停机竞态下的 `kNotFound`）。
- **适配器边界**：调用第三方库（可能抛异常）时，必须在适配器 `.cpp` 内部 `try { ... } catch (...)` 并转换为对应的 `ErrorCode`。

### 2.2 内存与对象生命周期
- **禁止**裸 `new` / `delete`、`malloc` / `free`；所有资源（内存、锁、FD、线程）必须由 RAII 对象持有。
- **热路径零堆分配（类型级 + 运行期双门禁）**：
  - **路径覆盖**：所有高频与周期路径（`Encode`/`Decode`、消息收发、心跳/巡检定时器、查询回播、路由拼接、表查询/续租、**初始快照及状态跃迁回调分发**）均视为热路径，不得因“属于控制面”或“短串走 SSO”而豁免。
  - **结构体成员硬禁令**：协议视图、**回调交付视图（`*View`）**、收发帧、预分配表槽位（`*Slot`）、定时器/异步投递任务体等热路径结构体**严禁持有拥有型动态成员**（`std::string`、`std::vector`、`std::map`、`std::function`、`std::shared_ptr`），必须改用 `std::string_view`、`axon::core::Span`、定长字符槽、`axon::core::StaticVector<T, N>`、**非拥有回调描述符 `{fn_ptr, void* user_data}`** 或 `<= 16B` 平凡 SBO 任务体，并紧跟 `static_assert(std::is_trivially_copyable_v<T>)` 在编译期锁死。**严禁在代码注释中自行宣布豁免动态成员**；任何例外必须经用户评审明确批准并写入本规范。
  - **正式明确的非拥有弱引用路由例外**：供 `<= 16B` 平凡 SBO `EventLoop` 任务体寻址运行期对象的进程级定长弱引用路由表条目（如 `TimerRegistry::Entry`、`ProxyRegistry::Entry`）允许持有非拥有 `std::weak_ptr<Impl>`（运行期查找仅做原子引用计数加减、0 次堆分配，用于防滞留异步任务 UAF）；同样，与平凡查找槽位 `*Slot` 按同下标分离的独立定长拥有数组（如 `std::array<std::shared_ptr<T>, N>`）仅负责对象生命周期托管，不参与热路径槽位拷贝。
  - **禁止动态扩容回退**：热路径不得隐式构造临时 `std::string`（含回调快照 `std::string::assign`）或触发 `std::vector` 扩容；所有定长容器与槽位表必须在 `Start()`/初始化期一次性预分配完成。
  - **单测机械验证**：宣称热路径零堆的组件，单元测试必须使用 `operator new` 计数守卫（所有变长名称/传输名字段均传入 `> 32B` 长字符串绕过全平台 SSO），**同时覆盖稳态心跳/续租/巡检、查询回播、初始快照回调与全部状态边沿跃迁回调**，断言堆分配次数严格为 `0`。
- **显式所有权**：类若管理独占资源，显式 `= delete` 拷贝构造与拷贝赋值，按需提供移动语义（遵循 Rule of Five / Rule of Zero）。

### 2.3 类型安全与控制流
- 协议与跨进程结构体统一使用 `<cstdint>` 定宽类型（`std::uint8_t`、`std::uint16_t`、`std::uint32_t`、`std::uint64_t` 等）。
- 禁止 C 风格强转 `(int)x`；统一使用 `static_cast` / `reinterpret_cast`，使用 `reinterpret_cast` 时必须附中文注释说明内存对齐与别名安全性。
- 禁止隐式有符号/无符号整数比较与算术混算；核心库循环下标与重试计数优先统一使用 `std::size_t` 或 `<cstdint>` 定宽无符号整型（如 `std::uint32_t`），避免混入裸 `int`。
- 所有 `if`/`else`/`for`/`while` 语句体必须使用花括号 `{}`；`switch` 必须包含 `default:` 分支；所有成员变量与局部变量声明时初始化；缓冲区访问必须显式校验长度。

### 2.4 并发与实时确定性
- 严禁调用 `std::thread::detach()` 产生孤儿线程；所有工作线程必须在组件 `Stop()` 或析构中显式唤醒、排空并 `join()`。
- 锁的持有范围最小化，禁止在持锁状态下调用外部用户回调（防死锁与优先级反转）。
- **禁止空闲定时轮询**：后台收包/等待线程禁止以 `SleepFor` 周期空转，必须使用内核事件/信号量/futex 阻塞唤醒（或“短自旋 + 按需内核唤醒”），保证空闲 0% CPU 与微秒级响应。
- **禁止“首期凑合”妥协**：底层缺失跨平台同步或内存原语时，必须先下沉补齐 `axon::base` / `axon::osal`，禁止在上层引入临时轮询、多余 `memcpy` 或大包退化动态堆分配。

### 2.5 头文件、宏与静态门禁
- 禁止用宏定义常量或带副作用的类函数宏，改用 `constexpr` 或 `inline` 函数。
- **头文件命名与纪律**：按车规 C/C++ 工程习惯，所有公开与内部头文件统一使用 **`.h`** 后缀（禁止使用 `.hpp`）；头文件统一使用 `#pragma once` 且保证自包含，禁止在头文件中出现 `using namespace`。
- 代码格式以根目录 `.clang-format`（`ColumnLimit: 100`、4 空格无 Tab、零行尾空白）为准，静态检查以 `.clang-tidy`、`check_coding_redlines.py` 与编译器高严格告警（零 Warning）为准。
- **分批交付零死符号**：分阶段实现模块时，公开头文件（`include/axon/**`）仅允许合入当批 `src/` 生产代码已真实消费的类型、枚举与配置字段（仅单测构造不算消费），未实现批次的公开类型须暂缓合入并在模块文档中标注分批状态。

---

## 3. C 语言边界安全规则（MISRA C:2012 子集，适用于 `axon_osal` / `axon_hal`）

- 必须检查所有 POSIX / QNX 系统调用（`open`、`mmap`、`shm_open`、`pthread_*`、`socket`、`ioctl`）的返回值与 `errno`。
- 禁用不安全字符串/内存函数：`strcpy`、`strcat`、`sprintf`、`gets`、`scanf("%s")`；统一使用 `snprintf`、`memcpy`（调用前校验目标容量与非空指针）。
- 严禁未判空解引用。

---

## 4. 注释与 Doxygen 文档规范（中文）

- **统一使用中文**：所有文档注释与代码说明均使用简体中文（技术专有名词、类型名、参数名与 Doxygen 命令保持英文）。
- **强制覆盖范围**：`modules/` 与 `runtime/` 下**所有公开头文件（`include/axon/**`）及实现文件/内部头文件（`src/**`）**均须具备规范完整的 Doxygen 注释：
  - **文件头**：所有 `.h`/`.cpp`/`.c` 文件顶部使用 `@file` 与 `@brief` 说明文件职责。
  - **类 / 结构体 / 枚举 / 常量**：使用 `@brief` 说明用途（模板类/结构体补充 `@tparam`）；枚举值与公开成员变量使用 `///` 或 `///<` 注释。
  - **函数 / 方法 / 构造 / 运算符**：公开头文件中的全部公开接口，以及 `src/` 中定义的所有内部头文件函数、匿名命名空间/静态辅助函数、`.cpp` 内部类（如 `*Transport`、`*::Impl`）成员方法、以及未在头文件文档化的私有实现函数，均必须包含 `@brief`、`@tparam`（如有模板参数）、逐名匹配的 `@param`（如有入参）、`@return`（如有返回值，须说明布尔条件或关键错误码语义）；涉及线程安全、所有权转移、非拥有视图生命周期或热路径约束时，使用 `@note` 或 `@warning` 显式标注。
  - **避免跨文件重复文档**：已在 `include/axon/**` 公开头文件中完整写过 Doxygen 的类成员函数或自由函数，其 `.cpp` 类外定义处不再重复堆砌 `@param`/`@return`（防止 Doxygen `WARN_IF_DOC_ERROR` 报重复参数文档），在实现体内部按需补充锁序、内存对齐、状态机迁移与非直观边界条件的中文说明即可。
- **标准示例**：

```cpp
/**
 * @file sample.h
 * @brief 示例接口声明。
 */

/**
 * @brief 向目标通道发送一帧定长数据。
 *
 * @param payload 待发送的只读字节视图，不能为空。
 * @return 成功返回 `Result<void>::Ok()`；缓冲区不足或通道未就绪时返回对应 `ErrorCode`。
 * @note 线程安全，热路径无隐式堆内存分配。
 */
[[nodiscard]] axon::core::Result<void> Send(Span<const std::uint8_t> payload) noexcept;
```
