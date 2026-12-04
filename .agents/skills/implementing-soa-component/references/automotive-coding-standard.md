# AxonRT 车载 C++/C 编程规范与 AUTOSAR AP 对齐细则

本参考文档面向 `modules/` 与 `runtime/` 核心代码，汇总了 **AUTOSAR AP 架构对齐** 以及 **MISRA C++:2023 / AUTOSAR C++14 / MISRA C:2012** 核心安全子集的落地细则。

## 1. AUTOSAR AP 对齐清单

| 维度 | AUTOSAR AP 范式 | AxonRT 落地方式 |
| :--- | :--- | :--- |
| 错误处理 | `Result<T, E>` + `ErrorDomain` + `ErrorCode` | `axon::core::Result<T, ErrorCode>`（标有 `[[nodiscard]]`） |
| 服务通信 | Proxy / Skeleton、Method / Event / Field、SD | `axon::soa` 提供强类型 Proxy/Skeleton 基类与 `ServiceManager` |
| 执行管理 | Application State + Execution Manifest | `axon::soa` / `axon_app` 提供生命周期状态机与 JSON/YAML Manifest |
| 诊断日志 | DLT（AppId / CtxId / LogLevel） | `axon::log` 提供结构化日志接口，后端可插拔 DLT 适配器 |
| 身份鉴权 | IAM 策略拦截 | `axon::iam` + `axon::soa::IAuthInterceptor` 拦截链 |
| 时钟同步 | gPTP / StbM 同步时间源 | `axon::tsync` 提供单调时钟与全局同步时钟抽象 |

## 2. 核心 C++17 安全规则（MISRA C++:2023 / AUTOSAR C++14 子集）

### 2.1 错误与异常
- **强制**：核心库公开函数不得抛出 C++ 异常，统一返回 `axon::core::Result<T, ErrorCode>`。
- **强制**：调用返回 `Result` 或 `ErrorCode` 的函数时必须显式检查，不得丢弃返回值。
- **适配器边界**：调用第三方库（可能抛异常）时，必须在适配器 `.cpp` 内部 `try { ... } catch (...)` 并转换为对应的 `ErrorCode`。

### 2.2 内存与对象生命周期
- **禁止**裸 `new` / `delete`、`malloc` / `free`；所有资源必须由 RAII 对象持有。
- **热路径零隐式分配**：`Encode`/`Decode`、消息发送、回调分发路径中不得隐式构造 `std::string` 或扩容 `std::vector`，优先使用调用方传入的固定缓冲区或预分配对象池。
- **显式所有权**：类若管理独占资源，显式 `= delete` 拷贝构造与拷贝赋值，按需提供移动语义（遵循 Rule of Five / Rule of Zero）。

### 2.3 类型安全与控制流
- 协议与跨进程结构体统一使用 `<cstdint>` 定宽类型（`std::uint8_t`、`std::uint16_t`、`std::uint32_t`、`std::uint64_t` 等）。
- 禁止 C 风格强转 `(int)x`；统一使用 `static_cast` / `reinterpret_cast`，使用 `reinterpret_cast` 时必须附注释说明内存对齐与别名安全性。
- 禁止隐式有符号/无符号整数比较与算术混算。
- 所有 `if`/`else`/`for`/`while` 语句体必须使用花括号 `{}`；`switch` 必须包含 `default:` 分支；所有成员变量与局部变量声明时初始化。

### 2.4 并发与实时确定性
- 严禁调用 `std::thread::detach()`；所有工作线程必须在组件 `Stop()` 或析构中显式唤醒并 `join()`。
- 锁的持有范围最小化，禁止在持锁状态下调用外部用户回调（防死锁与优先级反转）。

## 3. C 语言边界安全规则（MISRA C:2012 子集，适用于 `axon_osal` / `axon_hal`）

- 必须检查所有 POSIX / QNX 系统调用（`open`、`mmap`、`shm_open`、`pthread_*`、`socket`、`ioctl`）的返回值与 `errno`。
- 禁用不安全字符串/内存函数：`strcpy`、`strcat`、`sprintf`、`gets`、`scanf("%s")`；统一使用 `snprintf`、`memcpy`（调用前校验目标容量与非空指针）。
- 禁止用宏定义常量或带副作用的类函数宏，改用 `constexpr` 或 `static inline` 函数。

## 4. 注释与 Doxygen 文档规范（中文）

- **统一使用中文**：所有文档注释与代码说明均使用简体中文（技术专有名词、类型名、参数名与 Doxygen 命令保持英文）。
- **强制覆盖范围**：`modules/` 与 `runtime/` 下所有公开头文件（`include/axon/**`）必须具备完整的 Doxygen 注释：
  - **文件头**：使用 `@file` 与 `@brief` 说明文件职责。
  - **类 / 结构体 / 枚举 / 常量**：使用 `@brief` 说明用途；枚举值与公开成员变量使用 `///` 或 `///<` 注释。
  - **公开函数 / 方法**：使用 `@brief`、`@tparam`（如有模板参数）、`@param`（如有入参）、`@return`（如有返回值，须说明关键错误码语义）；涉及线程安全、所有权转移或热路径约束时，使用 `@note` 或 `@warning` 显式标注。
- **实现文件注释**：`.cpp` 内部避免逐行复述代码，重点在并发锁序、内存对齐、状态机迁移、协议字段偏移及非直观边界条件处补充中文说明。
- **标准示例**：

```cpp
/**
 * @file sample.hpp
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
