# `axon::osal` 模块详细设计文档

> 目标分层：Phase 1 — 核心基础层（`modules/core/osal`）  
> CMake Target：`axon::osal`（库名 `axon_osal`）  
> 命名空间：`axon::osal`  
> 依赖：`axon::base` 与目标操作系统原生接口（POSIX / QNX / Win32）

---

## 1. 设计目标与职责边界

`axon::osal`（Operating System Abstraction Layer）负责屏蔽 Linux、QNX 与主机开发平台（Windows）之间的操作系统内核 API 差异，为上层 `axon::io`、`axon::comm`、`axon::platform` 等模块提供统一、无异常、RAII 化的系统原语。

- **严格跨平台隔离**：任何 `#ifdef __QNX__`、`#ifdef _WIN32`、`#ifdef __linux__` 或 `<pthread.h>` / `<windows.h>` 系统头必须完全收敛在 `modules/core/osal/src/` 中，公开头文件 `include/axon/osal/` 不泄漏操作系统原生类型或宏污染。
- **确定性与安全**：所有可能失败的系统调用统一映射为 `axon::core::Result<T, axon::core::ErrorCode>`（错误域 `ErrorDomain::kOsal`）；所有线程禁止 `detach()`，析构前自动安全回收；所有超时接口统一采用单调时钟相对超时，不受系统壁钟跳变影响。

---

## 2. 目录与后端隔离结构

```text
modules/core/osal/
├── CMakeLists.txt
├── include/axon/osal/
│   ├── platform.h         # 编译期 OS / 架构探测
│   ├── clock.h            # 单调时钟与睡眠工具
│   ├── sync.h             # Mutex / TimedMutex / RwLock / ConditionVariable
│   ├── thread.h           # RAII Thread（线程名、相对优先级、显式 Join）
│   ├── shared_memory.h    # 跨进程共享内存映射（RAII SharedMemory）
│   ├── ipc_notifier.h     # 跨进程二值事件通知器（RAII CrossProcessNotifier）
│   ├── file.h             # RAII 文件句柄（含断电刷盘 Sync）与路径工具
│   ├── env.h              # 跨平台环境变量读写（AXON_* 契约）
│   └── process.h          # PID / TID 查询与事件化 SIGINT/SIGTERM 优雅停机信号
└── src/
    ├── clock.cpp
    ├── sync.cpp
    ├── thread.cpp
    ├── shared_memory.cpp
    ├── ipc_notifier.cpp
    ├── file.cpp
    ├── env.cpp
    └── process.cpp
```

> 注：`SharedMemory` 与 `CrossProcessNotifier` 属于 OSAL 通用跨进程基础原语，在 `axon::comm` 切换至 `FastDDS` / `Iceoryx` 后仍长期保留，供 Phase 4 `axon::log`（共享内存日志通道）、`axon::datacollect` 及跨进程工具复用；Socket 与 `UniqueFd` 按需在原生网络后端落地时增补。

---

## 3. 公开 C++17 API 契约

### 3.1 平台探测（`platform.h`）
- `enum class OsType : std::uint8_t { kUnknown, kLinux, kQnx, kAndroid, kWindows };`
- `constexpr OsType CurrentOs() noexcept`
- `constexpr std::string_view CurrentOsName() noexcept`

### 3.2 多时钟源、休眠与日历工具（`clock.h`）
- 时间类型：`SteadyTimePoint`、`SystemTimePoint`、`Nanoseconds` / `Microseconds` / `Milliseconds` / `Seconds`
- 时钟源枚举：`enum class ClockId : std::uint8_t { kMonotonic, kRealtime, kBoottime, kMonotonicRaw }`
- 读取与分辨率查询：
  - `MonotonicNow()` / `MonotonicNowNs()`（`CLOCK_MONOTONIC` / QPC）
  - `SystemNow()` / `SystemNowNs()` / `SystemNowMs()`（`CLOCK_REALTIME` / UTC Unix Epoch）
  - `BoottimeNowNs()`（Linux 走 `CLOCK_BOOTTIME` 感知 STR 休眠时长，其他平台回退 `kMonotonic`）
  - `MonotonicRawNowNs()`（Linux 走 `CLOCK_MONOTONIC_RAW`，其他平台回退 `kMonotonic`）
  - `NowNs(ClockId)`、`ClockResolutionNs(ClockId)`
- 休眠原语：
  - `SleepFor(Nanoseconds)`（POSIX/QNX 走 `clock_nanosleep(CLOCK_MONOTONIC, 0)` + `EINTR` 自动重试）
  - `SleepUntil(SteadyTimePoint)`（POSIX/QNX 走 `clock_nanosleep(CLOCK_MONOTONIC, TIMER_ABSTIME)` 消除周期漂移）
- 零堆分配日历与格式化：
  - `CalendarTime`、`ToUtcCalendar(epoch_ns)`、`ToLocalCalendar(epoch_ns)`（线程安全 `gmtime_r`/`localtime_r` 与 `gmtime_s`/`localtime_s`）
  - `FormatIso8601Utc(epoch_ns, Span<char>)`（输出 `YYYY-MM-DDTHH:MM:SS.nnnnnnnnnZ`，无堆分配，直接服务 `axon::log` / `axon::dc`）
- 轻量秒表：`Stopwatch`（`Reset()`、`Elapsed()`、`ElapsedNs()`、`ElapsedUs()`、`ElapsedMs()`）
- 后续演进预留：硬件 PHC / IEEE 802.1AS gPTP 跨域时钟抽象归属 Phase 4 `axon::tsync`；Linux/QNX 目标板交叉编译阶段将在 `sync.cpp` 中为 `ConditionVariable`/`TimedMutex` 显式绑定 `CLOCK_MONOTONIC`（`pthread_condattr_setclock` / `pthread_mutex_timedlock_monotonic`）。

### 3.3 同步原语（`sync.h`）
- `class Mutex : private axon::core::NonMovable`：`Lock()`、`TryLock()`、`Unlock()`
- `class TimedMutex : private axon::core::NonMovable`：`Lock()`、`TryLock()`、`TryLockFor(Milliseconds)`、`Unlock()`
- `template <typename Lockable> class LockGuard` / `class UniqueLock`（RAII 锁守卫）
- `class ConditionVariable : private axon::core::NonMovable`：
  - `NotifyOne()`、`NotifyAll()`
  - `Wait(UniqueLock&, Predicate)`
  - `WaitFor(UniqueLock&, Milliseconds, Predicate) -> bool`（相对单调超时）

### 3.4 线程封装（`thread.h`）
- `struct ThreadConfig { std::string_view name{}; std::int32_t priority{0}; };`
- `class Thread : private axon::core::NonCopyable`：
  - `[[nodiscard]] axon::core::Result<void> Start(const ThreadConfig& config, std::function<void()> entry) noexcept;`
  - `void Join() noexcept;`
  - `[[nodiscard]] bool Joinable() const noexcept;`
  - `~Thread() noexcept`：若仍 `Joinable()` 则自动 `Join()`，严禁 `detach()`。
- `void SetCurrentThreadName(std::string_view name) noexcept`（Linux/QNX `pthread_setname_np`；Windows `SetThreadDescription`）。

### 3.5 跨进程共享内存（`shared_memory.h`）
- `enum class ShmOpenMode : std::uint8_t { kCreateOrOpen, kOpenExisting };`
- `class SharedMemory : private axon::core::NonCopyable`：
  - `[[nodiscard]] static Result<SharedMemory> Open(std::string_view name, std::size_t size, ShmOpenMode mode) noexcept;`
  - `[[nodiscard]] static Result<void> Unlink(std::string_view name) noexcept;`
  - `[[nodiscard]] axon::core::ByteSpan View() noexcept;`
  - `[[nodiscard]] axon::core::ConstByteSpan View() const noexcept;`
  - `void Close() noexcept;`（析构自动释放映射与系统句柄）。

### 3.6 文件与路径操作（`file.h`）
- `class File : private axon::core::NonCopyable`：`Open`、`Read`、`Write`、`WriteAll`、`Seek`、`Size`、`Sync`（`fsync`/`FlushFileBuffers`）、`Close`。
- 工具函数：`FileExists`、`RemoveFile`、`CreateDirectories`。

### 3.7 环境变量与进程信号（`env.h` / `process.h`）
- `GetEnv`、`GetEnvOr`、`SetEnv`、`UnsetEnv`
- `CurrentPid`、`CurrentTid`、`InstallShutdownSignalHandler`、`IsShutdownRequested`、`RequestShutdown`、`ResetShutdownRequest`

---

## 4. 线程模型与内存所有权

- **无隐藏全局状态**：所有同步原语、线程与共享内存对象均由调用方显式管理生命周期。
- **句柄所有权**：`SharedMemory` 独占内核句柄与虚拟内存映射，仅支持移动语义，析构时确定性解除映射并关闭句柄。
- **异常隔离**：底层 `std::thread` 构造或 `std::function` 捕获可能抛出 `std::system_error` / `std::bad_alloc` 时，必须在 `.cpp` 实现边界 `try/catch` 捕获并转换为 `ErrorCode`。

---

## 5. 单元测试验证矩阵

| 测试项 | 覆盖场景 |
| :--- | :--- |
| 平台与时钟 | `CurrentOs()` 非未知、`MonotonicNowNs()` 单调递增、`SleepFor()` 耗时下界校验 |
| 同步原语 | `Mutex` 多线程互斥累加、`TimedMutex::TryLockFor()` 超时返回 `false`、`ConditionVariable::WaitFor()` 唤醒与超时路径 |
| 线程生命周期 | 带线程名启动、正常 `Join()`、重复 `Start()` 返回 `kAlreadyExists`、析构自动安全回收 |
| 共享内存 | `CreateOrOpen` 写入 + `OpenExisting` 跨句柄读取一致性校验、非法参数（空名/0 字节）返回 `kInvalidArgument`、`Unlink` 清理 |
