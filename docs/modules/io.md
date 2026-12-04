# `axon::io` 模块详细设计文档

> 目标分层：Phase 1 — 核心基础层（`modules/core/io`）  
> CMake Target：`axon::io`（库名 `axon_io`）  
> 命名空间：`axon::io`  
> 依赖：`axon::base`、`axon::osal`

---

## 1. 设计目标与职责边界

`axon::io` 为 AxonRT 上层通信、SOA 服务调度与平台守护服务提供统一的异步事件循环、高精度定时调度与优先级线程池能力。

- **跨平台零系统头泄漏**：完全基于 `axon::osal` 同步与线程原语实现，不直接调用操作系统原生 API。
- **并发与生命周期安全**：
  - 所有外部回调**严禁在持锁状态下执行**，彻底规避持锁回调导致的死锁与优先级反转。
  - 所有定时器句柄携带**代际编号（`TimerHandle`）**，防止已取消或已回收的旧句柄误删新注册定时任务。
  - 所有后台工作线程在 `Stop()` 与析构时显式唤醒、排空并 `Join()`，确保确定性退出。

---

## 2. 目录结构

```text
modules/core/io/
├── CMakeLists.txt
├── include/axon/io/
│   ├── timer_handle.h     # 代际定时器句柄定义
│   ├── event_loop.h       # 单线程异步事件循环 + 单次/周期定时调度
│   └── thread_pool.h      # 支持任务优先级的确定性线程池
└── src/
    ├── event_loop.cpp       # EventLoop 调度、跨线程投递与定时器管理实现
    └── thread_pool.cpp      # ThreadPool 优先级队列、工作线程与优雅停机实现
```

---

## 3. 公开 C++17 API 契约

### 3.1 定时器句柄（`timer_handle.h`）
- `struct TimerHandle { std::uint64_t id{0U}; std::uint32_t generation{0U}; bool Valid() const noexcept; };`
- 通过单调递增的 `id` 与 `generation` 唯一标识一次定时注册，避免悬垂句柄误取消。

### 3.2 事件循环与定时器（`event_loop.h`）
- `using Task = std::function<void()>;`
- `class EventLoop : private axon::core::NonMovable`：
  - `[[nodiscard]] axon::core::Result<void> Start(std::string_view thread_name = "axon_io_loop") noexcept;`
  - `void Stop() noexcept;`（幂等、可重入，停止接收新任务并在后台线程退出后 `Join()`）
  - `[[nodiscard]] bool IsRunning() const noexcept;`
  - `[[nodiscard]] axon::core::Result<void> Post(Task task) noexcept;`（跨线程安全投递即时任务并立即唤醒循环）
  - `[[nodiscard]] axon::core::Result<TimerHandle> ScheduleOnce(axon::osal::Nanoseconds delay, Task task) noexcept;`
  - `[[nodiscard]] axon::core::Result<TimerHandle> SchedulePeriodic(axon::osal::Nanoseconds interval, Task task) noexcept;`
  - `[[nodiscard]] axon::core::Result<void> CancelTimer(TimerHandle handle) noexcept;`

### 3.3 优先级线程池（`thread_pool.h`）
- `enum class TaskPriority : std::uint8_t { kCritical = 0, kHigh = 1, kNormal = 2, kLow = 3 };`（数值越小优先级越高）
- `struct ThreadPoolConfig { std::size_t worker_count{2U}; std::size_t max_queue_size{1024U}; std::string_view name_prefix{"axon_pool"}; };`
- `class ThreadPool : private axon::core::NonMovable`：
  - `[[nodiscard]] axon::core::Result<void> Start(const ThreadPoolConfig& config) noexcept;`
  - `void Stop(bool drain_pending = true) noexcept;`（默认排空已提交任务后退出并 `Join()` 全部工作线程）
  - `[[nodiscard]] axon::core::Result<void> Submit(Task task, TaskPriority priority = TaskPriority::kNormal) noexcept;`（队列满时返回 `StatusCode::kBufferTooSmall` 做背压保护）
  - `[[nodiscard]] std::size_t PendingCount() const noexcept;`
  - `[[nodiscard]] bool IsRunning() const noexcept;`

---

## 4. 线程模型与锁序约定

1. **`EventLoop` 单锁无持锁回调模型**：
   - 仅持有一把内部 `axon::osal::Mutex` 保护 `immediate_queue_` 与 `timers_`。
   - 循环线程在取走就绪任务与到期定时器后**立即解锁**，再逐一执行外部回调；周期性定时器在执行前重新入队下一次触发点（若期间已被取消则不重入）。
2. **`ThreadPool` 背压与优先级调度**：
   - 使用内部 `Mutex` + `ConditionVariable` 保护优先级队列；同优先级任务按递增 `sequence` 保持 FIFO 顺序。
   - 超过 `max_queue_size` 时直接拒绝新任务并返回 `kBufferTooSmall`，防止内存无限增长。

---

## 5. 单元测试验证矩阵

| 测试项 | 覆盖场景 |
| :--- | :--- |
| `EventLoop` 即时任务 | 跨线程 `Post()` 顺序执行、未启动或已停止时返回 `kUnavailable`、重复 `Stop()` 幂等 |
| `EventLoop` 定时器 | `ScheduleOnce` 到期触发、`SchedulePeriodic` 多次周期触发、`CancelTimer` 取消生效及无效句柄返回 `kNotFound` |
| `ThreadPool` 并发与优先级 | 高优先级任务先于低优先级任务执行、背压队列满返回 `kBufferTooSmall`、`Stop(true)` 排空所有已提交任务并安全 `Join()` |
