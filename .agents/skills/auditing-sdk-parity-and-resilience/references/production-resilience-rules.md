# 生产级系统韧性六大铁律与反模式黑名单

本清单面向 `axon_rt` 所有传输后端、运行时调度器、SOA 与平台服务，直接拦截原型期“拍脑袋写死、静默丢包、全局大锁”等量产硬伤。

---

## 铁律 1：容量配置化 + 启动预分配（禁止拍脑袋魔法数）
- **要求**：所有内存池容量、租约池容量、派发槽位数、大帧分级档位、订阅者上限、队列深度、批处理配额，必须由配置结构体驱动，并在 `Start()`/`Init()` 阶段一次性预分配（可用 `std::vector` 启动期 `resize`/`reserve` + 侵入式空闲链表，稳态热路径仍 100% 零堆分配）。
- **分级覆盖**：传输层配置必须支持“全局默认值 + 按主题/服务覆盖（Per-Topic / Per-Service Override）”，严禁高频大帧传感器与低频高可靠控制信号被迫共用同一队列深度。
- **反模式黑名单（Blocker）**：
  - 在 `.cpp` 匿名命名空间写死 `constexpr std::size_t kRxLeasePoolCapacity = 512U;`、`kTier0Capacity = 256U;` 等不可配常量；
  - 仅提供“小/中/大”写死档位而无法按项目配置扩展大帧档位。

## 铁律 2：显式背压与过载策略（禁止静默 drop 一刀切）
- **要求**：队列、对象池、共享内存池或发送通道打满时，必须支持显式可配的过载策略（如 `kBlockWithTimeout`、`kDiscardOldest`、`kDropNewest` / `kRejectImmediate`），并触发流控/背压统计计数。
- **原生能力透传**：集成开源/原生传输栈（如 Iceoryx、DDS、SOME/IP）时，必须透传其原生背压与队列满策略（例如 Iceoryx 的 `SubscriberTooSlowPolicy`、`QueueFullPolicy`），不得全部留空吃默认值。
- **反模式黑名单（Blocker）**：
  - 池满或投递失败时直接 `++dropped_frames; continue;` 且调用方无任何策略可选、无背压反馈。

## 铁律 3：细分可观测性与水位监控（禁止指标与错误码一锅烩）
- **要求**：对标参考基线 Monitor 体系，必须区分记录：
  1. **分因失败计数**：如 `loan_failed`（底层共享内存/Slab 耗尽）、`lease_pool_exhausted`、`dispatch_pool_exhausted`、`executor_rejected`、`header_invalid`、`timeout`、`connection_interrupted`；
  2. **池水位指标**：各关键池的 `capacity`、`in_use`、`high_watermark`（峰值占用率/占用数）；
  3. **错误码精准语义**：禁止把“底层 MemPool 满”“本地 Publisher 缓存满”“WaitSet 通道数满”“载荷超长”全部笼统返回 `kBufferTooSmall`。
- **反模式黑名单（Blocker）**：
  - 全文件 5+ 种不同故障路径全都只写 `counters_.dropped_frames.fetch_add(1U)`；
  - 仅有累计帧数/字节数，完全没有池水位与高水位指标。

## 铁律 4：调度公平性与防队头阻塞（禁止单通道无上限抽干）
- **要求**：事件循环、接收线程（如 `WaitSet` / `epoll`）处理就绪通道时，必须对单通道单轮读取施加可配上限（`max_batch_per_channel`），保证高优先级控制/心跳通道与控制面命令（`Subscribe`/`Unsubscribe`）不会被单个高频大流量通道饿死。
- **反模式黑名单（Blocker）**：
  - 在 `RxLoop` 事件分发中对单个就绪通道写无界循环 `while (!stop_requested_) { TakeSample(); DispatchSample(); }` 且无配额退出条件。

## 铁律 5：协议栈语义一致与低争用热路径（禁止热路径懒建 + LRU 抖动）
- **要求**：对于带服务发现/握手开销的传输后端（Iceoryx / DDS / SOME/IP），必须支持声明式注册或显式 `Prewarm` 预建发布通道，确保发现握手在发包前完成、首帧不蒸发。
- **锁粒度**：热路径（`Loan` / `Commit` / `Publish`）严禁跨不同主题串行争抢同一把全局互斥锁；句柄对象（如 `LoanedBuffer`）已持有归属通道强引用时，提交路径只需 O(1) 校验 `owner_transport == this`，禁止再次加全局锁查哈希表。
- **反模式黑名单（Blocker）**：
  - 在 `LoanSendBuffer()` 热路径懒创建底层 Publisher 并做 O(N) LRU 淘汰重建（引发反复 `STOP_OFFER`/`OFFER` 链路抖动与堆分配）；
  - 单次 `Loan + Commit` 对全局锁加锁 2 次以上、总加锁 4 次以上。

## 铁律 6：运行态故障降级与多实例隔离（禁止空壳状态与静默忽略）
- **要求**：凡在公开枚举中定义了 `kDegraded` / 链路异常状态，后端必须具备真实的守护进程失活/断连检测与降级/自愈状态迁移逻辑，并通过状态监听器上报。
- **多实例卫生**：涉及进程级运行时单例初始化（如共享内存守护进程 Runtime）时，若同进程多实例传入冲突的 `app_name` 或域配置，必须显式校验并返回错误码或清晰文档化共享语义，禁止静默忽略后续实例配置。
- **反模式黑名单（Blocker）**：
  - 公开状态枚举定义了 `kDegraded`，但传输后端实现中全程 0 次触发；
  - `static bool g_initialized` 初始化后对后续不同配置实例直接返回 `kOk` 静默忽略。
