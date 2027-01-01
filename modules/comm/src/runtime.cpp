/**
 * @file runtime.cpp
 * @brief `CommRuntime` 多传输后端装配、跨进程唯一客户端 ID 与确定性反序停机实现。
 */

#include <axon/comm/runtime.h>

#include <axon/osal/clock.h>
#include <axon/osal/process.h>

#include <cassert>
#include <new>
#include <string>
#include <utility>
#include <vector>

namespace axon::comm {

namespace detail {

/// @brief 独立于 CommRuntime 生命周期的指标采样聚合中心（供 CommMonitor weak_ptr 安全访问，杜绝裸
/// this 悬垂）。
struct RuntimeSnapshotHub {
    mutable axon::osal::Mutex mutex{};
    std::vector<std::weak_ptr<ITransport>> transports{};
    std::shared_ptr<RuntimeMetricsStore> metrics{};

    /**
     * @brief 汇总当前全部活跃传输后端与运行时指标存储的统计快照。
     *
     * @return 聚合后的 `CommMetrics` 统计指标值拷贝。
     */
    [[nodiscard]] CommMetrics Snapshot() const noexcept {
        CommMetrics out{};
        axon::osal::LockGuard<axon::osal::Mutex> guard(mutex);
        for (const auto& weak_tr : transports) {
            if (auto tr = weak_tr.lock()) {
                const CommMetrics m = tr->SnapshotMetrics();
                out.tx_frames += m.tx_frames;
                out.rx_frames += m.rx_frames;
                out.tx_bytes += m.tx_bytes;
                out.rx_bytes += m.rx_bytes;
                out.dropped_frames += m.dropped_frames;
                out.loan_failures += m.loan_failures;
                out.lease_pool_exhausted += m.lease_pool_exhausted;
                out.dispatch_pool_exhausted += m.dispatch_pool_exhausted;
                out.executor_rejected += m.executor_rejected;
                out.header_decode_errors += m.header_decode_errors;
                out.flow_control_triggered += m.flow_control_triggered;
                out.lease_pool_in_use += m.lease_pool_in_use;
                if (m.lease_pool_high_watermark > out.lease_pool_high_watermark) {
                    out.lease_pool_high_watermark = m.lease_pool_high_watermark;
                }
                out.lease_pool_capacity += m.lease_pool_capacity;
                out.dispatch_pool_in_use += m.dispatch_pool_in_use;
                if (m.dispatch_pool_high_watermark > out.dispatch_pool_high_watermark) {
                    out.dispatch_pool_high_watermark = m.dispatch_pool_high_watermark;
                }
                out.dispatch_pool_capacity += m.dispatch_pool_capacity;
            }
        }
        if (metrics != nullptr) {
            out.serialize_errors = metrics->serialize_errors.load(std::memory_order_relaxed);
            out.rpc_requests = metrics->rpc_requests.load(std::memory_order_relaxed);
            out.rpc_timeouts = metrics->rpc_timeouts.load(std::memory_order_relaxed);
            out.rpc_late_responses_dropped =
                metrics->rpc_late_responses_dropped.load(std::memory_order_relaxed);
            out.last_rpc_rtt_ns = metrics->last_rpc_rtt_ns.load(std::memory_order_relaxed);
        }
        return out;
    }
};

}  // namespace detail

namespace {

/// @brief 进程级全局 RPC 客户端发号器（避免同进程多 CommRuntime 实例在跨进程共享传输上 client_id
/// 冲突）。
std::atomic<std::uint32_t> g_process_rpc_client_seq{1U};

/// @brief 标识当前线程是否正在执行某 CommRuntime 的完整 Stop() 排空（防 TransportStateCallback 重入
/// Stop/Start 死锁）。
thread_local const CommRuntime* g_stopping_runtime = nullptr;

struct StoppingRuntimeGuard {
    const CommRuntime* prev{nullptr};

    /**
     * @brief 构造 RAII 守卫，标记当前线程正在执行目标 `CommRuntime` 的完整停机排空。
     *
     * @param self 当前正在停机的 `CommRuntime` 实例指针。
     */
    explicit StoppingRuntimeGuard(const CommRuntime* self) noexcept : prev(g_stopping_runtime) {
        g_stopping_runtime = self;
    }

    ~StoppingRuntimeGuard() noexcept { g_stopping_runtime = prev; }
};

/**
 * @brief 分配跨进程唯一且单调递增的 64 位 RPC 客户端标识。
 *
 * @return 高 32 位为进程启动盐值、低 32 位为进程内原子递增序号的客户端 ID。
 */
[[nodiscard]] std::uint64_t AllocateProcessUniqueClientId() noexcept {
    static const std::uint32_t kProcessSalt =
        static_cast<std::uint32_t>((axon::osal::CurrentPid() * 2654435761ULL) ^
                                   (axon::osal::MonotonicNowNs() & 0xFFFFFFFFULL));
    const std::uint32_t seq = g_process_rpc_client_seq.fetch_add(1U, std::memory_order_relaxed);
    return (static_cast<std::uint64_t>(kProcessSalt) << 32U) | static_cast<std::uint64_t>(seq);
}

/**
 * @brief 规范化传输后端名称，空字符串回退为默认传输名 `kDefaultTransportName`。
 *
 * @param name 原始传输后端名称视图。
 * @return 规范化后的传输后端名称字符串。
 */
[[nodiscard]] std::string NormalizeTransportName(std::string_view name) {
    if (name.empty()) {
        return std::string(CommRuntime::kDefaultTransportName);
    }
    return std::string(name);
}

}  // namespace

CommRuntime::CommRuntime() noexcept = default;

CommRuntime::~CommRuntime() noexcept {
    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(lifecycle_mutex_);
        assert(!IsOnManagedThreadLocked() &&
               "CommRuntime must not be destroyed on one of its own managed callback threads");
    }
    Stop();
}

axon::core::Result<void> CommRuntime::Start(const CommConfig& config) noexcept {
    axon::osal::UniqueLock lock(lifecycle_mutex_);
    if (g_stopping_runtime == this || IsOnManagedThreadLocked()) {
        return axon::core::Result<void>::Err(
            MakeCommError(axon::core::StatusCode::kInvalidArgument));
    }
    // 若另一外部线程正在执行
    // Stop()，或此前有回调线程触发的延迟停机残留资源，在同一把锁下原子接管排空， 彻底杜绝两个并发
    // Start() 间的 TOCTOU 竞态。
    while (true) {
        stop_cv_.Wait(lock, [this]() noexcept { return !stopping_; });
        if (running_) {
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kAlreadyExists));
        }
        const bool has_deferred_resources =
            !transports_.empty() || event_loop_ != nullptr || thread_pool_ != nullptr;
        if (!has_deferred_resources) {
            break;
        }
        PerformFullStopAndUnlock(lock);
        lock.Lock();
    }

    auto rollback = [this]() noexcept {
        for (auto& kv : transports_) {
            if (kv.second != nullptr) {
                kv.second->Stop();
            }
        }
        transports_.clear();
        if (pool_started_ && thread_pool_ != nullptr) {
            thread_pool_->Stop(false);
        }
        pool_started_ = false;
        thread_pool_.reset();
        if (event_loop_ != nullptr) {
            event_loop_->Stop();
        }
        event_loop_.reset();
        snapshot_hub_.reset();
        metrics_.reset();
    };

    try {
        metrics_ = std::make_shared<detail::RuntimeMetricsStore>();
        snapshot_hub_ = std::make_shared<detail::RuntimeSnapshotHub>();
        snapshot_hub_->metrics = metrics_;
        event_loop_ = std::make_shared<axon::io::EventLoop>();
        thread_pool_ = std::make_shared<axon::io::ThreadPool>();
        config_ = config;
    } catch (const std::bad_alloc&) {
        rollback();
        return axon::core::Result<void>::Err(
            MakeCommError(axon::core::StatusCode::kInternalError));
    }

    auto loop_res = event_loop_->Start(config_.io.event_loop_thread);
    if (!loop_res.HasValue()) {
        rollback();
        return loop_res;
    }

    pool_started_ = false;
    if (config_.io.worker_threads > 0U) {
        axon::io::ThreadPoolConfig pool_cfg{};
        pool_cfg.worker_count = config_.io.worker_threads;
        pool_cfg.max_queue_size =
            config_.io.max_queue_size > 0U ? config_.io.max_queue_size : 1024U;
        pool_cfg.name_prefix = "axon_comm_pool";
        auto pool_res = thread_pool_->Start(pool_cfg);
        if (!pool_res.HasValue()) {
            rollback();
            return pool_res;
        }
        pool_started_ = true;
    }

    auto mount_one = [this](
                         const TransportEntryConfig& entry) noexcept -> axon::core::Result<void> {
        if (entry.name.empty()) {
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kInvalidArgument));
        }
        std::string key;
        try {
            key = entry.name;
        } catch (const std::bad_alloc&) {
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kInternalError));
        }
        if (transports_.find(key) != transports_.end()) {
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kAlreadyExists));
        }

        TransportCreateContext ctx{};
        ctx.config = &config_;
        ctx.inproc_config = &entry.inproc;
        ctx.iceoryx_config = &entry.iceoryx;
        ctx.mode = entry.mode;
        ctx.loop = event_loop_.get();
        ctx.pool = pool_started_ ? thread_pool_.get() : nullptr;

        auto tr_res = TransportRegistry::Create(entry.kind, ctx);
        if (!tr_res.HasValue()) {
            return axon::core::Result<void>::Err(tr_res.Error());
        }

        std::shared_ptr<ITransport> shared_tr{};
        try {
            shared_tr = std::shared_ptr<ITransport>(std::move(tr_res.Value()));
        } catch (const std::bad_alloc&) {
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kInternalError));
        }
        auto start_res = shared_tr->Start();
        if (!start_res.HasValue()) {
            return start_res;
        }

        bool inserted_transport = false;
        std::string inserted_key{};
        try {
            inserted_key = key;
            transports_.emplace(std::move(key), shared_tr);
            inserted_transport = true;
            {
                axon::osal::LockGuard<axon::osal::Mutex> hub_guard(snapshot_hub_->mutex);
                snapshot_hub_->transports.push_back(shared_tr);
            }
        } catch (const std::bad_alloc&) {
            if (inserted_transport) {
                transports_.erase(inserted_key);
            }
            if (shared_tr != nullptr) {
                shared_tr->Stop();
            }
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kInternalError));
        }
        return axon::core::Result<void>::Ok();
    };

    if (config_.transports.empty()) {
        if (config_.default_transport_name.empty()) {
            try {
                config_.default_transport_name = std::string(kDefaultTransportName);
            } catch (const std::bad_alloc&) {
                rollback();
                return axon::core::Result<void>::Err(
                    MakeCommError(axon::core::StatusCode::kInternalError));
            }
        }
        TransportEntryConfig def_entry{};
        try {
            def_entry.name = config_.default_transport_name;
        } catch (const std::bad_alloc&) {
            rollback();
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kInternalError));
        }
        def_entry.kind = TransportKind::kInProc;
        def_entry.mode = TransportMode::kGeneral;
        auto def_res = mount_one(def_entry);
        if (!def_res.HasValue()) {
            rollback();
            return def_res;
        }
    } else {
        for (const auto& entry : config_.transports) {
            auto res = mount_one(entry);
            if (!res.HasValue()) {
                rollback();
                return res;
            }
        }
        if (config_.default_transport_name.empty()) {
            try {
                config_.default_transport_name = config_.transports.front().name;
            } catch (const std::bad_alloc&) {
                rollback();
                return axon::core::Result<void>::Err(
                    MakeCommError(axon::core::StatusCode::kInternalError));
            }
        }
        if (transports_.find(config_.default_transport_name) == transports_.end()) {
            rollback();
            return axon::core::Result<void>::Err(MakeCommError(axon::core::StatusCode::kNotFound));
        }
    }

    running_ = true;
    return axon::core::Result<void>::Ok();
}

axon::core::Result<void> CommRuntime::AddTransport(
    const TransportEntryConfig& entry) noexcept {
    axon::osal::LockGuard<axon::osal::Mutex> guard(lifecycle_mutex_);
    if (!running_) {
        return axon::core::Result<void>::Err(MakeCommError(axon::core::StatusCode::kUnavailable));
    }
    if (entry.name.empty()) {
        return axon::core::Result<void>::Err(
            MakeCommError(axon::core::StatusCode::kInvalidArgument));
    }

    std::string key;
    try {
        key = entry.name;
    } catch (const std::bad_alloc&) {
        return axon::core::Result<void>::Err(
            MakeCommError(axon::core::StatusCode::kInternalError));
    }
    if (transports_.find(key) != transports_.end()) {
        return axon::core::Result<void>::Err(MakeCommError(axon::core::StatusCode::kAlreadyExists));
    }

    TransportCreateContext ctx{};
    ctx.config = &config_;
    ctx.inproc_config = &entry.inproc;
    ctx.iceoryx_config = &entry.iceoryx;
    ctx.mode = entry.mode;
    ctx.loop = event_loop_.get();
    ctx.pool = pool_started_ ? thread_pool_.get() : nullptr;

    auto tr_res = TransportRegistry::Create(entry.kind, ctx);
    if (!tr_res.HasValue()) {
        return axon::core::Result<void>::Err(tr_res.Error());
    }

    std::shared_ptr<ITransport> shared_tr{};
    try {
        shared_tr = std::shared_ptr<ITransport>(std::move(tr_res.Value()));
    } catch (const std::bad_alloc&) {
        return axon::core::Result<void>::Err(
            MakeCommError(axon::core::StatusCode::kInternalError));
    }
    auto start_res = shared_tr->Start();
    if (!start_res.HasValue()) {
        return start_res;
    }

    bool inserted_transport = false;
    std::string inserted_key{};
    try {
        inserted_key = key;
        transports_.emplace(std::move(key), shared_tr);
        inserted_transport = true;
        if (snapshot_hub_ != nullptr) {
            axon::osal::LockGuard<axon::osal::Mutex> hub_guard(snapshot_hub_->mutex);
            snapshot_hub_->transports.push_back(shared_tr);
        }
    } catch (const std::bad_alloc&) {
        if (inserted_transport) {
            transports_.erase(inserted_key);
        }
        if (shared_tr != nullptr) {
            shared_tr->Stop();
        }
        return axon::core::Result<void>::Err(
            MakeCommError(axon::core::StatusCode::kInternalError));
    }
    return axon::core::Result<void>::Ok();
}

axon::core::Result<void> CommRuntime::AddTransport(std::string_view name, TransportKind kind,
                                                   TransportMode mode) noexcept {
    TransportEntryConfig entry{};
    try {
        entry.name = std::string(name);
    } catch (const std::bad_alloc&) {
        return axon::core::Result<void>::Err(
            MakeCommError(axon::core::StatusCode::kInternalError));
    }
    entry.kind = kind;
    entry.mode = mode;
    return AddTransport(entry);
}

axon::core::Result<void> CommRuntime::SetTransportStateListener(
    std::string_view name, TransportStateCallback listener) noexcept {
    std::shared_ptr<ITransport> transport{};
    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(lifecycle_mutex_);
        if (!running_) {
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kUnavailable));
        }
        transport = ResolveTransportLocked(name);
    }
    if (transport == nullptr) {
        return axon::core::Result<void>::Err(MakeCommError(axon::core::StatusCode::kNotFound));
    }
    transport->SetStateListener(std::move(listener));
    return axon::core::Result<void>::Ok();
}

/**
 * @brief 在已持有 `lifecycle_mutex_` 时判断当前线程是否为本运行时托管的回调或接收线程。
 *
 * @return 若当前线程为 `EventLoop`、`ThreadPool` 或任一传输后端的接收线程返回 `true`，
 *         否则返回 `false`。
 * @note 调用方须已持有 `lifecycle_mutex_`；同时覆盖正在停机排空中的对象引用。
 */
bool CommRuntime::IsOnManagedThreadLocked() const noexcept {
    if (event_loop_ != nullptr && event_loop_->IsInLoopThread()) {
        return true;
    }
    if (stopping_loop_ != nullptr && stopping_loop_->IsInLoopThread()) {
        return true;
    }
    if (thread_pool_ != nullptr && thread_pool_->IsInWorkerThread()) {
        return true;
    }
    if (stopping_pool_ != nullptr && stopping_pool_->IsInWorkerThread()) {
        return true;
    }
    for (const auto& kv : transports_) {
        if (kv.second != nullptr && kv.second->IsInTransportThread()) {
            return true;
        }
    }
    if (stopping_transports_ != nullptr) {
        for (const auto& kv : *stopping_transports_) {
            if (kv.second != nullptr && kv.second->IsInTransportThread()) {
                return true;
            }
        }
    }
    return false;
}

/**
 * @brief 接管运行时全部托管资源、释放生命周期锁并执行确定性反序停机排空。
 *
 * @param lock 已锁定 `lifecycle_mutex_` 的独占锁，函数内部会先摘除资源后解锁并唤醒等待方。
 * @note 按 `Transport -> ThreadPool -> EventLoop` 反序停机并汇合全部受管线程。
 */
void CommRuntime::PerformFullStopAndUnlock(axon::osal::UniqueLock& lock) noexcept {
    std::unordered_map<std::string, std::shared_ptr<ITransport>> transports_to_stop{};
    std::shared_ptr<detail::RuntimeSnapshotHub> hub_to_clear{};
    std::shared_ptr<axon::io::ThreadPool> pool_to_stop{};
    std::shared_ptr<axon::io::EventLoop> loop_to_stop{};

    running_ = false;
    stopping_ = true;
    transports_to_stop = std::move(transports_);
    transports_.clear();
    hub_to_clear = std::move(snapshot_hub_);
    const bool should_stop_pool = pool_started_;
    pool_started_ = false;
    pool_to_stop = std::move(thread_pool_);
    loop_to_stop = std::move(event_loop_);
    stopping_transports_ = &transports_to_stop;
    stopping_pool_ = pool_to_stop.get();
    stopping_loop_ = loop_to_stop.get();
    lock.Unlock();

    StoppingRuntimeGuard stopping_guard(this);

    if (hub_to_clear != nullptr) {
        axon::osal::LockGuard<axon::osal::Mutex> hub_guard(hub_to_clear->mutex);
        hub_to_clear->transports.clear();
    }

    // 确定性反序停机：先停全部 Transport（阻断新入帧并排空在途回调）→ 排空 ThreadPool → 停
    // EventLoop → 最后销毁对象
    for (auto& kv : transports_to_stop) {
        if (kv.second != nullptr) {
            kv.second->Stop();
        }
    }

    if (should_stop_pool && pool_to_stop != nullptr) {
        pool_to_stop->Stop(true);
    }

    if (loop_to_stop != nullptr) {
        loop_to_stop->Stop();
    }

    // 所有受管线程已彻底汇合退出，先摘除观察指针再销毁栈上持有的共享对象
    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(lifecycle_mutex_);
        stopping_transports_ = nullptr;
        stopping_pool_ = nullptr;
        stopping_loop_ = nullptr;
    }

    pool_to_stop.reset();
    loop_to_stop.reset();
    transports_to_stop.clear();

    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(lifecycle_mutex_);
        stopping_ = false;
    }
    stop_cv_.NotifyAll();
}

void CommRuntime::Stop() noexcept {
    if (g_stopping_runtime == this) {
        // 正在当前外部线程执行 Stop()（如 TransportStateCallback(kStopped)
        // 内重入），直接返回防自死锁
        return;
    }

    axon::osal::UniqueLock lock(lifecycle_mutex_);

    if (stopping_) {
        // 若另一外部线程正在执行完整 Stop() 排空，外部并发 Stop() 必须等待其彻底完成再返回
        // （防 UAF）；受管回调线程内重入（含正在停机的实例）则立即返回防自死锁。
        if (!IsOnManagedThreadLocked()) {
            stop_cv_.Wait(lock, [this]() noexcept { return !stopping_; });
        }
        return;
    }

    const bool has_resources =
        !transports_.empty() || event_loop_ != nullptr || thread_pool_ != nullptr;
    if (!running_ && !has_resources) {
        return;
    }

    // 检测是否在任一受管回调/接收线程（EventLoop / ThreadPool / Transport rx）内触发 Stop()：
    // 严禁在回调线程上自汇合或直接析构 Transport/Pool/Loop（会引发 std::terminate 或 UAF）；
    // 仅发出非阻塞异步停机信号并保留对象存活，待外部线程 Stop() 或 ~CommRuntime() 完整 Join 清理。
    if (IsOnManagedThreadLocked()) {
        running_ = false;
        if (snapshot_hub_ != nullptr) {
            axon::osal::LockGuard<axon::osal::Mutex> hub_guard(snapshot_hub_->mutex);
            snapshot_hub_->transports.clear();
        }
        for (auto& kv : transports_) {
            if (kv.second != nullptr) {
                kv.second->RequestStopAsync();
            }
        }
        if (pool_started_ && thread_pool_ != nullptr) {
            thread_pool_->RequestStopAsync();
        }
        if (event_loop_ != nullptr) {
            event_loop_->RequestStopAsync();
        }
        return;
    }

    PerformFullStopAndUnlock(lock);
}

bool CommRuntime::IsRunning() const noexcept {
    axon::osal::LockGuard<axon::osal::Mutex> guard(lifecycle_mutex_);
    return running_;
}

/**
 * @brief 在已持有 `lifecycle_mutex_` 时按名称查找已挂载的传输后端实例。
 *
 * @param transport_name 目标传输后端名称；为空时解析为配置中的默认传输后端。
 * @return 找到时返回对应的 `ITransport` 共享指针，未找到或异常时返回空指针。
 * @note 调用方须已持有 `lifecycle_mutex_`。
 */
std::shared_ptr<ITransport> CommRuntime::ResolveTransportLocked(
    std::string_view transport_name) const noexcept {
    try {
        const std::string key = transport_name.empty() ? (config_.default_transport_name.empty()
                                                              ? NormalizeTransportName({})
                                                              : config_.default_transport_name)
                                                       : std::string(transport_name);
        const auto it = transports_.find(key);
        if (it == transports_.end()) {
            return nullptr;
        }
        return it->second;
    } catch (...) {
        return nullptr;
    }
}

axon::core::Result<Publisher> CommRuntime::CreatePublisher(std::string_view topic,
                                                           const QosPolicy& qos) noexcept {
    if (topic.empty()) {
        return axon::core::Result<Publisher>::Err(
            MakeCommError(axon::core::StatusCode::kInvalidArgument));
    }

    std::shared_ptr<ITransport> transport{};
    std::shared_ptr<detail::RuntimeMetricsStore> metrics_ref{};
    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(lifecycle_mutex_);
        if (!running_) {
            return axon::core::Result<Publisher>::Err(
                MakeCommError(axon::core::StatusCode::kUnavailable));
        }
        transport = ResolveTransportLocked(qos.transport_name);
        metrics_ref = metrics_;
    }

    if (transport == nullptr) {
        return axon::core::Result<Publisher>::Err(MakeCommError(axon::core::StatusCode::kNotFound));
    }

    try {
        Publisher pub(transport, std::move(metrics_ref), std::string(topic), qos);
        return axon::core::Result<Publisher>::Ok(std::move(pub));
    } catch (const std::bad_alloc&) {
        return axon::core::Result<Publisher>::Err(
            MakeCommError(axon::core::StatusCode::kInternalError));
    } catch (...) {
        return axon::core::Result<Publisher>::Err(
            MakeCommError(axon::core::StatusCode::kInternalError));
    }
}

axon::core::Result<Subscriber> CommRuntime::CreateSubscriber(std::string_view topic,
                                                             MessageCallback callback,
                                                             const QosPolicy& qos) noexcept {
    if (topic.empty() || !callback) {
        return axon::core::Result<Subscriber>::Err(
            MakeCommError(axon::core::StatusCode::kInvalidArgument));
    }

    std::shared_ptr<ITransport> transport{};
    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(lifecycle_mutex_);
        if (!running_) {
            return axon::core::Result<Subscriber>::Err(
                MakeCommError(axon::core::StatusCode::kUnavailable));
        }
        transport = ResolveTransportLocked(qos.transport_name);
    }

    if (transport == nullptr) {
        return axon::core::Result<Subscriber>::Err(
            MakeCommError(axon::core::StatusCode::kNotFound));
    }

    MessageCallback effective_cb = std::move(callback);
    if (qos.e2e.enabled || qos.lifespan_ms > 0U) {
        struct SubQosState {
            axon::osal::Mutex mutex{};
            E2ECheckState e2e_state{};
        };
        std::shared_ptr<SubQosState> qos_state{};
        try {
            if (qos.e2e.enabled) {
                qos_state = std::make_shared<SubQosState>();
            }
            const E2EConfig e2e_cfg = qos.e2e;
            const std::uint64_t lifespan_ns =
                static_cast<std::uint64_t>(qos.lifespan_ms) * 1000000ULL;
            effective_cb = [user_cb = std::move(effective_cb), e2e_cfg, lifespan_ns,
                            qos_state](const FrameView& frame) noexcept {
                if (lifespan_ns > 0U && frame.header.timestamp_ns > 0U) {
                    const std::uint64_t now_ns = axon::osal::MonotonicNowNs();
                    if (now_ns > frame.header.timestamp_ns &&
                        (now_ns - frame.header.timestamp_ns) > lifespan_ns) {
                        return;
                    }
                }
                if (!e2e_cfg.enabled) {
                    try {
                        user_cb(frame);
                    } catch (...) {
                        // 隔离用户回调异常，防止 noexcept 边界触发 std::terminate
                    }
                    return;
                }
                axon::core::ConstByteSpan user_payload{};
                E2ECheckStatus status = E2ECheckStatus::kError;
                {
                    axon::osal::LockGuard<axon::osal::Mutex> guard(qos_state->mutex);
                    status = VerifyE2EPayload(e2e_cfg, frame.header.flags, frame.payload,
                                              qos_state->e2e_state, user_payload);
                }
                FrameView checked_view{};
                checked_view.header = frame.header;
                checked_view.header.payload_size = static_cast<std::uint32_t>(user_payload.Size());
                checked_view.payload = user_payload;
                checked_view.e2e_status = status;
                try {
                    user_cb(checked_view);
                } catch (...) {
                    // 隔离用户回调异常，防止 noexcept 边界触发 std::terminate
                }
            };
        } catch (const std::bad_alloc&) {
            return axon::core::Result<Subscriber>::Err(
                MakeCommError(axon::core::StatusCode::kInternalError));
        }
    }

    // E2E Alive Counter 校验依赖严格到达保序：若同时配置了并发 kThreadPool，自动切回保序 kEventLoop
    const DispatchMode effective_mode =
        (qos.e2e.enabled && qos.dispatch_mode == DispatchMode::kThreadPool)
            ? DispatchMode::kEventLoop
            : qos.dispatch_mode;

    auto sub_res = transport->Subscribe(topic, std::move(effective_cb), effective_mode);
    if (!sub_res.HasValue()) {
        return axon::core::Result<Subscriber>::Err(sub_res.Error());
    }

    try {
        Subscriber sub(transport, std::string(topic), sub_res.Value());
        return axon::core::Result<Subscriber>::Ok(std::move(sub));
    } catch (const std::bad_alloc&) {
        if (!transport->Unsubscribe(sub_res.Value()).HasValue()) {
            // 停机或退订已失效时忽略
        }
        return axon::core::Result<Subscriber>::Err(
            MakeCommError(axon::core::StatusCode::kInternalError));
    }
}

axon::core::Result<RpcServer> CommRuntime::CreateRpcServer(std::string_view service,
                                                           const QosPolicy& qos) noexcept {
    std::shared_ptr<ITransport> transport{};
    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(lifecycle_mutex_);
        if (!running_) {
            return axon::core::Result<RpcServer>::Err(
                MakeCommError(axon::core::StatusCode::kUnavailable));
        }
        transport = ResolveTransportLocked(qos.transport_name);
    }
    if (transport == nullptr) {
        return axon::core::Result<RpcServer>::Err(MakeCommError(axon::core::StatusCode::kNotFound));
    }
    return RpcServer::Create(transport, service, qos);
}

axon::core::Result<RpcClient> CommRuntime::CreateRpcClient(const QosPolicy& qos) noexcept {
    std::shared_ptr<ITransport> transport{};
    std::shared_ptr<axon::io::EventLoop> loop{};
    std::shared_ptr<detail::RuntimeMetricsStore> metrics_ref{};
    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(lifecycle_mutex_);
        if (!running_) {
            return axon::core::Result<RpcClient>::Err(
                MakeCommError(axon::core::StatusCode::kUnavailable));
        }
        transport = ResolveTransportLocked(qos.transport_name);
        loop = event_loop_;
        metrics_ref = metrics_;
    }

    if (transport == nullptr) {
        return axon::core::Result<RpcClient>::Err(MakeCommError(axon::core::StatusCode::kNotFound));
    }

    // 使用进程级全局递增序号 + 进程启动随机盐值，确保同进程多 CommRuntime 与跨进程共享总线永不冲突
    const std::uint64_t client_id = AllocateProcessUniqueClientId();

    return RpcClient::Create(transport, loop, std::move(metrics_ref), client_id, qos);
}

axon::core::Result<CommMonitor> CommRuntime::CreateMonitor() noexcept {
    std::shared_ptr<axon::io::EventLoop> loop{};
    std::weak_ptr<detail::RuntimeSnapshotHub> weak_hub{};
    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(lifecycle_mutex_);
        if (!running_ || event_loop_ == nullptr || snapshot_hub_ == nullptr) {
            return axon::core::Result<CommMonitor>::Err(
                MakeCommError(axon::core::StatusCode::kUnavailable));
        }
        loop = event_loop_;
        weak_hub = snapshot_hub_;
    }

    CommMonitor monitor(loop, [weak_hub]() noexcept {
        if (auto hub = weak_hub.lock()) {
            return hub->Snapshot();
        }
        return CommMetrics{};
    });
    return axon::core::Result<CommMonitor>::Ok(std::move(monitor));
}

CommMetrics CommRuntime::SnapshotMetrics() const noexcept {
    CommMetrics out{};
    axon::osal::LockGuard<axon::osal::Mutex> guard(lifecycle_mutex_);
    for (const auto& kv : transports_) {
        if (kv.second != nullptr) {
            const CommMetrics m = kv.second->SnapshotMetrics();
            out.tx_frames += m.tx_frames;
            out.rx_frames += m.rx_frames;
            out.tx_bytes += m.tx_bytes;
            out.rx_bytes += m.rx_bytes;
            out.dropped_frames += m.dropped_frames;
            out.loan_failures += m.loan_failures;
            out.lease_pool_exhausted += m.lease_pool_exhausted;
            out.dispatch_pool_exhausted += m.dispatch_pool_exhausted;
            out.executor_rejected += m.executor_rejected;
            out.header_decode_errors += m.header_decode_errors;
            out.flow_control_triggered += m.flow_control_triggered;
            out.lease_pool_in_use += m.lease_pool_in_use;
            if (m.lease_pool_high_watermark > out.lease_pool_high_watermark) {
                out.lease_pool_high_watermark = m.lease_pool_high_watermark;
            }
            out.lease_pool_capacity += m.lease_pool_capacity;
            out.dispatch_pool_in_use += m.dispatch_pool_in_use;
            if (m.dispatch_pool_high_watermark > out.dispatch_pool_high_watermark) {
                out.dispatch_pool_high_watermark = m.dispatch_pool_high_watermark;
            }
            out.dispatch_pool_capacity += m.dispatch_pool_capacity;
        }
    }
    if (metrics_ != nullptr) {
        out.serialize_errors = metrics_->serialize_errors.load(std::memory_order_relaxed);
        out.rpc_requests = metrics_->rpc_requests.load(std::memory_order_relaxed);
        out.rpc_timeouts = metrics_->rpc_timeouts.load(std::memory_order_relaxed);
        out.rpc_late_responses_dropped =
            metrics_->rpc_late_responses_dropped.load(std::memory_order_relaxed);
        out.last_rpc_rtt_ns = metrics_->last_rpc_rtt_ns.load(std::memory_order_relaxed);
    }
    return out;
}

axon::core::Result<CommMetrics> CommRuntime::SnapshotTransportMetrics(
    std::string_view name) const noexcept {
    axon::osal::LockGuard<axon::osal::Mutex> guard(lifecycle_mutex_);
    auto transport = ResolveTransportLocked(name);
    if (transport == nullptr) {
        return axon::core::Result<CommMetrics>::Err(
            MakeCommError(axon::core::StatusCode::kNotFound));
    }
    return axon::core::Result<CommMetrics>::Ok(transport->SnapshotMetrics());
}

TransportKind CommRuntime::ActiveTransportKind() const noexcept {
    axon::osal::LockGuard<axon::osal::Mutex> guard(lifecycle_mutex_);
    auto def = ResolveTransportLocked({});
    if (def != nullptr) {
        return def->Kind();
    }
    return TransportKind::kInProc;
}

std::weak_ptr<axon::io::EventLoop> CommRuntime::EventLoop() const noexcept {
    axon::osal::LockGuard<axon::osal::Mutex> guard(lifecycle_mutex_);
    if (!running_) {
        return {};
    }
    return event_loop_;
}

bool CommRuntime::IsOnManagedThread() const noexcept {
    axon::osal::LockGuard<axon::osal::Mutex> guard(lifecycle_mutex_);
    return IsOnManagedThreadLocked();
}

}  // namespace axon::comm
