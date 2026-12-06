#include <axon/comm/runtime.h>

#include <new>
#include <utility>

namespace axon::comm {

CommRuntime::CommRuntime() noexcept = default;

CommRuntime::~CommRuntime() noexcept { Stop(); }

axon::core::Result<void> CommRuntime::Start(const CommConfig& config) noexcept {
    axon::osal::LockGuard<axon::osal::Mutex> guard(lifecycle_mutex_);
    if (running_) {
        return axon::core::Result<void>::Err(
            MakeCommError(axon::core::StatusCode::kAlreadyExists));
    }

    try {
        metrics_ = std::make_shared<detail::RuntimeMetricsStore>();
    } catch (const std::bad_alloc&) {
        return axon::core::Result<void>::Err(
            MakeCommError(axon::core::StatusCode::kBufferTooSmall));
    }

    config_ = config;

    auto loop_res = event_loop_.Start(config_.io.event_loop_thread);
    if (!loop_res.HasValue()) {
        metrics_.reset();
        return loop_res;
    }

    pool_started_ = false;
    if (config_.io.worker_threads > 0U) {
        axon::io::ThreadPoolConfig pool_cfg{};
        pool_cfg.worker_count = config_.io.worker_threads;
        pool_cfg.max_queue_size =
            config_.io.max_queue_size > 0U ? config_.io.max_queue_size : 1024U;
        pool_cfg.name_prefix = "axon_comm_pool";
        auto pool_res = thread_pool_.Start(pool_cfg);
        if (!pool_res.HasValue()) {
            event_loop_.Stop();
            metrics_.reset();
            return pool_res;
        }
        pool_started_ = true;
    }

    TransportCreateContext ctx{};
    ctx.config = &config_;
    ctx.loop = &event_loop_;
    ctx.pool = pool_started_ ? &thread_pool_ : nullptr;

    auto tr_res = TransportRegistry::Create(config_.default_transport, ctx);
    if (!tr_res.HasValue()) {
        if (pool_started_) {
            thread_pool_.Stop(false);
            pool_started_ = false;
        }
        event_loop_.Stop();
        metrics_.reset();
        return axon::core::Result<void>::Err(tr_res.Error());
    }

    transport_ = std::move(tr_res.Value());
    auto start_tr_res = transport_->Start();
    if (!start_tr_res.HasValue()) {
        transport_.reset();
        if (pool_started_) {
            thread_pool_.Stop(false);
            pool_started_ = false;
        }
        event_loop_.Stop();
        metrics_.reset();
        return start_tr_res;
    }

    running_ = true;
    return axon::core::Result<void>::Ok();
}

void CommRuntime::Stop() noexcept {
    std::unique_ptr<ITransport> transport_to_stop{};
    bool should_stop_pool = false;
    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(lifecycle_mutex_);
        if (!running_) {
            return;
        }
        running_ = false;
        transport_to_stop = std::move(transport_);
        should_stop_pool = pool_started_;
        pool_started_ = false;
    }

    // 确定性反序停机：先停 Transport（阻断新入帧并等在途回调）→ 排空 EventLoop / ThreadPool
    if (transport_to_stop != nullptr) {
        transport_to_stop->Stop();
        transport_to_stop.reset();
    }
    if (should_stop_pool) {
        thread_pool_.Stop(true);
    }
    event_loop_.Stop();
}

bool CommRuntime::IsRunning() const noexcept {
    axon::osal::LockGuard<axon::osal::Mutex> guard(lifecycle_mutex_);
    return running_;
}

axon::core::Result<Publisher> CommRuntime::CreatePublisher(
    std::string_view topic, const QosPolicy& qos) noexcept {
    axon::osal::LockGuard<axon::osal::Mutex> guard(lifecycle_mutex_);
    if (!running_ || transport_ == nullptr) {
        return axon::core::Result<Publisher>::Err(
            MakeCommError(axon::core::StatusCode::kUnavailable));
    }
    if (topic.empty()) {
        return axon::core::Result<Publisher>::Err(
            MakeCommError(axon::core::StatusCode::kInvalidArgument));
    }

    try {
        Publisher pub(transport_.get(), metrics_, std::string(topic), qos);
        return axon::core::Result<Publisher>::Ok(std::move(pub));
    } catch (const std::bad_alloc&) {
        return axon::core::Result<Publisher>::Err(
            MakeCommError(axon::core::StatusCode::kBufferTooSmall));
    } catch (...) {
        return axon::core::Result<Publisher>::Err(
            MakeCommError(axon::core::StatusCode::kInternalError));
    }
}

axon::core::Result<Subscriber> CommRuntime::CreateSubscriber(
    std::string_view topic, MessageCallback callback, const QosPolicy& qos) noexcept {
    ITransport* transport = nullptr;
    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(lifecycle_mutex_);
        if (!running_ || transport_ == nullptr) {
            return axon::core::Result<Subscriber>::Err(
                MakeCommError(axon::core::StatusCode::kUnavailable));
        }
        transport = transport_.get();
    }

    if (topic.empty() || !callback) {
        return axon::core::Result<Subscriber>::Err(
            MakeCommError(axon::core::StatusCode::kInvalidArgument));
    }

    auto sub_res = transport->Subscribe(topic, std::move(callback), qos.dispatch_mode);
    if (!sub_res.HasValue()) {
        return axon::core::Result<Subscriber>::Err(sub_res.Error());
    }

    try {
        Subscriber sub(transport, std::string(topic), sub_res.Value());
        return axon::core::Result<Subscriber>::Ok(std::move(sub));
    } catch (const std::bad_alloc&) {
        (void)transport->Unsubscribe(sub_res.Value());
        return axon::core::Result<Subscriber>::Err(
            MakeCommError(axon::core::StatusCode::kBufferTooSmall));
    }
}

axon::core::Result<RpcServer> CommRuntime::CreateRpcServer(
    std::string_view service, const QosPolicy& qos) noexcept {
    ITransport* transport = nullptr;
    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(lifecycle_mutex_);
        if (!running_ || transport_ == nullptr) {
            return axon::core::Result<RpcServer>::Err(
                MakeCommError(axon::core::StatusCode::kUnavailable));
        }
        transport = transport_.get();
    }
    return RpcServer::Create(transport, service, qos);
}

axon::core::Result<RpcClient> CommRuntime::CreateRpcClient(const QosPolicy& qos) noexcept {
    ITransport* transport = nullptr;
    std::shared_ptr<detail::RuntimeMetricsStore> metrics_ref{};
    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(lifecycle_mutex_);
        if (!running_ || transport_ == nullptr) {
            return axon::core::Result<RpcClient>::Err(
                MakeCommError(axon::core::StatusCode::kUnavailable));
        }
        transport = transport_.get();
        metrics_ref = metrics_;
    }

    const std::uint64_t client_id = next_client_id_.fetch_add(1U, std::memory_order_relaxed);
    return RpcClient::Create(transport, &event_loop_, std::move(metrics_ref), client_id, qos);
}

axon::core::Result<CommMonitor> CommRuntime::CreateMonitor() noexcept {
    axon::osal::LockGuard<axon::osal::Mutex> guard(lifecycle_mutex_);
    if (!running_) {
        return axon::core::Result<CommMonitor>::Err(
            MakeCommError(axon::core::StatusCode::kUnavailable));
    }

    CommMonitor monitor(&event_loop_, [this]() noexcept { return SnapshotMetrics(); });
    return axon::core::Result<CommMonitor>::Ok(std::move(monitor));
}

CommMetrics CommRuntime::SnapshotMetrics() const noexcept {
    CommMetrics out{};
    axon::osal::LockGuard<axon::osal::Mutex> guard(lifecycle_mutex_);
    if (transport_ != nullptr) {
        out = transport_->SnapshotMetrics();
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

TransportKind CommRuntime::ActiveTransportKind() const noexcept {
    axon::osal::LockGuard<axon::osal::Mutex> guard(lifecycle_mutex_);
    if (transport_ != nullptr) {
        return transport_->Kind();
    }
    return config_.default_transport;
}

}  // namespace axon::comm
