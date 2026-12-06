#include <axon/comm/rpc.h>

#include <axon/comm/runtime.h>
#include <axon/io/event_loop.h>
#include <axon/io/timer_handle.h>
#include <axon/osal/clock.h>
#include <axon/osal/sync.h>

#include <array>
#include <atomic>
#include <cstring>
#include <new>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

namespace axon::comm {

namespace {

constexpr std::size_t kReplyClientIdBytes = 8U;
constexpr std::size_t kRpcErrorPayloadBytes = 4U;

void WriteLe16(std::uint8_t* dst, std::uint16_t val) noexcept {
    dst[0] = static_cast<std::uint8_t>(val & 0xFFU);
    dst[1] = static_cast<std::uint8_t>((val >> 8U) & 0xFFU);
}

void WriteLe64(std::uint8_t* dst, std::uint64_t val) noexcept {
    for (std::size_t i = 0U; i < 8U; ++i) {
        dst[i] = static_cast<std::uint8_t>((val >> (i * 8U)) & 0xFFU);
    }
}

[[nodiscard]] std::uint16_t ReadLe16(const std::uint8_t* src) noexcept {
    return static_cast<std::uint16_t>(static_cast<std::uint16_t>(src[0]) |
                                      (static_cast<std::uint16_t>(src[1]) << 8U));
}

[[nodiscard]] std::uint64_t ReadLe64(const std::uint8_t* src) noexcept {
    std::uint64_t out = 0U;
    for (std::size_t i = 0U; i < 8U; ++i) {
        out |= (static_cast<std::uint64_t>(src[i]) << (i * 8U));
    }
    return out;
}

[[nodiscard]] std::string BuildRpcRequestTopic(std::string_view service,
                                               std::string_view method) {
    std::string topic;
    topic.reserve(14U + service.size() + method.size());
    topic.append("axon/rpc/req/");
    topic.append(service);
    topic.push_back('/');
    topic.append(method);
    return topic;
}

[[nodiscard]] std::string BuildRpcReplyTopic(std::uint64_t client_id) {
    return std::string("axon/rpc/rep/") + std::to_string(client_id);
}

}  // namespace

// --- RpcContext ---

RpcContext::RpcContext(ITransport* transport,
                       const FrameHeader& header,
                       axon::core::ConstByteSpan payload,
                       std::string reply_topic) noexcept
    : transport_(transport),
      header_(header),
      payload_(payload),
      reply_topic_(std::move(reply_topic)) {}

axon::core::Result<void> RpcContext::Reply(axon::core::ConstByteSpan response_payload) noexcept {
    if (replied_) {
        return axon::core::Result<void>::Err(
            MakeCommError(axon::core::StatusCode::kAlreadyExists));
    }
    if (transport_ == nullptr || reply_topic_.empty()) {
        return axon::core::Result<void>::Err(
            MakeCommError(axon::core::StatusCode::kUnavailable));
    }
    if (response_payload.Size() > kMaxFramePayloadSize) {
        return axon::core::Result<void>::Err(
            MakeCommError(axon::core::StatusCode::kInvalidArgument));
    }

    FrameHeader resp_header{};
    resp_header.magic = kFrameMagic;
    resp_header.version = kFrameVersion;
    resp_header.type = FrameType::kRpcResponse;
    resp_header.flags = 0U;
    resp_header.endpoint_hash = ComputeEndpointHash(reply_topic_);
    resp_header.correlation_id = header_.correlation_id;
    resp_header.timestamp_ns = axon::osal::MonotonicNowNs();
    resp_header.payload_size = static_cast<std::uint32_t>(response_payload.Size());
    resp_header.header_crc32 = ComputeHeaderCrc32(resp_header);

    replied_ = true;
    return transport_->Publish(reply_topic_, resp_header, response_payload);
}

axon::core::Result<void> RpcContext::ReplyError(axon::core::ErrorCode error) noexcept {
    if (replied_) {
        return axon::core::Result<void>::Err(
            MakeCommError(axon::core::StatusCode::kAlreadyExists));
    }
    if (transport_ == nullptr || reply_topic_.empty()) {
        return axon::core::Result<void>::Err(
            MakeCommError(axon::core::StatusCode::kUnavailable));
    }

    std::array<std::uint8_t, kRpcErrorPayloadBytes> err_bytes{};
    WriteLe16(err_bytes.data() + 0U, static_cast<std::uint16_t>(error.domain));
    WriteLe16(err_bytes.data() + 2U, static_cast<std::uint16_t>(error.code));

    FrameHeader resp_header{};
    resp_header.magic = kFrameMagic;
    resp_header.version = kFrameVersion;
    resp_header.type = FrameType::kRpcError;
    resp_header.flags = 0U;
    resp_header.endpoint_hash = ComputeEndpointHash(reply_topic_);
    resp_header.correlation_id = header_.correlation_id;
    resp_header.timestamp_ns = axon::osal::MonotonicNowNs();
    resp_header.payload_size = static_cast<std::uint32_t>(err_bytes.size());
    resp_header.header_crc32 = ComputeHeaderCrc32(resp_header);

    replied_ = true;
    return transport_->Publish(
        reply_topic_, resp_header, axon::core::ConstByteSpan(err_bytes.data(), err_bytes.size()));
}

// --- RpcServer ---

struct RpcServer::Impl {
    ITransport* transport{nullptr};
    std::string service_name{};
    QosPolicy qos{};
    mutable axon::osal::Mutex mutex{};
    std::unordered_map<std::string, SubscriptionToken> methods{};
    EndpointState state{EndpointState::kStopped};
};

RpcServer::RpcServer(std::shared_ptr<Impl> impl) noexcept : impl_(std::move(impl)) {}

RpcServer::RpcServer(RpcServer&& other) noexcept : impl_(std::move(other.impl_)) {}

RpcServer& RpcServer::operator=(RpcServer&& other) noexcept {
    if (this != &other) {
        Stop();
        impl_ = std::move(other.impl_);
    }
    return *this;
}

RpcServer::~RpcServer() noexcept { Stop(); }

axon::core::Result<void> RpcServer::RegisterMethod(
    std::string_view method, RpcMethodHandler handler) noexcept {
    if (impl_ == nullptr || impl_->transport == nullptr) {
        return axon::core::Result<void>::Err(
            MakeCommError(axon::core::StatusCode::kUnavailable));
    }
    if (method.empty() || !handler) {
        return axon::core::Result<void>::Err(
            MakeCommError(axon::core::StatusCode::kInvalidArgument));
    }

    std::string method_key;
    std::string req_topic;
    try {
        method_key = std::string(method);
        req_topic = BuildRpcRequestTopic(impl_->service_name, method);
    } catch (const std::bad_alloc&) {
        return axon::core::Result<void>::Err(
            MakeCommError(axon::core::StatusCode::kBufferTooSmall));
    }

    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(impl_->mutex);
        if (impl_->state != EndpointState::kReady) {
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kUnavailable));
        }
        if (impl_->methods.find(method_key) != impl_->methods.end()) {
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kAlreadyExists));
        }
    }

    ITransport* transport = impl_->transport;
    FrameHandler frame_cb = [transport, cb = std::move(handler)](const FrameView& frame) noexcept {
        if (frame.header.type != FrameType::kRpcRequest ||
            frame.payload.Size() < kReplyClientIdBytes) {
            return;
        }
        const std::uint64_t reply_client_id = ReadLe64(frame.payload.Data());
        const axon::core::ConstByteSpan user_payload = frame.payload.Subspan(kReplyClientIdBytes);
        try {
            RpcContext ctx(
                transport, frame.header, user_payload, BuildRpcReplyTopic(reply_client_id));
            cb(ctx);
        } catch (...) {
            // 隔离服务端业务回调异常
        }
    };

    auto sub_res = transport->Subscribe(req_topic, std::move(frame_cb), impl_->qos.dispatch_mode);
    if (!sub_res.HasValue()) {
        return axon::core::Result<void>::Err(sub_res.Error());
    }

    const SubscriptionToken token = sub_res.Value();
    bool registered = false;
    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(impl_->mutex);
        if (impl_->state == EndpointState::kReady &&
            impl_->methods.find(method_key) == impl_->methods.end()) {
            try {
                impl_->methods.emplace(std::move(method_key), token);
                registered = true;
            } catch (...) {
                registered = false;
            }
        }
    }

    if (!registered) {
        (void)transport->Unsubscribe(token);
        return axon::core::Result<void>::Err(
            MakeCommError(axon::core::StatusCode::kAlreadyExists));
    }
    return axon::core::Result<void>::Ok();
}

axon::core::Result<void> RpcServer::UnregisterMethod(std::string_view method) noexcept {
    if (impl_ == nullptr || impl_->transport == nullptr) {
        return axon::core::Result<void>::Err(
            MakeCommError(axon::core::StatusCode::kUnavailable));
    }
    if (method.empty()) {
        return axon::core::Result<void>::Err(
            MakeCommError(axon::core::StatusCode::kInvalidArgument));
    }

    SubscriptionToken token = kInvalidToken;
    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(impl_->mutex);
        const auto it = impl_->methods.find(std::string(method));
        if (it == impl_->methods.end()) {
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kNotFound));
        }
        token = it->second;
        impl_->methods.erase(it);
    }

    return impl_->transport->Unsubscribe(token);
}

void RpcServer::Stop() noexcept {
    if (impl_ == nullptr) {
        return;
    }

    std::vector<SubscriptionToken> tokens{};
    ITransport* transport = nullptr;
    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(impl_->mutex);
        if (impl_->state == EndpointState::kStopped) {
            return;
        }
        impl_->state = EndpointState::kStopping;
        transport = impl_->transport;
        tokens.reserve(impl_->methods.size());
        for (const auto& kv : impl_->methods) {
            tokens.push_back(kv.second);
        }
        impl_->methods.clear();
    }

    if (transport != nullptr) {
        for (const SubscriptionToken token : tokens) {
            (void)transport->Unsubscribe(token);
        }
    }

    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(impl_->mutex);
        impl_->transport = nullptr;
        impl_->state = EndpointState::kStopped;
    }
}

std::string_view RpcServer::ServiceName() const noexcept {
    if (impl_ == nullptr) {
        return {};
    }
    return impl_->service_name;
}

EndpointState RpcServer::State() const noexcept {
    if (impl_ == nullptr) {
        return EndpointState::kStopped;
    }
    axon::osal::LockGuard<axon::osal::Mutex> guard(impl_->mutex);
    return impl_->state;
}

// --- RpcClient ---

struct RpcClient::Impl {
    struct PendingCall {
        RpcResponseCallback callback{};
        std::uint64_t start_ns{0U};
        axon::io::TimerHandle timer_handle{};
    };

    ITransport* transport{nullptr};
    axon::io::EventLoop* loop{nullptr};
    std::shared_ptr<detail::RuntimeMetricsStore> metrics{};
    std::uint64_t client_id{0U};
    std::string reply_topic{};
    QosPolicy qos{};
    SubscriptionToken reply_token{kInvalidToken};

    mutable axon::osal::Mutex pending_mutex{};
    std::unordered_map<std::uint64_t, PendingCall> pending_calls{};
    std::atomic<std::uint64_t> next_correlation_id{1U};
    EndpointState state{EndpointState::kStopped};

    void OnReplyFrame(const FrameView& frame) noexcept {
        if (frame.header.type != FrameType::kRpcResponse &&
            frame.header.type != FrameType::kRpcError) {
            return;
        }

        PendingCall call{};
        bool found = false;
        {
            axon::osal::LockGuard<axon::osal::Mutex> guard(pending_mutex);
            const auto it = pending_calls.find(frame.header.correlation_id);
            if (it != pending_calls.end()) {
                call = std::move(it->second);
                pending_calls.erase(it);
                found = true;
            }
        }

        if (!found) {
            if (metrics != nullptr) {
                metrics->rpc_late_responses_dropped.fetch_add(1U, std::memory_order_relaxed);
            }
            return;
        }

        if (loop != nullptr && call.timer_handle.Valid()) {
            (void)loop->CancelTimer(call.timer_handle);
        }

        const std::uint64_t now_ns = axon::osal::MonotonicNowNs();
        if (metrics != nullptr && now_ns >= call.start_ns) {
            metrics->last_rpc_rtt_ns.store(now_ns - call.start_ns, std::memory_order_relaxed);
        }

        if (frame.header.type == FrameType::kRpcError) {
            axon::core::ErrorCode remote_err = MakeCommError(axon::core::StatusCode::kInternalError);
            if (frame.payload.Size() >= kRpcErrorPayloadBytes) {
                remote_err.domain =
                    static_cast<axon::core::ErrorDomain>(ReadLe16(frame.payload.Data() + 0U));
                remote_err.code =
                    static_cast<axon::core::StatusCode>(ReadLe16(frame.payload.Data() + 2U));
            }
            if (call.callback) {
                call.callback(axon::core::Result<axon::core::ConstByteSpan>::Err(remote_err));
            }
            return;
        }

        if (call.callback) {
            call.callback(axon::core::Result<axon::core::ConstByteSpan>::Ok(frame.payload));
        }
    }

    void OnTimeout(std::uint64_t correlation_id) noexcept {
        PendingCall call{};
        bool found = false;
        {
            axon::osal::LockGuard<axon::osal::Mutex> guard(pending_mutex);
            const auto it = pending_calls.find(correlation_id);
            if (it != pending_calls.end()) {
                call = std::move(it->second);
                pending_calls.erase(it);
                found = true;
            }
        }

        if (!found) {
            return;
        }

        if (metrics != nullptr) {
            metrics->rpc_timeouts.fetch_add(1U, std::memory_order_relaxed);
        }
        if (call.callback) {
            call.callback(axon::core::Result<axon::core::ConstByteSpan>::Err(
                MakeCommError(axon::core::StatusCode::kTimeout)));
        }
    }
};

RpcClient::RpcClient(std::shared_ptr<Impl> impl) noexcept : impl_(std::move(impl)) {}

RpcClient::RpcClient(RpcClient&& other) noexcept : impl_(std::move(other.impl_)) {}

RpcClient& RpcClient::operator=(RpcClient&& other) noexcept {
    if (this != &other) {
        Stop();
        impl_ = std::move(other.impl_);
    }
    return *this;
}

RpcClient::~RpcClient() noexcept { Stop(); }

axon::core::Result<void> RpcClient::AsyncCall(
    std::string_view service,
    std::string_view method,
    axon::core::ConstByteSpan request,
    axon::osal::Milliseconds timeout,
    RpcResponseCallback callback) noexcept {
    if (impl_ == nullptr || impl_->transport == nullptr || impl_->loop == nullptr) {
        return axon::core::Result<void>::Err(
            MakeCommError(axon::core::StatusCode::kUnavailable));
    }
    if (service.empty() || method.empty() || timeout.count() <= 0 || !callback ||
        request.Size() > (kMaxFramePayloadSize - kReplyClientIdBytes)) {
        return axon::core::Result<void>::Err(
            MakeCommError(axon::core::StatusCode::kInvalidArgument));
    }

    std::string req_topic;
    try {
        req_topic = BuildRpcRequestTopic(service, method);
    } catch (const std::bad_alloc&) {
        return axon::core::Result<void>::Err(
            MakeCommError(axon::core::StatusCode::kBufferTooSmall));
    }

    const std::uint64_t correlation_id =
        impl_->next_correlation_id.fetch_add(1U, std::memory_order_relaxed);
    const std::uint64_t start_ns = axon::osal::MonotonicNowNs();

    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(impl_->pending_mutex);
        if (impl_->state != EndpointState::kReady) {
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kUnavailable));
        }
        if (impl_->pending_calls.size() >= impl_->qos.max_pending_rpc) {
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kBufferTooSmall));
        }
        try {
            Impl::PendingCall entry{};
            entry.callback = std::move(callback);
            entry.start_ns = start_ns;
            impl_->pending_calls.emplace(correlation_id, std::move(entry));
        } catch (const std::bad_alloc&) {
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kBufferTooSmall));
        }
    }

    std::weak_ptr<Impl> weak_impl = impl_;
    auto timer_res = impl_->loop->ScheduleOnce(
        std::chrono::duration_cast<axon::osal::Nanoseconds>(timeout),
        [weak_impl, correlation_id]() noexcept {
            if (auto locked = weak_impl.lock()) {
                locked->OnTimeout(correlation_id);
            }
        });

    if (!timer_res.HasValue()) {
        axon::osal::LockGuard<axon::osal::Mutex> guard(impl_->pending_mutex);
        impl_->pending_calls.erase(correlation_id);
        return axon::core::Result<void>::Err(timer_res.Error());
    }

    const axon::io::TimerHandle timer_handle = timer_res.Value();
    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(impl_->pending_mutex);
        const auto it = impl_->pending_calls.find(correlation_id);
        if (it != impl_->pending_calls.end()) {
            it->second.timer_handle = timer_handle;
        }
    }

    // 拼装线格式请求载荷：[8B LE client_id][user request]
    const std::size_t wire_size = kReplyClientIdBytes + request.Size();
    constexpr std::size_t kStackWireBytes = 4096U + kReplyClientIdBytes;
    std::array<std::uint8_t, kStackWireBytes> stack_buf{};
    std::vector<std::uint8_t> heap_buf{};
    std::uint8_t* wire_ptr = nullptr;

    if (wire_size <= kStackWireBytes) {
        wire_ptr = stack_buf.data();
    } else {
        try {
            heap_buf.resize(wire_size);
            wire_ptr = heap_buf.data();
        } catch (const std::bad_alloc&) {
            {
                axon::osal::LockGuard<axon::osal::Mutex> guard(impl_->pending_mutex);
                impl_->pending_calls.erase(correlation_id);
            }
            (void)impl_->loop->CancelTimer(timer_handle);
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kBufferTooSmall));
        }
    }

    WriteLe64(wire_ptr, impl_->client_id);
    if (!request.Empty()) {
        std::memcpy(wire_ptr + kReplyClientIdBytes, request.Data(), request.Size());
    }

    FrameHeader header{};
    header.magic = kFrameMagic;
    header.version = kFrameVersion;
    header.type = FrameType::kRpcRequest;
    header.flags = 0U;
    header.endpoint_hash = ComputeEndpointHash(req_topic);
    header.correlation_id = correlation_id;
    header.timestamp_ns = start_ns;
    header.payload_size = static_cast<std::uint32_t>(wire_size);
    header.header_crc32 = ComputeHeaderCrc32(header);

    if (impl_->metrics != nullptr) {
        impl_->metrics->rpc_requests.fetch_add(1U, std::memory_order_relaxed);
    }

    auto pub_res = impl_->transport->Publish(
        req_topic, header, axon::core::ConstByteSpan(wire_ptr, wire_size));
    if (!pub_res.HasValue()) {
        // 同步发送失败：撤销挂起表与定时器，严格保证不触发异步回调（闭嘴原则）
        {
            axon::osal::LockGuard<axon::osal::Mutex> guard(impl_->pending_mutex);
            impl_->pending_calls.erase(correlation_id);
        }
        (void)impl_->loop->CancelTimer(timer_handle);
        return axon::core::Result<void>::Err(pub_res.Error());
    }

    return axon::core::Result<void>::Ok();
}

axon::core::Result<std::size_t> RpcClient::Call(
    std::string_view service,
    std::string_view method,
    axon::core::ConstByteSpan request,
    axon::core::ByteSpan response_buffer,
    axon::osal::Milliseconds timeout) noexcept {
    struct SyncWaitState {
        axon::osal::Mutex mutex{};
        axon::osal::ConditionVariable cv{};
        bool done{false};
        axon::core::Result<std::size_t> result{
            axon::core::Result<std::size_t>::Err(
                MakeCommError(axon::core::StatusCode::kInternalError))};
    };

    std::shared_ptr<SyncWaitState> wait_state{};
    try {
        wait_state = std::make_shared<SyncWaitState>();
    } catch (const std::bad_alloc&) {
        return axon::core::Result<std::size_t>::Err(
            MakeCommError(axon::core::StatusCode::kBufferTooSmall));
    }

    auto async_res = AsyncCall(
        service,
        method,
        request,
        timeout,
        [wait_state, response_buffer](
            axon::core::Result<axon::core::ConstByteSpan> resp) noexcept {
            axon::osal::LockGuard<axon::osal::Mutex> guard(wait_state->mutex);
            if (!resp.HasValue()) {
                wait_state->result = axon::core::Result<std::size_t>::Err(resp.Error());
            } else {
                const axon::core::ConstByteSpan src = resp.Value();
                if (src.Size() > response_buffer.Size()) {
                    wait_state->result = axon::core::Result<std::size_t>::Err(
                        MakeCommError(axon::core::StatusCode::kBufferTooSmall));
                } else {
                    if (!src.Empty()) {
                        std::memcpy(response_buffer.Data(), src.Data(), src.Size());
                    }
                    wait_state->result = axon::core::Result<std::size_t>::Ok(src.Size());
                }
            }
            wait_state->done = true;
            wait_state->cv.NotifyOne();
        });

    if (!async_res.HasValue()) {
        return axon::core::Result<std::size_t>::Err(async_res.Error());
    }

    axon::osal::UniqueLock lock(wait_state->mutex);
    wait_state->cv.Wait(lock, [&wait_state]() noexcept { return wait_state->done; });
    return wait_state->result;
}

void RpcClient::Stop() noexcept {
    if (impl_ == nullptr) {
        return;
    }

    ITransport* transport = nullptr;
    axon::io::EventLoop* loop = nullptr;
    SubscriptionToken reply_token = kInvalidToken;
    std::vector<Impl::PendingCall> cancelled{};

    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(impl_->pending_mutex);
        if (impl_->state == EndpointState::kStopped) {
            return;
        }
        impl_->state = EndpointState::kStopping;
        transport = impl_->transport;
        loop = impl_->loop;
        reply_token = impl_->reply_token;
        impl_->reply_token = kInvalidToken;

        cancelled.reserve(impl_->pending_calls.size());
        for (auto& kv : impl_->pending_calls) {
            cancelled.push_back(std::move(kv.second));
        }
        impl_->pending_calls.clear();
    }

    // 释放锁后退订响应通道并取消所有超时定时器
    if (transport != nullptr && reply_token != kInvalidToken) {
        (void)transport->Unsubscribe(reply_token);
    }

    for (auto& call : cancelled) {
        if (loop != nullptr && call.timer_handle.Valid()) {
            (void)loop->CancelTimer(call.timer_handle);
        }
        if (call.callback) {
            call.callback(axon::core::Result<axon::core::ConstByteSpan>::Err(
                MakeCommError(axon::core::StatusCode::kUnavailable)));
        }
    }

    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(impl_->pending_mutex);
        impl_->transport = nullptr;
        impl_->loop = nullptr;
        impl_->state = EndpointState::kStopped;
    }
}

EndpointState RpcClient::State() const noexcept {
    if (impl_ == nullptr) {
        return EndpointState::kStopped;
    }
    axon::osal::LockGuard<axon::osal::Mutex> guard(impl_->pending_mutex);
    return impl_->state;
}

const QosPolicy& RpcClient::Qos() const noexcept {
    static const QosPolicy kDefaultQos{};
    if (impl_ == nullptr) {
        return kDefaultQos;
    }
    return impl_->qos;
}

void RpcClient::RecordSerializeError() noexcept {
    if (impl_ != nullptr && impl_->metrics != nullptr) {
        impl_->metrics->serialize_errors.fetch_add(1U, std::memory_order_relaxed);
    }
}

// --- 内部工厂方法（供 CommRuntime 调用）---

axon::core::Result<RpcServer> RpcServer::Create(
    ITransport* transport, std::string_view service, const QosPolicy& qos) noexcept {
    if (transport == nullptr || !transport->IsRunning()) {
        return axon::core::Result<RpcServer>::Err(
            MakeCommError(axon::core::StatusCode::kUnavailable));
    }
    if (service.empty()) {
        return axon::core::Result<RpcServer>::Err(
            MakeCommError(axon::core::StatusCode::kInvalidArgument));
    }
    try {
        auto impl = std::make_shared<RpcServer::Impl>();
        impl->transport = transport;
        impl->service_name = std::string(service);
        impl->qos = qos;
        impl->state = EndpointState::kReady;
        return axon::core::Result<RpcServer>::Ok(RpcServer(std::move(impl)));
    } catch (const std::bad_alloc&) {
        return axon::core::Result<RpcServer>::Err(
            MakeCommError(axon::core::StatusCode::kBufferTooSmall));
    } catch (...) {
        return axon::core::Result<RpcServer>::Err(
            MakeCommError(axon::core::StatusCode::kInternalError));
    }
}

axon::core::Result<RpcClient> RpcClient::Create(
    ITransport* transport,
    axon::io::EventLoop* loop,
    std::shared_ptr<detail::RuntimeMetricsStore> metrics,
    std::uint64_t client_id,
    const QosPolicy& qos) noexcept {
    if (transport == nullptr || !transport->IsRunning() || loop == nullptr || !loop->IsRunning()) {
        return axon::core::Result<RpcClient>::Err(
            MakeCommError(axon::core::StatusCode::kUnavailable));
    }
    try {
        auto impl = std::make_shared<RpcClient::Impl>();
        impl->transport = transport;
        impl->loop = loop;
        impl->metrics = std::move(metrics);
        impl->client_id = client_id;
        impl->reply_topic = BuildRpcReplyTopic(client_id);
        impl->qos = qos;
        impl->state = EndpointState::kStarting;

        std::weak_ptr<RpcClient::Impl> weak_impl = impl;
        auto sub_res = transport->Subscribe(
            impl->reply_topic,
            [weak_impl](const FrameView& frame) noexcept {
                if (auto locked = weak_impl.lock()) {
                    locked->OnReplyFrame(frame);
                }
            },
            qos.dispatch_mode);

        if (!sub_res.HasValue()) {
            return axon::core::Result<RpcClient>::Err(sub_res.Error());
        }

        impl->reply_token = sub_res.Value();
        impl->state = EndpointState::kReady;
        return axon::core::Result<RpcClient>::Ok(RpcClient(std::move(impl)));
    } catch (const std::bad_alloc&) {
        return axon::core::Result<RpcClient>::Err(
            MakeCommError(axon::core::StatusCode::kBufferTooSmall));
    } catch (...) {
        return axon::core::Result<RpcClient>::Err(
            MakeCommError(axon::core::StatusCode::kInternalError));
    }
}

}  // namespace axon::comm
