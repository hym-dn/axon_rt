#include <axon/comm/rpc.h>

#include <axon/comm/runtime.h>
#include <axon/core/endian.h>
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
constexpr std::size_t kStackReqTopicBytes = 256U;

[[nodiscard]] std::string BuildRpcRequestTopic(std::string_view service, std::string_view method) {
    std::string topic;
    topic.reserve(14U + service.size() + method.size());
    topic.append("axon/rpc/req/");
    topic.append(service);
    topic.push_back('/');
    topic.append(method);
    return topic;
}

[[nodiscard]] std::string_view FormatRpcRequestTopicToStack(
    std::string_view service, std::string_view method,
    std::array<char, kStackReqTopicBytes>& stack_buf, std::string& overflow_buf) noexcept {
    constexpr std::string_view kPrefix = "axon/rpc/req/";
    const std::size_t total = kPrefix.size() + service.size() + 1U + method.size();
    if (total <= stack_buf.size()) {
        char* p = stack_buf.data();
        std::memcpy(p, kPrefix.data(), kPrefix.size());
        p += kPrefix.size();
        if (!service.empty()) {
            std::memcpy(p, service.data(), service.size());
            p += service.size();
        }
        *p++ = '/';
        if (!method.empty()) {
            std::memcpy(p, method.data(), method.size());
        }
        return std::string_view(stack_buf.data(), total);
    }
    try {
        overflow_buf = BuildRpcRequestTopic(service, method);
        return overflow_buf;
    } catch (...) {
        return {};
    }
}

[[nodiscard]] std::string_view FormatRpcReplyTopicToStack(std::uint64_t client_id,
                                                          std::array<char, 40U>& buf) noexcept {
    constexpr std::string_view kPrefix = "axon/rpc/rep/";
    std::memcpy(buf.data(), kPrefix.data(), kPrefix.size());

    std::array<char, 20U> digits{};
    std::size_t digit_count = 0U;
    std::uint64_t value = client_id;
    do {
        digits[digit_count++] = static_cast<char>('0' + (value % 10U));
        value /= 10U;
    } while (value > 0U);

    char* dst = buf.data() + kPrefix.size();
    for (std::size_t i = 0U; i < digit_count; ++i) {
        dst[i] = digits[digit_count - 1U - i];
    }
    return std::string_view(buf.data(), kPrefix.size() + digit_count);
}

[[nodiscard]] std::string BuildRpcReplyTopic(std::uint64_t client_id) {
    std::array<char, 40U> buf{};
    return std::string(FormatRpcReplyTopicToStack(client_id, buf));
}

}  // namespace

// --- RpcContext ---

RpcContext::RpcContext(std::weak_ptr<ITransport> transport, const FrameHeader& header,
                       axon::core::ConstByteSpan payload, std::string_view reply_topic,
                       std::uint64_t peer_client_id) noexcept
    : transport_(std::move(transport)),
      header_(header),
      payload_(payload),
      peer_client_id_(peer_client_id) {
    if (!reply_topic.empty() && reply_topic.size() <= reply_topic_buf_.size()) {
        std::memcpy(reply_topic_buf_.data(), reply_topic.data(), reply_topic.size());
        reply_topic_len_ = reply_topic.size();
    }
}

RpcContext::RpcContext(
    const FrameHeader& header, axon::core::ConstByteSpan payload,
    std::function<axon::core::Result<void>(axon::core::ConstByteSpan)> direct_reply_ok,
    std::function<axon::core::Result<void>(axon::core::ErrorCode)> direct_reply_err,
    std::uint64_t peer_client_id) noexcept
    : header_(header),
      payload_(payload),
      direct_reply_ok_(std::move(direct_reply_ok)),
      direct_reply_err_(std::move(direct_reply_err)),
      peer_client_id_(peer_client_id) {}

axon::core::Result<void> RpcContext::Reply(axon::core::ConstByteSpan response_payload) noexcept {
    if (replied_) {
        return axon::core::Result<void>::Err(MakeCommError(axon::core::StatusCode::kAlreadyExists));
    }
    if (response_payload.Size() > kMaxFramePayloadSize) {
        return axon::core::Result<void>::Err(
            MakeCommError(axon::core::StatusCode::kInvalidArgument));
    }

    if (direct_reply_ok_) {
        replied_ = true;
        const auto res = direct_reply_ok_(response_payload);
        if (!res.HasValue()) {
            replied_ = false;
        }
        return res;
    }

    auto transport = transport_.lock();
    const std::string_view reply_topic = ReplyTopicView();
    if (transport == nullptr || reply_topic.empty()) {
        return axon::core::Result<void>::Err(MakeCommError(axon::core::StatusCode::kUnavailable));
    }

    FrameHeader resp_header{};
    resp_header.magic = kFrameMagic;
    resp_header.version = kFrameVersion;
    resp_header.type = FrameType::kRpcResponse;
    resp_header.flags = 0U;
    resp_header.endpoint_hash = ComputeEndpointHash(reply_topic);
    resp_header.correlation_id = header_.correlation_id;
    resp_header.timestamp_ns = axon::osal::MonotonicNowNs();
    resp_header.payload_size = static_cast<std::uint32_t>(response_payload.Size());
    resp_header.header_crc32 = ComputeHeaderCrc32(resp_header);

    replied_ = true;
    const auto res = transport->Publish(reply_topic, resp_header, response_payload);
    if (!res.HasValue()) {
        replied_ = false;
    }
    return res;
}

axon::core::Result<LoanedBuffer> RpcContext::LoanReplyBuffer(std::size_t payload_size) noexcept {
    if (replied_) {
        return axon::core::Result<LoanedBuffer>::Err(
            MakeCommError(axon::core::StatusCode::kAlreadyExists));
    }
    if (payload_size > kMaxFramePayloadSize) {
        return axon::core::Result<LoanedBuffer>::Err(
            MakeCommError(axon::core::StatusCode::kInvalidArgument));
    }
    if (direct_reply_ok_ || direct_reply_err_) {
        return axon::core::Result<LoanedBuffer>::Err(
            MakeCommError(axon::core::StatusCode::kUnavailable));
    }

    auto transport = transport_.lock();
    const std::string_view reply_topic = ReplyTopicView();
    if (transport == nullptr || reply_topic.empty()) {
        return axon::core::Result<LoanedBuffer>::Err(
            MakeCommError(axon::core::StatusCode::kUnavailable));
    }
    return transport->LoanSendBuffer(payload_size);
}

axon::core::Result<void> RpcContext::CommitReply(LoanedBuffer&& buffer) noexcept {
    if (replied_) {
        buffer.Abort();
        return axon::core::Result<void>::Err(MakeCommError(axon::core::StatusCode::kAlreadyExists));
    }
    if (direct_reply_ok_ || direct_reply_err_) {
        buffer.Abort();
        return axon::core::Result<void>::Err(MakeCommError(axon::core::StatusCode::kUnavailable));
    }
    if (!buffer.Valid() || buffer.PrefixBytes() != 0U || buffer.Size() > kMaxFramePayloadSize) {
        buffer.Abort();
        return axon::core::Result<void>::Err(
            MakeCommError(axon::core::StatusCode::kInvalidArgument));
    }

    auto transport = transport_.lock();
    const std::string_view reply_topic = ReplyTopicView();
    if (transport == nullptr || reply_topic.empty()) {
        buffer.Abort();
        return axon::core::Result<void>::Err(MakeCommError(axon::core::StatusCode::kUnavailable));
    }

    FrameHeader resp_header{};
    resp_header.magic = kFrameMagic;
    resp_header.version = kFrameVersion;
    resp_header.type = FrameType::kRpcResponse;
    resp_header.flags = 0U;
    resp_header.endpoint_hash = ComputeEndpointHash(reply_topic);
    resp_header.correlation_id = header_.correlation_id;
    resp_header.timestamp_ns = axon::osal::MonotonicNowNs();
    resp_header.payload_size = static_cast<std::uint32_t>(buffer.Size());
    resp_header.header_crc32 = ComputeHeaderCrc32(resp_header);

    replied_ = true;
    const auto commit_res =
        transport->CommitSendBuffer(reply_topic, resp_header, std::move(buffer));
    if (!commit_res.HasValue()) {
        replied_ = false;
    }
    return commit_res;
}

axon::core::Result<void> RpcContext::ReplyError(axon::core::ErrorCode error) noexcept {
    if (replied_) {
        return axon::core::Result<void>::Err(MakeCommError(axon::core::StatusCode::kAlreadyExists));
    }

    if (direct_reply_err_) {
        replied_ = true;
        const auto res = direct_reply_err_(error);
        if (!res.HasValue()) {
            replied_ = false;
        }
        return res;
    }

    auto transport = transport_.lock();
    const std::string_view reply_topic = ReplyTopicView();
    if (transport == nullptr || reply_topic.empty()) {
        return axon::core::Result<void>::Err(MakeCommError(axon::core::StatusCode::kUnavailable));
    }

    std::array<std::uint8_t, kRpcErrorPayloadBytes> err_bytes{};
    const axon::core::ByteSpan err_span(err_bytes.data(), err_bytes.size());
    (void)axon::core::WriteLittleEndian16(err_span.Subspan(0U, 2U),
                                          static_cast<std::uint16_t>(error.domain));
    (void)axon::core::WriteLittleEndian16(err_span.Subspan(2U, 2U),
                                          static_cast<std::uint16_t>(error.code));

    FrameHeader resp_header{};
    resp_header.magic = kFrameMagic;
    resp_header.version = kFrameVersion;
    resp_header.type = FrameType::kRpcError;
    resp_header.flags = 0U;
    resp_header.endpoint_hash = ComputeEndpointHash(reply_topic);
    resp_header.correlation_id = header_.correlation_id;
    resp_header.timestamp_ns = axon::osal::MonotonicNowNs();
    resp_header.payload_size = static_cast<std::uint32_t>(err_bytes.size());
    resp_header.header_crc32 = ComputeHeaderCrc32(resp_header);

    replied_ = true;
    const auto res = transport->Publish(
        reply_topic, resp_header, axon::core::ConstByteSpan(err_bytes.data(), err_bytes.size()));
    if (!res.HasValue()) {
        replied_ = false;
    }
    return res;
}

// --- RpcServer ---

struct RpcServer::Impl {
    std::weak_ptr<ITransport> transport{};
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

RpcServer::~RpcServer() noexcept {
    Stop();
}

axon::core::Result<void> RpcServer::RegisterMethod(std::string_view method,
                                                   RpcMethodHandler handler) noexcept {
    if (impl_ == nullptr) {
        return axon::core::Result<void>::Err(MakeCommError(axon::core::StatusCode::kUnavailable));
    }
    auto transport = impl_->transport.lock();
    if (transport == nullptr) {
        return axon::core::Result<void>::Err(MakeCommError(axon::core::StatusCode::kUnavailable));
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

    axon::core::Result<SubscriptionToken> sub_res = axon::core::Result<SubscriptionToken>::Err(
        MakeCommError(axon::core::StatusCode::kInternalError));

    if (IDirectRpcTransport* direct = transport->AsDirectRpc(); direct != nullptr) {
        IDirectRpcTransport::DirectRpcHandler direct_cb =
            [cb = std::move(handler)](
                const FrameHeader& req_header, axon::core::ConstByteSpan request_payload,
                std::function<axon::core::Result<void>(axon::core::ConstByteSpan)> reply_ok,
                std::function<axon::core::Result<void>(axon::core::ErrorCode)> reply_err) noexcept {
                try {
                    RpcContext ctx(req_header, request_payload, std::move(reply_ok),
                                   std::move(reply_err));
                    cb(ctx);
                } catch (...) {
                    // 隔离服务端业务回调异常
                }
            };
        sub_res = direct->RegisterMethod(impl_->service_name, method, std::move(direct_cb));
    } else {
        std::weak_ptr<ITransport> weak_transport = transport;
        FrameHandler frame_cb = [weak_transport,
                                 cb = std::move(handler)](const FrameView& frame) noexcept {
            if (frame.header.type != FrameType::kRpcRequest ||
                frame.payload.Size() < kReplyClientIdBytes) {
                return;
            }
            const std::uint64_t reply_client_id =
                axon::core::ReadLittleEndian64(frame.payload.First(kReplyClientIdBytes)).Value();
            const axon::core::ConstByteSpan user_payload =
                frame.payload.Subspan(kReplyClientIdBytes);
            try {
                std::array<char, 40U> reply_topic_buf{};
                const std::string_view reply_topic =
                    FormatRpcReplyTopicToStack(reply_client_id, reply_topic_buf);
                RpcContext ctx(weak_transport, frame.header, user_payload, reply_topic,
                               reply_client_id);
                cb(ctx);
            } catch (...) {
                // 隔离服务端业务回调异常
            }
        };
        sub_res = transport->Subscribe(req_topic, std::move(frame_cb), impl_->qos.dispatch_mode);
    }

    if (!sub_res.HasValue()) {
        return axon::core::Result<void>::Err(sub_res.Error());
    }

    const SubscriptionToken token = sub_res.Value();
    axon::core::StatusCode fail_status = axon::core::StatusCode::kOk;
    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(impl_->mutex);
        if (impl_->state != EndpointState::kReady) {
            fail_status = axon::core::StatusCode::kUnavailable;
        } else if (impl_->methods.find(method_key) != impl_->methods.end()) {
            fail_status = axon::core::StatusCode::kAlreadyExists;
        } else {
            try {
                impl_->methods.emplace(std::move(method_key), token);
            } catch (...) {
                fail_status = axon::core::StatusCode::kBufferTooSmall;
            }
        }
    }

    if (fail_status != axon::core::StatusCode::kOk) {
        if (IDirectRpcTransport* direct = transport->AsDirectRpc(); direct != nullptr) {
            (void)direct->UnregisterMethod(token);
        } else {
            (void)transport->Unsubscribe(token);
        }
        return axon::core::Result<void>::Err(MakeCommError(fail_status));
    }
    return axon::core::Result<void>::Ok();
}

axon::core::Result<void> RpcServer::UnregisterMethod(std::string_view method) noexcept {
    if (impl_ == nullptr) {
        return axon::core::Result<void>::Err(MakeCommError(axon::core::StatusCode::kUnavailable));
    }
    auto transport = impl_->transport.lock();
    if (transport == nullptr) {
        return axon::core::Result<void>::Err(MakeCommError(axon::core::StatusCode::kUnavailable));
    }
    if (method.empty()) {
        return axon::core::Result<void>::Err(
            MakeCommError(axon::core::StatusCode::kInvalidArgument));
    }

    SubscriptionToken token = kInvalidToken;
    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(impl_->mutex);
        auto it = impl_->methods.begin();
        for (; it != impl_->methods.end(); ++it) {
            if (it->first == method) {
                break;
            }
        }
        if (it == impl_->methods.end()) {
            return axon::core::Result<void>::Err(MakeCommError(axon::core::StatusCode::kNotFound));
        }
        token = it->second;
        impl_->methods.erase(it);
    }

    if (IDirectRpcTransport* direct = transport->AsDirectRpc(); direct != nullptr) {
        return direct->UnregisterMethod(token);
    }
    return transport->Unsubscribe(token);
}

void RpcServer::Stop() noexcept {
    if (impl_ == nullptr) {
        return;
    }

    std::unordered_map<std::string, SubscriptionToken> methods_to_unreg{};
    std::shared_ptr<ITransport> transport{};
    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(impl_->mutex);
        if (impl_->state == EndpointState::kStopped || impl_->state == EndpointState::kStopping) {
            return;
        }
        impl_->state = EndpointState::kStopping;
        transport = impl_->transport.lock();
        methods_to_unreg = std::move(impl_->methods);
        impl_->methods.clear();
    }

    if (transport != nullptr) {
        IDirectRpcTransport* direct = transport->AsDirectRpc();
        for (const auto& kv : methods_to_unreg) {
            if (direct != nullptr) {
                (void)direct->UnregisterMethod(kv.second);
            } else {
                (void)transport->Unsubscribe(kv.second);
            }
        }
    }

    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(impl_->mutex);
        // 不调用 impl_->transport.reset()，保持 weak_ptr 构造后只读，消除与并发
        // RegisterMethod/UnregisterMethod 的数据竞争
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
    std::shared_ptr<ITransport> transport{};
    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(impl_->mutex);
        if (impl_->state != EndpointState::kReady) {
            return impl_->state;
        }
        transport = impl_->transport.lock();
    }
    if (transport == nullptr) {
        return EndpointState::kStopped;
    }
    return transport->State();
}

// --- RpcClient ---

namespace {

struct RpcCbScope {
    const void* impl{nullptr};
    bool counted_inflight{false};
    RpcCbScope* prev{nullptr};
};

thread_local RpcCbScope* g_rpc_cb_top = nullptr;

[[nodiscard]] bool HasOwnCbOnCurrentThread(const void* target) noexcept {
    for (const RpcCbScope* p = g_rpc_cb_top; p != nullptr; p = p->prev) {
        if (p->impl == target) {
            return true;
        }
    }
    return false;
}

[[nodiscard]] std::size_t CountOwnInflightOnCurrentThread(const void* target) noexcept {
    std::size_t count = 0U;
    for (const RpcCbScope* p = g_rpc_cb_top; p != nullptr; p = p->prev) {
        if (p->impl == target && p->counted_inflight) {
            ++count;
        }
    }
    return count;
}

}  // namespace

struct RpcClient::Impl {
    static constexpr std::uint32_t kInvalidSlotIndex = 0xFFFFFFFFU;

    struct PendingCall {
        RpcResponseCallback callback{};
        std::uint64_t start_ns{0U};
        axon::io::TimerHandle timer_handle{};
    };

    /// @brief 预分配的定长挂起槽位：运行期零堆分配，correlation_id = [高32位代次 | 低32位槽索引]。
    struct PendingSlot {
        PendingCall call{};
        std::uint64_t correlation_id{0U};
        std::uint32_t generation{0U};
        std::uint32_t next_free{kInvalidSlotIndex};
        bool active{false};
    };

    std::weak_ptr<ITransport> transport{};
    std::weak_ptr<axon::io::EventLoop> loop{};
    std::shared_ptr<detail::RuntimeMetricsStore> metrics{};
    std::uint64_t client_id{0U};
    std::string reply_topic{};
    QosPolicy qos{};
    SubscriptionToken reply_token{kInvalidToken};

    mutable axon::osal::Mutex pending_mutex{};
    axon::osal::ConditionVariable drain_cv{};
    std::vector<PendingSlot> slots{};
    std::uint32_t free_head{kInvalidSlotIndex};
    std::size_t active_count{0U};
    std::size_t inflight_callbacks{0U};
    EndpointState state{EndpointState::kStopped};

    [[nodiscard]] bool AllocateSlotLocked(RpcResponseCallback&& cb, std::uint64_t start_ns,
                                          std::uint64_t& out_cid) noexcept {
        if (free_head == kInvalidSlotIndex) {
            return false;
        }
        const std::uint32_t idx = free_head;
        PendingSlot& slot = slots[idx];
        free_head = slot.next_free;
        slot.next_free = kInvalidSlotIndex;

        ++slot.generation;
        if (slot.generation == 0U) {
            slot.generation = 1U;
        }
        const std::uint64_t cid =
            (static_cast<std::uint64_t>(slot.generation) << 32U) | static_cast<std::uint64_t>(idx);
        slot.correlation_id = cid;
        slot.call.callback = std::move(cb);
        slot.call.start_ns = start_ns;
        slot.call.timer_handle = axon::io::TimerHandle{};
        slot.active = true;
        ++active_count;
        out_cid = cid;
        return true;
    }

    [[nodiscard]] PendingSlot* FindActiveSlotLocked(std::uint64_t correlation_id) noexcept {
        const std::uint32_t idx = static_cast<std::uint32_t>(correlation_id & 0xFFFFFFFFULL);
        if (idx >= slots.size()) {
            return nullptr;
        }
        PendingSlot& slot = slots[idx];
        if (!slot.active || slot.correlation_id != correlation_id) {
            return nullptr;
        }
        return &slot;
    }

    [[nodiscard]] bool TakeSlotLocked(std::uint64_t correlation_id,
                                      PendingCall& out_call) noexcept {
        const std::uint32_t idx = static_cast<std::uint32_t>(correlation_id & 0xFFFFFFFFULL);
        if (idx >= slots.size()) {
            return false;
        }
        PendingSlot& slot = slots[idx];
        if (!slot.active || slot.correlation_id != correlation_id) {
            return false;
        }
        out_call = std::move(slot.call);
        slot.call = PendingCall{};
        slot.correlation_id = 0U;
        slot.active = false;
        slot.next_free = free_head;
        free_head = idx;
        --active_count;
        return true;
    }

    void InvokeCallbackGuarded(const RpcResponseCallback& cb,
                               axon::core::Result<axon::core::ConstByteSpan> res,
                               bool counted_inflight = true) noexcept {
        if (!cb) {
            return;
        }
        RpcCbScope scope{this, counted_inflight, g_rpc_cb_top};
        g_rpc_cb_top = &scope;
        try {
            cb(std::move(res));
        } catch (...) {
            // 隔离客户端业务回调异常
        }
        g_rpc_cb_top = scope.prev;
    }

    void FinishInflightCallback() noexcept {
        bool notify = false;
        {
            axon::osal::LockGuard<axon::osal::Mutex> guard(pending_mutex);
            if (inflight_callbacks > 0U) {
                --inflight_callbacks;
            }
            // 仅在停机阶段唤醒等待者（支持外部等待归零以及回调线程扣除自身后等待其余并发回调归零）
            notify = (state != EndpointState::kReady);
        }
        if (notify) {
            drain_cv.NotifyAll();
        }
    }

    void OnReplyFrame(const FrameView& frame) noexcept {
        if (frame.header.type != FrameType::kRpcResponse &&
            frame.header.type != FrameType::kRpcError) {
            return;
        }

        PendingCall call{};
        bool found = false;
        {
            axon::osal::LockGuard<axon::osal::Mutex> guard(pending_mutex);
            found = TakeSlotLocked(frame.header.correlation_id, call);
            if (found) {
                ++inflight_callbacks;
            }
        }

        if (!found) {
            if (metrics != nullptr) {
                metrics->rpc_late_responses_dropped.fetch_add(1U, std::memory_order_relaxed);
            }
            return;
        }

        if (auto locked_loop = loop.lock(); locked_loop != nullptr && call.timer_handle.Valid()) {
            (void)locked_loop->CancelTimer(call.timer_handle);
        }

        const std::uint64_t now_ns = axon::osal::MonotonicNowNs();
        if (metrics != nullptr && now_ns >= call.start_ns) {
            metrics->last_rpc_rtt_ns.store(now_ns - call.start_ns, std::memory_order_relaxed);
        }

        if (frame.header.type == FrameType::kRpcError) {
            axon::core::ErrorCode remote_err =
                MakeCommError(axon::core::StatusCode::kInternalError);
            if (frame.payload.Size() >= kRpcErrorPayloadBytes) {
                remote_err.domain = static_cast<axon::core::ErrorDomain>(
                    axon::core::ReadLittleEndian16(frame.payload.Subspan(0U, 2U)).Value());
                remote_err.code = static_cast<axon::core::StatusCode>(
                    axon::core::ReadLittleEndian16(frame.payload.Subspan(2U, 2U)).Value());
            }
            InvokeCallbackGuarded(call.callback,
                                  axon::core::Result<axon::core::ConstByteSpan>::Err(remote_err));
            FinishInflightCallback();
            return;
        }

        InvokeCallbackGuarded(call.callback,
                              axon::core::Result<axon::core::ConstByteSpan>::Ok(frame.payload));
        FinishInflightCallback();
    }

    void OnTimeout(std::uint64_t correlation_id) noexcept {
        PendingCall call{};
        bool found = false;
        {
            axon::osal::LockGuard<axon::osal::Mutex> guard(pending_mutex);
            found = TakeSlotLocked(correlation_id, call);
            if (found) {
                ++inflight_callbacks;
            }
        }

        if (!found) {
            return;
        }

        if (metrics != nullptr) {
            metrics->rpc_timeouts.fetch_add(1U, std::memory_order_relaxed);
        }
        InvokeCallbackGuarded(call.callback, axon::core::Result<axon::core::ConstByteSpan>::Err(
                                                 MakeCommError(axon::core::StatusCode::kTimeout)));
        FinishInflightCallback();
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

RpcClient::~RpcClient() noexcept {
    Stop();
}

axon::core::Result<LoanedBuffer> RpcClient::LoanRequestBuffer(
    std::size_t user_payload_size, std::size_t& out_payload_offset) noexcept {
    out_payload_offset = 0U;
    if (impl_ == nullptr) {
        return axon::core::Result<LoanedBuffer>::Err(
            MakeCommError(axon::core::StatusCode::kUnavailable));
    }
    auto transport = impl_->transport.lock();
    if (transport == nullptr) {
        return axon::core::Result<LoanedBuffer>::Err(
            MakeCommError(axon::core::StatusCode::kUnavailable));
    }
    const bool is_direct = (transport->AsDirectRpc() != nullptr);
    const std::size_t prefix = is_direct ? 0U : kReplyClientIdBytes;
    if (user_payload_size > (kMaxFramePayloadSize - prefix)) {
        return axon::core::Result<LoanedBuffer>::Err(
            MakeCommError(axon::core::StatusCode::kInvalidArgument));
    }
    out_payload_offset = prefix;
    return transport->LoanSendBuffer(prefix + user_payload_size);
}

axon::core::Result<void> RpcClient::AsyncCallLoaned(std::string_view service,
                                                    std::string_view method, LoanedBuffer&& loaned,
                                                    std::size_t payload_offset,
                                                    axon::osal::Milliseconds timeout,
                                                    RpcResponseCallback callback) noexcept {
    if (impl_ == nullptr) {
        loaned.Abort();
        return axon::core::Result<void>::Err(MakeCommError(axon::core::StatusCode::kUnavailable));
    }
    auto transport = impl_->transport.lock();
    auto loop = impl_->loop.lock();
    if (transport == nullptr || loop == nullptr) {
        loaned.Abort();
        return axon::core::Result<void>::Err(MakeCommError(axon::core::StatusCode::kUnavailable));
    }
    if (service.empty() || method.empty() || timeout.count() <= 0 || !callback || !loaned.Valid() ||
        loaned.Size() < payload_offset || loaned.Size() > kMaxFramePayloadSize) {
        loaned.Abort();
        return axon::core::Result<void>::Err(
            MakeCommError(axon::core::StatusCode::kInvalidArgument));
    }

    if (IDirectRpcTransport* direct = transport->AsDirectRpc(); direct != nullptr) {
        {
            axon::osal::LockGuard<axon::osal::Mutex> guard(impl_->pending_mutex);
            if (impl_->state != EndpointState::kReady) {
                loaned.Abort();
                return axon::core::Result<void>::Err(
                    MakeCommError(axon::core::StatusCode::kUnavailable));
            }
        }
        if (impl_->metrics != nullptr) {
            impl_->metrics->rpc_requests.fetch_add(1U, std::memory_order_relaxed);
        }
        auto res =
            direct->AsyncCall(service, method, loaned.ConstPayloadSpan().Subspan(payload_offset),
                              timeout, std::move(callback));
        loaned.Abort();
        return res;
    }

    if (payload_offset < kReplyClientIdBytes) {
        loaned.Abort();
        return axon::core::Result<void>::Err(
            MakeCommError(axon::core::StatusCode::kInvalidArgument));
    }

    std::array<char, kStackReqTopicBytes> req_topic_stack{};
    std::string req_topic_overflow{};
    const std::string_view req_topic =
        FormatRpcRequestTopicToStack(service, method, req_topic_stack, req_topic_overflow);
    if (req_topic.empty()) {
        loaned.Abort();
        return axon::core::Result<void>::Err(
            MakeCommError(axon::core::StatusCode::kBufferTooSmall));
    }

    // 原地写入 8B LE client_id 前缀（载荷区已直接序列化或写入到 loaned 后半段，零额外拷贝）
    (void)axon::core::WriteLittleEndian64(loaned.PayloadSpan().First(kReplyClientIdBytes),
                                          impl_->client_id);

    const std::size_t wire_size = loaned.Size();
    const std::uint64_t start_ns = axon::osal::MonotonicNowNs();
    std::uint64_t correlation_id = 0U;

    // Step 1: 先占预分配槽位再 Commit（防同步/极快回包在 Commit 返回前到达），
    //         此时尚未挂超时定时器，彻底杜绝“定时器抢先触发回调后 Commit 又同步报错”的竞态。
    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(impl_->pending_mutex);
        if (impl_->state != EndpointState::kReady) {
            loaned.Abort();
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kUnavailable));
        }
        if (!impl_->AllocateSlotLocked(std::move(callback), start_ns, correlation_id)) {
            loaned.Abort();
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kBufferTooSmall));
        }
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

    // Step 2: 零拷贝提交请求帧
    auto pub_res = transport->CommitSendBuffer(req_topic, header, std::move(loaned));
    if (!pub_res.HasValue()) {
        Impl::PendingCall abandoned{};
        bool reclaimed = false;
        {
            axon::osal::LockGuard<axon::osal::Mutex> guard(impl_->pending_mutex);
            reclaimed = impl_->TakeSlotLocked(correlation_id, abandoned);
        }
        if (reclaimed) {
            return axon::core::Result<void>::Err(pub_res.Error());
        }
        return axon::core::Result<void>::Ok();
    }

    // Step 3: 若在 Commit 期间同步/快速回包已完成结算，直接免挂定时器返回
    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(impl_->pending_mutex);
        if (impl_->FindActiveSlotLocked(correlation_id) == nullptr) {
            return axon::core::Result<void>::Ok();
        }
    }

    // Step 4: 挂一次性超时定时器（捕获 OOM 防止 noexcept 触发 std::terminate）
    std::weak_ptr<Impl> weak_impl = impl_;
    axon::core::Result<axon::io::TimerHandle> timer_res =
        axon::core::Result<axon::io::TimerHandle>::Err(
            MakeCommError(axon::core::StatusCode::kBufferTooSmall));
    try {
        timer_res = loop->ScheduleOnce(std::chrono::duration_cast<axon::osal::Nanoseconds>(timeout),
                                       [weak_impl, correlation_id]() noexcept {
                                           if (auto locked = weak_impl.lock()) {
                                               locked->OnTimeout(correlation_id);
                                           }
                                       });
    } catch (const std::bad_alloc&) {
        timer_res = axon::core::Result<axon::io::TimerHandle>::Err(
            MakeCommError(axon::core::StatusCode::kBufferTooSmall));
    }

    if (!timer_res.HasValue()) {
        Impl::PendingCall abandoned{};
        bool reclaimed = false;
        {
            axon::osal::LockGuard<axon::osal::Mutex> guard(impl_->pending_mutex);
            reclaimed = impl_->TakeSlotLocked(correlation_id, abandoned);
        }
        if (reclaimed) {
            return axon::core::Result<void>::Err(timer_res.Error());
        }
        return axon::core::Result<void>::Ok();
    }

    const axon::io::TimerHandle timer_handle = timer_res.Value();
    bool need_cancel_timer = false;
    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(impl_->pending_mutex);
        Impl::PendingSlot* slot = impl_->FindActiveSlotLocked(correlation_id);
        if (slot != nullptr) {
            slot->call.timer_handle = timer_handle;
        } else {
            need_cancel_timer = true;
        }
    }
    if (need_cancel_timer) {
        (void)loop->CancelTimer(timer_handle);
    }

    return axon::core::Result<void>::Ok();
}

axon::core::Result<void> RpcClient::AsyncCall(std::string_view service, std::string_view method,
                                              axon::core::ConstByteSpan request,
                                              axon::osal::Milliseconds timeout,
                                              RpcResponseCallback callback) noexcept {
    if (impl_ == nullptr) {
        return axon::core::Result<void>::Err(MakeCommError(axon::core::StatusCode::kUnavailable));
    }
    auto transport = impl_->transport.lock();
    auto loop = impl_->loop.lock();
    if (transport == nullptr || loop == nullptr) {
        return axon::core::Result<void>::Err(MakeCommError(axon::core::StatusCode::kUnavailable));
    }
    if (service.empty() || method.empty() || timeout.count() <= 0 || !callback ||
        request.Size() > (kMaxFramePayloadSize - kReplyClientIdBytes)) {
        return axon::core::Result<void>::Err(
            MakeCommError(axon::core::StatusCode::kInvalidArgument));
    }

    if (IDirectRpcTransport* direct = transport->AsDirectRpc(); direct != nullptr) {
        {
            axon::osal::LockGuard<axon::osal::Mutex> guard(impl_->pending_mutex);
            if (impl_->state != EndpointState::kReady) {
                return axon::core::Result<void>::Err(
                    MakeCommError(axon::core::StatusCode::kUnavailable));
            }
        }
        if (impl_->metrics != nullptr) {
            impl_->metrics->rpc_requests.fetch_add(1U, std::memory_order_relaxed);
        }
        return direct->AsyncCall(service, method, request, timeout, std::move(callback));
    }

    // 借用传输层预分配缓冲并直接写入载荷，消除 >4KB heap_buf 分配与中间拷贝
    std::size_t payload_offset = 0U;
    auto loan_res = LoanRequestBuffer(request.Size(), payload_offset);
    if (!loan_res.HasValue()) {
        return axon::core::Result<void>::Err(loan_res.Error());
    }
    LoanedBuffer loaned = std::move(loan_res.Value());
    if (!request.Empty()) {
        std::memcpy(loaned.PayloadSpan().Data() + payload_offset, request.Data(), request.Size());
    }
    return AsyncCallLoaned(service, method, std::move(loaned), payload_offset, timeout,
                           std::move(callback));
}

axon::core::Result<std::size_t> RpcClient::Call(std::string_view service, std::string_view method,
                                                axon::core::ConstByteSpan request,
                                                axon::core::ByteSpan response_buffer,
                                                axon::osal::Milliseconds timeout) noexcept {
    if (IsInEventLoopThread()) {
        return axon::core::Result<std::size_t>::Err(
            MakeCommError(axon::core::StatusCode::kInvalidArgument));
    }

    struct SyncWaitState {
        axon::osal::Mutex mutex{};
        axon::osal::ConditionVariable cv{};
        axon::core::ByteSpan response_buffer{};
        bool done{false};
        axon::core::Result<std::size_t> result{axon::core::Result<std::size_t>::Err(
            MakeCommError(axon::core::StatusCode::kInternalError))};
    };

    SyncWaitState wait_state{};
    wait_state.response_buffer = response_buffer;

    // 仅捕获单指针（8B），落入 std::function SBO 且栈上管理 SyncWaitState，零堆分配
    SyncWaitState* state_ptr = &wait_state;
    auto sync_cb = [state_ptr](axon::core::Result<axon::core::ConstByteSpan> resp) noexcept {
        axon::osal::LockGuard<axon::osal::Mutex> guard(state_ptr->mutex);
        if (!resp.HasValue()) {
            state_ptr->result = axon::core::Result<std::size_t>::Err(resp.Error());
        } else {
            const axon::core::ConstByteSpan src = resp.Value();
            if (src.Size() > state_ptr->response_buffer.Size()) {
                state_ptr->result = axon::core::Result<std::size_t>::Err(
                    MakeCommError(axon::core::StatusCode::kBufferTooSmall));
            } else {
                if (!src.Empty()) {
                    std::memcpy(state_ptr->response_buffer.Data(), src.Data(), src.Size());
                }
                state_ptr->result = axon::core::Result<std::size_t>::Ok(src.Size());
            }
        }
        state_ptr->done = true;
        state_ptr->cv.NotifyOne();
    };
    static_assert(sizeof(sync_cb) <= sizeof(void*) * 2U,
                  "Sync RPC callback must fit inside std::function SBO");

    auto async_res = AsyncCall(service, method, request, timeout, std::move(sync_cb));
    if (!async_res.HasValue()) {
        return axon::core::Result<std::size_t>::Err(async_res.Error());
    }

    axon::osal::UniqueLock lock(wait_state.mutex);
    wait_state.cv.Wait(lock, [&wait_state]() noexcept { return wait_state.done; });
    return wait_state.result;
}

void RpcClient::Stop() noexcept {
    // 局部强引用保活 Impl，防止在回调内移动/销毁外部 RpcClient 包装对象时悬垂访问 impl_
    auto impl = impl_;
    if (impl == nullptr) {
        return;
    }

    std::shared_ptr<ITransport> transport{};
    std::shared_ptr<axon::io::EventLoop> loop{};
    SubscriptionToken reply_token = kInvalidToken;
    const bool in_own_cb = HasOwnCbOnCurrentThread(impl.get());
    const std::size_t own_inflight = CountOwnInflightOnCurrentThread(impl.get());

    {
        axon::osal::UniqueLock lock(impl->pending_mutex);
        if (impl->state == EndpointState::kStopped || impl->state == EndpointState::kStopping) {
            // 外部调用方须等到 state == kStopped 且全部在途回调归零后才返回；
            // 回调线程内重入时直接返回并尽快退出自身回调，防止多个并发回调同时调用 Stop() 互锁。
            if (!in_own_cb) {
                impl->drain_cv.Wait(lock, [&impl]() noexcept {
                    return impl->state == EndpointState::kStopped && impl->inflight_callbacks == 0U;
                });
            }
            return;
        }
        impl->state = EndpointState::kStopping;
        transport = impl->transport.lock();
        loop = impl->loop.lock();
        reply_token = impl->reply_token;
        impl->reply_token = kInvalidToken;
    }

    // 先在锁外退订响应通道，阻断新的 OnReplyFrame 进入
    if (transport != nullptr && reply_token != kInvalidToken) {
        (void)transport->Unsubscribe(reply_token);
    }

    // 零堆分配逐槽排空全部挂起请求（无需临时 std::vector 分配，杜绝 noexcept 路径 OOM）
    for (std::size_t i = 0U; i < impl->slots.size(); ++i) {
        Impl::PendingCall call{};
        bool has_call = false;
        {
            axon::osal::LockGuard<axon::osal::Mutex> guard(impl->pending_mutex);
            Impl::PendingSlot& slot = impl->slots[i];
            if (slot.active) {
                call = std::move(slot.call);
                slot.call = Impl::PendingCall{};
                slot.correlation_id = 0U;
                slot.active = false;
                slot.next_free = impl->free_head;
                impl->free_head = static_cast<std::uint32_t>(i);
                if (impl->active_count > 0U) {
                    --impl->active_count;
                }
                has_call = true;
            }
        }
        if (!has_call) {
            continue;
        }
        if (loop != nullptr && call.timer_handle.Valid()) {
            (void)loop->CancelTimer(call.timer_handle);
        }
        impl->InvokeCallbackGuarded(call.callback,
                                    axon::core::Result<axon::core::ConstByteSpan>::Err(
                                        MakeCommError(axon::core::StatusCode::kUnavailable)),
                                    false);
    }

    // 同步等待所有其他线程中已进入 OnReplyFrame / OnTimeout 的在途用户回调全部执行完毕
    // （外部线程 own_inflight == 0，等待归零；自身回调线程扣除自身计数后等待其他并发回调归零）
    {
        axon::osal::UniqueLock lock(impl->pending_mutex);
        impl->drain_cv.Wait(lock, [&impl, own_inflight]() noexcept {
            return impl->inflight_callbacks <= own_inflight;
        });
        // 不调用 impl->transport.reset() / loop.reset()，保持 weak_ptr 构造后只读，消除并发 lock()
        // 的数据竞争
        impl->state = EndpointState::kStopped;
    }
    impl->drain_cv.NotifyAll();
}

EndpointState RpcClient::State() const noexcept {
    if (impl_ == nullptr) {
        return EndpointState::kStopped;
    }
    std::shared_ptr<ITransport> transport{};
    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(impl_->pending_mutex);
        if (impl_->state != EndpointState::kReady) {
            return impl_->state;
        }
        transport = impl_->transport.lock();
    }
    if (transport == nullptr) {
        return EndpointState::kStopped;
    }
    return transport->State();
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

bool RpcClient::IsInEventLoopThread() const noexcept {
    if (impl_ == nullptr) {
        return false;
    }
    auto loop = impl_->loop.lock();
    return loop != nullptr && loop->IsInLoopThread();
}

void RpcClient::RecordSerializeErrorFor(const std::weak_ptr<Impl>& impl) noexcept {
    if (auto locked = impl.lock(); locked != nullptr && locked->metrics != nullptr) {
        locked->metrics->serialize_errors.fetch_add(1U, std::memory_order_relaxed);
    }
}

// --- 内部工厂方法（供 CommRuntime 调用）---

axon::core::Result<RpcServer> RpcServer::Create(std::weak_ptr<ITransport> transport,
                                                std::string_view service,
                                                const QosPolicy& qos) noexcept {
    auto locked = transport.lock();
    if (locked == nullptr || !locked->IsRunning()) {
        return axon::core::Result<RpcServer>::Err(
            MakeCommError(axon::core::StatusCode::kUnavailable));
    }
    if (service.empty()) {
        return axon::core::Result<RpcServer>::Err(
            MakeCommError(axon::core::StatusCode::kInvalidArgument));
    }
    try {
        auto impl = std::make_shared<RpcServer::Impl>();
        impl->transport = std::move(transport);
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
    std::weak_ptr<ITransport> transport, std::weak_ptr<axon::io::EventLoop> loop,
    std::shared_ptr<detail::RuntimeMetricsStore> metrics, std::uint64_t client_id,
    const QosPolicy& qos) noexcept {
    auto locked_transport = transport.lock();
    auto locked_loop = loop.lock();
    if (locked_transport == nullptr || !locked_transport->IsRunning() || locked_loop == nullptr ||
        !locked_loop->IsRunning()) {
        return axon::core::Result<RpcClient>::Err(
            MakeCommError(axon::core::StatusCode::kUnavailable));
    }
    if (qos.max_pending_rpc == 0U || qos.max_pending_rpc >= RpcClient::Impl::kInvalidSlotIndex) {
        return axon::core::Result<RpcClient>::Err(
            MakeCommError(axon::core::StatusCode::kInvalidArgument));
    }
    try {
        auto impl = std::make_shared<RpcClient::Impl>();
        impl->transport = std::move(transport);
        impl->loop = std::move(loop);
        impl->metrics = std::move(metrics);
        impl->client_id = client_id;
        impl->reply_topic = BuildRpcReplyTopic(client_id);
        impl->qos = qos;
        impl->slots.resize(qos.max_pending_rpc);
        for (std::size_t i = 0U; i < qos.max_pending_rpc; ++i) {
            impl->slots[i].generation = 0U;
            impl->slots[i].next_free = (i + 1U < qos.max_pending_rpc)
                                           ? static_cast<std::uint32_t>(i + 1U)
                                           : RpcClient::Impl::kInvalidSlotIndex;
            impl->slots[i].active = false;
        }
        impl->free_head = 0U;
        impl->active_count = 0U;
        impl->state = EndpointState::kStarting;

        if (locked_transport->AsDirectRpc() == nullptr) {
            std::weak_ptr<RpcClient::Impl> weak_impl = impl;
            auto sub_res = locked_transport->Subscribe(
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
        }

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
