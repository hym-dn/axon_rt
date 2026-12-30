/**
 * @file rpc.cpp
 * @brief RPC 上下文 `RpcContext`、服务端 `RpcServer` 与客户端 `RpcClient` 实现。
 */

#include <axon/comm/rpc.h>

#include <axon/comm/runtime.h>
#include <axon/core/assert.h>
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
#include <type_traits>
#include <unordered_map>
#include <utility>
#include <vector>

namespace axon::comm {

namespace {

constexpr std::size_t kReplyClientIdBytes = 8U;
constexpr std::size_t kRpcErrorPayloadBytes = 4U;
constexpr std::size_t kStackReqTopicBytes = 256U;

/**
 * @brief 按统一路由规则拼接 RPC 请求主题名（`axon/rpc/req/<service>/<method>`）。
 *
 * @param service 目标服务名称。
 * @param method 目标方法名称。
 * @return 拼接完成的请求主题字符串。
 */
[[nodiscard]] std::string BuildRpcRequestTopic(std::string_view service, std::string_view method) {
    std::string topic;
    topic.reserve(14U + service.size() + method.size());
    topic.append("axon/rpc/req/");
    topic.append(service);
    topic.push_back('/');
    topic.append(method);
    return topic;
}

/**
 * @brief 优先在栈缓冲区上零堆分配拼接 RPC 请求主题，超长时回退至溢出字符串。
 *
 * @param service 目标服务名称。
 * @param method 目标方法名称。
 * @param stack_buf 调用方提供的定长栈缓冲区。
 * @param overflow_buf 当主题总长度超过 `stack_buf` 时用于承载结果的溢出字符串。
 * @return 指向最终请求主题的非拥有视图；发生内存分配失败时返回空视图。
 */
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

/**
 * @brief 在栈缓冲区上零堆分配格式化客户端专属的 RPC 响应主题（`axon/rpc/rep/<client_id>`）。
 *
 * @param client_id 唯一标识请求方的 64 位客户端 ID。
 * @param buf 调用方提供的 40 字节定长栈缓冲区。
 * @return 指向格式化后响应主题的非拥有视图。
 */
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

/**
 * @brief 构造客户端专属的 RPC 响应主题字符串。
 *
 * @param client_id 唯一标识请求方的 64 位客户端 ID。
 * @return 格式化后的响应主题字符串。
 */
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
    return transport->LoanSendBuffer(reply_topic, payload_size);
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
    const auto w_dom = axon::core::WriteLittleEndian16(
        err_span.Subspan(0U, 2U), static_cast<std::uint16_t>(error.domain));
    const auto w_code = axon::core::WriteLittleEndian16(
        err_span.Subspan(2U, 2U), static_cast<std::uint16_t>(error.code));
    AXON_ASSERT(w_dom.HasValue() && w_code.HasValue());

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
            MakeCommError(axon::core::StatusCode::kInternalError));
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

    if (IDirectRpcExtension* direct = transport->AsDirectRpc(); direct != nullptr) {
        IDirectRpcExtension::DirectRpcHandler direct_cb{};
        try {
            direct_cb =
                [cb = std::move(handler)](
                    const FrameHeader& req_header, axon::core::ConstByteSpan request_payload,
                    std::function<axon::core::Result<void>(axon::core::ConstByteSpan)> reply_ok,
                    std::function<axon::core::Result<void>(axon::core::ErrorCode)>
                        reply_err) noexcept {
                    try {
                        RpcContext ctx(req_header, request_payload, std::move(reply_ok),
                                       std::move(reply_err));
                        cb(ctx);
                    } catch (...) {
                        // 隔离服务端业务回调异常
                    }
                };
        } catch (const std::bad_alloc&) {
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kInternalError));
        }
        sub_res = direct->RegisterMethod(impl_->service_name, method, std::move(direct_cb));
    } else {
        std::weak_ptr<ITransport> weak_transport = transport;
        FrameHandler frame_cb{};
        try {
            frame_cb = [weak_transport,
                        cb = std::move(handler)](const FrameView& frame) noexcept {
                if (frame.header.type != FrameType::kRpcRequest ||
                    frame.payload.Size() < kReplyClientIdBytes) {
                    return;
                }
                const std::uint64_t reply_client_id =
                    axon::core::ReadLittleEndian64(frame.payload.First(kReplyClientIdBytes))
                        .Value();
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
        } catch (const std::bad_alloc&) {
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kInternalError));
        }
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
                fail_status = axon::core::StatusCode::kInternalError;
            }
        }
    }

    if (fail_status != axon::core::StatusCode::kOk) {
        if (IDirectRpcExtension* direct = transport->AsDirectRpc(); direct != nullptr) {
            if (!direct->UnregisterMethod(token).HasValue()) {
                // 回滚时后端已停机则忽略
            }
        } else {
            if (!transport->Unsubscribe(token).HasValue()) {
                // 回滚时后端已停机则忽略
            }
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

    if (IDirectRpcExtension* direct = transport->AsDirectRpc(); direct != nullptr) {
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
        IDirectRpcExtension* direct = transport->AsDirectRpc();
        for (const auto& kv : methods_to_unreg) {
            if (direct != nullptr) {
                if (!direct->UnregisterMethod(kv.second).HasValue()) {
                    // 停机阶段注销失败忽略
                }
            } else {
                if (!transport->Unsubscribe(kv.second).HasValue()) {
                    // 停机阶段退订失败忽略
                }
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

/**
 * @brief 检查当前线程调用栈中是否存在指定 `RpcClient::Impl` 正在执行的回调帧。
 *
 * @param target 目标 `RpcClient::Impl` 指针。
 * @return 若当前线程处于该实例的回调栈内返回 `true`，否则返回 `false`。
 */
[[nodiscard]] bool HasOwnCbOnCurrentThread(const void* target) noexcept {
    for (const RpcCbScope* p = g_rpc_cb_top; p != nullptr; p = p->prev) {
        if (p->impl == target) {
            return true;
        }
    }
    return false;
}

/**
 * @brief 统计当前线程调用栈中归属指定 `RpcClient::Impl` 且计入 `inflight_callbacks` 的回调层数。
 *
 * @param target 目标 `RpcClient::Impl` 指针。
 * @return 当前线程上该实例已计入在途计数的嵌套回调数量。
 */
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
        std::uint64_t deadline_ns{0U};
        axon::io::TimerHandle timer_handle{};
    };

    /// @brief 静态生命周期定时器触发盒：仅传递 8B 裸指针给 EventLoop，满足 libstdc++/MSVC 平凡可拷贝 SBO。
    struct TimeoutBox {
        axon::osal::Mutex mutex{};
        std::weak_ptr<Impl> weak_impl{};
        std::uint64_t active_cid{0U};
        std::uint32_t pool_index{kInvalidSlotIndex};
        std::uint32_t next_free{kInvalidSlotIndex};

        /**
         * @brief 在 EventLoop 线程触发对应挂起请求的超时回调（无 UAF 风险）。
         */
        void Fire() noexcept {
            std::shared_ptr<Impl> locked{};
            std::uint64_t cid = 0U;
            {
                axon::osal::LockGuard<axon::osal::Mutex> guard(mutex);
                cid = active_cid;
                if (cid != 0U) {
                    locked = weak_impl.lock();
                }
            }
            if (locked != nullptr && cid != 0U) {
                locked->OnTimeout(cid);
            }
        }
    };

    /// @brief 进程级静态定时器盒对象池（永不释放地址，彻底避免跨线程/同 Tick 析构 UAF 且零堆分配）。
    struct TimeoutBoxPool {
        static constexpr std::size_t kStaticCapacity = 2048U;

        axon::osal::Mutex mutex{};
        std::array<TimeoutBox, kStaticCapacity> boxes{};
        std::uint32_t free_head{0U};

        /// @brief 初始化静态定时器盒对象池的 O(1) 空闲单链表。
        TimeoutBoxPool() noexcept {
            for (std::size_t i = 0U; i < kStaticCapacity; ++i) {
                boxes[i].pool_index = static_cast<std::uint32_t>(i);
                boxes[i].next_free = (i + 1U < kStaticCapacity)
                                         ? static_cast<std::uint32_t>(i + 1U)
                                         : kInvalidSlotIndex;
            }
        }

        /**
         * @brief 从进程级静态池借用 1 个 `TimeoutBox` 并绑定所属 `RpcClient::Impl`。
         *
         * @param owner 所属 `RpcClient::Impl` 弱引用。
         * @return 成功返回非空 `TimeoutBox*`，池满返回 `nullptr`。
         */
        [[nodiscard]] TimeoutBox* Acquire(const std::weak_ptr<Impl>& owner) noexcept {
            axon::osal::LockGuard<axon::osal::Mutex> guard(mutex);
            if (free_head == kInvalidSlotIndex) {
                return nullptr;
            }
            const std::uint32_t idx = free_head;
            TimeoutBox& box = boxes[idx];
            free_head = box.next_free;
            box.next_free = kInvalidSlotIndex;
            {
                axon::osal::LockGuard<axon::osal::Mutex> bguard(box.mutex);
                box.weak_impl = owner;
                box.active_cid = 0U;
            }
            return &box;
        }

        /**
         * @brief 解绑并归还 1 个 `TimeoutBox` 至进程级静态池。
         *
         * @param box 待归还的 `TimeoutBox*`（可为空）。
         */
        void Release(TimeoutBox* box) noexcept {
            if (box == nullptr || box->pool_index >= kStaticCapacity) {
                return;
            }
            {
                axon::osal::LockGuard<axon::osal::Mutex> bguard(box->mutex);
                box->active_cid = 0U;
                box->weak_impl.reset();
            }
            axon::osal::LockGuard<axon::osal::Mutex> guard(mutex);
            box->next_free = free_head;
            free_head = box->pool_index;
        }

        /**
         * @brief 获取进程级静态 `TimeoutBoxPool` 单例（静态生命期永不析构）。
         *
         * @return 全局 `TimeoutBoxPool` 引用。
         */
        static TimeoutBoxPool& Instance() noexcept {
            static TimeoutBoxPool* const kInstance = new TimeoutBoxPool();
            return *kInstance;
        }
    };

    /// @brief 预分配的定长挂起表项：运行期零堆分配，correlation_id = [高32位代次 | 低32位索引]。
    struct PendingEntry {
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
    std::vector<PendingEntry> slots{};
    std::vector<TimeoutBox*> timeout_boxes{};
    std::uint32_t free_head{kInvalidSlotIndex};
    std::size_t active_count{0U};
    std::size_t inflight_callbacks{0U};
    EndpointState state{EndpointState::kStopped};

    ~Impl() noexcept {
        for (TimeoutBox* box : timeout_boxes) {
            TimeoutBoxPool::Instance().Release(box);
        }
        timeout_boxes.clear();
    }

    /**
     * @brief 在持锁状态下从预分配空闲链表中分配一个挂起请求表项并生成唯一 `correlation_id`。
     *
     * @param cb 请求完成或超时后要触发的响应回调。
     * @param start_ns 请求发起时的单调时钟时间戳（纳秒）。
     * @param deadline_ns 本次请求的绝对单调超时截止时间戳（纳秒）。
     * @param out_cid 输出参数，成功时写入新生成的 64 位关联 ID。
     * @return 成功分配返回 `true`；空闲表项耗尽返回 `false`。
     * @note 调用方须已持有 `pending_mutex`。
     */
    [[nodiscard]] bool AllocateSlotLocked(RpcResponseCallback&& cb, std::uint64_t start_ns,
                                          std::uint64_t deadline_ns,
                                          std::uint64_t& out_cid) noexcept {
        if (free_head == kInvalidSlotIndex) {
            return false;
        }
        const std::uint32_t idx = free_head;
        PendingEntry& slot = slots[idx];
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
        slot.call.deadline_ns = deadline_ns;
        slot.call.timer_handle = axon::io::TimerHandle{};
        slot.active = true;
        if (timeout_boxes[idx] != nullptr) {
            axon::osal::LockGuard<axon::osal::Mutex> bguard(timeout_boxes[idx]->mutex);
            timeout_boxes[idx]->active_cid = cid;
        }
        ++active_count;
        out_cid = cid;
        return true;
    }

    /**
     * @brief 在持锁状态下按 `correlation_id` 查找仍处于活跃状态的挂起表项。
     *
     * @param correlation_id 待查询的 64 位请求关联 ID。
     * @return 命中活跃表项返回其指针，未命中或代次不匹配返回 `nullptr`。
     * @note 调用方须已持有 `pending_mutex`。
     */
    [[nodiscard]] PendingEntry* FindActiveSlotLocked(std::uint64_t correlation_id) noexcept {
        const std::uint32_t idx = static_cast<std::uint32_t>(correlation_id & 0xFFFFFFFFULL);
        if (idx >= slots.size()) {
            return nullptr;
        }
        PendingEntry& slot = slots[idx];
        if (!slot.active || slot.correlation_id != correlation_id) {
            return nullptr;
        }
        return &slot;
    }

    /**
     * @brief 在持锁状态下按 `correlation_id` 取出并回收对应挂起表项。
     *
     * @param correlation_id 待取出的 64 位请求关联 ID。
     * @param out_call 输出参数，成功时移出原表项保存的 `PendingCall` 上下文。
     * @return 命中并成功回收返回 `true`，否则返回 `false`。
     * @note 调用方须已持有 `pending_mutex`。
     */
    [[nodiscard]] bool TakeSlotLocked(std::uint64_t correlation_id,
                                      PendingCall& out_call) noexcept {
        const std::uint32_t idx = static_cast<std::uint32_t>(correlation_id & 0xFFFFFFFFULL);
        if (idx >= slots.size()) {
            return false;
        }
        PendingEntry& slot = slots[idx];
        if (!slot.active || slot.correlation_id != correlation_id) {
            return false;
        }
        out_call = std::move(slot.call);
        slot.call = PendingCall{};
        slot.correlation_id = 0U;
        slot.active = false;
        if (timeout_boxes[idx] != nullptr) {
            axon::osal::LockGuard<axon::osal::Mutex> bguard(timeout_boxes[idx]->mutex);
            timeout_boxes[idx]->active_cid = 0U;
        }
        slot.next_free = free_head;
        free_head = idx;
        --active_count;
        return true;
    }

    /**
     * @brief 在线程局部回调作用域栈与异常隔离保护下执行一次用户响应回调。
     *
     * @param cb 待调用的用户响应回调。
     * @param res 交付给用户的响应载荷或错误码结果。
     * @param counted_inflight 标记本次回调是否已计入 `inflight_callbacks`，用于停机重入防死锁。
     */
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

    /**
     * @brief 递减在途用户回调计数，并在停机阶段唤醒等待排空的调用方。
     */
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

    /**
     * @brief 处理传输层投递的 RPC 正常响应或错误响应帧并结算对应挂起请求。
     *
     * @param frame 收到的通信帧视图（应为 `kRpcResponse` 或 `kRpcError` 类型）。
     */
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
            if (!locked_loop->CancelTimer(call.timer_handle).HasValue()) {
                // 定时器可能已到期或事件循环已停机
            }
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

    /**
     * @brief 处理单次 RPC 请求的超时定时器事件，向调用方回报 `kTimeout`。
     *
     * @param correlation_id 发生超时的请求关联 ID。
     */
    void OnTimeout(std::uint64_t correlation_id) noexcept {
        PendingCall call{};
        bool found = false;
        const std::uint64_t now_ns = axon::osal::MonotonicNowNs();
        {
            axon::osal::LockGuard<axon::osal::Mutex> guard(pending_mutex);
            PendingEntry* entry = FindActiveSlotLocked(correlation_id);
            // 防槽位快速复用期间旧定时器迟到误杀新请求：仅当当前单调时间到达截止时间才结算超时
            if (entry != nullptr && now_ns >= entry->call.deadline_ns) {
                found = TakeSlotLocked(correlation_id, call);
                if (found) {
                    ++inflight_callbacks;
                }
            }
        }

        if (!found) {
            return;
        }

        if (auto locked_loop = loop.lock(); locked_loop != nullptr && call.timer_handle.Valid()) {
            if (!locked_loop->CancelTimer(call.timer_handle).HasValue()) {
                // 当前定时器已触发出队则忽略
            }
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

/**
 * @brief 向底层传输后端借用请求发送缓冲区，并为通用模式预留 8 字节 `client_id` 前缀空间。
 *
 * @param service 目标服务名称（不能为空）。
 * @param method 目标方法名称（不能为空）。
 * @param user_payload_size 业务请求载荷字节数。
 * @param out_payload_offset 输出参数，返回业务载荷在借出缓冲区中的写入起始偏移。
 * @return 成功返回独占 `LoanedBuffer`；客户端或传输未就绪返回 `kUnavailable`，
 *         服务/方法为空或载荷超限返回 `kInvalidArgument`，主题溢出分配失败返回
 *         `kInternalError`。
 */
axon::core::Result<LoanedBuffer> RpcClient::LoanRequestBuffer(
    std::string_view service, std::string_view method, std::size_t user_payload_size,
    std::size_t& out_payload_offset) noexcept {
    out_payload_offset = 0U;
    if (impl_ == nullptr) {
        return axon::core::Result<LoanedBuffer>::Err(
            MakeCommError(axon::core::StatusCode::kUnavailable));
    }
    if (service.empty() || method.empty()) {
        return axon::core::Result<LoanedBuffer>::Err(
            MakeCommError(axon::core::StatusCode::kInvalidArgument));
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
    std::array<char, kStackReqTopicBytes> stack_topic{};
    std::string overflow_topic{};
    const std::string_view req_topic =
        FormatRpcRequestTopicToStack(service, method, stack_topic, overflow_topic);
    if (req_topic.empty()) {
        return axon::core::Result<LoanedBuffer>::Err(
            MakeCommError(axon::core::StatusCode::kInternalError));
    }
    out_payload_offset = prefix;
    return transport->LoanSendBuffer(req_topic, prefix + user_payload_size);
}

/**
 * @brief 提交已填充业务载荷的借出缓冲区以发起零拷贝异步 RPC 调用。
 *
 * @param service 目标服务名称。
 * @param method 目标方法名称。
 * @param loaned 通过 `LoanRequestBuffer()` 借出的发送缓冲区（右值移交所有权）。
 * @param payload_offset 业务载荷在 `loaned` 中的起始偏移量。
 * @param timeout 本次调用的超时时长（须大于 0）。
 * @param callback 收到响应、超时或停机中止时触发的回调。
 * @return 成功返回 `Result<void>::Ok()`；状态不可用返回 `kUnavailable`，
 *         入参非法返回 `kInvalidArgument`，挂起槽位或定时器资源不足返回对应错误码。
 */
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

    if (IDirectRpcExtension* direct = transport->AsDirectRpc(); direct != nullptr) {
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
            MakeCommError(axon::core::StatusCode::kInternalError));
    }

    // 原地写入 8B LE client_id 前缀（载荷区已直接序列化或写入到 loaned 后半段，零额外拷贝）
    const auto write_cid_res = axon::core::WriteLittleEndian64(
        loaned.PayloadSpan().First(kReplyClientIdBytes), impl_->client_id);
    AXON_ASSERT(write_cid_res.HasValue());

    const std::size_t wire_size = loaned.Size();
    const std::uint64_t start_ns = axon::osal::MonotonicNowNs();
    const auto timeout_ns = std::chrono::duration_cast<axon::osal::Nanoseconds>(timeout);
    const std::uint64_t deadline_ns =
        start_ns + static_cast<std::uint64_t>(timeout_ns.count());
    std::uint64_t correlation_id = 0U;

    // Step 1: 先占预分配表项再 Commit（防同步/极快回包在 Commit 返回前到达），
    //         此时尚未挂超时定时器，彻底杜绝“定时器抢先触发回调后 Commit 又同步报错”的竞态。
    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(impl_->pending_mutex);
        if (impl_->state != EndpointState::kReady) {
            loaned.Abort();
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kUnavailable));
        }
        if (!impl_->AllocateSlotLocked(std::move(callback), start_ns, deadline_ns,
                                       correlation_id)) {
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

    // Step 4: 挂一次性超时定时器（优先使用 8B 平凡可拷贝 TimeoutBox* 落入全平台 SBO 零堆分配）
    const std::uint32_t slot_idx = static_cast<std::uint32_t>(correlation_id & 0xFFFFFFFFULL);
    Impl::TimeoutBox* raw_box = impl_->timeout_boxes[slot_idx];
    axon::core::Result<axon::io::TimerHandle> timer_res =
        axon::core::Result<axon::io::TimerHandle>::Err(
            MakeCommError(axon::core::StatusCode::kInternalError));
    try {
        if (raw_box != nullptr) {
            auto timeout_cb = [raw_box]() noexcept { raw_box->Fire(); };
            static_assert(sizeof(timeout_cb) <= sizeof(void*) * 2U,
                          "RPC timeout callback must fit inside std::function SBO");
            static_assert(std::is_trivially_copyable_v<decltype(timeout_cb)>,
                          "RPC timeout callback must be trivially copyable for libstdc++ SBO");
            timer_res = loop->ScheduleOnce(timeout_ns, std::move(timeout_cb));
        } else {
            std::weak_ptr<Impl> weak_impl = impl_;
            timer_res = loop->ScheduleOnce(timeout_ns, [weak_impl, correlation_id]() noexcept {
                if (auto locked = weak_impl.lock()) {
                    locked->OnTimeout(correlation_id);
                }
            });
        }
    } catch (const std::bad_alloc&) {
        timer_res = axon::core::Result<axon::io::TimerHandle>::Err(
            MakeCommError(axon::core::StatusCode::kInternalError));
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
        Impl::PendingEntry* slot = impl_->FindActiveSlotLocked(correlation_id);
        if (slot != nullptr) {
            slot->call.timer_handle = timer_handle;
        } else {
            need_cancel_timer = true;
        }
    }
    if (need_cancel_timer) {
        if (!loop->CancelTimer(timer_handle).HasValue()) {
            // 定时器已触发出队则忽略
        }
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

    if (IDirectRpcExtension* direct = transport->AsDirectRpc(); direct != nullptr) {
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
    auto loan_res = LoanRequestBuffer(service, method, request.Size(), payload_offset);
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
    static_assert(std::is_trivially_copyable_v<decltype(sync_cb)>,
                  "Sync RPC callback must be trivially copyable for libstdc++ SBO");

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
        if (!transport->Unsubscribe(reply_token).HasValue()) {
            // 传输后端已先停机时忽略
        }
    }

    // 零堆分配逐项排空全部挂起请求（无需临时 std::vector 分配，杜绝 noexcept 路径 OOM）
    for (std::size_t i = 0U; i < impl->slots.size(); ++i) {
        Impl::PendingCall call{};
        bool has_call = false;
        {
            axon::osal::LockGuard<axon::osal::Mutex> guard(impl->pending_mutex);
            Impl::PendingEntry& slot = impl->slots[i];
            if (slot.active) {
                call = std::move(slot.call);
                slot.call = Impl::PendingCall{};
                slot.correlation_id = 0U;
                slot.active = false;
                if (impl->timeout_boxes[i] != nullptr) {
                    axon::osal::LockGuard<axon::osal::Mutex> bguard(impl->timeout_boxes[i]->mutex);
                    impl->timeout_boxes[i]->active_cid = 0U;
                }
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
            if (!loop->CancelTimer(call.timer_handle).HasValue()) {
                // 定时器可能已触发或循环已停止
            }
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

/**
 * @brief 判断当前线程是否为本客户端绑定的 `EventLoop` 线程。
 *
 * @return 若当前处于绑定 `EventLoop` 线程中返回 `true`，否则返回 `false`。
 */
bool RpcClient::IsInEventLoopThread() const noexcept {
    if (impl_ == nullptr) {
        return false;
    }
    auto loop = impl_->loop.lock();
    return loop != nullptr && loop->IsInLoopThread();
}

/**
 * @brief 通过 `Impl` 弱引用安全累计一次 RPC 序列化或反序列化错误计数。
 *
 * @param impl 指向目标 `RpcClient::Impl` 的弱引用。
 */
void RpcClient::RecordSerializeErrorFor(const std::weak_ptr<Impl>& impl) noexcept {
    if (auto locked = impl.lock(); locked != nullptr && locked->metrics != nullptr) {
        locked->metrics->serialize_errors.fetch_add(1U, std::memory_order_relaxed);
    }
}

// --- 内部工厂方法（供 CommRuntime 调用）---

/**
 * @brief 内部工厂方法：基于运行中的传输后端创建 `RpcServer` 实例。
 *
 * @param transport 底层传输后端弱引用。
 * @param service 对外暴露的服务名称，不能为空。
 * @param qos 服务端使用的 QoS 策略配置。
 * @return 成功返回 `RpcServer`；传输未就绪返回 `kUnavailable`，服务名为空返回
 *         `kInvalidArgument`，内存分配失败返回对应错误码。
 */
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
            MakeCommError(axon::core::StatusCode::kInternalError));
    } catch (...) {
        return axon::core::Result<RpcServer>::Err(
            MakeCommError(axon::core::StatusCode::kInternalError));
    }
}

/**
 * @brief 内部工厂方法：创建 `RpcClient`、预分配定长挂起槽位并订阅专属响应主题。
 *
 * @param transport 底层传输后端弱引用。
 * @param loop 用于管理超时定时器的 `EventLoop` 弱引用。
 * @param metrics 运行时共享指标存储指针。
 * @param client_id 跨进程唯一的 64 位客户端标识。
 * @param qos 客户端使用的 QoS 策略配置（含 `max_pending_rpc` 与 `dispatch_mode`）。
 * @return 成功返回 `RpcClient`；传输或事件循环未就绪返回 `kUnavailable`，
 *         配置非法返回 `kInvalidArgument`，订阅或分配失败返回对应错误码。
 */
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
        impl->timeout_boxes.resize(qos.max_pending_rpc, nullptr);
        std::weak_ptr<RpcClient::Impl> weak_self = impl;
        for (std::size_t i = 0U; i < qos.max_pending_rpc; ++i) {
            impl->slots[i].generation = 0U;
            impl->slots[i].next_free = (i + 1U < qos.max_pending_rpc)
                                           ? static_cast<std::uint32_t>(i + 1U)
                                           : RpcClient::Impl::kInvalidSlotIndex;
            impl->slots[i].active = false;
            impl->timeout_boxes[i] = RpcClient::Impl::TimeoutBoxPool::Instance().Acquire(weak_self);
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
            MakeCommError(axon::core::StatusCode::kInternalError));
    } catch (...) {
        return axon::core::Result<RpcClient>::Err(
            MakeCommError(axon::core::StatusCode::kInternalError));
    }
}

}  // namespace axon::comm
