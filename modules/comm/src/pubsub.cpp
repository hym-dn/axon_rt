/**
 * @file pubsub.cpp
 * @brief 发布者 `Publisher` 与订阅者 `Subscriber` 端点实现。
 */

#include <axon/comm/pubsub.h>

#include <axon/comm/runtime.h>
#include <axon/osal/clock.h>

#include <cstring>
#include <utility>

namespace axon::comm {

// --- Publisher ---

/**
 * @brief 构造绑定到指定传输后端与主题的发布者端点。
 *
 * @param transport 底层传输后端弱引用。
 * @param metrics 运行时指标存储共享指针，用于记录序列化等错误计数。
 * @param topic 目标发布主题名称。
 * @param qos 该发布者使用的 QoS 策略配置。
 */
Publisher::Publisher(std::weak_ptr<ITransport> transport,
                     std::shared_ptr<detail::RuntimeMetricsStore> metrics, std::string topic,
                     QosPolicy qos) noexcept
    : transport_(std::move(transport)),
      metrics_(std::move(metrics)),
      topic_(std::move(topic)),
      topic_hash_(ComputeEndpointHash(topic_)),
      qos_(std::move(qos)),
      state_(!transport_.expired() ? EndpointState::kReady : EndpointState::kStopped) {}

Publisher::Publisher(Publisher&& other) noexcept
    : transport_(std::move(other.transport_)),
      metrics_(std::move(other.metrics_)),
      topic_(std::move(other.topic_)),
      topic_hash_(other.topic_hash_),
      qos_(std::move(other.qos_)),
      seq_(other.seq_.load(std::memory_order_relaxed)),
      state_(other.state_.exchange(EndpointState::kStopped, std::memory_order_acq_rel)) {
    other.transport_.reset();
    other.topic_hash_ = 0U;
}

Publisher& Publisher::operator=(Publisher&& other) noexcept {
    if (this != &other) {
        Stop();
        transport_ = std::move(other.transport_);
        metrics_ = std::move(other.metrics_);
        topic_ = std::move(other.topic_);
        topic_hash_ = other.topic_hash_;
        qos_ = std::move(other.qos_);
        seq_.store(other.seq_.load(std::memory_order_relaxed), std::memory_order_relaxed);
        state_.store(other.state_.exchange(EndpointState::kStopped, std::memory_order_acq_rel),
                     std::memory_order_release);
        other.transport_.reset();
        other.topic_hash_ = 0U;
    }
    return *this;
}

Publisher::~Publisher() noexcept {
    Stop();
}

axon::core::Result<void> Publisher::Publish(axon::core::ConstByteSpan payload) noexcept {
    if (state_.load(std::memory_order_acquire) != EndpointState::kReady) {
        return axon::core::Result<void>::Err(MakeCommError(axon::core::StatusCode::kUnavailable));
    }
    auto transport = transport_.lock();
    if (transport == nullptr) {
        return axon::core::Result<void>::Err(MakeCommError(axon::core::StatusCode::kUnavailable));
    }

    if (qos_.e2e.enabled) {
        if (payload.Size() > (kMaxFramePayloadSize - kE2EHeaderBytes)) {
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kInvalidArgument));
        }
        auto loan_res = transport->LoanSendBuffer(topic_, kE2EHeaderBytes + payload.Size());
        if (!loan_res.HasValue()) {
            return axon::core::Result<void>::Err(loan_res.Error());
        }
        LoanedBuffer loaned = std::move(loan_res.Value());
        if (!payload.Empty()) {
            std::memcpy(loaned.PayloadSpan().Data() + kE2EHeaderBytes, payload.Data(),
                        payload.Size());
        }
        const std::uint64_t seq = seq_.fetch_add(1U, std::memory_order_relaxed);
        EncodeE2EHeader(qos_.e2e.data_id, static_cast<std::uint32_t>(seq), payload,
                        loaned.PayloadSpan().First(kE2EHeaderBytes));

        FrameHeader header{};
        header.magic = kFrameMagic;
        header.version = kFrameVersion;
        header.type = FrameType::kPublish;
        header.flags = kFrameFlagE2EProtected;
        header.endpoint_hash = topic_hash_;
        header.correlation_id = seq;
        header.timestamp_ns = axon::osal::MonotonicNowNs();
        header.payload_size = static_cast<std::uint32_t>(loaned.Size());
        header.header_crc32 = ComputeHeaderCrc32(header);
        return transport->CommitSendBuffer(topic_, header, std::move(loaned));
    }

    if (payload.Size() > kMaxFramePayloadSize) {
        return axon::core::Result<void>::Err(
            MakeCommError(axon::core::StatusCode::kInvalidArgument));
    }

    FrameHeader header{};
    header.magic = kFrameMagic;
    header.version = kFrameVersion;
    header.type = FrameType::kPublish;
    header.flags = kFrameFlagNone;
    header.endpoint_hash = topic_hash_;
    header.correlation_id = seq_.fetch_add(1U, std::memory_order_relaxed);
    header.timestamp_ns = axon::osal::MonotonicNowNs();
    header.payload_size = static_cast<std::uint32_t>(payload.Size());
    header.header_crc32 = ComputeHeaderCrc32(header);

    return transport->Publish(topic_, header, payload);
}

axon::core::Result<LoanedBuffer> Publisher::Loan(std::size_t payload_size) noexcept {
    if (state_.load(std::memory_order_acquire) != EndpointState::kReady) {
        return axon::core::Result<LoanedBuffer>::Err(
            MakeCommError(axon::core::StatusCode::kUnavailable));
    }
    auto transport = transport_.lock();
    if (transport == nullptr) {
        return axon::core::Result<LoanedBuffer>::Err(
            MakeCommError(axon::core::StatusCode::kUnavailable));
    }
    if (!qos_.e2e.enabled) {
        return transport->LoanSendBuffer(topic_, payload_size);
    }
    if (payload_size > (kMaxFramePayloadSize - kE2EHeaderBytes)) {
        return axon::core::Result<LoanedBuffer>::Err(
            MakeCommError(axon::core::StatusCode::kInvalidArgument));
    }
    auto loan_res = transport->LoanSendBuffer(topic_, kE2EHeaderBytes + payload_size);
    if (!loan_res.HasValue()) {
        return loan_res;
    }
    loan_res.Value().ReservePrefix(kE2EHeaderBytes);
    return loan_res;
}

axon::core::Result<void> Publisher::Commit(LoanedBuffer&& buffer) noexcept {
    if (state_.load(std::memory_order_acquire) != EndpointState::kReady) {
        buffer.Abort();
        return axon::core::Result<void>::Err(MakeCommError(axon::core::StatusCode::kUnavailable));
    }
    auto transport = transport_.lock();
    if (transport == nullptr) {
        buffer.Abort();
        return axon::core::Result<void>::Err(MakeCommError(axon::core::StatusCode::kUnavailable));
    }
    if (!buffer.Valid() || buffer.Size() > kMaxFramePayloadSize) {
        buffer.Abort();
        return axon::core::Result<void>::Err(
            MakeCommError(axon::core::StatusCode::kInvalidArgument));
    }

    const std::uint64_t seq = seq_.fetch_add(1U, std::memory_order_relaxed);
    if (qos_.e2e.enabled) {
        if (buffer.PrefixBytes() != kE2EHeaderBytes) {
            buffer.Abort();
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kInvalidArgument));
        }
        const axon::core::ConstByteSpan user_payload = buffer.ConstPayloadSpan();
        buffer.RestorePrefix();
        EncodeE2EHeader(qos_.e2e.data_id, static_cast<std::uint32_t>(seq), user_payload,
                        buffer.PayloadSpan().First(kE2EHeaderBytes));
    }

    FrameHeader header{};
    header.magic = kFrameMagic;
    header.version = kFrameVersion;
    header.type = FrameType::kPublish;
    header.flags = qos_.e2e.enabled ? kFrameFlagE2EProtected : kFrameFlagNone;
    header.endpoint_hash = topic_hash_;
    header.correlation_id = seq;
    header.timestamp_ns = axon::osal::MonotonicNowNs();
    header.payload_size = static_cast<std::uint32_t>(buffer.Size());
    header.header_crc32 = ComputeHeaderCrc32(header);

    return transport->CommitSendBuffer(topic_, header, std::move(buffer));
}

void Publisher::Stop() noexcept {
    // 仅原子置停机态而不改写 transport_（weak_ptr 保持只读，并发 Publish()/Loan()/State() 零数据竞争）
    state_.store(EndpointState::kStopped, std::memory_order_release);
}

EndpointState Publisher::State() const noexcept {
    const EndpointState cur = state_.load(std::memory_order_acquire);
    if (cur != EndpointState::kReady) {
        return cur;
    }
    auto transport = transport_.lock();
    if (transport == nullptr) {
        return EndpointState::kStopped;
    }
    return transport->State();
}

void Publisher::RecordSerializeError() noexcept {
    if (metrics_ != nullptr) {
        metrics_->serialize_errors.fetch_add(1U, std::memory_order_relaxed);
    }
}

// --- Subscriber ---

/**
 * @brief 构造持有传输层订阅句柄的订阅者端点。
 *
 * @param transport 底层传输后端弱引用。
 * @param topic 已订阅的主题名称。
 * @param token 底层传输后端返回的订阅句柄，用于退订。
 */
Subscriber::Subscriber(std::weak_ptr<ITransport> transport, std::string topic,
                       SubscriptionToken token) noexcept
    : transport_(std::move(transport)),
      topic_(std::move(topic)),
      token_(token),
      state_((!transport_.expired() && token != kInvalidToken) ? EndpointState::kReady
                                                               : EndpointState::kStopped) {}

Subscriber::Subscriber(Subscriber&& other) noexcept
    : transport_(std::move(other.transport_)),
      topic_(std::move(other.topic_)),
      token_(other.token_.exchange(kInvalidToken, std::memory_order_acq_rel)),
      state_(other.state_.exchange(EndpointState::kStopped, std::memory_order_acq_rel)) {
    other.transport_.reset();
}

Subscriber& Subscriber::operator=(Subscriber&& other) noexcept {
    if (this != &other) {
        Stop();
        transport_ = std::move(other.transport_);
        topic_ = std::move(other.topic_);
        token_.store(other.token_.exchange(kInvalidToken, std::memory_order_acq_rel),
                     std::memory_order_release);
        state_.store(other.state_.exchange(EndpointState::kStopped, std::memory_order_acq_rel),
                     std::memory_order_release);
        other.transport_.reset();
    }
    return *this;
}

Subscriber::~Subscriber() noexcept {
    Stop();
}

void Subscriber::Stop() noexcept {
    // 原子抢占 token_ 退订且不改写 weak_ptr transport_，保证并发 Stop()/State() 零数据竞争
    const SubscriptionToken tok = token_.exchange(kInvalidToken, std::memory_order_acq_rel);
    if (tok != kInvalidToken) {
        state_.store(EndpointState::kStopping, std::memory_order_release);
        if (auto transport = transport_.lock()) {
            if (!transport->Unsubscribe(tok).HasValue()) {
                // 停机或重复退订时忽略
            }
        }
    }
    state_.store(EndpointState::kStopped, std::memory_order_release);
}

EndpointState Subscriber::State() const noexcept {
    const EndpointState cur = state_.load(std::memory_order_acquire);
    if (cur != EndpointState::kReady || token_.load(std::memory_order_acquire) == kInvalidToken) {
        return cur;
    }
    auto transport = transport_.lock();
    if (transport == nullptr) {
        return EndpointState::kStopped;
    }
    return transport->State();
}

}  // namespace axon::comm
