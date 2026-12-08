#include <axon/comm/pubsub.h>

#include <axon/comm/runtime.h>
#include <axon/osal/clock.h>

#include <utility>

namespace axon::comm {

// --- Publisher ---

Publisher::Publisher(std::weak_ptr<ITransport> transport,
                     std::shared_ptr<detail::RuntimeMetricsStore> metrics,
                     std::string topic,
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
      state_(other.state_) {
    other.transport_.reset();
    other.topic_hash_ = 0U;
    other.state_ = EndpointState::kStopped;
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
        state_ = other.state_;

        other.transport_.reset();
        other.topic_hash_ = 0U;
        other.state_ = EndpointState::kStopped;
    }
    return *this;
}

Publisher::~Publisher() noexcept { Stop(); }

axon::core::Result<void> Publisher::Publish(axon::core::ConstByteSpan payload) noexcept {
    auto transport = transport_.lock();
    if (transport == nullptr || state_ != EndpointState::kReady) {
        return axon::core::Result<void>::Err(
            MakeCommError(axon::core::StatusCode::kUnavailable));
    }
    if (payload.Size() > kMaxFramePayloadSize) {
        return axon::core::Result<void>::Err(
            MakeCommError(axon::core::StatusCode::kInvalidArgument));
    }

    FrameHeader header{};
    header.magic = kFrameMagic;
    header.version = kFrameVersion;
    header.type = FrameType::kPublish;
    header.flags = qos_.e2e.enabled ? kFrameFlagE2EProtected : kFrameFlagNone;
    header.endpoint_hash = topic_hash_;
    header.correlation_id = seq_.fetch_add(1U, std::memory_order_relaxed);
    header.timestamp_ns = axon::osal::MonotonicNowNs();
    header.payload_size = static_cast<std::uint32_t>(payload.Size());
    header.header_crc32 = ComputeHeaderCrc32(header);

    return transport->Publish(topic_, header, payload);
}

axon::core::Result<LoanedBuffer> Publisher::Loan(std::size_t payload_size) noexcept {
    auto transport = transport_.lock();
    if (transport == nullptr || state_ != EndpointState::kReady) {
        return axon::core::Result<LoanedBuffer>::Err(
            MakeCommError(axon::core::StatusCode::kUnavailable));
    }
    return transport->LoanSendBuffer(payload_size);
}

axon::core::Result<void> Publisher::Commit(LoanedBuffer&& buffer) noexcept {
    auto transport = transport_.lock();
    if (transport == nullptr || state_ != EndpointState::kReady) {
        buffer.Abort();
        return axon::core::Result<void>::Err(
            MakeCommError(axon::core::StatusCode::kUnavailable));
    }
    if (!buffer.Valid() || buffer.Size() > kMaxFramePayloadSize) {
        buffer.Abort();
        return axon::core::Result<void>::Err(
            MakeCommError(axon::core::StatusCode::kInvalidArgument));
    }

    FrameHeader header{};
    header.magic = kFrameMagic;
    header.version = kFrameVersion;
    header.type = FrameType::kPublish;
    header.flags = qos_.e2e.enabled ? kFrameFlagE2EProtected : kFrameFlagNone;
    header.endpoint_hash = topic_hash_;
    header.correlation_id = seq_.fetch_add(1U, std::memory_order_relaxed);
    header.timestamp_ns = axon::osal::MonotonicNowNs();
    header.payload_size = static_cast<std::uint32_t>(buffer.Size());
    header.header_crc32 = ComputeHeaderCrc32(header);

    return transport->CommitSendBuffer(topic_, header, std::move(buffer));
}

void Publisher::Stop() noexcept {
    state_ = EndpointState::kStopped;
    transport_.reset();
}

EndpointState Publisher::State() const noexcept {
    if (state_ != EndpointState::kReady) {
        return state_;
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

Subscriber::Subscriber(std::weak_ptr<ITransport> transport,
                       std::string topic,
                       SubscriptionToken token) noexcept
    : transport_(std::move(transport)),
      topic_(std::move(topic)),
      token_(token),
      state_((!transport_.expired() && token != kInvalidToken) ? EndpointState::kReady
                                                               : EndpointState::kStopped) {}

Subscriber::Subscriber(Subscriber&& other) noexcept
    : transport_(std::move(other.transport_)),
      topic_(std::move(other.topic_)),
      token_(other.token_),
      state_(other.state_) {
    other.transport_.reset();
    other.token_ = kInvalidToken;
    other.state_ = EndpointState::kStopped;
}

Subscriber& Subscriber::operator=(Subscriber&& other) noexcept {
    if (this != &other) {
        Stop();
        transport_ = std::move(other.transport_);
        topic_ = std::move(other.topic_);
        token_ = other.token_;
        state_ = other.state_;

        other.transport_.reset();
        other.token_ = kInvalidToken;
        other.state_ = EndpointState::kStopped;
    }
    return *this;
}

Subscriber::~Subscriber() noexcept { Stop(); }

void Subscriber::Stop() noexcept {
    if (auto transport = transport_.lock()) {
        if (token_ != kInvalidToken) {
            state_ = EndpointState::kStopping;
            (void)transport->Unsubscribe(token_);
        }
    }
    transport_.reset();
    token_ = kInvalidToken;
    state_ = EndpointState::kStopped;
}

EndpointState Subscriber::State() const noexcept {
    if (state_ != EndpointState::kReady || token_ == kInvalidToken) {
        return state_;
    }
    auto transport = transport_.lock();
    if (transport == nullptr) {
        return EndpointState::kStopped;
    }
    return transport->State();
}

}  // namespace axon::comm
