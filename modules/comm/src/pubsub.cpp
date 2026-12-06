#include <axon/comm/pubsub.h>

#include <axon/comm/runtime.h>
#include <axon/osal/clock.h>

#include <utility>

namespace axon::comm {

// --- Publisher ---

Publisher::Publisher(ITransport* transport,
                     std::shared_ptr<detail::RuntimeMetricsStore> metrics,
                     std::string topic,
                     QosPolicy qos) noexcept
    : transport_(transport),
      metrics_(std::move(metrics)),
      topic_(std::move(topic)),
      topic_hash_(ComputeEndpointHash(topic_)),
      qos_(std::move(qos)),
      state_(transport != nullptr ? EndpointState::kReady : EndpointState::kStopped) {}

Publisher::Publisher(Publisher&& other) noexcept
    : transport_(other.transport_),
      metrics_(std::move(other.metrics_)),
      topic_(std::move(other.topic_)),
      topic_hash_(other.topic_hash_),
      qos_(std::move(other.qos_)),
      seq_(other.seq_.load(std::memory_order_relaxed)),
      state_(other.state_) {
    other.transport_ = nullptr;
    other.topic_hash_ = 0U;
    other.state_ = EndpointState::kStopped;
}

Publisher& Publisher::operator=(Publisher&& other) noexcept {
    if (this != &other) {
        Stop();
        transport_ = other.transport_;
        metrics_ = std::move(other.metrics_);
        topic_ = std::move(other.topic_);
        topic_hash_ = other.topic_hash_;
        qos_ = std::move(other.qos_);
        seq_.store(other.seq_.load(std::memory_order_relaxed), std::memory_order_relaxed);
        state_ = other.state_;

        other.transport_ = nullptr;
        other.topic_hash_ = 0U;
        other.state_ = EndpointState::kStopped;
    }
    return *this;
}

Publisher::~Publisher() noexcept { Stop(); }

axon::core::Result<void> Publisher::Publish(axon::core::ConstByteSpan payload) noexcept {
    if (transport_ == nullptr || state_ != EndpointState::kReady) {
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
    header.flags = 0U;
    header.endpoint_hash = topic_hash_;
    header.correlation_id = seq_.fetch_add(1U, std::memory_order_relaxed);
    header.timestamp_ns = axon::osal::MonotonicNowNs();
    header.payload_size = static_cast<std::uint32_t>(payload.Size());
    header.header_crc32 = ComputeHeaderCrc32(header);

    return transport_->Publish(topic_, header, payload);
}

void Publisher::Stop() noexcept {
    state_ = EndpointState::kStopped;
    transport_ = nullptr;
}

void Publisher::RecordSerializeError() noexcept {
    if (metrics_ != nullptr) {
        metrics_->serialize_errors.fetch_add(1U, std::memory_order_relaxed);
    }
}

// --- Subscriber ---

Subscriber::Subscriber(ITransport* transport,
                       std::string topic,
                       SubscriptionToken token) noexcept
    : transport_(transport),
      topic_(std::move(topic)),
      token_(token),
      state_((transport != nullptr && token != kInvalidToken) ? EndpointState::kReady
                                                              : EndpointState::kStopped) {}

Subscriber::Subscriber(Subscriber&& other) noexcept
    : transport_(other.transport_),
      topic_(std::move(other.topic_)),
      token_(other.token_),
      state_(other.state_) {
    other.transport_ = nullptr;
    other.token_ = kInvalidToken;
    other.state_ = EndpointState::kStopped;
}

Subscriber& Subscriber::operator=(Subscriber&& other) noexcept {
    if (this != &other) {
        Stop();
        transport_ = other.transport_;
        topic_ = std::move(other.topic_);
        token_ = other.token_;
        state_ = other.state_;

        other.transport_ = nullptr;
        other.token_ = kInvalidToken;
        other.state_ = EndpointState::kStopped;
    }
    return *this;
}

Subscriber::~Subscriber() noexcept { Stop(); }

void Subscriber::Stop() noexcept {
    if (transport_ != nullptr && token_ != kInvalidToken) {
        state_ = EndpointState::kStopping;
        (void)transport_->Unsubscribe(token_);
    }
    transport_ = nullptr;
    token_ = kInvalidToken;
    state_ = EndpointState::kStopped;
}

}  // namespace axon::comm
