/**
 * @file pubsub.h
 * @brief 定义发布/订阅（Pub/Sub）原始字节接口 `Publisher`/`Subscriber`
 *        以及基于 `axon::serde` 的强类型封装 `TypedPublisher<T>`/`TypedSubscriber<T>`。
 */

#pragma once

#include <axon/comm/frame.h>
#include <axon/comm/transport.h>
#include <axon/comm/types.h>
#include <axon/core/non_copyable.h>
#include <axon/core/result.h>
#include <axon/core/span.h>
#include <axon/serde/serializer.h>

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <new>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace axon::comm {

namespace detail {
struct RuntimeMetricsStore;
}  // namespace detail

/// @brief 原始字节订阅回调签名。
using MessageCallback = std::function<void(const FrameView& frame)>;

/// @brief 强类型反序列化失败时的可选错误回调签名。
using DeserializeErrorCallback = std::function<void(axon::core::ErrorCode error)>;

/**
 * @brief 主题发布者（面向原始字节载荷，独占移动语义）。
 *
 * @note 线程安全，热路径无隐式堆分配。
 */
class Publisher : private axon::core::NonCopyable {
public:
    /// @brief 构造空发布者对象。
    Publisher() noexcept = default;

    /// @brief 移动构造函数。
    Publisher(Publisher&& other) noexcept;

    /// @brief 移动赋值运算符。
    Publisher& operator=(Publisher&& other) noexcept;

    /// @brief 析构函数，自动切换状态为 `kStopped`。
    ~Publisher() noexcept;

    /**
     * @brief 向绑定主题发布一帧原始字节载荷。
     *
     * @param payload 只读载荷字节视图（允许为空，表示零载荷事件通知）。
     * @return 成功返回 `Result<void>::Ok()`；未就绪返回 `kUnavailable`，载荷超限返回 `kInvalidArgument`。
     */
    [[nodiscard]] axon::core::Result<void> Publish(
        axon::core::ConstByteSpan payload) noexcept;

    /// @brief 显式停止发布者（幂等）。
    void Stop() noexcept;

    /// @brief 获取绑定的主题名称。
    [[nodiscard]] std::string_view Topic() const noexcept { return topic_; }

    /// @brief 获取当前端点状态。
    [[nodiscard]] EndpointState State() const noexcept { return state_; }

    /// @brief 查询发布者是否有效且处于就绪状态。
    [[nodiscard]] bool IsReady() const noexcept {
        return transport_ != nullptr && state_ == EndpointState::kReady;
    }

    /// @brief 获取当前配置的 QoS 策略。
    [[nodiscard]] const QosPolicy& Qos() const noexcept { return qos_; }

    /// @brief 记录一次序列化错误计数（供 `TypedPublisher` 内部调用）。
    void RecordSerializeError() noexcept;

private:
    friend class CommRuntime;

    Publisher(ITransport* transport,
              std::shared_ptr<detail::RuntimeMetricsStore> metrics,
              std::string topic,
              QosPolicy qos) noexcept;

    ITransport* transport_{nullptr};
    std::shared_ptr<detail::RuntimeMetricsStore> metrics_{};
    std::string topic_{};
    std::uint64_t topic_hash_{0U};
    QosPolicy qos_{};
    std::atomic<std::uint64_t> seq_{1U};
    EndpointState state_{EndpointState::kStopped};
};

/**
 * @brief 主题订阅者（面向原始字节载荷，RAII 析构自动退订）。
 *
 * @note 析构或调用 `Stop()` 后同步保证不再触发任何订阅回调（闭嘴原则）。
 */
class Subscriber : private axon::core::NonCopyable {
public:
    /// @brief 构造空订阅者对象。
    Subscriber() noexcept = default;

    /// @brief 移动构造函数。
    Subscriber(Subscriber&& other) noexcept;

    /// @brief 移动赋值运算符。
    Subscriber& operator=(Subscriber&& other) noexcept;

    /// @brief 析构函数，自动调用 `Stop()` 退订。
    ~Subscriber() noexcept;

    /// @brief 显式停止订阅并同步等待在途回调完成（幂等）。
    void Stop() noexcept;

    /// @brief 获取绑定的主题名称。
    [[nodiscard]] std::string_view Topic() const noexcept { return topic_; }

    /// @brief 获取当前端点状态。
    [[nodiscard]] EndpointState State() const noexcept { return state_; }

    /// @brief 查询订阅者是否处于就绪状态。
    [[nodiscard]] bool IsReady() const noexcept {
        return transport_ != nullptr && token_ != kInvalidToken &&
               state_ == EndpointState::kReady;
    }

private:
    friend class CommRuntime;

    Subscriber(ITransport* transport,
               std::string topic,
               SubscriptionToken token) noexcept;

    ITransport* transport_{nullptr};
    std::string topic_{};
    SubscriptionToken token_{kInvalidToken};
    EndpointState state_{EndpointState::kStopped};
};

/**
 * @brief 基于 `axon::serde` 的强类型发布者模板封装。
 *
 * @tparam T 支持 `axon::serde` 序列化的 C++ 类型（标量、标准容器或带反射结构体）。
 * @note 载荷不超过 4096 字节时直接在栈缓冲完成零堆序列化；超过时自动受控扩容并捕获 `std::bad_alloc`。
 */
template <typename T>
class TypedPublisher : private axon::core::NonCopyable {
public:
    /// @brief 构造空强类型发布者。
    TypedPublisher() noexcept = default;

    /**
     * @brief 接管底层 `Publisher` 构造强类型发布者。
     *
     * @param publisher 已就绪的底层 `Publisher` 实例。
     */
    explicit TypedPublisher(Publisher publisher) noexcept : publisher_(std::move(publisher)) {}

    /// @brief 默认移动构造与移动赋值。
    TypedPublisher(TypedPublisher&&) noexcept = default;
    TypedPublisher& operator=(TypedPublisher&&) noexcept = default;
    ~TypedPublisher() noexcept = default;

    /**
     * @brief 将对象 `value` 按 QoS 配置的线格式序列化并发布。
     *
     * @param value 待发布结构体或标量值。
     * @return 成功返回 `Result<void>::Ok()`；序列化或传输失败返回对应 `ErrorCode`。
     */
    [[nodiscard]] axon::core::Result<void> Publish(const T& value) noexcept {
        if (!publisher_.IsReady()) {
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kUnavailable));
        }

        const axon::serde::CodecConfig& codec = publisher_.Qos().codec;
        auto size_res = axon::serde::CalcSerializedSize(value, codec);
        if (!size_res.HasValue()) {
            publisher_.RecordSerializeError();
            return axon::core::Result<void>::Err(size_res.Error());
        }

        const std::size_t payload_size = size_res.Value();
        constexpr std::size_t kStackBufferBytes = 4096U;
        if (payload_size <= kStackBufferBytes) {
            std::array<std::uint8_t, kStackBufferBytes> stack_buf{};
            auto ser_res = axon::serde::SerializeTo(
                value, axon::core::ByteSpan(stack_buf.data(), payload_size), codec);
            if (!ser_res.HasValue()) {
                publisher_.RecordSerializeError();
                return axon::core::Result<void>::Err(ser_res.Error());
            }
            return publisher_.Publish(
                axon::core::ConstByteSpan(stack_buf.data(), ser_res.Value()));
        }

        try {
            std::vector<std::uint8_t> heap_buf(payload_size);
            auto ser_res = axon::serde::SerializeTo(
                value, axon::core::ByteSpan(heap_buf.data(), heap_buf.size()), codec);
            if (!ser_res.HasValue()) {
                publisher_.RecordSerializeError();
                return axon::core::Result<void>::Err(ser_res.Error());
            }
            return publisher_.Publish(
                axon::core::ConstByteSpan(heap_buf.data(), ser_res.Value()));
        } catch (const std::bad_alloc&) {
            publisher_.RecordSerializeError();
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kBufferTooSmall));
        } catch (...) {
            publisher_.RecordSerializeError();
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kInternalError));
        }
    }

    /// @brief 显式停止发布者。
    void Stop() noexcept { publisher_.Stop(); }

    /// @brief 获取绑定的主题名称。
    [[nodiscard]] std::string_view Topic() const noexcept { return publisher_.Topic(); }

    /// @brief 查询发布者是否就绪。
    [[nodiscard]] bool IsReady() const noexcept { return publisher_.IsReady(); }

private:
    Publisher publisher_{};
};

/**
 * @brief 基于 `axon::serde` 的强类型订阅者模板封装（RAII 析构自动退订）。
 *
 * @tparam T 支持 `axon::serde` 反序列化的 C++ 类型。
 */
template <typename T>
class TypedSubscriber : private axon::core::NonCopyable {
public:
    /// @brief 构造空强类型订阅者。
    TypedSubscriber() noexcept = default;

    /**
     * @brief 接管底层 `Subscriber` 构造强类型订阅者。
     *
     * @param subscriber 已就绪的底层 `Subscriber` 实例。
     */
    explicit TypedSubscriber(Subscriber subscriber) noexcept
        : subscriber_(std::move(subscriber)) {}

    /// @brief 默认移动构造与移动赋值。
    TypedSubscriber(TypedSubscriber&&) noexcept = default;
    TypedSubscriber& operator=(TypedSubscriber&&) noexcept = default;
    ~TypedSubscriber() noexcept = default;

    /// @brief 显式停止订阅（幂等）。
    void Stop() noexcept { subscriber_.Stop(); }

    /// @brief 获取绑定的主题名称。
    [[nodiscard]] std::string_view Topic() const noexcept { return subscriber_.Topic(); }

    /// @brief 查询订阅者是否就绪。
    [[nodiscard]] bool IsReady() const noexcept { return subscriber_.IsReady(); }

private:
    Subscriber subscriber_{};
};

}  // namespace axon::comm
