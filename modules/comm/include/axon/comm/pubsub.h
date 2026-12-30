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

    /**
     * @brief 移动构造函数，接管源发布者所有权。
     *
     * @param other 待转移所有权的源 `Publisher` 对象。
     */
    Publisher(Publisher&& other) noexcept;

    /**
     * @brief 移动赋值运算符，先停止当前发布者再接管源对象。
     *
     * @param other 待转移所有权的源 `Publisher` 对象。
     * @return 当前对象自身引用。
     */
    Publisher& operator=(Publisher&& other) noexcept;

    /// @brief 析构函数，自动切换状态为 `kStopped`。
    ~Publisher() noexcept;

    /**
     * @brief 向绑定主题发布一帧原始字节载荷。
     *
     * @param payload 只读载荷字节视图（允许为空，表示零载荷事件通知）。
     * @return 成功返回 `Result<void>::Ok()`；未就绪返回 `kUnavailable`，载荷超限返回
     * `kInvalidArgument`。
     */
    [[nodiscard]] axon::core::Result<void> Publish(axon::core::ConstByteSpan payload) noexcept;

    /**
     * @brief 两阶段零拷贝第一阶段：从底层传输后端借用指定长度的可写发送缓冲。
     *
     * @param payload_size 期望写入的业务载荷字节数。
     * @return 成功返回 `LoanedBuffer`；未就绪或后端已停机返回 `kUnavailable`。
     */
    [[nodiscard]] axon::core::Result<LoanedBuffer> Loan(std::size_t payload_size) noexcept;

    /**
     * @brief 两阶段零拷贝第二阶段：提交已填充的 `LoanedBuffer` 并发布到绑定主题。
     *
     * @param buffer 此前由 `Loan()` 借用的缓冲句柄。
     * @return 成功返回 `Result<void>::Ok()`；未就绪返回 `kUnavailable`。
     */
    [[nodiscard]] axon::core::Result<void> Commit(LoanedBuffer&& buffer) noexcept;

    /// @brief 显式停止发布者（幂等）。
    void Stop() noexcept;

    /**
     * @brief 获取绑定的主题名称。
     *
     * @return 绑定的主题名只读视图；空发布者返回空视图。
     */
    [[nodiscard]] std::string_view Topic() const noexcept { return topic_; }

    /**
     * @brief 获取当前端点状态。
     *
     * @return 当前 `EndpointState` 枚举值（`kReady`/`kDegraded`/`kStopped`）。
     */
    [[nodiscard]] EndpointState State() const noexcept;

    /**
     * @brief 查询发布者是否有效且处于就绪状态。
     *
     * @return 状态为 `EndpointState::kReady` 返回 `true`，否则返回 `false`。
     */
    [[nodiscard]] bool IsReady() const noexcept { return State() == EndpointState::kReady; }

    /**
     * @brief 获取当前配置的 QoS 策略。
     *
     * @return 当前生效的 `QosPolicy` 只读引用。
     */
    [[nodiscard]] const QosPolicy& Qos() const noexcept { return qos_; }

    /// @brief 记录一次序列化错误计数（供 `TypedPublisher` 内部调用）。
    void RecordSerializeError() noexcept;

private:
    friend class CommRuntime;

    Publisher(std::weak_ptr<ITransport> transport,
              std::shared_ptr<detail::RuntimeMetricsStore> metrics, std::string topic,
              QosPolicy qos) noexcept;

    std::weak_ptr<ITransport> transport_{};
    std::shared_ptr<detail::RuntimeMetricsStore> metrics_{};
    std::string topic_{};
    std::uint64_t topic_hash_{0U};
    QosPolicy qos_{};
    std::atomic<std::uint64_t> seq_{1U};
    std::atomic<EndpointState> state_{EndpointState::kStopped};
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

    /**
     * @brief 移动构造函数，接管源订阅者所有权。
     *
     * @param other 待转移所有权的源 `Subscriber` 对象。
     */
    Subscriber(Subscriber&& other) noexcept;

    /**
     * @brief 移动赋值运算符，先停止当前订阅再接管源对象。
     *
     * @param other 待转移所有权的源 `Subscriber` 对象。
     * @return 当前对象自身引用。
     */
    Subscriber& operator=(Subscriber&& other) noexcept;

    /// @brief 析构函数，自动调用 `Stop()` 退订。
    ~Subscriber() noexcept;

    /// @brief 显式停止订阅并同步等待在途回调完成（幂等）。
    void Stop() noexcept;

    /**
     * @brief 获取绑定的主题名称。
     *
     * @return 绑定的主题名只读视图；空订阅者返回空视图。
     */
    [[nodiscard]] std::string_view Topic() const noexcept { return topic_; }

    /**
     * @brief 获取当前端点状态。
     *
     * @return 当前 `EndpointState` 枚举值（`kReady`/`kDegraded`/`kStopped`）。
     */
    [[nodiscard]] EndpointState State() const noexcept;

    /**
     * @brief 查询订阅者是否处于就绪状态。
     *
     * @return 状态为 `EndpointState::kReady` 返回 `true`，否则返回 `false`。
     */
    [[nodiscard]] bool IsReady() const noexcept { return State() == EndpointState::kReady; }

private:
    friend class CommRuntime;

    Subscriber(std::weak_ptr<ITransport> transport, std::string topic,
               SubscriptionToken token) noexcept;

    std::weak_ptr<ITransport> transport_{};
    std::string topic_{};
    std::atomic<SubscriptionToken> token_{kInvalidToken};
    std::atomic<EndpointState> state_{EndpointState::kStopped};
};

/**
 * @brief 基于 `axon::serde` 的强类型发布者模板封装。
 *
 * @tparam T 支持 `axon::serde` 序列化的 C++ 类型（标量、标准容器或带反射结构体）。
 * @note 通过底层传输后端两阶段零拷贝（`Loan` → 原地 `SerializeTo` → `Commit`）发送；
 *       在 `InProc` / `Iceoryx` 后端下全尺寸走预分配 Slab / 共享内存池，实现热路径零堆分配与零额外拷贝。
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

    /**
     * @brief 默认移动构造函数，接管源强类型发布者所有权。
     *
     * @param other 待转移所有权的源 `TypedPublisher` 对象。
     */
    TypedPublisher(TypedPublisher&& other) noexcept = default;

    /**
     * @brief 默认移动赋值运算符，接管源强类型发布者所有权。
     *
     * @param other 待转移所有权的源 `TypedPublisher` 对象。
     * @return 当前对象自身引用。
     */
    TypedPublisher& operator=(TypedPublisher&& other) noexcept = default;

    /// @brief 默认析构函数，自动停止底层发布者。
    ~TypedPublisher() noexcept = default;

    /**
     * @brief 将对象 `value` 按 QoS 配置的线格式经两阶段零拷贝（Loan → SerializeTo → Commit）发布。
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
        auto loan_res = publisher_.Loan(payload_size);
        if (!loan_res.HasValue()) {
            return axon::core::Result<void>::Err(loan_res.Error());
        }

        LoanedBuffer loaned = std::move(loan_res.Value());
        auto ser_res = axon::serde::SerializeTo(value, loaned.PayloadSpan(), codec);
        if (!ser_res.HasValue()) {
            publisher_.RecordSerializeError();
            // loaned 离开作用域自动 Abort 回滚槽位
            return axon::core::Result<void>::Err(ser_res.Error());
        }
        return publisher_.Commit(std::move(loaned));
    }

    /// @brief 显式停止发布者。
    void Stop() noexcept { publisher_.Stop(); }

    /**
     * @brief 获取绑定的主题名称。
     *
     * @return 绑定的主题名只读视图；空发布者返回空视图。
     */
    [[nodiscard]] std::string_view Topic() const noexcept { return publisher_.Topic(); }

    /**
     * @brief 查询发布者是否就绪。
     *
     * @return 底层发布者处于就绪态返回 `true`，否则返回 `false`。
     */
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
    explicit TypedSubscriber(Subscriber subscriber) noexcept : subscriber_(std::move(subscriber)) {}

    /**
     * @brief 默认移动构造函数，接管源强类型订阅者所有权。
     *
     * @param other 待转移所有权的源 `TypedSubscriber` 对象。
     */
    TypedSubscriber(TypedSubscriber&& other) noexcept = default;

    /**
     * @brief 默认移动赋值运算符，接管源强类型订阅者所有权。
     *
     * @param other 待转移所有权的源 `TypedSubscriber` 对象。
     * @return 当前对象自身引用。
     */
    TypedSubscriber& operator=(TypedSubscriber&& other) noexcept = default;

    /// @brief 默认析构函数，自动停止底层订阅者。
    ~TypedSubscriber() noexcept = default;

    /// @brief 显式停止订阅（幂等）。
    void Stop() noexcept { subscriber_.Stop(); }

    /**
     * @brief 获取绑定的主题名称。
     *
     * @return 绑定的主题名只读视图；空订阅者返回空视图。
     */
    [[nodiscard]] std::string_view Topic() const noexcept { return subscriber_.Topic(); }

    /**
     * @brief 查询订阅者是否就绪。
     *
     * @return 底层订阅者处于就绪态返回 `true`，否则返回 `false`。
     */
    [[nodiscard]] bool IsReady() const noexcept { return subscriber_.IsReady(); }

private:
    Subscriber subscriber_{};
};

}  // namespace axon::comm
