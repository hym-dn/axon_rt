/**
 * @file rpc.h
 * @brief 定义 RPC 服务端 `RpcServer`、客户端 `RpcClient`、调用上下文 `RpcContext`
 * 及强类型模板辅助接口。
 */

#pragma once

#include <axon/comm/frame.h>
#include <axon/comm/transport.h>
#include <axon/comm/types.h>
#include <axon/core/non_copyable.h>
#include <axon/core/result.h>
#include <axon/core/span.h>
#include <axon/osal/clock.h>
#include <axon/osal/sync.h>
#include <axon/serde/serializer.h>

#include <array>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <new>
#include <string>
#include <string_view>
#include <type_traits>
#include <vector>

namespace axon::io {
class EventLoop;
}  // namespace axon::io

namespace axon::comm {

namespace detail {
struct RuntimeMetricsStore;
}  // namespace detail

/**
 * @brief RPC 服务端单次请求上下文，用于读取请求载荷并回传正常或错误响应。
 *
 * @note 生命周期仅限于 `RpcMethodHandler` 执行期；每次请求应至多调用一次 `Reply` 或 `ReplyError`。
 */
class RpcContext : private axon::core::NonCopyable {
public:
    /**
     * @brief 构造通用通道 RPC 请求上下文（供内部派发调用）。
     *
     * @param transport 底层传输弱引用。
     * @param header 请求帧头。
     * @param payload 剥离内部路由头后的纯业务请求载荷。
     * @param reply_topic 响应回传通道主题名。
     * @param peer_client_id 发起本次请求的远端客户端跨进程唯一标识（0 表示未知）。
     */
    RpcContext(std::weak_ptr<ITransport> transport, const FrameHeader& header,
               axon::core::ConstByteSpan payload, std::string_view reply_topic,
               std::uint64_t peer_client_id = 0U) noexcept;

    /**
     * @brief 构造直连模式（`IDirectRpcExtension`）RPC 请求上下文。
     *
     * @param header 请求帧头。
     * @param payload 纯业务请求载荷。
     * @param direct_reply_ok 直连正常响应回调。
     * @param direct_reply_err 直连错误响应回调。
     * @param peer_client_id 远端客户端唯一标识（由原生协议栈填充，默认 0）。
     */
    RpcContext(const FrameHeader& header, axon::core::ConstByteSpan payload,
               std::function<axon::core::Result<void>(axon::core::ConstByteSpan)> direct_reply_ok,
               std::function<axon::core::Result<void>(axon::core::ErrorCode)> direct_reply_err,
               std::uint64_t peer_client_id = 0U) noexcept;

    /**
     * @brief 获取请求帧头元数据。
     *
     * @return 入站请求的 `FrameHeader` 只读引用。
     */
    [[nodiscard]] const FrameHeader& RequestHeader() const noexcept { return header_; }

    /**
     * @brief 获取纯业务请求载荷只读视图。
     *
     * @return 剥离内部路由头后的请求载荷 `ConstByteSpan`。
     */
    [[nodiscard]] axon::core::ConstByteSpan RequestPayload() const noexcept { return payload_; }

    /**
     * @brief 获取发起本次请求的远端客户端跨进程唯一 ID（0 表示未提供）。
     *
     * @return 64 位无符号远端客户端唯一标识。
     */
    [[nodiscard]] std::uint64_t PeerClientId() const noexcept { return peer_client_id_; }

    /**
     * @brief 回传正常 RPC 业务响应载荷（自动继承请求 `correlation_id`）。
     *
     * @param response_payload 响应载荷字节视图。
     * @return 成功返回 `Result<void>::Ok()`；重复回传返回
     * `kAlreadyExists`，传输失败返回对应错误码。
     */
    [[nodiscard]] axon::core::Result<void> Reply(
        axon::core::ConstByteSpan response_payload) noexcept;

    /**
     * @brief 查询当前 RPC 上下文是否支持两阶段零拷贝应答借用（通用通道模式返回 `true`）。
     *
     * @return 支持 `LoanReplyBuffer()` / `CommitReply()` 返回 `true`；直连模式返回 `false`。
     */
    [[nodiscard]] bool SupportsLoanReply() const noexcept {
        return !direct_reply_ok_ && !direct_reply_err_;
    }

    /**
     * @brief 两阶段零拷贝应答第一阶段：向底层传输后端借用指定长度的可写响应缓冲。
     *
     * @param payload_size 期望写入的响应载荷字节数。
     * @return 成功返回 `LoanedBuffer`；重复应答返回 `kAlreadyExists`，载荷超限返回
     *         `kInvalidArgument`，直连模式或通道不可用返回 `kUnavailable`。
     * @note 通用通道模式（InProc / Iceoryx）下全尺寸走预分配 Slab / 共享内存池，热路径零堆分配与零额外拷贝。
     */
    [[nodiscard]] axon::core::Result<LoanedBuffer> LoanReplyBuffer(
        std::size_t payload_size) noexcept;

    /**
     * @brief 两阶段零拷贝应答第二阶段：提交已填充响应载荷的 `LoanedBuffer`。
     *
     * @param buffer 此前由 `LoanReplyBuffer()` 借用并填充完毕的缓冲句柄。
     * @return 成功返回 `Result<void>::Ok()`；重复回传返回 `kAlreadyExists`，缓冲无效或载荷超限返回
     *         `kInvalidArgument`，通道不可用返回 `kUnavailable`。
     */
    [[nodiscard]] axon::core::Result<void> CommitReply(LoanedBuffer&& buffer) noexcept;

    /**
     * @brief 回传 RPC 错误响应（将 `ErrorCode` 序列化后发回调用方）。
     *
     * @param error 业务或框架错误码。
     * @return 成功返回 `Result<void>::Ok()`；重复回传返回 `kAlreadyExists`。
     */
    [[nodiscard]] axon::core::Result<void> ReplyError(axon::core::ErrorCode error) noexcept;

    /**
     * @brief 查询本次请求是否已发送过响应。
     *
     * @return 已成功发送正常或错误响应返回 `true`，否则返回 `false`。
     */
    [[nodiscard]] bool HasReplied() const noexcept { return replied_; }

private:
    [[nodiscard]] std::string_view ReplyTopicView() const noexcept {
        return std::string_view(reply_topic_buf_.data(), reply_topic_len_);
    }

    static constexpr std::size_t kMaxInlineReplyTopicBytes = 64U;

    std::weak_ptr<ITransport> transport_{};
    FrameHeader header_{};
    axon::core::ConstByteSpan payload_{};
    std::array<char, kMaxInlineReplyTopicBytes> reply_topic_buf_{};
    std::size_t reply_topic_len_{0U};
    std::function<axon::core::Result<void>(axon::core::ConstByteSpan)> direct_reply_ok_{};
    std::function<axon::core::Result<void>(axon::core::ErrorCode)> direct_reply_err_{};
    std::uint64_t peer_client_id_{0U};
    bool replied_{false};
};

/// @brief RPC 服务端方法处理回调签名。
using RpcMethodHandler = std::function<void(RpcContext& ctx)>;

/// @brief RPC 客户端异步响应回调签名（成功携带响应字节视图，失败或超时携带错误码）。
using RpcResponseCallback =
    std::function<void(axon::core::Result<axon::core::ConstByteSpan> response)>;

/**
 * @brief RPC 服务端端点，负责管理同一服务下多个 Method 的注册与注销（RAII 自动停机）。
 */
class RpcServer : private axon::core::NonCopyable {
public:
    /// @brief 构造空 RPC 服务端。
    RpcServer() noexcept = default;

    /**
     * @brief 移动构造函数，接管源 RPC 服务端所有权。
     *
     * @param other 待转移所有权的源 `RpcServer` 对象。
     */
    RpcServer(RpcServer&& other) noexcept;

    /**
     * @brief 移动赋值运算符，先停止当前服务端再接管源对象。
     *
     * @param other 待转移所有权的源 `RpcServer` 对象。
     * @return 当前对象自身引用。
     */
    RpcServer& operator=(RpcServer&& other) noexcept;

    /// @brief 析构函数，自动调用 `Stop()` 注销全部方法。
    ~RpcServer() noexcept;

    /**
     * @brief 注册一个 RPC 方法处理函数。
     *
     * @param method 方法名（不能为空）。
     * @param handler 方法处理回调（不能为空）。
     * @return 成功返回 `Result<void>::Ok()`；重复注册返回 `kAlreadyExists`，参数非法返回
     * `kInvalidArgument`。
     */
    [[nodiscard]] axon::core::Result<void> RegisterMethod(std::string_view method,
                                                          RpcMethodHandler handler) noexcept;

    /**
     * @brief 注销指定 RPC 方法并同步等待该方法的在途调用完成。
     *
     * @param method 待注销方法名。
     * @return 成功返回 `Result<void>::Ok()`；未找到返回 `kNotFound`。
     */
    [[nodiscard]] axon::core::Result<void> UnregisterMethod(std::string_view method) noexcept;

    /// @brief 停止服务端并注销全部已注册方法（幂等）。
    void Stop() noexcept;

    /**
     * @brief 获取绑定的服务名称。
     *
     * @return 绑定的服务名只读视图；空服务端返回空视图。
     */
    [[nodiscard]] std::string_view ServiceName() const noexcept;

    /**
     * @brief 获取当前端点状态。
     *
     * @return 当前 `EndpointState` 枚举值（`kReady`/`kDegraded`/`kStopped`）。
     */
    [[nodiscard]] EndpointState State() const noexcept;

    /**
     * @brief 查询服务端是否就绪。
     *
     * @return 状态为 `EndpointState::kReady` 返回 `true`，否则返回 `false`。
     */
    [[nodiscard]] bool IsReady() const noexcept { return State() == EndpointState::kReady; }

private:
    friend class CommRuntime;
    struct Impl;

    [[nodiscard]] static axon::core::Result<RpcServer> Create(std::weak_ptr<ITransport> transport,
                                                              std::string_view service,
                                                              const QosPolicy& qos) noexcept;

    explicit RpcServer(std::shared_ptr<Impl> impl) noexcept;

    std::shared_ptr<Impl> impl_{};
};

/**
 * @brief RPC 客户端端点，支持同步带超时调用与异步回调调用（RAII 自动停机）。
 *
 * @note 内部维护 `correlation_id` 挂起表与单调时钟超时保护：
 *       - 同步返回错误时绝不触发异步回调（闭嘴原则）；
 *       - 响应到达与超时触发原子竞争摘除同一挂起条目，严格保证有且仅有一次回调；
 *       - 超时后到达的迟到响应安全丢弃并递增 `rpc_late_responses_dropped` 计数。
 */
class RpcClient : private axon::core::NonCopyable {
public:
    /// @brief 构造空 RPC 客户端。
    RpcClient() noexcept = default;

    /**
     * @brief 移动构造函数，接管源 RPC 客户端所有权。
     *
     * @param other 待转移所有权的源 `RpcClient` 对象。
     */
    RpcClient(RpcClient&& other) noexcept;

    /**
     * @brief 移动赋值运算符，先停止当前客户端再接管源对象。
     *
     * @param other 待转移所有权的源 `RpcClient` 对象。
     * @return 当前对象自身引用。
     */
    RpcClient& operator=(RpcClient&& other) noexcept;

    /// @brief 析构函数，自动调用 `Stop()` 取消在途请求并退订响应通道。
    ~RpcClient() noexcept;

    /**
     * @brief 发起同步 RPC 调用，在单调时钟超时内等待响应并写入调用方提供的缓冲区。
     *
     * @param service 目标服务名（不能为空）。
     * @param method 目标方法名（不能为空）。
     * @param request 请求载荷只读字节视图。
     * @param response_buffer 调用方预分配的响应接收缓冲区。
     * @param timeout 最大等待时长（单调时钟，须大于 0）。
     * @return 成功返回写入 `response_buffer` 的实际字节数；超时返回 `kTimeout`，
     *         响应缓冲不足返回 `kBufferTooSmall`，服务端返回错误时透传该 `ErrorCode`。
     * @warning 禁止在 `CommRuntime` 的 `EventLoop` 回调线程内调用同步 RPC（会阻塞响应与超时定时器
     *          导致永久死锁）；检测到自调用将立即返回 `kInvalidArgument`，请改用 `AsyncCall`。
     */
    [[nodiscard]] axon::core::Result<std::size_t> Call(std::string_view service,
                                                       std::string_view method,
                                                       axon::core::ConstByteSpan request,
                                                       axon::core::ByteSpan response_buffer,
                                                       axon::osal::Milliseconds timeout) noexcept;

    /**
     * @brief 发起异步 RPC 调用。
     *
     * @param service 目标服务名（不能为空）。
     * @param method 目标方法名（不能为空）。
     * @param request 请求载荷只读字节视图。
     * @param timeout 最大等待时长（单调时钟，须大于 0）。
     * @param callback 响应或超时回调（不能为空）。
     * @return 成功受理返回 `Result<void>::Ok()`；同步失败返回错误码且保证不触发 `callback`。
     */
    [[nodiscard]] axon::core::Result<void> AsyncCall(std::string_view service,
                                                     std::string_view method,
                                                     axon::core::ConstByteSpan request,
                                                     axon::osal::Milliseconds timeout,
                                                     RpcResponseCallback callback) noexcept;

    /**
     * @brief 基于 `axon::serde` 的强类型同步 RPC 调用模板。
     *
     * @tparam Req 请求类型（支持 `axon::serde` 序列化）。
     * @tparam Resp 响应类型（支持 `axon::serde` 反序列化，须可默认构造）。
     * @param service 目标服务名。
     * @param method 目标方法名。
     * @param req 请求对象。
     * @param timeout 最大等待时长。
     * @return 成功返回反序列化后的 `Resp` 对象；失败返回对应 `ErrorCode`。
     * @warning 禁止在 `CommRuntime` 的 `EventLoop` 回调线程内调用同步 RPC；检测到自调用将立即
     *          返回 `kInvalidArgument`，请改用 `TypedAsyncCall`。
     */
    template <typename Req, typename Resp>
    [[nodiscard]] axon::core::Result<Resp> TypedCall(std::string_view service,
                                                     std::string_view method, const Req& req,
                                                     axon::osal::Milliseconds timeout) noexcept {
        if (IsInEventLoopThread()) {
            return axon::core::Result<Resp>::Err(
                MakeCommError(axon::core::StatusCode::kInvalidArgument));
        }
        if (!IsReady()) {
            return axon::core::Result<Resp>::Err(
                MakeCommError(axon::core::StatusCode::kUnavailable));
        }

        const axon::serde::CodecConfig& codec = Qos().codec;
        auto req_size_res = axon::serde::CalcSerializedSize(req, codec);
        if (!req_size_res.HasValue()) {
            RecordSerializeError();
            return axon::core::Result<Resp>::Err(req_size_res.Error());
        }

        // 两阶段零拷贝：直接向底层传输借用缓冲并原地序列化，全尺寸零中间缓冲、零堆分配
        std::size_t payload_offset = 0U;
        auto loan_res = LoanRequestBuffer(service, method, req_size_res.Value(), payload_offset);
        if (!loan_res.HasValue()) {
            return axon::core::Result<Resp>::Err(loan_res.Error());
        }
        LoanedBuffer loaned = std::move(loan_res.Value());
        auto ser = axon::serde::SerializeTo(
            req, loaned.PayloadSpan().Subspan(payload_offset, req_size_res.Value()), codec);
        if (!ser.HasValue()) {
            RecordSerializeError();
            loaned.Abort();
            return axon::core::Result<Resp>::Err(ser.Error());
        }

        // 直接复用 AsyncCallLoaned 在回调期反序列化，栈上管理 SyncTypedState + 单指针 SBO，零堆分配
        using RespResult = axon::core::Result<Resp>;
        struct SyncTypedState {
            axon::osal::Mutex mutex{};
            axon::osal::ConditionVariable cv{};
            axon::serde::CodecConfig codec{};
            RpcClient* client{nullptr};
            bool done{false};
            RespResult result;

            SyncTypedState(const axon::serde::CodecConfig& cfg, RpcClient* owner,
                           RespResult init_result) noexcept
                : codec(cfg), client(owner), result(std::move(init_result)) {}
        };

        SyncTypedState wait_state(
            codec, this, RespResult::Err(MakeCommError(axon::core::StatusCode::kInternalError)));
        SyncTypedState* state_ptr = &wait_state;

        auto sync_cb = [state_ptr](axon::core::Result<axon::core::ConstByteSpan> raw) noexcept {
            axon::osal::LockGuard<axon::osal::Mutex> guard(state_ptr->mutex);
            if (!raw.HasValue()) {
                state_ptr->result = RespResult::Err(raw.Error());
            } else {
                Resp resp{};
                auto de = axon::serde::DeserializeFrom(raw.Value(), resp, state_ptr->codec);
                if (!de.HasValue()) {
                    state_ptr->client->RecordSerializeError();
                    state_ptr->result = RespResult::Err(de.Error());
                } else {
                    state_ptr->result = RespResult::Ok(std::move(resp));
                }
            }
            state_ptr->done = true;
            state_ptr->cv.NotifyOne();
        };
        static_assert(sizeof(sync_cb) <= sizeof(void*) * 2U,
                      "TypedCall callback must fit inside std::function SBO");
        static_assert(std::is_trivially_copyable_v<decltype(sync_cb)>,
                      "TypedCall callback must be trivially copyable for libstdc++ SBO");

        auto async_res = AsyncCallLoaned(service, method, std::move(loaned), payload_offset,
                                         timeout, std::move(sync_cb));
        if (!async_res.HasValue()) {
            return RespResult::Err(async_res.Error());
        }

        axon::osal::UniqueLock lock(wait_state.mutex);
        wait_state.cv.Wait(lock, [&wait_state]() noexcept { return wait_state.done; });
        return std::move(wait_state.result);
    }

    /**
     * @brief 基于 `axon::serde` 的强类型异步 RPC 调用模板。
     *
     * @tparam Req 请求类型。
     * @tparam Resp 响应类型。
     * @param service 目标服务名。
     * @param method 目标方法名。
     * @param req 请求对象。
     * @param timeout 最大等待时长。
     * @param callback 强类型结果回调。
     * @return 成功受理返回 `Result<void>::Ok()`；同步失败返回错误码且不触发回调。
     */
    template <typename Req, typename Resp>
    [[nodiscard]] axon::core::Result<void> TypedAsyncCall(
        std::string_view service, std::string_view method, const Req& req,
        axon::osal::Milliseconds timeout,
        std::function<void(axon::core::Result<Resp>)> callback) noexcept {
        if (!callback) {
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kInvalidArgument));
        }
        if (!IsReady()) {
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kUnavailable));
        }

        const axon::serde::CodecConfig codec = Qos().codec;
        auto req_size_res = axon::serde::CalcSerializedSize(req, codec);
        if (!req_size_res.HasValue()) {
            RecordSerializeError();
            return axon::core::Result<void>::Err(req_size_res.Error());
        }

        std::size_t payload_offset = 0U;
        auto loan_res = LoanRequestBuffer(service, method, req_size_res.Value(), payload_offset);
        if (!loan_res.HasValue()) {
            return axon::core::Result<void>::Err(loan_res.Error());
        }
        LoanedBuffer loaned = std::move(loan_res.Value());
        auto ser = axon::serde::SerializeTo(
            req, loaned.PayloadSpan().Subspan(payload_offset, req_size_res.Value()), codec);
        if (!ser.HasValue()) {
            RecordSerializeError();
            loaned.Abort();
            return axon::core::Result<void>::Err(ser.Error());
        }

        std::weak_ptr<Impl> weak_impl = impl_;
        RpcResponseCallback wrapped_cb{};
        try {
            wrapped_cb = [cb = std::move(callback), codec,
                          weak_impl](axon::core::Result<axon::core::ConstByteSpan> raw) noexcept {
                try {
                    if (!raw.HasValue()) {
                        cb(axon::core::Result<Resp>::Err(raw.Error()));
                        return;
                    }
                    Resp resp{};
                    auto de = axon::serde::DeserializeFrom(raw.Value(), resp, codec);
                    if (!de.HasValue()) {
                        RecordSerializeErrorFor(weak_impl);
                        cb(axon::core::Result<Resp>::Err(de.Error()));
                        return;
                    }
                    cb(axon::core::Result<Resp>::Ok(std::move(resp)));
                } catch (...) {
                    // 隔离客户端业务回调异常，防止 noexcept 触发 std::terminate
                }
            };
        } catch (const std::bad_alloc&) {
            loaned.Abort();
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kInternalError));
        }

        return AsyncCallLoaned(service, method, std::move(loaned), payload_offset, timeout,
                               std::move(wrapped_cb));
    }

    /**
     * @brief 显式停止客户端，取消全部挂起请求、退订响应通道并排空在途回调（幂等）。
     * @note 外部线程调用会等待全部在途 `OnReplyFrame`/`OnTimeout` 回调归零后返回；
     *       在自身回调线程内调用会扣除当前线程自身回调后等待其他线程的并发在途回调归零。
     */
    void Stop() noexcept;

    /**
     * @brief 获取当前端点状态。
     *
     * @return 当前 `EndpointState` 枚举值（`kReady`/`kDegraded`/`kStopped`）。
     */
    [[nodiscard]] EndpointState State() const noexcept;

    /**
     * @brief 查询客户端是否就绪。
     *
     * @return 状态为 `EndpointState::kReady` 返回 `true`，否则返回 `false`。
     */
    [[nodiscard]] bool IsReady() const noexcept { return State() == EndpointState::kReady; }

    /**
     * @brief 获取客户端 QoS 策略。
     *
     * @return 当前生效的 `QosPolicy` 只读引用。
     */
    [[nodiscard]] const QosPolicy& Qos() const noexcept;

    /// @brief 记录一次序列化错误计数。
    void RecordSerializeError() noexcept;

private:
    friend class CommRuntime;
    struct Impl;

    [[nodiscard]] static axon::core::Result<RpcClient> Create(
        std::weak_ptr<ITransport> transport, std::weak_ptr<axon::io::EventLoop> loop,
        std::shared_ptr<detail::RuntimeMetricsStore> metrics, std::uint64_t client_id,
        const QosPolicy& qos) noexcept;

    [[nodiscard]] bool IsInEventLoopThread() const noexcept;
    [[nodiscard]] axon::core::Result<LoanedBuffer> LoanRequestBuffer(
        std::string_view service, std::string_view method, std::size_t user_payload_size,
        std::size_t& out_payload_offset) noexcept;
    [[nodiscard]] axon::core::Result<void> AsyncCallLoaned(std::string_view service,
                                                           std::string_view method,
                                                           LoanedBuffer&& loaned,
                                                           std::size_t payload_offset,
                                                           axon::osal::Milliseconds timeout,
                                                           RpcResponseCallback callback) noexcept;
    static void RecordSerializeErrorFor(const std::weak_ptr<Impl>& impl) noexcept;

    explicit RpcClient(std::shared_ptr<Impl> impl) noexcept;

    std::shared_ptr<Impl> impl_{};
};

}  // namespace axon::comm
