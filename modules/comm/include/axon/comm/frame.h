/**
 * @file frame.h
 * @brief 定义统一 40 字节定宽通信帧头（FrameHeader）、只读帧视图（FrameView）与编解码校验辅助函数。
 */

#pragma once

#include <axon/comm/types.h>
#include <axon/core/result.h>
#include <axon/core/span.h>

#include <cstddef>
#include <cstdint>
#include <string_view>
#include <type_traits>

namespace axon::comm {

/// @brief 通信帧头魔数（ASCII "AXCM"）。
inline constexpr std::uint32_t kFrameMagic = 0x4158434DU;

/// @brief 当前通信帧协议版本号。
inline constexpr std::uint8_t kFrameVersion = 1U;

/// @brief 固定通信帧头序列化后的字节长度。
inline constexpr std::size_t kFrameHeaderSize = 40U;

/// @brief E2E 端到端保护头字节长度：`[4B LE data_id | 4B LE counter | 4B LE crc32]`。
inline constexpr std::size_t kE2EHeaderBytes = 12U;

/// @brief 单帧默认最大载荷上限（16 MiB，防畸形长度字段引发内存风险）。
inline constexpr std::uint32_t kMaxFramePayloadSize = 16U * 1024U * 1024U;

/// @brief `FrameHeader::flags` 位掩码常量。
inline constexpr std::uint16_t kFrameFlagNone = 0U;
inline constexpr std::uint16_t kFrameFlagE2EProtected = 1U << 0U;  ///< 载荷包含 E2E 端到端保护信息
inline constexpr std::uint16_t kFrameFlagFragmented = 1U << 1U;    ///< 分片帧标志
inline constexpr std::uint16_t kFrameFlagCompressed = 1U << 2U;    ///< 载荷已压缩标志

/**
 * @brief 统一通信帧类型枚举。
 */
enum class FrameType : std::uint8_t {
    kPublish = 1U,      ///< Pub/Sub 单向发布数据帧
    kRpcRequest = 2U,   ///< RPC 请求帧
    kRpcResponse = 3U,  ///< RPC 正常响应帧
    kRpcError = 4U,     ///< RPC 错误响应帧（载荷携带序列化 ErrorCode）
    kHeartbeat = 5U,    ///< 链路保活与探活帧
};

/**
 * @brief 固定 40 字节通信帧头（值语义）。
 *
 * @note 跨进程或跨主机传输时，必须通过 `EncodeFrameHeader` / `DecodeFrameHeader`
 *       按规范小端线格式显式读写，避免编译器内存对齐差异。
 */
struct FrameHeader {
    std::uint32_t magic{kFrameMagic};     ///< 协议魔数，用于防错读与畸形帧拦截
    std::uint8_t version{kFrameVersion};  ///< 协议版本号
    FrameType type{FrameType::kPublish};  ///< 帧类型
    std::uint16_t flags{0U};              ///< 保留标志位（线格式、分片、压缩等扩展位）
    std::uint64_t endpoint_hash{0U};      ///< Topic 或 "service/method" 的 FNV-1a 64 位哈希
    std::uint64_t correlation_id{0U};     ///< RPC 请求关联号（Pub/Sub 复用为单调消息序号）
    std::uint64_t timestamp_ns{0U};       ///< 发送端单调时钟时间戳（纳秒）
    std::uint32_t payload_size{0U};       ///< 紧随帧头之后的业务载荷字节数
    std::uint32_t header_crc32{0U};       ///< 帧头前 36 字节的 IEEE CRC32 校验和
};

static_assert(sizeof(FrameHeader) == kFrameHeaderSize,
              "FrameHeader layout must remain fixed-width (40 bytes)");

/**
 * @brief 接收端只读通信帧视图（零拷贝，不拥有底层载荷内存）。
 *
 * @note `payload` 的生命周期仅限于当前回调调用期；如需异步持有必须显式拷贝。
 */
struct FrameView {
    FrameHeader header{};                            ///< 解析后的帧头元数据
    axon::core::ConstByteSpan payload{};             ///< 只读业务载荷字节视图
    E2ECheckStatus e2e_status{E2ECheckStatus::kOk};  ///< E2E 保护校验结果（未启用时固定为 kOk）
};

static_assert(std::is_trivially_copyable_v<FrameView>,
              "FrameView must remain trivially copyable");

/**
 * @brief 计算主题或服务方法名的 FNV-1a 64 位确定性哈希值。
 *
 * @param name 主题名称或服务/方法逻辑路径。
 * @return 64 位无符号哈希值。
 */
[[nodiscard]] std::uint64_t ComputeEndpointHash(std::string_view name) noexcept;

/**
 * @brief 计算 `FrameHeader` 前 36 字节（规范小端序列化布局）的 IEEE CRC32 校验值。
 *
 * @param header 待校验帧头。
 * @return 32 位无符号 CRC32 校验值。
 */
[[nodiscard]] std::uint32_t ComputeHeaderCrc32(const FrameHeader& header) noexcept;

/**
 * @brief 将 `FrameHeader` 编码写入目标 40 字节缓冲区（自动计算并填入 `header_crc32`）。
 *
 * @param header 待编码帧头。
 * @param dst 目标可写缓冲区，大小不得小于 `kFrameHeaderSize`。
 * @return 成功返回 `Result<void>::Ok()`；缓冲区不足返回 `kBufferTooSmall`，
 *         `payload_size` 超限或字段非法返回 `kInvalidArgument`。
 */
[[nodiscard]] axon::core::Result<void> EncodeFrameHeader(const FrameHeader& header,
                                                         axon::core::ByteSpan dst) noexcept;

/**
 * @brief 从只读字节缓冲区解码并严格校验 `FrameHeader`（魔数、版本、帧类型、载荷上限与 CRC32）。
 *
 * @param src 源只读字节视图，大小不得小于 `kFrameHeaderSize`。
 * @param out 输出解码成功的 `FrameHeader`。
 * @return 成功返回 `Result<void>::Ok()`；缓冲截断返回 `kBufferTooSmall`，
 *         魔数/版本/类型/CRC 校验失败返回 `kSerializationFailed`。
 */
[[nodiscard]] axon::core::Result<void> DecodeFrameHeader(axon::core::ConstByteSpan src,
                                                         FrameHeader& out) noexcept;

/// @brief 订阅端 E2E Alive Counter 状态（由 `CommRuntime::CreateSubscriber` 按订阅实例维护）。
struct E2ECheckState {
    std::uint32_t last_counter{0U};
    bool initialized{false};
};

/**
 * @brief 将 12 字节 E2E 保护头写入 `dst_12b`（CRC32 覆盖 `[data_id | counter | user_payload]`）。
 *
 * @param data_id 端到端数据标识（小端写入前 4 字节）。
 * @param counter 单调递增 Alive Counter（小端写入第 4..7 字节）。
 * @param user_payload 紧随 E2E 头之后的纯业务载荷只读视图（参与 CRC32 计算）。
 * @param dst_12b 目标可写缓冲区，长度须不少于 `kE2EHeaderBytes`（12 字节）。
 */
void EncodeE2EHeader(std::uint32_t data_id, std::uint32_t counter,
                     axon::core::ConstByteSpan user_payload,
                     axon::core::ByteSpan dst_12b) noexcept;

/**
 * @brief 校验带 E2E 保护头的线格式载荷，输出 `E2ECheckStatus` 并剥离 12 字节头得到纯业务载荷。
 *
 * @param cfg 端点 E2E 校验配置（含期望 `data_id` 与最大允许跳变间隔 `max_delta_counter`）。
 * @param frame_flags 帧头 `FrameHeader::flags` 标志位（用于校验 `kFrameFlagE2EProtected`）。
 * @param wire_payload 入站完整线格式载荷（含 12 字节 E2E 保护头与后续业务载荷）。
 * @param state 订阅端维护的 Alive Counter 状态（校验通过时原地推进）。
 * @param out_user_payload 输出剥离 12 字节 E2E 头后的纯业务载荷只读视图。
 * @return 对应的 `E2ECheckStatus` 校验结果（如 `kOk`/`kInitial`/`kRepeated`/`kWrongSequence`/
 *         `kError`）。
 */
[[nodiscard]] E2ECheckStatus VerifyE2EPayload(
    const E2EConfig& cfg, std::uint16_t frame_flags, axon::core::ConstByteSpan wire_payload,
    E2ECheckState& state, axon::core::ConstByteSpan& out_user_payload) noexcept;

}  // namespace axon::comm
