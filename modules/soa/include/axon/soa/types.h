/**
 * @file types.h
 * @brief `axon::soa` 公共类型定义：服务身份、可用性状态、发现配置、零拷贝视图、诊断与 E2E 状态机。
 *
 * @details 本文件为 Phase 3（`ServiceDiscovery` + `E2EStateMachine` + `ServiceSkeleton` +
 *          `EventPublisher` + `ServiceProxy` + `Field` + `ServiceFramework` + `Application`）
 *          完整公开类型字典，按职责分为 7 组：
 *          1. **服务身份**：`kAnyInstanceId`、`MakeSoaError`、`ServiceVersion`、
 *             `ServiceInstanceId`；
 *          2. **可用性与发现配置**：`ServiceAvailability`、`DiscoveryConfig`；
 *          3. **零拷贝发现视图与诊断**：`DiscoveredServiceView`、`DiscoveredService`、
 *             `DiscoveryDiagnostics`；
 *          4. **功能安全 E2E 状态机**：`E2ESmState`、`E2ESmConfig`、`E2EStateMachine`；
 *          5. **服务骨架状态与选项**：`ServiceOpStatus`、`SkeletonOptions`；
 *          6. **服务代理、事件与字段类型**：`SubscriptionState`、`Sample<T>`、`ProxyOptions`、
 *             `FieldValue<T>`；
 *          7. **框架与应用总配置**：`AppIdentity`、`SoaConfig`。
 */

#pragma once

#include <axon/comm/types.h>
#include <axon/core/error_code.h>
#include <axon/serde/reflect.h>
#include <axon/serde/wire_format.h>

#include <array>
#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>
#include <tuple>
#include <type_traits>

namespace axon::soa {

// =================================================================================================
// 第 1 组：服务身份（名称、实例编号、接口版本与 SOA 错误域构造）
// =================================================================================================

/**
 * @brief 任意服务实例通配符（`0xFFFF`）。
 *
 * @details 仅用于消费端 `ServiceFilter::instance_id` 模糊扫描所有在线实例
 *          （例如诊断工具扫描车上全部 4 个车轮的 `RadarSvc` 实例）。
 * @warning 发布端 `OfferService()` 严禁传入本通配符，否则返回 `kInvalidArgument`。
 */
inline constexpr std::uint16_t kAnyInstanceId = 0xFFFFU;

/**
 * @brief 构造归属于 `ErrorDomain::kSoa` 服务框架层的错误码。
 *
 * @param code 通用状态码（如 `kUnauthorized`、`kUnavailable`、`kInvalidArgument`）。
 * @return 归属于 `ErrorDomain::kSoa` 的 `ErrorCode`。
 */
[[nodiscard]] constexpr axon::core::ErrorCode MakeSoaError(axon::core::StatusCode code) noexcept {
    return axon::core::MakeError(axon::core::ErrorDomain::kSoa, code);
}

/**
 * @brief SOA 服务接口版本号 `(major, minor)`，用于跨进程发现阶段自动判定接口兼容性。
 *
 * @details `major` 必须严格一致；`minor` 向后兼容演进（服务端须 `>=` 客户端期望值）。
 */
struct ServiceVersion {
    std::uint16_t major{1U};  ///< 主版本号：破坏性变更递增，双端严格一致（Offer 须 >= 1）
    std::uint16_t minor{0U};  ///< 次版本号：向后兼容演进递增，服务端须 >= 客户端期望值

    /**
     * @brief 判断当前服务端版本是否兼容客户端要求的最低版本。
     *
     * @param required 客户端期望的接口版本。
     * @return 当 `major == required.major && minor >= required.minor` 时返回 `true`，
     *         否则返回 `false`。
     */
    [[nodiscard]] constexpr bool IsCompatibleWith(const ServiceVersion& required) const noexcept {
        return major == required.major && minor >= required.minor;
    }

    /**
     * @brief 相等比较运算符（主次版本号均相等）。
     *
     * @param other 参与比较的另一版本号。
     * @return 主次版本号均相等返回 `true`，否则返回 `false`。
     */
    [[nodiscard]] constexpr bool operator==(const ServiceVersion& other) const noexcept {
        return major == other.major && minor == other.minor;
    }

    /**
     * @brief 不等比较运算符。
     *
     * @param other 参与比较的另一版本号。
     * @return 主次版本号任一不等返回 `true`，否则返回 `false`。
     */
    [[nodiscard]] constexpr bool operator!=(const ServiceVersion& other) const noexcept {
        return !(*this == other);
    }

    /**
     * @brief 严格全序小于比较运算符（先比 `major`，再比 `minor`）。
     *
     * @param other 参与比较的另一版本号。
     * @return 当前版本严格小于 `other` 返回 `true`，否则返回 `false`。
     */
    [[nodiscard]] constexpr bool operator<(const ServiceVersion& other) const noexcept {
        return (major != other.major) ? (major < other.major) : (minor < other.minor);
    }
};

static_assert(std::is_trivially_copyable_v<ServiceVersion>,
              "ServiceVersion 必须保持平凡可拷贝，供热路径协议视图与回调视图直接内嵌");

/**
 * @brief SOA 服务的唯一身份四元组 `(service_name, instance_id, major, minor)`。
 *
 * @details 适用于配置期身份描述、`OfferRequest` 与有序容器键值。
 */
struct ServiceInstanceId {
    std::string service_name{};     ///< 逻辑服务名（1..64B，仅允许 `[A-Za-z0-9_.-]`，禁 `__` 开头）
    std::uint16_t instance_id{1U};  ///< 实例编号（具体服务 `1..0xFFFE`；`0xFFFF` 仅用于发现通配）
    ServiceVersion version{};       ///< 接口主次版本号

    /**
     * @brief 完整四元组相等比较（先比定宽整型再比字符串）。
     *
     * @param other 参与比较的另一服务身份。
     * @return 四元组全部字段相等返回 `true`，否则返回 `false`。
     */
    [[nodiscard]] bool operator==(const ServiceInstanceId& other) const noexcept {
        return instance_id == other.instance_id && version == other.version &&
               service_name == other.service_name;
    }

    /**
     * @brief 完整四元组不等比较。
     *
     * @param other 参与比较的另一服务身份。
     * @return 四元组任一字段不等返回 `true`，否则返回 `false`。
     */
    [[nodiscard]] bool operator!=(const ServiceInstanceId& other) const noexcept {
        return !(*this == other);
    }

    /**
     * @brief 完整四元组严格全序小于比较（可直接作为 `std::map` / `std::set` 键）。
     *
     * @param other 参与比较的另一服务身份。
     * @return 按 `(service_name, instance_id, major, minor)` 字典序小于 `other` 返回 `true`。
     */
    [[nodiscard]] bool operator<(const ServiceInstanceId& other) const noexcept {
        return std::tie(service_name, instance_id, version.major, version.minor) <
               std::tie(other.service_name, other.instance_id, other.version.major,
                        other.version.minor);
    }
};

// =================================================================================================
// 第 2 组：运行期可用性状态与服务发现治理配置
// =================================================================================================

/**
 * @brief 目标服务的在线可用性状态与变更事件。
 *
 * @details 供 `FindServiceCallback` 与 `ServiceDiscovery::QueryAvailableServices()` 使用：
 *          - 收到 `kUnavailable` 表示服务离线或 TTL 超时失联；
 *          - 收到 `kRestarted` 表示服务端进程以更高 `provider_epoch` 重启上线。
 */
enum class ServiceAvailability : std::uint8_t {
    kUnavailable = 0U,  ///< 服务未发现、已显式下线或 TTL 超时失联（快照与回调均可能出现）
    kAvailable = 1U,    ///< 服务在线且版本/线格式兼容（快照与回调均可能出现）
    kRestarted = 2U,    ///< 仅回调边沿事件：服务以更高 epoch 重启（快照仍返回 `kAvailable`）
};

/**
 * @brief 去中心化服务发现（`ServiceDiscovery`）的心跳、租约与容量防线配置。
 *
 * @details 服务端每 `offer_interval_ms`（默认 500ms）广播续租包，消费端将存活截止期推后
 *          `offer_ttl_ms`（强制夹紧 `>= 3 * offer_interval_ms`），每 `ttl_check_interval_ms`
 *          （默认 200ms）巡检清理崩溃僵尸实例。
 */
struct DiscoveryConfig {
    std::string sd_transport_name{};            ///< SD 控制面绑定的命名传输（空串走默认后端）
    std::uint32_t offer_interval_ms{500U};      ///< 周期广播 `kOffer` 间隔（ms，下限 50ms）
    std::uint32_t offer_ttl_ms{2000U};          ///< 租约 TTL（ms，运行时夹紧 `>= 3 * interval`）
    std::uint32_t ttl_check_interval_ms{200U};  ///< 消费端 TTL 过期巡检周期（ms，下限 10ms）
    std::uint32_t max_remote_instances{256U};   ///< 远端发现表容量上限（有界内存，须 >= 1）
    std::uint32_t max_local_offers{64U};  ///< 本地 Offer 表容量上限（`Start()` 预留，须 >= 1）
    std::uint32_t max_listeners{128U};    ///< 发现监听表容量上限（`Start()` 预分配，须 >= 1）
};

// =================================================================================================
// 第 3 组：零拷贝发现回调视图、持有型查询快照与黑匣子诊断计数
// =================================================================================================

/**
 * @brief 服务可用性变更回调交付的远端服务只读零拷贝视图（热路径零堆分配）。
 *
 * @details `service_name` 与 `transport_name` 为非拥有 `std::string_view`，指向派发栈槽位，
 *          确保初始快照与状态跃迁回调分派全程 **0 次堆内存分配**（含 >32B 长名称）。
 * @warning `service_name` / `transport_name` 生命周期**仅限于本次同步回调执行期间**；
 *          回调返回后严禁继续解引用（如需异步留存请显式拷贝为业务自有存储）。
 */
struct DiscoveredServiceView {
    std::string_view service_name{};      ///< 远端服务逻辑名只读视图（1..64B）
    std::uint16_t instance_id{0U};        ///< 远端服务实例编号（`1..0xFFFE`）
    ServiceVersion version{};             ///< 远端服务实际接口版本（含 `minor`）
    std::string_view transport_name{};    ///< 远端业务通道传输名只读视图（空串表示默认传输）
    std::uint64_t provider_pid{0U};       ///< 发布方进程 PID
    std::uint64_t provider_epoch{0U};     ///< 发布方跨重启单调代次（变化即代表对端重启）
    std::uint32_t heartbeat_hint_ms{0U};  ///< 发布方声明的心跳周期（毫秒）
    axon::serde::WireFormat wire_format{
        axon::serde::WireFormat::kCompactBinary};  ///< 发布方业务线格式
    ServiceAvailability availability{
        ServiceAvailability::kUnavailable};  ///< 当前常驻可用态（`kAvailable` 或 `kUnavailable`）
};

static_assert(std::is_trivially_copyable_v<DiscoveredServiceView>,
              "DiscoveredServiceView 必须保持平凡可拷贝，确保回调分派路径全尺寸零堆分配");

/**
 * @brief 同步快照查询返回的远端在线服务持有型“名片”（仅用于非热路径查询）。
 */
struct DiscoveredService {
    ServiceInstanceId id{};               ///< 远端服务的身份四元组（含实际提供的 `minor` 版本）
    std::string transport_name{};         ///< 远端服务业务通道所属传输名（空串表示默认传输）
    std::uint64_t provider_pid{0U};       ///< 发布方进程 PID（用于日志溯源及同 epoch 冲突识别）
    std::uint64_t provider_epoch{0U};     ///< 发布方跨重启单调代次（变化即代表对端重启）
    std::uint32_t heartbeat_hint_ms{0U};  ///< 发布方声明的心跳周期（毫秒）
    axon::serde::WireFormat wire_format{
        axon::serde::WireFormat::kCompactBinary};  ///< 发布方业务线格式
    ServiceAvailability availability{
        ServiceAvailability::kUnavailable};  ///< 当前常驻可用态（查询中恒为 `kAvailable`）
};

/**
 * @brief `ServiceDiscovery` 运行期黑匣子诊断统计快照（用于故障定位、安全审计与测试断言）。
 */
struct DiscoveryDiagnostics {
    std::uint64_t malformed_packets{0U};         ///< 魔数、协议版本、字段或长度非法的 SD 丢弃帧数
    std::uint64_t stale_packets_ignored{0U};     ///< 低 epoch、低 `offer_seq` 或异 PID 旧帧忽略数
    std::uint64_t conflict_offers{0U};           ///< 活跃服务被更高 epoch 异 PID 接管的冲突次数
    std::uint64_t table_overflow_drops{0U};      ///< 发现表已满导致的新服务 Offer 丢弃次数
    std::uint64_t transport_mismatch_drops{0U};  ///< `transport_name` 与本端域不匹配的丢弃数
    std::uint64_t codec_mismatch_drops{0U};      ///< `wire_codec` 与消费端期望不一致的丢弃数
    std::uint64_t find_probes_sent{0U};          ///< 本端累计发出的 `kFind` 主动探测报文数
    std::uint64_t offers_published{0U};          ///< 本端累计发布的 `kOffer` 与 `kStopOffer` 总数
};

// =================================================================================================
// 第 4 组：功能安全 E2E 状态机（定长滑动窗口，QM 级自研保护）
// =================================================================================================

/**
 * @brief E2E 端到端链路健康状态机四态枚举（参考 AUTOSAR E2E SM 范式，QM 级车规风格自研保护）。
 *
 * @warning 本保护机制基于 `axon::comm` 的 CRC32-IEEE + 32b DataID + 8b Counter 实现，
 *          **并非**经认证的 AUTOSAR E2E Profile 1/2/4/7 合规库；涉及 ASIL 信号需按标准扩展。
 */
enum class E2ESmState : std::uint8_t {
    kNoData = 0U,   ///< 初始态：尚未收到任何有效帧，此时不可作为控制输入
    kInit = 1U,     ///< 观察态：已收到首批有效帧，正在积累连续正常帧数直至达到可信门槛
    kValid = 2U,    ///< 可信态：连续正常帧达标且滑动窗口内异常帧未超限，业务可采信数据
    kInvalid = 3U,  ///< 不可信态：滑动窗口内 CRC 损坏/丢帧/重复帧超限，业务应执行降级策略
};

/**
 * @brief `E2EStateMachine` 滑动窗口长度与状态切换门槛配置。
 */
struct E2ESmConfig {
    std::uint8_t min_ok_state_init{1U};      ///< `kInit -> kValid` 所需连续正常帧数（`1..16`）
    std::uint8_t max_error_state_valid{1U};  ///< 滑动窗口内允许的最大异常帧数（`0..window_size`）
    std::uint8_t min_ok_state_invalid{2U};   ///< `kInvalid -> kValid` 恢复连续正常帧（`1..16`）
    std::uint8_t window_size{4U};            ///< 滑动统计窗口长度（`1..16`，定长数组零堆分配）
};

/**
 * @brief 零堆分配定长滑动窗口 E2E 状态机引擎。
 *
 * @details 内部使用 16 字节固定环形布尔数组与 O(1) 增量错误计数，热路径零堆分配。
 * @note 非线程安全；由订阅端在 `axon::comm` 保序回调线程中单线程推进。
 */
class E2EStateMachine {
public:
    /// @brief 滑动统计窗口允许的最大长度（固定数组容量上限）。
    static constexpr std::uint8_t kMaxWindowSize = 16U;

    /**
     * @brief 使用指定门槛配置构造 E2E 状态机（初始状态为 `kNoData`）。
     *
     * @param cfg 状态机配置（若调用方传入越界值，构造函数内部会自动安全夹紧）。
     */
    explicit E2EStateMachine(const E2ESmConfig& cfg = {}) noexcept;

    /**
     * @brief 输入单帧 `axon::comm` E2E 校验状态，按四态转移表推进状态机并返回最新健康态。
     *
     * @param status 单帧校验状态（`kOk`/`kInitial` 计为正常，其余计为异常）。
     * @return 推进后的当前 `E2ESmState`。
     */
    [[nodiscard]] E2ESmState OnCheck(axon::comm::E2ECheckStatus status) noexcept;

    /**
     * @brief 只读查询当前状态机所处状态（旁路查询，不修改窗口）。
     *
     * @return 当前 `E2ESmState` 健康状态。
     */
    [[nodiscard]] E2ESmState State() const noexcept { return state_; }

    /// @brief 将状态机重置回初始态 `kNoData` 并清空全部滑动窗口计数。
    void Reset() noexcept;

private:
    /// @brief 将本帧正常/异常结果滑入定长环形窗口，并以 O(1) 复杂度同步更新 `error_count_`。
    void PushWindow(bool ok) noexcept;

    /// @brief 清空环形窗口与错误计数（用于 `Reset()` 与 `kInvalid -> kValid` 恢复瞬间）。
    void ClearWindow() noexcept;

    E2ESmConfig cfg_{};                          ///< 夹紧后的生效配置
    E2ESmState state_{E2ESmState::kNoData};      ///< 当前状态机状态
    std::array<bool, kMaxWindowSize> window_{};  ///< 定长环形滑动窗口（`true`=正常，`false`=异常）
    std::uint8_t write_idx_{0U};                 ///< 下一次写入的环形槽位下标
    std::uint8_t filled_{0U};                    ///< 当前窗口已填充帧数（`0..cfg_.window_size`）
    std::uint8_t error_count_{0U};               ///< 当前窗口内的异常帧总数（O(1) 增量维护）
    std::uint8_t consecutive_ok_{0U};            ///< 连续正常帧计数（用于 `kInit`/`kInvalid` 晋升）
};

// =================================================================================================
// 第 5 组：服务骨架上线操作状态与创建选项（Batch 3A）
// =================================================================================================

/**
 * @brief 服务发布/下线操作（`OfferService` / `StopOfferService`）的细粒度业务状态枚举。
 *
 * @details 用于区分可忽略的幂等状态错误（无需重试）与不可恢复的底层资源故障（应上报监控）。
 */
enum class ServiceOpStatus : std::uint8_t {
    kOk = 0U,              ///< 操作成功完成
    kAlreadyOffered = 1U,  ///< 逻辑状态提示：服务已处于上线态，重复 `OfferService`（无需重试）
    kNotOffered = 2U,      ///< 逻辑状态提示：服务未上线时调用 `StopOfferService`（无需重试）
    kResourceFailed = 3U,  ///< 底层服务发现槽位满或通道不可用导致操作失败（应上报故障）
};

/**
 * @brief `ServiceSkeleton` 服务骨架创建选项。
 *
 * @details 显式分离 RPC 端点 QoS 配置与业务 Handler 执行线程模式，默认派发至
 *          `CommRuntime::ThreadPool` 以防止慢 Handler 阻塞同进程服务发现心跳与 TTL 定时器。
 */
struct SkeletonOptions {
    axon::comm::QosPolicy rpc_qos{};  ///< RPC 端点 QoS（`codec`/`transport_name` 决定服务域契约）
    axon::comm::DispatchMode handler_dispatch_mode{
        axon::comm::DispatchMode::kThreadPool};  ///< Handler 派发线程（覆盖
                                                 ///< `rpc_qos.dispatch_mode`）
};

// =================================================================================================
// 第 6 组：服务代理选项、事件订阅状态与 E2E 样本包装（Batch 3B）
// =================================================================================================

/**
 * @brief 事件订阅端点的运行期状态枚举。
 *
 * @details 状态迁移语义：
 *          - `kSubscribing`：订阅已受理但目标服务当前离线或未发现（回调事件与查询均可见）；
 *          - `kSubscribed`：订阅已生效且目标服务在线（回调事件与查询均可见，不等待首帧）；
 *          - `kNotSubscribed`：未订阅或已 `Stop()`（仅通过 `EventSubscription::State()` 查询可见，
 *            不作为 `SubscriptionStateCallback` 事件触发）。
 */
enum class SubscriptionState : std::uint8_t {
    kNotSubscribed = 0U,  ///< 未订阅或已停止（仅通过 `State()` 查询可见，不触发状态回调）
    kSubscribing = 1U,    ///< 订阅已受理，但目标服务当前不可用/未发现
    kSubscribed = 2U,     ///< 订阅已生效且目标服务在线
};

/**
 * @brief 带元数据与 E2E 端到端健康状态的事件/字段接收样本。
 *
 * @tparam T 业务 DTO 值类型（须可默认构造，异常帧发生时 `value` 保持默认构造值）。
 * @details 当 `value_valid == false` 时，表示该帧 E2E 校验异常或反序列化失败，调用方严禁将
 *          `value` 作为有效控制输入，应结合 `check_status` 与 `sm_state` 执行功能降级。
 */
template <typename T>
struct Sample {
    T value{};                       ///< 反序列化后的业务值（无效帧保持默认构造值）
    std::uint64_t timestamp_ns{0U};  ///< 发送端单调时钟时间戳（纳秒）
    std::uint64_t sequence{0U};      ///< 帧序号（`FrameHeader::correlation_id`）
    axon::comm::E2ECheckStatus check_status{
        axon::comm::E2ECheckStatus::kError};   ///< 单帧 E2E 校验状态
    E2ESmState sm_state{E2ESmState::kNoData};  ///< 当前主题 E2E 状态机推进后的健康态
    bool value_valid{false};                   ///< 载荷是否通过 E2E 校验并成功反序列化
};

/**
 * @brief `ServiceProxy` 服务代理创建选项。
 *
 * @details 显式指定业务通信域（`rpc_qos.transport_name`）、业务线格式（`rpc_qos.codec`）与
 *          同步/异步 RPC 缺省超时；服务发现阶段将按 `rpc_qos.codec.format` 强校验对端线格式。
 */
struct ProxyOptions {
    axon::comm::QosPolicy rpc_qos{};  ///< RPC 端点 QoS（传输域/线格式/最大并发挂起槽）
    std::uint32_t default_rpc_timeout_ms{
        1000U};  ///< `Call`/`AsyncCall` 传入 0ms 时的默认超时（ms）
};

/**
 * @brief 带单调版本号与发布代次的字段值快照（Field Getter / Setter / Notifier 共用载荷）。
 *
 * @tparam T 字段业务值类型（须支持 `axon::serde` 序列化/反序列化且可默认构造）。
 * @details `version` 在同一 `ServiceSkeleton` 实例生命周期内从 `1` 开始单调递增；
 *          `provider_epoch` 随帧携带当前 `OfferService()` 分配的跨重启单调代次（`0` 表示本地
 *          尚未上线或兼容未显式填代次的帧），使消费端按 `(provider_epoch, version)` 严格字典序
 *          判代，彻底消除重启后 Notifier 抢先于服务发现事件到达导致的误丢帧。
 */
template <typename T>
struct FieldValue {
    T value{};                         ///< 字段当前权威业务值
    std::uint64_t version{0U};         ///< Skeleton 实例内单调递增版本号（从 1 开始，重启重置）
    std::uint64_t provider_epoch{0U};  ///< 发布方当前 Offer 代次（跨重启严格递增，随帧自描述）

    /// @brief 声明编译期反射字段，支持 `axon::serde` 双线格式编解码。
    AXON_SERDE_FIELDS(value, version, provider_epoch)
};

// =================================================================================================
// 第 7 组：应用身份与 SOA 框架总配置（Batch 4A）
// =================================================================================================

/**
 * @brief 应用身份标识（同进程内由 `ServiceFramework` 统一持有）。
 *
 * @note 鉴权凭据与令牌由 `IServiceAccessController` / `axon::iam` 自行托管，不在此处保存。
 */
struct AppIdentity {
    std::uint32_t app_id{0U};         ///< 应用数字 ID
    std::string app_name{"axon_app"};  ///< 应用逻辑名（可由 `AXON_APP_NAME` 覆写）
};

/**
 * @brief `ServiceFramework` 与 `Application` 的 SOA 框架总配置（无空壳字段）。
 *
 * @details 环境变量优先级：`显式 SoaConfig 字段 > 环境变量覆盖（AXON_*） > 代码默认值`。
 */
struct SoaConfig {
    AppIdentity identity{};  ///< 应用身份标识（`app_name` 非空）
    axon::comm::CommConfig comm{};  ///< 底层通信运行时配置（IO 线程与传输后端）
    DiscoveryConfig discovery{};  ///< 服务发现心跳、TTL 与容量治理配置
    std::uint32_t default_rpc_timeout_ms{1000U};  ///< Proxy 默认 RPC 超时（ms，须 >= 1）
    axon::serde::CodecConfig default_codec{
        axon::serde::CodecConfig::CompactBinary()};  ///< 未显式指定 QoS 时的缺省业务线格式
};

}  // namespace axon::soa
