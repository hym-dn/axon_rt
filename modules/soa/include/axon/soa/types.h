/**
 * @file types.h
 * @brief `axon::soa` 模块公共类型字典：集中定义服务身份、状态枚举、启动配置、版本化属性快照与 E2E 状态机。
 *
 * @details 本文件被 `ServiceDiscovery`、`ServiceSkeleton`、`ServiceProxy`、`ServiceFramework`、
 *          `Application` 共同引用，按职责分为 5 组：
 *          1. **服务身份证**：`ServiceVersion`、`ServiceInstanceId`、`kAnyInstanceId`、`MakeSoaError`；
 *          2. **运行期状态灯**：`ServiceAvailability`、`SubscriptionState`、`ServiceOpStatus`；
 *          3. **启动配置单**：`AppIdentity`、`DiscoveryConfig`、`SoaConfig`、`SkeletonOptions`；
 *          4. **跨进程快照与运维体检单**：`FieldValue<T>`、`DiscoveredService`、`DiscoveryDiagnostics`；
 *          5. **功能安全 E2E 体检仪**：`E2ESmState`、`E2ESmConfig`、`Sample<T>`、`E2EStateMachine`。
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
#include <tuple>
#include <type_traits>

namespace axon::soa {

// =================================================================================================
// 第 1 组：服务“身份证”——告诉总线“我是谁、多实例如何区分、新旧版本能否互通”
// =================================================================================================

/**
 * @brief 任意服务实例通配符（`0xFFFF`）。
 *
 * @details **使用场景**：仅用于消费端 `ServiceFilter::instance_id` 模糊扫描所有在线实例
 *          （例如诊断工具扫描车上全部 4 个车轮的 `RadarSvc` 实例）。
 * @warning 发布端 `OfferService()` 严禁传入本通配符，否则返回 `kInvalidArgument`。
 */
inline constexpr std::uint16_t kAnyInstanceId = 0xFFFFU;

/**
 * @brief 构造归属于 `ErrorDomain::kSoa` 服务框架层的错误码。
 *
 * @details **使用场景**：供 SOA 内部及扩展拦截器统一封装错误，方便日志快速区分该错误来自
 *          SOA 框架层（`kSoa`）还是底层通信/系统层（`kComm` / `kOsal`）。
 * @param code 通用状态码（如 `kUnauthorized`、`kUnavailable`、`kInvalidArgument`）。
 * @return 归属于 `ErrorDomain::kSoa` 的 `ErrorCode`。
 */
[[nodiscard]] constexpr axon::core::ErrorCode MakeSoaError(axon::core::StatusCode code) noexcept {
    return axon::core::MakeError(axon::core::ErrorDomain::kSoa, code);
}

/**
 * @brief SOA 服务接口版本号 `(major, minor)`，用于跨进程发现阶段自动判定接口兼容性。
 *
 * @details **典型场景**：
 *          - 刹车服务端升级到 `v1.2`（在结构体尾部追加了新字段），智驾客户端仍停留在 `v1.0`：
 *            因 `major` 同为 `1` 且 `1.2 >= 1.0`，`IsCompatibleWith()` 返回 `true`，双端可平滑互通；
 *          - 若服务端破坏性升级到 `v2.0`（删除/重排字段），`major` 不等，客户端自动拒连，防止反序列化错乱。
 */
struct ServiceVersion {
    std::uint16_t major{1U};  ///< 主版本号：发生破坏性变更时递增，双端必须严格一致（Offer 须 >= 1）
    std::uint16_t minor{0U};  ///< 次版本号：尾部追加字段等向后兼容演进时递增，服务端须 >= 客户端期望值

    /**
     * @brief 判断当前服务端版本是否兼容客户端要求的最低版本。
     *
     * @param required 客户端期望的接口版本。
     * @return 当 `major == required.major && minor >= required.minor` 时返回 `true`。
     */
    [[nodiscard]] constexpr bool IsCompatibleWith(const ServiceVersion& required) const noexcept {
        return major == required.major && minor >= required.minor;
    }

    /// @brief 相等比较运算符（主次版本均相等）。
    [[nodiscard]] constexpr bool operator==(const ServiceVersion& other) const noexcept {
        return major == other.major && minor == other.minor;
    }

    /// @brief 不等比较运算符。
    [[nodiscard]] constexpr bool operator!=(const ServiceVersion& other) const noexcept {
        return !(*this == other);
    }

    /// @brief 严格全序小于比较运算符（先比 `major`，再比 `minor`）。
    [[nodiscard]] constexpr bool operator<(const ServiceVersion& other) const noexcept {
        return (major != other.major) ? (major < other.major) : (minor < other.minor);
    }
};

static_assert(std::is_trivially_copyable_v<ServiceVersion>,
              "ServiceVersion 必须保持平凡可拷贝，供热路径协议视图与上下文直接内嵌");

/**
 * @brief SOA 服务的唯一“门牌号”四元组 `(service_name, instance_id, major, minor)`。
 *
 * @details **使用场景**：
 *          - 服务端调用 `ServiceFramework::CreateSkeleton(id)` 声明自己对外提供哪个服务实例；
 *          - 客户端调用 `ServiceFramework::CreateProxy(id)` 声明自己要连接哪个服务实例；
 *          - 例如车上 4 个角雷达服务都叫 `"RadarSvc"`，通过 `instance_id = 1/2/3/4` 区分安装位置。
 */
struct ServiceInstanceId {
    std::string service_name{};     ///< 逻辑服务名（长度 1..64B，仅允许 `[A-Za-z0-9_.-]`，禁止 `__` 开头）
    std::uint16_t instance_id{1U};  ///< 实例编号（具体服务 `1..0xFFFE`；`0xFFFF` 仅用于发现通配）
    ServiceVersion version{};       ///< 接口主次版本号

    /// @brief 完整四元组相等比较（先比定宽整型再比字符串以减少热路径开销）。
    [[nodiscard]] bool operator==(const ServiceInstanceId& other) const noexcept {
        return instance_id == other.instance_id && version == other.version &&
               service_name == other.service_name;
    }

    /// @brief 完整四元组不等比较。
    [[nodiscard]] bool operator!=(const ServiceInstanceId& other) const noexcept {
        return !(*this == other);
    }

    /// @brief 完整四元组严格全序小于比较（可直接作为 `std::map` / `std::set` 键，杜绝漏比 `minor` 碰撞）。
    [[nodiscard]] bool operator<(const ServiceInstanceId& other) const noexcept {
        return std::tie(service_name, instance_id, version.major, version.minor) <
               std::tie(other.service_name, other.instance_id, other.version.major,
                        other.version.minor);
    }
};

// =================================================================================================
// 第 2 组：运行期“状态灯”——告诉业务代码“对端活没活、订阅通没通、上线操作成没成”
// =================================================================================================

/**
 * @brief 目标服务的在线可用性状态与变更事件。
 *
 * @details **消费方**：`ServiceDiscovery::FindServiceCallback` 与 `ServiceProxy::Availability()`。
 *          - 业务层据 `kUnavailable` 暂停远程调用或切降级策略；
 *          - 收到 `kRestarted` 表示服务端进程刚发生重启（`provider_epoch` 变大），客户端应据此
 *            触发重新鉴权，并对关注的 `FieldProxy` 重新执行 `Get()` 同步最新权威值。
 */
enum class ServiceAvailability : std::uint8_t {
    kUnavailable = 0U,  ///< 服务未发现、已显式下线或 TTL 超时失联（快照查询与回调均可能出现）
    kAvailable = 1U,    ///< 服务在线且版本/线格式兼容，可正常调用（快照查询与回调均可能出现）
    kRestarted = 2U,    ///< 仅回调边沿事件：服务以更高 epoch 重启上线（快照查询仍返回 `kAvailable`）
};

/**
 * @brief Event 或 Field Notifier 的订阅进度状态。
 *
 * @details **消费方**：`EventSubscription::State()` 与 `SubscriptionStateCallback`。
 *          - `kSubscribed` 在订阅已注册且目标服务在线时立即触发，**不等待首帧业务数据到达**，
 *            避免低频/稀疏事件（如碰撞告警）长期卡在 `kSubscribing`。
 */
enum class SubscriptionState : std::uint8_t {
    kNotSubscribed = 0U,  ///< 尚未订阅或已调用 `Stop()`（仅主动查询 `State()` 可见，Stop 后遵守闭嘴原则不再回调）
    kSubscribing = 1U,    ///< 订阅已注册受理，但目标服务当前离线/未发现（服务下线时也会回落到此态）
    kSubscribed = 2U,     ///< 目标服务在线且底层订阅链路就绪，处于活跃接收态
};

/**
 * @brief 服务端执行 `OfferService()` / `StopOfferService()` 的细粒度操作结果。
 *
 * @details **使用场景**：帮助 SWC 业务状态机明确区分“正常成功”、“幂等重复调用（无需重试）”
 *          与“底层通信资源故障（需上报健康管理/诊断）”。
 */
enum class ServiceOpStatus : std::uint8_t {
    kOk = 0U,              ///< 上线或下线操作成功完成
    kAlreadyOffered = 1U,  ///< 逻辑态提示：服务已处于在线 Offer 状态，本次重复调用被幂等忽略
    kNotOffered = 2U,      ///< 逻辑态提示：服务当前未 Offer，本次 `StopOffer` 无效
    kResourceFailed = 3U,  ///< 不可恢复资源错误：底层通道、发布器或定时器资源创建失败，需上报故障
};

// =================================================================================================
// 第 3 组：启动“配置单”——SWC 进程启动与创建 Skeleton/Proxy 时填写的治理参数
// =================================================================================================

/**
 * @brief 当前 SWC 应用进程的逻辑身份标识（同进程内由 `ServiceFramework` 统一持有）。
 *
 * @note 认证凭据与令牌由 Phase 4 `axon::iam` 插件自行托管，此处不保留未消费的空壳令牌字段。
 */
struct AppIdentity {
    std::uint32_t app_id{0U};          ///< 应用数字编号（用于日志关联与系统部署标识）
    std::string app_name{"axon_app"};  ///< 应用逻辑名称（如 `"adas_planner"`，可由 `AXON_APP_NAME` 覆写）
};

/**
 * @brief 去中心化服务发现（`ServiceDiscovery`）的心跳、租约与容量防线配置。
 *
 * @details **心跳与 TTL 协作关系**：
 *          - 服务端每 `offer_interval_ms`（默认 500ms）广播一次 `kOffer` 续租包；
 *          - 消费端收到后将服务存活截止期推后 `offer_ttl_ms`（默认 2000ms，强制夹紧 `>= 3 * interval`），
 *            允许连续丢失 2 次心跳而不闪断；
 *          - 消费端每 `ttl_check_interval_ms`（默认 200ms）巡检一次，服务端 `kill -9` 崩溃后最坏
 *            在 `offer_ttl_ms + ttl_check_interval_ms`（默认 2200ms）内自动摘除。
 */
struct DiscoveryConfig {
    std::string sd_transport_name{};             ///< SD 控制面绑定的命名传输（空串走 `CommRuntime` 默认后端）
    std::uint32_t offer_interval_ms{500U};       ///< 服务端周期广播 `kOffer` 的间隔（毫秒，下限 50ms）
    std::uint32_t offer_ttl_ms{2000U};           ///< 租约有效期 TTL（毫秒，运行时强制夹紧 `>= 3 * offer_interval_ms`）
    std::uint32_t ttl_check_interval_ms{200U};   ///< 消费端 TTL 过期巡检定时器周期（毫秒，下限 10ms）
    std::uint32_t max_remote_instances{256U};    ///< 远端发现表最大条目上限（有界内存，防恶意洪泛 DoS，须 >= 1）
    std::uint32_t max_local_offers{64U};         ///< 本进程同时发布的本地 Offer 上限（`Start()` 一次性预留，须 >= 1）
    std::uint32_t max_listeners{128U};           ///< 本进程同时注册的发现监听器上限（`Start()` 一次性预留，须 >= 1）
};

/**
 * @brief `ServiceFramework::Start()` 与 `Application` 启动总配置单。
 *
 * @details 聚合应用身份、底层 `axon::comm` 传输与线程资源、服务发现策略、RPC 默认超时与默认线格式，
 *          全部字段均有真实消费路径（零空壳配置）。
 */
struct SoaConfig {
    AppIdentity identity{};                         ///< 应用身份标识
    axon::comm::CommConfig comm{};                  ///< 底层通信运行时配置（含多 SHM/InProc 通道与线程池配置）
    DiscoveryConfig discovery{};                    ///< 服务发现心跳、TTL 与表容量治理配置
    std::uint32_t default_rpc_timeout_ms{1000U};    ///< Proxy 同步/异步 RPC 未显式传超时时的默认超时（毫秒，须 > 0）
    axon::serde::CodecConfig default_codec{
        axon::serde::CodecConfig::CompactBinary()};  ///< 默认业务载荷线格式（同机 IPC 默认 CompactBinary，可切 `SomeIp()`）
};

/**
 * @brief 创建 `ServiceSkeleton` 时的独立配置选项，显式解耦通信 QoS 与业务 Handler 调度线程。
 *
 * @details **为什么需要单独这个结构体**：
 *          底层 `axon::comm::QosPolicy::dispatch_mode` 默认是 `kEventLoop`；若 SOA 业务 RPC Handler
 *          直接跑在 `EventLoop` 上，任一耗时方法都会卡死同进程的 SD 心跳与 TTL 巡检定时器。
 *          因此此处强制将 `handler_dispatch_mode` 默认设为 `kThreadPool`，实现控制面与业务面线程隔离。
 */
struct SkeletonOptions {
    axon::comm::QosPolicy rpc_qos{};  ///< 底层 RPC 端点 QoS（`codec`/`transport_name` 等；`dispatch_mode` 由下方字段覆盖）
    axon::comm::DispatchMode handler_dispatch_mode{
        axon::comm::DispatchMode::kThreadPool};  ///< 业务 Method / Field Handler 执行线程（选 `kEventLoop` 时须微秒级非阻塞）
};

// =================================================================================================
// 第 4 组：跨进程“数据包”与“运维体检单”——属性防乱序信封、远端名片、黑匣子诊断计数
// =================================================================================================

/**
 * @brief 带单调递增版本号的 Field 权威值信封（Field Getter / Setter / Notifier 统一线格式载荷）。
 *
 * @tparam T 字段业务值类型（须支持 `axon::serde` 序列化）。
 * @details **解决什么并发问题**：
 *          假设车门/档位状态从 P 切到 D（`version=1 -> 2`），服务端锁外并发广播 Notifier 时，
 *          旧帧 `version=1` 可能晚于新帧 `version=2`（或晚于 `Get()` 响应）到达客户端；
 *          客户端比对 `version <= 已见最大版本` 即可确定性丢弃陈旧通知，绝不发生“旧值覆盖新值”。
 */
template <typename T>
struct FieldValue {
    T value{};                  ///< 当前字段业务值
    std::uint64_t version{0U};  ///< Skeleton 实例内单调递增版本号（从 1 开始，服务重启后由新实例从 1 重置）

    AXON_SERDE_FIELDS(value, version)
};

/**
 * @brief 客户端通过 `ServiceDiscovery` 发现到的远端在线服务“名片”快照。
 *
 * @details **消费方**：`FindServiceCallback`、`ServiceDiscovery::QueryAvailableServices()`、
 *          `ServiceProxy::Availability()` 内部路由核对与系统运维监控。
 */
struct DiscoveredService {
    ServiceInstanceId id{};          ///< 远端服务的身份四元组（含实际提供的 `minor` 版本）
    std::string transport_name{};    ///< 远端服务业务通道所属传输名（空串表示默认传输）
    std::uint64_t provider_pid{0U};  ///< 发布方进程 PID（用于日志溯源及同 epoch 冲突识别）
    std::uint64_t provider_epoch{0U};  ///< 发布方跨重启单调代次（变化即代表对端重启）
    std::uint32_t heartbeat_hint_ms{0U};  ///< 发布方声明的心跳周期（毫秒，供监控面板与链路健康分析）
    axon::serde::WireFormat wire_format{
        axon::serde::WireFormat::kCompactBinary};  ///< 发布方业务线格式（用于双端编解码一致性强校验）
    ServiceAvailability availability{
        ServiceAvailability::kUnavailable};  ///< 当前常驻可用态（快照中仅出现 `kAvailable` 或 `kUnavailable`）
};

/**
 * @brief `ServiceDiscovery` 运行期黑匣子诊断统计快照（用于故障定位、安全审计与集成测试断言）。
 *
 * @details **排障价值**：当客户端连不上服务端时，查看本快照即可一步定位根因：
 *          - `malformed_packets > 0`：收到损坏/非法 SD 帧；
 *          - `codec_mismatch_drops > 0`：服务端与客户端线格式配置不一致（如一端 SomeIp 一端 CompactBinary）；
 *          - `transport_mismatch_drops > 0`：业务通道与 SD 通道不在同一通信域；
 *          - `conflict_offers > 0`：同域内存在两个不同进程发布同一 `(service, instance, major)` 发生脑裂；
 *          - `table_overflow_drops > 0`：远端服务数触发 `max_remote_instances` 上限保护。
 */
struct DiscoveryDiagnostics {
    std::uint64_t malformed_packets{0U};         ///< 魔数、协议版本、字段或长度非法的 SD 丢弃帧数
    std::uint64_t stale_packets_ignored{0U};     ///< 低 epoch、低 `offer_seq` 或不匹配 PID 的乱序/旧帧忽略数
    std::uint64_t conflict_offers{0U};           ///< 活跃服务被更高 epoch 异 PID 接管的双提供者冲突次数
    std::uint64_t table_overflow_drops{0U};      ///< 发现表已满导致的新服务 Offer 丢弃次数
    std::uint64_t transport_mismatch_drops{0U};  ///< `transport_name` 与本端 SD 域不匹配的 Offer 丢弃数
    std::uint64_t codec_mismatch_drops{0U};      ///< `wire_codec` 与消费端期望不一致的 Offer 丢弃数
    std::uint64_t find_probes_sent{0U};          ///< 本端累计发出的 `kFind` 主动探测报文数
    std::uint64_t offers_published{0U};          ///< 本端累计发布的 `kOffer` 与 `kStopOffer` 报文总数
};

// =================================================================================================
// 第 5 组：功能安全“E2E 体检仪”——按滑动窗口评估事件信号链路是否可信（QM 级自研保护）
// =================================================================================================

/**
 * @brief E2E 端到端链路健康状态机四态枚举（参考 AUTOSAR E2E SM 范式，QM 级车规风格自研保护）。
 *
 * @warning 本保护机制基于 `axon::comm` 的 CRC32-IEEE + 32b DataID + 8b Counter 实现，
 *          **并非**经认证的 AUTOSAR E2E Profile 1/2/4/7 合规库；涉及 ASIL 信号时需按 Profile 4/7 扩展。
 */
enum class E2ESmState : std::uint8_t {
    kNoData = 0U,   ///< 初始态：刚启动尚未收到任何有效帧，此时不可作为控制输入
    kInit = 1U,     ///< 观察态：已收到首批有效帧，正在积累连续正常帧数直至达到可信门槛
    kValid = 2U,    ///< 可信态：连续正常帧达标且滑动窗口内异常帧未超限，业务可安全采信数据
    kInvalid = 3U,  ///< 不可信态：滑动窗口内 CRC 损坏/丢帧/重复帧超限，业务应立即执行降级策略
};

/**
 * @brief `E2EStateMachine` 滑动窗口长度与状态切换门槛配置。
 *
 * @details **默认参数解读**：最近 4 帧（`window_size=4`）内允许最多 1 帧偶发异常
 *          （`max_error_state_valid=1`）；超限切 `kInvalid` 后，需连续收到 2 帧正常帧
 *          （`min_ok_state_invalid=2`）才重新恢复为 `kValid`。
 */
struct E2ESmConfig {
    std::uint8_t min_ok_state_init{1U};      ///< `kInit -> kValid` 所需连续正常帧数（有效范围 `1..16`）
    std::uint8_t max_error_state_valid{1U};  ///< 滑动窗口内允许的最大异常帧数（有效范围 `0..window_size`）
    std::uint8_t min_ok_state_invalid{2U};   ///< `kInvalid -> kValid` 恢复所需连续正常帧数（有效范围 `1..16`）
    std::uint8_t window_size{4U};            ///< 滑动统计窗口长度（有效范围 `1..16`，定长数组零堆分配）
};

/**
 * @brief 携带“体检报告”的强类型数据样本（供 `SubscribeEventSample` / `FieldProxy::SubscribeSample` 交付）。
 *
 * @tparam T 业务载荷类型（须可默认构造）。
 * @details **使用方式**：业务回调先检查 `sample.value_valid && sample.sm_state == E2ESmState::kValid`，
 *          再读取 `sample.value`；当收到 CRC 损坏/跳序帧时，框架跳过反序列化（`value_valid = false`），
 *          但仍回调交付 `Sample<T>` 以便业务实时感知 `sm_state` 降级。
 */
template <typename T>
struct Sample {
    T value{};                       ///< 反序列化后的业务值（仅当 `value_valid == true` 时有效）
    std::uint64_t timestamp_ns{0U};  ///< 发送端单调时间戳（纳秒，可用于计算端到端传输时延与超时判定）
    std::uint64_t sequence{0U};      ///< 发送端帧序号（取自 `FrameHeader::correlation_id`）
    axon::comm::E2ECheckStatus check_status{
        axon::comm::E2ECheckStatus::kError};   ///< 本帧单帧 E2E 校验结论（默认构造置 `kError` 防误判）
    E2ESmState sm_state{E2ESmState::kNoData};  ///< 推演本帧后的当前主题 E2E 状态机状态（默认 `kNoData`）
    bool value_valid{false};                   ///< 载荷是否通过 E2E 校验并成功反序列化（`false` 时禁用 `value`）
};

/**
 * @brief 零堆分配定长滑动窗口 E2E 状态机引擎。
 *
 * @details 内部使用 16 字节固定环形布尔数组与 O(1) 增量错误计数，对象体积仅约 24 字节、热路径零堆分配。
 *          按主题（每个事件/字段订阅）维护一个独立实例，由保序收包回调驱动。
 * @note 非线程安全；由订阅端在 `axon::comm` 强制保序的 `EventLoop` 回调线程中单线程推进。
 */
class E2EStateMachine {
public:
    /// @brief 滑动统计窗口允许的最大长度（固定数组容量上限）。
    static constexpr std::uint8_t kMaxWindowSize = 16U;

    /**
     * @brief 使用指定门槛配置构造 E2E 状态机（初始状态为 `kNoData`）。
     *
     * @param cfg 状态机配置（若调用方绕过上层校验传入越界值，构造函数内部会自动安全夹紧）。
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
    std::uint8_t consecutive_ok_{0U};            ///< 当前连续正常帧计数（用于 `kInit`/`kInvalid` 达标晋升）
};

}  // namespace axon::soa
