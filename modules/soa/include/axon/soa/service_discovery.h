/**
 * @file service_discovery.h
 * @brief 定义 `axon::soa` 去中心化服务发现引擎 `ServiceDiscovery`
 * 及其句柄、过滤条件与发布请求类型。
 *
 * @details **核心职责与架构定位**：
 *          - 基于 `axon::comm` 两个控制面主题（`axon/soa/sd/announce` 与 `axon/soa/sd/query`）
 *            完成去中心化服务注册、周期心跳续租、主动探测、崩溃 TTL 摘除与重启识别；
 *          - **无中心 Broker 单点故障**：每个 SWC 进程持有一个 `ServiceDiscovery` 实例，
 *            任一进程 `kill -9` 崩溃后，其余进程在 `offer_ttl_ms + ttl_check_interval_ms`
 * 内自动自愈；
 *          - **热路径零堆分配**：周期心跳采用预编码 256B 固定缓冲原地回写 4B `offer_seq`，
 *            收包解析使用零拷贝 `SdPacketView` 并在预分配定长远端表中查找续租，心跳收发全程 0
 * 次堆分配；
 *          - **回调闭嘴原则（CallbackGate）**：`StopFindService()` 与 `Stop()` 均同步排空在途回调，
 *            且支持在 `FindServiceCallback` 内部自重入调用 `StopFindService()` 而不死锁。
 */

#pragma once

#include <axon/comm/runtime.h>
#include <axon/core/non_copyable.h>
#include <axon/core/result.h>
#include <axon/osal/clock.h>
#include <axon/osal/sync.h>
#include <axon/soa/types.h>

#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <vector>

namespace axon::soa {

/**
 * @brief 服务可用性变更回调签名（严禁在持有内部锁时调用）。
 *
 * @param availability 本次状态变更事件（`kAvailable` / `kUnavailable` / `kRestarted`）。
 * @param info 触发本次事件的远端服务快照（包含实际 `minor`、`provider_epoch`、`wire_format` 等）。
 * @note 回调对象在 `StartFindService()` 注册时以移动语义（`std::move`）一次性托管至内部
 * `ListenerEntry`， 后续状态触发派发阶段**只引用不拷贝**；但若调用方传入捕获体积超过 16B SBO 阈值的
 * lambda （如捕获 `std::string` 或容器），在构造实参注册瞬间可能触发一次堆分配——若需捕获大对象，
 *       请预先构造共享上下文并仅捕获轻量指针/句柄。
 */
using FindServiceCallback =
    std::function<void(ServiceAvailability availability, const DiscoveredService& info)>;

/**
 * @brief 客户端服务发现监听句柄（由 `ServiceDiscovery::StartFindService()` 分配）。
 *
 * @note `value == 0` 表示无效句柄；调用 `StopFindService()` 后句柄失效。
 */
struct FindHandle {
    std::uint64_t value{0U};  ///< 监听唯一递增句柄值（`0` 表示无效）
    /// @brief 判断句柄是否有效。
    [[nodiscard]] constexpr bool IsValid() const noexcept { return value != 0U; }
    /// @brief 相等比较。
    [[nodiscard]] constexpr bool operator==(const FindHandle& other) const noexcept {
        return value == other.value;
    }
    /// @brief 不等比较。
    [[nodiscard]] constexpr bool operator!=(const FindHandle& other) const noexcept {
        return value != other.value;
    }
};

/**
 * @brief 服务端本地服务上线（Offer）句柄（由 `ServiceDiscovery::OfferService()` 分配）。
 *
 * @details 通常由 `ServiceSkeleton` 内部持有，用于后续 `StopOfferService()` 与
 * `ResetOfferInterval()`。
 */
struct OfferHandle {
    std::uint64_t value{0U};  ///< 本地 Offer 唯一递增句柄值（`0` 表示无效）
    /// @brief 判断句柄是否有效。
    [[nodiscard]] constexpr bool IsValid() const noexcept { return value != 0U; }
    /// @brief 相等比较。
    [[nodiscard]] constexpr bool operator==(const OfferHandle& other) const noexcept {
        return value == other.value;
    }
    /// @brief 不等比较。
    [[nodiscard]] constexpr bool operator!=(const OfferHandle& other) const noexcept {
        return value != other.value;
    }
};

/**
 * @brief 消费端服务发现过滤条件（用于 `StartFindService()` 与 `QueryAvailableServices()`）。
 *
 * @details **典型用法**：
 *          - 精确连接某个服务实例（`ServiceProxy` 默认构造）：指定 `service_name`、具体
 * `instance_id`、 `min_major = id.version.major`、`min_minor = id.version.minor`，并开启
 * `enforce_wire_format = true`；
 *          - 扫描同类多实例（如诊断工具发现全部 4 个角雷达）：将 `instance_id` 设为
 * `kAnyInstanceId`， `min_major` 设为 `0` 或指定主版本。
 */
struct ServiceFilter {
    std::string service_name{};  ///< 目标服务逻辑名（必须精确匹配，且须合法非空）
    std::uint16_t instance_id{
        kAnyInstanceId};  ///< 目标实例号（`kAnyInstanceId` 表示通配全部实例，禁止为 `0`）
    std::uint16_t min_major{
        0U};  ///< 主版本过滤：`0` 表示任意主版本；非 `0` 要求远端 `major` 精确相等
    std::uint16_t min_minor{0U};  ///< 最低次版本要求：远端服务须满足 `minor >= min_minor`
    bool enforce_wire_format{
        false};  ///< 是否强校验远端业务线格式（`ServiceProxy` 开启，防止双端编解码错配）
    axon::serde::WireFormat expected_wire_format{
        axon::serde::WireFormat::kCompactBinary};  ///< 当 `enforce_wire_format == true`
                                                   ///< 时要求的远端业务线格式
};

/**
 * @brief 服务端向 `ServiceDiscovery::OfferService()` 提交的服务发布描述单。
 *
 * @details 描述本地待上线服务的身份四元组、业务通道传输名与业务线格式；
 *          其中 `transport_name` 必须与 `DiscoveryConfig::sd_transport_name` 属于同一通信域（空串与
 * `"default"` 等价）。
 */
struct OfferRequest {
    ServiceInstanceId id{};  ///< 具体服务身份四元组（`instance_id` 须在 `1..0xFFFE`，`major >= 1`）
    std::string transport_name{};  ///< 业务通道所属传输名（空串或 `"default"` 表示默认传输，须与 SD
                                   ///< 域一致）
    axon::serde::WireFormat wire_format{
        axon::serde::WireFormat::kCompactBinary};  ///< 本服务 RPC/Event/Field 使用的业务线格式
};

/**
 * @brief 去中心化服务发现引擎（单进程托管本地 Offer 广播、远端服务表维护、TTL 巡检与可用性通知）。
 *
 * @details **线程安全与并发契约**：
 *          - 所有公开接口均为线程安全且 `noexcept`；
 *          - 底层 SD 收包回调与定时心跳/TTL 巡检均复用 `CommRuntime::EventLoop()` 单线程执行，
 *            外部 `FindServiceCallback`、`Publish()`、`CancelTimer()` 与在途排空均严格在锁外执行；
 *          - 对象析构前自动调用 `Stop()`，按确定性顺序取消定时器、发布 `kStopOffer` 优雅下线、
 *            停止底层订阅并排空全部在途回调。
 */
class ServiceDiscovery : private axon::core::NonMovable {
public:
    /// @brief 构造未启动的服务发现引擎实例。
    ServiceDiscovery() noexcept;

    /// @brief 析构函数，自动调用 `Stop()` 完成确定性停机与在途回调排空。
    ~ServiceDiscovery() noexcept;

    /**
     * @brief 绑定运行中的 `CommRuntime` 并启动服务发现控制面（创建 SD 收发端点与 TTL 巡检定时器）。
     *
     * @param runtime 已处于运行态的通信运行时（调用方须保证其在 `ServiceDiscovery::Stop()`
     * 之前存活）。
     * @param config 服务发现心跳、TTL 与远端发现表容量治理配置。
     * @return 成功返回 `Result<void>::Ok()`；配置非法返回 `kInvalidArgument`，
     *         已运行返回 `kAlreadyExists`，`runtime` 未运行返回 `kUnavailable`。
     */
    [[nodiscard]] axon::core::Result<void> Start(axon::comm::CommRuntime& runtime,
                                                 const DiscoveryConfig& config = {}) noexcept;

    /**
     * @brief 停止服务发现引擎（幂等）：取消全部定时器、广播本地
     * `kStopOffer`、停止订阅并排空在途回调。
     */
    void Stop() noexcept;

    /**
     * @brief 查询服务发现引擎是否处于运行状态。
     *
     * @return 处于运行态返回 `true`，未启动或已停机返回 `false`。
     */
    [[nodiscard]] bool IsRunning() const noexcept;

    /**
     * @brief 在本地登记并对外广播一个服务实例，同时启动周期续租心跳定时器。
     *
     * @param request 待发布服务的身份、传输域与线格式描述。
     * @return 成功返回 `OfferHandle`；参数非法或传输域不匹配返回 `kInvalidArgument`，
     *         同一 `(service, instance, major)` 重复发布返回 `kAlreadyExists`，
     *         达到 `DiscoveryConfig::max_local_offers` 上限或引擎未启动返回 `kUnavailable`。
     */
    [[nodiscard]] axon::core::Result<OfferHandle> OfferService(
        const OfferRequest& request) noexcept;

    /**
     * @brief 停止指定本地服务的周期广播并立即发布一次 `kStopOffer` 通知对端摘除。
     *
     * @param handle 由 `OfferService()` 返回的本地 Offer 句柄。
     * @return 成功返回 `Result<void>::Ok()`；句柄无效返回 `kInvalidArgument`，
     *         未找到/已下线返回 `kNotFound`，引擎未启动返回 `kUnavailable`。
     */
    [[nodiscard]] axon::core::Result<void> StopOfferService(OfferHandle handle) noexcept;

    /**
     * @brief 运行期动态调整指定本地 Offer 的周期广播间隔，并自动重新夹紧生效 `ttl_ms >= 3 *
     * interval`。
     *
     * @param handle 由 `OfferService()` 返回的本地 Offer 句柄。
     * @param interval 新的心跳周期（有效范围 `[50ms, UINT32_MAX / 3 ms]`，防高频风暴与 `3 * interval` 溢出）。
     * @return 成功返回 `Result<void>::Ok()`；周期低于下限或句柄无效返回 `kInvalidArgument`，
     *         句柄不存在返回 `kNotFound`，未启动返回 `kUnavailable`。
     */
    [[nodiscard]] axon::core::Result<void> ResetOfferInterval(
        OfferHandle handle, axon::osal::Milliseconds interval) noexcept;

    /**
     * @brief 注册服务可用性监听并主动发送一次 `kFind` 探测报文；若本地发现表已有匹配在线服务，
     *        将异步投递到 `EventLoop` 触发初始 `kAvailable` 通知（绝不在本调用栈内持锁同步回调）。
     *
     * @param filter 服务匹配条件（名称、实例号、主次版本及可选线格式校验）。
     * @param callback 可用性变更回调（不能为空；内部一次性 `std::move` 托管，派发阶段不拷贝）。
     * @return 成功返回 `FindHandle`；过滤条件或回调非法返回 `kInvalidArgument`，
     *         达到 `DiscoveryConfig::max_listeners` 上限或引擎未启动返回 `kUnavailable`。
     */
    [[nodiscard]] axon::core::Result<FindHandle> StartFindService(
        const ServiceFilter& filter, FindServiceCallback callback) noexcept;

    /**
     * @brief 注销指定监听句柄并同步排空该句柄的全部在途回调（返回后遵守闭嘴原则，幂等）。
     *
     * @param handle 由 `StartFindService()` 返回的监听句柄。
     * @return 成功（含句柄已被移除的幂等调用）返回 `Result<void>::Ok()`；
     *         句柄为 `0` 返回 `kInvalidArgument`。
     * @note 允许在 `FindServiceCallback` 内部自重入调用本函数注销自身，不会触发自死锁。
     */
    [[nodiscard]] axon::core::Result<void> StopFindService(FindHandle handle) noexcept;

    /**
     * @brief 同步查询当前本地发现表中所有满足过滤条件且未过期的在线服务快照（值拷贝，非热路径）。
     *
     * @param filter 服务匹配过滤条件。
     * @return 成功返回匹配服务列表（`availability` 恒为 `kAvailable`）；
     *         过滤条件非法返回 `kInvalidArgument`，未启动返回 `kUnavailable`。
     */
    [[nodiscard]] axon::core::Result<std::vector<DiscoveredService>> QueryAvailableServices(
        const ServiceFilter& filter) const noexcept;

    /**
     * @brief 获取运行期无锁诊断统计快照（用于故障排查、监控上报与集成测试断言）。
     *
     * @return `DiscoveryDiagnostics` 值拷贝；未启动或已停机时返回全零快照。
     */
    [[nodiscard]] DiscoveryDiagnostics SnapshotDiagnostics() const noexcept;

private:
    struct Impl;

    mutable axon::osal::Mutex
        impl_mutex_{};  ///< 锁级 1：独立短锁，仅保护 `impl_` 与 `stopping_impl_` 状态切换

    axon::osal::ConditionVariable
        stop_done_cv_{};  ///< 关联 `impl_mutex_`：`Wait()` 阻塞期间释放
                          ///< `impl_mutex_`，唤醒后重新持有，绝不嵌套其它锁

    std::shared_ptr<Impl> impl_{};  ///< 运行期状态容器（正常运行时非空）

    std::shared_ptr<Impl>
        stopping_impl_{};  ///< 停机排空期临时引用（供并发 `StopFindService` 同步排空）
};

}  // namespace axon::soa
