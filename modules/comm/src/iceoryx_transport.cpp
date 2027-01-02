/**
 * @file iceoryx_transport.cpp
 * @brief Eclipse iceoryx 车规级跨进程零拷贝传输后端 `IceoryxTransport` 实现。
 */

#include <axon/comm/transport.h>

#include <axon/io/event_loop.h>
#include <axon/io/thread_pool.h>
#include <axon/osal/clock.h>
#include <axon/osal/process.h>
#include <axon/osal/sync.h>
#include <axon/osal/thread.h>

#include <array>
#include <atomic>
#include <cassert>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <limits>
#include <memory>
#include <new>
#include <string>
#include <type_traits>
#include <unordered_map>
#include <utility>
#include <vector>

#if defined(AXON_WITH_ICEORYX)
#if defined(__unix__) || defined(__QNXNTO__)
#include <sys/stat.h>
#endif
#include "iceoryx_hoofs/cxx/string.hpp"
#include "iceoryx_hoofs/error_handling/error_handling.hpp"
#include "iceoryx_hoofs/internal/units/duration.hpp"
#include "iceoryx_hoofs/platform/platform_settings.hpp"
#include "iceoryx_posh/capro/service_description.hpp"
#include "iceoryx_posh/iceoryx_posh_types.hpp"
#include "iceoryx_posh/internal/runtime/ipc_interface_user.hpp"
#include "iceoryx_posh/mepoo/chunk_header.hpp"
#include "iceoryx_posh/popo/publisher_options.hpp"
#include "iceoryx_posh/popo/subscriber_options.hpp"
#include "iceoryx_posh/popo/untyped_publisher.hpp"
#include "iceoryx_posh/popo/untyped_subscriber.hpp"
#include "iceoryx_posh/popo/user_trigger.hpp"
#include "iceoryx_posh/popo/wait_set.hpp"
#include "iceoryx_posh/runtime/posh_runtime.hpp"
#endif

namespace axon::comm {

namespace {

/**
 * @brief 校验 Iceoryx 标识字符串是否仅包含合法可打印 ASCII 字符且不越界。
 *
 * @param text 待校验的标识字符串视图。
 * @param forbid_slash 是否禁止包含 `'/'`（Iceoryx `app_name` 严禁以 `'/'` 开头或含路径分隔符）。
 * @return 合法返回 `true`，包含非法字符或长度超过 100 字节返回 `false`。
 */
[[nodiscard]] bool IsValidIceoryxId(std::string_view text, bool forbid_slash) noexcept {
    constexpr std::size_t kMaxIdLen = 100U;
    if (text.empty() || text.size() > kMaxIdLen) {
        return false;
    }
    for (const char ch : text) {
        const auto uc = static_cast<unsigned char>(ch);
        if (uc <= 0x20U || uc >= 0x7FU) {
            return false;
        }
        if (forbid_slash && ch == '/') {
            return false;
        }
    }
    return true;
}

/**
 * @brief 校验 `IceoryxTransportConfig` 各项字段与 Per-Topic 覆盖项是否在合法范围内。
 *
 * @param cfg 待校验的 Iceoryx 传输配置对象。
 * @return 配置合法返回 `true`，存在空标识、非法字符、重复主题或越界值返回 `false`。
 */
[[nodiscard]] bool ValidateIceoryxConfig(const IceoryxTransportConfig& cfg) noexcept {
    if (!IsValidIceoryxId(cfg.service_name, false)) {
        return false;
    }
    if (!IsValidIceoryxId(cfg.instance_name, false)) {
        return false;
    }
    if (!cfg.app_name.empty() && !IsValidIceoryxId(cfg.app_name, true)) {
        return false;
    }
    constexpr std::uint32_t kMaxPoolSlotsLimit = 65536U;
    constexpr std::uint32_t kMaxSubsPerTopicLimit = 1024U;
    constexpr std::uint32_t kMaxBatchPerChannelLimit = 4096U;
    constexpr std::uint32_t kMaxOverflowTimeoutMs = 1000U;
    constexpr std::uint32_t kMinHealthCheckIntervalMs = 100U;

    if (cfg.subscriber_queue_capacity == 0U || cfg.max_cached_publishers == 0U ||
        cfg.rx_lease_pool_capacity == 0U || cfg.rx_lease_pool_capacity > kMaxPoolSlotsLimit ||
        cfg.rx_dispatch_pool_capacity == 0U ||
        cfg.rx_dispatch_pool_capacity > kMaxPoolSlotsLimit ||
        cfg.max_subscribers_per_topic == 0U ||
        cfg.max_subscribers_per_topic > kMaxSubsPerTopicLimit ||
        cfg.max_batch_per_channel == 0U ||
        cfg.max_batch_per_channel > kMaxBatchPerChannelLimit) {
        return false;
    }
    if (cfg.history_request > cfg.subscriber_queue_capacity) {
        return false;
    }
    if (cfg.pool_overflow_policy == PoolOverflowPolicy::kBlockWithTimeout &&
        (cfg.pool_overflow_timeout_ms == 0U ||
         cfg.pool_overflow_timeout_ms > kMaxOverflowTimeoutMs)) {
        return false;
    }
    if (cfg.roudi_health_check_interval_ms != 0U &&
        cfg.roudi_health_check_interval_ms < kMinHealthCheckIntervalMs) {
        return false;
    }
#if defined(AXON_WITH_ICEORYX)
    if (cfg.subscriber_queue_capacity > iox::MAX_SUBSCRIBER_QUEUE_CAPACITY) {
        return false;
    }
    if (cfg.history_capacity > iox::MAX_PUBLISHER_HISTORY) {
        return false;
    }
    if (cfg.max_cached_publishers > iox::MAX_PUBLISHERS) {
        return false;
    }
#endif
    std::size_t prewarm_count = 0U;
    for (std::size_t i = 0U; i < cfg.topic_overrides.size(); ++i) {
        const auto& ov = cfg.topic_overrides[i];
        if (ov.topic.empty()) {
            return false;
        }
        for (std::size_t j = 0U; j < i; ++j) {
            if (cfg.topic_overrides[j].topic == ov.topic) {
                return false;
            }
        }
        if (ov.override_subscriber_queue_capacity && ov.subscriber_queue_capacity == 0U) {
            return false;
        }
        const std::uint32_t eff_q = ov.override_subscriber_queue_capacity
                                        ? ov.subscriber_queue_capacity
                                        : cfg.subscriber_queue_capacity;
        const std::uint32_t eff_hist_req =
            ov.override_history_request ? ov.history_request : cfg.history_request;
        if (eff_hist_req > eff_q) {
            return false;
        }
#if defined(AXON_WITH_ICEORYX)
        const std::uint32_t eff_hist_cap =
            ov.override_history_capacity ? ov.history_capacity : cfg.history_capacity;
        if (eff_q > iox::MAX_SUBSCRIBER_QUEUE_CAPACITY) {
            return false;
        }
        if (eff_hist_cap > iox::MAX_PUBLISHER_HISTORY) {
            return false;
        }
#endif
        if (ov.prewarm_publisher) {
            ++prewarm_count;
        }
    }
    if (prewarm_count > cfg.max_cached_publishers) {
        return false;
    }
    return true;
}

#if defined(AXON_WITH_ICEORYX)

constexpr std::uint64_t kWakeTriggerEventId = 0U;
constexpr std::uint32_t kInvalidPoolIdx = 0xFFFFFFFFU;
constexpr std::size_t kMaxIceoryxSubChannels =
    (static_cast<std::size_t>(iox::MAX_SUBSCRIBERS) <
     (static_cast<std::size_t>(iox::MAX_NUMBER_OF_ATTACHMENTS_PER_WAITSET) - 1U))
        ? static_cast<std::size_t>(iox::MAX_SUBSCRIBERS)
        : (static_cast<std::size_t>(iox::MAX_NUMBER_OF_ATTACHMENTS_PER_WAITSET) - 1U);

/**
 * @brief 将 AxonRT 订阅端队列满策略枚举映射为 Iceoryx 原生策略。
 *
 * @param policy AxonRT 队列满策略枚举。
 * @return 对应的 `iox::popo::QueueFullPolicy`。
 */
[[nodiscard]] constexpr iox::popo::QueueFullPolicy ToIoxQueueFullPolicy(
    IceoryxQueueFullPolicy policy) noexcept {
    return (policy == IceoryxQueueFullPolicy::kBlockProducer)
               ? iox::popo::QueueFullPolicy::BLOCK_PRODUCER
               : iox::popo::QueueFullPolicy::DISCARD_OLDEST_DATA;
}

/**
 * @brief 将 AxonRT 发布端慢消费者策略枚举映射为 Iceoryx 原生策略。
 *
 * @param policy AxonRT 慢消费者策略枚举。
 * @return 对应的 `iox::popo::ConsumerTooSlowPolicy`。
 */
[[nodiscard]] constexpr iox::popo::ConsumerTooSlowPolicy ToIoxConsumerTooSlowPolicy(
    IceoryxConsumerTooSlowPolicy policy) noexcept {
    return (policy == IceoryxConsumerTooSlowPolicy::kWaitForConsumer)
               ? iox::popo::ConsumerTooSlowPolicy::WAIT_FOR_CONSUMER
               : iox::popo::ConsumerTooSlowPolicy::DISCARD_OLDEST_DATA;
}

/**
 * @brief 无锁原子更新历史峰值水位（High Watermark）。
 *
 * @param hwm 目标高水位原子变量引用。
 * @param current 当前采样占用值。
 */
void UpdateHighWatermark(std::atomic<std::uint32_t>& hwm, std::uint32_t current) noexcept {
    std::uint32_t prev = hwm.load(std::memory_order_relaxed);
    while (current > prev && !hwm.compare_exchange_weak(prev, current, std::memory_order_relaxed,
                                                        std::memory_order_relaxed)) {}
}

/**
 * @brief 计算第二独立 64 位主题哈希，用于超长主题名截断时的防碰撞后缀编码。
 *
 * @param topic 原始逻辑主题名称视图。
 * @return 混洗后的 64 位辅助哈希值。
 */
[[nodiscard]] constexpr std::uint64_t ComputeAuxTopicHash(std::string_view topic) noexcept {
    std::uint64_t h = 5381ULL;
    for (const char ch : topic) {
        h = ((h << 5U) + h) ^ static_cast<std::uint8_t>(ch);
    }
    h ^= (h >> 33U);
    h *= 0xFF51AFD7ED558CCDULL;
    h ^= (h >> 33U);
    return h;
}

/**
 * @brief 将逻辑主题字符串确定性映射为合法的 Iceoryx `IdString_t`（上限 100 字节）。
 *
 * @param topic 逻辑主题名称视图（非空）。
 * @return 长度不超过 `IdString_t::capacity()` 的事件名标识。
 */
[[nodiscard]] iox::capro::IdString_t MakeIceoryxEventId(std::string_view topic) noexcept {
    constexpr std::size_t kCap = iox::capro::IdString_t::capacity();
    if (topic.size() <= kCap) {
        return iox::capro::IdString_t(iox::cxx::TruncateToCapacity, topic.data(),
                                      static_cast<std::uint64_t>(topic.size()));
    }
    // 超长主题：前 64B 前缀 + '#' + 双 64 位十六进制指纹（共 97B <= 100B），零堆分配
    std::array<char, kCap + 1U> buf{};
    const std::uint64_t h1 = ComputeEndpointHash(topic);
    const std::uint64_t h2 = ComputeAuxTopicHash(topic);
    const int n = std::snprintf(buf.data(), buf.size(), "%.64s#%016llx%016llx", topic.data(),
                                static_cast<unsigned long long>(h1),
                                static_cast<unsigned long long>(h2));
    const std::size_t len = (n > 0 && static_cast<std::size_t>(n) <= kCap)
                                ? static_cast<std::size_t>(n)
                                : kCap;
    return iox::capro::IdString_t(iox::cxx::TruncateToCapacity, buf.data(),
                                  static_cast<std::uint64_t>(len));
}

/**
 * @brief 构造 Iceoryx 服务三元组描述符 `{service_name, instance_name, event}`。
 *
 * @param service_name 通信域服务名。
 * @param instance_name 通信域实例名。
 * @param topic 逻辑主题名称。
 * @return 对应的 `iox::capro::ServiceDescription`。
 */
[[nodiscard]] iox::capro::ServiceDescription MakeServiceDescription(
    std::string_view service_name, std::string_view instance_name,
    std::string_view topic) noexcept {
    const iox::capro::IdString_t svc(iox::cxx::TruncateToCapacity, service_name.data(),
                                     static_cast<std::uint64_t>(service_name.size()));
    const iox::capro::IdString_t inst(iox::cxx::TruncateToCapacity, instance_name.data(),
                                      static_cast<std::uint64_t>(instance_name.size()));
    const iox::capro::IdString_t evt = MakeIceoryxEventId(topic);
    return iox::capro::ServiceDescription(svc, inst, evt);
}

/**
 * @brief 在调用 `PoshRuntime::initRuntime()` 前静默探测本地 `iox-roudi` 控制通道是否存活。
 *
 * @return `iox-roudi` 控制通道存在且未过时返回 `true`，不可达返回 `false`。
 * @note 基于 `IoxIpcChannelType::isOutdated()` 静默检查，不向 RouDi 发送未知进程心跳包
 *       （零 RouDi WARN 日志），避免无 RouDi 时阻塞 60s 并触发 FATAL 终止进程。
 */
[[nodiscard]] bool IsRouDiReachable() noexcept {
    try {
        const std::string_view roudi_sv(iox::roudi::IPC_CHANNEL_ROUDI_NAME);
        const iox::IpcChannelName_t roudi_name(iox::cxx::TruncateToCapacity, roudi_sv.data(),
                                               static_cast<std::uint64_t>(roudi_sv.size()));
        auto ch_res = iox::platform::IoxIpcChannelType::create(
            roudi_name, iox::posix::IpcChannelSide::CLIENT, iox::ROUDI_MESSAGE_SIZE,
            iox::ROUDI_MAX_MESSAGES);
        if (ch_res.has_error()) {
            return false;
        }
        bool is_outdated = true;
        ch_res.value().isOutdated().and_then(
            [&is_outdated](bool outdated_flag) noexcept { is_outdated = outdated_flag; });
        return !is_outdated;
    } catch (...) {
        return false;
    }
}

/// @brief 进程级标志：一旦检测到 RouDi 失活或代际变更即置位，阻断同进程后续假重启。
std::atomic<bool> g_posh_runtime_lost{false};

/// @brief RouDi 控制通道文件代际指纹（用于识别关闭巡检期间 RouDi 重启后的新实例代际）。
struct RouDiGeneration {
    bool valid{false};
    std::uint64_t dev{0U};
    std::uint64_t ino{0U};
    std::int64_t mtime_sec{0};
};

/// @brief 首次成功初始化 `PoshRuntime` 时记录的 RouDi 控制通道代际指纹。
RouDiGeneration g_initial_roudi_gen{};

/**
 * @brief 零堆采样本地 RouDi UDS 控制通道的 `(st_dev, st_ino, st_mtime)` 代际指纹。
 *
 * @return 成功获取文件元数据返回 `valid == true` 的代际快照，否则返回空快照。
 */
[[nodiscard]] RouDiGeneration ProbeRouDiGeneration() noexcept {
    RouDiGeneration gen{};
#if defined(__unix__) || defined(__QNXNTO__)
    std::array<char, 256U> sock_path{};
    const int n = std::snprintf(sock_path.data(), sock_path.size(), "%s%s",
                                iox::platform::IOX_UDS_SOCKET_PATH_PREFIX,
                                iox::roudi::IPC_CHANNEL_ROUDI_NAME);
    if (n > 0 && static_cast<std::size_t>(n) < sock_path.size()) {
        struct stat st {};
        if (stat(sock_path.data(), &st) == 0) {
            gen.valid = true;
            gen.dev = static_cast<std::uint64_t>(st.st_dev);
            gen.ino = static_cast<std::uint64_t>(st.st_ino);
            gen.mtime_sec = static_cast<std::int64_t>(st.st_mtime);
        }
    }
#endif
    return gen;
}

/**
 * @brief 检查当前 RouDi 控制通道是否已发生代际变更（即 RouDi 曾重启并重建通道）。
 *
 * @return 若初始代际有效且当前已变更返回 `true`，否则返回 `false`。
 */
[[nodiscard]] bool HasRouDiGenerationChanged() noexcept {
    if (!g_initial_roudi_gen.valid) {
        return false;
    }
    const RouDiGeneration cur = ProbeRouDiGeneration();
    if (!cur.valid) {
        return false;
    }
    return cur.dev != g_initial_roudi_gen.dev || cur.ino != g_initial_roudi_gen.ino ||
           cur.mtime_sec != g_initial_roudi_gen.mtime_sec;
}

/// @brief 标记当前进程的 Iceoryx `PoshRuntime` 已与原 RouDi 失联（须重启业务进程恢复）。
void MarkPoshRuntimeLost() noexcept {
    g_posh_runtime_lost.store(true, std::memory_order_release);
}

/**
 * @brief 进程级幂等初始化 `iox::runtime::PoshRuntime` 单例（含无 RouDi 快速失败与代际失联闭锁）。
 *
 * @param requested_app_name 配置期望的应用名（为空时自动按 PID 生成唯一名）。
 * @return 成功返回 `StatusCode::kOk`；RouDi 不可达、代际变更或已失联返回 `StatusCode::kUnavailable`；
 *         同进程多实例传入冲突显式 `app_name` 返回 `StatusCode::kInvalidArgument`；
 *         运行时初始化触发错误返回 `StatusCode::kInternalError`。
 */
[[nodiscard]] axon::core::StatusCode EnsurePoshRuntimeInitialized(
    std::string_view requested_app_name) noexcept {
    static axon::osal::Mutex g_init_mutex{};
    static bool g_initialized = false;
    static std::string g_initialized_app_name{};

    if (g_posh_runtime_lost.load(std::memory_order_acquire)) {
        return axon::core::StatusCode::kUnavailable;
    }

    axon::osal::LockGuard<axon::osal::Mutex> guard(g_init_mutex);
    if (g_posh_runtime_lost.load(std::memory_order_acquire)) {
        return axon::core::StatusCode::kUnavailable;
    }
    if (g_initialized) {
        if (!IsRouDiReachable() || HasRouDiGenerationChanged()) {
            g_posh_runtime_lost.store(true, std::memory_order_release);
            return axon::core::StatusCode::kUnavailable;
        }
        if (!requested_app_name.empty() && requested_app_name != g_initialized_app_name) {
            return axon::core::StatusCode::kInvalidArgument;
        }
        return axon::core::StatusCode::kOk;
    }

    if (!IsRouDiReachable()) {
        return axon::core::StatusCode::kUnavailable;
    }

    try {
        std::array<char, 101U> name_buf{};
        std::string_view final_name = requested_app_name;
        if (final_name.empty()) {
            const int n = std::snprintf(name_buf.data(), name_buf.size(), "axon_iox_%llu",
                                        static_cast<unsigned long long>(axon::osal::CurrentPid()));
            if (n > 0) {
                final_name = std::string_view(name_buf.data(), static_cast<std::size_t>(n));
            } else {
                final_name = "axon_iox_node";
            }
        }

        std::atomic<bool> iox_error_triggered{false};
        auto err_guard = iox::ErrorHandler::setTemporaryErrorHandler(
            [&iox_error_triggered](const iox::Error, const std::function<void()>,
                                   const iox::ErrorLevel) noexcept {
                iox_error_triggered.store(true, std::memory_order_release);
            });

        const iox::RuntimeName_t rt_name(iox::cxx::TruncateToCapacity, final_name.data(),
                                         static_cast<std::uint64_t>(final_name.size()));
        iox::runtime::PoshRuntime& rt = iox::runtime::PoshRuntime::initRuntime(rt_name);
        if (iox_error_triggered.load(std::memory_order_acquire) || rt.getInstanceName().empty()) {
            return axon::core::StatusCode::kInternalError;
        }
        g_initial_roudi_gen = ProbeRouDiGeneration();
        g_initialized_app_name = std::string(final_name);
        g_initialized = true;
        return axon::core::StatusCode::kOk;
    } catch (...) {
        return axon::core::StatusCode::kInternalError;
    }
}

struct RxAsyncPools;

/// @brief 线程局部活跃订阅路由调用栈节点（支持嵌套回调重入 `Unsubscribe()` 精确计数防死锁）。
struct SubRouteCbScope {
    const void* route{nullptr};
    SubRouteCbScope* prev{nullptr};
};

/// @brief 线程局部活跃 `RxAsyncPools` 调用栈节点（按具体传输实例精确识别，避免跨实例误判）。
struct IoxPoolsScope {
    const RxAsyncPools* pools{nullptr};
    IoxPoolsScope* prev{nullptr};
};

/// @brief 记录当前线程是否位于某 `IceoryxTransport` 的接收线程内（用于防自汇合死锁）。
thread_local const void* g_active_rx_transport = nullptr;

/// @brief 记录当前线程活跃订阅路由调用栈顶指针。
thread_local SubRouteCbScope* g_sub_route_top = nullptr;

/// @brief 记录当前线程活跃异步派发池调用栈顶指针。
thread_local IoxPoolsScope* g_iox_pools_top = nullptr;

/**
 * @brief 统计当前线程调用栈中归属目标订阅路由条目的嵌套回调层数。
 *
 * @param target 目标 `SubRouteEntry` 地址。
 * @return 当前线程上该路由条目已计入 `inflight` 的活跃调用次数。
 */
[[nodiscard]] std::size_t CountOwnRouteInflight(const void* target) noexcept {
    std::size_t count = 0U;
    for (const SubRouteCbScope* p = g_sub_route_top; p != nullptr; p = p->prev) {
        if (p->route == target) {
            ++count;
        }
    }
    return count;
}

/**
 * @brief 判断当前线程调用栈是否正处于指定 `RxAsyncPools` 派发的异步回调中。
 *
 * @param target 目标传输后端的 `RxAsyncPools` 地址。
 * @return 命中返回 `true`，否则返回 `false`。
 */
[[nodiscard]] bool IsOnOwnPoolsThread(const RxAsyncPools* target) noexcept {
    if (target == nullptr) {
        return false;
    }
    for (const IoxPoolsScope* p = g_iox_pools_top; p != nullptr; p = p->prev) {
        if (p->pools == target) {
            return true;
        }
    }
    return false;
}

/**
 * @brief 单个主题对应的 Iceoryx 发布者通道封装（支持零拷贝借用/提交/异常回滚与 LRU 追踪）。
 */
struct PublisherChannel {
    const void* owner_transport{nullptr};
    std::string topic{};
    std::uint64_t topic_hash{0U};
    bool pinned_prewarm{false};
    mutable axon::osal::Mutex pub_mutex{};
    mutable iox::popo::UntypedPublisher publisher;
    mutable std::atomic<std::uint32_t> in_flight_loans{0U};
    mutable std::atomic<std::uint64_t> last_used_tick{0U};

    /**
     * @brief 构造并立即广播一个 Iceoryx 无类型发布者。
     *
     * @param owner 所属 `IceoryxTransport` 实例地址（用于提交归属校验）。
     * @param topic_str 逻辑主题名称。
     * @param hash64 主题 64 位 FNV-1a 哈希值。
     * @param desc Iceoryx 服务三元组描述符。
     * @param opts Iceoryx 发布者配置选项。
     * @param prewarm 是否为启动期预热通道（为 `true` 时豁免 LRU 淘汰）。
     */
    PublisherChannel(const void* owner, std::string topic_str, std::uint64_t hash64,
                     const iox::capro::ServiceDescription& desc,
                     const iox::popo::PublisherOptions& opts, bool prewarm = false)
        : owner_transport(owner),
          topic(std::move(topic_str)),
          topic_hash(hash64),
          pinned_prewarm(prewarm),
          publisher(desc, opts) {}

    /**
     * @brief 向 Iceoryx MemPool 借用连续共享内存块（调用方须已预钉 `in_flight_loans`）。
     *
     * @param total_bytes 包含 40B 帧头与业务载荷在内的总字节数。
     * @return 成功返回可写共享内存首地址，失败返回 `nullptr`。
     */
    [[nodiscard]] void* LoanRawPinned(std::uint32_t total_bytes) const noexcept {
        axon::osal::LockGuard<axon::osal::Mutex> guard(pub_mutex);
        void* raw = nullptr;
#if defined(__GNUC__) && !defined(__clang__)
        // 屏蔽 Iceoryx 2.0.8 第三方模板头 untyped_publisher_impl.inl 在 GCC 13 -O3 下的误报
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wnull-dereference"
#endif
        publisher.loan(total_bytes).and_then([&raw](void* ptr) noexcept { raw = ptr; });
#if defined(__GNUC__) && !defined(__clang__)
#pragma GCC diagnostic pop
#endif
        return raw;
    }

    /**
     * @brief 提交已填充的共享内存块并扣减已钉住的在途借用计数。
     *
     * @param raw_ptr 此前由 `LoanRawPinned()` 返回的共享内存首地址。
     */
    void PublishRawPinned(void* raw_ptr) const noexcept {
        axon::osal::LockGuard<axon::osal::Mutex> guard(pub_mutex);
        publisher.publish(raw_ptr);
        in_flight_loans.fetch_sub(1U, std::memory_order_acq_rel);
    }

    /**
     * @brief 回滚未提交的共享内存块并归还至 Iceoryx MemPool，同时扣减在途借用计数。
     *
     * @param raw_ptr 此前由 `LoanRawPinned()` 返回的共享内存首地址。
     */
    void ReleaseRawPinned(void* raw_ptr) const noexcept {
        axon::osal::LockGuard<axon::osal::Mutex> guard(pub_mutex);
        publisher.release(raw_ptr);
        in_flight_loans.fetch_sub(1U, std::memory_order_acq_rel);
    }
};

/**
 * @brief 单个主题对应的 Iceoryx 订阅者通道封装（由全部在途只读样本租约共同保活）。
 */
struct SubChannel {
    std::string topic{};
    std::uint64_t waitset_id{0U};
    axon::osal::Mutex sub_mutex{};
    iox::popo::UntypedSubscriber subscriber;

    /**
     * @brief 构造并订阅一个 Iceoryx 无类型订阅者。
     *
     * @param topic_str 逻辑主题名称。
     * @param id 在 `WaitSet` 中注册的唯一通知 ID（>= 1）。
     * @param desc Iceoryx 服务三元组描述符。
     * @param opts Iceoryx 订阅者配置选项。
     */
    SubChannel(std::string topic_str, std::uint64_t id,
               const iox::capro::ServiceDescription& desc,
               const iox::popo::SubscriberOptions& opts)
        : topic(std::move(topic_str)), waitset_id(id), subscriber(desc, opts) {}

    /**
     * @brief 从 Iceoryx 订阅通道非阻塞取出一条只读共享内存样本。
     *
     * @return 有可用样本时返回只读载荷首地址，队列为空返回 `nullptr`。
     */
    [[nodiscard]] const void* TakeSample() noexcept {
        const void* raw_chunk = nullptr;
        axon::osal::LockGuard<axon::osal::Mutex> guard(sub_mutex);
#if defined(__GNUC__) && !defined(__clang__)
        // 屏蔽 Iceoryx 2.0.8 第三方模板头 untyped_subscriber_impl.inl 在 GCC 13 -O3 下的误报
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wnull-dereference"
#endif
        subscriber.take().and_then([&raw_chunk](const void* ptr) noexcept { raw_chunk = ptr; });
#if defined(__GNUC__) && !defined(__clang__)
#pragma GCC diagnostic pop
#endif
        return raw_chunk;
    }

    /**
     * @brief 归还先前通过 `subscriber.take()` 获得的共享内存只读样本。
     *
     * @param raw_ptr Iceoryx 样本载荷首地址。
     */
    void ReleaseSample(const void* raw_ptr) noexcept {
        if (raw_ptr == nullptr) {
            return;
        }
        axon::osal::LockGuard<axon::osal::Mutex> guard(sub_mutex);
        subscriber.release(raw_ptr);
    }
};

/**
 * @brief 单个逻辑订阅路由条目（支持单主题多订阅者扇出与闭嘴排空）。
 */
struct SubRouteEntry {
    SubscriptionToken token{kInvalidToken};
    std::string topic{};
    FrameHandler handler{};
    DispatchMode dispatch_mode{DispatchMode::kEventLoop};
    std::atomic<bool> active{true};
    axon::osal::Mutex inflight_mutex{};
    axon::osal::ConditionVariable drain_cv{};
    std::size_t inflight{0U};
};

/**
 * @brief 单主题下的本地订阅路由集合与底层通道绑定状态（受 `route_lock_` 保护）。
 */
struct TopicRouteGroup {
    std::vector<std::shared_ptr<SubRouteEntry>> routes{};
    bool channel_attached{false};
};

/**
 * @brief 在释放路由锁后安全触发单个订阅条目的回调，并维护在途计数与嵌套自重入栈。
 *
 * @param route 目标订阅路由条目。
 * @param frame 只读通信帧视图（载荷指针由样本租约保活）。
 */
void InvokeSubRoute(const std::shared_ptr<SubRouteEntry>& route, const FrameView& frame) noexcept {
    if (route == nullptr || !route->active.load(std::memory_order_acquire)) {
        return;
    }
    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(route->inflight_mutex);
        if (!route->active.load(std::memory_order_acquire)) {
            return;
        }
        ++route->inflight;
    }

    SubRouteCbScope scope{static_cast<const void*>(route.get()), g_sub_route_top};
    g_sub_route_top = &scope;
    try {
        if (route->handler) {
            route->handler(frame);
        }
    } catch (...) {
        // 隔离用户收包回调异常
    }
    g_sub_route_top = scope.prev;

    {
        axon::osal::LockGuard<axon::osal::Mutex> guard(route->inflight_mutex);
        if (route->inflight > 0U) {
            --route->inflight;
        }
        // 即使还有回调线程自身占计数（自重入 Unsubscribe），失活态也须立即唤醒等待者
        if (route->inflight == 0U || !route->active.load(std::memory_order_acquire)) {
            route->drain_cv.NotifyAll();
        }
    }
}

/**
 * @brief 预分配热路径读端共享内存样本租约 POD 槽位（拥有型通道句柄存于并行 `lease_channel_owners`）。
 */
struct RxLeaseSlot {
    const void* raw_chunk{nullptr};
    std::uint32_t pool_index{0U};
    std::uint32_t next_free{kInvalidPoolIdx};
};
static_assert(std::is_trivially_copyable_v<RxLeaseSlot>,
              "RxLeaseSlot must remain trivially copyable");

/**
 * @brief 预分配热路径异步派发任务 POD 槽位（拥有型句柄存于并行 `dispatch_*_owners`）。
 */
struct RxDispatchSlot {
    RxAsyncPools* pools_raw{nullptr};
    FrameView frame{};
    std::uint32_t lease_index{kInvalidPoolIdx};
    std::uint32_t pool_index{0U};
    std::uint32_t next_free{kInvalidPoolIdx};
};
static_assert(std::is_trivially_copyable_v<RxDispatchSlot>,
              "RxDispatchSlot must remain trivially copyable");

/**
 * @brief 在目标回调线程（EventLoop / ThreadPool）执行预分配派发槽并按序归还样本租约。
 *
 * @param slot 指向预分配 `RxDispatchSlot` 槽位的非空裸指针。
 */
void ExecuteDispatchSlot(RxDispatchSlot* slot) noexcept;

/**
 * @brief `IceoryxTransport` 启动期一次性预分配的零堆异步租约与派发槽位池集合。
 *
 * @note 热路径 POD 槽位与拥有型 `shared_ptr` 严格分离至并行定长 `*_owners` 数组，
 *       启动期按配置容量一次性预分配，稳态零堆分配，并支持水位统计与池满背压等待。
 */
struct RxAsyncPools : public std::enable_shared_from_this<RxAsyncPools> {
    std::size_t lease_capacity{0U};
    std::vector<RxLeaseSlot> lease_slots{};
    std::vector<std::shared_ptr<SubChannel>> lease_channel_owners{};
    std::unique_ptr<std::atomic<std::uint32_t>[]> lease_ref_counts{};

    std::size_t dispatch_capacity{0U};
    std::vector<RxDispatchSlot> dispatch_slots{};
    std::vector<std::shared_ptr<RxAsyncPools>> dispatch_pool_owners{};
    std::vector<std::shared_ptr<SubRouteEntry>> dispatch_route_owners{};

    PoolOverflowPolicy overflow_policy{PoolOverflowPolicy::kDropNewest};
    axon::osal::Nanoseconds overflow_timeout{0};
    std::atomic<bool> stopping{false};

    axon::osal::Mutex lease_mutex{};
    axon::osal::ConditionVariable lease_cv{};
    std::uint32_t lease_free_head{kInvalidPoolIdx};
    std::atomic<std::uint32_t> lease_in_use{0U};
    std::atomic<std::uint32_t> lease_high_watermark{0U};

    axon::osal::Mutex dispatch_mutex{};
    axon::osal::ConditionVariable dispatch_cv{};
    std::uint32_t dispatch_free_head{kInvalidPoolIdx};
    std::atomic<std::uint32_t> dispatch_in_use{0U};
    std::atomic<std::uint32_t> dispatch_high_watermark{0U};

    axon::osal::Mutex drain_mutex{};
    axon::osal::ConditionVariable drain_cv{};
    std::size_t pending_tasks{0U};

    /// @brief 默认构造空池（实际内存由 `Init()` 在启动期按配置一次性预分配）。
    RxAsyncPools() noexcept = default;

    /**
     * @brief 在启动期按配置容量一次性预分配租约池与派发槽位池并初始化 O(1) 空闲链表。
     *
     * @param lease_cap 读端样本租约池容量（须大于 0）。
     * @param dispatch_cap 异步派发槽位池容量（须大于 0）。
     * @param policy 池满过载策略。
     * @param timeout_ms `kBlockWithTimeout` 策略单次最大等待毫秒数。
     * @return 预分配成功返回 `true`，参数非法或内存不足返回 `false`。
     */
    [[nodiscard]] bool Init(std::size_t lease_cap, std::size_t dispatch_cap,
                            PoolOverflowPolicy policy, std::uint32_t timeout_ms) noexcept {
        if (lease_cap == 0U || dispatch_cap == 0U) {
            return false;
        }
        try {
            lease_capacity = lease_cap;
            dispatch_capacity = dispatch_cap;
            overflow_policy = policy;
            overflow_timeout = axon::osal::Nanoseconds(static_cast<std::int64_t>(timeout_ms) *
                                                       1000000LL);
            lease_slots.resize(lease_cap);
            lease_channel_owners.resize(lease_cap);
            lease_ref_counts = std::make_unique<std::atomic<std::uint32_t>[]>(lease_cap);
            dispatch_slots.resize(dispatch_cap);
            dispatch_pool_owners.resize(dispatch_cap);
            dispatch_route_owners.resize(dispatch_cap);
        } catch (const std::bad_alloc&) {
            return false;
        } catch (...) {
            return false;
        }

        for (std::size_t i = 0U; i < lease_cap; ++i) {
            lease_slots[i].pool_index = static_cast<std::uint32_t>(i);
            lease_slots[i].next_free =
                (i + 1U < lease_cap) ? static_cast<std::uint32_t>(i + 1U) : kInvalidPoolIdx;
            lease_ref_counts[i].store(0U, std::memory_order_relaxed);
        }
        lease_free_head = 0U;

        for (std::size_t i = 0U; i < dispatch_cap; ++i) {
            dispatch_slots[i].pool_index = static_cast<std::uint32_t>(i);
            dispatch_slots[i].next_free =
                (i + 1U < dispatch_cap) ? static_cast<std::uint32_t>(i + 1U) : kInvalidPoolIdx;
        }
        dispatch_free_head = 0U;
        return true;
    }

    /// @brief 通知停机并唤醒所有处于池满背压等待中的线程，避免停机阻塞。
    void NotifyStop() noexcept {
        stopping.store(true, std::memory_order_release);
        {
            axon::osal::LockGuard<axon::osal::Mutex> guard(lease_mutex);
        }
        lease_cv.NotifyAll();
        {
            axon::osal::LockGuard<axon::osal::Mutex> guard(dispatch_mutex);
        }
        dispatch_cv.NotifyAll();
    }

    /**
     * @brief 从预分配租约池借出 1 个 POD 槽位并绑定只读样本指针与初始引用计数。
     *
     * @param ch 所属订阅通道强引用。
     * @param raw_chunk Iceoryx `take()` 返回的共享内存样本指针。
     * @param initial_refs 初始引用计数（等于共享该样本的异步订阅者数）。
     * @param wait_budget 本次允许的最大背压等待时长（0 表示非阻塞尝试）。
     * @param flow_ctrl_hit 若触发非停机态池满背压等待则置为 `true`。
     * @param woken_by_stop 若因停机信号提前唤醒退出则置为 `true`。
     * @return 成功返回租约索引，停机或池满返回 `kInvalidPoolIdx`。
     */
    [[nodiscard]] std::uint32_t AcquireLease(const std::shared_ptr<SubChannel>& ch,
                                             const void* raw_chunk, std::uint32_t initial_refs,
                                             axon::osal::Nanoseconds wait_budget,
                                             bool& flow_ctrl_hit, bool& woken_by_stop) noexcept {
        flow_ctrl_hit = false;
        woken_by_stop = false;
        std::uint32_t idx = kInvalidPoolIdx;
        {
            axon::osal::UniqueLock lock(lease_mutex);
            if (stopping.load(std::memory_order_acquire)) {
                woken_by_stop = true;
                return kInvalidPoolIdx;
            }
            if (lease_free_head == kInvalidPoolIdx) {
                if (overflow_policy == PoolOverflowPolicy::kBlockWithTimeout &&
                    wait_budget.count() > 0LL) {
                    const bool ready = lease_cv.WaitFor(lock, wait_budget, [this]() noexcept {
                        return lease_free_head != kInvalidPoolIdx ||
                               stopping.load(std::memory_order_acquire);
                    });
                    if (stopping.load(std::memory_order_acquire)) {
                        woken_by_stop = true;
                        return kInvalidPoolIdx;
                    }
                    flow_ctrl_hit = true;
                    if (!ready || lease_free_head == kInvalidPoolIdx) {
                        return kInvalidPoolIdx;
                    }
                } else {
                    return kInvalidPoolIdx;
                }
            }
            idx = lease_free_head;
            lease_free_head = lease_slots[idx].next_free;
            lease_slots[idx].next_free = kInvalidPoolIdx;
        }
        const std::uint32_t cur = lease_in_use.fetch_add(1U, std::memory_order_relaxed) + 1U;
        UpdateHighWatermark(lease_high_watermark, cur);
        lease_channel_owners[idx] = ch;
        lease_slots[idx].raw_chunk = raw_chunk;
        lease_ref_counts[idx].store(initial_refs, std::memory_order_release);
        return idx;
    }

    /**
     * @brief 扣减样本租约引用计数，归零时立即归还 Iceoryx 只读样本并回收池槽位。
     *
     * @param lease_idx 租约池下标。
     */
    void ReleaseLease(std::uint32_t lease_idx) noexcept {
        if (lease_idx >= lease_capacity) {
            return;
        }
        if (lease_ref_counts[lease_idx].fetch_sub(1U, std::memory_order_acq_rel) == 1U) {
            std::shared_ptr<SubChannel> ch = std::move(lease_channel_owners[lease_idx]);
            const void* ptr = lease_slots[lease_idx].raw_chunk;
            lease_slots[lease_idx].raw_chunk = nullptr;
            {
                axon::osal::LockGuard<axon::osal::Mutex> guard(lease_mutex);
                lease_slots[lease_idx].next_free = lease_free_head;
                lease_free_head = lease_idx;
            }
            lease_in_use.fetch_sub(1U, std::memory_order_relaxed);
            if (overflow_policy == PoolOverflowPolicy::kBlockWithTimeout) {
                lease_cv.NotifyOne();
            }
            if (ch != nullptr && ptr != nullptr) {
                ch->ReleaseSample(ptr);
            }
        }
    }

    /**
     * @brief 从预分配派发槽位池借出 1 个 POD 槽位。
     *
     * @param wait_budget 本次允许的最大背压等待时长（0 表示非阻塞尝试）。
     * @param flow_ctrl_hit 若触发非停机态池满背压等待则置为 `true`。
     * @param woken_by_stop 若因停机信号提前唤醒退出则置为 `true`。
     * @return 成功返回槽位指针，停机或池满返回 `nullptr`。
     */
    [[nodiscard]] RxDispatchSlot* AcquireDispatchSlot(axon::osal::Nanoseconds wait_budget,
                                                      bool& flow_ctrl_hit,
                                                      bool& woken_by_stop) noexcept {
        flow_ctrl_hit = false;
        woken_by_stop = false;
        std::uint32_t idx = kInvalidPoolIdx;
        {
            axon::osal::UniqueLock lock(dispatch_mutex);
            if (stopping.load(std::memory_order_acquire)) {
                woken_by_stop = true;
                return nullptr;
            }
            if (dispatch_free_head == kInvalidPoolIdx) {
                if (overflow_policy == PoolOverflowPolicy::kBlockWithTimeout &&
                    wait_budget.count() > 0LL) {
                    const bool ready = dispatch_cv.WaitFor(lock, wait_budget, [this]() noexcept {
                        return dispatch_free_head != kInvalidPoolIdx ||
                               stopping.load(std::memory_order_acquire);
                    });
                    if (stopping.load(std::memory_order_acquire)) {
                        woken_by_stop = true;
                        return nullptr;
                    }
                    flow_ctrl_hit = true;
                    if (!ready || dispatch_free_head == kInvalidPoolIdx) {
                        return nullptr;
                    }
                } else {
                    return nullptr;
                }
            }
            idx = dispatch_free_head;
            dispatch_free_head = dispatch_slots[idx].next_free;
            dispatch_slots[idx].next_free = kInvalidPoolIdx;
        }
        const std::uint32_t cur = dispatch_in_use.fetch_add(1U, std::memory_order_relaxed) + 1U;
        UpdateHighWatermark(dispatch_high_watermark, cur);
        return &dispatch_slots[idx];
    }

    /**
     * @brief 回收派发任务 POD 槽位至空闲链表。
     *
     * @param idx 派发槽位池下标。
     */
    void ReturnDispatchSlot(std::uint32_t idx) noexcept {
        if (idx >= dispatch_capacity) {
            return;
        }
        {
            axon::osal::LockGuard<axon::osal::Mutex> guard(dispatch_mutex);
            dispatch_slots[idx].next_free = dispatch_free_head;
            dispatch_free_head = idx;
        }
        dispatch_in_use.fetch_sub(1U, std::memory_order_relaxed);
        if (overflow_policy == PoolOverflowPolicy::kBlockWithTimeout) {
            dispatch_cv.NotifyOne();
        }
    }

    /// @brief 递增在途异步任务计数。
    void OnTaskEnqueued() noexcept {
        axon::osal::LockGuard<axon::osal::Mutex> guard(drain_mutex);
        ++pending_tasks;
    }

    /// @brief 递减在途异步任务计数，归零时唤醒等待停机的外部线程。
    void OnTaskCompleted() noexcept {
        axon::osal::LockGuard<axon::osal::Mutex> guard(drain_mutex);
        if (pending_tasks > 0U) {
            --pending_tasks;
        }
        if (pending_tasks == 0U) {
            drain_cv.NotifyAll();
        }
    }

    /**
     * @brief 等待全部已入队异步派发任务执行完成并释放样本租约（若在自身回调线程则跳过防死锁）。
     */
    void WaitZero() noexcept {
        if (IsOnOwnPoolsThread(this)) {
            return;
        }
        axon::osal::UniqueLock lock(drain_mutex);
        drain_cv.Wait(lock, [this]() noexcept { return pending_tasks == 0U; });
    }
};

void ExecuteDispatchSlot(RxDispatchSlot* slot) noexcept {
    if (slot == nullptr || slot->pools_raw == nullptr) {
        return;
    }
    RxAsyncPools* raw_pools = slot->pools_raw;
    const std::uint32_t local_idx = slot->pool_index;
    const FrameView local_frame = slot->frame;
    const std::uint32_t local_lease = slot->lease_index;

    std::shared_ptr<RxAsyncPools> pools_ref = std::move(raw_pools->dispatch_pool_owners[local_idx]);
    std::shared_ptr<SubRouteEntry> route_ref =
        std::move(raw_pools->dispatch_route_owners[local_idx]);
    slot->pools_raw = nullptr;
    slot->frame = FrameView{};
    slot->lease_index = kInvalidPoolIdx;

    IoxPoolsScope pools_scope{pools_ref.get(), g_iox_pools_top};
    g_iox_pools_top = &pools_scope;
    InvokeSubRoute(route_ref, local_frame);
    g_iox_pools_top = pools_scope.prev;

    // 严格顺序：先归还 Iceoryx 样本租约与派发槽，确保 Stop() 唤醒返回前零残留只读样本
    route_ref.reset();
    if (pools_ref != nullptr) {
        pools_ref->ReleaseLease(local_lease);
        pools_ref->ReturnDispatchSlot(local_idx);
        pools_ref->OnTaskCompleted();
    }
}

/**
 * @brief 供外部线程向 `axon_iox_rx` 线程投递 `WaitSet` 绑定/解绑指令的请求结构。
 */
struct RxCommand {
    enum class Kind : std::uint8_t {
        kAttach = 1U,
        kDetach = 2U,
    };

    Kind kind{Kind::kAttach};
    bool wait_reply{true};
    std::string topic{};
    axon::osal::Mutex mutex{};
    axon::osal::ConditionVariable cv{};
    bool done{false};
    axon::core::ErrorCode result_error{};
    bool ok{false};
};

/**
 * @brief 跨线程原子统计指标容器（按根因拆分失败指标，零堆分配与零 `shared_ptr` 竞态）。
 */
struct IceoryxCounters {
    std::atomic<std::uint64_t> tx_frames{0U};
    std::atomic<std::uint64_t> rx_frames{0U};
    std::atomic<std::uint64_t> tx_bytes{0U};
    std::atomic<std::uint64_t> rx_bytes{0U};
    std::atomic<std::uint64_t> loan_failures{0U};
    std::atomic<std::uint64_t> lease_pool_exhausted{0U};
    std::atomic<std::uint64_t> dispatch_pool_exhausted{0U};
    std::atomic<std::uint64_t> executor_rejected{0U};
    std::atomic<std::uint64_t> header_decode_errors{0U};
    std::atomic<std::uint64_t> flow_control_triggered{0U};

    /// @brief 重置所有统计计数。
    void Reset() noexcept {
        tx_frames.store(0U, std::memory_order_relaxed);
        rx_frames.store(0U, std::memory_order_relaxed);
        tx_bytes.store(0U, std::memory_order_relaxed);
        rx_bytes.store(0U, std::memory_order_relaxed);
        loan_failures.store(0U, std::memory_order_relaxed);
        lease_pool_exhausted.store(0U, std::memory_order_relaxed);
        dispatch_pool_exhausted.store(0U, std::memory_order_relaxed);
        executor_rejected.store(0U, std::memory_order_relaxed);
        header_decode_errors.store(0U, std::memory_order_relaxed);
        flow_control_triggered.store(0U, std::memory_order_relaxed);
    }

    /**
     * @brief 汇总全部细分丢帧原因为总丢帧数。
     *
     * @return 各分因失败计数之和。
     */
    [[nodiscard]] std::uint64_t TotalDroppedFrames() const noexcept {
        return loan_failures.load(std::memory_order_relaxed) +
               lease_pool_exhausted.load(std::memory_order_relaxed) +
               dispatch_pool_exhausted.load(std::memory_order_relaxed) +
               executor_rejected.load(std::memory_order_relaxed) +
               header_decode_errors.load(std::memory_order_relaxed);
    }
};

/**
 * @brief 基于 Eclipse iceoryx 2.0.8 的车规级跨进程零拷贝 `ITransport` 实现。
 */
class IceoryxTransport final : public ITransport {
public:
    /**
     * @brief 构造 Iceoryx 传输后端实例（尚未初始化运行时与接收线程）。
     *
     * @param cfg 已通过校验的 Iceoryx 配置。
     * @param mode 传输工作模式（当前支持 `kGeneral`）。
     * @param loop 托管事件循环指针（可为空）。
     * @param pool 托管线程池指针（可为空）。
     */
    IceoryxTransport(IceoryxTransportConfig cfg, TransportMode mode, axon::io::EventLoop* loop,
                     axon::io::ThreadPool* pool) noexcept
        : config_(std::move(cfg)), mode_(mode), loop_(loop), pool_(pool) {}

    ~IceoryxTransport() noexcept override {
        assert(!IsInTransportThread() &&
               "IceoryxTransport must not be destroyed on its own rx thread");
        Stop();
    }

    /**
     * @brief 返回当前传输后端类型 `TransportKind::kIceoryx`。
     *
     * @return `TransportKind::kIceoryx`。
     */
    [[nodiscard]] TransportKind Kind() const noexcept override { return TransportKind::kIceoryx; }

    /**
     * @brief 返回当前传输工作模式。
     *
     * @return 构造时指定的 `TransportMode`。
     */
    [[nodiscard]] TransportMode Mode() const noexcept override { return mode_; }

    /**
     * @brief 初始化 Iceoryx 运行时并启动基于 `WaitSet` 的零轮询接收线程。
     *
     * @return 成功返回 `Result<void>::Ok()`；已运行返回 `kAlreadyExists`，配置非法返回
     *         `kInvalidArgument`，RouDi 未启动或并发停机返回 `kUnavailable`，
     *         运行时或线程启动失败返回 `kInternalError`。
     */
    [[nodiscard]] axon::core::Result<void> Start() noexcept override {
        // 严禁在接收线程或本实例派发的回调栈内重入 Start()（防自 join 异常）；
        // 允许在外部线程或非本回调栈的托管 EventLoop/ThreadPool 线程上异步重建。
        const RxAsyncPools* my_pools = active_pools_ptr_.load(std::memory_order_acquire);
        if (IsInTransportThread() || (my_pools != nullptr && IsOnOwnPoolsThread(my_pools))) {
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kInvalidArgument));
        }

        axon::osal::UniqueLock lock(lifecycle_mutex_);
        // 串行化并发 Start / Stop，并接管清理此前 RequestStopAsync() 遗留的未汇合线程
        while (starting_ || stopping_.load(std::memory_order_acquire)) {
            stop_cv_.Wait(lock, [this]() noexcept {
                return !starting_ && !stopping_.load(std::memory_order_acquire);
            });
        }
        if (running_.load(std::memory_order_acquire)) {
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kAlreadyExists));
        }
        if (rx_thread_.Joinable()) {
            stopping_.store(true, std::memory_order_release);
            lock.Unlock();
            TriggerRxWakeup();
            rx_thread_.Join();
            lock.Lock();
            stopping_.store(false, std::memory_order_release);
            stop_cv_.NotifyAll();
        }
        if (mode_ != TransportMode::kGeneral || !ValidateIceoryxConfig(config_)) {
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kInvalidArgument));
        }

        // 在进入 kStarting 时即清除旧停机标志，随后若并发触发 RequestStopAsync() 不会被吞掉
        starting_ = true;
        stop_requested_.store(false, std::memory_order_release);
        state_.store(EndpointState::kStarting, std::memory_order_release);
        lock.Unlock();

        const axon::core::StatusCode rt_status = EnsurePoshRuntimeInitialized(config_.app_name);
        std::shared_ptr<RxAsyncPools> pools{};
        if (rt_status == axon::core::StatusCode::kOk &&
            !stop_requested_.load(std::memory_order_acquire)) {
            try {
                pools = std::make_shared<RxAsyncPools>();
                if (!pools->Init(config_.rx_lease_pool_capacity,
                                 config_.rx_dispatch_pool_capacity, config_.pool_overflow_policy,
                                 config_.pool_overflow_timeout_ms)) {
                    pools.reset();
                }
            } catch (const std::bad_alloc&) {
                pools.reset();
            }
        }

        lock.Lock();
        if (stop_requested_.load(std::memory_order_acquire)) {
            starting_ = false;
            state_.store(EndpointState::kStopped, std::memory_order_release);
            stop_cv_.NotifyAll();
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kUnavailable));
        }
        if (rt_status != axon::core::StatusCode::kOk) {
            starting_ = false;
            state_.store(EndpointState::kStopped, std::memory_order_release);
            stop_cv_.NotifyAll();
            return axon::core::Result<void>::Err(MakeCommError(rt_status));
        }
        if (pools == nullptr) {
            starting_ = false;
            state_.store(EndpointState::kStopped, std::memory_order_release);
            stop_cv_.NotifyAll();
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kInternalError));
        }

        counters_.Reset();
        {
            axon::osal::WriteLockGuard pub_guard(pub_cache_lock_);
            pub_cache_stopping_ = false;
        }
        const auto prewarm_res = PrewarmPublishers();
        if (!prewarm_res.HasValue()) {
            {
                axon::osal::WriteLockGuard pub_guard(pub_cache_lock_);
                pub_buckets_.clear();
                pub_cached_count_ = 0U;
            }
            starting_ = false;
            state_.store(EndpointState::kStopped, std::memory_order_release);
            stop_cv_.NotifyAll();
            return prewarm_res;
        }
        try {
            rx_matched_buf_.clear();
            rx_matched_buf_.reserve(config_.max_subscribers_per_topic);
        } catch (const std::bad_alloc&) {
            {
                axon::osal::WriteLockGuard pub_guard(pub_cache_lock_);
                pub_buckets_.clear();
                pub_cached_count_ = 0U;
            }
            starting_ = false;
            state_.store(EndpointState::kStopped, std::memory_order_release);
            stop_cv_.NotifyAll();
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kInternalError));
        }
        rx_pools_ = std::move(pools);
        active_pools_ptr_.store(rx_pools_.get(), std::memory_order_release);
        rx_ready_ = false;
        rx_init_ok_ = false;

        axon::osal::ThreadConfig th_cfg{};
        th_cfg.name = "axon_iox_rx";
        auto th_res = rx_thread_.Start(th_cfg, [this]() noexcept { RxLoop(); });
        if (!th_res.HasValue()) {
            {
                axon::osal::WriteLockGuard pub_guard(pub_cache_lock_);
                pub_buckets_.clear();
                pub_cached_count_ = 0U;
            }
            active_pools_ptr_.store(nullptr, std::memory_order_release);
            rx_pools_.reset();
            starting_ = false;
            state_.store(EndpointState::kStopped, std::memory_order_release);
            stop_cv_.NotifyAll();
            return th_res;
        }

        rx_start_cv_.Wait(lock, [this]() noexcept { return rx_ready_; });
        const bool aborted_during_start = stop_requested_.load(std::memory_order_acquire);
        if (!rx_init_ok_ || aborted_during_start) {
            stop_requested_.store(true, std::memory_order_release);
            lock.Unlock();
            TriggerRxWakeup();
            rx_thread_.Join();
            lock.Lock();
            {
                axon::osal::WriteLockGuard pub_guard(pub_cache_lock_);
                pub_buckets_.clear();
                pub_cached_count_ = 0U;
            }
            active_pools_ptr_.store(nullptr, std::memory_order_release);
            rx_pools_.reset();
            starting_ = false;
            state_.store(EndpointState::kStopped, std::memory_order_release);
            stop_cv_.NotifyAll();
            const auto err_code = aborted_during_start ? axon::core::StatusCode::kUnavailable
                                                       : axon::core::StatusCode::kInternalError;
            return axon::core::Result<void>::Err(MakeCommError(err_code));
        }

        running_.store(true, std::memory_order_release);
        starting_ = false;
        state_.store(EndpointState::kReady, std::memory_order_release);
        stop_cv_.NotifyAll();
        lock.Unlock();

        NotifyState(EndpointState::kReady);
        return axon::core::Result<void>::Ok();
    }

    /**
     * @brief 非阻塞触发接收线程退出（可在任意回调线程或启动并发期间安全调用，不执行 `Join()`）。
     */
    void RequestStopAsync() noexcept override {
        const bool was_running = running_.exchange(false, std::memory_order_acq_rel);
        stop_requested_.store(true, std::memory_order_release);
        if (was_running || state_.load(std::memory_order_acquire) == EndpointState::kStarting) {
            state_.store(EndpointState::kStopping, std::memory_order_release);
        }
        std::shared_ptr<RxAsyncPools> pools_ref{};
        {
            axon::osal::LockGuard<axon::osal::Mutex> guard(lifecycle_mutex_);
            pools_ref = rx_pools_;
        }
        if (pools_ref != nullptr) {
            pools_ref->NotifyStop();
        }
        TriggerRxWakeup();
    }

    /**
     * @brief 确定性停机：唤醒并汇合 `WaitSet` 接收线程、排空全部在途回调与样本租约并清理缓存。
     */
    void Stop() noexcept override {
        if (IsInTransportThread() || IsOnCallbackThread()) {
            RequestStopAsync();
            return;
        }

        std::shared_ptr<RxAsyncPools> pools_ref{};
        std::unordered_map<SubscriptionToken, std::shared_ptr<SubRouteEntry>> drained_routes{};
        bool should_notify = false;
        {
            axon::osal::UniqueLock lock(lifecycle_mutex_);
            while (starting_ || stopping_.load(std::memory_order_acquire)) {
                stop_cv_.Wait(lock, [this]() noexcept {
                    return !starting_ && !stopping_.load(std::memory_order_acquire);
                });
            }
            const bool was_active =
                running_.load(std::memory_order_acquire) || rx_thread_.Joinable();
            if (!was_active) {
                return;
            }
            should_notify = true;
            running_.store(false, std::memory_order_release);
            stopping_.store(true, std::memory_order_release);
            stop_requested_.store(true, std::memory_order_release);
            state_.store(EndpointState::kStopping, std::memory_order_release);
            pools_ref = rx_pools_;
        }

        // 1. 阻断新的 Publisher 缓存插入，并唤醒所有处于异步池满背压等待的线程
        {
            axon::osal::WriteLockGuard guard(pub_cache_lock_);
            pub_cache_stopping_ = true;
        }
        if (pools_ref != nullptr) {
            pools_ref->NotifyStop();
        }

        // 2. 唤醒并汇合 rx 线程（退出前安全拒绝未处理指令并销毁 WaitSet）
        TriggerRxWakeup();
        if (rx_thread_.Joinable()) {
            rx_thread_.Join();
        }

        // 3. 零堆分配接管全部路由条目并标记失活
        {
            axon::osal::WriteLockGuard guard(route_lock_);
            drained_routes = std::move(token_index_);
            token_index_.clear();
            topic_routes_.clear();
            for (auto& kv : drained_routes) {
                if (kv.second != nullptr) {
                    kv.second->active.store(false, std::memory_order_release);
                }
            }
        }

        // 4. 锁外排空全部在途回调与零拷贝样本租约
        for (const auto& kv : drained_routes) {
            if (kv.second != nullptr) {
                WaitRouteDrain(*kv.second);
            }
        }
        if (pools_ref != nullptr) {
            pools_ref->WaitZero();
        }

        // 5. 清理发送端缓存的 Publisher（仍在用户侧未提交的 LoanedBuffer 由其 shared_ptr 自行保活）
        {
            axon::osal::WriteLockGuard guard(pub_cache_lock_);
            pub_buckets_.clear();
            pub_cached_count_ = 0U;
        }

        {
            axon::osal::LockGuard<axon::osal::Mutex> guard(lifecycle_mutex_);
            active_pools_ptr_.store(nullptr, std::memory_order_release);
            rx_pools_.reset();
            state_.store(EndpointState::kStopped, std::memory_order_release);
            stopping_.store(false, std::memory_order_release);
        }
        stop_cv_.NotifyAll();

        if (should_notify) {
            NotifyState(EndpointState::kStopped);
        }
    }

    /**
     * @brief 查询当前调用线程是否为本后端的 `axon_iox_rx` 接收线程。
     *
     * @return 是接收线程返回 `true`，否则返回 `false`。
     */
    [[nodiscard]] bool IsInTransportThread() const noexcept override {
        return g_active_rx_transport == static_cast<const void*>(this);
    }

    /**
     * @brief 查询后端是否处于运行态。
     *
     * @return 运行中返回 `true`，否则返回 `false`。
     */
    [[nodiscard]] bool IsRunning() const noexcept override {
        return running_.load(std::memory_order_acquire);
    }

    /**
     * @brief 查询当前后端生命周期状态。
     *
     * @return 当前 `EndpointState` 枚举值。
     */
    [[nodiscard]] EndpointState State() const noexcept override {
        return state_.load(std::memory_order_acquire);
    }

    /**
     * @brief 注册或清除链路状态变更监听回调。
     *
     * @param listener 状态变更回调（空函数表示清除）。
     */
    void SetStateListener(TransportStateCallback listener) noexcept override {
        std::shared_ptr<const TransportStateCallback> boxed{};
        if (listener) {
            try {
                boxed = std::make_shared<const TransportStateCallback>(std::move(listener));
            } catch (const std::bad_alloc&) {
                return;
            }
        }
        axon::osal::LockGuard<axon::osal::Mutex> guard(state_listener_mutex_);
        state_listener_ = std::move(boxed);
    }

    /**
     * @brief 两阶段零拷贝第一阶段：按 `topic` 向对应 Iceoryx `UntypedPublisher` 原地借用 Chunk。
     *
     * @param topic 目标发布主题名称（不能为空）。
     * @param payload_size 业务载荷字节数（不含 40B 帧头，上限 `kMaxFramePayloadSize`）。
     * @return 成功返回直指共享内存偏移 `kFrameHeaderSize` 后的独占 `LoanedBuffer`；
     *         未运行返回 `kUnavailable`，入参非法返回 `kInvalidArgument`，
     *         MemPool 或发布者池耗尽返回 `kBufferTooSmall`，内存不足返回 `kInternalError`。
     */
    [[nodiscard]] axon::core::Result<LoanedBuffer> LoanSendBuffer(
        std::string_view topic, std::size_t payload_size) noexcept override {
        if (!running_.load(std::memory_order_acquire)) {
            return axon::core::Result<LoanedBuffer>::Err(
                MakeCommError(axon::core::StatusCode::kUnavailable));
        }
        if (topic.empty() || payload_size > kMaxFramePayloadSize) {
            return axon::core::Result<LoanedBuffer>::Err(
                MakeCommError(axon::core::StatusCode::kInvalidArgument));
        }

        const std::size_t total_size = kFrameHeaderSize + payload_size;
        if (total_size > static_cast<std::size_t>(std::numeric_limits<std::uint32_t>::max())) {
            return axon::core::Result<LoanedBuffer>::Err(
                MakeCommError(axon::core::StatusCode::kInvalidArgument));
        }

        // 在持 pub_cache_mutex_ 期间即原子钉住 in_flight_loans，杜绝并发 LRU 误淘汰竞态
        auto pub_res = AcquirePinnedPublisher(topic);
        if (!pub_res.HasValue()) {
            return axon::core::Result<LoanedBuffer>::Err(pub_res.Error());
        }
        std::shared_ptr<PublisherChannel> ch = std::move(pub_res.Value());

        void* raw_chunk = ch->LoanRawPinned(static_cast<std::uint32_t>(total_size));
        if (raw_chunk == nullptr) {
            ch->in_flight_loans.fetch_sub(1U, std::memory_order_acq_rel);
            counters_.loan_failures.fetch_add(1U, std::memory_order_relaxed);
            return axon::core::Result<LoanedBuffer>::Err(
                MakeCommError(axon::core::StatusCode::kBufferTooSmall));
        }

        auto* payload_ptr = static_cast<std::uint8_t*>(raw_chunk) + kFrameHeaderSize;
        const axon::core::ByteSpan user_span =
            payload_size == 0U ? axon::core::ByteSpan{}
                               : axon::core::ByteSpan(payload_ptr, payload_size);

        const LoanedBuffer::AbortCallbackFn on_abort = [](void* owner,
                                                          std::uint64_t token) noexcept {
            if (owner != nullptr && token != 0U) {
                auto* pub_ch = static_cast<PublisherChannel*>(owner);
                // 还原 LoanSendBuffer 打包的共享内存载荷首地址（指针宽度与 uintptr_t 一致，无别名冲突）
                void* chunk = reinterpret_cast<void*>(static_cast<std::uintptr_t>(token));
                pub_ch->ReleaseRawPinned(chunk);
            }
        };

        // 将共享内存首地址无损编码为 64 位 slot_token（仅在同进程 LoanedBuffer 生命周期内还原）
        const std::uint64_t token =
            static_cast<std::uint64_t>(reinterpret_cast<std::uintptr_t>(raw_chunk));
        LoanedBuffer loaned(user_span, token, std::move(ch), on_abort);
        return axon::core::Result<LoanedBuffer>::Ok(std::move(loaned));
    }

    /**
     * @brief 两阶段零拷贝第二阶段：原地写入 40B `FrameHeader` 并零拷贝发布共享内存 Chunk。
     *
     * @param topic 目标主题名称（必须与 `LoanSendBuffer()` 借用时的主题一致）。
     * @param header 通信帧头元数据（自动规范化 `endpoint_hash`/`payload_size`/`header_crc32`）。
     * @param buffer 此前由本后端 `LoanSendBuffer()` 借出的独占缓冲句柄。
     * @return 成功返回 `Result<void>::Ok()`；未运行返回 `kUnavailable`，归属/主题/前缀/长度非法
     *         返回 `kInvalidArgument`。
     */
    [[nodiscard]] axon::core::Result<void> CommitSendBuffer(
        std::string_view topic, const FrameHeader& header,
        LoanedBuffer&& buffer) noexcept override {
        if (!running_.load(std::memory_order_acquire)) {
            buffer.Abort();
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kUnavailable));
        }
        if (topic.empty() || !buffer.Valid() || buffer.OwnerPtr() == nullptr ||
            buffer.SlotToken() == 0U || buffer.PrefixBytes() != 0U ||
            buffer.Size() > kMaxFramePayloadSize) {
            buffer.Abort();
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kInvalidArgument));
        }

        // 先按 topic 哈希桶在本后端缓存中以原始指针精确核对归属，杜绝对跨后端 OwnerPtr 盲强转 UB
        std::shared_ptr<PublisherChannel> pub_ch = FindOwnedPublisher(topic, buffer.OwnerPtr());
        if (pub_ch == nullptr) {
            buffer.Abort();
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kInvalidArgument));
        }

        FrameHeader wire_hdr = header;
        wire_hdr.magic = kFrameMagic;
        wire_hdr.version = kFrameVersion;
        if (wire_hdr.endpoint_hash == 0U) {
            wire_hdr.endpoint_hash = pub_ch->topic_hash;
        }
        if (wire_hdr.timestamp_ns == 0U) {
            wire_hdr.timestamp_ns = axon::osal::MonotonicNowNs();
        }
        wire_hdr.payload_size = static_cast<std::uint32_t>(buffer.Size());
        wire_hdr.header_crc32 = ComputeHeaderCrc32(wire_hdr);

        // 还原经归属核验的共享内存载荷首地址（由 Iceoryx MemPool 按对齐分配，前 40B 存放帧头）
        void* raw_chunk = reinterpret_cast<void*>(static_cast<std::uintptr_t>(buffer.SlotToken()));
        auto* raw_bytes = static_cast<std::uint8_t*>(raw_chunk);
        auto enc_res =
            EncodeFrameHeader(wire_hdr, axon::core::ByteSpan(raw_bytes, kFrameHeaderSize));
        if (!enc_res.HasValue()) {
            buffer.Abort();
            return axon::core::Result<void>::Err(enc_res.Error());
        }

        const std::size_t bytes = buffer.Size();
        pub_ch->PublishRawPinned(raw_chunk);
        buffer.MarkCommitted();

        counters_.tx_frames.fetch_add(1U, std::memory_order_relaxed);
        counters_.tx_bytes.fetch_add(bytes, std::memory_order_relaxed);
        return axon::core::Result<void>::Ok();
    }

    /**
     * @brief 单步发布接口：复用 `LoanSendBuffer(topic, size)` + `memcpy` + `CommitSendBuffer`。
     *
     * @param topic 目标发布主题名称（不能为空）。
     * @param header 通信帧头元数据。
     * @param payload 只读业务载荷视图。
     * @return 成功返回 `Result<void>::Ok()`；失败透传底层错误码。
     */
    [[nodiscard]] axon::core::Result<void> Publish(
        std::string_view topic, const FrameHeader& header,
        axon::core::ConstByteSpan payload) noexcept override {
        auto loan_res = LoanSendBuffer(topic, payload.Size());
        if (!loan_res.HasValue()) {
            return axon::core::Result<void>::Err(loan_res.Error());
        }
        LoanedBuffer loaned = std::move(loan_res.Value());
        if (!payload.Empty()) {
            std::memcpy(loaned.PayloadSpan().Data(), payload.Data(), payload.Size());
        }
        return CommitSendBuffer(topic, header, std::move(loaned));
    }

    /**
     * @brief 订阅指定主题，首次订阅时通过 `axon_iox_rx` 绑定 Iceoryx `UntypedSubscriber`。
     *
     * @param topic 目标订阅主题名称（不能为空）。
     * @param handler 收包回调（不能为空）。
     * @param dispatch_mode 回调派发模式（`kEventLoop` / `kThreadPool` / `kInline`）。
     * @return 成功返回非零 `SubscriptionToken`；未运行返回 `kUnavailable`，入参非法返回
     *         `kInvalidArgument`，内存不足或端口不足返回对应错误码。
     * @note 绝不跨 `SendRxCommand()` 持有任何路由互斥锁，支持外部线程与 `kInline` 回调并发重入零死锁。
     */
    [[nodiscard]] axon::core::Result<SubscriptionToken> Subscribe(
        std::string_view topic, FrameHandler handler,
        DispatchMode dispatch_mode = DispatchMode::kEventLoop) noexcept override {
        if (!running_.load(std::memory_order_acquire)) {
            return axon::core::Result<SubscriptionToken>::Err(
                MakeCommError(axon::core::StatusCode::kUnavailable));
        }
        if (topic.empty() || !handler) {
            return axon::core::Result<SubscriptionToken>::Err(
                MakeCommError(axon::core::StatusCode::kInvalidArgument));
        }

        std::shared_ptr<SubRouteEntry> entry{};
        std::string topic_str{};
        const SubscriptionToken token = next_token_.fetch_add(1U, std::memory_order_relaxed);
        try {
            topic_str = std::string(topic);
            entry = std::make_shared<SubRouteEntry>();
            entry->token = token;
            entry->topic = topic_str;
            entry->handler = std::move(handler);
            entry->dispatch_mode = dispatch_mode;
        } catch (const std::bad_alloc&) {
            return axon::core::Result<SubscriptionToken>::Err(
                MakeCommError(axon::core::StatusCode::kInternalError));
        }

        bool need_attach_channel = false;
        {
            axon::osal::WriteLockGuard guard(route_lock_);
            if (!running_.load(std::memory_order_acquire)) {
                return axon::core::Result<SubscriptionToken>::Err(
                    MakeCommError(axon::core::StatusCode::kUnavailable));
            }
            const auto existing = topic_routes_.find(topic_str);
            const bool need_new_channel =
                (existing == topic_routes_.end() || !existing->second.channel_attached);
            if (need_new_channel && IsInTransportThread()) {
                // kInline 回调运行在 axon_iox_rx 通知遍历中，无法同步绑定新 WaitSet 通道；
                // 明确返回 kInvalidArgument，杜绝异步 attach 失败对调用方不可见。
                return axon::core::Result<SubscriptionToken>::Err(
                    MakeCommError(axon::core::StatusCode::kInvalidArgument));
            }
            if (existing == topic_routes_.end() &&
                topic_routes_.size() >= kMaxIceoryxSubChannels) {
                return axon::core::Result<SubscriptionToken>::Err(
                    MakeCommError(axon::core::StatusCode::kBufferTooSmall));
            }
            try {
                auto& group = topic_routes_[topic_str];
                if (group.routes.size() >= config_.max_subscribers_per_topic) {
                    if (group.routes.empty()) {
                        topic_routes_.erase(topic_str);
                    }
                    return axon::core::Result<SubscriptionToken>::Err(
                        MakeCommError(axon::core::StatusCode::kBufferTooSmall));
                }
                need_attach_channel = !group.channel_attached;
                group.routes.push_back(entry);
                token_index_.emplace(token, entry);
            } catch (const std::bad_alloc&) {
                auto it = topic_routes_.find(topic_str);
                if (it != topic_routes_.end() && !it->second.routes.empty() &&
                    it->second.routes.back() == entry) {
                    it->second.routes.pop_back();
                    if (it->second.routes.empty()) {
                        topic_routes_.erase(it);
                    }
                }
                return axon::core::Result<SubscriptionToken>::Err(
                    MakeCommError(axon::core::StatusCode::kInternalError));
            }
        }

        // 释放全部锁后再同步等待通道绑定就绪（绝不持锁等待 rx 线程，杜绝与 kInline 回调互锁）
        if (need_attach_channel) {
            auto attach_res = SendRxCommand(RxCommand::Kind::kAttach, entry->topic, true);
            if (!attach_res.HasValue()) {
                axon::osal::WriteLockGuard guard(route_lock_);
                token_index_.erase(token);
                auto it = topic_routes_.find(entry->topic);
                if (it != topic_routes_.end()) {
                    auto& vec = it->second.routes;
                    for (auto vit = vec.begin(); vit != vec.end(); ++vit) {
                        if (*vit == entry) {
                            vec.erase(vit);
                            break;
                        }
                    }
                    if (vec.empty()) {
                        topic_routes_.erase(it);
                    }
                }
                return axon::core::Result<SubscriptionToken>::Err(attach_res.Error());
            }
        }

        return axon::core::Result<SubscriptionToken>::Ok(token);
    }

    /**
     * @brief 退订指定句柄并同步等待在途回调排空；该主题无剩余订阅者时解绑 Iceoryx 订阅通道。
     *
     * @param token 订阅时返回的句柄。
     * @return 成功返回 `Result<void>::Ok()`；句柄不存在返回 `kNotFound`。
     */
    [[nodiscard]] axon::core::Result<void> Unsubscribe(
        SubscriptionToken token) noexcept override {
        if (token == kInvalidToken) {
            return axon::core::Result<void>::Err(MakeCommError(axon::core::StatusCode::kNotFound));
        }

        std::shared_ptr<SubRouteEntry> entry{};
        bool need_detach = false;
        {
            axon::osal::WriteLockGuard guard(route_lock_);
            const auto it = token_index_.find(token);
            if (it == token_index_.end()) {
                return axon::core::Result<void>::Err(
                    MakeCommError(axon::core::StatusCode::kNotFound));
            }
            entry = it->second;
            token_index_.erase(it);
            entry->active.store(false, std::memory_order_release);

            const auto rit = topic_routes_.find(entry->topic);
            if (rit != topic_routes_.end()) {
                auto& vec = rit->second.routes;
                for (auto vit = vec.begin(); vit != vec.end(); ++vit) {
                    if (*vit == entry) {
                        vec.erase(vit);
                        break;
                    }
                }
                if (vec.empty()) {
                    topic_routes_.erase(rit);
                    need_detach = true;
                }
            }
        }

        if (need_detach && running_.load(std::memory_order_acquire)) {
            // 绝不持锁等待 rx 线程；在接收线程内重入时投递非阻塞 kDetach，下一拍统一安全解绑
            const bool wait_reply = !IsInTransportThread();
            const auto detach_res =
                SendRxCommand(RxCommand::Kind::kDetach, entry->topic, wait_reply);
            if (!detach_res.HasValue()) {
                // 停机并发下 detach 可能被拒绝，后续 Stop() 会统一释放全部订阅通道
            }
        }

        WaitRouteDrain(*entry);
        return axon::core::Result<void>::Ok();
    }

    /**
     * @brief 获取传输层原子统计指标快照。
     *
     * @return `CommMetrics` 值拷贝快照。
     */
    [[nodiscard]] CommMetrics SnapshotMetrics() const noexcept override {
        CommMetrics out{};
        out.tx_frames = counters_.tx_frames.load(std::memory_order_relaxed);
        out.rx_frames = counters_.rx_frames.load(std::memory_order_relaxed);
        out.tx_bytes = counters_.tx_bytes.load(std::memory_order_relaxed);
        out.rx_bytes = counters_.rx_bytes.load(std::memory_order_relaxed);
        out.loan_failures = counters_.loan_failures.load(std::memory_order_relaxed);
        out.lease_pool_exhausted = counters_.lease_pool_exhausted.load(std::memory_order_relaxed);
        out.dispatch_pool_exhausted =
            counters_.dispatch_pool_exhausted.load(std::memory_order_relaxed);
        out.executor_rejected = counters_.executor_rejected.load(std::memory_order_relaxed);
        out.header_decode_errors = counters_.header_decode_errors.load(std::memory_order_relaxed);
        out.flow_control_triggered =
            counters_.flow_control_triggered.load(std::memory_order_relaxed);
        out.dropped_frames = counters_.TotalDroppedFrames();

        std::shared_ptr<RxAsyncPools> pools_ref{};
        {
            axon::osal::LockGuard<axon::osal::Mutex> guard(lifecycle_mutex_);
            pools_ref = rx_pools_;
        }
        if (pools_ref != nullptr) {
            out.lease_pool_in_use = pools_ref->lease_in_use.load(std::memory_order_relaxed);
            out.lease_pool_high_watermark =
                pools_ref->lease_high_watermark.load(std::memory_order_relaxed);
            out.lease_pool_capacity = static_cast<std::uint32_t>(pools_ref->lease_capacity);
            out.dispatch_pool_in_use = pools_ref->dispatch_in_use.load(std::memory_order_relaxed);
            out.dispatch_pool_high_watermark =
                pools_ref->dispatch_high_watermark.load(std::memory_order_relaxed);
            out.dispatch_pool_capacity = static_cast<std::uint32_t>(pools_ref->dispatch_capacity);
        }
        return out;
    }

private:
    /**
     * @brief 判断当前调用线程是否为本后端托管的回调线程（按具体 `RxAsyncPools` 精确识别）。
     *
     * @return 若当前线程正在执行本后端派发的回调或位于其绑定的 EventLoop/ThreadPool 返回 `true`。
     */
    [[nodiscard]] bool IsOnCallbackThread() const noexcept {
        const RxAsyncPools* my_pools = active_pools_ptr_.load(std::memory_order_acquire);
        if (my_pools != nullptr && IsOnOwnPoolsThread(my_pools)) {
            return true;
        }
        if (loop_ != nullptr && loop_->IsInLoopThread()) {
            return true;
        }
        if (pool_ != nullptr && pool_->IsInWorkerThread()) {
            return true;
        }
        return false;
    }

    /**
     * @brief 锁外向已注册的链路状态监听器分发状态变更事件。
     *
     * @param next 新的 `EndpointState` 状态值。
     */
    void NotifyState(EndpointState next) noexcept {
        std::shared_ptr<const TransportStateCallback> listener{};
        {
            axon::osal::LockGuard<axon::osal::Mutex> guard(state_listener_mutex_);
            listener = state_listener_;
        }
        if (listener != nullptr && *listener) {
            try {
                (*listener)(next);
            } catch (...) {
                // 隔离用户状态回调异常
            }
        }
    }

    /**
     * @brief 触发 `WaitSet` 绑定的 `UserTrigger`，立刻唤醒处于阻塞态的 `axon_iox_rx` 线程。
     */
    void TriggerRxWakeup() noexcept {
        axon::osal::LockGuard<axon::osal::Mutex> guard(wake_mutex_);
        if (wake_trigger_ != nullptr) {
            wake_trigger_->trigger();
        }
    }

    /**
     * @brief 向 `axon_iox_rx` 线程投递一条 `WaitSet` 绑定/解绑指令（可选同步等待完成）。
     *
     * @param kind 指令类型（`kAttach` 或 `kDetach`）。
     * @param topic 目标主题名（零拷贝引用自已持有的字符串）。
     * @param wait_reply `true` 表示阻塞等待 `RxLoop` 处理完毕，`false` 表示异步非阻塞入队。
     * @return 成功返回 `Result<void>::Ok()`；停机或 Iceoryx 绑定失败返回对应 `ErrorCode`。
     */
    [[nodiscard]] axon::core::Result<void> SendRxCommand(RxCommand::Kind kind,
                                                         const std::string& topic,
                                                         bool wait_reply) noexcept {
        if (wait_reply && IsInTransportThread()) {
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kInvalidArgument));
        }
        std::shared_ptr<RxCommand> cmd{};
        try {
            cmd = std::make_shared<RxCommand>();
            cmd->kind = kind;
            cmd->wait_reply = wait_reply;
            cmd->topic = topic;
        } catch (const std::bad_alloc&) {
            return axon::core::Result<void>::Err(
                MakeCommError(axon::core::StatusCode::kInternalError));
        }

        {
            axon::osal::LockGuard<axon::osal::Mutex> guard(cmd_mutex_);
            if (stop_requested_.load(std::memory_order_acquire) || !rx_loop_accepting_cmds_) {
                return axon::core::Result<void>::Err(
                    MakeCommError(axon::core::StatusCode::kUnavailable));
            }
            try {
                cmd_queue_.push_back(cmd);
            } catch (const std::bad_alloc&) {
                return axon::core::Result<void>::Err(
                    MakeCommError(axon::core::StatusCode::kInternalError));
            }
        }
        TriggerRxWakeup();

        if (!wait_reply) {
            return axon::core::Result<void>::Ok();
        }

        constexpr std::int64_t kRxCommandTimeoutNs = 5000LL * 1000000LL;
        axon::osal::UniqueLock lock(cmd->mutex);
        const bool completed =
            cmd->cv.WaitFor(lock, axon::osal::Nanoseconds(kRxCommandTimeoutNs),
                            [&cmd]() noexcept { return cmd->done; });
        if (!completed) {
            return axon::core::Result<void>::Err(MakeCommError(axon::core::StatusCode::kTimeout));
        }
        if (!cmd->ok) {
            return axon::core::Result<void>::Err(cmd->result_error);
        }
        return axon::core::Result<void>::Ok();
    }

    /**
     * @brief 按主题查找对应的 Per-Topic 配置覆盖项（未配置时返回 `nullptr`）。
     *
     * @param topic 目标逻辑主题视图。
     * @return 命中返回只读指针，未配置返回 `nullptr`。
     */
    [[nodiscard]] const IceoryxTopicConfig* FindTopicOverride(
        std::string_view topic) const noexcept {
        for (const auto& ov : config_.topic_overrides) {
            if (ov.topic == topic) {
                return &ov;
            }
        }
        return nullptr;
    }

    /**
     * @brief 结合全局配置与 Per-Topic 覆盖项构造 Iceoryx 发布者选项。
     *
     * @param topic 目标发布主题视图。
     * @return 已填入历史深度与慢消费者背压策略的 `iox::popo::PublisherOptions`。
     */
    [[nodiscard]] iox::popo::PublisherOptions BuildPublisherOptions(
        std::string_view topic) const noexcept {
        iox::popo::PublisherOptions opts{};
        const IceoryxTopicConfig* ov = FindTopicOverride(topic);
        opts.historyCapacity = (ov != nullptr && ov->override_history_capacity)
                                   ? ov->history_capacity
                                   : config_.history_capacity;
        const IceoryxConsumerTooSlowPolicy slow_policy =
            (ov != nullptr && ov->override_consumer_too_slow_policy)
                ? ov->consumer_too_slow_policy
                : config_.consumer_too_slow_policy;
        opts.subscriberTooSlowPolicy = ToIoxConsumerTooSlowPolicy(slow_policy);
        return opts;
    }

    /**
     * @brief 结合全局配置与 Per-Topic 覆盖项构造 Iceoryx 订阅者选项。
     *
     * @param topic 目标订阅主题视图。
     * @return 已填入队列容量、历史请求与队列满背压策略的 `iox::popo::SubscriberOptions`。
     */
    [[nodiscard]] iox::popo::SubscriberOptions BuildSubscriberOptions(
        std::string_view topic) const noexcept {
        iox::popo::SubscriberOptions opts{};
        const IceoryxTopicConfig* ov = FindTopicOverride(topic);
        opts.queueCapacity = (ov != nullptr && ov->override_subscriber_queue_capacity)
                                 ? ov->subscriber_queue_capacity
                                 : config_.subscriber_queue_capacity;
        opts.historyRequest = (ov != nullptr && ov->override_history_request)
                                  ? ov->history_request
                                  : config_.history_request;
        const IceoryxQueueFullPolicy full_policy =
            (ov != nullptr && ov->override_queue_full_policy) ? ov->queue_full_policy
                                                              : config_.queue_full_policy;
        opts.queueFullPolicy = ToIoxQueueFullPolicy(full_policy);
        return opts;
    }

    /**
     * @brief 在 `Start()` 期为声明了 `prewarm_publisher` 的主题提前创建并钉住发布通道。
     *
     * @return 全部预热成功返回 `Result<void>::Ok()`；创建失败返回 `kInternalError`。
     */
    [[nodiscard]] axon::core::Result<void> PrewarmPublishers() noexcept {
        axon::osal::WriteLockGuard guard(pub_cache_lock_);
        for (const auto& ov : config_.topic_overrides) {
            if (!ov.prewarm_publisher) {
                continue;
            }
            const std::uint64_t hash64 = ComputeEndpointHash(ov.topic);
            bool already_cached = false;
            const auto bit = pub_buckets_.find(hash64);
            if (bit != pub_buckets_.end()) {
                for (const auto& ch : bit->second) {
                    if (ch != nullptr && ch->topic == ov.topic) {
                        ch->pinned_prewarm = true;
                        already_cached = true;
                        break;
                    }
                }
            }
            if (already_cached) {
                continue;
            }
            try {
                const auto desc =
                    MakeServiceDescription(config_.service_name, config_.instance_name, ov.topic);
                const iox::popo::PublisherOptions opts = BuildPublisherOptions(ov.topic);
                auto ch = std::make_shared<PublisherChannel>(this, ov.topic, hash64, desc, opts,
                                                             true);
                pub_buckets_[hash64].push_back(std::move(ch));
                ++pub_cached_count_;
            } catch (const std::bad_alloc&) {
                return axon::core::Result<void>::Err(
                    MakeCommError(axon::core::StatusCode::kInternalError));
            } catch (...) {
                return axon::core::Result<void>::Err(
                    MakeCommError(axon::core::StatusCode::kInternalError));
            }
        }
        return axon::core::Result<void>::Ok();
    }

    /**
     * @brief 在不构造临时 `std::string` 的前提下持读锁按哈希桶核验并取得归属本后端的发布通道。
     *
     * @param topic 目标主题视图。
     * @param owner_ptr 来自 `LoanedBuffer::OwnerPtr()` 的不透明指针（仅做地址相等比对）。
     * @return 匹配本后端且主题一致返回通道强引用，否则返回空指针。
     */
    [[nodiscard]] std::shared_ptr<PublisherChannel> FindOwnedPublisher(
        std::string_view topic, const void* owner_ptr) noexcept {
        const std::uint64_t hash64 = ComputeEndpointHash(topic);
        axon::osal::ReadLockGuard guard(pub_cache_lock_);
        const auto bit = pub_buckets_.find(hash64);
        if (bit == pub_buckets_.end()) {
            return nullptr;
        }
        for (const auto& ch : bit->second) {
            if (ch != nullptr && static_cast<const void*>(ch.get()) == owner_ptr &&
                ch->owner_transport == static_cast<const void*>(this) && ch->topic == topic) {
                return ch;
            }
        }
        return nullptr;
    }

    /**
     * @brief 查找或懒创建目标主题的 `PublisherChannel` 并预钉 `in_flight_loans`（稳态读锁零堆）。
     *
     * @param topic 目标发布主题名称视图。
     * @return 成功返回已钉住的 `PublisherChannel` 强引用；停机返回 `kUnavailable`，
     *         池满且全部在途或预热钉住返回 `kBufferTooSmall`，内存不足返回 `kInternalError`。
     */
    [[nodiscard]] axon::core::Result<std::shared_ptr<PublisherChannel>> AcquirePinnedPublisher(
        std::string_view topic) noexcept {
        const std::uint64_t hash64 = ComputeEndpointHash(topic);
        const std::uint64_t tick = pub_lru_clock_.fetch_add(1U, std::memory_order_relaxed) + 1U;

        // 快路径：仅持共享读锁，支持跨主题多写者并发发包零互斥争用
        {
            axon::osal::ReadLockGuard guard(pub_cache_lock_);
            if (pub_cache_stopping_ || !running_.load(std::memory_order_acquire)) {
                return axon::core::Result<std::shared_ptr<PublisherChannel>>::Err(
                    MakeCommError(axon::core::StatusCode::kUnavailable));
            }
            const auto bit = pub_buckets_.find(hash64);
            if (bit != pub_buckets_.end()) {
                for (const auto& ch : bit->second) {
                    if (ch != nullptr && ch->topic == topic) {
                        ch->last_used_tick.store(tick, std::memory_order_relaxed);
                        ch->in_flight_loans.fetch_add(1U, std::memory_order_acq_rel);
                        return axon::core::Result<std::shared_ptr<PublisherChannel>>::Ok(ch);
                    }
                }
            }
        }

        // 慢路径：首次未命中时升级写锁懒创建或按 LRU 淘汰非预热空闲通道
        axon::osal::WriteLockGuard guard(pub_cache_lock_);
        if (pub_cache_stopping_ || !running_.load(std::memory_order_acquire)) {
            return axon::core::Result<std::shared_ptr<PublisherChannel>>::Err(
                MakeCommError(axon::core::StatusCode::kUnavailable));
        }

        const auto bit = pub_buckets_.find(hash64);
        if (bit != pub_buckets_.end()) {
            for (const auto& ch : bit->second) {
                if (ch != nullptr && ch->topic == topic) {
                    ch->last_used_tick.store(tick, std::memory_order_relaxed);
                    ch->in_flight_loans.fetch_add(1U, std::memory_order_acq_rel);
                    return axon::core::Result<std::shared_ptr<PublisherChannel>>::Ok(ch);
                }
            }
        }

        if (pub_cached_count_ >= config_.max_cached_publishers) {
            auto victim_bucket = pub_buckets_.end();
            std::size_t victim_pos = 0U;
            std::uint64_t oldest_tick = std::numeric_limits<std::uint64_t>::max();
            for (auto b_it = pub_buckets_.begin(); b_it != pub_buckets_.end(); ++b_it) {
                const auto& vec = b_it->second;
                for (std::size_t i = 0U; i < vec.size(); ++i) {
                    const auto& candidate = vec[i];
                    if (candidate != nullptr && !candidate->pinned_prewarm &&
                        candidate->in_flight_loans.load(std::memory_order_acquire) == 0U) {
                        const std::uint64_t t =
                            candidate->last_used_tick.load(std::memory_order_relaxed);
                        if (t < oldest_tick) {
                            oldest_tick = t;
                            victim_bucket = b_it;
                            victim_pos = i;
                        }
                    }
                }
            }
            if (victim_bucket == pub_buckets_.end()) {
                return axon::core::Result<std::shared_ptr<PublisherChannel>>::Err(
                    MakeCommError(axon::core::StatusCode::kBufferTooSmall));
            }
            auto& vec = victim_bucket->second;
            vec.erase(vec.begin() + static_cast<std::ptrdiff_t>(victim_pos));
            if (vec.empty()) {
                pub_buckets_.erase(victim_bucket);
            }
            --pub_cached_count_;
        }

        try {
            std::string key(topic);
            const auto desc =
                MakeServiceDescription(config_.service_name, config_.instance_name, key);
            const iox::popo::PublisherOptions opts = BuildPublisherOptions(key);
            auto ch = std::make_shared<PublisherChannel>(this, std::move(key), hash64, desc, opts);
            ch->last_used_tick.store(tick, std::memory_order_relaxed);
            ch->in_flight_loans.fetch_add(1U, std::memory_order_acq_rel);
            pub_buckets_[hash64].push_back(ch);
            ++pub_cached_count_;
            return axon::core::Result<std::shared_ptr<PublisherChannel>>::Ok(std::move(ch));
        } catch (const std::bad_alloc&) {
            return axon::core::Result<std::shared_ptr<PublisherChannel>>::Err(
                MakeCommError(axon::core::StatusCode::kInternalError));
        } catch (...) {
            return axon::core::Result<std::shared_ptr<PublisherChannel>>::Err(
                MakeCommError(axon::core::StatusCode::kInternalError));
        }
    }

    /**
     * @brief 等待单个订阅路由条目的全部在途回调退出（支持同线程嵌套自重入精确扣减防死锁）。
     *
     * @param route 待排空的订阅路由条目引用。
     */
    static void WaitRouteDrain(SubRouteEntry& route) noexcept {
        const std::size_t self_count = CountOwnRouteInflight(static_cast<const void*>(&route));
        axon::osal::UniqueLock lock(route.inflight_mutex);
        route.drain_cv.Wait(lock, [&route, self_count]() noexcept {
            return route.inflight <= self_count;
        });
    }

    /**
     * @brief 解析从 Iceoryx 订阅通道取出的共享内存只读样本并向匹配的本地订阅者零堆零拷贝扇出。
     *
     * @param ch 来源订阅通道。
     * @param raw_chunk Iceoryx `take()` 返回的只读共享内存样本首地址。
     * @param pools 本次生命周期持有的预分配零堆异步池。
     * @param matched 接收线程复用预分配路由快照容器（容量 `>= max_subscribers_per_topic`）。
     */
    void DispatchSample(const std::shared_ptr<SubChannel>& ch, const void* raw_chunk,
                        const std::shared_ptr<RxAsyncPools>& pools,
                        std::vector<std::shared_ptr<SubRouteEntry>>& matched) noexcept {
        if (ch == nullptr || raw_chunk == nullptr) {
            return;
        }

        // 默认由栈上守卫持有样本；仅当成功移交异步租约池后才置空，保证任何早退路径零泄漏
        const void* owned_chunk = raw_chunk;
        struct StackChunkGuard {
            SubChannel* channel{nullptr};
            const void*& chunk_ref;
            ~StackChunkGuard() noexcept {
                if (channel != nullptr && chunk_ref != nullptr) {
                    channel->ReleaseSample(chunk_ref);
                    chunk_ref = nullptr;
                }
            }
        } chunk_guard{ch.get(), owned_chunk};

        const auto* chunk_hdr = iox::mepoo::ChunkHeader::fromUserPayload(raw_chunk);
        if (chunk_hdr == nullptr) {
            counters_.header_decode_errors.fetch_add(1U, std::memory_order_relaxed);
            return;
        }
        const std::size_t total_bytes = static_cast<std::size_t>(chunk_hdr->userPayloadSize());
        if (total_bytes < kFrameHeaderSize) {
            counters_.header_decode_errors.fetch_add(1U, std::memory_order_relaxed);
            return;
        }

        const auto* bytes = static_cast<const std::uint8_t*>(raw_chunk);
        FrameHeader header{};
        const auto hdr_res =
            DecodeFrameHeader(axon::core::ConstByteSpan(bytes, kFrameHeaderSize), header);
        if (!hdr_res.HasValue()) {
            counters_.header_decode_errors.fetch_add(1U, std::memory_order_relaxed);
            return;
        }
        const std::size_t payload_bytes = static_cast<std::size_t>(header.payload_size);
        if (payload_bytes > kMaxFramePayloadSize ||
            total_bytes < (kFrameHeaderSize + payload_bytes)) {
            counters_.header_decode_errors.fetch_add(1U, std::memory_order_relaxed);
            return;
        }

        counters_.rx_frames.fetch_add(1U, std::memory_order_relaxed);
        counters_.rx_bytes.fetch_add(payload_bytes, std::memory_order_relaxed);

        const bool pool_ready = (pool_ != nullptr && pool_->IsRunning());
        const bool loop_ready = (loop_ != nullptr && loop_->IsRunning());
        auto is_async_route = [pool_ready, loop_ready, &pools](const SubRouteEntry& r) noexcept {
            if (r.dispatch_mode == DispatchMode::kInline || pools == nullptr) {
                return false;
            }
            if (r.dispatch_mode == DispatchMode::kThreadPool && pool_ready) {
                return true;
            }
            return loop_ready;
        };

        matched.clear();
        std::uint32_t async_count = 0U;
        {
            axon::osal::ReadLockGuard guard(route_lock_);
            const auto it = topic_routes_.find(ch->topic);
            if (it != topic_routes_.end()) {
                for (const auto& route : it->second.routes) {
                    if (route != nullptr && route->active.load(std::memory_order_acquire)) {
                        if (matched.size() >= matched.capacity()) {
                            break;
                        }
                        if (is_async_route(*route)) {
                            ++async_count;
                        }
                        matched.push_back(route);
                    }
                }
            }
        }
        if (matched.empty()) {
            return;
        }

        const axon::core::ConstByteSpan payload_span =
            payload_bytes == 0U
                ? axon::core::ConstByteSpan{}
                : axon::core::ConstByteSpan(bytes + kFrameHeaderSize, payload_bytes);
        FrameView view{};
        view.header = header;
        view.payload = payload_span;

        // 单帧总背压等待预算 + 首次超时即终止本帧后续阻塞，杜绝多订阅者乘法放大阻塞 RxLoop
        const bool allow_block =
            (pools != nullptr && pools->overflow_policy == PoolOverflowPolicy::kBlockWithTimeout &&
             pools->overflow_timeout.count() > 0LL);
        const std::uint64_t frame_deadline_ns =
            allow_block ? (axon::osal::MonotonicNowNs() +
                           static_cast<std::uint64_t>(pools->overflow_timeout.count()))
                        : 0U;
        bool frame_wait_exhausted = !allow_block;
        auto remaining_wait_budget = [&]() noexcept -> axon::osal::Nanoseconds {
            if (frame_wait_exhausted) {
                return axon::osal::Nanoseconds(0);
            }
            const std::uint64_t now_ns = axon::osal::MonotonicNowNs();
            if (now_ns >= frame_deadline_ns) {
                frame_wait_exhausted = true;
                return axon::osal::Nanoseconds(0);
            }
            return axon::osal::Nanoseconds(static_cast<std::int64_t>(frame_deadline_ns - now_ns));
        };

        std::uint32_t lease_idx = kInvalidPoolIdx;
        bool lease_woken_by_stop = false;
        if (async_count > 0U && pools != nullptr) {
            bool lease_fc_hit = false;
            // +1 引用确保在下方同步 kInline 回调执行期间样本不会被异步线程提前释放
            lease_idx = pools->AcquireLease(ch, raw_chunk, async_count + 1U,
                                            remaining_wait_budget(), lease_fc_hit,
                                            lease_woken_by_stop);
            if (lease_fc_hit) {
                counters_.flow_control_triggered.fetch_add(1U, std::memory_order_relaxed);
            }
            if (lease_idx != kInvalidPoolIdx) {
                owned_chunk = nullptr;
            } else {
                frame_wait_exhausted = true;
            }
        }

        for (std::size_t i = 0U; i < matched.size(); ++i) {
            const auto& route = matched[i];
            if (!is_async_route(*route)) {
                InvokeSubRoute(route, view);
                continue;
            }
            if (lease_idx == kInvalidPoolIdx) {
                if (!lease_woken_by_stop) {
                    counters_.lease_pool_exhausted.fetch_add(1U, std::memory_order_relaxed);
                }
                continue;
            }

            bool dispatch_fc_hit = false;
            bool dispatch_woken_by_stop = false;
            RxDispatchSlot* slot = pools->AcquireDispatchSlot(
                remaining_wait_budget(), dispatch_fc_hit, dispatch_woken_by_stop);
            if (dispatch_fc_hit) {
                counters_.flow_control_triggered.fetch_add(1U, std::memory_order_relaxed);
            }
            if (slot == nullptr) {
                frame_wait_exhausted = true;
                pools->ReleaseLease(lease_idx);
                if (!dispatch_woken_by_stop) {
                    counters_.dispatch_pool_exhausted.fetch_add(1U, std::memory_order_relaxed);
                }
                continue;
            }
            const std::uint32_t slot_idx = slot->pool_index;
            pools->dispatch_pool_owners[slot_idx] = pools;
            pools->dispatch_route_owners[slot_idx] = route;
            slot->pools_raw = pools.get();
            slot->frame = view;
            slot->lease_index = lease_idx;

            pools->OnTaskEnqueued();
            auto task = [slot]() noexcept { ExecuteDispatchSlot(slot); };
            static_assert(sizeof(task) <= sizeof(void*) * 2U,
                          "Iceoryx async dispatch task must fit in std::function SBO");
            static_assert(std::is_trivially_copyable_v<decltype(task)>,
                          "Iceoryx async dispatch task must be trivially copyable for SBO");

            bool dispatched = false;
            if (route->dispatch_mode == DispatchMode::kThreadPool && pool_ready) {
                dispatched = pool_->Submit(std::move(task)).HasValue();
            } else if (loop_ready) {
                dispatched = loop_->Post(std::move(task)).HasValue();
            }
            if (!dispatched) {
                pools->dispatch_pool_owners[slot_idx].reset();
                pools->dispatch_route_owners[slot_idx].reset();
                slot->pools_raw = nullptr;
                slot->frame = FrameView{};
                slot->lease_index = kInvalidPoolIdx;
                pools->ReleaseLease(lease_idx);
                pools->ReturnDispatchSlot(slot_idx);
                pools->OnTaskCompleted();
                counters_.executor_rejected.fetch_add(1U, std::memory_order_relaxed);
            }
        }
        matched.clear();

        if (lease_idx != kInvalidPoolIdx && pools != nullptr) {
            // 释放本地 +1 保护引用；全部异步回调完成后将自动归还 Iceoryx 样本
            pools->ReleaseLease(lease_idx);
        }
    }

    /**
     * @brief 专用 `axon_iox_rx` 事件驱动阻塞线程（0% 空闲 CPU，独占 `WaitSet` 与命令处理）。
     */
    void RxLoop() noexcept {
        g_active_rx_transport = static_cast<const void*>(this);

        std::shared_ptr<RxAsyncPools> local_pools{};
        {
            axon::osal::LockGuard<axon::osal::Mutex> guard(lifecycle_mutex_);
            local_pools = rx_pools_;
        }

        std::unique_ptr<iox::popo::WaitSet<>> wait_set{};
        std::unique_ptr<iox::popo::UserTrigger> local_trigger{};
        bool init_ok = false;
        try {
            wait_set = std::make_unique<iox::popo::WaitSet<>>();
            local_trigger = std::make_unique<iox::popo::UserTrigger>();
            const auto att = wait_set->attachEvent(*local_trigger, kWakeTriggerEventId);
            init_ok = !att.has_error();
        } catch (...) {
            init_ok = false;
        }

        if (init_ok) {
            {
                axon::osal::LockGuard<axon::osal::Mutex> guard(wake_mutex_);
                wake_trigger_ = local_trigger.get();
            }
            {
                axon::osal::LockGuard<axon::osal::Mutex> guard(cmd_mutex_);
                rx_loop_accepting_cmds_ = true;
            }
        }

        {
            axon::osal::LockGuard<axon::osal::Mutex> guard(lifecycle_mutex_);
            rx_init_ok_ = init_ok;
            rx_ready_ = true;
        }
        rx_start_cv_.NotifyAll();

        if (!init_ok) {
            g_active_rx_transport = nullptr;
            return;
        }

        std::unordered_map<std::string, std::shared_ptr<SubChannel>> channels_by_topic{};
        std::unordered_map<std::uint64_t, std::shared_ptr<SubChannel>> channels_by_id{};
        std::uint64_t next_ws_id = 1U;

        auto complete_cmd = [](const std::shared_ptr<RxCommand>& cmd, bool ok,
                               axon::core::ErrorCode err) noexcept {
            if (!cmd->wait_reply) {
                return;
            }
            {
                axon::osal::LockGuard<axon::osal::Mutex> guard(cmd->mutex);
                cmd->ok = ok;
                cmd->result_error = err;
                cmd->done = true;
            }
            cmd->cv.NotifyAll();
        };

        std::vector<std::shared_ptr<RxCommand>> local_cmds{};
        try {
            local_cmds.reserve(16U);
        } catch (...) {
            // 预留失败不影响正确性
        }

        auto process_commands = [&]() noexcept {
            local_cmds.clear();
            {
                axon::osal::LockGuard<axon::osal::Mutex> guard(cmd_mutex_);
                if (cmd_queue_.empty()) {
                    return;
                }
                local_cmds.swap(cmd_queue_);
            }
            for (auto& cmd : local_cmds) {
                if (cmd == nullptr) {
                    continue;
                }
                if (stop_requested_.load(std::memory_order_acquire)) {
                    complete_cmd(cmd, false, MakeCommError(axon::core::StatusCode::kUnavailable));
                    continue;
                }
                if (cmd->kind == RxCommand::Kind::kAttach) {
                    // 复核当前是否仍有活跃订阅者（防并发退订后滞后 attach 造成空挂通道）
                    bool still_needed = false;
                    {
                        axon::osal::ReadLockGuard rguard(route_lock_);
                        const auto rit = topic_routes_.find(cmd->topic);
                        still_needed = (rit != topic_routes_.end() && !rit->second.routes.empty());
                    }
                    if (!still_needed) {
                        complete_cmd(cmd, true, {});
                        continue;
                    }
                    if (channels_by_topic.find(cmd->topic) != channels_by_topic.end()) {
                        {
                            axon::osal::WriteLockGuard wguard(route_lock_);
                            const auto rit = topic_routes_.find(cmd->topic);
                            if (rit != topic_routes_.end()) {
                                rit->second.channel_attached = true;
                            }
                        }
                        complete_cmd(cmd, true, {});
                        continue;
                    }
                    if (channels_by_topic.size() >= kMaxIceoryxSubChannels) {
                        complete_cmd(cmd, false,
                                     MakeCommError(axon::core::StatusCode::kBufferTooSmall));
                        continue;
                    }
                    std::shared_ptr<SubChannel> ch{};
                    bool attached_ws = false;
                    bool topic_inserted = false;
                    try {
                        const auto desc = MakeServiceDescription(
                            config_.service_name, config_.instance_name, cmd->topic);
                        const iox::popo::SubscriberOptions opts =
                            BuildSubscriberOptions(cmd->topic);
                        const std::uint64_t ws_id = next_ws_id++;
                        ch = std::make_shared<SubChannel>(cmd->topic, ws_id, desc, opts);
                        const auto att = wait_set->attachState(
                            ch->subscriber, iox::popo::SubscriberState::HAS_DATA, ws_id);
                        if (att.has_error()) {
                            complete_cmd(cmd, false,
                                         MakeCommError(axon::core::StatusCode::kBufferTooSmall));
                            continue;
                        }
                        attached_ws = true;
                        channels_by_topic.emplace(cmd->topic, ch);
                        topic_inserted = true;
                        channels_by_id.emplace(ws_id, ch);
                        {
                            axon::osal::WriteLockGuard wguard(route_lock_);
                            const auto rit = topic_routes_.find(cmd->topic);
                            if (rit != topic_routes_.end()) {
                                rit->second.channel_attached = true;
                            }
                        }
                        complete_cmd(cmd, true, {});
                    } catch (const std::bad_alloc&) {
                        if (topic_inserted) {
                            channels_by_topic.erase(cmd->topic);
                        }
                        if (attached_ws && ch != nullptr) {
                            wait_set->detachState(ch->subscriber,
                                                  iox::popo::SubscriberState::HAS_DATA);
                        }
                        complete_cmd(cmd, false,
                                     MakeCommError(axon::core::StatusCode::kInternalError));
                    } catch (...) {
                        if (topic_inserted) {
                            channels_by_topic.erase(cmd->topic);
                        }
                        if (attached_ws && ch != nullptr) {
                            wait_set->detachState(ch->subscriber,
                                                  iox::popo::SubscriberState::HAS_DATA);
                        }
                        complete_cmd(cmd, false,
                                     MakeCommError(axon::core::StatusCode::kInternalError));
                    }
                } else {
                    // 解绑前在 route_lock_ 写锁下复核该主题确实无活跃订阅者，防并发重订阅误杀
                    bool still_subscribed = false;
                    {
                        axon::osal::WriteLockGuard wguard(route_lock_);
                        const auto rit = topic_routes_.find(cmd->topic);
                        still_subscribed =
                            (rit != topic_routes_.end() && !rit->second.routes.empty());
                        if (still_subscribed &&
                            channels_by_topic.find(cmd->topic) != channels_by_topic.end()) {
                            rit->second.channel_attached = true;
                        }
                    }
                    if (!still_subscribed) {
                        const auto it = channels_by_topic.find(cmd->topic);
                        if (it != channels_by_topic.end()) {
                            auto ch = it->second;
                            wait_set->detachState(ch->subscriber,
                                                  iox::popo::SubscriberState::HAS_DATA);
                            channels_by_id.erase(ch->waitset_id);
                            channels_by_topic.erase(it);
                        }
                    }
                    complete_cmd(cmd, true, {});
                }
            }
            local_cmds.clear();
        };

        std::uint32_t effective_timeout_ms = config_.poll_timeout_ms;
        if (config_.roudi_health_check_interval_ms > 0U &&
            (effective_timeout_ms == 0U ||
             config_.roudi_health_check_interval_ms < effective_timeout_ms)) {
            effective_timeout_ms = config_.roudi_health_check_interval_ms;
        }
        const bool use_timed_wait = (effective_timeout_ms > 0U);
        const auto wait_timeout = iox::units::Duration::fromMilliseconds(
            static_cast<std::uint64_t>(effective_timeout_ms));
        const std::uint64_t health_interval_ns =
            static_cast<std::uint64_t>(config_.roudi_health_check_interval_ms) * 1000000ULL;
        std::uint64_t last_health_check_ns = axon::osal::MonotonicNowNs();

        // 检测到 RouDi 失活（连续 3 次探活失败去抖，防偶发抖动永久闭锁）或代际变更（立即闭锁）
        // 时置位进程级失联标志并单向迁移至 kDegraded 上报；须重启业务进程恢复。
        constexpr std::uint32_t kDegradedDebounceThreshold = 3U;
        std::uint32_t consecutive_health_failures = 0U;
        auto check_roudi_health = [&]() noexcept {
            if (health_interval_ns == 0U || stop_requested_.load(std::memory_order_acquire)) {
                return;
            }
            const std::uint64_t now_ns = axon::osal::MonotonicNowNs();
            if (now_ns < last_health_check_ns ||
                (now_ns - last_health_check_ns) < health_interval_ns) {
                return;
            }
            last_health_check_ns = now_ns;
            const bool gen_changed = HasRouDiGenerationChanged();
            const bool reachable = !gen_changed && IsRouDiReachable();
            if (reachable) {
                consecutive_health_failures = 0U;
                return;
            }
            if (!gen_changed) {
                ++consecutive_health_failures;
                if (consecutive_health_failures < kDegradedDebounceThreshold) {
                    return;
                }
            }
            MarkPoshRuntimeLost();
            EndpointState expected = EndpointState::kReady;
            if (state_.compare_exchange_strong(expected, EndpointState::kDegraded,
                                               std::memory_order_acq_rel)) {
                NotifyState(EndpointState::kDegraded);
            }
        };

        while (!stop_requested_.load(std::memory_order_acquire)) {
            process_commands();
            if (stop_requested_.load(std::memory_order_acquire)) {
                break;
            }

            // 默认 poll_timeout_ms == 0 且健康巡检关闭时走纯事件阻塞 wait()（0% 空闲 CPU）
            const auto notifications =
                use_timed_wait ? wait_set->timedWait(wait_timeout) : wait_set->wait();
            bool has_pending_cmd = false;
            const std::uint32_t max_batch = config_.max_batch_per_channel;
            for (const auto* notification : notifications) {
                if (stop_requested_.load(std::memory_order_acquire)) {
                    break;
                }
                if (notification == nullptr) {
                    continue;
                }
                if (notification->doesOriginateFrom(local_trigger.get())) {
                    // 严禁在遍历 notifications 期间变更 WaitSet，仅置标记待循环结束后统一处理
                    has_pending_cmd = true;
                    continue;
                }
                const std::uint64_t ws_id = notification->getNotificationId();
                const auto it = channels_by_id.find(ws_id);
                if (it == channels_by_id.end()) {
                    continue;
                }
                auto ch = it->second;
                std::uint32_t batch_drained = 0U;
                while (!stop_requested_.load(std::memory_order_acquire) &&
                       batch_drained < max_batch) {
                    const void* raw_chunk = ch->TakeSample();
                    if (raw_chunk == nullptr) {
                        break;
                    }
                    ++batch_drained;
                    DispatchSample(ch, raw_chunk, local_pools, rx_matched_buf_);
                }
            }
            if (has_pending_cmd && !stop_requested_.load(std::memory_order_acquire)) {
                process_commands();
            }
            check_roudi_health();
        }

        // 停机收尾：停止接收新命令、拒绝队列残余指令、解绑全部订阅与唤醒触发器
        {
            axon::osal::LockGuard<axon::osal::Mutex> guard(cmd_mutex_);
            rx_loop_accepting_cmds_ = false;
            for (auto& cmd : cmd_queue_) {
                if (cmd != nullptr) {
                    complete_cmd(cmd, false, MakeCommError(axon::core::StatusCode::kUnavailable));
                }
            }
            cmd_queue_.clear();
        }
        {
            axon::osal::LockGuard<axon::osal::Mutex> guard(wake_mutex_);
            wake_trigger_ = nullptr;
        }
        for (auto& kv : channels_by_topic) {
            if (kv.second != nullptr) {
                wait_set->detachState(kv.second->subscriber, iox::popo::SubscriberState::HAS_DATA);
            }
        }
        channels_by_id.clear();
        channels_by_topic.clear();
        wait_set->detachEvent(*local_trigger);
        wait_set->markForDestruction();
        wait_set.reset();
        local_trigger.reset();
        g_active_rx_transport = nullptr;
    }

    IceoryxTransportConfig config_{};
    TransportMode mode_{TransportMode::kGeneral};
    axon::io::EventLoop* loop_{nullptr};
    axon::io::ThreadPool* pool_{nullptr};

    mutable axon::osal::Mutex lifecycle_mutex_{};
    axon::osal::ConditionVariable rx_start_cv_{};
    axon::osal::ConditionVariable stop_cv_{};
    bool starting_{false};
    bool rx_ready_{false};
    bool rx_init_ok_{false};
    std::atomic<bool> running_{false};
    std::atomic<bool> stopping_{false};
    std::atomic<bool> stop_requested_{false};
    std::atomic<EndpointState> state_{EndpointState::kStopped};
    axon::osal::Thread rx_thread_{};

    axon::osal::Mutex wake_mutex_{};
    iox::popo::UserTrigger* wake_trigger_{nullptr};

    axon::osal::Mutex cmd_mutex_{};
    bool rx_loop_accepting_cmds_{false};
    std::vector<std::shared_ptr<RxCommand>> cmd_queue_{};

    axon::osal::RwLock pub_cache_lock_{};
    bool pub_cache_stopping_{false};
    std::atomic<std::uint64_t> pub_lru_clock_{0U};
    std::size_t pub_cached_count_{0U};
    std::unordered_map<std::uint64_t, std::vector<std::shared_ptr<PublisherChannel>>>
        pub_buckets_{};

    axon::osal::RwLock route_lock_{};
    std::atomic<SubscriptionToken> next_token_{1U};
    std::unordered_map<std::string, TopicRouteGroup> topic_routes_{};
    std::unordered_map<SubscriptionToken, std::shared_ptr<SubRouteEntry>> token_index_{};

    axon::osal::Mutex state_listener_mutex_{};
    std::shared_ptr<const TransportStateCallback> state_listener_{};

    IceoryxCounters counters_{};
    std::vector<std::shared_ptr<SubRouteEntry>> rx_matched_buf_{};
    std::shared_ptr<RxAsyncPools> rx_pools_{};
    std::atomic<const RxAsyncPools*> active_pools_ptr_{nullptr};
};

#endif  // defined(AXON_WITH_ICEORYX)

}  // namespace

axon::core::Result<std::unique_ptr<ITransport>> CreateIceoryxTransport(
    const TransportCreateContext& ctx) noexcept {
    const IceoryxTransportConfig default_cfg{};
    const IceoryxTransportConfig& cfg_ref =
        (ctx.iceoryx_config != nullptr) ? *ctx.iceoryx_config : default_cfg;
    if (!ValidateIceoryxConfig(cfg_ref)) {
        return axon::core::Result<std::unique_ptr<ITransport>>::Err(
            MakeCommError(axon::core::StatusCode::kInvalidArgument));
    }

#if defined(AXON_WITH_ICEORYX)
    if (ctx.mode != TransportMode::kGeneral) {
        return axon::core::Result<std::unique_ptr<ITransport>>::Err(
            MakeCommError(axon::core::StatusCode::kInvalidArgument));
    }
    try {
        IceoryxTransportConfig cfg_copy = cfg_ref;
        auto tr =
            std::make_unique<IceoryxTransport>(std::move(cfg_copy), ctx.mode, ctx.loop, ctx.pool);
        return axon::core::Result<std::unique_ptr<ITransport>>::Ok(std::move(tr));
    } catch (const std::bad_alloc&) {
        return axon::core::Result<std::unique_ptr<ITransport>>::Err(
            MakeCommError(axon::core::StatusCode::kInternalError));
    } catch (...) {
        return axon::core::Result<std::unique_ptr<ITransport>>::Err(
            MakeCommError(axon::core::StatusCode::kInternalError));
    }
#else
    return axon::core::Result<std::unique_ptr<ITransport>>::Err(
        MakeCommError(axon::core::StatusCode::kUnavailable));
#endif
}

}  // namespace axon::comm
