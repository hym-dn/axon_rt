/**
 * @file access_control.h
 * @brief 定义 `axon::soa` 服务端访问控制插件接口、授权决策与零堆调用上下文视图。
 *
 * @details **架构定位与安全信任边界**：
 *          - 本文件为 Phase 3 Batch 3A 服务端鉴权钩子抽象，由应用层或 Phase 4 `axon::iam`
 *            实现具体策略，通过 `std::shared_ptr<IServiceAccessController>` 强引用注入
 *            `ServiceSkeleton`；
 *          - 授权作用域**严格覆盖 RPC 方法**（含普通 Method 与后续 Field `__get_`/`__set_`），
 *            不覆盖 Event / OneWay / SD 广播；
 *          - 通用通道模式下 `peer_id` 来自请求载荷前缀（可信域内防误调/权限隔离）；跨域或
 *            不可信网络须由传输层提供认证与加密，或由 IAM 在认证握手与业务载荷中校验凭据；
 *          - `CallContext` 与 `AccessRequest` 均采用非拥有只读视图并保持平凡可拷贝，确保
 *            RPC 热路径全程 **0 次堆内存分配**。
 */

#pragma once

#include <axon/soa/types.h>

#include <cstdint>
#include <string_view>
#include <type_traits>

namespace axon::soa {

/**
 * @brief `IServiceAccessController::Authorize()` 返回的授权裁决结果枚举。
 */
enum class AuthDecision : std::uint8_t {
    kAllow = 0U,         ///< 授权通过，放行至业务 Handler 执行
    kTokenExpired = 1U,  ///< 会话令牌过期，框架短路回复 `kUnauthorized`（401）
    kIllegalToken = 2U,  ///< 缺失或非法令牌，框架短路回复 `kUnauthorized`（401）
    kNoPermission = 3U,  ///< 身份合法但无该方法调用权限，框架短路回复 `kPermissionDenied`（403）
};

/**
 * @brief 传递给服务端业务 Method Handler 的单次调用只读上下文视图（热路径零堆分配）。
 *
 * @details 全部字符串成员均为非拥有 `std::string_view`，指向 `ServiceSkeleton` 内部不可变存储，
 *          供业务审计日志与 IAM 认证握手 Handler 将凭据绑定至 `peer_id` 会话。
 * @warning 生命周期仅限于本次同步 Handler 执行期，禁止跨线程或异步持有内部视图指针。
 */
struct CallContext {
    std::uint64_t peer_id{0U};        ///< 远端 `RpcClient` 跨进程唯一标识（`PeerClientId()`）
    std::uint64_t request_id{0U};     ///< 本次请求 `correlation_id`（仅用于追踪，禁作会话键）
    std::string_view service_name{};  ///< 目标服务逻辑名只读视图
    std::uint16_t instance_id{0U};    ///< 目标服务实例编号
    ServiceVersion version{};         ///< 目标服务接口主次版本号
    std::string_view method_name{};   ///< 目标方法名只读视图（含内部 `__get_`/`__set_`）
};
static_assert(std::is_trivially_copyable_v<CallContext>,
              "CallContext 必须保持平凡可拷贝，确保 RPC 热路径零堆分配");

/**
 * @brief 传递给 `IServiceAccessController::Authorize()` 的只读授权请求视图（热路径零堆分配）。
 *
 * @warning 生命周期仅限于本次同步 `Authorize()` 调用期，禁止跨线程保留内部视图指针。
 */
struct AccessRequest {
    std::uint64_t peer_id{0U};        ///< 远端 `RpcClient` 跨进程唯一标识（可信总线域会话键）
    std::uint64_t request_id{0U};     ///< 本次请求 `correlation_id`（仅用于审计日志）
    std::string_view service_name{};  ///< 目标服务逻辑名只读视图
    std::uint16_t instance_id{0U};    ///< 目标服务实例编号
    ServiceVersion version{};         ///< 目标服务接口主次版本号
    std::string_view method_name{};   ///< 目标方法名只读视图
};
static_assert(std::is_trivially_copyable_v<AccessRequest>,
              "AccessRequest 必须保持平凡可拷贝，确保鉴权热路径零堆分配");

/**
 * @brief 服务端 Method 级访问控制插件纯虚接口（由应用层或 Phase 4 `axon::iam` 实现）。
 *
 * @note `ServiceSkeleton` 统一持有 `std::shared_ptr<IServiceAccessController>`；所有虚方法
 *       必须在多线程并发环境下保持线程安全且 `noexcept`，且不得在其中执行长时间阻塞操作。
 */
class IServiceAccessController {
public:
    /// @brief 虚析构函数，确保通过基类智能指针安全释放派生实现。
    virtual ~IServiceAccessController() noexcept = default;

    /**
     * @brief 判断指定方法是否为认证握手方法。
     *
     * @param method_name 入站 RPC 方法名只读视图。
     * @return 若返回 `true`，框架跳过前置 `Authorize()` 拦截并直接进入业务认证 Handler
     *         （由认证 Handler 校验请求凭据并绑定 `peer_id` 会话）；返回 `false` 则执行鉴权。
     */
    [[nodiscard]] virtual bool IsAuthMethod(std::string_view method_name) const noexcept = 0;

    /**
     * @brief 对非认证握手方法执行前置访问授权裁决。
     *
     * @param req 本次调用的只读授权请求视图（应按 `peer_id` 查询会话，禁止用 `request_id`
     * 建会话）。
     * @return 返回 `AuthDecision` 裁决结果；非 `kAllow` 时框架立即短路回错误码且不执行业务代码。
     */
    [[nodiscard]] virtual AuthDecision Authorize(const AccessRequest& req) noexcept = 0;
};

}  // namespace axon::soa
