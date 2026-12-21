/**
 * @file access_control.h
 * @brief 定义 `ServiceSkeleton` 入站 RPC 调用上下文与方法级访问控制插件接口 `IServiceAccessController`。
 *
 * @details **核心工作流（可闭环的方法级鉴权）**：
 *          1. 客户端先调用服务端开放的认证握手方法（例如 `"Authenticate"`），在业务请求 DTO 中携带凭据；
 *          2. `ServiceSkeleton` 询问 `IsAuthMethod("Authenticate") == true` 后跳过前置拦截，将包含
 *             `CallContext::peer_id` 的上下文交给认证 Handler；
 *          3. 认证 Handler 验签通过后，把 `peer_id -> (主体/角色/过期时间)` 写入 IAM 会话表；
 *          4. 客户端后续调用普通业务方法（含 Field `__get_*`/`__set_*`）时，Skeleton 在**反序列化之前**
 *             先调用 `Authorize(req)` 查 `peer_id` 会话：不通过则直接短路回 401/403，业务 Handler 0 执行。
 */

#pragma once

#include <axon/soa/types.h>

#include <cstdint>
#include <string_view>
#include <type_traits>

namespace axon::soa {

/**
 * @brief `IServiceAccessController::Authorize()` 返回的访问控制判定结论。
 *
 * @details **消费方**：`ServiceSkeleton` 入站 RPC 派发器据此决定放行或直接短路回复错误码，
 *          从而让客户端 `ServiceProxy` 精准区分“应刷新令牌重试（401）”与“永久无权限（403）”。
 */
enum class AuthDecision : std::uint8_t {
    kAllow = 0U,          ///< 鉴权通过：允许继续反序列化请求载荷并进入业务 Handler
    kTokenExpired = 1U,   ///< 会话或令牌已过期：短路回 `MakeSoaError(kUnauthorized)`（401），不执行业务 Handler
    kIllegalToken = 2U,   ///< 未建立会话或凭据非法：短路回 `MakeSoaError(kUnauthorized)`（401），不执行业务 Handler
    kNoPermission = 3U,   ///< 身份合法但无该方法调用权限：短路回 `MakeSoaError(kPermissionDenied)`（403）
};

/**
 * @brief 传递给业务 RPC Handler 的只读调用元数据上下文（供认证握手、调用审计与日志追踪使用）。
 *
 * @details **设计意图**：全部字符串字段均采用非拥有 `std::string_view`（直接指向 `ServiceSkeleton`
 *          内部稳定存储），保证每次 RPC 入站构造 `CallContext` 时 **0 次堆内存分配**。
 * @warning 生命周期仅限于本次同步 Handler 执行期间，严禁把其中的 `std::string_view` 捕获到异步回调
 *          或跨线程持久化保存（如需留存请显式拷贝为 `std::string`）。
 */
struct CallContext {
    std::uint64_t peer_id{0U};        ///< 远端 `RpcClient` 跨进程唯一标识（来自 `RpcContext::PeerClientId()`，用于绑定会话）
    std::uint64_t request_id{0U};     ///< 本次请求的 `correlation_id`（仅用于全链路日志追踪，严禁作为会话键）
    std::string_view service_name{};  ///< 被调用的目标服务逻辑名
    std::uint16_t instance_id{0U};    ///< 被调用的目标服务实例编号
    ServiceVersion version{};         ///< 被调用的目标服务接口版本
    std::string_view method_name{};   ///< 被调用的目标方法名（Field 读写对应 `__get_*` / `__set_*`）
};

static_assert(std::is_trivially_copyable_v<CallContext>,
              "CallContext 必须保持平凡可拷贝，确保 RPC 入站热路径零堆分配");

/**
 * @brief 传递给 `IServiceAccessController::Authorize()` 的只读授权判定输入。
 *
 * @details 与 `CallContext` 一致，全部采用值类型与非拥有视图（热路径零堆分配）。
 * @warning **信任边界声明**：在通用 SHM 总线模式下，`peer_id` 由客户端随请求头携带，仅适用于
 *          **域内可信进程边界下的防误调与方法级权限隔离**；不可信网络或跨域场景必须叠加传输层
 *          身份认证（如 `SO_PEERCRED` / QNX `ConnectClientInfo` / TLS / SecOC）。
 */
struct AccessRequest {
    std::uint64_t peer_id{0U};        ///< 远端调用方唯一标识（IAM 应以此键查询已认证会话）
    std::uint64_t request_id{0U};     ///< 本次请求 `correlation_id`（仅审计用，禁止作为会话键）
    std::string_view service_name{};  ///< 目标服务逻辑名
    std::uint16_t instance_id{0U};    ///< 目标服务实例编号
    ServiceVersion version{};         ///< 目标服务接口版本
    std::string_view method_name{};   ///< 目标方法名（含 Field `__get_*` / `__set_*`）
};

static_assert(std::is_trivially_copyable_v<AccessRequest>,
              "AccessRequest 必须保持平凡可拷贝，确保 RPC 鉴权热路径零堆分配");

/**
 * @brief `ServiceSkeleton` 侧入站 RPC 访问控制插件纯虚接口（由业务层或 Phase 4 `axon::iam` 实现）。
 *
 * @details **所有权、默认放行策略与并发契约**：
 *          - **默认策略**：当 `ServiceFramework::CreateSkeleton()` 未注入控制器（`nullptr`）时，默认**放行**
 *            该 Skeleton 全部已注册方法（适用于域内免鉴权服务）；一旦注入非空控制器，则对所有
 *            `IsAuthMethod() == false` 的入站 RPC 强制执行前置 `Authorize()` 拦截；
 *          - `ServiceSkeleton` 统一持有 `std::shared_ptr<IServiceAccessController>` 强引用，避免裸指针悬垂；
 *          - 派发器严格在**释放内部锁之后**调用本接口，派生实现必须保证自身线程安全且 `noexcept`；
 *          - 本接口仅保护入站 RPC（Sync/Async Method 及 Field Get/Set），**不覆盖** Event / OneWay / SD 广播。
 */
class IServiceAccessController {
public:
    /// @brief 虚析构函数。
    virtual ~IServiceAccessController() noexcept = default;

    /**
     * @brief 判定目标方法是否为免前置鉴权的认证/握手方法（如 `"Authenticate"`）。
     *
     * @param method_name 入站 RPC 方法名。
     * @return 返回 `true` 时跳过 `Authorize()`，直接放行至带 `CallContext` 的认证 Handler 完成验签并绑定 `peer_id` 会话；
     *         返回 `false` 时进入 `Authorize()` 执行权限检查。
     */
    [[nodiscard]] virtual bool IsAuthMethod(std::string_view method_name) const noexcept = 0;

    /**
     * @brief 对普通业务方法（含 Field `__get_*`/`__set_*`）执行前置访问控制校验。
     *
     * @param req 只读授权判定请求（实现方应基于 `req.peer_id`、`req.service_name`、`req.method_name` 查表判定）。
     * @return 授权判定结果 `AuthDecision`；非 `kAllow` 时 Skeleton 立即短路回错且不反序列化业务载荷。
     */
    [[nodiscard]] virtual AuthDecision Authorize(const AccessRequest& req) noexcept = 0;
};

}  // namespace axon::soa
