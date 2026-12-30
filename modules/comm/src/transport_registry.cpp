/**
 * @file transport_registry.cpp
 * @brief 传输后端工厂注册表 `TransportRegistry` 实现。
 */

#include <axon/comm/transport.h>

#include <axon/osal/sync.h>

#include <map>
#include <new>
#include <utility>

namespace axon::comm {

namespace {

struct RegistryState {
    axon::osal::Mutex mutex{};
    std::map<TransportKind, TransportCreator> creators{};
    bool builtins_initialized{false};
};

/**
 * @brief 获取进程级全局传输后端注册表状态单例。
 *
 * @return 全局 `RegistryState` 实例引用。
 */
RegistryState& GetRegistryState() noexcept {
    static RegistryState state{};
    return state;
}

/**
 * @brief 在持锁状态下懒初始化内置与已启用的传输后端工厂函数。
 *
 * @param state 待初始化的注册表状态对象。
 * @note 调用方须已持有 `state.mutex`。
 */
void EnsureBuiltinsLocked(RegistryState& state) noexcept {
    if (state.builtins_initialized) {
        return;
    }
    try {
        state.creators[TransportKind::kInProc] =
            [](const TransportCreateContext& ctx) { return CreateInProcTransport(ctx); };
#if defined(AXON_WITH_ICEORYX)
        state.creators[TransportKind::kIceoryx] =
            [](const TransportCreateContext& ctx) { return CreateIceoryxTransport(ctx); };
#endif
        state.builtins_initialized = true;
    } catch (...) {
        // 注册内置后端失败时保持未初始化状态，下次重试
    }
}

}  // namespace

axon::core::Result<void> TransportRegistry::Register(
    TransportKind kind, TransportCreator creator) noexcept {
    if (!creator) {
        return axon::core::Result<void>::Err(
            MakeCommError(axon::core::StatusCode::kInvalidArgument));
    }

    RegistryState& state = GetRegistryState();
    axon::osal::LockGuard<axon::osal::Mutex> guard(state.mutex);
    EnsureBuiltinsLocked(state);
    try {
        state.creators[kind] = std::move(creator);
    } catch (const std::bad_alloc&) {
        return axon::core::Result<void>::Err(
            MakeCommError(axon::core::StatusCode::kInternalError));
    } catch (...) {
        return axon::core::Result<void>::Err(
            MakeCommError(axon::core::StatusCode::kInternalError));
    }
    return axon::core::Result<void>::Ok();
}

axon::core::Result<std::unique_ptr<ITransport>> TransportRegistry::Create(
    TransportKind kind, const TransportCreateContext& ctx) noexcept {
    TransportCreator creator{};
    {
        RegistryState& state = GetRegistryState();
        axon::osal::LockGuard<axon::osal::Mutex> guard(state.mutex);
        EnsureBuiltinsLocked(state);
        const auto it = state.creators.find(kind);
        if (it == state.creators.end()) {
            return axon::core::Result<std::unique_ptr<ITransport>>::Err(
                MakeCommError(axon::core::StatusCode::kNotFound));
        }
        creator = it->second;
    }

    // 释放注册表锁后再构造具体后端实例，避免锁嵌套
    try {
        return creator(ctx);
    } catch (const std::bad_alloc&) {
        return axon::core::Result<std::unique_ptr<ITransport>>::Err(
            MakeCommError(axon::core::StatusCode::kInternalError));
    } catch (...) {
        return axon::core::Result<std::unique_ptr<ITransport>>::Err(
            MakeCommError(axon::core::StatusCode::kInternalError));
    }
}

bool TransportRegistry::IsRegistered(TransportKind kind) noexcept {
    RegistryState& state = GetRegistryState();
    axon::osal::LockGuard<axon::osal::Mutex> guard(state.mutex);
    EnsureBuiltinsLocked(state);
    return state.creators.find(kind) != state.creators.end();
}

}  // namespace axon::comm
