/**
 * @file reflect.h
 * @brief 定义 C++17 编译期结构体反射 Trait 与侵入式/非侵入式字段注册宏。
 */

#pragma once

#include <axon/core/result.h>

#include <type_traits>
#include <utility>

namespace axon::serde {

namespace detail {

/**
 * @brief 递归终止：无剩余字段时直接返回成功。
 */
template <typename Visitor>
[[nodiscard]] inline axon::core::Result<void> VisitAll(Visitor&& /*visitor*/) noexcept {
    return axon::core::Result<void>::Ok();
}

/**
 * @brief 依次访问所有字段，遇到首个错误立即短路返回。
 *
 * @tparam Visitor 字段访问器类型，调用签名为 `Result<void>(Field&)` 或 `Result<void>(const Field&)`。
 * @tparam First 首个字段类型。
 * @tparam Rest 剩余字段类型包。
 * @param visitor 字段访问器。
 * @param first 首个字段引用。
 * @param rest 剩余字段引用。
 * @return 全部成功返回 `Result<void>::Ok()`，否则返回首个错误码。
 */
template <typename Visitor, typename First, typename... Rest>
[[nodiscard]] inline axon::core::Result<void> VisitAll(Visitor&& visitor,
                                                       First&& first,
                                                       Rest&&... rest) noexcept {
    auto res = visitor(std::forward<First>(first));
    if (!res.HasValue()) {
        return res;
    }
    return VisitAll(std::forward<Visitor>(visitor), std::forward<Rest>(rest)...);
}

/**
 * @brief 通过成员指针包依次访问目标对象的全部注册字段（用于非侵入式反射）。
 *
 * @tparam Obj 对象类型（可带 `const`）。
 * @tparam Visitor 字段访问器类型。
 * @tparam MemberPtrs 成员指针类型包。
 * @param obj 目标结构体引用。
 * @param visitor 字段访问器。
 * @param ptrs 成员指针列表。
 * @return 全部成功返回 `Result<void>::Ok()`，否则返回首个错误码。
 */
template <typename Obj, typename Visitor, typename... MemberPtrs>
[[nodiscard]] inline axon::core::Result<void> VisitAllMembers(Obj& obj,
                                                              Visitor&& visitor,
                                                              MemberPtrs... ptrs) noexcept {
    return VisitAll(std::forward<Visitor>(visitor), (obj.*ptrs)...);
}

template <typename T, typename = void>
struct HasIntrusiveReflect : std::false_type {};

template <typename T>
struct HasIntrusiveReflect<T, std::void_t<typename T::AxonSerdeReflectTag>> : std::true_type {};

}  // namespace detail

/**
 * @brief 非侵入式结构体反射 Trait，可通过特化为外部结构体启用编译期反射。
 *
 * @tparam T 目标结构体类型。
 */
template <typename T>
struct ReflectTraits {
    /// @brief 默认未启用非侵入式反射。
    static constexpr bool kEnabled = false;
};

/**
 * @brief 编译期判断类型 `T` 是否支持 AxonRT 编译期反射（侵入式或非侵入式）。
 *
 * @tparam T 待检测类型。
 */
template <typename T>
inline constexpr bool kIsReflectable =
    detail::HasIntrusiveReflect<std::decay_t<T>>::value || ReflectTraits<std::decay_t<T>>::kEnabled;

/**
 * @brief 统一按字段顺序访问可反射结构体（只读版本，用于序列化与尺寸测算）。
 *
 * @tparam T 可反射结构体类型。
 * @tparam Visitor 字段访问器类型。
 * @param obj 目标只读结构体。
 * @param visitor 字段访问器。
 * @return 全部成功返回 `Result<void>::Ok()`，否则返回首个错误码。
 */
template <typename T, typename Visitor>
[[nodiscard]] inline axon::core::Result<void> VisitStruct(const T& obj, Visitor&& visitor) noexcept {
    static_assert(kIsReflectable<T>, "Type T must declare AXON_SERDE_FIELDS or ReflectTraits<T>");
    if constexpr (detail::HasIntrusiveReflect<T>::value) {
        return obj.AxonSerdeVisit(std::forward<Visitor>(visitor));
    } else {
        return ReflectTraits<T>::Visit(obj, std::forward<Visitor>(visitor));
    }
}

/**
 * @brief 统一按字段顺序访问可反射结构体（可写版本，用于反序列化）。
 *
 * @tparam T 可反射结构体类型。
 * @tparam Visitor 字段访问器类型。
 * @param obj 目标可写结构体。
 * @param visitor 字段访问器。
 * @return 全部成功返回 `Result<void>::Ok()`，否则返回首个错误码。
 */
template <typename T, typename Visitor>
[[nodiscard]] inline axon::core::Result<void> VisitStruct(T& obj, Visitor&& visitor) noexcept {
    static_assert(kIsReflectable<T>, "Type T must declare AXON_SERDE_FIELDS or ReflectTraits<T>");
    if constexpr (detail::HasIntrusiveReflect<T>::value) {
        return obj.AxonSerdeVisit(std::forward<Visitor>(visitor));
    } else {
        return ReflectTraits<T>::Visit(obj, std::forward<Visitor>(visitor));
    }
}

}  // namespace axon::serde

/**
 * @brief 侵入式编译期反射声明宏，在自定义结构体 `public:` 区域内展开。
 *
 * @note 支持任意数量成员变量，零虚函数开销，同时生成 `const` 与非 `const` 访问方法。
 */
#define AXON_SERDE_FIELDS(...)                                                                     \
    using AxonSerdeReflectTag = void;                                                              \
    template <typename AxonVisitorT>                                                               \
    [[nodiscard]] ::axon::core::Result<void> AxonSerdeVisit(AxonVisitorT&& axon_visitor) noexcept {\
        return ::axon::serde::detail::VisitAll(std::forward<AxonVisitorT>(axon_visitor),           \
                                               __VA_ARGS__);                                       \
    }                                                                                              \
    template <typename AxonVisitorT>                                                               \
    [[nodiscard]] ::axon::core::Result<void> AxonSerdeVisit(                                       \
        AxonVisitorT&& axon_visitor) const noexcept {                                              \
        return ::axon::serde::detail::VisitAll(std::forward<AxonVisitorT>(axon_visitor),           \
                                               __VA_ARGS__);                                       \
    }

/**
 * @brief 非侵入式编译期反射特化宏，在全局命名空间下为外部结构体注册成员指针列表。
 *
 * 示例：`AXON_SERDE_EXTERNAL_FIELDS(MyPoint, &MyPoint::x, &MyPoint::y)`
 */
#define AXON_SERDE_EXTERNAL_FIELDS(Type, ...)                                                      \
    namespace axon::serde {                                                                        \
    template <>                                                                                    \
    struct ReflectTraits<Type> {                                                                   \
        static constexpr bool kEnabled = true;                                                     \
        template <typename Obj, typename Visitor>                                                  \
        [[nodiscard]] static ::axon::core::Result<void> Visit(Obj& obj,                            \
                                                              Visitor&& visitor) noexcept {        \
            return ::axon::serde::detail::VisitAllMembers(                                         \
                obj, std::forward<Visitor>(visitor), __VA_ARGS__);                                 \
        }                                                                                          \
    };                                                                                             \
    }
