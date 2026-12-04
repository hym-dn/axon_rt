#pragma once

#include <axon/core/error_code.hpp>

#include <type_traits>
#include <utility>
#include <variant>

namespace axon::core {

template <typename T, typename E = ErrorCode>
class [[nodiscard]] Result {
public:
    static Result Ok(T value) noexcept(std::is_nothrow_move_constructible_v<T>) {
        return Result(std::move(value));
    }
    static Result Err(E error) noexcept(std::is_nothrow_move_constructible_v<E>) {
        return Result(std::move(error));
    }

    [[nodiscard]] bool HasValue() const noexcept { return std::holds_alternative<T>(storage_); }
    [[nodiscard]] explicit operator bool() const noexcept { return HasValue(); }

    [[nodiscard]] T& Value() & { return std::get<T>(storage_); }
    [[nodiscard]] const T& Value() const& { return std::get<T>(storage_); }
    [[nodiscard]] T&& Value() && { return std::get<T>(std::move(storage_)); }

    [[nodiscard]] const E& Error() const& { return std::get<E>(storage_); }

    template <typename U>
    [[nodiscard]] T ValueOr(U&& default_value) const& {
        if (HasValue()) {
            return std::get<T>(storage_);
        }
        return static_cast<T>(std::forward<U>(default_value));
    }

private:
    explicit Result(T value) : storage_(std::in_place_type<T>, std::move(value)) {}
    explicit Result(E error) : storage_(std::in_place_type<E>, std::move(error)) {}

    std::variant<T, E> storage_;
};

template <typename E>
class [[nodiscard]] Result<void, E> {
public:
    static Result Ok() noexcept { return Result(true, E{}); }
    static Result Err(E error) noexcept(std::is_nothrow_move_constructible_v<E>) {
        return Result(false, std::move(error));
    }

    [[nodiscard]] bool HasValue() const noexcept { return has_value_; }
    [[nodiscard]] explicit operator bool() const noexcept { return HasValue(); }
    [[nodiscard]] const E& Error() const& noexcept { return error_; }

private:
    Result(bool ok, E error) : has_value_(ok), error_(std::move(error)) {}

    bool has_value_{false};
    E error_{};
};

}  // namespace axon::core
