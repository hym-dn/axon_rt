#pragma once

#include <cstdint>
#include <string_view>

namespace axon::core {

enum class ErrorDomain : std::uint16_t {
    kCore = 0,
    kOsal = 1,
    kIo = 2,
    kSerde = 3,
    kComm = 4,
    kSoa = 5,
    kPlatform = 6,
    kHal = 7,
};

enum class StatusCode : std::uint16_t {
    kOk = 0,
    kInvalidArgument = 1,
    kNotFound = 2,
    kAlreadyExists = 3,
    kPermissionDenied = 4,
    kTimeout = 5,
    kUnavailable = 6,
    kBufferTooSmall = 7,
    kSerializationFailed = 8,
    kInternalError = 9,
};

struct ErrorCode {
    ErrorDomain domain{ErrorDomain::kCore};
    StatusCode code{StatusCode::kOk};

    [[nodiscard]] constexpr bool Ok() const noexcept { return code == StatusCode::kOk; }

    [[nodiscard]] constexpr bool operator==(const ErrorCode& other) const noexcept {
        return domain == other.domain && code == other.code;
    }

    [[nodiscard]] constexpr bool operator!=(const ErrorCode& other) const noexcept {
        return !(*this == other);
    }
};

[[nodiscard]] constexpr ErrorCode MakeError(ErrorDomain domain, StatusCode code) noexcept {
    return ErrorCode{domain, code};
}

}  // namespace axon::core
