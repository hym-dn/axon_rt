#pragma once

#include <axon/core/result.hpp>

namespace {{NAMESPACE}} {

class {{CLASS_NAME}} {
public:
    {{CLASS_NAME}}() = default;
    ~{{CLASS_NAME}}() = default;

    axon::core::Result<void> Initialize() noexcept;
};

}  // namespace {{NAMESPACE}}
