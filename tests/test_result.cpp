#include <axon/core/result.hpp>
#include <axon/core/version.hpp>

#include <cassert>
#include <iostream>

int main() {
    using axon::core::ErrorDomain;
    using axon::core::MakeError;
    using axon::core::Result;
    using axon::core::StatusCode;

    auto ok = Result<int>::Ok(42);
    assert(ok.HasValue());
    assert(ok.Value() == 42);
    assert(ok.ValueOr(0) == 42);

    auto err = Result<int>::Err(MakeError(ErrorDomain::kComm, StatusCode::kTimeout));
    assert(!err.HasValue());
    assert(err.Error().domain == ErrorDomain::kComm);
    assert(err.Error().code == StatusCode::kTimeout);
    assert(err.ValueOr(-1) == -1);

    auto void_ok = Result<void>::Ok();
    assert(void_ok.HasValue());

    std::cout << "AxonRT " << axon::core::kVersionString << " base tests passed.\n";
    return 0;
}
