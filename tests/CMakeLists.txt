add_executable(axon_base_test test_result.cpp)
target_link_libraries(axon_base_test PRIVATE axon::base)
add_test(NAME axon_base_test COMMAND axon_base_test)
