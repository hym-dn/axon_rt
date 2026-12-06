# 核心基础层（Phase 1）单元测试
add_executable(axon_base_test core/base/test_base.cpp)
target_link_libraries(axon_base_test PRIVATE axon::base)
add_test(NAME axon_base_test COMMAND axon_base_test)

add_executable(axon_osal_test core/osal/test_osal.cpp)
target_link_libraries(axon_osal_test PRIVATE axon::osal)
add_test(NAME axon_osal_test COMMAND axon_osal_test)

add_executable(axon_io_test core/io/test_io.cpp)
target_link_libraries(axon_io_test PRIVATE axon::io)
add_test(NAME axon_io_test COMMAND axon_io_test)

# 序列化与统一通信层（Phase 2）单元测试
add_executable(axon_serde_test serialization/test_serde.cpp)
target_link_libraries(axon_serde_test PRIVATE axon::serde)
add_test(NAME axon_serde_test COMMAND axon_serde_test)

add_executable(axon_comm_test comm/test_comm.cpp)
target_link_libraries(axon_comm_test PRIVATE axon::comm)
add_test(NAME axon_comm_test COMMAND axon_comm_test)
