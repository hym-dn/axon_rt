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

if(AXON_WITH_ICEORYX)
    target_compile_definitions(axon_comm_test PRIVATE AXON_WITH_ICEORYX=1)
    find_package(iceoryx CONFIG REQUIRED)
    add_executable(axon_iceoryx_test comm/test_iceoryx.cpp)
    target_link_libraries(axon_iceoryx_test PRIVATE
        axon::comm
        iceoryx_posh::iceoryx_posh_roudi
        iceoryx_posh::iceoryx_posh_config
    )
    target_compile_definitions(axon_iceoryx_test PRIVATE
        AXON_ROUDI_CONFIG_PATH="${CMAKE_SOURCE_DIR}/runtime/configs/roudi_config.toml"
    )
    add_test(NAME axon_iceoryx_test COMMAND axon_iceoryx_test)
endif()

# SOA 服务框架层（Phase 3）单元测试
add_executable(axon_soa_test soa/test_soa.cpp)
target_link_libraries(axon_soa_test PRIVATE axon::soa)
target_include_directories(axon_soa_test PRIVATE "${CMAKE_SOURCE_DIR}/modules/soa/src")
add_test(NAME axon_soa_test COMMAND axon_soa_test)
