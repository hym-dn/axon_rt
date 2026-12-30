if(AXON_WITH_ICEORYX AND UNIX)
    find_package(iceoryx CONFIG REQUIRED)

    add_executable(axon_ipc_test test_ipc_cross_process.cpp)
    target_link_libraries(axon_ipc_test PRIVATE
        axon::comm
        iceoryx_posh::iceoryx_posh_roudi
        iceoryx_posh::iceoryx_posh_config
    )
    target_compile_definitions(axon_ipc_test PRIVATE
        AXON_ROUDI_CONFIG_PATH="${CMAKE_SOURCE_DIR}/runtime/configs/roudi_config.toml"
    )
    add_test(NAME axon_ipc_test COMMAND axon_ipc_test)

    add_executable(axon_soa_ipc_test soa/test_soa_cross_process.cpp)
    target_link_libraries(axon_soa_ipc_test PRIVATE
        axon::soa
        iceoryx_posh::iceoryx_posh_roudi
        iceoryx_posh::iceoryx_posh_config
    )
    target_compile_definitions(axon_soa_ipc_test PRIVATE
        AXON_ROUDI_CONFIG_PATH="${CMAKE_SOURCE_DIR}/runtime/configs/roudi_config.toml"
    )
    add_test(NAME axon_soa_ipc_test COMMAND axon_soa_ipc_test)
endif()
