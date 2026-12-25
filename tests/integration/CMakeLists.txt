add_executable(axon_shm_ipc_test test_shm_cross_process.cpp)
target_link_libraries(axon_shm_ipc_test PRIVATE axon::comm)
add_test(NAME axon_shm_ipc_test COMMAND axon_shm_ipc_test)

add_executable(axon_soa_ipc_test soa/test_soa_cross_process.cpp)
target_link_libraries(axon_soa_ipc_test PRIVATE axon::soa)
add_test(NAME axon_soa_ipc_test COMMAND axon_soa_ipc_test)
