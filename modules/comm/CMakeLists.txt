set(AXON_COMM_PRIVATE_DEPS)
if(AXON_WITH_ICEORYX)
    find_package(iceoryx CONFIG REQUIRED)
    list(APPEND AXON_COMM_PRIVATE_DEPS iceoryx_posh::iceoryx_posh)
endif()

axon_add_library(
    NAME comm
    SOURCES
        src/frame.cpp
        src/transport_registry.cpp
        src/inproc_transport.cpp
        src/iceoryx_transport.cpp
        src/pubsub.cpp
        src/rpc.cpp
        src/monitor.cpp
        src/runtime.cpp
    HEADERS
        include/axon/comm/types.h
        include/axon/comm/frame.h
        include/axon/comm/transport.h
        include/axon/comm/pubsub.h
        include/axon/comm/rpc.h
        include/axon/comm/monitor.h
        include/axon/comm/runtime.h
    PUBLIC_DEPS
        axon::base
        axon::osal
        axon::io
        axon::serde
    PRIVATE_DEPS
        ${AXON_COMM_PRIVATE_DEPS}
)

if(AXON_WITH_ICEORYX)
    target_compile_definitions(axon_comm PRIVATE AXON_WITH_ICEORYX=1)
endif()
