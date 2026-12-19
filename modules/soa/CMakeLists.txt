axon_add_library(
    NAME soa
    SOURCES
        src/e2e_state_machine.cpp
        src/service_discovery.cpp
    HEADERS
        include/axon/soa/types.h
        include/axon/soa/access_control.h
        include/axon/soa/service_discovery.h
    PUBLIC_DEPS
        axon::base
        axon::osal
        axon::serde
        axon::comm
    PRIVATE_DEPS
        axon::io
)
