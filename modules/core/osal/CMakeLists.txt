find_package(Threads REQUIRED)

axon_add_library(
    NAME osal
    SOURCES
        src/clock.cpp
        src/env.cpp
        src/file.cpp
        src/process.cpp
        src/sync.cpp
        src/thread.cpp
        src/shared_memory.cpp
        src/ipc_notifier.cpp
    HEADERS
        include/axon/osal/platform.h
        include/axon/osal/clock.h
        include/axon/osal/env.h
        include/axon/osal/file.h
        include/axon/osal/process.h
        include/axon/osal/sync.h
        include/axon/osal/thread.h
        include/axon/osal/shared_memory.h
        include/axon/osal/ipc_notifier.h
    PUBLIC_DEPS
        axon::base
        Threads::Threads
)

if(UNIX AND NOT APPLE AND NOT QNX)
    target_link_libraries(axon_osal PRIVATE rt)
endif()
