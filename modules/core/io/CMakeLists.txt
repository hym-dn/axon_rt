axon_add_library(
    NAME io
    SOURCES
        src/event_loop.cpp
        src/thread_pool.cpp
    HEADERS
        include/axon/io/timer_handle.h
        include/axon/io/event_loop.h
        include/axon/io/thread_pool.h
    PUBLIC_DEPS
        axon::base
        axon::osal
)
