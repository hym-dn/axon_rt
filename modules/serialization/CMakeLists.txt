axon_add_library(
    NAME serde
    SOURCES
        src/buffer.cpp
    HEADERS
        include/axon/serde/wire_format.h
        include/axon/serde/buffer.h
        include/axon/serde/reflect.h
        include/axon/serde/serializer.h
    PUBLIC_DEPS
        axon::base
)
