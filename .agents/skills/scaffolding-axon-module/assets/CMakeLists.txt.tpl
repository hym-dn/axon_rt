axon_add_library(
    NAME {{MODULE_NAME}}
    SOURCES
        src/{{MODULE_NAME}}.cpp
    HEADERS
        include/axon/{{MODULE_NAME}}/{{MODULE_NAME}}.hpp
    PUBLIC_DEPS
        axon::base
)
