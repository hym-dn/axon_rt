# AxonModule.cmake - 统一模块定义与编译选项辅助宏

include(GNUInstallDirs)

function(axon_add_library)
    set(options INTERFACE)
    set(oneValueArgs NAME)
    set(multiValueArgs SOURCES HEADERS PUBLIC_DEPS PRIVATE_DEPS)
    cmake_parse_arguments(AXON "${options}" "${oneValueArgs}" "${multiValueArgs}" ${ARGN})

    if(NOT AXON_NAME)
        message(FATAL_ERROR "axon_add_library: NAME is required")
    endif()

    set(target_name "axon_${AXON_NAME}")
    set(alias_name  "axon::${AXON_NAME}")

    if(AXON_INTERFACE)
        add_library(${target_name} INTERFACE)
        target_include_directories(${target_name} INTERFACE
            $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
            $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
        )
        if(AXON_PUBLIC_DEPS)
            target_link_libraries(${target_name} INTERFACE ${AXON_PUBLIC_DEPS})
        endif()
    else()
        if(AXON_BUILD_SHARED_LIBS)
            add_library(${target_name} SHARED ${AXON_SOURCES} ${AXON_HEADERS})
        else()
            add_library(${target_name} STATIC ${AXON_SOURCES} ${AXON_HEADERS})
        endif()

        set_target_properties(${target_name} PROPERTIES
            VERSION ${PROJECT_VERSION}
            SOVERSION ${PROJECT_VERSION_MAJOR}
            CXX_VISIBILITY_PRESET default
            WINDOWS_EXPORT_ALL_SYMBOLS ON
        )

        target_include_directories(${target_name} PUBLIC
            $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
            $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
        )

        if(MSVC)
            target_compile_options(${target_name} PRIVATE /W4 /permissive-)
        else()
            target_compile_options(${target_name} PRIVATE
                -Wall -Wextra -Wpedantic
                -Wconversion -Wsign-conversion -Wshadow -Wnull-dereference
            )
        endif()

        if(AXON_PUBLIC_DEPS)
            target_link_libraries(${target_name} PUBLIC ${AXON_PUBLIC_DEPS})
        endif()
        if(AXON_PRIVATE_DEPS)
            target_link_libraries(${target_name} PRIVATE ${AXON_PRIVATE_DEPS})
        endif()
    endif()

    add_library(${alias_name} ALIAS ${target_name})
endfunction()
