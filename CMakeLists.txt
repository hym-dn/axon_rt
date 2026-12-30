cmake_minimum_required(VERSION 3.20)

project(axon_rt
    VERSION 0.1.0
    DESCRIPTION "AxonRT - Open-Source Automotive SOA Middleware Runtime"
    LANGUAGES C CXX
)

# --- 全局编译选项 ---
set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

if(MSVC)
    # 强制 MSVC 按 UTF-8 解析源码与执行字符集，确保中文 Doxygen 注释在 Windows 下无 C4819 告警
    add_compile_options(/utf-8)
endif()

# 统一构建输出目录，确保 Windows 下共享库 (.dll) 与测试可执行文件同目录可直接运行
set(CMAKE_RUNTIME_OUTPUT_DIRECTORY "${CMAKE_BINARY_DIR}/bin")
set(CMAKE_LIBRARY_OUTPUT_DIRECTORY "${CMAKE_BINARY_DIR}/lib")
set(CMAKE_ARCHIVE_OUTPUT_DIRECTORY "${CMAKE_BINARY_DIR}/lib")

option(AXON_BUILD_SHARED_LIBS "Build AxonRT modules as shared libraries" ON)
option(AXON_BUILD_TESTS       "Build unit and integration tests" ON)
option(AXON_BUILD_EXAMPLES    "Build example applications" ON)
option(AXON_BUILD_RUNTIME     "Build runtime daemon executables" OFF)
option(AXON_BUILD_DOCS        "Enable strict Doxygen API documentation target" OFF)
if(WIN32)
    set(_AXON_DEFAULT_ICEORYX OFF)
else()
    set(_AXON_DEFAULT_ICEORYX ON)
endif()
option(AXON_WITH_ICEORYX      "Enable Eclipse iceoryx zero-copy transport backend" ${_AXON_DEFAULT_ICEORYX})

list(APPEND CMAKE_MODULE_PATH "${CMAKE_CURRENT_SOURCE_DIR}/cmake")
include(AxonModule)

# --- 核心基础层 ---
add_subdirectory(modules/core/base)
add_subdirectory(modules/core/osal)
add_subdirectory(modules/core/io)

# --- 序列化与统一通信层（Phase 2）---
add_subdirectory(modules/serialization)
add_subdirectory(modules/comm)

# --- SOA 服务框架层（Phase 3）---
add_subdirectory(modules/soa)

# 后续按阶段启用：
# add_subdirectory(modules/platform)
# add_subdirectory(modules/hal)

if(AXON_WITH_ICEORYX)
    install(FILES "${CMAKE_CURRENT_SOURCE_DIR}/runtime/configs/roudi_config.toml"
        DESTINATION share/axon_rt/configs
    )
endif()

if(AXON_BUILD_TESTS)
    enable_testing()
    add_subdirectory(tests)
endif()

if(AXON_BUILD_DOCS)
    find_package(Doxygen REQUIRED)
    add_custom_target(axon_docs
        COMMAND "${DOXYGEN_EXECUTABLE}" "${CMAKE_CURRENT_SOURCE_DIR}/docs/Doxyfile"
        WORKING_DIRECTORY "${CMAKE_CURRENT_SOURCE_DIR}"
        COMMENT "Generating AxonRT Doxygen API documentation (WARN_AS_ERROR=YES)"
        VERBATIM
    )
endif()
