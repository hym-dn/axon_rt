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

option(AXON_BUILD_SHARED_LIBS "Build AxonRT modules as shared libraries" ON)
option(AXON_BUILD_TESTS       "Build unit and integration tests" ON)
option(AXON_BUILD_EXAMPLES    "Build example applications" ON)
option(AXON_BUILD_RUNTIME     "Build runtime daemon executables" OFF)

list(APPEND CMAKE_MODULE_PATH "${CMAKE_CURRENT_SOURCE_DIR}/cmake")
include(AxonModule)

# --- 核心基础层 ---
add_subdirectory(modules/core/base)

# 后续按阶段启用：
# add_subdirectory(modules/core/osal)
# add_subdirectory(modules/core/io)
# add_subdirectory(modules/serialization)
# add_subdirectory(modules/comm)
# add_subdirectory(modules/soa)
# add_subdirectory(modules/platform)
# add_subdirectory(modules/hal)

if(AXON_BUILD_TESTS)
    enable_testing()
    add_subdirectory(tests)
endif()
