# CMakeLists.txt
cmake_minimum_required(VERSION 3.16)
project(distributed-log-pipeline CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
  set(CMAKE_BUILD_TYPE Release CACHE STRING "" FORCE)
endif()

find_package(Threads REQUIRED)

# librdkafka ships no CMake config in most distro packages, so go through
# pkg-config and fall back to a manual search.
find_package(PkgConfig QUIET)
if(PkgConfig_FOUND)
  pkg_check_modules(RDKAFKA IMPORTED_TARGET rdkafka++>=1.6.0)
endif()

if(TARGET PkgConfig::RDKAFKA)
  add_library(rdkafka::rdkafkacpp ALIAS PkgConfig::RDKAFKA)
else()
  find_path(RDKAFKA_INCLUDE_DIR rdkafkacpp.h PATH_SUFFIXES librdkafka)
  find_library(RDKAFKA_CPP_LIBRARY NAMES rdkafka++ rdkafkacpp)
  find_library(RDKAFKA_C_LIBRARY NAMES rdkafka)

  include(FindPackageHandleStandardArgs)
  find_package_handle_standard_args(RdKafka
    REQUIRED_VARS RDKAFKA_INCLUDE_DIR RDKAFKA_CPP_LIBRARY RDKAFKA_C_LIBRARY)

  add_library(rdkafka_cpp INTERFACE)
  target_include_directories(rdkafka_cpp INTERFACE ${RDKAFKA_INCLUDE_DIR})
  target_link_libraries(rdkafka_cpp INTERFACE ${RDKAFKA_CPP_LIBRARY} ${RDKAFKA_C_LIBRARY})
  add_library(rdkafka::rdkafkacpp ALIAS rdkafka_cpp)
endif()

# Shared headers (record.h, config.h) for every target.
add_library(dlp_common INTERFACE)
target_include_directories(dlp_common INTERFACE ${CMAKE_CURRENT_SOURCE_DIR}/include)

add_subdirectory(producer)
add_subdirectory(consumer)
