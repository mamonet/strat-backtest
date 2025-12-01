# CMakeLists.txt
cmake_minimum_required(VERSION 3.16)
project(distributed-log-pipeline VERSION 0.1.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
  set(CMAKE_BUILD_TYPE Release CACHE STRING "" FORCE)
endif()

option(DLP_BUILD_BENCH "Build benchmarks" ON)
option(DLP_BUILD_TESTS "Build tests" ON)
option(DLP_NATIVE_ARCH "Tune for the build host (do not use for portable images)" OFF)

# Release is the shipped config: the hot path is measured there, so keep the
# flags in one place instead of per target.
set(CMAKE_CXX_FLAGS_RELEASE "-O2 -DNDEBUG -fno-semantic-interposition")
add_compile_options(-Wall -Wextra -Wpedantic -Wconversion)
if(DLP_NATIVE_ARCH)
  add_compile_options(-march=native)
endif()

find_package(Threads REQUIRED)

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

add_library(dlp_common INTERFACE)
target_include_directories(dlp_common INTERFACE ${CMAKE_CURRENT_SOURCE_DIR}/include)

add_subdirectory(producer)
add_subdirectory(consumer)

# Benchmarks link the consumer library so they measure the shipped code paths,
# not a reimplementation.
if(DLP_BUILD_BENCH)
  foreach(bench throughput latency lag_report)
    add_executable(bench_${bench} bench/${bench}.cpp)
    target_link_libraries(bench_${bench}
      PRIVATE dlp_consumer_lib dlp_common rdkafka::rdkafkacpp Threads::Threads)
  endforeach()
endif()

# Tests are broker-free: they exercise the seams (partitioner, offset tracker,
# dedup) against in-memory fakes, so `ctest` needs no cluster.
if(DLP_BUILD_TESTS)
  enable_testing()

  find_package(Catch2 3 QUIET)
  if(NOT Catch2_FOUND)
    find_package(Catch2 2 QUIET)
  endif()

  if(Catch2_FOUND)
    foreach(t test_partitioner test_offsets test_dedup)
      add_executable(${t} tests/${t}.cpp)
      target_link_libraries(${t} PRIVATE dlp_consumer_lib dlp_common Catch2::Catch2WithMain)
      add_test(NAME ${t} COMMAND ${t})
    endforeach()
  else()
    message(STATUS "Catch2 not found; tests skipped (-DDLP_BUILD_TESTS=OFF to silence)")
  endif()
endif()

include(GNUInstallDirs)
install(TARGETS dlp_producer dlp_consumer
        RUNTIME DESTINATION ${CMAKE_INSTALL_BINDIR})
install(DIRECTORY include/ DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}/dlp
        FILES_MATCHING PATTERN "*.h")
install(DIRECTORY deploy/ DESTINATION ${CMAKE_INSTALL_DATADIR}/dlp/deploy
        FILES_MATCHING PATTERN "*.yaml")
