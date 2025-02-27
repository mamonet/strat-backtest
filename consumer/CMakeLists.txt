# consumer/CMakeLists.txt

# Everything except main() lives in a library so bench/ and tests/ link the real
# implementations instead of copies.
add_library(dlp_consumer_lib STATIC
  src/config.cpp
  src/consume.cpp
  src/process.cpp
  src/forward.cpp
  src/rebalance.cpp
  src/offsets.cpp
  src/batch.cpp
  src/worker_pool.cpp
  src/dedup.cpp
  src/lag.cpp
  src/health.cpp
)

target_include_directories(dlp_consumer_lib
  PUBLIC
    ${CMAKE_CURRENT_SOURCE_DIR}/include
    ${CMAKE_SOURCE_DIR}/include
)

target_link_libraries(dlp_consumer_lib
  PUBLIC
    dlp_common
    rdkafka::rdkafkacpp
    Threads::Threads
)

# Workers own partitions and touch no shared mutable state; keep the position
# independent so a data race is a build-time question, not a runtime one.
set_target_properties(dlp_consumer_lib PROPERTIES POSITION_INDEPENDENT_CODE ON)

add_executable(dlp_consumer src/main.cpp)
target_link_libraries(dlp_consumer PRIVATE dlp_consumer_lib)
set_target_properties(dlp_consumer PROPERTIES OUTPUT_NAME dlp-consumer)
