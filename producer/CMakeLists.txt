# producer/CMakeLists.txt

# Partitioner is split out so tests can link the hash without pulling in a broker
# connection.
add_library(dlp_producer_lib STATIC
  partitioner.cpp
  acks.cpp
  ${CMAKE_SOURCE_DIR}/consumer/src/config.cpp
)

target_include_directories(dlp_producer_lib
  PUBLIC
    ${CMAKE_CURRENT_SOURCE_DIR}
    ${CMAKE_SOURCE_DIR}/include
)

target_link_libraries(dlp_producer_lib
  PUBLIC dlp_common rdkafka::rdkafkacpp Threads::Threads)

add_executable(dlp_producer producer.cpp)
target_link_libraries(dlp_producer PRIVATE dlp_producer_lib)
set_target_properties(dlp_producer PROPERTIES OUTPUT_NAME dlp-producer)
