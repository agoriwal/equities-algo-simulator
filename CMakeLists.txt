cmake_minimum_required(VERSION 3.20)

project(equities_algo_simulator VERSION 0.1.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

option(ENABLE_COVERAGE "Enable gcov/lcov coverage instrumentation" OFF)

if(MSVC)
  add_compile_options(/W4 /permissive- /EHsc)
else()
  add_compile_options(-Wall -Wextra -Wpedantic)
  if(ENABLE_COVERAGE)
    add_compile_options(--coverage -O0 -g)
    add_link_options(--coverage)
  endif()
endif()

find_package(quickfix CONFIG REQUIRED)
find_package(RdKafka CONFIG REQUIRED)
find_package(hiredis CONFIG REQUIRED)
find_package(nlohmann_json CONFIG REQUIRED)
find_package(prometheus-cpp CONFIG REQUIRED)
find_package(GTest CONFIG REQUIRED)

configure_file(config/gateway.cfg.in ${CMAKE_BINARY_DIR}/gateway.cfg @ONLY)

# 1. Core zero-I/O equities engine library
add_library(algo_engine
  src/engine/order_engine.cpp
)
target_include_directories(algo_engine PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/src)

# 2. QuickFIX 4.4 gateway library
add_library(algo_fix
  src/fix/fix_gateway.cpp
)
target_include_directories(algo_fix PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/src)
target_link_libraries(algo_fix PUBLIC algo_engine quickfix)

# 3. Off-hot-path event codec, dispatcher & Kafka publisher
add_library(algo_messaging
  src/messaging/event_codec.cpp
  src/messaging/event_dispatcher.cpp
  src/messaging/kafka_publisher.cpp
)
target_include_directories(algo_messaging PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/src)
target_link_libraries(algo_messaging PUBLIC algo_engine nlohmann_json::nlohmann_json RdKafka::rdkafka++)

# 4. Redis state store projection
add_library(algo_store
  src/store/redis_store.cpp
)
target_include_directories(algo_store PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/src)
target_link_libraries(algo_store PUBLIC algo_engine hiredis::hiredis)

# 5. Prometheus metrics observer
add_library(algo_metrics
  src/metrics/prometheus_observer.cpp
)
target_include_directories(algo_metrics PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/src)
target_link_libraries(algo_metrics PUBLIC algo_fix prometheus-cpp::pull)

# Runnable executables & benchmark
add_executable(equities_algo_simulator src/main.cpp)
target_link_libraries(equities_algo_simulator PRIVATE algo_fix algo_messaging algo_store)

add_executable(algo_gateway src/apps/algo_gateway.cpp)
target_link_libraries(algo_gateway PRIVATE algo_fix algo_messaging algo_store algo_metrics)

add_executable(engine_bench bench/engine_bench.cpp)
target_link_libraries(engine_bench PRIVATE algo_engine)

# Tests
enable_testing()

add_executable(test_engine tests/test_engine.cpp)
target_link_libraries(test_engine PRIVATE algo_engine GTest::gtest_main)

add_executable(test_gateway tests/test_gateway.cpp)
target_link_libraries(test_gateway PRIVATE algo_fix GTest::gtest_main)

add_executable(test_messaging tests/test_messaging.cpp)
target_link_libraries(test_messaging PRIVATE algo_messaging GTest::gtest_main)

add_executable(test_integration tests/test_integration.cpp)
target_link_libraries(test_integration PRIVATE algo_messaging algo_store GTest::gtest_main)

include(GoogleTest)
gtest_discover_tests(test_engine)
gtest_discover_tests(test_gateway)
gtest_discover_tests(test_messaging)
gtest_discover_tests(test_integration PROPERTIES LABELS "integration")
