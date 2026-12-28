cmake_minimum_required(VERSION 3.20)

project(equities_algo_simulator VERSION 0.1.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

if(MSVC)
  add_compile_options(/W4 /permissive- /EHsc)
else()
  add_compile_options(-Wall -Wextra -Wpedantic)
endif()

find_package(quickfix CONFIG REQUIRED)
find_package(RdKafka CONFIG REQUIRED)
find_package(hiredis CONFIG REQUIRED)
find_package(nlohmann_json CONFIG REQUIRED)
find_package(prometheus-cpp CONFIG REQUIRED)
find_package(GTest CONFIG REQUIRED)

# Render QuickFIX session configuration into build/gateway.cfg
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

# Main executable
add_executable(equities_algo_simulator src/main.cpp)
target_link_libraries(equities_algo_simulator PRIVATE algo_fix)

# Unit tests
enable_testing()

add_executable(test_engine tests/test_engine.cpp)
target_link_libraries(test_engine PRIVATE algo_engine GTest::gtest_main)

add_executable(test_gateway tests/test_gateway.cpp)
target_link_libraries(test_gateway PRIVATE algo_fix GTest::gtest_main)

include(GoogleTest)
gtest_discover_tests(test_engine)
gtest_discover_tests(test_gateway)
