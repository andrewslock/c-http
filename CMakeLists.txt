cmake_minimum_required(VERSION 3.20)
project(c-http C)

set(CMAKE_C_STANDARD 23)
set(CMAKE_C_STANDARD_REQUIRED ON)

if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
  set(CMAKE_BUILD_TYPE Release CACHE STRING "Build type" FORCE)
  set_property(CACHE CMAKE_BUILD_TYPE PROPERTY STRINGS Debug Release RelWithDebInfo MinSizeRel)
endif()

# Build libevent: only core (no extras, no openssl, no samples, no tests)
set(EVENT__DISABLE_OPENSSL ON CACHE BOOL "" FORCE)
set(EVENT__DISABLE_MBEDTLS ON CACHE BOOL "" FORCE)
set(EVENT__DISABLE_BENCHMARK ON CACHE BOOL "" FORCE)
set(EVENT__DISABLE_TESTS ON CACHE BOOL "" FORCE)
set(EVENT__DISABLE_REGRESS ON CACHE BOOL "" FORCE)
set(EVENT__DISABLE_SAMPLES ON CACHE BOOL "" FORCE)
set(EVENT__LIBRARY_TYPE "STATIC" CACHE STRING "" FORCE)

add_subdirectory(deps/libevent)

add_library(picohttpparser STATIC deps/picohttpparser/picohttpparser.c)
target_include_directories(picohttpparser PUBLIC
  ${CMAKE_CURRENT_SOURCE_DIR}/deps/picohttpparser
)

add_executable(c-http src/main.c)

set_target_properties(c-http PROPERTIES
  OUTPUT_NAME_DEBUG c-http-debug
  OUTPUT_NAME_RELEASE c-http
)

target_include_directories(c-http PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/deps/libevent/include
    ${CMAKE_CURRENT_BINARY_DIR}/deps/libevent/include
)

target_link_libraries(c-http PRIVATE
    event_core_static
    event_pthreads_static
    picohttpparser
)

target_compile_definitions(c-http PRIVATE
  $<$<CONFIG:Debug>:DEBUG>
)

# ── Tests ────────────────────────────────────────────────────────
enable_testing()
find_package(Threads REQUIRED)

add_executable(test-unit test/test_unit.c)
target_include_directories(test-unit PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/deps/libevent/include
    ${CMAKE_CURRENT_BINARY_DIR}/deps/libevent/include
)
target_link_libraries(test-unit PRIVATE
    event_core_static
    event_pthreads_static
    picohttpparser
)

add_executable(test-integration test/test_integration.c)
target_compile_definitions(test-integration PRIVATE
  SERVER_BINARY="$<TARGET_FILE:c-http>"
)
target_link_libraries(test-integration PRIVATE Threads::Threads)
add_dependencies(test-integration c-http)

add_test(NAME unit COMMAND test-unit)
add_test(NAME integration COMMAND test-integration)

# From the build dir: `make debug` or `make release` (reconfigures + builds)
add_custom_target(debug
  COMMAND ${CMAKE_COMMAND} -S ${CMAKE_SOURCE_DIR} -B ${CMAKE_BINARY_DIR} -DCMAKE_BUILD_TYPE=Debug
  COMMAND ${CMAKE_COMMAND} --build ${CMAKE_BINARY_DIR}
  COMMENT "Configure Debug and build"
)
add_custom_target(release
  COMMAND ${CMAKE_COMMAND} -S ${CMAKE_SOURCE_DIR} -B ${CMAKE_BINARY_DIR} -DCMAKE_BUILD_TYPE=Release
  COMMAND ${CMAKE_COMMAND} --build ${CMAKE_BINARY_DIR}
  COMMENT "Configure Release and build"
)
