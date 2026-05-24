cmake_minimum_required(VERSION 3.20)
project(mqtt_broker VERSION 1.0.0 LANGUAGES CXX C ASM)

# =============================================================================
# Build system overview
#
# This CMake file builds a lightweight MQTT broker for FreeRTOS targets.
# It is intentionally toolchain-agnostic: configure the cross-compiler via
# a toolchain file:
#
#   cmake -DCMAKE_TOOLCHAIN_FILE=cmake/arm-gcc.cmake \
#         -DFREERTOS_ROOT=/path/to/FreeRTOS ..
#
# For host-only builds (tests / linting), omit the toolchain file.
# =============================================================================

set(CMAKE_CXX_STANDARD          17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS        OFF)   # -std=c++17, not -std=gnu++17

# =============================================================================
# User-configurable options
# =============================================================================
option(USE_FREERTOS_TCP
    "Use FreeRTOS+TCP instead of lwIP as the network stack" OFF)

option(MQTT_ENABLE_SANITIZERS
    "Enable AddressSanitizer + UBSan (host builds only)" OFF)

option(BUILD_TESTS
    "Build unit tests with a host toolchain" OFF)

# =============================================================================
# Third-party paths  — override with -D on the command line
# =============================================================================
set(FREERTOS_ROOT
    "${CMAKE_SOURCE_DIR}/third_party/FreeRTOS-Kernel"
    CACHE PATH "FreeRTOS kernel root")

set(FREERTOS_PORT
    "${FREERTOS_ROOT}/portable/GCC/ARM_CM4F"
    CACHE PATH "FreeRTOS portable layer for your core (ARM_CM4F by default)")

set(LWIP_ROOT
    "${CMAKE_SOURCE_DIR}/third_party/lwip"
    CACHE PATH "lwIP source root")

set(FREERTOS_TCP_ROOT
    "${CMAKE_SOURCE_DIR}/third_party/FreeRTOS-Plus-TCP"
    CACHE PATH "FreeRTOS+TCP root")

# =============================================================================
# Broker static library
# =============================================================================
add_library(mqtt_broker_lib STATIC
    src/broker/MqttPacket.cpp
    src/broker/ClientSession.cpp
    src/broker/TopicManager.cpp
    src/broker/NetworkInterface.cpp
    src/broker/MqttBroker.cpp
    src/tasks/AcceptTask.cpp
    src/tasks/ClientTask.cpp
)

# Public include: consumers only need include/
target_include_directories(mqtt_broker_lib
    PUBLIC
        ${CMAKE_SOURCE_DIR}/include

    PRIVATE
        # FreeRTOS kernel headers
        ${FREERTOS_ROOT}/include
        ${FREERTOS_PORT}
        # Board-level FreeRTOSConfig.h must be on the include path;
        # provide it via an interface library or add it to FREERTOS_PORT above.
)

# =============================================================================
# Network stack selection
# =============================================================================
if(USE_FREERTOS_TCP)
    target_compile_definitions(mqtt_broker_lib PUBLIC USE_FREERTOS_TCP)
    target_include_directories(mqtt_broker_lib PRIVATE
        ${FREERTOS_TCP_ROOT}/include
        ${FREERTOS_TCP_ROOT}/portable/NetworkInterface/include
    )
    message(STATUS "MQTT Broker: using FreeRTOS+TCP network stack")
else()
    target_include_directories(mqtt_broker_lib PRIVATE
        ${LWIP_ROOT}/src/include
        ${LWIP_ROOT}/contrib/ports/freertos/include
    )
    message(STATUS "MQTT Broker: using lwIP network stack")
endif()

# =============================================================================
# Compiler warnings and optimisation flags
# =============================================================================
target_compile_options(mqtt_broker_lib PRIVATE
    -Wall
    -Wextra
    -Wpedantic
    -Wno-unused-parameter
    -Wdouble-promotion           # Catch accidental float->double promotion
    -Wshadow
    $<$<CONFIG:Debug>:  -Og -g3 -DDEBUG>
    $<$<CONFIG:Release>:-O2 -DNDEBUG>
    $<$<CONFIG:MinSizeRel>:-Os -DNDEBUG>
)

# Optional sanitizers for host-side testing
if(MQTT_ENABLE_SANITIZERS)
    target_compile_options(mqtt_broker_lib PUBLIC -fsanitize=address,undefined -fno-omit-frame-pointer)
    target_link_options(   mqtt_broker_lib PUBLIC -fsanitize=address,undefined)
endif()

# =============================================================================
# Main firmware executable
# =============================================================================
add_executable(mqtt_broker main.cpp)
target_link_libraries(mqtt_broker PRIVATE mqtt_broker_lib)

# =============================================================================
# Unit tests (host build)
#   cmake -DBUILD_TESTS=ON -DMQTT_ENABLE_SANITIZERS=ON ..
# =============================================================================
if(BUILD_TESTS)
    enable_testing()
    add_subdirectory(tests)
endif()

# =============================================================================
# Print configuration summary
# =============================================================================
message(STATUS "-----------------------------------------------")
message(STATUS "MQTT Broker build configuration:")
message(STATUS "  C++ standard  : ${CMAKE_CXX_STANDARD}")
message(STATUS "  Network stack : ${USE_FREERTOS_TCP}")
message(STATUS "  Sanitizers    : ${MQTT_ENABLE_SANITIZERS}")
message(STATUS "  Build tests   : ${BUILD_TESTS}")
message(STATUS "  FreeRTOS root : ${FREERTOS_ROOT}")
message(STATUS "-----------------------------------------------")
