cmake_minimum_required(VERSION 3.15)
project(astra_bridge LANGUAGES CXX)
set(CMAKE_CXX_STANDARD 17)
set(CMAKE_ARCHIVE_OUTPUT_DIRECTORY "${CMAKE_BINARY_DIR}/lib")
set(BUILDTARGET all CACHE STRING "" FORCE)
set(NETWORK_BACKEND_BUILD_AS_LIBRARY ON CACHE BOOL "" FORCE)
set(YAML_CPP_BUILD_TOOLS OFF CACHE BOOL "" FORCE)
set(YAML_CPP_BUILD_CONTRIB OFF CACHE BOOL "" FORCE)
set(BUILD_TESTING OFF CACHE BOOL "" FORCE)
get_filename_component(
    analytical_src
    "${CMAKE_CURRENT_SOURCE_DIR}/../../third_party/astra-sim/extern/network_backend/analytical"
    ABSOLUTE)
add_subdirectory("${analytical_src}" analytical EXCLUDE_FROM_ALL)
include(instrument.cmake)
add_library(astra_bridge STATIC bridge.cpp packet/packet_core.cpp)
target_link_libraries(astra_bridge PUBLIC Analytical_Congestion_Aware Analytical_Congestion_Unaware)
