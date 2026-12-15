# Compile the pinned aware backend with observation-only probes. Apply the diff
# to fresh build-directory copies so the gitlinks and their worktrees stay clean.
set(probe_files
    congestion_aware/network/Device.cc
    congestion_aware/network/Chunk.cc
    congestion_aware/network/Link.cc
    include/astra-network-analytical/congestion_aware/Chunk.hh
    include/astra-network-analytical/congestion_aware/Link.hh)
set(staging "${CMAKE_CURRENT_BINARY_DIR}/probe-stage")
set(overlay "${CMAKE_CURRENT_BINARY_DIR}/instrumented")
set(probe "${CMAKE_CURRENT_SOURCE_DIR}/network-trace.patch")
foreach(file IN LISTS probe_files)
    configure_file("${analytical_src}/${file}" "${staging}/${file}" COPYONLY)
endforeach()
find_package(Git REQUIRED)
set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS "${probe}")
execute_process(
    COMMAND "${CMAKE_COMMAND}" -E env --unset=GIT_DIR --unset=GIT_WORK_TREE
            "GIT_CEILING_DIRECTORIES=${CMAKE_CURRENT_BINARY_DIR}"
            "${GIT_EXECUTABLE}" apply --no-index "${probe}"
    WORKING_DIRECTORY "${staging}" RESULT_VARIABLE status)
if(NOT status EQUAL 0)
    message(FATAL_ERROR "Cannot apply network trace probes to the pinned analytical sources")
endif()
get_target_property(aware_sources Analytical_Congestion_Aware SOURCES)
foreach(file IN LISTS probe_files)
    configure_file("${staging}/${file}" "${overlay}/${file}" COPYONLY)
    if(file MATCHES "\\.cc$")
        list(REMOVE_ITEM aware_sources "${analytical_src}/${file}")
        list(APPEND aware_sources "${overlay}/${file}")
    endif()
endforeach()
set_property(TARGET Analytical_Congestion_Aware PROPERTY SOURCES "${aware_sources}")
target_include_directories(Analytical_Congestion_Aware BEFORE PUBLIC
    "${overlay}/include" "${overlay}/include/astra-network-analytical" "${CMAKE_CURRENT_SOURCE_DIR}")
