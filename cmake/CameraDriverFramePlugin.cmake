# Build a native GStreamer module from a frame callback. The target name
# must match the name passed to CAMERA_DRIVER_FRAME_* in the source.
include_guard(GLOBAL)
if(NOT CMAKE_CXX_COMPILER_LOADED)
    enable_language(CXX) # Compile the adapter for C plugins.
endif()
find_package(PkgConfig REQUIRED)
find_package(yaml-cpp REQUIRED)
pkg_check_modules(CAMERA_DRIVER_PLUGIN_GST REQUIRED IMPORTED_TARGET
    gstreamer-video-1.0>=1.18 gstreamer-base-1.0>=1.18)
find_path(CAMERA_DRIVER_PLUGIN_INCLUDE_DIR camera_driver/frame_plugin.hpp
    HINTS "${CMAKE_CURRENT_LIST_DIR}/../include" "${CMAKE_CURRENT_LIST_DIR}/../../../include"
    REQUIRED)

function(camera_driver_add_frame_plugin name source)
    add_library(${name} MODULE "${source}")
    get_filename_component(ext "${source}" LAST_EXT)
    if(ext STREQUAL ".c")
        target_sources(${name} PRIVATE "${CMAKE_CURRENT_FUNCTION_LIST_DIR}/frame_plugin_c.cpp")
        set_target_properties(${name} PROPERTIES C_VISIBILITY_PRESET hidden VISIBILITY_INLINES_HIDDEN YES)
        target_compile_features(${name} PRIVATE c_std_99)
    endif()
    target_compile_features(${name} PRIVATE cxx_std_20)
    target_compile_definitions(${name} PRIVATE PACKAGE="${name}")
    target_include_directories(${name} PRIVATE "${CAMERA_DRIVER_PLUGIN_INCLUDE_DIR}")
    target_link_libraries(${name} PRIVATE PkgConfig::CAMERA_DRIVER_PLUGIN_GST yaml-cpp)
    set_target_properties(${name} PROPERTIES PREFIX "libgst" CXX_VISIBILITY_PRESET hidden)
endfunction()
