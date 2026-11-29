cmake_minimum_required(VERSION 3.17) # FindCUDAToolkit requires 3.17+
project(camera_driver CXX)
set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

if(CMAKE_COMPILER_IS_GNUCXX OR CMAKE_CXX_COMPILER_ID MATCHES "Clang")
    add_compile_options("$<$<COMPILE_LANGUAGE:CXX>:-Wall;-Wextra;-Wpedantic>")
endif()

# ── Options ──────────────────────────────────────────────────────────────────
option(CAMERA_DRIVER_WITH_ROS2    "Enable ROS2 publisher and node"  OFF)
option(CAMERA_DRIVER_WITH_RTSP    "Enable RTSP pipeline support"    ON)
option(CAMERA_DRIVER_WITH_CUDA    "Enable NvCUDACallback (NvBufSurface + GstCudaMemory)" OFF)
option(CAMERA_DRIVER_WITH_ICEORYX "Enable IceOryxPublisher (requires system-installed iceoryx_posh)" OFF)

# Root of the DeepStream SDK install, used to locate nvbufsurface headers/libs
# when CAMERA_DRIVER_WITH_CUDA is enabled.
set(CAMERA_DRIVER_DEEPSTREAM_DIR "/opt/nvidia/deepstream/deepstream" CACHE PATH
    "DeepStream SDK root (expects sources/includes/ and lib/ beneath it)")

set(CAMERA_DRIVER_ELEMENT_SOURCES "" CACHE STRING "Additional registered pipeline element .cpp files")

# ── Core dependencies ────────────────────────────────────────────────────────
find_package(PkgConfig REQUIRED)

pkg_check_modules(GST REQUIRED
    gstreamer-1.0>=1.18
    gstreamer-app-1.0>=1.18
    gstreamer-video-1.0>=1.18)

find_package(fmt REQUIRED)
find_package(yaml-cpp REQUIRED)
# Keep OpenCV image codecs out of the driver: their libjpeg can conflict with
# DeepStream's nvjpegenc. The optional flip example uses only opencv_core.

# ── Core library (no ROS2 dependency) ────────────────────────────────────────
set(CORE_SOURCES
    src/element_registry.cpp
    src/pipeline/pipeline.cpp
    src/elements/gst_element.cpp
    src/elements/v4l2_src_element.cpp
    src/elements/rtsp_src_element.cpp
    src/elements/nv_unixfd_src_element.cpp
    src/elements/o_video_resize_convert.cpp
    src/elements/mux_element.cpp
    src/elements/auto_video_converter.cpp
    src/elements/mkv_recorder_element.cpp
    src/elements/mkv_playback_element.cpp
    ${CAMERA_DRIVER_ELEMENT_SOURCES}
    src/elements/undistort_element.cpp
    src/elements/infer_server_element.cpp
    src/gst/undistort_filter.cpp
    src/publishers/mjpeg_publisher.cpp
    src/publishers/nv_unixfd_publisher.cpp
    src/publishers/custom_publisher.cpp
    src/publishers/display_publisher.cpp
    src/pipelines/yaml_pipeline.cpp
    src/metadata/camera_metadata.cpp
    src/metadata/metadata_io.cpp
    src/scratchpad_server.cpp
)

set_source_files_properties(src/gst/undistort_filter.cpp PROPERTIES COMPILE_DEFINITIONS CAMERA_DRIVER_EMBED_FRAME_PLUGIN)

add_library(camera_driver_core STATIC ${CORE_SOURCES})

target_include_directories(camera_driver_core
    PUBLIC
        $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
        $<INSTALL_INTERFACE:include>
        ${GST_INCLUDE_DIRS})

target_link_libraries(camera_driver_core
    PUBLIC
        fmt::fmt
        yaml-cpp
    PRIVATE
        ${GST_LIBRARIES}
        ${CMAKE_DL_LIBS})

foreach(element_source IN LISTS CAMERA_DRIVER_ELEMENT_SOURCES)
    get_filename_component(element_path "${element_source}" REALPATH BASE_DIR "${CMAKE_CURRENT_SOURCE_DIR}")
    set_source_files_properties("${element_path}" PROPERTIES COMPILE_DEFINITIONS CAMERA_DRIVER_EMBED_FRAME_PLUGIN)
    if(element_path STREQUAL "${CMAKE_CURRENT_SOURCE_DIR}/examples/flip_horizontal.cpp")
        find_package(OpenCV REQUIRED COMPONENTS core)
        target_link_libraries(camera_driver_core PRIVATE opencv_core)
    endif()
endforeach()

target_compile_options(camera_driver_core PRIVATE ${GST_CFLAGS_OTHER})

# ── Optional: RTSP pipeline ──────────────────────────────────────────────────
if(CAMERA_DRIVER_WITH_RTSP)
    pkg_check_modules(GST_RTSP
        gstreamer-rtsp-1.0>=1.18
        gstreamer-rtsp-server-1.0>=1.18)
endif()

if(CAMERA_DRIVER_WITH_RTSP AND GST_RTSP_FOUND)
    target_sources(camera_driver_core PRIVATE src/pipelines/rtsp_pipeline.cpp)
    target_compile_definitions(camera_driver_core PUBLIC CAMERA_DRIVER_WITH_RTSP)
    target_include_directories(camera_driver_core PRIVATE ${GST_RTSP_INCLUDE_DIRS})
    target_link_libraries(camera_driver_core PRIVATE ${GST_RTSP_LIBRARIES})
elseif(CAMERA_DRIVER_WITH_RTSP AND NOT GST_RTSP_FOUND)
    message(WARNING "gstreamer-rtsp-server-1.0 not found — RTSP support disabled. "
        "Install libgstrtspserver-1.0-dev to enable it.")
endif()

# ── Optional: NvCUDACallback (NvBufSurface + GstCudaMemory) ─────────────────
if(CAMERA_DRIVER_WITH_CUDA)
    find_package(CUDAToolkit)
    pkg_check_modules(GST_CUDA gstreamer-cuda-1.0>=1.20)

    find_path(CAMERA_DRIVER_NVBUFSURFACE_INCLUDE_DIR nvbufsurface.h
        PATHS "${CAMERA_DRIVER_DEEPSTREAM_DIR}/sources/includes")
    find_library(CAMERA_DRIVER_NVBUFSURFACE_LIB nvbufsurface
        PATHS "${CAMERA_DRIVER_DEEPSTREAM_DIR}/lib")
    find_library(CAMERA_DRIVER_NVBUFSURFTRANSFORM_LIB nvbufsurftransform
        PATHS "${CAMERA_DRIVER_DEEPSTREAM_DIR}/lib")

    set(CAMERA_DRIVER_CUDA_DEPS_FOUND FALSE)
    if(CUDAToolkit_FOUND AND GST_CUDA_FOUND AND CAMERA_DRIVER_NVBUFSURFACE_INCLUDE_DIR
            AND CAMERA_DRIVER_NVBUFSURFACE_LIB AND CAMERA_DRIVER_NVBUFSURFTRANSFORM_LIB)
        set(CAMERA_DRIVER_CUDA_DEPS_FOUND TRUE)
    endif()
endif()

if(CAMERA_DRIVER_WITH_CUDA AND CAMERA_DRIVER_CUDA_DEPS_FOUND)
    target_sources(camera_driver_core PRIVATE src/elements/nv_cuda_callback.cpp)
    target_compile_definitions(camera_driver_core PUBLIC CAMERA_DRIVER_WITH_CUDA)
    target_include_directories(camera_driver_core PRIVATE
        ${GST_CUDA_INCLUDE_DIRS}
        ${CAMERA_DRIVER_NVBUFSURFACE_INCLUDE_DIR})
    target_link_libraries(camera_driver_core PRIVATE
        CUDA::cuda_driver
        CUDA::cudart
        ${GST_CUDA_LIBRARIES}
        ${CAMERA_DRIVER_NVBUFSURFACE_LIB}
        ${CAMERA_DRIVER_NVBUFSURFTRANSFORM_LIB})
elseif(CAMERA_DRIVER_WITH_CUDA AND NOT CAMERA_DRIVER_CUDA_DEPS_FOUND)
    message(WARNING "CUDA/gstreamer-cuda-1.0/DeepStream nvbufsurface deps not found — "
        "NvCUDACallback disabled. Install the CUDA toolkit, "
        "libgstreamer-plugins-bad1.0-dev, and set CAMERA_DRIVER_DEEPSTREAM_DIR "
        "to your DeepStream SDK root to enable it.")
endif()

if(NOT (CAMERA_DRIVER_WITH_CUDA AND CAMERA_DRIVER_CUDA_DEPS_FOUND))
    target_sources(camera_driver_core PRIVATE src/elements/nv_cuda_callback_unavailable.cpp)
endif()

# ── Optional: CUDA display demo ──────────────────────────────────────────────
option(CAMERA_DRIVER_BUILD_CUDA_DEMO "Build the CUDA red-tint callback demo" OFF)
if(CAMERA_DRIVER_BUILD_CUDA_DEMO)
    if(NOT (CAMERA_DRIVER_WITH_CUDA AND CAMERA_DRIVER_CUDA_DEPS_FOUND))
        message(WARNING "CAMERA_DRIVER_BUILD_CUDA_DEMO requires CAMERA_DRIVER_WITH_CUDA "
            "with all its deps found — cuda_display_demo disabled.")
    else()
        # red_tint.cu (the demo's red-tint kernel) needs an actual CUDA
        # compiler, which find_package(CUDAToolkit) above does not require.
        find_program(CAMERA_DRIVER_NVCC nvcc HINTS "${CUDAToolkit_BIN_DIR}")
        if(CAMERA_DRIVER_NVCC)
            enable_language(CUDA)
            set(CMAKE_CUDA_STANDARD 17)
            # Covers Turing through Ada (desktop dGPUs); override with
            # -DCMAKE_CUDA_ARCHITECTURES=... for other targets (e.g. Jetson).
            if(NOT CMAKE_CUDA_ARCHITECTURES)
                set(CMAKE_CUDA_ARCHITECTURES 75 80 86 89)
            endif()

            add_executable(cuda_display_demo
                src/main_standalone.cpp
                examples/cuda_display/demo.cpp
                examples/cuda_display/red_tint.cu)
            target_compile_definitions(cuda_display_demo PRIVATE
                CAMERA_DRIVER_DEFAULT_CONFIG="${CMAKE_CURRENT_SOURCE_DIR}/examples/cuda_display/pipeline.yaml")
            target_link_libraries(cuda_display_demo PRIVATE
                -Wl,--whole-archive camera_driver_core -Wl,--no-whole-archive
                CUDA::cudart)
        else()
            message(WARNING "nvcc not found — cuda_display_demo disabled (its "
                "red-tint kernel needs a CUDA compiler, not just the runtime).")
        endif()
    endif()
endif()

# ── Optional: IceOryxPublisher (raw frames over iceoryx shared memory) ──────
if(CAMERA_DRIVER_WITH_ICEORYX)
    find_package(iceoryx_platform 2.95.8 QUIET)
    find_package(iceoryx_hoofs    2.95.8 QUIET)
    find_package(iceoryx_posh     2.95.8 QUIET)
endif()

if(CAMERA_DRIVER_WITH_ICEORYX AND iceoryx_posh_FOUND)
    target_sources(camera_driver_core PRIVATE src/publishers/iceoryx_publisher.cpp)
    target_compile_definitions(camera_driver_core PUBLIC CAMERA_DRIVER_WITH_ICEORYX)
    target_link_libraries(camera_driver_core PRIVATE iceoryx_posh::iceoryx_posh)
elseif(CAMERA_DRIVER_WITH_ICEORYX AND NOT iceoryx_posh_FOUND)
    message(WARNING "iceoryx_posh (>=2.95.8) not found — IceOryxPublisher disabled. "
        "Install iceoryx_platform/iceoryx_hoofs/iceoryx_posh to enable it.")
endif()

# ── Standalone executable (pure CMake, no ROS2) ──────────────────────────────
add_executable(camera_driver_exe src/main_standalone.cpp)
# --whole-archive forces every object file in the static library to be linked,
# so REGISTER_PIPELINE_ELEMENT static initializers are not pruned by the linker.
target_link_libraries(camera_driver_exe PRIVATE
    -Wl,--whole-archive camera_driver_core -Wl,--no-whole-archive)
# Embed an rpath to any absolute-path libs linked in above (notably the
# DeepStream nvbufsurface/nvbufsurftransform libs under
# CAMERA_DRIVER_DEEPSTREAM_DIR/lib, which live outside the system's ld.so
# search path). Without this, cmake --install strips the build-tree rpath
# and the installed binary fails at runtime with "cannot open shared object
# file" even though it linked fine.
set_target_properties(camera_driver_exe PROPERTIES INSTALL_RPATH_USE_LINK_PATH TRUE)

if(BUILD_TESTING)
    enable_testing()
    enable_language(C)
    include(cmake/CameraDriverFramePlugin.cmake)
    camera_driver_add_frame_plugin(CFrameCheck test/frame_plugin_c.c)
    camera_driver_add_frame_plugin(FramePluginCheck test/frame_plugin.cpp)
    file(GENERATE OUTPUT "${CMAKE_CURRENT_BINARY_DIR}/frame_plugin_$<CONFIG>.yaml"
        INPUT "${CMAKE_CURRENT_SOURCE_DIR}/test/frame_plugin.yaml.in")
    add_executable(undistort_test test/undistort.cpp)
    target_link_libraries(undistort_test PRIVATE -Wl,--whole-archive camera_driver_core -Wl,--no-whole-archive)
    add_executable(mkv_recording_test test/mkv_recording.cpp)
    target_link_libraries(mkv_recording_test PRIVATE -Wl,--whole-archive camera_driver_core -Wl,--no-whole-archive)
    add_test(NAME mkv_recording_metadata COMMAND mkv_recording_test)
    set_tests_properties(mkv_recording_metadata PROPERTIES TIMEOUT 20)
    add_test(NAME undistort_preparation COMMAND undistort_test)
    add_test(NAME frame_plugin_context
        COMMAND camera_driver_exe "${CMAKE_CURRENT_BINARY_DIR}/frame_plugin_$<CONFIG>.yaml")
endif()

install(DIRECTORY include/ DESTINATION include)
install(FILES cmake/CameraDriverFramePlugin.cmake cmake/frame_plugin_c.cpp DESTINATION share/camera_driver/cmake)

# ── Optional: ROS2 publisher + ROS2 node ─────────────────────────────────────
if(CAMERA_DRIVER_WITH_ROS2)
    find_package(ament_cmake REQUIRED)
    find_package(rclcpp REQUIRED)
    find_package(rclcpp_components REQUIRED)
    find_package(sensor_msgs REQUIRED)
    find_package(std_msgs REQUIRED)
    find_package(image_transport QUIET)
    find_package(camera_info_manager REQUIRED)

    add_library(camera_driver_ros2 STATIC src/publishers/ros2_publisher.cpp src/elements/ros2_source.cpp src/ros2_pipeline.cpp)
    set_target_properties(camera_driver_core camera_driver_ros2 PROPERTIES POSITION_INDEPENDENT_CODE ON)
    target_compile_definitions(camera_driver_ros2 PUBLIC CAMERA_DRIVER_WITH_ROS2)
    target_link_libraries(camera_driver_ros2 PUBLIC camera_driver_core)
    ament_target_dependencies(camera_driver_ros2
        PUBLIC rclcpp sensor_msgs camera_info_manager)

    if(image_transport_FOUND)
        target_compile_definitions(camera_driver_ros2 PUBLIC CAMERA_DRIVER_WITH_IMAGE_TRANSPORT)
        ament_target_dependencies(camera_driver_ros2 PUBLIC image_transport)
    else()
        message(WARNING "image_transport unavailable. ROS2Source and ROS2Publisher support raw sensor_msgs/Image only.")
    endif()

    add_library(camera_driver_component SHARED src/ros2_component.cpp)
    target_link_libraries(camera_driver_component PRIVATE camera_driver_ros2
        -Wl,--whole-archive camera_driver_core -Wl,--no-whole-archive)
    ament_target_dependencies(camera_driver_component PUBLIC rclcpp_components)
    rclcpp_components_register_nodes(camera_driver_component "camera_driver::PipelineComponent")
    set_target_properties(camera_driver_component PROPERTIES INSTALL_RPATH_USE_LINK_PATH TRUE)
    install(TARGETS camera_driver_component LIBRARY DESTINATION lib)

    add_executable(camera_driver_ros2_node src/ros2_node.cpp)
    target_compile_definitions(camera_driver_ros2_node PRIVATE CAMERA_DRIVER_WITH_ROS2)
    target_link_libraries(camera_driver_ros2_node PRIVATE camera_driver_ros2
        -Wl,--whole-archive camera_driver_core -Wl,--no-whole-archive)

    install(TARGETS camera_driver_ros2_node camera_driver_exe
        DESTINATION lib/${PROJECT_NAME})
    install(DIRECTORY launch resource
        DESTINATION share/${PROJECT_NAME})
    install(DIRECTORY config
        DESTINATION share/${PROJECT_NAME})

    if(BUILD_TESTING)
        find_package(Python3 REQUIRED COMPONENTS Interpreter)
        add_executable(ros2_frame_ownership_test test/ros2_frame_ownership.cpp)
        target_link_libraries(ros2_frame_ownership_test PRIVATE camera_driver_ros2)
        add_test(NAME ros2_frame_ownership COMMAND ros2_frame_ownership_test)
        add_test(NAME ros2_component_frames COMMAND "${Python3_EXECUTABLE}"
            "${CMAKE_CURRENT_SOURCE_DIR}/test/ros2_component.py")
        find_package(ament_lint_auto REQUIRED)
        ament_lint_auto_find_test_dependencies()
    endif()

    ament_package()
else()
    install(TARGETS camera_driver_exe DESTINATION bin)
    install(DIRECTORY config/ DESTINATION share/camera_driver/config)
endif()
