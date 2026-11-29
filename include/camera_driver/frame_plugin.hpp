#pragma once

#include "frame_plugin_options.hpp"
#include <array>
#include <cstdint>
#include <span>
#include <string_view>

namespace camera_driver {

template<class Byte>
struct FramePlane {
    Byte* data;
    int width;           // Pixels in this plane
    int height;
    int bytes_per_pixel;
    int stride;          // Distance in bytes between consecutive rows
};

template<class Byte>
struct FrameView {
    int width, height;
    std::string_view format;
    std::span<const FramePlane<Byte>> planes;
};

using InputFrame = FrameView<const std::uint8_t>;
using OutputFrame = FrameView<std::uint8_t>;

} // namespace camera_driver

#include "detail/frame_plugin_adapter.hpp"

// Each module exports one named element. Frame memory is borrowed for the call.
#define CAMERA_DRIVER_FRAME_FILTER(Name, Function, ...) CAMERA_DRIVER_FRAME_MODULE(Name, Function, Filter __VA_OPT__(,) __VA_ARGS__)
#define CAMERA_DRIVER_IN_PLACE_FILTER(Name, Function, ...) CAMERA_DRIVER_FRAME_MODULE(Name, Function, InPlace __VA_OPT__(,) __VA_ARGS__)
#define CAMERA_DRIVER_FRAME_SINK(Name, Function, ...) CAMERA_DRIVER_FRAME_MODULE(Name, Function, Sink __VA_OPT__(,) __VA_ARGS__)
#define CAMERA_DRIVER_FRAME_PUBLISHER(Name, Function, ...) CAMERA_DRIVER_FRAME_SINK(Name, Function __VA_OPT__(,) __VA_ARGS__)
