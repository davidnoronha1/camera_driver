#pragma once

#include "hw_caps.hpp"
#include "pipeline/caps.hpp"
#include "scratchpad.hpp"
#include <any>
#include <memory>
#include <vector>
#include <yaml-cpp/yaml.h>

namespace camera_driver {

struct FrameContext {
    YAML::Node settings;
    std::shared_ptr<Scratchpad> scratchpad;
    std::any state; // Per configured element; useful for calibration and cached maps.
};

struct FramePlan {
    const std::string& instance_name;
    const hw::HWCaps& hardware;
    const Caps& upstream;
    const std::vector<PixelFormat>& downstream;
    std::string pipeline; // Starts with this callback. Clear for passthrough or replace for hardware.
    Caps output_caps;
};

inline constexpr char frame_formats[] = "video/x-raw,format=(string){RGB,BGR,RGBA,BGRA,GRAY8,NV12,I420}";

struct FramePluginOptions {
    const char* description = "Raw video frame callback";
    const char* input_caps = frame_formats;
    const char* output_caps = nullptr; // Inherit input_caps.
    std::vector<PixelFormat> preferred_inputs;
    YAML::Node defaults;
    void (*prepare)(FrameContext&, FramePlan&) = nullptr;
};

namespace detail {
inline constexpr char frame_descriptor_key[] = "camera-driver-frame-descriptor-v1";
inline constexpr char frame_instance_key[] = "camera-driver-frame-instance-v1";
inline constexpr char frame_context_key[] = "camera-driver-frame-context-v1";
using FrameContexts = std::vector<std::shared_ptr<FrameContext>>;
}
} // namespace camera_driver
