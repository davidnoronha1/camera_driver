#pragma once

#include <string>

namespace hw {

struct HWCaps {
    bool has_nvjpegenc     = false; // NVIDIA JPEG encoder
    bool has_nvh264enc     = false; // NVIDIA H.264 encoder (desktop/dGPU)
    bool has_nvv4l2h264enc = false; // NVIDIA V4L2 M2M H.264 encoder
    bool has_nvvidconv     = false; // NVIDIA NVMM colorspace converter (nvvidconv or nvvideoconvert)
    bool has_nvunixfdsink  = false; // NVIDIA Unix FD sink (GPU zero-copy)
    bool has_nvunixfdsrc   = false; // NVIDIA Unix FD source (GPU zero-copy)
    bool has_qsvh264enc    = false; // Intel Quick Sync H.264
    bool has_v4l2h264enc   = false; // Generic V4L2 M2M H.264 encoder
    bool has_jpegenc       = false; // Software JPEG encoder
    bool has_x264enc       = false; // Software H.264 encoder (libx264)

    bool has_nvv4l2h264dec = false; // NVIDIA V4L2 M2M H.264 decoder (Jetson + dGPU, DeepStream)
    bool has_nvh264dec     = false; // NVDEC H.264 decoder (desktop/dGPU, vanilla nvcodec)
    bool has_avdec_h264    = false; // Software H.264 decoder (libav)
    bool has_nvdewarper    = false; // DeepStream lens correction/dewarp element

    // Actual element name to use for NVMM colorspace conversion.
    // Either "nvvidconv" or "nvvideoconvert" depending on which is installed.
    std::string nvvidconv_name;
};

} // namespace hw
