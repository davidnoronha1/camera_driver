#pragma once

#include "camera_driver/elements/cuda_frame.hpp"

namespace camera_driver_demo {

// Tint the interleaved NV12 chroma plane, preserving luma.
void applyRedTint(const camera_driver::CudaFrame& frame);

} // namespace camera_driver_demo
