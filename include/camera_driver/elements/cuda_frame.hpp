#pragma once

#include "../pipeline/caps.hpp"
#include <cuda.h>
#include <cstddef>
#include <vector>

namespace camera_driver {

// One GPU-resident image plane. Valid only for the duration of the
// CudaCallback invocation — the same device memory is reused next frame.
//
// Two mutually exclusive representations, distinguished by `array`:
//   - Linear (array == nullptr): `ptr` is a flat device pointer with row
//     pitch `pitch`, addressable directly (cuMemcpy2D, kernel args, etc.).
//     This is what dGPU buffers (NVBUF_MEM_CUDA_DEVICE/UNIFIED, GstCuda) use.
//   - CUDA array/texture (array != nullptr): `ptr`/`pitch` are unset. This is
//     what Jetson block-linear NVMM buffers (NVBUF_MEM_SURFACE_ARRAY, mapped
//     via EGL/cuGraphics interop) use — the data isn't flat device memory,
//     so you must bind it with cuTexObjectCreate/cuSurfObjectCreate.
struct CudaPlane {
    CUdeviceptr ptr    = 0;
    size_t      pitch  = 0;       // bytes per row, including any padding
    CUarray     array  = nullptr; // set instead of ptr/pitch for block-linear planes
    int         width  = 0;       // valid bytes per row (<= pitch); pixel width if array
    int         height = 0;       // rows
};

struct CudaFrame {
    std::vector<CudaPlane> planes; // e.g. NV12: [Y, UV]
    int         width  = 0;
    int         height = 0;
    PixelFormat format = PixelFormat::Unknown;
    int         gpu_id = 0;
};

} // namespace camera_driver
