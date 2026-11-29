#pragma once

#include "../pipeline/pipeline_element.hpp"
#include "cuda_frame.hpp"
#include <functional>
#include <gst/app/gstappsink.h>
#include <memory>
#include <string>
#include <vector>

namespace camera_driver {

// NvCUDACallback — like CustomPublisher, but hands the callback GPU memory
// instead of a host-side buffer/cv::Mat. Accepts buffers backed by either:
//   - NVIDIA NVMM memory (video/x-raw(memory:NVMM), DeepStream/Jetson
//     NvBufSurface — produced by nvvidconv/nvv4l2*/nvunixfdsrc/etc.), or
//   - GstCudaMemory (video/x-raw(memory:CUDAMemory), desktop gst-plugins-bad
//     nvcodec elements such as cudaupload/nvcuvid).
// The callback gets pointers straight into the upstream buffer wherever
// possible (no copy): dGPU NVMM/GstCuda surfaces are already CUDA-addressable
// and are passed through as-is, and Jetson block-linear NVMM surfaces are
// exposed via EGL/cuGraphics interop as CUDA arrays (see CudaPlane). A
// NvBufSurfTransform copy is used only as a fallback when neither applies.
// Requires CAMERA_DRIVER_WITH_CUDA.
class NvCUDACallback : public PipelineElement {
public:
    // Invoked synchronously on the GStreamer streaming thread — do not block,
    // and do not retain the device pointers past the call (they are reused
    // for the next frame). Copy out via cuMemcpy if you need to keep them.
    using CudaCallback = std::function<void(const CudaFrame&)>;

    explicit NvCUDACallback(int gpu_id = 0);
    // A writable CUDAMemory stage. Finish GPU work before the callback returns.
    static std::shared_ptr<NvCUDACallback> inPlace(CudaCallback callback, int gpu_id = 0);
    ~NvCUDACallback() override;

    // Must be called before Pipeline::build().
    void setCallback(CudaCallback cb);

    void setup(Pipeline* parent) override;
    void bringdown(Pipeline* parent) override;

    bool isSink() const override { return !in_place_; }
    std::string gstString() const override { return gst_string_; }

    std::vector<PixelFormat> preferredInputFormats() const override {
        return { PixelFormat::NV12_NVMM, PixelFormat::NV12 };
    }
    Caps outputCapsFor(PixelFormat /*input*/) const override {
        Caps c; c.is_any = true; return c;
    }

private:
    bool in_place_ = false;
    GstPad* probe_pad_ = nullptr;
    gulong probe_id_ = 0;
    static GstPadProbeReturn onBuffer(GstPad*, GstPadProbeInfo*, gpointer);
    int          gpu_id_;
    std::string  gst_string_;
    CudaCallback callback_;

    GstAppSink* appsink_ = nullptr;

    // NvBufSurface-based converter for the NVMM path (defined in the .cpp to
    // keep DeepStream's SDK headers out of this public header). Only used as
    // a fallback when the source surface isn't already CUDA-addressable.
    struct NvmmConverter;
    std::unique_ptr<NvmmConverter> nvmm_;

    static GstFlowReturn onNewSample(GstAppSink* sink, gpointer data);
    void handleNvmmBuffer(GstBuffer* buf, PixelFormat format);
    bool handleCudaMemoryBuffer(GstBuffer* buf, GstCaps* caps, GstMapFlags access);

    // Jetson block-linear (NVBUF_MEM_SURFACE_ARRAY) path: maps surfaceList[0]
    // of `in_surf` (an NvBufSurface*, passed as void* to keep DeepStream's
    // SDK headers out of this public header) via EGL/cuGraphics interop and
    // invokes callback_ with CUDA-array planes, no copy. Returns false
    // (no-op otherwise) if interop isn't available/fails, so the caller can
    // fall back to NvBufSurfTransform. No-op stub on non-aarch64 builds.
    bool handleSurfaceArrayBuffer(void* in_surf, PixelFormat format);
};

} // namespace camera_driver
