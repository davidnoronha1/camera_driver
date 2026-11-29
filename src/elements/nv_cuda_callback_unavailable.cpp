#include "camera_driver/element_registry.hpp"

REGISTER_PIPELINE_ELEMENT(NvCUDACallback, [](const YAML::Node&)
    -> std::shared_ptr<camera_driver::PipelineElement> {
    throw std::runtime_error("NvCUDACallback requires CUDA support. Rebuild with "
        "CAMERA_DRIVER_WITH_CUDA=ON, the CUDA toolkit, GStreamer CUDA and DeepStream.");
});
