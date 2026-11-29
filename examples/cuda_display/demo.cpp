#include "camera_driver/element_registry.hpp"
#include "camera_driver/elements/nv_cuda_callback.hpp"
#include "red_tint.hpp"

REGISTER_PIPELINE_ELEMENT(RedTint, [](const YAML::Node&) {
    return camera_driver::NvCUDACallback::inPlace(camera_driver_demo::applyRedTint);
});
