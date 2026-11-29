#include "camera_driver/publishers/nv_unixfd_publisher.hpp"
#include "camera_driver/element_registry.hpp"
#include "camera_driver/hw_detect.hpp"
#include "camera_driver/lflogger.hpp"
#include <atomic>
#include <dlfcn.h>
#include <fmt/format.h>

namespace camera_driver {

namespace {
static std::atomic<int> g_nvfd_id{0};

// The core also runs on machines without the CUDA SDK or driver.
bool cudaDeviceAvailable() {
    void* driver = dlopen("libcuda.so.1", RTLD_LAZY | RTLD_LOCAL);
    if (!driver) return false;
    auto init = reinterpret_cast<int (*)(unsigned)>(dlsym(driver, "cuInit"));
    auto deviceCount = reinterpret_cast<int (*)(int*)>(dlsym(driver, "cuDeviceGetCount"));
    int count = 0;
    bool available = init && deviceCount && init(0) == 0 && deviceCount(&count) == 0 && count > 0;
    dlclose(driver);
    return available;
}
} // namespace

NVUnixFDPublisher::NVUnixFDPublisher(std::string socket_path)
    : socket_path_(std::move(socket_path))
{
    name_      = "nv_unixfd_" + std::to_string(g_nvfd_id++);
    const auto& hw = hw::probe();
    available_ = hw.has_nvunixfdsink && cudaDeviceAvailable();
    if (!available_) {
        LockFreeLogger::getInstance().warn("nv_unixfd", fmt::format(
            "NVUnixFDPublisher disabled for {}: {}. Frames on this branch will be discarded.",
            socket_path_, !hw.has_nvunixfdsink ? "missing DeepStream nvunixfdsink plugin" :
            "no usable CUDA device. Check the NVIDIA driver and GPU access"));
    }

    if (available_) {
        gst_string_ = fmt::format("capsfilter name={}_requires_NVMM caps=video/x-raw(memory:NVMM) ! "
            "nvunixfdsink name={} socket-path={} sync=false", name_, name_, socket_path_);
    } else {
        gst_string_ = "fakesink sync=false";
    }
}

std::vector<PixelFormat> NVUnixFDPublisher::preferredInputFormats() const {
    if (available_) return { PixelFormat::NV12_NVMM };
    return {};
}

void NVUnixFDPublisher::setup(Pipeline* /*parent*/) {
    auto& log = LockFreeLogger::getInstance();
    if (available_) {
        log.info("nv_unixfd", fmt::format("{} requires video/x-raw(memory:NVMM) → {}", name_, socket_path_));
    }
}

} // namespace camera_driver

REGISTER_PIPELINE_ELEMENT(NVUnixFDPublisher, [](const YAML::Node& cfg) {
    return std::make_shared<camera_driver::NVUnixFDPublisher>(
        cfg["socket"].as<std::string>("/tmp/camera_nv.sock"));
});
