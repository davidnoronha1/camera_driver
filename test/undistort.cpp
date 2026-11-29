#include "camera_driver/elements/undistort_element.hpp"
#include "camera_driver/metadata/camera_metadata.hpp"
#include "camera_driver/pipeline/pipeline.hpp"
#include <filesystem>
#include <fstream>
#include <iostream>

using namespace camera_driver;

namespace {
void require(bool ok, const char* message) {
    if (!ok) throw std::runtime_error(message);
}

void checkPreparation(bool gpu) {
    std::filesystem::path config;
    {
        Pipeline pipeline;
        PipelineContext build;
        build.pipeline = &pipeline;
        build.upstream_caps.format = PixelFormat::BGR;
        build.hw.has_nvvidconv = build.hw.has_nvdewarper = gpu;
        build.hw.nvvidconv_name = "nvvideoconvert";

        UndistortElement element;
        auto bypass = element.resolve(build);
        require(bypass.gst_string.empty() && bypass.output_caps.format == PixelFormat::BGR,
                "Missing calibration should preserve upstream caps");

        CameraMetadata original;
        auto& c = original.calibration.emplace();
        c.width = 19;
        c.height = 11;
        c.K = {12, 0, 9, 0, 12, 5, 0, 0, 1};
        c.D = {1, 2, 3, 4, 5};
        c.distortion_model = "plumb_bob";
        original.pose.emplace().frame_id = "left_camera";
        pipeline.scratchpad()->set(Scratchpad::kCameraMetadataKey, original.toYaml());
        auto result = element.resolve(build);

        auto rectified = CameraMetadata::fromYaml(pipeline.scratchpad()->get(Scratchpad::kCameraMetadataKey).value());
        const auto& out = rectified.calibration.value();
        require(out.D.empty() && out.distortion_model.empty() && out.K == c.K &&
                out.width == c.width && out.height == c.height &&
                rectified.pose.value().frame_id == "left_camera", "Incorrect rectified metadata");

        if (!gpu) {
            require(result.output_caps.format == PixelFormat::RGB && !result.output_caps.is_nvmm &&
                    result.gst_string.find("camera_driver_undistort") != std::string::npos,
                    "Expected the RGB frame callback");
            return;
        }
        require(result.output_caps.format == PixelFormat::RGBA && result.output_caps.is_nvmm &&
                result.gst_string.starts_with("nvvideoconvert ! video/x-raw(memory:NVMM),format=RGBA ! nvdewarper"),
                "Expected an NVMM dewarper plan");
        auto begin = result.gst_string.find('"'), end = result.gst_string.rfind('"');
        require(begin < end, "Missing dewarper configuration path");
        config = result.gst_string.substr(begin + 1, end - begin - 1);
        std::ifstream file(config);
        std::string contents{std::istreambuf_iterator<char>(file), {}};
        require(contents.find("distortion=1;2;5;3;4\n") != std::string::npos,
                "Incorrect radial/tangential coefficient order");
    }
    require(!std::filesystem::exists(config), "Dewarper config outlived the pipeline");
}
} // namespace

int main(int argc, char** argv) {
    gst_init(&argc, &argv);
    try {
        checkPreparation(false);
        checkPreparation(true);
    } catch (const std::exception& e) {
        std::cerr << e.what() << '\n';
        return 1;
    }
}
