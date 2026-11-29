#include "camera_driver/elements/mkv_playback_element.hpp"
#include "camera_driver/element_registry.hpp"
#include "camera_driver/hw_detect.hpp"
#include "camera_driver/lflogger.hpp"
#include "camera_driver/metadata/metadata_io.hpp"
#include "camera_driver/pipeline/pipeline.hpp"
#include <atomic>
#include <fmt/format.h>
#include <stdexcept>
#include <iomanip>
#include <sstream>

namespace camera_driver {

namespace {
static std::atomic<int> g_mkv_playback_id{0};
} // namespace

MkvPlaybackElement::MkvPlaybackElement(std::string location)
    : UnresolvedSegment("mkv_playback_" + std::to_string(g_mkv_playback_id++), {})
    , location_(std::move(location))
{
    auto* self = this;
    auto resolver = [self](const PipelineContext& ctx) -> ResolvedSegment {
        auto& log = LockFreeLogger::getInstance();

        auto info = metadata_io::readRecordingInfo(self->location_);
        if (ctx.pipeline) {
            for (auto& [key, value] : info.metadata)
                ctx.pipeline->scratchpad()->set(key, std::move(value));
        }

        // nvv4l2decoder is DeepStream's cross-platform (Jetson + dGPU)
        // hardware decoder and outputs NVMM directly — required for
        // UndistortElement's nvdewarper path. Prefer it; fall back to
        // vanilla NVDEC, then software.
        std::string decoder;
        ResolvedSegment seg;
        seg.name = self->name_;
        seg.input_caps.is_any = true;

        if (info.media_type != "video/x-h264") {
            decoder = "decodebin";
            seg.output_caps.is_any = true;
        } else if (ctx.hw.has_nvv4l2h264dec) {
            decoder = "nvv4l2decoder";
            seg.output_caps.format = PixelFormat::NV12_NVMM;
            seg.output_caps.is_nvmm = true;
        } else if (ctx.hw.has_nvh264dec) {
            decoder = "nvh264dec";
            seg.output_caps.format = PixelFormat::NV12;
        } else if (ctx.hw.has_avdec_h264) {
            decoder = "avdec_h264";
            seg.output_caps.format = PixelFormat::I420;
        } else {
            throw std::runtime_error(
                "MkvPlaybackElement: no H264 decoder available (install NVIDIA "
                "DeepStream decode plugins, or gstreamer1.0-libav for avdec_h264)");
        }

        std::ostringstream location;
        location << std::quoted(self->location_);
        seg.gst_string = fmt::format("filesrc location={} ! matroskademux name={}_demux {}_demux.video_0 ! {}{}",
            location.str(), self->name_, self->name_, info.media_type == "video/x-h264" ? "h264parse ! " : "", decoder);

        log.info("mkv_playback", fmt::format("{} playing back {} via {}",
            self->name_, self->location_, decoder));
        return seg;
    };

    *static_cast<UnresolvedSegment*>(this) = UnresolvedSegment(name_, std::move(resolver), preferredInputFormats());
}

} // namespace camera_driver

REGISTER_PIPELINE_ELEMENT(MkvPlaybackElement, [](const YAML::Node& cfg) {
    return std::make_shared<camera_driver::MkvPlaybackElement>(
        cfg["location"].as<std::string>());
});
