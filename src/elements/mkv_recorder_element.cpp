#include "camera_driver/elements/mkv_recorder_element.hpp"
#include "camera_driver/element_registry.hpp"
#include "camera_driver/lflogger.hpp"
#include "camera_driver/pipeline/pipeline.hpp"
#include <atomic>
#include <fmt/format.h>
#include "camera_driver/metadata/metadata_io.hpp"
#include <stdexcept>

namespace camera_driver {

namespace {
static std::atomic<int> g_mkv_id{0};
} // namespace

MkvRecorderElement::MkvRecorderElement(std::string location)
    : UnresolvedSegment("mkv_recorder_" + std::to_string(g_mkv_id++), {}, {
          PixelFormat::H264,
          PixelFormat::MJPEG,
          PixelFormat::I420,
          PixelFormat::NV12,
          PixelFormat::RGB,
          PixelFormat::BGR,
          PixelFormat::YUYV,
      })
    , location_(std::move(location))
{
    auto* self = this;
    auto resolver = [self](const PipelineContext& ctx) -> ResolvedSegment {
        PixelFormat input = ctx.upstream_caps.format;
        ResolvedSegment seg;
        seg.name = self->name_;
        seg.input_caps = ctx.upstream_caps;
        seg.output_caps = ctx.upstream_caps;

        std::string prefix;
        if (input == PixelFormat::H264 || input == PixelFormat::H264_NVMM)
            prefix = "h264parse ! ";
        else if (input == PixelFormat::NV12_NVMM || ctx.upstream_caps.is_nvmm) {
            if (!ctx.hw.has_nvvidconv) throw std::runtime_error("MKV recording of raw NVMM requires nvvidconv");
            prefix = ctx.hw.nvvidconv_name + " ! video/x-raw,format=I420 ! ";
        } else if (input != PixelFormat::MJPEG)
            prefix = "videoconvert ! video/x-raw,format=(string){I420,BGR,RGB,YUY2,GRAY8} ! ";

        seg.gst_string = fmt::format("{}matroskamux name={}_mux ! filesink name={}_sink",
                                     prefix, self->name_, self->name_);
        return seg;
    };
    *static_cast<UnresolvedSegment*>(this) = UnresolvedSegment(name_, std::move(resolver), preferredInputFormats());
}

void MkvRecorderElement::setup(Pipeline* parent) {
    GstElement* el = parent->getGstElement(name_ + "_mux");
    if (!el) throw std::runtime_error("MkvRecorderElement: matroskamux '" + name_ + "_mux' not found");
    mux_ = el;

    auto* file = parent->getGstElement(name_ + "_sink");
    if (!file) throw std::runtime_error("MKV recorder has no file sink");
    g_object_set(file, "location", location_.c_str(), nullptr);
    gst_object_unref(file);
    scratchpad_ = parent->scratchpad();
    video_pad_ = gst_element_get_static_pad(mux_, "video_0");
    if (!video_pad_) throw std::runtime_error("MKV recorder has no video input pad");
    probe_id_ = gst_pad_add_probe(video_pad_, GST_PAD_PROBE_TYPE_EVENT_DOWNSTREAM,
        [](GstPad*, GstPadProbeInfo* info, gpointer data) {
            if (GST_EVENT_TYPE(GST_PAD_PROBE_INFO_EVENT(info)) == GST_EVENT_EOS) {
                auto* recorder = static_cast<MkvRecorderElement*>(data);
                try {
                    recorder->writeMetadata();
                } catch (const std::exception& e) {
                    GST_ELEMENT_ERROR(recorder->mux_, STREAM, MUX, ("Could not save recording metadata: %s", e.what()), (nullptr));
                }
            }
            return GST_PAD_PROBE_OK;
        }, this, nullptr);
    parent->requireRecordingFinalization();

    LockFreeLogger::getInstance().info("mkv_recorder",
        fmt::format("{} recording to {}", name_, location_));
}

void MkvRecorderElement::bringdown(Pipeline* /*parent*/) {
    if (video_pad_) {
        gst_pad_remove_probe(video_pad_, probe_id_);
        gst_object_unref(video_pad_);
        video_pad_ = nullptr;
    }
    if (mux_) { gst_object_unref(mux_); mux_ = nullptr; }
}

void MkvRecorderElement::setMetadata(const CameraMetadata& metadata) {
    setMetadataYaml(metadata.toYaml());
}

void MkvRecorderElement::setMetadataYaml(std::string yaml) {
    std::lock_guard lock(metadata_mutex_);
    camera_override_ = std::move(yaml);
}

void MkvRecorderElement::writeMetadata() {
    auto entries = scratchpad_->snapshot();
    {
        std::lock_guard lock(metadata_mutex_);
        if (camera_override_) entries[Scratchpad::kCameraMetadataKey] = *camera_override_;
    }
    if (entries.empty()) return;
    const auto tag_value = metadata_io::recordingComment(entries);
    GstTagList* tags = gst_tag_list_new(GST_TAG_COMMENT, tag_value.c_str(), nullptr);
    gst_tag_setter_merge_tags(GST_TAG_SETTER(mux_), tags, GST_TAG_MERGE_REPLACE);
    gst_tag_list_unref(tags);
}

} // namespace camera_driver

REGISTER_PIPELINE_ELEMENT(MkvRecorderElement, [](const YAML::Node& cfg) {
    auto element = std::make_shared<camera_driver::MkvRecorderElement>(
        cfg["location"].as<std::string>());

    if (cfg["metadata_file"]) {
        element->setMetadataYaml(camera_driver::metadata_io::readMetadataYaml(cfg["metadata_file"].as<std::string>()));
    } else if (cfg["calibration_file"]) {
        element->setMetadataYaml(camera_driver::metadata_io::readCalibrationYaml(cfg["calibration_file"].as<std::string>()));
    }
    return element;
});
