#pragma once

#include "../metadata/camera_metadata.hpp"
#include "../pipeline/segment.hpp"
#include <gst/gst.h>
#include "../scratchpad.hpp"
#include <mutex>
#include <optional>
#include <string>

namespace camera_driver {

// Records the incoming video stream to a Matroska (.mkv) file. A sink
// element — plugs into MuxElement branches exactly like MJPEGPublisher /
// NVUnixFDPublisher do, so recording is just another fan-out branch.
//
// At EOS the muxer embeds a recording-wide snapshot of the pipeline scratchpad.
class MkvRecorderElement : public UnresolvedSegment {
public:
    explicit MkvRecorderElement(std::string location);
    ~MkvRecorderElement() override = default;

    bool isSink() const override { return true; }

    void setup(Pipeline* parent) override;
    void bringdown(Pipeline* parent) override;

    // Override the camera-metadata entry while retaining all other keys.
    void setMetadata(const CameraMetadata& metadata);
    void setMetadataYaml(std::string yaml);

private:
    std::string location_;
    GstElement* mux_ = nullptr;
    std::mutex metadata_mutex_;
    std::optional<std::string> camera_override_;
    std::shared_ptr<Scratchpad> scratchpad_;
    GstPad* video_pad_ = nullptr;
    gulong probe_id_ = 0;

    void writeMetadata();
};

} // namespace camera_driver
