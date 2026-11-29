#pragma once

#include "../pipeline/segment.hpp"
#include <string>

namespace camera_driver {

// Restores the recording-wide scratchpad during resolution, before downstream
// filters read it. H.264 uses the preferred available decoder. Raw and other
// supported Matroska video tracks negotiate through decodebin.
class MkvPlaybackElement : public UnresolvedSegment {
public:
    explicit MkvPlaybackElement(std::string location);
    ~MkvPlaybackElement() override = default;

private:
    std::string location_;
};

} // namespace camera_driver
