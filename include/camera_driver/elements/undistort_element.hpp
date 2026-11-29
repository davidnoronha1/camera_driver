#pragma once

#include "../pipeline/segment.hpp"

namespace YAML { class Node; }

namespace camera_driver {

// C++ entry point for the same scratchpad-configured frame filter used by YAML.
class UndistortElement : public UnresolvedSegment {
public:
    UndistortElement();
    explicit UndistortElement(const YAML::Node& config);
};

} // namespace camera_driver
