#include "camera_driver/element_registry.hpp"
#include <gst/gst.h>

namespace camera_driver {

std::shared_ptr<PipelineElement> ElementRegistry::create(const std::string& type, const YAML::Node& cfg) const {
    auto found = factories_.find(type);
    if (found != factories_.end()) return found->second(cfg, *this);

    // A native plugin exports GStreamer factories; use the same property
    // parsing as an explicit GstElement entry, including in nested branches.
    auto* native = gst_element_factory_find(type.c_str());
    if (native) {
        gst_object_unref(native);
        YAML::Node wrapped = YAML::Clone(cfg);
        wrapped["element"] = type;
        return factories_.at("GstElement")(wrapped, *this);
    }
    std::string known;
    for (const auto& entry : factories_) known += " " + entry.first;
    throw std::runtime_error("Unknown element type '" + type + "'. Known driver types:" + known +
                             ". For a plugin element, check the 'plugins' list.");
}

} // namespace camera_driver
