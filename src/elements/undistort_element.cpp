#include "camera_driver/elements/undistort_element.hpp"
#include "camera_driver/element_registry.hpp"
#include "camera_driver/gst/undistort_filter.hpp"

namespace camera_driver {

namespace {
UnresolvedSegment makeFrameSegment(const YAML::Node& config) {
    // The frame factory supplies the same resolver for C++ and YAML pipelines.
    registerUndistortFilter();
    auto frame = std::static_pointer_cast<UnresolvedSegment>(
        ElementRegistry::instance().create(kUndistortFilterElementName, config));
    return UnresolvedSegment(frame->name(), [frame](const PipelineContext& ctx) {
        if (!ctx.pipeline) return ResolvedSegment{"", ctx.upstream_caps, ctx.upstream_caps, frame->name()};
        return frame->resolve(ctx);
    }, frame->preferredInputFormats());
}
} // namespace

UndistortElement::UndistortElement() : UndistortElement(YAML::Node(YAML::NodeType::Map)) {}

UndistortElement::UndistortElement(const YAML::Node& config)
    : UnresolvedSegment(makeFrameSegment(config)) {}

} // namespace camera_driver

REGISTER_PIPELINE_ELEMENT(UndistortElement, [](const YAML::Node& config) {
    return std::make_shared<camera_driver::UndistortElement>(config);
});
