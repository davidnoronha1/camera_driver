#include "camera_driver/frame_plugin.hpp"

using namespace camera_driver;

namespace {
void prepare(FrameContext& ctx, FramePlan& plan) {
    if (ctx.settings["bypass"].as<bool>(false)) {
        plan.pipeline.clear();
        return;
    }
    if (auto expected = ctx.settings["previous"]) {
        if (ctx.scratchpad->get("prepared") != expected.as<std::string>())
            throw std::runtime_error("Downstream preparation did not see upstream metadata");
    }
    ctx.state = ctx.settings["value"].as<int>();
    ctx.scratchpad->set("prepared", std::to_string(std::any_cast<int>(ctx.state)));
}

void stamp(FrameContext& ctx, OutputFrame frame) {
    auto& byte = frame.planes.front().data[0];
    if (auto expected = ctx.settings["previous"]) {
        if (ctx.scratchpad->get("processed") != expected.as<std::string>() || byte != expected.as<int>())
            throw std::runtime_error("Unexpected pixels or scratchpad value");
    }
    byte = static_cast<uint8_t>(std::any_cast<int>(ctx.state));
    ctx.scratchpad->set("processed", std::to_string(byte));
}
} // namespace

CAMERA_DRIVER_IN_PLACE_FILTER(FramePluginCheck, stamp, FramePluginOptions{
    .description = "Verify frame context across pipeline stages",
    .input_caps = "video/x-raw,format=RGB",
    .preferred_inputs = {PixelFormat::RGB},
    .defaults = YAML::Load("{value: 23}"),
    .prepare = prepare
});
