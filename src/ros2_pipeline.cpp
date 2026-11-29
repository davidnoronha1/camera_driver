#include "ros2_pipeline.hpp"
#include "camera_driver/elements/ros2_source.hpp"
#include "camera_driver/publishers/ros2_publisher.hpp"
#include "camera_driver/pipelines/yaml_pipeline.hpp"

namespace camera_driver {
RunningROSPipeline::RunningROSPipeline(rclcpp::Node::SharedPtr node, const std::string& path) {
    gst_init(nullptr, nullptr);
    auto registry = ElementRegistry::instance();
    registry.registerElement("ROS2Source", [node](const YAML::Node& cfg) {
        return std::make_shared<ROS2Source>(
            node, cfg["topic"].as<std::string>(), cfg["transport"].as<std::string>("raw"));
    });
    registry.registerElement("ROS2Publisher", [node](const YAML::Node& cfg) {
        return std::make_shared<ROS2Publisher>(
            node, cfg["topic"].as<std::string>(), "raw",
            cfg["camera_info_url"].as<std::string>(""), cfg["frame_id"].as<std::string>(""));
    });

    pipeline_ = YAMLPipeline::fromFile(path, registry);
    pipeline_->build();
    pipeline_->start();
}

RunningROSPipeline::~RunningROSPipeline() {
    stop();
}
} // namespace camera_driver
