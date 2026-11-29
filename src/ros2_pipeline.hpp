#pragma once
#include "camera_driver/pipeline/pipeline.hpp"
#include <rclcpp/rclcpp.hpp>

namespace camera_driver {
class RunningROSPipeline {
public:
    RunningROSPipeline(rclcpp::Node::SharedPtr node, const std::string& path);
    ~RunningROSPipeline();
    void stop() {
        pipeline_->stop();
        pipeline_->tick();
    }
    bool tick() { return pipeline_->tick(); }
    bool failed() const { return pipeline_->failed(); }

private:
    std::unique_ptr<Pipeline> pipeline_;
};
} // namespace camera_driver
