#include "ros2_pipeline.hpp"
#include <rclcpp_components/register_node_macro.hpp>

namespace camera_driver {
class PipelineComponent {
public:
    explicit PipelineComponent(const rclcpp::NodeOptions& options)
        : node_(std::make_shared<rclcpp::Node>("camera_driver", options)) {
        if (!node_->has_parameter("pipeline_file"))
            node_->declare_parameter<std::string>("pipeline_file", "");
        const auto path = node_->get_parameter("pipeline_file").as_string();
        if (path.empty())
            throw std::invalid_argument("Set pipeline_file to the pipeline YAML path");

        auto pipeline = std::make_shared<RunningROSPipeline>(node_, path);
        // Holding the pipeline in the callback keeps it alive through an in-flight tick on unload.
        timer_ = node_->create_wall_timer(std::chrono::milliseconds(10),
            [pipeline, logger = node_->get_logger()](rclcpp::TimerBase& timer) {
                if (!pipeline->tick()) {
                    timer.cancel();
                    if (pipeline->failed()) RCLCPP_ERROR(logger, "Pipeline stopped after a streaming error");
                }
            });
    }

    rclcpp::node_interfaces::NodeBaseInterface::SharedPtr get_node_base_interface() {
        return node_->get_node_base_interface();
    }

private:
    rclcpp::Node::SharedPtr node_;
    rclcpp::TimerBase::SharedPtr timer_;
};
} // namespace camera_driver

RCLCPP_COMPONENTS_REGISTER_NODE(camera_driver::PipelineComponent)
