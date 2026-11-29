#include "camera_driver/lflogger.hpp"
#include "ros2_pipeline.hpp"
#include <iostream>

int main(int argc, char** argv) {
    gst_init(&argc, &argv);
    auto args = rclcpp::init_and_remove_ros_arguments(argc, argv);
    if (args.size() != 2) {
        std::cerr << "Usage: camera_driver_ros2_node <pipeline.yaml> [--ros-args ...]\n";
        rclcpp::shutdown();
        return 1;
    }

    auto node = std::make_shared<rclcpp::Node>("camera_driver");
    auto& log = LockFreeLogger::getInstance();
    log.initialize(std::make_unique<ConsoleAndFileLogWriter>(), QueueMode::THREADED);
    int status = 0;
    try {
        camera_driver::RunningROSPipeline pipeline(node, args[1]);
        rclcpp::executors::SingleThreadedExecutor executor;
        executor.add_node(node);
        while (rclcpp::ok() && pipeline.tick())
            executor.spin_once(std::chrono::milliseconds(10));
        pipeline.stop();
        status = pipeline.failed() ? 1 : 0;
    } catch (const std::exception& ex) {
        RCLCPP_ERROR(node->get_logger(), "%s", ex.what());
        status = 1;
    }
    log.shutdown();
    if (rclcpp::ok()) rclcpp::shutdown();
    return status;
}
