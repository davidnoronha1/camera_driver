#pragma once

#ifdef CAMERA_DRIVER_WITH_ROS2
#include "../pipeline/pipeline_element.hpp"
#include <gst/gst.h>
#ifdef CAMERA_DRIVER_WITH_IMAGE_TRANSPORT
#include <image_transport/subscriber.hpp>
#endif
#include <rclcpp/rclcpp.hpp>
#include <sensor_msgs/msg/image.hpp>

namespace camera_driver {

inline GQuark rosImageOwnerKey() {
    static const GQuark key = g_quark_from_string("camera-driver-ros-input-image-v1");
    return key;
}

// The returned owner is borrowed for the lifetime of the wrapped memory.
inline const sensor_msgs::msg::Image::ConstSharedPtr* rosImageOwner(GstMemory* memory) {
    return static_cast<const sensor_msgs::msg::Image::ConstSharedPtr*>(
        gst_mini_object_get_qdata(GST_MINI_OBJECT(memory), rosImageOwnerKey()));
}

class ROS2Source : public PipelineElement {
public:
    ROS2Source(rclcpp::Node::SharedPtr node, std::string topic, std::string transport = "raw");
    std::string gstString() const override;
    void setup(Pipeline* parent) override;
    void bringdown(Pipeline*) override;

private:
    rclcpp::Node::SharedPtr node_;
    std::string topic_;
    std::string transport_;
#ifdef CAMERA_DRIVER_WITH_IMAGE_TRANSPORT
    image_transport::Subscriber subscription_;
#else
    rclcpp::Subscription<sensor_msgs::msg::Image>::SharedPtr subscription_;
#endif
};

} // namespace camera_driver
#endif
