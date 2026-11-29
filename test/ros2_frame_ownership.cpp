#include "camera_driver/elements/gst_element.hpp"
#include "camera_driver/elements/ros2_source.hpp"
#include "camera_driver/pipeline/pipeline.hpp"
#include "camera_driver/publishers/ros2_publisher.hpp"
#include <algorithm>
#include <chrono>
#include <future>
#include <gst/video/video.h>
#include <iostream>
#include <thread>
#include <unistd.h>

namespace {
using Image = sensor_msgs::msg::Image;
using Buffer = std::shared_ptr<GstBuffer>;
using namespace std::chrono_literals;

void require(bool condition, const char* message) {
    if (!condition) throw std::runtime_error(message);
}

// Retain exactly one buffer so the test can inspect its mapping after the
// streaming thread and ROS callbacks have returned.
std::future<Buffer> captureBuffer(camera_driver::Pipeline& pipeline,
                                  const std::string& element_name, const char* pad_name) {
    auto* element = pipeline.getGstElement(element_name);
    auto* pad = gst_element_get_static_pad(element, pad_name);
    auto* capture = new std::promise<Buffer>;
    auto result = capture->get_future();
    gst_pad_add_probe(pad, GST_PAD_PROBE_TYPE_BUFFER,
        [](GstPad*, GstPadProbeInfo* info, gpointer data) {
            auto* promise = static_cast<std::promise<Buffer>*>(data);
            promise->set_value(Buffer(gst_buffer_ref(GST_PAD_PROBE_INFO_BUFFER(info)), gst_buffer_unref));
            return GST_PAD_PROBE_REMOVE;
        }, capture, [](gpointer data) { delete static_cast<std::promise<Buffer>*>(data); });
    gst_object_unref(pad);
    gst_object_unref(element);
    return result;
}

template<typename Predicate>
void spinUntil(rclcpp::Executor& executor, Predicate ready) {
    auto deadline = std::chrono::steady_clock::now() + 5s;
    while (!ready()) {
        require(std::chrono::steady_clock::now() < deadline, "Timed out waiting for a frame");
        executor.spin_some();
        std::this_thread::sleep_for(1ms);
    }
}

void checkInput(rclcpp::Node::SharedPtr node, rclcpp::Executor& executor) {
    auto submit = node->create_publisher<Image>("input", rclcpp::SensorDataQoS());
    Image::ConstSharedPtr received;
    auto sub = node->create_subscription<Image>("relay/image", rclcpp::SensorDataQoS(),
        [&](Image::ConstSharedPtr message) { received = std::move(message); });

    camera_driver::Pipeline pipeline;
    auto source = std::make_shared<camera_driver::ROS2Source>(node, "input");
    pipeline.add(source);
    pipeline.add(std::make_shared<camera_driver::ROS2Publisher>(node, "relay", "raw", "", "camera"));
    pipeline.build();
    pipeline.start();
    spinUntil(executor, [&] { return submit->get_intra_process_subscription_count() > 0; });

    // The first padded image arrives before caps negotiation. The same padded
    // layout can be wrapped once the publisher advertises video-meta support.
    struct Layout { unsigned step; bool expect_shared; bool override_header; };
    for (const auto [step, expect_shared, override_header] : {
        Layout{14, false, false}, Layout{12, true, false},
        Layout{14, true, false}, Layout{14, true, true},
    }) {
        received.reset();
        auto capture = captureBuffer(pipeline, source->name(), "src");
        auto message = std::make_unique<Image>();
        message->header.stamp.sec = 1234;
        message->header.frame_id = override_header ? "other" : "camera";
        message->width = 4;
        message->height = 3;
        message->step = step;
        message->encoding = "rgb8";
        message->data.resize(step * 3, 0xff);
        std::vector<uint8_t> expected;
        for (unsigned row = 0; row < 3; ++row) {
            for (unsigned x = 0; x < 12; ++x) {
                auto pixel = static_cast<uint8_t>(row * 12 + x);
                message->data[row * step + x] = pixel;
                expected.push_back(pixel);
            }
        }
        const auto address = reinterpret_cast<uintptr_t>(message->data.data());
        submit->publish(std::move(message));
        spinUntil(executor, [&] { return received && capture.wait_for(0s) == std::future_status::ready; });

        auto buffer = capture.get();
        GstMapInfo map{};
        require(gst_buffer_map(buffer.get(), &map, GST_MAP_READ), "Could not map input frame");
        bool reused_input = reinterpret_cast<uintptr_t>(map.data) == address;
        gst_buffer_unmap(buffer.get(), &map);
        if (expect_shared) {
            require(reused_input, "ROS2Source copied a compatible RGB frame");
            if (step != 12) {
                auto* meta = gst_buffer_get_video_meta(buffer.get());
                require(meta && meta->stride[0] == static_cast<gint>(step), "Missing negotiated row stride");
            }
            auto* memory = gst_buffer_peek_memory(buffer.get(), 0);
            require(GST_MEMORY_IS_READONLY(memory), "Input message bytes must stay immutable");
        } else {
            require(!reused_input, "Padded message was wrapped with the wrong GStreamer stride");
        }
        const bool expect_passthrough = expect_shared && !override_header;
        require(received->header.frame_id == "camera", "Publisher ignored frame_id");
        require((received->header.stamp.sec == 1234) == expect_passthrough,
                "Incorrect header after passthrough or repacking");
        require(received->encoding == "rgb8" && received->step == (expect_passthrough ? step : 12) &&
                received->data.size() == 3 * received->step, "Unexpected published frame layout");
        for (unsigned row = 0; row < 3; ++row) {
            require(std::equal(expected.begin() + row * 12, expected.begin() + (row + 1) * 12,
                               received->data.begin() + row * received->step), "Incorrect published row");
        }
    }
    pipeline.stop();
    pipeline.tick();
}

void checkOutput(rclcpp::Node::SharedPtr node, rclcpp::Executor& executor) {
    camera_driver::Pipeline pipeline;
    auto publisher = std::make_shared<camera_driver::ROS2Publisher>(node, "capture");
    pipeline.add(std::make_shared<camera_driver::GstElement>("videotestsrc", "is-live=true pattern=snow"));
    pipeline.add(std::make_shared<camera_driver::GstElement>("capsfilter",
        "caps=video/x-raw,format=RGB,width=15,height=8,framerate=30/1"));
    pipeline.add(publisher);
    pipeline.build();
    std::vector<Image::ConstSharedPtr> messages;
    auto sub = node->create_subscription<Image>("capture/image", rclcpp::SensorDataQoS(),
        [&](Image::ConstSharedPtr message) { messages.push_back(std::move(message)); });
    auto capture = captureBuffer(pipeline, publisher->name(), "sink");
    pipeline.start();
    spinUntil(executor, [&] { return !messages.empty() && capture.wait_for(0s) == std::future_status::ready; });

    auto buffer = capture.get();
    auto* memory = gst_buffer_peek_memory(buffer.get(), 0);
    auto* owner = static_cast<Image::SharedPtr*>(gst_mini_object_get_qdata(GST_MINI_OBJECT(memory),
        g_quark_from_static_string("camera-driver-ros-output-image-v1")));
    require(owner && *owner, "videotestsrc did not write into ROS-owned memory");
    GstMapInfo map{};
    require(gst_buffer_map(buffer.get(), &map, GST_MAP_READ), "Could not map output frame");
    bool shared_pixels = map.data == (*owner)->data.data();
    gst_buffer_unmap(buffer.get(), &map);
    require(shared_pixels, "Publisher buffer does not contain its ROS image's pixels");
    require((*owner)->width == 15 && (*owner)->step == 48 && (*owner)->data.size() == 48 * 8,
            "Pool-backed message discarded the negotiated row padding");

    // Mimic a transport retaining the pool-owned message after GStreamer
    // releases its buffer, even on versions that copy at ROS publication.
    auto retained = *owner;
    auto original = retained->data;
    buffer.reset();
    spinUntil(executor, [&] { return messages.size() >= 5; });
    require(retained->data == original, "Publisher reused storage still held by a ROS message");
    pipeline.stop();
    pipeline.tick();
}
} // namespace

int main(int argc, char** argv) {
    gst_init(&argc, &argv);
    rclcpp::init(argc, argv);
    try {
        auto node = std::make_shared<rclcpp::Node>("frame_ownership", "/frame_test_" + std::to_string(getpid()),
            rclcpp::NodeOptions().use_intra_process_comms(true));
        rclcpp::executors::SingleThreadedExecutor executor;
        executor.add_node(node);
        checkInput(node, executor);
        checkOutput(node, executor);
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        rclcpp::shutdown();
        return 1;
    }
    rclcpp::shutdown();
}
