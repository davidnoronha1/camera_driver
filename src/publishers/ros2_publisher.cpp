#ifdef CAMERA_DRIVER_WITH_ROS2

#include "camera_driver/publishers/ros2_publisher.hpp"
#include "camera_driver/lflogger.hpp"
#include "camera_driver/elements/ros2_source.hpp"
#include "ros_image_pool.hpp"
#include "camera_driver/pipeline/pipeline.hpp"
#include <algorithm>
#include <atomic>
#include <fmt/format.h>
#include <gst/app/gstappsink.h>
#include <gst/video/video.h>
#include <sensor_msgs/msg/image.hpp>

namespace camera_driver {

namespace {
static std::atomic<int> g_ros2_id{0};
using Image = sensor_msgs::msg::Image;

const char* imageEncoding(GstVideoFormat format) {
    switch (format) {
        case GST_VIDEO_FORMAT_RGB: return "rgb8";
        case GST_VIDEO_FORMAT_BGR: return "bgr8";
        case GST_VIDEO_FORMAT_GRAY8: return "mono8";
        case GST_VIDEO_FORMAT_BGRA: return "bgra8";
        case GST_VIDEO_FORMAT_RGBA: return "rgba8";
        case GST_VIDEO_FORMAT_YUY2: return "yuv422_yuy2";
        default: return nullptr;
    }
}

bool matchesPlane(const Image& msg, const GstVideoFrame& frame, uint32_t row_bytes) {
    return msg.width == guint(GST_VIDEO_FRAME_WIDTH(&frame)) &&
           msg.height == guint(GST_VIDEO_FRAME_HEIGHT(&frame)) &&
           msg.step >= row_bytes && size_t(msg.step) * msg.height == msg.data.size() &&
           GST_VIDEO_FRAME_PLANE_STRIDE(&frame, 0) == static_cast<gint64>(msg.step) &&
           msg.data.data() == GST_VIDEO_FRAME_PLANE_DATA(&frame, 0);
}

} // namespace

ROS2Publisher::ROS2Publisher(rclcpp::Node::SharedPtr node,
                             std::string topic,
                             std::string transport,
                             std::string camera_info_url,
                             std::string frame_id)
    : node_(node)
    , topic_(std::move(topic))
    , transport_(std::move(transport))
    , camera_info_url_(std::move(camera_info_url))
    , frame_id_(std::move(frame_id))
{
    name_       = "ros2_pub_" + std::to_string(g_ros2_id++);
    gst_string_ = fmt::format(
        "appsink name={} caps=\"video/x-raw,format=(string){{RGB,BGR,RGBA,BGRA,GRAY8,YUY2}}\" "
        "max-buffers=2 drop=true sync=false emit-signals=false", name_);
}

void ROS2Publisher::setup(Pipeline* parent) {
    GstElement* el = parent->getGstElement(name_);
    if (!el) throw std::runtime_error("ROS2Publisher: appsink '" + name_ + "' not found");
    appsink_ = GST_APP_SINK(el);
#ifdef CAMERA_DRIVER_WITH_IMAGE_TRANSPORT
    image_transport::ImageTransport it(node_);
    image_pub_ = it.advertise(topic_ + "/image", 1);
#else
    RCLCPP_WARN(node_->get_logger(), "image_transport unavailable. Publishing raw images on %s/image", topic_.c_str());
    image_pub_ = node_->create_publisher<sensor_msgs::msg::Image>(topic_ + "/image", 1);
#endif

    auto* pad = gst_element_get_static_pad(el, "sink");
    gst_pad_add_probe(pad, GST_PAD_PROBE_TYPE_QUERY_DOWNSTREAM,
                      ros_image_pool::proposeAllocation, nullptr, nullptr);
    gst_object_unref(pad);

    // Camera info publisher
    info_pub_ = node_->create_publisher<sensor_msgs::msg::CameraInfo>(
        topic_ + "/camera_info",
        rclcpp::SensorDataQoS());

    if (!camera_info_url_.empty()) {
        cim_ = std::make_shared<camera_info_manager::CameraInfoManager>(
            node_.get(), name_, camera_info_url_);
    }

    GstAppSinkCallbacks cbs{};
    cbs.new_sample = onNewSample;
    gst_app_sink_set_callbacks(appsink_, &cbs, this, nullptr);

    LockFreeLogger::getInstance().info("ros2_pub",
        fmt::format("{} publishing to {}/image", name_, topic_));
}

void ROS2Publisher::bringdown(Pipeline* /*parent*/) {
    if (appsink_) { gst_object_unref(appsink_); appsink_ = nullptr; }
}

GstFlowReturn ROS2Publisher::onNewSample(GstAppSink* sink, gpointer data) {
    auto* self = static_cast<ROS2Publisher*>(data);
    GstSample* sample = gst_app_sink_pull_sample(sink);
    if (!sample) return GST_FLOW_ERROR;

    GstBuffer* buf  = gst_sample_get_buffer(sample);
    GstCaps*   caps = gst_sample_get_caps(sample);

    GstVideoInfo vinfo;
    if (!caps || !gst_video_info_from_caps(&vinfo, caps)) {
        gst_sample_unref(sample);
        return GST_FLOW_OK;
    }

    GstVideoFrame frame;
    if (!gst_video_frame_map(&frame, &vinfo, buf, GST_MAP_READ)) {
        gst_sample_unref(sample);
        return GST_FLOW_OK;
    }

    const char* encoding = imageEncoding(GST_VIDEO_INFO_FORMAT(&vinfo));
    if (!encoding) {
        gst_video_frame_unmap(&frame);
        gst_sample_unref(sample);
        return GST_FLOW_NOT_NEGOTIATED;
    }
    const guint step = guint(vinfo.width) * GST_VIDEO_INFO_COMP_PSTRIDE(&vinfo, 0);
    Image::ConstSharedPtr borrowed;
    std::unique_ptr<Image> copied;
    auto fillHeader = [self](Image& msg) {
        msg.header.stamp = self->node_->get_clock()->now();
        msg.header.frame_id = self->frame_id_.empty() ? "camera" : self->frame_id_;
    };
    if (gst_buffer_n_memory(buf) == 1) {
        auto* memory = gst_buffer_peek_memory(buf, 0);
        const auto* source = rosImageOwner(memory);
        if (source && matchesPlane(**source, frame, step) && (*source)->encoding == encoding &&
            (self->frame_id_.empty() || self->frame_id_ == (*source)->header.frame_id)) {
            borrowed = *source;
        } else {
            auto* pixels = static_cast<Image::SharedPtr*>(
                gst_mini_object_get_qdata(GST_MINI_OBJECT(memory), ros_image_pool::imageKey()));
            auto* claimed = static_cast<std::atomic<bool>*>(
                gst_mini_object_get_qdata(GST_MINI_OBJECT(memory), ros_image_pool::claimedKey()));
            if (pixels && claimed && matchesPlane(**pixels, frame, step) && !claimed->exchange(true)) {
                fillHeader(**pixels);
                (*pixels)->encoding = encoding;
                // Keep the memory shared (copy-on-write) if a transport retains the message.
                std::shared_ptr<GstMemory> lease(gst_memory_ref(memory), gst_memory_unref);
                borrowed = Image::ConstSharedPtr(lease, pixels->get());
            }
        }
    }
    if (!borrowed) {
        copied = std::make_unique<Image>();
        fillHeader(*copied);
        copied->encoding = encoding;
        copied->width = vinfo.width;
        copied->height = vinfo.height;
        copied->step = step;
        copied->data.resize(size_t(step) * copied->height);
        const auto* plane = static_cast<const uint8_t*>(GST_VIDEO_FRAME_PLANE_DATA(&frame, 0));
        for (size_t y = 0; y < copied->height; ++y) {
            const auto* row = plane + static_cast<gssize>(y) * GST_VIDEO_FRAME_PLANE_STRIDE(&frame, 0);
            std::copy_n(row, step, copied->data.data() + y * step);
        }
    }
    gst_video_frame_unmap(&frame);
    gst_sample_unref(sample);

    const auto header = borrowed ? borrowed->header : copied->header;
#ifdef CAMERA_DRIVER_WITH_IMAGE_TRANSPORT
    if (borrowed) self->image_pub_.publish(borrowed);
    else self->image_pub_.publish(*copied);
#else
    if (borrowed) self->image_pub_->publish(*borrowed);
    else self->image_pub_->publish(std::move(copied));
#endif
    if (self->cim_ && self->cim_->isCalibrated()) {
        auto info = self->cim_->getCameraInfo();
        info.header = header;
        self->info_pub_->publish(info);
    }

    return GST_FLOW_OK;
}

} // namespace camera_driver

#endif // CAMERA_DRIVER_WITH_ROS2
