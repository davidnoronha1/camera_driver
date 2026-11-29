#include "camera_driver/elements/ros2_source.hpp"
#include "camera_driver/pipeline/pipeline.hpp"
#ifdef CAMERA_DRIVER_WITH_IMAGE_TRANSPORT
#include <image_transport/image_transport.hpp>
#endif
#include <atomic>
#include <cstring>
#include <gst/app/gstappsrc.h>
#include <gst/video/video.h>
#include <limits>
#include <mutex>

namespace camera_driver {
namespace {

GstVideoFormat videoFormat(const std::string& encoding) {
    if (encoding == "rgb8") return GST_VIDEO_FORMAT_RGB;
    if (encoding == "bgr8") return GST_VIDEO_FORMAT_BGR;
    if (encoding == "mono8") return GST_VIDEO_FORMAT_GRAY8;
    if (encoding == "rgba8") return GST_VIDEO_FORMAT_RGBA;
    if (encoding == "bgra8") return GST_VIDEO_FORMAT_BGRA;
    if (encoding == "yuv422_yuy2") return GST_VIDEO_FORMAT_YUY2;
    return GST_VIDEO_FORMAT_UNKNOWN;
}

struct StrideNegotiation {
    std::atomic<unsigned> revision{0};
    std::mutex mutex;
    unsigned cached_revision = 0;
    GstCaps* caps = nullptr;
    bool accepts_meta = false;

    ~StrideNegotiation() { gst_clear_caps(&caps); }
};

std::shared_ptr<StrideNegotiation> watchStrideNegotiation(GstAppSrc* src) {
    auto negotiation = std::make_shared<StrideNegotiation>();
    // Allocation answers are valid until the stream caps or downstream requirements change.
    gst_pad_add_probe(GST_BASE_SRC_PAD(src), GST_PAD_PROBE_TYPE_EVENT_BOTH,
        [](GstPad*, GstPadProbeInfo* info, gpointer data) {
            auto type = GST_EVENT_TYPE(GST_PAD_PROBE_INFO_EVENT(info));
            if (type == GST_EVENT_CAPS || type == GST_EVENT_RECONFIGURE || type == GST_EVENT_STREAM_START) {
                const auto& state = *static_cast<std::shared_ptr<StrideNegotiation>*>(data);
                ++state->revision;
            }
            return GST_PAD_PROBE_OK;
        }, new std::shared_ptr<StrideNegotiation>(negotiation),
        [](gpointer p) { delete static_cast<std::shared_ptr<StrideNegotiation>*>(p); });
    return negotiation;
}

bool acceptsCustomStride(GstAppSrc* src, GstCaps* caps, StrideNegotiation& negotiation) {
    auto* pad = GST_BASE_SRC_PAD(src);
    const auto revision = negotiation.revision.load();
    std::lock_guard lock(negotiation.mutex);
    if (revision == negotiation.cached_revision && negotiation.caps &&
        gst_caps_is_equal(negotiation.caps, caps))
        return negotiation.accepts_meta;

    auto* current = gst_pad_get_current_caps(pad);
    // The first sample negotiates caps. Downstream may still be waiting for
    // that sample during preroll, so query only an established matching stream.
    if (!current) return false;
    const bool negotiated = gst_caps_is_equal(current, caps);
    gst_caps_unref(current);
    if (!negotiated) return false;
    auto* query = gst_query_new_allocation(caps, FALSE);
    guint index;
    bool accepted = gst_pad_peer_query(pad, query) &&
        gst_query_find_allocation_meta(query, GST_VIDEO_META_API_TYPE, &index);
    if (accepted) {
        const GstStructure* requirements = nullptr;
        gst_query_parse_nth_allocation_meta(query, index, &requirements);
        // A ROS message has no provision for extra top/left padding or alignment guarantees.
        accepted = !requirements || gst_structure_n_fields(requirements) == 0;
    }
    gst_query_unref(query);
    if (negotiation.revision.load() != revision) return false;
    gst_caps_replace(&negotiation.caps, caps);
    negotiation.cached_revision = revision;
    negotiation.accepts_meta = accepted;
    return accepted;
}

GstBuffer* imageBuffer(const sensor_msgs::msg::Image::ConstSharedPtr& message,
                       const GstVideoInfo& info, size_t row_bytes, bool custom_stride) {
    const auto& msg = *message;
    if (msg.step == static_cast<size_t>(info.stride[0]) || custom_stride) {
        // appsrc and tee branches may retain storage after the ROS callback returns.
        // Read-only memory forces GStreamer to copy before an in-place pixel edit.
        auto owner = std::make_unique<sensor_msgs::msg::Image::ConstSharedPtr>(message);
        auto* buffer = gst_buffer_new_wrapped_full(GST_MEMORY_FLAG_READONLY,
            const_cast<uint8_t*>(msg.data.data()), msg.data.size(), 0, size_t(msg.step) * msg.height,
            owner.get(), [](gpointer p) { delete static_cast<sensor_msgs::msg::Image::ConstSharedPtr*>(p); });
        if (buffer) {
            auto* memory = gst_buffer_peek_memory(buffer, 0);
            gst_mini_object_set_qdata(GST_MINI_OBJECT(memory), rosImageOwnerKey(), owner.release(), nullptr);
            if (custom_stride) {
                gsize offsets[GST_VIDEO_MAX_PLANES] = {};
                gint strides[GST_VIDEO_MAX_PLANES] = {static_cast<gint>(msg.step)};
                if (!gst_buffer_add_video_meta_full(buffer, GST_VIDEO_FRAME_FLAG_NONE, GST_VIDEO_INFO_FORMAT(&info),
                                                    msg.width, msg.height, 1, offsets, strides)) {
                    gst_buffer_unref(buffer);
                    return nullptr;
                }
            }
        }
        return buffer;
    }

    // An arbitrary downstream element may assume the default stride for these caps.
    auto* buffer = gst_buffer_new_allocate(nullptr, info.size, nullptr);
    if (!buffer) return nullptr;
    GstMapInfo map;
    if (!gst_buffer_map(buffer, &map, GST_MAP_WRITE)) {
        gst_buffer_unref(buffer);
        return nullptr;
    }
    for (size_t y = 0; y < msg.height; ++y) {
        auto* dst = map.data + y * info.stride[0];
        std::memcpy(dst, msg.data.data() + y * msg.step, row_bytes);
        std::memset(dst + row_bytes, 0, info.stride[0] - row_bytes);
    }
    gst_buffer_unmap(buffer, &map);
    return buffer;
}

bool pushImage(GstAppSrc* src, const sensor_msgs::msg::Image::ConstSharedPtr& message,
               StrideNegotiation& negotiation) {
    const auto& msg = *message;
    GstVideoInfo info;
    gst_video_info_init(&info);
    const auto format = videoFormat(msg.encoding);
    if (format == GST_VIDEO_FORMAT_UNKNOWN || !msg.width || !msg.height ||
        (format == GST_VIDEO_FORMAT_YUY2 && msg.width % 2 != 0) ||
        msg.width > std::numeric_limits<int>::max() / 4 ||
        msg.height > std::numeric_limits<int>::max() ||
        !gst_video_info_set_format(&info, format, msg.width, msg.height))
        return false;

    const size_t row_bytes = size_t(msg.width) * GST_VIDEO_INFO_COMP_PSTRIDE(&info, 0);
    if (msg.step < row_bytes || msg.data.size() / msg.step < msg.height)
        return false;

    // A live subscriber can outrun downstream. Drop while appsrc has a frame queued.
    if (gst_app_src_get_current_level_bytes(src) > 0) return true;

    GstCaps* caps = gst_video_info_to_caps(&info);
    const bool custom_stride = msg.step != static_cast<size_t>(info.stride[0]) &&
        msg.step <= G_MAXINT && acceptsCustomStride(src, caps, negotiation);
    auto* buffer = imageBuffer(message, info, row_bytes, custom_stride);
    if (!buffer) {
        gst_caps_unref(caps);
        return false;
    }
    GstSample* sample = gst_sample_new(buffer, caps, nullptr, nullptr);
    auto flow = gst_app_src_push_sample(src, sample);
    gst_sample_unref(sample);
    gst_caps_unref(caps);
    gst_buffer_unref(buffer);
    return flow == GST_FLOW_OK;
}
} // namespace

ROS2Source::ROS2Source(rclcpp::Node::SharedPtr node, std::string topic, std::string transport)
    : node_(std::move(node)), topic_(std::move(topic)), transport_(std::move(transport)) {
    static std::atomic<unsigned> next_id{0};
    name_ = "ros2_src_" + std::to_string(next_id++);
}

std::string ROS2Source::gstString() const {
    return "appsrc is-live=true format=time do-timestamp=true name=" + name_;
}

void ROS2Source::setup(Pipeline* parent) {
    auto* el = parent->getGstElement(name_);
    if (!el) throw std::runtime_error("ROS2Source appsrc missing: " + name_);
    auto src = std::shared_ptr<GstAppSrc>(GST_APP_SRC(el), gst_object_unref);
    auto negotiation = watchStrideNegotiation(src.get());
    auto receive = [src, negotiation, logger = node_->get_logger(), clock = node_->get_clock()]
                   (sensor_msgs::msg::Image::ConstSharedPtr msg) {
        if (!pushImage(src.get(), msg, *negotiation))
            RCLCPP_WARN_THROTTLE(logger, *clock, 5000, "Dropped ROS image (%s, %ux%u, step %u)",
                                 msg->encoding.c_str(), msg->width, msg->height, msg->step);
    };
    auto qos = rclcpp::SensorDataQoS().keep_last(1);
#ifdef CAMERA_DRIVER_WITH_IMAGE_TRANSPORT
    subscription_ = image_transport::create_subscription(
        node_.get(), topic_, receive, transport_, qos.get_rmw_qos_profile());
#else
    if (transport_ != "raw")
        throw std::runtime_error("ROS2Source transport '" + transport_ +
            "' requires image_transport. Choose raw or rebuild with image_transport and its plugin.");
    RCLCPP_WARN(node_->get_logger(), "image_transport unavailable. Subscribing to raw images on %s", topic_.c_str());
    subscription_ = node_->create_subscription<sensor_msgs::msg::Image>(topic_, qos, receive);
#endif
}

void ROS2Source::bringdown(Pipeline*) {
#ifdef CAMERA_DRIVER_WITH_IMAGE_TRANSPORT
    subscription_.shutdown();
#else
    subscription_.reset();
#endif
}
} // namespace camera_driver
