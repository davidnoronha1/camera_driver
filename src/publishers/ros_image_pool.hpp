// Private allocation support for ROS2Publisher.
#pragma once

#include <gst/video/video.h>
#include <sensor_msgs/msg/image.hpp>
#include <atomic>

namespace camera_driver::ros_image_pool {
using Image = sensor_msgs::msg::Image;

inline GQuark imageKey() {
    static const auto key = g_quark_from_string("camera-driver-ros-output-image-v1");
    return key;
}

inline GQuark claimedKey() {
    static const auto key = g_quark_from_string("camera-driver-ros-output-claimed-v1");
    return key;
}

struct Storage {
    Image::SharedPtr image = std::make_shared<Image>();
    std::atomic<bool> claimed{false};
};

// A published Image can be retained by ROS. Let GStreamer recycle only buffers
// which have never been published, so an old message's pixels stay immutable.
struct CameraDriverRosImagePool {
    GstBufferPool parent;
    GstVideoInfo info;
};
using CameraDriverRosImagePoolClass = GstBufferPoolClass;
G_DEFINE_TYPE(CameraDriverRosImagePool, camera_driver_ros_image_pool, GST_TYPE_BUFFER_POOL)

inline bool rosLayout(GstCaps* caps, GstVideoInfo& info) {
    return caps && gst_caps_is_fixed(caps) &&
        gst_caps_features_contains(gst_caps_get_features(caps, 0), GST_CAPS_FEATURE_MEMORY_SYSTEM_MEMORY) &&
        gst_video_info_from_caps(&info, caps) &&
        GST_VIDEO_INFO_N_PLANES(&info) == 1 && info.offset[0] == 0 && info.stride[0] > 0 &&
        size_t(info.stride[0]) >= size_t(info.width) * GST_VIDEO_INFO_COMP_PSTRIDE(&info, 0) &&
        info.size == size_t(info.stride[0]) * info.height && info.size <= G_MAXUINT;
}

static void camera_driver_ros_image_pool_init(CameraDriverRosImagePool* pool) {
    gst_video_info_init(&pool->info);
}

static void camera_driver_ros_image_pool_class_init(CameraDriverRosImagePoolClass* klass) {
    klass->get_options = [](GstBufferPool*) -> const gchar** {
        static const gchar* options[] = {GST_BUFFER_POOL_OPTION_VIDEO_META, nullptr};
        return options;
    };
    klass->set_config = [](GstBufferPool* pool, GstStructure* config) -> gboolean {
        auto* ros = reinterpret_cast<CameraDriverRosImagePool*>(pool);
        GstCaps* caps = nullptr;
        guint size = 0;
        GstAllocator* allocator = nullptr;
        GstAllocationParams params;
        if (!gst_buffer_pool_config_get_params(config, &caps, &size, nullptr, nullptr) ||
            !rosLayout(caps, ros->info) || size != ros->info.size ||
            !gst_buffer_pool_config_get_allocator(config, &allocator, &params) || allocator ||
            params.prefix || params.padding || params.flags || params.align >= __STDCPP_DEFAULT_NEW_ALIGNMENT__)
            return FALSE;
        for (guint i = 0; i < gst_buffer_pool_config_n_options(config); ++i) {
            if (g_strcmp0(gst_buffer_pool_config_get_option(config, i), GST_BUFFER_POOL_OPTION_VIDEO_META))
                return FALSE;
        }
        return GST_BUFFER_POOL_CLASS(camera_driver_ros_image_pool_parent_class)->set_config(pool, config);
    };
    klass->alloc_buffer = [](GstBufferPool* pool, GstBuffer** buffer, GstBufferPoolAcquireParams*) -> GstFlowReturn {
        const auto& info = reinterpret_cast<CameraDriverRosImagePool*>(pool)->info;
        try {
            auto storage = std::make_unique<Storage>();
            auto& image = *storage->image;
            image.width = info.width;
            image.height = info.height;
            image.step = info.stride[0];
            // Initialize row padding as well as visible pixels before handing it to the producer.
            image.data.resize(info.size);
            *buffer = gst_buffer_new_wrapped_full(static_cast<GstMemoryFlags>(0),
                image.data.data(), image.data.size(), 0, image.data.size(), storage.get(),
                [](gpointer p) { delete static_cast<Storage*>(p); });
            if (!*buffer) return GST_FLOW_ERROR;
            auto* mem = GST_MINI_OBJECT(gst_buffer_peek_memory(*buffer, 0));
            gst_mini_object_set_qdata(mem, imageKey(), &storage->image, nullptr);
            gst_mini_object_set_qdata(mem, claimedKey(), &storage->claimed, nullptr);
            storage.release();
            gst_buffer_add_video_meta(*buffer, GST_VIDEO_FRAME_FLAG_NONE, GST_VIDEO_INFO_FORMAT(&info),
                                      info.width, info.height);
            GST_BUFFER_FLAG_UNSET(*buffer, GST_BUFFER_FLAG_TAG_MEMORY);
            return GST_FLOW_OK;
        } catch (const std::bad_alloc&) {
            return GST_FLOW_ERROR;
        }
    };
    klass->release_buffer = [](GstBufferPool* pool, GstBuffer* buffer) {
        if (gst_buffer_n_memory(buffer) == 1) {
            auto* mem = GST_MINI_OBJECT(gst_buffer_peek_memory(buffer, 0));
            auto* claimed = static_cast<std::atomic<bool>*>(gst_mini_object_get_qdata(mem, claimedKey()));
            if (claimed && claimed->load()) GST_BUFFER_FLAG_SET(buffer, GST_BUFFER_FLAG_TAG_MEMORY);
        }
        GST_BUFFER_POOL_CLASS(camera_driver_ros_image_pool_parent_class)->release_buffer(pool, buffer);
    };
}

inline GstPadProbeReturn proposeAllocation(GstPad*, GstPadProbeInfo* probe, gpointer) {
    auto* query = GST_PAD_PROBE_INFO_QUERY(probe);
    if (GST_QUERY_TYPE(query) != GST_QUERY_ALLOCATION || !gst_query_is_writable(query))
        return GST_PAD_PROBE_OK;
    // gst_video_frame_map at the sink supports explicit plane strides.
    gst_query_add_allocation_meta(query, GST_VIDEO_META_API_TYPE, nullptr);
    GstCaps* caps = nullptr;
    gst_query_parse_allocation(query, &caps, nullptr);
    GstVideoInfo info;
    if (rosLayout(caps, info)) {
        auto* pool = GST_BUFFER_POOL(g_object_new(camera_driver_ros_image_pool_get_type(), nullptr));
        auto* config = gst_buffer_pool_get_config(pool);
        gst_buffer_pool_config_set_params(config, caps, info.size, 0, 0);
        if (gst_buffer_pool_set_config(pool, config))
            gst_query_add_allocation_pool(query, pool, info.size, 0, 0);
        gst_object_unref(pool);
    }
    return GST_PAD_PROBE_HANDLED;
}
} // namespace camera_driver::ros_image_pool
