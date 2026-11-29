#pragma once

#include <gst/base/gstbasesink.h>
#include <gst/video/gstvideofilter.h>
#include <exception>
#include <type_traits>

namespace camera_driver::detail {

enum class FrameOperation { Filter, InPlace, Sink };

// The pad templates below advertise 8-bit layouts whose plane i has the
// geometry of component i. For NV12 the second plane contains UV pairs.
template<class Byte>
auto view(GstVideoFrame* frame, std::array<FramePlane<Byte>, GST_VIDEO_MAX_PLANES>& storage) {
    auto count = GST_VIDEO_FRAME_N_PLANES(frame);
    for (guint i = 0; i < count; ++i) {
        storage[i] = {static_cast<Byte*>(GST_VIDEO_FRAME_PLANE_DATA(frame, i)),
                      GST_VIDEO_FRAME_COMP_WIDTH(frame, i), GST_VIDEO_FRAME_COMP_HEIGHT(frame, i),
                      GST_VIDEO_FRAME_COMP_PSTRIDE(frame, i), GST_VIDEO_FRAME_PLANE_STRIDE(frame, i)};
    }
    return FrameView<Byte>{GST_VIDEO_FRAME_WIDTH(frame), GST_VIDEO_FRAME_HEIGHT(frame),
                           GST_VIDEO_INFO_NAME(&frame->info), {storage.data(), count}};
}

template<class Action>
GstFlowReturn invoke(GstElement* element, Action action) noexcept {
    try {
        action();
        return GST_FLOW_OK;
    } catch (const std::exception& e) {
        GST_ELEMENT_ERROR(element, STREAM, FAILED, ("Frame callback failed: %s", e.what()), (nullptr));
    } catch (...) {
        GST_ELEMENT_ERROR(element, STREAM, FAILED, ("Frame callback threw an unknown exception"), (nullptr));
    }
    return GST_FLOW_ERROR;
}

template<FrameOperation Kind, auto Callback, class Tag>
struct Adapter {
    static constexpr bool sink = Kind == FrameOperation::Sink;
    struct SinkInstance { GstBaseSink parent; GstVideoInfo info; };

    static inline const FramePluginOptions* options;

    template<class... Frames>
    static void dispatch(GstElement* element, Frames... frames) {
        if constexpr (std::is_invocable_v<decltype(Callback), FrameContext&, Frames...>) {
            auto* ctx = static_cast<std::shared_ptr<FrameContext>*>(g_object_get_data(G_OBJECT(element), frame_context_key));
            if (!ctx) throw std::runtime_error("Contextual frame callback requires a camera_driver pipeline");
            Callback(**ctx, frames...);
        } else {
            Callback(frames...);
        }
    }

    // Different raw formats can negotiate across an out-of-place callback.
    // Retain geometry and timing, and negotiate color information on each side.
    static GstCaps* transformCaps(GstBaseTransform* transform, GstPadDirection direction,
                                  GstCaps* caps, GstCaps* filter) {
        auto* opposite = direction == GST_PAD_SINK ? transform->srcpad : transform->sinkpad;
        GstCaps* allowed = gst_pad_get_pad_template_caps(opposite);
        GstCaps* geometry = gst_caps_copy(caps);
        for (guint i = 0; i < gst_caps_get_size(geometry); ++i)
            gst_structure_remove_fields(gst_caps_get_structure(geometry, i),
                                        "format", "colorimetry", "chroma-site", nullptr);
        GstCaps* result = gst_caps_intersect(geometry, allowed);
        gst_caps_unref(geometry);
        gst_caps_unref(allowed);
        if (filter) {
            GstCaps* intersection = gst_caps_intersect_full(filter, result, GST_CAPS_INTERSECT_FIRST);
            gst_caps_unref(result);
            result = intersection;
        }
        return result;
    }

    static void initClass(gpointer klass, gpointer) {
        auto* element = GST_ELEMENT_CLASS(klass);
        gst_element_class_set_metadata(element, G_OBJECT_CLASS_NAME(klass),
            sink ? "Sink/Video" : "Filter/Effect/Video", options->description, "camera_driver");
        auto* object = G_OBJECT_CLASS(klass);
        object->set_property = [](GObject* instance, guint, const GValue* value, GParamSpec*) {
            g_object_set_data(instance, frame_instance_key, GUINT_TO_POINTER(g_value_get_uint(value)));
        };
        g_object_class_install_property(object, 1, g_param_spec_uint("driver-instance", "Driver instance",
            "Pipeline-local frame context index", 0, G_MAXUINT, 0, G_PARAM_WRITABLE));

        auto addPad = [element](const char* name, GstPadDirection direction, const char* text) {
            GstCaps* caps = gst_caps_from_string(text);
            gst_element_class_add_pad_template(element, gst_pad_template_new(name, direction, GST_PAD_ALWAYS, caps));
            gst_caps_unref(caps);
        };
        addPad("sink", GST_PAD_SINK, options->input_caps);
        if constexpr (!sink)
            addPad("src", GST_PAD_SRC, options->output_caps ? options->output_caps : options->input_caps);

        if constexpr (Kind == FrameOperation::Filter) {
            if (options->output_caps) GST_BASE_TRANSFORM_CLASS(klass)->transform_caps = transformCaps;
            GST_VIDEO_FILTER_CLASS(klass)->transform_frame = [](GstVideoFilter* filter, GstVideoFrame* in, GstVideoFrame* out) {
                std::array<FramePlane<const uint8_t>, GST_VIDEO_MAX_PLANES> inputs;
                std::array<FramePlane<uint8_t>, GST_VIDEO_MAX_PLANES> outputs;
                return invoke(GST_ELEMENT(filter), [&] { dispatch(GST_ELEMENT(filter), view(in, inputs), view(out, outputs)); });
            };
        } else if constexpr (Kind == FrameOperation::InPlace) {
            GST_VIDEO_FILTER_CLASS(klass)->transform_frame_ip = [](GstVideoFilter* filter, GstVideoFrame* frame) {
                std::array<FramePlane<uint8_t>, GST_VIDEO_MAX_PLANES> planes;
                return invoke(GST_ELEMENT(filter), [&] { dispatch(GST_ELEMENT(filter), view(frame, planes)); });
            };
        } else {
            GST_BASE_SINK_CLASS(klass)->set_caps = [](GstBaseSink* base, GstCaps* caps) {
                return gst_video_info_from_caps(&reinterpret_cast<SinkInstance*>(base)->info, caps);
            };
            GST_BASE_SINK_CLASS(klass)->render = [](GstBaseSink* base, GstBuffer* buffer) {
                GstVideoFrame frame;
                if (!gst_video_frame_map(&frame, &reinterpret_cast<SinkInstance*>(base)->info, buffer, GST_MAP_READ)) {
                    GST_ELEMENT_ERROR(base, RESOURCE, READ, ("Could not map input frame"), (nullptr));
                    return GST_FLOW_ERROR;
                }
                std::array<FramePlane<const uint8_t>, GST_VIDEO_MAX_PLANES> planes;
                auto flow = invoke(GST_ELEMENT(base), [&] { dispatch(GST_ELEMENT(base), view(&frame, planes)); });
                gst_video_frame_unmap(&frame);
                return flow;
            };
        }
    }

    static gboolean registerElement(GstPlugin* plugin, const char* name, const char* type_name,
                                    const FramePluginOptions& descriptor) {
        options = &descriptor;
        GstCaps* supported = gst_caps_from_string(frame_formats);
        auto valid = [supported](const char* text) {
            GstCaps* caps = text ? gst_caps_from_string(text) : nullptr;
            bool ok = caps && !gst_caps_is_empty(caps) && gst_caps_is_subset(caps, supported);
            if (caps) gst_caps_unref(caps);
            return ok;
        };
        bool ok = valid(options->input_caps) && (!options->output_caps ||
                  (Kind == FrameOperation::Filter && valid(options->output_caps)));
        gst_caps_unref(supported);
        if (!ok) {
            g_warning("Invalid CPU frame caps for %s (separate output caps require an out-of-place filter)", name);
            return FALSE;
        }
        static const GType type = g_type_register_static_simple(
            sink ? GST_TYPE_BASE_SINK : GST_TYPE_VIDEO_FILTER, type_name,
            sink ? sizeof(GstBaseSinkClass) : sizeof(GstVideoFilterClass), initClass,
            sink ? sizeof(SinkInstance) : sizeof(GstVideoFilter), nullptr, GTypeFlags(0));
        g_type_set_qdata(type, g_quark_from_static_string(frame_descriptor_key), const_cast<FramePluginOptions*>(options));
        return gst_element_register(plugin, name, GST_RANK_NONE, type);
    }
};
} // namespace camera_driver::detail

#define CAMERA_DRIVER_REGISTER_FRAME(Name, Function, Kind, ...) \
    struct Name##_FrameTag; \
    static gboolean register_##Name(GstPlugin* plugin) { \
        static const ::camera_driver::FramePluginOptions descriptor{__VA_ARGS__}; \
        return ::camera_driver::detail::Adapter<::camera_driver::detail::FrameOperation::Kind, Function, Name##_FrameTag> \
            ::registerElement(plugin, #Name, "CameraDriver" #Name, descriptor); \
    }

#ifdef CAMERA_DRIVER_EMBED_FRAME_PLUGIN
#include "../element_registry.hpp"
#include "../elements/gst_element.hpp"
#define CAMERA_DRIVER_FRAME_MODULE(Name, Function, Kind, ...) \
    CAMERA_DRIVER_REGISTER_FRAME(Name, Function, Kind __VA_OPT__(,) __VA_ARGS__) \
    static void ensure_##Name() { \
        static const bool registered = register_##Name(nullptr); \
        if (!registered) throw std::runtime_error("Failed to register " #Name); \
    } \
    REGISTER_PIPELINE_ELEMENT(Name, [](const YAML::Node& cfg) { \
        ensure_##Name(); \
        YAML::Node wrapped = YAML::Clone(cfg); wrapped["element"] = #Name; \
        return ::camera_driver::ElementRegistry::instance().create("GstElement", wrapped); \
    })
#else
#define CAMERA_DRIVER_FRAME_MODULE(Name, Function, Kind, ...) \
    CAMERA_DRIVER_REGISTER_FRAME(Name, Function, Kind __VA_OPT__(,) __VA_ARGS__) \
    GST_PLUGIN_DEFINE(GST_VERSION_MAJOR, GST_VERSION_MINOR, Name, #Name, register_##Name, \
                      "1.0", GST_LICENSE_UNKNOWN, "camera_driver", "camera_driver")
#endif
