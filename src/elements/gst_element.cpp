#include "camera_driver/elements/gst_element.hpp"
#include "camera_driver/element_registry.hpp"
#include "camera_driver/lflogger.hpp"
#include "camera_driver/frame_plugin_options.hpp"
#include "camera_driver/pipeline/pipeline.hpp"
#include <fmt/format.h>
#include <gst/gst.h>
#include <atomic>
#include <unordered_set>

namespace camera_driver {

GstElement::GstElement(std::string element_name, std::string properties)
    : element_name_(std::move(element_name))
    , properties_(std::move(properties))
{
    name_ = element_name_;
    inferred_output_.is_any = true;
}

void GstElement::setup(Pipeline* /*parent*/) {
    // Probe pad templates to infer supported formats
    GstElementFactory* factory = gst_element_factory_find(element_name_.c_str());
    if (!factory) {
        LockFreeLogger::getInstance().warn("gst_element",
            fmt::format("Element '{}' not found in registry", element_name_));
        return;
    }

    const GList* templates = gst_element_factory_get_static_pad_templates(factory);
    for (const GList* t = templates; t; t = t->next) {
        auto* tmpl = static_cast<GstStaticPadTemplate*>(t->data);
        if (tmpl->direction == GST_PAD_SINK) {
            // Parse sink caps to infer preferred inputs
            GstCaps* caps = gst_static_caps_get(&tmpl->static_caps);
            if (caps) {
                for (guint i = 0; i < gst_caps_get_size(caps); ++i) {
                    GstStructure* s = gst_caps_get_structure(caps, i);
                    const gchar* name = gst_structure_get_name(s);
                    if (g_str_equal(name, "video/x-raw")) {
                        const gchar* fmt = gst_structure_get_string(s, "format");
                        if (fmt) {
                            if (g_str_equal(fmt, "YUY2") || g_str_equal(fmt, "YUYV"))
                                inferred_inputs_.push_back(PixelFormat::YUYV);
                            else if (g_str_equal(fmt, "NV12"))
                                inferred_inputs_.push_back(PixelFormat::NV12);
                            else if (g_str_equal(fmt, "I420"))
                                inferred_inputs_.push_back(PixelFormat::I420);
                            else if (g_str_equal(fmt, "RGB"))
                                inferred_inputs_.push_back(PixelFormat::RGB);
                            else if (g_str_equal(fmt, "BGR"))
                                inferred_inputs_.push_back(PixelFormat::BGR);
                        }
                    } else if (g_str_equal(name, "image/jpeg")) {
                        inferred_inputs_.push_back(PixelFormat::MJPEG);
                    } else if (g_str_equal(name, "video/x-h264")) {
                        inferred_inputs_.push_back(PixelFormat::H264);
                    }
                }
                gst_caps_unref(caps);
            }
        }
    }
    gst_object_unref(factory);
}

std::vector<PixelFormat> GstElement::preferredInputFormats() const {
    return inferred_inputs_;
}

Caps GstElement::outputCapsFor(PixelFormat /*input*/) const {
    return inferred_output_; // any — GStreamer negotiates
}

std::string GstElement::gstString() const {
    if (properties_.empty()) return element_name_;
    return element_name_ + " " + properties_;
}

} // namespace camera_driver

namespace {
std::string launchProperties(const std::string& element, const YAML::Node& properties) {
    if (!properties.IsDefined()) return {};
    if (properties.IsScalar()) return properties.Scalar();
    if (!properties.IsMap())
        throw std::invalid_argument("GstElement properties must be a mapping or a launch string");

    using Factory = std::unique_ptr<GstElementFactory, decltype(&gst_object_unref)>;
    Factory factory(gst_element_factory_find(element.c_str()), gst_object_unref);
    Factory loaded(factory ? GST_ELEMENT_FACTORY(gst_plugin_feature_load(GST_PLUGIN_FEATURE(factory.get()))) : nullptr,
                   gst_object_unref);
    if (!loaded) throw std::invalid_argument("Unavailable GStreamer element: " + element);
    std::unique_ptr<GObjectClass, decltype(&g_type_class_unref)> klass(
        G_OBJECT_CLASS(g_type_class_ref(gst_element_factory_get_element_type(loaded.get()))), g_type_class_unref);

    std::unordered_set<std::string> names;
    std::string result;
    for (const auto& entry : properties) {
        if (!entry.first.IsScalar() || !g_param_spec_is_valid_name(entry.first.Scalar().c_str()))
            throw std::invalid_argument("GstElement property keys must be valid GObject property names");
        const auto& key = entry.first.Scalar();
        if (!names.insert(key).second)
            throw std::invalid_argument("Duplicate GstElement property: " + key);
        if (!entry.second.IsScalar())
            throw std::invalid_argument("GstElement property '" + key + "' needs a scalar value");
        if (key.find('\0') != std::string::npos || entry.second.Scalar().find('\0') != std::string::npos)
            throw std::invalid_argument("GstElement properties cannot contain NUL bytes");

        auto* spec = g_object_class_find_property(klass.get(), key.c_str());
        if (!spec || !(spec->flags & G_PARAM_WRITABLE))
            throw std::invalid_argument(element + " has no writable property '" + key + "'");

        // The launch parser removes one quoting layer before GStreamer deserializes
        // the typed value. String properties need both layers (e.g. the literal "NULL").
        std::string value = entry.second.Scalar();
        if (G_PARAM_SPEC_VALUE_TYPE(spec) == G_TYPE_STRING) {
            GValue string_value = G_VALUE_INIT;
            g_value_init(&string_value, G_TYPE_STRING);
            g_value_set_static_string(&string_value, value.c_str());
            gchar* serialized = gst_value_serialize(&string_value);
            g_value_unset(&string_value);
            value = serialized;
            g_free(serialized);
        }
        if (!result.empty()) result += ' ';
        result += key + "=\"";
        for (char ch : value) {
            if (ch == '"' || ch == '\\') result += '\\';
            result += ch;
        }
        result += '"';
    }
    return result;
}
} // namespace

REGISTER_PIPELINE_ELEMENT(GstElement, [](const YAML::Node& cfg) -> std::shared_ptr<camera_driver::PipelineElement> {
    using namespace camera_driver;
    auto element = cfg["element"].as<std::string>();
    auto native = std::make_shared<camera_driver::GstElement>(element, launchProperties(element, cfg["properties"]));
    auto* factory = gst_element_factory_find(element.c_str());
    auto* feature = factory ? gst_plugin_feature_load(GST_PLUGIN_FEATURE(factory)) : nullptr;
    if (factory) gst_object_unref(factory);
    auto* options = feature ? static_cast<const FramePluginOptions*>(g_type_get_qdata(
        gst_element_factory_get_element_type(GST_ELEMENT_FACTORY(feature)),
        g_quark_from_static_string(detail::frame_descriptor_key))) : nullptr;
    if (feature) gst_object_unref(feature);
    auto settings = cfg["settings"];
    if (!options) {
        if (settings) throw std::invalid_argument(element + " does not declare frame plugin settings");
        return native;
    }
    if ((settings && !settings.IsMap()) || (!options->defaults.IsNull() && !options->defaults.IsMap()))
        throw std::invalid_argument(element + ": frame settings and defaults must be YAML mappings");

    static std::atomic<unsigned long> next_instance{0};
    auto instance_name = element + "_" + std::to_string(next_instance++);
    auto resolve = [native, options, settings, instance_name](const PipelineContext& build) {
        auto context = std::make_shared<FrameContext>();
        context->settings = options->defaults.IsMap() ? YAML::Clone(options->defaults) : YAML::Node(YAML::NodeType::Map);
        if (settings) {
            for (const auto& entry : settings)
                context->settings[entry.first.as<std::string>()] = YAML::Clone(entry.second);
        }
        context->scratchpad = build.pipeline->scratchpad();
        auto id = build.pipeline->addFrameContext(context);
        FramePlan plan{instance_name, build.hw, build.upstream_caps, build.downstream_prefs,
                       native->gstString() + " driver-instance=" + std::to_string(id), build.upstream_caps};
        if (options->output_caps || options->input_caps != std::string_view(frame_formats)) {
            auto* caps = gst_caps_from_string(options->output_caps ? options->output_caps : options->input_caps);
            const char* format = gst_structure_get_string(gst_caps_get_structure(caps, 0), "format");
            if (format || options->output_caps) {
                plan.output_caps.format = format ? pixelFormatFromString(format) : PixelFormat::Unknown;
                plan.output_caps.is_any = plan.output_caps.format == PixelFormat::Unknown;
                plan.output_caps.is_nvmm = false;
            }
            gst_caps_unref(caps);
        }
        if (options->prepare) {
            try {
                options->prepare(*context, plan);
            } catch (const std::exception& e) {
                throw std::runtime_error(native->name() + ": preparation failed: " + e.what());
            }
        }
        return ResolvedSegment{plan.pipeline, build.upstream_caps,
                               plan.pipeline.empty() ? build.upstream_caps : plan.output_caps, instance_name};
    };
    return std::make_shared<UnresolvedSegment>(instance_name, resolve, options->preferred_inputs);
});
