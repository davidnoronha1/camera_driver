#include <camera_driver/frame_plugin.h>
#include <camera_driver/frame_plugin.hpp>

using namespace camera_driver;

struct CameraFrameContext { FrameContext& impl; };
struct CameraFramePlan { FramePlan& impl; };

char* camera_frame_settings(const CameraFrameContext* ctx, const char* key) {
    const auto& settings = ctx->impl.settings;
    auto node = key && settings.IsMap() ? settings[key] : settings;
    if ((key && !settings.IsMap()) || !node.IsDefined()) return nullptr;
    return g_strdup(YAML::Dump(node).c_str());
}

GBytes* camera_frame_scratch_get(const CameraFrameContext* ctx, const char* key) {
    auto value = ctx->impl.scratchpad->get(key);
    return value ? g_bytes_new(value->data(), value->size()) : nullptr;
}

void camera_frame_scratch_set(CameraFrameContext* ctx, const char* key, GBytes* value) {
    gsize size;
    auto* bytes = static_cast<const char*>(g_bytes_get_data(value, &size));
    ctx->impl.scratchpad->set(key, std::string(bytes ? bytes : "", size));
}

void camera_frame_scratch_erase(CameraFrameContext* ctx, const char* key) {
    ctx->impl.scratchpad->erase(key);
}

void* camera_frame_state(const CameraFrameContext* ctx) {
    auto* state = std::any_cast<std::shared_ptr<void>>(&ctx->impl.state);
    return state ? state->get() : nullptr;
}

void camera_frame_set_state(CameraFrameContext* ctx, void* state, GDestroyNotify destroy) {
    ctx->impl.state = std::shared_ptr<void>(state, [destroy](void* p) { if (destroy && p) destroy(p); });
}

const char* camera_frame_instance_name(const CameraFramePlan* plan) {
    return plan->impl.instance_name.c_str();
}

char* camera_frame_upstream_caps(const CameraFramePlan* plan) {
    return g_strdup(plan->impl.upstream.toGstCapsString().c_str());
}

void camera_frame_set_pipeline(CameraFramePlan* plan, const char* pipeline) {
    plan->impl.pipeline = pipeline;
}

gboolean camera_frame_set_output_format(CameraFramePlan* plan, const char* format) {
    auto pixel = pixelFormatFromString(format);
    if (pixel == PixelFormat::Unknown) return FALSE;
    plan->impl.output_caps.format = pixel;
    plan->impl.output_caps.is_any = false;
    plan->impl.output_caps.is_nvmm = pixel == PixelFormat::NV12_NVMM || pixel == PixelFormat::H264_NVMM;
    return TRUE;
}

namespace {
// Each module registers one descriptor. Pixel storage stays mapped by GStreamer.
const CameraFramePlugin* descriptor;

template<class CFrame, class Byte>
CFrame frameView(FrameView<Byte> src) {
    CFrame frame{src.format.data(), src.width, src.height, static_cast<guint>(src.planes.size()), {}};
    for (size_t i = 0; i < src.planes.size(); ++i) {
        const auto& p = src.planes[i];
        frame.planes[i] = {p.data, p.width, p.height, p.bytes_per_pixel, p.stride};
    }
    return frame;
}

void check(const char* error) {
    if (error) throw std::runtime_error(error);
}

void prepare(FrameContext& context, FramePlan& plan) {
    CameraFrameContext ctx{context};
    CameraFramePlan planning{plan};
    check(descriptor->prepare(&ctx, &planning));
}

void filter(FrameContext& context, InputFrame input, OutputFrame output) {
    CameraFrameContext ctx{context};
    auto in = frameView<CameraInputFrame>(input);
    auto out = frameView<CameraOutputFrame>(output);
    check(descriptor->filter(&ctx, &in, &out));
}

void inPlace(FrameContext& context, OutputFrame output) {
    CameraFrameContext ctx{context};
    auto out = frameView<CameraOutputFrame>(output);
    check(descriptor->in_place(&ctx, &out));
}

void consume(FrameContext& context, InputFrame input) {
    CameraFrameContext ctx{context};
    auto in = frameView<CameraInputFrame>(input);
    check(descriptor->consume(&ctx, &in));
}
} // namespace

gboolean camera_driver_register_frame_v1(GstPlugin* plugin, const char* name, const char* type,
                                         const CameraFramePlugin* desc) {
    using namespace camera_driver::detail;
    try {
        if (!!desc->filter + !!desc->in_place + !!desc->consume != 1)
            throw std::runtime_error("select exactly one frame callback");
        descriptor = desc;
        static const FramePluginOptions options = [desc] {
            FramePluginOptions opts;
            if (desc->description) opts.description = desc->description;
            if (desc->input_caps) opts.input_caps = desc->input_caps;
            opts.output_caps = desc->output_caps;
            if (desc->defaults_yaml) {
                opts.defaults = YAML::Load(desc->defaults_yaml);
                if (!opts.defaults.IsMap()) throw std::runtime_error("defaults_yaml must be a mapping");
            }
            for (auto p = desc->preferred_inputs; p && *p; ++p) {
                auto fmt = pixelFormatFromString(*p);
                if (fmt == PixelFormat::Unknown) throw std::runtime_error(std::string("unknown preferred input ") + *p);
                opts.preferred_inputs.push_back(fmt);
            }
            if (desc->prepare) opts.prepare = prepare;
            return opts;
        }();
        if (desc->filter) return Adapter<FrameOperation::Filter, filter, CameraFramePlugin>::registerElement(plugin, name, type, options);
        if (desc->in_place) return Adapter<FrameOperation::InPlace, inPlace, CameraFramePlugin>::registerElement(plugin, name, type, options);
        return Adapter<FrameOperation::Sink, consume, CameraFramePlugin>::registerElement(plugin, name, type, options);
    } catch (const std::exception& e) {
        g_warning("Invalid frame plugin %s: %s", name, e.what());
        return FALSE;
    }
}
