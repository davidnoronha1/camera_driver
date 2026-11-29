#include "camera_driver/pipeline/pipeline.hpp"
#include "camera_driver/frame_plugin_options.hpp"
#include "camera_driver/pipeline/pipeline_context.hpp"
#include "camera_driver/elements/mux_element.hpp"
#include "camera_driver/lflogger.hpp"
#include <fmt/format.h>
#include <stdexcept>
#include <regex>

namespace camera_driver {

namespace {

void reportCaps(::GstPad* output, ::GstPad* input, bool failed_link) {
    GstCaps* offered = gst_pad_get_current_caps(output);
    if (!offered) offered = gst_pad_query_caps(output, nullptr);
    GstCaps* required = gst_pad_query_caps(input, nullptr);
    // An empty query can be propagated from another link, e.g. EMPTY -> ANY
    // at a fakesink. Report the pads that actually impose conflicting caps.
    bool conflict = !gst_caps_is_empty(offered) && !gst_caps_is_empty(required) &&
                    !gst_caps_can_intersect(offered, required);
    if (failed_link || conflict) {
        gchar* from = gst_caps_to_string(offered);
        gchar* to = gst_caps_to_string(required);
        const bool gpu = g_strrstr(to, "memory:NVMM") || g_strrstr(to, "memory:CUDAMemory");
        const bool encoded = g_str_has_prefix(to, "image/jpeg") || g_str_has_prefix(to, "video/x-h264");
        const char* hint = "For a raw pixel-format mismatch, insert AutoVideoConverterElement here. "
                           "Use OVideoResizeConvert for a size mismatch.";
        if (gpu) hint = "Use an NVIDIA converter or upload element for the required GPU memory.";
        else if (encoded) hint = "Use OVideoResizeConvert to encode the required format upstream.";
        else if (g_str_has_prefix(from, "image/jpeg") || g_str_has_prefix(from, "video/x-h264"))
            hint = "Decode the upstream stream before converting its raw pixel format.";
        LockFreeLogger::getInstance().warn("pipeline", fmt::format(
            "Caps mismatch: {}:{} offers [{}], {}:{} accepts [{}]. {}",
            GST_DEBUG_PAD_NAME(output), from, GST_DEBUG_PAD_NAME(input), to, hint));
        g_free(from);
        g_free(to);
    }
    gst_caps_unref(offered);
    gst_caps_unref(required);
}

// gst_parse_launch returns the partial bin and identifies the two elements it could not link.
void reportLinkFailure(::GstElement* bin, const std::string& message) {
    std::smatch names;
    static const std::regex pair(R"(could not link ([^ ]+) to ([^ ,]+))");
    if (!bin || !GST_IS_BIN(bin) || !std::regex_search(message, names, pair)) return;
    auto* from = gst_bin_get_by_name(GST_BIN(bin), names[1].str().c_str());
    auto* to = gst_bin_get_by_name(GST_BIN(bin), names[2].str().c_str());
    auto* output = from ? gst_element_get_static_pad(from, "src") : nullptr;
    auto* input = to ? gst_element_get_static_pad(to, "sink") : nullptr;
    if (output && input) reportCaps(output, input, true);
    if (input) gst_object_unref(input);
    if (output) gst_object_unref(output);
    if (from) gst_object_unref(from);
    if (to) gst_object_unref(to);
}

gboolean inspectLink(::GstElement*, GstPad* output, gpointer) {
    auto* peer = gst_pad_get_peer(output);
    if (peer) {
        reportCaps(output, peer, false);
        gst_object_unref(peer);
    }
    return TRUE;
}

void reportNegotiationFailure(::GstElement* bin) {
    auto* iter = gst_bin_iterate_recurse(GST_BIN(bin));
    GValue item = G_VALUE_INIT;
    for (;;) {
        auto status = gst_iterator_next(iter, &item);
        if (status == GST_ITERATOR_RESYNC) {
            gst_iterator_resync(iter);
            continue;
        }
        if (status != GST_ITERATOR_OK) break;
        gst_element_foreach_src_pad(GST_ELEMENT(g_value_get_object(&item)), inspectLink, nullptr);
        g_value_reset(&item);
    }
    if (G_IS_VALUE(&item)) g_value_unset(&item);
    gst_iterator_free(iter);
}
} // namespace

Pipeline::Pipeline() = default;

Pipeline::~Pipeline() {
    // A failed component load can destroy a partly configured pipeline.
    if (setup_count_ && !torn_down_) teardown();
    if (gst_pipeline_) {
        gst_element_set_state(gst_pipeline_, GST_STATE_NULL);
        gst_object_unref(gst_pipeline_);
        gst_pipeline_ = nullptr;
    }
    if (glib_loop_) {
        g_main_loop_unref(glib_loop_);
        glib_loop_ = nullptr;
    }
    if (glib_context_) {
        g_main_context_unref(glib_context_);
        glib_context_ = nullptr;
    }
}

void Pipeline::add(std::shared_ptr<PipelineElement> element) {
    elements_.push_back(std::move(element));
}

void Pipeline::startScratchpadServer(const std::string& socket_path) {
    if (scratchpad_server_) return;
    scratchpad_server_ = std::make_unique<ScratchpadServer>(scratchpad_, socket_path);
    scratchpad_server_->start();
}

GstElement* Pipeline::getGstElement(const std::string& name) const {
    if (!gst_pipeline_) return nullptr;
    return gst_bin_get_by_name(GST_BIN(gst_pipeline_), name.c_str());
}

guint Pipeline::addFrameContext(std::shared_ptr<FrameContext> context) {
    frame_contexts_.push_back(std::move(context));
    return frame_contexts_.size();
}

void Pipeline::bindFrameContexts(::GstElement* root, const detail::FrameContexts& contexts) {
    if (contexts.empty()) return;
    auto bind = [](const GValue* value, gpointer data) {
        auto& entries = *static_cast<const detail::FrameContexts*>(data);
        auto* object = G_OBJECT(g_value_get_object(value));
        guint id = GPOINTER_TO_UINT(g_object_get_data(object, detail::frame_instance_key));
        if (id && id <= entries.size()) {
            auto* ref = new std::shared_ptr<FrameContext>(entries[id - 1]);
            g_object_set_data_full(object, detail::frame_context_key, ref,
                [](gpointer p) { delete static_cast<std::shared_ptr<FrameContext>*>(p); });
        }
    };
    GValue value = G_VALUE_INIT;
    g_value_init(&value, GST_TYPE_ELEMENT);
    g_value_set_object(&value, root);
    bind(&value, const_cast<detail::FrameContexts*>(&contexts));
    g_value_unset(&value);
    if (GST_IS_BIN(root)) {
        auto* iter = gst_bin_iterate_recurse(GST_BIN(root));
        while (gst_iterator_foreach(iter, bind, const_cast<detail::FrameContexts*>(&contexts)) == GST_ITERATOR_RESYNC)
            gst_iterator_resync(iter);
        gst_iterator_free(iter);
    }
}

void Pipeline::build() {
    auto& log = LockFreeLogger::getInstance();

    hw_ = hw::probe();
    log.info("pipeline", fmt::format(
        "HW: nvvidconv={} ({}) nvv4l2h264enc={} nvh264enc={} nvjpegenc={} qsv={} v4l2enc={} x264={}",
        hw_.has_nvvidconv, hw_.nvvidconv_name, hw_.has_nvv4l2h264enc,
        hw_.has_nvh264enc, hw_.has_nvjpegenc,
        hw_.has_qsvh264enc, hw_.has_v4l2h264enc, hw_.has_x264enc));

    resolveSegments();
    validateCaps();
    gst_string_ = assemblePipeline();

    log.info("pipeline", "GST pipeline: " + gst_string_);

    GError* err = nullptr;
    gst_pipeline_ = gst_parse_launch(gst_string_.c_str(), &err);
    if (!gst_pipeline_ || err) {
        std::string msg = err ? err->message : "unknown error";
        if (err && err->domain == GST_PARSE_ERROR && err->code == GST_PARSE_ERROR_LINK)
            reportLinkFailure(gst_pipeline_, msg);
        if (err) g_error_free(err);
        throw std::runtime_error("Failed to parse GST pipeline: " + msg);
    }

    bindFrameContexts(gst_pipeline_, frame_contexts_);
    for (auto& element : elements_) {
        ++setup_count_;
        element->setup(this);
    }
}

void Pipeline::run() {
    start();

    glib_loop_ = g_main_loop_new(glib_context_, FALSE);
    g_main_loop_run(glib_loop_);

    teardown();
}

void Pipeline::start() {
    if (!gst_pipeline_) throw std::runtime_error("Pipeline::start() called before build()");
    if (running_) return;

    // Own context, not the process-global default — see the glib_context_
    // comment in the header for why. Push it as this thread's default so
    // gst_bus_add_watch() (which attaches to the *calling thread's* default
    // context) picks it up instead of the global one.
    if (!glib_context_) glib_context_ = g_main_context_new();
    g_main_context_push_thread_default(glib_context_);

    GstBus* bus = gst_element_get_bus(gst_pipeline_);
    gst_bus_add_watch(bus, onBusMessage, this);
    gst_object_unref(bus);

    g_main_context_pop_thread_default(glib_context_);

    GstStateChangeReturn ret = gst_element_set_state(gst_pipeline_, GST_STATE_PLAYING);
    if (ret == GST_STATE_CHANGE_FAILURE)
        throw std::runtime_error("Failed to set pipeline to PLAYING");

    LockFreeLogger::getInstance().info("pipeline", "Pipeline running");
    playing_ = true;
    running_ = true;
}

bool Pipeline::tick() {
    if (!gst_pipeline_) throw std::runtime_error("Pipeline::tick() called before start()");
    if (!running_) {
        teardown();
        return false;
    }

    // Same private context start() attached the bus watch to, so this
    // drains bus messages (and anything else scheduled there) exactly like
    // run()'s blocking loop would, one pass at a time.
    while (g_main_context_iteration(glib_context_, FALSE)) {}

    if (!running_) {
        teardown();
        return false;
    }
    return true;
}

void Pipeline::stop() {
    running_ = false;
    if (glib_loop_ && g_main_loop_is_running(glib_loop_))
        g_main_loop_quit(glib_loop_);
}

void Pipeline::teardown() {
    if (torn_down_) return;
    torn_down_ = true;

    if (has_recording_ && playing_ && !failed_ && !received_eos_) {
        // The GLib loop is stopped, so consume the completion message here.
        auto* bus = gst_element_get_bus(gst_pipeline_);
        GstMessage* done = nullptr;
        if (gst_element_send_event(gst_pipeline_, gst_event_new_eos()))
            done = gst_bus_timed_pop_filtered(bus, 5 * GST_SECOND,
                static_cast<GstMessageType>(GST_MESSAGE_EOS | GST_MESSAGE_ERROR));
        if (done) {
            onBusMessage(bus, done, this);
            gst_message_unref(done);
        } else {
            failed_ = true;
            LockFreeLogger::getInstance().error("pipeline", "MKV recording did not finish before shutdown");
        }
        gst_object_unref(bus);
    }

    gst_element_set_state(gst_pipeline_, GST_STATE_NULL);

    while (setup_count_)
        elements_[--setup_count_]->bringdown(this);

    LockFreeLogger::getInstance().info("pipeline", "Pipeline stopped");
}

// ─── Resolution ──────────────────────────────────────────────────────────────

std::vector<ResolvedSegment> Pipeline::resolveChain(
    const std::vector<std::shared_ptr<PipelineElement>>& elements,
    const PipelineContext& base_ctx)
{
    auto& log = LockFreeLogger::getInstance();
    std::vector<ResolvedSegment> resolved;
    PipelineContext ctx = base_ctx;

    for (size_t i = 0; i < elements.size(); ++i) {
        auto& el = elements[i];

        // Compute downstream preferences: next non-unresolved element's preferences
        if (i + 1 < elements.size()) {
            ctx.downstream_prefs = elements[i + 1]->preferredInputFormats();
        } else {
            ctx.downstream_prefs = {};
        }

        if (el->isUnresolved()) {
            auto* seg = static_cast<UnresolvedSegment*>(el.get());
            ResolvedSegment r = seg->resolve(ctx);
            log.info("pipeline", fmt::format("Resolved '{}': {}", r.name, r.gst_string));
            ctx.upstream_caps = r.output_caps;
            // If this was a V4L2 source, pass its formats to context for downstream
            // (V4L2SrcElement populates ctx.v4l2_formats itself in the resolver)
            resolved.push_back(std::move(r));
        } else if (el->isMux()) {
            // Build branches in the MuxElement using current ctx, then record its string.
            auto* mux = static_cast<MuxElement*>(el.get());
            mux->buildBranches(ctx);
            ResolvedSegment r;
            r.name = el->name();
            r.input_caps = ctx.upstream_caps;
            r.gst_string = mux->gstString();
            r.output_caps.is_any = true;
            resolved.push_back(std::move(r));
        } else {
            // Concrete element — get its gst_string and output caps
            Caps out = el->outputCapsFor(ctx.upstream_caps.format);
            ResolvedSegment r;
            r.name = el->name();
            r.input_caps = ctx.upstream_caps;
            r.gst_string = el->gstString();
            r.output_caps = out;
            log.info("pipeline", fmt::format("Added '{}': {}", r.name, r.gst_string));
            ctx.upstream_caps = out;
            if (!r.gst_string.empty())
                resolved.push_back(std::move(r));
        }
    }

    return resolved;
}

void Pipeline::resolveSegments() {
    PipelineContext base_ctx;
    base_ctx.hw = hw_;
    base_ctx.pipeline = this;
    base_ctx.upstream_caps.is_any = true;

    resolved_linear_ = resolveChain(elements_, base_ctx);
}

void Pipeline::validateCaps() {
    auto& log = LockFreeLogger::getInstance();

    for (size_t i = 1; i < resolved_linear_.size(); ++i) {
        const auto& prev = resolved_linear_[i - 1];
        const auto& curr = resolved_linear_[i];

        if (!prev.output_caps.compatibleWith(curr.input_caps) &&
            !curr.input_caps.is_any && !prev.output_caps.is_any)
        {
            std::string msg = fmt::format(
                "Caps mismatch between '{}' (outputs {}) and '{}' (expects {}). "
                "Add AutoVideoConverterElement() between them.",
                prev.name, prev.output_caps.toGstCapsString(),
                curr.name, curr.input_caps.toGstCapsString());
            log.warn("pipeline", msg);
            throw std::runtime_error(msg);
        }
    }
}

std::string Pipeline::assembleChain(const std::vector<ResolvedSegment>& segs) {
    std::string result;
    for (const auto& s : segs) {
        if (s.gst_string.empty()) continue;
        if (!result.empty()) result += " ! ";
        result += s.gst_string;
    }
    return result;
}

std::string Pipeline::assemblePipeline() {
    return assembleChain(resolved_linear_);
}

// ─── GLib Bus Handler ─────────────────────────────────────────────────────────

gboolean Pipeline::onBusMessage(GstBus*, GstMessage* msg, gpointer data) {
    auto* self = static_cast<Pipeline*>(data);
    auto& log = LockFreeLogger::getInstance();

    switch (GST_MESSAGE_TYPE(msg)) {
        case GST_MESSAGE_ERROR: {
            GError* err = nullptr;
            gchar*  dbg = nullptr;
            gst_message_parse_error(msg, &err, &dbg);
            log.error("pipeline", fmt::format("GST error: {} ({})",
                err ? err->message : "?", dbg ? dbg : ""));
            self->failed_ = true;
            if (dbg && g_strrstr(dbg, "not-negotiated"))
                reportNegotiationFailure(self->gst_pipeline_);
            if (err) g_error_free(err);
            if (dbg) g_free(dbg);
            self->stop();
            break;
        }
        case GST_MESSAGE_EOS:
            self->received_eos_ = true;
            log.info("pipeline", "GST EOS");
            self->stop();
            break;
        case GST_MESSAGE_WARNING: {
            GError* err = nullptr;
            gchar*  dbg = nullptr;
            gst_message_parse_warning(msg, &err, &dbg);
            log.warn("pipeline", fmt::format("GST warning: {} ({})",
                err ? err->message : "?", dbg ? dbg : ""));
            if (err) g_error_free(err);
            if (dbg) g_free(dbg);
            break;
        }
        default:
            break;
    }
    return TRUE;
}

} // namespace camera_driver
