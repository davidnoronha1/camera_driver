#include <camera_driver/frame_plugin.h>
#include <string.h>

static const char *prepare(CameraFrameContext *ctx, CameraFramePlan *plan) {
    char *expected = camera_frame_settings(ctx, "expected");
    if (!expected) return "missing expected value";
    camera_frame_set_state(ctx, expected, g_free);
    if (!camera_frame_instance_name(plan)) return "missing instance name";
    return NULL;
}

static const char *verify(CameraFrameContext *ctx, const CameraInputFrame *frame) {
    const char *expected = camera_frame_state(ctx);
    GBytes *value = camera_frame_scratch_get(ctx, "processed");
    if (!value) return "missing scratchpad value";
    gsize size;
    const void *bytes = g_bytes_get_data(value, &size);
    gboolean valid = size == strlen(expected) && !memcmp(bytes, expected, size);
    g_bytes_unref(value);
    if (!valid || frame->n_planes != 1 || strcmp(frame->format, "RGB") ||
        frame->planes[0].data[0] != g_ascii_strtoull(expected, NULL, 10))
        return "unexpected scratchpad value or input pixel";
    return NULL;
}

static const CameraFramePlugin plugin = {
    .input_caps = "video/x-raw,format=RGB",
    .defaults_yaml = "{expected: 0}",
    .prepare = prepare,
    .consume = verify
};
CAMERA_DRIVER_C_FRAME_PLUGIN(CFrameCheck, plugin)
