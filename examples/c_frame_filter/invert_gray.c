#include <camera_driver/frame_plugin.h>

static const char *invert(CameraFrameContext *ctx, CameraOutputFrame *frame) {
    (void)ctx;
    CameraOutputPlane *plane = &frame->planes[0];
    for (int y = 0; y < plane->height; ++y) {
        guint8 *row = plane->data + (gssize)y * plane->stride;
        for (int x = 0; x < plane->width; ++x)
            row[x] = 255 - row[x];
    }
    return NULL;
}

static const CameraFramePlugin plugin = {
    .input_caps = "video/x-raw,format=GRAY8",
    .in_place = invert
};
CAMERA_DRIVER_C_FRAME_PLUGIN(InvertGray, plugin)
