#ifndef CAMERA_DRIVER_FRAME_PLUGIN_H
#define CAMERA_DRIVER_FRAME_PLUGIN_H

#include <gst/gst.h>
#include <gst/video/video.h>

G_BEGIN_DECLS

/* All views and pixel storage are borrowed for the duration of a callback.
 * stride is the signed byte distance between rows, including padding. */
typedef struct {
    const guint8 *data;
    int width, height, bytes_per_pixel, stride;
} CameraInputPlane;

typedef struct {
    guint8 *data;
    int width, height, bytes_per_pixel, stride;
} CameraOutputPlane;

typedef struct {
    const char *format;
    int width, height;
    guint n_planes;
    CameraInputPlane planes[GST_VIDEO_MAX_PLANES];
} CameraInputFrame;

typedef struct {
    const char *format;
    int width, height;
    guint n_planes;
    CameraOutputPlane planes[GST_VIDEO_MAX_PLANES];
} CameraOutputFrame;

typedef struct CameraFrameContext CameraFrameContext;

/* Returned YAML strings and scratchpad values belong to the caller.
 * Release them with g_free and g_bytes_unref respectively. NULL means absent.
 * Pass a NULL key to get the entire settings mapping. */
char *camera_frame_settings(const CameraFrameContext *ctx, const char *key);
GBytes *camera_frame_scratch_get(const CameraFrameContext *ctx, const char *key);
void camera_frame_scratch_set(CameraFrameContext *ctx, const char *key, GBytes *value);
void camera_frame_scratch_erase(CameraFrameContext *ctx, const char *key);
void *camera_frame_state(const CameraFrameContext *ctx);
void camera_frame_set_state(CameraFrameContext *ctx, void *state, GDestroyNotify destroy);

typedef struct CameraFramePlan CameraFramePlan;
const char *camera_frame_instance_name(const CameraFramePlan *plan);
/* Free the returned upstream caps string with g_free. */
char *camera_frame_upstream_caps(const CameraFramePlan *plan);
/* Empty pipeline means passthrough. Format is a driver pixel format such as BGR. */
void camera_frame_set_pipeline(CameraFramePlan *plan, const char *pipeline);
gboolean camera_frame_set_output_format(CameraFramePlan *plan, const char *format);

/* Set exactly one frame callback. A publisher uses consume, just like a sink.
 * Return NULL on success or a static error message on failure.
 * All descriptor strings and callback pointers must have module lifetime. */
typedef struct {
    const char *description, *input_caps, *output_caps, *defaults_yaml;
    const char *const *preferred_inputs; /* optional NULL-terminated list */
    const char *(*prepare)(CameraFrameContext *, CameraFramePlan *);
    const char *(*filter)(CameraFrameContext *, const CameraInputFrame *, CameraOutputFrame *);
    const char *(*in_place)(CameraFrameContext *, CameraOutputFrame *);
    const char *(*consume)(CameraFrameContext *, const CameraInputFrame *);
} CameraFramePlugin;

gboolean camera_driver_register_frame_v1(GstPlugin *, const char *name,
                                         const char *type_name, const CameraFramePlugin *);

#define CAMERA_DRIVER_C_FRAME_PLUGIN(Name, descriptor) \
    static const CameraFramePlugin *const Name##_descriptor = &(descriptor); \
    static gboolean register_##Name(GstPlugin *plugin) { \
        return camera_driver_register_frame_v1(plugin, #Name, "CameraDriver" #Name, Name##_descriptor); \
    } \
    GST_PLUGIN_DEFINE(GST_VERSION_MAJOR, GST_VERSION_MINOR, Name, #Name, register_##Name, \
                      "1.0", GST_LICENSE_UNKNOWN, "camera_driver", "camera_driver")

G_END_DECLS
#endif
