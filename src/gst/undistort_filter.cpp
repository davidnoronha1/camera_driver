#include "camera_driver/frame_plugin.hpp"
#include "camera_driver/gst/undistort_filter.hpp"
#include "camera_driver/lflogger.hpp"
#include <algorithm>
#include <cmath>
#include <fmt/format.h>
#include <glib/gstdio.h>
#include <mutex>
#include <unistd.h>

namespace {
using namespace camera_driver;

struct Remap {
    explicit Remap(const CalibrationInfo& calibration) : calib(calibration) {}
    std::mutex mutex;
    CalibrationInfo calib;
    std::vector<float> map_x, map_y;
    int map_width = 0, map_height = 0;
};

double dcoef(const std::vector<double>& d, size_t i) {
    return i < d.size() ? d[i] : 0.0;
}

void buildRemapTable(Remap& impl, int width, int height) {
    impl.map_x.assign(static_cast<size_t>(width) * height, 0.f);
    impl.map_y.assign(static_cast<size_t>(width) * height, 0.f);

    const auto& K = impl.calib.K;
    double fx = K[0], fy = K[4], cx = K[2], cy = K[5];
    double k1 = dcoef(impl.calib.D, 0), k2 = dcoef(impl.calib.D, 1),
           p1 = dcoef(impl.calib.D, 2), p2 = dcoef(impl.calib.D, 3),
           k3 = dcoef(impl.calib.D, 4);

    for (int v = 0; v < height; ++v) {
        for (int u = 0; u < width; ++u) {
            double x = (u - cx) / fx;
            double y = (v - cy) / fy;
            double r2 = x * x + y * y;
            double radial = 1.0 + k1 * r2 + k2 * r2 * r2 + k3 * r2 * r2 * r2;
            double xd = x * radial + 2 * p1 * x * y + p2 * (r2 + 2 * x * x);
            double yd = y * radial + p1 * (r2 + 2 * y * y) + 2 * p2 * x * y;

            size_t idx = static_cast<size_t>(v) * width + u;
            impl.map_x[idx] = static_cast<float>(xd * fx + cx);
            impl.map_y[idx] = static_cast<float>(yd * fy + cy);
        }
    }
    impl.map_width = width;
    impl.map_height = height;
}

// Bilinear-samples packed RGB (3 bytes/pixel); writes black for
// out-of-bounds coordinates (matches OpenCV's default BORDER_CONSTANT
// behavior for cv::undistort/cv::remap).
void sampleBilinearRGB(const uint8_t* src, int stride, int width, int height,
                        float sx, float sy, uint8_t* out) {
    if (!(sx >= 0.f && sy >= 0.f && sx <= width - 1 && sy <= height - 1)) {
        out[0] = out[1] = out[2] = 0;
        return;
    }
    int x0 = static_cast<int>(sx), y0 = static_cast<int>(sy);
    int x1 = std::min(x0 + 1, width - 1), y1 = std::min(y0 + 1, height - 1);
    float fx = sx - x0, fy = sy - y0;
    const uint8_t* p00 = src + static_cast<ptrdiff_t>(y0) * stride + x0 * 3;
    const uint8_t* p10 = src + static_cast<ptrdiff_t>(y0) * stride + x1 * 3;
    const uint8_t* p01 = src + static_cast<ptrdiff_t>(y1) * stride + x0 * 3;
    const uint8_t* p11 = src + static_cast<ptrdiff_t>(y1) * stride + x1 * 3;
    for (int c = 0; c < 3; ++c) {
        float top = p00[c] * (1 - fx) + p10[c] * fx;
        float bot = p01[c] * (1 - fx) + p11[c] * fx;
        out[c] = static_cast<uint8_t>(top * (1 - fy) + bot * fy + 0.5f);
    }
}

void undistort(FrameContext& context, InputFrame input, OutputFrame output) {
    auto& map = *std::any_cast<const std::shared_ptr<Remap>&>(context.state);
    // RTSP media instances can share one prepared context during a reconnect.
    std::lock_guard lock(map.mutex);
    if (map.map_width != input.width || map.map_height != input.height)
        buildRemapTable(map, input.width, input.height);

    const auto& src = input.planes.front();
    const auto& dst = output.planes.front();
    for (int y = 0; y < input.height; ++y) {
        auto* row = dst.data + static_cast<ptrdiff_t>(y) * dst.stride;
        size_t index = static_cast<size_t>(y) * input.width;
        for (int x = 0; x < input.width; ++x, ++index)
            sampleBilinearRGB(src.data, src.stride, input.width, input.height,
                              map.map_x[index], map.map_y[index], row + x * 3);
    }
}

// nvdewarper takes radial coefficients before the two tangential coefficients.
std::shared_ptr<char> dewarperConfig(const CalibrationInfo& c) {
    const auto& K = c.K;
    double k1 = dcoef(c.D, 0), k2 = dcoef(c.D, 1), p1 = dcoef(c.D, 2),
           p2 = dcoef(c.D, 3), k3 = dcoef(c.D, 4);
    auto contents = fmt::format(
        "[property]\n"
        "output-width={}\n"
        "output-height={}\n"
        "num-batch-buffers=1\n"
        "[surface0]\n"
        "projection-type=3\n"
        "surface-index=0\n"
        "width={}\n"
        "height={}\n"
        "focal-length={};{}\n"
        "src-x0={}\n"
        "src-y0={}\n"
        "distortion={};{};{};{};{}\n",
        c.width, c.height, c.width, c.height, K[0], K[4], K[2], K[5],
        k1, k2, k3, p1, p2);

    char* filename = nullptr;
    GError* error = nullptr;
    int fd = g_file_open_tmp("camera_driver_undistort_XXXXXX", &filename, &error);
    if (fd >= 0) {
        close(fd);
        std::shared_ptr<char> path(filename, [](char* p) { g_remove(p); g_free(p); });
        if (g_file_set_contents(path.get(), contents.data(), contents.size(), &error)) return path;
    }
    std::string message = error->message;
    g_error_free(error);
    throw std::runtime_error("Could not write nvdewarper configuration: " + message);
}

void prepareUndistort(FrameContext& context, FramePlan& plan) {
    auto yaml = context.scratchpad->get(Scratchpad::kCameraMetadataKey);
    CameraMetadata metadata = yaml ? CameraMetadata::fromYaml(*yaml) : CameraMetadata{};
    if (!metadata.calibration) {
        plan.pipeline.clear();
        LockFreeLogger::getInstance().info("undistort", "No calibration in scratchpad; passing frames through");
        return;
    }

    const auto& c = *metadata.calibration;
    if (!std::isfinite(c.K[0]) || !std::isfinite(c.K[4]) || c.K[0] == 0 || c.K[4] == 0)
        throw std::invalid_argument("Calibration needs finite, nonzero focal lengths");

    if (plan.hardware.has_nvdewarper && plan.hardware.has_nvvidconv) {
        auto path = dewarperConfig(c);
        plan.pipeline = fmt::format("{} ! video/x-raw(memory:NVMM),format=RGBA ! nvdewarper config-file=\"{}\"",
                                    plan.hardware.nvvidconv_name, path.get());
        context.state = std::move(path); // The RTSP server may open the file after build().
        plan.output_caps.format = PixelFormat::RGBA;
        plan.output_caps.is_nvmm = true;
    } else {
        context.state = std::make_shared<Remap>(c);
        plan.pipeline = "videoconvert ! " + plan.pipeline;
        LockFreeLogger::getInstance().info("undistort", "Using the CPU RGB remap");
    }

    auto document = YAML::Load(*yaml);
    auto calibration = document["calibration"];
    calibration["distortion_model"] = "";
    calibration["distortion_coefficients"]["cols"] = 0;
    calibration["distortion_coefficients"]["data"] = YAML::Node(YAML::NodeType::Sequence);
    context.scratchpad->set(Scratchpad::kCameraMetadataKey, YAML::Dump(document));
}
} // namespace

CAMERA_DRIVER_FRAME_FILTER(camera_driver_undistort, undistort, camera_driver::FramePluginOptions{
    .description = "Pinhole radial/tangential lens undistortion",
    .input_caps = "video/x-raw,format=RGB",
    .preferred_inputs = {},
    .defaults = {},
    .prepare = prepareUndistort
});

#ifdef CAMERA_DRIVER_EMBED_FRAME_PLUGIN
namespace camera_driver {
void registerUndistortFilter() {
    ensure_camera_driver_undistort();
}

void setUndistortFilterCalibration(::GstElement* filter, const CalibrationInfo& calibration) {
    auto context = std::make_shared<FrameContext>();
    context->state = std::make_shared<Remap>(calibration);
    g_object_set_data_full(G_OBJECT(filter), detail::frame_context_key,
        new std::shared_ptr<FrameContext>(std::move(context)),
        [](gpointer p) { delete static_cast<std::shared_ptr<FrameContext>*>(p); });
}
} // namespace camera_driver
#endif
