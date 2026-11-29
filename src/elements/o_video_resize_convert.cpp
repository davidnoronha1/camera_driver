#include "camera_driver/elements/o_video_resize_convert.hpp"
#include "camera_driver/element_registry.hpp"
#include "camera_driver/lflogger.hpp"
#include <atomic>
#include <fmt/format.h>
#include <stdexcept>

namespace camera_driver {

namespace {
static std::atomic<int> g_conv_id{0};
} // namespace

std::string OVideoResizeConvert::resizeStr(const OVideoResizeConvert::Size &r) {
  return fmt::format(",width={},height={}", r.width, r.height);
}

OVideoResizeConvert::OVideoResizeConvert(
    std::vector<PixelFormat> desired_outputs,
    std::optional<OVideoResizeConvert::Size> resize, int quality, int bitrate_kbps,
    std::vector<std::string> encoder_preferences)
    : UnresolvedSegment("opt_conv_" + std::to_string(g_conv_id++), {}),
      desired_outputs_(std::move(desired_outputs)), resize_(resize),
      quality_(quality), bitrate_kbps_(bitrate_kbps),
      encoder_preferences_(std::move(encoder_preferences)) {
  if (resize_ && (resize_->width <= 0 || resize_->height <= 0))
    throw std::invalid_argument("OVideoResizeConvert: resize needs positive width and height");
  if (encoder_preferences_.empty()) {
    encoder_preferences_ = {"nvv4l2h264enc", "nvh264enc", "qsvh264enc",
                            "v4l2h264enc", "x264enc"};
  }

  auto *self = this;
  auto resolver = [self](const PipelineContext &ctx) -> ResolvedSegment {
    PixelFormat input = ctx.upstream_caps.format;
    PixelFormat target = self->desired_outputs_.empty() ? input : self->desired_outputs_.front();

    auto &log = LockFreeLogger::getInstance();

    // Passthrough check: if input already is the target format
    if (input == target && !self->resize_) {
      ResolvedSegment seg;
      seg.name = self->name_;
      seg.input_caps = ctx.upstream_caps;
      seg.output_caps = ctx.upstream_caps;
      seg.gst_string = "";
      log.info("opt_conv",
               fmt::format("Passthrough {} → {}", pixelFormatName(input),
                           pixelFormatName(target)));
      return seg;
    }

    ResolvedSegment seg;
    seg.name = self->name_;
    seg.input_caps = ctx.upstream_caps;

    std::string decode;
    if (input == PixelFormat::MJPEG || input == PixelFormat::H264 || input == PixelFormat::H264_NVMM) {
      decode = input == PixelFormat::MJPEG ? "jpegdec ! " : "h264parse ! decodebin ! ";
      input = PixelFormat::Unknown;
    }
    switch (target) {
    case PixelFormat::H264:
    case PixelFormat::H264_NVMM:
      seg = buildH264Path(input, ctx, self->bitrate_kbps_, self->resize_,
                          self->encoder_preferences_);
      break;
    case PixelFormat::MJPEG:
      seg = buildMJPEGPath(input, ctx, self->quality_, self->resize_);
      break;
    default: {
      Caps filter;
      filter.format = target;
      filter.fps_num = 0;
      if (self->resize_) {
        filter.width = self->resize_->width;
        filter.height = self->resize_->height;
      }
      std::string caps = filter.toGstCapsString();
      if (target == PixelFormat::Unknown)
        caps = "video/x-raw" + (self->resize_ ? resizeStr(*self->resize_) : "");
      if (caps.starts_with("video/x-bayer"))
        throw std::runtime_error("OVideoResizeConvert: Bayer resize requires debayering upstream");
      if (input == PixelFormat::NV12_NVMM || target == PixelFormat::NV12_NVMM) {
        if (!ctx.hw.has_nvvidconv)
          throw std::runtime_error("OVideoResizeConvert: NVMM conversion requires nvvidconv");
        seg.gst_string = ctx.hw.nvvidconv_name + " ! " + caps;
      } else {
        if (target != input) seg.gst_string = "videoconvert ! ";
        if (self->resize_) seg.gst_string += "videoscale ! ";
        seg.gst_string += caps;
      }
      seg.output_caps.format = target;
      seg.output_caps.is_any = false;
      break;
    }
    }
    seg.gst_string = decode + seg.gst_string;
    seg.name = self->name_;
    seg.input_caps = ctx.upstream_caps;
    seg.output_caps.width = self->resize_ ? self->resize_->width : ctx.upstream_caps.width;
    seg.output_caps.height = self->resize_ ? self->resize_->height : ctx.upstream_caps.height;
    seg.output_caps.fps_num = ctx.upstream_caps.fps_num;
    seg.output_caps.fps_den = ctx.upstream_caps.fps_den;
    seg.output_caps.is_nvmm = seg.output_caps.format == PixelFormat::NV12_NVMM;

    log.info("opt_conv", fmt::format("{} → {} via: {}", pixelFormatName(input),
                                     pixelFormatName(target), seg.gst_string));
    return seg;
  };

  *static_cast<UnresolvedSegment *>(this) =
      UnresolvedSegment(name_, std::move(resolver), preferredInputFormats());
}

ResolvedSegment OVideoResizeConvert::buildH264Path(
    PixelFormat input, const PipelineContext &ctx, int bitrate_kbps,
    const std::optional<OVideoResizeConvert::Size> &resize,
    const std::vector<std::string> &encoder_prefs) {
  ResolvedSegment seg;
  seg.output_caps.format = PixelFormat::H264;

  auto bitrateStr = [&](const std::string &enc_flag) -> std::string {
    if (bitrate_kbps > 0)
      return fmt::format(" {}={}", enc_flag, bitrate_kbps);
    return "";
  };

  auto resize_s = resize ? resizeStr(*resize) : std::string{};

  std::string chosen_enc = "";
  for (const auto &enc : encoder_prefs) {
    if (enc == "nvv4l2h264enc" && ctx.hw.has_nvvidconv &&
        ctx.hw.has_nvv4l2h264enc) {
      chosen_enc = enc;
      break;
    }
    if (enc == "nvh264enc" && ctx.hw.has_nvh264enc) {
      chosen_enc = enc;
      break;
    }
    if (enc == "qsvh264enc" && ctx.hw.has_qsvh264enc) {
      chosen_enc = enc;
      break;
    }
    if (enc == "v4l2h264enc" && ctx.hw.has_v4l2h264enc) {
      chosen_enc = enc;
      break;
    }
    if (enc == "x264enc" && ctx.hw.has_x264enc) {
      chosen_enc = enc;
      break;
    }
  }

  if (chosen_enc.empty()) {
    throw std::runtime_error("OVideoResizeConvert: no H264 encoder available "
                             "(install gstreamer1.0-plugins-ugly for x264enc)");
  }

  if (chosen_enc == "nvv4l2h264enc") {
    // NVMM path: colorspace converter → nvv4l2h264enc
    const std::string &nvc = ctx.hw.nvvidconv_name;
    std::string conv_step;
    switch (input) {
    case PixelFormat::NV12_NVMM:
      conv_step = resize_s.empty()
                      ? ""
                      : nvc + " ! video/x-raw(memory:NVMM),format=NV12" +
                            resize_s + " ! ";
      break;
    case PixelFormat::NV12:
      conv_step =
          nvc + " ! video/x-raw(memory:NVMM),format=NV12" + resize_s + " ! ";
      break;
    default:
      conv_step = "videoconvert ! video/x-raw,format=NV12 ! " + nvc +
                  " ! video/x-raw(memory:NVMM),format=NV12" + resize_s + " ! ";
      break;
    }
    seg.gst_string = conv_step + "nvv4l2h264enc" + bitrateStr("bitrate");

  } else {
    std::string pre;
    if (input == PixelFormat::NV12_NVMM)
      pre = ctx.hw.nvvidconv_name + " ! video/x-raw ! ";
    pre += "videoconvert ! ";
    if (resize) pre += "videoscale ! ";
    const bool needs_nv12 = chosen_enc == "nvh264enc" || chosen_enc == "qsvh264enc";
    pre += std::string("video/x-raw,format=") + (needs_nv12 ? "NV12" : "I420") + resize_s + " ! ";
    seg.gst_string = pre + chosen_enc;
    if (chosen_enc == "x264enc") seg.gst_string += " tune=zerolatency speed-preset=ultrafast";
    if (chosen_enc == "v4l2h264enc") seg.gst_string += " ! video/x-h264,level=(string)4";
    else seg.gst_string += bitrateStr("bitrate");
  }

  return seg;
}

ResolvedSegment OVideoResizeConvert::buildMJPEGPath(
    PixelFormat input, const PipelineContext &ctx, int quality,
    const std::optional<OVideoResizeConvert::Size> &resize) {
  ResolvedSegment seg;
  seg.output_caps.format = PixelFormat::MJPEG;

  auto resize_s = resize ? resizeStr(*resize) : std::string{};

  std::string pre;
  if (input == PixelFormat::NV12_NVMM && ctx.hw.has_nvvidconv) {
    pre = ctx.hw.nvvidconv_name + (ctx.hw.has_nvjpegenc ? " ! video/x-raw(memory:NVMM)" : " ! video/x-raw");
    pre += ",format=I420" + resize_s + " ! ";
  } else {
    pre = "videoconvert ! ";
    if (resize) pre += "videoscale ! ";
    pre += "video/x-raw,format=I420" + resize_s + " ! ";
  }

  if (ctx.hw.has_nvjpegenc) {
    seg.gst_string =
        pre + fmt::format("nvjpegenc quality={} ! jpegparse", quality);
  } else if (ctx.hw.has_jpegenc) {
    seg.gst_string =
        pre + fmt::format("jpegenc quality={} ! jpegparse", quality);
  } else {
    throw std::runtime_error("OVideoResizeConvert: no JPEG encoder available");
  }

  return seg;
}

std::vector<PixelFormat> OVideoResizeConvert::preferredInputFormats() const {
  if (desired_outputs_.empty())
    return {};

  PixelFormat target = desired_outputs_[0];
  const hw::HWCaps &hw = hw::probe();

  if (target == PixelFormat::H264 || target == PixelFormat::H264_NVMM) {
    std::string chosen_enc = "";
    for (const auto &enc : encoder_preferences_) {
      if (enc == "nvv4l2h264enc" && hw.has_nvvidconv && hw.has_nvv4l2h264enc) {
        chosen_enc = enc;
        break;
      }
      if (enc == "nvh264enc" && hw.has_nvh264enc) {
        chosen_enc = enc;
        break;
      }
      if (enc == "qsvh264enc" && hw.has_qsvh264enc) {
        chosen_enc = enc;
        break;
      }
      if (enc == "v4l2h264enc" && hw.has_v4l2h264enc) {
        chosen_enc = enc;
        break;
      }
      if (enc == "x264enc" && hw.has_x264enc) {
        chosen_enc = enc;
        break;
      }
    }

    if (chosen_enc == "nvv4l2h264enc")
      return {PixelFormat::NV12_NVMM, PixelFormat::NV12, PixelFormat::YUYV,
              PixelFormat::MJPEG};
    if (chosen_enc == "nvh264enc")
      return {PixelFormat::NV12, PixelFormat::YUYV, PixelFormat::MJPEG};
    return {PixelFormat::YUYV, PixelFormat::I420, PixelFormat::MJPEG};
  }

  if (target == PixelFormat::MJPEG) {
    if (hw.has_nvjpegenc)
      return {PixelFormat::MJPEG, PixelFormat::NV12_NVMM, PixelFormat::NV12,
              PixelFormat::YUYV};
    return {PixelFormat::MJPEG, PixelFormat::YUYV, PixelFormat::NV12};
  }

  return {PixelFormat::YUYV, PixelFormat::NV12, PixelFormat::MJPEG};
}

} // namespace camera_driver

namespace {
auto makeResizeConvert(const YAML::Node &cfg) {
  std::vector<camera_driver::PixelFormat> outputs;
  if (cfg["outputs"]) {
    for (const auto& f : cfg["outputs"].as<std::vector<std::string>>()) {
      auto format = camera_driver::pixelFormatFromString(f);
      if (format == camera_driver::PixelFormat::Unknown)
        throw std::invalid_argument("OVideoResizeConvert: unknown output format " + f);
      outputs.push_back(format);
    }
  }

  std::optional<camera_driver::OVideoResizeConvert::Size> resize;
  if (cfg["resize"])
    resize = camera_driver::OVideoResizeConvert::Size{
        cfg["resize"]["width"].as<int>(0), cfg["resize"]["height"].as<int>(0)};

  std::vector<std::string> encoders;
  if (cfg["encoders"] && cfg["encoders"].IsSequence()) {
    for (auto &e : cfg["encoders"]) {
      encoders.push_back(e.as<std::string>());
    }
  }

  return std::make_shared<camera_driver::OVideoResizeConvert>(
      outputs, resize, cfg["quality"].as<int>(85),
      cfg["bitrate_kbps"].as<int>(0), encoders);
}
} // namespace

REGISTER_PIPELINE_ELEMENT(OVideoResizeConvert, makeResizeConvert);
// Existing YAML pipelines use the original converter name.
REGISTER_PIPELINE_ELEMENT(OptimizedConverter, makeResizeConvert);
