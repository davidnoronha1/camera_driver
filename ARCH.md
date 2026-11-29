# Pipeline architecture

`YAMLPipeline::fromFile()` reads one YAML document and looks up each element's `type` in `ElementRegistry`. A factory receives the YAML entry and returns a `PipelineElement`. The ROS executable registers its two factories with a shared ROS node, so ROS elements also work inside mux branches.

`Pipeline::build()` resolves the elements in order. A concrete element supplies a GStreamer fragment through `gstString()`. An `UnresolvedSegment` chooses its fragment using upstream caps, the next element's preferences, and detected hardware. `OVideoResizeConvert` uses this stage to combine format selection, scaling, and encoding. Omitting `outputs` keeps the input format. `MuxElement` starts each branch with the caps at the tee and puts a leaky queue on each branch.

For a plain `Pipeline`, the driver parses the assembled launch string, then calls `setup()` so sources and sinks can acquire their named GStreamer objects. GStreamer negotiates the actual pad caps. A raw pixel format and its memory type both matter. For example, an NV12 frame in host memory needs an upload before an NVIDIA sink that expects NVMM. `AutoVideoConverterElement` performs CPU color conversion and can debayer a known Bayer input. GPU branches need a memory converter such as `nvvideoconvert`.

`run()` drives the GLib loop. Embedders can call `start()` and `tick()` to service the bus alongside another event loop. The ROS executable uses this interface to dispatch subscriptions. `ROS2Source` subscribes with the configured image transport when available. Its callback copies packed ROS image rows into GStreamer buffers using their negotiated stride. `ROS2Publisher` reads frames from an appsink. The optional image_transport backend and the raw fallback use the same output topic.

Calibration and pose live in the pipeline scratchpad. `pipeline.metadata_file` or `pipeline.calibration_file` seeds it, and MKV playback restores the recorded scratchpad before downstream filters resolve. The recorder snapshots all keys at EOS and stores one Matroska COMMENT. Mixed metadata uses a versioned list of base64 key/value pairs, preserving opaque bytes. Camera-only YAML retains the original camera-metadata tag for compatibility.

## Adding an element

A frame plugin is a native GStreamer module. `plugins` in the YAML lists the libraries to load into the GStreamer registry before resolving any elements. Absolute paths and paths relative to the YAML file are supported. A plugin's element name works in the main chain or a mux branch. Built-in driver names take precedence, so give each plugin a distinct name.

Choose the callback signature for the element's role:

| Registration | Callback arguments | Behavior |
|---|---|---|
| `CAMERA_DRIVER_FRAME_FILTER(Name, function)` | `InputFrame input, OutputFrame output` | Read input pixels and fill the output frame. Each frame describes its own negotiated format and dimensions. |
| `CAMERA_DRIVER_IN_PLACE_FILTER(Name, function)` | `OutputFrame frame` | Modify writable pixels and pass the frame downstream. |
| `CAMERA_DRIVER_FRAME_SINK(Name, function)` | `InputFrame frame` | Consume a frame at the end of a branch. |
| `CAMERA_DRIVER_FRAME_PUBLISHER(Name, function)` | `InputFrame frame` | Consume a frame and send it using the application's publishing code. |

Include `camera_driver/frame_plugin.hpp` for byte access, or `camera_driver/opencv_frame.hpp` for the OpenCV views used in [FlipHorizontal](examples/flip_horizontal.cpp). Frames are mapped CPU memory. Supported formats are RGB, BGR, RGBA, BGRA, GRAY8, I420, and NV12. Each plane has a `data` pointer, width, height, bytes per pixel and stride. For NV12, for example, plane 1 has two bytes per chroma pixel. The callback runs on the streaming thread and borrows the bytes until it returns. Copy data that must outlive the call. Exceptions from a callback become pipeline errors.

Build one named element per module. In your own CMake project, include the driver’s installed helper and give the target the name used by the registration macro:

```cmake
cmake_minimum_required(VERSION 3.18)
project(my_elements LANGUAGES CXX)
find_file(frame_plugin_cmake CameraDriverFramePlugin.cmake
    PATH_SUFFIXES share/camera_driver/cmake REQUIRED)
include("${frame_plugin_cmake}")
camera_driver_add_frame_plugin(MyElement my_element.cpp)
```

Pass `-DCMAKE_PREFIX_PATH="$HOME/.local"` if that is where you installed the driver. Link any dependencies of your callback to its module target. The example links `opencv_core` to `FlipHorizontal`. On Linux the helper produces `libgstMyElement.so`. The loader uses GStreamer's native shared-library mechanism and requires a module built for the host platform and GStreamer ABI.

Existing GStreamer factories can also be used by name, with a YAML `properties` mapping for their GObject properties. For driver-specific extensions that participate in hardware resolution or need a pipeline scratchpad, the existing `PipelineElement` and `UnresolvedSegment` interfaces remain available through `CAMERA_DRIVER_ELEMENT_SOURCES`.

### Configurable frame filters

Pass a third argument to the registration macro when a plugin needs metadata or a preparation step. For example, an RGB gain filter can declare its settings and prepare its per-instance gain before frames arrive:

```cpp
#include <camera_driver/opencv_frame.hpp>

using namespace camera_driver;

void prepareGain(FrameContext& ctx, FramePlan& plan) {
    double gain = ctx.settings["gain"].as<double>();
    if (gain == 1.0) {
        plan.pipeline.clear();  // Bypass this instance.
        return;
    }
    ctx.state = gain;
    ctx.scratchpad->set("applied-gain", std::to_string(gain));
}

void applyGain(FrameContext& ctx, OutputFrame frame) {
    auto pixels = asMat(frame.planes.front());
    pixels.convertTo(pixels, -1, std::any_cast<double>(ctx.state));
}

CAMERA_DRIVER_IN_PLACE_FILTER(Gain, applyGain, FramePluginOptions{
    .description = "Scale RGB pixel intensities",
    .input_caps = "video/x-raw,format=RGB",
    .preferred_inputs = {PixelFormat::RGB},
    .defaults = YAML::Load("{gain: 1.0}"),
    .prepare = prepareGain
});
```

```yaml
- type: Gain
  settings: {gain: 1.25}
```

Each YAML instance gets its own settings and `std::any` state. Entries under `settings` override top-level keys in `defaults`. GStreamer properties still go under `properties`. Add `FrameContext&` as the first argument to any frame callback that needs settings, state, or scratchpad access. The original frame-only signatures still work.

Preparation runs in pipeline resolution order, including inside mux branches. The built-in undistortion filter uses this hook to read calibration, keep the original lens coefficients for remapping, and publish rectified calibration before downstream recorders resolve. The CPU callback caches its lookup table per filter instance and rebuilds it when frame dimensions change. See the [undistort implementation](src/gst/undistort_filter.cpp).

`plan.upstream`, `plan.downstream`, and `plan.hardware` expose the incoming caps, downstream preferences, and detected hardware. To select an accelerator, replace `plan.pipeline` with its GStreamer fragment and describe its output in `plan.output_caps`. To insert conversion before the CPU callback, prepend the conversion to the existing fragment. Clearing the fragment preserves upstream caps and skips the callback.

`input_caps` restricts the native sink pad. The output pad inherits it by default. Out-of-place filters can declare separate `output_caps` when their callback produces a different pixel format. Frame views support the CPU layouts listed above. `description` appears in GStreamer element metadata. Contextual callbacks receive their pipeline context when run by camera_driver.
