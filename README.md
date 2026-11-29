# camera_driver

Open a camera once and use its frames for several jobs. For example, a robot can send RGB frames to perception while recording the same capture to MKV. A YAML pipeline describes where frames come from, which formats each consumer needs, and where the stream branches. Changing from a USB camera to a recording for a desk test takes a config change and lets you exercise the same filters.

In a ROS 2 app, the pipeline can run inside your existing component container. Submit images on an input topic, or let the pipeline capture them and subscribe to its output. This keeps camera access, pixel conversion, and recording out of your application code. With intra-process communication enabled on participating components, local image traffic can also avoid DDS serialization. Compatible ROS image storage can pass through GStreamer without a pixel copy. A conversion or a row layout that the next element cannot use can require new storage. [Load a pipeline into your ROS 2 app](#load-a-pipeline-into-your-ros-2-app)

## Install and run

From the checkout on Ubuntu 22.04 or newer, install the standalone driver into your home directory:

```bash
sudo apt install build-essential cmake pkg-config libfmt-dev libyaml-cpp-dev \
  libgstreamer1.0-dev libgstreamer-plugins-base1.0-dev \
  gstreamer1.0-plugins-base gstreamer1.0-plugins-good
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release -DCMAKE_INSTALL_PREFIX="$HOME/.local"
cmake --build build --parallel
cmake --install build
"$HOME/.local/bin/camera_driver_exe" "$HOME/.local/share/camera_driver/config/quickstart.yaml"
```

The quickstart writes one test frame to `preview.jpg` in the current directory and exits. It runs headless with a software video source. The complete config is shown below.

```yaml
pipeline:
  type: Pipeline

elements:
  - type: GstElement
    element: videotestsrc
    properties:
      pattern: ball
      num-buffers: 1
  - type: AutoVideoConverterElement
    target: I420
  - type: GstElement
    element: jpegenc
  - type: GstElement
    element: filesink
    properties:
      location: preview.jpg
```

The source emits one frame. `AutoVideoConverterElement` gives `jpegenc` raw pixels in the requested I420 format, then `filesink` writes the encoded JPEG. Here `target` selects the pixel format. The frame keeps its original dimensions. You can omit the converter when the source and sink already agree on a format.

Under `GstElement.properties`, write one GStreamer property per key. Numbers, booleans, enum names, and strings are supported. A path such as `location: "camera previews/frame 1.jpg"` is a single value. Use a YAML string for caps expressions too, such as `caps: "video/x-raw,format=RGB"`. Existing configs using a single launch string still work.

To capture a camera frame, replace `videotestsrc` with `v4l2src` and use `properties: {device: /dev/video0, num-buffers: 1}` for a camera offering raw video. For camera selection by serial or USB port, hardware encoding, and RTSP serving, see [the annotated camera config](config/example_pipeline.yaml). The RTSP server build uses `libgstrtspserver-1.0-dev`. Individual codecs and sinks require their corresponding GStreamer plugins.

## Record video and metadata to MKV

Add `MkvRecorderElement` at the end of a pipeline or a `MuxElement` branch. The included [recording config](config/ros2_record.yaml) subscribes to ROS images and records H.264 video to a single file. Use it as the `pipeline_file` of a ROS 2 component, or run it with `camera_driver_ros2_node`.

```yaml
elements:
  - {type: ROS2Source, topic: /camera/image_raw}
  - {type: OVideoResizeConvert, outputs: [H264]}
  - {type: MkvRecorderElement, location: "front camera.mkv"}
```

For raw video, omit the encoder. To supply camera metadata from a YAML file, add a top-level `pipeline: {metadata_file: camera.yaml}`. The recorder embeds the pipeline scratchpad when the recording finishes, including calibration, pose, additional camera YAML fields, and custom plugin keys. Each key holds its final value for that recording. Normal shutdown or component unload finalizes the file. Relative recording and metadata paths use the working directory of the driver or container.

To replay it, start a pipeline with `{type: MkvPlaybackElement, location: "front camera.mkv"}`. Downstream elements receive the video and can read the restored scratchpad before processing the first frame.

## Resize or convert

Add this entry between the source and sink to resize while keeping the input pixel format:

```yaml
  - type: OVideoResizeConvert
    resize: {width: 640, height: 360}
```

Set `outputs: [MJPEG]` on the same entry to resize and encode. For a raw color conversion alone, use `{type: AutoVideoConverterElement, target: RGB}`. The ROS relay below uses it to accept several camera encodings and publish RGB.

## Use your own elements

Write a C++ callback and register it under the name you want to use in YAML. The complete [horizontal flip plugin](examples/flip_horizontal.cpp) is:

```cpp
#include <camera_driver/opencv_frame.hpp>

using namespace camera_driver;

void flipHorizontal(InputFrame input, OutputFrame output) {
    for (size_t i = 0; i < input.planes.size(); ++i) {
        cv::flip(asMat(input.planes[i]), asMat(output.planes[i]), 1);
    }
}

CAMERA_DRIVER_FRAME_FILTER(FlipHorizontal, flipHorizontal);
```

Each plane exposes its bytes, dimensions, bytes per pixel, and row stride. `asMat` wraps that memory for OpenCV. Build the plugin separately and run it with the driver installed above:

```bash
sudo apt install libopencv-dev
cmake -S examples -B build/plugins
cmake --build build/plugins --parallel
"$HOME/.local/bin/camera_driver_exe" examples/flip_horizontal.yaml
```

The example writes a mirrored test pattern to `flipped.jpg`. The top-level `plugins` list in [its YAML](examples/flip_horizontal.yaml) names the shared library relative to the config file. Reference `type: FlipHorizontal` wherever the filter belongs. After editing the callback, rebuild just the plugin and run the pipeline again.

Use `CAMERA_DRIVER_IN_PLACE_FILTER` for a function that edits one writable frame, or `CAMERA_DRIVER_FRAME_SINK` and `CAMERA_DRIVER_FRAME_PUBLISHER` for functions that consume one read-only frame. Plugins can optionally declare a description and caps, accept a YAML `settings` mapping, and read or update the pipeline scratchpad. See the [plugin API](ARCH.md#adding-an-element) and [configuration example](ARCH.md#configurable-frame-filters).

For C, include `<camera_driver/frame_plugin.h>` and register a `CameraFramePlugin` with `CAMERA_DRIVER_C_FRAME_PLUGIN(Name, descriptor)`. Set `.filter` for separate input and output frames, `.in_place` for a writable frame, or `.consume` for a sink or publisher. Return `NULL` for success or a static error string to stop the pipeline. The [grayscale inversion example](examples/c_frame_filter/invert_gray.c) edits each row in place.

```bash
cmake -S examples/c_frame_filter -B build/c-filter
cmake --build build/c-filter
```

On Linux, add `build/c-filter/libgstInvertGray.so` to the YAML `plugins` list (adjust the path relative to the YAML file), then use `{type: InvertGray}` after a GRAY8 source or converter. CMake compiles the callback as C and the bundled adapter as C++20.

## ROS 2

In a sourced ROS 2 workspace with this checkout under `src/`, build and run the included relay:

```bash
rosdep install --from-paths src --ignore-src -r -y
colcon build --packages-select camera_driver --cmake-args -DCAMERA_DRIVER_WITH_ROS2=ON
source install/setup.bash
ros2 run camera_driver camera_driver_ros2_node \
  "$(ros2 pkg prefix --share camera_driver)/config/ros2_relay.yaml"
```

```yaml
elements:
  - type: ROS2Source
    topic: /camera/image_raw
    transport: raw
  - type: AutoVideoConverterElement
    target: RGB
  - type: ROS2Publisher
    topic: /preview
    frame_id: camera
```

With an upstream camera running, use `ros2 topic hz /preview/image` to check the output. Here `AutoVideoConverterElement` converts a BGR or grayscale camera frame to RGB so subscribers consistently receive `rgb8`.

`ROS2Source.topic` is the base image topic. With `transport: raw` (the default), the relay subscribes to `/camera/image_raw`. To read `/camera/image_raw/compressed`, keep the same `topic` and set `transport: compressed`. Install the matching image transport plugin on the relay machine. The plugin decodes the image before it enters the pipeline. A build without `image_transport` can still subscribe to raw images and reports an error if you explicitly request another transport.

The source accepts decoded `rgb8`, `bgr8`, `mono8`, `rgba8`, `bgra8`, and even-width `yuv422_yuy2` images. It reads dimensions and row stride from each message.

`ROS2Publisher.topic` is a base name. The publisher sends images on `<topic>/image` and calibrated camera info on `<topic>/camera_info` when a valid `camera_info_url` is supplied. If CMake finds `image_transport`, the publisher uses it and its installed transport plugins. Otherwise the build and publisher warn and raw image publishing remains available.

For a relay, omit `ROS2Publisher.frame_id` to keep the original header when forwarding an unchanged input image. The source wraps compatible ROS pixels as read-only GStreamer memory. The publisher can forward that image or let a cooperating producer write directly into ROS image storage. Use `Image.step` to advance between rows, including padding. Repacking rows, overriding the frame ID, or publishing a buffer owned by another allocator can require a copy. ROS transport and compression can make additional copies.

### Load a pipeline into your ROS 2 app

Use a YAML config with `pipeline.type: Pipeline`. The RTSP server uses its own run loop in the standalone executable. Load `camera_driver::PipelineComponent` into the same container as your producer or consumer. If you already have a container, use its name in the load command. To try it with a fresh container, start this in one sourced terminal:

```bash
ros2 run rclcpp_components component_container
```

In a second sourced terminal, load the relay from the example above:

```bash
ros2 component load /ComponentManager camera_driver camera_driver::PipelineComponent \
  -p pipeline_file:="$(ros2 pkg prefix --share camera_driver)/config/ros2_relay.yaml" \
  -e use_intra_process_comms:=true
```

Publish `sensor_msgs/msg/Image` on `/camera/image_raw` to submit frames, and subscribe to `/preview/image` to receive the RGB result. To provide frames from hardware, start your YAML with a camera source and end it with `ROS2Publisher`. Use relative topic names in the YAML when loading the same pipeline under different ROS namespaces. To remove one pipeline while the other components keep running, pass the ID printed by the load command to `ros2 component unload /ComponentManager <id>`.

For an application launch file, add this entry to your existing container's `composable_node_descriptions`:

```python
from launch_ros.descriptions import ComposableNode
from launch_ros.substitutions import FindPackageShare
from launch.substitutions import PathJoinSubstitution

relay = ComposableNode(
    package="camera_driver",
    plugin="camera_driver::PipelineComponent",
    parameters=[{"pipeline_file": PathJoinSubstitution([
        FindPackageShare("camera_driver"), "config", "ros2_relay.yaml",
    ])}],
    extra_arguments=[{"use_intra_process_comms": True}],
)
```

## Display a CUDA callback's output

The CUDA display demo tints the NV12 chroma plane in place. GStreamer uploads the test pattern, downloads the edited frame, converts it to BGR, and displays it. The [pipeline YAML](examples/cuda_display/pipeline.yaml) defines those steps. The [C++ element](examples/cuda_display/demo.cpp) registers the tint callback.

On a machine with the DeepStream SDK, GStreamer CUDA support, and nvcc:

```bash
cmake -S . -B build -DCAMERA_DRIVER_WITH_CUDA=ON -DCAMERA_DRIVER_BUILD_CUDA_DEMO=ON
cmake --build build --target cuda_display_demo --parallel
./build/cuda_display_demo
```

## More pipelines

- [Display and MJPEG preview](config/debug_display.yaml)
- [Orbbec capture](config/orbbec_pipeline.yaml) and [inference in a second process](config/inference_pipeline.yaml)
- [CPU and GPU Docker Compose services](docker-compose.yml)
