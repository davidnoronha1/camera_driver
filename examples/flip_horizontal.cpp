#include <camera_driver/opencv_frame.hpp>

using namespace camera_driver;

void flipHorizontal(InputFrame input, OutputFrame output) {
    for (size_t i = 0; i < input.planes.size(); ++i) {
        cv::flip(asMat(input.planes[i]), asMat(output.planes[i]), 1);
    }
}

CAMERA_DRIVER_FRAME_FILTER(FlipHorizontal, flipHorizontal);
