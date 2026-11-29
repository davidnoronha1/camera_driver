#pragma once

#include "frame_plugin.hpp"
#include <opencv2/core.hpp>

namespace camera_driver {

// OpenCV's external-storage constructor takes void* even for input arrays.
// Both views borrow storage. Use the input view only as an OpenCV InputArray.
inline const cv::Mat asMat(const FramePlane<const std::uint8_t>& plane) {
    return {plane.height, plane.width, CV_8UC(plane.bytes_per_pixel),
            const_cast<std::uint8_t*>(plane.data), static_cast<size_t>(plane.stride)};
}

inline cv::Mat asMat(const FramePlane<std::uint8_t>& plane) {
    return {plane.height, plane.width, CV_8UC(plane.bytes_per_pixel),
            plane.data, static_cast<size_t>(plane.stride)};
}

} // namespace camera_driver
