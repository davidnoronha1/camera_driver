cmake_minimum_required(VERSION 3.17)
project(invert_gray LANGUAGES C)
include(../../cmake/CameraDriverFramePlugin.cmake)
camera_driver_add_frame_plugin(InvertGray invert_gray.c)
