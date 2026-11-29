#include "camera_driver/elements/mkv_playback_element.hpp"
#include "camera_driver/elements/mkv_recorder_element.hpp"
#include "camera_driver/elements/gst_element.hpp"
#include "camera_driver/metadata/metadata_io.hpp"
#include "camera_driver/pipeline/pipeline.hpp"
#include <filesystem>
#include <stdexcept>

using namespace camera_driver;

void check(bool ok, const char* message) {
    if (!ok) throw std::runtime_error(message);
}

int main(int argc, char** argv) {
    gst_init(&argc, &argv);
    gchar* tmp = g_dir_make_tmp("camera-driver-mkv-XXXXXX", nullptr);
    check(tmp, "Could not create test directory");
    std::filesystem::path directory(tmp);
    g_free(tmp);
    const auto file = (directory / "test recording.mkv").string();
    const std::string camera = "calibration: {image_width: 64, camera_name: left}\npose: {frame_id: base}\nserial: 0123\n";
    const std::string binary("\0\xff\n", 3);
    for (const bool live : {false, true}) {
        Pipeline record;
        record.add(std::make_shared<camera_driver::GstElement>("videotestsrc", live ? "is-live=true" : "num-buffers=3"));
        auto sink = std::make_shared<MkvRecorderElement>(file);
        record.add(sink);
        record.scratchpad()->set(Scratchpad::kCameraMetadataKey, camera);
        record.build();
        record.start();
        if (live) {
            auto* file_sink = record.getGstElement(sink->name() + "_sink");
            auto state = gst_element_get_state(file_sink, nullptr, nullptr, 3 * GST_SECOND);
            gst_object_unref(file_sink);
            check(state == GST_STATE_CHANGE_SUCCESS, "Live sink failed to preroll");
            record.scratchpad()->set("sensor payload", binary);
            record.scratchpad()->set("empty", "");
            record.stop();
        }
        while (record.tick()) g_usleep(1000);
        check(!record.failed(), "Recording failed");
        Pipeline playback;
        playback.add(std::make_shared<MkvPlaybackElement>(file));
        playback.add(std::make_shared<camera_driver::GstElement>("fakesink", "sync=false"));
        playback.build();
        check(playback.scratchpad()->snapshot() == record.scratchpad()->snapshot(), "Recording metadata changed");
        auto metadata = metadata_io::readMetadataFromFile(file);
        check(metadata && metadata->calibration && metadata->calibration->width == 64 &&
              metadata->pose && metadata->pose->frame_id == "base", "Typed camera metadata missing");
        playback.run();
        check(!playback.failed(), "Playback failed");
    }
    std::filesystem::remove_all(directory);
}
