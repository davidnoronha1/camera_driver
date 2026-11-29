#include "camera_driver/lflogger.hpp"
#include "camera_driver/pipelines/yaml_pipeline.hpp"
#include <csignal>
#include <gst/gst.h>
#include <iostream>
#include <memory>
#include <string>

static std::shared_ptr<camera_driver::Pipeline> g_pipeline;

static void signalHandler(int /*sig*/) {
    if (g_pipeline) g_pipeline->stop();
}

int main(int argc, char* argv[]) {
    gst_init(&argc, &argv);

    LockFreeLogger::getInstance().initialize(
        std::make_unique<ConsoleAndFileLogWriter>(), QueueMode::THREADED);

    const char* config = argc >= 2 ? argv[1] : nullptr;
#ifdef CAMERA_DRIVER_DEFAULT_CONFIG
    if (!config) config = CAMERA_DRIVER_DEFAULT_CONFIG;
#endif
    if (!config) {
        std::cerr << "Usage: " << argv[0] << " <pipeline_config.yaml>\n";
        return 1;
    }

    std::signal(SIGINT,  signalHandler);
    std::signal(SIGTERM, signalHandler);

    try {
        g_pipeline = camera_driver::YAMLPipeline::fromFile(config);
        g_pipeline->build();
        g_pipeline->run();
    } catch (const std::exception& e) {
        LockFreeLogger::getInstance().error("main", std::string("Fatal: ") + e.what());
        LockFreeLogger::getInstance().shutdown();
        return 1;
    }

    LockFreeLogger::getInstance().shutdown();
    return g_pipeline->failed() ? 1 : 0;
}
