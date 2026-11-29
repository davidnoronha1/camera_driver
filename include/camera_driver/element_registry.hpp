#pragma once

#include "pipeline/pipeline_element.hpp"
#include <functional>
#include <memory>
#include <stdexcept>
#include <string>
#include <unordered_map>
#include <yaml-cpp/yaml.h>

namespace camera_driver {

using ElementFactory = std::function<std::shared_ptr<PipelineElement>(const YAML::Node&)>;

class ElementRegistry {
public:
    using ScopedFactory = std::function<std::shared_ptr<PipelineElement>(const YAML::Node&, const ElementRegistry&)>;

    static ElementRegistry& instance() {
        static ElementRegistry reg;
        return reg;
    }

    void registerElement(const std::string& type_name, ElementFactory factory) {
        registerElement(type_name, [factory = std::move(factory)](const YAML::Node& cfg, const ElementRegistry&) {
            return factory(cfg);
        });
    }

    void registerElement(const std::string& type_name, ScopedFactory factory) {
        factories_[type_name] = std::move(factory);
    }

    std::shared_ptr<PipelineElement> create(const std::string& type, const YAML::Node& cfg) const;

private:
    std::unordered_map<std::string, ScopedFactory> factories_;
};

} // namespace camera_driver

// Registers a PipelineElement subclass with the ElementRegistry at static init time.
// Place this macro in the element's .cpp file.
// Uses variadic args so lambda bodies with commas inside {} are captured correctly.
#define REGISTER_PIPELINE_ELEMENT(TypeName, ...)                              \
    static bool _cd_reg_##TypeName = []() {                                   \
        ::camera_driver::ElementRegistry::instance().registerElement(          \
            #TypeName, __VA_ARGS__);                                           \
        return true;                                                           \
    }()
