#pragma once
#include "fmeta.pb.h"
#include <deque>
#include <memory>
#include <optional>
#include <string>

namespace chunkstore::config_sync {
namespace wire = ::fstore::meta::v1;
namespace master = ::fstore::master::v1;
struct Image {
    master::ConfigurationSnapshot snapshot;
    std::string bytes;
    std::uint32_t checksum;
    explicit Image(master::ConfigurationSnapshot value);
};
// Bounded owner-thread history; endpoints retain weak references, never pin a
// private 8 MiB snapshot indefinitely when they disconnect.
class History {
public:
    explicit History(std::size_t max_images = 16, std::size_t max_bytes = 64 * 1024 * 1024);
    std::shared_ptr<const Image> remember(master::ConfigurationSnapshot value);
private:
    std::deque<std::shared_ptr<const Image>> images_;
    std::size_t bytes_ = 0, max_images_, max_bytes_;
};
std::optional<wire::ConfigurationDelta> difference(const Image& base, const Image& target);
master::ConfigurationSnapshot apply(const Image& base, const wire::ConfigurationDelta& delta);
wire::PushConfigurationRequest prepare(const Image& target, const Image* base,
                                       bool supports_delta, const master::ListResponse& observations);
bool acknowledged(const Image& target, const wire::MetaStatus& response);
}
