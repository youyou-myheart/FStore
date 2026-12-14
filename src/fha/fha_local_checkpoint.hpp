#pragma once
#include "fha/fha_manifest.hpp"
#include <filesystem>

namespace chunkstore::fha {
// A replaceable local recovery/verification artifact, not an authoritative
// shared checkpoint. IO and producer calls execute on the caller (background owner for online KV snapshots).
class LocalCheckpoint {
public:
    const std::filesystem::path& directory() const { return path_; }
    void directory(std::filesystem::path path) { path_ = std::move(path); }
    SnapshotDigest capture(const ControlCommand&, const std::function<void(const ShardJournal::SnapshotSink&)>&,
                           const ShardJournal::SnapshotSink& destination = {},
                           const std::function<void()>& maintenance = {});
private:
    std::filesystem::path path_;
};
}
