#pragma once
#include "fha/fha_manifest.hpp"
#include <filesystem>

namespace chunkstore::fha {
// A replaceable local recovery/verification artifact, not an authoritative
// shared checkpoint. All IO and producer calls execute on the instance owner.
class LocalCheckpoint {
public:
    void directory(std::filesystem::path path) { path_ = std::move(path); }
    SnapshotDigest capture(const ControlCommand&, const std::function<void(const ShardJournal::SnapshotSink&)>&,
                           const ShardJournal::SnapshotSink& destination = {});
private:
    std::filesystem::path path_;
};
}
