#pragma once
#include "fmaster.pb.h"
#include "fserver/chunk_store.hpp"
#include <memory>

namespace chunkstore {
namespace fha { class FileReplica; }
// Control-plane only. Each Volume serves the existing data protocol on its own
// endpoint; requests still go directly to a fixed Chunk owner, without routing locks.
class VolumeManager {
public:
    VolumeManager(const std::filesystem::path& primary, std::string endpoint,
                  ChunkStore&, fha::FileReplica&, std::shared_ptr<DiskCapacity>,
                  std::shared_ptr<TrafficLimiter>, DiskCapacity::Options, AppendSync);
    ~VolumeManager();
    void heartbeat(const ::fstore::master::v1::ServerHeartbeatRequest&,
                   ::fstore::master::v1::HeartbeatReport&);
private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};
void capacity_report(const DiskCapacity::Status&, ::fstore::master::v1::StorageCapacity&);
}
