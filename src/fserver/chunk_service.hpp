#pragma once

#include "chunk.pb.h"
#include <chrono>
#include <memory>

namespace chunkstore {
class ChunkStore;
namespace fha { class FileReplica; }
struct WorkerPolling {
    std::chrono::microseconds budget{}; // zero sleeps, max polls continuously
    unsigned workers = 0;
};
// Stop/Join the RPC server before destroying the service. Each Chunk ID hashes
// to one OS worker for this service's entire lifetime (including idle periods).
std::unique_ptr<rpc::v1::ChunkService> make_chunk_service(ChunkStore&, unsigned workers,
    unsigned concurrency, WorkerPolling polling = {}, fha::FileReplica* metadata = nullptr);
}
