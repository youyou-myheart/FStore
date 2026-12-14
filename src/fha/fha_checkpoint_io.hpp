#pragma once
#include <cstddef>
#include <functional>

namespace chunkstore::fha {
// Background checkpoint traffic only. Normal log/Paxos writes never enter
// this scheduler. Buffers and completions remain on their original OS owner.
class CheckpointIo {
public:
    static constexpr std::size_t write_bytes = 128 * 1024;
    static constexpr std::size_t local_sync_bytes = 512 * 1024;
    static constexpr unsigned max_writes = 2;
    static constexpr std::size_t bytes_per_second = 256 * 1024 * 1024;
    static void admit(std::size_t bytes, const std::function<void()>& maintenance = {});
    static bool try_acquire();
    static void release();
    static void pause(const std::function<void()>& maintenance = {});
};
}
