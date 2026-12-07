#pragma once

#include "chunk.pb.h"
#include "fserver/chunk_store.hpp"
#include "fha/fha_storage.hpp"
#include "common/rpc/chunk_wire_state.hpp"

#include <butil/iobuf.h>
#include <butil/files/scoped_file.h>
#include <chrono>
#include <condition_variable>
#include <mutex>
#include <thread>

namespace chunkstore {

std::uint32_t repair_block_size(const TrafficLimiter& limiter);
TrafficLane copy_lane(rpc::v1::CopyPriority priority);

// Independent receiver slots keep other priorities available during a transfer.
class RepairReceiver {
public:
    explicit RepairReceiver(ChunkStore& store, fha::FileReplica* metadata = nullptr,
                            std::chrono::milliseconds idle_timeout = std::chrono::seconds(60));
    ~RepairReceiver();
    void stop(); // drain cleanup/partial transfers while owners are still alive
    void discard(std::string_view id);
    std::uint64_t receive(const rpc::v1::RepairBlock& block, butil::IOBuf data);
private:
    OwnerBound& owner(bool metadata);
    struct Transfer {
        explicit Transfer(const rpc::v1::RepairBlock& block)
            : id(block.chunk_id()), token(block.transfer_id()),
              info{block.total_length(), block.capacity(), detail::wire_state(block)},
              epoch(block.pg_epoch()), recovery_token(block.recovery_token()), metadata(block.metadata()), extend_only(block.extend_only()), terminal(block.terminal_root()) {}

        std::string id;
        std::string token;
        ReplicaInfo info;
        std::uint64_t epoch, recovery_token;
        bool metadata, extend_only, terminal;
        butil::ScopedFD file;
        bool busy = false; // pins this slot while its worker performs I/O
        std::uint64_t next = 0;
        std::chrono::steady_clock::time_point deadline;
    };
    const std::chrono::milliseconds idle_timeout_;
    ChunkStore& store_;
    fha::FileReplica* metadata_;
    std::mutex mutex_;
    std::condition_variable_any changed_;
    std::array<std::optional<Transfer>, 3> transfers_;
    std::jthread cleanup_;
};

void push_pg(ChunkStore& store, const rpc::v1::RepairPGRequest& request, rpc::v1::RepairPGResponse& response);
void seal_pg(ChunkStore& store, const rpc::v1::SealPGRequest& request, rpc::v1::PGInventoryResponse& response);

void push_replica(ChunkStore& store, const rpc::v1::RepairRequest& request,
                  rpc::v1::RepairResponse& response, fha::FileReplica* metadata = nullptr);
}
