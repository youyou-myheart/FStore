#pragma once

#include "fha/fha_storage.hpp"

#include <memory>
#include <optional>
#include <string>
#include <vector>

namespace chunkstore::fha {
struct RootEntry {
    std::uint64_t slot = 0;
    std::string manifest_id;
    bool operator==(const RootEntry&) const = default;
};

// A fixed five-acceptor Paxos root. The only chosen application value is a
// ManifestChunk ID. Promise/accept are opaque records written through Replica's
// ordinary conditional-append interface; there are no protocol-specific RPCs.
//
// Slots start at zero. A proposal either chooses the supplied manifest or adopts
// an already accepted manifest. Callers must check the returned ID before acting
// as leader, then fence/recover the predecessor's manifest and log chunks.
// Membership is fixed: replacing an acceptor or losing its durable history
// requires a separate consensus reconfiguration procedure.
class PaxosRoot {
public:
    PaxosRoot(std::vector<std::shared_ptr<Replica>> replicas, std::string root_id,
              std::string proposer_id, std::uint64_t capacity = max_chunk_bytes);
    ~PaxosRoot();
    PaxosRoot(const PaxosRoot&) = delete;
    PaxosRoot& operator=(const PaxosRoot&) = delete;

    // Explicit initialization only: all five voters must be reachable and their
    // roots absent/empty. Ordinary operations never recreate missing history.
    // A partially completed empty bootstrap can be retried; used roots reject.
    void bootstrap();

    // Read-only follower observation: requires a read quorum and a contiguous
    // prefix of validated chosen markers. An accepted but uncertified tail is
    // ambiguous and raises Conflict instead of renewing an obsolete leader.
    // Never creates files, changes ballots, learns markers or repairs records.
    std::optional<RootEntry> observe();

    // Resolve all observed accepted slots, preserving any possibly chosen value.
    // A prepare-only slot is not filled with a fabricated manifest. This is a
    // recovery operation (it may write), not a stale single-replica lookup.
    std::optional<RootEntry> recover();
    // Recover the preceding prefix before opening the next slot. Existing slots
    // return their recovered chosen entry; gaps are rejected.
    RootEntry propose(std::uint64_t slot, const std::string& manifest_id);

private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};
} // namespace chunkstore::fha
