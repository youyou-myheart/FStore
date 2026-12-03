#pragma once

#include "fha/fha_storage.hpp"
#include "fha/fha_membership.hpp"

#include <memory>
#include <optional>
#include <string>
#include <vector>

namespace chunkstore::fha {
// Produce an immutable transfer archive from certified chosen records. Input
// must come from a fenced read quorum; accepted-only tails are never archived.
View terminal_root_archive(const std::string& id, const std::vector<View>& copies);
void validate_terminal_root(const std::string& id, const View& value);

struct RootEntry {
    std::uint64_t slot = 0;
    std::string manifest_id;
    std::optional<MembershipChange> transfer = std::nullopt;
    bool operator==(const RootEntry&) const = default;
};

// A five-acceptor Paxos root. Values are ManifestChunk IDs or a terminal
// membership transfer. Promise/accept are opaque records written through Replica's
// ordinary conditional-append interface; there are no protocol-specific RPCs.
//
// Slots start at zero. A proposal either chooses the supplied manifest or adopts
// an already accepted manifest. Callers must check the returned ID before acting
// as leader, then fence/recover the predecessor's manifest and log chunks.
// Membership of THIS file never changes. A terminal transfer fences all future
// slots and redirects recovery to a separately allocated root.
class PaxosRoot {
public:
    PaxosRoot(std::vector<std::shared_ptr<Replica>> replicas, std::string root_id,
              std::string proposer_id, std::uint64_t capacity = max_chunk_bytes);
    ~PaxosRoot();
    PaxosRoot(const PaxosRoot&) = delete;
    PaxosRoot& operator=(const PaxosRoot&) = delete;

    // Stable identities corresponding to replicas, configured once before use.
    // Required for transfers, including recovery of a partially accepted one.
    // Certificates use the descriptor's old_members order, never local order.
    void configure_membership(std::array<std::string, 5> members);

    // Explicit initialization only: all five voters must be reachable and their
    // roots absent/empty. Ordinary operations never recreate missing history.
    // A partially completed empty bootstrap can be retried; used roots reject.
    void bootstrap();

    // Stage a uniquely allocated transfer destination without electing it.
    // Requires three guarded files, tolerates unavailable voters, and relies
    // on create_paxos to reject recreation of ANY lost voting history. Only
    // the chosen old-root redirect authorizes subsequent proposals here.
    void prepare_transfer(const MembershipChange& change);

    // Read-only follower observation: requires a read quorum and a contiguous
    // prefix of validated chosen markers. An accepted but uncertified tail is
    // ambiguous and raises Conflict instead of renewing an obsolete leader.
    // Never creates files, changes ballots, learns markers or repairs records.
    std::optional<RootEntry> observe();

    // Resolve all observed accepted slots, preserving any possibly chosen value.
    // A prepare-only slot is not filled with a fabricated manifest. This is a
    // recovery operation (it may write), not a stale single-replica lookup.
    std::optional<RootEntry> recover();
    // Recover the first entry to validate a transfer destination's origin.
    std::optional<RootEntry> origin();
    // Recover the preceding prefix before opening the next slot. Existing slots
    // return their recovered chosen entry; gaps are rejected. Each replica's
    // Accept CAS offset is fixed by its acknowledged Prepare end, never by a
    // fresh read before Accept. A failed round starts a new Prepare/ballot.
    RootEntry propose(std::uint64_t slot, const std::string& manifest_id);
    // All old members receive Prepare/Chosen; those acknowledging Prepare also
    // receive Accept (including excluded voters). Completion needs three
    // eligible retained Accept acknowledgements, including during recovery.
    // A failed call may already have accepted/chosen the value: retry the same
    // immutable change. Returns an ordinary entry if a competing election won.
    RootEntry change_member(std::uint64_t slot, const MembershipChange& change);

private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};
} // namespace chunkstore::fha
