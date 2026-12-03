#pragma once

#include "fha/fha_fsm.hpp"
#include "fha/fha_lease.hpp"

namespace chunkstore::fha { class Instance; }
namespace chunkstore::kv {

using Error = fha::Error;
using Conflict = fha::Conflict;
using Unavailable = fha::Unavailable;
using Corrupt = fha::Corrupt;
using Entry = fha::SetEntry;
enum class ReadConsistency { Linearizable, Local };
struct ReadOptions {
    ReadConsistency consistency = ReadConsistency::Linearizable;
    std::size_t scan_max_bytes = SIZE_MAX; // Scan only; always permits one row for progress.
};
struct State {
    bool leader = false; // Diagnostic role; not authorization for a strong read.
    std::uint64_t last_applied = 0;
};

// Owner-thread batch. Same-key operations execute in order, last one wins.
// Returned data and batches must be released on their allocating owner thread.
class WriteBatch {
public:
    WriteBatch() = default;
    ~WriteBatch();
    WriteBatch(const WriteBatch&) = delete;
    WriteBatch& operator=(const WriteBatch&) = delete;
    void Put(std::string_view key, std::string_view value);
    void Delete(std::string_view key);
    void Clear();
    std::size_t Count() const;
    bool Empty() const { return Count() == 0; }
    bool Contains(std::string_view key) const;
private:
    friend class DB;
    void CheckOwner() const;
    void Add(fha::KvOperation operation, std::string_view key, std::string_view value);
    const std::thread::id owner_ = std::this_thread::get_id();
    std::vector<fha::KvMutation> entries_;
    std::size_t encoded_bytes_ = 13; // Lower bound; ordered operations add a tag byte.
};

// One DB per business shard, backed by an FHA instance, constructed/called/destroyed on the same OS owner.
// FHA instance lifetime and elections are managed externally; it must outlive this DB.
// Writes return an LSN only after quorum durability AND FSM apply. Errors use
// fha exceptions (invalid arguments use std::invalid_argument). No automatic
// write retry: a failed/ambiguous operation may be adopted during recovery.
class DB {
public:
    explicit DB(fha::Instance& instance);
    ~DB();
    DB(const DB&) = delete;
    DB& operator=(const DB&) = delete;
    std::uint64_t Put(std::string_view key, std::string_view value);
    std::uint64_t Delete(std::string_view key);
    std::uint64_t Write(const WriteBatch& batch);
    std::optional<std::string> Get(std::string_view key, ReadOptions options = {});
    std::vector<Entry> Scan(std::string_view prefix, std::optional<std::string_view> start_after,
                            std::size_t limit, ReadOptions options = {}, bool* has_more = nullptr);
    // Blob reads check once before touching the owner-thread FSM. KV reads
    // validate the returned term again before publishing their result.
    fha::ReadTerm CheckReadLease();
    void ValidateReadLease(fha::ReadTerm term);
    // Compatibility name: now only checks the local lease, never writes IO.
    void ReadBarrier();
    void Checkpoint();
    State GetState() const;
private:
    void CheckOwner() const;
    std::optional<fha::ReadTerm> PrepareRead(ReadOptions options);
    fha::Instance& instance_;
    const std::thread::id owner_ = std::this_thread::get_id();
};
} // namespace chunkstore::kv
