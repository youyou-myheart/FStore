#pragma once
#include "common/async.hpp"
#include "common/async_mutex.hpp"
#include <functional>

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
    async::Task<std::uint64_t> PutAsync(std::string key, std::string value);
    async::Task<std::uint64_t> DeleteAsync(std::string key);
    // Snapshots the batch before returning; no borrowed batch survives suspension.
    async::Task<std::uint64_t> WriteAsync(const WriteBatch& batch);
    // Replace one Put value using the actual next LSN, under the row locks and
    // submission turn. Used by idempotent receipts; the callback owns inputs.
    async::Task<std::uint64_t> WriteStampedAsync(const WriteBatch& batch, std::string key,
                                               std::function<std::string(std::uint64_t)> value);
    async::Task<std::optional<std::string>> GetAsync(std::string key, ReadOptions options = {});
    struct ScanResult { std::vector<Entry> entries; bool has_more; };
    async::Task<ScanResult> ScanAsync(std::string prefix, std::optional<std::string> start_after,
                                    std::size_t limit, ReadOptions options = {}, std::optional<std::string> start = {},
                                    std::optional<std::string> end = {}, bool reverse = false);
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
    async::Task<void> CheckpointAsync();
    State GetState() const;
    void ConfigureWatch(fha::WatchPolicy policy);
    struct WatchBatch { std::uint64_t revision; std::vector<fha::KvMutation> mutations; std::vector<std::uint32_t> indexes; };
    struct WatchPage { std::uint64_t revision = 0, compacted = 0, next_revision = 0; bool more = false; std::vector<WatchBatch> batches; };
    WatchPage Watch(std::string_view prefix, std::uint64_t from_revision, std::size_t limit = 64, std::size_t max_bytes = 4*1024*1024);

private:
    void CheckOwner() const;
    std::optional<fha::ReadTerm> PrepareRead(ReadOptions options);
    async::Task<std::uint64_t> SubmitAsync(std::vector<fha::KvMutation> entries, std::string stamp_key = {},
                                         std::function<std::string(std::uint64_t)> stamp = {});
    fha::Instance& instance_;
    const std::thread::id owner_ = std::this_thread::get_id();
    async::RowLocks rows_;
    std::optional<fha::WatchPolicy> watch_;
};
} // namespace chunkstore::kv
