#pragma once
#include "common/disk_capacity.hpp"
#include "common/metaspace_qos.hpp"

#include "common/chunk_owner.hpp"

#include "fserver/traffic_limiter.hpp"
#include "fserver/pg_inventory.hpp"
#include "fserver/chunk_state.hpp"
#include "fserver/sync_coalescer.hpp"

#include <cstdint>
#include <filesystem>
#include <memory>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>

namespace chunkstore {

// None acknowledges appended bytes in the kernel page cache, not on stable storage.
// Creation, Freeze/Seal, repair installation and namespace metadata still sync.
enum class AppendSync { Always, None };

struct ReplicaInfo {
    std::uint64_t length;
    std::uint64_t capacity;
    State state;
};

class RepairConflict : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

class RestoreConflict : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

struct AppendWindow {
    std::uint64_t offset;
    std::uint64_t capacity;
};

struct AppendGroupItem {
    std::span<const std::string_view> buffers;
    // Empty for a request that did not fit. Results are valid on return.
    std::optional<AppendResult> result;
};

class ChunkDeleted : public std::logic_error { public: using std::logic_error::logic_error; };

class ChunkFrozen : public std::logic_error {
public:
    using std::logic_error::logic_error;
};
class ChunkSealed : public std::logic_error {
public:
    using std::logic_error::logic_error;
};

class WriteUnavailable : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

class ChunkFull : public std::length_error {
public:
    using std::length_error::length_error;
};

class CapacityMismatch : public std::invalid_argument {
public:
    using std::invalid_argument::invalid_argument;
};

class LengthMismatch : public std::logic_error {
public:
    using std::logic_error::logic_error;
};

// Owns a Linux directory. IDs must be 32 lowercase hex digits (128 bits).
// Operations are thread-safe. Finish them before destroying the store.
class ChunkStore : public OwnerBound {
public:
    explicit ChunkStore(const std::filesystem::path& directory, std::uint64_t rate = TrafficLimiter::default_rate,
                        AppendSync append_sync = AppendSync::Always,
                        std::shared_ptr<TrafficLimiter> shared_traffic = {});
    // Binding changes require quiesced foreground callers; joins the collector.
    void bind_owner(ChunkOwner* owner);
    void stop_background();
    void collect_trash(std::uint64_t now_ns, std::stop_token stop = {});
    TrafficLimiter& traffic();
    PGInventory& inventory();
    ReplicaInfo inspect_chunk(std::string_view id, std::uint64_t epoch = 0);
    // Startup only; use one shared guard for stores on the same filesystem.
    void configure_capacity(std::shared_ptr<DiskCapacity> capacity) { capacity_ = std::move(capacity); }
    void configure_qos(std::shared_ptr<MetaspaceQoS> qos) { qos_ = std::move(qos); }
    void configure_group_sync(unsigned window_us, bool allow_syncfs = false);
    SyncCoalescer::Stats group_sync_stats() const;
    const std::shared_ptr<MetaspaceQoS>& qos() const noexcept { return qos_; }
    DiskCapacity::Status capacity_status() const { return capacity_ ? capacity_->status() : DiskCapacity::Status{}; }
    DiskCapacity::Reservation reserve_disk(std::uint64_t bytes) { return capacity_ ? capacity_->reserve(bytes) : DiskCapacity::Reservation{}; }
    ~ChunkStore();

    ChunkStore(const ChunkStore&) = delete;
    ChunkStore& operator=(const ChunkStore&) = delete;

    // Returned descriptors are owned by the caller.
    int open_snapshot(std::string_view id, ReplicaInfo& info, std::uint64_t epoch = 0, std::uint64_t recovery_token = 0,
                      bool require_closed = true);
    int open_repair_file(std::string_view id, std::uint64_t epoch = 0, std::uint64_t recovery_token = 0);
    void install_replica(std::string_view id, int fd, const ReplicaInfo& info, std::uint64_t epoch = 0, std::uint64_t recovery_token = 0, bool extend_only = false);

    State create_chunk(std::string_view id, std::uint64_t capacity, std::uint64_t epoch = 0);
    AppendResult append(std::string_view id, std::string_view data, std::uint64_t epoch = 0);
    // Appends contiguous buffers with the configured sync policy. Returns the whole range.
    AppendResult append_batch(std::string_view id, std::span<const std::string_view> buffers, std::uint64_t epoch = 0);
    AppendWindow append_window(std::string_view id, std::uint64_t epoch = 0);
    // Processes requests in order; Always syncs accepted bytes once before publication.
    void append_group(std::string_view id, std::span<AppendGroupItem> requests, std::uint64_t epoch = 0);
    // Sync the current file version without closing it, regardless of AppendSync.
    // A supplied expected_length must match exactly. Returns the durable length.
    std::uint64_t sync_chunk(std::string_view id, std::optional<std::uint64_t> expected_length = std::nullopt,
                             std::uint64_t epoch = 0);
    // Reads exactly output.size() bytes into the caller's buffer.
    State read_chunk(std::string_view id, std::uint64_t offset, std::span<char> output, std::uint64_t epoch = 0);
    std::string read_chunk(std::string_view id, std::uint64_t offset, std::size_t length, std::uint64_t epoch = 0);
    void retire_pg_chunks(std::uint32_t pg, std::uint64_t token, unsigned limit = 16);
    std::uint64_t delete_chunk(std::string_view id, std::uint64_t epoch = 0, bool permanent = false);
    State restore_chunk(std::string_view id, std::uint64_t deleted_at_ns, std::uint64_t epoch = 0);
    std::uint64_t freeze_chunk(std::string_view id);
    std::uint64_t freeze_chunk(std::string_view id, std::optional<std::uint64_t> expected_length, std::uint64_t epoch = 0);
    std::uint64_t seal_chunk(std::string_view id, std::uint64_t recovery_token,
                            std::optional<std::uint64_t> expected_length = std::nullopt);
    std::uint64_t seal_for_repair(std::string_view id, std::uint64_t epoch);

private:
    std::uint64_t trash_chunk(std::string_view id, std::uint64_t epoch, bool retired, bool permanent = false);
    std::uint64_t close_chunk(std::string_view id, std::optional<std::uint64_t> expected_length,
                              std::uint64_t epoch, std::uint64_t recovery_token, State state, bool online_repair = false);
    std::shared_ptr<DiskCapacity> capacity_;
    std::shared_ptr<MetaspaceQoS> qos_;
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

} // namespace chunkstore
