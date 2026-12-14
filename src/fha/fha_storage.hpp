#pragma once
#include "common/disk_capacity.hpp"

#include "common/chunk_owner.hpp"
#include "common/async.hpp"

#include <cstdint>
#include <filesystem>
#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>
#include <optional>
#include <functional>
#include <array>
#include <map>
#include <atomic>
#include <span>

namespace chunkstore::fha {
inline constexpr std::uint64_t max_chunk_bytes = 8ULL * 1024 * 1024;

using Error = ::chunkstore::StorageError;
class Conflict : public Error { public: using Error::Error; };
using Unavailable = ::chunkstore::StorageUnavailable;
// A local circuit-breaker rejection is not a failed fresh quorum observation.
class CoolingDown : public Unavailable { public: using Unavailable::Unavailable; };
class Corrupt : public Error { public: using Error::Error; };
// Forces the whole FHA operation to restart; never mix two PG epochs in a quorum.
class RouteChanged : public Error { public: using Error::Error; };
class NotFound : public Error { public: using Error::Error; };

struct PGState {
    std::uint64_t epoch = 0, token = 0; unsigned mode = 0;
    std::vector<std::string> endpoints;
    std::map<std::string, std::string> moved;
};
struct InventoryEntry { std::string id; std::uint64_t capacity, length; bool sealed, paxos; bool retired = false; };

struct View {
    std::uint64_t capacity = 0;
    bool sealed = false;
    std::string data;
};

struct RangeView {
    std::uint64_t capacity = 0, length = 0, offset = 0;
    bool sealed = false;
    std::string data;
};

struct Head {
    std::uint64_t capacity = 0;
    bool sealed = false;
    std::uint64_t length = 0;
};

// Completion callbacks only publish a signal. Request/response objects and
// destruction remain on the allocating FHA owner thread.
class CompletionSignal {
public:
    std::uint64_t generation() const { return sequence_.load(std::memory_order_acquire); }
    void notify() { sequence_.fetch_add(1, std::memory_order_release); sequence_.notify_one(); notification_.notify(); }
    void wait(std::uint64_t observed) { sequence_.wait(observed, std::memory_order_acquire); }
    async::Task<void> wait_async(std::uint64_t observed) {
        while (generation() == observed) co_await notification_;
    }
private:
    async::Notification notification_;
    std::atomic<std::uint64_t> sequence_{0};
};
class PendingWrite {
public:
    virtual ~PendingWrite() = default;
    virtual bool ready() const = 0;
    // After a timed-out finish(), optionally start one read-only confirmation
    // on the original position. Completion uses the same signal and finish().
    virtual bool confirm_timeout() { return false; }
    virtual void finish() = 0; // Owner only; throws exactly the synchronous write errors.
};

// Generic durable conditional append. Protocol records are opaque to storage.
// Implementations must never acknowledge volatile or partial records.
class Replica {
public:
    virtual ~Replica() = default;
    // Capture immutable configuration on the owner. Invoke on the background
    // thread to construct/destroy its own transport. Empty means legacy-only.
    using BackgroundFactory = std::function<std::shared_ptr<Replica>()>;
    virtual BackgroundFactory background_factory() const { return {}; }
    virtual void create(const std::string& id, std::uint64_t capacity) = 0;
    virtual void bind_root(const std::string&, const std::array<std::string, 5>&) {}
    virtual bool uniform_placement() const { return true; }
    virtual bool allocation_allowed(const std::string&) const { return true; }
    virtual void create_journal(const std::string& id, std::uint64_t capacity) { create(id, capacity); }
    virtual void create_paxos(const std::string& id, std::uint64_t capacity) { create(id, capacity); }
    virtual View read(const std::string& id) = 0;
    // Only after a quorum-published replacement checkpoint/generation.
    virtual void retire_journal(const std::string&) { throw Unavailable("journal GC unsupported"); }
    // Implementations may avoid fetching payloads. The default preserves
    // compatibility for in-memory/fault-injection replicas.
    virtual Head head(const std::string& id) {
        const auto snapshot = read(id);
        return {snapshot.capacity, snapshot.sealed, snapshot.data.size()};
    }
    virtual RangeView read_range(const std::string& id, std::uint64_t offset, std::uint64_t length) {
        auto value = read(id);
        return {value.capacity, value.data.size(), offset, value.sealed, offset < value.data.size() ? value.data.substr(offset, length) : std::string{}};
    }
    virtual void write(const std::string& id, std::uint64_t offset, std::string_view data, bool seal = false) = 0;
    // File/test replicas execute local primitives immediately on their owner.
    // Network replicas override these with real nonblocking RPC operations.
    virtual async::Task<void> create_async(std::string id, std::uint64_t capacity) { create(id, capacity); co_return; }
    virtual async::Task<void> create_journal_async(std::string id, std::uint64_t capacity) { create_journal(id, capacity); co_return; }
    virtual async::Task<void> create_paxos_async(std::string id, std::uint64_t capacity) { create_paxos(id, capacity); co_return; }
    virtual async::Task<View> read_async(std::string id) { co_return read(id); }
    virtual async::Task<Head> head_async(std::string id) { co_return head(id); }
    // One explicit recovery probe may bypass transport cooldown. It is not a
    // normal read retry and never supplies a vote without a successful RPC.
    virtual async::Task<Head> probe_head_async(std::string id) { co_return co_await head_async(std::move(id)); }
    virtual async::Task<View> probe_read_async(std::string id) { co_return co_await read_async(std::move(id)); }
    virtual async::Task<RangeView> read_range_async(std::string id, std::uint64_t offset, std::uint64_t length) { co_return read_range(id, offset, length); }
    virtual async::Task<void> write_async(std::string id, std::uint64_t offset, std::string data, bool seal = false) { write(id, offset, data, seal); co_return; }
    virtual async::Task<void> retire_journal_async(std::string id) { retire_journal(id); co_return; }
    virtual std::unique_ptr<PendingWrite> begin_write(const std::string& id, std::uint64_t offset,
                                                     std::string_view data, bool seal, CompletionSignal&) {
        write(id, offset, data, seal); return {}; // Synchronous implementations already completed.
    }
    // Only journal data uses an offset-ordered pipeline. Paxos retains CAS.
    virtual std::unique_ptr<PendingWrite> begin_append(const std::string& id, std::uint64_t offset,
                                                      std::string_view data, CompletionSignal& signal) {
        return begin_write(id, offset, data, false, signal);
    }
    // Same durable conditional append, with a separate background RPC budget.
    // A timeout remains an uncertain write; callers must never publish its
    // staging checkpoint without a durable quorum and sealed verification.
    virtual std::unique_ptr<PendingWrite> begin_checkpoint_write(const std::string& id, std::uint64_t offset,
                                                                std::string_view data, CompletionSignal& signal) {
        return begin_write(id, offset, data, false, signal);
    }
};

class FileReplica final : public Replica, public OwnerBound {
public:
    // In-memory striping only; independent of persisted PG placement.
    static constexpr std::size_t metadata_bucket_count = 64;
    static std::size_t metadata_bucket(std::string_view id) noexcept;
    // pg_layout is used by FServer; flat mode remains for local replicas/tools.
    explicit FileReplica(const std::filesystem::path& directory, bool pg_layout = false);
    // Startup only; use one shared guard for stores on the same filesystem.
    void configure_capacity(std::shared_ptr<DiskCapacity> capacity);
    DiskCapacity::Status capacity_status() const;
    DiskCapacity::Reservation reserve_disk(std::uint64_t bytes);
    ~FileReplica() override;
    FileReplica(const FileReplica&) = delete;
    FileReplica& operator=(const FileReplica&) = delete;
    void create(const std::string& id, std::uint64_t capacity) override;
    void create_journal(const std::string& id, std::uint64_t capacity) override;
    void create_paxos(const std::string& id, std::uint64_t capacity) override;
    View read(const std::string& id) override;
    void retire_journal(const std::string&) override;
    bool journal_retired(const std::string&);
    // Bounded background work; persistent tombstones prevent repair resurrection.
    unsigned collect_trash(std::uint64_t now_seconds, unsigned budget = 16,
                           const std::function<bool(std::uint64_t)>& admit = {});
    Head head(const std::string& id) override;
    RangeView read_range(const std::string&, std::uint64_t offset, std::uint64_t length) override;
    void write(const std::string& id, std::uint64_t offset, std::string_view data, bool seal = false) override;
    struct Append { std::uint64_t offset; std::string_view data; };
    // Owner-only, consecutive journal requests. One sync, individual physical
    // records for exact retries; publish no new logical length before sync.
    void append_batch(const std::string& id, std::span<const Append> requests);
    // Only framed FHA journals are indexed. FHP1 Paxos roots and unknown
    // formats are deliberately excluded, including from repair installation.
    std::vector<std::pair<std::string, Head>> journals(std::uint32_t pg, const std::string& after, unsigned limit);
    std::optional<Head> journal_head(const std::string& id);
    View journal_snapshot(const std::string& id);
    std::uint64_t seal_journal(const std::string& id);
    void install_journal(const std::string& id, std::uint64_t capacity, std::string_view bytes);
    PGState pg_state(std::uint32_t pg);
    void fence_pg(std::uint32_t pg, std::uint64_t expected, std::uint64_t token, unsigned mode, const std::vector<std::string>& endpoints = {}, const std::map<std::string, std::string>& moved = {});
    // Callbacks may re-enter operations for this Chunk and inspect its PG.
    // They must not access another Chunk or upgrade to fence_pg().
    void access(const std::string& id, std::uint64_t epoch, bool mutation, const std::function<void()>& operation, bool allocation = false);
    void recovery_access(const std::string& id, std::uint64_t token, const std::function<void()>& operation);
    std::vector<InventoryEntry> inventory(std::uint32_t pg, const std::string& after, unsigned limit);
    // Caller supplies a validated, canonical terminal certificate under a PG fence.
    void install_terminal(const std::string& id, std::uint64_t capacity, std::string_view bytes);
    View repair_snapshot(const std::string& id, bool terminal);


private:
    void install_closed(const std::string&, std::uint64_t, std::string_view, bool terminal);
    enum class FileKind { Raw, Journal, Paxos };
    void create_impl(const std::string& id, std::uint64_t capacity, FileKind kind);
    struct Impl;
    std::unique_ptr<Impl> impl_;
};
} // namespace chunkstore::fha
