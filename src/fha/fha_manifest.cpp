#include <cstdio>
#include "fha/fha_manifest.hpp"
#include "fha/fha_checkpoint_io.hpp"
#include "common/async_mutex.hpp"

#include <algorithm>
#include <array>
#include <limits>
#include <set>
#include <utility>
#include <deque>
#include <butil/crc32c.h>

namespace chunkstore::fha {
namespace {
constexpr unsigned quorum = 3;
constexpr unsigned max_parent_depth = 64;
constexpr std::string_view frame_magic = "FJM1";
using Kind = JournalOperation;

void replicas_valid(const std::vector<std::shared_ptr<Replica>>& replicas) {
    std::set<const Replica*> seen;
    if (replicas.size() != 5) throw std::invalid_argument("FHA journal requires exactly five replicas");
    for (const auto& replica : replicas) if (!replica || !seen.insert(replica.get()).second) {
        throw std::invalid_argument("FHA journal replicas must be distinct and nonnull");
    }
}
void id_valid(std::string_view id) {
    if (id.empty() || id.size() > 96 || id == "." || id == ".." ||
        id.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_.-") != id.npos) {
        throw std::invalid_argument("manifest ID must be 1..96 safe ASCII characters");
    }
}
std::uint32_t crc32(std::string_view bytes) {
    static constexpr auto table = [] {
        std::array<std::uint32_t, 256> result{};
        for (unsigned i = 0; i < result.size(); ++i) {
            auto value = static_cast<std::uint32_t>(i);
            for (unsigned bit = 0; bit < 8; ++bit) value = (value >> 1) ^ (0xedb88320U & (0U - (value & 1U)));
            result[i] = value;
        }
        return result;
    }();
    std::uint32_t value = ~0U;
    for (const unsigned char byte : bytes) value = (value >> 8) ^ table[(value ^ byte) & 255];
    return ~value;
}

void u32(std::string& output, std::uint32_t value) {
    for (int shift = 24; shift >= 0; shift -= 8) output.push_back(static_cast<char>(value >> shift));
}
void u64(std::string& output, std::uint64_t value) {
    for (int shift = 56; shift >= 0; shift -= 8) output.push_back(static_cast<char>(value >> shift));
}
std::uint32_t take32(std::string_view& input) {
    if (input.size() < 4) throw Corrupt("short journal integer");
    std::uint32_t value = 0;
    for (unsigned i = 0; i < 4; ++i) value = (value << 8) | static_cast<unsigned char>(input[i]);
    input.remove_prefix(4); return value;
}
std::uint64_t take64(std::string_view& input) {
    if (input.size() < 8) throw Corrupt("short journal LSN");
    std::uint64_t value = 0;
    for (unsigned i = 0; i < 8; ++i) value = (value << 8) | static_cast<unsigned char>(input[i]);
    input.remove_prefix(8); return value;
}
std::string frame(Kind kind, std::string_view payload) {
    if (payload.size() > max_chunk_bytes - 13) throw std::invalid_argument("journal record exceeds metadata Chunk capacity");
    std::string result(frame_magic);
    result.push_back(static_cast<char>(kind)); u32(result, static_cast<std::uint32_t>(payload.size()));
    result.append(payload); u32(result, crc32(result)); return result;
}
struct Record { Kind kind; std::string_view payload; };
std::vector<Record> parse(std::string_view bytes) {
    std::vector<Record> result;
    while (!bytes.empty()) {
        if (bytes.size() < 13 || !bytes.starts_with(frame_magic)) throw Corrupt("invalid journal framing");
        const auto kind = static_cast<Kind>(static_cast<unsigned char>(bytes[4]));
        auto size_bytes = bytes.substr(5); const auto size = take32(size_bytes);
        if (size > bytes.size() - 13) throw Corrupt("incomplete logical journal record");
        auto checksum_bytes = bytes.substr(9 + size); const auto expected = take32(checksum_bytes);
        if (crc32(bytes.substr(0, 9 + size)) != expected) throw Corrupt("journal checksum mismatch");
        result.push_back({kind, bytes.substr(9, size)}); bytes.remove_prefix(13 + size);
    }
    return result;
}
std::string reference(Kind kind, std::uint64_t lsn, std::string_view id) {
    std::string payload; u64(payload, lsn); payload.append(id); return frame(kind, payload);
}
std::pair<std::uint64_t, std::string> decode_reference(std::string_view payload) {
    const auto lsn = take64(payload);
    if (payload.empty() || payload.size() > 128 || payload.find_first_not_of(
        "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_.-") != payload.npos || payload == "." || payload == "..") {
        throw Corrupt("invalid journal Chunk reference");
    }
    return {lsn, std::string(payload)};
}

// Transport LSN includes every record, including idle heartbeats. Apply LSN
// retains the public FSM/KV revision sequence (user commands only). Both commit
// frontiers describe a previously quorum-durable contiguous prefix.
struct Watermark {
    std::uint64_t lsn, commit_lsn, apply_lsn, commit_apply_lsn;
};
bool explicit_commit(Kind kind) { return kind == Kind::UserCommandV2 || kind == Kind::HeartbeatV2; }
bool pipelined_header(Kind kind) { return kind == Kind::HeaderV5 || kind == Kind::HeaderV6; }
Watermark watermark(const Record& record) {
    auto payload = record.payload;
    Watermark value{take64(payload), take64(payload), take64(payload), take64(payload)};
    if (!value.lsn || value.commit_lsn >= value.lsn || value.commit_apply_lsn > value.apply_lsn ||
        (record.kind == Kind::UserCommandV2 && value.commit_apply_lsn == value.apply_lsn) ||
        (record.kind == Kind::HeartbeatV2 && !payload.empty())) throw Corrupt("invalid explicit log commit watermark");
    return value;
}
std::string log_record(Kind kind, Watermark w, std::string_view command = {}) {
    std::string payload; payload.reserve(32 + command.size());
    u64(payload, w.lsn); u64(payload, w.commit_lsn); u64(payload, w.apply_lsn); u64(payload, w.commit_apply_lsn);
    payload.append(command); return frame(kind, payload);
}
std::string_view user_payload(const Record& record) { return record.payload.substr(explicit_commit(record.kind) ? 32 : 8); }

struct SnapshotSet {
    struct Part { std::string id; std::uint32_t bytes; };
    std::uint64_t lsn = 0, bytes = 0;
    std::vector<Part> parts;
};
bool snapshot_set(Kind kind) { return kind == Kind::CheckpointSet || kind == Kind::BaseCheckpointSet; }
SnapshotSet decode_snapshot(std::string_view bytes) {
    SnapshotSet set; set.lsn = take64(bytes); set.bytes = take64(bytes); const auto count = take32(bytes);
    if (!count || count > 4096) throw Corrupt("invalid checkpoint part count");
    std::uint64_t total = 0; std::set<std::string> ids;
    for (unsigned i = 0; i < count; ++i) {
        const auto size = take32(bytes), n = take32(bytes);
        if (size > max_chunk_bytes - 21 || !n || n > 128 || n > bytes.size()) throw Corrupt("invalid checkpoint part bounds");
        std::string id(bytes.substr(0, n)); bytes.remove_prefix(n);
        std::string ref; u64(ref, set.lsn); ref += id; (void)decode_reference(ref);
        if (!ids.insert(id).second) throw Corrupt("duplicate checkpoint part");
        set.parts.push_back({std::move(id), size}); total += size;
    }
    if (!bytes.empty() || total != set.bytes) throw Corrupt("checkpoint total length mismatch");
    return set;
}
std::string encode_snapshot(const SnapshotSet& set) {
    std::string bytes; u64(bytes, set.lsn); u64(bytes, set.bytes); u32(bytes, set.parts.size());
    for (const auto& part : set.parts) { u32(bytes, part.bytes); u32(bytes, part.id.size()); bytes += part.id; }
    return bytes;
}

// A journal is single-writer. Failed positions are excluded for this Chunk's
// lifetime; a fresh Chunk starts with all configured positions again. Quorum
// stays THREE, never a majority of the reduced local write set.
class Journal {
public:
    Journal(const std::vector<std::shared_ptr<Replica>>& replicas, std::string id, std::uint64_t capacity,
            const std::array<bool, 5>* available = nullptr, bool pipelined = false)
        : replicas_(replicas), id_(std::move(id)), capacity_(capacity), pipelined_(pipelined), available_(available) {}

    void create() { create_async().get(); }
    async::Task<void> create_async() {
        unsigned successes = 0;
        for (std::size_t i = 0; i < replicas_.size(); ++i) {
            if (available_ && !(*available_)[i]) { retire(i, "generation position unavailable"); continue; }
            try { co_await replicas_[i]->create_journal_async(id_, capacity_); ++successes; }
            catch (const Unavailable& error) { retire(i, error.what()); }
            catch (const NotFound& error) { retire(i, error.what()); }
            catch (const Conflict& error) { retire(i, error.what()); }
        }
        if (successes < quorum) throw Unavailable(failure("metadata create did not reach quorum"));
    }

    void append(std::string_view bytes) { append_async(std::string(bytes)).get(); }
    void append_checkpoint(std::string_view bytes, const std::function<void()>& maintenance) {
        if (bytes.size() > capacity_ - size_) throw Conflict("checkpoint capacity exhausted");
        while (!bytes.empty()) {
            const auto piece = bytes.substr(0, CheckpointIo::write_bytes);
            CheckpointIo::admit(piece.size() * std::count(writable_.begin(), writable_.end(), true), maintenance);
            CompletionSignal signal; // Outlives all borrowed transport callbacks.
            struct Slot {
                std::unique_ptr<PendingWrite> call;
                bool held = false;
                void clear() { call.reset(); if (held) { held = false; CheckpointIo::release(); } }
                ~Slot() { clear(); }
            };
            std::array<Slot, 5> calls;
            std::array<bool, 5> started{};
            unsigned acks = 0;
            for (;;) {
                bool unfinished = false;
                for (unsigned i = 0; i < 5; ++i) {
                    if (!writable_[i]) continue;
                    try {
                        auto& slot = calls[i];
                        if (!started[i]) {
                            if (!CheckpointIo::try_acquire()) { unfinished = true; continue; }
                            slot.held = true; started[i] = true;
                            slot.call = replicas_[i]->begin_checkpoint_write(id_, size_, piece, signal);
                        }
                        if (slot.held) {
                            if (slot.call && !slot.call->ready()) { unfinished = true; continue; }
                            if (slot.call) slot.call->finish();
                            slot.clear(); ++acks;
                        }
                    } catch (const Unavailable& error) { calls[i].clear(); retire(i, error.what()); }
                    catch (const NotFound& error) { calls[i].clear(); retire(i, error.what()); }
                    catch (const Conflict& error) { calls[i].clear(); retire(i, error.what()); }
                }
                if (std::count(writable_.begin(), writable_.end(), true) < quorum)
                    throw Unavailable(failure("checkpoint append did not reach quorum"));
                if (!unfinished) break;
                // Waiting for a background budget or a slow disk must not
                // suppress the leader's independent log heartbeat.
                CheckpointIo::pause(maintenance);
            }
            if (acks < quorum) throw Unavailable(failure("checkpoint append did not reach quorum"));
            size_ += piece.size(); bytes.remove_prefix(piece.size());
            if (maintenance) maintenance();
        }
    }
    async::Task<void> append_retained(std::shared_ptr<const std::string> bytes) {
        if (!pipelined_) throw std::logic_error("retained append requires a pipelined log");
        co_await append_pipeline(std::move(bytes));
    }
    async::Mutex append_order_;
    async::Task<void> append_async(std::string bytes) {
        if (pipelined_) { co_await append_pipeline(std::make_shared<const std::string>(std::move(bytes))); co_return; }
        // Snapshot publication and LogRef rollover may overlap on one owner.
        // Reserve the non-pipelined Manifest offset only after the prior append.
        auto ordered = co_await append_order_.lock();
        if (bytes.size() > capacity_ - size_) throw Conflict("metadata journal capacity exhausted");
        poll();
        auto batch = std::make_shared<Batch>(Batch{size_, std::move(bytes), 0});
        for (std::size_t i = 0; i < replicas_.size(); ++i) {
            if (available_ && !(*available_)[i]) retire(i, "generation position unavailable");
            if (!writable_[i]) continue;
            // A slow position cannot consume unbounded owner memory or stall
            // the three healthy lanes. Its incomplete Chunk is repaired later.
            if (queues_[i].size() >= 64) { retire(i, "pending write queue exhausted"); continue; }
            queues_[i].push_back({batch, {}});
        }
        for (;;) {
            const auto observed = completion_.generation();
            poll();
            if (batch->acks >= quorum) { size_ += batch->bytes.size(); co_return; }
            if (std::count(writable_.begin(), writable_.end(), true) < quorum)
                throw Unavailable(failure("journal append did not reach quorum; generation must be recovered"));
            co_await completion_.wait_async(observed);
        }
    }

    std::size_t size() const noexcept { return size_; }
    std::size_t reserved_size() const noexcept { return pipelined_ ? reserved_ : size_; }
    const std::string& id() const noexcept { return id_; }
private:
    const std::vector<std::shared_ptr<Replica>>& replicas_;
    std::string id_;
    std::uint64_t capacity_;
    std::size_t size_ = 0;
    std::array<bool, 5> writable_{true, true, true, true, true};
    // Owner-thread diagnostics: allocate only on failure and bound each reason.
    // Keep the first failure, which otherwise disappears when a lane is retired.
    std::array<std::string, 5> failures_;
    struct Batch { std::uint64_t offset; std::string bytes; unsigned acks; };
    struct Queued { std::shared_ptr<Batch> batch; std::unique_ptr<PendingWrite> request; };
    // Declared before requests: callbacks finish before the signal is destroyed.
    CompletionSignal completion_;
    std::array<std::deque<Queued>, 5> queues_;
    std::array<std::unique_ptr<PendingWrite>, 5> retired_;
    std::string failure(std::string_view message) const {
        std::string result(message);
        result += "; chunk=" + id_ + " offset=" + std::to_string(size_);
        for (std::size_t i = 0; i < failures_.size(); ++i) {
            if (!failures_[i].empty()) result += "; replica[" + std::to_string(i) + "]=" + failures_[i];
        }
        return result;
    }
    void retire(std::size_t i, std::string_view reason) {
        if (failures_[i].empty()) failures_[i].assign(reason.substr(0, 128));
        writable_[i] = false;
        if (!queues_[i].empty() && queues_[i].front().request)
            retired_[i] = std::move(queues_[i].front().request);
        queues_[i].clear();
    }
    void poll() {
        for (std::size_t i = 0; i < replicas_.size(); ++i) {
            if (retired_[i] && retired_[i]->ready()) retired_[i].reset();
            auto& queue = queues_[i];
            while (!queue.empty()) {
                auto& front = queue.front();
                try {
                    if (!front.request) front.request = replicas_[i]->begin_write(id_, front.batch->offset, front.batch->bytes, false, completion_);
                    if (front.request) {
                        if (!front.request->ready()) break;
                        front.request->finish();
                    }
                    ++front.batch->acks; queue.pop_front();
                } catch (const Unavailable& error) { retire(i, error.what()); break; }
                catch (const NotFound& error) { retire(i, error.what()); break; }
                catch (const Conflict& error) { retire(i, error.what()); break; }
                // RouteChanged/Corrupt abort the operation, never mixing epochs.
            }
        }
    }

    struct PipelineBatch {
        std::uint64_t offset = 0;
        std::shared_ptr<const std::string> bytes;
        CompletionSignal signal; // Outlives every transport callback below.
        std::array<std::unique_ptr<PendingWrite>, 5> calls;
        unsigned acks = 0;
        bool returned = false;
    };
    bool pipelined_ = false;
    std::size_t reserved_ = 0;
    std::deque<std::unique_ptr<PipelineBatch>> pipeline_;
    std::map<std::uint64_t, std::uint64_t> completed_;
    void poll_pipeline(PipelineBatch& b) {
        for (unsigned i = 0; i < 5; ++i) if (b.calls[i] && b.calls[i]->ready()) {
            auto call = std::move(b.calls[i]);
            try { call->finish(); ++b.acks; }
            catch (const Unavailable& e) { retire(i, e.what()); }
            catch (const NotFound& e) { retire(i, e.what()); }
            catch (const Conflict& e) { retire(i, e.what()); }
        }
    }
    async::Task<void> append_pipeline(std::shared_ptr<const std::string> bytes) {
        if (bytes->size() > capacity_ - reserved_) throw Conflict("metadata journal capacity exhausted");
        for (auto it = pipeline_.begin(); it != pipeline_.end();) {
            poll_pipeline(**it);
            if ((*it)->returned && std::none_of((*it)->calls.begin(), (*it)->calls.end(), [](const auto& c) { return bool(c); }))
                it = pipeline_.erase(it);
            else ++it;
        }
        // Bound late RPC ownership even when the quorum is consistently fast.
        if (pipeline_.size() >= 64) throw Unavailable("journal outstanding RPC window exhausted");
        auto batch = std::make_unique<PipelineBatch>();
        batch->offset = reserved_; batch->bytes = std::move(bytes);
        reserved_ += batch->bytes->size();
        auto& b = *batch; pipeline_.push_back(std::move(batch));
        try {
            for (unsigned i = 0; i < 5; ++i) {
                if ((available_ && !(*available_)[i]) || !writable_[i]) continue;
                const auto pending = std::count_if(pipeline_.begin(), pipeline_.end(),
                    [&](const auto& prior) { return bool(prior->calls[i]); });
                if (pending >= 16) { retire(i, "journal replica pipeline exhausted"); continue; }
                try {
                    b.calls[i] = replicas_[i]->begin_append(id_, b.offset, *b.bytes, b.signal);
                    if (!b.calls[i]) ++b.acks;
                } catch (const Unavailable& e) { retire(i, e.what()); }
                catch (const NotFound& e) { retire(i, e.what()); }
                catch (const Conflict& e) { retire(i, e.what()); }
            }
            for (;;) {
                const auto observed = b.signal.generation(); poll_pipeline(b);
                if (b.acks >= quorum) {
                    completed_.emplace(b.offset, b.offset + b.bytes->size());
                    for (;;) {
                        const auto it = completed_.find(size_); if (it == completed_.end()) break;
                        size_ = it->second; completed_.erase(it);
                    }
                    b.returned = true; co_return;
                }
                const auto remaining = std::count_if(b.calls.begin(), b.calls.end(), [](const auto& c) { return bool(c); });
                if (b.acks + remaining < quorum) throw Unavailable(failure("journal append did not reach quorum"));
                co_await b.signal.wait_async(observed);
            }
        } catch (...) { b.returned = true; throw; }
    }

    const std::array<bool, 5>* available_;
};

// Seal a majority FIRST. A longest compatible prefix from those sealed
// replicas contains every earlier quorum-acknowledged append by intersection.
// Read failures after a successful seal do not contribute to this quorum.
async::Task<std::string> seal_read_async(std::vector<std::shared_ptr<Replica>> replicas, std::string id) {
    std::uint64_t capacity = 0;
    for (const auto& replica : replicas) {
        try {
            const auto view = co_await replica->read_async(id);
            if (!view.capacity || view.capacity > max_chunk_bytes) throw Corrupt("invalid journal capacity");
            if (capacity && view.capacity != capacity) throw Corrupt("journal replica capacity disagreement");
            capacity = view.capacity;
        } catch (const NotFound&) {} catch (const Unavailable&) {}
    }
    if (!capacity) throw Unavailable("cannot find a recoverable metadata Chunk");
    unsigned sealed = 0;
    std::string longest;
    for (const auto& replica : replicas) {
        try {
            for (unsigned attempt = 0; attempt < 8; ++attempt) {
                View view;
                bool missing = false;
                try { view = co_await replica->read_async(id); } catch (const NotFound&) { missing = true; }
                if (missing) { co_await replica->create_journal_async(id, capacity); view = co_await replica->read_async(id); }
                if (view.capacity != capacity) throw Corrupt("journal replica capacity disagreement");
                if (!view.sealed) {
                    try { co_await replica->write_async(id, view.data.size(), {}, true); }
                    catch (const Conflict&) { continue; }
                    view = co_await replica->read_async(id);
                }
                if (!view.sealed) throw Corrupt("metadata seal acknowledgement was not durable");
                if (view.data.size() > longest.size()) {
                    if (!std::string_view(view.data).starts_with(longest)) throw Corrupt("divergent sealed journal replicas");
                    longest = std::move(view.data);
                } else if (!std::string_view(longest).starts_with(view.data)) {
                    throw Corrupt("divergent sealed journal replicas");
                }
                ++sealed; break;
            }
        } catch (const Unavailable&) {}
    }
    if (sealed < quorum) throw Unavailable("metadata fencing did not reach a readable sealed quorum");
    co_return longest;
}

std::string seal_read(const std::vector<std::shared_ptr<Replica>>& replicas, const std::string& id) { return seal_read_async(replicas, id).get(); }

// The current writer already knows which contiguous bytes reached quorum.
// Normal rotation needs durable fencing at that exact end, not a reconstruction
// of the contents. A changed/short quorum falls back to recovery below.
async::Task<bool> seal_known_async(const std::vector<std::shared_ptr<Replica>>& replicas,
                                  const std::string& id, std::uint64_t capacity, std::uint64_t end) {
    unsigned sealed = 0;
    for (const auto& replica : replicas) {
        try {
            const auto head = co_await replica->head_async(id);
            if (head.capacity != capacity) throw Corrupt("journal seal capacity disagreement");
            if (head.length > end) continue;
            // Seal short reachable copies too, so ordinary journal repair
            // can replace them. Only the exact acknowledged end counts.
            if (!head.sealed) co_await replica->write_async(id, head.length, {}, true);
            if (head.length == end) ++sealed;
        } catch (const NotFound&) {} catch (const Unavailable&) {} catch (const Conflict&) {}
    }
    co_return sealed >= quorum;
}

// Ordinary reads never fence or repair. Missing copies still count as replies:
// a read quorum intersects a previous write quorum even if only one reply has
// the relevant Chunk. The third-longest prefix alone is directly confirmed;
// longer data requires a writer-issued committed-LSN certificate.
struct ReadPrefix {
    std::string bytes;
    std::size_t confirmed = 0;
    bool sealed = false;
};
ReadPrefix read_prefix(const std::vector<std::shared_ptr<Replica>>& replicas, const std::string& id) {
    std::vector<std::string> copies;
    std::uint64_t capacity = 0;
    unsigned sealed = 0;
    for (const auto& replica : replicas) {
        try {
            auto view = replica->read(id);
            if (!view.capacity || view.capacity > max_chunk_bytes || view.data.size() > view.capacity ||
                (capacity && capacity != view.capacity)) throw Corrupt("invalid tailed Chunk capacity");
            capacity = view.capacity;
            if (view.sealed) ++sealed;
            copies.push_back(std::move(view.data));
        } catch (const NotFound&) { copies.emplace_back(); }
        catch (const Unavailable&) {}
    }
    if (copies.size() < quorum) throw Unavailable("metadata tail has no readable quorum");
    std::sort(copies.begin(), copies.end(), [](const auto& a, const auto& b) { return a.size() > b.size(); });
    for (const auto& copy : copies) {
        if (!std::string_view(copies.front()).starts_with(copy)) throw Corrupt("divergent tailed Chunk prefixes");
    }
    const auto confirmed = copies[quorum - 1].size();
    return {std::move(copies.front()), confirmed, sealed >= quorum};
}

void stream_snapshot(const std::vector<std::shared_ptr<Replica>>& replicas, const SnapshotSet& set,
                     bool seal, const SnapshotSink& sink) {
    std::uint64_t total = 0;
    for (const auto& part : set.parts) {
        const auto bytes = seal ? seal_read(replicas, part.id) : read_prefix(replicas, part.id).bytes;
        const auto records = parse(bytes);
        if (records.size() != 1 || records.front().kind != Kind::Checkpoint) throw Unavailable("checkpoint part is not complete");
        auto data = records.front().payload;
        if (take64(data) != set.lsn || data.size() != part.bytes) throw Corrupt("checkpoint part disagrees with publication");
        total += data.size();
        while (!data.empty()) { const auto part = data.substr(0, 64 * 1024); sink(part); data.remove_prefix(part.size()); }
    }
    if (total != set.bytes) throw Corrupt("incomplete segmented checkpoint");
}
void load_snapshot(Recovery& recovery, const std::vector<std::shared_ptr<Replica>>& replicas,
                   const SnapshotSet& set, bool seal, bool streaming) {
    recovery.checkpoint_data.clear(); recovery.checkpoint_source = {};
    recovery.streamed_checkpoint_bytes = set.bytes;
    if (streaming && set.bytes > max_chunk_bytes) {
        recovery.checkpoint_source = [replicas, set, seal](const SnapshotSink& sink) { stream_snapshot(replicas, set, seal, sink); };
    } else {
        stream_snapshot(replicas, set, seal, [&](std::string_view part) { recovery.checkpoint_data.append(part); });
    }
}

ReadPrefix read_suffix(const std::vector<std::shared_ptr<Replica>>& replicas, const std::string& id, std::uint64_t offset) {
    std::vector<RangeView> copies; std::uint64_t capacity = 0; unsigned sealed = 0;
    for (const auto& replica : replicas) {
        try {
            auto value = replica->read_range(id, offset, max_chunk_bytes - offset);
            if (!value.capacity || value.capacity > max_chunk_bytes || value.length > value.capacity || value.offset != offset ||
                value.data.size() != (offset < value.length ? value.length - offset : 0) || (capacity && capacity != value.capacity))
                throw Corrupt("invalid incremental Chunk response");
            capacity = value.capacity; sealed += value.sealed; copies.push_back(std::move(value));
        } catch (const NotFound&) { copies.push_back({0, 0, offset, false, {}}); }
        catch (const Unavailable&) {}
    }
    if (copies.size() < quorum) throw Unavailable("incremental tail has no readable quorum");
    std::sort(copies.begin(), copies.end(), [](const auto& a, const auto& b) { return a.length > b.length; });
    for (const auto& copy : copies) if (!std::string_view(copies.front().data).starts_with(copy.data)) throw Corrupt("divergent incremental prefixes");
    return {std::move(copies.front().data), static_cast<std::size_t>(copies[quorum - 1].length), sealed >= quorum};
}


// A LogChunk has one writer and each replica stores a continuous prefix.
// Retain a sticky source. On failure/stall, validate the buffered suffix against
// the replacement before accepting new bytes; a short copy cannot erase it.
ReadPrefix read_one_suffix(const std::vector<std::shared_ptr<Replica>>& replicas,
                           const std::string& id, TailCursor::Log& position, std::chrono::steady_clock::time_point now) {
    if (position.last_growth == std::chrono::steady_clock::time_point{}) position.last_growth = now;
    bool switching = position.idle >= 2 && now - position.last_growth >= std::chrono::milliseconds(200);
    if (switching) { position.replica = (position.replica + 1) % replicas.size(); position.idle = 0; }
    for (unsigned attempt = 0; attempt < replicas.size(); ++attempt) {
        try {
            const auto offset = position.offset + (switching ? 0 : position.pending.size());
            auto value = replicas[position.replica]->read_range(id, offset, max_chunk_bytes - offset);
            if (!value.capacity || value.capacity > max_chunk_bytes || value.length > value.capacity ||
                value.offset != offset || value.data.size() != (offset < value.length ? value.length - offset : 0))
                throw Corrupt("invalid single-replica journal range");
            std::string bytes;
            if (switching) {
                const auto common = std::min(position.pending.size(), value.data.size());
                if (std::string_view(value.data).substr(0, common) != std::string_view(position.pending).substr(0, common))
                    throw Corrupt("replacement log replica diverges from buffered prefix");
                bytes = value.data.size() < position.pending.size() ? position.pending : std::move(value.data);
            } else { bytes = position.pending; bytes += value.data; }
            if (bytes.size() == position.pending.size()) ++position.idle;
            else { position.idle = 0; position.last_growth = now; }
            return {std::move(bytes), 0, value.sealed};
        } catch (const NotFound&) {} catch (const Unavailable&) {}
        position.replica = (position.replica + 1) % replicas.size(); switching = true;
    }
    throw Unavailable("no readable log replica");
}

bool user_record(const Record& record, std::uint64_t& last, bool& stepped_down, std::optional<MembershipChange>* transfer = nullptr) {
    if (stepped_down) throw Corrupt("log record follows terminal StepDown");
    if (explicit_commit(record.kind)) {
        const auto w = watermark(record);
        if (record.kind == Kind::HeartbeatV2) {
            if (w.apply_lsn != last) throw Corrupt("heartbeat apply LSN changed");
            return false;
        }
        if (last == UINT64_MAX || w.apply_lsn != last + 1) throw Corrupt("noncontiguous user log LSN");
        last = w.apply_lsn; return true;
    }
    auto payload = record.payload;
    const auto lsn = take64(payload);
    switch (record.kind) {
    case Kind::UserCommand:
        if (last == UINT64_MAX || lsn != last + 1) throw Corrupt("noncontiguous user log LSN");
        last = lsn;
        return true;
    case Kind::ChangeMember:
        if (lsn != last) throw Corrupt("invalid membership control LSN");
        if (transfer) *transfer = decode_membership(payload);
        else (void)decode_membership(payload);
        stepped_down = true;
        return false;
    case Kind::Heartbeat:
    case Kind::CheckpointBarrier:
    case Kind::StepDown:
        if (!payload.empty() || lsn != last) throw Corrupt("invalid FHA control payload or LSN");
        stepped_down = record.kind == Kind::StepDown;
        return false;
    default:
        throw Corrupt("unknown or misplaced log operation");
    }
}

bool control_record(Kind kind) {
    return kind == Kind::Control || kind == Kind::ControlCommitted || kind == Kind::CheckpointDigest;
}
std::string encode_digest(const std::string& id, const SnapshotDigest& digest) {
    std::string out; u32(out, id.size()); out += id; u64(out, digest.bytes); u32(out, digest.crc); return out;
}
std::vector<ControlCommand> manifest_controls(const std::vector<Record>& records, const std::string& manifest,
                                             std::size_t confirmed) {
    std::vector<ControlCommand> all; std::vector<std::size_t> ends;
    std::map<std::string, std::size_t> ids;
    std::set<std::string> certified;
    std::size_t end = 0; bool terminal = false;
    for (const auto& record : records) {
        end += 13 + record.payload.size();
        if (terminal && record.kind != Kind::ControlCommitted) throw Corrupt("record follows terminal Manifest control");
        if (record.kind == Kind::Control) {
            auto c = decode_control(record.payload); c.manifest = manifest;
            if (!ids.emplace(c.id, all.size()).second) throw Corrupt("duplicate Manifest control ID");
            terminal = c.type != ControlType::Checkpoint;
            all.push_back(std::move(c)); ends.push_back(end);
        } else if (record.kind == Kind::ControlCommitted) {
            const std::string id(record.payload);
            if (all.empty() || all.back().id != id || !certified.insert(id).second)
                throw Corrupt("invalid Manifest control commit marker");
        } else if (record.kind == Kind::CheckpointDigest) {
            auto payload = record.payload; const auto n = take32(payload);
            if (n > payload.size()) throw Corrupt("short checkpoint digest ID");
            const std::string id(payload.substr(0, n)); payload.remove_prefix(n);
            const auto found = ids.find(id);
            if (found == ids.end()) throw Corrupt("checkpoint digest without request");
            auto& c = all[found->second];
            if (c.type != ControlType::Checkpoint || c.digest) throw Corrupt("duplicate/invalid checkpoint digest");
            SnapshotDigest digest{take64(payload), take32(payload)};
            if (!payload.empty()) throw Corrupt("trailing checkpoint digest");
            // The writer emits this only after the immutable snapshot was
            // captured. Its content is safe to compare even before publication.
            c.digest = digest;
        }
    }
    std::vector<ControlCommand> result;
    for (std::size_t i = 0; i < all.size(); ++i)
        if (ends[i] <= confirmed || certified.contains(all[i].id)) result.push_back(std::move(all[i]));
    return result;
}

struct ManifestPlan {
    struct Boundary { std::uint64_t lsn, bytes, transport; };
    std::map<std::string, Boundary> boundaries;
    bool materialized = false;
    bool activated = false;
    bool ready = false;
    std::uint64_t activation_lsn = 0;
    std::size_t activation_end = 0;
    std::uint64_t base_lsn = 0;
    std::string parent;
};
ManifestPlan plan_manifest(const std::vector<Record>& records) {
    if (records.empty() || (records.front().kind != Kind::Header && records.front().kind != Kind::HeaderV2 && records.front().kind != Kind::HeaderV3 && records.front().kind != Kind::HeaderV4 && !pipelined_header(records.front().kind))) {
        throw Corrupt("manifest has no durable header");
    }
    ManifestPlan plan;
    plan.materialized = records.front().kind == Kind::HeaderV2 || records.front().kind == Kind::HeaderV3 || records.front().kind == Kind::HeaderV4 || pipelined_header(records.front().kind);
    plan.parent.assign(records.front().payload);
    if (!plan.parent.empty()) {
        try { id_valid(plan.parent); } catch (const std::invalid_argument&) { throw Corrupt("invalid parent manifest ID"); }
    }
    std::size_t end = 13 + records.front().payload.size();
    bool base = false, log = false;
    std::pair<std::uint64_t, std::string> current_log;
    for (std::size_t i = 1; i < records.size(); ++i) {
        const auto& record = records[i]; end += 13 + record.payload.size();
        if (record.kind == Kind::Activation || record.kind == Kind::Ready) {
            if (!plan.materialized) throw Corrupt("activation in a legacy manifest");
            auto payload = record.payload; const auto lsn = take64(payload);
            if (!payload.empty()) throw Corrupt("invalid activation record");
            if (record.kind == Kind::Activation) {
                if (plan.activated || !log || lsn < plan.base_lsn) throw Corrupt("invalid activation ordering");
                plan.activated = true; plan.activation_lsn = lsn; plan.activation_end = end;
            } else {
                if (!plan.activated || plan.ready || lsn != plan.activation_lsn) throw Corrupt("invalid ready record");
                plan.ready = true;
            }
        } else if (control_record(record.kind)) {
            // V4 candidates may carry unfinished checkpoint requests in their
            // baseline. Readers still wait for Activation/Ready before applying.
            if (!plan.ready && ((records.front().kind != Kind::HeaderV4 && !pipelined_header(records.front().kind)) ||
                (record.kind == Kind::Control && decode_control(record.payload).type != ControlType::Checkpoint)))
                throw Corrupt("immediate Manifest control precedes activation");
        } else if (record.kind == Kind::StagingRef) {
            decode_reference(record.payload);
        } else if (snapshot_set(record.kind)) {
            const auto set = decode_snapshot(record.payload);
            if (record.kind == Kind::BaseCheckpointSet) {
                if (!plan.materialized || base || log || plan.activated) throw Corrupt("invalid segmented base ordering");
                plan.base_lsn = set.lsn; base = true;
            } else if (plan.materialized && !plan.ready) throw Corrupt("checkpoint set precedes activation");
        } else if (record.kind == Kind::BaseCheckpointRef) {
            if (!plan.materialized || base || log || plan.activated) throw Corrupt("invalid base checkpoint ordering");
            plan.base_lsn = decode_reference(record.payload).first; base = true;
        } else if (record.kind == Kind::LogRef) {
            const auto ref = decode_reference(record.payload);
            if (const auto b = plan.boundaries.find(current_log.second); b != plan.boundaries.end()) {
                if (b->second.lsn == UINT64_MAX || ref.first != b->second.lsn + 1)
                    throw Corrupt("successor log does not follow its sealed boundary");
            }
            current_log = ref; log = true;
        } else if (record.kind == Kind::LogBoundary) {
            auto payload = record.payload;
            ManifestPlan::Boundary b{take64(payload), take64(payload), take64(payload)};
            if (records.front().kind != Kind::HeaderV6 || !plan.ready || current_log.second != payload ||
                !current_log.first || b.lsn < current_log.first - 1 || b.lsn < plan.activation_lsn || b.bytes > max_chunk_bytes ||
                !plan.boundaries.emplace(std::string(payload), b).second)
                throw Corrupt("invalid sealed log boundary");
        } else if (record.kind == Kind::CheckpointRef) {
            if (plan.materialized && !plan.ready) throw Corrupt("checkpoint precedes activation");
            decode_reference(record.payload);
        } else throw Corrupt("invalid manifest record kind");
    }
    (void)manifest_controls(records, {}, SIZE_MAX);
    return plan;
}

Recovery recover_generation(const std::vector<std::shared_ptr<Replica>>& replicas, const std::string& manifest,
                            std::set<std::string>& ancestors, bool streaming = false) {
    if (ancestors.size() >= max_parent_depth || !ancestors.insert(manifest).second) {
        throw Corrupt("manifest parent cycle or maximum ancestry depth (64) exceeded");
    }
    const auto bytes = seal_read(replicas, manifest);
    const auto records = parse(bytes);
    const auto plan = plan_manifest(records);
    Recovery result;
    // A complete activation replaces its ancestry with independently durable
    // copies. If activation crashed, ignore its partial copies and recover the
    // predecessor. Never reinterpret a newly visible minority ancestor suffix
    // after a successor has committed its own recovered baseline.
    if ((!plan.materialized || !plan.activated) && !plan.parent.empty()) {
        result = recover_generation(replicas, plan.parent, ancestors, streaming);
    }
    if (plan.materialized && !plan.activated) { ancestors.erase(manifest); return result; }
    std::set<std::string> references;
    bool stepped_down = false; std::size_t begin = 1, anchor = 0;
    for (std::size_t i = 1; i < records.size(); ++i) {
        if (!snapshot_set(records[i].kind)) continue;
        const auto set = decode_snapshot(records[i].payload);
        std::size_t continuation = i;
        if (records[i].kind == Kind::CheckpointSet) {
            while (--continuation && !(records[continuation].kind == Kind::LogRef &&
                   decode_reference(records[continuation].payload).first == set.lsn + 1)) {}
            if (!continuation) throw Corrupt("checkpoint set has no fresh continuation log");
        }
        anchor = i; begin = records[i].kind == Kind::BaseCheckpointSet ? i + 1 : continuation;
    }
    if (anchor) {
        const auto set = decode_snapshot(records[anchor].payload);
        result.has_checkpoint = true; result.checkpoint_lsn = result.last_lsn = set.lsn;
        load_snapshot(result, replicas, set, true, streaming); result.entries.clear();
        for (const auto& part : set.parts) references.insert(part.id);
    }
    for (std::size_t i = begin; i < records.size(); ++i) {
        if (snapshot_set(records[i].kind) || records[i].kind == Kind::StagingRef || records[i].kind == Kind::LogBoundary || control_record(records[i].kind)) continue;
        const auto& record = records[i];
        if (record.kind == Kind::Activation || record.kind == Kind::Ready) {
            if (plan.activation_lsn > result.last_lsn) throw Corrupt("activation exceeds recovered baseline");
            continue;
        }
        const auto [lsn, id] = decode_reference(record.payload);
        if (ancestors.contains(id) || !references.insert(id).second) throw Corrupt("duplicate or cyclic manifest Chunk reference");
        auto content = seal_read(replicas, id);
        const auto boundary = plan.boundaries.find(id);
        if (boundary != plan.boundaries.end()) {
            if (content.size() < boundary->second.bytes) throw Unavailable("sealed log lost its committed prefix");
            content.resize(boundary->second.bytes);
        }
        const auto entries = parse(content);
        if (record.kind == Kind::LogRef) {
            if (result.last_lsn == UINT64_MAX || lsn != result.last_lsn + 1) throw Corrupt("noncontiguous LogChunk reference");
            for (const auto& entry : entries) {
                if (user_record(entry, result.last_lsn, stepped_down, &result.transfer)) {
                    result.entries.push_back({result.last_lsn, std::string(user_payload(entry))});
                }
            }
            if (boundary != plan.boundaries.end() && (result.last_lsn != boundary->second.lsn ||
                (!entries.empty() && explicit_commit(entries.back().kind) && watermark(entries.back()).lsn != boundary->second.transport)))
                throw Corrupt("sealed log boundary disagrees with committed records");
        } else {
            if (entries.size() != 1 || entries.front().kind != Kind::Checkpoint) throw Corrupt("invalid checkpoint Chunk");
            auto payload = entries.front().payload; const auto covered = take64(payload);
            if (covered != lsn || covered < result.checkpoint_lsn ||
                (record.kind != Kind::BaseCheckpointRef && covered > result.last_lsn)) {
                throw Corrupt("checkpoint coverage does not match committed log history");
            }
            if (record.kind == Kind::BaseCheckpointRef) result.last_lsn = covered;
            result.checkpoint_lsn = covered; result.checkpoint_data.assign(payload); result.checkpoint_source = {}; result.has_checkpoint = true;
            std::erase_if(result.entries, [&](const auto& entry) { return entry.lsn <= covered; });
        }
    }
    result.controls = manifest_controls(records, manifest, SIZE_MAX);
    for (const auto& control : result.controls) if (control.type == ControlType::ChangeMember)
        result.transfer = decode_membership(control.payload);
    ancestors.erase(manifest);
    return result;
}

Recovery tail_generation(const std::vector<std::shared_ptr<Replica>>& replicas, const std::string& manifest, Tail* progress, bool streaming) {
    const auto prefix = read_prefix(replicas, manifest);
    const auto records = parse(prefix.bytes);
    const auto plan = plan_manifest(records);
    if (pipelined_header(records.front().kind) || std::any_of(records.begin(), records.end(), [](const auto& record) { return snapshot_set(record.kind) || control_record(record.kind); })) {
        TailCursor cursor; cursor.quorum_read = true; return ShardJournal::tail_incremental(replicas, manifest, cursor, 0, progress, {}, streaming);
    }
    // Legacy live journals lack a stable materialized baseline. They remain
    // recoverable by an election, which upgrades them before FSM tailing.
    if (!plan.materialized) throw Unavailable("legacy manifest needs an upgrade election before FSM tailing");
    if (!plan.activated || (!plan.ready && prefix.confirmed < plan.activation_end)) {
        throw ActivationPending("manifest activation is not confirmed; retry after leader recovery");
    }
    struct Log { std::uint64_t start; ReadPrefix prefix; };
    std::vector<Log> logs;
    std::set<std::string> references;
    Recovery result;
    std::uint64_t certified = plan.activation_lsn;
    std::uint64_t log_sequence = 0;
    bool stepped_down = false;
    std::size_t manifest_end = 13 + records.front().payload.size();
    if (progress) *progress = {{}, 0, 0, prefix.sealed};
    for (std::size_t i = 1; i < records.size(); ++i) {
        const auto& record = records[i];
        manifest_end += 13 + record.payload.size();
        if (record.kind == Kind::Activation || record.kind == Kind::Ready || record.kind == Kind::StagingRef || record.kind == Kind::LogBoundary || control_record(record.kind)) continue;
        const auto [lsn, id] = decode_reference(record.payload);
        if (id == manifest || !references.insert(id).second) throw Corrupt("duplicate or cyclic tail reference");
        auto content = read_prefix(replicas, id);
        if (record.kind == Kind::LogRef) {
            if (!lsn) throw Corrupt("invalid tailed LogChunk start");
            ++log_sequence;
            // A written log prefix also proves its LogRef was committed before
            // data writes. An empty minority-only LogRef is not progress.
            if (progress && (manifest_end <= prefix.confirmed || content.confirmed != 0)) {
                *progress = {id, log_sequence, content.confirmed, prefix.sealed || content.sealed};
            }
            // Publishing the next log happens only after all preceding business
            // appends have achieved a durable quorum.
            certified = std::max(certified, lsn - 1);
            auto local = lsn - 1;
            for (const auto& entry : parse(content.bytes)) {
                if (!user_record(entry, local, stepped_down)) {
                    // Internal records are emitted only after preceding user
                    // appends returned quorum success. They certify that user
                    // prefix, even if this control append itself lost its ACK.
                    certified = std::max(certified, local);
                }
            }
            logs.push_back({lsn, std::move(content)});
        } else {
            const auto entries = parse(content.bytes);
            if (entries.size() != 1 || entries.front().kind != Kind::Checkpoint) throw Unavailable("checkpoint is not readable");
            auto payload = entries.front().payload; const auto covered = take64(payload);
            if (covered != lsn || covered < result.checkpoint_lsn) throw Corrupt("invalid tailed checkpoint coverage");
            // A reference is emitted only after the checkpoint and its source
            // log prefix have reached quorum. It need not itself be on all of
            // the currently reachable voters to certify those prerequisites.
            certified = std::max(certified, covered);
            result.has_checkpoint = true; result.checkpoint_lsn = covered;
            result.checkpoint_data.assign(payload); result.last_lsn = covered;
        }
    }
    for (const auto& log : logs) {
        if (log.start > result.last_lsn && log.start - 1 > result.last_lsn) {
            throw Unavailable("tail is missing a committed log prefix");
        }
        std::size_t end = 0;
        for (const auto& record : parse(log.prefix.bytes)) {
            end += 13 + record.payload.size();
            auto payload = record.payload; const auto lsn = take64(payload);
            if (record.kind == Kind::ChangeMember && end <= log.prefix.confirmed) result.transfer = decode_membership(payload);
            if (record.kind != Kind::UserCommand || lsn <= result.checkpoint_lsn) continue;
            if (lsn != result.last_lsn + 1 || result.last_lsn == UINT64_MAX) throw Corrupt("noncontiguous committed tail");
            if (lsn > certified && end > log.prefix.confirmed) return result;
            result.entries.push_back({lsn, std::string(payload)}); result.last_lsn = lsn;
        }
    }
    if (result.last_lsn < certified) throw Unavailable("tail cannot read a certified committed prefix");
    return result;
}

} // namespace

struct ShardJournal::Impl {
    std::vector<std::shared_ptr<Replica>> replicas;
    std::string id, parent;
    std::uint64_t capacity, last = 0, next_log = 0, next_checkpoint = 0;
    std::uint64_t log_lsn = 0, committed_log_lsn = 0, reserved_last = 0;
    async::Mutex dispatch, commit;
    // An activation-only timeout bound, never a membership change. Indexing
    // remains in the original five-voter order for Journal catch-up state.
    std::array<bool, 5> available{true, true, true, true, true};
    Journal manifest;
    std::shared_ptr<Journal> log;
    bool replaying = false, dispatch_draining = false;
    std::uint64_t replay_until = 0, committed_bytes = 0;
    async::Event dispatch_changed;
    // Only the commit owner may wait on dispatch_changed. A dispatcher that
    // drains commit explicitly announces quiescence to avoid a lock cycle.
    struct Admission {
        Impl& state;
        async::Mutex::Guard guard;
        void release() { guard.reset(); state.dispatch_changed.notify(); }
        ~Admission() { release(); }
    };
    struct DispatchDrain {
        Impl& state;
        explicit DispatchDrain(Impl& s) : state(s) { state.dispatch_draining = true; state.dispatch_changed.notify(); }
        ~DispatchDrain() { state.dispatch_draining = false; state.dispatch_changed.notify(); }
    };
    bool prepared = false, active = false, failed = false, log_closed = false;
    std::array<char, 1024> failure_cause{};
    void poison() noexcept {
        failed = true;
        if (failure_cause[0]) return;
        try { throw; }
        catch (const std::exception& e) { std::snprintf(failure_cause.data(), failure_cause.size(), "%s", e.what()); }
        catch (...) { std::snprintf(failure_cause.data(), failure_cause.size(), "unknown journal failure"); }
    }
    std::uint64_t checkpoint_lsn = 0, bytes_since_checkpoint = 0;
    std::uint64_t checkpoint_bytes = 0, checkpoint_parts = 0, gc_attempts = 0, gc_retired = 0, gc_retries = 0;
    std::set<std::string> live_chunks, garbage_seen, ancestors_seen;
    std::set<std::string> control_ids;
    struct Garbage { std::string id; unsigned done = 0; };
    std::deque<Garbage> garbage;
    std::string garbage_parent;
    void queue_garbage(const std::string& id) {
        if (garbage_seen.insert(id).second) garbage.push_back({id, 0});
    }

    Impl(std::vector<std::shared_ptr<Replica>> nodes, std::string manifest_id, std::uint64_t limit)
        : replicas(std::move(nodes)), id(std::move(manifest_id)), capacity(limit), manifest(replicas, id, capacity, &available) {
        replicas_valid(replicas); id_valid(id);
        if (capacity < 64 || capacity > max_chunk_bytes) throw std::invalid_argument("metadata capacity must be in 64..8MiB");
    }
    void require_active() const {
        if (!active || failed) throw Conflict(std::string("journal generation is not active; recover through a new election") + (failure_cause[0] ? std::string("; cause=") + failure_cause.data() : std::string{}));
    }
    void require_idle() const {
        require_active();
        if (dispatch.locked() || commit.locked()) throw Conflict("journal control requires drained data batches");
    }
    void persist_control(const ControlCommand& command) {
        const auto encoded = encode_control(command);
        const auto record = frame(Kind::Control, encoded);
        const auto committed = frame(Kind::ControlCommitted, command.id);
        if (record.size() + committed.size() > capacity - manifest.size()) throw Conflict("Manifest control capacity exhausted");
        // Reject user-supplied IDs that collide with an earlier checkpoint
        // before appending an unrecoverable duplicate into the durable stream.
        if (!control_ids.insert(command.id).second) throw Conflict("Manifest control ID already exists");
        manifest.append(record);
        manifest.append(committed); // Certifies the request across changed read quorums.
    }
    void publish_control(const ControlCommand& command) {
        require_idle();
        failed = true;
        persist_control(command);
        failed = false;
    }
    async::Task<void> close_log_async() {
        if (!log || log_closed) co_return;
        std::vector<std::shared_ptr<Replica>> reachable;
        for (std::size_t i = 0; i < replicas.size(); ++i) if (available[i]) reachable.push_back(replicas[i]);
        if (!co_await seal_known_async(reachable, log->id(), capacity, log->size())) {
            const auto closed = co_await seal_read_async(reachable, log->id());
            if (closed.size() != log->size()) throw Corrupt("rolled log differs from acknowledged length");
        }
        log_closed = true;
    }
    ControlCommand checkpoint_request(std::uint64_t lsn) {
        ControlCommand c; c.type = ControlType::Checkpoint; c.id = id + "-cp" + std::to_string(next_checkpoint);
        c.at_lsn = lsn; c.manifest = id;
        append_control(Kind::Heartbeat); // Publish the last commit before the writer stops this log.
        close_log_async().get();
        publish_control(c);
        // A reader cannot discover data beyond N without first discovering c.
        open_log();
        return c;
    }
    void append_control(Kind operation) {
        require_idle();
        if (log_lsn == UINT64_MAX) throw Conflict("transport log LSN exhausted");
        const auto record = log_record(operation == Kind::Heartbeat ? Kind::HeartbeatV2 : operation,
                                       {log_lsn + 1, committed_log_lsn, last, last});
        failed = true;
        if (needs_log(record.size())) open_log();
        log->append(record); bytes_since_checkpoint += record.size();
        committed_log_lsn = ++log_lsn;
        committed_bytes = log->size();
        failed = false;
    }
    bool needs_log(std::size_t bytes) const {
        const auto target = std::min(capacity, journal_rollover_bytes);
        // Never split an entry. An individual entry larger than the target is
        // allowed in an otherwise empty Chunk, up to its configured capacity.
        const auto size = log->reserved_size();
        return size && (size >= target || bytes > target - size);
    }
    std::string allocate(std::string base) const {
        if (replicas.front()->allocation_allowed(base)) return base;
        for (unsigned i = 0; i < 100000; ++i) {
            auto next = base + "-p" + std::to_string(i);
            if (replicas.front()->allocation_allowed(next)) return next;
        }
        throw Unavailable("no normal PG for metadata Chunk");
    }
    SnapshotSet write_snapshot(std::uint64_t lsn, const std::function<void(const ShardJournal::SnapshotSink&)>& producer,
                               const std::function<void()>& maintenance) {
        if (next_checkpoint == UINT64_MAX) throw Conflict("checkpoint IDs exhausted");
        const auto sequence = next_checkpoint++; SnapshotSet set; set.lsn = lsn;
        const auto limit = std::min(capacity, journal_rollover_bytes) - 21;
        std::string buffer; buffer.reserve(limit);
        const auto flush = [&] {
            if (set.parts.size() >= 4096) throw Conflict("checkpoint exceeds 4096 segments");
            const auto name = allocate(id + "-c" + std::to_string(sequence) + "-s" + std::to_string(set.parts.size()));
            std::string payload; u64(payload, lsn); payload.append(buffer); const auto record = frame(Kind::Checkpoint, payload);
            manifest.append(reference(Kind::StagingRef, lsn, name));
            live_chunks.insert(name);
            Journal part(replicas, name, capacity, &available); part.create(); part.append_checkpoint(record, maintenance);
            if (seal_read(replicas, name) != record) throw Corrupt("checkpoint part contents disagree");
            set.parts.push_back({name, static_cast<std::uint32_t>(buffer.size())}); set.bytes += buffer.size(); buffer.clear();
            if (maintenance) maintenance();
        };
        producer([&](std::string_view bytes) {
            while (!bytes.empty()) {
                const auto n = std::min<std::size_t>(bytes.size(), limit - buffer.size());
                buffer.append(bytes.substr(0, n)); bytes.remove_prefix(n);
                if (buffer.size() == limit) flush();
                if (maintenance) maintenance();
            }
        });
        if (!buffer.empty() || set.parts.empty()) flush();
        return set;
    }
    void open_log() { open_log_async().get(); }
    async::Task<void> retry_log_async() {
        replaying = true;
        while (dispatch.locked() && !dispatch_draining) co_await dispatch_changed;
        replay_until = reserved_last;
        unsigned sealed = 0; bool has_prefix = committed_bytes == 0;
        for (std::size_t i = 0; i < replicas.size(); ++i) {
            if (!available[i]) continue;
            try {
                for (unsigned attempt = 0; attempt < 8; ++attempt) {
                    Head head; bool missing = false;
                    try { head = attempt ? co_await replicas[i]->head_async(log->id()) : co_await replicas[i]->probe_head_async(log->id()); }
                    catch (const NotFound&) { missing = true; }
                    if (missing) {
                        co_await replicas[i]->create_journal_async(log->id(), capacity);
                        head = co_await replicas[i]->head_async(log->id());
                    }
                    if (head.capacity != capacity || head.length > log->reserved_size())
                        throw Corrupt("failed log has an unexpected capacity or tail");
                    if (!head.sealed) {
                        try { co_await replicas[i]->write_async(log->id(), head.length, {}, true); }
                        catch (const Conflict&) { continue; }
                    }
                    has_prefix = has_prefix || head.length >= committed_bytes;
                    ++sealed; break;
                }
            } catch (const NotFound&) {} catch (const Unavailable&) {}
        }
        if (sealed < quorum || !has_prefix) throw Unavailable("failed log cannot fence a quorum retaining the committed prefix");
        // This certificate precedes the successor reference. A crash anywhere
        // in the cutover cannot make recovery apply the old uncertain suffix
        // in addition to the replayed commands in the successor.
        std::string payload; u64(payload, last); u64(payload, committed_bytes); u64(payload, committed_log_lsn); payload += log->id();
        co_await manifest.append_async(frame(Kind::LogBoundary, payload));
        log_closed = true;
        co_await open_log_async();
    }
    async::Task<void> open_log_async() {
        if (last == UINT64_MAX || next_log == UINT64_MAX) throw Conflict("journal LSN or log IDs exhausted");
        // Seal before publishing the successor reference. Once a quorum is
        // sealed, background repair may safely finish the old Chunk's copies.
        co_await close_log_async();
        const auto name = allocate(id + "-l" + std::to_string(next_log++));
        live_chunks.insert(name);
        auto replacement = std::make_shared<Journal>(replicas, name, capacity, &available, true);
        co_await replacement->create_async();
        co_await manifest.append_async(reference(Kind::LogRef, last + 1, name));
        log = std::move(replacement); log_closed = false; committed_bytes = 0;
    }
};

ShardJournal::ShardJournal(std::vector<std::shared_ptr<Replica>> replicas, std::string manifest_id, std::uint64_t capacity)
    : impl_(std::make_unique<Impl>(std::move(replicas), std::move(manifest_id), capacity)) {}
ShardJournal::~ShardJournal() = default;

void ShardJournal::prepare(const std::string& parent_manifest_id) {
    if (impl_->prepared || impl_->failed) throw Conflict("manifest candidate was already prepared or failed");
    if (!parent_manifest_id.empty()) id_valid(parent_manifest_id);
    if (parent_manifest_id == impl_->id) throw std::invalid_argument("manifest cannot be its own parent");
    impl_->failed = true;
    impl_->manifest.create();
    impl_->manifest.append(frame(Kind::HeaderV6, parent_manifest_id));
    impl_->parent = parent_manifest_id; impl_->prepared = true; impl_->failed = false;
}

Recovery ShardJournal::activate(std::string_view consumed_change, bool streaming,
        const std::function<void(std::uint64_t, std::uint64_t)>& checkpoint_progress) {
    if (!impl_->prepared || impl_->active || impl_->failed) throw Conflict("manifest candidate cannot activate");
    impl_->failed = true;
    // One timed-out voter must not add one timeout for every copied entry,
    // checkpoint seal, or manifest record. Cache reachability for this one
    // activation only, retaining a constant quorum of three. Each Chunk keeps
    // its failed positions excluded; newly allocated Chunks retry all voters.
    struct ResetAvailable {
        std::array<bool, 5>& flags;
        ~ResetAvailable() { flags.fill(true); }
    } reset{impl_->available};
    std::vector<std::shared_ptr<Replica>> reachable;
    for (std::size_t i = 0; i < impl_->replicas.size(); ++i) {
        if (!impl_->replicas[i]->uniform_placement()) { reachable.push_back(impl_->replicas[i]); continue; }
        try {
            impl_->replicas[i]->head(impl_->id);
            reachable.push_back(impl_->replicas[i]);
        } catch (const NotFound&) { reachable.push_back(impl_->replicas[i]); }
        catch (const Unavailable&) { impl_->available[i] = false; }
    }
    if (reachable.size() < quorum) throw Unavailable("activation has fewer than three reachable voters");
    Recovery recovered;
    if (!impl_->parent.empty()) {
        std::set<std::string> ancestors;
        recovered = recover_generation(reachable, impl_->parent, ancestors, streaming);
    }
    if (recovered.transfer && recovered.transfer->change_id != consumed_change) throw MembershipPending(*recovered.transfer);
    // Materialize the recovered state into this generation before publishing
    // activation. Sealed predecessor copies may contain a chosen suffix on
    // only one voter; new copies make the selected history quorum durable and
    // prevent later resurrection of an excluded minority ancestor suffix.
    if (recovered.has_checkpoint && checkpoint_progress) checkpoint_progress(0, recovered.checkpoint_bytes());
    if (recovered.has_checkpoint && (recovered.checkpoint_source || recovered.checkpoint_bytes() > impl_->capacity - 21)) {
        std::uint64_t copied = 0;
        const auto set = impl_->write_snapshot(recovered.checkpoint_lsn, [&](const SnapshotSink& sink) {
            recovered.stream_checkpoint([&](std::string_view part) {
                sink(part); copied += part.size();
                if (checkpoint_progress) checkpoint_progress(copied, recovered.checkpoint_bytes());
            });
        }, {});
        impl_->manifest.append(frame(Kind::BaseCheckpointSet, encode_snapshot(set))); impl_->last = recovered.checkpoint_lsn;
        impl_->checkpoint_parts = set.parts.size();
        // The returned source must survive predecessor WAL/checkpoint retirement.
        if (streaming) load_snapshot(recovered, impl_->replicas, set, false, true);
    } else if (recovered.has_checkpoint) {
        std::string payload; u64(payload, recovered.checkpoint_lsn); payload.append(recovered.checkpoint_data);
        const auto record = frame(Kind::Checkpoint, payload);
        if (record.size() > impl_->capacity) throw Conflict("recovered checkpoint exceeds Chunk capacity");
        const auto name = impl_->allocate(impl_->id + "-c" + std::to_string(impl_->next_checkpoint++));
        impl_->live_chunks.insert(name);
        Journal checkpoint(impl_->replicas, name, impl_->capacity, &impl_->available);
        checkpoint.create(); checkpoint.append(record);
        if (seal_read(reachable, name) != record) throw Corrupt("copied checkpoint disagrees");
        impl_->manifest.append(reference(Kind::BaseCheckpointRef, recovered.checkpoint_lsn, name));
        impl_->checkpoint_parts = 1;
        impl_->last = recovered.checkpoint_lsn;
    }
    if (recovered.has_checkpoint && checkpoint_progress) checkpoint_progress(recovered.checkpoint_bytes(), recovered.checkpoint_bytes());
    impl_->checkpoint_lsn = recovered.checkpoint_lsn;
    impl_->checkpoint_bytes = recovered.checkpoint_bytes();
    std::vector<ControlCommand> continued;
    for (auto command : recovered.controls) {
        if (command.type != ControlType::Checkpoint ||
            (recovered.has_checkpoint && *command.at_lsn <= recovered.checkpoint_lsn)) continue;
        // Carry an unfinished exact-LSN action before exposing any baseline
        // LogRef/Ready. A cold follower of the new generation must see it too.
        command.manifest = impl_->id;
        impl_->persist_control(command);
        if (command.digest) impl_->manifest.append(frame(Kind::CheckpointDigest, encode_digest(command.id, *command.digest)));
        continued.push_back(std::move(command));
    }
    recovered.controls = std::move(continued);
    impl_->open_log();
    for (const auto& entry : recovered.entries) {
        if (impl_->last == UINT64_MAX || entry.lsn != impl_->last + 1) throw Corrupt("invalid recovered copy sequence");
        auto record = log_record(Kind::UserCommandV2,
            {impl_->log_lsn + 1, impl_->committed_log_lsn, entry.lsn, impl_->last}, entry.data);
        // Preserve a legacy maximum-size command without increasing the Chunk
        // capacity. Ready certifies these copied baseline records; live writes
        // always use the explicit-watermark envelope.
        if (record.size() > impl_->capacity) {
            std::string payload; u64(payload, entry.lsn); payload.append(entry.data);
            record = frame(Kind::UserCommand, payload);
        }
        if (record.size() > impl_->capacity) throw Conflict("recovered entry exceeds Chunk capacity");
        if (impl_->needs_log(record.size())) impl_->open_log();
        impl_->log->append(record); impl_->bytes_since_checkpoint += record.size(); impl_->last = entry.lsn;
        impl_->committed_log_lsn = ++impl_->log_lsn;
    }
    if (impl_->last != recovered.last_lsn) throw Corrupt("recovered baseline length disagrees");
    std::string boundary; u64(boundary, impl_->last);
    impl_->manifest.append(frame(Kind::Activation, boundary));
    // Ready certifies the preceding Activation reached a quorum. Standbys can
    // therefore read an intersecting copy after the reachable quorum changes.
    impl_->manifest.append(frame(Kind::Ready, boundary));
    impl_->garbage_parent = impl_->parent;
    impl_->reserved_last = impl_->last;
    impl_->committed_bytes = impl_->log->size();
    impl_->active = true; impl_->failed = false;
    return recovered;
}

void ShardJournal::append(std::uint64_t lsn, std::string_view data) { append_async(lsn, std::string(data)).get(); }
async::Task<void> ShardJournal::append_async(std::uint64_t lsn, std::string data) {
    std::vector<LogEntry> entries; entries.push_back({lsn, std::move(data)});
    co_await append_batch_async(std::move(entries));
}
async::Task<void> ShardJournal::append_batch_async(std::vector<LogEntry> entries) {
    if (entries.empty() || entries.size() > 128) throw std::invalid_argument("journal batch requires 1..128 commands");
    Impl::Admission admission{*impl_, co_await impl_->dispatch.lock()};
    impl_->require_active();
    auto expected = impl_->reserved_last;
    std::size_t bytes = 0;
    for (const auto& entry : entries) {
        if (expected == UINT64_MAX || entry.lsn != ++expected) throw Conflict("append LSN must follow reserved tail");
        if (entry.data.size() > impl_->capacity - 45 || bytes > impl_->capacity - 45 - entry.data.size())
            throw std::invalid_argument("log batch exceeds Chunk capacity");
        bytes += 45 + entry.data.size();
    }
    if (entries.size() > UINT64_MAX - impl_->log_lsn) throw Conflict("transport log LSN exhausted");
    if (impl_->replaying || impl_->needs_log(bytes)) {
        Impl::DispatchDrain quiescent(*impl_);
        auto drained = co_await impl_->commit.lock();
        impl_->require_active();
        if (impl_->needs_log(bytes)) {
            try { co_await impl_->open_log_async(); } catch (...) { impl_->poison(); throw; }
        }
    }
    std::string record; record.reserve(bytes);
    auto last_transport = impl_->log_lsn;
    for (const auto& entry : entries) record += log_record(Kind::UserCommandV2,
        {++last_transport, impl_->committed_log_lsn, entry.lsn, impl_->last}, entry.data);
    auto retained = std::make_shared<const std::string>(std::move(record));
    auto source = impl_->log; // Old RPCs retain their journal across a cutover.
    // Allocation failures before this point have not consumed either LSN.
    impl_->reserved_last = expected; impl_->log_lsn = last_transport;
    async::Task<void> write;
    try { write = source->append_retained(retained); } // Submit before awaiting the commit turn.
    catch (...) { impl_->poison(); throw; }
    admission.release();
    auto ordered = co_await impl_->commit.lock();
    try {
        std::exception_ptr error;
        try { co_await write; } catch (const Unavailable&) { error = std::current_exception(); }
        catch (const Conflict&) { error = std::current_exception(); }
        impl_->require_active();
        unsigned retries = 0;
        if (source == impl_->log && error) {
            try { co_await impl_->retry_log_async(); }
            catch (const Unavailable& retry) {
                try { std::rethrow_exception(error); }
                catch (const std::exception& original) { throw Unavailable(std::string(original.what()) + "; cutover: " + retry.what()); }
            }
            ++retries;
        }
        if (source != impl_->log) {
            for (;;) {
                if (impl_->needs_log(retained->size())) co_await impl_->open_log_async();
                std::exception_ptr retry_error;
                try { co_await impl_->log->append_retained(retained); }
                catch (const Unavailable&) { retry_error = std::current_exception(); }
                catch (const Conflict&) { retry_error = std::current_exception(); }
                if (!retry_error) break;
                if (retries++) std::rethrow_exception(retry_error);
                co_await impl_->retry_log_async();
            }
        }
        impl_->last = expected; impl_->committed_log_lsn = last_transport;
        impl_->committed_bytes += bytes;
        if (impl_->last >= impl_->replay_until) impl_->replaying = false;
        impl_->bytes_since_checkpoint += bytes;
    } catch (...) { impl_->poison(); throw; }
}

void ShardJournal::heartbeat() { impl_->append_control(Kind::Heartbeat); }

void ShardJournal::step_down() {
    ControlCommand c; c.type = ControlType::StepDown; c.id = impl_->id + "-step-down";
    impl_->append_control(Kind::Heartbeat);
    impl_->publish_control(c); impl_->active = false;
}

void ShardJournal::change_member(const MembershipChange& change) {
    impl_->require_active();
    if (change.manifest_id != impl_->id) throw Conflict("change does not name current manifest");
    ControlCommand c; c.type = ControlType::ChangeMember; c.id = change.change_id; c.payload = encode_membership(change);
    impl_->append_control(Kind::Heartbeat);
    impl_->publish_control(c); impl_->active = false;

}

void ShardJournal::transfer_leader(std::string id, std::string target) {
    ControlCommand c; c.type = ControlType::TransferLeader; c.id = std::move(id); c.target = std::move(target);
    impl_->append_control(Kind::Heartbeat);
    impl_->publish_control(c); impl_->active = false;
}

void ShardJournal::checkpoint(std::uint64_t lsn, std::string_view data) {
    checkpoint_stream(lsn, [&](const SnapshotSink& sink) { sink(data); });
}

void ShardJournal::checkpoint_stream(std::uint64_t lsn, const std::function<void(const SnapshotSink&)>& producer,
                                        const std::function<void()>& maintenance,
                                        const std::function<void(const ControlCommand&)>& started) {
    impl_->require_idle();
    if (lsn != impl_->last) throw Conflict("checkpoint must cover applied tail");
    try {
        const auto command = impl_->checkpoint_request(lsn);
        if (started) started(command);
        SnapshotDigest digest;
        const auto set = impl_->write_snapshot(lsn, [&](const SnapshotSink& sink) {
            producer([&](std::string_view bytes) {
                digest.bytes += bytes.size(); digest.crc = butil::crc32c::Extend(digest.crc, bytes.data(), bytes.size()); sink(bytes);
            });
        }, maintenance);
        impl_->manifest.append(frame(Kind::CheckpointDigest, encode_digest(command.id, digest)));
        const auto record = frame(Kind::CheckpointSet, encode_snapshot(set));
        // The continuation LogRef was published after the exact-LSN control.
        impl_->manifest.append(record);
        std::set<std::string> retained{impl_->log->id()};
        for (const auto& part : set.parts) retained.insert(part.id);
        for (const auto& id : impl_->live_chunks) if (!retained.contains(id)) impl_->queue_garbage(id);
        impl_->live_chunks.swap(retained);
        impl_->checkpoint_lsn = lsn; impl_->bytes_since_checkpoint = 0;
        impl_->checkpoint_bytes = set.bytes; impl_->checkpoint_parts = set.parts.size();
    } catch (...) { impl_->poison(); throw; }
}

ShardJournal::CheckpointPlan ShardJournal::prepare_checkpoint(std::uint64_t lsn, std::uint64_t bytes) {
    impl_->require_idle();
    if (lsn != impl_->last) throw Conflict("checkpoint must cover applied tail");
    const auto limit = std::min(impl_->capacity, journal_rollover_bytes) - 21;
    const auto count = std::max<std::uint64_t>(1, (bytes + limit - 1) / limit);
    if (count > 4096 || impl_->next_checkpoint == UINT64_MAX) throw Conflict("checkpoint segment/identity limit");
    CheckpointPlan plan; plan.capacity = impl_->capacity; plan.bytes = bytes;
    for (const auto& peer : impl_->replicas) {
        auto factory = peer->background_factory();
        if (!factory) throw Conflict("background checkpoint transport unsupported");
        plan.factories.push_back(std::move(factory));
    }
    const auto sequence = impl_->next_checkpoint;
    for (std::uint64_t i = 0; i < count; ++i)
        plan.parts.push_back(impl_->allocate(impl_->id + "-c" + std::to_string(sequence) + "-s" + std::to_string(i)));
    try {
        plan.command = impl_->checkpoint_request(lsn);
        ++impl_->next_checkpoint;
        plan.covered_log_bytes = impl_->bytes_since_checkpoint;
        // Capture precisely the pre-N history. Later LogRef rollovers must never
        // be swept by this checkpoint's completion, even if many logs roll.
        for (const auto& id : impl_->live_chunks) if (id != impl_->log->id()) plan.obsolete.push_back(id);
        std::string staging;
        for (const auto& id : plan.parts) staging += reference(Kind::StagingRef, lsn, id);
        impl_->manifest.append(staging);
        impl_->live_chunks.insert(plan.parts.begin(), plan.parts.end());
    } catch (...) { impl_->poison(); throw; }
    return plan;
}
void ShardJournal::write_checkpoint(const CheckpointPlan& plan, const SnapshotSource& producer,
                                    const std::function<void()>& cancelled) {
    std::vector<std::shared_ptr<Replica>> peers;
    for (const auto& factory : plan.factories) peers.push_back(factory());
    const auto limit = std::min(plan.capacity, journal_rollover_bytes) - 21;
    std::string buffer; buffer.reserve(limit); std::size_t index = 0; std::uint64_t total = 0;
    std::array<bool, 5> available{true, true, true, true, true};
    const auto flush = [&] {
        if (cancelled) cancelled();
        if (index >= plan.parts.size()) throw Corrupt("checkpoint exceeded frozen length");
        const auto& name = plan.parts[index++];
        std::string payload; u64(payload, *plan.command.at_lsn); payload.append(buffer);
        const auto record = frame(Kind::Checkpoint, payload);
        Journal part(peers, name, plan.capacity, &available); part.create(); part.append_checkpoint(record, cancelled);
        if (seal_read(peers, name) != record) throw Corrupt("checkpoint part contents disagree");
        total += buffer.size(); buffer.clear();
    };
    producer([&](std::string_view bytes) {
        while (!bytes.empty()) {
            if (cancelled) cancelled();
            const auto n = std::min<std::size_t>(bytes.size(), limit - buffer.size());
            buffer.append(bytes.substr(0, n)); bytes.remove_prefix(n);
            if (buffer.size() == limit) flush();
        }
    });
    if (!buffer.empty() || !index) flush();
    if (index != plan.parts.size() || total != plan.bytes) throw Corrupt("checkpoint differs from frozen length");
}
void ShardJournal::publish_checkpoint(const CheckpointPlan& plan, SnapshotDigest digest) {
    impl_->require_idle();
    if (plan.command.manifest != impl_->id || !plan.command.at_lsn || digest.bytes != plan.bytes)
        throw Conflict("stale checkpoint completion");
    SnapshotSet set; set.lsn = *plan.command.at_lsn; set.bytes = plan.bytes;
    auto remaining = plan.bytes; const auto limit = std::min(impl_->capacity, journal_rollover_bytes) - 21;
    for (const auto& id : plan.parts) {
        const auto n = std::min(remaining, limit); set.parts.push_back({id, static_cast<std::uint32_t>(n)}); remaining -= n;
    }
    try {
        impl_->manifest.append(frame(Kind::CheckpointDigest, encode_digest(plan.command.id, digest)));
        impl_->manifest.append(frame(Kind::CheckpointSet, encode_snapshot(set)));
        for (const auto& id : plan.obsolete) { impl_->queue_garbage(id); impl_->live_chunks.erase(id); }
        impl_->checkpoint_lsn = set.lsn;
        impl_->bytes_since_checkpoint -= plan.covered_log_bytes;
        impl_->checkpoint_bytes = set.bytes; impl_->checkpoint_parts = set.parts.size();
    } catch (...) { impl_->poison(); throw; }
}

bool ShardJournal::checkpoint_due() const {
    impl_->require_active();
    return impl_->last != impl_->checkpoint_lsn || impl_->bytes_since_checkpoint >= std::min(impl_->capacity, journal_rollover_bytes) / 2;
}
unsigned ShardJournal::collect_garbage(unsigned budget, const std::function<void()>& maintenance) {
    impl_->require_idle();
    if (!budget || budget > 1024) throw std::invalid_argument("invalid journal GC budget");
    if (impl_->garbage.empty() && !impl_->garbage_parent.empty()) {
        const auto parent = impl_->garbage_parent;
        if (impl_->ancestors_seen.contains(parent)) throw Corrupt("GC ancestry cycle");
        const auto prefix = read_prefix(impl_->replicas, parent);
        const auto records = parse(prefix.bytes); const auto plan = plan_manifest(records);
        // A Ready current generation contains its independent baseline. Its
        // predecessors are no longer recovery roots, even if activation there
        // was interrupted. Keep Manifest and Paxos certificates for discovery.
        for (std::size_t i = 1; i < records.size(); ++i) {
            const auto& record = records[i];
            if (snapshot_set(record.kind)) {
                for (const auto& part : decode_snapshot(record.payload).parts) impl_->queue_garbage(part.id);
            } else if (record.kind == Kind::LogRef || record.kind == Kind::CheckpointRef || record.kind == Kind::BaseCheckpointRef || record.kind == Kind::StagingRef) {
                impl_->queue_garbage(decode_reference(record.payload).second);
            }
        }
        impl_->ancestors_seen.insert(parent); impl_->garbage_parent = plan.parent;
    }
    unsigned completed = 0;
    const auto count = std::min<std::size_t>(budget, impl_->garbage.size());
    for (std::size_t n = 0; n < count; ++n) {
        auto item = std::move(impl_->garbage.front()); impl_->garbage.pop_front(); ++impl_->gc_attempts;
        item.done = 0; // Reconfirm every position: a PG may have moved since the last attempt.
        try {
        for (unsigned i = 0; i < 5; ++i) if (!(item.done & (1u << i))) {
            try { impl_->replicas[i]->retire_journal(item.id); item.done |= 1u << i; }
            catch (const Unavailable&) {} catch (const Conflict&) {} catch (const RouteChanged&) { item.done = 0; break; }
        }
        } catch (...) { ++impl_->gc_retries; impl_->garbage.push_front(std::move(item)); throw; }
        if (item.done == 31) { ++completed; ++impl_->gc_retired; }
        else { ++impl_->gc_retries; impl_->garbage.push_back(std::move(item)); }
        if (maintenance) maintenance();
    }
    return completed;
}

JournalStatus ShardJournal::status() const {
    return {impl_->checkpoint_lsn, impl_->checkpoint_bytes, impl_->checkpoint_parts,
            impl_->bytes_since_checkpoint, impl_->live_chunks.size(), impl_->garbage.size(),
            impl_->gc_attempts, impl_->gc_retired, impl_->gc_retries, !impl_->garbage_parent.empty()};
}

const std::string& ShardJournal::manifest_id() const noexcept { return impl_->id; }
std::uint64_t ShardJournal::last_lsn() const noexcept { return impl_->last; }
bool ShardJournal::rotation_required() const noexcept {
    if (!impl_->replicas.front()->allocation_allowed(impl_->id) ||
        (impl_->log && !impl_->replicas.front()->allocation_allowed(impl_->log->id()))) return true;
    // A checkpoint may publish both a new LogRef and a CheckpointRef. Reserve
    // their largest encoded sizes before entering the next owner operation.
    constexpr std::uint64_t reserve = 2 * (21 + 128);
    const auto target = std::min(impl_->capacity, journal_rollover_bytes);
    return impl_->manifest.size() >= target || target - impl_->manifest.size() <= reserve;
}
Tail ShardJournal::current_tail() const {
    impl_->require_active();
    return {impl_->log->id(), impl_->next_log, impl_->log->size(), false};
}
Recovery ShardJournal::recover(const std::vector<std::shared_ptr<Replica>>& replicas, const std::string& manifest_id, bool streaming) {
    replicas_valid(replicas); id_valid(manifest_id);
    // Bound timeout amplification across a long Manifest ancestry: probe each
    // physical voter once, then use the reachable subset for THIS recovery.
    // A missing local copy still proves reachability and may be reconstructed
    // while fencing. The quorum remains THREE, regardless of subset size.
    std::vector<std::shared_ptr<Replica>> reachable;
    reachable.reserve(replicas.size());
    for (const auto& replica : replicas) {
        if (!replica->uniform_placement()) { reachable.push_back(replica); continue; }
        try {
            replica->head(manifest_id);
            reachable.push_back(replica);
        } catch (const NotFound&) {
            reachable.push_back(replica);
        } catch (const Unavailable&) {}
    }
    if (reachable.size() < quorum) throw Unavailable("metadata recovery has fewer than three reachable voters");
    std::set<std::string> ancestors;
    return recover_generation(reachable, manifest_id, ancestors, streaming);
}

Recovery ShardJournal::tail(const std::vector<std::shared_ptr<Replica>>& replicas, const std::string& manifest_id, Tail* progress, bool streaming) {
    replicas_valid(replicas); id_valid(manifest_id);
    // Probe once so one unreachable voter does not add a timeout per log.
    std::vector<std::shared_ptr<Replica>> reachable;
    for (const auto& replica : replicas) {
        if (!replica->uniform_placement()) { reachable.push_back(replica); continue; }
        try { replica->head(manifest_id); reachable.push_back(replica); }
        catch (const NotFound&) { reachable.push_back(replica); }
        catch (const Unavailable&) {}
    }
    if (reachable.size() < quorum) throw Unavailable("metadata tail has fewer than three reachable voters");
    return tail_generation(reachable, manifest_id, progress, streaming);
}

Recovery ShardJournal::tail_incremental(const std::vector<std::shared_ptr<Replica>>& replicas, const std::string& manifest,
                                          TailCursor& cursor, std::uint64_t applied, Tail* progress,
                                          const std::function<bool(const ControlCommand&)>& interrupt_for_control, bool streaming) {
    if (replicas.size() < quorum || replicas.size() > 5) throw Unavailable("invalid readable journal quorum");
    for (std::size_t i = 0; i < replicas.size(); ++i) {
        if (!replicas[i]) throw std::invalid_argument("null journal reader");
        for (std::size_t j = 0; j < i; ++j)
            if (replicas[i] == replicas[j]) throw std::invalid_argument("duplicate journal reader");
    }
    id_valid(manifest);
    const bool quorum_read = cursor.quorum_read;
    const auto preferred = cursor.preferred_replica;
    const auto observation_time = cursor.observation_time;
    const auto now = observation_time.value_or(std::chrono::steady_clock::now());
    if (cursor.manifest != manifest || cursor.expected_applied != applied) { cursor = {}; cursor.quorum_read = quorum_read; cursor.preferred_replica = preferred; cursor.observation_time = observation_time; cursor.manifest = manifest; }
    try {
        auto suffix = read_suffix(replicas, manifest, cursor.manifest_prefix.size());
        std::string bytes = cursor.manifest_prefix + suffix.bytes;
        // Persist only a fully validated quorum prefix. Minority-only references
        // are examined this round but fetched again until their publication is confirmed.
        const auto records = parse(bytes); const auto plan = plan_manifest(records);
        if (!plan.materialized) throw Unavailable("legacy manifest needs an upgrade election");
        if (!plan.activated || (!plan.ready && suffix.confirmed < plan.activation_end)) throw ActivationPending("activation not confirmed");
        if (suffix.confirmed > cursor.manifest_prefix.size()) cursor.manifest_prefix.assign(bytes, 0, suffix.confirmed);
        struct Ref { std::uint64_t lsn; std::string id; std::size_t end; };
        std::vector<Ref> logs; std::optional<Ref> checkpoint; std::optional<SnapshotSet> segmented;
        std::size_t log_floor = 0; std::set<std::string> references;
        std::size_t end = 13 + records.front().payload.size();
        for (std::size_t i = 1; i < records.size(); ++i) {
            const auto& record = records[i]; end += 13 + record.payload.size();
            if (record.kind == Kind::Activation || record.kind == Kind::Ready || record.kind == Kind::StagingRef || record.kind == Kind::LogBoundary || control_record(record.kind)) continue;
            if (snapshot_set(record.kind)) {
                auto set = decode_snapshot(record.payload);
                for (const auto& part : set.parts) if (part.id == manifest || !references.insert(part.id).second) throw Corrupt("duplicate checkpoint part reference");
                if (checkpoint && set.lsn < checkpoint->lsn) throw Corrupt("checkpoint LSN moved backwards");
                log_floor = logs.size();
                if (record.kind == Kind::CheckpointSet) {
                    const auto continuation = std::find_if(logs.rbegin(), logs.rend(), [&](const auto& log) { return log.lsn == set.lsn + 1; });
                    if (continuation == logs.rend()) throw Corrupt("checkpoint continuation log missing");
                    log_floor = logs.size() - 1 - std::distance(logs.rbegin(), continuation);
                }
                checkpoint = Ref{set.lsn, {}, end}; segmented = std::move(set); continue;
            }
            const auto [lsn, id] = decode_reference(record.payload);
            if (id == manifest || !references.insert(id).second) throw Corrupt("duplicate or cyclic tail reference");
            if (record.kind == Kind::LogRef) {
                if (!lsn || (!logs.empty() && lsn < logs.back().lsn)) throw Corrupt("invalid incremental LogRef");
                logs.push_back({lsn, id, end});
            } else {
                if (checkpoint && lsn < checkpoint->lsn) throw Corrupt("checkpoint LSN moved backwards");
                checkpoint = Ref{lsn, id, end}; segmented.reset();
            }
        }
        Recovery result; result.last_lsn = applied; result.transfer = cursor.transfer;
        result.controls = manifest_controls(records, manifest, suffix.confirmed);
        for (const auto& c : result.controls) if (c.type == ControlType::ChangeMember)
            result.transfer = decode_membership(c.payload);
        // Immediate protocol actions must not wait for unrelated Log IO or
        // FSM replay. The caller dispatches the action before using this result.
        if (interrupt_for_control && std::any_of(result.controls.begin(), result.controls.end(),
                [&](const auto& c) { return !c.at_lsn && interrupt_for_control(c); })) return result;
        std::uint64_t certified = std::max(applied, plan.activation_lsn);
        for (const auto& c : result.controls) if (c.at_lsn) certified = std::max(certified, *c.at_lsn);
        if (checkpoint) {
            certified = std::max(certified, checkpoint->lsn);
            if (checkpoint->lsn > applied || (!applied && cursor.loaded_checkpoint != checkpoint->end)) {
                if (segmented) {
                    load_snapshot(result, replicas, *segmented, false, streaming);
                } else {
                const auto content = read_prefix(replicas, checkpoint->id); const auto entries = parse(content.bytes);
                if (entries.size() != 1 || entries.front().kind != Kind::Checkpoint) throw Corrupt("invalid incremental checkpoint");
                auto payload = entries.front().payload;
                if (take64(payload) != checkpoint->lsn) throw Corrupt("checkpoint reference LSN mismatch");
                result.checkpoint_data.assign(payload);
                }
                result.has_checkpoint = true; result.checkpoint_lsn = checkpoint->lsn; result.last_lsn = checkpoint->lsn;
                cursor.loaded_checkpoint = checkpoint->end;
            }
        }
        if (progress) *progress = {{}, 0, 0, suffix.sealed};
        for (std::size_t i = 0; i < logs.size(); ++i) {
            const auto& log = logs[i];
            if (i < log_floor) { cursor.logs.erase(log.id); continue; }
            const auto next = i + 1 < logs.size() ? logs[i + 1].lsn : 0;
            if (next && next - 1 <= result.last_lsn) { cursor.logs.erase(log.id); continue; }
            auto [it, inserted] = cursor.logs.try_emplace(log.id);
            auto& position = it->second;
            if (inserted) { position.lsn = log.lsn - 1; position.replica = cursor.preferred_replica % replicas.size(); }
            const bool single = pipelined_header(records.front().kind) && !cursor.quorum_read;
            const auto boundary = plan.boundaries.find(log.id);
            if (boundary != plan.boundaries.end()) {
                if (position.offset > boundary->second.bytes || position.lsn > boundary->second.lsn)
                    throw Corrupt("sealed boundary would roll back an applied prefix");
                position.pending.resize(std::min<std::uint64_t>(position.pending.size(), boundary->second.bytes - position.offset));
                certified = std::max(certified, boundary->second.lsn);
                position.committed_transport_lsn = std::max(position.committed_transport_lsn, boundary->second.transport);
            }
            auto content = single ? read_one_suffix(replicas, log.id, position, now) : read_suffix(replicas, log.id, position.offset);
            if (boundary != plan.boundaries.end()) {
                content.bytes.resize(std::min<std::uint64_t>(content.bytes.size(), boundary->second.bytes - position.offset));
                content.confirmed = std::min<std::uint64_t>(content.confirmed, boundary->second.bytes);
            }
            if (progress && (log.end <= suffix.confirmed || content.confirmed != 0))
                *progress = {log.id, i + 1, content.confirmed, suffix.sealed || content.sealed};
            cursor.preferred_replica = position.replica;
            const auto entries = parse(content.bytes);
            auto observed = position.lsn; bool terminal = position.terminal;
            auto transport_lsn = position.transport_lsn;
            if (next) certified = std::max(certified, next - 1);
            for (const auto& record : entries) {
                const auto previous = observed;
                const bool user = user_record(record, observed, terminal);
                if (explicit_commit(record.kind)) {
                    const auto w = watermark(record);
                    if (transport_lsn && w.lsn != transport_lsn + 1) throw Corrupt("noncontiguous transport log LSN");
                    transport_lsn = w.lsn;
                    position.committed_transport_lsn = std::max(position.committed_transport_lsn, w.commit_lsn);
                    certified = std::max(certified, w.commit_apply_lsn);
                } else if (single) {
                    if (!user || observed > plan.activation_lsn)
                        throw Corrupt("legacy record outside certified activation baseline");
                    transport_lsn = 0; // Old envelopes have no transport LSN.
                }
                else if (user) {
                    // The single writer cannot submit command N until N-1 has
                    // reached quorum. This carries the commit watermark while busy.
                    certified = std::max(certified, previous);
                } else certified = std::max(certified, observed);
            }
            const auto start_offset = position.offset;
            auto offset = position.offset; auto lsn = position.lsn; terminal = position.terminal;
            for (const auto& record : entries) {
                offset += 13 + record.payload.size();
                const bool user = user_record(record, lsn, terminal);
                const bool confirmed = single ? (explicit_commit(record.kind)
                    ? watermark(record).lsn <= position.committed_transport_lsn
                    : user && lsn <= plan.activation_lsn) : offset <= content.confirmed;
                if (user && lsn > certified && !confirmed) break;
                if (user && lsn > result.last_lsn) {
                    if (lsn != result.last_lsn + 1) throw Unavailable("incremental tail has a gap");
                    result.entries.push_back({lsn, std::string(user_payload(record))}); result.last_lsn = lsn;
                }
                if (!user && !confirmed) break;
                if (record.kind == Kind::ChangeMember) result.transfer = cursor.transfer = decode_membership(record.payload.substr(8));
                position.offset = offset; position.lsn = lsn; position.terminal = terminal;
                if (single) position.transport_lsn = explicit_commit(record.kind) ? watermark(record).lsn : 0;
            }
            if (single) {
                position.pending.assign(content.bytes, position.offset - start_offset);
                if (progress) *progress = {log.id, i + 1, position.offset, suffix.sealed || content.sealed};
            }
            if (single && next && result.last_lsn < next - 1) break;
        }
        if ((cursor.quorum_read || !pipelined_header(records.front().kind)) && result.last_lsn < certified)
            throw Unavailable("incremental tail cannot read a certified prefix");
        cursor.expected_applied = result.last_lsn;
        return result;
    } catch (...) {
        const auto retry = (cursor.preferred_replica + 1) % replicas.size();
        cursor = {}; cursor.quorum_read = quorum_read; cursor.preferred_replica = retry; cursor.observation_time = observation_time; throw;
    }
}

std::vector<ControlCommand> ShardJournal::controls(const std::vector<std::shared_ptr<Replica>>& replicas, const std::string& manifest) {
    replicas_valid(replicas); id_valid(manifest);
    const auto prefix = read_prefix(replicas, manifest);
    const auto records = parse(prefix.bytes); (void)plan_manifest(records);
    return manifest_controls(records, manifest, prefix.confirmed);
}

Tail ShardJournal::observe_tail(const std::vector<std::shared_ptr<Replica>>& replicas, const std::string& manifest_id) {
    replicas_valid(replicas); id_valid(manifest_id);
    std::vector<View> views;
    std::uint64_t capacity = 0;
    unsigned sealed = 0;
    for (const auto& replica : replicas) {
        try {
            auto view = replica->read(manifest_id);
            if (!view.capacity || view.capacity > max_chunk_bytes || view.data.size() > view.capacity ||
                (capacity && view.capacity != capacity)) throw Corrupt("invalid observed manifest capacity");
            capacity = view.capacity;
            if (view.sealed) ++sealed;
            views.push_back(std::move(view));
        } catch (const NotFound&) {} catch (const Unavailable&) {}
    }
    if (views.size() < quorum) throw Unavailable("manifest observation has no quorum");
    std::sort(views.begin(), views.end(), [](const auto& a, const auto& b) { return a.data.size() > b.data.size(); });
    for (const auto& view : views) {
        if (!std::string_view(views.front().data).starts_with(view.data)) throw Corrupt("divergent observed manifest prefixes");
    }
    if (sealed >= quorum) return {{}, 0, 0, true};
    // Longest observed suffix alone is not evidence of quorum progress. Every
    // replica contributes a complete append boundary; choose the third longest.
    const auto& bytes = views[quorum - 1].data;
    if (bytes.empty()) throw Unavailable("manifest header is not visible on a quorum");
    const auto records = parse(bytes);
    const auto plan = plan_manifest(records);
    (void)plan;
    Tail result;
    std::set<std::string> logs;
    for (std::size_t i = 1; i < records.size(); ++i) {
        if (records[i].kind == Kind::Activation || records[i].kind == Kind::Ready || snapshot_set(records[i].kind) || records[i].kind == Kind::StagingRef || records[i].kind == Kind::LogBoundary || control_record(records[i].kind)) continue;
        const auto [lsn, id] = decode_reference(records[i].payload);
        if (records[i].kind == Kind::LogRef) {
            if (!lsn || !logs.insert(id).second) throw Corrupt("invalid observed LogChunk reference");
            result.log_id = id; ++result.log_sequence;
        }
    }
    // A prepared root is observable before activation publishes its first log.
    // The caller may grant one activation interval when the ROOT changes; this
    // repeated empty tail must never count as continuing liveness progress.
    if (result.log_id.empty()) {
        if (plan.materialized && !plan.activated && std::any_of(records.begin(), records.end(),
                [](const auto& record) { return record.kind == Kind::StagingRef; }))
            result.activation_bytes = bytes.size();
        return result;
    }
    std::vector<std::uint64_t> lengths;
    capacity = 0; sealed = 0;
    for (const auto& replica : replicas) {
        try {
            const auto head = replica->head(result.log_id);
            if (!head.capacity || head.capacity > max_chunk_bytes || head.length > head.capacity ||
                (capacity && head.capacity != capacity)) throw Corrupt("invalid observed log capacity");
            capacity = head.capacity;
            lengths.push_back(head.length);
            if (head.sealed) ++sealed;
        } catch (const NotFound&) {} catch (const Unavailable&) {}
    }
    if (lengths.size() < quorum) throw Unavailable("log tail observation has no quorum");
    std::sort(lengths.begin(), lengths.end(), std::greater<>());
    result.length = lengths[quorum - 1]; result.sealed = sealed >= quorum;
    return result;
}

} // namespace chunkstore::fha
