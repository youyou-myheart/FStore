#include "fha/fha_manifest.hpp"

#include <algorithm>
#include <array>
#include <limits>
#include <set>
#include <utility>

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
    std::uint32_t value = ~0U;
    for (const unsigned char byte : bytes) {
        value ^= byte;
        for (int bit = 0; bit != 8; ++bit) value = (value >> 1) ^ (0xedb88320U & (0U - (value & 1U)));
    }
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

// A journal is single-writer within a generation. Its complete logical prefix
// is retained for catch-up; its maximum is explicitly bounded by capacity.
class Journal {
public:
    Journal(const std::vector<std::shared_ptr<Replica>>& replicas, std::string id, std::uint64_t capacity,
            const std::array<bool, 5>* available = nullptr)
        : replicas_(replicas), id_(std::move(id)), capacity_(capacity), available_(available) {}

    void create() {
        unsigned successes = 0;
        for (std::size_t i = 0; i < replicas_.size(); ++i) {
            if (available_ && !(*available_)[i]) continue;
            try { replicas_[i]->create(id_, capacity_); created_[i] = true; ++successes; }
            catch (const Unavailable&) {}
        }
        if (successes < quorum) throw Unavailable("metadata create did not reach quorum");
    }

    void append(std::string_view bytes) {
        if (bytes.size() > capacity_ - data_.size()) throw Conflict("metadata journal capacity exhausted");
        std::string target = data_; target.append(bytes);
        unsigned successes = 0;
        for (std::size_t i = 0; i < replicas_.size(); ++i) {
            if (available_ && !(*available_)[i]) continue;
            const auto& replica = replicas_[i];
            try {
                if (!created_[i]) { replica->create(id_, capacity_); created_[i] = true; }
                // Healthy replicas need only this small conditional write. In
                // particular, a heartbeat does not reread an ever-growing log.
                try {
                    replica->write(id_, data_.size(), bytes);
                    ++successes; continue;
                } catch (const Conflict&) {} catch (const NotFound&) {
                    replica->create(id_, capacity_);
                }
                bool accepted = false;
                for (unsigned attempt = 0; attempt < 4; ++attempt) {
                    View view;
                    try { view = replica->read(id_); }
                    catch (const NotFound&) { replica->create(id_, capacity_); view = replica->read(id_); }
                    if (view.capacity != capacity_) throw Corrupt("journal replica capacity disagreement");
                    if (view.sealed) break;
                    if (!std::string_view(target).starts_with(view.data)) throw Corrupt("divergent journal replica prefix");
                    if (view.data == target) { accepted = true; break; }
                    try {
                        replica->write(id_, view.data.size(), std::string_view(target).substr(view.data.size()));
                        accepted = true; break;
                    } catch (const Conflict&) {}
                }
                if (accepted) ++successes;
            } catch (const Unavailable&) {}
        }
        if (successes < quorum) throw Unavailable("journal append did not reach quorum; generation must be recovered");
        data_.swap(target);
    }

    std::size_t size() const noexcept { return data_.size(); }
    const std::string& id() const noexcept { return id_; }
private:
    const std::vector<std::shared_ptr<Replica>>& replicas_;
    std::string id_;
    std::uint64_t capacity_;
    std::string data_;
    std::array<bool, 5> created_{};
    const std::array<bool, 5>* available_;
};

// Seal a majority FIRST. A longest compatible prefix from those sealed
// replicas contains every earlier quorum-acknowledged append by intersection.
// Read failures after a successful seal do not contribute to this quorum.
std::string seal_read(const std::vector<std::shared_ptr<Replica>>& replicas, const std::string& id) {
    std::uint64_t capacity = 0;
    for (const auto& replica : replicas) {
        try {
            const auto view = replica->read(id);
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
                try { view = replica->read(id); }
                catch (const NotFound&) { replica->create(id, capacity); view = replica->read(id); }
                if (view.capacity != capacity) throw Corrupt("journal replica capacity disagreement");
                if (!view.sealed) {
                    try { replica->write(id, view.data.size(), {}, true); }
                    catch (const Conflict&) { continue; }
                    view = replica->read(id);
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
    return longest;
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

bool user_record(const Record& record, std::uint64_t& last, bool& stepped_down) {
    if (stepped_down) throw Corrupt("log record follows terminal StepDown");
    auto payload = record.payload;
    const auto lsn = take64(payload);
    switch (record.kind) {
    case Kind::UserCommand:
        if (last == UINT64_MAX || lsn != last + 1) throw Corrupt("noncontiguous user log LSN");
        last = lsn;
        return true;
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

struct ManifestPlan {
    bool materialized = false;
    bool activated = false;
    bool ready = false;
    std::uint64_t activation_lsn = 0;
    std::size_t activation_end = 0;
    std::uint64_t base_lsn = 0;
    std::string parent;
};
ManifestPlan plan_manifest(const std::vector<Record>& records) {
    if (records.empty() || (records.front().kind != Kind::Header && records.front().kind != Kind::HeaderV2)) {
        throw Corrupt("manifest has no durable header");
    }
    ManifestPlan plan;
    plan.materialized = records.front().kind == Kind::HeaderV2;
    plan.parent.assign(records.front().payload);
    if (!plan.parent.empty()) {
        try { id_valid(plan.parent); } catch (const std::invalid_argument&) { throw Corrupt("invalid parent manifest ID"); }
    }
    std::size_t end = 13 + records.front().payload.size();
    bool base = false, log = false;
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
        } else if (record.kind == Kind::BaseCheckpointRef) {
            if (!plan.materialized || base || log || plan.activated) throw Corrupt("invalid base checkpoint ordering");
            plan.base_lsn = decode_reference(record.payload).first; base = true;
        } else if (record.kind == Kind::LogRef) {
            decode_reference(record.payload); log = true;
        } else if (record.kind == Kind::CheckpointRef) {
            if (plan.materialized && !plan.ready) throw Corrupt("checkpoint precedes activation");
            decode_reference(record.payload);
        } else throw Corrupt("invalid manifest record kind");
    }
    return plan;
}

Recovery recover_generation(const std::vector<std::shared_ptr<Replica>>& replicas, const std::string& manifest,
                            std::set<std::string>& ancestors) {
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
        result = recover_generation(replicas, plan.parent, ancestors);
    }
    if (plan.materialized && !plan.activated) { ancestors.erase(manifest); return result; }
    std::set<std::string> references;
    bool stepped_down = false;
    for (std::size_t i = 1; i < records.size(); ++i) {
        const auto& record = records[i];
        if (record.kind == Kind::Activation || record.kind == Kind::Ready) {
            if (plan.activation_lsn > result.last_lsn) throw Corrupt("activation exceeds recovered baseline");
            continue;
        }
        const auto [lsn, id] = decode_reference(record.payload);
        if (ancestors.contains(id) || !references.insert(id).second) throw Corrupt("duplicate or cyclic manifest Chunk reference");
        const auto content = seal_read(replicas, id);
        const auto entries = parse(content);
        if (record.kind == Kind::LogRef) {
            if (result.last_lsn == UINT64_MAX || lsn != result.last_lsn + 1) throw Corrupt("noncontiguous LogChunk reference");
            for (const auto& entry : entries) {
                if (user_record(entry, result.last_lsn, stepped_down)) {
                    result.entries.push_back({result.last_lsn, std::string(entry.payload.substr(8))});
                }
            }
        } else {
            if (entries.size() != 1 || entries.front().kind != Kind::Checkpoint) throw Corrupt("invalid checkpoint Chunk");
            auto payload = entries.front().payload; const auto covered = take64(payload);
            if (covered != lsn || covered < result.checkpoint_lsn ||
                (record.kind != Kind::BaseCheckpointRef && covered > result.last_lsn)) {
                throw Corrupt("checkpoint coverage does not match committed log history");
            }
            if (record.kind == Kind::BaseCheckpointRef) result.last_lsn = covered;
            result.checkpoint_lsn = covered; result.checkpoint_data.assign(payload); result.has_checkpoint = true;
            std::erase_if(result.entries, [&](const auto& entry) { return entry.lsn <= covered; });
        }
    }
    ancestors.erase(manifest);
    return result;
}

Recovery tail_generation(const std::vector<std::shared_ptr<Replica>>& replicas, const std::string& manifest, Tail* progress) {
    const auto prefix = read_prefix(replicas, manifest);
    const auto records = parse(prefix.bytes);
    const auto plan = plan_manifest(records);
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
        if (record.kind == Kind::Activation || record.kind == Kind::Ready) continue;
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
    // An activation-only timeout bound, never a membership change. Indexing
    // remains in the original five-voter order for Journal catch-up state.
    std::array<bool, 5> available{true, true, true, true, true};
    Journal manifest;
    std::unique_ptr<Journal> log;
    bool prepared = false, active = false, failed = false;

    Impl(std::vector<std::shared_ptr<Replica>> nodes, std::string manifest_id, std::uint64_t limit)
        : replicas(std::move(nodes)), id(std::move(manifest_id)), capacity(limit), manifest(replicas, id, capacity, &available) {
        replicas_valid(replicas); id_valid(id);
        if (capacity < 64 || capacity > max_chunk_bytes) throw std::invalid_argument("metadata capacity must be in 64..8MiB");
    }
    void require_active() const {
        if (!active || failed) throw Conflict("journal generation is not active; recover through a new election");
    }
    void append_control(Kind operation) {
        require_active();
        std::string payload; u64(payload, last);
        const auto record = frame(operation, payload);
        failed = true;
        if (record.size() > capacity - log->size()) open_log();
        log->append(record);
        failed = false;
    }
    void open_log() {
        if (last == UINT64_MAX || next_log == UINT64_MAX) throw Conflict("journal LSN or log IDs exhausted");
        const auto name = id + "-l" + std::to_string(next_log++);
        auto replacement = std::make_unique<Journal>(replicas, name, capacity, &available);
        replacement->create();
        manifest.append(reference(Kind::LogRef, last + 1, name));
        log = std::move(replacement);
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
    impl_->manifest.append(frame(Kind::HeaderV2, parent_manifest_id));
    impl_->parent = parent_manifest_id; impl_->prepared = true; impl_->failed = false;
}

Recovery ShardJournal::activate() {
    if (!impl_->prepared || impl_->active || impl_->failed) throw Conflict("manifest candidate cannot activate");
    impl_->failed = true;
    // One timed-out voter must not add one timeout for every copied entry,
    // checkpoint seal, or manifest record. Cache reachability for this one
    // activation only, retaining a constant quorum of three. Returning voters
    // are retried by the next heartbeat/append, including after an exception.
    struct ResetAvailable {
        std::array<bool, 5>& flags;
        ~ResetAvailable() { flags.fill(true); }
    } reset{impl_->available};
    std::vector<std::shared_ptr<Replica>> reachable;
    for (std::size_t i = 0; i < impl_->replicas.size(); ++i) {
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
        recovered = recover_generation(reachable, impl_->parent, ancestors);
    }
    // Materialize the recovered state into this generation before publishing
    // activation. Sealed predecessor copies may contain a chosen suffix on
    // only one voter; new copies make the selected history quorum durable and
    // prevent later resurrection of an excluded minority ancestor suffix.
    if (recovered.has_checkpoint) {
        std::string payload; u64(payload, recovered.checkpoint_lsn); payload.append(recovered.checkpoint_data);
        const auto record = frame(Kind::Checkpoint, payload);
        if (record.size() > impl_->capacity) throw Conflict("recovered checkpoint exceeds Chunk capacity");
        const auto name = impl_->id + "-c" + std::to_string(impl_->next_checkpoint++);
        Journal checkpoint(impl_->replicas, name, impl_->capacity, &impl_->available);
        checkpoint.create(); checkpoint.append(record);
        if (seal_read(reachable, name) != record) throw Corrupt("copied checkpoint disagrees");
        impl_->manifest.append(reference(Kind::BaseCheckpointRef, recovered.checkpoint_lsn, name));
        impl_->last = recovered.checkpoint_lsn;
    }
    impl_->open_log();
    for (const auto& entry : recovered.entries) {
        if (impl_->last == UINT64_MAX || entry.lsn != impl_->last + 1) throw Corrupt("invalid recovered copy sequence");
        std::string payload; u64(payload, entry.lsn); payload.append(entry.data);
        const auto record = frame(Kind::UserCommand, payload);
        if (record.size() > impl_->capacity) throw Conflict("recovered entry exceeds Chunk capacity");
        if (record.size() > impl_->capacity - impl_->log->size()) impl_->open_log();
        impl_->log->append(record); impl_->last = entry.lsn;
    }
    if (impl_->last != recovered.last_lsn) throw Corrupt("recovered baseline length disagrees");
    std::string boundary; u64(boundary, impl_->last);
    impl_->manifest.append(frame(Kind::Activation, boundary));
    // Ready certifies the preceding Activation reached a quorum. Standbys can
    // therefore read an intersecting copy after the reachable quorum changes.
    impl_->manifest.append(frame(Kind::Ready, boundary));
    impl_->active = true; impl_->failed = false;
    return recovered;
}

void ShardJournal::append(std::uint64_t lsn, std::string_view data) {
    impl_->require_active();
    if (impl_->last == UINT64_MAX || lsn != impl_->last + 1) throw Conflict("append LSN must follow committed tail");
    std::string payload; u64(payload, lsn); payload.append(data);
    const auto record = frame(Kind::UserCommand, payload);
    if (record.size() > impl_->capacity) throw std::invalid_argument("log record exceeds Chunk capacity");
    impl_->failed = true;
    if (record.size() > impl_->capacity - impl_->log->size()) impl_->open_log();
    impl_->log->append(record);
    impl_->last = lsn; impl_->failed = false;
}

void ShardJournal::heartbeat() { impl_->append_control(Kind::Heartbeat); }

void ShardJournal::step_down() {
    impl_->append_control(Kind::StepDown);
    impl_->active = false;
}

void ShardJournal::checkpoint(std::uint64_t lsn, std::string_view data) {
    impl_->require_active();
    if (lsn != impl_->last) throw Conflict("checkpoint must cover the current applied log tail");
    std::string payload; u64(payload, lsn); payload.append(data);
    const auto record = frame(Kind::Checkpoint, payload);
    if (record.size() > impl_->capacity) throw std::invalid_argument("checkpoint exceeds Chunk capacity");
    if (impl_->next_checkpoint == UINT64_MAX) throw Conflict("checkpoint IDs exhausted");
    // A durable intent/barrier orders the checkpoint after all prior user
    // commands. Only the sealed data + manifest reference publish completion.
    impl_->append_control(Kind::CheckpointBarrier);
    impl_->failed = true;
    const auto name = impl_->id + "-c" + std::to_string(impl_->next_checkpoint++);
    Journal checkpoint(impl_->replicas, name, impl_->capacity, &impl_->available);
    checkpoint.create(); checkpoint.append(record);
    if (seal_read(impl_->replicas, name) != record) throw Corrupt("checkpoint replica contents disagree");
    impl_->manifest.append(reference(Kind::CheckpointRef, lsn, name));
    impl_->failed = false;
}

const std::string& ShardJournal::manifest_id() const noexcept { return impl_->id; }
std::uint64_t ShardJournal::last_lsn() const noexcept { return impl_->last; }
Tail ShardJournal::current_tail() const {
    impl_->require_active();
    return {impl_->log->id(), impl_->next_log, impl_->log->size(), false};
}
Recovery ShardJournal::recover(const std::vector<std::shared_ptr<Replica>>& replicas, const std::string& manifest_id) {
    replicas_valid(replicas); id_valid(manifest_id);
    // Bound timeout amplification across a long Manifest ancestry: probe each
    // physical voter once, then use the reachable subset for THIS recovery.
    // A missing local copy still proves reachability and may be reconstructed
    // while fencing. The quorum remains THREE, regardless of subset size.
    std::vector<std::shared_ptr<Replica>> reachable;
    reachable.reserve(replicas.size());
    for (const auto& replica : replicas) {
        try {
            replica->head(manifest_id);
            reachable.push_back(replica);
        } catch (const NotFound&) {
            reachable.push_back(replica);
        } catch (const Unavailable&) {}
    }
    if (reachable.size() < quorum) throw Unavailable("metadata recovery has fewer than three reachable voters");
    std::set<std::string> ancestors;
    return recover_generation(reachable, manifest_id, ancestors);
}

Recovery ShardJournal::tail(const std::vector<std::shared_ptr<Replica>>& replicas, const std::string& manifest_id, Tail* progress) {
    replicas_valid(replicas); id_valid(manifest_id);
    // Probe once so one unreachable voter does not add a timeout per log.
    std::vector<std::shared_ptr<Replica>> reachable;
    for (const auto& replica : replicas) {
        try { replica->head(manifest_id); reachable.push_back(replica); }
        catch (const NotFound&) { reachable.push_back(replica); }
        catch (const Unavailable&) {}
    }
    if (reachable.size() < quorum) throw Unavailable("metadata tail has fewer than three reachable voters");
    return tail_generation(reachable, manifest_id, progress);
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
        if (records[i].kind == Kind::Activation || records[i].kind == Kind::Ready) continue;
        const auto [lsn, id] = decode_reference(records[i].payload);
        if (records[i].kind == Kind::LogRef) {
            if (!lsn || !logs.insert(id).second) throw Corrupt("invalid observed LogChunk reference");
            result.log_id = id; ++result.log_sequence;
        }
    }
    // A prepared root is observable before activation publishes its first log.
    // The caller may grant one activation interval when the ROOT changes; this
    // repeated empty tail must never count as continuing liveness progress.
    if (result.log_id.empty()) return result;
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
