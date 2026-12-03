#include "kv/replicated_kv.hpp"
#include "fha/fha_instance.hpp"

#include <algorithm>
#include <exception>

namespace chunkstore::kv {
void WriteBatch::CheckOwner() const {
    if (std::this_thread::get_id() != owner_) throw fha::Conflict("KV WriteBatch must execute on its owner OS thread");
}
WriteBatch::~WriteBatch() {
    if (std::this_thread::get_id() != owner_) std::terminate();
}
void WriteBatch::Add(fha::KvOperation operation, std::string_view key, std::string_view value) {
    CheckOwner();
    if (entries_.size() == fha::max_set_batch_entries) throw std::invalid_argument("KV batch exceeds 4096 operations");
    constexpr auto limit = fha::max_chunk_bytes - 21;
    if (limit - encoded_bytes_ < 8 || key.size() > limit - encoded_bytes_ - 8 ||
        value.size() > limit - encoded_bytes_ - 8 - key.size()) {
        throw std::invalid_argument("KV batch exceeds metadata Chunk capacity");
    }
    entries_.push_back({operation, std::string(key), std::string(value)});
    encoded_bytes_ += 8 + key.size() + value.size();
}
void WriteBatch::Put(std::string_view key, std::string_view value) { Add(fha::KvOperation::Put, key, value); }
void WriteBatch::Delete(std::string_view key) { Add(fha::KvOperation::Delete, key, {}); }
void WriteBatch::Clear() { CheckOwner(); entries_.clear(); encoded_bytes_ = 13; }
std::size_t WriteBatch::Count() const { CheckOwner(); return entries_.size(); }
bool WriteBatch::Contains(std::string_view key) const {
    CheckOwner();
    return std::any_of(entries_.begin(), entries_.end(), [&](const auto& entry) { return entry.key == key; });
}

DB::DB(fha::Instance& instance) : instance_(instance) {
    if (!instance_.has_kv_fsm()) throw fha::Conflict("replicated KV requires an attached KV FSM");
}
DB::~DB() {
    if (std::this_thread::get_id() != owner_) std::terminate();
}
void DB::CheckOwner() const {
    if (std::this_thread::get_id() != owner_) throw fha::Conflict("KV DB must execute on its owner OS thread");
}
std::uint64_t DB::Put(std::string_view key, std::string_view value) {
    CheckOwner();
    return instance_.propose(fha::encode_set(key, value));
}
std::uint64_t DB::Delete(std::string_view key) {
    CheckOwner();
    WriteBatch batch; batch.Delete(key);
    return Write(batch);
}
std::uint64_t DB::Write(const WriteBatch& batch) {
    CheckOwner(); batch.CheckOwner();
    return instance_.propose(fha::encode_write_batch(batch.entries_));
}
fha::ReadTerm DB::CheckReadLease() { CheckOwner(); return instance_.check_read_lease(); }
void DB::ValidateReadLease(fha::ReadTerm term) { CheckOwner(); instance_.validate_read_lease(term); }
void DB::ReadBarrier() { (void)CheckReadLease(); }
std::optional<fha::ReadTerm> DB::PrepareRead(ReadOptions options) {
    CheckOwner();
    switch (options.consistency) {
    case ReadConsistency::Linearizable: return CheckReadLease();
    case ReadConsistency::Local: return {};
    default: throw std::invalid_argument("unknown KV read consistency");
    }
}
std::optional<std::string> DB::Get(std::string_view key, ReadOptions options) {
    const auto term = PrepareRead(options);
    auto result = instance_.get(key);
    if (term) ValidateReadLease(*term);
    return result;
}
std::vector<Entry> DB::Scan(std::string_view prefix, std::optional<std::string_view> start_after,
                            std::size_t limit, ReadOptions options, bool* has_more) {
    CheckOwner();
    if (limit > fha::max_set_batch_entries) throw std::invalid_argument("KV scan limit exceeds 4096");
    const auto term = PrepareRead(options);
    bool more = false;
    auto result = instance_.scan(prefix, start_after, limit, options.scan_max_bytes, &more);
    if (term) ValidateReadLease(*term);
    if (has_more) *has_more = more;
    return result;
}
void DB::Checkpoint() { CheckOwner(); instance_.snapshot(); }
State DB::GetState() const {
    CheckOwner();
    const auto status = instance_.status();
    return {status.leader, status.last_applied};
}
} // namespace chunkstore::kv
