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
std::uint64_t DB::Put(std::string_view key, std::string_view value) { return PutAsync(std::string(key), std::string(value)).get(); }
std::uint64_t DB::Delete(std::string_view key) { return DeleteAsync(std::string(key)).get(); }
std::uint64_t DB::Write(const WriteBatch& batch) { return WriteAsync(batch).get(); }
async::Task<std::uint64_t> DB::PutAsync(std::string key, std::string value) {
    CheckOwner(); WriteBatch batch; batch.Put(key, value); co_return co_await WriteAsync(batch);
}
async::Task<std::uint64_t> DB::DeleteAsync(std::string key) {
    CheckOwner(); WriteBatch batch; batch.Delete(key); co_return co_await WriteAsync(batch);
}
async::Task<std::uint64_t> DB::WriteAsync(const WriteBatch& batch) {
    CheckOwner(); batch.CheckOwner();
    return SubmitAsync(batch.entries_);
}
async::Task<std::uint64_t> DB::WriteStampedAsync(const WriteBatch& batch, std::string key,
                                               std::function<std::string(std::uint64_t)> value) {
    CheckOwner(); batch.CheckOwner();
    if (!value) throw std::invalid_argument("missing commit value encoder");
    return SubmitAsync(batch.entries_, std::move(key), std::move(value));
}
async::Task<std::uint64_t> DB::SubmitAsync(std::vector<fha::KvMutation> entries, std::string stamp_key,
                                         std::function<std::string(std::uint64_t)> stamp) {
    CheckOwner();
    if (entries.empty()) throw std::invalid_argument("empty KV batch");
    std::vector<std::string> keys; keys.reserve(entries.size());
    for (const auto& entry : entries) {
        if (watch_ && entry.key.starts_with(fha::watch_root)) throw std::invalid_argument("reserved Watch history namespace");
        keys.push_back(entry.key);
    }
    auto rows = co_await rows_.lock(std::move(keys));
    const auto encode = [&](std::uint64_t assigned) {
    if (stamp) {
        auto found = entries.end();
        for (auto it = entries.begin(); it != entries.end(); ++it) if (it->key == stamp_key) {
            if (found != entries.end() || it->operation != fha::KvOperation::Put)
                throw std::invalid_argument("commit stamp requires one unique Put key");
            found = it;
        }
        if (found == entries.end()) throw std::invalid_argument("commit stamp key is absent from batch");
        found->value = stamp(assigned);
    }
    // Preserve the existing single-Put encoding as well as ordered batches.
    auto command = entries.size() == 1 && entries[0].operation == fha::KvOperation::Put
        ? fha::encode_set(entries[0].key, entries[0].value) : fha::encode_write_batch(entries);
    if (watch_ && std::any_of(entries.begin(), entries.end(), [&](const auto& entry) {
        return std::any_of(watch_->prefixes.begin(), watch_->prefixes.end(), [&](const auto& prefix) { return entry.key.starts_with(prefix); });
    })) command = fha::encode_watched(command, *watch_);
    return command;
    };
    co_return co_await instance_.propose_stamped_async(encode);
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
std::optional<std::string> DB::Get(std::string_view key, ReadOptions options) { return GetAsync(std::string(key), options).get(); }
async::Task<std::optional<std::string>> DB::GetAsync(std::string key, ReadOptions options) {
    const auto term = PrepareRead(options);
    auto result = co_await instance_.get_async(std::move(key));
    if (term) ValidateReadLease(*term);
    co_return result;
}
std::vector<Entry> DB::Scan(std::string_view prefix, std::optional<std::string_view> start_after,
                            std::size_t limit, ReadOptions options, bool* has_more) {
    auto result = ScanAsync(std::string(prefix), start_after ? std::optional<std::string>(*start_after) : std::nullopt, limit, options).get();
    if (has_more) *has_more = result.has_more;
    return std::move(result.entries);
}
async::Task<DB::ScanResult> DB::ScanAsync(std::string prefix, std::optional<std::string> start_after, std::size_t limit, ReadOptions options,
    std::optional<std::string> start, std::optional<std::string> end, bool reverse) {
    CheckOwner();
    if (limit > fha::max_set_batch_entries) throw std::invalid_argument("KV scan limit exceeds 4096");
    const auto term = PrepareRead(options);
    auto result = co_await instance_.scan_async(std::move(prefix), std::move(start_after), limit, options.scan_max_bytes, std::move(start), std::move(end), reverse);
    if (term) ValidateReadLease(*term);
    co_return ScanResult{std::move(result.entries), result.has_more};
}
async::Task<void> DB::CheckpointAsync() { CheckOwner(); co_await instance_.snapshot_async(); }
void DB::Checkpoint() { CheckOwner(); instance_.snapshot(); }
State DB::GetState() const {
    CheckOwner();
    const auto status = instance_.status();
    return {status.leader, status.last_applied};
}
void DB::ConfigureWatch(fha::WatchPolicy policy) {
    CheckOwner(); (void)fha::encode_watched(fha::encode_set("validate", ""), policy);
    watch_ = std::move(policy);
}
DB::WatchPage DB::Watch(std::string_view prefix, std::uint64_t from, std::size_t limit, std::size_t max_bytes) {
    const auto term = CheckReadLease();
    if (!watch_ || !limit || limit > 1024 || !max_bytes || from == UINT64_MAX) throw std::invalid_argument("invalid Watch configuration or page budget");
    WatchPage page; page.revision = GetState().last_applied;
    const auto floor = Get(std::string(fha::watch_root)+"floor", {ReadConsistency::Local});
    page.compacted = floor ? fha::watch_number(*floor) : page.revision;
    if (!from) { page.next_revision = page.revision+1; ValidateReadLease(term); return page; }
    if (from <= page.compacted) { page.next_revision = page.compacted+1; ValidateReadLease(term); return page; }
    const auto after = fha::watch_key(from-1);
    bool more = false;
    auto entries = Scan(std::string(fha::watch_root)+"events/", after, limit, {ReadConsistency::Local, max_bytes}, &more);
    for (const auto& entry : entries) {
        WatchBatch batch{fha::watch_number(std::string_view(entry.key).substr(entry.key.size()-16)), {}, {}};
        std::uint32_t index = 0;
        for (auto& mutation : fha::decode_mutations(entry.value)) {
            if (mutation.key.starts_with(prefix)) { batch.mutations.push_back(std::move(mutation)); batch.indexes.push_back(index); }
            ++index;
        }
        page.next_revision = batch.revision+1;
        if (!batch.mutations.empty()) page.batches.push_back(std::move(batch));
    }
    page.more = more;
    if (!more) page.next_revision = std::max(from, page.revision+1);
    ValidateReadLease(term); return page;
}
} // namespace chunkstore::kv
