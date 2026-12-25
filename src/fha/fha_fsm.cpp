#include "fha/fha_fsm.hpp"
#include "common/chunk_id.hpp"

#include <algorithm>
#include <exception>
#include <limits>
#include <span>
#include <charconv>

namespace chunkstore::fha {
namespace {
constexpr std::string_view command_magic = "FKS1";
constexpr std::string_view snapshot_magic = "FKV1";
// The enclosing journal Entry/Checkpoint frame consumes 21 bytes.
constexpr std::size_t max_payload = max_chunk_bytes - 21;
constexpr std::size_t command_overhead = 17;

constexpr auto crc_table = [] {
    std::array<std::uint32_t, 256> table{};
    for (unsigned i = 0; i < table.size(); ++i) {
        auto value = i;
        for (unsigned bit = 0; bit < 8; ++bit) value = (value >> 1) ^ (0xedb88320U & (0U - (value & 1U)));
        table[i] = value;
    }
    return table;
}();
std::uint32_t crc_extend(std::uint32_t value, std::string_view bytes) {
    for (const unsigned char byte : bytes) value = crc_table[(value ^ byte) & 255] ^ (value >> 8);
    return value;
}
std::uint32_t crc32(std::string_view bytes) { return ~crc_extend(~0U, bytes); }

void put32(std::string& output, std::uint32_t value) {
    for (int shift = 24; shift >= 0; shift -= 8) output.push_back(static_cast<char>(value >> shift));
}
void put64(std::string& output, std::uint64_t value) {
    for (int shift = 56; shift >= 0; shift -= 8) output.push_back(static_cast<char>(value >> shift));
}
std::uint32_t take32(std::string_view& input) {
    if (input.size() < 4) throw Corrupt("short FSM integer");
    std::uint32_t value = 0;
    for (unsigned i = 0; i < 4; ++i) value = (value << 8) | static_cast<unsigned char>(input[i]);
    input.remove_prefix(4);
    return value;
}
std::uint64_t take64(std::string_view& input) {
    if (input.size() < 8) throw Corrupt("short FSM LSN or count");
    std::uint64_t value = 0;
    for (unsigned i = 0; i < 8; ++i) value = (value << 8) | static_cast<unsigned char>(input[i]);
    input.remove_prefix(8);
    return value;
}
std::string_view take_bytes(std::string_view& input, std::size_t length) {
    if (length > input.size()) throw Corrupt("short FSM byte string");
    const auto bytes = input.substr(0, length);
    input.remove_prefix(length);
    return bytes;
}
std::string_view checked_payload(std::string_view bytes, std::string_view magic, std::size_t minimum, std::size_t limit = max_payload) {
    if (bytes.size() < minimum || bytes.size() > limit || !bytes.starts_with(magic)) {
        throw Corrupt("invalid FSM record framing or version");
    }
    auto trailer = bytes.substr(bytes.size() - 4);
    const auto expected = take32(trailer);
    if (crc32(bytes.substr(0, bytes.size() - 4)) != expected) throw Corrupt("FSM record checksum mismatch");
    return bytes.substr(magic.size(), bytes.size() - magic.size() - 4);
}
bool dedup_key(std::string_view key) {
    return key.starts_with("fmaster/request/") || key.starts_with("fmaster/dedup-") ||
        key.starts_with("fuser/request/") ||
        (key.starts_with("fuser/pool/") && key.size() >= 27 && key.substr(27).starts_with("/request/"));
}
struct Set { std::string_view key, value; bool deleted = false; };
struct DecodedCommand {
    Set single{};
    std::optional<WatchPolicy> watch;
    std::vector<Set> batch;
    bool is_batch = false;
    std::span<const Set> entries() const {
        if (is_batch) return batch;
        return {&single, 1};
    }
};
Set take_set(std::string_view& bytes) {
    const auto key_length = take32(bytes), value_length = take32(bytes);
    const auto key = take_bytes(bytes, key_length), value = take_bytes(bytes, value_length);
    return {key, value};
}
DecodedCommand decode_command(std::string_view command) {
    if (command.starts_with("FKW1")) {
        auto frame = checked_payload(command, "FKW1", 32);
        WatchPolicy policy; policy.max_batches = take32(frame); policy.max_bytes = take64(frame);
        const auto count = take32(frame);
        if (!count || count > 8 || !policy.max_batches || policy.max_batches > 65536 ||
            policy.max_bytes < 1024 || policy.max_bytes > (1ULL << 30)) throw Corrupt("invalid watch retention policy");
        for (unsigned i = 0; i < count; ++i) {
            const auto length = take32(frame);
            if (!length || length > 4096) throw Corrupt("invalid watch prefix");
            policy.prefixes.emplace_back(take_bytes(frame, length));
        }
        if (!frame.starts_with(command_magic)) throw Corrupt("invalid nested watch command");
        auto decoded = decode_command(frame);
        for (const auto& entry : decoded.entries()) if (entry.key.starts_with(watch_root)) throw Corrupt("reserved watch history key");
        decoded.watch = std::move(policy); return decoded;
    }
    auto bytes = checked_payload(command, command_magic, 13);
    const auto operation = static_cast<unsigned char>(bytes.front());
    bytes.remove_prefix(1);
    DecodedCommand decoded;
    if (operation == 1) {
        decoded.single = take_set(bytes);
    } else if (operation == 3) {
        decoded.is_batch = true;
        const auto count = take32(bytes);
        if (!count || count > max_set_batch_entries || count > bytes.size() / 9) {
            throw Corrupt("invalid FSM Set batch size");
        }
        decoded.batch.reserve(count);
        for (std::uint32_t i = 0; i != count; ++i) {
            const auto kind = static_cast<unsigned char>(take_bytes(bytes, 1).front());
            if (kind != 1 && kind != 2) throw Corrupt("unknown FSM batch operation");
            auto entry = take_set(bytes);
            entry.deleted = kind == 2;
            if (entry.deleted && !entry.value.empty()) throw Corrupt("FSM Delete contains a value");
            decoded.batch.push_back(entry);
        }
        const auto order = [](const auto& a, const auto& b) { return a.key < b.key; };
        std::stable_sort(decoded.batch.begin(), decoded.batch.end(), order);
        std::size_t kept = 0;
        for (std::size_t begin = 0; begin < decoded.batch.size();) {
            auto end = begin + 1;
            while (end < decoded.batch.size() && decoded.batch[end].key == decoded.batch[begin].key) ++end;
            decoded.batch[kept++] = decoded.batch[end - 1];
            begin = end;
        }
        decoded.batch.resize(kept);
    } else throw Corrupt("unknown FSM operation");
    if (!bytes.empty()) throw Corrupt("trailing bytes in FSM Set command");
    return decoded;
}

}

std::string watch_number(std::uint64_t value) {
    constexpr char digits[] = "0123456789abcdef";
    std::string result(16, '0');
    for (unsigned i = 0; i < 16; ++i) { result[15-i] = digits[value & 15]; value >>= 4; }
    return result;
}
std::uint64_t watch_number(std::string_view value) {
    std::uint64_t result = 0;
    auto [end, ec] = std::from_chars(value.data(), value.data()+value.size(), result, 16);
    if (value.size()!=16 || ec!=std::errc{} || end!=value.data()+value.size()) throw Corrupt("invalid watch revision");
    return result;
}
std::string watch_key(std::uint64_t revision) { return std::string(watch_root) + "events/" + watch_number(revision); }
std::string encode_watched(std::string_view command, const WatchPolicy& policy) {
    if (!command.starts_with(command_magic)) throw std::invalid_argument("watch requires an ordinary KV command");
    std::string result("FKW1"); put32(result, policy.max_batches); put64(result, policy.max_bytes);
    put32(result, policy.prefixes.size());
    for (const auto& prefix : policy.prefixes) { put32(result, prefix.size()); result += prefix; }
    result += command; put32(result, crc32(result));
    (void)decode_command(result); return result;
}
std::vector<KvMutation> decode_mutations(std::string_view command) {
    const auto decoded = decode_command(command); std::vector<KvMutation> result;
    for (const auto& op : decoded.entries()) result.push_back({op.deleted ? KvOperation::Delete : KvOperation::Put, std::string(op.key), std::string(op.value)});
    return result;
}

std::string encode_set(std::string_view key, std::string_view value) {
    if (key.size() > max_payload - command_overhead || value.size() > max_payload - command_overhead - key.size()) {
        throw std::invalid_argument("FSM Set command exceeds metadata Chunk capacity");
    }
    std::string result;
    result.reserve(command_overhead + key.size() + value.size());
    result.append(command_magic);
    result.push_back(1);
    put32(result, static_cast<std::uint32_t>(key.size()));
    put32(result, static_cast<std::uint32_t>(value.size()));
    result.append(key);
    result.append(value);
    put32(result, crc32(result));
    return result;
}

namespace {
template<class Entry, class Operation>
std::string encode_batch(const std::vector<Entry>& entries, Operation operation) {
    if (entries.empty() || entries.size() > max_set_batch_entries)
        throw std::invalid_argument("KV batch requires 1..4096 operations");
    std::size_t total = 13;
    constexpr std::size_t overhead = 9;
    for (const auto& entry : entries) {
        const auto kind = operation(entry);
        if (kind != KvOperation::Put && kind != KvOperation::Delete)
            throw std::invalid_argument("unknown KV batch operation");
        if (kind == KvOperation::Delete && !entry.value.empty())
            throw std::invalid_argument("KV Delete contains a value");
        if (max_payload - total < overhead || entry.key.size() > max_payload - total - overhead ||
            entry.value.size() > max_payload - total - overhead - entry.key.size()) {
            throw std::invalid_argument("KV batch exceeds metadata Chunk capacity");
        }
        total += overhead + entry.key.size() + entry.value.size();
    }
    std::string result;
    result.reserve(total);
    result.append(command_magic); result.push_back(3);
    put32(result, static_cast<std::uint32_t>(entries.size()));
    for (const auto& entry : entries) {
        result.push_back(static_cast<char>(operation(entry)));
        put32(result, static_cast<std::uint32_t>(entry.key.size()));
        put32(result, static_cast<std::uint32_t>(entry.value.size()));
        result.append(entry.key); result.append(entry.value);
    }
    put32(result, crc32(result));
    return result;
}

} // namespace

std::string encode_set_batch(const std::vector<SetEntry>& entries) {
    if (entries.size() > max_set_batch_entries) throw std::invalid_argument("too many Set entries");
    std::vector<std::string_view> keys;
    keys.reserve(entries.size());
    for (const auto& entry : entries) keys.push_back(entry.key);
    std::sort(keys.begin(), keys.end());
    if (std::adjacent_find(keys.begin(), keys.end()) != keys.end()) throw std::invalid_argument("duplicate key in FSM Set batch");
    return encode_batch(entries, [](const auto&) { return KvOperation::Put; });
}

std::string encode_write_batch(const std::vector<KvMutation>& entries) {
    return encode_batch(entries, [](const auto& entry) { return entry.operation; });
}

void validate_set(std::string_view command) { (void)decode_command(command); }

std::size_t KvFsm::bucket_index(std::string_view key) noexcept {
    std::uint64_t hash = 14695981039346656037ULL;
    for (unsigned char byte : key) hash = (hash ^ byte) * 1099511628211ULL;
    // Do not reuse the low bits consumed by upstream Pool/Shard routing.
    return hash_chunk_index(hash ^ 0xd6e8feb86659fd93ULL) & (bucket_count - 1);
}

// Merge one iterator per bucket without constructing a second, global map or
// copying keys. Both Scan and FKV1 snapshots retain global byte order.
struct KvFsm::OrderedCursor {
    struct Entry { Values::const_iterator current, begin, end; std::string_view key; };
    static constexpr std::size_t none=bucket_count;
    std::array<Entry,bucket_count> entries{};
    std::array<std::size_t,bucket_count*2> winners{};
    std::string_view prefix, lower;
    std::string prefix_end;
    std::optional<std::string_view> upper;
    bool reverse;
    std::size_t choose(std::size_t left,std::size_t right) const {
        if(left==none)return right;
        if(right==none)return left;
        return (reverse ? entries[left].key>entries[right].key : entries[left].key<entries[right].key) ? left : right;
    }
    bool valid(const Values& bucket,Values::const_iterator it) const {
        return it!=bucket.end() && it->first>=lower && (!upper || it->first<*upper) && std::string_view(it->first).starts_with(prefix);
    }
    explicit OrderedCursor(const Buckets& buckets,std::string_view wanted={},
        std::optional<std::string_view> after=std::nullopt,std::optional<std::string_view> start=std::nullopt,
        std::optional<std::string_view> end=std::nullopt,bool backwards=false)
        :prefix(wanted),lower(start && *start>wanted ? *start : wanted),upper(end),reverse(backwards) {
        // Exclusive prefix end, including arbitrary binary prefixes and 0xff.
        prefix_end=prefix;
        while(!prefix_end.empty() && static_cast<unsigned char>(prefix_end.back())==255)prefix_end.pop_back();
        if(!prefix_end.empty()) {
            prefix_end.back()=static_cast<char>(static_cast<unsigned char>(prefix_end.back())+1);
            if(!upper || prefix_end<*upper)upper=prefix_end;
        }
        for(std::size_t i=0;i<bucket_count;++i) {
            const auto& bucket=buckets[i];auto it=bucket.end();
            if(reverse) {
                it=upper ? bucket.lower_bound(*upper) : bucket.end();
                if(after && (!upper || *after<*upper))it=bucket.lower_bound(*after);
                if(it!=bucket.begin())--it;else it=bucket.end();
            } else it=after && *after>=lower ? bucket.upper_bound(*after) : bucket.lower_bound(lower);
            winners[bucket_count+i]=none;
            if(valid(bucket,it)){entries[i]={it,bucket.begin(),bucket.end(),it->first};winners[bucket_count+i]=i;}
        }
        for(std::size_t i=bucket_count-1;i;--i)winners[i]=choose(winners[i*2],winners[i*2+1]);
    }
    bool empty() const {return winners[1]==none;}
    const Values::value_type& front() const {return *entries[winners[1]].current;}
    void advance() {
        const auto bucket=winners[1];auto& entry=entries[bucket];
        if(reverse){if(entry.current==entry.begin)entry.current=entry.end;else --entry.current;}
        else ++entry.current;
        if(entry.current==entry.end || entry.current->first<lower || (upper && entry.current->first>=*upper) ||
           !std::string_view(entry.current->first).starts_with(prefix))winners[bucket_count+bucket]=none;
        else entry.key=entry.current->first;
        for(std::size_t i=(bucket_count+bucket)/2;i;i/=2)winners[i]=choose(winners[i*2],winners[i*2+1]);
    }
};

// Merge generations (Active MemTable + Immutable MemTables + Frozen MemTable + Tiered SST Chunks)
// without materializing a global view. Newer values and tombstones always
// shadow older generations and SSTs, in either scan direction.
struct KvFsm::MergedCursor {
    OrderedCursor active;
    std::vector<ImmPtr> imm_holders;
    std::vector<OrderedCursor> imm_cursors;
    std::optional<OrderedCursor> old;
    std::optional<TieredSstEngine::Iterator> sst;
    const KvFsm& fsm;
    bool reverse;
    bool check_active_shadow = false;
    bool check_tomb_shadow = false;
    bool check_frozen_shadow = false;

    MergedCursor(const KvFsm& state, std::string_view prefix = {},
        std::optional<std::string_view> after = {}, std::optional<std::string_view> start = {},
        std::optional<std::string_view> end = {}, bool backwards = false)
        : active(state.buckets_, prefix, after, start, end, backwards), fsm(state), reverse(backwards),
          check_active_shadow(!active.empty()), check_frozen_shadow(bool(state.frozen_)) {
        if (!fsm.frozen_imms_.empty()) {
            imm_holders = fsm.frozen_imms_;
        } else {
            imm_holders = fsm.snapshot_imms();
        }
        imm_cursors.reserve(imm_holders.size());
        for (const auto& imm : imm_holders) {
            imm_cursors.emplace_back(imm->buckets, prefix, after, start, end, backwards);
        }
        if (fsm.frozen_) old.emplace(fsm.frozen_->buckets_, prefix, after, start, end, backwards);
        for (std::size_t i = 0; i < bucket_count; ++i) {
            if (!fsm.tombstones_[i].empty()) { check_tomb_shadow = true; break; }
        }
        if (fsm.tiered_snapshot_) {
            sst.emplace(fsm.tiered_snapshot_, prefix, after, start, end, backwards);
        } else if (fsm.tiered_ && !fsm.tiered_->empty()) {
            sst.emplace(fsm.tiered_->capture_snapshot(), prefix, after, start, end, backwards);
        }
        skip();
    }

    bool shadowed_by_active(std::string_view key, std::size_t b) const {
        return (check_active_shadow && fsm.buckets_[b].contains(key)) ||
               (check_tomb_shadow && fsm.tombstones_[b].contains(key));
    }

    bool shadowed_by_imms_before(std::string_view key, std::size_t b, std::size_t end_idx) const {
        for (std::size_t k = 0; k < end_idx; ++k) {
            if (imm_holders[k]->buckets[b].contains(key) || imm_holders[k]->tombstones[b].contains(key)) {
                return true;
            }
        }
        return false;
    }

    void skip() {
        for (std::size_t idx = 0; idx < imm_cursors.size(); ++idx) {
            auto& cur = imm_cursors[idx];
            while (!cur.empty()) {
                const auto& key = cur.front().first;
                const auto b = bucket_index(key);
                if (!shadowed_by_active(key, b) && !shadowed_by_imms_before(key, b, idx)) break;
                cur.advance();
            }
        }
        while (old && !old->empty()) {
            if (!check_active_shadow && !check_tomb_shadow && imm_holders.empty()) break;
            const auto& key = old->front().first; const auto b = bucket_index(key);
            if (!shadowed_by_active(key, b) && !shadowed_by_imms_before(key, b, imm_holders.size())) break;
            old->advance();
        }
        if (sst && (check_active_shadow || check_tomb_shadow || !imm_holders.empty() || check_frozen_shadow)) {
            while (!sst->empty()) {
                const auto key = sst->front().first; const auto b = bucket_index(key);
                const bool sh_active = shadowed_by_active(key, b);
                const bool sh_imm = shadowed_by_imms_before(key, b, imm_holders.size());
                const bool sh_frozen = check_frozen_shadow &&
                    (fsm.frozen_->buckets_[b].contains(key) || fsm.frozen_->tombstones_[b].contains(key));
                if (!sh_active && !sh_imm && !sh_frozen) break;
                sst->advance();
            }
        }
    }

    // Returns: 0 = active, 1 = old, 2 = sst, >= 100 = imm_cursors[winner - 100]
    int winner() const {
        int best = -1;
        std::string_view best_key;
        auto consider = [&](int src, std::string_view key) {
            if (best < 0 || (reverse ? key > best_key : key < best_key)) {
                best = src;
                best_key = key;
            }
        };
        if (!active.empty()) consider(0, active.front().first);
        for (std::size_t idx = 0; idx < imm_cursors.size(); ++idx) {
            if (!imm_cursors[idx].empty()) consider(100 + static_cast<int>(idx), imm_cursors[idx].front().first);
        }
        if (old && !old->empty()) consider(1, old->front().first);
        if (sst && !sst->empty()) consider(2, sst->front().first);
        return best;
    }
    bool empty() const {
        if (!active.empty()) return false;
        for (const auto& c : imm_cursors) if (!c.empty()) return false;
        return (!old || old->empty()) && (!sst || sst->empty());
    }
    std::pair<std::string_view, std::string_view> front() const {
        const int w = winner();
        if (w == 0) return {active.front().first, active.front().second};
        if (w == 1) return {old->front().first, old->front().second};
        if (w == 2) return {sst->front().first, sst->front().second};
        const auto& f = imm_cursors[static_cast<std::size_t>(w - 100)].front();
        return {f.first, f.second};
    }
    void advance() {
        const int w = winner();
        if (w == 0) active.advance();
        else if (w == 1) old->advance();
        else if (w == 2) sst->advance();
        else if (w >= 100) imm_cursors[static_cast<std::size_t>(w - 100)].advance();
        else return;
        skip();
    }
};

std::vector<KvFsm::ImmPtr> KvFsm::snapshot_imms() const {
    if (imm_count_.load(std::memory_order_acquire) == 0) return {};
    std::lock_guard lock(imm_mu_);
    std::vector<ImmPtr> out;
    out.reserve(imm_queue_.size());
    // Return newest -> oldest for lookup/merge precedence.
    for (auto it = imm_queue_.rbegin(); it != imm_queue_.rend(); ++it) {
        out.push_back(*it);
    }
    return out;
}

const std::string* KvFsm::lookup(std::string_view key) const {
    const auto i = bucket_index(key);
    const auto found = buckets_[i].find(key);
    if (found != buckets_[i].end()) return &found->second;
    if (!frozen_ || tombstones_[i].contains(key)) return nullptr;
    const auto old = frozen_->buckets_[i].find(key);
    return old == frozen_->buckets_[i].end() ? nullptr : &old->second;
}
std::optional<std::string> KvFsm::lookup_below_active(std::string_view key) const {
    const auto i = bucket_index(key);
    if (tombstones_[i].contains(key)) return std::nullopt;
    if (imm_count_.load(std::memory_order_acquire) > 0) {
        const auto imms = snapshot_imms();
        for (const auto& imm : imms) {
            const auto it = imm->buckets[i].find(key);
            if (it != imm->buckets[i].end()) return it->second;
            if (imm->tombstones[i].contains(key)) return std::nullopt;
        }
    }
    if (frozen_) {
        const auto old = frozen_->buckets_[i].find(key);
        if (old != frozen_->buckets_[i].end()) return old->second;
        if (frozen_->tombstones_[i].contains(key)) return std::nullopt;
    }
    if (tiered_) {
        const auto res = tiered_->get(key);
        if (res.status == SstLookupStatus::Found) return res.value;
    }
    return std::nullopt;
}
bool KvFsm::exists_below_active(std::string_view key) const {
    const auto i = bucket_index(key);
    if (imm_count_.load(std::memory_order_acquire) > 0) {
        const auto imms = snapshot_imms();
        for (const auto& imm : imms) {
            if (imm->buckets[i].contains(key)) return true;
            if (imm->tombstones[i].contains(key)) return false;
        }
    }
    if (frozen_) {
        if (frozen_->buckets_[i].contains(key)) return true;
        if (frozen_->tombstones_[i].contains(key)) return false;
    }
    if (tiered_) {
        return tiered_->get(key).status == SstLookupStatus::Found;
    }
    return false;
}
void KvFsm::account_remove(std::string_view key, std::string_view value) {
    --size_; key_bytes_ -= key.size(); value_bytes_ -= value.size();
    if (dedup_key(key)) { --dedup_keys_; dedup_bytes_ -= key.size() + value.size(); }
}
void KvFsm::account_add(std::string_view key, std::string_view value) {
    ++size_; key_bytes_ += key.size(); value_bytes_ += value.size();
    if (dedup_key(key)) { ++dedup_keys_; dedup_bytes_ += key.size() + value.size(); }
}
std::uint64_t KvFsm::snapshot_bytes() const { check_owner(); return 28 + last_command_.size() + 8 * size_ + key_bytes_ + value_bytes_; }
SnapshotSource KvFsm::freeze_snapshot() {
    check_owner();
    if (frozen_) throw Conflict("previous checkpoint generation is still retained");
    auto old = std::make_unique<KvFsm>();
    old->last_command_ = last_command_; // Allocate before the atomic generation switch.
    old->last_applied_ = last_applied_; old->size_ = size_;
    old->key_bytes_ = key_bytes_; old->value_bytes_ = value_bytes_;
    old->dedup_keys_ = dedup_keys_; old->dedup_bytes_ = dedup_bytes_;
    old->physical_bytes_ = physical_bytes_;
    if (tiered_) {
        old->frozen_imms_ = snapshot_imms();
        old->tiered_snapshot_ = tiered_->capture_snapshot();
    }
    SnapshotSource source = [view = old.get()](const SnapshotSink& sink) { view->snapshot_unchecked(sink); };
    old->buckets_.swap(buckets_);
    if (tiered_) old->tombstones_.swap(tombstones_);
    frozen_ = std::move(old);
    physical_bytes_ = 0; merge_bucket_ = 0; frozen_reading_ = true;
    return source;
}
void KvFsm::finish_snapshot() { check_owner(); frozen_reading_ = false; }
bool KvFsm::snapshot_pending() const { check_owner(); return bool(frozen_); }
bool KvFsm::merge_snapshot(std::size_t budget) {
    check_owner();
    if (!frozen_) return true;
    if (frozen_reading_) return false;
    std::uint64_t moved_bytes = 0;
    while (merge_bucket_ < bucket_count) {
        auto& old = frozen_->buckets_[merge_bucket_];
        if (!old.empty()) {
            if (!budget--) return false;
            auto it = old.begin(); const auto charge = estimated_entry_overhead + it->first.size() + it->second.size();
            if (moved_bytes >= 256 * 1024) return false;
            moved_bytes += charge;
            auto& active = buckets_[merge_bucket_]; auto& tombs = tombstones_[merge_bucket_];
            const auto tomb = tombs.find(it->first);
            frozen_->physical_bytes_ -= charge;
            if (tomb != tombs.end()) {
                if (!tiered_ || tiered_->get(it->first).status != SstLookupStatus::Found) {
                    physical_bytes_ -= estimated_entry_overhead + tomb->size(); tombs.erase(tomb);
                }
                old.erase(it);
            } else if (active.contains(it->first)) old.erase(it);
            else { active.insert(old.extract(it)); physical_bytes_ += charge; }
            continue;
        }
        if (tiered_) {
            auto& old_tombs = frozen_->tombstones_[merge_bucket_];
            if (!old_tombs.empty()) {
                if (!budget--) return false;
                auto it = old_tombs.begin();
                const auto charge = estimated_entry_overhead + it->size();
                frozen_->physical_bytes_ -= charge;
                auto& active = buckets_[merge_bucket_]; auto& tombs = tombstones_[merge_bucket_];
                if (!active.contains(*it) && !tombs.contains(*it)) {
                    tombs.insert(old_tombs.extract(it));
                    physical_bytes_ += charge;
                } else {
                    old_tombs.erase(it);
                }
                continue;
            }
        }
        ++merge_bucket_;
    }
    frozen_.reset();
    maybe_flush_memtable();
    return true;
}

KvFsm::KvFsm() : KvFsm(KvFsmOptions{}) {}
KvFsm::KvFsm(KvFsmOptions options) : owner_(std::this_thread::get_id()), options_(std::move(options)) {
    if (options_.mode == FsmMode::Tiered) {
        TieredSstEngine::Options sst_opts;
        sst_opts.sst_dir = options_.sst_dir;
        sst_opts.block_cache_bytes = options_.block_cache_bytes;
        sst_opts.l0_compaction_trigger = options_.l0_compaction_trigger;
        sst_opts.l1_target_file_bytes = options_.l1_target_file_bytes;
        sst_opts.l1_max_bytes = options_.l1_max_bytes;
        sst_opts.level_multiplier = options_.level_multiplier;
        sst_opts.async_compaction = options_.async_compaction;
        sst_opts.custom_store = options_.custom_sst_store;
        tiered_ = std::make_unique<TieredSstEngine>(std::move(sst_opts));
        if (options_.async_flush) {
            flush_thread_ = std::thread([this] { flush_loop(); });
        }
    }
}
void KvFsm::stop_background() {
    if (flush_thread_.joinable()) {
        {
            std::lock_guard lock(imm_mu_);
            flush_stop_ = true;
        }
        imm_cv_.notify_all();
        flush_thread_.join();
    }
    if (tiered_) tiered_->wait_for_compaction();
}
KvFsm::~KvFsm() {
    // Every bucket and its nodes must be destroyed on the allocating owner.
    if (std::this_thread::get_id() != owner_ || frozen_reading_) std::terminate();
    stop_background();
}
BackpressureState KvFsm::backpressure_state() const {
    if (!tiered_) return BackpressureState::None;
    const std::size_t imms = imm_count_.load(std::memory_order_acquire);
    const std::size_t l0 = tiered_->l0_count();
    if ((options_.max_imm_tables > 0 && imms >= options_.max_imm_tables) ||
        (options_.l0_stop_trigger > 0 && l0 >= options_.l0_stop_trigger)) {
        return BackpressureState::Hard;
    }
    if (imms >= 2 || (options_.l0_slowdown_trigger > 0 && l0 >= options_.l0_slowdown_trigger)) {
        return BackpressureState::Soft;
    }
    return BackpressureState::None;
}
TieredStats KvFsm::tiered_stats() const {
    check_owner();
    return tiered_ ? tiered_->stats() : TieredStats{};
}
void KvFsm::flush_loop() {
    std::unique_lock lock(imm_mu_);
    for (;;) {
        imm_cv_.wait(lock, [&] { return flush_stop_ || !imm_queue_.empty(); });
        if (flush_stop_ && imm_queue_.empty()) break;
        ImmPtr imm = imm_queue_.front();
        flush_active_ = true;
        lock.unlock();

        std::vector<SstRecord> records;
        std::size_t total = 0;
        for (std::size_t i = 0; i < bucket_count; ++i) {
            total += imm->buckets[i].size() + imm->tombstones[i].size();
        }
        records.reserve(total);
        for (std::size_t i = 0; i < bucket_count; ++i) {
            for (const auto& [k, v] : imm->buckets[i]) records.push_back({k, v, false});
            for (const auto& k : imm->tombstones[i]) records.push_back({k, {}, true});
        }
        std::sort(records.begin(), records.end(),
            [](const SstRecord& a, const SstRecord& b) { return a.key < b.key; });

        bool ok = false;
        try {
            if (!records.empty()) tiered_->flush(records);
            ok = true;
        } catch (...) {
            ok = false;
        }

        lock.lock();
        flush_active_ = false;
        if (ok) {
            imm_bytes_.fetch_sub(imm->bytes, std::memory_order_relaxed);
            imm_queue_.pop_front();
            imm_count_.store(imm_queue_.size(), std::memory_order_release);
            imm_cv_.notify_all();
        } else {
            // Keep imm in queue so readers still see it; back off briefly before retry or stop.
            imm_cv_.notify_all();
            if (flush_stop_) break;
            imm_cv_.wait_for(lock, std::chrono::milliseconds(10), [&] { return flush_stop_; });
        }
    }
}
void KvFsm::wait_for_background() {
    check_owner();
    if (!tiered_) return;
    if (options_.async_flush) {
        std::unique_lock lock(imm_mu_);
        imm_cv_.wait(lock, [&] { return imm_queue_.empty() && !flush_active_; });
    }
    tiered_->wait_for_compaction();
}
void KvFsm::flush_memtable() {
    check_owner();
    if (!tiered_ || frozen_) return;
    if (options_.async_flush) {
        std::unique_lock lock(imm_mu_);
        imm_cv_.wait(lock, [&] { return imm_queue_.empty() && !flush_active_; });
    }
    std::vector<SstRecord> records;
    std::size_t total = 0;
    for (std::size_t i = 0; i < bucket_count; ++i) {
        total += buckets_[i].size() + tombstones_[i].size();
    }
    if (total == 0) return;
    records.reserve(total);
    for (std::size_t i = 0; i < bucket_count; ++i) {
        for (const auto& [k, v] : buckets_[i]) records.push_back({k, v, false});
        for (const auto& k : tombstones_[i]) records.push_back({k, {}, true});
    }
    std::sort(records.begin(), records.end(),
        [](const SstRecord& a, const SstRecord& b) { return a.key < b.key; });
    tiered_->flush(records);
    for (auto& b : buckets_) b.clear();
    for (auto& t : tombstones_) t.clear();
    physical_bytes_ = 0;
}
void KvFsm::compact_ssts() {
    check_owner();
    if (!tiered_) return;
    flush_memtable();
    tiered_->compact_all();
}
void KvFsm::maybe_flush_memtable() {
    if (!tiered_ || frozen_ || options_.memtable_flush_bytes == 0 ||
        physical_bytes_ < options_.memtable_flush_bytes) {
        return;
    }
    if (options_.async_flush) {
        auto imm = std::make_shared<ImmMemTable>();
        imm->buckets.swap(buckets_);
        imm->tombstones.swap(tombstones_);
        imm->bytes = physical_bytes_;
        physical_bytes_ = 0;
        {
            std::lock_guard lock(imm_mu_);
            imm_queue_.push_back(std::move(imm));
            imm_count_.store(imm_queue_.size(), std::memory_order_release);
            imm_bytes_.fetch_add(imm_queue_.back()->bytes, std::memory_order_relaxed);
        }
        imm_cv_.notify_one();
    } else {
        flush_memtable();
    }
}
void KvFsm::check_owner() const {
    if (std::this_thread::get_id() != owner_) throw Conflict("FSM must execute on its owner OS thread");
}
void KvFsm::validate(std::string_view command) const { check_owner(); validate_set(command); }

KvFsm::Capacity KvFsm::capacity() const {
    check_owner();
    return {size_, key_bytes_, value_bytes_, dedup_keys_, dedup_bytes_,
            physical_bytes_ + (frozen_ ? frozen_->physical_bytes_ : 0), last_command_.size(), watch_bytes_};
}
std::uint64_t KvFsm::reservation(std::string_view command, bool pending) const {
    check_owner();
    const auto decoded = decode_command(command);
    std::uint64_t added = 0, removed = 0;
    for (const auto& op : decoded.entries()) {
        if (!op.deleted) added += estimated_entry_overhead + op.key.size() + op.value.size();
        else if ((frozen_ || tiered_) && exists_below_active(op.key) &&
                 !tombstones_[bucket_index(op.key)].contains(op.key)) added += estimated_entry_overhead + op.key.size();
        if (!pending) {
            const auto& bucket = buckets_[bucket_index(op.key)];
            if (const auto found = bucket.find(op.key); found != bucket.end())
                removed += estimated_entry_overhead + found->first.size() + found->second.size();
        }
    }
    if (decoded.watch) {
        std::uint64_t bytes = 13;
        for (const auto& op : decoded.entries()) if (std::any_of(decoded.watch->prefixes.begin(), decoded.watch->prefixes.end(),
            [&](const auto& p) { return op.key.starts_with(p); })) bytes += 9 + op.key.size() + op.value.size();
        added += (bytes <= decoded.watch->max_bytes ? bytes : 0) + 512;
    }
    // An atomic Delete+receipt batch can reclaim its own keys. Never borrow
    // credits from another proposal, which may change/delete those keys first.
    return added > removed ? added - removed : 0;
}

void KvFsm::load_watch_index() {
    if (watch_loaded_) return;
    std::deque<std::pair<std::uint64_t, std::uint64_t>> rebuilt; std::uint64_t bytes = 0;
    const std::string prefix = std::string(watch_root) + "events/";
    MergedCursor cursor(*this, prefix);
    while (!cursor.empty()) {
        const auto& entry = cursor.front(); const auto revision = watch_number(std::string_view(entry.first).substr(prefix.size()));
        rebuilt.emplace_back(revision, entry.first.size()+entry.second.size()); bytes += rebuilt.back().second;
        if (rebuilt.size() > 65536) throw Corrupt("watch history exceeds hard retention bound");
        cursor.advance();
    }
    watch_index_.swap(rebuilt); watch_bytes_ = bytes; watch_loaded_ = true;
}

void KvFsm::apply(std::uint64_t lsn, std::string_view command) {
    check_owner();
    auto decoded = decode_command(command);
    if (lsn == last_applied_ && lsn != 0 && command == last_command_) return;
    if (last_applied_ == std::numeric_limits<std::uint64_t>::max() || lsn != last_applied_ + 1) {
        throw Conflict("FSM apply requires the next contiguous LSN or an identical last-command retry");
    }
    // Ordinary single Put keeps the original allocation path. History staging
    // and its rollback bookkeeping are only needed by watched/batch commands.
    if (!decoded.watch && !decoded.is_batch) {
        std::string retry(command);
        const auto index = bucket_index(decoded.single.key);
        auto& bucket = buckets_[index];
        const auto existing = bucket.find(decoded.single.key);
        std::string value(decoded.single.value);
        if (existing == bucket.end()) {
            const auto prior = (frozen_ || tiered_) ? lookup_below_active(decoded.single.key) : std::nullopt;
            // Allocate first; an old-generation value remains immutable.
            bucket.emplace(std::string(decoded.single.key), std::move(value));
            if (prior) {
                value_bytes_ = value_bytes_ - prior->size() + decoded.single.value.size();
                if (dedup_key(decoded.single.key)) dedup_bytes_ = dedup_bytes_ - prior->size() + decoded.single.value.size();
            } else account_add(decoded.single.key, decoded.single.value);
            physical_bytes_ += estimated_entry_overhead + decoded.single.key.size() + decoded.single.value.size();
        } else {
            value_bytes_ = value_bytes_ - existing->second.size() + value.size();
            if (dedup_key(existing->first)) dedup_bytes_ = dedup_bytes_ - existing->second.size() + value.size();
            physical_bytes_ = physical_bytes_ - existing->second.size() + value.size();
            existing->second.swap(value);
        }
        if (frozen_ || tiered_) {
            auto& tombs = tombstones_[index];
            if (const auto tomb = tombs.find(decoded.single.key); tomb != tombs.end()) {
                physical_bytes_ -= estimated_entry_overhead + tomb->size(); tombs.erase(tomb);
            }
        }
        last_command_.swap(retry); last_applied_ = lsn;
        maybe_flush_memtable();
        return;
    }
    std::vector<SetEntry> generated;
    std::size_t prune = 0;
    std::uint64_t history_bytes = watch_bytes_;
    bool indexed = false, published = false;
    struct Rollback {
        std::deque<std::pair<std::uint64_t, std::uint64_t>>& index; bool& indexed; bool& published;
        ~Rollback() { if (indexed && !published) index.pop_back(); }
    } rollback{watch_index_, indexed, published};
    if (decoded.watch) {
        load_watch_index(); history_bytes = watch_bytes_;
        std::vector<KvMutation> observed;
        for (const auto& op : decoded.entries()) if (std::any_of(decoded.watch->prefixes.begin(), decoded.watch->prefixes.end(),
            [&](const auto& p) { return op.key.starts_with(p); }))
            observed.push_back({op.deleted ? KvOperation::Delete : KvOperation::Put, std::string(op.key), std::string(op.value)});
        const auto floor_key = std::string(watch_root)+"floor";
        const auto saved = get(floor_key);
        std::uint64_t floor = saved ? watch_number(*saved) : lsn-1;
        std::string event = observed.empty() ? std::string{} : encode_write_batch(observed);
        const auto event_key = watch_key(lsn);
        const auto charge = event.empty() ? 0 : event.size()+event_key.size();
        const bool oversized = charge > decoded.watch->max_bytes;
        while (prune < watch_index_.size() && (oversized ||
            history_bytes+charge > decoded.watch->max_bytes || watch_index_.size()-prune+(charge ? 1 : 0) > decoded.watch->max_batches)) {
            const auto& old = watch_index_[prune++]; history_bytes -= old.second; floor = std::max(floor, old.first);
        }
        if (oversized) floor = lsn;
        generated.reserve(prune+2); // Stable views; ordinary commands allocate no history staging.
        if (!decoded.is_batch) { decoded.batch.push_back(decoded.single); decoded.is_batch = true; }
        for (std::size_t i=0; i<prune; ++i) {
            generated.push_back({watch_key(watch_index_[i].first), {}});
            decoded.batch.push_back({generated.back().key, {}, true});
        }
        if (charge && !oversized) {
            generated.push_back({event_key, std::move(event)});
            decoded.batch.push_back({generated.back().key, generated.back().value});
            watch_index_.emplace_back(lsn, charge); indexed = true; history_bytes += charge;
        }
        if (!saved || floor != watch_number(*saved)) {
            generated.push_back({floor_key, watch_number(floor)});
            decoded.batch.push_back({generated.back().key, generated.back().value});
        }
    }
    // Allocate every replacement before mutating any bucket or applied position.
    std::string retry(command);
    {
        // Allocate nodes, key/value strings and retry identity before touching
        // live state. All maps use the same allocator and nonthrowing byte
        // comparator: node transfer and string swap below cannot allocate.
        Buckets replacements;
        std::optional<Tombstones> deleted;
        if (frozen_ || tiered_) deleted.emplace();
        for (const auto& op : decoded.entries()) {
            const auto i = bucket_index(op.key);
            if (!op.deleted) replacements[i].emplace(std::string(op.key), std::string(op.value));
            else if ((frozen_ || tiered_) && exists_below_active(op.key) && !tombstones_[i].contains(op.key))
                (*deleted)[i].emplace(op.key);
        }
        for (const auto& op : decoded.entries()) if (op.deleted) {
            const auto i = bucket_index(op.key); auto& bucket = buckets_[i]; auto& tombs = tombstones_[i];
            const auto found = bucket.find(op.key);
            if (found != bucket.end()) {
                account_remove(op.key, found->second);
                physical_bytes_ -= estimated_entry_overhead + found->first.size() + found->second.size(); bucket.erase(found);
            } else if (frozen_ || tiered_) {
                if (const auto prior = lookup_below_active(op.key)) account_remove(op.key, *prior);
            }
            if (deleted) if (const auto tomb = (*deleted)[i].find(op.key); tomb != (*deleted)[i].end()) {
                physical_bytes_ += estimated_entry_overhead + tomb->size(); tombs.insert((*deleted)[i].extract(tomb));
            }
        }
        // Keep grouped bucket traversal and the one-lookup overwrite path.
        // Ordinary batches should not pay another map lookup for layering.
        for (std::size_t i = 0; i < bucket_count; ++i) {
            auto& bucket = buckets_[i]; auto& staged = replacements[i]; auto& tombs = tombstones_[i];
            for (auto current = staged.begin(); current != staged.end();) {
                const auto existing = bucket.find(current->first);
                if (existing != bucket.end()) {
                    value_bytes_ = value_bytes_ - existing->second.size() + current->second.size();
                    physical_bytes_ = physical_bytes_ - existing->second.size() + current->second.size();
                    if (dedup_key(current->first)) dedup_bytes_ = dedup_bytes_ - existing->second.size() + current->second.size();
                    existing->second.swap(current->second); ++current;
                } else {
                    const auto prior = (frozen_ || tiered_) ? lookup_below_active(current->first) : std::nullopt;
                    if (prior) {
                        value_bytes_ = value_bytes_ - prior->size() + current->second.size();
                        if (dedup_key(current->first)) dedup_bytes_ = dedup_bytes_ - prior->size() + current->second.size();
                    } else account_add(current->first, current->second);
                    if (frozen_ || tiered_) if (const auto tomb = tombs.find(current->first); tomb != tombs.end()) {
                        physical_bytes_ -= estimated_entry_overhead + tomb->size(); tombs.erase(tomb);
                    }
                    physical_bytes_ += estimated_entry_overhead + current->first.size() + current->second.size();
                    const auto next = current++; bucket.insert(staged.extract(next));
                }
            }
        }
    }

    last_command_.swap(retry);
    last_applied_ = lsn;
    if (decoded.watch) { while (prune--) watch_index_.pop_front(); watch_bytes_ = history_bytes; }
    published = true;
    maybe_flush_memtable();
}

std::string KvFsm::snapshot() const {
    std::string result;
    snapshot_to([&](std::string_view part) { result.append(part); });
    return result;
}

void KvFsm::snapshot_to(const SnapshotSink& sink) const {
    check_owner();
    snapshot_unchecked(sink);
}

void KvFsm::snapshot_unchecked(const SnapshotSink& sink) const {
    std::uint32_t checksum = ~0U;
    const auto emit = [&](std::string_view bytes) {
        while (!bytes.empty()) {
            const auto part = bytes.substr(0, 64 * 1024);
            checksum = crc_extend(checksum, part);
            sink(part); bytes.remove_prefix(part.size());
        }
    };
    std::string header(snapshot_magic); put64(header, last_applied_); put64(header, size_);
    put32(header, last_command_.size()); emit(header); emit(last_command_);
    for (MergedCursor cursor(*this); !cursor.empty(); cursor.advance()) {
        const auto& [key, value] = cursor.front();
        std::string sizes; put32(sizes, key.size()); put32(sizes, value.size()); emit(sizes); emit(key); emit(value);
    }
    std::string trailer; put32(trailer, ~checksum); sink(trailer);
}

void Fsm::restore_from(std::uint64_t lsn, std::uint64_t bytes, const SnapshotSource& source) {
    std::string image;
    source([&](std::string_view part) {
        if (image.size() > bytes || part.size() > bytes - image.size()) throw Corrupt("checkpoint exceeds declared length");
        image.append(part);
    });
    if (image.size() != bytes) throw Corrupt("checkpoint shorter than declared length");
    restore(lsn, image);
}

void KvFsm::restore(std::uint64_t lsn, std::string_view snapshot_bytes) {
    restore_from(lsn, snapshot_bytes.size(), [&](const SnapshotSink& sink) { sink(snapshot_bytes); });
}

void KvFsm::restore_from(std::uint64_t lsn, std::uint64_t bytes, const SnapshotSource& source) {
    check_owner();
    if (frozen_reading_) throw Conflict("cannot restore while checkpoint reader is active");
    while (!merge_snapshot(4096)) {}
    if (tiered_) wait_for_background();
    if (lsn == 0 && bytes == 0) {
        source([](std::string_view part) { if (!part.empty()) throw Corrupt("nonempty initial checkpoint"); });
        for (auto& bucket : buckets_) bucket.clear();
        for (auto& tomb : tombstones_) tomb.clear();
        if (tiered_) tiered_->clear();
        physical_bytes_ = 0; size_ = 0; key_bytes_ = value_bytes_ = dedup_keys_ = dedup_bytes_ = 0;
        last_command_.clear(); last_applied_ = 0; watch_index_.clear(); watch_loaded_ = false; watch_bytes_ = 0;
        return;
    }
    if (bytes < 28) throw Corrupt("short FSM snapshot");
    // Staged nodes are private until EOF, checksum and retry identity all
    // validate. No serialized whole-image buffer is retained. Strings and
    // nodes are allocated and reclaimed on the caller's fixed owner thread.
    // In Tiered mode, incoming sorted rows are streamed into staged L1 SST
    // chunks whenever buffered bytes reach memtable_flush_bytes, keeping RAM
    // strictly bounded even when restoring multi-GB snapshots.
    Buckets restored;
    std::vector<std::shared_ptr<SstTable>> staged_l1;
    std::vector<SstRecord> staged_batch;
    std::uint64_t staged_batch_bytes = 0;
    std::uint64_t restored_ram_bytes = 0;
    struct StagedCleanup {
        std::vector<std::shared_ptr<SstTable>>& tables;
        bool committed = false;
        ~StagedCleanup() {
            if (!committed) {
                for (const auto& t : tables) t->mark_retired();
            }
        }
    } staged_cleanup{staged_l1};
    enum class Field { Header, Command, Sizes, Key, Value, Checksum, Done } field = Field::Header;
    std::uint64_t expected = 24, received = 0, count = 0, rows = 0;
    std::uint64_t keys_bytes = 0, values_bytes = 0, dedup_keys = 0, dedup_bytes = 0;
    std::uint32_t checksum = ~0U, key_length = 0, value_length = 0;
    std::string piece, retry, key, last_key;
    bool has_previous = false;
    const auto flush_staged_batch = [&] {
        if (!tiered_ || staged_batch.empty()) return;
        staged_l1.push_back(tiered_->build_staged_l1(staged_batch));
        staged_batch.clear();
        staged_batch_bytes = 0;
    };
    const auto advance = [&] {
        std::string_view value(piece);
        switch (field) {
        case Field::Header: {
            if (!value.starts_with(snapshot_magic)) throw Corrupt("invalid FSM snapshot framing or version");
            value.remove_prefix(4);
            if (take64(value) != lsn) throw Corrupt("FSM checkpoint LSN mismatch");
            count = take64(value); expected = take32(value);
            if (expected > max_payload || expected > bytes - 28 || count > (bytes - 28 - expected) / 8)
                throw Corrupt("FSM snapshot key count exceeds payload");
            if (count && (count - 1) / max_set_batch_entries + 1 > lsn)
                throw Corrupt("FSM snapshot contains more keys than applied operations permit");
            if ((!lsn && (count || expected)) || (lsn && !expected)) throw Corrupt("invalid FSM last-command identity");
            field = Field::Command; break;
        }
        case Field::Command:
            if (!piece.empty()) validate_set(piece);
            retry.swap(piece); field = count ? Field::Sizes : Field::Checksum; expected = count ? 8 : 4; break;
        case Field::Sizes:
            key_length = take32(value); value_length = take32(value);
            if (received > bytes - 4 || static_cast<std::uint64_t>(key_length) + value_length > bytes - 4 - received)
                throw Corrupt("FSM snapshot row exceeds remaining payload");
            field = Field::Key; expected = key_length; break;
        case Field::Key:
            key.swap(piece); field = Field::Value; expected = value_length; break;
        case Field::Value: {
            if (has_previous && !(last_key < key)) throw Corrupt("FSM snapshot keys are not strictly ordered");
            last_key = key;
            has_previous = true;
            keys_bytes += key.size(); values_bytes += piece.size();
            if (dedup_key(key)) { ++dedup_keys; dedup_bytes += key.size() + piece.size(); }
            if (tiered_) {
                const auto charge = estimated_entry_overhead + key.size() + piece.size();
                staged_batch.push_back({std::move(key), std::move(piece), false});
                staged_batch_bytes += charge;
                if (options_.memtable_flush_bytes > 0 && staged_batch_bytes >= options_.memtable_flush_bytes) {
                    flush_staged_batch();
                }
            } else {
                auto& bucket = restored[bucket_index(key)];
                const auto entry = bucket.emplace_hint(bucket.end(), std::move(key), std::move(piece));
                restored_ram_bytes += estimated_entry_overhead + entry->first.size() + entry->second.size();
            }
            ++rows; field = rows == count ? Field::Checksum : Field::Sizes; expected = rows == count ? 4 : 8; break;
        }
        case Field::Checksum:
            if (take32(value) != ~checksum) throw Corrupt("FSM record checksum mismatch");
            field = Field::Done; expected = 0; break;
        case Field::Done: throw Corrupt("trailing bytes in FSM snapshot");
        }
        piece.clear();
    };
    source([&](std::string_view input) {
        if (input.size() > bytes - received) throw Corrupt("checkpoint exceeds declared length");
        for (;;) {
            if (field == Field::Done) { if (!input.empty()) throw Corrupt("trailing bytes in FSM snapshot"); break; }
            if (piece.size() == expected) { advance(); continue; }
            if (input.empty()) break;
            const auto n = std::min<std::uint64_t>(input.size(), expected - piece.size());
            const auto part = input.substr(0, n);
            if (field != Field::Checksum) checksum = crc_extend(checksum, part);
            piece.append(part); received += n; input.remove_prefix(n);
        }
    });
    if (received != bytes || field != Field::Done) throw Corrupt("incomplete FSM snapshot");
    if (tiered_ && !staged_batch.empty()) {
        for (auto& rec : staged_batch) {
            const auto charge = estimated_entry_overhead + rec.key.size() + rec.value.size();
            auto& bucket = restored[bucket_index(rec.key)];
            bucket.emplace(std::move(rec.key), std::move(rec.value));
            restored_ram_bytes += charge;
        }
        staged_batch.clear();
    }
    if (!retry.empty()) {
        const auto decoded = decode_command(retry);
        for (const auto& operation : decoded.entries()) {
            std::optional<std::string> found_val;
            const auto& bucket = restored[bucket_index(operation.key)];
            const auto entry = bucket.find(operation.key);
            if (entry != bucket.end()) {
                found_val = entry->second;
            } else if (!staged_l1.empty()) {
                auto it = std::upper_bound(staged_l1.begin(), staged_l1.end(), operation.key,
                    [](std::string_view k, const std::shared_ptr<SstTable>& t) { return k < t->min_key(); });
                if (it != staged_l1.begin()) {
                    --it;
                    if (operation.key <= (*it)->max_key()) {
                        auto r = (*it)->get(operation.key);
                        if (r.status == SstLookupStatus::Found) found_val = std::move(r.value);
                    }
                }
            }
            if (operation.deleted ? found_val.has_value() : (!found_val.has_value() || *found_val != operation.value))
                throw Corrupt("FSM snapshot disagrees with its last command");
        }
    }
    watch_index_.clear(); watch_loaded_ = false; watch_bytes_ = 0;
    for (auto& tomb : tombstones_) tomb.clear();
    if (tiered_) {
        tiered_->replace_all_with_l1(std::move(staged_l1));
        staged_cleanup.committed = true;
    }
    buckets_.swap(restored);
    physical_bytes_ = restored_ram_bytes;
    size_ = count; key_bytes_ = keys_bytes; value_bytes_ = values_bytes; dedup_keys_ = dedup_keys; dedup_bytes_ = dedup_bytes;
    last_command_.swap(retry); last_applied_ = lsn;
}

std::uint64_t KvFsm::last_applied() const { check_owner(); return last_applied_; }
std::optional<std::string> KvFsm::get(std::string_view key) const {
    check_owner();
    // Keep the ordinary read on the original one-tree path. Only a miss in
    // the writable generation needs to inspect checkpoint state or SST chunks.
    const auto index = bucket_index(key);
    const auto& bucket = buckets_[index];
    const auto found = bucket.find(key);
    if (found != bucket.end()) return found->second;
    if (!frozen_ && !tiered_) return std::nullopt;
    return lookup_below_active(key);
}
std::vector<SetEntry> KvFsm::scan(std::string_view prefix, std::optional<std::string_view> start_after,
                                 std::size_t limit, std::size_t max_bytes, bool* has_more,
                                 std::optional<std::string_view> start, std::optional<std::string_view> end, bool reverse) const {
    check_owner();
    if (limit > max_set_batch_entries) throw std::invalid_argument("FSM scan limit exceeds 4096");
    std::vector<SetEntry> result;
    if (has_more) *has_more = false;
    if (!limit || !max_bytes) return result;
    result.reserve(std::min(limit, size_));
    const auto consume = [&](auto& cursor) {
        std::size_t used = 0;
        while (!cursor.empty() && result.size() < limit) {
            const auto& current = cursor.front();
            const auto bytes = current.first.size() + current.second.size() + 16;
            if (!result.empty() && (used >= max_bytes || bytes > max_bytes - used)) break;
            result.push_back({std::string(current.first), std::string(current.second)}); used += bytes; cursor.advance();
        }
        if (has_more) *has_more = !cursor.empty();
    };
    if (frozen_ || imm_count_.load(std::memory_order_acquire) > 0 || (tiered_ && !tiered_->empty())) {
        MergedCursor cursor(*this, prefix, start_after, start, end, reverse); consume(cursor);
    } else {
        OrderedCursor cursor(buckets_, prefix, start_after, start, end, reverse); consume(cursor);
    }
    return result;
}
std::size_t KvFsm::size() const { check_owner(); return size_; }
std::array<std::size_t, KvFsm::bucket_count> KvFsm::bucket_sizes() const {
    check_owner();
    std::array<std::size_t, bucket_count> result{};
    if (imm_count_.load(std::memory_order_acquire) > 0 || (tiered_ && !tiered_->empty())) {
        for (MergedCursor cursor(*this); !cursor.empty(); cursor.advance()) {
            ++result[bucket_index(cursor.front().first)];
        }
        return result;
    }
    for (std::size_t i = 0; i < bucket_count; ++i) result[i] = buckets_[i].size();
    if (frozen_) for (std::size_t i = 0; i < bucket_count; ++i)
        for (const auto& [key, value] : frozen_->buckets_[i])
            if (!buckets_[i].contains(key) && !tombstones_[i].contains(key)) ++result[i];
    return result;
}

} // namespace chunkstore::fha
