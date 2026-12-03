#include "fha/fha_fsm.hpp"
#include "common/chunk_id.hpp"

#include <algorithm>
#include <exception>
#include <limits>
#include <span>

namespace chunkstore::fha {
namespace {
constexpr std::string_view command_magic = "FKS1";
constexpr std::string_view snapshot_magic = "FKV1";
// The enclosing journal Entry/Checkpoint frame consumes 21 bytes.
constexpr std::size_t max_payload = max_chunk_bytes - 21;
constexpr std::size_t command_overhead = 17;

std::uint32_t crc32(std::string_view bytes) {
    std::uint32_t value = ~0U;
    for (const unsigned char byte : bytes) {
        value ^= byte;
        for (int bit = 0; bit != 8; ++bit) value = (value >> 1) ^ (0xedb88320U & (0U - (value & 1U)));
    }
    return ~value;
}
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
struct Set { std::string_view key, value; bool deleted = false; };
struct DecodedCommand {
    Set single{};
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
    auto bytes = checked_payload(command, command_magic, 13);
    const auto operation = static_cast<unsigned char>(bytes.front());
    bytes.remove_prefix(1);
    DecodedCommand decoded;
    if (operation == 1) {
        decoded.single = take_set(bytes);
    } else if (operation == 2 || operation == 3) {
        decoded.is_batch = true;
        const auto count = take32(bytes);
        if (!count || count > max_set_batch_entries || count > bytes.size() / 8) {
            throw Corrupt("invalid FSM Set batch size");
        }
        decoded.batch.reserve(count);
        for (std::uint32_t i = 0; i != count; ++i) {
            unsigned kind = 1;
            if (operation == 3) {
                kind = static_cast<unsigned char>(take_bytes(bytes, 1).front());
                if (kind != 1 && kind != 2) throw Corrupt("unknown FSM batch operation");
            }
            auto entry = take_set(bytes);
            entry.deleted = kind == 2;
            if (entry.deleted && !entry.value.empty()) throw Corrupt("FSM Delete contains a value");
            decoded.batch.push_back(entry);
        }
        const auto order = [](const auto& a, const auto& b) { return a.key < b.key; };
        if (operation == 2) {
            std::sort(decoded.batch.begin(), decoded.batch.end(), order);
            for (std::size_t i = 1; i != decoded.batch.size(); ++i) {
                if (decoded.batch[i - 1].key == decoded.batch[i].key) throw Corrupt("duplicate key in FSM Set batch");
            }
        } else {
            std::stable_sort(decoded.batch.begin(), decoded.batch.end(), order);
            std::size_t kept = 0;
            for (std::size_t begin = 0; begin < decoded.batch.size();) {
                auto end = begin + 1;
                while (end < decoded.batch.size() && decoded.batch[end].key == decoded.batch[begin].key) ++end;
                decoded.batch[kept++] = decoded.batch[end - 1];
                begin = end;
            }
            decoded.batch.resize(kept);
        }
    } else throw Corrupt("unknown FSM operation");
    if (!bytes.empty()) throw Corrupt("trailing bytes in FSM Set command");
    return decoded;
}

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

std::string encode_set_batch(const std::vector<SetEntry>& entries) {
    if (entries.empty() || entries.size() > max_set_batch_entries) throw std::invalid_argument("FSM Set batch requires 1..4096 entries");
    std::size_t total = 13;
    std::vector<std::string_view> keys;
    keys.reserve(entries.size());
    for (const auto& entry : entries) {
        if (max_payload - total < 8 || entry.key.size() > max_payload - total - 8 ||
            entry.value.size() > max_payload - total - 8 - entry.key.size()) {
            throw std::invalid_argument("FSM Set batch exceeds metadata Chunk capacity");
        }
        total += 8 + entry.key.size() + entry.value.size();
        keys.push_back(entry.key);
    }
    std::sort(keys.begin(), keys.end());
    if (std::adjacent_find(keys.begin(), keys.end()) != keys.end()) throw std::invalid_argument("duplicate key in FSM Set batch");
    std::string result;
    result.reserve(total);
    result.append(command_magic); result.push_back(2);
    put32(result, static_cast<std::uint32_t>(entries.size()));
    for (const auto& entry : entries) {
        put32(result, static_cast<std::uint32_t>(entry.key.size()));
        put32(result, static_cast<std::uint32_t>(entry.value.size()));
        result.append(entry.key); result.append(entry.value);
    }
    put32(result, crc32(result));
    return result;
}

std::string encode_write_batch(const std::vector<KvMutation>& entries) {
    if (entries.empty() || entries.size() > max_set_batch_entries) throw std::invalid_argument("KV batch requires 1..4096 operations");
    bool legacy = true;
    std::vector<std::string_view> keys;
    keys.reserve(entries.size());
    for (const auto& entry : entries) {
        if (entry.operation != KvOperation::Put && entry.operation != KvOperation::Delete) {
            throw std::invalid_argument("unknown KV batch operation");
        }
        if (entry.operation == KvOperation::Delete) {
            if (!entry.value.empty()) throw std::invalid_argument("KV Delete contains a value");
            legacy = false;
        }
        keys.push_back(entry.key);
    }
    std::sort(keys.begin(), keys.end());
    if (std::adjacent_find(keys.begin(), keys.end()) != keys.end()) legacy = false;
    std::size_t total = 13;
    const std::size_t overhead = legacy ? 8 : 9;
    for (const auto& entry : entries) {
        if (max_payload - total < overhead || entry.key.size() > max_payload - total - overhead ||
            entry.value.size() > max_payload - total - overhead - entry.key.size()) {
            throw std::invalid_argument("KV batch exceeds metadata Chunk capacity");
        }
        total += overhead + entry.key.size() + entry.value.size();
    }
    std::string result;
    result.reserve(total);
    result.append(command_magic); result.push_back(legacy ? 2 : 3);
    put32(result, static_cast<std::uint32_t>(entries.size()));
    for (const auto& entry : entries) {
        if (!legacy) result.push_back(static_cast<char>(entry.operation));
        put32(result, static_cast<std::uint32_t>(entry.key.size()));
        put32(result, static_cast<std::uint32_t>(entry.value.size()));
        result.append(entry.key); result.append(entry.value);
    }
    put32(result, crc32(result));
    return result;
}

void validate_set(std::string_view command) { (void)decode_command(command); }

std::size_t KvFsm::bucket_index(std::string_view key) noexcept {
    std::uint64_t hash = 14695981039346656037ULL;
    for (unsigned char byte : key) hash = (hash ^ byte) * 1099511628211ULL;
    // Do not reuse the low bits consumed by upstream Pool/Shard routing.
    return hash_chunk_index(hash ^ 0xd6e8feb86659fd93ULL) & (bucket_count - 1);
}

// Merge one iterator per bucket without constructing a second, global map or
// copying keys. Both Scan and legacy FKV1 snapshots retain global byte order.
struct KvFsm::OrderedCursor {
    struct Entry {
        Values::const_iterator current, end;
        std::string_view key;
    };
    static constexpr std::size_t none = bucket_count;
    static_assert((bucket_count & (bucket_count - 1)) == 0);
    std::array<Entry, bucket_count> entries{};
    std::array<std::size_t, bucket_count * 2> winners{};
    std::string_view prefix;
    std::size_t choose(std::size_t left, std::size_t right) const {
        if (left == none) return right;
        if (right == none) return left;
        return entries[left].key < entries[right].key ? left : right;
    }
    explicit OrderedCursor(const Buckets& buckets, std::string_view wanted = {},
                           std::optional<std::string_view> after = std::nullopt) : prefix(wanted) {
        for (std::size_t i = 0; i < bucket_count; ++i) {
            const auto& bucket = buckets[i];
            const auto current = after && *after >= prefix ? bucket.upper_bound(*after) :
                (prefix.empty() ? bucket.begin() : bucket.lower_bound(prefix));
            winners[bucket_count + i] = none;
            if (current != bucket.end() && std::string_view(current->first).starts_with(prefix)) {
                entries[i] = {current, bucket.end(), current->first}; winners[bucket_count + i] = i;
            }
        }
        for (std::size_t i = bucket_count - 1; i; --i) winners[i] = choose(winners[i * 2], winners[i * 2 + 1]);
    }
    bool empty() const { return winners[1] == none; }
    const Values::value_type& front() const { return *entries[winners[1]].current; }
    void advance() {
        const auto bucket = winners[1];
        auto& entry = entries[bucket]; ++entry.current;
        if (entry.current == entry.end || !std::string_view(entry.current->first).starts_with(prefix))
            winners[bucket_count + bucket] = none;
        else entry.key = entry.current->first;
        // A fixed tournament needs at most log2(64) key comparisons per row,
        // rather than comparing both children at each level of a binary heap.
        for (std::size_t i = (bucket_count + bucket) / 2; i; i /= 2)
            winners[i] = choose(winners[i * 2], winners[i * 2 + 1]);
    }
};

KvFsm::KvFsm() : owner_(std::this_thread::get_id()) {}
KvFsm::~KvFsm() {
    // Every bucket and its nodes must be destroyed on the allocating owner.
    if (std::this_thread::get_id() != owner_) std::terminate();
}
void KvFsm::check_owner() const {
    if (std::this_thread::get_id() != owner_) throw Conflict("FSM must execute on its owner OS thread");
}
void KvFsm::validate(std::string_view command) const { check_owner(); validate_set(command); }

void KvFsm::apply(std::uint64_t lsn, std::string_view command) {
    check_owner();
    const auto decoded = decode_command(command);
    if (lsn == last_applied_ && lsn != 0 && command == last_command_) return;
    if (last_applied_ == std::numeric_limits<std::uint64_t>::max() || lsn != last_applied_ + 1) {
        throw Conflict("FSM apply requires the next contiguous LSN or an identical last-command retry");
    }
    // Allocate every replacement before mutating any bucket or applied position.
    std::string retry(command);
    if (!decoded.is_batch) {
        auto& bucket = buckets_[bucket_index(decoded.single.key)];
        const auto existing = bucket.find(decoded.single.key);
        std::string value(decoded.single.value);
        if (existing == bucket.end()) {
            bucket.emplace(std::string(decoded.single.key), std::move(value)); ++size_;
        }
        else existing->second.swap(value);
    } else {
        // Allocate nodes, key/value strings and retry identity before touching
        // live state. All maps use the same allocator and nonthrowing byte
        // comparator: node transfer and string swap below cannot allocate.
        Buckets replacements;
        for (const auto& operation : decoded.entries()) {
            if (!operation.deleted) {
                auto& bucket = replacements[bucket_index(operation.key)];
                bucket.emplace_hint(bucket.end(), std::string(operation.key), std::string(operation.value));
            }
        }
        // All allocations are complete before either erasing or replacing live keys.
        for (const auto& operation : decoded.entries()) {
            if (operation.deleted) {
                auto& bucket = buckets_[bucket_index(operation.key)];
                const auto found = bucket.find(operation.key);
                if (found != bucket.end()) { bucket.erase(found); --size_; }
            }
        }
        for (std::size_t i = 0; i < bucket_count; ++i) {
            auto& staged = replacements[i]; auto& bucket = buckets_[i];
            for (auto current = staged.begin(); current != staged.end();) {
                const auto existing = bucket.find(current->first);
                if (existing != bucket.end()) {
                    existing->second.swap(current->second);
                    ++current;
                } else {
                    auto next = current++;
                    bucket.insert(staged.extract(next)); ++size_;
                }
            }
        }
    }
    last_command_.swap(retry);
    last_applied_ = lsn;
}

std::string KvFsm::snapshot() const {
    std::string result;
    snapshot_to([&](std::string_view part) { result.append(part); });
    return result;
}

void KvFsm::snapshot_to(const SnapshotSink& sink) const {
    check_owner();
    std::uint32_t checksum = ~0U;
    const auto emit = [&](std::string_view bytes) {
        while (!bytes.empty()) {
            const auto part = bytes.substr(0, 64 * 1024);
            for (const unsigned char byte : part) {
                checksum ^= byte;
                for (int bit = 0; bit != 8; ++bit) checksum = (checksum >> 1) ^ (0xedb88320U & (0U - (checksum & 1U)));
            }
            sink(part); bytes.remove_prefix(part.size());
        }
    };
    std::string header(snapshot_magic); put64(header, last_applied_); put64(header, size_);
    put32(header, last_command_.size()); emit(header); emit(last_command_);
    for (OrderedCursor cursor(buckets_); !cursor.empty(); cursor.advance()) {
        const auto& [key, value] = cursor.front();
        std::string sizes; put32(sizes, key.size()); put32(sizes, value.size()); emit(sizes); emit(key); emit(value);
    }
    std::string trailer; put32(trailer, ~checksum); sink(trailer);
}

void KvFsm::restore(std::uint64_t lsn, std::string_view snapshot_bytes) {
    check_owner();
    if (lsn == 0 && snapshot_bytes.empty()) {
        for (auto& bucket : buckets_) bucket.clear();
        size_ = 0;
        last_command_.clear();
        last_applied_ = 0;
        return;
    }
    auto input = checked_payload(snapshot_bytes, snapshot_magic, 28, SIZE_MAX);
    const auto embedded_lsn = take64(input), count = take64(input);
    if (embedded_lsn != lsn) throw Corrupt("FSM checkpoint LSN mismatch");
    const auto command_length = take32(input);
    const auto command = take_bytes(input, command_length);
    if (count > input.size() / 8) throw Corrupt("FSM snapshot key count exceeds payload");
    if (count && (count - 1) / max_set_batch_entries + 1 > lsn) {
        throw Corrupt("FSM snapshot contains more keys than applied operations permit");
    }
    if (lsn == 0 && (count != 0 || !command.empty())) throw Corrupt("nonempty FSM snapshot at initial LSN");
    if (lsn != 0 && command.empty()) throw Corrupt("FSM snapshot lost last-command identity");
    if (!command.empty()) validate_set(command);

    Buckets restored;
    std::optional<std::string_view> previous;
    for (std::uint64_t i = 0; i < count; ++i) {
        const auto key_length = take32(input), value_length = take32(input);
        const auto key = take_bytes(input, key_length), value = take_bytes(input, value_length);
        if (previous && !(*previous < key)) {
            throw Corrupt("FSM snapshot keys are not strictly ordered");
        }
        auto& bucket = restored[bucket_index(key)];
        bucket.emplace_hint(bucket.end(), std::string(key), std::string(value));
        previous = key;
    }
    if (!input.empty()) throw Corrupt("trailing bytes in FSM snapshot");
    if (!command.empty()) {
        const auto decoded = decode_command(command);
        for (const auto& operation : decoded.entries()) {
            const auto& bucket = restored[bucket_index(operation.key)];
            const auto entry = bucket.find(operation.key);
            if (operation.deleted ? entry != bucket.end() : (entry == bucket.end() || entry->second != operation.value)) {
                throw Corrupt("FSM snapshot disagrees with its last command");
            }
        }
    }
    std::string retry(command);
    buckets_.swap(restored);
    size_ = count;
    last_command_.swap(retry);
    last_applied_ = lsn;
}

std::uint64_t KvFsm::last_applied() const { check_owner(); return last_applied_; }
std::optional<std::string> KvFsm::get(std::string_view key) const {
    check_owner();
    const auto& bucket = buckets_[bucket_index(key)];
    const auto found = bucket.find(key);
    if (found == bucket.end()) return std::nullopt;
    return found->second;
}
std::vector<SetEntry> KvFsm::scan(std::string_view prefix, std::optional<std::string_view> start_after,
                                 std::size_t limit, std::size_t max_bytes, bool* has_more) const {
    check_owner();
    if (limit > max_set_batch_entries) throw std::invalid_argument("FSM scan limit exceeds 4096");
    std::vector<SetEntry> result;
    if (has_more) *has_more = false;
    if (!limit || !max_bytes) return result;
    result.reserve(std::min(limit, size_));
    OrderedCursor cursor(buckets_, prefix, start_after);
    std::size_t used = 0;
    while (!cursor.empty() && result.size() < limit) {
        const auto& current = cursor.front();
        const auto bytes = current.first.size() + current.second.size() + 16;
        if (!result.empty() && (used >= max_bytes || bytes > max_bytes - used)) break;
        result.push_back({current.first, current.second});
        used += bytes;
        cursor.advance();
    }
    if (has_more) *has_more = !cursor.empty();
    return result;
}
std::size_t KvFsm::size() const { check_owner(); return size_; }
std::array<std::size_t, KvFsm::bucket_count> KvFsm::bucket_sizes() const {
    check_owner();
    std::array<std::size_t, bucket_count> result{};
    for (std::size_t i = 0; i < bucket_count; ++i) result[i] = buckets_[i].size();
    return result;
}

} // namespace chunkstore::fha
