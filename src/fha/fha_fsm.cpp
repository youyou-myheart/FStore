#include "fha/fha_fsm.hpp"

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

KvFsm::KvFsm() : owner_(std::this_thread::get_id()) {}
KvFsm::~KvFsm() {
    // Destruction on another thread would also destroy the owned map there.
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
    // Allocate every replacement before mutating the map or applied position.
    std::string retry(command);
    if (!decoded.is_batch) {
        std::string key(decoded.single.key), value(decoded.single.value);
        const auto existing = values_.find(key);
        if (existing == values_.end()) values_.emplace(std::move(key), std::move(value));
        else existing->second.swap(value);
    } else {
        // Allocate nodes, key/value strings and retry identity before touching
        // live state. Both maps use the same allocator and nonthrowing byte
        // comparator: node transfer and string swap below cannot allocate.
        decltype(values_) replacements;
        for (const auto& operation : decoded.entries()) {
            if (!operation.deleted) replacements.emplace_hint(replacements.end(), std::string(operation.key), std::string(operation.value));
        }
        // All allocations are complete before either erasing or replacing live keys.
        for (const auto& operation : decoded.entries()) {
            if (operation.deleted) {
                const auto found = values_.find(operation.key);
                if (found != values_.end()) values_.erase(found);
            }
        }
        for (auto current = replacements.begin(); current != replacements.end();) {
            const auto existing = values_.find(current->first);
            if (existing != values_.end()) {
                existing->second.swap(current->second);
                ++current;
            } else {
                auto next = current++;
                values_.insert(replacements.extract(next));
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
    std::string header(snapshot_magic); put64(header, last_applied_); put64(header, values_.size());
    put32(header, last_command_.size()); emit(header); emit(last_command_);
    for (const auto& [key, value] : values_) {
        std::string sizes; put32(sizes, key.size()); put32(sizes, value.size()); emit(sizes); emit(key); emit(value);
    }
    std::string trailer; put32(trailer, ~checksum); sink(trailer);
}

void KvFsm::restore(std::uint64_t lsn, std::string_view snapshot_bytes) {
    check_owner();
    if (lsn == 0 && snapshot_bytes.empty()) {
        values_.clear();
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

    std::map<std::string, std::string, std::less<>> restored;
    for (std::uint64_t i = 0; i < count; ++i) {
        const auto key_length = take32(input), value_length = take32(input);
        const auto key = take_bytes(input, key_length), value = take_bytes(input, value_length);
        if (!restored.empty() && !(std::string_view(restored.rbegin()->first) < key)) {
            throw Corrupt("FSM snapshot keys are not strictly ordered");
        }
        restored.emplace(std::string(key), std::string(value));
    }
    if (!input.empty()) throw Corrupt("trailing bytes in FSM snapshot");
    if (!command.empty()) {
        const auto decoded = decode_command(command);
        for (const auto& operation : decoded.entries()) {
            const auto entry = restored.find(operation.key);
            if (operation.deleted ? entry != restored.end() : (entry == restored.end() || entry->second != operation.value)) {
                throw Corrupt("FSM snapshot disagrees with its last command");
            }
        }
    }
    std::string retry(command);
    values_.swap(restored);
    last_command_.swap(retry);
    last_applied_ = lsn;
}

std::uint64_t KvFsm::last_applied() const { check_owner(); return last_applied_; }
std::optional<std::string> KvFsm::get(std::string_view key) const {
    check_owner();
    const auto found = values_.find(key);
    if (found == values_.end()) return std::nullopt;
    return found->second;
}
std::vector<SetEntry> KvFsm::scan(std::string_view prefix, std::optional<std::string_view> start_after,
                                 std::size_t limit, std::size_t max_bytes, bool* has_more) const {
    check_owner();
    if (limit > max_set_batch_entries) throw std::invalid_argument("FSM scan limit exceeds 4096");
    std::vector<SetEntry> result;
    if (has_more) *has_more = false;
    if (!limit || !max_bytes) return result;
    result.reserve(std::min(limit, values_.size()));
    auto current = start_after && *start_after >= prefix ? values_.upper_bound(*start_after) : values_.lower_bound(prefix);
    std::size_t used = 0;
    while (current != values_.end() && std::string_view(current->first).starts_with(prefix) && result.size() < limit) {
        const auto bytes = current->first.size() + current->second.size() + 16;
        if (!result.empty() && (used >= max_bytes || bytes > max_bytes - used)) break;
        result.push_back({current->first, current->second});
        used += bytes;
        ++current;
    }
    if (has_more) *has_more = current != values_.end() && std::string_view(current->first).starts_with(prefix);
    return result;
}
std::size_t KvFsm::size() const { check_owner(); return values_.size(); }

} // namespace chunkstore::fha
