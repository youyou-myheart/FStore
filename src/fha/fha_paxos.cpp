#include "fha/fha_paxos.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <cerrno>
#include <compare>
#include <limits>
#include <map>
#include <mutex>
#include <set>
#include <sys/random.h>
#include <system_error>

namespace chunkstore::fha {
namespace {
constexpr unsigned quorum = 3;
constexpr unsigned attempts = 8;
constexpr std::size_t fixed_record_bytes = 29;
constexpr std::string_view record_magic = "FHP1";

struct Ballot {
    std::uint64_t round = 0;
    std::string proposer;
    auto operator<=>(const Ballot&) const = default;
};
struct Accepted { Ballot ballot; std::string value; };
struct Slot { Ballot promised; std::optional<Accepted> accepted, chosen; };
struct Snapshot { View view; std::map<std::uint64_t, Slot> slots; };

bool valid_id(std::string_view id, std::size_t maximum = 128) {
    return !id.empty() && id != "." && id != ".." && id.size() <= maximum &&
        id.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_.-") == id.npos;
}
void put(std::string& output, std::uint64_t value, unsigned bytes) {
    for (unsigned i = bytes; i != 0; --i) output.push_back(static_cast<char>(value >> (8 * (i - 1))));
}
std::uint64_t get(std::string_view& input, unsigned bytes) {
    if (input.size() < bytes) throw Corrupt("truncated Paxos record");
    std::uint64_t result = 0;
    for (unsigned i = 0; i < bytes; ++i) result = (result << 8) | static_cast<unsigned char>(input[i]);
    input.remove_prefix(bytes);
    return result;
}
std::string record(unsigned type, std::uint64_t slot, const Ballot& ballot, std::string_view value = {}, unsigned acknowledgements = 0) {
    const auto value_bytes = value.size() + (type == 3 ? 1 : 0);
    std::string output(record_magic);
    put(output, fixed_record_bytes + ballot.proposer.size() + value_bytes, 4);
    put(output, type, 1); put(output, slot, 8); put(output, ballot.round, 8);
    put(output, ballot.proposer.size(), 2); put(output, value_bytes, 2);
    output += ballot.proposer; output += value;
    if (type == 3) put(output, acknowledgements, 1);
    return output;
}
Snapshot decode(View view, std::uint64_t capacity) {
    if (view.capacity != capacity || view.data.size() > capacity) throw Corrupt("invalid Paxos root capacity");
    if (view.sealed) throw Conflict("Paxos root is sealed");
    Snapshot result{std::move(view), {}};
    std::string_view input(result.view.data);
    while (!input.empty()) {
        if (input.size() < fixed_record_bytes || input.substr(0, 4) != record_magic) throw Corrupt("invalid Paxos record header");
        input.remove_prefix(4);
        const auto size = get(input, 4);
        const auto type = get(input, 1), slot = get(input, 8), round = get(input, 8);
        const auto proposer_size = get(input, 2), value_size = get(input, 2);
        if (size != fixed_record_bytes + proposer_size + value_size ||
            proposer_size + value_size > input.size() || !round ||
            slot >= capacity / fixed_record_bytes || (type != 1 && type != 2 && type != 3)) {
            throw Corrupt("invalid Paxos record fields");
        }
        const Ballot ballot{round, std::string(input.substr(0, proposer_size))};
        auto value = input.substr(proposer_size, value_size);
        if (type == 3) {
            if (value.empty()) throw Corrupt("missing Paxos chosen acknowledgement bitmap");
            const auto acknowledgements = static_cast<unsigned char>(value.back());
            if ((acknowledgements & ~31u) || std::popcount(acknowledgements) < 3) throw Corrupt("invalid Paxos chosen acknowledgement bitmap");
            value.remove_suffix(1);
        }
        if (!valid_id(ballot.proposer, 256) || (type == 1 ? !value.empty() : !valid_id(value))) {
            throw Corrupt("invalid Paxos ballot or manifest ID");
        }
        auto& state = result.slots[slot];
        if (type != 3 && ballot < state.promised) throw Corrupt("Paxos promise regressed");
        if (type == 3) {
            // Trusted crash-fault protocol writer: this marker is emitted only
            // after three durable accept replies. It is not a Byzantine proof.
            if ((state.chosen && state.chosen->value != value) ||
                (state.accepted && state.accepted->ballot >= ballot && state.accepted->value != value)) {
                throw Corrupt("chosen Paxos manifest conflicts with accepted history");
            }
            state.chosen = Accepted{ballot, std::string(value)};
            if (!state.accepted || state.accepted->ballot < ballot) state.accepted = state.chosen;
        } else if (type == 2) {
            if (state.accepted && state.accepted->ballot == ballot && state.accepted->value != value) {
                throw Corrupt("same Paxos ballot accepted different manifests");
            }
            if (state.chosen && state.chosen->value != value) throw Corrupt("accepted value changed a chosen manifest");
            state.accepted = Accepted{ballot, std::string(value)};
        }
        state.promised = std::max(state.promised, ballot);
        input.remove_prefix(proposer_size + value_size);
    }
    return result;
}
std::string incarnation(const std::string& proposer) {
    if (!valid_id(proposer, 192)) throw std::invalid_argument("invalid Paxos proposer ID");
    std::array<unsigned char, 16> random{};
    std::size_t offset = 0;
    while (offset < random.size()) {
        const auto count = ::getrandom(random.data() + offset, random.size() - offset, 0);
        if (count < 0 && errno == EINTR) continue;
        if (count < 0) throw std::system_error(errno, std::generic_category(), "Paxos incarnation randomness");
        if (!count) throw Unavailable("Paxos incarnation randomness made no progress");
        offset += static_cast<std::size_t>(count);
    }
    std::string result = proposer + '-';
    constexpr std::string_view hex = "0123456789abcdef";
    for (const auto byte : random) { result.push_back(hex[byte >> 4]); result.push_back(hex[byte & 15]); }
    return result;
}
void highest(std::optional<Accepted>& selected, const std::optional<Accepted>& candidate) {
    if (!candidate) return;
    if (selected && candidate->ballot == selected->ballot && candidate->value != selected->value) {
        throw Corrupt("replicas disagree on a single Paxos ballot");
    }
    if (!selected || candidate->ballot > selected->ballot) selected = candidate;
}
} // namespace

struct PaxosRoot::Impl {
    std::vector<std::shared_ptr<Replica>> replicas;
    const std::string root, proposer;
    const std::uint64_t capacity;
    std::uint64_t round = 0;
    std::mutex mutex;

    Impl(std::vector<std::shared_ptr<Replica>> nodes, std::string id, const std::string& owner, std::uint64_t bytes)
        : replicas(std::move(nodes)), root(std::move(id)), proposer(incarnation(owner)), capacity(bytes) {
        std::set<const Replica*> distinct;
        for (const auto& node : replicas) if (node) distinct.insert(node.get());
        if (replicas.size() != 5 || distinct.size() != 5) throw std::invalid_argument("Paxos requires five distinct replicas");
        if (!valid_id(root) || capacity > max_chunk_bytes || capacity < 1024) throw std::invalid_argument("invalid Paxos root ID or capacity");
    }

    Snapshot read(Replica& replica) {
        return decode(replica.read(root), capacity);
    }
    std::vector<std::optional<Snapshot>> collect() {
        std::vector<std::optional<Snapshot>> result(replicas.size());
        unsigned successes = 0;
        for (std::size_t i = 0; i < replicas.size(); ++i) {
            try { result[i] = read(*replicas[i]); ++successes; }
            catch (const Unavailable&) {}
            catch (const NotFound&) {}
        }
        if (successes < quorum) throw Unavailable("Paxos read quorum unavailable");
        return result;
    }
    Ballot next_ballot(const std::vector<std::optional<Snapshot>>& observations) {
        for (const auto& snapshot : observations) if (snapshot) {
            for (const auto& [slot, state] : snapshot->slots) {
                (void)slot;
                round = std::max(round, state.promised.round);
            }
        }
        if (round == UINT64_MAX) throw Conflict("Paxos ballot exhausted");
        return {++round, proposer};
    }
    void append(Replica& replica, const Snapshot& snapshot, std::string_view bytes) {
        if (bytes.size() > capacity - snapshot.view.data.size()) throw Conflict("Paxos root capacity exhausted");
        replica.write(root, snapshot.view.data.size(), bytes);
    }

    std::optional<Slot> promise(Replica& replica, std::uint64_t slot, const Ballot& ballot,
                                std::optional<Snapshot> snapshot) {
        for (unsigned retry = 0; retry < attempts; ++retry) {
            try {
                if (!snapshot) snapshot = read(replica);
                auto state = snapshot->slots[slot];
                round = std::max(round, state.promised.round);
                if (state.promised > ballot) return std::nullopt;
                if (state.promised < ballot) append(replica, *snapshot, record(1, slot, ballot));
                return state;
            } catch (const Conflict&) { snapshot.reset(); }
            catch (const Unavailable&) { return std::nullopt; }
            catch (const NotFound&) { return std::nullopt; }
        }
        return std::nullopt;
    }
    bool accept(Replica& replica, std::uint64_t slot, const Ballot& ballot, const std::string& value) {
        for (unsigned retry = 0; retry < attempts; ++retry) {
            try {
                const auto snapshot = read(replica);
                const auto found = snapshot.slots.find(slot);
                const auto state = found == snapshot.slots.end() ? Slot{} : found->second;
                round = std::max(round, state.promised.round);
                if (state.promised > ballot) return false;
                if (state.accepted && state.accepted->ballot == ballot) {
                    if (state.accepted->value != value) throw Corrupt("proposer reused a ballot for another manifest");
                    return true;
                }
                append(replica, snapshot, record(2, slot, ballot, value));
                return true;
            } catch (const Conflict&) {}
            catch (const Unavailable&) { return false; }
            catch (const NotFound&) { return false; }
        }
        return false;
    }

    void learn(Replica& replica, std::uint64_t slot, const Ballot& ballot, const std::string& value, unsigned acknowledgements) {
        for (unsigned retry = 0; retry < attempts; ++retry) {
            try {
                const auto snapshot = read(replica);
                const auto found = snapshot.slots.find(slot);
                if (found != snapshot.slots.end() && found->second.chosen) {
                    if (found->second.chosen->value != value) throw Corrupt("conflicting chosen manifest");
                    return;
                }
                append(replica, snapshot, record(3, slot, ballot, value, acknowledgements));
                return;
            } catch (const Conflict&) {}
            catch (const Unavailable&) { return; }
            catch (const NotFound&) { return; }
        }
    }

    std::optional<RootEntry> resolve(std::uint64_t slot, const std::optional<std::string>& fallback) {
        for (unsigned retry = 0; retry < attempts; ++retry) {
            auto observations = collect();
            const auto ballot = next_ballot(observations);
            unsigned promises = 0;
            std::optional<Accepted> selected;
            for (std::size_t i = 0; i < replicas.size(); ++i) {
                const auto response = promise(*replicas[i], slot, ballot, std::move(observations[i]));
                if (!response) continue;
                ++promises;
                highest(selected, response->accepted);
            }
            if (promises < quorum) continue;
            if (!selected && !fallback) return std::nullopt;
            const auto& value = selected ? selected->value : *fallback;
            unsigned accepted = 0;
            for (unsigned i = 0; i < replicas.size(); ++i) if (accept(*replicas[i], slot, ballot, value)) accepted |= 1u << i;
            if (std::popcount(accepted) >= static_cast<int>(quorum)) {
                // A missing marker affects recovery cost, not the decision.
                for (const auto& replica : replicas) learn(*replica, slot, ballot, value, accepted);
                return RootEntry{slot, value};
            }
        }
        throw Unavailable("Paxos proposal did not reach quorum within retry budget");
    }

    struct Evidence {
        std::map<std::uint64_t, std::optional<Accepted>> candidates;
        std::map<std::uint64_t, Accepted> certified;
    };
    Evidence inspect() {
        const auto observations = collect();
        Evidence result;
        for (const auto& snapshot : observations) if (snapshot) {
            for (const auto& [slot, state] : snapshot->slots) {
                if (state.accepted) highest(result.candidates[slot], state.accepted);
                if (state.chosen) {
                    const auto [entry, inserted] = result.certified.emplace(slot, *state.chosen);
                    if (!inserted && entry->second.value != state.chosen->value) throw Corrupt("replicas disagree on chosen manifest");
                    if (entry->second.ballot < state.chosen->ballot) entry->second = *state.chosen;
                }
            }
        }
        return result;
    }

    std::optional<RootEntry> observe() {
        const auto evidence = inspect();
        if (evidence.candidates.empty()) return std::nullopt;
        if (evidence.certified.empty() || evidence.candidates.rbegin()->first > evidence.certified.rbegin()->first) {
            throw Conflict("Paxos observation has an unresolved accepted tail");
        }
        std::uint64_t expected = 0;
        for (const auto& [slot, chosen] : evidence.certified) {
            if (slot != expected++) throw Conflict("Paxos observation lacks a certified prefix");
            const auto& accepted = evidence.candidates.at(slot);
            if (accepted->ballot >= chosen.ballot && accepted->value != chosen.value) {
                throw Corrupt("replica accepted a value conflicting with chosen manifest");
            }
        }
        const auto& last = *evidence.certified.rbegin();
        return RootEntry{last.first, last.second.value};
    }

    std::vector<RootEntry> recover_entries() {
        const auto evidence = inspect();
        const auto& candidates = evidence.candidates;
        const auto& certified = evidence.certified;
        std::vector<RootEntry> result;
        if (candidates.empty()) return result;
        const auto last = candidates.rbegin()->first;
        // Quorum reads are not an atomic snapshot: a new slot may be observed
        // after earlier reads missed its predecessor. Prepare missing slots too.
        for (std::uint64_t slot = 0; slot <= last; ++slot) {
            if (const auto certificate = certified.find(slot); certificate != certified.end()) {
                const auto& accepted = candidates.at(slot);
                if (accepted->ballot >= certificate->second.ballot && accepted->value != certificate->second.value) {
                    throw Corrupt("replica accepted a value conflicting with chosen manifest");
                }
                result.push_back({slot, certificate->second.value});
                continue;
            }
            const auto found = candidates.find(slot);
            std::optional<std::string> value;
            if (found != candidates.end()) value = found->second->value;
            auto recovered = resolve(slot, value);
            if (!recovered) throw Conflict("Paxos root has a gap before an accepted slot");
            result.push_back(std::move(*recovered));
        }
        return result;
    }
};

PaxosRoot::PaxosRoot(std::vector<std::shared_ptr<Replica>> replicas, std::string root_id,
                     std::string proposer_id, std::uint64_t capacity)
    : impl_(std::make_unique<Impl>(std::move(replicas), std::move(root_id), proposer_id, capacity)) {}
PaxosRoot::~PaxosRoot() = default;
void PaxosRoot::bootstrap() {
    std::lock_guard lock(impl_->mutex);
    // Inspect every voter before creating any. Never reconstruct a missing
    // acceptor merely because other voters still provide a read quorum.
    for (const auto& replica : impl_->replicas) {
        try {
            const auto snapshot = impl_->read(*replica);
            if (!snapshot.view.data.empty()) throw Conflict("Paxos bootstrap found existing history");
        } catch (const NotFound&) {}
    }
    for (const auto& replica : impl_->replicas) replica->create(impl_->root, impl_->capacity);
}
std::optional<RootEntry> PaxosRoot::recover() {
    std::lock_guard lock(impl_->mutex);
    auto recovered = impl_->recover_entries();
    if (recovered.empty()) return std::nullopt;
    return std::move(recovered.back());
}
std::optional<RootEntry> PaxosRoot::observe() {
    std::lock_guard lock(impl_->mutex);
    return impl_->observe();
}
RootEntry PaxosRoot::propose(std::uint64_t slot, const std::string& manifest_id) {
    if (!valid_id(manifest_id)) throw std::invalid_argument("invalid manifest chunk ID");
    std::lock_guard lock(impl_->mutex);
    auto recovered = impl_->recover_entries();
    if (slot < recovered.size()) return recovered[slot];
    if (slot != recovered.size()) throw Conflict("Paxos proposal would leave a gap");
    return *impl_->resolve(slot, manifest_id);
}
} // namespace chunkstore::fha
