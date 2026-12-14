#include "common/metaspace.hpp"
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
struct Accepted { Ballot ballot; std::string value; unsigned acknowledgements = 0; bool operator==(const Accepted&) const = default; };
struct Slot { Ballot promised; std::optional<Accepted> accepted, chosen; };
struct Snapshot { View view; std::map<std::uint64_t, Slot> slots; std::optional<std::uint64_t> terminal = std::nullopt; };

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
unsigned eligible(std::string_view value) {
    return is_membership(value) ? decode_membership(value).eligible() : 31u;
}
bool valid_value(std::string_view value) {
    if (is_membership(value)) { (void)decode_membership(value); return true; }
    return metaspace::is_manifest(value);
}
RootEntry entry(std::uint64_t slot, const std::string& value) {
    if (is_membership(value)) {
        auto change = decode_membership(value);
        return {slot, change.manifest_id, std::move(change)};
    }
    return {slot, value};
}
void put_accepted(std::string& out, const Accepted& accepted) {
    put(out, accepted.ballot.round, 8); put(out, accepted.ballot.proposer.size(), 2);
    out += accepted.ballot.proposer; put(out, accepted.value.size(), 2); out += accepted.value;
    put(out, accepted.acknowledgements, 1);
}
Accepted get_accepted(std::string_view& in) {
    Accepted result; result.ballot.round = get(in, 8);
    auto size = get(in, 2);
    if (size > in.size()) throw Corrupt("truncated summary ballot");
    result.ballot.proposer = in.substr(0, size); in.remove_prefix(size);
    size = get(in, 2);
    if (size > in.size()) throw Corrupt("truncated summary value");
    result.value = in.substr(0, size); in.remove_prefix(size);
    result.acknowledgements = static_cast<unsigned>(get(in, 1));
    if (!result.ballot.round || !valid_id(result.ballot.proposer, 256) || !valid_value(result.value)) throw Corrupt("invalid summary acceptance");
    return result;
}
std::optional<std::pair<std::uint64_t, Accepted>> latest_chosen(const Snapshot& snapshot) {
    for (auto it = snapshot.slots.rbegin(); it != snapshot.slots.rend(); ++it) {
        if (it->second.chosen) return std::pair{it->first, *it->second.chosen};
    }
    return std::nullopt;
}
std::string prepare_summary(const Snapshot& snapshot, std::uint64_t slot, const Ballot& ballot) {
    std::string value;
    const auto found = snapshot.slots.find(slot);
    const auto accepted = found == snapshot.slots.end() ? std::optional<Accepted>{} : found->second.accepted;
    put(value, accepted.has_value(), 1);
    if (accepted) put_accepted(value, *accepted);
    const auto chosen = latest_chosen(snapshot);
    put(value, chosen.has_value(), 1);
    if (chosen) { put(value, chosen->first, 8); put_accepted(value, chosen->second); }
    return record(4, slot, ballot, value);
}
void validate_summary(std::string_view value, const Snapshot& snapshot, const Slot& state) {
    const auto has_accepted = get(value, 1);
    if (has_accepted > 1) throw Corrupt("invalid summary presence flag");
    std::optional<Accepted> accepted;
    if (has_accepted) accepted = get_accepted(value);
    if (accepted != state.accepted) throw Corrupt("prepare summary lost prior accepted state");
    const auto has_chosen = get(value, 1);
    if (has_chosen > 1) throw Corrupt("invalid summary presence flag");
    std::optional<std::pair<std::uint64_t, Accepted>> chosen;
    if (has_chosen) { const auto slot = get(value, 8); chosen = std::pair{slot, get_accepted(value)}; }
    if (chosen != latest_chosen(snapshot) || !value.empty()) throw Corrupt("prepare summary lost chosen state");
}
bool terminal_before(const Snapshot& snapshot, std::uint64_t slot) {
    // No scan of historical slots on the ordinary election path.
    return snapshot.terminal && *snapshot.terminal < slot;
}

Snapshot decode(View view, std::uint64_t capacity) {
    if (view.capacity != capacity || view.data.size() > capacity) throw Corrupt("invalid Paxos root capacity");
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
            slot >= capacity / fixed_record_bytes || (type < 2 || type > 4)) {
            throw Corrupt("invalid Paxos record fields");
        }
        const Ballot ballot{round, std::string(input.substr(0, proposer_size))};
        auto value = input.substr(proposer_size, value_size);
        unsigned acknowledgements = 0;
        if (type == 3) {
            if (value.empty()) throw Corrupt("missing Paxos chosen acknowledgement bitmap");
            acknowledgements = static_cast<unsigned char>(value.back());
            if ((acknowledgements & ~31u) || std::popcount(acknowledgements) < 3) throw Corrupt("invalid Paxos chosen acknowledgement bitmap");
            value.remove_suffix(1);
            if (std::popcount(acknowledgements & eligible(value)) < 3) throw Corrupt("transfer certificate includes insufficient retained voters");
        }
        if (!valid_id(ballot.proposer, 256) || (type != 4 && !valid_value(value))) {
            throw Corrupt("invalid Paxos ballot or manifest ID");
        }
        if (terminal_before(result, slot)) throw Corrupt("Paxos record follows terminal transfer");
        auto& state = result.slots[slot];
        if (type == 4) validate_summary(value, result, state);
        if (type != 3 && ballot < state.promised) throw Corrupt("Paxos promise regressed");
        if (type == 3) {
            // Trusted crash-fault protocol writer: this marker is emitted only
            // after three durable accept replies. It is not a Byzantine proof.
            if ((state.chosen && state.chosen->value != value) ||
                (state.accepted && state.accepted->ballot >= ballot && state.accepted->value != value)) {
                throw Corrupt("chosen Paxos manifest conflicts with accepted history");
            }
            state.chosen = Accepted{ballot, std::string(value), acknowledgements};
            if (!state.accepted || state.accepted->ballot < ballot) state.accepted = state.chosen;
        } else if (type == 2) {
            if (state.accepted && state.accepted->ballot == ballot && state.accepted->value != value) {
                throw Corrupt("same Paxos ballot accepted different manifests");
            }
            if (state.chosen && state.chosen->value != value) throw Corrupt("accepted value changed a chosen manifest");
            state.accepted = Accepted{ballot, std::string(value)};
        }
        if (state.accepted && is_membership(state.accepted->value)) {
            if (!result.terminal || slot < *result.terminal) result.terminal = slot;
        } else if (result.terminal == slot) result.terminal.reset();
        state.promised = std::max(state.promised, ballot);
        input.remove_prefix(proposer_size + value_size);
    }
    if (result.view.sealed) {
        if (!result.terminal || result.slots.empty() || *result.terminal != result.slots.rbegin()->first)
            throw Corrupt("sealed Paxos root lacks a terminal transfer");
        std::uint64_t expected = 0;
        for (const auto& [slot, state] : result.slots)
            if (slot != expected++ || !state.chosen) throw Corrupt("terminal archive lacks certified prefix");
        if (!is_membership(result.slots.rbegin()->second.chosen->value)) throw Corrupt("archive tail is not a transfer");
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

void validate_terminal_root(const std::string& id, const View& value) {
    if (!value.sealed) throw Conflict("terminal archive must be immutable");
    const auto decoded = decode(value, value.capacity);
    const auto change = decode_membership(decoded.slots.rbegin()->second.chosen->value);
    if (change.old_root != id) throw Corrupt("terminal archive names a different root");
}
View terminal_root_archive(const std::string& id, const std::vector<View>& copies) {
    if (copies.empty()) throw Unavailable("no terminal Root history");
    const auto capacity = copies.front().capacity;
    std::map<std::uint64_t, Accepted> chosen;
    std::vector<Snapshot> snapshots;
    for (const auto& copy : copies) {
        snapshots.push_back(decode(copy, capacity));
        for (const auto& [slot, state] : snapshots.back().slots) if (state.chosen) {
            auto [it, added] = chosen.emplace(slot, *state.chosen);
            if (!added && it->second.value != state.chosen->value) throw Corrupt("conflicting terminal certificates");
            // Deterministic canonical representation for idempotent transfer.
            if (state.chosen->ballot < it->second.ballot) it->second = *state.chosen;
        }
    }
    if (chosen.empty() || !is_membership(chosen.rbegin()->second.value)) throw Conflict("active PaxosRoot must complete ChangeMember before PG migration");
    View result{capacity, true, {}};
    std::uint64_t next = 0;
    for (const auto& [slot, value] : chosen) {
        if (slot != next++) throw Conflict("terminal archive missing chosen history");
        for (const auto& snapshot : snapshots) {
            if (!snapshot.slots.empty() && snapshot.slots.rbegin()->first > chosen.rbegin()->first)
                throw Corrupt("Paxos history extends beyond terminal transfer");
            const auto found = snapshot.slots.find(slot);
            if (found != snapshot.slots.end() && found->second.accepted &&
                found->second.accepted->ballot >= value.ballot && found->second.accepted->value != value.value)
                throw Corrupt("terminal certificate conflicts with accepted state");
        }
        result.data += record(3, slot, value.ballot, value.value, value.acknowledgements);
    }
    validate_terminal_root(id, result);
    return result;
}

struct PaxosRoot::Impl {
    std::vector<std::shared_ptr<Replica>> replicas;
    const std::string root, proposer;
    const std::uint64_t capacity;
    std::optional<std::array<std::string, 5>> members;
    // Ordinary roots were explicitly bootstrapped. A transfer destination
    // instead restricts this process to voters whose guard it has confirmed.
    unsigned guarded_members = 31;
    bool transfer_destination = false;
    std::uint64_t round = 0;
    std::mutex mutex;

    Impl(std::vector<std::shared_ptr<Replica>> nodes, std::string id, const std::string& owner, std::uint64_t bytes)
        : replicas(std::move(nodes)), root(std::move(id)), proposer(incarnation(owner)), capacity(bytes) {
        std::set<const Replica*> distinct;
        for (const auto& node : replicas) if (node) distinct.insert(node.get());
        if (replicas.size() != 5 || distinct.size() != 5) throw std::invalid_argument("Paxos requires five distinct replicas");
        if (!metaspace::is_root(root) || capacity > max_chunk_bytes || capacity < 1024) throw std::invalid_argument("invalid Paxos root ID or capacity");
    }

    void validate_change(const MembershipChange& change, bool destination = false) const {
        const auto& expected = destination ? change.new_members : change.old_members;
        if (!members || (destination ? change.new_root : change.old_root) != root ||
            !std::is_permutation(members->begin(), members->end(), expected.begin())) {
            throw Conflict("membership descriptor does not match Paxos root identities");
        }
    }
    unsigned certificate_mask(std::string_view value, unsigned local_mask) const {
        if (!is_membership(value)) return local_mask;
        const auto change = decode_membership(value);
        validate_change(change);
        unsigned result = 0;
        for (unsigned i = 0; i < members->size(); ++i) {
            if (!(local_mask & (1u << i))) continue;
            const auto position = std::find(change.old_members.begin(), change.old_members.end(), (*members)[i]);
            result |= 1u << (position - change.old_members.begin());
        }
        return result;
    }
    Snapshot validate(View view) {
        auto snapshot = decode(std::move(view), capacity);
        // Validate persisted identities BEFORE recovery can write a promise or
        // certificate. A process may load the same members in a different order.
        if (snapshot.terminal) {
            const auto& state = snapshot.slots.at(*snapshot.terminal);
            for (const auto* value : {&state.accepted, &state.chosen}) {
                if (*value && is_membership((*value)->value)) validate_change(decode_membership((*value)->value));
            }
        }
        return snapshot;
    }
    Snapshot read(Replica& replica) { return validate(replica.read(root)); }
    std::vector<std::optional<Snapshot>> collect() {
        std::vector<std::optional<Snapshot>> result(replicas.size());
        std::string failures;
        unsigned successes = 0, cooled = 0;
        for (std::size_t i = 0; i < replicas.size(); ++i) {
            if (!(guarded_members & (1u << i))) continue;
            try { result[i] = read(*replicas[i]); ++successes; }
            catch (const CoolingDown& error) { cooled |= 1u << i; failures += "; replica[" + std::to_string(i) + "]=" + error.what(); }
            catch (const Unavailable& error) { failures += "; replica[" + std::to_string(i) + "]=" + error.what(); }
            catch (const NotFound& error) { failures += "; replica[" + std::to_string(i) + "]=" + error.what(); }
        }
        if (successes < quorum && cooled) {
            // A cached transport failure must not hide a recovered voter when
            // the other two voters are down. Probe only locally skipped reads,
            // once each, concurrently, with the usual RPC deadline. Never
            // recreate missing history or relax the voting identity checks.
            std::vector<async::Task<View>> probes(replicas.size());
            for (std::size_t i = 0; i < replicas.size(); ++i)
                if (cooled & (1u << i)) probes[i] = replicas[i]->probe_read_async(root);
            for (std::size_t i = 0; i < replicas.size(); ++i) if (cooled & (1u << i)) {
                try { result[i] = validate(probes[i].get()); ++successes; }
                catch (const Unavailable& error) { failures += "; probe[" + std::to_string(i) + "]=" + error.what(); }
                catch (const NotFound& error) { failures += "; probe[" + std::to_string(i) + "]=" + error.what(); }
            }
        }
        if (successes < quorum) throw Unavailable("Paxos read quorum unavailable" + failures);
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

    struct Promise {
        Slot state;
        // Logical tail immediately after THIS acknowledged Prepare. It is a
        // per-replica CAS token, not a length that Accept may refresh.
        std::uint64_t accept_offset;
    };

    std::optional<Promise> promise(Replica& replica, std::uint64_t slot, const Ballot& ballot,
                                  std::optional<Snapshot> snapshot) {
        for (unsigned retry = 0; retry < attempts; ++retry) {
            try {
                if (!snapshot) snapshot = read(replica);
                if (terminal_before(*snapshot, slot)) return std::nullopt;
                auto state = snapshot->slots[slot];
                round = std::max(round, state.promised.round);
                if (state.promised > ballot) return std::nullopt;
                const auto bytes = prepare_summary(*snapshot, slot, ballot);
                const auto offset = snapshot->view.data.size() + bytes.size();
                // Even an equal promise must establish a fresh CAS boundary;
                // an earlier Prepare may have subsequent records behind it.
                append(replica, *snapshot, bytes);
                return Promise{std::move(state), offset};
            } catch (const Conflict&) { snapshot.reset(); }
            catch (const Unavailable&) { return std::nullopt; }
            catch (const NotFound&) { return std::nullopt; }
        }
        return std::nullopt;
    }
    bool accept(Replica& replica, std::uint64_t slot, const Ballot& ballot, const std::string& value,
                std::uint64_t offset) {
        const auto bytes = record(2, slot, ballot, value);
        if (offset > capacity || bytes.size() > capacity - offset) return false;
        try {
            // A competing promise, learned certificate or terminal transfer
            // changes the tail, so this CAS fails. Never slide to the new tail
            // under the old ballot; another round must run Prepare again.
            replica.write(root, offset, bytes);
            return true;
        } catch (const Conflict&) { return false; }
        catch (const Unavailable&) { return false; }
        catch (const NotFound&) { return false; }
    }

    void learn(Replica& replica, std::uint64_t slot, const Ballot& ballot, const std::string& value, unsigned acknowledgements) {
        for (unsigned retry = 0; retry < attempts; ++retry) {
            try {
                const auto snapshot = read(replica);
                if (terminal_before(snapshot, slot)) return;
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
            std::array<std::optional<std::uint64_t>, 5> accept_offsets;
            std::optional<Accepted> selected;
            for (std::size_t i = 0; i < replicas.size(); ++i) {
                if (!(guarded_members & (1u << i))) continue;
                const auto response = promise(*replicas[i], slot, ballot, std::move(observations[i]));
                if (!response) continue;
                promises |= 1u << i;
                accept_offsets[i] = response->accept_offset;
                highest(selected, response->state.accepted);
            }
            if (std::popcount(promises) < static_cast<int>(quorum)) continue;
            if (!selected && !fallback) return std::nullopt;
            const auto& value = selected ? selected->value : *fallback;
            if (std::popcount(certificate_mask(value, promises) & eligible(value)) < static_cast<int>(quorum)) continue;
            unsigned accepted = 0;
            for (unsigned i = 0; i < replicas.size(); ++i) {
                if (accept_offsets[i] && accept(*replicas[i], slot, ballot, value, *accept_offsets[i])) accepted |= 1u << i;
            }
            const auto certificate = certificate_mask(value, accepted);
            if (std::popcount(certificate & eligible(value)) >= static_cast<int>(quorum)) {
                // A missing marker affects recovery cost, not the decision.
                for (unsigned i = 0; i < replicas.size(); ++i) {
                    if (guarded_members & (1u << i)) learn(*replicas[i], slot, ballot, value, certificate);
                }
                return entry(slot, value);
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
        return entry(last.first, last.second.value);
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
                result.push_back(entry(slot, certificate->second.value));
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
void PaxosRoot::configure_membership(std::array<std::string, 5> members) {
    validate_members(members);
    std::lock_guard lock(impl_->mutex);
    if (impl_->members) throw Conflict("Paxos identities are immutable");
    for (const auto& replica : impl_->replicas) replica->bind_root(impl_->root, members);
    impl_->members = std::move(members);
}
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
    for (const auto& replica : impl_->replicas) replica->create_paxos(impl_->root, impl_->capacity);
    impl_->guarded_members = 31;
}
void PaxosRoot::prepare_transfer(const MembershipChange& change) {
    change.validate();
    std::lock_guard lock(impl_->mutex);
    impl_->validate_change(change, true);
    if (!impl_->transfer_destination) {
        impl_->guarded_members = 0;
        impl_->transfer_destination = true;
    }
    unsigned ready = 0;
    for (unsigned i = 0; i < impl_->replicas.size(); ++i) {
        const auto& replica = impl_->replicas[i];
        // This idempotent operation must persist/verify the history guard even
        // for an existing empty file. A delayed initializer cannot resurrect a
        // lost voter; a never-created voter may safely start empty later.
        if (!(impl_->guarded_members & (1u << i))) {
            try { replica->create_paxos(impl_->root, impl_->capacity); }
            catch (const Unavailable&) { continue; }
            catch (const NotFound&) { continue; }
            catch (const Conflict&) {
                // A missing, guarded history can be left unavailable. An existing
                // file with failed guard verification (e.g. an older FServer) must
                // fail closed, not silently enter the new voting configuration.
                try { (void)replica->read(impl_->root); }
                catch (const NotFound&) { continue; }
                throw;
            }
        }
        // Previously confirmed guards remain valid across transient outages.
        // Refreshing late voters need not fsync each healthy guard again.
        std::optional<Snapshot> snapshot;
        try { snapshot = impl_->read(*replica); }
        catch (const Unavailable&) { continue; }
        catch (const NotFound&) { continue; }
        if (const auto first = snapshot->slots.find(0); first != snapshot->slots.end()) {
            for (const auto* value : {&first->second.accepted, &first->second.chosen}) {
                if (*value && (*value)->value != change.manifest_id) throw Corrupt("destination root has a different origin");
            }
        }
        ++ready; impl_->guarded_members |= 1u << i;
    }
    if (ready < quorum) throw Unavailable("transfer destination lacks three guarded voters");
}
std::optional<RootEntry> PaxosRoot::recover() {
    std::lock_guard lock(impl_->mutex);
    auto recovered = impl_->recover_entries();
    if (recovered.empty()) return std::nullopt;
    return std::move(recovered.back());
}
std::optional<RootEntry> PaxosRoot::origin() {
    std::lock_guard lock(impl_->mutex);
    const auto entries = impl_->recover_entries();
    if (entries.empty()) return std::nullopt;
    return entries.front();
}
std::optional<RootEntry> PaxosRoot::observe() {
    std::lock_guard lock(impl_->mutex);
    return impl_->observe();
}
RootEntry PaxosRoot::propose(std::uint64_t slot, const std::string& manifest_id) {
    if (!metaspace::is_manifest(manifest_id) || impl_->root.compare(0, 5, manifest_id, 0, 5)) throw std::invalid_argument("invalid manifest chunk ID");
    std::lock_guard lock(impl_->mutex);
    auto recovered = impl_->recover_entries();
    if (!recovered.empty() && recovered.back().transfer) throw Conflict("Paxos root transferred to " + recovered.back().transfer->new_root);
    if (slot < recovered.size()) return recovered[slot];
    if (slot != recovered.size()) throw Conflict("Paxos proposal would leave a gap");
    return *impl_->resolve(slot, manifest_id);
}
RootEntry PaxosRoot::change_member(std::uint64_t slot, const MembershipChange& change) {
    const auto value = encode_membership(change);
    if (change.old_root != impl_->root) throw std::invalid_argument("membership change names a different old root");
    std::lock_guard lock(impl_->mutex);
    impl_->validate_change(change);
    auto recovered = impl_->recover_entries();
    if (!recovered.empty() && recovered.back().transfer) {
        if (*recovered.back().transfer != change) throw Conflict("Paxos root already transferred by another change");
        return recovered.back();
    }
    if (slot < recovered.size()) return recovered[slot];
    if (slot != recovered.size() || recovered.empty()) {
        throw Conflict("membership change does not follow its manifest");
    }
    return *impl_->resolve(slot, value);
}

} // namespace chunkstore::fha
