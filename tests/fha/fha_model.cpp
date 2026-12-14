#include "support/chunk_ids.hpp"
#include "support/lease_clock.hpp"
#include "fha/fha_instance.hpp"
#include "support/unit.hpp"

#include <algorithm>
#include <array>
#include <filesystem>
#include <map>
#include <unistd.h>

using namespace chunkstore::fha;
using unit::check;

namespace {
struct Directory {
    std::filesystem::path path;
    Directory() {
        char pattern[] = "/tmp/fha-model-XXXXXX";
        if (!::mkdtemp(pattern)) throw std::runtime_error("mkdtemp");
        path = pattern;
    }
    ~Directory() { std::error_code ignored; std::filesystem::remove_all(path, ignored); }
};

// Faults surround the real persistent storage boundary. Recreating an FHA
// node drops only its volatile state, leaving the five disk histories intact.
class Voter final : public Replica {
public:
    explicit Voter(const std::filesystem::path& path) : file_(path) {}
    bool online = true, lose_log_ack = false;
    std::uint64_t stored_lsn = 0;
    std::string stored_command;
    void create(const std::string& id, std::uint64_t capacity) override { available(); file_.create(id, capacity); }
    View read(const std::string& id) override { available(); return file_.read(id); }
    Head head(const std::string& id) override { available(); return file_.head(id); }
    void write(const std::string& id, std::uint64_t offset, std::string_view data, bool seal) override {
        available(); file_.write(id, offset, data, seal);
        if (data.size() >= 45 && data.starts_with("FJM1") && static_cast<unsigned char>(data[4]) == static_cast<unsigned>(JournalOperation::UserCommand)) {
            stored_lsn = 0;
            for (unsigned i = 25; i < 33; ++i) stored_lsn = (stored_lsn << 8) | static_cast<unsigned char>(data[i]);
            stored_command.assign(data.substr(41, data.size() - 45));
        }
        if (lose_log_ack && !seal && test::journal_data(id)) throw Unavailable("durable log reply lost");
    }
private:
    FileReplica file_;
    void available() const { if (!online) throw Unavailable("voter unreachable before operation"); }
};

class Scenario {
public:
    explicit Scenario(std::uint64_t seed) : seed_(seed), random_(seed) {
        for (unsigned i = 0; i < voters_.size(); ++i) {
            voters_[i] = std::make_shared<Voter>(directory_.path / std::to_string(i));
            replicas_.push_back(voters_[i]);
        }
        for (unsigned i = 0; i < keys_.size(); ++i) {
            keys_[i] = "key-" + std::to_string(i);
            if (i % 3 == 0) keys_[i].append("\0binary", 7);
        }
        keys_[0].clear();
        for (unsigned i = 0; i < nodes_.size(); ++i) nodes_[i] = make_node(i);
        nodes_[0]->bootstrap(); nodes_[0]->campaign();
        synchronize();
    }

    void run(unsigned steps) {
        for (unsigned step = 0; step < steps; ++step) {
            try {
                const auto action = next() % 12;
                if (action < 5) set(next() % keys_.size(), value());
                else if (action == 5) { synchronize(); synchronize(); }
                else if (action == 6) nodes_[leader_]->snapshot();
                else if (action == 7) takeover();
                else if (action == 8) {
                    const auto follower = 1 - leader_;
                    nodes_[follower] = make_node(follower);
                    unit::expect<Unavailable>([&] { nodes_[follower]->get(keys_[0]); });
                    synchronize();
                } else if (action == 9) {
                    // Three reachable voters may include positions excluded
                    // earlier from this Chunk. If its write set loses quorum,
                    // set() verifies non-apply then recovers on fresh Chunks.
                    const auto first = next() % 5, second = (first + 1 + next() % 4) % 5;
                    voters_[first]->online = voters_[second]->online = false;
                    set(next() % keys_.size(), value());
                    synchronize();
                    heal(); nodes_[leader_]->heartbeat();
                } else if (action == 10) uncertain_write(next() % 3);
                else {
                    nodes_[0].reset(); nodes_[1].reset();
                    nodes_[0] = make_node(0); nodes_[1] = make_node(1);
                    nodes_[leader_]->campaign();
                }
                verify(*nodes_[leader_]);
                // Poll at every boundary so a failure identifies the first
                // divergent operation, not merely a final-state discrepancy.
                synchronize();
            } catch (const std::exception& error) {
                throw std::runtime_error("seed=" + std::to_string(seed_) + " step=" + std::to_string(step) + ": " + error.what());
            }
        }
        check(lsn_ > 10, "scenario did not exercise enough committed operations");
    }

private:
    Directory directory_;
    test::LeaseClock clock_;
    std::array<std::shared_ptr<Voter>, 5> voters_;
    std::vector<std::shared_ptr<Replica>> replicas_;
    std::array<std::unique_ptr<Instance>, 2> nodes_;
    std::array<std::string, 12> keys_;
    std::map<std::string, std::string> expected_;
    unsigned leader_ = 0;
    std::uint64_t lsn_ = 0, seed_, random_;

    std::unique_ptr<Instance> make_node(unsigned node) {
        return std::make_unique<Instance>(replicas_, chunkstore::metaspace::root(1), "model-node-" + std::to_string(node),
                                       256 * 1024, std::make_unique<KvFsm>(), &clock_);
    }
    std::uint64_t next() {
        random_ ^= random_ << 13; random_ ^= random_ >> 7; random_ ^= random_ << 17;
        return random_;
    }
    std::string value() {
        std::string result(next() % 192, '\0');
        for (char& byte : result) byte = static_cast<char>(next() & 255);
        return result;
    }
    void heal() { for (auto& voter : voters_) { voter->online = true; voter->lose_log_ack = false; } }
    void record(unsigned key, const std::string& data) { expected_[keys_[key]] = data; ++lsn_; }
    void verify(Instance& node) const {
        check(node.status().last_applied == lsn_, "applied LSN differs from reference model");
        for (const auto& key : keys_) {
            const auto expected = expected_.find(key);
            const auto actual = node.get(key);
            if (expected == expected_.end()) check(!actual, "FSM invented a key");
            else check(actual && *actual == expected->second, "FSM differs from independently updated KV model");
        }
        check(!node.get("never-written"), "FSM invented an unrelated key");
    }
    void synchronize() {
        nodes_[leader_]->heartbeat(); // Explicitly advertise the latest committed prefix before comparing full states.
        for (unsigned attempt = 0; attempt < 10; ++attempt) {
            check(nodes_[1 - leader_]->catch_up().has_value(), "follower lost initialized root");
            if (nodes_[1 - leader_]->status().last_applied == lsn_) break;
            clock_.advance(std::chrono::milliseconds(250));
            nodes_[leader_]->renew_lease_if_due(std::chrono::milliseconds(100));
        }
        verify(*nodes_[1 - leader_]);
    }
    void set(unsigned key, const std::string& data) {
        const auto command = encode_set(keys_[key], data);
        try {
            check(nodes_[leader_]->propose(command) == lsn_ + 1, "proposal returned wrong LSN");
            record(key, data);
        } catch (const Unavailable&) {
            check(!nodes_[leader_]->status().leader, "lost write quorum retained leadership");
            verify(*nodes_[leader_]);
            const bool persisted = stored(command);
            heal();
            if (persisted) record(key, data);
            takeover();
        }
        verify(*nodes_[leader_]);
    }
    bool stored(const std::string& command) const {
        // Independent test-side observation of successful durable writes, not
        // the production recovery result. With all five readable, any complete
        // compatible uncertain tail must be retained during takeover.
        return std::any_of(voters_.begin(), voters_.end(), [&](const auto& voter) {
            return voter->stored_lsn == lsn_ + 1 && voter->stored_command == command;
        });
    }
    void takeover() {
        const auto old = leader_;
        leader_ = 1 - leader_;
        nodes_[leader_]->campaign();
        verify(*nodes_[leader_]);
        if (nodes_[old]->status().leader) unit::expect<Error>([&] { nodes_[old]->heartbeat(); });
        check(!nodes_[old]->status().leader, "previous primary survived durable fencing");
    }
    void uncertain_write(unsigned mode) {
        const auto key = static_cast<unsigned>(next() % keys_.size());
        const auto data = value();
        if (mode < 2) {
            // mode 0: nobody stores it. mode 1: two persist, fewer than quorum.
            for (unsigned i = 0; i < voters_.size(); ++i) voters_[i]->online = mode == 1 && i < 2;
        } else {
            // All five persist it, but three acknowledgements are lost.
            for (unsigned i = 0; i < 3; ++i) voters_[i]->lose_log_ack = true;
        }
        const auto command = encode_set(keys_[key], data);
        unit::expect<Unavailable>([&] { nodes_[leader_]->propose(command); });
        check(!nodes_[leader_]->status().leader, "uncertain proposal kept its primary role");
        verify(*nodes_[leader_]); // Must not speculatively apply an unacknowledged write.
        heal();
        // With all original voters readable, recovery adopts a complete
        // uncertain suffix if it exists. This is not a failed-write rollback.
        if (stored(command)) record(key, data);
        takeover();
    }
};

void reference_model_seed_one() { Scenario(0x12345678).run(120); }
void reference_model_seed_two() { Scenario(0x9e3779b97f4a7c15ULL).run(120); }
void reference_model_seed_three() { Scenario(0xd1b54a32d192ed03ULL).run(120); }
}

int main() {
    return unit::run({{"reference_model_seed_one", reference_model_seed_one},
                      {"reference_model_seed_two", reference_model_seed_two},
                      {"reference_model_seed_three", reference_model_seed_three}});
}
