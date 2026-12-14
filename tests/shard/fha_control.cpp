#include "support/chunk_ids.hpp"
#include "shard/fha_control.hpp"
#include "fha/fha_storage.hpp"
#include "support/unit.hpp"

#include <google/protobuf/text_format.h>
#include <filesystem>
#include <fstream>
#include <functional>
#include <limits>
#include <vector>
#include <unistd.h>

namespace control = fstore::fha::control::v1;
using unit::check;
namespace {
struct Directory {
    std::filesystem::path path;
    Directory() {
        char pattern[] = "/tmp/fstore-fha-config-XXXXXX";
        if (!::mkdtemp(pattern)) throw std::runtime_error("mkdtemp failed");
        path = pattern;
    }
    ~Directory() { std::error_code ignored; std::filesystem::remove_all(path, ignored); }
};
control::Config valid() {
    control::Config config; config.set_node_id("master-a"); config.set_bucket_count(16);
    for (int i = 0; i < 5; ++i) config.add_meta_endpoints("127.0.0.1:" + std::to_string(8100 + i));
    for (unsigned i = 0; i < 2; ++i) {
        auto* shard = config.add_shards(); shard->set_id(i + 1); shard->set_root_chunk_id(chunkstore::metaspace::root(shard->id()));
        auto* range = shard->add_buckets(); range->set_begin(i * 8); range->set_end((i + 1) * 8);
    }
    return config;
}
void save(const std::filesystem::path& path, const control::Config& config) {
    std::string text;
    check(google::protobuf::TextFormat::PrintToString(config, &text), "cannot encode config fixture");
    std::ofstream output(path); output << text; check(bool(output), "cannot save config fixture");
}
void defaults_and_fragmented_ranges() {
    Directory root; const auto path = root.path / "fha.pbtxt";
    auto config = valid(); save(path, config);
    const auto loaded = chunkstore::fha::load_control_config(path);
    check(loaded.capacity() == chunkstore::fha::max_chunk_bytes && loaded.rpc_timeout_ms() == 100 &&
          loaded.checkpoint_rpc_timeout_ms() == 500 &&
          loaded.heartbeat_interval_ms() == 100 && loaded.election_timeout_ms() == 1000 && loaded.automatic_election() &&
          loaded.kv_fsm() && loaded.replicate_configuration() && loaded.configuration_shard_id() == 1,
          "missing bootstrap defaults");
    config.set_automatic_election(false); config.set_kv_fsm(false); save(path, config);
    const auto manual = chunkstore::fha::load_control_config(path);
    check(!manual.automatic_election() && manual.rpc_timeout_ms() == 1000 && !manual.kv_fsm() && !manual.replicate_configuration(), "manual opaque mode defaults changed");
    config.set_automatic_election(true); config.set_heartbeat_interval_ms(20); config.set_election_timeout_ms(300);
    save(path, config);
    const auto fast = chunkstore::fha::load_control_config(path);
    check(fast.rpc_timeout_ms() == 20 && fast.checkpoint_rpc_timeout_ms() == 150, "RPC budgets exceed their lease windows");
    auto* first = config.mutable_shards(0); first->clear_buckets();
    auto* range = first->add_buckets(); range->set_begin(0); range->set_end(4);
    range = first->add_buckets(); range->set_begin(12); range->set_end(16);
    auto* second = config.mutable_shards(1)->mutable_buckets(0); second->set_begin(4); second->set_end(12);
    save(path, config);
    check(chunkstore::fha::load_control_config(path).shards(0).buckets_size() == 2, "fragmented valid assignment rejected");
}
void invalid_membership_and_mapping() {
    Directory root; const auto path = root.path / "fha.pbtxt";
    using Mutation = std::function<void(control::Config&)>;
    for (const auto& mutate : std::vector<Mutation>{
        [](auto& c) { c.set_configuration_shard_id(99); },
        [](auto& c) { c.set_kv_fsm(false); c.set_replicate_configuration(true); },
        [](auto& c) { c.clear_node_id(); }, [](auto& c) { c.set_node_id("../bad"); },
        [](auto& c) { c.set_node_id("."); }, [](auto& c) { c.set_node_id(".."); },
        [](auto& c) { c.set_node_id(std::string(129, 'a')); },
        [](auto& c) { c.set_node_id(std::string("node\0id", 7)); },
        [](auto& c) { c.set_bucket_count(0); }, [](auto& c) { c.mutable_meta_endpoints()->RemoveLast(); },
        [](auto& c) { c.add_meta_endpoints("127.0.0.1:9000"); },
        [](auto& c) { c.set_meta_endpoints(4, ""); },
        [](auto& c) { c.set_meta_endpoints(4, std::string(513, 'a')); },
        [](auto& c) { c.set_meta_endpoints(4, std::string("127.0.0.1:9000\0hidden", 20)); },
        [](auto& c) { c.set_meta_endpoints(4, c.meta_endpoints(0)); },
        [](auto& c) { c.set_meta_endpoints(4, "127.0.0.1:0"); },
        [](auto& c) { c.set_capacity(0); }, [](auto& c) { c.set_capacity(1023); },
        [](auto& c) { c.set_capacity(chunkstore::fha::max_chunk_bytes + 1); },
        [](auto& c) { c.set_rpc_timeout_ms(0); }, [](auto& c) { c.set_rpc_timeout_ms(60001); },
        [](auto& c) { c.set_rpc_timeout_ms(101); },
        [](auto& c) { c.set_checkpoint_rpc_timeout_ms(0); },
        [](auto& c) { c.set_checkpoint_rpc_timeout_ms(501); },
        [](auto& c) { c.set_checkpoint_rpc_timeout_ms(60001); },
        [](auto& c) { c.set_heartbeat_interval_ms(0); }, [](auto& c) { c.set_heartbeat_interval_ms(60001); },
        [](auto& c) { c.set_heartbeat_interval_ms(UINT32_MAX); },
        [](auto& c) { c.set_election_timeout_ms(299); }, [](auto& c) { c.set_election_timeout_ms(3600001); },
        [](auto& c) { c.clear_shards(); }, [](auto& c) { c.mutable_shards(1)->set_id(1); },
        [](auto& c) { c.mutable_shards(0)->clear_root_chunk_id(); },
        [](auto& c) { c.mutable_shards(0)->set_root_chunk_id("../root"); },
        [](auto& c) { c.mutable_shards(0)->set_root_chunk_id(std::string(129, 'r')); },
        [](auto& c) { c.mutable_shards(1)->set_root_chunk_id("root.1"); },
        [](auto& c) { c.mutable_shards(1)->clear_buckets(); },
        [](auto& c) { c.mutable_shards(0)->mutable_buckets(0)->set_end(0); },
        [](auto& c) { c.mutable_shards(0)->mutable_buckets(0)->set_begin(9); },
        [](auto& c) { c.mutable_shards(0)->mutable_buckets(0)->set_begin(1); },
        [](auto& c) { c.mutable_shards(1)->mutable_buckets(0)->set_end(UINT32_MAX); },
        [](auto& c) { c.mutable_shards(1)->mutable_buckets(0)->set_begin(7); },
        [](auto& c) { c.mutable_shards(1)->mutable_buckets(0)->set_begin(9); },
        [](auto& c) { c.mutable_shards(1)->mutable_buckets(0)->set_end(15); },
        [](auto& c) { c.mutable_shards(1)->mutable_buckets(0)->set_end(17); }}) {
        auto config = valid(); mutate(config); save(path, config);
        unit::expect<std::invalid_argument>([&] { chunkstore::fha::load_control_config(path); });
    }
}
void explicit_boundaries_and_optional_defaults() {
    Directory root; const auto path = root.path / "fha.pbtxt";
    auto config = valid();
    config.set_node_id(std::string(128, 'n'));
    config.set_capacity(1024); config.set_rpc_timeout_ms(1);
    config.set_heartbeat_interval_ms(1); config.set_election_timeout_ms(10);
    config.set_automatic_election(true); config.set_kv_fsm(true);
    config.mutable_shards(0)->set_root_chunk_id(chunkstore::metaspace::root(0));
    config.mutable_shards(1)->set_root_chunk_id(chunkstore::metaspace::root(chunkstore::ChunkId::max_shard));
    config.mutable_shards(0)->set_id(0); config.mutable_shards(1)->set_id(chunkstore::ChunkId::max_shard);
    save(path, config);
    const auto small = chunkstore::fha::load_control_config(path);
    check(small.capacity() == 1024 && small.rpc_timeout_ms() == 1 && small.heartbeat_interval_ms() == 1 &&
          small.election_timeout_ms() == 10 && small.shards(0).id() == 0 && small.shards(1).id() == chunkstore::ChunkId::max_shard,
          "valid minimum or 20-bit shard IDs rejected");

    config.set_capacity(chunkstore::fha::max_chunk_bytes); config.set_rpc_timeout_ms(60000);
    config.set_heartbeat_interval_ms(60000); config.set_election_timeout_ms(3600000);
    config.set_automatic_election(false); config.set_kv_fsm(false);
    save(path, config);
    const auto large = chunkstore::fha::load_control_config(path);
    check(large.rpc_timeout_ms() == 60000 && large.heartbeat_interval_ms() == 60000 &&
          large.election_timeout_ms() == 3600000 && !large.automatic_election() && !large.kv_fsm(),
          "explicit maximum or false options lost");

    config = valid(); config.set_heartbeat_interval_ms(100); config.set_election_timeout_ms(300);
    config.set_rpc_timeout_ms(30); save(path, config);
    check(chunkstore::fha::load_control_config(path).rpc_timeout_ms() == 30, "exact automatic RPC budget rejected");
    config.set_rpc_timeout_ms(31); save(path, config);
    unit::expect<std::invalid_argument>([&] { chunkstore::fha::load_control_config(path); });

    config = valid(); config.set_automatic_election(false); config.set_heartbeat_interval_ms(1);
    config.set_election_timeout_ms(3); config.clear_rpc_timeout_ms(); config.clear_kv_fsm();
    save(path, config);
    const auto independent = chunkstore::fha::load_control_config(path);
    check(independent.rpc_timeout_ms() == 1000 && independent.kv_fsm(), "manual election changed independent FSM default");
}
void pool_size_and_shard_count_limits() {
    Directory root; const auto path = root.path / "fha.pbtxt";
    auto config = valid(); config.clear_shards(); config.set_bucket_count(256);
    for (unsigned i = 0; i < 256; ++i) {
        auto* shard = config.add_shards(); shard->set_id(i); shard->set_root_chunk_id(chunkstore::metaspace::root(shard->id()));
        auto* range = shard->add_buckets(); range->set_begin(i); range->set_end(i + 1);
    }
    save(path, config);
    check(chunkstore::fha::load_control_config(path).shards_size() == 256, "256 valid shards rejected");
    config.set_bucket_count(257);
    auto* extra = config.add_shards(); extra->set_id(256); extra->set_root_chunk_id("root-256");
    auto* range = extra->add_buckets(); range->set_begin(256); range->set_end(257);
    save(path, config);
    unit::expect<std::invalid_argument>([&] { chunkstore::fha::load_control_config(path); });

    config = valid(); config.clear_shards(); config.set_bucket_count(UINT32_MAX);
    auto* single = config.add_shards(); single->set_id(1); single->set_root_chunk_id(chunkstore::metaspace::root(1));
    range = single->add_buckets(); range->set_begin(0); range->set_end(UINT32_MAX);
    save(path, config);
    check(chunkstore::fha::load_control_config(path).bucket_count() == UINT32_MAX,
          "maximum bucket pool overflowed range validation");
}
void malformed_or_oversized_config_files() {
    Directory root; const auto path = root.path / "fha.pbtxt";
    for (const auto& content : std::vector<std::string>{"", "not_a_field: true", "node_id: \"unterminated",
             std::string(1024 * 1024 + 1, ' ')}) {
        { std::ofstream output(path, std::ios::binary); output.write(content.data(), static_cast<std::streamsize>(content.size())); }
        unit::expect<std::invalid_argument>([&] { chunkstore::fha::load_control_config(path); });
    }
    unit::expect<std::filesystem::filesystem_error>([&] { chunkstore::fha::load_control_config(root.path / "missing"); });
}
}
int main() { return unit::run({{"defaults_and_fragmented_ranges", defaults_and_fragmented_ranges},
    {"invalid_membership_and_mapping", invalid_membership_and_mapping},
    {"explicit_boundaries_and_optional_defaults", explicit_boundaries_and_optional_defaults},
    {"pool_size_and_shard_count_limits", pool_size_and_shard_count_limits},
    {"malformed_or_oversized_config_files", malformed_or_oversized_config_files}}); }
