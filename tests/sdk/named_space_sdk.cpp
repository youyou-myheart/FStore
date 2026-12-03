#include "sdk/fmeta_distributed_client.hpp"
#include "sdk/blob_writer.hpp"
#include "support/unit.hpp"
#include <algorithm>
#include <iostream>
#include <map>

using chunkstore::meta::DistributedClient;
namespace wire = fstore::meta::v1;
using unit::check;

// Kept alive across host and master failures by named_space_onebox.py. This
// exercises cached routes/channels as well as the ordinary wire operations.
int main(int argc, char** argv) {
    try {
        if (argc != 2) throw std::invalid_argument("master endpoint required");
        DistributedClient client(argv[1], "logs", 200, 1000);
        const auto shards = client.Shards();
        check(shards.size() == 4, "Space must have four shards");
        std::map<std::uint32_t, std::vector<std::string>> keys;
        std::map<std::string, std::string> values;
        std::map<std::string, std::uint64_t> blobs;
        for (auto shard : shards) {
            for (unsigned i = 0; keys[shard].size() < 4; ++i) {
                const auto key = "sdk/" + std::to_string(i);
                if (client.ShardFor(key) == shard) keys[shard].push_back(key);
            }
            auto& names = keys[shard]; std::sort(names.begin(), names.end());
            std::vector<wire::KVMutation> batch;
            for (const auto& key : names) {
                wire::KVMutation m; m.set_key(key); m.set_value(std::string("value\0", 6) + key);
                values[key] = m.value(); batch.push_back(std::move(m));
            }
            const auto token = "batch-" + std::to_string(shard);
            const auto lsn = client.Write(batch, token);
            check(client.Write(batch, token) == lsn, "SDK batch retry not deduplicated");
            const auto created = client.create_blob(names.front(), 3, "blob-" + std::to_string(shard));
            check(created.blob().shard_id() == shard && created.chunks_size() == 3, "Blob routed to wrong shard");
            blobs[names.front()] = created.blob().seq_id();
            check(client.get_blob(created.blob().seq_id()).blob().blob_name() == names.front(), "sequence route wrong");
        }
        const std::string binary("binary\0\xff", 8);
        client.Put(binary, "", "binary"); check(client.Get(binary) == std::optional<std::string>(""), "empty value missing");
        client.Delete(binary, "binary-delete"); check(!client.Get(binary), "binary delete failed");
        std::vector<wire::KVMutation> crossing(2);
        crossing[0].set_key(keys[shards[0]][0]); crossing[0].set_value("must-not-apply");
        crossing[1].set_key(keys[shards[1]][0]); crossing[1].set_value("must-not-apply");
        unit::expect<std::invalid_argument>([&] { client.Write(crossing); });
        chunkstore::BlobWriter writer(argv[1], "logs", "writer/blob", "writer-create");
        writer.append("abc");
        const auto abandoned = writer.chunk_id();
        const auto old_route = client.locate_chunk(abandoned).chunk();
        chunkstore::ClientOptions writer_options; writer_options.pg_epoch = old_route.pg().epoch();
        // Real storage rejection on one healthy replica; the other two append.
        chunkstore::ChunkClient(old_route.pg().replicas(0).endpoint(), writer_options).freeze_chunk(abandoned, 3);
        writer.append("def"); writer.close();
        const auto replacement = writer.chunk_id();
        check(abandoned != replacement && writer.length() == 6, "real BlobWriter did not replace the failed Chunk");
        const auto verify = [&] {
            const auto chunks = client.list_blob_chunks(writer.seq_id());
            check(chunks.chunk_ids_size() == 2 && chunks.closed_chunks_size() == 2, "Blob extents lost during takeover");
            for (const auto& extent : chunks.closed_chunks()) check(extent.length() == 3, "logical boundary changed");
            check(chunkstore::read_blob_chunk(client, abandoned, 0, 3).to_string() == "abc" &&
                  chunkstore::read_blob_chunk(client, replacement, 0, 3).to_string() == "def", "Blob prefix/replacement data differs");
            unit::expect<std::out_of_range>([&] { chunkstore::read_blob_chunk(client, abandoned, 3, 3); });
            for (const auto& [key, value] : values) check(client.Get(key) == std::optional(value), "KV changed after failure");
            for (const auto& [name, seq] : blobs) {
                check(client.get_blob(name).blob().seq_id() == seq, "name index changed");
                check(client.list_blob_chunks(seq).chunk_ids_size() == 3, "Blob chunks changed");
            }
            for (auto shard : shards) {
                std::vector<std::string> scanned; std::optional<std::string> after;
                for (;;) {
                    const auto page = client.Scan(shard, "sdk/", after ? std::optional<std::string_view>(*after) : std::nullopt, 2);
                    for (const auto& e : page.entries()) { scanned.push_back(e.key()); check(e.value() == values.at(e.key()), "scan value mismatch"); }
                    if (!page.has_next_after()) break;
                    after = page.next_after();
                }
                check(scanned == keys[shard], "scan pagination lost/repeated keys");
            }
        };
        verify(); std::cout << "READY" << std::endl;
        std::string action;
        while (std::getline(std::cin, action)) {
            if (action == "refresh") {
                client.Refresh();
                for (auto shard : shards) { const auto& key = keys[shard][0]; client.Put(key, values[key], "after-failover-" + std::to_string(shard)); }
            } else if (action != "verify") throw std::invalid_argument("unknown test phase");
            verify(); std::cout << "PASS " << action << std::endl;
        }
        return 0;
    } catch (const std::exception& error) { std::cerr << error.what() << std::endl; return 1; }
}
