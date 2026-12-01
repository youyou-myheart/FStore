#include "sdk/space_client.hpp"
#include "support/unit.hpp"
#include <iostream>

int main(int argc, char** argv) {
    try {
        if (argc != 4) throw std::invalid_argument("MASTER META SHARD required");
        chunkstore::SpaceClient client(argv[1], argv[2], "logs");
        const auto shard = static_cast<std::uint32_t>(std::stoul(argv[3]));
        auto blob = client.create_blob(2, "sdk-create", shard);
        auto empty = client.allocate_blob("sdk-empty", shard);
        unit::check(client.get_blob(empty.seq_id()).blob().chunk_count() == 0, "empty Blob not persisted");
        const std::string data(128 * 1024, 'S');
        for (const auto& chunk : blob.chunks) {
            chunk.create(); chunk.append(0, data, 1000); chunk.sync(data.size());
            unit::check(chunk.read(0, data.size()).to_string() == data, "quorum read differs");
            const auto copies = chunk.read_replicas(0, data.size());
            unit::check(copies.size() == 3, "expected three data replicas");
            for (const auto& copy : copies) unit::check(!copy.error && copy.data.to_string() == data, "replica payload differs");
            chunk.freeze(data.size());
            unit::check(client.open_chunk(chunk.id()).read(0, data.size()).to_string() == data, "open frozen chunk differs");
        }
        auto extra = client.allocate_chunks(blob.seq_id, 1, "sdk-extend");
        unit::check(extra.chunks.size() == 1 && client.get_blob(blob.seq_id).blob().chunk_count() == 3, "extension not persisted");
        unit::check(client.list_blob_chunks(blob.seq_id).chunk_ids_size() == 3, "list Chunk IDs differs");
        std::cout << "PASS split SDK: metadata on FMeta, physical replica write/sync/read/freeze on FServer\n";
    } catch (const std::exception& error) { std::cerr << error.what() << '\n'; return 1; }
}
