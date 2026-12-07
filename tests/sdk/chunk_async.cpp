#include "sdk/chunk_client.hpp"
#include "support/unit.hpp"
#include <iostream>

using namespace chunkstore;
using unit::check;
int main(int argc, char** argv) {
    try {
        check(argc == 4, "three endpoints required");
        const std::vector<std::string> endpoints(argv + 1, argv + argc);
        ReplicatedChunkClient client(endpoints);
        const std::string id = "02030405060708090a0b0c0d0e0f1011";
        auto create = client.create_chunk_async(id, 64);
        check(!create.ready(), "create blocked instead of returning a task");
        check(create.get() == State::Open, "create failed");
        auto suffix = client.append_async(id, 4, std::string("tail"), 1000);
        butil::IOBuf input; input.append("head");
        auto prefix = client.append_async(id, 0, input, 0); input.clear();
        check(!suffix.ready() && !prefix.ready(), "append did not return before owner polling");
        check(prefix.get().offset == 0 && suffix.get().offset == 4, "out-of-order writes did not converge");
        auto quorum = client.read_chunk_async(id, 0, 8);
        auto copies = client.read_replicas_async(id, 0, 8);
        check(quorum.get().equals("headtail"), "quorum read differs");
        for (const auto& copy : copies.get()) check(!copy.error && copy.data.equals("headtail"), "per-replica read differs");
        check(client.sync_chunk_async(id, 8).get() == 8, "sync barrier failed");
        check(client.freeze_chunk_async(id, 8).get() == 8, "quorum freeze failed");
        check(client.read_chunk_async(id, 0, 8).get().equals("headtail"), "immutable read differs");
        std::vector<std::unique_ptr<ChunkClient>> peers;
        std::vector<async::Task<std::uint64_t>> deletes;
        for (const auto& endpoint : endpoints) peers.push_back(std::make_unique<ChunkClient>(endpoint));
        for (auto& peer : peers) deletes.push_back(peer->delete_chunk_async(id));
        std::vector<async::Task<State>> restores;
        for (std::size_t i = 0; i < peers.size(); ++i) restores.push_back(peers[i]->restore_chunk_async(id, deletes[i].get()));
        for (auto& task : restores) check(task.get() == State::Frozen, "restore lost frozen state");
        check(client.read_chunk_async(id, 0, 8).get().equals("headtail"), "restored bytes changed");
        const std::string gap = "030405060708090a0b0c0d0e0f101112"; client.create_chunk_async(gap, 8).get();
        unit::expect<ReplicaCommitError>([&] { client.append_async(gap, 1, std::string("x"), 10).get(); });
        butil::IOBuf full; full.append("12345678");
        client.append_once_async(gap, 0, full, 0).get();
        unit::expect<ReplicaCommitError>([&] { client.append_async(gap, 8, std::string("x"), 0).get(); });
        check(client.read_chunk_async(gap, 0, 8).get().equals("12345678"), "failed append changed committed prefix");
        unit::expect<std::invalid_argument>([&] { client.append_async(gap, 0, std::string{}, 0).get(); });
        std::vector<async::Task<butil::IOBuf>> reads;
        for (unsigned i = 0; i < 64; ++i) reads.push_back(client.read_chunk_async(id, 0, 8));
        for (auto& task : reads) check(task.get().equals("headtail"), "single-owner concurrent read failed");
        std::cout << "PASS async chunk lifecycle, out-of-order writes, quorum and owner fanout\n";
    } catch (const std::exception& error) { std::cerr << error.what() << '\n'; return 1; }
}
