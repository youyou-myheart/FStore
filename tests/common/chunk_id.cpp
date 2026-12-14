#include "common/chunk_id.hpp"
#include "common/metaspace.hpp"

namespace meta = chunkstore::metaspace;

#include <array>
#include <iostream>

using chunkstore::ChunkId;
void check(bool condition) { if (!condition) throw std::runtime_error("Chunk ID check failed"); }

int main() {
    try {
        const auto packed = ChunkId::sequence(0x12345, 0x67890abcdefULL);
        check(ChunkId{packed, 0xab, 0x01020304050607}.str() == "1234567890abcdefab01020304050607");
        check(ChunkId::sequence(ChunkId::max_shard, ChunkId::max_local_sequence) == UINT64_MAX);
        check(ChunkId{UINT64_MAX, 255, ChunkId::max_index}.str() == std::string(32, 'f'));
        for (const auto shard : {0u, 1u, 256u, 257u, ChunkId::max_shard}) {
            for (const auto seq : std::array<std::uint64_t, 3>{0, 1, ChunkId::max_local_sequence}) {
                for (const auto cursor : std::array<std::uint64_t, 4>{0, 1, 10000000, ChunkId::max_index}) {
                    const ChunkId id{ChunkId::sequence(shard, seq), 254, chunkstore::unhash_index56(cursor)};
                    const auto parsed = ChunkId::parse(id.str());
                    check(parsed.shard_id() == shard && parsed.local_sequence() == seq);
                    check(parsed.space_id == 254 && parsed.cursor() == cursor && parsed.pg() == cursor % 10000000);
                }
            }
        }
        const auto reject = [](auto call) {
            try { call(); } catch (const std::invalid_argument&) { return; }
            throw std::runtime_error("accepted overflowing field");
        };
        reject([] { ChunkId::sequence(1u << 20, 0); });
        reject([] { ChunkId::sequence(1, 1ULL << 44); });
        reject([] { ChunkId{1, 1, 1ULL << 56}.str(); });
        reject([] { chunkstore::unhash_index56(1ULL << 56); });
        for (const auto shard : {0u, 1u, 257u, ChunkId::max_shard}) {
            const auto root = meta::root(shard);
            check(meta::is_root(root) && !meta::is_part(root) && !meta::is_manifest(root));
            const auto id = ChunkId::parse(root);
            check(id.shard_id() == shard && id.index == shard && id.local_sequence() == 0);
            for (auto pg = meta::pg_begin; pg < chunkstore::global_pg_count; ++pg) {
                const auto moved = meta::transfer_root(root, 1, pg);
                const auto again = meta::transfer_root(moved, 2, pg);
                check(meta::is_root(moved) && moved != root && again != moved && again != root);
                check(meta::pg(moved) == pg && meta::pg(again) == pg);
                check(ChunkId::parse(again).shard_id() == shard);
            }
            auto part = ChunkId{ChunkId::sequence(shard, 1), 255, meta::manifest_bit - 1};
            check(meta::is_part(part.str()) && !meta::is_manifest(part.str()));
            ++part.index;
            check(meta::is_manifest(part.str()) && !meta::is_part(part.str()));
            reject([&] { meta::transfer_root(part.str(), 1, meta::pg_begin); });
        }
        for (auto bad : {"manifest-a", "root-0", "00000000000000ff00000000000000", ""})
            reject([&] { meta::pg(bad); });
        auto reused = meta::root(7);
        for (unsigned i = 0; i < 32; ++i) {
            const auto expected = ChunkId::parse(reused).pg();
            check(meta::pg(reused) == expected);
            const char original = reused[i];
            for (char invalid : {'G', 'F', '/', char(0), char(255)}) {
                reused[i] = invalid;
                check(!chunkstore::valid_storage_chunk_id(reused));
                reject([&] { meta::pg(reused); });
            }
            reused[i] = original;
            check(meta::pg(reused) == expected);
        }
        reused[16] = '0';
        reject([&] { meta::pg(reused); });
        std::uint64_t value = 1234567;
        for (int i = 0; i < 10000; ++i) {
            value = value * 6364136223846793005ULL + 1442695040888963407ULL;
            const auto low = value & ChunkId::max_index;
            check(chunkstore::hash_index56(chunkstore::unhash_index56(low)) == low);
            check(chunkstore::unhash_index56(chunkstore::hash_index56(low)) == low);
        }
        for (const auto bad : {"", "000000000000000000000000", "00000000000000000000000000000",
                               "0000000000000000000000000000000", "00000000000000000000000000000A",
                               "00000000000000000000000000000/", "0000000000000000000000000000000A"}) {
            bool rejected = false;
            try { ChunkId::parse(bad); } catch (const std::invalid_argument&) { rejected = true; }
            check(rejected);
        }
        for (const auto length : {24, 30}) {
            check(!chunkstore::valid_storage_chunk_id(std::string(length, 'a')));
            reject([&] { ChunkId::parse(std::string(length, 'a')); });
        }
        check(chunkstore::valid_storage_chunk_id(std::string(32, 'a')));
    } catch (const std::exception& error) { std::cerr << error.what() << '\n'; return 1; }
}
