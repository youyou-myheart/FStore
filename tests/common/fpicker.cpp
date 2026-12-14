#include "common/fpicker.hpp"
#include "support/unit.hpp"
#include <array>
#include <map>
#include <thread>
#include <type_traits>
#include <vector>

using chunkstore::FPicker;
using unit::check;
namespace {
struct Range {
    std::uint32_t first, last;
    std::uint32_t begin() const { return first; }
    std::uint32_t end() const { return last; }
};
void empty_and_invalid() {
    FPicker picker; const std::vector<Range> empty;
    picker.Reset(empty, 9); check(picker.empty(), "empty range became nonempty");
    unit::expect<std::out_of_range>([&] { picker.Pick(empty); });
    const std::array good{Range{3, 5}}; picker.Reset(good, 0);
    for (const auto& bad : std::vector<std::vector<Range>>{{{1, 1}}, {{4, 3}}, {{0, 10000001}}, {{4, 6}, {3, 4}}, {{0, 5}, {4, 7}}}) {
        unit::expect<std::invalid_argument>([&] { picker.Reset(bad, 1); });
        unit::expect<std::invalid_argument>([&] { picker.Rebind(bad); });
    }
    check(picker.Pick(good) == 3, "invalid update mutated picker");
}
void cycles_and_sparse_weighting() {
    const std::array ranges{Range{1, 2}, Range{7000000, 7000009}, Range{9999999, 10000000}};
    for (const auto seed : std::array<std::uint64_t, 5>{0, 1, 8, 10, chunkstore::ChunkId::max_index}) {
        FPicker picker; picker.Reset(ranges, seed);
        std::map<std::uint32_t, unsigned> counts;
        for (unsigned i = 0; i < 110003; ++i) ++counts[picker.Pick(ranges)];
        check(counts.size() == 11 && counts.contains(1) && counts.contains(9999999), "sparse PG omitted");
        for (const auto& [pg, count] : counts) { (void)pg; check(count == 10000 || count == 10001, "rotation is not PG weighted"); }
    }
    const std::array single{Range{9999999, 10000000}};
    FPicker picker; picker.Reset(single, chunkstore::ChunkId::max_index);
    for (unsigned i = 0; i < 100; ++i) check(picker.Pick(single) == 9999999, "single PG wrapped incorrectly");
}
void rebind_preserves_progress() {
    const std::array old{Range{2, 5}, Range{8, 10}};
    FPicker picker; picker.Reset(old, 0); check(picker.Pick(old) == 2, "wrong initial ordinal");
    picker.Rebind(old); check(picker.Pick(old) == 3, "unrelated update restarted rotation");
    const std::array changed{Range{1, 3}, Range{6, 8}, Range{9, 10}};
    picker.Rebind(changed);
    for (const auto expected : {6u, 7u, 9u, 1u, 2u, 6u}) check(picker.Pick(changed) == expected, "rebind selected stale/gap PG");
    const std::array before{Range{0, 1}};
    picker.Rebind(before); check(picker.Pick(before) == 0, "removed tail did not wrap");
    const std::vector<Range> empty; picker.Rebind(empty); check(picker.empty(), "unbind all retained stale PG");
    picker.Rebind(old); check(picker.Pick(old) == 2, "rebind after empty failed");
}
void owner_local_parallel_rotation() {
    const std::array ranges{Range{11, 48}};
    std::array<std::array<unsigned, 37>, 8> counts{};
    std::vector<std::jthread> workers;
    for (unsigned n = 0; n < counts.size(); ++n) workers.emplace_back([&, n] {
        FPicker picker; picker.Reset(ranges, chunkstore::hash_chunk_index(n + 1));
        for (unsigned i = 0; i < 370003; ++i) ++counts[n][picker.Pick(ranges) - 11];
    });
    workers.clear();
    for (unsigned pg = 0; pg < 37; ++pg) {
        unsigned sum = 0; for (const auto& owner : counts) sum += owner[pg];
        check(sum >= 80000 && sum <= 80008, "independent streams lost long-term balance");
    }
    static_assert(std::is_trivially_copyable_v<FPicker> && sizeof(FPicker) <= 16);
}
void cursor_boundaries_and_id_mapping() {
    constexpr auto mod = chunkstore::global_pg_count;
    for (const auto lower : std::array<std::uint64_t, 6>{0, 1, mod - 1, mod, chunkstore::ChunkId::max_index - mod, chunkstore::ChunkId::max_index}) {
        for (const auto pg : {0u, 1u, 9999999u, static_cast<unsigned>(chunkstore::ChunkId::max_index % mod)}) {
            const auto result = FPicker::CursorAtOrAfter(lower, pg);
            if (result) {
                check(*result >= lower && *result % mod == pg && *result - lower < mod, "cursor alignment wrong");
                check(chunkstore::hash_index56(chunkstore::unhash_index56(*result)) == *result, "ID changed selected PG");
            } else check(chunkstore::ChunkId::max_index - lower < mod, "premature exhaustion");
        }
    }
    check(FPicker::CursorAtOrAfter(chunkstore::ChunkId::max_index, chunkstore::ChunkId::max_index % mod) == chunkstore::ChunkId::max_index, "last cursor lost");
    check(!FPicker::CursorAtOrAfter(chunkstore::ChunkId::max_index, (chunkstore::ChunkId::max_index % mod + 1) % mod), "uint64 wrap accepted");
    unit::expect<std::invalid_argument>([] { FPicker::CursorAtOrAfter(0, mod); });
}
}
int main() { return unit::run({{"empty and invalid ranges", empty_and_invalid}, {"cycles, gaps and unequal ranges", cycles_and_sparse_weighting},
    {"rebind preserves progress", rebind_preserves_progress}, {"independent concurrent owners", owner_local_parallel_rotation},
    {"cursor overflow and ID mapping", cursor_boundaries_and_id_mapping}}); }
