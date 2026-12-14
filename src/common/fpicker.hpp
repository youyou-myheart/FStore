#pragma once

#include "common/chunk_id.hpp"
#include <cstddef>
#include <optional>
#include <stdexcept>

namespace chunkstore {

// Caller-owned, allocation-free PG picker. Ranges are sorted, disjoint [begin,end)
// intervals exposing size(), operator[], begin(), end() (including protobuf).
// No references are retained. Call Rebind after changing the ranges. One owner
// per picker, or external serialization; independent owners need different seeds.
class FPicker {
public:
    bool empty() const noexcept { return count_ == 0; }
    std::uint32_t size() const noexcept { return count_; }

    // O(number of ranges), only at initialization. The seed selects an ordinal
    // among PGs, not ranges, so unequal/sparse intervals receive equal PG weight.
    template<class Ranges> void Reset(const Ranges& ranges, std::uint64_t seed) {
        FPicker next;
        next.count_ = Validate(ranges);
        if (next.count_) {
            auto ordinal = seed % next.count_;
            while (ordinal >= ranges[next.range_].end() - ranges[next.range_].begin()) {
                ordinal -= ranges[next.range_].end() - ranges[next.range_].begin();
                ++next.range_;
            }
            next.next_ = ranges[next.range_].begin() + static_cast<std::uint32_t>(ordinal);
        }
        *this = next;
    }

    // Preserve the next PG when it still belongs to the Space. Otherwise move
    // forward across the gap/wrap. Unrelated configuration updates do not reset
    // the rotation; additions join on the next traversal. O(number of ranges).
    template<class Ranges> void Rebind(const Ranges& ranges) {
        FPicker next;
        next.count_ = Validate(ranges);
        if (next.count_) {
            while (next.range_ < static_cast<std::size_t>(ranges.size()) && ranges[next.range_].end() <= next_) ++next.range_;
            if (next.range_ == static_cast<std::size_t>(ranges.size())) next.range_ = 0;
            const auto& range = ranges[next.range_];
            next.next_ = next_ >= range.begin() && next_ < range.end() ? next_ : range.begin();
        }
        *this = next;
    }

    // O(1), including sparse ranges: no hash, division, allocation, lock or
    // atomic. A complete traversal picks each PG exactly once.
    template<class Ranges> std::uint32_t Pick(const Ranges& ranges) {
        if (!count_) throw std::out_of_range("FPicker has no PGs");
        const auto result = next_++;
        if (next_ == ranges[range_].end()) {
            if (++range_ == static_cast<std::size_t>(ranges.size())) range_ = 0;
            next_ = ranges[range_].begin();
        }
        return result;
    }

    // Encode a selected PG in the existing monotonically increasing hash
    // cursor. unhash_index56(result) is the 56-bit Chunk index.
    static std::optional<std::uint64_t> CursorAtOrAfter(std::uint64_t lower, std::uint32_t pg) {
        if (pg >= global_pg_count) throw std::invalid_argument("PG exceeds global pool");
        const auto current = static_cast<std::uint32_t>(lower % global_pg_count);
        const auto delta = pg >= current ? pg - current : global_pg_count - current + pg;
        if (lower > ChunkId::max_index || delta > ChunkId::max_index - lower) return std::nullopt;
        return lower + delta;
    }

private:
    template<class Ranges> static std::uint32_t Validate(const Ranges& ranges) {
        std::uint32_t count = 0, end = 0;
        for (const auto& range : ranges) {
            if (range.begin() < end || range.begin() >= range.end() || range.end() > global_pg_count)
                throw std::invalid_argument("invalid FPicker PG ranges");
            count += range.end() - range.begin();
            end = range.end();
        }
        return count;
    }
    std::size_t range_ = 0;
    std::uint32_t next_ = 0, count_ = 0;
};
} // namespace chunkstore
