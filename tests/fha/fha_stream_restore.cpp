#include "fha/fha_fsm.hpp"
#include "support/unit.hpp"
#include <algorithm>
#include <cstdlib>
#include <new>
#include <limits>

namespace allocation_probe {
thread_local std::size_t limit = SIZE_MAX, largest = 0;
struct Bound {
    explicit Bound(std::size_t bytes) { largest = 0; limit = bytes; }
    ~Bound() { limit = SIZE_MAX; }
};
}
void* operator new(std::size_t size) {
    allocation_probe::largest = std::max(allocation_probe::largest, size);
    if (size > allocation_probe::limit) throw std::bad_alloc();
    if (void* p = std::malloc(size ? size : 1)) return p;
    throw std::bad_alloc();
}
void* operator new[](std::size_t size) { return ::operator new(size); }
void operator delete(void* p) noexcept { std::free(p); }
void operator delete[](void* p) noexcept { std::free(p); }
void operator delete(void* p, std::size_t) noexcept { std::free(p); }
void operator delete[](void* p, std::size_t) noexcept { std::free(p); }

using namespace chunkstore::fha;
using unit::check;
namespace {
void feed(std::string_view bytes, std::size_t step, const SnapshotSink& sink) {
    sink({});
    while (!bytes.empty()) { const auto part = bytes.substr(0, step); sink(part); bytes.remove_prefix(part.size()); }
    sink({});
}
void every_field_boundary_and_binary_keys() {
    KvFsm source;
    source.apply(1, encode_set_batch({{"", ""}, {std::string("k\0x", 3), std::string("v\0y", 3)}, {"z", std::string(513, 'z')}}));
    const auto image = source.snapshot();
    for (const auto step : {1U, 2U, 3U, 4U, 7U, 8U, 23U, 24U, 31U, 64U, 65536U}) {
        KvFsm target;
        target.restore_from(1, image.size(), [&](const SnapshotSink& sink) { feed(image, step, sink); });
        check(target.snapshot() == image, "fragmented restore changed canonical snapshot or binary data");
        check(target.capacity().estimated_bytes == source.capacity().estimated_bytes, "stream restore counters disagree");
    }
    KvFsm empty, target; const auto zero = empty.snapshot();
    target.restore_from(0, zero.size(), [&](const SnapshotSink& sink) { feed(zero, 1, sink); });
    check(target.snapshot() == zero, "streamed LSN0 snapshot changed");
}
void corrupt_truncated_and_failed_sources_are_atomic() {
    KvFsm source, target;
    source.apply(1, encode_set("new", std::string(4096, 'x')));
    target.apply(1, encode_set("old", "kept"));
    const auto original = target.snapshot(), image = source.snapshot();
    for (std::size_t end = 0; end < image.size(); end += 17) {
        unit::expect<Corrupt>([&] { target.restore_from(1, image.size(), [&](const SnapshotSink& sink) { feed(std::string_view(image).substr(0, end), 11, sink); }); });
        check(target.snapshot() == original, "truncated input published partial map");
    }
    for (const std::size_t index : {std::size_t(0), std::size_t(4), std::size_t(24), image.size() - 1}) {
        auto damaged = image; damaged[index] ^= 1;
        unit::expect<Corrupt>([&] { target.restore_from(1, damaged.size(), [&](const SnapshotSink& sink) { feed(damaged, 13, sink); }); });
        check(target.snapshot() == original, "corrupt image published partial map");
    }
    for (const auto extra : {-1, 1}) {
        unit::expect<Corrupt>([&] { target.restore_from(1, image.size() + extra, [&](const SnapshotSink& sink) { feed(image, 31, sink); }); });
    }
    unit::expect<Unavailable>([&] { target.restore_from(1, image.size(), [&](const SnapshotSink& sink) {
        feed(image, 31, sink); throw Unavailable("source failed after its final fragment");
    }); });
    check(target.snapshot() == original, "late source failure published a new FSM");
    target.restore_from(1, image.size(), [&](const SnapshotSink& sink) { feed(image, 31, sink); });
    check(target.snapshot() == image, "retry after failed restore did not succeed");
}
void large_image_never_allocates_a_serialized_copy() {
    KvFsm source;
    for (unsigned i = 0; i < 1536; ++i) source.apply(i + 1, encode_set("key/" + std::to_string(i), std::string(8192, 'v')));
    const auto image = source.snapshot();
    check(image.size() > 12 * 1024 * 1024, "test does not exceed one chunk");
    KvFsm target;
    {
        allocation_probe::Bound guard(256 * 1024);
        target.restore_from(1536, image.size(), [&](const SnapshotSink& sink) { feed(image, 65536, sink); });
    }
    check(target.capacity().keys == 1536 && target.get("key/1535") == std::string(8192, 'v'), "bounded restore lost data");
    check(target.snapshot() == image, "bounded large restore changed bytes");
}
void custom_fsm_compatibility_fallback() {
    struct Custom : Fsm {
        KvFsm kv;
        void validate(std::string_view v) const override { kv.validate(v); }
        void apply(std::uint64_t lsn, std::string_view v) override { kv.apply(lsn, v); }
        std::string snapshot() const override { return kv.snapshot(); }
        void restore(std::uint64_t lsn, std::string_view v) override { kv.restore(lsn, v); }
        std::uint64_t last_applied() const override { return kv.last_applied(); }
    } custom;
    KvFsm source; source.apply(1, encode_set("x", "y")); const auto image = source.snapshot();
    custom.restore_from(1, image.size(), [&](const SnapshotSink& sink) { feed(image, 1, sink); });
    check(custom.snapshot() == image, "legacy custom FSM lost restore compatibility");
}
}
int main() { return unit::run({
    {"streaming field boundaries and binary keys", every_field_boundary_and_binary_keys},
    {"corruption truncation and source failure are atomic", corrupt_truncated_and_failed_sources_are_atomic},
    {"large restore has no serialized image allocation", large_image_never_allocates_a_serialized_copy},
    {"custom FSM fallback compatibility", custom_fsm_compatibility_fallback}
}); }
