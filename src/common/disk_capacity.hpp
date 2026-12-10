#pragma once
#include "common/resource_exhausted.hpp"
#include <cstdint>
#include <filesystem>
#include <functional>
#include <memory>

namespace chunkstore {
// One guard for the actual FServer filesystem, shared by ordinary and meta IO.
// Limits are admission headroom, not a promise against ENOSPC from other writers.
class DiskCapacity {
public:
    struct Options {
        std::uint64_t min_free_bytes = 0, resume_bytes = 0;
        unsigned min_free_percent = 0;
        unsigned scan_entries_per_second = 2048, scan_budget_ms = 10;
    };
    struct Sample { std::uint64_t total = 0, available = 0; bool healthy = false; };
    struct Status {
        std::uint64_t total_bytes = 0, available_bytes = 0, pending_bytes = 0, spent_bytes = 0;
        std::uint64_t floor_bytes = 0, rejections = 0, observed_unix_ms = 0;
        bool enabled = false, healthy = false, write_allowed = true;
        std::uint64_t files = 0, file_bytes = 0, allocated_bytes = 0, trash_bytes = 0;
        std::uint64_t meta_bytes = 0, repair_bytes = 0, scan_unix_ms = 0, scan_errors = 0;
        unsigned scan_entries_per_second = 2048, scan_budget_ms = 10;
    };
    class Reservation {
    public:
        Reservation() = default;
        Reservation(Reservation&& other) noexcept;
        Reservation& operator=(Reservation&&) = delete;
        Reservation(const Reservation&) = delete;
        ~Reservation();
    private:
        friend class DiskCapacity;
        Reservation(DiskCapacity* owner, std::uint64_t bytes) : owner_(owner), bytes_(bytes) {}
        DiskCapacity* owner_ = nullptr;
        std::uint64_t bytes_ = 0;
    };
    using Probe = std::function<Sample()>;
    DiskCapacity(std::filesystem::path directory, Options options, Probe probe = {}, bool background = true);
    ~DiskCapacity();
    DiskCapacity(const DiskCapacity&) = delete;
    // Charge rounded filesystem allocation BEFORE the first mutating syscall.
    // Attempted IO remains charged until a later sample, including failed IO.
    Reservation reserve(std::uint64_t bytes);
    Status status() const;
    void refresh();
    // Online update; preserves all in-flight reservations and sampled charges.
    void configure(Options options);
    // Additional disjoint directories on this filesystem share reservations and inventory.
    void add_root(const std::filesystem::path& directory);
private:
    void finish(std::uint64_t bytes) noexcept;
    struct Impl;
    std::unique_ptr<Impl> impl_;
};
}
