#include "common/disk_capacity.hpp"
#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <mutex>
#include <optional>
#include <thread>
#include <utility>
#include <vector>
#include <sys/stat.h>
#include <sys/statvfs.h>

namespace chunkstore {
namespace {
std::uint64_t now_ms() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count();
}
std::uint64_t saturated_add(std::uint64_t a, std::uint64_t b) { return b > UINT64_MAX - a ? UINT64_MAX : a + b; }
}
struct DiskCapacity::Impl {
    const std::filesystem::path root;
    std::vector<std::filesystem::path> roots;
    Options options;
    std::atomic<bool> enabled;
    Probe probe;
    mutable std::mutex mutex;
    std::mutex probe_mutex;
    Status state;
    std::uint64_t completed = 0;
    std::chrono::steady_clock::time_point sampled_at;
    std::condition_variable_any wake;
    std::jthread worker;
    Impl(std::filesystem::path path, Options config, Probe source)
        : root(std::move(path)), roots{root}, options(config), enabled(config.min_free_bytes || config.min_free_percent), probe(std::move(source)) {
        validate(options);
        state.enabled = enabled;
        if (!probe) probe = [this] {
            struct statvfs value{};
            if (::statvfs(root.c_str(), &value) != 0) return Sample{};
            const auto unit = value.f_frsize ? value.f_frsize : value.f_bsize;
            if (!unit || value.f_blocks > UINT64_MAX / unit) return Sample{};
            return Sample{value.f_blocks * unit, std::min(value.f_bavail, value.f_blocks) * unit, true};
        };
    }
    static void validate(const Options& options) {
        if (options.min_free_percent >= 100 || options.scan_entries_per_second > 1000000 ||
            !options.scan_budget_ms || options.scan_budget_ms > 1000)
            throw std::invalid_argument("invalid disk capacity/scan policy");
    }
    void floor() {
        state.enabled = enabled.load(std::memory_order_relaxed);
        const auto total = state.total_bytes;
        const auto percent = total / 100 * options.min_free_percent + total % 100 * options.min_free_percent / 100;
        state.floor_bytes = std::max(options.min_free_bytes, percent);
        state.scan_entries_per_second = options.scan_entries_per_second;
        state.scan_budget_ms = options.scan_budget_ms;
        update_allowed();
    }
    void scan(std::stop_token stop) {
        // Iterator, paths and temporary strings belong to this thread. Publish
        // only scalar counters. A scan is bounded to 2048 entries per second.
        std::optional<std::filesystem::recursive_directory_iterator> cursor;
        Status scanning;
        std::vector<std::filesystem::path> scan_roots;
        std::size_t scan_root = 0;
        while (!stop.stop_requested()) {
            bool due;
            Options config;
            {
                std::lock_guard lock(mutex);
                config = options;
                due = config.scan_entries_per_second && (!scan_roots.empty() || cursor || !state.scan_unix_ms || now_ms() - state.scan_unix_ms >= 60000);
            }
            if (due) try {
                std::error_code error;
                if (scan_roots.empty()) {
                    std::lock_guard lock(mutex); scan_roots = roots; scan_root = 0; scanning = {};
                }
                const auto& directory = scan_roots.at(scan_root);
                if (!cursor) {
                    cursor.emplace(directory, std::filesystem::directory_options::none, error);
                    if (error) { ++scanning.scan_errors; cursor.reset(); }
                }
                unsigned budget = config.scan_entries_per_second;
                const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(config.scan_budget_ms);
                while (cursor && *cursor != std::filesystem::recursive_directory_iterator{} && budget-- && !stop.stop_requested() && std::chrono::steady_clock::now() < deadline) {
                    const auto path = (**cursor).path();
                    struct stat st{};
                    if (::lstat(path.c_str(), &st) != 0) ++scanning.scan_errors;
                    else if (S_ISREG(st.st_mode)) {
                        ++scanning.files; scanning.file_bytes += st.st_size;
                        scanning.allocated_bytes += static_cast<std::uint64_t>(st.st_blocks) * 512;
                        const auto text = path.lexically_relative(directory).generic_string();
                        if (text.starts_with(".trash/") || text.find("/.trash/") != text.npos || text.ends_with(".trash"))
                            scanning.trash_bytes += st.st_size;
                        if (text.starts_with(".meta_space/")) scanning.meta_bytes += st.st_size;
                        if (text.ends_with(".repair") || text.ends_with(".creating")) scanning.repair_bytes += st.st_size;
                    }
                    cursor->increment(error);
                    if (error) { ++scanning.scan_errors; cursor.reset(); }
                }
                if (!cursor || *cursor == std::filesystem::recursive_directory_iterator{}) {
                    cursor.reset();
                    if (++scan_root == scan_roots.size()) {
                    scan_roots.clear(); std::lock_guard lock(mutex);
                    state.files = scanning.files; state.file_bytes = scanning.file_bytes; state.allocated_bytes = scanning.allocated_bytes;
                    state.trash_bytes = scanning.trash_bytes; state.meta_bytes = scanning.meta_bytes; state.repair_bytes = scanning.repair_bytes;
                    state.scan_errors = scanning.scan_errors; state.scan_unix_ms = now_ms();
                    }
                }
            } catch (...) {
                // Observability failures must not terminate the storage server.
                // Retain the preceding counters and mark them incomplete.
                cursor.reset(); scan_roots.clear(); std::lock_guard lock(mutex);
                ++state.scan_errors; state.scan_unix_ms = now_ms();
            }
            std::unique_lock lock(mutex);
            wake.wait_for(lock, stop, std::chrono::seconds(1), [] { return false; });
            lock.unlock();
            if (!stop.stop_requested()) refresh();
        }
    }
    void update_allowed() {
        const auto charged = saturated_add(state.pending_bytes, state.spent_bytes);
        const auto headroom = state.available_bytes > charged ? state.available_bytes - charged : 0;
        const auto threshold = saturated_add(state.floor_bytes, state.write_allowed ? 0 : options.resume_bytes);
        state.write_allowed = !enabled || (state.healthy && headroom > threshold);
    }
    void refresh() {
        std::lock_guard serial(probe_mutex);
        std::uint64_t before;
        { std::lock_guard lock(mutex); before = completed; }
        Sample sample;
        try { sample = probe(); } catch (...) { sample = {}; }
        std::lock_guard lock(mutex);
        state.total_bytes = sample.total; state.available_bytes = std::min(sample.available, sample.total);
        state.healthy = sample.healthy; state.observed_unix_ms = now_ms(); sampled_at = std::chrono::steady_clock::now();
        // The sample may precede any completion since 'before'. Charge those
        // bytes plus all still-pending IO; never refund an in-flight write.
        state.spent_bytes = completed - before;
        floor();
    }
};
DiskCapacity::DiskCapacity(std::filesystem::path root, Options options, Probe probe, bool background)
    : impl_(std::make_unique<Impl>(std::move(root), options, std::move(probe))) {
    refresh();
    if (background) impl_->worker = std::jthread([this](std::stop_token stop) { impl_->scan(stop); });
}
DiskCapacity::~DiskCapacity() {
    if (impl_->worker.joinable()) { impl_->worker.request_stop(); impl_->wake.notify_all(); impl_->worker.join(); }
}
DiskCapacity::Reservation::Reservation(Reservation&& other) noexcept : owner_(std::exchange(other.owner_, nullptr)), bytes_(other.bytes_) {}
DiskCapacity::Reservation::~Reservation() { if (owner_) owner_->finish(bytes_); }
DiskCapacity::Reservation DiskCapacity::reserve(std::uint64_t bytes) {
    auto& s = *impl_;
    if (!s.enabled.load(std::memory_order_relaxed) || !bytes) return {};
    std::lock_guard lock(s.mutex);
    if (!s.enabled.load(std::memory_order_relaxed)) return {};
    const auto rounded = bytes > UINT64_MAX - 4095 ? UINT64_MAX : (bytes + 4095) / 4096 * 4096;
    const auto charged = saturated_add(s.state.pending_bytes, s.state.spent_bytes);
    const auto headroom = s.state.available_bytes > charged ? s.state.available_bytes - charged : 0;
    if (!s.state.write_allowed || !s.state.healthy || std::chrono::steady_clock::now() - s.sampled_at > std::chrono::seconds(5) || headroom <= s.state.floor_bytes || rounded > headroom - s.state.floor_bytes) {
        ++s.state.rejections;
        throw ResourceExhausted("FServer filesystem free-space budget exhausted");
    }
    s.state.pending_bytes += rounded; s.update_allowed();
    return {this, rounded};
}
void DiskCapacity::finish(std::uint64_t bytes) noexcept {
    auto& s = *impl_; std::lock_guard lock(s.mutex);
    s.state.pending_bytes -= bytes; s.state.spent_bytes = saturated_add(s.state.spent_bytes, bytes);
    s.completed += bytes; // Unsigned subtraction in refresh tolerates wrap.
}
DiskCapacity::Status DiskCapacity::status() const {
    std::lock_guard lock(impl_->mutex); auto status = impl_->state;
    if (std::chrono::steady_clock::now() - impl_->sampled_at > std::chrono::seconds(5)) {
        status.healthy = false; if (status.enabled) status.write_allowed = false;
    }
    return status;
}
void DiskCapacity::refresh() { impl_->refresh(); }
void DiskCapacity::add_root(const std::filesystem::path& directory) {
    std::lock_guard lock(impl_->mutex);
    if (std::find(impl_->roots.begin(), impl_->roots.end(), directory) == impl_->roots.end()) {
        impl_->roots.push_back(directory); impl_->state.scan_unix_ms = 0;
    }
}
void DiskCapacity::configure(Options options) {
    Impl::validate(options);
    auto& s = *impl_; std::lock_guard lock(s.mutex);
    s.options = options;
    s.enabled.store(options.min_free_bytes || options.min_free_percent, std::memory_order_relaxed);
    s.floor();
}
}
