#include "fserver/volume_manager.hpp"
#include "fserver/chunk_service.hpp"
#include "fha/fha_storage_rpc.hpp"
#include "common/metaspace.hpp"
#include <brpc/server.h>
#include <butil/endpoint.h>
#include <map>
#include <bthread/mutex.h>
#include <bthread/countdown_event.h>
#include <condition_variable>
#include <array>
#include <cstdio>
#include <thread>
#include <mutex>
#include <sys/stat.h>

namespace chunkstore {
namespace wire = ::fstore::master::v1;
namespace fs = std::filesystem;
namespace {
std::string address(const std::string& value) {
    butil::EndPoint endpoint;
    if ((butil::str2endpoint(value.c_str(), &endpoint) && butil::hostname2endpoint(value.c_str(), &endpoint)) ||
        endpoint.port <= 0 || endpoint.ip == butil::IP_ANY) throw std::invalid_argument("invalid Volume endpoint");
    return butil::endpoint2str(endpoint).c_str();
}
DiskCapacity::Options policy(const wire::StoragePolicy& value) {
    return {value.min_free_bytes(), value.resume_bytes(), value.min_free_percent(),
        value.has_scan_entries_per_second() ? value.scan_entries_per_second() : 2048,
        value.has_scan_budget_ms() ? value.scan_budget_ms() : 10};
}
void validate(const DiskCapacity::Options& p) {
    if (p.min_free_percent >= 100 || p.scan_entries_per_second > 1000000 || !p.scan_budget_ms || p.scan_budget_ms > 1000)
        throw std::invalid_argument("invalid Volume storage policy");
}
bool nested(const fs::path& a, const fs::path& b) {
    const auto relative = b.lexically_relative(a);
    return !relative.empty() && *relative.begin() != "..";
}
std::uint64_t device(const fs::path& path) {
    struct stat info{};
    if (::stat(path.c_str(), &info)) throw std::system_error(errno, std::generic_category(), "stat Volume");
    if (!S_ISDIR(info.st_mode)) throw std::invalid_argument("Volume path must exist and be a directory");
    return info.st_dev;
}
}
void capacity_report(const DiskCapacity::Status& c, wire::StorageCapacity& o) {
#define FIELD(name) o.set_##name(c.name)
    FIELD(total_bytes); FIELD(available_bytes); FIELD(pending_bytes); FIELD(spent_bytes);
    FIELD(floor_bytes); FIELD(rejections); FIELD(observed_unix_ms); FIELD(enabled); FIELD(healthy); FIELD(write_allowed);
    FIELD(files); FIELD(file_bytes); FIELD(allocated_bytes); FIELD(trash_bytes); FIELD(meta_bytes); FIELD(repair_bytes);
    FIELD(scan_unix_ms); FIELD(scan_errors); FIELD(scan_entries_per_second); FIELD(scan_budget_ms);
#undef FIELD
}
namespace {
struct VolumeState {
    struct Volume {
        fs::path path;
        std::string endpoint;
        std::uint64_t filesystem_device = 0;
        std::unique_ptr<ChunkStore> store;
        std::unique_ptr<fha::MetaService> meta;
        std::unique_ptr<::chunkstore::rpc::v1::ChunkService> service;
        brpc::Server server;
        ~Volume() { server.Stop(0); server.Join(); }
    };
    fs::path primary;
    std::string endpoint;
    const std::uint64_t primary_device, default_rate;
    ChunkStore& store;
    fha::FileReplica& metadata;
    std::shared_ptr<TrafficLimiter> traffic;
    DiskCapacity::Options defaults;
    AppendSync sync;
    std::map<std::string, std::unique_ptr<Volume>> volumes;
    std::map<std::uint64_t, std::shared_ptr<DiskCapacity>> capacities;
    std::mutex mutex;
    std::uint64_t revision = 0;
    VolumeState(fs::path path, std::string ep, ChunkStore& data, fha::FileReplica& meta,
         std::shared_ptr<DiskCapacity> capacity, std::shared_ptr<TrafficLimiter> limiter,
         DiskCapacity::Options options, AppendSync mode)
        : primary(fs::canonical(path)), endpoint(address(ep)), primary_device(device(primary)), default_rate(limiter->rate()), store(data), metadata(meta), traffic(std::move(limiter)), defaults(options), sync(mode) {
        capacities.emplace(primary_device, std::move(capacity));
    }
    std::shared_ptr<DiskCapacity> capacity(const fs::path& path) {
        auto& value = capacities[device(path)];
        if (!value) value = std::make_shared<DiskCapacity>(path, defaults);
        else value->add_root(path);
        return value;
    }
    Volume* open(const wire::Disk& disk) {
        const auto path = fs::canonical(disk.path()); // Never create a mountpoint after a disk disappears.
        const auto ep = address(disk.data_endpoint());
        const auto filesystem_device = device(path);
        if (path == primary && ep == endpoint) {
            if (filesystem_device != primary_device) throw std::invalid_argument("primary Volume filesystem changed; register the replacement with a new ID/path");
            return nullptr;
        }
        if (ep == endpoint || nested(primary, path) || nested(path, primary)) throw std::invalid_argument("Volume aliases/overlaps primary data directory or endpoint");
        for (const auto& [id, volume] : volumes) {
            if (id == disk.id()) {
                if (path != volume->path || ep != volume->endpoint) throw std::invalid_argument("Volume identity is immutable; drain and use a new ID");
                if (filesystem_device != volume->filesystem_device) throw std::invalid_argument("Volume filesystem changed; register the replacement with a new ID/path");
                return volume.get();
            }
            if (ep == volume->endpoint || nested(path, volume->path) || nested(volume->path, path)) throw std::invalid_argument("Volume path/endpoint overlaps another Volume");
        }
        auto volume = std::make_unique<Volume>(); volume->path = path; volume->endpoint = ep;
        volume->filesystem_device = filesystem_device;
        volume->store = std::make_unique<ChunkStore>(path, traffic->rate(), sync, traffic);
        const auto guard = capacity(path); volume->store->configure_capacity(guard);
        auto qos = std::make_shared<MetaspaceQoS>();
        volume->store->configure_qos(qos);
        fha::MetaIoOptions io; io.workers = 4; io.idle_poll_us = 0;
        io.qos = qos;
        io.express_accounting = [limiter = traffic](std::uint64_t bytes) { limiter->record_meta_express(bytes); };
        volume->meta = std::make_unique<fha::MetaService>(path / ".meta_space",
            [limiter = traffic](std::uint64_t bytes, std::stop_token stop) { return limiter->acquire(TrafficLane::Trash, bytes, stop); }, io);
        volume->meta->store().configure_capacity(guard);
        volume->service = make_chunk_service(*volume->store, 8, 64, {}, &volume->meta->store());
        if (volume->server.AddService(volume->service.get(), brpc::SERVER_DOESNT_OWN_SERVICE) ||
            volume->server.AddService(volume->meta.get(), brpc::SERVER_DOESNT_OWN_SERVICE)) throw std::runtime_error("register Volume services");
        brpc::ServerOptions options; options.num_threads = 4; options.has_builtin_services = false;
        options.enabled_protocols = "baidu_std"; options.max_concurrency = 0;
        if (volume->server.Start(ep.c_str(), &options)) throw std::runtime_error("start Volume endpoint");
        auto* result = volume.get(); volumes.emplace(disk.id(), std::move(volume)); return result;
    }
    void retire(ChunkStore& data, fha::FileReplica& meta, const wire::RetiredPG& pg) {
        if (metaspace::contains(pg.pg_id())) {
            const auto state = meta.pg_state(pg.pg_id());
            if (state.token <= pg.epoch()) meta.fence_pg(pg.pg_id(), state.epoch, pg.epoch(), 3);
        } else {
            const auto state = data.inventory().page(pg.pg_id(), {}, 1);
            if (state.token <= pg.epoch()) {
                data.inventory().fence(pg.pg_id(), pg.epoch(), pg.epoch(), PGMode::Retired);
                data.retire_pg_chunks(pg.pg_id(), pg.epoch(), 4);
            }
        }
    }
    void apply(const wire::ServerHeartbeatRequest& request, wire::HeartbeatReport& report) {
        std::lock_guard lock(mutex);
        if (request.config_revision() < revision) throw std::invalid_argument("stale Volume configuration revision");
        auto baseline = request.server().has_storage_policy() ? policy(request.server().storage_policy()) : defaults;
        validate(baseline);
        if (request.server().has_traffic_bytes_per_second() && !request.server().traffic_bytes_per_second())
            throw std::invalid_argument("traffic rate must be positive");
        // Validate all policies before making any live changes.
        for (const auto& disk : request.server().disks()) if (disk.has_storage_policy()) validate(policy(disk.storage_policy()));
        traffic->set_rate(request.server().has_traffic_bytes_per_second() ? request.server().traffic_bytes_per_second() : default_rate);
        std::map<std::uint64_t, DiskCapacity::Options> budgets;
        budgets.emplace(primary_device, baseline);
        for (auto& output : *report.mutable_disks()) {
            const auto found = std::find_if(request.server().disks().begin(), request.server().disks().end(), [&](const auto& disk) { return disk.id() == output.id(); });
            const auto& disk = *found;
            if (disk.data_endpoint().empty()) continue;
            output.set_data_endpoint(disk.data_endpoint());
            if (!output.healthy()) continue;
            try {
                // Disabled volumes keep serving existing replicas while draining.
                auto* volume = open(disk);
                auto& data = volume ? *volume->store : store;
                auto& meta = volume ? volume->meta->store() : metadata;
                const auto configured = disk.has_storage_policy() ? policy(disk.storage_policy()) : baseline;
                auto [it, inserted] = budgets.emplace(volume ? volume->filesystem_device : primary_device, configured);
                if (!inserted) { // Aliased filesystems share headroom; never oversell with separate guards.
                    auto& p = it->second;
                    p.min_free_bytes = std::max(p.min_free_bytes, configured.min_free_bytes);
                    p.min_free_percent = std::max(p.min_free_percent, configured.min_free_percent);
                    p.resume_bytes = std::max(p.resume_bytes, configured.resume_bytes);
                    p.scan_entries_per_second = std::min(p.scan_entries_per_second, configured.scan_entries_per_second);
                    p.scan_budget_ms = std::min(p.scan_budget_ms, configured.scan_budget_ms);
                }
                for (const auto& pg : request.retired_pgs()) if (pg.volume_id() == disk.id()) retire(data, meta, pg);
                output.set_volume_ready(true); output.set_chunk_count(data.inventory().chunk_count());
            } catch (const std::exception& error) {
                output.set_healthy(false); output.set_health(wire::DISK_ERROR); output.set_error(error.what());
            }
        }
        for (const auto& [dev, options] : budgets) capacities.at(dev)->configure(options);
        for (auto& output : *report.mutable_disks()) if (output.volume_ready()) {
            const auto it = volumes.find(output.id());
            capacity_report(it == volumes.end() ? store.capacity_status() : it->second->store->capacity_status(), *output.mutable_storage_capacity());
        }
        for (const auto& pg : request.retired_pgs()) if (pg.volume_id().empty()) {
            try { retire(store, metadata, pg); }
            catch (const std::exception& error) {
                for (auto& output : *report.mutable_disks()) if (output.data_endpoint().empty() || output.data_endpoint() == endpoint) {
                    output.set_error(error.what()); output.set_healthy(false); output.set_health(wire::DISK_ERROR);
                }
            }
        }
        capacity_report(store.capacity_status(), *report.mutable_storage_capacity());
        std::uint64_t chunks = store.inventory().chunk_count();
        for (const auto& [id, volume] : volumes) { (void)id; chunks += volume->store->inventory().chunk_count(); }
        report.set_chunk_count(chunks);
        report.set_traffic_bytes_per_second(traffic->rate()); revision = request.config_revision();
    }
};
}
struct VolumeManager::Impl {
    // Volume services, maps and guards are constructed and destroyed on this
    // fixed OS control owner. Heartbeats borrow request/response objects only.
    bthread::Mutex serial;
    std::mutex mutex;
    std::condition_variable wake;
    bthread::CountdownEvent started{1}, completed{0};
    const wire::ServerHeartbeatRequest* request = nullptr;
    wire::HeartbeatReport* response = nullptr;
    std::array<char, 1024> error{};
    bool invalid = false, stopping = false;
    std::jthread thread;
    Impl(const fs::path& path, const std::string& endpoint, ChunkStore& store, fha::FileReplica& metadata,
         const std::shared_ptr<DiskCapacity>& capacity, const std::shared_ptr<TrafficLimiter>& traffic,
         DiskCapacity::Options options, AppendSync sync) {
        thread = std::jthread([&, this] {
            try {
                VolumeState state(path, endpoint, store, metadata, capacity, traffic, options, sync);
                started.signal();
                std::unique_lock lock(mutex);
                for (;;) {
                    wake.wait(lock, [&] { return stopping || request; });
                    if (stopping) break;
                    const auto* input = request; auto* output = response;
                    lock.unlock();
                    try { state.apply(*input, *output); }
                    catch (const std::invalid_argument& e) { invalid = true; std::snprintf(error.data(), error.size(), "%s", e.what()); }
                    catch (const std::exception& e) { std::snprintf(error.data(), error.size(), "%s", e.what()); }
                    catch (...) { std::snprintf(error.data(), error.size(), "unknown Volume control error"); }
                    lock.lock(); request = nullptr; response = nullptr; completed.signal();
                }
            } catch (const std::exception& e) { std::snprintf(error.data(), error.size(), "%s", e.what()); started.signal(); }
        });
        started.wait();
        if (error[0]) throw std::runtime_error(error.data());
    }
    ~Impl() {
        { std::lock_guard lock(mutex); stopping = true; }
        wake.notify_one(); thread.join();
    }
    void apply(const wire::ServerHeartbeatRequest& input, wire::HeartbeatReport& output) {
        std::lock_guard admission(serial);
        { std::lock_guard lock(mutex); error.fill(0); invalid = false; completed.reset(); request = &input; response = &output; }
        wake.notify_one(); completed.wait();
        if (error[0]) {
            if (invalid) throw std::invalid_argument(error.data());
            throw std::runtime_error(error.data());
        }
    }
};
VolumeManager::VolumeManager(const fs::path& path, std::string endpoint, ChunkStore& store, fha::FileReplica& metadata,
    std::shared_ptr<DiskCapacity> capacity, std::shared_ptr<TrafficLimiter> traffic, DiskCapacity::Options options, AppendSync sync)
    : impl_(std::make_unique<Impl>(path, std::move(endpoint), store, metadata, std::move(capacity), std::move(traffic), options, sync)) {}
VolumeManager::~VolumeManager() = default;
void VolumeManager::heartbeat(const wire::ServerHeartbeatRequest& request, wire::HeartbeatReport& report) { impl_->apply(request, report); }
}
