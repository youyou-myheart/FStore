#include "common/topology/shard_scheduling.hpp"
#include "common/topology/fmaster_store.hpp"
#include "common/metaspace.hpp"
#include "common/topology/fmaster_placement.hpp"
#include "common/topology/recovery_policy.hpp"
#include "common/chunk_id.hpp"
#include "common/fpicker.hpp"

#include <butil/crc32c.h>
#include <butil/endpoint.h>
#include <bthread/mutex.h>
#include <google/protobuf/text_format.h>

#include <algorithm>
#include <atomic>
#include <array>
#include <cerrno>
#include <charconv>
#include <cstring>
#include <fcntl.h>
#include <limits>
#include <mutex>
#include <map>
#include <optional>
#include <random>
#include <set>
#include <string_view>
#include <sys/file.h>
#include <sys/stat.h>
#include <system_error>
#include <unistd.h>
#include <unordered_map>

namespace chunkstore::master {
namespace {
namespace fs = std::filesystem;
using Clock = std::chrono::steady_clock;
constexpr std::size_t max_config_bytes = 16 * 1024 * 1024;
constexpr std::string_view catalog_magic = "FSPACE07";
constexpr std::string_view snapshot_magic = "FMASTER1";

[[noreturn]] void system_failure(const char* operation) {
    throw std::system_error(errno, std::generic_category(), operation);
}

struct File {
    explicit File(int descriptor) : fd(descriptor) {
        if (fd < 0) system_failure("open master file");
    }
    ~File() { ::close(fd); }
    File(const File&) = delete;
    File& operator=(const File&) = delete;
    int fd;
};

void sync_file(int fd) {
    int result;
    do { result = ::fsync(fd); } while (result != 0 && errno == EINTR);
    if (result != 0) system_failure("sync master file");
}

void sync_directory(const fs::path& directory) {
    File file(::open(directory.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC));
    sync_file(file.fd);
}

void prepare_directory(const fs::path& directory) {
    std::vector<fs::path> missing;
    for (auto path = fs::absolute(directory); !fs::exists(path); path = path.parent_path()) {
        missing.push_back(path);
    }
    fs::create_directories(directory);
    for (const auto& path : missing) sync_directory(path.parent_path());
}

std::optional<std::string> read_file(const fs::path& path, std::size_t limit, bool optional = false) {
    const int descriptor = ::open(path.c_str(), O_RDONLY | O_CLOEXEC | O_NOFOLLOW);
    if (descriptor < 0 && optional && errno == ENOENT) return std::nullopt;
    File file(descriptor);
    struct stat info{};
    if (::fstat(file.fd, &info) != 0) system_failure("stat master file");
    if (!S_ISREG(info.st_mode) || info.st_size < 0 || static_cast<std::uint64_t>(info.st_size) > limit) {
        throw Error(wire::INVALID_ARGUMENT, "master configuration must be a regular file within 16 MiB");
    }
    std::string contents(static_cast<std::size_t>(info.st_size), '\0');
    std::size_t offset = 0;
    while (offset < contents.size()) {
        const auto count = ::read(file.fd, contents.data() + offset, contents.size() - offset);
        if (count < 0 && errno == EINTR) continue;
        if (count < 0) system_failure("read master file");
        if (count == 0) throw Error(wire::STORAGE_ERROR, "master configuration was truncated while reading");
        offset += static_cast<std::size_t>(count);
    }
    char extra;
    ssize_t count;
    do { count = ::read(file.fd, &extra, 1); } while (count < 0 && errno == EINTR);
    if (count < 0) system_failure("read master file");
    if (count != 0) throw Error(wire::STORAGE_ERROR, "master configuration changed while reading");
    return contents;
}

void validate_id(std::string_view id) {
    if (id.empty() || id.size() > 64 || !std::all_of(id.begin(), id.end(), [](unsigned char c) {
            return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
                   (c >= '0' && c <= '9') || c == '_' || c == '-' || c == '.';
        })) {
        throw Error(wire::INVALID_ARGUMENT, "IDs must contain 1..64 ASCII letters, digits, dots, underscores or hyphens");
    }
}

std::string endpoint_key(const std::string& endpoint, bool resolve_hostname = true) {
    butil::EndPoint address;
    if (endpoint.empty() || endpoint.size() > 1024 || endpoint.find('\0') != std::string::npos) {
        throw Error(wire::INVALID_ARGUMENT, "invalid FServer endpoint: " + endpoint);
    }
    if (butil::str2endpoint(endpoint.c_str(), &address) == 0 && address.port > 0 && address.port <= 65535) {
        return butil::endpoint2str(address).c_str();
    }
    const auto separator = endpoint.rfind(':');
    const auto host = std::string_view(endpoint).substr(0, separator);
    unsigned port = 0;
    const char* begin = separator == std::string::npos ? endpoint.data() + endpoint.size() : endpoint.data() + separator + 1;
    const auto [end, error] = std::from_chars(begin, endpoint.data() + endpoint.size(), port);
    if (host.empty() || host.size() > 254 || error != std::errc{} || end != endpoint.data() + endpoint.size() ||
        port == 0 || port > 65535 || !std::all_of(host.begin(), host.end(), [](unsigned char c) {
            return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
                   (c >= '0' && c <= '9') || c == '_' || c == '-' || c == '.';
        })) {
        throw Error(wire::INVALID_ARGUMENT, "invalid FServer endpoint: " + endpoint);
    }
    if (!resolve_hostname) {
        std::string key(host);
        for (auto& c : key) if (c >= 'A' && c <= 'Z') c += 'a' - 'A';
        return key + ":" + std::to_string(port);
    }
    if (butil::hostname2endpoint(endpoint.c_str(), &address) != 0 || address.port <= 0 || address.port > 65535) {
        throw Error(wire::INVALID_ARGUMENT, "invalid FServer endpoint: " + endpoint);
    }
    return butil::endpoint2str(address).c_str();
}

std::string normalized_path(const std::string& value) {
    const fs::path path(value);
    if (value.empty() || value.size() > 4096 || value.find('\0') != std::string::npos || !path.is_absolute()) {
        throw Error(wire::INVALID_ARGUMENT, "disk path must be an absolute path within 4096 bytes");
    }
    auto normalized = path.lexically_normal();
    if (normalized != normalized.root_path() && normalized.filename().empty()) normalized = normalized.parent_path();
    return normalized.native();
}

void normalize(wire::Topology& topology, bool resolve_hostnames = true) {
    if (topology.ByteSizeLong() > max_config_bytes) throw Error(wire::INVALID_ARGUMENT, "configuration exceeds 16 MiB");
    try { RecoveryPolicy validate(topology.recovery_scheduling()); } catch (const std::invalid_argument& e) { throw Error(wire::INVALID_ARGUMENT, e.what()); }
    const auto validate_storage = [](const wire::StoragePolicy& p) {
        if (p.min_free_percent() >= 100 || (p.has_scan_entries_per_second() && p.scan_entries_per_second() > 1000000) ||
            (p.has_scan_budget_ms() && (!p.scan_budget_ms() || p.scan_budget_ms() > 1000))) throw Error(wire::INVALID_ARGUMENT, "invalid storage policy");
    };
    std::set<std::string> servers, endpoints;
    for (auto& server : *topology.mutable_servers()) {
        validate_id(server.id());
        if (!server.datacenter().empty()) validate_id(server.datacenter());
        if (!servers.insert(server.id()).second) throw Error(wire::INVALID_ARGUMENT, "duplicate FServer ID: " + server.id());
        if (!endpoints.insert(endpoint_key(server.endpoint(), resolve_hostnames)).second) {
            throw Error(wire::INVALID_ARGUMENT, "duplicate FServer endpoint: " + server.endpoint());
        }
        validate_storage(server.storage_policy());
        if (server.has_traffic_bytes_per_second() && !server.traffic_bytes_per_second()) throw Error(wire::INVALID_ARGUMENT, "traffic rate must be positive");
        std::set<std::string> disks, paths;
        bool primary_volume = false;
        for (auto& disk : *server.mutable_disks()) {
            validate_id(disk.id());
            validate_storage(disk.storage_policy());
            if (!disk.data_endpoint().empty()) {
                const auto endpoint = endpoint_key(disk.data_endpoint(), resolve_hostnames);
                if (endpoint == endpoint_key(server.endpoint(), resolve_hostnames)) {
                    if (primary_volume) throw Error(wire::INVALID_ARGUMENT, "multiple Volumes use primary endpoint");
                    primary_volume = true;
                } else if (!endpoints.insert(endpoint).second) throw Error(wire::INVALID_ARGUMENT, "duplicate Volume endpoint");
            }
            disk.set_path(normalized_path(disk.path()));
            if (!disks.insert(disk.id()).second) throw Error(wire::INVALID_ARGUMENT, "duplicate disk ID: " + disk.id());
            if (!paths.insert(disk.path()).second) throw Error(wire::INVALID_ARGUMENT, "duplicate disk path: " + disk.path());
        }
        std::sort(server.mutable_disks()->begin(), server.mutable_disks()->end(),
                  [](const wire::Disk& a, const wire::Disk& b) { return a.id() < b.id(); });
    }
    if (!topology.cluster_id().empty()) validate_id(topology.cluster_id());
    if (topology.fmetas_size() > 256) throw Error(wire::INVALID_ARGUMENT, "at most 256 FMeta nodes");
    std::set<std::string> metas;
    for (auto& meta : *topology.mutable_fmetas()) {
        validate_id(meta.id());
        if (meta.id() == "." || meta.id() == "..") throw Error(wire::INVALID_ARGUMENT, "invalid FMeta node ID");
        if (!metas.insert(meta.id()).second || !endpoints.insert(endpoint_key(meta.endpoint(), resolve_hostnames)).second)
            throw Error(wire::INVALID_ARGUMENT, "duplicate FMeta ID or service endpoint");
    }
    std::sort(topology.mutable_fmetas()->begin(), topology.mutable_fmetas()->end(), [](const auto& a, const auto& b) { return a.id() < b.id(); });
    if (!metas.empty() || topology.has_metadata()) {
        if (topology.cluster_id().empty()) throw Error(wire::INVALID_ARGUMENT, "FMeta resources require cluster_id");
    }
    if (topology.has_metadata()) {
        auto* layout = topology.mutable_metadata();
        if (layout->has_gc_chunks_per_round() && layout->gc_chunks_per_round() > 1024) throw Error(wire::INVALID_ARGUMENT, "GC budget must be 0..1024");
        if (layout->has_proposal_byte_limit() && !layout->proposal_byte_limit())
            throw Error(wire::INVALID_ARGUMENT, "proposal_byte_limit must be positive");
        const bool named = layout->routing_version() == 2;
        if ((layout->routing_version() != 0 && !named) || (named && layout->bucket_count()) ||
            (!named && (!layout->bucket_count() || layout->shards_size() < 1)) || layout->shards_size() > (named ? int(ChunkId::max_shard) : 256) || layout->voter_endpoints_size() != 5)
            throw Error(wire::INVALID_ARGUMENT, "invalid metadata bucket/shard count or voter count");
        if (layout->has_checkpoint_interval_ms() && layout->checkpoint_interval_ms() && layout->checkpoint_interval_ms() < 1000)
            throw Error(wire::INVALID_ARGUMENT, "checkpoint interval must be zero or at least 1000ms");
        if (!layout->capacity()) layout->set_capacity(8 * 1024 * 1024);
        if (layout->capacity() < 1024 || layout->capacity() > 8 * 1024 * 1024) throw Error(wire::INVALID_ARGUMENT, "invalid metadata Chunk capacity");
        std::set<std::string> voters, roots;
        for (auto& endpoint : *layout->mutable_voter_endpoints()) {
            endpoint = endpoint_key(endpoint, resolve_hostnames);
            if (!voters.insert(endpoint).second) throw Error(wire::INVALID_ARGUMENT, "duplicate metadata voter");
        }
        std::sort(layout->mutable_voter_endpoints()->begin(), layout->mutable_voter_endpoints()->end());
        std::set<std::uint32_t> ids;
        std::vector<std::pair<std::uint32_t, std::uint32_t>> buckets;
        for (auto& shard : *layout->mutable_shards()) {
            if (shard.id() > ChunkId::max_shard || shard.root_chunk_id() != metaspace::root(shard.id()))
                throw Error(wire::INVALID_ARGUMENT, "initial PaxosRoot does not match its Shard");
            if (named && (!shard.has_space_id() || shard.space_id() >= 255 || !shard.id() || shard.id() > ChunkId::max_shard || !shard.buckets().empty()))
                throw Error(wire::INVALID_ARGUMENT, "invalid named Space shard identity");
            if (!named && (shard.has_space_id() || shard.has_pool_id() || shard.provisioning())) throw Error(wire::INVALID_ARGUMENT, "legacy layout cannot contain named shards");
            if (!ids.insert(shard.id()).second || !roots.insert(shard.root_chunk_id()).second || (!named && shard.buckets().empty()))
                throw Error(wire::INVALID_ARGUMENT, "duplicate shard/root or missing bucket ranges");
            std::set<std::string> hosts;
            for (const auto& host : shard.fmeta_ids()) if (!metas.contains(host) || !hosts.insert(host).second)
                throw Error(wire::INVALID_ARGUMENT, "shard host is absent or repeated");
            std::sort(shard.mutable_fmeta_ids()->begin(), shard.mutable_fmeta_ids()->end());
            std::sort(shard.mutable_buckets()->begin(), shard.mutable_buckets()->end(), [](const auto& a, const auto& b) { return a.begin() < b.begin(); });
            for (const auto& range : shard.buckets()) {
                if (range.begin() >= range.end() || range.end() > layout->bucket_count()) throw Error(wire::INVALID_ARGUMENT, "invalid shard bucket range");
                buckets.emplace_back(range.begin(), range.end());
            }
        }
        std::sort(layout->mutable_shards()->begin(), layout->mutable_shards()->end(), [](const auto& a, const auto& b) { return a.id() < b.id(); });
        std::sort(buckets.begin(), buckets.end()); std::uint32_t end = 0;
        for (const auto& range : buckets) { if (range.first != end) throw Error(wire::INVALID_ARGUMENT, "metadata buckets overlap or have gaps"); end = range.second; }
        if (end != layout->bucket_count()) throw Error(wire::INVALID_ARGUMENT, "metadata buckets do not cover pool");
    }
    try { scheduling::validate(topology); }
    catch (const std::invalid_argument& error) { throw Error(wire::INVALID_ARGUMENT, error.what()); }
    std::sort(topology.mutable_servers()->begin(), topology.mutable_servers()->end(),
              [](const wire::FServer& a, const wire::FServer& b) { return a.id() < b.id(); });
}

auto find_server(wire::Topology& topology, std::string_view id) {
    return std::find_if(topology.mutable_servers()->begin(), topology.mutable_servers()->end(),
                        [&](const wire::FServer& server) { return server.id() == id; });
}

auto find_disk(wire::FServer& server, std::string_view id) {
    return std::find_if(server.mutable_disks()->begin(), server.mutable_disks()->end(),
                        [&](const wire::Disk& disk) { return disk.id() == id; });
}

void append_u32(std::string& bytes, std::uint32_t value) {
    for (int shift = 24; shift >= 0; shift -= 8) bytes.push_back(static_cast<char>(value >> shift));
}

std::uint32_t read_u32(std::string_view bytes) {
    std::uint32_t value = 0;
    for (unsigned char byte : bytes) value = (value << 8) | byte;
    return value;
}

std::string encode(const wire::Topology& topology) {
    const auto payload = topology.SerializeAsString();
    if (payload.size() > max_config_bytes) throw Error(wire::INVALID_ARGUMENT, "configuration exceeds 16 MiB");
    std::string bytes(snapshot_magic);
    append_u32(bytes, static_cast<std::uint32_t>(payload.size()));
    append_u32(bytes, butil::crc32c::Value(payload.data(), payload.size()));
    bytes += payload;
    return bytes;
}

wire::Topology decode(const std::string& bytes) {
    if (bytes.size() < 16 || std::string_view(bytes).substr(0, 8) != snapshot_magic ||
        read_u32(std::string_view(bytes).substr(8, 4)) != bytes.size() - 16) {
        throw Error(wire::STORAGE_ERROR, "invalid master snapshot header or length");
    }
    const auto payload = std::string_view(bytes).substr(16);
    if (read_u32(std::string_view(bytes).substr(12, 4)) != butil::crc32c::Value(payload.data(), payload.size())) {
        throw Error(wire::STORAGE_ERROR, "master snapshot checksum mismatch");
    }
    wire::Topology topology;
    if (!topology.ParseFromArray(payload.data(), static_cast<int>(payload.size())) || topology.revision() == 0) {
        throw Error(wire::STORAGE_ERROR, "invalid master snapshot payload");
    }
    // Persisted endpoints were resolved and checked before the snapshot was
    // written. Recovery must also work while the hostname resolver is down.
    normalize(topology, false);
    return topology;
}

std::uint64_t wall_milliseconds() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
}
} // namespace

struct Store::Impl {
    struct LiveServer {
        std::optional<Clock::time_point> seen;
        wire::ServerStatus status;
    };

    Impl(const fs::path& directory, const fs::path& bootstrap,
         std::chrono::milliseconds timeout, std::chrono::milliseconds interval)
        : root(directory), heartbeat_timeout(timeout), heartbeat_interval(interval) {
        if (timeout.count() <= 0 || interval.count() <= 0 || interval >= timeout ||
            interval.count() > std::numeric_limits<std::uint32_t>::max()) {
            throw Error(wire::INVALID_ARGUMENT, "heartbeat interval must be positive and below heartbeat timeout");
        }
        prepare_directory(root);
        root = fs::canonical(root);
        directory_file = std::make_unique<File>(::open(root.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC));
        lock_file = std::make_unique<File>(::open((root / ".lock").c_str(), O_RDWR | O_CREAT | O_CLOEXEC | O_NOFOLLOW, 0600));
        if (::flock(lock_file->fd, LOCK_EX | LOCK_NB) != 0) system_failure("lock master data directory");
        if (const auto backup = read_file(root / "configuration.pb", max_config_bytes + 16, true)) {
            if (backup->size() < 16 || backup->substr(0, 8) != "FMCFG001" ||
                read_u32(std::string_view(*backup).substr(8, 4)) != backup->size() - 16 ||
                read_u32(std::string_view(*backup).substr(12, 4)) != butil::crc32c::Value(backup->data() + 16, backup->size() - 16)) {
                throw Error(wire::STORAGE_ERROR, "invalid FHA configuration backup");
            }
            wire::ConfigurationSnapshot snapshot;
            if (!snapshot.ParseFromArray(backup->data() + 16, static_cast<int>(backup->size() - 16))) {
                throw Error(wire::STORAGE_ERROR, "invalid FHA configuration backup payload");
            }
            validate_configuration(snapshot);
            topology = snapshot.topology(); catalog = snapshot.catalog();
            configuration_revision = snapshot.revision(); configuration_layout = snapshot.layout_identity();
            fha_configuration = true; fha_blob_catalog = true;
            for (const auto& server : topology.servers()) changed_revisions.emplace(server.id(), topology.revision());
            // A backup is never authorization to serve or mutate after restart.
            return;
        }
        const auto saved = read_file(root / "topology.pb", max_config_bytes + 16, true);
        if (saved) {
            topology = decode(*saved);
            // Finish durability for a visible rename left by an interrupted sync.
            File snapshot(::open((root / "topology.pb").c_str(), O_RDONLY | O_CLOEXEC | O_NOFOLLOW));
            sync_file(snapshot.fd);
            sync_file(directory_file->fd);
        } else {
            if (!bootstrap.empty()) {
                const auto text = read_file(bootstrap, max_config_bytes);
                if (!google::protobuf::TextFormat::ParseFromString(*text, &topology)) {
                    throw Error(wire::INVALID_ARGUMENT, "invalid bootstrap textproto configuration");
                }
            }
            normalize(topology);
            topology.set_revision(1);
            persist(topology);
        }
        for (const auto& server : topology.servers()) changed_revisions.emplace(server.id(), topology.revision());
        const auto spaces = read_file(root / "spaces.pb", max_config_bytes + 16, true);
        if (spaces) {
            const auto& bytes = *spaces;
            if (bytes.size() < 16 || bytes.substr(0, 8) != catalog_magic ||
                read_u32(std::string_view(bytes).substr(8, 4)) != bytes.size() - 16 ||
                read_u32(std::string_view(bytes).substr(12, 4)) != butil::crc32c::Value(bytes.data() + 16, bytes.size() - 16) ||
                !catalog.ParseFromArray(bytes.data() + 16, static_cast<int>(bytes.size() - 16))) {
                throw Error(wire::STORAGE_ERROR, "invalid space catalog snapshot");
            }
            if (catalog.fha_configuration() && !catalog.fha_blob_catalog())
                throw Error(wire::STORAGE_ERROR, "FHA configuration requires an FHA Blob catalog");
            if (catalog.fha_blob_catalog() && catalog.reserved_blob_sequence()) {
                throw Error(wire::STORAGE_ERROR, "FHA Blob ownership conflicts with legacy sequence reservations");
            }
            placement::validate_catalog(catalog);
            placement::validate_topology(catalog, topology);
            File snapshot(::open((root / "spaces.pb").c_str(), O_RDONLY | O_CLOEXEC | O_NOFOLLOW));
            sync_file(snapshot.fd);
            sync_file(directory_file->fd);
        } else {
            catalog.set_revision(1);
            catalog.set_next_space_id(0);
            persist_catalog(catalog);
        }
        fha_blob_catalog = catalog.fha_blob_catalog();
        fha_configuration = catalog.fha_configuration();
        // An ownership marker without its backup can recover from FHA, but
        // cannot seed a new authoritative catalog from stale legacy files.
        seed_allowed = !fha_configuration;
        for (const auto& state : catalog.spaces()) {
            // Unused reserved IDs are deliberately skipped after every restart.
            cursors.emplace(state.space().id(), state.blob_sequences().empty() ? 0 : state.blob_sequences().rbegin()->end());
        }
    }

    std::unique_lock<bthread::Mutex> lock() const {
        std::unique_lock result(mutex, std::defer_lock);
        const auto* replication = configuration_replication.load();
        // A caller can hold this mutex while awaiting a commit on this owner.
        // Never block the owner behind that caller (including Blob planners).
        if (replication && replication->on_owner_thread()) {
            if (!result.try_lock()) throw Error(wire::CONFLICT, "configuration is busy; retry");
        } else result.lock();
        return result;
    }

    static void validate_configuration(const wire::ConfigurationSnapshot& snapshot) {
        if (!snapshot.has_topology() || !snapshot.has_catalog() || snapshot.layout_identity().empty() ||
            !snapshot.topology().revision() || !snapshot.catalog().fha_blob_catalog() ||
            !snapshot.catalog().fha_configuration() || snapshot.catalog().reserved_blob_sequence()) {
            throw Error(wire::STORAGE_ERROR, "invalid replicated configuration ownership or identity");
        }
        auto topology = snapshot.topology(); normalize(topology, false);
        if (topology.SerializeAsString() != snapshot.topology().SerializeAsString()) {
            throw Error(wire::STORAGE_ERROR, "noncanonical replicated topology");
        }
        placement::validate_catalog(snapshot.catalog());
        placement::validate_topology(snapshot.catalog(), snapshot.topology());
    }

    wire::ConfigurationSnapshot configuration(const wire::Topology& nodes, const wire::SpaceCatalog& spaces) const {
        wire::ConfigurationSnapshot snapshot;
        snapshot.set_revision(configuration_revision);
        snapshot.set_layout_identity(configuration_layout);
        *snapshot.mutable_topology() = nodes; *snapshot.mutable_catalog() = spaces;
        return snapshot;
    }

    void backup_configuration(const wire::ConfigurationSnapshot& snapshot) {
        const auto payload = snapshot.SerializeAsString();
        if (payload.size() > max_config_bytes) throw Error(wire::INVALID_ARGUMENT, "configuration backup exceeds 16 MiB");
        std::string bytes = "FMCFG001";
        append_u32(bytes, static_cast<std::uint32_t>(payload.size()));
        append_u32(bytes, butil::crc32c::Value(payload.data(), payload.size())); bytes += payload;
        try {
            File file(::open((root / ".configuration.tmp").c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC | O_NOFOLLOW, 0600));
            std::size_t offset = 0;
            while (offset < bytes.size()) {
                const auto count = ::write(file.fd, bytes.data() + offset, bytes.size() - offset);
                if (count < 0 && errno == EINTR) continue;
                if (count < 0) system_failure("write configuration backup");
                if (!count) throw Error(wire::STORAGE_ERROR, "configuration backup write made no progress");
                offset += static_cast<std::size_t>(count);
            }
            sync_file(file.fd);
            if (::rename((root / ".configuration.tmp").c_str(), (root / "configuration.pb").c_str())) system_failure("publish configuration backup");
            sync_file(directory_file->fd);
        } catch (...) { storage_failed = true; throw; }
    }

    void require_configuration_writer() const {
        ensure_available();
        const auto* replication = configuration_replication.load();
        if (fha_configuration && (!replication || !replication->leader())) {
            throw Error(wire::CONFLICT, "configuration writes require the FHA configuration-shard leader");
        }
    }

    void commit_configuration(const wire::Topology& nodes, const wire::SpaceCatalog& spaces) {
        require_configuration_writer();
        if (configuration_revision == UINT64_MAX) throw Error(wire::CONFLICT, "configuration revision exhausted");
        auto snapshot = configuration(nodes, spaces); snapshot.set_revision(configuration_revision + 1);
        validate_configuration(snapshot);
        try { configuration_replication.load()->commit(snapshot, configuration_revision); }
        catch (...) {
            // The quorum may have committed despite a lost reply. Require an
            // FHA projection refresh before attempting another mutation/read.
            configuration_ready = false;
            throw;
        }
        backup_configuration(snapshot);
        configuration_revision = snapshot.revision();
    }

    void ensure_available() const {
        if (storage_failed) throw Error(wire::STORAGE_ERROR, "master persistence failed; restart before serving configuration");
        if (fha_configuration && !configuration_ready) throw Error(wire::CONFLICT, "configuration is awaiting FHA recovery; local file is only a backup");
    }

    wire::FServer& checked_probe(const std::string& id, const std::string& endpoint,
                                std::uint64_t revision) {
        ensure_available();
        validate_id(id);
        const auto server = find_server(topology, id);
        if (server == topology.mutable_servers()->end()) throw Error(wire::NOT_FOUND, "FServer is not configured");
        if (revision < changed_revisions.at(id) || revision > topology.revision()) {
            throw Error(wire::CONFLICT, "probe configuration no longer matches FServer");
        }
        // A monitor captures the configured endpoint before launching. Exact
        // matches also let failed DNS probes record their error without DNS.
        if (endpoint != server->endpoint() && endpoint_key(endpoint) != endpoint_key(server->endpoint())) {
            throw Error(wire::CONFLICT, "probe endpoint does not match configured FServer");
        }
        return *server;
    }

    void persist(const wire::Topology& candidate) {
        if (fha_configuration) { commit_configuration(candidate, catalog); return; }
        const auto bytes = encode(candidate);
        const auto temporary = root / ".topology.tmp";
        try {
            File file(::open(temporary.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC | O_NOFOLLOW, 0600));
            std::size_t offset = 0;
            while (offset < bytes.size()) {
                const auto count = ::write(file.fd, bytes.data() + offset, bytes.size() - offset);
                if (count < 0 && errno == EINTR) continue;
                if (count < 0) system_failure("write master snapshot");
                if (count == 0) throw Error(wire::STORAGE_ERROR, "master snapshot write made no progress");
                offset += static_cast<std::size_t>(count);
            }
            sync_file(file.fd);
            if (::rename(temporary.c_str(), (root / "topology.pb").c_str()) != 0) system_failure("publish master snapshot");
            sync_file(directory_file->fd);
        } catch (...) {
            storage_failed = true;
            throw;
        }
    }

    template<class Request, class Change>
    std::uint64_t mutate(const Request& request, Change change) {
        auto guard = lock();
        require_configuration_writer();
        if (request.has_expected_revision() && request.expected_revision() != topology.revision()) {
            throw Error(wire::CONFLICT, "configuration revision changed; current revision " + std::to_string(topology.revision()));
        }
        wire::Topology candidate = topology;
        change(candidate);
        // Existing endpoints were validated when registered. State, disk and
        // removal changes must remain usable while a hostname is unavailable.
        const bool meta_endpoints_changed = std::any_of(candidate.fmetas().begin(), candidate.fmetas().end(), [&](const auto& meta) {
            return std::none_of(topology.fmetas().begin(), topology.fmetas().end(), [&](const auto& old) { return old.endpoint() == meta.endpoint(); });
        }) || std::any_of(candidate.metadata().voter_endpoints().begin(), candidate.metadata().voter_endpoints().end(), [&](const auto& voter) {
            return std::find(topology.metadata().voter_endpoints().begin(), topology.metadata().voter_endpoints().end(), voter) == topology.metadata().voter_endpoints().end();
        });
        const bool endpoints_changed = meta_endpoints_changed || std::any_of(candidate.servers().begin(), candidate.servers().end(),
            [&](const wire::FServer& server) {
                const auto previous = find_server(topology, server.id());
                return previous == topology.mutable_servers()->end() || previous->endpoint() != server.endpoint();
            });
        normalize(candidate, endpoints_changed);
        validate_reserved_root(candidate);
        if (!topology.cluster_id().empty() && candidate.cluster_id() != topology.cluster_id())
            throw Error(wire::CONFLICT, "cluster identity is immutable");
        if (topology.has_metadata()) {
            auto old_layout = topology.metadata(); auto next_layout = candidate.metadata();
            for (const auto& before : old_layout.shards()) for (const auto& after : next_layout.shards())
                if (before.id() == after.id() && !before.provisioning() && after.provisioning())
                    throw Error(wire::CONFLICT, "initialized shard cannot return to provisioning");
            old_layout.clear_gc_chunks_per_round(); old_layout.clear_fsm_byte_limit(); old_layout.clear_proposal_byte_limit(); old_layout.clear_checkpoint_interval_ms();
            next_layout.clear_gc_chunks_per_round(); next_layout.clear_fsm_byte_limit(); next_layout.clear_proposal_byte_limit(); next_layout.clear_checkpoint_interval_ms();
            for (auto& shard : *old_layout.mutable_shards()) { shard.clear_fmeta_ids(); shard.clear_provisioning(); }
            for (auto& shard : *next_layout.mutable_shards()) { shard.clear_fmeta_ids(); shard.clear_provisioning(); }
            if (old_layout.SerializeAsString() != next_layout.SerializeAsString())
                throw Error(wire::CONFLICT, "metadata bucket/storage identity requires explicit migration; only FMeta hosts may change");
        }
        for (const auto& old : topology.servers()) for (const auto& disk : old.disks()) if (!disk.data_endpoint().empty()) {
            for (const auto& next : candidate.servers()) if (next.id() == old.id()) for (const auto& d : next.disks()) if (d.id() == disk.id() &&
                (d.path() != disk.path() || d.data_endpoint() != disk.data_endpoint()))
                throw Error(wire::CONFLICT, "Volume identity is immutable; drain and register a new Volume ID");
        }
        placement::validate_topology(catalog, candidate);
        candidate.set_revision(topology.revision());
        if (candidate.SerializeAsString() == topology.SerializeAsString()) return topology.revision();
        if (topology.revision() == std::numeric_limits<std::uint64_t>::max()) {
            throw Error(wire::CONFLICT, "configuration revision exhausted");
        }
        candidate.set_revision(topology.revision() + 1);
        // Build the replacement live-state map before publishing on disk, so
        // allocation failures cannot leave an acknowledged snapshot unpublished.
        std::unordered_map<std::string, LiveServer> retained;
        std::unordered_map<std::string, std::uint64_t> next_revisions;
        for (const auto& server : candidate.servers()) {
            const auto previous = find_server(topology, server.id());
            const auto live = live_servers.find(server.id());
            const bool unchanged = previous != topology.mutable_servers()->end() &&
                                   previous->SerializeAsString() == server.SerializeAsString();
            next_revisions.emplace(server.id(), unchanged ? changed_revisions.at(server.id()) : candidate.revision());
            if (unchanged && live != live_servers.end()) {
                retained.emplace(server.id(), live->second);
            }
        }
        persist(candidate);
        topology.Swap(&candidate);
        live_servers.swap(retained);
        changed_revisions.swap(next_revisions);
        return topology.revision();
    }

    void persist_catalog(const wire::SpaceCatalog& candidate) {
        if (fha_configuration) { commit_configuration(topology, candidate); return; }
        const auto payload = candidate.SerializeAsString();
        if (payload.size() > max_config_bytes) throw Error(wire::INVALID_ARGUMENT, "space catalog exceeds 16 MiB");
        std::string bytes(catalog_magic);
        append_u32(bytes, static_cast<std::uint32_t>(payload.size()));
        append_u32(bytes, butil::crc32c::Value(payload.data(), payload.size()));
        bytes += payload;
        try {
            File file(::open((root / ".spaces.tmp").c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC | O_NOFOLLOW, 0600));
            std::size_t offset = 0;
            while (offset < bytes.size()) {
                const auto count = ::write(file.fd, bytes.data() + offset, bytes.size() - offset);
                if (count < 0 && errno == EINTR) continue;
                if (count < 0) system_failure("write space catalog");
                if (count == 0) throw Error(wire::STORAGE_ERROR, "space catalog write made no progress");
                offset += static_cast<std::size_t>(count);
            }
            sync_file(file.fd);
            if (::rename((root / ".spaces.tmp").c_str(), (root / "spaces.pb").c_str()) != 0) system_failure("publish space catalog");
            sync_file(directory_file->fd);
        } catch (...) {
            storage_failed = true;
            throw;
        }
    }

    template<class Request>
    void check_space_revision(const Request& request) const {
        require_configuration_writer();
        if (request.has_expected_revision() && request.expected_revision() != catalog.revision()) {
            throw Error(wire::CONFLICT, "space catalog revision changed; current revision " + std::to_string(catalog.revision()));
        }
    }

    void publish_catalog(wire::SpaceCatalog& candidate) {
        if (catalog.revision() == UINT64_MAX) throw Error(wire::CONFLICT, "space revision exhausted");
        candidate.set_revision(catalog.revision() + 1);
        placement::validate_catalog(candidate);
        persist_catalog(candidate);
        catalog.Swap(&candidate);
    }

    const wire::SpaceState& read_space(const std::string& name) const {
        ensure_available();
        validate_id(name);
        for (const auto& state : catalog.spaces()) if (state.space().name() == name) return state;
        throw Error(wire::NOT_FOUND, "space not found: " + name);
    }

    void require_legacy_blob_allocator() const {
        ensure_available();
        if (fha_blob_catalog) throw Error(wire::CONFLICT, "Blob allocation is managed by FHA; use the replicated catalog");
    }

    wire::SpaceState& find_space(const std::string& name) {
        ensure_available();
        validate_id(name);
        for (auto& state : *catalog.mutable_spaces()) if (state.space().name() == name) return state;
        throw Error(wire::NOT_FOUND, "space not found: " + name);
    }

    bool eligible(const wire::FServer& server) const {
        if (server.disabled()) return false;
        const auto live = live_servers.find(server.id());
        if (live == live_servers.end() || !live->second.seen ||
            Clock::now() - *live->second.seen >= heartbeat_timeout || !live->second.status.error().empty()) return false;
        for (const auto& disk : server.disks()) {
            if (disk.disabled()) continue;
            for (const auto& report : live->second.status.disks()) {
                if (disk.id() == report.id() && disk.path() == report.path() && report.healthy()) return true;
            }
        }
        return false;
    }

    bool writable(const wire::FServer& server) const {
        if (!eligible(server)) return false;
        const auto& status = live_servers.at(server.id()).status;
        // New placement needs explicit admission. Missing or full capacity
        // does not by itself make this server a failed read source.
        const auto& capacity = status.storage_capacity();
        return capacity.healthy() && capacity.write_allowed();
    }

    std::vector<wire::ReplicaTarget> targets(const wire::FServer& server, bool writable_only = true) const {
        std::vector<wire::ReplicaTarget> result;
        const auto live = live_servers.find(server.id());
        if (server.disabled() || live == live_servers.end() || !live->second.seen ||
            Clock::now() - *live->second.seen >= heartbeat_timeout || !live->second.status.error().empty()) return result;
        const bool managed = std::any_of(server.disks().begin(), server.disks().end(), [](const auto& d) { return !d.data_endpoint().empty(); });
        const auto add = [&](const std::string& volume, const std::string& endpoint) {
            auto& node = result.emplace_back(); node.set_server_id(server.id()); node.set_endpoint(endpoint);
            node.set_datacenter(server.datacenter()); node.set_volume_id(volume);
        };
        if (!managed) { if (!writable_only ? eligible(server) : writable(server)) add({}, server.endpoint()); return result; }
        for (const auto& disk : server.disks()) {
            if (disk.data_endpoint().empty() || (writable_only && disk.disabled())) continue;
            for (const auto& report : live->second.status.disks()) if (report.id() == disk.id() && report.path() == disk.path() &&
                report.data_endpoint() == disk.data_endpoint() && report.healthy() && report.volume_ready() &&
                (!writable_only || (report.storage_capacity().healthy() && report.storage_capacity().write_allowed()))) {
                add(disk.id(), disk.data_endpoint()); break;
            }
        }
        return result;
    }
    bool target_healthy(const wire::ReplicaTarget& node) const {
        const auto configured = std::find_if(topology.servers().begin(), topology.servers().end(), [&](const auto& s) { return s.id() == node.server_id(); });
        if (configured == topology.servers().end()) return false;
        if (node.volume_id().empty()) {
            if (!eligible(*configured)) return false;
            const auto& status = live_servers.at(node.server_id()).status;
            if (status.has_storage_capacity() && !status.storage_capacity().healthy()) return false;
            for (const auto& disk : status.disks()) if (disk.data_endpoint() == node.endpoint()) return disk.healthy() && disk.volume_ready();
            return true;
        }
        for (const auto& target : targets(*configured, false)) if (target.endpoint() == node.endpoint() && target.volume_id() == node.volume_id()) return true;
        return false;
    }

    struct BlobReservation {
        std::uint64_t first;
        std::uint64_t* cursor;
        std::optional<wire::SpaceCatalog> candidate;
    };

    // Prepare without consuming a sequence. Route validation and all response
    // allocations must succeed before publishing the reservation and cursor.
    BlobReservation prepare_blobs(const wire::SpaceState& state, std::uint32_t count) {
        const auto reserved = state.blob_sequences().empty() ? 0 : state.blob_sequences().rbegin()->end();
        auto& cursor = cursors.try_emplace(state.space().id(), reserved).first->second;
        BlobReservation reservation{cursor, &cursor, std::nullopt};
        if (count <= reserved - cursor) return reservation;
        const auto global = catalog.reserved_blob_sequence();
        if (count > ChunkId::max_local_sequence - global) throw Error(wire::CONFLICT, "Blob sequences exhausted");
        const auto last = global + std::min<std::uint64_t>(4096, ChunkId::max_local_sequence - global);
        reservation.first = global;
        auto& candidate = reservation.candidate.emplace(catalog);
        candidate.set_reserved_blob_sequence(last);
        for (auto& item : *candidate.mutable_spaces()) {
            if (item.space().id() != state.space().id()) continue;
            if (!item.blob_sequences().empty() && item.blob_sequences().rbegin()->end() == global) {
                item.mutable_blob_sequences(item.blob_sequences_size() - 1)->set_end(last);
            } else {
                auto* range = item.add_blob_sequences();
                range->set_begin(global + 1);
                range->set_end(last);
            }
            break;
        }
        return reservation;
    }

    void commit_blobs(BlobReservation& reservation, std::uint32_t count) {
        if (reservation.candidate) {
            persist_catalog(*reservation.candidate);
            catalog.Swap(&*reservation.candidate);
        }
        *reservation.cursor = reservation.first + count;
    }

    FPicker& picker_for(const wire::SpaceState& state) {
        auto& cached = pickers.at(state.space().id());
        if (cached.value.empty()) cached.value.Reset(state.ranges(), hash_chunk_index(picker_seed ^ state.space().id()));
        else if (cached.revision != catalog.revision()) cached.value.Rebind(state.ranges());
        cached.revision = catalog.revision();
        return cached.value;
    }

    std::optional<std::uint64_t> chunk_routes(const wire::SpaceState& state, std::uint64_t sequence,
        std::uint64_t start, std::uint32_t count, google::protobuf::RepeatedPtrField<wire::ChunkRoute>& chunks,
        FPicker* picker = nullptr) const {
        constexpr auto last = ChunkId::max_index;
        if (start > last) throw Error(wire::CONFLICT, "Chunk allocation cursor exhausted");
        std::unordered_map<std::string, bool> available;
        for (const auto& server : topology.servers()) available.emplace(server.id(), writable(server));
        if (picker && std::count_if(available.begin(), available.end(), [](const auto& item) { return item.second; }) < state.space().spec().replicas())
            throw Error(wire::CONFLICT, "insufficient healthy FServers for PG allocation");
        auto cursor = placement::next_cursor(state, start);
        // Cache repeated PGs within this batch, using one health view.
        std::unordered_map<std::uint32_t, wire::PlacementGroup> routes;
        routes.reserve(std::min(count, state.space().bound_pgs()));
        chunks.Reserve(static_cast<int>(count));
        for (std::uint32_t offset = 0; offset < count; ++offset) {
            if (!cursor || *cursor > last) throw Error(wire::CONFLICT, "Chunk allocation cursor exhausted");
            if (picker) {
                bool found = false;
                for (std::uint32_t tried = 0; tried < picker->size(); ++tried) {
                    const auto pg = picker->Pick(state.ranges());
                    const auto selected = FPicker::CursorAtOrAfter(*cursor, pg);
                    if (!selected || *selected > last) continue; // Last partial cycle.
                    auto [route, inserted] = routes.try_emplace(pg);
                    if (inserted) route->second = placement::group(state, pg);
                    if (route->second.recovering() || std::any_of(route->second.replicas().begin(), route->second.replicas().end(),
                        [&](const auto& replica) { return !available.at(replica.server_id()); })) continue;
                    cursor = selected; found = true; break;
                }
                if (!found) throw Error(wire::CONFLICT, "no writable PG at or after the Chunk allocation cursor");
            }
            const auto pg = static_cast<std::uint32_t>(*cursor % placement::pg_count);
            auto* chunk = chunks.Add();
            chunk->set_chunk_id(placement::chunk_id(state.space().id(), sequence, unhash_index56(*cursor)));
            *chunk->mutable_space() = state.space();
            auto [route, inserted] = routes.try_emplace(pg);
            if (inserted) {
                route->second = placement::group(state, pg);
                if (route->second.recovering()) throw Error(wire::CONFLICT, "PG recovery in progress");
                for (const auto& replica : route->second.replicas()) {
                    if (!available.at(replica.server_id())) {
                        throw Error(wire::CONFLICT, "PG replica is unavailable or administratively disabled: " + replica.server_id());
                    }
                }
            }
            *chunk->mutable_pg() = route->second;
            if (*cursor == last) cursor = std::nullopt;
            else if (picker && *cursor < last - placement::pg_count) ++*cursor;
            else cursor = placement::next_cursor(state, *cursor + 1);
            if (cursor && *cursor > last) cursor.reset();
        }
        return cursor;
    }

    static void compact_ranges(wire::SpaceState& state) {
        std::vector<wire::PGRange> ranges(state.ranges().begin(), state.ranges().end());
        std::sort(ranges.begin(), ranges.end(), [](const auto& a, const auto& b) { return a.begin() < b.begin(); });
        state.clear_ranges();
        std::uint32_t bound = 0;
        for (const auto& range : ranges) {
            bound += range.end() - range.begin();
            if (!state.ranges().empty() && state.ranges().rbegin()->end() == range.begin()) {
                auto* previous = state.mutable_ranges(state.ranges_size() - 1);
                auto comparable = *previous;
                comparable.set_begin(range.begin());
                comparable.set_end(range.end());
                if (comparable.SerializeAsString() == range.SerializeAsString()) {
                    previous->set_end(range.end());
                    continue;
                }
            }
            *state.add_ranges() = range;
        }
        state.mutable_space()->set_bound_pgs(bound);
    }

    void bind_range(wire::SpaceState& state, std::uint32_t start, std::uint32_t count) const {
        if (!count || start >= placement::pg_count || count > placement::pg_count - start) {
            throw Error(wire::INVALID_ARGUMENT, "PG interval must be nonempty and within 0..9999999");
        }
        const auto end = start + count;
        for (const auto& owner : catalog.spaces()) {
            if (owner.space().id() == state.space().id()) continue;
            for (const auto& range : owner.ranges()) {
                if (range.begin() < end && start < range.end()) {
                    throw Error(wire::CONFLICT, "global PG already belongs to Space " + owner.space().name());
                }
            }
        }
        std::vector<std::pair<std::uint32_t, std::uint32_t>> gaps;
        auto cursor = start;
        for (const auto& range : state.ranges()) {
            if (range.end() <= cursor) continue;
            if (range.begin() >= end) break;
            if (range.begin() > cursor) gaps.emplace_back(cursor, range.begin());
            cursor = std::max(cursor, range.end());
            if (cursor >= end) break;
        }
        if (cursor < end) gaps.emplace_back(cursor, end);
        if (gaps.empty()) return;
        wire::PGRange pool;
        pool.set_algorithm_version(1);
        const auto& policy = state.space().spec().placement_policy();
        for (const auto& server : topology.servers()) {
            if ((policy.mode() != wire::PlacementPolicy::SINGLE_DATACENTER && server.datacenter().empty())) continue;
            if (!policy.datacenters().empty() &&
                std::find(policy.datacenters().begin(), policy.datacenters().end(), server.datacenter()) == policy.datacenters().end()) continue;
            for (const auto& target : targets(server)) {
                *pool.add_candidates() = target;
                if (!target.volume_id().empty()) pool.set_algorithm_version(2);
            }
        }
        for (const auto& [begin, finish] : gaps) {
            pool.set_begin(begin); pool.set_end(finish);
            *state.add_ranges() = pool;
        }
        compact_ranges(state);
        for (const auto& gap : gaps) placement::group(state, gap.first);
    }

    void bind_initial(wire::SpaceState& state, std::uint32_t count) const {
        std::vector<std::pair<std::uint32_t, std::uint32_t>> used;
        for (const auto& owner : catalog.spaces()) {
            for (const auto& range : owner.ranges()) used.emplace_back(range.begin(), range.end());
        }
        std::sort(used.begin(), used.end());
        used.emplace_back(placement::pg_count, placement::pg_count);
        std::uint32_t cursor = 0, remaining = count;
        for (const auto& [begin, end] : used) {
            if (begin > cursor) {
                const auto take = std::min(remaining, begin - cursor);
                bind_range(state, cursor, take);
                remaining -= take;
                if (!remaining) return;
            }
            cursor = std::max(cursor, end);
        }
        throw Error(wire::CONFLICT, "global PG pool has insufficient free PGs");
    }

    fs::path root;
    std::unique_ptr<File> directory_file, lock_file;
    std::chrono::milliseconds heartbeat_timeout, heartbeat_interval;
    // RPC callers may migrate OS workers while awaiting the FHA commit.
    mutable bthread::Mutex mutex;
    wire::Topology topology;
    wire::SpaceCatalog catalog;
    // Disposable observations; restart/failover rebuilds these by scanning.
    std::vector<wire::ChunkRepair> chunk_repairs;
    std::uint64_t chunk_repair_sequence = 0;
    std::unordered_map<std::uint32_t, std::uint64_t> cursors;
    struct PickerState { FPicker value; std::uint64_t revision = 0; };
    // Fixed storage: FPicker never allocates memory on a request/bthread.
    std::array<PickerState, 256> pickers;
    const std::uint64_t picker_seed = (std::uint64_t(std::random_device{}()) << 32) ^ std::random_device{}();
    std::unordered_map<std::string, LiveServer> live_servers;
    struct LiveMeta { std::string endpoint; Clock::time_point seen; wire::MetaObservation status; };
    std::unordered_map<std::string, LiveMeta> live_metas;
    std::unordered_map<std::string, std::uint64_t> changed_revisions;
    bool storage_failed = false;
    bool fha_blob_catalog = false;
    bool fha_configuration = false, configuration_ready = false, seed_allowed = true;
    std::uint64_t configuration_revision = 0;
    std::string configuration_layout;
    std::string configuration_root;
    void validate_reserved_root(const wire::Topology& value) const {
        for (const auto& shard : value.metadata().shards()) if (shard.root_chunk_id() == configuration_root)
            throw Error(wire::CONFLICT, "FMeta shard cannot reuse FMaster configuration root");
    }
    std::atomic<ConfigurationReplication*> configuration_replication{nullptr};
    std::unordered_map<std::string, std::size_t> retirement_cursors;
    std::size_t recovery_scan_space = 0;
    std::uint32_t recovery_scan_pg = 0;
};

Store::Store(const fs::path& directory, const fs::path& bootstrap,
             std::chrono::milliseconds heartbeat_timeout, std::chrono::milliseconds heartbeat_interval)
    : impl_(std::make_unique<Impl>(directory, bootstrap, heartbeat_timeout, heartbeat_interval)) {}

Store::~Store() = default;

void Store::enable_fha_configuration(const std::string& layout) {
    auto guard = impl_->lock();
    if (layout.empty()) throw Error(wire::INVALID_ARGUMENT, "configuration layout identity is required");
    if (impl_->fha_configuration) {
        if (!impl_->configuration_layout.empty() && impl_->configuration_layout != layout) {
            throw Error(wire::CONFLICT, "FHA configuration layout changed; explicit migration required");
        }
        impl_->configuration_layout = layout;
        return;
    }
    impl_->ensure_available();
    if (!impl_->fha_blob_catalog) throw Error(wire::CONFLICT, "replicated configuration requires FHA Blob ownership");
    auto marker = impl_->catalog; marker.set_fha_configuration(true);
    // A crash after this marker and before the
    // seed backup requires existing FHA state, never a stale legacy fallback.
    impl_->persist_catalog(marker); impl_->catalog.Swap(&marker);
    impl_->fha_configuration = true; impl_->configuration_layout = layout;
    impl_->backup_configuration(impl_->configuration(impl_->topology, impl_->catalog));
}

void Store::attach_configuration(ConfigurationReplication* replication) {
    auto guard = impl_->lock();
    impl_->configuration_replication.store(replication);
    if (!replication && impl_->fha_configuration) impl_->configuration_ready = false;
}

void Store::reserve_configuration_root(const std::string& root) {
    auto guard = impl_->lock();
    impl_->configuration_root = root;
    impl_->validate_reserved_root(impl_->topology);
}

wire::ConfigurationSnapshot Store::configuration_snapshot() const {
    auto guard = impl_->lock(); impl_->ensure_available();
    if (!impl_->fha_configuration || !impl_->configuration_revision)
        throw Error(wire::CONFLICT, "FConfigSync requires committed FHA configuration");
    return impl_->configuration(impl_->topology, impl_->catalog);
}

std::optional<wire::ConfigurationSnapshot> Store::configuration_update(std::uint64_t known_revision) const {
    auto guard = impl_->lock(); impl_->ensure_available();
    if (!impl_->fha_configuration || !impl_->configuration_revision)
        throw Error(wire::CONFLICT, "FConfigSync requires committed FHA configuration");
    if (known_revision == impl_->configuration_revision) return std::nullopt;
    return impl_->configuration(impl_->topology, impl_->catalog);
}

std::optional<wire::ConfigurationSnapshot> Store::routing_snapshot(std::uint64_t known) const {
    auto guard = impl_->lock();
    if (known == impl_->configuration_revision) return std::nullopt;
    return impl_->configuration(impl_->topology, impl_->catalog);
}

wire::ConfigurationSnapshot Store::configuration_seed() const {
    auto guard = impl_->lock();
    if (!impl_->fha_configuration || !impl_->seed_allowed || impl_->configuration_revision || impl_->storage_failed) {
        throw Error(wire::CONFLICT, "cannot seed FHA from an existing or incomplete backup");
    }
    auto result = impl_->configuration(impl_->topology, impl_->catalog);
    result.set_revision(1);
    return result;
}

bool Store::ensure_metaspace(wire::ConfigurationSnapshot& snapshot, const std::vector<std::string>& voters) {
    const std::set<std::string> expected(voters.begin(), voters.end());
    if (voters.size() != metaspace::replicas || expected.size() != metaspace::replicas)
        throw Error(wire::INVALID_ARGUMENT, "metaspace requires five distinct storage voters");
    auto updated = snapshot;
    auto& topology = *updated.mutable_topology();
    const std::set<std::string> configured(topology.metadata().voter_endpoints().begin(), topology.metadata().voter_endpoints().end());
    if (!configured.empty() && configured != expected)
        throw Error(wire::CONFLICT, "FMaster and FMeta FHA must use the same metaspace storage voters");
    for (const auto& state : updated.catalog().spaces()) if (state.space().system()) {
        std::set<std::string> actual;
        for (const auto& range : state.ranges()) for (const auto& node : range.candidates()) actual.insert(node.endpoint());
        placement::validate_catalog(updated.catalog()); placement::validate_topology(updated.catalog(), topology);
        if (actual != expected) throw Error(wire::CONFLICT, "metaspace voter membership changed; explicit consensus migration required");
        return false;
    }
    for (const auto& state : updated.catalog().spaces()) {
        if (state.space().id() == metaspace::space_id || state.space().name() == metaspace::name)
            throw Error(wire::CONFLICT, "metaspace identity is occupied; explicit migration required");
        for (const auto& range : state.ranges()) if (range.end() > metaspace::pg_begin)
            throw Error(wire::CONFLICT, "reserved metaspace PGs are occupied; explicit migration required");
    }
    auto& catalog = *updated.mutable_catalog();
    auto* state = catalog.add_spaces(); auto* space = state->mutable_space();
    space->set_name(std::string(metaspace::name)); space->set_id(metaspace::space_id); space->set_system(true);
    space->set_total_pgs(global_pg_count); space->set_initial_pgs(metaspace::pg_count); space->set_bound_pgs(metaspace::pg_count);
    auto* spec = space->mutable_spec(); spec->set_replicas(metaspace::replicas); spec->set_chunk_size(metaspace::chunk_bytes);
    auto* range = state->add_ranges(); range->set_begin(metaspace::pg_begin); range->set_end(global_pg_count); range->set_algorithm_version(1);
    std::set<std::string> datacenters;
    for (const auto& endpoint : expected) {
        const auto node = std::find_if(topology.servers().begin(), topology.servers().end(), [&](const auto& server) { return server.endpoint() == endpoint; });
        if (node == topology.servers().end()) throw Error(wire::CONFLICT, "metaspace voter is absent from FServer topology: " + endpoint);
        auto* target = range->add_candidates(); target->set_server_id(node->id()); target->set_endpoint(endpoint); target->set_datacenter(node->datacenter());
        datacenters.insert(node->datacenter());
    }
    spec->mutable_placement_policy()->set_mode(datacenters.size() == 1 ? wire::PlacementPolicy::SINGLE_DATACENTER : wire::PlacementPolicy::BALANCED_DATACENTERS);
    placement::normalize_spec(*spec);
    if (configured.empty()) {
        auto* layout = topology.mutable_metadata(); layout->set_routing_version(2); layout->set_capacity(metaspace::chunk_bytes);
        for (const auto& endpoint : expected) layout->add_voter_endpoints(endpoint);
        if (topology.revision() == UINT64_MAX) throw Error(wire::CONFLICT, "topology revision exhausted");
        topology.set_revision(topology.revision() + 1);
    }
    if (catalog.revision() == UINT64_MAX) throw Error(wire::CONFLICT, "catalog revision exhausted");
    catalog.set_revision(catalog.revision() + 1);
    normalize(topology, false);
    placement::validate_catalog(catalog); placement::validate_topology(catalog, topology);
    snapshot.Swap(&updated); return true;
}

void Store::apply_configuration(const wire::ConfigurationSnapshot& snapshot) {
    auto guard = impl_->lock();
    if (impl_->storage_failed) throw Error(wire::STORAGE_ERROR, "configuration backup failed; restart required");
    if (!impl_->fha_configuration || !snapshot.revision() || snapshot.layout_identity() != impl_->configuration_layout) {
        throw Error(wire::CONFLICT, "replicated configuration identity does not match this FMaster");
    }
    if (snapshot.revision() < impl_->configuration_revision) throw Error(wire::CONFLICT, "FHA has not caught up with the local backup");
    if (snapshot.revision() == impl_->configuration_revision) {
        if (!impl_->configuration_ready && snapshot.SerializeAsString() !=
                impl_->configuration(impl_->topology, impl_->catalog).SerializeAsString()) {
            throw Error(wire::STORAGE_ERROR, "configuration differs at the same FHA revision");
        }
        impl_->configuration_ready = true;
        return;
    }
    Impl::validate_configuration(snapshot);
    impl_->validate_reserved_root(snapshot.topology());
    auto nodes = snapshot.topology(); auto spaces = snapshot.catalog();
    std::unordered_map<std::string, Impl::LiveServer> retained;
    std::unordered_map<std::string, std::uint64_t> revisions;
    for (const auto& server : nodes.servers()) {
        const auto old = find_server(impl_->topology, server.id());
        const bool same = old != impl_->topology.mutable_servers()->end() && old->SerializeAsString() == server.SerializeAsString();
        revisions.emplace(server.id(), same ? impl_->changed_revisions.at(server.id()) : nodes.revision());
        const auto live = impl_->live_servers.find(server.id());
        if (same && live != impl_->live_servers.end()) retained.emplace(server.id(), live->second);
    }
    impl_->backup_configuration(snapshot);
    impl_->topology.Swap(&nodes); impl_->catalog.Swap(&spaces);
    impl_->live_servers.swap(retained); impl_->changed_revisions.swap(revisions);
    impl_->configuration_revision = snapshot.revision(); impl_->configuration_ready = true;
}

bool Store::configuration_writable() const {
    auto guard = impl_->lock();
    const auto* replication = impl_->configuration_replication.load();
    return !impl_->storage_failed && (!impl_->fha_configuration ||
        (impl_->configuration_ready && replication && replication->leader()));
}

void Store::list(wire::ListResponse& response, const std::string& server_id) const {
    auto guard = impl_->lock();
    impl_->ensure_available();
    const wire::FServer* selected = nullptr;
    if (!server_id.empty()) {
        validate_id(server_id);
        const auto server = find_server(impl_->topology, server_id);
        if (server == impl_->topology.mutable_servers()->end()) throw Error(wire::NOT_FOUND, "FServer not found");
        selected = &*server;
    }
    response.Clear();
    response.mutable_status();
    if (selected) {
        response.mutable_topology()->set_revision(impl_->topology.revision());
        *response.mutable_topology()->add_servers() = *selected;
    } else {
        *response.mutable_topology() = impl_->topology;
    }
    const auto now = Clock::now();
    for (const auto& meta : response.topology().fmetas()) {
        auto* status = response.add_fmetas();
        const auto found = impl_->live_metas.find(meta.id());
        if (found != impl_->live_metas.end() && found->second.endpoint == meta.endpoint()) {
            *status = found->second.status;
            if (now - found->second.seen >= impl_->heartbeat_timeout) {
                status->set_online(false); status->set_ready(false);
                if (!status->failure_since_unix_ms()) status->set_failure_since_unix_ms(status->observed_unix_ms());
            }
        }
        status->set_node_id(meta.id());
    }
    for (const auto& server : response.topology().servers()) {
        auto* status = response.add_servers();
        const auto live = impl_->live_servers.find(server.id());
        if (live != impl_->live_servers.end()) {
            *status = live->second.status;
            status->set_online(live->second.seen && now - *live->second.seen < impl_->heartbeat_timeout);
        }
        status->set_server_id(server.id());
        status->clear_disks();
        for (const auto& disk : server.disks()) {
            auto* report = status->add_disks();
            report->set_id(disk.id());
            report->set_path(disk.path());
            if (live == impl_->live_servers.end()) continue;
            const auto& observed = live->second.status.disks();
            const auto previous = std::find_if(observed.begin(), observed.end(), [&](const wire::DiskReport& item) {
                return item.id() == disk.id() && item.path() == disk.path();
            });
            if (previous == observed.end()) continue;
            *report = *previous;
            if (!status->online()) {
                report->set_healthy(false);
                report->set_health(wire::DISK_STALE);
            }
        }
    }
}

void Store::record_meta(const std::string& id, const std::string& endpoint, const wire::MetaObservation& observation) {
    auto guard = impl_->lock();
    const auto& nodes = impl_->topology.fmetas();
    if (std::none_of(nodes.begin(), nodes.end(), [&](const auto& node) { return node.id() == id && node.endpoint() == endpoint; })) return;
    for (auto it = impl_->live_metas.begin(); it != impl_->live_metas.end();) {
        if (std::none_of(nodes.begin(), nodes.end(), [&](const auto& node) { return node.id() == it->first; })) it = impl_->live_metas.erase(it);
        else ++it;
    }
    auto& value = impl_->live_metas[id];
    const auto failed_since = value.endpoint == endpoint ? value.status.failure_since_unix_ms() : 0;
    value.endpoint = endpoint; value.seen = Clock::now(); value.status = observation;
    value.status.set_failure_since_unix_ms(observation.online() && observation.error().empty() ? 0 :
        (failed_since ? failed_since : wall_milliseconds()));
    value.status.set_node_id(id); value.status.set_observed_unix_ms(wall_milliseconds());
}

std::uint64_t Store::set_server(const wire::SetServerRequest& request) {
    return impl_->mutate(request, [&](wire::Topology& topology) {
        validate_id(request.id());
        const auto existing = find_server(topology, request.id());
        auto* server = existing == topology.mutable_servers()->end() ? topology.add_servers() : &*existing;
        server->set_id(request.id());
        server->set_endpoint(request.endpoint());
        server->set_disabled(request.disabled());
        if (request.has_datacenter()) server->set_datacenter(request.datacenter());
    });
}

std::uint64_t Store::set_disk(const wire::SetDiskRequest& request) {
    return impl_->mutate(request, [&](wire::Topology& topology) {
        validate_id(request.server_id());
        if (!request.has_disk()) throw Error(wire::INVALID_ARGUMENT, "disk configuration is required");
        const auto server = find_server(topology, request.server_id());
        if (server == topology.mutable_servers()->end()) throw Error(wire::NOT_FOUND, "FServer not found");
        const auto existing = find_disk(*server, request.disk().id());
        auto* disk = existing == server->mutable_disks()->end() ? server->add_disks() : &*existing;
        *disk = request.disk();
    });
}

std::uint64_t Store::set_server_state(const wire::SetServerStateRequest& request) {
    return impl_->mutate(request, [&](wire::Topology& topology) {
        validate_id(request.id());
        const auto server = find_server(topology, request.id());
        if (server == topology.mutable_servers()->end()) throw Error(wire::NOT_FOUND, "FServer not found");
        server->set_disabled(request.disabled());
    });
}

std::uint64_t Store::set_disk_state(const wire::SetDiskStateRequest& request) {
    return impl_->mutate(request, [&](wire::Topology& topology) {
        validate_id(request.server_id());
        validate_id(request.disk_id());
        const auto server = find_server(topology, request.server_id());
        if (server == topology.mutable_servers()->end()) throw Error(wire::NOT_FOUND, "FServer not found");
        const auto disk = find_disk(*server, request.disk_id());
        if (disk == server->mutable_disks()->end()) throw Error(wire::NOT_FOUND, "disk not found");
        disk->set_disabled(request.disabled());
    });
}

std::uint64_t Store::remove_server(const wire::RemoveServerRequest& request) {
    return impl_->mutate(request, [&](wire::Topology& topology) {
        validate_id(request.id());
        const auto server = find_server(topology, request.id());
        if (server != topology.mutable_servers()->end()) topology.mutable_servers()->erase(server);
    });
}

std::uint64_t Store::remove_disk(const wire::RemoveDiskRequest& request) {
    return impl_->mutate(request, [&](wire::Topology& topology) {
        validate_id(request.server_id());
        validate_id(request.disk_id());
        const auto server = find_server(topology, request.server_id());
        if (server == topology.mutable_servers()->end()) throw Error(wire::NOT_FOUND, "FServer not found");
        const auto disk = find_disk(*server, request.disk_id());
        if (disk != server->mutable_disks()->end()) server->mutable_disks()->erase(disk);
    });
}

std::uint64_t Store::set_shard_scheduling(const wire::SetShardSchedulingRequest& request) {
    return impl_->mutate(request, [&](wire::Topology& topology) {
        if (!request.has_scheduling()) throw Error(wire::INVALID_ARGUMENT, "scheduling configuration required");
        *topology.mutable_scheduling() = request.scheduling();
    });
}
std::uint64_t Store::set_meta(const wire::SetMetaRequest& request) {
    return impl_->mutate(request, [&](wire::Topology& topology) {
        if (!request.has_meta()) throw Error(wire::INVALID_ARGUMENT, "FMeta resource required");
        for (auto& meta : *topology.mutable_fmetas()) if (meta.id() == request.meta().id()) { meta = request.meta(); return; }
        *topology.add_fmetas() = request.meta();
    });
}
std::uint64_t Store::remove_meta(const wire::RemoveMetaRequest& request) {
    return impl_->mutate(request, [&](wire::Topology& topology) {
        validate_id(request.id());
        for (const auto& shard : topology.metadata().shards()) for (const auto& host : shard.fmeta_ids())
            if (host == request.id()) throw Error(wire::CONFLICT, "remove FMeta from shard assignments first");
        auto* nodes = topology.mutable_fmetas();
        for (auto it = nodes->begin(); it != nodes->end(); ++it) if (it->id() == request.id()) { nodes->erase(it); break; }
    });
}
std::uint64_t Store::set_shard_hosts(const wire::SetShardHostsRequest& request) {
    return impl_->mutate(request, [&](wire::Topology& topology) {
        for (auto& shard : *topology.mutable_metadata()->mutable_shards()) if (shard.id() == request.shard_id()) {
            *shard.mutable_fmeta_ids() = request.fmeta_ids(); return;
        }
        throw Error(wire::NOT_FOUND, "metadata shard not found");
    });
}
std::uint64_t Store::set_metadata_layout(const wire::SetMetadataLayoutRequest& request) {
    return impl_->mutate(request, [&](wire::Topology& topology) {
        if (!request.has_layout()) throw Error(wire::INVALID_ARGUMENT, "metadata layout required");
        *topology.mutable_metadata() = request.layout();
    });
}

std::uint64_t Store::apply_config(const wire::ApplyConfigRequest& request) {
    return impl_->mutate(request, [&](wire::Topology& topology) {
        if (!request.has_topology()) throw Error(wire::INVALID_ARGUMENT, "topology is required");
        topology = request.topology();
    });
}

void Store::validate_config(const wire::ValidateConfigRequest& request, wire::ValidateConfigResponse& response) const {
    if (!request.has_topology()) throw Error(wire::INVALID_ARGUMENT, "topology is required");
    auto topology = request.topology();
    normalize(topology);
    {
        auto guard = impl_->lock();
        impl_->ensure_available();
        placement::validate_topology(impl_->catalog, topology);
    }
    topology.set_revision(0);
    response.Clear();
    response.mutable_status();
    response.mutable_topology()->Swap(&topology);
}

void Store::create_space(const wire::CreateSpaceRequest& request, wire::SpaceResponse& response) {
    auto guard = impl_->lock();
    impl_->check_space_revision(request);
    validate_id(request.name());
    if (request.name() == "metaspace") throw Error(wire::INVALID_ARGUMENT, "metaspace is reserved for FHA");
    auto spec = request.spec(); placement::normalize_spec(spec);
    const auto initial = request.has_initial_pg_count() ? request.initial_pg_count() : 200;
    if (!initial || initial > placement::pg_count) throw Error(wire::INVALID_ARGUMENT, "initial_pg_count must be in 1..10000000");
    for (const auto& state : impl_->catalog.spaces()) {
        if (state.space().name() != request.name()) continue;
        if (state.space().spec().SerializeAsString() != spec.SerializeAsString() ||
            (state.space().initial_pgs() ? state.space().initial_pgs() : 200) != initial)
            throw Error(wire::CONFLICT, "space already exists with a different specification");
        response.Clear(); response.mutable_status(); response.set_revision(impl_->catalog.revision());
        *response.mutable_space() = state.space(); return;
    }
    if (impl_->catalog.next_space_id() >= metaspace::space_id) throw Error(wire::CONFLICT, "space identifiers exhausted");
    auto candidate = impl_->catalog;
    auto* state = candidate.add_spaces(); auto* space = state->mutable_space();
    space->set_name(request.name()); space->set_id(static_cast<std::uint32_t>(candidate.next_space_id()));
    space->set_total_pgs(placement::pg_count); *space->mutable_spec() = spec;
    candidate.set_next_space_id(candidate.next_space_id() + 1); space->set_initial_pgs(initial);
    impl_->bind_initial(*state, initial);
    wire::SpaceResponse result; result.mutable_status(); *result.mutable_space() = *space;
    impl_->publish_catalog(candidate); result.set_revision(impl_->catalog.revision()); response.Swap(&result);
}

void Store::resolve_fha(const wire::ResolveFHARequest& request, wire::ResolveFHAResponse& response) {
    auto guard = impl_->lock();
    impl_->ensure_available();
    if (!impl_->fha_configuration || impl_->topology.metadata().routing_version() != 2)
        throw Error(wire::CONFLICT, "managed FHA requires a replicated named cluster");
    if (!metaspace::valid_name(request.name()) || request.voters_size() != 5)
        throw Error(wire::INVALID_ARGUMENT, "FHA requires a group name and five voters");
    std::set<std::string> endpoints;
    for (const auto& voter : request.voters()) {
        if (!endpoints.insert(endpoint_key(voter, false)).second)
            throw Error(wire::INVALID_ARGUMENT, "duplicate FHA voter");
    }
    const auto& voters = impl_->topology.metadata().voter_endpoints();
    if (!std::equal(endpoints.begin(), endpoints.end(), voters.begin(), voters.end()))
        throw Error(wire::CONFLICT, "FHA voters must match the cluster metaspace");
    auto reply = [&](std::uint32_t id) {
        response.Clear(); response.mutable_status(); response.set_shard_id(id);
        response.set_root_chunk_id(metaspace::root(id));
    };
    std::uint32_t next = 1;
    for (const auto& app : impl_->catalog.applications()) {
        if (app.name() == request.name()) {
            if (!std::equal(app.voters().begin(), app.voters().end(), request.voters().begin(), request.voters().end()))
                throw Error(wire::CONFLICT, "FHA group already bound to another voter set");
            reply(app.shard_id()); return;
        }
        next = std::max(next, app.shard_id() + 1);
    }
    if (!request.create()) throw Error(wire::NOT_FOUND, "FHA group has not been provisioned");
    for (const auto& shard : impl_->topology.metadata().shards()) next = std::max(next, shard.id() + 1);
    if (next > ChunkId::max_shard) throw Error(wire::CONFLICT, "FHA Shard IDs exhausted");
    auto candidate = impl_->catalog;
    auto* app = candidate.add_applications(); app->set_name(request.name()); app->set_shard_id(next);
    *app->mutable_voters() = request.voters();
    impl_->publish_catalog(candidate);
    reply(next);
}

void Store::create_pool(const wire::CreatePoolRequest& request, wire::PoolResponse& response) {
    auto guard = impl_->lock(); impl_->check_space_revision(request);
    validate_id(request.name()); validate_id(request.space());
    if (request.name() == "metaspace" || request.space() == "metaspace") throw Error(wire::INVALID_ARGUMENT, "metaspace is reserved for FHA");
    const bool elastic = request.has_min_shards() || request.has_max_shards();
    std::uint32_t min_shards = 0, max_shards = 0, initial_shards = request.shard_count();
    if (elastic) {
        min_shards = request.has_min_shards() ? request.min_shards() : (request.shard_count() ? request.shard_count() : 1);
        max_shards = request.has_max_shards() ? request.max_shards() : min_shards;
        if (!min_shards || max_shards < min_shards || max_shards > 4096 || (max_shards % min_shards != 0)) {
            throw Error(wire::INVALID_ARGUMENT, "elastic Pool requires 1 <= min_shards <= max_shards <= 4096 and max_shards % min_shards == 0");
        }
        if (request.has_split_threshold_bytes() && request.has_merge_threshold_bytes() &&
            request.split_threshold_bytes() > 0 && request.merge_threshold_bytes() > 0 &&
            request.merge_threshold_bytes() * 5 > request.split_threshold_bytes() * 2) {
            throw Error(wire::INVALID_ARGUMENT, "elastic Pool requires merge_threshold_bytes <= 0.4 * split_threshold_bytes");
        }
        initial_shards = min_shards;
    } else {
        if (!initial_shards || initial_shards > ChunkId::max_shard) throw Error(wire::INVALID_ARGUMENT, "Pool requires shard_count in 1..1048575");
    }
    const auto& space = impl_->read_space(request.space()).space();
    if (space.system()) throw Error(wire::INVALID_ARGUMENT, "Pool cannot bind a system Space");
    if (impl_->topology.metadata().routing_version() != 2 || !impl_->fha_configuration)
        throw Error(wire::CONFLICT, "Pool creation requires named routing and replicated configuration");
    for (const auto& pool : impl_->catalog.pools()) if (pool.name() == request.name()) {
        const bool same = elastic
            ? (pool.space() == request.space() && pool.min_shards() == min_shards && pool.max_shards() == max_shards)
            : (pool.space() == request.space() && pool.max_shards() == 0 && pool.shard_ids_size() == static_cast<int>(initial_shards));
        if (!same) throw Error(wire::CONFLICT, "Pool already exists with different Space or Shard layout");
        response.Clear(); response.mutable_status(); response.set_revision(impl_->catalog.revision()); *response.mutable_pool() = pool; return;
    }
    auto nodes = impl_->topology; auto candidate = impl_->catalog;
    if (candidate.next_pool_id() == UINT64_MAX)
        throw Error(wire::CONFLICT, "Pool/Shard identifiers exhausted");
    const auto copies = nodes.scheduling().has_replicas() ? nodes.scheduling().replicas() : 2;
    std::map<std::string, unsigned> load;
    for (const auto& meta : nodes.fmetas()) if (!meta.disabled() && !meta.draining()) load.emplace(meta.id(), 0);
    if (load.size() < copies) throw Error(wire::CONFLICT, "not enough enabled FMeta nodes for shard replicas");
    std::uint32_t next_id = std::max<std::uint32_t>(1, candidate.next_shard_id());
    for (const auto& shard : nodes.metadata().shards()) {
        next_id = std::max(next_id, shard.id() + 1);
        for (const auto& host : shard.fmeta_ids()) if (load.contains(host)) ++load.at(host);
    }
    for (const auto& app : candidate.applications()) next_id = std::max(next_id, app.shard_id() + 1);
    if (next_id > ChunkId::max_shard + 1 - initial_shards) throw Error(wire::CONFLICT, "metadata shard ID namespace exhausted");
    candidate.set_next_shard_id(next_id + initial_shards);
    auto* pool = candidate.add_pools(); pool->set_name(request.name()); pool->set_id(candidate.next_pool_id());
    candidate.set_next_pool_id(candidate.next_pool_id() + 1); pool->set_space(space.name()); pool->set_space_id(space.id()); pool->set_routing_version(2);
    if (elastic) {
        pool->set_min_shards(min_shards);
        pool->set_max_shards(max_shards);
        if (request.has_split_threshold_bytes()) pool->set_split_threshold_bytes(request.split_threshold_bytes());
        if (request.has_merge_threshold_bytes()) pool->set_merge_threshold_bytes(request.merge_threshold_bytes());
        pool->set_routing_epoch(1);
    }
    const std::uint32_t buckets_per_shard = elastic ? (max_shards / min_shards) : 1;
    for (unsigned i = 0; i < initial_shards; ++i) {
        auto* shard = nodes.mutable_metadata()->add_shards(); shard->set_id(next_id++); shard->set_space_id(space.id()); shard->set_pool_id(pool->id());
        shard->set_root_chunk_id(metaspace::root(shard->id()));
        shard->set_provisioning(true);
        if (elastic) {
            auto* bs = pool->add_bucket_shards();
            bs->set_shard_id(shard->id());
            bs->set_bucket_begin(i * buckets_per_shard);
            bs->set_bucket_end((i + 1) * buckets_per_shard);
            for (std::uint32_t b = 0; b < buckets_per_shard; ++b) pool->add_shard_ids(shard->id());
        } else {
            pool->add_shard_ids(shard->id());
        }
        std::set<std::string> selected;
        for (unsigned n = 0; n < copies; ++n) {
            auto best = load.end();
            for (auto it = load.begin(); it != load.end(); ++it) if (!selected.contains(it->first) && (best == load.end() || it->second < best->second)) best = it;
            shard->add_fmeta_ids(best->first); selected.insert(best->first); ++best->second;
        }
    }
    normalize(nodes, false); impl_->validate_reserved_root(nodes);
    if (nodes.revision() == UINT64_MAX || candidate.revision() == UINT64_MAX) throw Error(wire::CONFLICT, "configuration revision exhausted");
    nodes.set_revision(nodes.revision() + 1); candidate.set_revision(candidate.revision() + 1);
    wire::PoolResponse result; result.mutable_status(); *result.mutable_pool() = *pool; result.set_revision(candidate.revision());
    impl_->commit_configuration(nodes, candidate); impl_->topology.Swap(&nodes); impl_->catalog.Swap(&candidate); response.Swap(&result);
}

Store::PreparedSplit Store::prepare_pool_split(const std::string& pool_name, std::uint32_t parent_shard_id,
                                               std::optional<std::uint64_t> expected_revision) {
    auto guard = impl_->lock(); impl_->ensure_available();
    if (expected_revision && impl_->catalog.revision() != *expected_revision) {
        throw Error(wire::CONFLICT, "Pool catalog revision mismatch");
    }
    auto nodes = impl_->topology; auto candidate = impl_->catalog;
    wire::Pool* target_pool = nullptr;
    for (auto& p : *candidate.mutable_pools()) if (p.name() == pool_name) { target_pool = &p; break; }
    if (!target_pool) throw Error(wire::NOT_FOUND, "Pool not found");
    if (target_pool->max_shards() == 0) throw Error(wire::INVALID_ARGUMENT, "Pool is not an elastic virtual-bucket Pool");
    if (!target_pool->provisioning_shard_ids().empty()) throw Error(wire::CONFLICT, "another Pool split is already in progress");

    const wire::PoolBucketShard* parent_bs = nullptr;
    for (const auto& bs : target_pool->bucket_shards()) if (bs.shard_id() == parent_shard_id) { parent_bs = &bs; break; }
    if (!parent_bs) throw Error(wire::NOT_FOUND, "parent Shard not found in Pool");
    if (parent_bs->bucket_end() - parent_bs->bucket_begin() < 2) {
        throw Error(wire::CONFLICT, "Shard already owns a single virtual bucket and cannot split further");
    }

    const auto copies = nodes.scheduling().has_replicas() ? nodes.scheduling().replicas() : 2;
    std::map<std::string, unsigned> load;
    for (const auto& meta : nodes.fmetas()) if (!meta.disabled() && !meta.draining()) load.emplace(meta.id(), 0);
    if (load.size() < copies) throw Error(wire::CONFLICT, "not enough enabled FMeta nodes for split child shard");

    std::uint32_t next_id = std::max<std::uint32_t>(1, candidate.next_shard_id());
    for (const auto& shard : nodes.metadata().shards()) {
        next_id = std::max(next_id, shard.id() + 1);
        for (const auto& host : shard.fmeta_ids()) if (load.contains(host)) ++load.at(host);
    }
    for (const auto& app : candidate.applications()) next_id = std::max(next_id, app.shard_id() + 1);
    if (next_id > ChunkId::max_shard) throw Error(wire::CONFLICT, "metadata shard ID namespace exhausted");
    candidate.set_next_shard_id(next_id + 1);

    auto* child = nodes.mutable_metadata()->add_shards();
    child->set_id(next_id);
    child->set_space_id(target_pool->space_id());
    child->set_pool_id(target_pool->id());
    child->set_root_chunk_id(metaspace::root(child->id()));
    child->set_provisioning(true);
    std::set<std::string> selected;
    for (unsigned n = 0; n < copies; ++n) {
        auto best = load.end();
        for (auto it = load.begin(); it != load.end(); ++it)
            if (!selected.contains(it->first) && (best == load.end() || it->second < best->second)) best = it;
        child->add_fmeta_ids(best->first); selected.insert(best->first); ++best->second;
    }
    target_pool->add_provisioning_shard_ids(child->id());

    normalize(nodes, false); impl_->validate_reserved_root(nodes);
    nodes.set_revision(nodes.revision() + 1); candidate.set_revision(candidate.revision() + 1);
    PreparedSplit info;
    info.revision = candidate.revision();
    info.pool_id = target_pool->id();
    info.parent_shard_id = parent_shard_id;
    info.child_shard_id = child->id();
    info.bucket_begin = parent_bs->bucket_begin();
    info.bucket_end = parent_bs->bucket_end();
    info.split_bucket = parent_bs->bucket_begin() + (parent_bs->bucket_end() - parent_bs->bucket_begin()) / 2;
    info.max_shards = target_pool->max_shards();
    info.child_root_chunk_id = child->root_chunk_id();

    impl_->commit_configuration(nodes, candidate);
    impl_->topology.Swap(&nodes); impl_->catalog.Swap(&candidate);
    return info;
}

wire::Pool Store::commit_pool_split(const std::string& pool_name, std::uint32_t parent_shard_id,
                                    std::uint32_t child_shard_id, std::uint64_t* out_revision) {
    auto guard = impl_->lock(); impl_->ensure_available();
    auto nodes = impl_->topology; auto candidate = impl_->catalog;
    wire::Pool* target_pool = nullptr;
    for (auto& p : *candidate.mutable_pools()) if (p.name() == pool_name) { target_pool = &p; break; }
    if (!target_pool) throw Error(wire::NOT_FOUND, "Pool not found");

    // Verify child is in provisioning_shard_ids.
    int prov_idx = -1;
    for (int i = 0; i < target_pool->provisioning_shard_ids_size(); ++i) {
        if (target_pool->provisioning_shard_ids(i) == child_shard_id) { prov_idx = i; break; }
    }
    if (prov_idx < 0) throw Error(wire::CONFLICT, "child Shard is not pending split in Pool");

    // Replace {parent, begin, end} with {parent, begin, mid} + {child, mid, end}.
    std::vector<wire::PoolBucketShard> updated;
    updated.reserve(target_pool->bucket_shards_size() + 1);
    bool split_done = false;
    std::uint32_t mid = 0, end = 0;
    for (const auto& bs : target_pool->bucket_shards()) {
        if (bs.shard_id() == parent_shard_id) {
            if (bs.bucket_end() - bs.bucket_begin() < 2) throw Error(wire::CONFLICT, "parent Shard cannot split");
            mid = bs.bucket_begin() + (bs.bucket_end() - bs.bucket_begin()) / 2;
            end = bs.bucket_end();
            wire::PoolBucketShard left;
            left.set_shard_id(parent_shard_id); left.set_bucket_begin(bs.bucket_begin()); left.set_bucket_end(mid);
            wire::PoolBucketShard right;
            right.set_shard_id(child_shard_id); right.set_bucket_begin(mid); right.set_bucket_end(end);
            updated.push_back(left);
            updated.push_back(right);
            split_done = true;
        } else {
            updated.push_back(bs);
        }
    }
    if (!split_done) throw Error(wire::NOT_FOUND, "parent Shard not found in Pool");

    target_pool->clear_bucket_shards();
    for (const auto& bs : updated) *target_pool->add_bucket_shards() = bs;
    for (std::uint32_t b = mid; b < end; ++b) {
        target_pool->set_shard_ids(static_cast<int>(b), child_shard_id);
    }
    auto* prov = target_pool->mutable_provisioning_shard_ids();
    prov->erase(prov->begin() + prov_idx);
    target_pool->set_routing_epoch(target_pool->routing_epoch() + 1);

    normalize(nodes, false); impl_->validate_reserved_root(nodes);
    nodes.set_revision(nodes.revision() + 1); candidate.set_revision(candidate.revision() + 1);
    wire::Pool result = *target_pool;
    const auto rev = candidate.revision();
    impl_->commit_configuration(nodes, candidate);
    impl_->topology.Swap(&nodes); impl_->catalog.Swap(&candidate);
    if (out_revision) *out_revision = rev;
    return result;
}

void Store::abort_pool_split(const std::string& pool_name, std::uint32_t child_shard_id) {
    auto guard = impl_->lock(); impl_->ensure_available();
    auto nodes = impl_->topology; auto candidate = impl_->catalog;
    wire::Pool* target_pool = nullptr;
    for (auto& p : *candidate.mutable_pools()) if (p.name() == pool_name) { target_pool = &p; break; }
    if (!target_pool) return;
    auto* prov = target_pool->mutable_provisioning_shard_ids();
    bool found = false;
    for (auto it = prov->begin(); it != prov->end(); ++it) {
        if (*it == child_shard_id) { prov->erase(it); found = true; break; }
    }
    if (!found) return;
    auto* shards = nodes.mutable_metadata()->mutable_shards();
    for (auto it = shards->begin(); it != shards->end(); ++it) {
        if (it->id() == child_shard_id) { shards->erase(it); break; }
    }
    normalize(nodes, false); impl_->validate_reserved_root(nodes);
    nodes.set_revision(nodes.revision() + 1); candidate.set_revision(candidate.revision() + 1);
    impl_->commit_configuration(nodes, candidate);
    impl_->topology.Swap(&nodes); impl_->catalog.Swap(&candidate);
}

wire::Pool Store::commit_pool_merge(const std::string& pool_name, std::uint32_t left_shard_id,
                                    std::uint32_t right_shard_id,
                                    std::optional<std::uint64_t> expected_revision,
                                    std::uint64_t* out_revision) {
    auto guard = impl_->lock(); impl_->ensure_available();
    if (expected_revision && impl_->catalog.revision() != *expected_revision) {
        throw Error(wire::CONFLICT, "Pool catalog revision mismatch");
    }
    auto nodes = impl_->topology; auto candidate = impl_->catalog;
    wire::Pool* target_pool = nullptr;
    for (auto& p : *candidate.mutable_pools()) if (p.name() == pool_name) { target_pool = &p; break; }
    if (!target_pool) throw Error(wire::NOT_FOUND, "Pool not found");
    if (target_pool->max_shards() == 0) throw Error(wire::INVALID_ARGUMENT, "Pool is not an elastic virtual-bucket Pool");
    if (!target_pool->provisioning_shard_ids().empty()) throw Error(wire::CONFLICT, "cannot merge while a split is in progress");
    if (target_pool->bucket_shards_size() <= static_cast<int>(target_pool->min_shards())) {
        throw Error(wire::CONFLICT, "Pool is already at min_shards and cannot merge further");
    }

    int left_idx = -1;
    for (int i = 0; i + 1 < target_pool->bucket_shards_size(); ++i) {
        if (target_pool->bucket_shards(i).shard_id() == left_shard_id &&
            target_pool->bucket_shards(i + 1).shard_id() == right_shard_id) {
            left_idx = i;
            break;
        }
    }
    if (left_idx < 0) {
        throw Error(wire::INVALID_ARGUMENT, "left_shard_id and right_shard_id must be adjacent shards in Pool");
    }
    const auto& left_bs = target_pool->bucket_shards(left_idx);
    const auto& right_bs = target_pool->bucket_shards(left_idx + 1);
    if (left_bs.bucket_end() != right_bs.bucket_begin()) {
        throw Error(wire::CONFLICT, "shards are not contiguous bucket neighbors");
    }
    const std::uint32_t merged_begin = left_bs.bucket_begin();
    const std::uint32_t right_begin = right_bs.bucket_begin();
    const std::uint32_t merged_end = right_bs.bucket_end();

    std::vector<wire::PoolBucketShard> updated;
    updated.reserve(target_pool->bucket_shards_size() - 1);
    for (int i = 0; i < target_pool->bucket_shards_size(); ++i) {
        if (i == left_idx) {
            wire::PoolBucketShard merged;
            merged.set_shard_id(left_shard_id);
            merged.set_bucket_begin(merged_begin);
            merged.set_bucket_end(merged_end);
            updated.push_back(merged);
        } else if (i == left_idx + 1) {
            continue;
        } else {
            updated.push_back(target_pool->bucket_shards(i));
        }
    }
    target_pool->clear_bucket_shards();
    for (const auto& bs : updated) *target_pool->add_bucket_shards() = bs;
    for (std::uint32_t b = right_begin; b < merged_end; ++b) {
        target_pool->set_shard_ids(static_cast<int>(b), left_shard_id);
    }
    target_pool->set_routing_epoch(target_pool->routing_epoch() + 1);

    auto* shards = nodes.mutable_metadata()->mutable_shards();
    for (auto it = shards->begin(); it != shards->end(); ++it) {
        if (it->id() == right_shard_id) { shards->erase(it); break; }
    }

    normalize(nodes, false); impl_->validate_reserved_root(nodes);
    nodes.set_revision(nodes.revision() + 1); candidate.set_revision(candidate.revision() + 1);
    wire::Pool result = *target_pool;
    const auto rev = candidate.revision();
    impl_->commit_configuration(nodes, candidate);
    impl_->topology.Swap(&nodes); impl_->catalog.Swap(&candidate);
    if (out_revision) *out_revision = rev;
    return result;
}
wire::Pool Store::pool_metadata(const std::string& name) const {
    auto guard = impl_->lock(); impl_->ensure_available(); validate_id(name);
    for (const auto& pool : impl_->catalog.pools()) if (pool.name() == name) return pool;
    throw Error(wire::NOT_FOUND, "Pool not found");
}
void Store::list_pools(const wire::ListPoolsRequest& request, wire::ListPoolsResponse& response) const {
    auto guard = impl_->lock(); impl_->ensure_available(); wire::ListPoolsResponse result; result.mutable_status(); result.set_revision(impl_->catalog.revision());
    for (const auto& pool : impl_->catalog.pools()) if ((request.name().empty() || request.name() == pool.name()) &&
        (request.space().empty() || request.space() == pool.space())) *result.add_pools() = pool;
    response.Swap(&result);
}

wire::Space Store::space_metadata(const std::string& name) const {
    auto guard = impl_->lock(); return impl_->read_space(name).space();
}
std::uint64_t Store::complete_shard_provisioning(std::uint32_t id, std::uint64_t revision) {
    wire::SetShardHostsRequest request; request.set_expected_revision(revision);
    return impl_->mutate(request, [&](wire::Topology& topology) {
        for (auto& shard : *topology.mutable_metadata()->mutable_shards()) if (shard.id() == id) { shard.set_provisioning(false); return; }
        throw Error(wire::NOT_FOUND, "provisioned shard missing");
    });
}

void Store::bind_pgs(const wire::BindPGsRequest& request, wire::SpaceResponse& response) {
    auto guard = impl_->lock();
    impl_->check_space_revision(request);
    const auto old = impl_->find_space(request.name());
    if (old.space().system()) throw Error(wire::INVALID_ARGUMENT, "system Space PGs cannot be rebound");
    auto updated = old;
    impl_->bind_range(updated, request.start(), request.count());
    if (updated.SerializeAsString() != old.SerializeAsString()) {
        auto candidate = impl_->catalog;
        for (auto& state : *candidate.mutable_spaces()) {
            if (state.space().id() == old.space().id()) { state = updated; break; }
        }
        impl_->publish_catalog(candidate);
    }
    response.Clear(); response.mutable_status();
    response.set_revision(impl_->catalog.revision());
    *response.mutable_space() = updated.space();
}

void Store::unbind_pgs(const wire::BindPGsRequest& request, wire::SpaceResponse& response) {
    auto guard = impl_->lock();
    impl_->check_space_revision(request);
    if (impl_->fha_blob_catalog) {
        throw Error(wire::CONFLICT, "FHA Blob allocations may reference these PGs; unbinding requires catalog-aware migration");
    }
    if (!request.count() || request.start() >= placement::pg_count || request.count() > placement::pg_count - request.start()) {
        throw Error(wire::INVALID_ARGUMENT, "PG interval must be nonempty and within 0..9999999");
    }
    const auto old = impl_->find_space(request.name());
    if (old.space().system()) throw Error(wire::INVALID_ARGUMENT, "system Space PGs cannot be rebound");
    auto updated = old;
    updated.clear_ranges();
    const auto end = request.start() + request.count();
    bool changed = false;
    for (const auto& range : old.ranges()) {
        if (range.end() <= request.start() || range.begin() >= end) {
            *updated.add_ranges() = range;
            continue;
        }
        changed = true;
        if (range.begin() < request.start()) {
            auto* left = updated.add_ranges(); *left = range; left->set_end(request.start());
        }
        if (range.end() > end) {
            auto* right = updated.add_ranges(); *right = range; right->set_begin(end);
        }
    }
    if (changed) {
        if (!old.blob_sequences().empty()) throw Error(wire::CONFLICT, "Space has issued Blob sequences; unbinding requires data migration");
        for (const auto& pg : old.overrides()) if (pg.id() >= request.start() && pg.id() < end) {
            throw Error(wire::CONFLICT, "PG has durable recovery history; unbinding requires epoch migration");
        }
        Impl::compact_ranges(updated);
        auto candidate = impl_->catalog;
        for (auto& state : *candidate.mutable_spaces()) {
            if (state.space().id() == old.space().id()) { state = updated; break; }
        }
        impl_->publish_catalog(candidate);
    }
    response.Clear(); response.mutable_status();
    response.set_revision(impl_->catalog.revision());
    *response.mutable_space() = updated.space();
}

void Store::list_pg_pool(const wire::ListPGPoolRequest& request, wire::ListPGPoolResponse& response) const {
    auto guard = impl_->lock();
    impl_->ensure_available();
    const auto limit = request.limit() ? request.limit() : 100;
    if (request.start() > placement::pg_count || limit > 1000) throw Error(wire::INVALID_ARGUMENT, "invalid global PG page");
    response.Clear(); response.mutable_status();
    response.set_revision(impl_->catalog.revision()); response.set_total_pgs(placement::pg_count);
    std::uint32_t bound = 0;
    for (const auto& state : impl_->catalog.spaces()) bound += state.space().bound_pgs();
    response.set_bound_pgs(bound);
    const auto end = std::min(placement::pg_count, request.start() + limit);
    for (auto id = request.start(); id < end; ++id) {
        auto* item = response.add_pgs(); item->mutable_pg()->set_id(id);
        for (const auto& state : impl_->catalog.spaces()) {
            if (!placement::owns_pg(state, id)) continue;
            item->set_space_name(state.space().name());
            *item->mutable_pg() = placement::group(state, id);
            break;
        }
    }
    if (end < placement::pg_count) response.set_next_start(end);
}

void Store::list_spaces(const wire::ListSpacesRequest& request, wire::ListSpacesResponse& response) const {
    auto guard = impl_->lock();
    impl_->ensure_available();
    response.Clear();
    response.mutable_status();
    response.set_revision(impl_->catalog.revision());
    if (!request.name().empty()) *response.add_spaces() = impl_->find_space(request.name()).space();
    else for (const auto& state : impl_->catalog.spaces()) *response.add_spaces() = state.space();
}

void Store::list_pgs(const wire::ListPGsRequest& request, wire::ListPGsResponse& response) const {
    auto guard = impl_->lock();
    const auto& state = impl_->find_space(request.name());
    const auto limit = request.limit() ? request.limit() : 100;
    if (request.start() > placement::pg_count || limit > 1000) throw Error(wire::INVALID_ARGUMENT, "invalid PG page");
    response.Clear(); response.mutable_status();
    response.set_revision(impl_->catalog.revision());
    *response.mutable_space() = state.space();
    if (request.include_inactive()) {
        const auto end = std::min(placement::pg_count, request.start() + limit);
        for (auto id = request.start(); id < end; ++id) *response.add_pgs() = placement::group(state, id);
        if (end < placement::pg_count) response.set_next_start(end);
    } else {
        auto next = placement::next_cursor(state, request.start());
        while (next && *next < placement::pg_count && response.pgs_size() < static_cast<int>(limit)) {
            *response.add_pgs() = placement::group(state, static_cast<std::uint32_t>(*next));
            next = placement::next_cursor(state, *next + 1);
        }
        if (next && *next < placement::pg_count) response.set_next_start(static_cast<std::uint32_t>(*next));
    }
}

void Store::allocate_blobs(const wire::AllocateBlobsRequest& request, wire::AllocateBlobsResponse& response) {
    auto guard = impl_->lock();
    impl_->require_legacy_blob_allocator();
    const auto& state = impl_->find_space(request.name());
    if (state.space().system()) throw Error(wire::INVALID_ARGUMENT, "metaspace is reserved for FHA");
    const auto count = request.count() ? request.count() : 1;
    if (count > 1024) throw Error(wire::INVALID_ARGUMENT, "Blob allocation count must be in 1..1024");
    if (!state.space().bound_pgs()) throw Error(wire::CONFLICT, "space has no bound PGs");
    auto reservation = impl_->prepare_blobs(state, count);
    wire::AllocateBlobsResponse result;
    result.mutable_status();
    result.set_revision(impl_->catalog.revision());
    for (std::uint64_t offset = 1; offset <= count; ++offset) {
        auto* blob = result.add_blobs();
        blob->set_seq_id(reservation.first + offset);
        blob->set_space_id(state.space().id());
        blob->set_start_cursor(placement::initial_cursor(state, reservation.first + offset));
    }
    impl_->commit_blobs(reservation, count);
    response.Swap(&result);
}

void Store::create_blob(const wire::CreateBlobRequest& request, wire::CreateBlobResponse& response) {
    auto guard = impl_->lock();
    impl_->require_legacy_blob_allocator();
    const auto& state = impl_->find_space(request.space());
    if (state.space().system()) throw Error(wire::INVALID_ARGUMENT, "metaspace is reserved for FHA");
    const auto count = request.has_preallocate_chunks() ? request.preallocate_chunks() : 1;
    if (!count || count > 1024) throw Error(wire::INVALID_ARGUMENT, "preallocate_chunks must be in 1..1024");
    if (!state.space().bound_pgs()) throw Error(wire::CONFLICT, "space has no bound PGs");
    auto reservation = impl_->prepare_blobs(state, 1);
    wire::CreateBlobResponse result;
    result.mutable_status();
    result.set_revision(impl_->catalog.revision());
    auto* blob = result.mutable_blob();
    blob->set_seq_id(reservation.first + 1);
    blob->set_space_id(state.space().id());
    blob->set_start_cursor(placement::initial_cursor(state, blob->seq_id()));
    const auto next = impl_->chunk_routes(state, blob->seq_id(), blob->start_cursor(), count, *result.mutable_chunks());
    if (next) result.set_next_cursor(*next);
    // No sequence is consumed on invalid routes; successful replies only use
    // durable sequence ranges. No per-Blob/Chunk manifest is persisted here.
    impl_->commit_blobs(reservation, 1);
    response.Swap(&result);
}

void Store::allocate_chunks(const wire::AllocateChunksRequest& request, wire::AllocateChunksResponse& response) {
    auto guard = impl_->lock();
    impl_->require_legacy_blob_allocator();
    const auto& state = impl_->find_space(request.name());
    if (state.space().system()) throw Error(wire::INVALID_ARGUMENT, "metaspace is reserved for FHA");
    const auto count = request.count() ? request.count() : 1;
    if (count > 1024) throw Error(wire::INVALID_ARGUMENT, "chunk count must be in 1..1024");
    if (!state.space().bound_pgs()) throw Error(wire::CONFLICT, "space has no bound PGs");
    if (!placement::owns_blob(state, request.seq_id())) throw Error(wire::NOT_FOUND, "Blob sequence does not belong to this Space");
    wire::AllocateChunksResponse result;
    result.mutable_status();
    result.set_revision(impl_->catalog.revision());
    const auto start = request.has_start_cursor() ? request.start_cursor() :
        placement::initial_cursor(state, request.seq_id());
    const auto next = impl_->chunk_routes(state, request.seq_id(), start, count, *result.mutable_chunks());
    if (next) result.set_next_cursor(*next);
    response.Swap(&result);
}

void Store::locate_chunk(const wire::LocateChunkRequest& request, wire::LocateChunkResponse& response) const {
    const auto id = placement::decode_id(request.chunk_id());
    auto guard = impl_->lock();
    const auto& state = impl_->find_space(request.name());
    if (state.space().system()) throw Error(wire::INVALID_ARGUMENT, "metaspace is reserved for FHA");
    if (id.space != state.space().id() || !placement::owns_blob(state, id.sequence) || !placement::owns_pg(state, id.pg)) {
        throw Error(wire::NOT_FOUND, "chunk ID does not belong to this space's allocated namespace");
    }
    response.Clear();
    response.mutable_status();
    response.set_revision(impl_->catalog.revision());
    auto* chunk = response.mutable_chunk();
    chunk->set_chunk_id(request.chunk_id());
    *chunk->mutable_space() = state.space();
    *chunk->mutable_pg() = placement::group(state, id.pg);
}

void Store::plan_blob(const std::string& space, std::uint64_t seq_id, std::uint32_t chunk_count,
                      wire::CreateBlobResponse& response, PGSelection selection) const {
    auto guard = impl_->lock();
    const auto& state = impl_->read_space(space);
    if (state.space().system()) throw Error(wire::INVALID_ARGUMENT, "metaspace is reserved for FHA");
    if (!ChunkId::valid_sequence(seq_id)) throw Error(wire::INVALID_ARGUMENT, "invalid Blob sequence");
    if (chunk_count > 1024) throw Error(wire::INVALID_ARGUMENT, "planned chunk count must be in 0..1024");
    if (!state.space().bound_pgs()) throw Error(wire::CONFLICT, "space has no bound PGs");
    wire::CreateBlobResponse result;
    result.mutable_status();
    result.set_revision(impl_->catalog.revision());
    auto* blob = result.mutable_blob();
    blob->set_seq_id(seq_id);
    blob->set_space_id(state.space().id());
    blob->set_space_name(state.space().name());
    *blob->mutable_spec() = state.space().spec();
    auto* shared_picker = selection != PGSelection::Cursor ? &impl_->picker_for(state) : nullptr;
    auto picker = shared_picker ? *shared_picker : FPicker{};
    blob->set_start_cursor(shared_picker ? 0 : placement::initial_cursor(state, seq_id));
    blob->set_chunk_count(chunk_count);
    blob->set_revision(1);
    const std::optional<std::uint64_t> next = chunk_count ?
        impl_->chunk_routes(state, seq_id, blob->start_cursor(), chunk_count, *result.mutable_chunks(), shared_picker ? &picker : nullptr) :
        std::optional<std::uint64_t>{blob->start_cursor()};
    if (shared_picker && chunk_count) blob->set_start_cursor(ChunkId::parse(result.chunks(0).chunk_id()).cursor());
    else if (shared_picker) blob->set_start_cursor(placement::initial_cursor(state, seq_id));
    if (next) { result.set_next_cursor(chunk_count ? *next : blob->start_cursor()); blob->set_next_cursor(result.next_cursor()); }
    response.Swap(&result);
    if (shared_picker) *shared_picker = picker;
}

void Store::plan_blob_chunks(const wire::AllocateChunksRequest& request, std::uint32_t expected_space_id,
                             wire::AllocateChunksResponse& response, PGSelection selection) const {
    auto guard = impl_->lock();
    const auto& state = impl_->read_space(request.name());
    if (state.space().system()) throw Error(wire::INVALID_ARGUMENT, "metaspace is reserved for FHA");
    if (expected_space_id > 255 || !ChunkId::valid_sequence(request.seq_id())) {
        throw Error(wire::INVALID_ARGUMENT, "invalid expected Space ID or Blob sequence");
    }
    if (state.space().id() != expected_space_id) throw Error(wire::CONFLICT, "local Space ID does not match the FHA Blob catalog");
    if (!request.has_start_cursor()) throw Error(wire::INVALID_ARGUMENT, "FHA chunk planning requires an explicit persisted cursor");
    const auto count = request.count() ? request.count() : 1;
    if (count > 1024) throw Error(wire::INVALID_ARGUMENT, "chunk count must be in 1..1024");
    if (!state.space().bound_pgs()) throw Error(wire::CONFLICT, "space has no bound PGs");
    wire::AllocateChunksResponse result;
    result.mutable_status();
    result.set_revision(impl_->catalog.revision());
    auto* shared_picker = selection != PGSelection::Cursor ? &impl_->picker_for(state) : nullptr;
    auto picker = shared_picker ? *shared_picker : FPicker{};
    const auto next = impl_->chunk_routes(state, request.seq_id(), request.start_cursor(), count, *result.mutable_chunks(), shared_picker ? &picker : nullptr);
    if (next) result.set_next_cursor(*next);
    response.Swap(&result);
    if (shared_picker) *shared_picker = picker;
}

void Store::locate_allocated_chunk(const wire::LocateChunkRequest& request, std::uint32_t expected_space_id,
                                  wire::LocateChunkResponse& response) const {
    const auto id = placement::decode_id(request.chunk_id());
    auto guard = impl_->lock();
    const auto& state = impl_->read_space(request.name());
    if (state.space().system()) throw Error(wire::INVALID_ARGUMENT, "metaspace is reserved for FHA");
    if (expected_space_id > 255) throw Error(wire::INVALID_ARGUMENT, "expected Space ID exceeds 8 bits");
    if (state.space().id() != expected_space_id) throw Error(wire::CONFLICT, "local Space ID does not match the FHA Blob catalog");
    if (id.space != state.space().id() || !placement::owns_pg(state, id.pg)) {
        throw Error(wire::NOT_FOUND, "chunk ID does not belong to this Space's bound PGs");
    }
    wire::LocateChunkResponse result;
    result.mutable_status();
    result.set_revision(impl_->catalog.revision());
    auto* chunk = result.mutable_chunk();
    chunk->set_chunk_id(request.chunk_id());
    *chunk->mutable_space() = state.space();
    *chunk->mutable_pg() = placement::group(state, id.pg);
    response.Swap(&result);
}

std::uint64_t Store::legacy_blob_sequence_high_water() const {
    auto guard = impl_->lock();
    impl_->ensure_available();
    return impl_->catalog.reserved_blob_sequence();
}

void Store::enable_fha_blob_catalog() {
    auto guard = impl_->lock();
    if (impl_->fha_blob_catalog) return;
    impl_->ensure_available();
    if (impl_->catalog.reserved_blob_sequence() != 0) {
        throw Error(wire::CONFLICT, "legacy Blob reservations exist; explicit migration is required before enabling FHA Blob metadata");
    }
    if (impl_->fha_blob_catalog) return;
    auto candidate = impl_->catalog;
    candidate.set_fha_blob_catalog(true);
    impl_->publish_catalog(candidate);
    impl_->fha_blob_catalog = true;
}

namespace {
void set_override(wire::SpaceState& state, const wire::PlacementGroup& pg) {
    auto* values = state.mutable_overrides();
    for (auto& value : *values) if (value.id() == pg.id()) { value = pg; return; }
    *values->Add() = pg;
    std::sort(values->begin(), values->end(), [](const auto& a, const auto& b) { return a.id() < b.id(); });
}
}

void Store::list_recoveries(const wire::ListRecoveriesRequest& request, wire::ListRecoveriesResponse& response) const {
    auto guard = impl_->lock(); impl_->ensure_available();
    const auto limit = request.limit() ? request.limit() : 100;
    if (limit > 1000) throw Error(wire::INVALID_ARGUMENT, "recovery page exceeds 1000");
    response.Clear(); response.mutable_status(); response.set_revision(impl_->catalog.revision());
    *response.mutable_failures() = impl_->catalog.failures();
    *response.mutable_volume_failures() = impl_->catalog.volume_failures();
    for (const auto& job : impl_->chunk_repairs) {
        if (request.space_name().empty() || job.space_name() == request.space_name()) *response.add_chunk_repairs() = job;
    }
    for (const auto& job : impl_->catalog.recoveries()) {
        if (job.id() <= request.after_id() || (!request.space_name().empty() && request.space_name() != job.space_name()) ||
            (request.active_only() && job.phase() == wire::RECOVERED)) continue;
        if (response.recoveries_size() == static_cast<int>(limit)) { response.set_next_id(response.recoveries(response.recoveries_size() - 1).id()); break; }
        *response.add_recoveries() = job;
    }
}

std::optional<ScrubPG> Store::next_scrub_pg(std::uint32_t start) const {
    auto guard = impl_->lock(); impl_->ensure_available();
    std::optional<ScrubPG> result;
    for (const auto& state : impl_->catalog.spaces()) {
        const auto next = placement::next_cursor(state, start);
        if (!next || *next >= placement::pg_count || (result && *next >= result->pg.id())) continue;
        result = ScrubPG{state.space().name(), state.space().system(), placement::group(state, *next)};
    }
    return result;
}

void Store::enqueue_chunk_repair(const ScrubPG& scan, const std::string& chunk) {
    auto guard = impl_->lock(); impl_->require_configuration_writer();
    const auto& state = impl_->find_space(scan.space);
    const auto current = placement::group(state, scan.pg.id());
    if (current.recovering() || current.SerializeAsString() != scan.pg.SerializeAsString()) return;
    if (scan.metadata != state.space().system() || (scan.metadata ?
        !metaspace::valid_chunk_id(chunk) || metaspace::pg(chunk) != current.id() :
        !valid_storage_chunk_id(chunk) || ChunkId::parse(chunk).pg() != current.id()))
        throw Error(wire::INVALID_ARGUMENT, "invalid Chunk repair identity");
    for (const auto& job : impl_->chunk_repairs) if (job.space_name() == scan.space && job.chunk_id() == chunk) return;
    if (impl_->chunk_repairs.size() >= 128) throw Error(wire::CONFLICT, "Chunk repair queue is full; retry on next scan");
    if (impl_->chunk_repair_sequence == UINT64_MAX) throw Error(wire::CONFLICT, "Chunk repair sequence exhausted");
    auto* job = &impl_->chunk_repairs.emplace_back(); job->set_id(++impl_->chunk_repair_sequence);
    job->set_space_name(scan.space); *job->mutable_pg() = current; job->set_chunk_id(chunk); job->set_metadata(scan.metadata);
    job->set_updated_unix_ms(wall_milliseconds());
}

std::vector<wire::ChunkRepair> Store::chunk_repairs() const {
    auto guard = impl_->lock(); impl_->ensure_available();
    return impl_->chunk_repairs;
}

bool Store::chunk_repair_current(const wire::ChunkRepair& job) const {
    auto guard = impl_->lock(); impl_->ensure_available();
    for (const auto& state : impl_->catalog.spaces()) if (state.space().name() == job.space_name() && placement::owns_pg(state, job.pg().id())) {
        const auto current = placement::group(state, job.pg().id());
        return !current.recovering() && current.SerializeAsString() == job.pg().SerializeAsString();
    }
    return false;
}

void Store::finish_chunk_repair(std::uint64_t id, const std::optional<std::string>& error) {
    auto guard = impl_->lock(); impl_->require_configuration_writer();
    auto* jobs = &impl_->chunk_repairs;
    const auto found = std::find_if(jobs->begin(), jobs->end(), [&](const auto& job) { return job.id() == id; });
    if (found == jobs->end()) return;
    if (error) {
        const auto message = error->substr(0, 4096);
        if (message == found->error()) return;
        found->set_error(message); found->set_updated_unix_ms(wall_milliseconds());
    } else jobs->erase(found);
}

void Store::retirement_directives(const std::string& server, wire::ServerHeartbeatRequest& request) const {
    auto guard = impl_->lock(); impl_->ensure_available();
    std::map<std::pair<std::uint32_t, std::string>, std::uint64_t> retired;
    for (const auto& job : impl_->catalog.recoveries()) if (job.phase() == wire::RECOVERED) {
        for (const auto& old : job.old_pg().replicas()) if (old.server_id() == server &&
            std::none_of(job.new_pg().replicas().begin(), job.new_pg().replicas().end(), [&](const auto& n) { return n.endpoint() == old.endpoint(); }))
            retired[{job.pg_id(), old.volume_id()}] = job.id();
    }
    if (retired.empty()) return;
    auto& cursor = impl_->retirement_cursors[server]; cursor %= retired.size();
    auto it = retired.begin(); std::advance(it, cursor);
    for (unsigned i = 0; i < std::min<std::size_t>(16, retired.size()); ++i) {
        auto* item = request.add_retired_pgs(); item->set_pg_id(it->first.first); item->set_volume_id(it->first.second); item->set_epoch(it->second);
        if (++it == retired.end()) it = retired.begin();
        cursor = (cursor + 1) % retired.size();
    }
}

wire::RecoveryScheduling Store::recovery_scheduling() const {
    auto guard = impl_->lock(); return impl_->topology.recovery_scheduling();
}

void Store::plan_recoveries(std::uint64_t now, std::uint64_t grace, std::uint32_t scan_limit) {
    if (!grace || !scan_limit || scan_limit > 4096) throw Error(wire::INVALID_ARGUMENT, "invalid recovery scheduler limits");
    auto guard = impl_->lock(); impl_->ensure_available();
    impl_->require_configuration_writer();
    if (impl_->fha_configuration) {
        auto candidate = impl_->catalog;
        auto* failures = candidate.mutable_failures();
        for (const auto& server : impl_->topology.servers()) {
            const auto live = impl_->live_servers.find(server.id());
            if (live == impl_->live_servers.end()) continue;
            auto found = std::find_if(failures->begin(), failures->end(), [&](const auto& f) { return f.server_id() == server.id(); });
            if (live->second.status.error().empty()) {
                if (found != failures->end()) failures->erase(found);
            } else if (found == failures->end()) {
                auto* item = failures->Add(); item->set_server_id(server.id());
                item->set_since_unix_ms(live->second.status.failure_since_unix_ms());
            }
        }
        if (candidate.SerializeAsString() != impl_->catalog.SerializeAsString()) {
            impl_->persist_catalog(candidate); impl_->catalog.Swap(&candidate);
        }
    }
    const RecoveryPolicy policy(impl_->topology.recovery_scheduling());
    if (policy.paused || impl_->catalog.spaces().empty()) return;
    scan_limit = std::min(scan_limit, policy.scan);
    using VolumeKey = std::pair<std::string, std::string>;
    std::map<VolumeKey, std::uint64_t> volume_failures;
    for (const auto& f : impl_->catalog.volume_failures()) volume_failures[{f.server_id(), f.endpoint()}] = f.since_unix_ms();
    const auto previous_failures = volume_failures;
    for (const auto& server : impl_->topology.servers()) {
        const auto live = impl_->live_servers.find(server.id());
        // A restart/unknown observation never proves recovery or permanent loss.
        if (live == impl_->live_servers.end() || !live->second.seen || !live->second.status.error().empty() ||
            Clock::now() - *live->second.seen >= impl_->heartbeat_timeout) continue;
        std::map<std::string, bool> observations;
        const auto observe = [&](const std::string& endpoint, bool healthy) {
            const auto [it, inserted] = observations.emplace(endpoint, healthy);
            if (!inserted) it->second = it->second && healthy;
        };
        if (live->second.status.has_storage_capacity()) observe(server.endpoint(), live->second.status.storage_capacity().healthy());
        for (const auto& disk : server.disks()) if (!disk.data_endpoint().empty()) {
            wire::ReplicaTarget node; node.set_server_id(server.id()); node.set_volume_id(disk.id()); node.set_endpoint(disk.data_endpoint());
            observe(node.endpoint(), impl_->target_healthy(node));
        }
        for (const auto& [endpoint, healthy] : observations) {
            const auto key = std::make_pair(server.id(), endpoint);
            if (healthy) volume_failures.erase(key); else volume_failures.try_emplace(key, now);
        }
    }
    if (previous_failures != volume_failures) {
        auto candidate = impl_->catalog; candidate.clear_volume_failures();
        for (const auto& [key, since] : volume_failures) {
            auto* f = candidate.add_volume_failures(); f->set_server_id(key.first); f->set_endpoint(key.second); f->set_since_unix_ms(since);
        }
        impl_->persist_catalog(candidate); impl_->catalog.Swap(&candidate);
    }
    std::set<std::string> failed;
    for (const auto& failure : impl_->catalog.failures()) {
        const auto configured = find_server(impl_->topology, failure.server_id());
        const auto live = impl_->live_servers.find(failure.server_id());
        if (configured != impl_->topology.mutable_servers()->end() && !configured->disabled() &&
            live != impl_->live_servers.end() && !live->second.status.error().empty() &&
            now >= failure.since_unix_ms() && now - failure.since_unix_ms() >= grace) failed.insert(failure.server_id());
    }
    const bool volume_due = std::any_of(volume_failures.begin(), volume_failures.end(), [&](const auto& entry) {
        return now >= entry.second && now - entry.second >= grace;
    });
    const bool drain_requested = std::any_of(impl_->topology.servers().begin(), impl_->topology.servers().end(), [](const auto& server) {
        return !server.disabled() && std::any_of(server.disks().begin(), server.disks().end(), [](const auto& disk) {
            return disk.disabled() && !disk.data_endpoint().empty();
        });
    });
    // Healthy default operation must retain the old O(servers) no-work path;
    // do not enumerate 256 PGs under the topology lock every second.
    if (failed.empty() && !volume_due && !drain_requested && !policy.balance) return;
    unsigned active = 0;
    for (const auto& job : impl_->catalog.recoveries()) if (job.phase() != wire::RECOVERED) ++active;
    unsigned empty_spaces = 0;
    for (unsigned inspected = 0; inspected < scan_limit && active < policy.active;) {
        impl_->recovery_scan_space %= impl_->catalog.spaces_size();
        const auto space_index = impl_->recovery_scan_space;
        const auto& state = impl_->catalog.spaces(static_cast<int>(space_index));
        const auto next = placement::next_cursor(state, impl_->recovery_scan_pg);
        if (!next || *next >= placement::pg_count) {
            ++impl_->recovery_scan_space; impl_->recovery_scan_pg = 0;
            if (++empty_spaces >= static_cast<unsigned>(impl_->catalog.spaces_size())) break;
            continue;
        }
        empty_spaces = 0; ++inspected;
        const auto pg_id = static_cast<std::uint32_t>(*next); impl_->recovery_scan_pg = pg_id + 1;
        const auto old = placement::group(state, pg_id);
        if (old.recovering()) continue;
        std::vector<unsigned> missing;
        bool survivors_healthy = true, planned = false;
        std::optional<wire::ReplicaTarget> desired;
        for (int i = 0; i < old.replicas_size(); ++i) {
            const auto& node = old.replicas(i);
            bool bad = failed.contains(node.server_id());
            const auto vf = volume_failures.find({node.server_id(), node.endpoint()});
            if (vf != volume_failures.end() && now >= vf->second && now - vf->second >= grace) {
                const auto report = impl_->live_servers.find(node.server_id());
                if (report != impl_->live_servers.end() && report->second.seen && report->second.status.error().empty() &&
                    Clock::now() - *report->second.seen < impl_->heartbeat_timeout && !impl_->target_healthy(node)) bad = true;
            }
            if (bad) { missing.push_back(i); continue; }
            const auto live = impl_->live_servers.find(node.server_id());
            if (!impl_->target_healthy(node) || live == impl_->live_servers.end() || !live->second.status.pg_recovery_capable()) survivors_healthy = false;
        }
        if (!survivors_healthy) continue;
        // A drain/balance moves one healthy Volume at a time. Failed replica
        // repair always takes priority. Existing PG ranges are never remapped.
        if (missing.empty() && !state.space().system()) {
            for (int slot = 0; slot < old.replicas_size() && missing.empty(); ++slot) {
                const auto& node = old.replicas(slot);
                const auto server = find_server(impl_->topology, node.server_id());
                if (server == impl_->topology.mutable_servers()->end()) continue;
                const auto disk = find_disk(*server, node.volume_id());
                const bool draining = disk != server->mutable_disks()->end() && disk->disabled();
                if (!draining && !policy.balance) continue;
                wire::SpaceState choice; *choice.mutable_space() = state.space(); choice.mutable_space()->mutable_spec()->set_replicas(1);
                choice.mutable_space()->mutable_spec()->mutable_placement_policy()->set_mode(wire::PlacementPolicy::SINGLE_DATACENTER);
                auto* range = choice.add_ranges(); range->set_begin(pg_id); range->set_end(pg_id + 1); range->set_algorithm_version(2);
                for (const auto& target : impl_->targets(*server)) *range->add_candidates() = target;
                if (!range->candidates().empty()) {
                    const auto selected = placement::group(choice, pg_id).replicas(0);
                    if (selected.endpoint() != node.endpoint()) { missing.push_back(slot); desired = selected; planned = true; }
                } else if (draining) { missing.push_back(slot); planned = true; }
            }
        }
        if (missing.empty() || (!planned && missing.size() == static_cast<std::size_t>(old.replicas_size()))) continue;
        if (state.space().system() && old.replicas_size() - missing.size() < 3) continue;
        wire::PlacementGroup replacement = old;
        bool found_all = true;
        for (const auto slot : missing) {
            std::optional<wire::ReplicaTarget> best;
            std::uint64_t best_load = UINT64_MAX;
            for (const auto& server : impl_->topology.servers()) {
                if (!impl_->live_servers.contains(server.id()) || !impl_->live_servers.at(server.id()).status.pg_recovery_capable()) continue;
                for (const auto& target : impl_->targets(server)) {
                    if (desired && target.endpoint() != desired->endpoint()) continue;
                    if (target.endpoint() == old.replicas(slot).endpoint()) continue;
                    bool duplicate = false;
                    for (int i = 0; i < replacement.replicas_size(); ++i) if (i != static_cast<int>(slot) && replacement.replicas(i).server_id() == target.server_id()) duplicate = true;
                    if (duplicate) continue;
                    const auto& allowed = state.space().spec().placement_policy().datacenters();
                    if (!allowed.empty() && std::find(allowed.begin(), allowed.end(), target.datacenter()) == allowed.end()) continue;
                    bool capacity = false;
                    for (const auto& report : impl_->live_servers.at(server.id()).status.disks()) {
                        if ((target.volume_id().empty() || report.id() == target.volume_id()) && report.healthy() && report.available_bytes() >= state.space().spec().chunk_size()) capacity = true;
                    }
                    if (!capacity) continue;
                    auto proposed = replacement; *proposed.mutable_replicas(slot) = target;
                    wire::SpaceState check; *check.mutable_space() = state.space();
                    auto* range = check.add_ranges(); range->set_begin(pg_id); range->set_end(pg_id + 1); range->set_algorithm_version(1);
                    *range->mutable_candidates() = proposed.replicas();
                    try { placement::group(check, pg_id); } catch (const Error&) { continue; }
                    std::uint64_t load = 0;
                    for (const auto& job : impl_->catalog.recoveries()) if (job.phase() != wire::RECOVERED) for (const auto& n : job.new_pg().replicas()) if (n.endpoint() == target.endpoint()) ++load;
                    if (!best || load < best_load || (load == best_load && target.endpoint() < best->endpoint())) { best = target; best_load = load; }
                }
            }
            if (!best) { found_all = false; break; }
            *replacement.mutable_replicas(slot) = *best;
        }
        if (!found_all) continue;
        if (impl_->catalog.recovery_sequence() == UINT64_MAX) throw Error(wire::CONFLICT, "recovery epochs exhausted");
        auto candidate = impl_->catalog;
        const auto id = candidate.recovery_sequence() + 1; candidate.set_recovery_sequence(id);
        auto* job = candidate.add_recoveries(); job->set_id(id); job->set_space_name(state.space().name()); job->set_pg_id(pg_id);
        *job->mutable_old_pg() = old; replacement.set_epoch(id); replacement.set_recovering(false); *job->mutable_new_pg() = replacement;
        for (const auto slot : missing) job->add_failed_servers(old.replicas(slot).server_id());
        job->set_updated_unix_ms(now); job->set_started_unix_ms(now); job->set_planned_move(planned);
        auto blocked = old; blocked.set_recovering(true);
        set_override(*candidate.mutable_spaces(static_cast<int>(space_index)), blocked);
        impl_->publish_catalog(candidate); ++active;
        if (planned) break;
    }
}

void Store::advance_recovery(std::uint64_t id, wire::RecoveryPhase expected, wire::RecoveryPhase next,
                             const std::string& cursor, std::uint64_t chunks, std::uint64_t bytes) {
    auto guard = impl_->lock(); impl_->require_configuration_writer();
    auto candidate = impl_->catalog;
    auto found = std::find_if(candidate.mutable_recoveries()->begin(), candidate.mutable_recoveries()->end(), [&](const auto& job) { return job.id() == id; });
    if (found == candidate.mutable_recoveries()->end()) throw Error(wire::NOT_FOUND, "recovery not found");
    if (found->phase() != expected) throw Error(wire::CONFLICT, "recovery phase changed");
    if (next < expected || next > expected + 1 || expected == wire::RECOVERED ||
        (next == expected && expected != wire::SEALING && expected != wire::COPYING && expected != wire::VERIFYING)) throw Error(wire::INVALID_ARGUMENT, "invalid recovery transition");
    if ((next == expected && cursor.empty()) || (next != expected && !cursor.empty())) throw Error(wire::INVALID_ARGUMENT, "cursor must advance within a phase and reset between phases");
    const bool valid_cursor = found->space_name() == metaspace::name ?
        metaspace::valid_chunk_id(cursor) && metaspace::pg(cursor) == found->pg_id() :
        valid_storage_chunk_id(cursor) && ChunkId::parse(cursor).pg() == found->pg_id();
    if (!cursor.empty() && (!valid_cursor || (next == expected && cursor <= found->cursor()))) throw Error(wire::INVALID_ARGUMENT, "invalid recovery progress cursor");
    if (chunks > UINT64_MAX - found->copied_chunks() || bytes > UINT64_MAX - found->copied_bytes()) throw Error(wire::INVALID_ARGUMENT, "recovery counters overflow");
    found->set_phase(next); found->set_cursor(cursor); found->clear_error(); found->set_retry_after_unix_ms(0); found->set_updated_unix_ms(wall_milliseconds());
    found->set_copied_chunks(found->copied_chunks() + chunks); found->set_copied_bytes(found->copied_bytes() + bytes);
    if (next == wire::RECOVERED) {
        for (auto& state : *candidate.mutable_spaces()) if (state.space().name() == found->space_name()) set_override(state, found->new_pg());
        impl_->publish_catalog(candidate);
    } else { impl_->persist_catalog(candidate); impl_->catalog.Swap(&candidate); }
}

void Store::recovery_error(std::uint64_t id, const std::string& error) {
    auto guard = impl_->lock(); impl_->require_configuration_writer();
    auto candidate = impl_->catalog;
    for (auto& job : *candidate.mutable_recoveries()) {
        if (job.id() != id || job.phase() == wire::RECOVERED) continue;
        const auto message = error.substr(0, 4096);
        const RecoveryPolicy policy(impl_->topology.recovery_scheduling());
        job.set_attempts(job.attempts() + 1);
        const auto shift = std::min<std::uint64_t>(job.attempts() - 1, 16);
        const auto delay = std::min<std::uint64_t>(policy.retry_max, static_cast<std::uint64_t>(policy.retry_min) << shift);
        job.set_error(message); job.set_updated_unix_ms(wall_milliseconds());
        job.set_retry_after_unix_ms(job.updated_unix_ms() + delay);
        impl_->persist_catalog(candidate); impl_->catalog.Swap(&candidate); return;
    }
}

void Store::record_heartbeat(const wire::HeartbeatReport& request) {
    auto guard = impl_->lock();
    auto& server = impl_->checked_probe(request.server_id(), request.endpoint(), request.config_revision());
    if (request.ByteSizeLong() > max_config_bytes) throw Error(wire::INVALID_ARGUMENT, "heartbeat exceeds 16 MiB");
    if (request.disks_size() != server.disks_size()) {
        throw Error(wire::INVALID_ARGUMENT, "heartbeat must report every configured disk exactly once");
    }
    Impl::LiveServer next;
    const auto observed_at = wall_milliseconds();
    std::set<std::string> reported;
    for (const auto& report : request.disks()) {
        const auto disk = find_disk(server, report.id());
        if (disk == server.mutable_disks()->end() || report.path() != disk->path() ||
            !reported.insert(report.id()).second || (!report.data_endpoint().empty() && report.data_endpoint() != disk->data_endpoint()) ||
            (report.volume_ready() && (disk->data_endpoint().empty() || report.data_endpoint() != disk->data_endpoint())) || report.error().size() > 4096 ||
            report.available_bytes() > report.free_bytes() || report.free_bytes() > report.total_bytes()) {
            throw Error(wire::INVALID_ARGUMENT, "disk report does not match configured disk or capacity bounds");
        }
        auto* observed = next.status.add_disks();
        *observed = report;
        observed->set_health(report.healthy() ? wire::DISK_HEALTHY : wire::DISK_ERROR);
        observed->set_observed_unix_ms(observed_at);
        if (report.healthy()) observed->clear_error();
    }
    if (request.has_storage_capacity()) {
        if (request.storage_capacity().available_bytes() > request.storage_capacity().total_bytes())
            throw Error(wire::INVALID_ARGUMENT, "invalid storage filesystem capacity");
        *next.status.mutable_storage_capacity() = request.storage_capacity();
    }
    if (!impl_->fha_configuration && std::any_of(impl_->catalog.failures().begin(), impl_->catalog.failures().end(), [&](const auto& f) { return f.server_id() == server.id(); })) {
        auto candidate = impl_->catalog;
        auto* failures = candidate.mutable_failures();
        for (auto it = failures->begin(); it != failures->end();) {
            if (it->server_id() == server.id()) it = failures->erase(it); else ++it;
        }
        impl_->persist_catalog(candidate); impl_->catalog.Swap(&candidate);
    }
    next.status.set_pg_recovery_capable(request.pg_recovery_capable());
    next.status.set_chunk_count(request.chunk_count());
    next.status.set_traffic_bytes_per_second(request.traffic_bytes_per_second());
    next.status.set_applied_config_revision(request.config_revision());
    next.seen = Clock::now();
    next.status.set_server_id(server.id());
    next.status.set_online(true);
    next.status.set_last_heartbeat_unix_ms(observed_at);
    next.status.set_last_probe_unix_ms(observed_at);
    impl_->live_servers.insert_or_assign(server.id(), std::move(next));
}

void Store::record_probe_failure(const std::string& server_id, const std::string& endpoint,
                                 std::uint64_t config_revision, const std::string& error) {
    auto guard = impl_->lock();
    impl_->checked_probe(server_id, endpoint, config_revision);
    Impl::LiveServer next;
    const auto existing = impl_->live_servers.find(server_id);
    if (existing != impl_->live_servers.end()) next = existing->second;
    next.status.set_server_id(server_id);
    const auto now = wall_milliseconds();
    auto failure = std::find_if(impl_->catalog.failures().begin(), impl_->catalog.failures().end(), [&](const auto& f) { return f.server_id() == server_id; });
    std::uint64_t since = now;
    if (failure == impl_->catalog.failures().end() && !impl_->fha_configuration) {
        auto candidate = impl_->catalog; auto* item = candidate.add_failures(); item->set_server_id(server_id); item->set_since_unix_ms(now);
        impl_->persist_catalog(candidate); impl_->catalog.Swap(&candidate);
    } else if (failure != impl_->catalog.failures().end()) since = failure->since_unix_ms();
    else if (!next.status.error().empty() && next.status.failure_since_unix_ms()) since = next.status.failure_since_unix_ms();
    next.status.set_failure_since_unix_ms(since);
    next.status.set_last_probe_unix_ms(now);
    next.status.set_error(error.empty() ? "FServer probe failed" : error.substr(0, 4096));
    impl_->live_servers.insert_or_assign(server_id, std::move(next));
}

} // namespace chunkstore::master
