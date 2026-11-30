#include "fha_control.hpp"
#include "fha_fsm.hpp"
#include "fha_shard.hpp"
#include "fha_lease.hpp"
#include "fha_storage_rpc.hpp"
#include "chunk_id.hpp"
#include "fmaster_blob.hpp"
#include "fmaster_store.hpp"

#include <brpc/closure_guard.h>
#include <brpc/controller.h>
#include <butil/endpoint.h>
#include <bthread/countdown_event.h>
#include <google/protobuf/text_format.h>

#include <algorithm>
#include <array>
#include <condition_variable>
#include <cstring>
#include <exception>
#include <fstream>
#include <map>
#include <mutex>
#include <optional>
#include <set>
#include <thread>

namespace chunkstore::fha {
namespace control = ::fstore::fha::control::v1;
namespace wire = ::fstore::fha::v1;
namespace master_wire = ::fstore::master::v1;
namespace {
void identifier(const std::string& value) {
    if (value.empty() || value.size() > 128 || value.find_first_not_of(
            "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_.-") != value.npos ||
        value == "." || value == "..") throw std::invalid_argument("invalid FHA identifier");
}
std::string canonical_endpoint(const std::string& value) {
    if (value.empty() || value.size() > 512 || value.find('\0') != value.npos) {
        throw std::invalid_argument("invalid meta endpoint");
    }
    butil::EndPoint endpoint;
    if (butil::str2endpoint(value.c_str(), &endpoint) != 0 && butil::hostname2endpoint(value.c_str(), &endpoint) != 0) {
        throw std::invalid_argument("invalid meta endpoint: " + value);
    }
    if (endpoint.port <= 0 || endpoint.port > 65535) throw std::invalid_argument("invalid meta endpoint port");
    return butil::endpoint2str(endpoint).c_str();
}

void request_identity(std::string_view id) {
    if (id.size() > 128 || id.find_first_not_of(
        "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_.:-") != id.npos) {
        throw std::invalid_argument("Blob request_id must be at most 128 safe ASCII characters");
    }
}

// Constructed on each shard owner. Length prefixes make variable components
// unambiguous; sorting excludes harmless config ordering and node-local options.
std::string catalog_layout(const control::Config& config) {
    std::string result = "fmaster-layout-v1|b=" + std::to_string(config.bucket_count());
    std::vector<std::string> endpoints(config.meta_endpoints().begin(), config.meta_endpoints().end());
    std::sort(endpoints.begin(), endpoints.end());
    for (const auto& endpoint : endpoints) result += "|e=" + std::to_string(endpoint.size()) + ":" + endpoint;
    std::vector<const control::ShardConfig*> shards;
    for (const auto& shard : config.shards()) shards.push_back(&shard);
    std::sort(shards.begin(), shards.end(), [](const auto* a, const auto* b) { return a->id() < b->id(); });
    for (const auto* shard : shards) {
        result += "|s=" + std::to_string(shard->id()) + ":" + std::to_string(shard->root_chunk_id().size()) + ":" + shard->root_chunk_id();
        std::vector<std::pair<std::uint32_t, std::uint32_t>> ranges;
        for (const auto& range : shard->buckets()) ranges.emplace_back(range.begin(), range.end());
        std::sort(ranges.begin(), ranges.end());
        for (const auto& [begin, end] : ranges) result += ":" + std::to_string(begin) + "-" + std::to_string(end);
    }
    return result;
}

template<class Response, class Operation>
void complete(google::protobuf::RpcController* controller, google::protobuf::Closure* done,
              Response* response, Operation operation) {
    brpc::ClosureGuard guard(done);
    const auto* call = static_cast<brpc::Controller*>(controller);
    if (call->request_protocol() != brpc::PROTOCOL_BAIDU_STD) {
        controller->SetFailed("FhaService requires baidu_std");
        return;
    }
    try { operation(); }
    catch (const std::invalid_argument& e) { response->mutable_status()->set_code(wire::INVALID_ARGUMENT); response->mutable_status()->set_message(e.what()); }
    catch (const NotFound& e) { response->mutable_status()->set_code(wire::NOT_FOUND); response->mutable_status()->set_message(e.what()); }
    catch (const std::exception& e) { response->mutable_status()->set_code(wire::UNAVAILABLE); response->mutable_status()->set_message(e.what()); }
}
} // namespace

control::Config load_control_config(const std::filesystem::path& path) {
    if (std::filesystem::file_size(path) > 1024 * 1024) throw std::invalid_argument("FHA config exceeds 1 MiB");
    std::ifstream input(path, std::ios::binary);
    if (!input) throw std::invalid_argument("cannot read FHA config");
    const std::string data((std::istreambuf_iterator<char>(input)), {});
    control::Config config;
    if (!google::protobuf::TextFormat::ParseFromString(data, &config)) throw std::invalid_argument("invalid FHA textproto config");
    identifier(config.node_id());
    if (!config.bucket_count()) throw std::invalid_argument("FHA bucket_count must be positive");
    if (config.meta_endpoints_size() != 5) throw std::invalid_argument("FHA requires exactly five meta endpoints");
    std::set<std::string> endpoints;
    for (auto& endpoint : *config.mutable_meta_endpoints()) {
        endpoint = canonical_endpoint(endpoint);
        if (!endpoints.insert(endpoint).second) throw std::invalid_argument("duplicate meta endpoint");
    }
    if (!config.has_capacity()) config.set_capacity(max_chunk_bytes);
    if (config.capacity() < 1024 || config.capacity() > max_chunk_bytes) throw std::invalid_argument("FHA chunk capacity must be 1024..8388608 bytes");
    if (!config.has_heartbeat_interval_ms()) config.set_heartbeat_interval_ms(100);
    if (!config.has_election_timeout_ms()) config.set_election_timeout_ms(1000);
    if (!config.has_automatic_election()) config.set_automatic_election(true);
    if (!config.has_kv_fsm()) config.set_kv_fsm(true);
    if (!config.heartbeat_interval_ms() || config.heartbeat_interval_ms() > 60000) {
        throw std::invalid_argument("FHA heartbeat interval must be 1..60000 ms");
    }
    if (config.election_timeout_ms() > 3600000 ||
        config.election_timeout_ms() < 3ULL * config.heartbeat_interval_ms()) {
        throw std::invalid_argument("FHA election timeout must cover at least three heartbeats and be at most one hour");
    }
    if (!config.has_rpc_timeout_ms()) {
        config.set_rpc_timeout_ms(config.automatic_election() ? std::min(100u, config.heartbeat_interval_ms()) : 1000);
    }
    if (!config.rpc_timeout_ms() || config.rpc_timeout_ms() > 60000) throw std::invalid_argument("FHA RPC timeout must be 1..60000 ms");
    if (config.automatic_election() && config.rpc_timeout_ms() > config.election_timeout_ms() / 10) {
        throw std::invalid_argument("automatic FHA election requires RPC timeout <= election timeout / 10");
    }
    if (!config.shards_size() || config.shards_size() > 256) throw std::invalid_argument("FHA requires 1..256 local shards");
    std::set<std::uint32_t> ids;
    std::set<std::string> roots;
    std::vector<std::pair<std::uint32_t, std::uint32_t>> ranges;
    for (const auto& shard : config.shards()) {
        identifier(shard.root_chunk_id());
        if (!ids.insert(shard.id()).second || !roots.insert(shard.root_chunk_id()).second) {
            throw std::invalid_argument("duplicate shard ID or Paxos root");
        }
        if (shard.buckets().empty()) throw std::invalid_argument("shard requires bucket ranges");
        for (const auto& range : shard.buckets()) {
            if (range.begin() >= range.end() || range.end() > config.bucket_count()) throw std::invalid_argument("invalid bucket range");
            ranges.emplace_back(range.begin(), range.end());
        }
    }
    std::sort(ranges.begin(), ranges.end());
    std::uint32_t end = 0;
    for (const auto& range : ranges) {
        if (range.first != end) throw std::invalid_argument("bucket mapping has a gap or overlap");
        end = range.second;
    }
    if (end != config.bucket_count()) throw std::invalid_argument("bucket mapping does not cover the configured pool");
    return config;
}

struct ControlService::Impl {
    using Clock = std::chrono::steady_clock;
    struct Diagnostics {
        const Progress* observed = nullptr;
        std::uint64_t elapsed_ms = 0, remaining_ms = 0;
        const char* last_error = "";
        std::uint64_t attempts = 0, successes = 0;
    };
    struct Runtime {
        ProgressLease lease;
        Clock::time_point next_tick;
        std::optional<Clock::time_point> election_due;
        std::optional<Progress> observed;
        // Legacy opaque mode retains recovery for diagnostics on this owner.
        // Typed mode applies recovery inside Shard before becoming leader.
        std::optional<CampaignResult> automatic_recovery;
        std::string last_error;
        std::uint64_t attempts = 0, successes = 0, random;

        Runtime(const control::Config& config, std::uint32_t shard, Clock::time_point now)
            : lease(std::chrono::milliseconds(config.election_timeout_ms()), now),
              next_tick(now + std::chrono::milliseconds(config.heartbeat_interval_ms())), random(14695981039346656037ULL) {
            for (const auto c : config.node_id()) random = (random ^ static_cast<unsigned char>(c)) * 1099511628211ULL;
            random = hash_chunk_index(random ^ shard);
            if (!random) random = 1;
        }
        std::chrono::milliseconds jitter(std::uint32_t interval) {
            random ^= random << 13; random ^= random >> 7; random ^= random << 17;
            return std::chrono::milliseconds(random % (static_cast<std::uint64_t>(interval) + 1));
        }
        void error(const std::exception& e) { last_error.assign(e.what(), std::min<std::size_t>(std::strlen(e.what()), 1023)); }
        void observe(Progress progress, Clock::time_point now) {
            const ProgressPosition position{progress.slot, progress.log_sequence, progress.length};
            if (lease.observe(position, now)) {
                observed = std::move(progress);
                election_due.reset();
                last_error.clear();
            } else if (lease.position() == position && observed && progress.sealed) {
                observed->sealed = true;
            }
        }
        Diagnostics diagnostics(Clock::time_point now) const {
            return {observed ? &*observed : nullptr, static_cast<std::uint64_t>(lease.elapsed(now).count()),
                static_cast<std::uint64_t>(lease.remaining(now).count()), last_error.c_str(), attempts, successes};
        }
    };
    enum class Operation { Bootstrap, Campaign, Status, Append, Checkpoint, Propose, LocalGet, Snapshot,
        CreateBlob, AllocateBlobs, AllocateChunks, GetBlob, ListBlobChunks, LocateChunk };
    struct Job {
        Operation operation;
        std::string_view data;
        std::string_view second_data;
        Job* next = nullptr;
        std::mutex mutex;
        std::condition_variable changed;
        // RPC handlers are bthreads: wait without blocking their OS workers,
        // which must remain available to complete outgoing metadata RPCs.
        bthread::CountdownEvent completed{1}, released{1};
        bool consumed = false;
        wire::Code error = wire::OK;
        master_wire::Code master_error = master_wire::OK;
        std::array<char, 1024> message{};
        const CampaignResult* campaign = nullptr;
        const ShardStatus* status = nullptr;
        const Diagnostics* diagnostics = nullptr;
        const std::string* result_value = nullptr;
        const google::protobuf::Message* blob_request = nullptr;
        const google::protobuf::Message* blob_response = nullptr;
        std::uint64_t lsn = 0;
        explicit Job(Operation op, std::string_view value = {}, std::string_view second_value = {})
            : operation(op), data(value), second_data(second_value) {}
    };
    struct Worker {
        const control::Config& config;
        const control::ShardConfig& spec;
        master::Store* store;
        std::mutex mutex;
        std::condition_variable changed;
        Job* first = nullptr;
        Job* last = nullptr;
        unsigned pending = 0;
        bool stopping = false, started = false;
        std::array<char, 1024> startup_error{};
        std::jthread thread;

        Worker(const control::Config& c, const control::ShardConfig& s, master::Store* attached)
            : config(c), spec(s), store(attached), thread([this] { run(); }) {
            std::unique_lock lock(mutex);
            changed.wait(lock, [&] { return started; });
            if (startup_error[0]) throw std::runtime_error(startup_error.data());
        }
        ~Worker() {
            { std::lock_guard lock(mutex); stopping = true; }
            changed.notify_all();
            if (thread.joinable()) thread.join();
        }
        static void message(std::array<char, 1024>& output, const char* text) noexcept {
            const auto length = std::min(output.size() - 1, std::strlen(text));
            std::memcpy(output.data(), text, length); output[length] = '\0';
        }
        void process(Shard& shard, master::BlobCatalog* catalog, Runtime& runtime, Job& job) {
            // These objects remain on the owner thread. The caller borrows them
            // only until it has copied results into its own RPC response.
            std::optional<CampaignResult> campaign;
            std::optional<ShardStatus> status;
            std::optional<std::string> value;
            std::optional<master_wire::CreateBlobResponse> created_blob;
            std::optional<master_wire::AllocateBlobsResponse> allocated_blobs;
            std::optional<master_wire::AllocateChunksResponse> allocated_chunks;
            std::optional<master_wire::GetBlobResponse> found_blob;
            std::optional<master_wire::ListBlobChunksResponse> listed_chunks;
            std::optional<master_wire::LocateChunkResponse> located_chunk;
            try {
                switch (job.operation) {
                    case Operation::Bootstrap: shard.bootstrap(); status = shard.status(); break;
                    case Operation::Campaign:
                        campaign = shard.campaign(); status = shard.status();
                        runtime.automatic_recovery.reset(); runtime.election_due.reset(); runtime.last_error.clear();
                        runtime.next_tick = Clock::now();
                        break;
                    case Operation::Status: status = shard.status(); break;
                    case Operation::Append: job.lsn = shard.append(job.data); break;
                    case Operation::Checkpoint: shard.checkpoint(job.data); job.lsn = shard.status().last_lsn; break;
                    case Operation::Propose: {
                        const auto command = encode_set(job.data, job.second_data);
                        job.lsn = shard.propose(command);
                        break;
                    }
                    case Operation::LocalGet:
                        value = shard.get(job.data); job.lsn = shard.status().last_applied; break;
                    case Operation::Snapshot:
                        shard.snapshot(); job.lsn = shard.status().last_applied; break;
                    case Operation::CreateBlob:
                        if (!catalog) throw Conflict("FHA Blob catalog requires an attached Store and kv_fsm:true");
                        catalog->create_blob(*static_cast<const master_wire::CreateBlobRequest*>(job.blob_request), created_blob.emplace());
                        job.blob_response = &*created_blob; break;
                    case Operation::AllocateBlobs:
                        if (!catalog) throw Conflict("FHA Blob catalog requires an attached Store and kv_fsm:true");
                        catalog->allocate_blobs(*static_cast<const master_wire::AllocateBlobsRequest*>(job.blob_request), allocated_blobs.emplace());
                        job.blob_response = &*allocated_blobs; break;
                    case Operation::AllocateChunks:
                        if (!catalog) throw Conflict("FHA Blob catalog requires an attached Store and kv_fsm:true");
                        catalog->allocate_chunks(*static_cast<const master_wire::AllocateChunksRequest*>(job.blob_request), allocated_chunks.emplace());
                        job.blob_response = &*allocated_chunks; break;
                    case Operation::GetBlob:
                        if (!catalog) throw Conflict("FHA Blob catalog requires an attached Store and kv_fsm:true");
                        catalog->get_blob(*static_cast<const master_wire::GetBlobRequest*>(job.blob_request), found_blob.emplace());
                        job.blob_response = &*found_blob; break;
                    case Operation::ListBlobChunks:
                        if (!catalog) throw Conflict("FHA Blob catalog requires an attached Store and kv_fsm:true");
                        catalog->list_blob_chunks(*static_cast<const master_wire::ListBlobChunksRequest*>(job.blob_request), listed_chunks.emplace());
                        job.blob_response = &*listed_chunks; break;
                    case Operation::LocateChunk:
                        if (!catalog) throw Conflict("FHA Blob catalog requires an attached Store and kv_fsm:true");
                        catalog->locate_chunk(*static_cast<const master_wire::LocateChunkRequest*>(job.blob_request), located_chunk.emplace());
                        job.blob_response = &*located_chunk; break;
                }
            } catch (const master::Error& e) { job.master_error = e.code(); job.error = wire::UNAVAILABLE; message(job.message, e.what()); }
              catch (const Conflict& e) { job.error = wire::CONFLICT; message(job.message, e.what()); }
              catch (const Corrupt& e) { job.error = wire::CORRUPT; message(job.message, e.what()); }
              catch (const NotFound& e) { job.error = wire::NOT_FOUND; message(job.message, e.what()); }
              catch (const std::invalid_argument& e) { job.error = wire::INVALID_ARGUMENT; message(job.message, e.what()); }
              catch (const std::exception& e) { job.error = wire::UNAVAILABLE; message(job.message, e.what()); }
            if (job.error != wire::OK) runtime.last_error = job.message.data();
            std::unique_lock lock(job.mutex);
            const auto diagnostics = runtime.diagnostics(Clock::now());
            job.campaign = campaign ? &*campaign : nullptr;
            job.status = status ? &*status : nullptr;
            job.diagnostics = &diagnostics;
            job.result_value = value ? &*value : nullptr;
            job.completed.signal();
            job.changed.wait(lock, [&] { return job.consumed; });
        }
        void maintain(Shard& shard, Runtime& runtime) {
            const auto interval = std::chrono::milliseconds(config.heartbeat_interval_ms());
            bool heartbeat_written = false;
            if (shard.status().leader) {
                try {
                    // The quorum-acknowledged write already proves the new
                    // tail. Primaries do not reread root/manifest/log headers.
                    auto progress = shard.heartbeat();
                    runtime.observe(std::move(progress), Clock::now());
                    heartbeat_written = true;
                }
                catch (const std::exception& e) { runtime.error(e); }
            }
            if (!heartbeat_written) {
                try {
                    auto progress = config.kv_fsm() ? shard.catch_up() : shard.observe();
                    if (progress) runtime.observe(std::move(*progress), Clock::now());
                } catch (const std::exception& e) { runtime.error(e); }
            }

            // Network calls can take a material fraction of the timeout. Never
            // make election/renewal decisions using a timestamp from before IO.
            const auto now = Clock::now();
            if (!shard.status().leader && config.automatic_election() && runtime.lease.expired(now)) {
                if (!runtime.election_due) runtime.election_due = now + runtime.jitter(config.heartbeat_interval_ms());
                if (now >= *runtime.election_due) {
                    ++runtime.attempts;
                    try {
                        auto recovery = shard.campaign();
                        if (!config.kv_fsm()) runtime.automatic_recovery = std::move(recovery);
                        else runtime.automatic_recovery.reset();
                        ++runtime.successes;
                        runtime.election_due.reset(); runtime.last_error.clear();
                        if (auto progress = shard.observe()) runtime.observe(std::move(*progress), Clock::now());
                    } catch (const std::exception& e) {
                        runtime.error(e);
                        runtime.election_due = Clock::now() + std::chrono::milliseconds(config.election_timeout_ms()) +
                            runtime.jitter(config.heartbeat_interval_ms());
                    }
                }
            }
            runtime.next_tick = Clock::now() + interval;
        }
        void run() noexcept {
            try {
                std::vector<std::shared_ptr<Replica>> replicas;
                for (const auto& endpoint : config.meta_endpoints()) replicas.push_back(std::make_shared<RpcReplica>(endpoint, config.rpc_timeout_ms()));
                std::unique_ptr<Fsm> fsm;
                if (config.kv_fsm()) fsm = std::make_unique<KvFsm>();
                Shard shard(std::move(replicas), spec.root_chunk_id(), config.node_id(), config.capacity(), std::move(fsm));
                std::unique_ptr<master::BlobCatalog> catalog;
                if (store && config.kv_fsm()) {
                    std::vector<std::pair<std::uint32_t, std::uint32_t>> owned;
                    for (const auto& range : spec.buckets()) owned.emplace_back(range.begin(), range.end());
                    std::sort(owned.begin(), owned.end());
                    catalog = std::make_unique<master::BlobCatalog>(shard, *store, spec.id(), config.bucket_count(),
                        std::move(owned), catalog_layout(config));
                }
                Runtime runtime(config, spec.id(), Clock::now());
                { std::lock_guard lock(mutex); started = true; }
                changed.notify_all();
                for (;;) {
                    Job* job;
                    {
                        std::unique_lock lock(mutex);
                        changed.wait_until(lock, runtime.next_tick, [&] { return stopping || first; });
                        if (!first && stopping) break;
                        if (!stopping && Clock::now() >= runtime.next_tick) {
                            lock.unlock();
                            maintain(shard, runtime);
                            continue;
                        }
                        if (!first) continue;
                        job = first; first = first->next; if (!first) last = nullptr; --pending;
                    }
                    process(shard, catalog.get(), runtime, *job);
                    // All owner-allocated response temporaries are destroyed
                    // before allowing the caller's stack descriptor to exit.
                    job->released.signal();
                }
            } catch (const std::exception& e) {
                std::lock_guard lock(mutex);
                message(startup_error, e.what()); started = true; changed.notify_all();
            }
        }
        void enqueue(Job& job) {
            std::lock_guard lock(mutex);
            if (stopping || pending >= 64) throw Unavailable("FHA shard queue unavailable");
            if (last) last->next = &job; else first = &job;
            last = &job; ++pending;
            changed.notify_one();
        }
    };
    struct Range { std::uint32_t begin, end, shard; };
    const control::Config config;
    master::Store* const store;
    std::map<std::uint32_t, std::unique_ptr<Worker>> workers;
    std::vector<Range> ranges;

    explicit Impl(const std::filesystem::path& path, master::Store* attached) : config(load_control_config(path)), store(attached) {
        if (store && config.kv_fsm()) store->enable_fha_blob_catalog();
        for (const auto& spec : config.shards()) {
            for (const auto& range : spec.buckets()) ranges.push_back({range.begin(), range.end(), spec.id()});
            workers.emplace(spec.id(), std::make_unique<Worker>(config, spec, store));
        }
        std::sort(ranges.begin(), ranges.end(), [](const auto& a, const auto& b) { return a.begin < b.begin; });
    }
    template<class Copy>
    void execute_on_owner(std::uint32_t shard, Job& job, Copy copy) {
        const auto worker = workers.find(shard);
        if (worker == workers.end()) throw NotFound("FHA shard is not configured on this FMaster");
        worker->second->enqueue(job);
        job.completed.wait();
        std::exception_ptr failure;
        try {
            copy(job);
        } catch (...) {
            failure = std::current_exception();
        }
        // An RPC bthread can resume on another OS worker after wait(). Never
        // suspend inside an active C++ catch: its exception stack is OS TLS.
        // Save the exception, leave the catch, release owner allocations, then
        // rethrow on whichever worker resumes this bthread.
        { std::lock_guard lock(job.mutex); job.consumed = true; job.changed.notify_all(); }
        job.released.wait();
        if (failure) std::rethrow_exception(failure);
    }
    template<class Copy>
    void execute(std::uint32_t shard, Job& job, wire::Status* result, Copy copy) {
        execute_on_owner(shard, job, [&](const Job& completed) {
            result->set_code(completed.error);
            if (completed.error != wire::OK) result->set_message(completed.message.data());
            else copy(completed);
        });
    }
    void require_catalog() const {
        if (!store || !config.kv_fsm()) {
            throw master::Error(master_wire::CONFLICT, "FHA Blob catalog requires an attached Store and kv_fsm:true");
        }
    }
    std::uint32_t route_bucket(std::uint32_t bucket) const {
        const auto found = std::upper_bound(ranges.begin(), ranges.end(), bucket,
            [](std::uint32_t value, const auto& range) { return value < range.begin; });
        if (found == ranges.begin() || bucket >= std::prev(found)->end) {
            throw master::Error(master_wire::NOT_FOUND, "Blob bucket is not configured on this FMaster");
        }
        return std::prev(found)->shard;
    }
    std::uint32_t route_sequence(std::uint64_t seq_id) const {
        require_catalog();
        if (!seq_id || seq_id > ChunkId::max_sequence) throw std::invalid_argument("invalid 48-bit Blob sequence");
        return route_bucket(static_cast<std::uint32_t>(hash_chunk_index(seq_id) % config.bucket_count()));
    }
    std::uint32_t select_blob_shard(std::optional<std::uint32_t> specified, std::string_view request_id) {
        require_catalog(); request_identity(request_id);
        if (specified) {
            if (!workers.contains(*specified)) {
                throw master::Error(master_wire::NOT_FOUND, "FHA shard " + std::to_string(*specified) + " is not configured on this FMaster");
            }
            return *specified;
        }
        if (!request_id.empty()) {
            std::uint64_t hash = 14695981039346656037ULL;
            for (const unsigned char byte : request_id) hash = (hash ^ byte) * 1099511628211ULL;
            return route_bucket(static_cast<std::uint32_t>(hash_chunk_index(hash) % config.bucket_count()));
        }
        // These are read-only role probes. Once a shard is selected, an error
        // is returned to the caller; mutations never retry on another shard.
        for (const auto& [id, worker] : workers) {
            (void)worker;
            bool leader = false;
            Job probe(Operation::Status);
            execute_on_owner(id, probe, [&](const Job& completed) {
                if (completed.error != wire::OK) throw master::Error(master_wire::STORAGE_ERROR,
                    "FHA shard " + std::to_string(id) + ": " + completed.message.data());
                leader = completed.status->leader;
            });
            if (leader) return id;
        }
        throw master::Error(master_wire::CONFLICT, "FHA has no local leader among configured Blob shards");
    }
    template<class Response>
    void execute_blob(std::uint32_t shard, Job& job, Response& response) {
        require_catalog();
        const auto prefix = "FHA shard " + std::to_string(shard) + ": ";
        try {
            execute_on_owner(shard, job, [&](const Job& completed) {
                auto code = completed.master_error;
                if (code == master_wire::OK) {
                    switch (completed.error) {
                    case wire::OK: break;
                    case wire::INVALID_ARGUMENT: code = master_wire::INVALID_ARGUMENT; break;
                    case wire::NOT_FOUND: code = master_wire::NOT_FOUND; break;
                    case wire::CONFLICT: code = master_wire::CONFLICT; break;
                    default: code = master_wire::STORAGE_ERROR; break;
                    }
                }
                if (code != master_wire::OK) throw master::Error(code, prefix + completed.message.data());
                if (!completed.blob_response) throw master::Error(master_wire::STORAGE_ERROR, prefix + "missing owner result");
                response.CopyFrom(*static_cast<const Response*>(completed.blob_response));
            });
        } catch (const master::Error&) { throw; }
          catch (const NotFound& error) { throw master::Error(master_wire::NOT_FOUND, prefix + error.what()); }
          catch (const Conflict& error) { throw master::Error(master_wire::CONFLICT, prefix + error.what()); }
          catch (const std::invalid_argument& error) { throw master::Error(master_wire::INVALID_ARGUMENT, prefix + error.what()); }
          catch (const std::exception& error) { throw master::Error(master_wire::STORAGE_ERROR, prefix + error.what()); }
    }
    void copy_status(std::uint32_t id, const ShardStatus& from, const Diagnostics& diagnostics, control::ShardStatus* to) const {
        to->set_shard_id(id); to->set_node_id(config.node_id()); to->set_leader(from.leader);
        to->set_slot(from.slot); to->set_last_lsn(from.last_lsn); to->set_manifest_id(from.manifest_id);
        to->set_last_applied(from.last_applied); to->set_fsm_enabled(from.fsm_enabled);
        to->set_automatic_election(config.automatic_election());
        to->set_heartbeat_interval_ms(config.heartbeat_interval_ms()); to->set_election_timeout_ms(config.election_timeout_ms());
        to->set_time_since_progress_ms(diagnostics.elapsed_ms); to->set_lease_remaining_ms(diagnostics.remaining_ms);
        to->set_last_error(diagnostics.last_error); to->set_automatic_campaign_attempts(diagnostics.attempts);
        to->set_automatic_campaign_successes(diagnostics.successes);
        if (diagnostics.observed) {
            const auto& progress = *diagnostics.observed;
            to->set_has_observed_progress(true); to->set_observed_slot(progress.slot); to->set_observed_manifest_id(progress.manifest_id);
            to->set_observed_log_sequence(progress.log_sequence); to->set_observed_log_id(progress.log_id);
            to->set_observed_log_length(progress.length); to->set_observed_log_sealed(progress.sealed);
        }
    }
};

ControlService::ControlService(const std::filesystem::path& path, master::Store* store) : impl_(std::make_unique<Impl>(path, store)) {}
ControlService::~ControlService() = default;

void ControlService::Bootstrap(google::protobuf::RpcController* controller, const control::ShardRequest* request,
                              control::StatusResponse* response, google::protobuf::Closure* done) {
    complete(controller, done, response, [&] {
        Impl::Job job(Impl::Operation::Bootstrap);
        impl_->execute(request->shard_id(), job, response->mutable_status(), [&](const Impl::Job& completed) {
            impl_->copy_status(request->shard_id(), *completed.status, *completed.diagnostics, response->mutable_shard());
        });
    });
}

void ControlService::Campaign(google::protobuf::RpcController* controller, const control::ShardRequest* request,
                             control::CampaignResponse* response, google::protobuf::Closure* done) {
    complete(controller, done, response, [&] {
        Impl::Job job(Impl::Operation::Campaign);
        impl_->execute(request->shard_id(), job, response->mutable_status(), [&](const Impl::Job& completed) {
            impl_->copy_status(request->shard_id(), *completed.status, *completed.diagnostics, response->mutable_shard());
            const auto& source = completed.campaign->recovery;
            auto* target = response->mutable_recovery();
            target->set_has_checkpoint(source.has_checkpoint); target->set_checkpoint_lsn(source.checkpoint_lsn);
            target->set_checkpoint_data(source.checkpoint_data); target->set_last_lsn(source.last_lsn);
            for (const auto& entry : source.entries) { auto* item = target->add_entries(); item->set_lsn(entry.lsn); item->set_data(entry.data); }
        });
    });
}
void ControlService::Status(google::protobuf::RpcController* controller, const control::ShardRequest* request,
                           control::StatusResponse* response, google::protobuf::Closure* done) {
    complete(controller, done, response, [&] {
        Impl::Job job(Impl::Operation::Status);
        impl_->execute(request->shard_id(), job, response->mutable_status(), [&](const Impl::Job& completed) {
            impl_->copy_status(request->shard_id(), *completed.status, *completed.diagnostics, response->mutable_shard());
        });
    });
}
void ControlService::Propose(google::protobuf::RpcController* controller, const control::ProposeRequest* request,
                            control::DataResponse* response, google::protobuf::Closure* done) {
    complete(controller, done, response, [&] {
        if (std::string_view(request->key()).starts_with("fmaster/")) {
            throw std::invalid_argument("fmaster/ keys are reserved for the FMaster Blob catalog");
        }
        if (request->key().size() > max_chunk_bytes || request->value().size() > max_chunk_bytes - request->key().size()) {
            throw std::invalid_argument("KV payload exceeds 8 MiB");
        }
        // Both spans borrow the RPC request. Encoding and all FSM allocations
        // happen on the shard owner; the caller only copies the resulting LSN.
        Impl::Job job(Impl::Operation::Propose, request->key(), request->value());
        impl_->execute(request->shard_id(), job, response->mutable_status(), [&](const Impl::Job& completed) {
            response->set_lsn(completed.lsn);
        });
    });
}
void ControlService::LocalGet(google::protobuf::RpcController* controller, const control::LocalGetRequest* request,
                             control::LocalGetResponse* response, google::protobuf::Closure* done) {
    complete(controller, done, response, [&] {
        if (request->key().size() > max_chunk_bytes) throw std::invalid_argument("KV key exceeds 8 MiB");
        Impl::Job job(Impl::Operation::LocalGet, request->key());
        impl_->execute(request->shard_id(), job, response->mutable_status(), [&](const Impl::Job& completed) {
            response->set_found(completed.result_value != nullptr);
            if (completed.result_value) response->set_value(*completed.result_value);
            response->set_last_applied(completed.lsn);
        });
    });
}
void ControlService::Snapshot(google::protobuf::RpcController* controller, const control::ShardRequest* request,
                             control::DataResponse* response, google::protobuf::Closure* done) {
    complete(controller, done, response, [&] {
        Impl::Job job(Impl::Operation::Snapshot);
        impl_->execute(request->shard_id(), job, response->mutable_status(), [&](const Impl::Job& completed) {
            response->set_lsn(completed.lsn);
        });
    });
}
void ControlService::Append(google::protobuf::RpcController* controller, const control::DataRequest* request,
                           control::DataResponse* response, google::protobuf::Closure* done) {
    complete(controller, done, response, [&] {
        if (request->data().size() > max_chunk_bytes) throw std::invalid_argument("metadata payload exceeds 8 MiB");
        Impl::Job job(Impl::Operation::Append, request->data());
        impl_->execute(request->shard_id(), job, response->mutable_status(), [&](const Impl::Job& completed) { response->set_lsn(completed.lsn); });
    });
}
void ControlService::Checkpoint(google::protobuf::RpcController* controller, const control::DataRequest* request,
                               control::DataResponse* response, google::protobuf::Closure* done) {
    complete(controller, done, response, [&] {
        if (request->data().size() > max_chunk_bytes) throw std::invalid_argument("checkpoint payload exceeds 8 MiB");
        Impl::Job job(Impl::Operation::Checkpoint, request->data());
        impl_->execute(request->shard_id(), job, response->mutable_status(), [&](const Impl::Job& completed) { response->set_lsn(completed.lsn); });
    });
}
void ControlService::RouteBlob(google::protobuf::RpcController* controller, const control::RouteBlobRequest* request,
                              control::RouteBlobResponse* response, google::protobuf::Closure* done) {
    complete(controller, done, response, [&] {
        if (!request->seq_id() || request->seq_id() > ChunkId::max_sequence) throw std::invalid_argument("invalid 48-bit Blob sequence");
        const auto bucket = static_cast<std::uint32_t>(hash_chunk_index(request->seq_id()) % impl_->config.bucket_count());
        const auto found = std::upper_bound(impl_->ranges.begin(), impl_->ranges.end(), bucket,
            [](std::uint32_t value, const auto& range) { return value < range.begin; });
        if (found == impl_->ranges.begin()) throw NotFound("Blob bucket is not configured");
        const auto& range = *std::prev(found);
        if (bucket >= range.end) throw NotFound("Blob bucket is not configured");
        response->mutable_status(); response->set_seq_id(request->seq_id());
        response->set_bucket(bucket); response->set_shard_id(range.shard);
    });
}

void ControlService::create_blob(const master_wire::CreateBlobRequest& request, master_wire::CreateBlobResponse& response) {
    const auto target = impl_->select_blob_shard(request.has_shard_id() ? std::optional(request.shard_id()) : std::nullopt,
        request.request_id());
    Impl::Job job(Impl::Operation::CreateBlob); job.blob_request = &request;
    impl_->execute_blob(target, job, response);
}
void ControlService::allocate_blobs(const master_wire::AllocateBlobsRequest& request, master_wire::AllocateBlobsResponse& response) {
    const auto target = impl_->select_blob_shard(request.has_shard_id() ? std::optional(request.shard_id()) : std::nullopt,
        request.request_id());
    Impl::Job job(Impl::Operation::AllocateBlobs); job.blob_request = &request;
    impl_->execute_blob(target, job, response);
}
void ControlService::allocate_chunks(const master_wire::AllocateChunksRequest& request, master_wire::AllocateChunksResponse& response) {
    const auto target = impl_->route_sequence(request.seq_id());
    Impl::Job job(Impl::Operation::AllocateChunks); job.blob_request = &request;
    impl_->execute_blob(target, job, response);
}
void ControlService::get_blob(const master_wire::GetBlobRequest& request, master_wire::GetBlobResponse& response) {
    const auto target = impl_->route_sequence(request.seq_id());
    Impl::Job job(Impl::Operation::GetBlob); job.blob_request = &request;
    impl_->execute_blob(target, job, response);
}
void ControlService::list_blob_chunks(const master_wire::ListBlobChunksRequest& request, master_wire::ListBlobChunksResponse& response) {
    const auto target = impl_->route_sequence(request.seq_id());
    Impl::Job job(Impl::Operation::ListBlobChunks); job.blob_request = &request;
    impl_->execute_blob(target, job, response);
}
void ControlService::locate_chunk(const master_wire::LocateChunkRequest& request, master_wire::LocateChunkResponse& response) {
    const auto target = impl_->route_sequence(ChunkId::parse(request.chunk_id()).seq_id);
    Impl::Job job(Impl::Operation::LocateChunk); job.blob_request = &request;
    impl_->execute_blob(target, job, response);
}
} // namespace chunkstore::fha
