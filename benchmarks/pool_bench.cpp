// Real Pool -> FMeta/FHA allocation -> routed FServer writes. Disposable data only.
#include "sdk/fmeta_distributed_client.hpp"
#include "sdk/chunk_client.hpp"
#include "sdk/space_client_validation.hpp"
#include "common/metaspace.hpp"
#include <google/protobuf/util/json_util.h>
#include <algorithm>
#include <array>
#include <atomic>
#include <barrier>
#include <charconv>
#include <chrono>
#include <cstdio>
#include <iostream>
#include <map>
#include <set>
#include <sstream>
#include <thread>

namespace {
using namespace chunkstore;
using Clock = std::chrono::steady_clock;
namespace wire = master::wire;
void require(bool value, const char* message) { if (!value) throw std::runtime_error(message); }
unsigned positive(std::string_view value, unsigned limit) {
    unsigned result = 0; const auto [end, error] = std::from_chars(value.data(), value.data() + value.size(), result);
    if (error != std::errc{} || end != value.data() + value.size() || !result || result > limit) throw std::invalid_argument("invalid benchmark count");
    return result;
}
double micros(Clock::time_point begin) { return std::chrono::duration<double, std::micro>(Clock::now() - begin).count(); }
std::string json(const google::protobuf::Message& value) {
    std::string result; require(google::protobuf::util::MessageToJsonString(value, &result).ok(), "JSON encoding failed"); return result;
}
struct Chunk {
    wire::ChunkRoute route;
    ReplicatedChunkClient* client = nullptr; // Borrowed from the same worker's cache.
    butil::IOBuf payload;
    std::string expected;
};
struct Worker {
    std::vector<Chunk> chunks;
    std::map<std::vector<std::string>, std::unique_ptr<ReplicatedChunkClient>> clients;
    std::map<std::string, std::unique_ptr<ChunkClient>> peers;
    std::array<std::vector<double>, 4> latency;
};
}

int main(int argc, char** argv) try {
    if (argc != 9) throw std::invalid_argument("usage: pool_bench MASTER POOL EXPECTED_SPACE THREADS BLOBS CHUNKS_PER_BLOB APPEND_BYTES UNIQUE_TAG\nCHUNKS_PER_BLOB > 1 exercises CreateBlob plus AllocateChunks; fills every Chunk to its configured capacity and verifies every replica.");
    const unsigned threads = positive(argv[4], 32), blobs = positive(argv[5], 1024), chunks_per_blob = positive(argv[6], 16), bytes = positive(argv[7], 8 * 1024 * 1024);
    require(blobs >= threads && blobs % threads == 0, "BLOBS must be a multiple of THREADS");
    const std::string tag = argv[8];
    require(!tag.empty() && tag.size() < 64 && tag.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-") == tag.npos, "invalid run tag");
    master::Client topology(argv[1]); meta::DistributedClient metadata(argv[1], argv[2]);
    wire::ListPoolsRequest pool_request; pool_request.set_name(argv[2]); const auto pools = topology.list_pools(pool_request);
    require(pools.pools_size() == 1, "Pool does not exist"); const auto pool = pools.pools(0);
    wire::ListSpacesRequest space_request; space_request.set_name(argv[3]); const auto spaces = topology.list_spaces(space_request);
    require(spaces.spaces_size() == 1, "expected Space does not exist"); const auto space = spaces.spaces(0);
    require(pool.space() == space.name() && pool.space_id() == space.id() && !space.system() && space.id() != metaspace::space_id, "Pool references unexpected/system Space");
    const auto capacity = space.spec().chunk_size();
    require(capacity >= bytes && capacity % bytes == 0 && capacity <= 256ULL * 1024 * 1024, "benchmark requires a Chunk <= 256 MiB divisible by APPEND_BYTES");
    const auto total_chunks = std::uint64_t(blobs) * chunks_per_blob;
    require(total_chunks * capacity <= 2ULL * 1024 * 1024 * 1024, "one run is limited to 2 GiB logical data");
    metadata.Refresh(); // Discover routes before timing; connections are reused throughout the run.
    std::barrier boundary(static_cast<std::ptrdiff_t>(threads) + 1);
    std::atomic<bool> failed{false};
    std::vector<std::array<char, 2048>> errors(threads);
    std::vector<const Worker*> borrowed(threads);
    std::array<double, 5> elapsed{};
    std::vector<std::jthread> workers;
    const auto run = [&](unsigned worker_id) {
        // All worker-owned buffers, responses and channels are destroyed here,
        // on their allocating thread, after main has copied the report.
        Worker worker; borrowed[worker_id] = &worker;
        auto validate = [&](const wire::ChunkRoute& route, std::uint64_t sequence) {
            const auto checked = detail::validate_route(route);
            require(checked.id.seq_id == sequence && checked.id.space_id == space.id() && route.space().name() == space.name() &&
                !route.space().system() && route.space().spec().SerializeAsString() == space.spec().SerializeAsString() &&
                !metaspace::contains(checked.id.pg()) && !route.pg().recovering(), "Chunk route has the wrong Space/PG/specification");
            return checked;
        };
        for (unsigned stage = 0; stage < elapsed.size(); ++stage) {
            boundary.arrive_and_wait();
            if (!failed.load()) try {
                if (stage == 0) {
                    worker.chunks.reserve(blobs / threads * chunks_per_blob);
                    worker.latency[2].reserve(blobs / threads * chunks_per_blob * (capacity / bytes));
                    for (unsigned i = worker_id; i < blobs; i += threads) {
                        const auto name = tag + "/blob-" + std::to_string(i);
                        auto begin = Clock::now(); auto created = metadata.create_blob(name, 1, tag + "-create-" + std::to_string(i));
                        worker.latency[0].push_back(micros(begin));
                        require(created.blob().has_pool_id() && created.blob().pool_id() == pool.id() && created.blob().pool_name() == pool.name() &&
                            created.blob().space_id() == space.id() && created.blob().space_name() == space.name(), "Blob Pool/Space mismatch");
                        std::vector<wire::ChunkRoute> routes(created.chunks().begin(), created.chunks().end());
                        if (chunks_per_blob > 1) {
                            begin = Clock::now(); auto more = metadata.allocate_chunks(created.blob().seq_id(), chunks_per_blob - 1, tag + "-extend-" + std::to_string(i));
                            worker.latency[0].push_back(micros(begin));
                            routes.insert(routes.end(), more.chunks().begin(), more.chunks().end());
                        }
                        require(routes.size() == chunks_per_blob, "allocation returned incorrect count");
                        for (auto& route : routes) {
                            const auto checked = validate(route, created.blob().seq_id());
                            auto& client = worker.clients[checked.endpoints];
                            if (!client) { ClientOptions options; options.pg_epoch = route.pg().epoch(); client = std::make_unique<ReplicatedChunkClient>(checked.endpoints, options); }
                            Chunk chunk; chunk.route = std::move(route); chunk.client = client.get();
                            // Per-Chunk binary data, prebuilt outside append timing.
                            chunk.expected.resize(bytes);
                            auto seed = hash_chunk_index(checked.id.index ^ checked.id.seq_id) | 1;
                            for (auto& byte : chunk.expected) { seed ^= seed << 13; seed ^= seed >> 7; seed ^= seed << 17; byte = static_cast<char>(seed); }
                            require(chunk.payload.append(chunk.expected) == 0, "allocate payload");
                            worker.chunks.push_back(std::move(chunk));
                        }
                    }
                } else if (stage == 1) {
                    for (const auto& chunk : worker.chunks) {
                        const auto begin = Clock::now();
                        require(chunk.client->create_chunk(chunk.route.chunk_id(), capacity) == State::Open, "unexpected existing closed Chunk");
                        worker.latency[1].push_back(micros(begin));
                    }
                } else if (stage == 2) {
                    for (const auto& chunk : worker.chunks) for (std::uint64_t offset = 0; offset < capacity; offset += bytes) {
                        const auto begin = Clock::now(); const auto result = chunk.client->append(chunk.route.chunk_id(), offset, chunk.payload, 0);
                        worker.latency[2].push_back(micros(begin));
                        require(result.offset == offset && result.length == bytes, "append acknowledgement offset/length mismatch");
                    }
                } else if (stage == 3) {
                    for (const auto& chunk : worker.chunks) {
                        const auto begin = Clock::now(); require(chunk.client->sync_chunk(chunk.route.chunk_id(), capacity) == capacity, "SyncChunk length mismatch");
                        worker.latency[3].push_back(micros(begin));
                    }
                } else {
                    // All files have been created, written and synced at the
                    // barriers above. Verify each immutable Blob catalog / PG
                    // snapshot once per worker; still read every replica fully.
                    std::map<std::uint64_t, std::set<std::string>> catalogs;
                    std::map<std::uint32_t, wire::PlacementGroup> placements;
                    std::map<std::pair<std::uint32_t, std::string>, std::set<std::string>> inventories;
                    for (const auto& chunk : worker.chunks) {
                        const auto& route = chunk.route; const auto decoded = ChunkId::parse(route.chunk_id());
                        auto [catalog, new_blob] = catalogs.try_emplace(decoded.seq_id);
                        if (new_blob) {
                            validate(metadata.locate_chunk(route.chunk_id()).chunk(), decoded.seq_id);
                            const auto listed = metadata.list_blob_chunks(decoded.seq_id, 100);
                            require(listed.blob().seq_id() == decoded.seq_id && listed.blob().space_id() == space.id() &&
                                listed.blob().has_pool_id() && listed.blob().pool_id() == pool.id() &&
                                listed.blob().chunk_count() == chunks_per_blob && !listed.has_next_after_cursor() &&
                                listed.chunk_ids_size() == static_cast<int>(chunks_per_blob), "Blob catalog identity/count mismatch");
                            catalog->second.insert(listed.chunk_ids().begin(), listed.chunk_ids().end());
                            require(catalog->second.size() == chunks_per_blob, "duplicate ID in Blob catalog");
                        }
                        require(catalog->second.contains(route.chunk_id()), "Chunk missing from Blob catalog");
                        auto [placement, new_pg] = placements.try_emplace(decoded.pg());
                        if (new_pg) {
                            wire::ListPGPoolRequest request; request.set_start(decoded.pg()); request.set_limit(1);
                            const auto ownership = topology.list_pg_pool(request);
                            require(ownership.pgs_size() == 1 && ownership.pgs(0).space_name() == space.name(), "global PG owner differs from Pool route");
                            placement->second = ownership.pgs(0).pg();
                        }
                        require(placement->second.SerializeAsString() == route.pg().SerializeAsString(), "global PG replicas differ from Pool route");
                        for (const auto& target : route.pg().replicas()) {
                            auto& peer = worker.peers[target.endpoint()];
                            if (!peer) { ClientOptions options; options.pg_epoch = route.pg().epoch(); peer = std::make_unique<ChunkClient>(target.endpoint(), options); }
                            auto [inventory, new_inventory] = inventories.try_emplace(std::make_pair(decoded.pg(), target.endpoint()));
                            if (new_inventory) {
                                std::string after;
                                for (;;) {
                                    const auto page = peer->pg_chunks(decoded.pg(), after, 1000);
                                    for (const auto& entry : page.chunks()) inventory->second.insert(entry.chunk_id());
                                    if (!page.has_next_chunk()) break;
                                    require(page.next_chunk() > after, "PG inventory pagination did not advance");
                                    after = page.next_chunk();
                                }
                            }
                            require(inventory->second.contains(route.chunk_id()), "Chunk missing from FServer PG inventory");
                            std::string expected;
                            const std::uint64_t window = std::min<std::uint64_t>(capacity, std::max<std::uint64_t>(1, 1024 * 1024 / bytes) * bytes);
                            for (std::uint64_t size = 0; size < window; size += bytes) expected += chunk.expected;
                            for (std::uint64_t offset = 0; offset < capacity; offset += window) {
                                const auto count = std::min(window, capacity - offset);
                                require(peer->read_chunk(route.chunk_id(), offset, count).to_string() == std::string_view(expected).substr(0, count), "replica read-back mismatch");
                            }
                            try { peer->append(route.chunk_id(), capacity, chunk.payload, 0); throw std::runtime_error("write past capacity succeeded"); }
                            catch (const RemoteChunkError& error) { require(error.code() == rpc::v1::CHUNK_FULL, "unexpected over-capacity error"); }
                        }
                    }
                }
            } catch (const std::exception& error) { std::snprintf(errors[worker_id].data(), errors[worker_id].size(), "worker=%u phase=%u: %s", worker_id, stage, error.what()); failed.store(true); }
              catch (...) { std::snprintf(errors[worker_id].data(), errors[worker_id].size(), "unknown worker error"); failed.store(true); }
            boundary.arrive_and_wait();
        }
        boundary.arrive_and_wait(); // Lend results until main finishes serializing.
    };
    try { for (unsigned i = 0; i < threads; ++i) workers.emplace_back(run, i); }
    catch (...) {
        failed.store(true); std::snprintf(errors[0].data(), errors[0].size(), "could not create benchmark threads");
        for (auto i = workers.size(); i < threads; ++i) boundary.arrive_and_drop();
    }
    for (unsigned stage = 0; stage < elapsed.size(); ++stage) {
        const auto begin = Clock::now(); boundary.arrive_and_wait(); boundary.arrive_and_wait();
        elapsed[stage] = std::chrono::duration<double>(Clock::now() - begin).count();
    }
    std::string report;
    try {
        if (failed.load()) for (const auto& error : errors) if (error[0]) throw std::runtime_error(error.data());
        std::ostringstream output;
        const auto logical = total_chunks * capacity;
        output << "{\"pool\":" << json(pool) << ",\"space\":" << json(space) << ",\"threads\":" << threads
               << ",\"blobs\":" << blobs << ",\"chunks\":" << total_chunks << ",\"append_bytes\":" << bytes
               << ",\"logical_bytes\":" << logical << ",\"replica_bytes\":" << logical * space.spec().replicas()
               << ",\"all_replica_write_ack\":true,\"phases\":[";
        const std::array<const char*, 4> names{"metadata", "create_files", "append", "sync"};
        for (unsigned phase = 0; phase < names.size(); ++phase) {
            std::vector<double> latency;
            for (const auto* worker : borrowed) latency.insert(latency.end(), worker->latency[phase].begin(), worker->latency[phase].end());
            std::sort(latency.begin(), latency.end()); require(!latency.empty(), "no samples");
            if (phase) output << ',';
            output << "{\"name\":\"" << names[phase] << "\",\"seconds\":" << elapsed[phase] << ",\"operations\":" << latency.size()
                   << ",\"ops_per_second\":" << latency.size() / elapsed[phase] << ",\"p50_us\":" << latency[(latency.size() - 1) / 2]
                   << ",\"p99_us\":" << latency[(latency.size() - 1) * 99 / 100] << '}';
        }
        const double durable_seconds = elapsed[0] + elapsed[1] + elapsed[2] + elapsed[3];
        output << "],\"append_mib_per_second\":" << logical / 1048576.0 / elapsed[2]
               << ",\"end_to_end_durable_mib_per_second\":" << logical / 1048576.0 / durable_seconds
               << ",\"verification_seconds\":" << elapsed[4] << ",\"verified_replica_bytes\":" << logical * space.spec().replicas()
               << ",\"routes\":[";
        bool first = true;
        for (const auto* worker : borrowed) for (const auto& chunk : worker->chunks) {
            if (!first) output << ',';
            first = false; output << json(chunk.route);
        }
        output << "]}"; report = output.str();
    } catch (...) { boundary.arrive_and_wait(); workers.clear(); throw; }
    boundary.arrive_and_wait(); workers.clear(); std::cout << report << '\n';
} catch (const std::exception& error) { std::cerr << error.what() << '\n'; return 1; }
