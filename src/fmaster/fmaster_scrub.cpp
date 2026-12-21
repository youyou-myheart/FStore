#include "fmaster/fmaster_scrub.hpp"
#include "chunk.pb.h"
#include "fha_storage.pb.h"
#include "common/chunk_id.hpp"
#include "common/metaspace.hpp"
#include "common/topology/recovery_policy.hpp"
#include "common/rpc/chunk_wire_state.hpp"
#include <brpc/channel.h>
#include <brpc/controller.h>
#include <algorithm>
#include <condition_variable>
#include <cstdio>
#include <map>
#include <climits>
#include <thread>

namespace chunkstore::master {
namespace data = ::chunkstore::rpc::v1;
namespace {
template<class Stub, class Request, class Response>
Response call(const std::string& endpoint, const Request& request,
              void (Stub::*method)(google::protobuf::RpcController*, const Request*, Response*, google::protobuf::Closure*),
              std::stop_token stop, int timeout) {
    if (stop.stop_requested()) throw std::runtime_error("scrubber stopping");
    brpc::Channel channel; brpc::ChannelOptions options;
    options.protocol = brpc::PROTOCOL_BAIDU_STD; options.connection_type = brpc::CONNECTION_TYPE_SINGLE;
    options.max_retry = 0; options.connect_timeout_ms = std::min(1000, timeout); options.timeout_ms = timeout;
    if (channel.Init(endpoint.c_str(), &options)) throw std::runtime_error("invalid scrub endpoint");
    Stub stub(&channel); brpc::Controller controller; Response response;
    const auto id = controller.call_id(); std::stop_callback cancel(stop, [id] { brpc::StartCancel(id); });
    (stub.*method)(&controller, &request, &response, nullptr);
    if (controller.Failed()) throw std::runtime_error(controller.ErrorText());
    if (!response.has_status() || static_cast<int>(response.status().code()) != 0) throw std::runtime_error(response.status().message());
    return response;
}
void validate(const data::PGInventoryResponse& response, const wire::PlacementGroup& pg, bool metadata) {
    if (response.mode() != data::PG_ACTIVE || response.pg_epoch() != pg.epoch())
        throw std::runtime_error("PG is fenced or its epoch changed; defer Chunk repair");
    for (const auto& entry : response.chunks()) {
        // A permanent user tombstone describes absence, not a zero-capacity
        // data file. Keep its validation separate from ordinary replica data.
        const bool invalid_payload = entry.deleted()
            ? (metadata || entry.retired() || entry.length() || entry.capacity())
            : (!entry.has_lengths() || (!entry.retired() && !entry.capacity()) ||
               (entry.retired() && !metadata) || entry.length() > entry.capacity());
        if (invalid_payload ||
            (metadata ? metaspace::pg(entry.chunk_id()) : ChunkId::parse(entry.chunk_id()).pg()) != pg.id())
            throw std::runtime_error("invalid or legacy Chunk inventory");
    }
}
}
struct ChunkScrubber::Impl {
    Store& store;
    std::chrono::milliseconds interval;
    int timeout;
    unsigned pages_per_round;
    struct Observation { std::string value; std::chrono::steady_clock::time_point since; };
    std::map<std::string, Observation> open_observations; // Scanner-owned, bounded hints, not durable authority.
    std::jthread scanner, worker;
    Impl(Store& s, std::chrono::milliseconds tick, std::chrono::milliseconds rpc_timeout, unsigned pages)
        : store(s), interval(tick), timeout(static_cast<int>(rpc_timeout.count())), pages_per_round(pages) {
        if (tick.count() <= 0 || rpc_timeout.count() <= 0 || rpc_timeout.count() > INT_MAX || !pages || pages > 1024)
            throw std::invalid_argument("invalid Chunk scrub limits");
        scanner = std::jthread([this](std::stop_token stop) { scan_loop(stop); });
        worker = std::jthread([this](std::stop_token stop) { repair_loop(stop); });
    }
    void scan_page(const ScrubPG& group, std::string& after, std::stop_token stop) {
        std::vector<data::PGInventoryResponse> pages;
        std::optional<std::string> frontier;
        unsigned reachable = 0;
        for (const auto& replica : group.pg.replicas()) {
            data::PGInventoryRequest request; request.set_pg_id(group.pg.id()); request.set_after_chunk(after);
            request.set_limit(16); request.set_include_lengths(true); request.set_metadata(group.metadata);
            data::PGInventoryResponse page;
            try { page = call(replica.endpoint(), request, &data::ChunkService_Stub::GetPGInventory, stop, std::min(timeout, 1000)); }
            catch (const std::exception&) { pages.emplace_back(); continue; }
            validate(page, group.pg, group.metadata);
            ++reachable;
            auto previous = after;
            for (const auto& entry : page.chunks()) {
                if (entry.chunk_id() <= previous) throw std::runtime_error("nonmonotonic inventory page");
                previous = entry.chunk_id();
            }
            if (page.has_next_chunk()) {
                if (page.next_chunk() <= after || page.next_chunk() < previous) throw std::runtime_error("invalid inventory cursor");
                if (!frontier || page.next_chunk() < *frontier) frontier = page.next_chunk();
            }
            pages.push_back(std::move(page));
        }
        if (reachable < pages.size() / 2 + 1) throw std::runtime_error("inventory quorum unavailable");
        std::map<std::string, std::vector<const data::PGChunkEntry*>> chunks;
        for (std::size_t i = 0; i < pages.size(); ++i) for (const auto& entry : pages[i].chunks()) {
            if (frontier && entry.chunk_id() > *frontier) continue;
            auto& copies = chunks[entry.chunk_id()]; copies.resize(pages.size()); copies[i] = &entry;
        }
        for (const auto& [id, copies] : chunks) {
            const auto* first = *std::find_if(copies.begin(), copies.end(), [](auto p) { return p != nullptr; });
            const bool differs = std::any_of(copies.begin(), copies.end(), [&](auto copy) {
                return !copy || copy->retired() != first->retired() || copy->length() != first->length() || copy->capacity() != first->capacity() ||
                    is_closed(detail::wire_state(*copy)) != is_closed(detail::wire_state(*first));
            });
            const auto key = group.space + "/" + id;
            if (!differs) { open_observations.erase(key); continue; }
            if (group.metadata && std::any_of(copies.begin(), copies.end(), [](auto copy) { return copy && copy->retired(); })) {
                open_observations.erase(key); store.enqueue_chunk_repair(group, id); continue;
            }
            if (group.metadata && std::count_if(copies.begin(), copies.end(), [](auto copy) {
                    return copy && is_closed(detail::wire_state(*copy));
                }) < static_cast<int>(copies.size() / 2 + 1)) {
                // FHA may intentionally keep writing a reduced quorum until
                // its 4 MiB rollover. Only its sealed quorum permits repair.
                open_observations.erase(key); continue;
            }
            const bool open = std::any_of(copies.begin(), copies.end(), [](auto copy) { return copy && !is_closed(detail::wire_state(*copy)); });
            if (open) {
                std::string fingerprint = std::to_string(group.pg.epoch());
                for (auto copy : copies) fingerprint += copy ? "/" + std::to_string(copy->length()) + ":" + std::to_string(copy->capacity()) + ":" + std::to_string(is_closed(detail::wire_state(*copy))) : "/missing";
                const auto now = std::chrono::steady_clock::now();
                auto found = open_observations.find(key);
                if (found == open_observations.end() || found->second.value != fingerprint) {
                    if (open_observations.size() >= 128 && found == open_observations.end()) open_observations.erase(open_observations.begin());
                    open_observations[key] = {std::move(fingerprint), now}; continue;
                }
                if (now - found->second.since < std::chrono::seconds(1)) continue;
            }
            store.enqueue_chunk_repair(group, id);
        }
        after = frontier.value_or("");
    }
    data::PGChunkEntry inspect(const wire::ChunkRepair& job, int node, std::stop_token stop,
                               std::optional<std::uint64_t> digest = {}) {
        data::PGInventoryRequest request; request.set_pg_id(job.pg().id()); request.set_metadata(job.metadata());
        request.set_only_chunk(job.chunk_id()); request.set_include_lengths(true);
        if (digest) request.set_digest_length(*digest);
        auto response = call(job.pg().replicas(node).endpoint(), request, &data::ChunkService_Stub::GetPGInventory, stop,
                             digest ? timeout : std::min(timeout, 1000));
        validate(response, job.pg(), job.metadata());
        if (response.chunks_size() > 1 || (response.chunks_size() && response.chunks(0).chunk_id() != job.chunk_id()))
            throw std::runtime_error("invalid exact Chunk inventory");
        return response.chunks_size() ? response.chunks(0) : data::PGChunkEntry{};
    }
    void repair(const wire::ChunkRepair& job, std::stop_token stop) {
        if (!store.chunk_repair_current(job)) { store.finish_chunk_repair(job.id()); return; }
        std::vector<data::PGChunkEntry> copies;
        std::vector<bool> reachable(job.pg().replicas_size(), false);
        int source = -1, present = 0;
        for (int i = 0; i < job.pg().replicas_size(); ++i) {
            data::PGChunkEntry entry;
            try { entry = inspect(job, i, stop); reachable[i] = true; }
            catch (const std::exception&) {}
            if (!entry.chunk_id().empty()) {
                ++present;
            }
            copies.push_back(std::move(entry));
        }
        if(!job.metadata() && std::any_of(copies.begin(),copies.end(),[](const auto& copy){return copy.deleted();})) {
            data::ChunkRequest request;request.set_chunk_id(job.chunk_id());request.set_permanent(true);
            for(const auto& node:job.pg().replicas()) {
                const auto reply=call(node.endpoint(),request,&data::ChunkService_Stub::DeleteChunk,stop,timeout);
                if(!reply.permanent())throw std::runtime_error("peer does not support durable deletion");
            }
            store.finish_chunk_repair(job.id());return;
        }
        if (job.metadata() && std::any_of(copies.begin(), copies.end(), [](const auto& copy) { return copy.retired(); })) {
            // Retirement follows a committed checkpoint; repair propagates that
            // decision instead of copying an obsolete payload from a lagging voter.
            ::fstore::fha::v1::RetireRequest request; request.set_space(std::string(metaspace::name));
            request.set_chunk_id(job.chunk_id()); request.set_pg_id(job.pg().id()); request.set_pg_epoch(job.pg().epoch());
            for (const auto& node : job.pg().replicas()) call(node.endpoint(), request,
                &::fstore::fha::v1::MetaChunkService_Stub::RetireJournal, stop, timeout);
            store.finish_chunk_repair(job.id()); return;
        }
        if (present < job.pg().replicas_size() / 2 + 1)
            throw std::runtime_error("fewer than quorum surviving Chunk copies; Seal and repair deferred");
        if (job.metadata() && std::count_if(copies.begin(), copies.end(), [](const auto& copy) {
                return !copy.chunk_id().empty() && is_closed(detail::wire_state(copy));
            }) < job.pg().replicas_size() / 2 + 1) {
            // A stale hint cannot force an active FHA writer to roll early.
            store.finish_chunk_repair(job.id()); return;
        }
        if (present == job.pg().replicas_size() && std::all_of(copies.begin(), copies.end(), [&](const auto& copy) {
                return copy.length() == copies.front().length() && copy.capacity() == copies.front().capacity() &&
                    !is_closed(detail::wire_state(copy));
            })) {
            // The normal writer filled the gap before this hint was serviced.
            store.finish_chunk_repair(job.id()); return;
        }
        // Stop writes before choosing the source. Taking the maximum of a live
        // inventory can miss a committed append between observation and Seal.
        for (int i = 0; i < static_cast<int>(copies.size()); ++i) {
            auto& copy = copies[i];
            if (copy.chunk_id().empty()) continue;
            if (!store.configuration_writable() || !store.chunk_repair_current(job)) return;
            if (!is_closed(detail::wire_state(copy))) {
                data::SealChunkRequest request; request.set_chunk_id(job.chunk_id());
                request.set_online_repair(true); request.set_metadata(job.metadata());
                request.set_pg_epoch(job.pg().epoch());
                call(job.pg().replicas(i).endpoint(), request, &data::ChunkService_Stub::SealChunk, stop, timeout);
            }
            copy = inspect(job, i, stop);
            if (copy.chunk_id().empty() || !is_closed(detail::wire_state(copy)))
                throw std::runtime_error("Chunk changed during Seal; rescan before repair");
            if (source < 0 || copy.length() > copies[source].length()) source = i;
        }
        const auto& canonical = copies[source];
        // Longest is usable only when every surviving immutable copy agrees
        // with its prefix. Conflicting data is reported, never majority-guessed.
        std::map<std::uint64_t, std::uint32_t> prefixes;
        for (int i = 0; i < static_cast<int>(copies.size()); ++i) {
            const auto& copy = copies[i];
            if (copy.chunk_id().empty()) continue;
            if (copy.capacity() != canonical.capacity()) throw std::runtime_error("replica capacities disagree");
            const auto checked = inspect(job, i, stop, copy.length());
            if (checked.length() != copy.length() || checked.capacity() != copy.capacity()) throw std::runtime_error("replica changed during scrub");
            if (!prefixes.contains(copy.length())) {
                const auto expected = inspect(job, source, stop, copy.length());
                if (expected.length() != canonical.length()) throw std::runtime_error("repair source changed");
                prefixes[copy.length()] = expected.crc32c();
            }
            if (checked.crc32c() != prefixes.at(copy.length())) throw std::runtime_error("closed replica prefixes disagree; repair blocked");
        }
        for (int i = 0; i < static_cast<int>(copies.size()); ++i) {
            if (!reachable[i]) continue;
            if (!copies[i].chunk_id().empty() && copies[i].length() == canonical.length()) continue;
            if (!store.configuration_writable() || !store.chunk_repair_current(job)) return;
            data::RepairRequest request; request.set_chunk_id(job.chunk_id()); request.set_metadata(job.metadata());
            request.set_extend_only(true); request.set_pg_epoch(job.pg().epoch());
            request.set_destination(job.pg().replicas(i).endpoint()); request.set_priority(data::LOW);
            const auto copied = call(job.pg().replicas(source).endpoint(), request, &data::ChunkService_Stub::RepairChunk, stop, timeout);
            if (copied.length() != canonical.length()) throw std::runtime_error("repair acknowledgement length changed");
        }
        const auto digest = prefixes.at(canonical.length());
        for (int i = 0; i < static_cast<int>(copies.size()); ++i) {
            const auto verified = inspect(job, i, stop, canonical.length());
            if (verified.chunk_id().empty() || verified.length() != canonical.length() || verified.capacity() != canonical.capacity() ||
                !is_closed(detail::wire_state(verified)) || verified.crc32c() != digest) throw std::runtime_error("repaired replica verification failed");
        }
        store.finish_chunk_repair(job.id());
    }
    void scan_loop(std::stop_token stop) {
        std::mutex mutex; std::condition_variable_any timer; std::unique_lock lock(mutex);
        std::uint32_t next = 0; std::optional<ScrubPG> group; std::string after;
        while (!stop.stop_requested()) {
            try {
                const auto settings = store.recovery_scheduling(); const RecoveryPolicy policy(settings);
                const auto pages = settings.has_scrub_pages() ? settings.scrub_pages() : pages_per_round;
                const auto until = std::chrono::steady_clock::now() + std::chrono::milliseconds(policy.round_ms);
                if (!policy.paused && store.configuration_writable()) for (unsigned budget = 0; budget < pages && !stop.stop_requested() && std::chrono::steady_clock::now() < until; ++budget) {
                    if (!group) { group = store.next_scrub_pg(next); if (!group) { next = 0; break; } }
                    next = group->pg.id() + 1;
                    if (group->pg.recovering()) { group.reset(); after.clear(); continue; }
                    // Native EC Spaces store distinct Reed-Solomon shards per replica slot;
                    // identical-replica scrubbing would corrupt shards if it copied slot 0 over another slot.
                    if (!group->metadata && store.space_metadata(group->space).spec().has_ec()) {
                        group.reset(); after.clear(); continue;
                    }
                    scan_page(*group, after, stop);
                    if (after.empty()) group.reset();
                }
            } catch (const std::exception&) {
                // Reachability and changing pages are not proof of missing data.
                // Other PGs still get scanned; retry this PG in the next sweep.
                group.reset(); after.clear();
            }
            timer.wait_for(lock, stop, interval, [] { return false; });
        }
        open_observations.clear();
    }
    void repair_loop(std::stop_token stop) {
        std::mutex mutex; std::condition_variable_any timer; std::unique_lock lock(mutex);
        std::uint64_t cursor = 0;
        while (!stop.stop_requested()) {
            try {
                if (!store.recovery_scheduling().paused() && store.configuration_writable()) {
                    const auto jobs = store.chunk_repairs();
                    auto it = std::find_if(jobs.begin(), jobs.end(), [&](const auto& j) { return j.id() > cursor; });
                    if (it == jobs.end()) it = jobs.begin();
                    if (it != jobs.end()) {
                        cursor = it->id();
                        try { repair(*it, stop); }
                        catch (const std::exception& e) { if (!stop.stop_requested()) store.finish_chunk_repair(it->id(), e.what()); }
                    }
                }
            } catch (const std::exception& e) { if (!stop.stop_requested()) std::fprintf(stderr, "Chunk repair: %s\n", e.what()); }
            timer.wait_for(lock, stop, interval, [] { return false; });
        }
    }
};
ChunkScrubber::ChunkScrubber(Store& store, std::chrono::milliseconds interval, std::chrono::milliseconds timeout, unsigned pages)
    : impl_(std::make_unique<Impl>(store, interval, timeout, pages)) {}
ChunkScrubber::~ChunkScrubber() = default;
}
