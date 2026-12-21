#include "fmaster/fmaster_recovery.hpp"
#include "fmaster/fmaster_scrub.hpp"
#include "fmaster/fmaster_metadata_recovery.hpp"
#include "common/erasure.hpp"
#include "common/metaspace.hpp"
#include "common/topology/recovery_policy.hpp"
#include "chunk.pb.h"
#include "common/rpc/chunk_wire_state.hpp"
#include <brpc/channel.h>
#include <brpc/controller.h>
#include <butil/crc32c.h>
#include <butil/guid.h>
#include <butil/iobuf.h>
#include <algorithm>
#include <climits>
#include <condition_variable>
#include <cstdio>
#include <cstring>
#include <mutex>
#include <thread>
#include <vector>

namespace chunkstore::master {
namespace data = ::chunkstore::rpc::v1;
namespace {
bool contains(const wire::PlacementGroup& pg, const std::string& id) {
    return std::any_of(pg.replicas().begin(), pg.replicas().end(), [&](const auto& node) { return node.endpoint() == id; });
}
std::uint64_t now_ms() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count();
}
void equal_inventory(const data::PGInventoryResponse& a, const data::PGInventoryResponse& b, bool require_closed = true,
                     bool digest = false, bool match_reason = false) {
    if (a.chunk_count() != b.chunk_count() || a.chunks_size() != b.chunks_size() ||
        a.has_next_chunk() != b.has_next_chunk() || a.next_chunk() != b.next_chunk()) throw std::runtime_error("PG inventories disagree; automatic recovery is blocked");
    for (int i = 0; i < a.chunks_size(); ++i) {
        if (a.chunks(i).chunk_id() != b.chunks(i).chunk_id()) throw std::runtime_error("PG Chunk membership differs between replicas");
        const auto left = detail::wire_state(a.chunks(i)), right = detail::wire_state(b.chunks(i));
        if (require_closed && (!is_closed(left) || !is_closed(right))) throw std::runtime_error("PG contains an unsealed chunk");
        if (match_reason && left != right) throw std::runtime_error("copied chunk close reason differs from source");
        if (digest && (a.chunks(i).length() != b.chunks(i).length() || a.chunks(i).capacity() != b.chunks(i).capacity() ||
                       a.chunks(i).crc32c() != b.chunks(i).crc32c())) throw std::runtime_error("PG chunk contents differ between surviving replicas; recovery is blocked");
    }
}
void equal_ec_inventory(const data::PGInventoryResponse& a, const data::PGInventoryResponse& b,
                        bool require_closed = true) {
    if (a.chunk_count() != b.chunk_count() || a.chunks_size() != b.chunks_size() ||
        a.has_next_chunk() != b.has_next_chunk() || a.next_chunk() != b.next_chunk()) {
        throw std::runtime_error("EC PG inventories disagree; automatic recovery is blocked");
    }
    for (int i = 0; i < a.chunks_size(); ++i) {
        if (a.chunks(i).chunk_id() != b.chunks(i).chunk_id()) {
            throw std::runtime_error("EC PG Chunk membership differs between shards");
        }
        const auto left = detail::wire_state(a.chunks(i)), right = detail::wire_state(b.chunks(i));
        if (require_closed && (!is_closed(left) || !is_closed(right))) {
            throw std::runtime_error("EC PG contains an unsealed shard");
        }
        // Distinct RS shards share identical shard_bytes/capacity but intentionally have different CRC32C.
        if (a.chunks(i).length() != b.chunks(i).length() || a.chunks(i).capacity() != b.chunks(i).capacity()) {
            throw std::runtime_error("EC PG shard dimensions differ between surviving shards; recovery is blocked");
        }
    }
}
}
struct RecoveryMonitor::Impl {
    Store& store;
    ShardService* fha;
    std::chrono::milliseconds grace, interval, timeout;
    unsigned page_chunks = 16;
    std::uint64_t after_job = 0;
    std::jthread thread;
    std::unique_ptr<ChunkScrubber> scrubber;
    Impl(Store& value, std::chrono::milliseconds delay, std::chrono::milliseconds period, std::chrono::milliseconds rpc_timeout,
         std::chrono::milliseconds scrub_interval, unsigned scrub_pages, ShardService* control)
        : store(value), fha(control), grace(delay), interval(period), timeout(rpc_timeout) {
        if (grace.count() <= 0 || interval.count() <= 0 || timeout.count() <= 0 || timeout.count() > INT_MAX) throw std::invalid_argument("invalid recovery timeouts");
        thread = std::jthread([this](std::stop_token stop) { run(stop); });
        scrubber = std::make_unique<ChunkScrubber>(store, scrub_interval, timeout, scrub_pages);
    }
    template<class Request, class Response>
    Response call(const std::string& endpoint, const Request& request,
                  void (data::ChunkService_Stub::*method)(google::protobuf::RpcController*, const Request*, Response*, google::protobuf::Closure*),
                  std::stop_token stop, bool copying = false) {
        if (stop.stop_requested()) throw std::runtime_error("recovery monitor stopping");
        brpc::Channel channel; brpc::ChannelOptions options;
        options.protocol = brpc::PROTOCOL_BAIDU_STD; options.connection_type = brpc::CONNECTION_TYPE_SINGLE;
        options.max_retry = 0; options.connect_timeout_ms = 1000;
        options.timeout_ms = copying ? static_cast<int>(timeout.count()) : std::min(5000, static_cast<int>(timeout.count()));
        if (channel.Init(endpoint.c_str(), &options) != 0) throw std::runtime_error("invalid recovery endpoint");
        data::ChunkService_Stub stub(&channel); brpc::Controller controller; Response response;
        const auto id = controller.call_id(); std::stop_callback cancel(stop, [id] { brpc::StartCancel(id); });
        (stub.*method)(&controller, &request, &response, nullptr);
        if (controller.Failed()) throw std::runtime_error(endpoint + ": " + controller.ErrorText());
        if (!response.has_status() || response.status().code() != data::OK) throw std::runtime_error(endpoint + ": " + response.status().message());
        return response;
    }
    void fence(const wire::PGRecovery& job, const wire::ReplicaTarget& node, data::PGFenceMode mode, std::stop_token stop) {
        data::PGFenceRequest request; request.set_pg_id(job.pg_id()); request.set_recovery_token(job.id());
        request.set_expected_epoch(contains(job.old_pg(), node.endpoint()) ? job.old_pg().epoch() : 0);
        if (mode == data::PG_TARGET) {
            // A spare may have hosted this PG in an earlier, completed recovery.
            data::PGInventoryRequest query; query.set_pg_id(job.pg_id()); query.set_limit(1);
            const auto current = call(node.endpoint(), query, &data::ChunkService_Stub::GetPGInventory, stop);
            request.set_expected_epoch(current.pg_epoch());
        }
        request.set_mode(mode); call(node.endpoint(), request, &data::ChunkService_Stub::FencePG, stop);
    }
    data::PGInventoryResponse inventory(const wire::PGRecovery& job, const wire::ReplicaTarget& node, std::stop_token stop) {
        data::PGInventoryRequest request; request.set_pg_id(job.pg_id()); request.set_after_chunk(job.cursor()); request.set_limit(page_chunks);
        auto result = call(node.endpoint(), request, &data::ChunkService_Stub::GetPGInventory, stop);
        if (result.recovery_token() != job.id() || (result.mode() != data::PG_SOURCE && result.mode() != data::PG_TARGET)) {
            throw std::runtime_error("PG recovery fence changed during transfer");
        }
        return result;
    }
    data::PGInventoryResponse seal(const wire::PGRecovery& job, const wire::ReplicaTarget& node, bool inspect, std::stop_token stop) {
        data::SealPGRequest request; request.set_pg_id(job.pg_id()); request.set_recovery_token(job.id());
        request.set_after_chunk(job.cursor()); request.set_limit(page_chunks); request.set_inspect_only(inspect);
        auto result = call(node.endpoint(), request, &data::ChunkService_Stub::SealPG, stop, true);
        if (result.recovery_token() != job.id() || result.mode() != data::PG_SOURCE) throw std::runtime_error("PG sealing fence changed");
        return result;
    }
    std::vector<std::uint8_t> read_ec_shard_bytes(const std::string& endpoint, const std::string& cid,
                                                  std::uint64_t total_len, std::uint64_t pg_epoch,
                                                  std::stop_token stop) {
        constexpr std::uint64_t kMaxBlock = 8ULL << 20;
        brpc::Channel channel; brpc::ChannelOptions options;
        options.protocol = brpc::PROTOCOL_BAIDU_STD; options.connection_type = brpc::CONNECTION_TYPE_SINGLE;
        options.max_retry = 0; options.connect_timeout_ms = 1000;
        options.timeout_ms = static_cast<int>(timeout.count());
        if (channel.Init(endpoint.c_str(), &options) != 0) throw std::runtime_error("invalid EC source endpoint");
        data::ChunkService_Stub stub(&channel);
        std::vector<std::uint8_t> out(total_len);
        std::uint64_t off = 0;
        while (off < total_len) {
            if (stop.stop_requested()) throw std::runtime_error("recovery monitor stopping");
            const auto take = std::min(kMaxBlock, total_len - off);
            data::ReadRequest req;
            req.set_chunk_id(cid); req.set_offset(off); req.set_length(take); req.set_pg_epoch(pg_epoch);
            data::ReadResponse resp; brpc::Controller ctl;
            const auto call_id = ctl.call_id(); std::stop_callback cancel(stop, [call_id] { brpc::StartCancel(call_id); });
            stub.ReadChunk(&ctl, &req, &resp, nullptr);
            if (ctl.Failed()) throw std::runtime_error(endpoint + ": " + ctl.ErrorText());
            if (!resp.has_status() || resp.status().code() != data::OK) {
                throw std::runtime_error(endpoint + ": " + resp.status().message());
            }
            if (ctl.response_attachment().size() != take) {
                throw std::runtime_error(endpoint + ": short EC shard read");
            }
            ctl.response_attachment().copy_to(out.data() + off, take);
            off += take;
        }
        return out;
    }
    void install_ec_shard(const std::string& endpoint, const std::string& cid,
                          const std::vector<std::uint8_t>& bytes, std::uint64_t capacity,
                          State state, std::uint64_t recovery_token, std::stop_token stop) {
        constexpr std::uint64_t kDefaultBlock = 4ULL << 20;
        brpc::Channel channel; brpc::ChannelOptions options;
        options.protocol = brpc::PROTOCOL_BAIDU_STD; options.connection_type = brpc::CONNECTION_TYPE_SINGLE;
        options.max_retry = 0; options.connect_timeout_ms = 1000;
        options.timeout_ms = static_cast<int>(timeout.count());
        if (channel.Init(endpoint.c_str(), &options) != 0) throw std::runtime_error("invalid EC target endpoint");
        data::ChunkService_Stub stub(&channel);
        data::RepairBlock block;
        block.set_chunk_id(cid);
        block.set_recovery_token(recovery_token);
        block.set_priority(data::NORMAL);
        block.set_transfer_id(butil::GenerateGUID());
        block.set_capacity(capacity);
        block.set_total_length(bytes.size());
        detail::set_wire_state(block, state);

        std::uint64_t offset = 0;
        std::uint64_t block_size = std::min<std::uint64_t>(kDefaultBlock, 64ULL << 10);
        bool contacted = false;
        try {
            do {
                if (stop.stop_requested()) throw std::runtime_error("recovery monitor stopping");
                const auto take = std::min<std::uint64_t>(block_size, static_cast<std::uint64_t>(bytes.size()) - offset);
                block.set_offset(offset);
                block.set_crc32c(take > 0
                    ? butil::crc32c::Extend(0, reinterpret_cast<const char*>(bytes.data() + offset), take)
                    : 0u);
                brpc::Controller ctl;
                if (take > 0) ctl.request_attachment().append(bytes.data() + offset, take);
                data::RepairResponse ack;
                contacted = true;
                const auto call_id = ctl.call_id(); std::stop_callback cancel(stop, [call_id] { brpc::StartCancel(call_id); });
                stub.ReceiveRepairBlock(&ctl, &block, &ack, nullptr);
                if (ctl.Failed()) throw std::runtime_error(endpoint + ": " + ctl.ErrorText());
                if (!ack.has_status() || ack.status().code() != data::OK || ack.length() != offset + take) {
                    throw std::runtime_error(endpoint + ": " + ack.status().message());
                }
                block_size = ack.suggested_block_bytes() ? std::min<std::uint64_t>(kDefaultBlock, ack.suggested_block_bytes())
                                                         : kDefaultBlock;
                offset += take;
            } while (offset < bytes.size());
        } catch (...) {
            if (contacted) {
                brpc::Controller abort_ctl;
                abort_ctl.set_timeout_ms(1000);
                data::RepairResponse ignored;
                block.set_abort(true);
                stub.ReceiveRepairBlock(&abort_ctl, &block, &ignored, nullptr);
            }
            throw;
        }
    }
    void step_ec(const wire::PGRecovery& job, const wire::EcSpec& ec_spec, std::stop_token stop) {
        const unsigned k = ec_spec.data_shards();
        const unsigned m = ec_spec.parity_shards();
        const unsigned total = k + m;
        if (static_cast<unsigned>(job.old_pg().replicas_size()) != total ||
            static_cast<unsigned>(job.new_pg().replicas_size()) != total) {
            throw std::runtime_error("EC PG replica count does not match k+m");
        }
        std::vector<unsigned> source_slots, target_slots;
        for (unsigned slot = 0; slot < total; ++slot) {
            const auto& old_ep = job.old_pg().replicas(static_cast<int>(slot)).endpoint();
            const auto& new_ep = job.new_pg().replicas(static_cast<int>(slot)).endpoint();
            if (old_ep == new_ep) {
                source_slots.push_back(slot);
            } else {
                target_slots.push_back(slot);
                if (job.planned_move()) source_slots.push_back(slot);
            }
        }
        if (source_slots.size() < k || target_slots.empty()) {
            throw std::runtime_error("EC PG recovery requires >= k surviving shards and >= 1 target slot");
        }
        if (job.phase() == wire::PREPARING) {
            for (unsigned slot : source_slots) {
                fence(job, job.old_pg().replicas(static_cast<int>(slot)), data::PG_SOURCE, stop);
            }
            for (unsigned slot : target_slots) {
                fence(job, job.new_pg().replicas(static_cast<int>(slot)), data::PG_TARGET, stop);
            }
            store.advance_recovery(job.id(), job.phase(), wire::SEALING);
        } else if (job.phase() == wire::SEALING) {
            // Seal all surviving shard slots without requiring identical per-shard CRC32C.
            const auto canonical = seal(job, job.old_pg().replicas(static_cast<int>(source_slots.front())), true, stop);
            for (std::size_t i = 1; i < source_slots.size(); ++i) {
                equal_ec_inventory(canonical,
                    seal(job, job.old_pg().replicas(static_cast<int>(source_slots[i])), true, stop), false);
            }
            for (unsigned slot : source_slots) {
                const auto sealed = seal(job, job.old_pg().replicas(static_cast<int>(slot)), false, stop);
                equal_ec_inventory(canonical, sealed, false);
                equal_ec_inventory(sealed, sealed, true);
            }
            store.advance_recovery(job.id(), job.phase(), canonical.has_next_chunk() ? wire::SEALING : wire::COPYING,
                                   canonical.has_next_chunk() ? canonical.next_chunk() : "");
        } else if (job.phase() == wire::COPYING || job.phase() == wire::VERIFYING) {
            auto canonical = inventory(job, job.old_pg().replicas(static_cast<int>(source_slots.front())), stop);
            equal_ec_inventory(canonical, canonical, true);
            for (std::size_t i = 1; i < source_slots.size(); ++i) {
                equal_ec_inventory(canonical,
                    inventory(job, job.old_pg().replicas(static_cast<int>(source_slots[i])), stop), true);
            }
            std::uint64_t chunks = 0, bytes = 0;
            if (job.phase() == wire::COPYING) {
                ec::ReedSolomon rs(k, m);
                for (int ci = 0; ci < canonical.chunks_size(); ++ci) {
                    const auto& entry = canonical.chunks(ci);
                    std::vector<std::vector<std::uint8_t>> shards(total);
                    std::vector<std::uint8_t> present(total, 0);
                    unsigned have = 0;
                    for (unsigned slot : source_slots) {
                        if (have >= k) break;
                        if (stop.stop_requested()) throw std::runtime_error("recovery monitor stopping");
                        const auto& ep = job.old_pg().replicas(static_cast<int>(slot)).endpoint();
                        try {
                            shards[slot] = read_ec_shard_bytes(ep, entry.chunk_id(), entry.length(), job.old_pg().epoch(), stop);
                            present[slot] = 1;
                            ++have;
                        } catch (...) {
                            if (stop.stop_requested()) throw;
                        }
                    }
                    if (have < k) throw std::runtime_error("fewer than k EC shards readable during recovery");
                    rs.reconstruct(shards, present);
                    const auto closed_state = detail::wire_state(entry);
                    for (unsigned slot : target_slots) {
                        const auto& dst_ep = job.new_pg().replicas(static_cast<int>(slot)).endpoint();
                        install_ec_shard(dst_ep, entry.chunk_id(), shards[slot], entry.capacity(),
                                         closed_state, job.id(), stop);
                        ++chunks;
                        bytes += entry.length();
                    }
                }
            } else {
                for (unsigned slot : target_slots) {
                    equal_ec_inventory(canonical,
                        inventory(job, job.new_pg().replicas(static_cast<int>(slot)), stop), true);
                }
            }
            const auto next = canonical.has_next_chunk() ? job.phase() :
                job.phase() == wire::COPYING ? wire::VERIFYING : wire::ACTIVATING;
            store.advance_recovery(job.id(), job.phase(), next,
                                   canonical.has_next_chunk() ? canonical.next_chunk() : "", chunks, bytes);
        } else if (job.phase() == wire::ACTIVATING) {
            for (const auto& node : job.new_pg().replicas()) fence(job, node, data::PG_ACTIVE, stop);
            store.advance_recovery(job.id(), job.phase(), wire::RECOVERED);
        }
    }
    void step(const wire::PGRecovery& job, std::stop_token stop) {
        if (job.space_name() == metaspace::name) {
            if (!fha) throw std::runtime_error("metaspace recovery requires topology FHA");
            recover_metadata_pg(store, *fha, job, timeout, stop); return;
        }
        const auto space = store.space_metadata(job.space_name());
        if (space.spec().has_ec()) {
            step_ec(job, space.spec().ec(), stop);
            return;
        }
        std::vector<wire::ReplicaTarget> sources, targets;
        for (const auto& node : job.new_pg().replicas()) {
            (contains(job.old_pg(), node.endpoint()) ? sources : targets).push_back(node);
        }
        if (job.planned_move()) sources.assign(job.old_pg().replicas().begin(), job.old_pg().replicas().end());
        if (sources.empty() || targets.empty()) throw std::runtime_error("invalid PG recovery membership");
        if (job.phase() == wire::PREPARING) {
            for (const auto& node : sources) fence(job, node, data::PG_SOURCE, stop);
            for (const auto& node : targets) fence(job, node, data::PG_TARGET, stop);
            store.advance_recovery(job.id(), job.phase(), wire::SEALING);
        } else if (job.phase() == wire::SEALING) {
            // All sources have stopped appends and namespace mutations. Compare
            // stable bytes before making an open replica visible as sealed.
            const auto canonical = seal(job, sources.front(), true, stop);
            for (std::size_t i = 1; i < sources.size(); ++i) equal_inventory(canonical, seal(job, sources[i], true, stop), false, true);
            for (const auto& source : sources) {
                const auto sealed = seal(job, source, false, stop);
                equal_inventory(canonical, sealed, false); equal_inventory(sealed, sealed);
            }
            store.advance_recovery(job.id(), job.phase(), canonical.has_next_chunk() ? wire::SEALING : wire::COPYING,
                                   canonical.has_next_chunk() ? canonical.next_chunk() : "");
        } else if (job.phase() == wire::COPYING || job.phase() == wire::VERIFYING) {
            auto canonical = inventory(job, sources.front(), stop);
            equal_inventory(canonical, canonical); // A single surviving source must also be immutable.
            for (std::size_t i = 1; i < sources.size(); ++i) equal_inventory(canonical, inventory(job, sources[i], stop));
            std::uint64_t chunks = 0, bytes = 0;
            for (const auto& target : targets) {
                if (job.phase() == wire::COPYING) {
                    data::RepairPGRequest request; request.set_pg_id(job.pg_id()); request.set_recovery_token(job.id());
                    request.set_destination(target.endpoint()); request.set_after_chunk(job.cursor()); request.set_limit(page_chunks);
                    auto result = call(sources.front().endpoint(), request, &data::ChunkService_Stub::RepairPG, stop, true);
                    if (result.copied_chunks() != static_cast<unsigned>(canonical.chunks_size()) || result.has_next_chunk() != canonical.has_next_chunk() ||
                        result.next_chunk() != canonical.next_chunk()) throw std::runtime_error("invalid PG copy acknowledgement");
                    chunks += result.copied_chunks(); bytes += result.copied_bytes();
                } else equal_inventory(canonical, inventory(job, target, stop), true, false, true);
            }
            const auto next = canonical.has_next_chunk() ? job.phase() :
                job.phase() == wire::COPYING ? wire::VERIFYING : wire::ACTIVATING;
            store.advance_recovery(job.id(), job.phase(), next, canonical.has_next_chunk() ? canonical.next_chunk() : "", chunks, bytes);
        } else if (job.phase() == wire::ACTIVATING) {
            for (const auto& node : job.new_pg().replicas()) fence(job, node, data::PG_ACTIVE, stop);
            store.advance_recovery(job.id(), job.phase(), wire::RECOVERED);
        }
    }
    void run(std::stop_token stop) {
        std::mutex mutex; std::condition_variable_any timer; std::unique_lock lock(mutex);
        while (!stop.stop_requested()) {
            try {
                if (!store.configuration_writable()) {
                    timer.wait_for(lock, stop, interval, [] { return false; });
                    continue;
                }
                const RecoveryPolicy policy(store.recovery_scheduling());
                if (policy.paused) { timer.wait_for(lock, stop, interval, [] { return false; }); continue; }
                page_chunks = policy.page;
                store.plan_recoveries(now_ms(), grace.count(), policy.scan);
                wire::ListRecoveriesRequest request; request.set_active_only(true); request.set_limit(1000);
                wire::ListRecoveriesResponse response; store.list_recoveries(request, response);
                auto* jobs = response.mutable_recoveries();
                const auto pivot = std::upper_bound(jobs->begin(), jobs->end(), after_job, [](auto id, const auto& job) { return id < job.id(); });
                std::rotate(jobs->begin(), pivot, jobs->end());
                const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(policy.round_ms);
                for (const auto& job : *jobs) {
                    if (stop.stop_requested() || !store.configuration_writable() || std::chrono::steady_clock::now() >= deadline) break;
                    after_job = job.id();
                    if (job.retry_after_unix_ms() > now_ms()) continue;
                    try { step(job, stop); }
                    catch (const std::exception& error) { if (!stop.stop_requested()) store.recovery_error(job.id(), error.what()); }
                }
            } catch (const std::exception& error) { std::fprintf(stderr, "FMaster recovery: %s\n", error.what()); }
            timer.wait_for(lock, stop, interval, [] { return false; });
        }
    }
};
RecoveryMonitor::RecoveryMonitor(Store& store, std::chrono::milliseconds grace, std::chrono::milliseconds interval, std::chrono::milliseconds timeout,
                                 std::chrono::milliseconds scrub_interval, unsigned scrub_pages, ShardService* fha)
    : impl_(std::make_unique<Impl>(store, grace, interval, timeout, scrub_interval, scrub_pages, fha)) {}
RecoveryMonitor::~RecoveryMonitor() = default;
}
