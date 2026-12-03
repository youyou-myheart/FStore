#include "fmaster/fmaster_metadata_recovery.hpp"
#include "shard/shard_service.hpp"
#include "fha/fha_paxos.hpp"
#include "fha/fha_storage_rpc.hpp"
#include "common/metaspace.hpp"
#include "chunk.pb.h"
#include <brpc/channel.h>
#include <brpc/controller.h>
#include <algorithm>
#include <map>
#include <optional>

namespace chunkstore::master {
namespace meta = ::fstore::fha::v1;
namespace data = ::chunkstore::rpc::v1;
namespace control = ::fstore::fha::control::v1;
namespace {
bool contains(const wire::PlacementGroup& pg, const std::string& id) {
    return std::any_of(pg.replicas().begin(), pg.replicas().end(), [&](const auto& n) { return n.server_id() == id; });
}
struct Recovery {
    Store& store; ShardService& local; const wire::PGRecovery& job;
    std::chrono::milliseconds timeout; std::stop_token stop;
    std::vector<wire::ReplicaTarget> sources, targets;
    template<class Stub, class Request, class Response>
    Response rpc(const std::string& ep, const Request& q,
        void (Stub::*method)(google::protobuf::RpcController*, const Request*, Response*, google::protobuf::Closure*)) {
        if (stop.stop_requested()) throw std::runtime_error("metadata recovery stopping");
        brpc::Channel channel; brpc::ChannelOptions options; options.protocol = brpc::PROTOCOL_BAIDU_STD;
        options.connection_type = brpc::CONNECTION_TYPE_SINGLE; options.max_retry = 0;
        options.connect_timeout_ms = 200; options.timeout_ms = static_cast<int>(timeout.count());
        if (channel.Init(ep.c_str(), &options)) throw std::runtime_error("invalid metadata recovery endpoint");
        Stub stub(&channel); brpc::Controller call; Response r;
        const auto id = call.call_id(); std::stop_callback cancel(stop, [id] { brpc::StartCancel(id); });
        (stub.*method)(&call, &q, &r, nullptr);
        if (call.Failed()) throw std::runtime_error(ep + ": " + call.ErrorText());
        if (!r.has_status() || r.status().code() != 0) throw std::runtime_error(ep + ": " + r.status().message());
        return r;
    }
    meta::InventoryResponse inventory(const wire::ReplicaTarget& node, const std::string& after, unsigned limit = 16) {
        meta::InventoryRequest q; q.set_pg_id(job.pg_id()); q.set_after(after); q.set_limit(limit);
        auto r = rpc(node.endpoint(), q, &meta::MetaChunkService_Stub::Inventory);
        std::string previous = after;
        for (const auto& entry : r.entries()) {
            if (entry.id() <= previous || metaspace::pg(entry.id()) != job.pg_id() || (!entry.retired() && !entry.capacity()) || entry.capacity() > fha::max_chunk_bytes || entry.length() > entry.capacity() || (entry.retired() && entry.paxos()))
                throw std::runtime_error("invalid metadata inventory reply");
            previous = entry.id();
        }
        if (r.more() && r.entries_size() != static_cast<int>(limit)) throw std::runtime_error("short metadata page with continuation");
        return r;
    }
    void fence(const wire::ReplicaTarget& node, unsigned mode) {
        const auto state = inventory(node, "", 1).state();
        if (contains(job.old_pg(), node.server_id()) && state.epoch() != job.old_pg().epoch() &&
            !(mode == 0 && state.epoch() == job.id() && state.token() == job.id() && state.mode() == 0))
            throw std::runtime_error("metadata source has an unexpected epoch");
        if (mode == 4 && state.token() == job.id() && state.mode() == 1) return;
        meta::FenceRequest q; q.set_pg_id(job.pg_id()); q.set_expected_epoch(state.epoch()); q.set_token(job.id()); q.set_mode(mode);
        for (const auto& n : job.new_pg().replicas()) q.add_endpoints(n.endpoint());
        std::map<std::string, std::string> aliases;
        const auto snapshot = store.configuration_snapshot();
        for (const auto& previous : snapshot.catalog().recoveries()) if (previous.pg_id() == job.pg_id() && previous.id() <= job.id()) {
            for (int i = 0; i < previous.old_pg().replicas_size(); ++i) {
                const auto& from = previous.old_pg().replicas(i).endpoint(); const auto& to = previous.new_pg().replicas(i).endpoint();
                if (from == to) continue;
                for (auto& [key, value] : aliases) { (void)key; if (value == from) value = to; }
                aliases[from] = to;
            }
        }
        for (const auto& [from, to] : aliases) { auto* a = q.add_aliases(); a->set_from(from); a->set_to(to); }
        rpc(node.endpoint(), q, &meta::MetaChunkService_Stub::Fence);
    }
    struct Kind { bool root = false, retired = false; bool operator==(const Kind&) const = default; };
    std::map<std::string, Kind> page(const std::string& after, bool fenced) {
        std::map<std::string, Kind> all;
        std::optional<std::string> end;
        for (const auto& node : sources) {
            const auto r = inventory(node, after);
            if (fenced && (r.state().token() != job.id() || r.state().mode() != 1)) throw std::runtime_error("metadata source fence changed");
            if (r.more() && (!end || r.entries().rbegin()->id() < *end)) end = r.entries().rbegin()->id();
            for (const auto& entry : r.entries()) {
                const auto [it, inserted] = all.emplace(entry.id(), Kind{entry.paxos(), entry.retired()});
                if (!inserted && it->second.root != entry.paxos()) throw std::runtime_error("metadata Chunk type differs across replicas");
                it->second.retired = it->second.retired || entry.retired();
            }
        }
        if (end) all.erase(all.upper_bound(*end), all.end());
        return all;
    }
    fha::View read(const wire::ReplicaTarget& node, const std::string& id) {
        const auto state = inventory(node, "", 1).state();
        fha::RpcReplica peer(node.endpoint(), std::min(5000, static_cast<int>(timeout.count())), state.epoch());
        return peer.read(id);
    }
    std::vector<fha::View> copies(const std::string& id) {
        std::vector<fha::View> result;
        for (const auto& node : sources) try { result.push_back(read(node, id)); } catch (const fha::NotFound&) {}
        return result;
    }
    void copy(const wire::ReplicaTarget& source, const wire::ReplicaTarget& target, const std::string& id, bool root) {
        data::RepairRequest q; q.set_chunk_id(id); q.set_destination(target.endpoint()); q.set_priority(data::LOW);
        q.set_metadata(true); q.set_extend_only(true); q.set_terminal_root(root); q.set_recovery_token(job.id());
        rpc(source.endpoint(), q, &data::ChunkService_Stub::RepairChunk);
    }
    void drain() {
        // Server-side draining closes the allocation race with stale FMeta
        // config images, while existing writers can finish ChangeMember.
        for (const auto& node : sources) fence(node, 4);
        for (const auto& node : targets) fence(node, 2);
        control::DrainPGRequest q; q.set_pg_id(job.pg_id()); q.set_recovery_token(job.id());
        for (const auto& old : job.old_pg().replicas()) if (!contains(job.new_pg(), old.server_id())) q.add_failed_endpoints(old.endpoint());
        local.drain_pg(q);
        const auto snapshot = store.configuration_snapshot();
        for (const auto& node : snapshot.topology().fmetas()) {
            try { rpc(node.endpoint(), q, &control::FhaService_Stub::DrainPG); }
            catch (const std::exception&) { if (stop.stop_requested()) throw; }
        }
        // All visible roots must be terminated before fencing append. An
        // unavailable owner leaves a retryable PREPARING job, never a blank voter.
        std::string cursor;
        for (;;) {
            auto entries = page(cursor, false); if (entries.empty()) break;
            for (const auto& [id, kind] : entries) if (kind.root) (void)fha::terminal_root_archive(id, copies(id));
            cursor = entries.rbegin()->first;
        }
        for (const auto& node : sources) fence(node, 1);
        store.advance_recovery(job.id(), job.phase(), wire::SEALING);
    }
    void seal(const std::string& id, bool root) {
        if (root) {
            const auto archive = fha::terminal_root_archive(id, copies(id));
            meta::InstallRootRequest q; q.set_id(id); q.set_capacity(archive.capacity); q.set_data(archive.data); q.set_token(job.id());
            for (const auto& node : sources) rpc(node.endpoint(), q, &meta::MetaChunkService_Stub::InstallRoot);
            return;
        }
        for (const auto& node : sources) {
            try {
                (void)read(node, id);
                meta::CloseRequest q; q.set_id(id); q.set_token(job.id()); rpc(node.endpoint(), q, &meta::MetaChunkService_Stub::CloseJournal);
            } catch (const fha::NotFound&) {}
        }
        std::optional<fha::View> longest; const wire::ReplicaTarget* source = nullptr;
        for (const auto& node : sources) try {
            auto value = read(node, id);
            if (!value.sealed) throw std::runtime_error("metadata journal not sealed");
            if (longest && (value.capacity != longest->capacity || !(value.data.size() >= longest->data.size() ?
                std::string_view(value.data).starts_with(longest->data) : std::string_view(longest->data).starts_with(value.data))))
                throw std::runtime_error("divergent metadata journal prefixes");
            if (!longest || value.data.size() > longest->data.size()) { longest = std::move(value); source = &node; }
        } catch (const fha::NotFound&) {}
        if (!source) throw std::runtime_error("metadata journal disappeared");
        for (const auto& node : sources) if (node.endpoint() != source->endpoint()) copy(*source, node, id, false);
    }
    void run() {
        for (const auto& n : job.new_pg().replicas()) (contains(job.old_pg(), n.server_id()) ? sources : targets).push_back(n);
        if (sources.size() < 3 || targets.empty()) throw std::runtime_error("metadata recovery requires an old quorum and replacement");
        if (job.phase() == wire::PREPARING) { drain(); return; }
        if (job.phase() == wire::ACTIVATING) {
            for (const auto& n : job.new_pg().replicas()) fence(n, 0);
            store.advance_recovery(job.id(), job.phase(), wire::RECOVERED); return;
        }
        const auto entries = page(job.cursor(), true);
        if (entries.empty()) {
            if (job.phase() == wire::VERIFYING) for (const auto& target : targets)
                if (!inventory(target, job.cursor(), 1).entries().empty()) throw std::runtime_error("metadata target contains unexpected extra Chunks");
            store.advance_recovery(job.id(), job.phase(), static_cast<wire::RecoveryPhase>(job.phase() + 1)); return;
        }
        if (job.phase() == wire::VERIFYING) for (const auto& target : targets) {
            std::map<std::string, Kind> actual;
            const auto target_page = inventory(target, job.cursor(), 1000);
            for (const auto& entry : target_page.entries())
                if (entry.id() <= entries.rbegin()->first) actual.emplace(entry.id(), Kind{entry.paxos(), entry.retired()});
            if (actual != entries) throw std::runtime_error("metadata target inventory differs from sources");
        }
        std::uint64_t chunks = 0, bytes = 0;
        for (const auto& [id, kind] : entries) {
            const bool root = kind.root;
            if (kind.retired) {
                meta::RetireRequest q; q.set_space(std::string(metaspace::name)); q.set_chunk_id(id);
                q.set_pg_id(job.pg_id()); q.set_recovery_token(job.id());
                for (const auto& node : job.new_pg().replicas()) rpc(node.endpoint(), q, &meta::MetaChunkService_Stub::RetireJournal);
                continue;
            }
            if (job.phase() == wire::SEALING) seal(id, root);
            else if (job.phase() == wire::COPYING) {
                const auto value = read(sources.front(), id);
                if (!value.sealed) throw std::runtime_error("copy source must be immutable");
                for (const auto& target : targets) { copy(sources.front(), target, id, root); ++chunks; bytes += value.data.size(); }
            } else if (job.phase() == wire::VERIFYING) {
                const auto canonical = read(sources.front(), id);
                for (const auto& n : job.new_pg().replicas()) {
                    const auto value = read(n, id);
                    if (!value.sealed || value.capacity != canonical.capacity || value.data != canonical.data) throw std::runtime_error("metadata PG verification failed");
                }
            } else throw std::runtime_error("invalid metadata recovery phase");
        }
        store.advance_recovery(job.id(), job.phase(), job.phase(), entries.rbegin()->first, chunks, bytes);
    }
};
}
void recover_metadata_pg(Store& store, ShardService& local, const wire::PGRecovery& job, std::chrono::milliseconds timeout, std::stop_token stop) {
    Recovery{store, local, job, timeout, stop, {}, {}}.run();
}
}
