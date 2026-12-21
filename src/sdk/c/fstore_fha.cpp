#include "sdk/c/fstore_fha.h"

#include "common/metaspace.hpp"
#include "sdk/fmaster_client.hpp"
#include "fha/fha_instance.hpp"
#include "fha/fha_routing.hpp"
#include "fha/fha_storage_rpc.hpp"

#include <arpa/inet.h>
#include <array>
#include <charconv>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <deque>
#include <exception>
#include <memory>
#include <set>
#include <thread>

using namespace chunkstore;
using namespace std::chrono_literals;

struct fstore_fha_image {
    std::string bytes;
    const fha::SnapshotSink* sink = nullptr; // Non-null during streaming snapshot_to() (no 64 MiB cap).
    bool failed = false;
};

namespace {
constexpr size_t max_legacy_image = 64ULL << 20;
constexpr size_t max_pending = 2048;
struct CallbackError : std::runtime_error { using runtime_error::runtime_error; };

int fail(fstore_error* out, int category, int code, const char* message) noexcept {
    if (out) {
        *out = {};
        out->category = category;
        out->code = code;
        std::snprintf(out->message, sizeof out->message, "%s", message);
    }
    return category;
}

int caught(fstore_error* out) noexcept {
    try { throw; }
    catch (const master::RpcError& e) { return fail(out, FSTORE_TRANSPORT, e.code(), e.what()); }
    catch (const master::RemoteError& e) { return fail(out, FSTORE_REMOTE, FSTORE_FHA_CONFLICT, e.what()); }
    catch (const CallbackError& e) { return fail(out, FSTORE_REMOTE, FSTORE_FHA_FSM_ERROR, e.what()); }
    catch (const fha::Corrupt& e) { return fail(out, FSTORE_REMOTE, FSTORE_FHA_CORRUPT, e.what()); }
    catch (const fha::Conflict& e) { return fail(out, FSTORE_REMOTE, FSTORE_FHA_CONFLICT, e.what()); }
    catch (const ResourceExhausted& e) { return fail(out, FSTORE_BUSY, 0, e.what()); }
    catch (const fha::Unavailable& e) { return fail(out, FSTORE_TRANSPORT, 0, e.what()); }
    catch (const std::invalid_argument& e) { return fail(out, FSTORE_INVALID, 0, e.what()); }
    catch (const std::exception& e) { return fail(out, FSTORE_INTERNAL, 0, e.what()); }
    catch (...) { return fail(out, FSTORE_INTERNAL, 0, "unknown FHA error"); }
}

class Application final : public fha::Fsm {
    const uintptr_t user_;
    const fstore_fha_callback call_;
    uint64_t applied_ = 0;
    bool streaming_restore_ = false;

    void invoke(uint32_t event, uint64_t lsn, fstore_bytes input, fstore_fha_image* image = nullptr) const {
        fstore_error error{};
        if (call_(user_, event, lsn, input, image, &error)) {
            error.message[sizeof error.message - 1] = 0;
            throw CallbackError(error.message[0] ? error.message : "application FSM callback failed");
        }
    }
public:
    explicit Application(const fstore_fha_options& o) : user_(o.user), call_(o.callback) {}
    void enable_streaming_restore() noexcept { streaming_restore_ = true; }

    void validate(std::string_view data) const override {
        invoke(FSTORE_FHA_VALIDATE, 0, {data.data(), data.size()});
    }
    void apply(uint64_t lsn, std::string_view data) override {
        if (lsn != applied_ + 1) throw fha::Corrupt("non-contiguous application LSN");
        invoke(FSTORE_FHA_APPLY, lsn, {data.data(), data.size()});
        applied_ = lsn;
    }
    std::string snapshot() const override {
        fstore_fha_image image;
        invoke(FSTORE_FHA_SNAPSHOT, applied_, {}, &image);
        if (image.failed) throw CallbackError("invalid or oversized application snapshot");
        return std::move(image.bytes);
    }
    // Streams directly into FHA's chunked SnapshotSink without buffering the full
    // image in memory and without the legacy 64 MiB ceiling.
    void snapshot_to(const fha::SnapshotSink& sink) const override {
        fstore_fha_image image;
        image.sink = &sink;
        invoke(FSTORE_FHA_SNAPSHOT, applied_, {}, &image);
        if (image.failed) throw CallbackError("invalid application snapshot");
    }
    void restore_from(uint64_t lsn, uint64_t size, const fha::SnapshotSource& source) override {
        if (streaming_restore_ || size > max_legacy_image) {
            invoke(FSTORE_FHA_RESTORE_BEGIN, lsn, {nullptr, static_cast<size_t>(size)});
            source([&](std::string_view chunk) {
                if (!chunk.empty()) {
                    invoke(FSTORE_FHA_RESTORE_CHUNK, lsn, {chunk.data(), chunk.size()});
                }
            });
            invoke(FSTORE_FHA_RESTORE_END, lsn, {nullptr, 0});
            applied_ = lsn;
            return;
        }
        Fsm::restore_from(lsn, size, source);
    }
    void restore(uint64_t lsn, std::string_view data) override {
        invoke(FSTORE_FHA_RESTORE, lsn, {data.data(), data.size()});
        applied_ = lsn;
    }
    uint64_t last_applied() const override { return applied_; }
};

// Canonical endpoints prevent a single voter counted twice through e.g.
// different textual port representations. Deployment must use distinct FServers.
std::string endpoint(const char* str) {
    if (!str) throw std::invalid_argument("missing FServer endpoint");
    std::string host(str);
    auto colon = host.find(':');
    if (colon == std::string::npos) throw std::invalid_argument("expected FServer IPv4:port");
    unsigned port = 0;
    const auto end = host.data() + host.size();
    const auto result = std::from_chars(host.data() + colon + 1, end, port);
    host.resize(colon);
    in_addr address{};
    if (result.ec != std::errc{} || result.ptr != end || !port || port > 65535 ||
        inet_pton(AF_INET, host.c_str(), &address) != 1 || !address.s_addr)
        throw std::invalid_argument("invalid FServer IPv4:port");
    return host + ":" + std::to_string(port);
}
} // namespace

struct fstore_fha {
    using Clock = fha::ProgressLease::Clock;
    std::thread::id owner = std::this_thread::get_id();
    std::string master_endpoint;
    std::unique_ptr<fha::RoutedStorage> routed;
    Application* app_fsm = nullptr; // Non-owning pointer; owned by instance.
    std::unique_ptr<fha::Instance> instance;
    fha::ProgressLease progress{1000ms, Clock::now()};
    bool auto_elect = false;
    std::chrono::milliseconds jitter{};
    Clock::time_point next_campaign{};
    Clock::time_point next_topology_refresh{};
    uint64_t next_id = 0;
    struct Job { uint64_t id; async::Task<uint64_t> task; };
    std::deque<Job> jobs;

    void observe(const fha::Progress& p) {
        progress.observe({p.slot, p.log_sequence, p.length, p.config_epoch, p.activation_bytes}, Clock::now());
    }

    // Queries FMaster for current metaspace PG routes and updates RoutedStorage
    // so PG migrations and epoch bumps are picked up live without restart.
    void refresh_topology() {
        if (master_endpoint.empty() || !routed) return;
        master::Client mc(master_endpoint, 500, 1000);
        std::vector<fha::StorageRoute> routes;
        std::uint32_t start = metaspace::pg_begin;
        for (;;) {
            master::wire::ListPGsRequest req;
            req.set_name(std::string(metaspace::name));
            req.set_start(start);
            req.set_limit(256);
            const auto resp = mc.list_pgs(req);
            for (const auto& pg : resp.pgs()) {
                if (!metaspace::contains(pg.id()) || pg.replicas_size() != 5) continue;
                fha::StorageRoute sr;
                sr.pg = pg.id();
                sr.epoch = pg.epoch();
                sr.recovering = pg.recovering();
                for (int i = 0; i < 5; ++i) sr.endpoints[static_cast<size_t>(i)] = pg.replicas(i).endpoint();
                routes.push_back(std::move(sr));
            }
            if (!resp.has_next_start() || resp.next_start() <= start) break;
            start = resp.next_start();
        }
        if (!routes.empty()) routed->update(routes);
        next_topology_refresh = Clock::now() + 5000ms;
    }

    void tick() {
        const auto now = Clock::now();
        if (!master_endpoint.empty() && now >= next_topology_refresh) {
            try { refresh_topology(); } catch (...) { next_topology_refresh = now + 5000ms; }
        }
        const auto state = instance->status();
        if (state.leader) {
            observe(instance->renew_lease_if_due(100ms));
            if (state.journal.gc_pending || state.journal.gc_ancestry_pending)
                instance->collect_garbage(1);
            return;
        }
        std::exception_ptr unavailable;
        try {
            if (auto p = instance->catch_up()) observe(*p);
        } catch (const fha::Unavailable&) {
            unavailable = std::current_exception();
        }
        const auto after = Clock::now();
        if (auto_elect && after >= next_campaign && progress.expired(after - jitter) &&
            !instance->status().leader) {
            next_campaign = after + 1000ms + jitter;
            instance->campaign();
        } else if (unavailable) std::rethrow_exception(unavailable);
    }
};

namespace {
fha::Instance& checked(fstore_fha* h) {
    if (!h || h->owner != std::this_thread::get_id())
        throw std::invalid_argument("FHA handle requires its owner thread");
    return *h->instance;
}
}

extern "C" {
int fstore_fha_image_append(fstore_fha_image* image, fstore_bytes part) {
    if (!image) return FSTORE_INVALID;
    if (image->failed || (part.size && !part.data)) {
        image->failed = true;
        return FSTORE_INVALID;
    }
    try {
        if (image->sink) {
            if (part.size) {
                (*image->sink)(std::string_view(static_cast<const char*>(part.data), part.size));
            }
            return FSTORE_OK;
        }
        if (part.size > max_legacy_image - image->bytes.size()) {
            image->failed = true;
            return FSTORE_INVALID;
        }
        if (part.size) image->bytes.append(static_cast<const char*>(part.data), part.size);
        return FSTORE_OK;
    } catch (...) { image->failed = true; return FSTORE_INTERNAL; }
}

int fstore_fha_open(const fstore_fha_options* opt, fstore_fha** out, fstore_error* error) {
    if (out) *out = nullptr;
    try {
        if (!out || !opt || opt->version != FSTORE_FHA_ABI_VERSION || opt->size != sizeof *opt ||
            !opt->group || !opt->node_id || !opt->callback || opt->auto_elect > 1 ||
            opt->timeout_ms > 60000 || (opt->auto_elect && opt->timeout_ms > 100) ||
            !metaspace::valid_name(opt->group) || !metaspace::valid_name(opt->node_id))
            throw std::invalid_argument("invalid FHA group options");
        if (opt->master ? (!*opt->master || opt->shard_id || opt->provision > 1) :
            (!opt->shard_id || opt->shard_id > ChunkId::max_shard || opt->provision))
            throw std::invalid_argument("specify either Master or a standalone Shard ID");
        std::string root;
        std::set<std::string> unique;
        std::array<std::string, 5> addresses;
        for (size_t i = 0; i < addresses.size(); ++i) {
            addresses[i] = endpoint(opt->voters[i]);
            if (!unique.insert(addresses[i]).second) throw std::invalid_argument("duplicate FHA voter");
        }
        if (opt->master) {
            master::wire::ResolveFHARequest r;
            r.set_name(opt->group); r.set_create(opt->provision);
            for (const auto& voter : addresses) r.add_voters(voter);
            const auto result = master::Client(opt->master).resolve_fha(r);
            if (!result.shard_id() || result.root_chunk_id() != metaspace::root(result.shard_id()))
                throw fha::Corrupt("invalid managed FHA Root");
            root = result.root_chunk_id();
        } else root = metaspace::root(opt->shard_id);

        auto h = std::make_unique<fstore_fha>();
        h->auto_elect = opt->auto_elect;
        h->jitter = std::chrono::milliseconds(std::hash<std::string_view>{}(opt->node_id) % 200);
        if (opt->master) h->master_endpoint = opt->master;

        const int timeout_ms = opt->timeout_ms ? static_cast<int>(opt->timeout_ms) : 100;
        h->routed = std::make_unique<fha::RoutedStorage>(addresses, timeout_ms);
        if (!h->master_endpoint.empty()) {
            try { h->refresh_topology(); } catch (...) {}
        }

        std::vector<std::shared_ptr<fha::Replica>> replicas;
        replicas.reserve(5);
        for (const auto& addr : addresses) replicas.push_back(h->routed->voter(addr));

        auto fsm = std::make_unique<Application>(*opt);
        h->app_fsm = fsm.get();
        h->instance = std::make_unique<fha::Instance>(std::move(replicas), root, opt->node_id,
            fha::max_chunk_bytes, std::move(fsm));
        std::vector<std::shared_ptr<fha::Replica>> journals;
        journals.reserve(5);
        for (unsigned pos = 0; pos < 5; ++pos) journals.push_back(h->routed->journal(pos));
        h->instance->configure_journals(std::move(journals));
        auto* routed_ptr = h->routed.get();
        h->instance->configure_membership(addresses, [routed_ptr](const std::string& voter) {
            return routed_ptr->voter(voter);
        });
        *out = h.release();
        return FSTORE_OK;
    } catch (...) { return caught(error); }
}

int fstore_fha_enable_streaming_restore(fstore_fha* h, fstore_error* error) {
    try {
        checked(h);
        if (h->app_fsm) h->app_fsm->enable_streaming_restore();
        return FSTORE_OK;
    } catch (...) { return caught(error); }
}

int fstore_fha_change_member(fstore_fha* h, const fstore_fha_member_change* req, fstore_error* error) {
    try {
        auto& db = checked(h);
        if (!req || !req->change_id || !*req->change_id)
            throw std::invalid_argument("invalid FHA membership change request");
        if (!h->jobs.empty()) return fail(error, FSTORE_BUSY, 0, "drain proposals before membership change");
        const auto st = db.status();
        fha::MembershipChange mc;
        mc.change_id = req->change_id;
        mc.epoch = req->epoch ? req->epoch : (st.config_epoch + 1);
        mc.old_root = st.root_id;
        mc.old_members = st.members;
        mc.manifest_id = (req->manifest_id && *req->manifest_id) ? std::string(req->manifest_id) : st.manifest_id;
        mc.excluded = req->excluded_mask;
        std::set<std::string> unique;
        for (size_t i = 0; i < 5; ++i) {
            mc.new_members[i] = endpoint(req->new_voters[i]);
            if (!unique.insert(mc.new_members[i]).second)
                throw std::invalid_argument("duplicate target FHA voter");
        }
        if (req->new_root && *req->new_root) {
            mc.new_root = req->new_root;
        } else {
            const auto cur_pg = metaspace::pg(st.root_id);
            const auto next_pg = h->routed->destination(cur_pg).pg;
            mc.new_root = metaspace::transfer_root(st.root_id, mc.epoch, next_pg);
        }
        mc.validate();
        db.change_member(mc);
        return FSTORE_OK;
    } catch (...) { return caught(error); }
}

int fstore_fha_members(fstore_fha* h, char out[5][128], fstore_error* error) {
    try {
        auto& db = checked(h);
        if (!out) throw std::invalid_argument("missing FHA members buffer");
        const auto st = db.status();
        for (size_t i = 0; i < 5; ++i) {
            std::snprintf(out[i], 128, "%s", st.members[i].c_str());
        }
        return FSTORE_OK;
    } catch (...) { return caught(error); }
}

int fstore_fha_control(fstore_fha* h, uint32_t operation, fstore_error* error) {
    try {
        auto& db = checked(h);
        if (!h->jobs.empty()) return fail(error, FSTORE_BUSY, 0, "drain proposals before control");
        switch (operation) {
        case FSTORE_FHA_BOOTSTRAP: db.bootstrap(); break;
        case FSTORE_FHA_CAMPAIGN: db.campaign(); break;
        case FSTORE_FHA_TICK: h->tick(); break;
        case FSTORE_FHA_STEP_DOWN:
            h->next_campaign = fstore_fha::Clock::now() + 1000ms + h->jitter;
            db.step_down(); break;
        case FSTORE_FHA_CHECKPOINT: db.snapshot(); break;
        case FSTORE_FHA_CATCH_UP: if (auto p = db.catch_up()) h->observe(*p); break;
        case FSTORE_FHA_REFRESH_TOPOLOGY: h->refresh_topology(); break;
        default: throw std::invalid_argument("unknown FHA control");
        }
        return FSTORE_OK;
    } catch (...) { return caught(error); }
}

int fstore_fha_inspect(fstore_fha* h, fstore_fha_status* out, fstore_error* error) {
    try {
        auto& db = checked(h);
        if (!out) throw std::invalid_argument("missing FHA status");
        const auto s = db.status();
        *out = {s.config_epoch, s.slot, s.last_lsn, s.last_applied, s.local_checkpoint_lsn, s.leader, 0};
        if (s.leader) {
            try { db.check_read_lease(); out->readable = 1; }
            catch (const fha::Conflict&) {}
        }
        return FSTORE_OK;
    } catch (...) { return caught(error); }
}

int fstore_fha_read_window(fstore_fha* h, fstore_fha_window* out) {
    if (!out) return 0;
    *out = {};
    try {
        auto& db = checked(h);
        if (!h->jobs.empty()) return 0;
        const auto w = db.read_lease_window();
        *out = {{w.term.config_epoch, w.term.slot}, w.sent.count(), w.deadline.count()};
        return 1;
    } catch (...) { return 0; }
}

int fstore_fha_read_begin(fstore_fha* h, fstore_fha_term* out, fstore_error* error) {
    try {
        auto& db = checked(h);
        if (!out) throw std::invalid_argument("missing FHA read term");
        if (!db.status().leader) return fail(error, FSTORE_REMOTE, FSTORE_FHA_NOT_LEADER, "not FHA leader");
        auto term = db.check_read_lease();
        *out = {term.config_epoch, term.slot};
        return FSTORE_OK;
    } catch (const fha::Conflict& e) { return fail(error, FSTORE_REMOTE, FSTORE_FHA_NO_LEASE, e.what()); }
      catch (...) { return caught(error); }
}
int fstore_fha_read_end(fstore_fha* h, fstore_fha_term term, fstore_error* error) {
    try {
        checked(h).validate_read_lease({term.config_epoch, term.slot});
        return FSTORE_OK;
    } catch (const fha::Conflict& e) { return fail(error, FSTORE_REMOTE, FSTORE_FHA_NO_LEASE, e.what()); }
      catch (...) { return caught(error); }
}

int fstore_fha_submit(fstore_fha* h, fstore_bytes input, uint64_t* id, fstore_error* error) {
    try {
        auto& db = checked(h);
        if (!id || !input.data || !input.size || input.size > fha::journal_rollover_bytes - 45)
            throw std::invalid_argument("invalid FHA proposal size");
        if (!db.status().leader) return fail(error, FSTORE_REMOTE, FSTORE_FHA_NOT_LEADER, "not FHA leader");
        if (h->jobs.size() >= max_pending || h->next_id == UINT64_MAX)
            return fail(error, FSTORE_BUSY, 0, "FHA submission limit");
        auto& job = h->jobs.emplace_back();
        job.id = ++h->next_id;
        try { job.task = db.propose_async(std::string(static_cast<const char*>(input.data), input.size)); }
        catch (...) { h->jobs.pop_back(); throw; }
        *id = job.id;
        return FSTORE_OK;
    } catch (...) { return caught(error); }
}

int fstore_fha_poll(fstore_fha* h, int wait, fstore_fha_result* out, fstore_error* error) {
    try {
        checked(h);
        if (!out) throw std::invalid_argument("missing FHA result");
        if (h->jobs.empty()) return 0;
        async::poll(128);
        auto& job = h->jobs.front();
        if (!wait && !job.task.ready()) return 0;
        *out = {job.id, 0, {}};
        try { out->lsn = job.task.get(); }
        catch (...) { caught(&out->error); }
        h->jobs.pop_front();
        return 1;
    } catch (...) { return caught(error); }
}

int fstore_fha_close(fstore_fha* h, fstore_error* error) {
    if (!h) return FSTORE_OK;
    try {
        checked(h);
        if (!h->jobs.empty()) return fail(error, FSTORE_BUSY, 0, "drain proposals before close");
        delete h;
        return FSTORE_OK;
    } catch (...) { return caught(error); }
}
}
