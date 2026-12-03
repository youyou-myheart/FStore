#include "fha/fha_storage_rpc.hpp"
#include <condition_variable>
#include <mutex>
#include "fha/fha_paxos.hpp"

#include <brpc/channel.h>
#include <brpc/closure_guard.h>
#include <brpc/controller.h>
#include <bthread/countdown_event.h>

#include <utility>
#include <algorithm>
#include <chrono>
#include <atomic>
#include "common/metaspace.hpp"

namespace chunkstore::fha {
namespace {
namespace wire = ::fstore::fha::v1;

void valid_id(const std::string& id) {
    if (id.empty() || id.size() > 128 || id == "." || id == ".." ||
        id.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_.-") != std::string::npos) {
        throw std::invalid_argument("metadata chunk ID must contain 1..128 letters, digits, dots, underscores or hyphens");
    }
}

void valid_capacity(std::uint64_t capacity) {
    if (!capacity || capacity > max_chunk_bytes) {
        throw std::invalid_argument("metadata chunk capacity must be in 1..8388608");
    }
}

void valid_write(std::uint64_t offset, std::uint64_t length, std::string_view data) {
    if (length != data.size() || length > max_chunk_bytes || offset > max_chunk_bytes ||
        length > max_chunk_bytes - offset) {
        throw std::invalid_argument("metadata write length or offset is invalid");
    }
}

template<class Request>
void valid_request(const Request& request) {
    // Old clients used "meta" without a PG; map them to the same system PG.
    if (request.space() != metaspace::name && request.space() != "meta")
        throw std::invalid_argument("FHA storage requires metaspace");
    valid_id(request.chunk_id());
    if ((request.space() == metaspace::name && !request.has_pg_id()) ||
        (request.has_pg_id() && request.pg_id() != metaspace::pg(request.chunk_id())))
        throw std::invalid_argument("FHA Chunk does not belong to the requested metaspace PG");
}

template<class Response>
void failure(Response& response, wire::Code code, const std::exception& error) {
    response.Clear();
    response.mutable_status()->set_code(code);
    response.mutable_status()->set_message(error.what());
}

template<class Response, class Operation>
void storage_result(Response& response, Operation& operation) {
    try {
        operation(&response);
        response.mutable_status()->set_code(wire::OK);
    } catch (const std::invalid_argument& error) {
        failure(response, wire::INVALID_ARGUMENT, error);
    } catch (const Conflict& error) {
        failure(response, wire::CONFLICT, error);
    } catch (const Corrupt& error) {
        failure(response, wire::CORRUPT, error);
    } catch (const NotFound& error) {
        failure(response, wire::NOT_FOUND, error);
    } catch (const std::exception& error) {
        failure(response, wire::UNAVAILABLE, error);
    }
}

template<class Executor, class Response, class Operation>
void complete(Executor& executor, std::size_t key, std::uint64_t bytes,
              google::protobuf::RpcController* controller, Response* response,
              google::protobuf::Closure* done, Operation operation) {
    brpc::ClosureGuard guard(done);
    auto& call = *static_cast<brpc::Controller*>(controller);
    // bRPC may dispatch HTTP even if enabled_protocols contains baidu_std only.
    if (call.request_protocol() != brpc::PROTOCOL_BAIDU_STD) {
        call.SetFailed("MetaChunkService requires baidu_std");
        return;
    }
    try {
        if (!call.request_attachment().empty()) throw std::invalid_argument("metadata RPC attachments are unsupported");
        executor.execute(key, bytes, *response, operation);
    } catch (const std::invalid_argument& error) {
        failure(*response, wire::INVALID_ARGUMENT, error);
    } catch (const std::exception& error) {
        failure(*response, wire::UNAVAILABLE, error);
    }
}

template<class Response>
void check_response(const brpc::Controller& controller, const Response& response) {
    if (controller.Failed()) throw Unavailable(controller.ErrorText());
    if (!response.has_status()) throw Corrupt("missing status in metadata RPC response");
    if (!controller.response_attachment().empty()) throw Corrupt("unexpected metadata response attachment");
    const auto& status = response.status();
    switch (status.code()) {
    case wire::OK: return;
    case wire::INVALID_ARGUMENT: throw std::invalid_argument(status.message());
    case wire::CONFLICT: throw Conflict(status.message());
    case wire::UNAVAILABLE: throw Unavailable(status.message());
    case wire::CORRUPT: throw Corrupt(status.message());
    case wire::NOT_FOUND: throw NotFound(status.message());
    default: throw Corrupt("unknown status in metadata RPC response");
    }
}
} // namespace

// Only borrowed descriptors cross threads. Disk I/O and temporary protobuf
// results live on fixed OS workers; RPC bthreads yield while waiting. No disk
// operation, PG gate acquisition or response construction holds a queue lock.
struct MetaService::IoExecutor {
    struct Job {
        Job* next = nullptr;
        void (*run)(Job&) = nullptr;
        void* context = nullptr;
        std::uint64_t bytes = 0;
        bthread::CountdownEvent completed{1}, released{1};
        std::mutex mutex;
        std::condition_variable changed;
        bool consumed = false;
    };
    struct Worker {
        std::mutex mutex;
        std::condition_variable changed;
        Job* first = nullptr;
        Job* last = nullptr;
        std::uint64_t pending = 0, bytes = 0, rejected = 0;
        bool stopping = false;
        std::jthread thread;

        ~Worker() {
            { std::lock_guard lock(mutex); stopping = true; }
            changed.notify_one();
            if (thread.joinable()) thread.join();
        }
        void run() {
            for (;;) {
                Job* job;
                {
                    std::unique_lock lock(mutex);
                    changed.wait(lock, [&] { return first || stopping; });
                    if (!first) return;
                    job = first; first = job->next;
                    if (!first) last = nullptr;
                }
                job->run(*job);
                {
                    std::lock_guard lock(mutex);
                    --pending; bytes -= job->bytes;
                }
                // Last access: the handler can now destroy its stack descriptor.
                job->released.signal();
            }
        }
    };
    const MetaIoOptions options;
    std::unique_ptr<Worker[]> workers;
    explicit IoExecutor(MetaIoOptions o) : options(o) {
        if (!o.workers || o.workers > 64 || !o.max_requests || !o.max_bytes)
            throw std::invalid_argument("metadata I/O requires 1..64 workers and nonzero queue limits");
        workers = std::make_unique<Worker[]>(o.workers);
        for (unsigned i = 0; i < o.workers; ++i)
            workers[i].thread = std::jthread([this, i] { workers[i].run(); });
    }
    MetaIoStats stats() const {
        MetaIoStats stats;
        for (unsigned i = 0; i < options.workers; ++i) {
            auto& worker = workers[i]; std::lock_guard lock(worker.mutex);
            stats.pending_requests += worker.pending; stats.pending_bytes += worker.bytes;
            stats.rejected_requests += worker.rejected;
        }
        return stats;
    }
    template<class Response, class Operation>
    void execute(std::size_t key, std::uint64_t bytes, Response& response, Operation& operation) {
        struct Context { Operation& operation; const Response* result = nullptr; bool failed = false; } context{operation};
        Job job; job.context = &context; job.bytes = bytes;
        job.run = [](Job& j) {
            auto& context = *static_cast<Context*>(j.context);
            // Even error/result buffers are destroyed on the allocating worker.
            Response result;
            try { storage_result(result, context.operation); }
            catch (...) { context.failed = true; } // Includes failure to encode an allocation error.
            context.result = &result;
            j.completed.signal();
            std::unique_lock lock(j.mutex);
            j.changed.wait(lock, [&] { return j.consumed; });
        };
        auto& worker = workers[key % options.workers];
        {
            std::lock_guard lock(worker.mutex);
            if (worker.stopping || worker.pending >= options.max_requests ||
                bytes > options.max_bytes - worker.bytes) {
                ++worker.rejected;
                throw Unavailable("metadata I/O queue is full or stopping");
            }
            ++worker.pending; worker.bytes += bytes;
            if (worker.last) worker.last->next = &job;
            else worker.first = &job;
            worker.last = &job;
        }
        worker.changed.notify_one();
        job.completed.wait();
        std::exception_ptr copy_error;
        try { if (!context.failed) response.CopyFrom(*context.result); }
        catch (...) { copy_error = std::current_exception(); }
        // Never suspend inside catch: bthreads can resume on a different OS
        // thread with a different C++ exception TLS stack.
        { std::lock_guard lock(job.mutex); job.consumed = true; job.changed.notify_one(); }
        job.released.wait();
        if (context.failed) throw Unavailable("metadata I/O could not construct a response");
        if (copy_error) std::rethrow_exception(copy_error);
    }
};

MetaService::MetaService(const std::filesystem::path& directory,
                         std::function<bool(std::uint64_t, std::stop_token)> admission,
                         MetaIoOptions io) : store_(directory, true), io_(std::make_unique<IoExecutor>(io)), trash_admission_(std::move(admission)) {
    collector_ = std::jthread([this](std::stop_token stop) {
        std::mutex mutex; std::condition_variable_any wake; std::unique_lock lock(mutex);
        while (!stop.stop_requested()) {
            try {
                const auto now = std::chrono::duration_cast<std::chrono::seconds>(std::chrono::system_clock::now().time_since_epoch()).count();
                store_.collect_trash(now, 256, [&](auto bytes) { return !stop.stop_requested() && (!trash_admission_ || trash_admission_(bytes, stop)); });
            } catch (const std::exception& e) { LOG(ERROR) << "FHA trash collection: " << e.what(); }
            wake.wait_for(lock, stop, std::chrono::seconds(1), [] { return false; });
        }
    });
}
MetaService::~MetaService() = default;
MetaIoStats MetaService::io_stats() const { return io_->stats(); }
void MetaService::RetireJournal(google::protobuf::RpcController* c, const wire::RetireRequest* q, wire::WriteResponse* r, google::protobuf::Closure* done) {
    complete(*io_, FileReplica::metadata_bucket(q->chunk_id()), q->ByteSizeLong() + 4096, c, r, done, [&](auto*) {
        valid_request(*q);
        const auto retire = [&] { store_.retire_journal(q->chunk_id()); };
        if (q->recovery_token()) store_.recovery_access(q->chunk_id(), q->recovery_token(), retire);
        else store_.access(q->chunk_id(), q->pg_epoch(), true, [&] {
            if (store_.pg_state(metaspace::pg(q->chunk_id())).mode != 0) throw Conflict("GC waits for PG recovery");
            retire();
        });
    });
}

void MetaService::Create(google::protobuf::RpcController* controller, const wire::CreateRequest* request,
                         wire::CreateResponse* response, google::protobuf::Closure* done) {
    complete(*io_, FileReplica::metadata_bucket(request->chunk_id()), request->ByteSizeLong() + 4096, controller, response, done, [&](auto* response) {
        valid_request(*request);
        valid_capacity(request->capacity());
        if (request->journal() && request->paxos()) throw std::invalid_argument("conflicting chunk types");
        store_.access(request->chunk_id(), request->pg_epoch(), true, [&] {
        if (request->paxos()) store_.create_paxos(request->chunk_id(), request->capacity());
        else if (request->journal()) store_.create_journal(request->chunk_id(), request->capacity());
        else store_.create(request->chunk_id(), request->capacity());
        response->set_paxos_guarded(request->paxos());
        }, true);
    });
}

void MetaService::Read(google::protobuf::RpcController* controller, const wire::ReadRequest* request,
                       wire::ReadResponse* response, google::protobuf::Closure* done) {
    const auto result_bytes = request->head_only() ? 0 :
        (request->has_offset() ? std::min(request->length(), max_chunk_bytes) : max_chunk_bytes);
    complete(*io_, FileReplica::metadata_bucket(request->chunk_id()), request->ByteSizeLong() + 4096 + 2 * result_bytes,
             controller, response, done, [&](auto* response) {
        valid_request(*request);
        store_.access(request->chunk_id(), request->pg_epoch(), false, [&] {
        if (request->head_only() && request->has_offset()) throw std::invalid_argument("head cannot specify range");
        if (request->has_offset()) {
            if (request->length() > max_chunk_bytes) throw std::invalid_argument("metadata range too large");
            auto range = store_.read_range(request->chunk_id(), request->offset(), request->length());
            response->set_capacity(range.capacity); response->set_sealed(range.sealed);
            response->set_logical_length(range.length); response->set_offset(range.offset);
            response->mutable_data()->swap(range.data); return;
        }
        if (request->head_only()) {
            const auto head = store_.head(request->chunk_id());
            if (!head.capacity || head.capacity > max_chunk_bytes || head.length > head.capacity) {
                throw Corrupt("invalid metadata storage head");
            }
            response->set_capacity(head.capacity);
            response->set_sealed(head.sealed);
            response->set_logical_length(head.length);
            response->clear_data();
            return;
        }
        auto view = store_.read(request->chunk_id());
        if (!view.capacity || view.capacity > max_chunk_bytes || view.data.size() > view.capacity) {
            throw Corrupt("invalid metadata storage snapshot");
        }
        response->set_capacity(view.capacity);
        response->set_sealed(view.sealed);
        response->set_logical_length(view.data.size());
        response->mutable_data()->swap(view.data);
        });
    });
}

void MetaService::Write(google::protobuf::RpcController* controller, const wire::WriteRequest* request,
                        wire::WriteResponse* response, google::protobuf::Closure* done) {
    complete(*io_, FileReplica::metadata_bucket(request->chunk_id()), request->ByteSizeLong() + 4096, controller, response, done, [&](auto*) {
        valid_request(*request);
        valid_write(request->offset(), request->length(), request->data());
        store_.access(request->chunk_id(), request->pg_epoch(), true, [&] {
            store_.write(request->chunk_id(), request->offset(), request->data(), request->seal());
        });
    });
}

void MetaService::Fence(google::protobuf::RpcController* c, const wire::FenceRequest* q, wire::FenceResponse* r, google::protobuf::Closure* done) {
    complete(*io_, q->pg_id(), 3 * q->ByteSizeLong() + 4096, c, r, done, [&](auto* r) {
        std::map<std::string, std::string> moved; for (const auto& alias : q->aliases()) if (!moved.emplace(alias.from(), alias.to()).second) throw std::invalid_argument("duplicate PG forwarding alias");
        store_.fence_pg(q->pg_id(), q->expected_epoch(), q->token(), q->mode(), {q->endpoints().begin(), q->endpoints().end()}, moved);
        auto state = store_.pg_state(q->pg_id()); r->mutable_state()->set_epoch(state.epoch); r->mutable_state()->set_token(state.token); r->mutable_state()->set_mode(state.mode);
        for (const auto& endpoint : state.endpoints) r->mutable_state()->add_endpoints(endpoint);
        for (const auto& [from, to] : state.moved) { auto* a = r->mutable_state()->add_aliases(); a->set_from(from); a->set_to(to); }
    });
}
void MetaService::Inventory(google::protobuf::RpcController* c, const wire::InventoryRequest* q, wire::InventoryResponse* r, google::protobuf::Closure* done) {
    complete(*io_, q->pg_id(), q->ByteSizeLong() + 4096 + 2 * max_chunk_bytes, c, r, done, [&](auto* r) {
        if (!q->limit() || q->limit() > 1000) throw std::invalid_argument("invalid inventory page size");
        auto state = store_.pg_state(q->pg_id()); r->mutable_state()->set_epoch(state.epoch); r->mutable_state()->set_token(state.token); r->mutable_state()->set_mode(state.mode);
        for (const auto& endpoint : state.endpoints) r->mutable_state()->add_endpoints(endpoint);
        for (const auto& [from, to] : state.moved) { auto* a = r->mutable_state()->add_aliases(); a->set_from(from); a->set_to(to); }
        auto page = store_.inventory(q->pg_id(), q->after(), q->limit() + 1);
        r->set_more(page.size() > q->limit());
        for (std::size_t i = 0; i < page.size() && i < q->limit(); ++i) {
            const auto& item = page[i]; auto* v = r->add_entries(); v->set_id(item.id); v->set_capacity(item.capacity); v->set_length(item.length); v->set_sealed(item.sealed); v->set_paxos(item.paxos); v->set_retired(item.retired);
        }
    });
}
void MetaService::CloseJournal(google::protobuf::RpcController* c, const wire::CloseRequest* q, wire::WriteResponse* r, google::protobuf::Closure* done) {
    complete(*io_, FileReplica::metadata_bucket(q->id()), q->ByteSizeLong() + 4096, c, r, done, [&](auto*) { store_.recovery_access(q->id(), q->token(), [&] { store_.seal_journal(q->id()); }); });
}
void MetaService::InstallRoot(google::protobuf::RpcController* c, const wire::InstallRootRequest* q, wire::WriteResponse* r, google::protobuf::Closure* done) {
    complete(*io_, FileReplica::metadata_bucket(q->id()), q->ByteSizeLong() + 4096 + 2 * max_chunk_bytes, c, r, done, [&](auto*) {
        View archive{q->capacity(), true, q->data()}; validate_terminal_root(q->id(), archive);
        store_.recovery_access(q->id(), q->token(), [&] {
            try { (void)terminal_root_archive(q->id(), {archive, store_.read(q->id())}); } catch (const NotFound&) {}
            store_.install_terminal(q->id(), q->capacity(), q->data());
        });
    });
}

struct RpcReplica::Impl {
    const std::uint64_t epoch;
    brpc::Channel channel;
    wire::MetaChunkService_Stub stub{&channel};
    std::atomic<std::int64_t> retry_after_ns{0};
    static std::int64_t now_ns() {
        return std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now().time_since_epoch()).count();
    }
    void before() const {
        if (now_ns() < retry_after_ns.load(std::memory_order_relaxed)) throw Unavailable("metadata endpoint is cooling down after an RPC transport failure");
    }
    void after(const brpc::Controller& call) {
        // One failed endpoint must not cost a timeout at every prepare, accept,
        // copied entry and seal during rollover. This removes no quorum votes:
        // every skipped request is still a failed request, never an ACK.
        if (call.Failed()) retry_after_ns.store(now_ns() + 1000000000, std::memory_order_relaxed);
    }

    struct WriteCall final : PendingWrite, google::protobuf::Closure {
        Impl& owner; CompletionSignal& signal;
        wire::WriteRequest request; wire::WriteResponse response; brpc::Controller call;
        std::atomic<bool> done{false}; bool started = false;
        WriteCall(Impl& transport, CompletionSignal& completion) : owner(transport), signal(completion) {}
        ~WriteCall() override { if (started) brpc::Join(call.call_id()); }
        void Run() override { done.store(true, std::memory_order_release); signal.notify(); }
        bool ready() const override { return done.load(std::memory_order_acquire); }
        void finish() override { brpc::Join(call.call_id()); owner.after(call); check_response(call, response); }
    };

    Impl(const std::string& endpoint, int timeout_ms, std::uint64_t e) : epoch(e) {
        if (endpoint.empty() || endpoint.size() > 1024 || endpoint.find('\0') != std::string::npos || timeout_ms <= 0) {
            throw std::invalid_argument("invalid metadata endpoint or timeout");
        }
        brpc::ChannelOptions options;
        options.protocol = brpc::PROTOCOL_BAIDU_STD;
        options.connection_type = brpc::CONNECTION_TYPE_SINGLE;
        options.connect_timeout_ms = timeout_ms;
        options.timeout_ms = timeout_ms;
        // A failed conditional append may already be durable. FHA resolves it.
        options.max_retry = 0;
        if (channel.Init(endpoint.c_str(), &options) != 0) {
            throw std::invalid_argument("could not initialize metadata bRPC channel for " + endpoint);
        }
    }
};

RpcReplica::RpcReplica(const std::string& endpoint, int timeout_ms, std::uint64_t epoch) : impl_(std::make_unique<Impl>(endpoint, timeout_ms, epoch)) {}
RpcReplica::~RpcReplica() = default;

void RpcReplica::create(const std::string& id, std::uint64_t capacity) {
    valid_id(id);
    valid_capacity(capacity);
    wire::CreateRequest request; request.set_pg_epoch(impl_->epoch);
    request.set_space(std::string(metaspace::name)); request.set_pg_id(metaspace::pg(id)); request.set_chunk_id(id); request.set_capacity(capacity);
    wire::CreateResponse response;
    brpc::Controller controller;
    impl_->before(); impl_->stub.Create(&controller, &request, &response, nullptr); impl_->after(controller);
    check_response(controller, response);
}

void RpcReplica::create_paxos(const std::string& id, std::uint64_t capacity) {
    valid_id(id); valid_capacity(capacity);
    wire::CreateRequest request; request.set_pg_epoch(impl_->epoch);
    request.set_space(std::string(metaspace::name)); request.set_pg_id(metaspace::pg(id));
    request.set_chunk_id(id); request.set_capacity(capacity); request.set_paxos(true);
    wire::CreateResponse response; brpc::Controller call;
    impl_->before(); impl_->stub.Create(&call, &request, &response, nullptr); impl_->after(call);
    check_response(call, response);
    if (!response.paxos_guarded()) throw Conflict("FServer lacks guarded Paxos creation support");
}

View RpcReplica::read(const std::string& id) {
    valid_id(id);
    wire::ReadRequest request; request.set_pg_epoch(impl_->epoch);
    request.set_space(std::string(metaspace::name)); request.set_pg_id(metaspace::pg(id)); request.set_chunk_id(id);
    wire::ReadResponse response;
    brpc::Controller controller;
    impl_->before(); impl_->stub.Read(&controller, &request, &response, nullptr); impl_->after(controller);
    check_response(controller, response);
    if (!response.capacity() || response.capacity() > max_chunk_bytes || response.data().size() > response.capacity() ||
        (response.has_logical_length() && response.logical_length() != response.data().size())) {
        throw Corrupt("invalid metadata snapshot response");
    }
    return {response.capacity(), response.sealed(), std::move(*response.mutable_data())};
}

RangeView RpcReplica::read_range(const std::string& id, std::uint64_t offset, std::uint64_t length) {
    valid_id(id);
    if (length > max_chunk_bytes || offset > max_chunk_bytes) throw std::invalid_argument("invalid metadata range");
    wire::ReadRequest request; request.set_pg_epoch(impl_->epoch); request.set_space(std::string(metaspace::name));
    request.set_pg_id(metaspace::pg(id)); request.set_chunk_id(id); request.set_offset(offset); request.set_length(length);
    wire::ReadResponse response; brpc::Controller controller;
    impl_->before(); impl_->stub.Read(&controller, &request, &response, nullptr); impl_->after(controller); check_response(controller, response);
    if (!response.has_offset()) {
        // Older servers return the complete snapshot. Validate before slicing.
        if (!response.capacity() || response.capacity() > max_chunk_bytes || response.data().size() > response.capacity() ||
            (response.has_logical_length() && response.logical_length() != response.data().size()))
            throw Corrupt("invalid legacy range response");
        return {response.capacity(), response.data().size(), offset, response.sealed(), offset < response.data().size() ? response.data().substr(offset, length) : std::string{}};
    }
    if (response.offset() != offset || !response.has_logical_length() || !response.capacity() || response.capacity() > max_chunk_bytes ||
        response.logical_length() > response.capacity() ||
        response.data().size() != (offset < response.logical_length() ? std::min(length, response.logical_length() - offset) : 0)) throw Corrupt("invalid metadata range response");
    return {response.capacity(), response.logical_length(), offset, response.sealed(), std::move(*response.mutable_data())};
}

void RpcReplica::create_journal(const std::string& id, std::uint64_t capacity) {
    valid_id(id); valid_capacity(capacity);
    wire::CreateRequest request; request.set_pg_epoch(impl_->epoch);
    request.set_space(std::string(metaspace::name)); request.set_pg_id(metaspace::pg(id)); request.set_chunk_id(id);
    request.set_capacity(capacity); request.set_journal(true);
    wire::CreateResponse response; brpc::Controller controller;
    impl_->before(); impl_->stub.Create(&controller, &request, &response, nullptr); impl_->after(controller); check_response(controller, response);
}

Head RpcReplica::head(const std::string& id) {
    valid_id(id);
    wire::ReadRequest request; request.set_pg_epoch(impl_->epoch);
    request.set_space(std::string(metaspace::name)); request.set_pg_id(metaspace::pg(id)); request.set_chunk_id(id); request.set_head_only(true);
    wire::ReadResponse response;
    brpc::Controller controller;
    impl_->before(); impl_->stub.Read(&controller, &request, &response, nullptr); impl_->after(controller);
    check_response(controller, response);
    // An older peer can ignore head_only and return a full snapshot. Requiring
    // length presence avoids mistaking that reply (including empty data) for a head.
    if (!response.has_logical_length() || !response.data().empty() || !response.capacity() ||
        response.capacity() > max_chunk_bytes || response.logical_length() > response.capacity()) {
        throw Corrupt("invalid metadata head response");
    }
    return {response.capacity(), response.sealed(), response.logical_length()};
}

std::unique_ptr<PendingWrite> RpcReplica::begin_write(const std::string& id, std::uint64_t offset,
                                                      std::string_view data, bool seal, CompletionSignal& signal) {
    valid_id(id); valid_write(offset, data.size(), data); impl_->before();
    auto pending = std::make_unique<Impl::WriteCall>(*impl_, signal);
    auto& request = pending->request; request.set_pg_epoch(impl_->epoch);
    request.set_space(std::string(metaspace::name)); request.set_pg_id(metaspace::pg(id)); request.set_chunk_id(id);
    request.set_offset(offset); request.set_length(data.size()); request.set_seal(seal);
    if (!data.empty()) request.set_data(data.data(), data.size());
    pending->started = true;
    impl_->stub.Write(&pending->call, &request, &pending->response, pending.get());
    return pending;
}

void RpcReplica::write(const std::string& id, std::uint64_t offset, std::string_view data, bool seal) {
    valid_id(id);
    valid_write(offset, data.size(), data);
    wire::WriteRequest request; request.set_pg_epoch(impl_->epoch);
    request.set_space(std::string(metaspace::name)); request.set_pg_id(metaspace::pg(id)); request.set_chunk_id(id); request.set_offset(offset);
    request.set_length(data.size()); request.set_seal(seal);
    if (!data.empty()) request.set_data(data.data(), data.size());
    wire::WriteResponse response;
    brpc::Controller controller;
    impl_->before(); impl_->stub.Write(&controller, &request, &response, nullptr); impl_->after(controller);
    check_response(controller, response);
}
} // namespace chunkstore::fha

namespace chunkstore::fha {
void RpcReplica::retire_journal(const std::string& id) {
    impl_->before(); wire::RetireRequest request; wire::WriteResponse response; brpc::Controller call;
    request.set_space(std::string(metaspace::name)); request.set_chunk_id(id); request.set_pg_id(metaspace::pg(id)); request.set_pg_epoch(impl_->epoch);
    impl_->stub.RetireJournal(&call, &request, &response, nullptr); impl_->after(call); check_response(call, response);
}
}
