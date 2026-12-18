#include "fha/fha_storage_rpc.hpp"
#include "common/rpc/async_rpc.hpp"
#include "common/mpsc_inbox.hpp"
#include <bit>
#include <condition_variable>
#include <mutex>
#include "fha/fha_paxos.hpp"

#include <brpc/channel.h>
#include <brpc/closure_guard.h>
#include <brpc/controller.h>
#include <array>
#include <cstddef>
#include <cstring>
#include <type_traits>

#include <utility>
#include <algorithm>
#include <chrono>
#include <atomic>
#include "common/metaspace.hpp"
#include <brpc/errno.pb.h>

namespace chunkstore::fha {
namespace {
namespace wire = ::fstore::fha::v1;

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
    if (request.space() != metaspace::name)
        throw std::invalid_argument("FHA storage requires metaspace");
    if (!request.has_pg_id() || request.pg_id() != metaspace::pg(request.chunk_id()))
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
    } catch (const ResourceExhausted& error) {
        failure(response, wire::RESOURCE_EXHAUSTED, error);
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
              google::protobuf::Closure* done, Operation operation, const wire::WriteRequest* ordered = nullptr) {
    brpc::ClosureGuard guard(done);
    auto& call = *static_cast<brpc::Controller*>(controller);
    // bRPC may dispatch HTTP even if enabled_protocols contains baidu_std only.
    if (call.request_protocol() != brpc::PROTOCOL_BAIDU_STD) {
        call.SetFailed("MetaChunkService requires baidu_std");
        return;
    }
    try {
        if (!call.request_attachment().empty()) throw std::invalid_argument("metadata RPC attachments are unsupported");
        if (ordered && ordered->wait_timeout_ms() > 60000) throw std::invalid_argument("journal gap timeout exceeds 60000 ms");
        executor.submit(key, bytes, &call, response, done, operation, ordered);
        guard.release();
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
    case wire::RESOURCE_EXHAUSTED: throw ResourceExhausted(status.message());
    case wire::UNAVAILABLE: throw Unavailable(status.message());
    case wire::CORRUPT: throw Corrupt(status.message());
    case wire::NOT_FOUND: throw NotFound(status.message());
    default: throw Corrupt("unknown status in metadata RPC response");
    }
}
} // namespace

// Bounded descriptors are allocated at service startup. A handler publishes a
// trivially-copyable command and returns; the fixed worker executes and replies.
// Application temporaries never leave that worker. Framework responses are
// filled by copying, never by transferring an application-owned payload.
struct MetaService::IoExecutor : ChunkOwner {
    using Clock = std::chrono::steady_clock;
    struct Job : Call {
        std::uint64_t bytes = 0;
        // Reserve room for ordered-write bookkeeping without growing every
        // slot beyond a compact cache-friendly footprint. submit() checks
        // every concrete RPC capture at compile time.
        alignas(std::max_align_t) std::array<std::byte, 96> capture;
        const wire::WriteRequest* ordered = nullptr;
        Clock::time_point deadline = Clock::time_point::max();
        void (*finish)(Job&, std::exception_ptr, bool) noexcept = nullptr;
        std::int64_t qos_start_ns = 0;
        bool qos_write = false;
        bool qos_active = false;
    };
    struct alignas(64) Worker {
        MpscInbox<Call> inbox;
        std::unique_ptr<Job[]> slots;
        std::unique_ptr<std::atomic<std::uint64_t>[]> free_words;
        unsigned word_count = 0;
        std::atomic<std::uint64_t> pending{0}, bytes{0}, rejected{0};
        std::atomic<std::uint64_t> group_commits{0}, grouped_requests{0};
        std::atomic<std::uint64_t> ordered_waiting{0};
        std::atomic<bool> stopping{false};
        FileReplica* store = nullptr;
        MetaspaceQoS* qos = nullptr;
        // All nodes are allocated/freed by this fixed owner. Queued jobs keep
        // their admission credits and borrowed RPC objects until completion.
        std::map<std::string, std::multimap<std::uint64_t, Job*>> gaps;
        bool dispatch_has_more = false; // Owner only, remainder of the detached inbox batch.
        std::jthread thread;
        ~Worker() {
            stopping.store(true, std::memory_order_release);
            inbox.notify();
            if (thread.joinable()) thread.join();
        }
        void initialize(unsigned count) {
            slots = std::make_unique<Job[]>(count);
            word_count = (static_cast<std::uint64_t>(count) + 63) / 64;
            free_words = std::make_unique<std::atomic<std::uint64_t>[]>(word_count);
            for (unsigned i = 0; i < word_count; ++i) {
                const auto bits = std::min<std::uint64_t>(64, count - static_cast<std::uint64_t>(i) * 64);
                free_words[i].store(bits == 64 ? UINT64_MAX : (1ULL << bits) - 1, std::memory_order_relaxed);
            }
        }
        // A bit is either available or owned by exactly one request. Unlike a
        // pointer free-list, reuse has no ABA-dependent next pointer to read.
        Job* reserve(std::uint64_t amount, std::uint64_t limit) {
            auto used = bytes.load(std::memory_order_relaxed);
            do {
                if (amount > limit - used) return nullptr;
            } while (!bytes.compare_exchange_weak(used, used + amount, std::memory_order_acq_rel));
            for (unsigned word = 0; word < word_count; ++word) {
                auto available = free_words[word].load(std::memory_order_acquire);
                while (available) {
                    const auto bit = std::countr_zero(available);
                    if (free_words[word].compare_exchange_weak(available, available & (available - 1), std::memory_order_acquire)) {
                        pending.fetch_add(1, std::memory_order_relaxed);
                        return &slots[word * 64 + bit];
                    }
                }
            }
            bytes.fetch_sub(amount, std::memory_order_release);
            return nullptr;
        }
        void release(Job& job) noexcept {
            // Never access job after making its slot available to producers.
            const auto slot = static_cast<unsigned>(&job - slots.get());
            bytes.fetch_sub(job.bytes, std::memory_order_release);
            free_words[slot / 64].fetch_or(1ULL << (slot % 64), std::memory_order_release);
            pending.fetch_sub(1, std::memory_order_release);
        }
        bool writable(Job& job, Head* state = nullptr) {
            const auto& q = *job.ordered;
            valid_request(q); valid_write(q.offset(), q.length(), q.data());
            if (q.seal() || q.data().empty()) throw std::invalid_argument("ordered append requires nonempty journal data");
            bool ready = false;
            store->access(q.chunk_id(), q.pg_epoch(), true, [&] {
                const auto head = store->journal_head(q.chunk_id());
                if (!head) throw Conflict("ordered append requires a registered journal, never Paxos");
                if (state) *state = *head;
                if (q.offset() > head->capacity || q.length() > head->capacity - q.offset())
                    throw Conflict("metadata write exceeds Chunk capacity");
                // Past offsets still run the normal exact-retry/conflict check.
                ready = head->sealed || q.offset() <= head->length;
            });
            return ready;
        }
        void order(Job& job) noexcept {
            try {
                if (Clock::now() >= job.deadline) throw Unavailable("journal append gap deadline expired");
                // A lone, in-order append cannot benefit from grouping. Keep
                // its allocation-free path; queue when more requests have
                // already arrived or an earlier offset is still missing.
                if (gaps.empty() && !dispatch_has_more && !inbox.has_pending() && writable(job)) {
                    job.finish(job, {}, false); return;
                }
                const auto& q = *job.ordered;
                valid_request(q); valid_write(q.offset(), q.length(), q.data());
                if (q.seal() || q.data().empty()) throw std::invalid_argument("ordered append requires nonempty journal data");
                gaps[q.chunk_id()].emplace(q.offset(), &job);
                ordered_waiting.fetch_add(1, std::memory_order_relaxed);
            } catch (...) { job.finish(job, std::current_exception(), false); }
        }
        Clock::time_point drain_gaps() {
            auto next_deadline = Clock::time_point::max();
            for (auto chunk = gaps.begin(); chunk != gaps.end();) {
                auto& queued = chunk->second;
                for (auto it = queued.begin(); it != queued.end();) {
                    auto* job = it->second;
                    if (Clock::now() >= job->deadline || stopping.load(std::memory_order_relaxed)) {
                        it = queued.erase(it);
                        ordered_waiting.fetch_sub(1, std::memory_order_relaxed);
                        job->finish(*job, std::make_exception_ptr(Unavailable("journal append gap deadline expired or owner stopping")), false);
                    } else { next_deadline = std::min(next_deadline, job->deadline); ++it; }
                }
                while (!queued.empty()) {
                    auto it = queued.begin(); auto* job = it->second; std::exception_ptr error; Head head{};
                    try {
                        if (Clock::now() >= job->deadline) throw Unavailable("journal append gap deadline expired");
                        if (!writable(*job, &head)) {
                            if (qos) {
                                for (auto& [_, parked] : queued) {
                                    if (parked->qos_active) {
                                        qos->pause_meta_write();
                                        parked->qos_active = false;
                                    }
                                }
                            }
                            break;
                        }
                    } catch (...) { error = std::current_exception(); }
                    if (error || head.sealed || job->ordered->offset() != head.length) {
                        queued.erase(it); ordered_waiting.fetch_sub(1, std::memory_order_relaxed); job->finish(*job, error, false); continue;
                    }
                    std::array<Job*, 128> selected;
                    std::array<FileReplica::Append, 128> requests;
                    const auto& first = *job->ordered;
                    auto end = head.length; std::size_t count = 0;
                    for (auto next = it; next != queued.end() && count < selected.size(); ++next) {
                        auto* candidate = next->second; const auto& q = *candidate->ordered;
                        if (q.offset() != end || q.pg_epoch() != first.pg_epoch() || Clock::now() >= candidate->deadline ||
                            q.data().size() > head.capacity - end) break;
                        selected[count] = candidate; requests[count++] = {end, q.data()}; end += q.data().size();
                    }
                    // All members were already queued. There is no timer or
                    // wait to fill the group, and one request keeps its old path.
                    if (count < 2) { queued.erase(it); ordered_waiting.fetch_sub(1, std::memory_order_relaxed); job->finish(*job, {}, false); continue; }
                    for (std::size_t i = 0; i < count; ++i) queued.erase(queued.begin());
                    ordered_waiting.fetch_sub(count, std::memory_order_relaxed);
                    if (qos) {
                        for (std::size_t i = 0; i < count; ++i) {
                            if (selected[i]->qos_write && !selected[i]->qos_active) {
                                qos->resume_meta_write();
                                selected[i]->qos_active = true;
                            }
                        }
                    }
                    try {
                        store->access(first.chunk_id(), first.pg_epoch(), true, [&] {
                            store->append_batch(first.chunk_id(), std::span(requests).first(count));
                        });
                        group_commits.fetch_add(1, std::memory_order_relaxed);
                        grouped_requests.fetch_add(count, std::memory_order_relaxed);
                    } catch (...) { error = std::current_exception(); }
                    for (std::size_t i = 0; i < count; ++i) selected[i]->finish(*selected[i], error, true);
                }
                if (queued.empty()) chunk = gaps.erase(chunk); else ++chunk;
            }
            return next_deadline;
        }
        void run(std::atomic_flag& poller, std::atomic<unsigned>& last_reader,
                 unsigned index, unsigned poll_budget) {
            unsigned idle_poll_us = 0;
            for (;;) {
                const auto gap_deadline = gaps.empty() ? Clock::time_point::max() : drain_gaps();
                if (auto* batch = inbox.take()) {
                    do {
                        auto* job = batch; batch = batch->next;
                        const bool end_of_group = job->ordered_append && batch && !batch->ordered_append;
                        idle_poll_us = job->poll_after ? poll_budget : 0;
                        dispatch_has_more = batch && batch->ordered_append;
                        job->run(*job); // borrowed Call can be destroyed here
                        // Flush contiguous log writes before unrelated snapshot
                        // I/O in this batch. Never move a job across a fence.
                        if (end_of_group && !gaps.empty()) drain_gaps();
                    } while (batch);
                    // A single sequential reader benefits from avoiding the
                    // sleep/wake round trip. With readers on several owners,
                    // spinning competes with useful RPC work instead. Observe
                    // completed batches, not per-request global admission.
                    if (idle_poll_us && last_reader.exchange(index, std::memory_order_relaxed) != index)
                        idle_poll_us = 0;
                    continue;
                }
                if (stopping.load(std::memory_order_acquire)) return;
                if (idle_poll_us && !poller.test_and_set(std::memory_order_acquire)) {
                    const auto until = std::chrono::steady_clock::now() + std::chrono::microseconds(idle_poll_us);
                    // Another reader can become active after we acquired the
                    // polling slot. Stop then, rather than consuming the rest
                    // of this budget beside that owner's useful work.
                    while (!inbox.has_pending() && !stopping.load(std::memory_order_relaxed) &&
                           last_reader.load(std::memory_order_relaxed) == index && std::chrono::steady_clock::now() < until) {
#if defined(__x86_64__) || defined(__i386__)
                        _mm_pause();
#elif defined(__aarch64__)
                        asm volatile("yield");
#else
                        std::atomic_signal_fence(std::memory_order_seq_cst);
#endif
                    }
                    poller.clear(std::memory_order_release);
                }
                idle_poll_us = 0;
                if (!inbox.has_pending() && !stopping.load(std::memory_order_acquire))
                    inbox.wait(gap_deadline);
            }
        }
    };
    const MetaIoOptions options;
    std::atomic_flag poller = ATOMIC_FLAG_INIT;
    std::atomic<unsigned> last_reader{coordinator_lane};
    std::unique_ptr<Worker[]> workers;
    unsigned owner_count() const { return options.workers + options.read_workers; }
    unsigned worker_count() const { return owner_count() + 1; }
    unsigned lane(std::string_view id) const noexcept override { return FileReplica::metadata_bucket(id) % owner_count(); }
    void post(unsigned lane, Call& call) override {
        auto& worker = workers[lane];
        if (worker.stopping.load(std::memory_order_acquire)) throw Unavailable("metadata owner is stopping");
        worker.inbox.push(&call);
    }
    explicit IoExecutor(MetaIoOptions o, FileReplica& store) : options(o) {
        if (!o.workers || o.workers > 64 || o.read_workers > 64 || o.idle_poll_us > 1000 || !o.max_requests || !o.max_bytes)
            throw std::invalid_argument("metadata I/O requires 1..64 workers and nonzero queue limits");
        workers = std::make_unique<Worker[]>(worker_count());
        for (unsigned i = 0; i < worker_count(); ++i) {
            auto& worker = workers[i];
            worker.store = &store;
            worker.qos = options.qos.get();
            worker.initialize(o.max_requests);
            worker.thread = std::jthread([this, i] {
                Scope owner(*this, i == owner_count() ? coordinator_lane : i);
                workers[i].run(poller, last_reader, i, options.idle_poll_us);
            });
        }
    }
    MetaIoStats stats() const {
        MetaIoStats stats;
        for (unsigned i = 0; i < worker_count(); ++i) {
            const auto& worker = workers[i];
            stats.pending_requests += worker.pending.load(std::memory_order_acquire);
            stats.pending_bytes += worker.bytes.load(std::memory_order_acquire);
            stats.rejected_requests += worker.rejected.load(std::memory_order_relaxed);
            stats.group_commits += worker.group_commits.load(std::memory_order_relaxed);
            stats.grouped_requests += worker.grouped_requests.load(std::memory_order_relaxed);
            stats.ordered_waiting += worker.ordered_waiting.load(std::memory_order_relaxed);
        }
        return stats;
    }
    template<class Response, class Operation>
    void submit(std::size_t key, std::uint64_t bytes, brpc::Controller* call,
                Response* response, google::protobuf::Closure* done, Operation operation,
                const wire::WriteRequest* ordered = nullptr) {
        struct Command { Operation operation; Response* response; google::protobuf::Closure* done; brpc::Controller* call; Worker* worker; };
        static_assert(std::is_trivially_copyable_v<Command> && std::is_trivially_destructible_v<Command>);
        static_assert(sizeof(Command) <= sizeof(Job::capture) && alignof(Command) <= alignof(std::max_align_t));
        constexpr bool is_read = std::is_same_v<Response, wire::ReadResponse> ||
                                 std::is_same_v<Response, wire::InventoryResponse>;
        const auto lane = key == coordinator_lane ? owner_count() : key % owner_count();
        auto& worker = workers[lane];
        auto* job = worker.stopping.load(std::memory_order_acquire) ? nullptr : worker.reserve(bytes, options.max_bytes);
        if (!job) {
            worker.rejected.fetch_add(1, std::memory_order_relaxed);
            throw Unavailable("metadata I/O queue is full or stopping");
        }
        if (options.express_accounting) options.express_accounting(bytes);
        if constexpr (is_read) {
            if (worker.qos) worker.qos->record_meta_read();
            job->qos_write = false;
            job->qos_active = false;
            job->qos_start_ns = 0;
        } else {
            job->qos_write = (worker.qos != nullptr);
            job->qos_active = job->qos_write;
            job->qos_start_ns = job->qos_write ? worker.qos->begin_meta_write() : 0;
        }
        std::construct_at(reinterpret_cast<Command*>(job->capture.data()), Command{operation, response, done, call, &worker});
        job->bytes = bytes;
        job->poll_after = std::is_same_v<Response, wire::ReadResponse>;
        job->ordered_append = ordered && ordered->wait_timeout_ms();
        if (!job->ordered_append) {
            // Ordinary RPCs retain the direct owner dispatch. They do not pay
            // for an ordered-write callback, deadline, or exception mailbox.
            job->run = [](Call& call) noexcept {
                auto& job = static_cast<Job&>(call);
                auto* command = std::launder(reinterpret_cast<Command*>(job.capture.data()));
                auto& worker = *command->worker;
                {
                    brpc::ClosureGuard guard(command->done);
                    try { storage_result(*command->response, command->operation); }
                    catch (...) { command->call->SetFailed("metadata I/O could not construct a response"); }
                    if (job.qos_write) {
                        worker.qos->end_meta_write(job.bytes, job.qos_start_ns, job.qos_active);
                        job.qos_write = false;
                        job.qos_active = false;
                    }
                }
                std::destroy_at(command); worker.release(job);
            };
            worker.inbox.push(job);
            return;
        }
        job->ordered = ordered;
        job->deadline = Clock::now() + std::chrono::milliseconds(ordered->wait_timeout_ms());
        job->finish = [](Job& job, std::exception_ptr error, bool written) noexcept {
            auto* command = std::launder(reinterpret_cast<Command*>(job.capture.data()));
            auto& worker = *command->worker;
            {
                brpc::ClosureGuard guard(command->done);
                if (!written && !error && job.qos_write && !job.qos_active) {
                    worker.qos->resume_meta_write();
                    job.qos_active = true;
                }
                auto operation = [&](auto* response) { if (error) std::rethrow_exception(error); if (!written) command->operation(response); };
                try { storage_result(*command->response, operation); }
                catch (...) { command->call->SetFailed("metadata I/O could not construct a response"); }
                if (job.qos_write) {
                    worker.qos->end_meta_write(job.bytes, job.qos_start_ns, job.qos_active);
                    job.qos_write = false;
                    job.qos_active = false;
                }
            }
            std::destroy_at(command);
            worker.release(job);
        };
        job->run = [](Call& call) noexcept {
            auto& job = static_cast<Job&>(call);
            auto* command = std::launder(reinterpret_cast<Command*>(job.capture.data()));
            command->worker->order(job);
        };
        worker.inbox.push(job);
    }
};

MetaService::MetaService(const std::filesystem::path& directory,
                         std::function<bool(std::uint64_t, std::stop_token)> admission,
                         MetaIoOptions io) : store_(directory, true), io_(std::make_unique<IoExecutor>(io, store_)), trash_admission_(std::move(admission)) {
    store_.bind_owner(io_.get());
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
MetaService::~MetaService() {
    collector_.request_stop();
    if (collector_.joinable()) collector_.join();
    // Drain accepted RPCs/borrowed maintenance before detaching the store.
    io_.reset();
    store_.bind_owner(nullptr);
}
MetaIoStats MetaService::io_stats() const { return io_->stats(); }
void MetaService::RetireJournal(google::protobuf::RpcController* c, const wire::RetireRequest* q, wire::WriteResponse* r, google::protobuf::Closure* done) {
    complete(*io_, FileReplica::metadata_bucket(q->chunk_id()), q->ByteSizeLong() + 4096, c, r, done, [this, q](auto*) {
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
    complete(*io_, FileReplica::metadata_bucket(request->chunk_id()), request->ByteSizeLong() + 4096, controller, response, done, [this, request](auto* response) {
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
             controller, response, done, [this, request](auto* response) {
        valid_request(*request);
        store_.access(request->chunk_id(), request->pg_epoch(), request->confirm_append(), [&] {
        if (request->confirm_append() && (!request->has_offset() || !request->length() ||
                !store_.journal_head(request->chunk_id())))
            throw Conflict("confirmation requires a journal range");
        if (request->head_only() && request->has_offset()) throw std::invalid_argument("head cannot specify range");
        if (request->has_offset()) {
            if (request->length() > max_chunk_bytes) throw std::invalid_argument("metadata range too large");
            auto range = store_.read_range(request->chunk_id(), request->offset(), request->length());
            response->set_capacity(range.capacity); response->set_sealed(range.sealed);
            response->set_logical_length(range.length); response->set_offset(range.offset);
            response->set_data(range.data); return;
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
        response->set_data(view.data);
        });
    });
}

void MetaService::Write(google::protobuf::RpcController* controller, const wire::WriteRequest* request,
                        wire::WriteResponse* response, google::protobuf::Closure* done) {
    complete(*io_, FileReplica::metadata_bucket(request->chunk_id()), request->ByteSizeLong() + 4096, controller, response, done, [this, request](auto*) {
        valid_request(*request);
        valid_write(request->offset(), request->length(), request->data());
        store_.access(request->chunk_id(), request->pg_epoch(), true, [&] {
            store_.write(request->chunk_id(), request->offset(), request->data(), request->seal());
        });
    }, request);
}

void MetaService::Fence(google::protobuf::RpcController* c, const wire::FenceRequest* q, wire::FenceResponse* r, google::protobuf::Closure* done) {
    complete(*io_, ChunkOwner::coordinator_lane, 3 * q->ByteSizeLong() + 4096, c, r, done, [this, q](auto* r) {
        std::map<std::string, std::string> moved; for (const auto& alias : q->aliases()) if (!moved.emplace(alias.from(), alias.to()).second) throw std::invalid_argument("duplicate PG forwarding alias");
        store_.fence_pg(q->pg_id(), q->expected_epoch(), q->token(), q->mode(), {q->endpoints().begin(), q->endpoints().end()}, moved);
        auto state = store_.pg_state(q->pg_id()); r->mutable_state()->set_epoch(state.epoch); r->mutable_state()->set_token(state.token); r->mutable_state()->set_mode(state.mode);
        for (const auto& endpoint : state.endpoints) r->mutable_state()->add_endpoints(endpoint);
        for (const auto& [from, to] : state.moved) { auto* a = r->mutable_state()->add_aliases(); a->set_from(from); a->set_to(to); }
    });
}
void MetaService::Inventory(google::protobuf::RpcController* c, const wire::InventoryRequest* q, wire::InventoryResponse* r, google::protobuf::Closure* done) {
    complete(*io_, ChunkOwner::coordinator_lane, q->ByteSizeLong() + 4096 + 2 * max_chunk_bytes, c, r, done, [this, q](auto* r) {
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
    complete(*io_, FileReplica::metadata_bucket(q->id()), q->ByteSizeLong() + 4096, c, r, done, [this, q](auto*) { store_.recovery_access(q->id(), q->token(), [&] { store_.seal_journal(q->id()); }); });
}
void MetaService::InstallRoot(google::protobuf::RpcController* c, const wire::InstallRootRequest* q, wire::WriteResponse* r, google::protobuf::Closure* done) {
    complete(*io_, FileReplica::metadata_bucket(q->id()), q->ByteSizeLong() + 4096 + 2 * max_chunk_bytes, c, r, done, [this, q](auto*) {
        View archive{q->capacity(), true, q->data()}; validate_terminal_root(q->id(), archive);
        store_.recovery_access(q->id(), q->token(), [&] {
            try { (void)terminal_root_archive(q->id(), {archive, store_.read(q->id())}); } catch (const NotFound&) {}
            store_.install_terminal(q->id(), q->capacity(), q->data());
        });
    });
}

struct RpcReplica::Impl {
    const std::string endpoint;
    const RpcReplicaOptions options;
    const std::uint64_t epoch;
    const int timeout;
    const int checkpoint_timeout;
    brpc::Channel channel;
    wire::MetaChunkService_Stub stub{&channel};
    std::atomic<std::int64_t> retry_after_ns{0};
    static std::int64_t now_ns() {
        return std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now().time_since_epoch()).count();
    }
    void before() const {
        if (now_ns() < retry_after_ns.load(std::memory_order_relaxed)) throw CoolingDown("metadata endpoint is cooling down after an RPC transport failure");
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
        std::atomic<bool> done{false}; bool started = false, checkpoint = false;
        struct Probe { wire::ReadRequest query; wire::ReadResponse result; };
        std::unique_ptr<Probe> probe;
        WriteCall(Impl& transport, CompletionSignal& completion) : owner(transport), signal(completion) {}
        ~WriteCall() override { if (started) brpc::Join(call.call_id()); }
        void Run() override { done.store(true, std::memory_order_release); signal.notify(); }
        bool ready() const override { return done.load(std::memory_order_acquire); }
        bool confirm_timeout() override {
            if (probe || !request.wait_timeout_ms() || call.ErrorCode() != brpc::ERPCTIMEDOUT) return false;
            // finish() joined the original closure. Bind the read to that
            // exact Chunk, endpoint and epoch, bypassing cooldown once.
            probe = std::make_unique<Probe>();
            auto& q = probe->query;
            q.set_space(request.space()); q.set_chunk_id(request.chunk_id());
            q.set_pg_id(request.pg_id()); q.set_pg_epoch(request.pg_epoch());
            q.set_offset(request.offset()); q.set_length(request.length()); q.set_confirm_append(true);
            call.Reset();
            done.store(false, std::memory_order_release);
            owner.stub.Read(&call, &q, &probe->result, this);
            return true;
        }
        void finish() override {
            brpc::Join(call.call_id());
            if (probe) {
                const auto& r = probe->result;
                check_response(call, r);
                if (!r.has_offset() || r.offset() != request.offset() || !r.has_logical_length() ||
                    r.logical_length() != request.offset() + request.length() || r.sealed() ||
                    r.capacity() < r.logical_length() || r.capacity() > max_chunk_bytes || r.data() != request.data())
                    throw Unavailable("journal heartbeat tail not confirmed");
                owner.retry_after_ns.store(0, std::memory_order_relaxed);
                return;
            }
            // Snapshot lanes retire their own failed position. A background
            // deadline must not put unrelated heartbeat/log owners on this
            // endpoint into the one-second foreground transport cooldown.
            if (!checkpoint) owner.after(call);
            check_response(call, response);
        }
    };

    Impl(const std::string& endpoint, int timeout_ms, std::uint64_t e, RpcReplicaOptions transport)
        : endpoint(endpoint), options(transport), epoch(e), timeout(timeout_ms), checkpoint_timeout(transport.checkpoint_timeout_ms) {
        if (endpoint.empty() || endpoint.size() > 1024 || endpoint.find('\0') != std::string::npos || timeout_ms <= 0) {
            throw std::invalid_argument("invalid metadata endpoint or timeout");
        }
        if (!transport.connection_lanes || transport.connection_lanes > 64)
            throw std::invalid_argument("metadata connection lanes must be 1..64");
        if (checkpoint_timeout <= 0 || checkpoint_timeout > 60000)
            throw std::invalid_argument("checkpoint RPC timeout must be 1..60000 ms");
        brpc::ChannelOptions options;
        options.protocol = brpc::PROTOCOL_BAIDU_STD;
        // Bound persistent connections per endpoint, sharing a lane among
        // clients created by the same fixed OS owner. One global SINGLE
        // socket serializes concurrent small RPCs; per-call POOLED checkout
        // instead contends on bRPC's endpoint-wide SocketPool mutex.
        options.connection_type = brpc::CONNECTION_TYPE_SINGLE;
        options.connection_group = "fha-owner-" + std::to_string(async::Loop::current().token() % transport.connection_lanes);
        options.connect_timeout_ms = timeout_ms;
        options.timeout_ms = timeout_ms;
        // A failed conditional append may already be durable. FHA resolves it.
        options.max_retry = 0;
        if (channel.Init(endpoint.c_str(), &options) != 0) {
            throw std::invalid_argument("could not initialize metadata bRPC channel for " + endpoint);
        }
    }
};

RpcReplica::RpcReplica(const std::string& endpoint, int timeout_ms, std::uint64_t epoch)
    : RpcReplica(endpoint, timeout_ms, epoch, RpcReplicaOptions{}) {}
RpcReplica::RpcReplica(const std::string& endpoint, int timeout_ms, std::uint64_t epoch, RpcReplicaOptions options)
    : impl_(std::make_unique<Impl>(endpoint, timeout_ms, epoch, options)) {}
RpcReplica::~RpcReplica() = default;
Replica::BackgroundFactory RpcReplica::background_factory() const {
    return [endpoint = impl_->endpoint, timeout = impl_->timeout, epoch = impl_->epoch, options = impl_->options] {
        return std::make_shared<RpcReplica>(endpoint, timeout, epoch, options);
    };
}

void RpcReplica::create(const std::string& id, std::uint64_t capacity) { return create_async(id, capacity).get(); }
async::Task<void> RpcReplica::create_async(std::string id, std::uint64_t capacity) {
    valid_capacity(capacity);
    wire::CreateRequest request; request.set_pg_epoch(impl_->epoch);
    request.set_space(std::string(metaspace::name)); request.set_pg_id(metaspace::pg(id)); request.set_chunk_id(id); request.set_capacity(capacity);
    wire::CreateResponse response;
    brpc::Controller controller;
    impl_->before(); co_await async::rpc(controller, [&](google::protobuf::Closure* done) { impl_->stub.Create(&controller, &request, &response, done); }); impl_->after(controller);
    check_response(controller, response);
}

void RpcReplica::create_paxos(const std::string& id, std::uint64_t capacity) { return create_paxos_async(id, capacity).get(); }
async::Task<void> RpcReplica::create_paxos_async(std::string id, std::uint64_t capacity) {
    valid_capacity(capacity);
    wire::CreateRequest request; request.set_pg_epoch(impl_->epoch);
    request.set_space(std::string(metaspace::name)); request.set_pg_id(metaspace::pg(id));
    request.set_chunk_id(id); request.set_capacity(capacity); request.set_paxos(true);
    wire::CreateResponse response; brpc::Controller call;
    impl_->before(); co_await async::rpc(call, [&](google::protobuf::Closure* done) { impl_->stub.Create(&call, &request, &response, done); }); impl_->after(call);
    check_response(call, response);
    if (!response.paxos_guarded()) throw Conflict("FServer lacks guarded Paxos creation support");
}

View RpcReplica::read(const std::string& id) { return read_async(id).get(); }
async::Task<View> RpcReplica::read_async(std::string id) {
    wire::ReadRequest request; request.set_pg_epoch(impl_->epoch);
    request.set_space(std::string(metaspace::name)); request.set_pg_id(metaspace::pg(id)); request.set_chunk_id(id);
    wire::ReadResponse response;
    brpc::Controller controller;
    impl_->before(); co_await async::rpc(controller, [&](google::protobuf::Closure* done) { impl_->stub.Read(&controller, &request, &response, done); }); impl_->after(controller);
    check_response(controller, response);
    if (!response.capacity() || response.capacity() > max_chunk_bytes || response.data().size() > response.capacity() ||
        !response.has_logical_length() || response.logical_length() != response.data().size()) {
        throw Corrupt("invalid metadata snapshot response");
    }
    co_return {response.capacity(), response.sealed(), std::move(*response.mutable_data())};
}

async::Task<View> RpcReplica::probe_read_async(std::string id) {
    wire::ReadRequest request; request.set_pg_epoch(impl_->epoch);
    request.set_space(std::string(metaspace::name)); request.set_pg_id(metaspace::pg(id)); request.set_chunk_id(id);
    wire::ReadResponse response; brpc::Controller controller;
    // Only an explicit recovery probe bypasses the local circuit breaker.
    // Keep the normal deadline and require a complete validated response.
    co_await async::rpc(controller, [&](google::protobuf::Closure* done) { impl_->stub.Read(&controller, &request, &response, done); });
    impl_->after(controller);
    if (!controller.Failed()) impl_->retry_after_ns.store(0, std::memory_order_relaxed);
    check_response(controller, response);
    if (!response.capacity() || response.capacity() > max_chunk_bytes || response.data().size() > response.capacity() ||
        !response.has_logical_length() || response.logical_length() != response.data().size())
        throw Corrupt("invalid metadata snapshot probe response");
    co_return View{response.capacity(), response.sealed(), std::move(*response.mutable_data())};
}

RangeView RpcReplica::read_range(const std::string& id, std::uint64_t offset, std::uint64_t length) { return read_range_async(id, offset, length).get(); }
async::Task<RangeView> RpcReplica::read_range_async(std::string id, std::uint64_t offset, std::uint64_t length) {
    if (length > max_chunk_bytes || offset > max_chunk_bytes) throw std::invalid_argument("invalid metadata range");
    wire::ReadRequest request; request.set_pg_epoch(impl_->epoch); request.set_space(std::string(metaspace::name));
    request.set_pg_id(metaspace::pg(id)); request.set_chunk_id(id); request.set_offset(offset); request.set_length(length);
    wire::ReadResponse response; brpc::Controller controller;
    impl_->before(); co_await async::rpc(controller, [&](google::protobuf::Closure* done) { impl_->stub.Read(&controller, &request, &response, done); }); impl_->after(controller); check_response(controller, response);
    if (!response.has_offset() || response.offset() != offset || !response.has_logical_length() || !response.capacity() || response.capacity() > max_chunk_bytes ||
        response.logical_length() > response.capacity() ||
        response.data().size() != (offset < response.logical_length() ? std::min(length, response.logical_length() - offset) : 0)) throw Corrupt("invalid metadata range response");
    co_return {response.capacity(), response.logical_length(), offset, response.sealed(), std::move(*response.mutable_data())};
}

void RpcReplica::create_journal(const std::string& id, std::uint64_t capacity) { return create_journal_async(id, capacity).get(); }
async::Task<void> RpcReplica::create_journal_async(std::string id, std::uint64_t capacity) {
    valid_capacity(capacity);
    wire::CreateRequest request; request.set_pg_epoch(impl_->epoch);
    request.set_space(std::string(metaspace::name)); request.set_pg_id(metaspace::pg(id)); request.set_chunk_id(id);
    request.set_capacity(capacity); request.set_journal(true);
    wire::CreateResponse response; brpc::Controller controller;
    impl_->before(); co_await async::rpc(controller, [&](google::protobuf::Closure* done) { impl_->stub.Create(&controller, &request, &response, done); }); impl_->after(controller); check_response(controller, response);
}

Head RpcReplica::head(const std::string& id) { return head_async(id).get(); }
async::Task<Head> RpcReplica::head_async(std::string id) {
    wire::ReadRequest request; request.set_pg_epoch(impl_->epoch);
    request.set_space(std::string(metaspace::name)); request.set_pg_id(metaspace::pg(id)); request.set_chunk_id(id); request.set_head_only(true);
    wire::ReadResponse response;
    brpc::Controller controller;
    impl_->before(); co_await async::rpc(controller, [&](google::protobuf::Closure* done) { impl_->stub.Read(&controller, &request, &response, done); }); impl_->after(controller);
    check_response(controller, response);
    // An older peer can ignore head_only and return a full snapshot. Requiring
    // length presence avoids mistaking that reply (including empty data) for a head.
    if (!response.has_logical_length() || !response.data().empty() || !response.capacity() ||
        response.capacity() > max_chunk_bytes || response.logical_length() > response.capacity()) {
        throw Corrupt("invalid metadata head response");
    }
    co_return {response.capacity(), response.sealed(), response.logical_length()};
}

async::Task<Head> RpcReplica::probe_head_async(std::string id) {
    wire::ReadRequest request; request.set_pg_epoch(impl_->epoch);
    request.set_space(std::string(metaspace::name)); request.set_pg_id(metaspace::pg(id)); request.set_chunk_id(id); request.set_head_only(true);
    wire::ReadResponse response; brpc::Controller controller;
    // A cutover makes one fresh attempt, with the regular RPC deadline. Normal
    // operations keep their cooldown to avoid amplifying an offline timeout.
    co_await async::rpc(controller, [&](google::protobuf::Closure* done) { impl_->stub.Read(&controller, &request, &response, done); });
    impl_->after(controller);
    if (!controller.Failed()) impl_->retry_after_ns.store(0, std::memory_order_relaxed);
    check_response(controller, response);
    if (!response.has_logical_length() || !response.data().empty() || !response.capacity() ||
        response.capacity() > max_chunk_bytes || response.logical_length() > response.capacity())
        throw Corrupt("invalid metadata probe response");
    co_return Head{response.capacity(), response.sealed(), response.logical_length()};
}

std::unique_ptr<PendingWrite> RpcReplica::begin_write(const std::string& id, std::uint64_t offset,
                                                      std::string_view data, bool seal, CompletionSignal& signal) {
    return start_write(id, offset, data, seal, signal, false);
}
std::unique_ptr<PendingWrite> RpcReplica::begin_append(const std::string& id, std::uint64_t offset,
                                                       std::string_view data, CompletionSignal& signal) {
    return start_write(id, offset, data, false, signal, true);
}
std::unique_ptr<PendingWrite> RpcReplica::start_write(const std::string& id, std::uint64_t offset,
                                                      std::string_view data, bool seal, CompletionSignal& signal, bool ordered, bool checkpoint) {
    valid_write(offset, data.size(), data); impl_->before();
    auto pending = std::make_unique<Impl::WriteCall>(*impl_, signal);
    pending->checkpoint = checkpoint;
    if (checkpoint) pending->call.set_timeout_ms(impl_->checkpoint_timeout);
    auto& request = pending->request; request.set_pg_epoch(impl_->epoch);
    request.set_space(std::string(metaspace::name)); request.set_pg_id(metaspace::pg(id)); request.set_chunk_id(id);
    request.set_offset(offset); request.set_length(data.size()); request.set_seal(seal);
    if (ordered) request.set_wait_timeout_ms(std::min(impl_->timeout, 60000));
    if (!data.empty()) request.set_data(data.data(), data.size());
    pending->started = true;
    impl_->stub.Write(&pending->call, &request, &pending->response, pending.get());
    return pending;
}

std::unique_ptr<PendingWrite> RpcReplica::begin_checkpoint_write(const std::string& id, std::uint64_t offset,
                                                               std::string_view data, CompletionSignal& signal) {
    if (data.size() > 128 * 1024) throw std::invalid_argument("checkpoint write exceeds 128 KiB I/O quantum");
    return start_write(id, offset, data, false, signal, false, true);
}

void RpcReplica::write(const std::string& id, std::uint64_t offset, std::string_view data, bool seal) { return write_async(id, offset, std::string(data), seal).get(); }
async::Task<void> RpcReplica::write_async(std::string id, std::uint64_t offset, std::string data, bool seal) {
    valid_write(offset, data.size(), data);
    wire::WriteRequest request; request.set_pg_epoch(impl_->epoch);
    request.set_space(std::string(metaspace::name)); request.set_pg_id(metaspace::pg(id)); request.set_chunk_id(id); request.set_offset(offset);
    request.set_length(data.size()); request.set_seal(seal);
    if (!data.empty()) request.set_data(data.data(), data.size());
    wire::WriteResponse response;
    brpc::Controller controller;
    impl_->before(); co_await async::rpc(controller, [&](google::protobuf::Closure* done) { impl_->stub.Write(&controller, &request, &response, done); }); impl_->after(controller);
    check_response(controller, response);
}
} // namespace chunkstore::fha

namespace chunkstore::fha {
void RpcReplica::retire_journal(const std::string& id) { return retire_journal_async(id).get(); }
async::Task<void> RpcReplica::retire_journal_async(std::string id) {
    impl_->before(); wire::RetireRequest request; wire::WriteResponse response; brpc::Controller call;
    request.set_space(std::string(metaspace::name)); request.set_chunk_id(id); request.set_pg_id(metaspace::pg(id)); request.set_pg_epoch(impl_->epoch);
    co_await async::rpc(call, [&](google::protobuf::Closure* done) { impl_->stub.RetireJournal(&call, &request, &response, done); }); impl_->after(call); check_response(call, response);
}
}
