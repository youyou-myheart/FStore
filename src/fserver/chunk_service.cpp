#include "fserver/chunk_service.hpp"
#include "fserver/chunk_store.hpp"
#include "common/mpsc_inbox.hpp"
#include "common/owner_fd.hpp"
#include "fserver/chunk_repair.hpp"
#include "common/chunk_id.hpp"
#include "common/metaspace.hpp"
#include "common/rpc/chunk_rpc_limits.hpp"
#include "chunk.pb.h"
#include "fha/fha_storage_rpc.hpp"

#include <brpc/closure_guard.h>
#include <brpc/controller.h>
#include <brpc/protocol.h>
#include <butil/crc32c.h>
#include <bthread/processor.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <deque>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <cstdlib>
#include <list>
#include <mutex>
#include <optional>
#include <span>
#include <system_error>
#include <thread>
#include <unordered_map>
#include <vector>

namespace {
namespace rpc = chunkstore::rpc::v1;
using chunkstore::TrafficLane;
using chunkstore::WorkerPolling;
using PollTime = std::chrono::microseconds;

class CountedDone final : public google::protobuf::Closure {
public:
    CountedDone(std::atomic<unsigned>& count, google::protobuf::Closure* done)
        : count_(count), done_(done) {}
    void Run() override {
        auto* done = done_;
        --count_;
        delete this;
        done->Run();
    }
private:
    std::atomic<unsigned>& count_;
    google::protobuf::Closure* done_;
};

void fail(rpc::Status& status, rpc::Code code, const char* message) {
    status.set_code(code);
    status.set_message(message);
}

template<class Operation>
void complete(google::protobuf::Closure* done, rpc::Status& status, Operation operation) {
    brpc::ClosureGuard guard(done);
    try {
        operation();
    } catch (const chunkstore::ResourceExhausted& e) {
        fail(status, rpc::RESOURCE_EXHAUSTED, e.what());
    } catch (const chunkstore::RestoreConflict& e) {
        fail(status, rpc::RESTORE_CONFLICT, e.what());
    } catch (const chunkstore::RepairConflict& e) {
        fail(status, rpc::REPAIR_CONFLICT, e.what());
    } catch (const chunkstore::ChunkDeleted& e) {
        fail(status, rpc::DELETED, e.what());
    } catch (const chunkstore::ChunkSealed&) {
        fail(status, rpc::SEALED, "chunk was sealed for PG repair");
    } catch (const chunkstore::ChunkFrozen&) {
        fail(status, rpc::FROZEN, "chunk is frozen");
    } catch (const chunkstore::WriteUnavailable& e) {
        fail(status, rpc::WRITE_UNAVAILABLE, e.what());
    } catch (const chunkstore::ChunkFull& e) {
        fail(status, rpc::CHUNK_FULL, e.what());
    } catch (const chunkstore::CapacityMismatch& e) {
        fail(status, rpc::CAPACITY_MISMATCH, e.what());
    } catch (const chunkstore::LengthMismatch& e) {
        fail(status, rpc::LENGTH_MISMATCH, e.what());
    } catch (const std::invalid_argument& e) {
        fail(status, rpc::INVALID_ARGUMENT, e.what());
    } catch (const std::out_of_range&) {
        fail(status, rpc::OUT_OF_RANGE, "read exceeds published chunk length");
    } catch (const std::length_error&) {
        fail(status, rpc::TOO_LARGE, "chunk size limit exceeded");
    } catch (const std::system_error& e) {
        if (e.code() == std::errc::no_such_file_or_directory) {
            fail(status, rpc::NOT_FOUND, "chunk not found");
        } else {
            fail(status, rpc::STORAGE_ERROR, "storage I/O failed");
        }
    } catch (const std::exception&) {
        fail(status, rpc::STORAGE_ERROR, "service operation failed");
    }
}

class Service final : public rpc::ChunkService, public chunkstore::ChunkOwner {
public:
    Service(chunkstore::ChunkStore& store, unsigned workers, unsigned concurrency, WorkerPolling polling,
            chunkstore::fha::FileReplica* metadata = nullptr)
        : store_(store), metadata_(metadata), repairs_(store, metadata), online_limit_(concurrency), waiting_limit_(concurrency / 2),
          worker_count_(workers), polling_(polling), queues_(std::make_unique<Worker[]>(workers + 1)) {
        for (unsigned i = 0; i < senders_.size(); ++i) {
            senders_[i] = std::jthread([this, i](std::stop_token stop) {
                auto& queue = sends_[i];
                std::unique_lock lock(sender_mutex_);
                while (sender_available_.wait(lock, stop, [&] { return !queue.empty(); })) {
                    auto job = std::move(queue.front());
                    queue.pop_front();
                    lock.unlock();
                    job();
                    lock.lock();
                }
            });
        }
        workers_.reserve(workers + 1);
        for (unsigned i = 0; i <= workers; ++i) {
            workers_.emplace_back([this, i](std::stop_token stop) {
                Scope owner(*this, i == worker_count_ ? coordinator_lane : i);
                work(queues_[i], stop, i < polling_.workers ? polling_.budget : PollTime::zero());
            });
        }
        try { store_.bind_owner(this); }
        catch (...) { store_.bind_owner(nullptr); throw; }
    }
    ~Service() override {
        // Server Stop/Join precedes this destructor. Coordinators must finish
        // their borrowed owner calls before any storage worker is stopped.
        store_.stop_background();
        for (auto& sender : senders_) sender.request_stop();
        sender_available_.notify_all();
        for (auto& sender : senders_) if (sender.joinable()) sender.join();
        repairs_.stop();
        store_.bind_owner(nullptr);
        for (auto& worker : workers_) worker.request_stop();
        workers_.clear();
    }
    unsigned lane(std::string_view id) const noexcept override {
        auto& binding = owners_[std::hash<std::string_view>{}(id) % owners_.size()];
        auto owner = binding.load(std::memory_order_acquire);
        if (!owner) {
            // Distribute the first few active buckets without migrating an
            // existing Chunk. Zero means unbound; stored lane numbers are +1.
            const auto candidate = next_owner_.fetch_add(1, std::memory_order_relaxed) % worker_count_ + 1;
            if (binding.compare_exchange_strong(owner, candidate, std::memory_order_acq_rel, std::memory_order_acquire))
                owner = candidate;
        }
        return owner - 1;
    }

    void ListLocalPGs(google::protobuf::RpcController* controller, const rpc::ListLocalPGsRequest* request,
                      rpc::ListLocalPGsResponse* response, google::protobuf::Closure* done) override {
        submit(controller, done, *response->mutable_status(), [this, request, response] {
            const auto pgs = store_.inventory().list(request->start(), request->limit() ? request->limit() : 100);
            for (const auto& pg : pgs) {
                auto* item = response->add_pgs(); item->set_pg_id(pg.id); item->set_chunk_count(pg.count); item->set_open_count(pg.open_count);
            }
            if (!pgs.empty() && pgs.back().id + 1 < chunkstore::global_pg_count) response->set_next_start(pgs.back().id + 1);
        });
    }
    void GetPGInventory(google::protobuf::RpcController* controller, const rpc::PGInventoryRequest* request,
                        rpc::PGInventoryResponse* response, google::protobuf::Closure* done) override {
        submit(controller, done, *response->mutable_status(), [this, request, response] {
            if (!request->only_chunk().empty()) {
                const auto& id = request->only_chunk();
                std::optional<chunkstore::ReplicaInfo> info;
                if (request->metadata()) {
                    if (!metadata_ || chunkstore::metaspace::pg(id) != request->pg_id()) throw std::invalid_argument("wrong metadata PG");
                    const auto pg = metadata_->pg_state(request->pg_id());
                    response->set_pg_epoch(pg.epoch); response->set_mode(static_cast<rpc::PGFenceMode>(pg.mode)); response->set_recovery_token(pg.token);
                    if (metadata_->journal_retired(id)) {
                        auto* item = response->add_chunks(); item->set_chunk_id(id); item->set_has_lengths(true); item->set_retired(true);
                        chunkstore::detail::set_wire_state(*item, chunkstore::State::Sealed); return;
                    }
                    if (const auto head = metadata_->journal_head(id)) info = {head->length, head->capacity,
                        head->sealed ? chunkstore::State::Sealed : chunkstore::State::Open};
                } else {
                    if (chunkstore::ChunkId::parse(id).pg() != request->pg_id()) throw std::invalid_argument("wrong Chunk PG");
                    const auto pg = store_.inventory().page(request->pg_id(), "", 1);
                    response->set_pg_epoch(pg.epoch); response->set_mode(static_cast<rpc::PGFenceMode>(pg.mode));
                    if(store_.inventory().deleted(id)) {
                        auto* item=response->add_chunks();item->set_chunk_id(id);item->set_deleted(true);return;
                    }
                    try { info = store_.inspect_chunk(id, pg.epoch); }
                    catch (const std::system_error& e) { if (e.code().value() != ENOENT) throw; }
                }
                if (info) {
                    auto* item = response->add_chunks(); item->set_chunk_id(id); item->set_has_lengths(true);
                    item->set_length(info->length); item->set_capacity(info->capacity); chunkstore::detail::set_wire_state(*item, info->state);
                    if (request->has_digest_length()) {
                        if (!chunkstore::is_closed(info->state) || request->digest_length() > info->length) throw chunkstore::RepairConflict("digest requires a closed prefix");
                        std::uint32_t crc = 0;
                        if (request->metadata()) {
                            store_.traffic().acquire(TrafficLane::CopyNormal, info->length);
                            metadata_->on_owner(id, [&] {
                                const auto snapshot = metadata_->journal_snapshot(id);
                                crc = butil::crc32c::Value(snapshot.data.data(), request->digest_length());
                            });
                        } else {
                            chunkstore::ReplicaInfo stable;
                            chunkstore::OwnerFD fd(store_, id, store_.open_snapshot(id, stable, response->pg_epoch()));
                            if (stable.length != info->length || stable.capacity != info->capacity) throw chunkstore::RepairConflict("digest snapshot changed");
                            std::array<char, 65536> bytes{};
                            for (std::uint64_t offset = 0; offset < request->digest_length();) {
                                const auto size = std::min<std::uint64_t>(bytes.size(), request->digest_length() - offset);
                                store_.traffic().acquire(TrafficLane::CopyNormal, size);
                                const auto count = store_.on_owner(id, [&] { return ::pread(fd.get(), bytes.data(), size, offset); });
                                if (count < 0 && errno == EINTR) continue;
                                if (count <= 0) throw std::system_error(count == 0 ? EIO : errno, std::generic_category(), "digest Chunk");
                                crc = butil::crc32c::Extend(crc, bytes.data(), count); offset += count;
                            }
                        }
                        item->set_crc32c(crc);
                    }
                }
                return;
            }
            if (request->metadata()) {
                if (!metadata_ || !chunkstore::metaspace::contains(request->pg_id())) throw std::invalid_argument("invalid metadata inventory PG");
                const auto limit = request->limit() ? request->limit() : 100;
                const auto pg = metadata_->pg_state(request->pg_id());
                response->set_pg_epoch(pg.epoch); response->set_mode(static_cast<rpc::PGFenceMode>(pg.mode)); response->set_recovery_token(pg.token);
                const auto page = metadata_->inventory(request->pg_id(), request->after_chunk(), limit);
                for (const auto& head : page) {
                    if (head.paxos) continue;
                    auto* item = response->add_chunks(); item->set_chunk_id(head.id); item->set_retired(head.retired);
                    chunkstore::detail::set_wire_state(*item, head.sealed ? chunkstore::State::Sealed : chunkstore::State::Open);
                    item->set_length(head.length); item->set_capacity(head.capacity); item->set_has_lengths(true);
                }
                if (page.size() == limit) response->set_next_chunk(page.back().id);
                return;
            }
            const auto page = store_.inventory().page(request->pg_id(), request->after_chunk(), request->limit() ? request->limit() : 100);
            for (const auto& chunk : page.chunks) {
                std::optional<chunkstore::ReplicaInfo> info;
                if (request->include_lengths()) {
                    try { info = store_.inspect_chunk(chunk.id, page.epoch); }
                    catch (const std::system_error& e) { if (e.code().value() == ENOENT) continue; throw; }
                }
                auto* item = response->add_chunks(); item->set_chunk_id(chunk.id);
                chunkstore::detail::set_wire_state(*item, info ? info->state : chunk.state);
                if (info) { item->set_length(info->length); item->set_capacity(info->capacity); item->set_has_lengths(true); }
            }
            if (page.next) response->set_next_chunk(*page.next);
            response->set_chunk_count(page.count); response->set_open_count(page.open_count); response->set_generation(page.generation);
            response->set_recovery_token(page.token); response->set_pg_epoch(page.epoch); response->set_mode(static_cast<rpc::PGFenceMode>(page.mode));
        });
    }
    void SetPGFence(google::protobuf::RpcController* controller, const rpc::PGFenceRequest* request,
                    rpc::PGFenceResponse* response, google::protobuf::Closure* done) override {
        FencePG(controller, request, response, done);
    }
    void FencePG(google::protobuf::RpcController* controller, const rpc::PGFenceRequest* request,
                  rpc::PGFenceResponse* response, google::protobuf::Closure* done) override {
        submit(controller, done, *response->mutable_status(), [this, request] {
            store_.inventory().fence(request->pg_id(), request->recovery_token(), request->expected_epoch(),
                                     static_cast<chunkstore::PGMode>(request->mode()));
        });
    }
    void RepairPG(google::protobuf::RpcController* controller, const rpc::RepairPGRequest* request,
                  rpc::RepairPGResponse* response, google::protobuf::Closure* done) override {
        brpc::ClosureGuard guard(done);
        if (!accept_protocol(*static_cast<brpc::Controller*>(controller))) return;
        auto& status = *response->mutable_status();
        if (!rpc::CopyPriority_IsValid(request->priority())) { fail(status, rpc::INVALID_ARGUMENT, "invalid copy priority"); return; }
        try {
            std::lock_guard lock(sender_mutex_);
            auto& queue = sends_[request->priority()];
            if (queue.size() >= 4) { fail(status, rpc::WRITE_UNAVAILABLE, "copy queue full"); return; }
            queue.emplace_back([this, request, response, done, &status] {
                complete(done, status, [&] { chunkstore::push_pg(store_, *request, *response); });
            });
            guard.release(); sender_available_.notify_all();
        } catch (const std::exception& error) { fail(status, rpc::REPAIR_FAILED, error.what()); }
    }

    void SealPG(google::protobuf::RpcController* controller, const rpc::SealPGRequest* request,
                rpc::PGInventoryResponse* response, google::protobuf::Closure* done) override {
        brpc::ClosureGuard guard(done);
        if (!accept_protocol(*static_cast<brpc::Controller*>(controller))) return;
        auto& status = *response->mutable_status();
        try {
            std::lock_guard lock(sender_mutex_);
            auto& queue = sends_[rpc::NORMAL];
            if (queue.size() >= 4) { fail(status, rpc::WRITE_UNAVAILABLE, "copy queue full"); return; }
            queue.emplace_back([this, request, response, done, &status] {
                complete(done, status, [&] { chunkstore::seal_pg(store_, *request, *response); });
            });
            guard.release(); sender_available_.notify_all();
        } catch (const std::exception& error) { fail(status, rpc::REPAIR_FAILED, error.what()); }
    }

    void GetTrafficStats(google::protobuf::RpcController* controller, const rpc::TrafficStatsRequest*,
                         rpc::TrafficStatsResponse* response, google::protobuf::Closure* done) override {
        brpc::ClosureGuard guard(done);
        if (!accept_protocol(*static_cast<brpc::Controller*>(controller))) return;
        const auto stats = store_.traffic().stats();
        response->set_bytes_per_second(stats.bytes_per_second);
        const std::array lanes{response->mutable_online(), response->mutable_trash(),
                               response->mutable_copy_normal(), response->mutable_copy_high(),
                               response->mutable_copy_low()};
        for (std::size_t i = 0; i < lanes.size(); ++i) {
            lanes[i]->set_granted_bytes(stats.granted[i]);
            lanes[i]->set_pending(stats.pending[i]);
        }
    }

    void RepairChunk(google::protobuf::RpcController* controller, const rpc::RepairRequest* request,
                     rpc::RepairResponse* response, google::protobuf::Closure* done) override {
        brpc::ClosureGuard guard(done);
        if (!accept_protocol(*static_cast<brpc::Controller*>(controller))) {
            return;
        }
        auto& status = *response->mutable_status();
        if (!rpc::CopyPriority_IsValid(request->priority())) {
            fail(status, rpc::INVALID_ARGUMENT, "invalid replication priority");
            return;
        }
        try {
            std::lock_guard lock(sender_mutex_);
            auto& queue = sends_[request->priority()];
            if (queue.size() >= 4) {
                fail(status, rpc::WRITE_UNAVAILABLE, "replication priority queue is full");
                return;
            }
            queue.emplace_back([this, request, response, done, &status] {
                complete(done, status, [&] { chunkstore::push_replica(store_, *request, *response, metadata_); });
            });
            guard.release();
            sender_available_.notify_all();
        } catch (const std::exception& e) {
            fail(status, rpc::REPAIR_FAILED, e.what());
        }
    }

    void ReceiveRepairBlock(google::protobuf::RpcController* controller, const rpc::RepairBlock* block,
                            rpc::RepairResponse* response, google::protobuf::Closure* done) override {
        if (!rpc::CopyPriority_IsValid(block->priority())) {
            brpc::ClosureGuard guard(done);
            fail(*response->mutable_status(), rpc::INVALID_ARGUMENT, "invalid replication priority");
            return;
        }
        const auto bytes = static_cast<brpc::Controller*>(controller)->request_attachment().size();
        submit(controller, done, *response->mutable_status(), [this, controller, block, response] {
            auto& call = *static_cast<brpc::Controller*>(controller);
            response->set_length(repairs_.receive(*block, call.request_attachment()));
            response->set_suggested_block_bytes(chunkstore::repair_block_size(store_.traffic()));
        }, &block->chunk_id(), chunkstore::copy_lane(block->priority()), bytes);
    }

    void CreateChunk(google::protobuf::RpcController* controller, const rpc::CreateRequest* request,
                     rpc::CreateResponse* response, google::protobuf::Closure* done) override {
        submit(controller, done, *response->mutable_status(), [this, request, response] {
            chunkstore::detail::set_wire_state(*response, store_.create_chunk(request->chunk_id(), request->capacity(), request->pg_epoch()));
            response->set_capacity(request->capacity());
        }, &request->chunk_id());
    }

    void Append(google::protobuf::RpcController* controller, const rpc::AppendRequest* request,
                rpc::AppendResponse* response, google::protobuf::Closure* done) override {
        auto& status = *response->mutable_status();
        brpc::ClosureGuard guard(done);
        auto& call = *static_cast<brpc::Controller*>(controller);
        if (!accept_protocol(call)) {
            return;
        }
        const auto& data = call.request_attachment();
        if (request->length() > chunkstore::max_rpc_payload ||
            data.size() > chunkstore::max_rpc_payload) {
            fail(status, rpc::TOO_LARGE, "append exceeds RPC payload limit");
            return;
        }
        if (request->length() != data.size()) {
            fail(status, rpc::INVALID_ARGUMENT, "append attachment length mismatch");
            return;
        }
        if (!request->has_offset() || !request->has_wait_timeout_ms() || data.empty() ||
            request->wait_timeout_ms() > chunkstore::max_gap_wait_ms) {
            fail(status, rpc::INVALID_ARGUMENT, "append requires offset, timeout (0..60000 ms), and data");
            return;
        }
        const auto timeout = request->wait_timeout_ms();
        const auto deadline = timeout == 0 ? Clock::time_point::max() :
            Clock::now() + std::chrono::milliseconds(timeout);
        auto* counted = reserve(guard, done, status, TrafficLane::Online);
        if (counted) admit(guard, status, &request->chunk_id(),
                        Job{{}, &data, response, counted, request->offset(), deadline, rpc::OK, request->pg_epoch()},
                        counted, TrafficLane::Online, data.size());
    }

    void SyncChunk(google::protobuf::RpcController* controller, const rpc::SyncRequest* request,
                   rpc::SyncResponse* response, google::protobuf::Closure* done) override {
        submit(controller, done, *response->mutable_status(), [this, request, response] {
            response->set_length(store_.sync_chunk(request->chunk_id(),
                request->has_expected_length() ? std::optional<std::uint64_t>(request->expected_length()) : std::nullopt,
                request->pg_epoch()));
        }, &request->chunk_id());
    }

    void ReadChunk(google::protobuf::RpcController* controller, const rpc::ReadRequest* request,
                   rpc::ReadResponse* response, google::protobuf::Closure* done) override {
        auto& status = *response->mutable_status();
        submit(controller, done, status, [this, controller, request, response, &status] {
            if (request->length() > chunkstore::max_rpc_payload) {
                fail(status, rpc::TOO_LARGE, "read exceeds RPC payload limit");
                return;
            }
            const auto length = static_cast<std::size_t>(request->length());
            auto* brpc_controller = static_cast<brpc::Controller*>(controller);
            if (length == 0) {
                chunkstore::detail::set_wire_state(*response, store_.read_chunk(request->chunk_id(), request->offset(), std::span<char>{}, request->pg_epoch()));
                return;
            }
            auto data = std::make_unique_for_overwrite<char[]>(length);
            chunkstore::detail::set_wire_state(*response, store_.read_chunk(request->chunk_id(), request->offset(), std::span(data.get(), length), request->pg_epoch()));
            if (brpc_controller->response_attachment().append_user_data(
                    data.get(), length, [](void* p) { delete[] static_cast<char*>(p); }) != 0) {
                fail(status, rpc::STORAGE_ERROR, "could not attach read data");
                return;
            }
            data.release();
        }, &request->chunk_id(), TrafficLane::Online, std::min<std::uint64_t>(request->length(), chunkstore::max_rpc_payload));
    }

    void DeleteChunk(google::protobuf::RpcController* controller, const rpc::ChunkRequest* request,
                     rpc::DeleteResponse* response, google::protobuf::Closure* done) override {
        submit(controller, done, *response->mutable_status(), [this, request, response] {
            response->set_deleted_at_ns(store_.delete_chunk(request->chunk_id(), request->pg_epoch(), request->permanent()));
            response->set_permanent(request->permanent());
            repairs_.discard(request->chunk_id());
        }, &request->chunk_id(), request->permanent()?TrafficLane::Trash:TrafficLane::Online);
    }

    void RestoreChunk(google::protobuf::RpcController* controller, const rpc::RestoreRequest* request,
                      rpc::RestoreResponse* response, google::protobuf::Closure* done) override {
        submit(controller, done, *response->mutable_status(), [this, request, response] {
            chunkstore::detail::set_wire_state(*response, store_.restore_chunk(request->chunk_id(), request->deleted_at_ns(), request->pg_epoch()));
        }, &request->chunk_id());
    }

    void FreezeChunk(google::protobuf::RpcController* controller, const rpc::ChunkRequest* request,
                     rpc::FreezeResponse* response, google::protobuf::Closure* done) override {
        submit(controller, done, *response->mutable_status(), [this, request, response] {
            response->set_length(store_.freeze_chunk(request->chunk_id(), std::nullopt, request->pg_epoch()));
        }, &request->chunk_id());
    }

    void SealChunk(google::protobuf::RpcController* controller, const rpc::SealChunkRequest* request,
                   rpc::SealResponse* response, google::protobuf::Closure* done) override {
        submit(controller, done, *response->mutable_status(), [this, request, response] {
            if (request->online_repair()) {
                if (request->recovery_token() || request->has_expected_length())
                    throw std::invalid_argument("invalid online SealChunk parameters");
                if (request->metadata() && !metadata_) throw std::invalid_argument("metadata store unavailable");
                if (request->metadata()) {
                    metadata_->access(request->chunk_id(), request->pg_epoch(), true, [&] { response->set_length(metadata_->seal_journal(request->chunk_id())); }); return;
                }
                response->set_length(store_.seal_for_repair(request->chunk_id(), request->pg_epoch()));
                return;
            }
            if (request->metadata() || request->pg_epoch()) throw std::invalid_argument("invalid recovery SealChunk parameters");
            response->set_length(store_.seal_chunk(request->chunk_id(), request->recovery_token(),
                request->has_expected_length() ? std::optional<std::uint64_t>(request->expected_length()) : std::nullopt));
        }, &request->chunk_id(), TrafficLane::CopyNormal);
    }

    void FreezeChunkAtLength(google::protobuf::RpcController* controller,
                             const rpc::FreezeAtLengthRequest* request, rpc::FreezeResponse* response,
                             google::protobuf::Closure* done) override {
        submit(controller, done, *response->mutable_status(), [this, request, response] {
            response->set_length(store_.freeze_chunk(request->chunk_id(), request->expected_length(), request->pg_epoch()));
        }, &request->chunk_id());
    }

private:
    static constexpr std::size_t max_group_requests = 32;

    using Clock = std::chrono::steady_clock;

    struct Job {
        std::function<void()> operation;
        const butil::IOBuf* data = nullptr;
        rpc::AppendResponse* response = nullptr;
        google::protobuf::Closure* done = nullptr;
        std::uint64_t offset = 0;
        Clock::time_point deadline = Clock::time_point::max();
        rpc::Code rejection = rpc::OK;
        std::uint64_t pg_epoch = 0;
    };

    struct WriteQueue;
    struct Ready {
        std::function<void()> read;
        const std::string* chunk_id = nullptr;
        WriteQueue* writes = nullptr;
        Clock::time_point deadline = Clock::time_point::max();
    };

    struct WriteQueue {
        std::list<Job> pending;
        std::optional<std::list<Ready>::iterator> parked;
    };

    struct Submission {
        const std::string* id;
        Job job;
        rpc::Status* status;
        google::protobuf::Closure* done;
        Submission* next = nullptr;
    };

    struct alignas(64) Worker {
        chunkstore::MpscInbox<Call> maintenance;
        chunkstore::MpscInbox<Submission> inbox;
        std::list<Ready> ready;
        std::list<Ready> parked;
        std::unordered_map<std::string, WriteQueue> writes;
    };

    static bool accept_protocol(brpc::Controller& call) {
        // bRPC recognizes HTTP even when enabled_protocols lists only baidu_std.
        if (call.request_protocol() == brpc::PROTOCOL_BAIDU_STD) {
            return true;
        }
        call.SetFailed("ChunkService requires baidu_std");
        return false;
    }

    template<class Operation>
    void submit(google::protobuf::RpcController* controller, google::protobuf::Closure* done,
                rpc::Status& status, Operation operation, const std::string* id = nullptr,
                TrafficLane lane = TrafficLane::Online, std::uint64_t bytes = 0) {
        brpc::ClosureGuard guard(done);
        if (!accept_protocol(*static_cast<brpc::Controller*>(controller))) {
            return;
        }
        auto* counted = reserve(guard, done, status, lane);
        if (!counted) return;
        try {
            admit(guard, status, id, Job{[counted, &status, operation = std::move(operation)] {
                complete(counted, status, operation);
            }}, counted, lane, bytes);
        } catch (const std::bad_alloc&) {
            fail(status, rpc::WRITE_UNAVAILABLE, "could not allocate storage operation");
        }
    }

    CountedDone* reserve(brpc::ClosureGuard& guard, google::protobuf::Closure* done,
                                       rpc::Status& status, TrafficLane lane) {
        auto& counter = in_flight_[chunkstore::lane_index(lane)];
        const auto limit = lane == TrafficLane::Online ? online_limit_ : 4u;
        if (counter.fetch_add(1) >= limit) {
            --counter;
            fail(status, rpc::WRITE_UNAVAILABLE, "traffic class concurrency limit reached");
            return nullptr;
        }
        auto* wrapper = new (std::nothrow) CountedDone(counter, done);
        if (!wrapper) {
            --counter;
            fail(status, rpc::WRITE_UNAVAILABLE, "could not allocate RPC completion");
            return nullptr;
        }
        guard.release();
        guard.reset(wrapper);
        return wrapper;
    }

    void post(unsigned index, Call& call) override {
        queues_[index].maintenance.push(&call);
        queues_[index].inbox.notify();
    }
    unsigned route(const std::string* id) const noexcept {
        return id ? lane(*id) : worker_count_;
    }

    void admit(brpc::ClosureGuard& guard, rpc::Status& status, const std::string* id, Job job,
               CountedDone* done, TrafficLane lane, std::uint64_t bytes) {
        const auto deadline = job.deadline;
        try {
            store_.traffic().enqueue(lane, bytes, [this, id, &status, done, deadline, job = std::move(job)](bool ok) mutable {
                brpc::ClosureGuard admitted(done);
                if (ok) {
                    auto* item = new (std::nothrow) Submission{id, std::move(job), &status, done};
                    if (!item) {
                        fail(status, rpc::WRITE_UNAVAILABLE, "could not queue storage operation");
                        return;
                    }
                    const auto index = route(id);
                    admitted.release();
                    queues_[index].inbox.push(item);
                } else if (deadline <= Clock::now()) fail(status, rpc::GAP_TIMEOUT, "append expired in traffic queue");
                else fail(status, rpc::WRITE_UNAVAILABLE, "traffic scheduler stopped");
            }, {}, deadline);
            guard.release();
        } catch (const std::bad_alloc&) {
            fail(status, rpc::WRITE_UNAVAILABLE, "could not queue traffic");
        }
    }

    void enqueue(Worker& worker, Submission& item) {
        brpc::ClosureGuard guard(item.done);
        const auto* id = item.id;
        auto& job = item.job;
        try {
            // Fixed ownership already serializes uncontended operations. Avoid
            // building and erasing a map/list entry for every small read/stat.
            if (id && !job.data && worker.ready.empty() && !worker.writes.contains(*id)) {
                guard.release();
                job.operation();
                return;
            }
            if (id == nullptr) {
                if (worker.ready.empty()) {
                    guard.release();
                    job.operation();
                    return;
                }
                worker.ready.push_back(Ready{std::move(job.operation)});
            } else {
                auto [entry, inserted] = worker.writes.try_emplace(*id);
                try {
                    auto& queue = entry->second;
                    const auto previous_size = queue.pending.size();
                    queue.pending.push_back(std::move(job));
                    if (inserted) {
                        worker.ready.push_back(Ready{{}, &entry->first, &queue});
                    } else if (queue.parked) {
                        wake(worker, *queue.parked, previous_size);
                    }
                } catch (...) {
                    if (inserted) {
                        worker.writes.erase(entry);
                    }
                    throw;
                }
            }
            guard.release();
        } catch (const std::exception&) {
            fail(*item.status, rpc::WRITE_UNAVAILABLE, "could not queue storage operation");
            return;
        }
    }

    void wake(Worker& worker, std::list<Ready>::iterator task, std::size_t waiting) {
        waiting_count_.fetch_sub(waiting, std::memory_order_relaxed);
        task->writes->parked.reset();
        worker.ready.splice(worker.ready.end(), worker.parked, task);
    }

    static void reject(std::list<Job>& rejected, std::list<Job>& pending,
                       std::list<Job>::iterator job, rpc::Code code) {
        job->rejection = code;
        rejected.splice(rejected.end(), pending, job);
    }

    std::size_t select(std::list<Job>& pending, std::span<Job> group,
                       chunkstore::AppendWindow window, std::list<Job>& rejected) {
        const auto now = Clock::now();
        std::size_t count = 0;
        std::size_t bytes = 0;
        while (count < group.size()) {
            auto next = pending.end();
            auto control = pending.end();
            for (auto it = pending.begin(); it != pending.end();) {
                auto job = it++;
                if (job->data == nullptr) {
                    control = job;
                    break;
                }

                const auto size = job->data->size();
                if (job->deadline <= now) {
                    reject(rejected, pending, job, rpc::GAP_TIMEOUT);
                } else if (job->offset < window.offset) {
                    reject(rejected, pending, job, rpc::OFFSET_CONFLICT);
                } else if (job->offset > window.capacity || size > window.capacity - job->offset) {
                    reject(rejected, pending, job, rpc::CHUNK_FULL);
                } else if (job->offset == window.offset) {
                    next = job;
                    break;
                }
            }
            if (next == pending.end()) {
                if (count == 0 && control != pending.end()) {
                    group[count++] = std::move(*control);
                    pending.erase(control);
                }
                break;
            }
            const auto size = next->data->size();
            if (size > chunkstore::max_rpc_payload - bytes) {
                break;
            }
            bytes += size;
            window.offset += size;
            group[count++] = std::move(*next);
            pending.erase(next);
        }
        return count;
    }

    void park(Worker& worker, std::list<Ready>& running, std::list<Job>& rejected) {
        auto& task = running.front();
        auto& pending = task.writes->pending;
        auto deadline = Clock::time_point::max();
        for (auto it = pending.begin(); it != pending.end();) {
            auto job = it++;
            if (job->deadline == Clock::time_point::max()) {
                reject(rejected, pending, job, rpc::GAP_TIMEOUT);
            } else if (waiting_count_.fetch_add(1, std::memory_order_relaxed) >= waiting_limit_) {
                waiting_count_.fetch_sub(1, std::memory_order_relaxed);
                reject(rejected, pending, job, rpc::WRITE_UNAVAILABLE);
            } else {
                deadline = std::min(deadline, job->deadline);
            }
        }
        if (pending.empty()) {
            worker.writes.erase(*task.chunk_id);
            running.clear();
            return;
        }

        task.deadline = deadline;
        task.writes->parked = running.begin();
        const auto position = std::find_if(worker.parked.begin(), worker.parked.end(),
            [deadline](const Ready& item) { return item.deadline > deadline; });
        worker.parked.splice(position, running);
    }

    static void finish_rejected(const std::list<Job>& rejected, std::exception_ptr failure) {
        for (const auto& job : rejected) {
            auto& status = *job.response->mutable_status();
            complete(job.done, status, [&] {
                if (job.rejection == rpc::OK) {
                    std::rethrow_exception(failure);
                } else if (job.rejection == rpc::GAP_TIMEOUT) {
                    fail(status, job.rejection, "append expired before its offset became writable");
                } else if (job.rejection == rpc::OFFSET_CONFLICT) {
                    fail(status, job.rejection, "append offset overlaps existing bytes");
                } else if (job.rejection == rpc::CHUNK_FULL) {
                    fail(status, job.rejection, "append exceeds chunk capacity");
                } else {
                    fail(status, job.rejection, "out-of-order append buffer is full");
                }
            });
        }
    }

    static void wait_for_work(Worker& worker, std::stop_token stop, PollTime budget) {
        const auto deadline = worker.parked.empty() ? Clock::time_point::max() : worker.parked.front().deadline;
        if (budget == PollTime::zero()) {
            worker.inbox.wait(deadline);
            return;
        }
        auto spin_until = deadline;
        if (budget != PollTime::max()) spin_until = std::min(deadline, Clock::now() + budget);
        while (!worker.inbox.has_pending() && !worker.maintenance.has_pending() && !stop.stop_requested()) {
            if (spin_until != Clock::time_point::max() && Clock::now() >= spin_until) break;
            cpu_relax();
        }
        if (spin_until == deadline) return;
        // A signal can already be posted for a batch consumed while spinning.
        // Recheck work after consuming it without restarting the spin budget.
        while (!worker.inbox.has_pending() && !worker.maintenance.has_pending() && !stop.stop_requested() && Clock::now() < deadline)
            worker.inbox.wait(deadline);
    }

    void work(Worker& worker, std::stop_token stop, PollTime budget) {
        // The ready node stays alive while a worker owns the Chunk.
        std::list<Ready> running;
        std::array<Job, max_group_requests> group;
        std::stop_callback wake_on_stop(stop, [&] { worker.inbox.notify(); });
        while (!stop.stop_requested()) {
            for (auto* call = worker.maintenance.take(); call;) {
                auto* next = call->next;
                call->run(*call); // borrowed descriptor may now be destroyed
                call = next;
            }
            for (auto* item = worker.inbox.take(); item;) {
                std::unique_ptr<Submission> current(item);
                item = item->next;
                enqueue(worker, *current);
            }
            if (!worker.parked.empty() && worker.parked.front().deadline <= Clock::now())
                wake(worker, worker.parked.begin(), worker.parked.front().writes->pending.size());
            if (worker.ready.empty()) {
                wait_for_work(worker, stop, budget);
                continue;
            }
            running.splice(running.end(), worker.ready, worker.ready.begin());
            auto& task = running.front();
            if (task.writes == nullptr) {
                task.read();
                running.clear();
                continue;
            }

            auto& pending = task.writes->pending;
            std::size_t count = 0;
            std::list<Job> rejected;
            std::exception_ptr failure;
            if (pending.front().data == nullptr) {
                group[count++] = std::move(pending.front());
                pending.pop_front();
            } else {
                chunkstore::AppendWindow window{};
                try {
                    window = store_.append_window(*task.chunk_id, pending.front().pg_epoch);
                } catch (...) {
                    failure = std::current_exception();
                }
                if (failure) {
                    auto end = std::find_if(pending.begin(), pending.end(),
                        [](const Job& job) { return job.data == nullptr; });
                    rejected.splice(rejected.end(), pending, pending.begin(), end);
                } else {
                    count = select(pending, group, window, rejected);
                    if (count == 0) {
                        park(worker, running, rejected);
                        finish_rejected(rejected, failure);
                        continue;
                    }
                }
            }

            finish_rejected(rejected, failure);
            if (count != 0) {
                if (group.front().data == nullptr) {
                    group.front().operation();
                } else {
                    append_group(*task.chunk_id, std::span(group).first(count));
                }
                for (auto& job : std::span(group).first(count)) {
                    job = {};
                }
            }
            if (pending.empty()) {
                worker.writes.erase(*task.chunk_id);
                running.clear();
            } else {
                worker.ready.splice(worker.ready.end(), running);
            }
        }
    }

    void append_group(std::string_view id, std::span<Job> group) {
        std::array<chunkstore::AppendGroupItem, max_group_requests> requests;
        std::exception_ptr failure;
        try {
            std::size_t block_count = 0;
            for (const auto& job : group) {
                block_count += job.data->backing_block_num();
            }
            std::array<std::string_view, max_group_requests> small_buffers;
            std::vector<std::string_view> large_buffers;
            std::span<std::string_view> buffers(small_buffers);
            if (block_count > buffers.size()) {
                large_buffers.resize(block_count);
                buffers = large_buffers;
            }
            for (std::size_t i = 0; i < group.size(); ++i) {
                const auto& data = *group[i].data;
                const auto count = data.backing_block_num();
                requests[i].buffers = buffers.first(count);
                for (std::size_t block_index = 0; block_index < count; ++block_index) {
                    const auto block = data.backing_block(block_index);
                    buffers[block_index] = std::string_view(block.data(), block.size());
                }
                buffers = buffers.subspan(count);
            }
            for (const auto& job : group) {
                if (job.pg_epoch != group.front().pg_epoch) throw chunkstore::WriteUnavailable("mixed PG epochs in queued appends; refresh route");
            }
            store_.append_group(id, std::span(requests).first(group.size()), group.front().pg_epoch);
        } catch (...) {
            failure = std::current_exception();
        }
        for (std::size_t i = 0; i < group.size(); ++i) {
            const auto& job = group[i];
            auto& response = *job.response;
            complete(job.done, *response.mutable_status(), [&] {
                if (failure) {
                    std::rethrow_exception(failure);
                }
                if (const auto& result = requests[i].result) {
                    response.set_offset(result->offset);
                    response.set_length(result->length);
                } else {
                    fail(*response.mutable_status(), rpc::CHUNK_FULL, "append exceeds chunk capacity");
                }
            });
        }
    }

    chunkstore::ChunkStore& store_;
    chunkstore::fha::FileReplica* metadata_;
    chunkstore::RepairReceiver repairs_;
    std::mutex sender_mutex_;
    std::condition_variable_any sender_available_;
    std::array<std::deque<std::function<void()>>, 3> sends_;
    std::array<std::jthread, 3> senders_;
    std::array<std::atomic<unsigned>, 5> in_flight_{};
    const unsigned online_limit_;
    const std::size_t waiting_limit_;
    std::atomic<std::size_t> waiting_count_{0};
    const unsigned worker_count_;
    const WorkerPolling polling_;
    std::unique_ptr<Worker[]> queues_;
    mutable std::array<std::atomic<unsigned>, 4096> owners_{};
    mutable std::atomic<unsigned> next_owner_{0};
    std::vector<std::jthread> workers_;
};
}

namespace chunkstore {
std::unique_ptr<rpc::v1::ChunkService> make_chunk_service(ChunkStore& store, unsigned workers,
        unsigned concurrency, WorkerPolling polling, fha::FileReplica* metadata) {
    if (!workers || !concurrency || polling.workers > workers)
        throw std::invalid_argument("invalid Chunk worker configuration");
    return std::make_unique<Service>(store, workers, concurrency, polling, metadata);
}
}
