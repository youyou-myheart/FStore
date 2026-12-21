#include "sdk/chunk_client.hpp"
#include "common/rpc/async_rpc.hpp"
#include "common/rpc/chunk_wire_state.hpp"
#include "common/rpc/chunk_rpc_limits.hpp"

#include <brpc/channel.h>
#include <brpc/controller.h>
#include <bthread/timer_thread.h>
#include <butil/endpoint.h>
#include <butil/time.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <limits>
#include <set>
#include <type_traits>

namespace chunkstore {
namespace {
template<class Response> State response_state(const Response& response) {
    try { return detail::wire_state(response); }
    catch (const std::invalid_argument& error) { throw RpcError(EPROTO, error.what()); }
}
namespace wire = rpc::v1;

void check_size(std::size_t size) {
    if (size > max_rpc_payload) {
        throw std::length_error("RPC payload exceeds 8 MiB");
    }
}

butil::IOBuf append_buffer(std::string_view data) {
    check_size(data.size());
    butil::IOBuf buffer;
    if (!data.empty() && buffer.append(data.data(), data.size()) != 0) {
        throw std::bad_alloc();
    }
    return buffer;
}

void check_append(std::size_t size, std::uint32_t wait_timeout_ms) {
    check_size(size);
    if (wait_timeout_ms > max_gap_wait_ms || size == 0) {
        throw std::invalid_argument("append requires non-empty data and a timeout of 0..60000 ms");
    }
}

template<class Response>
void check_response(const brpc::Controller& controller, const Response& response) {
    if (controller.Failed()) {
        throw RpcError(controller.ErrorCode(), controller.ErrorText());
    }
    if (!response.has_status()) {
        throw RpcError(EPROTO, "missing status in RPC response");
    }
    if (response.status().code() != wire::OK) {
        throw RemoteChunkError(response.status().code(), response.status().message());
    }
}

void check_read_response(const brpc::Controller& controller, const wire::ReadResponse& response,
                         std::size_t length) {
    check_response(controller, response);
    if (controller.response_attachment().size() != length) {
        throw RpcError(EPROTO, "read attachment length mismatch");
    }
}

wire::AppendRequest append_request(std::string_view id, std::uint64_t offset, std::size_t length,
                                   std::uint32_t wait_timeout_ms) {
    wire::AppendRequest request;
    request.set_chunk_id(std::string(id));
    request.set_length(length);
    request.set_offset(offset);
    request.set_wait_timeout_ms(wait_timeout_ms);
    return request;
}

void prepare_append(brpc::Controller& controller, const butil::IOBuf& data, int timeout_ms,
                    std::uint32_t wait_timeout_ms) {
    if (timeout_ms >= 0) {
        const auto total = static_cast<std::int64_t>(timeout_ms) + wait_timeout_ms;
        controller.set_timeout_ms(static_cast<int>(
            std::min<std::int64_t>(total, std::numeric_limits<int>::max())));
    }
    controller.request_attachment().append(data);
}

AppendResult append_result(const brpc::Controller& controller, const wire::AppendResponse& response,
                           std::uint64_t offset, std::size_t length) {
    check_response(controller, response);
    if (response.length() != length || response.offset() != offset) {
        throw RpcError(EPROTO, "append response range mismatch");
    }
    return {response.offset(), response.length()};
}
}

struct ChunkClient::Impl {
    brpc::Channel channel;
    wire::ChunkService_Stub stub{&channel};
    int timeout_ms;
    std::uint64_t pg_epoch;

    Impl(const std::string& endpoint, ClientOptions options) : timeout_ms(options.timeout_ms), pg_epoch(options.pg_epoch) {
        brpc::ChannelOptions settings;
        settings.protocol = brpc::PROTOCOL_BAIDU_STD;
        settings.connection_type = brpc::CONNECTION_TYPE_SINGLE;
        settings.connect_timeout_ms = options.connect_timeout_ms;
        settings.timeout_ms = options.timeout_ms;
        settings.max_retry = 0;
        if (channel.Init(endpoint.c_str(), &settings) != 0) {
            throw std::invalid_argument("could not initialize bRPC channel for " + endpoint);
        }
    }
};

ChunkClient::ChunkClient(const std::string& endpoint, ClientOptions options)
    : impl_(std::make_unique<Impl>(endpoint, options)) {}
ChunkClient::~ChunkClient() = default;

std::uint64_t ChunkClient::repair_chunk(std::string_view id, const std::string& destination,
                                        int timeout_ms) const {
    return repair_chunk(id, destination, wire::NORMAL, timeout_ms);
}

std::uint64_t ChunkClient::repair_chunk(std::string_view id, const std::string& destination,
                                        wire::CopyPriority priority, int timeout_ms) const {
    wire::RepairRequest request;
    wire::RepairResponse response;
    brpc::Controller controller;
    controller.set_timeout_ms(timeout_ms);
    request.set_chunk_id(std::string(id));
    request.set_pg_epoch(impl_->pg_epoch);
    request.set_destination(destination);
    request.set_priority(priority);
    impl_->stub.RepairChunk(&controller, &request, &response, nullptr);
    check_response(controller, response);
    return response.length();
}

rpc::v1::TrafficStatsResponse ChunkClient::traffic_stats() const {
    wire::TrafficStatsRequest request;
    wire::TrafficStatsResponse response;
    brpc::Controller controller;
    impl_->stub.GetTrafficStats(&controller, &request, &response, nullptr);
    if (controller.Failed()) throw RpcError(controller.ErrorCode(), controller.ErrorText());
    return response;
}

rpc::v1::ListLocalPGsResponse ChunkClient::list_pgs(std::uint32_t start, std::uint32_t limit) const {
    wire::ListLocalPGsRequest request; request.set_start(start); request.set_limit(limit);
    wire::ListLocalPGsResponse response; brpc::Controller controller;
    impl_->stub.ListLocalPGs(&controller, &request, &response, nullptr);
    check_response(controller, response); return response;
}

rpc::v1::PGInventoryResponse ChunkClient::pg_chunks(std::uint32_t pg, std::string_view after, std::uint32_t limit) const {
    wire::PGInventoryRequest request; request.set_pg_id(pg); request.set_after_chunk(std::string(after)); request.set_limit(limit);
    wire::PGInventoryResponse response; brpc::Controller controller;
    impl_->stub.GetPGInventory(&controller, &request, &response, nullptr);
    check_response(controller, response); return response;
}

State ChunkClient::create_chunk(std::string_view id, std::uint64_t capacity) const { return create_chunk_async(std::string(id), capacity).get(); }
async::Task<State> ChunkClient::create_chunk_async(std::string id, std::uint64_t capacity) const {
    wire::CreateRequest request;
    wire::CreateResponse response;
    brpc::Controller controller;
    request.set_chunk_id(std::string(id));
    request.set_pg_epoch(impl_->pg_epoch);
    request.set_capacity(capacity);
    co_await async::rpc(controller, [&](google::protobuf::Closure* done) { impl_->stub.CreateChunk(&controller, &request, &response, done); });
    check_response(controller, response);
    if (response.capacity() != capacity) {
        throw RpcError(EPROTO, "create response capacity mismatch");
    }
    co_return response_state(response);
}

AppendResult ChunkClient::append(std::string_view id, std::uint64_t offset,
                                 std::string_view data, std::uint32_t wait_timeout_ms) const { return append_async(std::string(id), offset, std::string(data), wait_timeout_ms).get(); }
async::Task<AppendResult> ChunkClient::append_async(std::string id, std::uint64_t offset, std::string data, std::uint32_t wait_timeout_ms) const {
    co_return co_await append_async(std::move(id), offset, append_buffer(data), wait_timeout_ms);
}

AppendResult ChunkClient::append(std::string_view id, std::uint64_t offset,
                                 const butil::IOBuf& data, std::uint32_t wait_timeout_ms) const { return append_async(std::string(id), offset, data, wait_timeout_ms).get(); }
async::Task<AppendResult> ChunkClient::append_async(std::string id, std::uint64_t offset, butil::IOBuf data, std::uint32_t wait_timeout_ms) const {
    check_append(data.size(), wait_timeout_ms);
    wire::AppendResponse response;
    brpc::Controller controller;
    auto request = append_request(id, offset, data.size(), wait_timeout_ms);
    request.set_pg_epoch(impl_->pg_epoch);
    prepare_append(controller, data, impl_->timeout_ms, wait_timeout_ms);
    co_await async::rpc(controller, [&](google::protobuf::Closure* done) { impl_->stub.Append(&controller, &request, &response, done); });
    co_return append_result(controller, response, offset, data.size());
}

std::uint64_t ChunkClient::sync_chunk(std::string_view id, std::optional<std::uint64_t> expected_length) const { return sync_chunk_async(std::string(id), expected_length).get(); }
async::Task<std::uint64_t> ChunkClient::sync_chunk_async(std::string id, std::optional<std::uint64_t> expected_length) const {
    wire::SyncRequest request;
    wire::SyncResponse response;
    brpc::Controller controller;
    request.set_chunk_id(std::string(id));
    request.set_pg_epoch(impl_->pg_epoch);
    if (expected_length) request.set_expected_length(*expected_length);
    co_await async::rpc(controller, [&](google::protobuf::Closure* done) { impl_->stub.SyncChunk(&controller, &request, &response, done); });
    check_response(controller, response);
    if (expected_length && response.length() != *expected_length) throw RpcError(EPROTO, "sync response length mismatch");
    co_return response.length();
}

butil::IOBuf ChunkClient::read_chunk(std::string_view id, std::uint64_t offset,
                                      std::size_t length) const { return read_chunk_async(std::string(id), offset, length).get(); }
async::Task<butil::IOBuf> ChunkClient::read_chunk_async(std::string id, std::uint64_t offset, std::size_t length) const {
    co_return (co_await read_with_state_async(std::move(id), offset, length)).data;
}

ChunkClient::ReadResult ChunkClient::read_with_state(std::string_view id, std::uint64_t offset,
                                                      std::size_t length) const { return read_with_state_async(std::string(id), offset, length).get(); }
async::Task<ChunkClient::ReadResult> ChunkClient::read_with_state_async(std::string id, std::uint64_t offset, std::size_t length, async::Cancellation* cancellation) const {
    check_size(length);
    wire::ReadRequest request;
    wire::ReadResponse response;
    brpc::Controller controller;
    request.set_chunk_id(std::string(id));
    request.set_pg_epoch(impl_->pg_epoch);
    request.set_offset(offset);
    request.set_length(length);
    co_await async::rpc(controller, [&](google::protobuf::Closure* done) { impl_->stub.ReadChunk(&controller, &request, &response, done); }, cancellation);
    check_read_response(controller, response, length);
    butil::IOBuf result;
    result.swap(controller.response_attachment());
    const auto state = response_state(response);
    co_return {std::move(result), state, is_closed(state)};
}

std::uint64_t ChunkClient::delete_chunk(std::string_view id, bool permanent) const { return delete_chunk_async(std::string(id),permanent).get(); }
async::Task<std::uint64_t> ChunkClient::delete_chunk_async(std::string id, bool permanent) const {
    wire::ChunkRequest request;
    wire::DeleteResponse response;
    brpc::Controller controller;
    request.set_chunk_id(std::string(id));
    request.set_pg_epoch(impl_->pg_epoch);request.set_permanent(permanent);
    co_await async::rpc(controller, [&](google::protobuf::Closure* done) { impl_->stub.DeleteChunk(&controller, &request, &response, done); });
    check_response(controller, response);
    if(permanent && !response.permanent())throw RpcError(EPROTO,"FServer did not acknowledge a durable deletion tombstone");
    co_return response.deleted_at_ns();
}

State ChunkClient::restore_chunk(std::string_view id, std::uint64_t deleted_at_ns) const { return restore_chunk_async(std::string(id), deleted_at_ns).get(); }
async::Task<State> ChunkClient::restore_chunk_async(std::string id, std::uint64_t deleted_at_ns) const {
    wire::RestoreRequest request;
    wire::RestoreResponse response;
    brpc::Controller controller;
    request.set_chunk_id(std::string(id));
    request.set_pg_epoch(impl_->pg_epoch);
    request.set_deleted_at_ns(deleted_at_ns);
    co_await async::rpc(controller, [&](google::protobuf::Closure* done) { impl_->stub.RestoreChunk(&controller, &request, &response, done); });
    check_response(controller, response);
    co_return response_state(response);
}

std::uint64_t ChunkClient::freeze_chunk(std::string_view id) const { return freeze_chunk_async(std::string(id)).get(); }
async::Task<std::uint64_t> ChunkClient::freeze_chunk_async(std::string id) const {
    wire::ChunkRequest request;
    wire::FreezeResponse response;
    brpc::Controller controller;
    request.set_chunk_id(std::string(id));
    request.set_pg_epoch(impl_->pg_epoch);
    co_await async::rpc(controller, [&](google::protobuf::Closure* done) { impl_->stub.FreezeChunk(&controller, &request, &response, done); });
    check_response(controller, response);
    co_return response.length();
}

std::uint64_t ChunkClient::freeze_chunk(std::string_view id, std::uint64_t expected_length) const { return freeze_chunk_async(std::string(id), expected_length).get(); }
async::Task<std::uint64_t> ChunkClient::freeze_chunk_async(std::string id, std::uint64_t expected_length) const {
    wire::FreezeAtLengthRequest request;
    wire::FreezeResponse response;
    brpc::Controller controller;
    request.set_chunk_id(std::string(id));
    request.set_pg_epoch(impl_->pg_epoch);
    request.set_expected_length(expected_length);
    co_await async::rpc(controller, [&](google::protobuf::Closure* done) { impl_->stub.FreezeChunkAtLength(&controller, &request, &response, done); });
    check_response(controller, response);
    if (response.length() != expected_length) throw RpcError(EPROTO, "freeze response length mismatch");
    co_return response.length();
}

std::uint64_t ChunkClient::seal_chunk(std::string_view id, std::uint64_t recovery_token,
                                     std::optional<std::uint64_t> expected_length) const { return seal_chunk_async(std::string(id), recovery_token, expected_length).get(); }
async::Task<std::uint64_t> ChunkClient::seal_chunk_async(std::string id, std::uint64_t recovery_token, std::optional<std::uint64_t> expected_length) const {
    if (!recovery_token) throw std::invalid_argument("SealChunk requires a recovery token");
    wire::SealChunkRequest request; wire::SealResponse response; brpc::Controller controller;
    request.set_chunk_id(std::string(id)); request.set_recovery_token(recovery_token);
    if (expected_length) request.set_expected_length(*expected_length);
    co_await async::rpc(controller, [&](google::protobuf::Closure* done) { impl_->stub.SealChunk(&controller, &request, &response, done); });
    check_response(controller, response);
    if (expected_length && response.length() != *expected_length) throw RpcError(EPROTO, "seal response length mismatch");
    co_return response.length();
}

namespace {
std::string describe(State state) { return std::string(state_name(state)); }
std::string describe(std::uint64_t length) { return std::to_string(length); }

std::string describe_replies(const std::vector<ReplicaReply>& replies, std::string message) {
    for (const auto& reply : replies) {
        message += "\n  " + reply.endpoint + " ";
        if (!reply.error) {
            message += "ack " + reply.acknowledgement;
            continue;
        }
        try {
            std::rethrow_exception(reply.error);
        } catch (const RemoteChunkError& e) {
            message += "chunk error (" + std::to_string(e.code()) + "): " + e.what();
        } catch (const RpcError& e) {
            message += "RPC error (" + std::to_string(e.code()) + "): " + e.what();
        } catch (const std::exception& e) {
            message += e.what();
        } catch (...) {
            message += "unknown error";
        }
    }
    return message;
}
}

ReplicaCommitError::ReplicaCommitError(std::vector<ReplicaReply> replies, std::string message)
    : std::runtime_error(describe_replies(replies, std::move(message))), replies_(std::move(replies)) {}

ReplicatedChunkClient::ReplicatedChunkClient(const std::vector<std::string>& endpoints, ClientOptions options)
    : hedge_after_ms_(options.hedge_after_ms), read_policy_(options.read_replica_policy) {
    if (options.hedge_after_ms < 0) throw std::invalid_argument("hedge_after_ms must be non-negative");
    if (endpoints.empty()) throw std::invalid_argument("at least one replica is required");
    std::set<std::string> resolved;
    for (const auto& endpoint : endpoints) {
        butil::EndPoint address;
        if (endpoint.empty() || endpoint.find('\0') != std::string::npos ||
            (butil::str2endpoint(endpoint.c_str(), &address) != 0 &&
             butil::hostname2endpoint(endpoint.c_str(), &address) != 0)) {
            throw std::invalid_argument("invalid replica endpoint: " + endpoint);
        }
        const std::string target = butil::endpoint2str(address).c_str();
        if (!resolved.insert(target).second) throw std::invalid_argument("duplicate replica: " + endpoint);
        nodes_.push_back({endpoint, std::make_unique<ChunkClient>(target, options)});
    }
}

template<class Operation>
auto ReplicatedChunkClient::commit_async(Operation operation, std::size_t required) const
    -> async::Task<typename std::invoke_result_t<Operation, const ChunkClient&, std::size_t>::value_type> {
    using Value = typename std::invoke_result_t<Operation, const ChunkClient&, std::size_t>::value_type;
    std::vector<async::Task<Value>> tasks; tasks.reserve(nodes_.size());
    std::vector<std::optional<Value>> values(nodes_.size());
    std::vector<std::exception_ptr> errors(nodes_.size());
    for (std::size_t i = 0; i < nodes_.size(); ++i) tasks.push_back(operation(*nodes_[i].client, i));
    for (std::size_t i = 0; i < tasks.size(); ++i) {
        try { values[i] = co_await tasks[i]; } catch (...) { errors[i] = std::current_exception(); }
    }
    if (!required) required = tasks.size();
    for (const auto& candidate : values) {
        if (!candidate) continue;
        const auto matches = std::count(values.begin(), values.end(), candidate);
        if (static_cast<std::size_t>(matches) >= required) co_return *candidate;
    }
    std::vector<ReplicaReply> replies;
    for (std::size_t i = 0; i < tasks.size(); ++i)
        replies.push_back({nodes_[i].endpoint, values[i] ? describe(*values[i]) : "", errors[i]});
    throw ReplicaCommitError(std::move(replies));
}

namespace {
struct ReadCall {
    ChunkClient::ReadResult value;
    std::exception_ptr error;
    async::Cancellation cancel;
    bool launched = false, finished = false, consumed = false;
    async::Task<void> task;
};
async::Task<void> collect_read(async::Task<ChunkClient::ReadResult> task, ReadCall& result, async::Notification& event) {
    try { result.value = co_await task; } catch (...) { result.error = std::current_exception(); }
    result.finished = true;
    event.notify();
}
struct HedgeTimer {
    async::Notification& event;
    std::atomic<bool> fired{false};
    std::atomic<bool> running{false};
    std::atomic<bool> done{false};
    bthread::TimerThread::TaskId id = 0;

    HedgeTimer(async::Notification& ev, int delay_ms) : event(ev) {
        if (delay_ms > 0) {
            const auto abstime = butil::milliseconds_from_now(delay_ms);
            id = bthread::get_or_create_global_timer_thread()->schedule(
                [](void* arg) {
                    auto* self = static_cast<HedgeTimer*>(arg);
                    self->running.store(true, std::memory_order_release);
                    self->fired.store(true, std::memory_order_release);
                    self->event.notify();
                    self->done.store(true, std::memory_order_release);
                },
                this, abstime);
        }
    }
    ~HedgeTimer() {
        if (id != 0) {
            const int rc = bthread::get_or_create_global_timer_thread()->unschedule(id);
            if (rc == 1) {
                while (!done.load(std::memory_order_acquire)) std::this_thread::yield();
            }
        }
    }
    HedgeTimer(const HedgeTimer&) = delete;
    HedgeTimer& operator=(const HedgeTimer&) = delete;
};
}

butil::IOBuf ReplicatedChunkClient::read_chunk(std::string_view id, std::uint64_t offset, std::size_t length) const {
    return read_chunk_async(std::string(id), offset, length).get();
}
async::Task<butil::IOBuf> ReplicatedChunkClient::read_chunk_async(std::string id, std::uint64_t offset, std::size_t length) const {
    check_size(length);
    async::Notification event;
    std::vector<ReadCall> calls(nodes_.size());
    const std::size_t primary = (nodes_.size() > 1 && read_policy_ == ReadReplicaPolicy::RoundRobin)
        ? (read_rr_.fetch_add(1, std::memory_order_relaxed) % nodes_.size())
        : 0;
    const std::size_t backup = (primary + 1) % nodes_.size();
    if (hedge_after_ms_ <= 0 || nodes_.size() == 1) {
        try {
            calls[primary].value = co_await nodes_[primary].client->read_with_state_async(id, offset, length);
            if (calls[primary].value.closed() || nodes_.size() == 1) co_return std::move(calls[primary].value.data);
        } catch (...) { calls[primary].error = std::current_exception(); }
        calls[primary].finished = true;
        for (std::size_t i = 0; i < nodes_.size(); ++i) {
            if (i == primary) continue;
            calls[i].launched = true;
            calls[i].task = collect_read(nodes_[i].client->read_with_state_async(id, offset, length, &calls[i].cancel), calls[i], event);
        }
    } else {
        // Hedged read path: issue primary read and fire a speculative backup
        // replica read if primary exceeds hedge_after_ms_. Only closed/immutable
        // chunks short-circuit on a single reply; open chunks still require quorum.
        calls[primary].launched = true;
        calls[primary].task = collect_read(nodes_[primary].client->read_with_state_async(id, offset, length, &calls[primary].cancel), calls[primary], event);
        bool hedged = false;
        {
            HedgeTimer timer(event, hedge_after_ms_);
            while (!calls[primary].finished && !timer.fired.load(std::memory_order_acquire)) {
                co_await event;
            }
            if (!calls[primary].finished && timer.fired.load(std::memory_order_acquire)) {
                hedged = true;
                hedge_triggered_.fetch_add(1, std::memory_order_relaxed);
                calls[backup].launched = true;
                calls[backup].task = collect_read(nodes_[backup].client->read_with_state_async(id, offset, length, &calls[backup].cancel), calls[backup], event);
            }
        }
        if (!hedged && calls[primary].finished && !calls[primary].error && calls[primary].value.closed()) {
            co_await calls[primary].task;
            co_return std::move(calls[primary].value.data);
        }
        if (hedged) {
            // Race primary and hedged backup for an immutable closed chunk.
            while (!calls[primary].finished && !calls[backup].finished) {
                co_await event;
            }
            std::optional<std::size_t> fast_winner;
            if (calls[primary].finished && !calls[primary].error && calls[primary].value.closed()) fast_winner = primary;
            else if (calls[backup].finished && !calls[backup].error && calls[backup].value.closed()) {
                fast_winner = backup;
                hedge_won_.fetch_add(1, std::memory_order_relaxed);
            }
            if (fast_winner) {
                if (!calls[primary].finished) calls[primary].cancel.request();
                if (!calls[backup].finished) calls[backup].cancel.request();
                co_await calls[primary].task;
                co_await calls[backup].task;
                co_return std::move(calls[*fast_winner].value.data);
            }
        }
        // Fallback / open-chunk quorum fan-out for remaining unlaunched replicas.
        for (std::size_t i = 0; i < nodes_.size(); ++i) {
            if (!calls[i].launched) {
                calls[i].launched = true;
                calls[i].task = collect_read(nodes_[i].client->read_with_state_async(id, offset, length, &calls[i].cancel), calls[i], event);
            }
        }
    }
    struct Vote { std::size_t representative, count; };
    std::vector<Vote> votes; votes.reserve(nodes_.size());
    const auto quorum = nodes_.size() / 2 + 1;
    std::size_t remaining = nodes_.size();
    std::optional<std::size_t> winner;
    while (remaining && !winner) {
        for (std::size_t i = 0; i < calls.size(); ++i) {
            auto& call = calls[i];
            if (call.consumed || !call.finished) continue;
            call.consumed = true; --remaining;
            if (call.error) continue;
            if (call.value.closed()) { winner = i; break; }
            const auto match = std::find_if(votes.begin(), votes.end(), [&](const Vote& vote) {
                return calls[vote.representative].value.data.equals(call.value.data);
            });
            if (match == votes.end()) votes.push_back({i, 1}); else ++match->count;
        }
        if (!winner) for (const auto& vote : votes) if (vote.count >= quorum) { winner = vote.representative; break; }
        if (!winner && remaining) co_await event;
    }
    // Cancel transport waits, then consume completion on this owner. Unlike
    // shared callback batches, no application object is deleted by bRPC.
    for (auto& call : calls) if (call.launched && !call.finished) call.cancel.request();
    for (std::size_t i = 0; i < calls.size(); ++i) if (calls[i].launched) co_await calls[i].task;
    if (winner) co_return std::move(calls[*winner].value.data);
    std::vector<ReplicaReply> replies;
    for (std::size_t i = 0; i < calls.size(); ++i) {
        auto& call = calls[i]; std::string ack;
        if (!call.error) {
            const auto count = std::count_if(calls.begin(), calls.end(), [&](const ReadCall& other) {
                return !other.error && call.value.data.equals(other.value.data);
            });
            ack = "read " + std::to_string(length) + " bytes, matching replicas " + std::to_string(count) + "/" + std::to_string(nodes_.size());
        }
        replies.push_back({nodes_[i].endpoint, std::move(ack), call.error});
    }
    throw ReplicaCommitError(std::move(replies), "replica read quorum not reached, required " + std::to_string(quorum));
}

std::vector<ReplicaReadResult> ReplicatedChunkClient::read_replicas(std::string_view id, std::uint64_t offset, std::size_t length) const {
    return read_replicas_async(std::string(id), offset, length).get();
}
async::Task<std::vector<ReplicaReadResult>> ReplicatedChunkClient::read_replicas_async(std::string id, std::uint64_t offset, std::size_t length) const {
    check_size(length);
    std::vector<async::Task<ChunkClient::ReadResult>> tasks; tasks.reserve(nodes_.size());
    std::vector<ReplicaReadResult> replies(nodes_.size());
    for (const auto& node : nodes_) tasks.push_back(node.client->read_with_state_async(id, offset, length));
    for (std::size_t i = 0; i < tasks.size(); ++i) {
        auto& reply = replies[i]; reply.endpoint = nodes_[i].endpoint;
        try {
            auto value = co_await tasks[i]; reply.state = value.state;
            reply.frozen = value.frozen;
            reply.data = std::move(value.data);
        } catch (...) { reply.error = std::current_exception(); }
    }
    co_return replies;
}

State ReplicatedChunkClient::create_chunk(std::string_view id, std::uint64_t capacity) const {
    return create_chunk_async(std::string(id), capacity).get();
}
async::Task<State> ReplicatedChunkClient::create_chunk_async(std::string id, std::uint64_t capacity) const {
    co_return co_await commit_async([&](const ChunkClient& client, std::size_t) { return client.create_chunk_async(id, capacity); });
}
std::uint64_t ReplicatedChunkClient::sync_chunk(std::string_view id, std::optional<std::uint64_t> expected_length) const {
    return sync_chunk_async(std::string(id), expected_length).get();
}
async::Task<std::uint64_t> ReplicatedChunkClient::sync_chunk_async(std::string id, std::optional<std::uint64_t> expected_length) const {
    co_return co_await commit_async([&](const ChunkClient& client, std::size_t) { return client.sync_chunk_async(id, expected_length); });
}
AppendResult ReplicatedChunkClient::append(std::string_view id, std::uint64_t offset, std::string_view data, std::uint32_t wait_timeout_ms) const {
    return append_async(std::string(id), offset, append_buffer(data), wait_timeout_ms).get();
}
AppendResult ReplicatedChunkClient::append(std::string_view id, std::uint64_t offset, const butil::IOBuf& data, std::uint32_t wait_timeout_ms) const {
    return append_async(std::string(id), offset, data, wait_timeout_ms).get();
}
AppendResult ReplicatedChunkClient::append_once(std::string_view id, std::uint64_t offset, const butil::IOBuf& data, std::uint32_t wait_timeout_ms) const {
    return append_once_async(std::string(id), offset, data, wait_timeout_ms).get();
}
async::Task<AppendResult> ReplicatedChunkClient::append_async(std::string id, std::uint64_t offset, std::string data, std::uint32_t wait_timeout_ms) const {
    co_return co_await append_impl_async(std::move(id), offset, append_buffer(data), wait_timeout_ms, true);
}
async::Task<AppendResult> ReplicatedChunkClient::append_async(std::string id, std::uint64_t offset, butil::IOBuf data, std::uint32_t wait_timeout_ms) const {
    co_return co_await append_impl_async(std::move(id), offset, std::move(data), wait_timeout_ms, true);
}
async::Task<AppendResult> ReplicatedChunkClient::append_once_async(std::string id, std::uint64_t offset, butil::IOBuf data, std::uint32_t wait_timeout_ms) const {
    co_return co_await append_impl_async(std::move(id), offset, std::move(data), wait_timeout_ms, false);
}
async::Task<AppendResult> ReplicatedChunkClient::append_impl_async(std::string id, std::uint64_t offset, butil::IOBuf data,
                                                                std::uint32_t wait_timeout_ms, bool verify_existing) const {
    check_append(data.size(), wait_timeout_ms);
    std::vector<async::Task<AppendResult>> tasks; tasks.reserve(nodes_.size());
    std::vector<std::exception_ptr> errors(nodes_.size());
    for (const auto& node : nodes_) tasks.push_back(node.client->append_async(id, offset, data, wait_timeout_ms));
    bool all_confirmed = true;
    for (std::size_t i = 0; i < tasks.size(); ++i) {
        try { co_await tasks[i]; } catch (...) { errors[i] = std::current_exception(); all_confirmed = false; }
    }
    if (all_confirmed) co_return AppendResult{offset, data.size()};
    if (!verify_existing) {
        std::vector<ReplicaReply> replies;
        for (std::size_t i = 0; i < tasks.size(); ++i)
            replies.push_back({nodes_[i].endpoint, errors[i] ? "" : std::to_string(data.size()), errors[i]});
        throw ReplicaCommitError(std::move(replies), "append failed on a replica; abandon this Chunk");
    }
    auto verify = [&](const ChunkClient& client, std::size_t i) -> async::Task<std::uint64_t> {
        if (!errors[i]) co_return data.size();
        wire::Code conflict;
        try { std::rethrow_exception(errors[i]); }
        catch (const RemoteChunkError& error) {
            if (error.code() != wire::OFFSET_CONFLICT && error.code() != wire::FROZEN) throw;
            conflict = error.code();
        }
        try { if ((co_await client.read_chunk_async(id, offset, data.size())).equals(data)) co_return data.size(); }
        catch (const RemoteChunkError& error) {
            if (error.code() != wire::OUT_OF_RANGE) throw;
            throw RemoteChunkError(conflict, "requested range is not fully committed");
        }
        throw RemoteChunkError(conflict, "committed bytes differ at the requested range");
    };
    const auto length = co_await commit_async(verify);
    co_return AppendResult{offset, length};
}
std::uint64_t ReplicatedChunkClient::freeze_chunk(std::string_view id, std::uint64_t expected_length) const {
    return freeze_chunk_async(std::string(id), expected_length).get();
}
async::Task<std::uint64_t> ReplicatedChunkClient::freeze_chunk_async(std::string id, std::uint64_t expected_length) const {
    co_return co_await commit_async([&](const ChunkClient& client, std::size_t) { return client.freeze_chunk_async(id, expected_length); }, nodes_.size() / 2 + 1);
}

} // namespace chunkstore
