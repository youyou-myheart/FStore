#include "fha/fha_storage_rpc.hpp"

#include <brpc/channel.h>
#include <brpc/closure_guard.h>
#include <brpc/controller.h>

#include <utility>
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
void complete(google::protobuf::RpcController* controller, Response* response,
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
        operation();
        response->mutable_status()->set_code(wire::OK);
    } catch (const std::invalid_argument& error) {
        failure(*response, wire::INVALID_ARGUMENT, error);
    } catch (const Conflict& error) {
        failure(*response, wire::CONFLICT, error);
    } catch (const Corrupt& error) {
        failure(*response, wire::CORRUPT, error);
    } catch (const NotFound& error) {
        failure(*response, wire::NOT_FOUND, error);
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

MetaService::MetaService(const std::filesystem::path& directory) : store_(directory, true) {}

void MetaService::Create(google::protobuf::RpcController* controller, const wire::CreateRequest* request,
                         wire::CreateResponse* response, google::protobuf::Closure* done) {
    complete(controller, response, done, [&] {
        valid_request(*request);
        valid_capacity(request->capacity());
        store_.create(request->chunk_id(), request->capacity());
    });
}

void MetaService::Read(google::protobuf::RpcController* controller, const wire::ReadRequest* request,
                       wire::ReadResponse* response, google::protobuf::Closure* done) {
    complete(controller, response, done, [&] {
        valid_request(*request);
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
}

void MetaService::Write(google::protobuf::RpcController* controller, const wire::WriteRequest* request,
                        wire::WriteResponse* response, google::protobuf::Closure* done) {
    complete(controller, response, done, [&] {
        valid_request(*request);
        valid_write(request->offset(), request->length(), request->data());
        store_.write(request->chunk_id(), request->offset(), request->data(), request->seal());
    });
}

struct RpcReplica::Impl {
    brpc::Channel channel;
    wire::MetaChunkService_Stub stub{&channel};

    Impl(const std::string& endpoint, int timeout_ms) {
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

RpcReplica::RpcReplica(const std::string& endpoint, int timeout_ms) : impl_(std::make_unique<Impl>(endpoint, timeout_ms)) {}
RpcReplica::~RpcReplica() = default;

void RpcReplica::create(const std::string& id, std::uint64_t capacity) {
    valid_id(id);
    valid_capacity(capacity);
    wire::CreateRequest request;
    request.set_space(std::string(metaspace::name)); request.set_pg_id(metaspace::pg(id)); request.set_chunk_id(id); request.set_capacity(capacity);
    wire::CreateResponse response;
    brpc::Controller controller;
    impl_->stub.Create(&controller, &request, &response, nullptr);
    check_response(controller, response);
}

View RpcReplica::read(const std::string& id) {
    valid_id(id);
    wire::ReadRequest request;
    request.set_space(std::string(metaspace::name)); request.set_pg_id(metaspace::pg(id)); request.set_chunk_id(id);
    wire::ReadResponse response;
    brpc::Controller controller;
    impl_->stub.Read(&controller, &request, &response, nullptr);
    check_response(controller, response);
    if (!response.capacity() || response.capacity() > max_chunk_bytes || response.data().size() > response.capacity() ||
        (response.has_logical_length() && response.logical_length() != response.data().size())) {
        throw Corrupt("invalid metadata snapshot response");
    }
    return {response.capacity(), response.sealed(), std::move(*response.mutable_data())};
}

Head RpcReplica::head(const std::string& id) {
    valid_id(id);
    wire::ReadRequest request;
    request.set_space(std::string(metaspace::name)); request.set_pg_id(metaspace::pg(id)); request.set_chunk_id(id); request.set_head_only(true);
    wire::ReadResponse response;
    brpc::Controller controller;
    impl_->stub.Read(&controller, &request, &response, nullptr);
    check_response(controller, response);
    // An older peer can ignore head_only and return a full snapshot. Requiring
    // length presence avoids mistaking that reply (including empty data) for a head.
    if (!response.has_logical_length() || !response.data().empty() || !response.capacity() ||
        response.capacity() > max_chunk_bytes || response.logical_length() > response.capacity()) {
        throw Corrupt("invalid metadata head response");
    }
    return {response.capacity(), response.sealed(), response.logical_length()};
}

void RpcReplica::write(const std::string& id, std::uint64_t offset, std::string_view data, bool seal) {
    valid_id(id);
    valid_write(offset, data.size(), data);
    wire::WriteRequest request;
    request.set_space(std::string(metaspace::name)); request.set_pg_id(metaspace::pg(id)); request.set_chunk_id(id); request.set_offset(offset);
    request.set_length(data.size()); request.set_seal(seal);
    if (!data.empty()) request.set_data(data.data(), data.size());
    wire::WriteResponse response;
    brpc::Controller controller;
    impl_->stub.Write(&controller, &request, &response, nullptr);
    check_response(controller, response);
}
} // namespace chunkstore::fha
