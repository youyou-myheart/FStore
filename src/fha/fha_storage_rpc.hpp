#pragma once

#include "fha/fha_storage.hpp"
#include "fha_storage.pb.h"

namespace chunkstore::fha {
class MetaService final : public ::fstore::fha::v1::MetaChunkService {
public:
    explicit MetaService(const std::filesystem::path& directory);
    void Create(google::protobuf::RpcController*, const ::fstore::fha::v1::CreateRequest*,
                ::fstore::fha::v1::CreateResponse*, google::protobuf::Closure*) override;
    void Read(google::protobuf::RpcController*, const ::fstore::fha::v1::ReadRequest*,
              ::fstore::fha::v1::ReadResponse*, google::protobuf::Closure*) override;
    void Write(google::protobuf::RpcController*, const ::fstore::fha::v1::WriteRequest*,
               ::fstore::fha::v1::WriteResponse*, google::protobuf::Closure*) override;
private:
    FileReplica store_;
};

class RpcReplica final : public Replica {
public:
    explicit RpcReplica(const std::string& endpoint, int timeout_ms = 1000);
    ~RpcReplica() override;
    RpcReplica(const RpcReplica&) = delete;
    RpcReplica& operator=(const RpcReplica&) = delete;
    void create(const std::string& id, std::uint64_t capacity) override;
    View read(const std::string& id) override;
    Head head(const std::string& id) override;
    void write(const std::string& id, std::uint64_t offset, std::string_view data, bool seal = false) override;
private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};
} // namespace chunkstore::fha
