#pragma once
#include "fha/fha_storage_rpc.hpp"
#include "common/metaspace.hpp"
#include <array>
#include <map>

namespace chunkstore::fha {
struct StorageRoute {
    std::uint32_t pg = 0;
    std::uint64_t epoch = 0;
    bool recovering = false;
    std::array<std::string, 5> endpoints;
    // Physical forwarding only. Never grants voting rights to a replacement.
    std::map<std::string, std::string> moved;
};
// All allocation, channel caching, operations and destruction run on the FHA
// owner. Configuration is installed between FHA operations. Individual
// suspended RPCs pin their endpoint/epoch; late discovery cannot
// overwrite a newer route or turn an already NORMAL route into recovery.
class RoutedStorage {
public:
    RoutedStorage(std::array<std::string, 5> seeds, int timeout, RpcReplicaOptions options = {});
    void update(const std::vector<StorageRoute>& routes);
    std::shared_ptr<Replica> journal(unsigned position);
    std::shared_ptr<Replica> voter(const std::string& identity);
    const StorageRoute& route(const std::string& id) const;
    const StorageRoute& destination(std::uint32_t avoid) const;
    std::string allocate_root(std::string prefix, std::uint32_t pg) const;
private:
    class Position;
    friend class Position;
    void refresh(const std::string& id);
    async::Task<void> refresh_async(std::string id);
    std::shared_ptr<RpcReplica> transport(const std::string&, std::uint64_t);
    std::array<StorageRoute, metaspace::pg_count> routes_;
    std::map<std::pair<std::string, std::uint64_t>, std::shared_ptr<RpcReplica>> channels_;
    int timeout_;
    RpcReplicaOptions options_;
    bool fixed_routes_ = false; // Background copies never mix placement epochs.
};
}
