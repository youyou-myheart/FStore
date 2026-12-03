#pragma once
#include "common/topology/fmaster_store.hpp"
#include <chrono>
#include <stop_token>
namespace chunkstore { class ShardService; }
namespace chunkstore::master {
void recover_metadata_pg(Store&, ShardService&, const wire::PGRecovery&, std::chrono::milliseconds, std::stop_token);
}
