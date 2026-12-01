#pragma once
#include "shard/shard_service.hpp"

// Compatibility names; the RPC/worker assembly is an application service,
// not part of the FHA consistency layer.
namespace chunkstore::fha {
using ControlService = ::chunkstore::ShardService;
using ServiceRole = ::chunkstore::ServiceRole;
using ::chunkstore::load_control_config;
}
