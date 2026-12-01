#pragma once
#include "fha/fha_instance.hpp"

// Source compatibility for previous releases. New code uses fha::Instance;
// the business shard is meta::Shard above kv::DB.
namespace chunkstore::fha {
using Shard = Instance;
using ShardStatus = InstanceStatus;
}
