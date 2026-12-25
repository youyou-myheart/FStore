#pragma once
#include "fmaster.pb.h"
namespace chunkstore { class ShardService; }
namespace chunkstore::master {
class Store;
namespace wire = ::fstore::master::v1;
// Called on FConfigSync's owner after a complete observation round.
void schedule_shards(Store&, ShardService&);
// Full online virtual-bucket Split & Merge executors (provisioning + data migration + cutover + cleanup).
void execute_pool_split(Store&, ShardService*, const wire::SplitPoolShardRequest&, wire::SplitPoolShardResponse&);
void execute_pool_merge(Store&, ShardService*, const wire::MergePoolShardsRequest&, wire::MergePoolShardsResponse&);
}
