#pragma once
namespace chunkstore { class ShardService; }
namespace chunkstore::master {
class Store;
// Called on FConfigSync's owner after a complete observation round.
void schedule_shards(Store&, ShardService&);
}
