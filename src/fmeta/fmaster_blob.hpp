#pragma once
#include "fmeta/fmeta_shard.hpp"
#include "kv/replicated_kv.hpp"
#include "common/topology/fmaster_store.hpp"

// Source compatibility for the former colocated FMaster Blob catalog.
namespace chunkstore::master { using BlobCatalog = meta::Shard; }
