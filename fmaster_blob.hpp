#pragma once
#include "fmeta_shard.hpp"
#include "replicated_kv.hpp"
#include "fmaster_store.hpp"

// Source compatibility for the former colocated FMaster Blob catalog.
namespace chunkstore::master { using BlobCatalog = meta::Shard; }
