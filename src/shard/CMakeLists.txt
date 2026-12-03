# Shared application assembly for FMaster topology FHA, FMeta workers and
# the legacy combined service; intentionally above the core FHA/KV libraries.
add_library(shard_service STATIC shard_service.cpp)
target_link_libraries(shard_service PUBLIC fha fha_routing fha_storage_rpc fha_control_proto fmeta_shard)
add_library(fha_control ALIAS shard_service)
