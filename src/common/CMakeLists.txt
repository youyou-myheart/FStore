# Source headers use explicit module paths, e.g. common/chunk_id.hpp.
add_library(fstore_common INTERFACE)
target_include_directories(fstore_common INTERFACE "${PROJECT_SOURCE_DIR}/src")

add_library(topology_configuration STATIC topology/shard_scheduling.cpp)
target_link_libraries(topology_configuration PUBLIC fmaster_rpc)
# Shared topology storage/projection used by FMaster and FMeta. Preserve the
# original target name for existing CMake consumers.
add_library(fmaster_store STATIC topology/fmaster_store.cpp topology/fmaster_placement.cpp)
target_link_libraries(fmaster_store PUBLIC topology_configuration)
add_library(fconfig_delta STATIC config/fconfig_delta.cpp)
target_link_libraries(fconfig_delta PUBLIC fmeta_rpc)

add_library(fstore_capacity STATIC disk_capacity.cpp)
target_link_libraries(fstore_capacity PUBLIC fstore_common Threads::Threads)

add_library(fstore_admin_http STATIC admin_http.cpp)
target_link_libraries(fstore_admin_http PUBLIC fstore_common Threads::Threads)

add_library(fstore_erasure STATIC erasure.cpp)
target_link_libraries(fstore_erasure PUBLIC fstore_common)
set_target_properties(fstore_erasure PROPERTIES POSITION_INDEPENDENT_CODE ON)
