add_library(chunk_store STATIC chunk_store.cpp chunk_state.cpp traffic_limiter.cpp pg_inventory.cpp)
target_link_libraries(chunk_store PUBLIC fstore_common Threads::Threads)
add_library(chunk_repair STATIC chunk_repair.cpp)
target_link_libraries(chunk_repair PUBLIC chunk_store chunk_rpc fha_storage fha)
# Keep the historical executable name used by deployments and onebox.
add_executable(chunk_server chunk_server.cpp fserver_heartbeat.cpp)
target_link_libraries(chunk_server PRIVATE chunk_repair fmaster_rpc fha_storage_rpc)
