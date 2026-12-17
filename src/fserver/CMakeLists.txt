add_library(chunk_store STATIC chunk_store.cpp chunk_state.cpp traffic_limiter.cpp pg_inventory.cpp)
target_link_libraries(chunk_store PUBLIC fstore_capacity Threads::Threads)
add_library(chunk_repair STATIC chunk_repair.cpp)
target_link_libraries(chunk_repair PUBLIC chunk_store chunk_rpc fha_storage fha)
add_library(chunk_service STATIC chunk_service.cpp)
target_link_libraries(chunk_service PUBLIC chunk_repair fha_storage_rpc)
# Keep the historical executable name used by deployments and onebox.
add_executable(chunk_server chunk_server.cpp fserver_heartbeat.cpp volume_manager.cpp)
target_link_libraries(chunk_server PRIVATE chunk_service fmaster_rpc fstore_admin_http)
