# SDK libraries depend on shared types/protocols, not server implementations.
add_library(chunk_client STATIC chunk_client.cpp)
target_link_libraries(chunk_client PUBLIC chunk_rpc)
add_library(fmaster_client STATIC fmaster_client.cpp)
target_link_libraries(fmaster_client PUBLIC fmaster_rpc)
add_library(fmeta_client STATIC fmeta_client.cpp fmeta_distributed_client.cpp coordination_session.cpp)
target_link_libraries(fmeta_client PUBLIC fmeta_rpc fmaster_client)
add_library(space_client STATIC space_client.cpp space_client_validation.cpp blob_writer.cpp ec_blob_tier.cpp)
target_link_libraries(space_client PUBLIC chunk_client fmaster_client fmeta_client fstore_erasure)

# A pure C ABI over the existing asynchronous SDK; no HTTP or gateway process.
set_target_properties(chunk_client fmaster_client fmeta_client space_client
    chunk_rpc fmaster_rpc fmeta_rpc fha_storage_proto fha_storage fha_storage_rpc fha fha_routing
    fstore_capacity PROPERTIES POSITION_INDEPENDENT_CODE ON)
add_library(fstore_c SHARED c/fstore_c.cpp c/fstore_fha.cpp)
target_link_libraries(fstore_c PRIVATE space_client fha_routing)
set_target_properties(fstore_c PROPERTIES VERSION 1.0.0 SOVERSION 1
    LIBRARY_OUTPUT_DIRECTORY "${CMAKE_BINARY_DIR}")
include(GNUInstallDirs)
install(TARGETS fstore_c LIBRARY DESTINATION ${CMAKE_INSTALL_LIBDIR})
install(FILES c/fstore.h c/fstore_fha.h DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}/fstore)
