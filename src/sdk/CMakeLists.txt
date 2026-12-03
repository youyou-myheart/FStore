# SDK libraries depend on shared types/protocols, not server implementations.
add_library(chunk_client STATIC chunk_client.cpp)
target_link_libraries(chunk_client PUBLIC chunk_rpc)
add_library(fmaster_client STATIC fmaster_client.cpp)
target_link_libraries(fmaster_client PUBLIC fmaster_rpc)
add_library(fmeta_client STATIC fmeta_client.cpp fmeta_distributed_client.cpp)
target_link_libraries(fmeta_client PUBLIC fmeta_rpc fmaster_client)
add_library(space_client STATIC space_client.cpp space_client_validation.cpp blob_writer.cpp)
target_link_libraries(space_client PUBLIC chunk_client fmaster_client fmeta_client)
