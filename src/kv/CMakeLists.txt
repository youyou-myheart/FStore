add_library(replicated_kv STATIC replicated_kv.cpp)
target_link_libraries(replicated_kv PUBLIC fha)

add_library(kv_coordination STATIC coordination.cpp)
target_link_libraries(kv_coordination PUBLIC replicated_kv fmeta_rpc)
