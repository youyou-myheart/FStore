add_library(replicated_kv STATIC replicated_kv.cpp)
target_link_libraries(replicated_kv PUBLIC fha)
