#pragma once
#include <google/protobuf/stubs/callback.h>

namespace chunkstore::rpc {
// Borrowed RPC completion and optional admission lease. No heap-owned callback
// is transferred between threads. Accepted calls invoke this exactly once.
struct Completion {
    google::protobuf::Closure* done = nullptr;
    void* context = nullptr;
    void (*release)(void*) noexcept = nullptr;
    void run() const {
        if (release) release(context);
        if (done) done->Run();
    }
};
}
