#pragma once

#include "common/async.hpp"
#include <brpc/controller.h>

namespace chunkstore::async {

// Real asynchronous bRPC invocation; no thread per request and no synchronous
// RPC hidden inside a worker pool. The callback never applies FSM state,
// consumes a result, or deletes the operation's owner-allocated objects.
template<class Launch> class RpcAwaiter final : public google::protobuf::Closure {
    struct Resume : Loop::Node {
        std::coroutine_handle<> continuation;
        Resume() { run = [](Loop::Node* node) noexcept { auto continuation = static_cast<Resume*>(node)->continuation; continuation.resume(); }; }
    } resume_;
    Loop& loop_ = Loop::current();
    brpc::Controller& controller_;
    Launch launch_;
    Cancellation* cancellation_;
    bool started_ = false, completed_ = false, attached_ = false;
public:
    RpcAwaiter(brpc::Controller& controller, Launch launch, Cancellation* cancellation)
        : controller_(controller), launch_(std::move(launch)), cancellation_(cancellation) {}
    ~RpcAwaiter() override { if (started_ && !completed_) brpc::Join(controller_.call_id()); if (attached_) { cancellation_->detach(); attached_ = false; } }
    bool await_ready() const noexcept { return false; }
    void await_suspend(std::coroutine_handle<> continuation) {
        resume_.continuation = continuation;
        if (cancellation_) {
            cancellation_->attach(&controller_, [](void* call) noexcept { brpc::StartCancel(static_cast<brpc::Controller*>(call)->call_id()); });
            attached_ = true;
        }
        launch_(this); started_ = true;
    }
    void await_resume() {
        // bRPC explicitly allows done to destroy its Controller/Closure: it
        // saves the call ID before Run and never accesses them afterward.
        // Run's final operation only touches Loop, whose producer pin keeps
        // its mailbox alive. Joining here would add a second scheduler wait
        // for call-ID cleanup after the result is already complete.
        completed_ = true;
        if (attached_) { cancellation_->detach(); attached_ = false; }
    }
    void Run() override { loop_.post(resume_); }
};
template<class Launch> auto rpc(brpc::Controller& controller, Launch launch, Cancellation* cancellation = nullptr) {
    return RpcAwaiter<Launch>(controller, std::move(launch), cancellation);
}

} // namespace chunkstore::async
