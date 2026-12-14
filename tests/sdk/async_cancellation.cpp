#include "sdk/chunk_client.hpp"
#include "support/unit.hpp"
#include <brpc/controller.h>
#include <brpc/server.h>
#include <butil/endpoint.h>
#include <array>
#include <condition_variable>
#include <mutex>
#include <atomic>
#include <vector>

namespace cs = chunkstore;
namespace wire = chunkstore::rpc::v1;
using unit::check;
namespace {
class HeldRead final : public wire::ChunkService {
    struct Call { brpc::Controller* controller; wire::ReadResponse* response; google::protobuf::Closure* done; };
    std::array<Call, 4> calls_{};
    std::mutex mutex_;
    std::condition_variable changed_;
    unsigned arrived_ = 0, released_ = 0;
public:
    void ReadChunk(google::protobuf::RpcController* controller, const wire::ReadRequest*, wire::ReadResponse* response,
                   google::protobuf::Closure* done) override {
        std::lock_guard lock(mutex_);
        calls_.at(arrived_++) = {static_cast<brpc::Controller*>(controller), response, done}; changed_.notify_all();
    }
    void wait(unsigned count) {
        std::unique_lock lock(mutex_);
        check(changed_.wait_for(lock, std::chrono::seconds(3), [&] { return arrived_ == count; }), "RPC did not arrive asynchronously");
    }
    void release() {
        std::lock_guard lock(mutex_);
        while (released_ < arrived_) {
            auto call = calls_[released_++];
            call.response->mutable_status()->set_code(wire::OK); call.response->set_close_reason(wire::USER_FREEZE);
            call.controller->response_attachment().append("x"); call.done->Run();
        }
    }
};
struct Server {
    HeldRead service;
    brpc::Server server;
    Server() {
        check(server.AddService(&service, brpc::SERVER_DOESNT_OWN_SERVICE) == 0, "add fixture failed");
        check(server.Start("127.0.0.1:0", nullptr) == 0, "start fixture failed");
    }
    ~Server() { service.release(); server.Stop(0); server.Join(); }
};
void token_reuse_does_not_detach_active_call() {
    Server server;
    cs::ChunkClient client(butil::endpoint2str(server.server.listen_address()).c_str());
    cs::async::Cancellation cancel;
    auto first = client.read_with_state_async("chunk", 0, 1, &cancel);
    server.service.wait(1);
    auto duplicate = client.read_with_state_async("chunk", 0, 1, &cancel);
    unit::expect<std::logic_error>([&] { duplicate.get(); });
    cancel.request();
    unit::expect<cs::RpcError>([&] { first.get(); });
    server.service.release(); // Late server reply must not revisit freed client state.
    auto next = client.read_with_state_async("chunk", 0, 1, &cancel);
    server.service.wait(2); server.service.release();
    check(next.get().data.equals("x"), "completed token could not be reused");
    std::thread foreign([&] { unit::expect<std::logic_error>([&] { cancel.request(); }); }); foreign.join();
}
void completed_rpc_allows_immediate_owner_exit() {
    struct QuickRead final : wire::ChunkService {
        void ReadChunk(google::protobuf::RpcController* controller, const wire::ReadRequest*, wire::ReadResponse* response,
                       google::protobuf::Closure* done) override {
            response->mutable_status()->set_code(wire::OK); response->set_close_reason(wire::USER_FREEZE);
            static_cast<brpc::Controller*>(controller)->response_attachment().append("x"); done->Run();
        }
    } service;
    brpc::Server server;
    check(server.AddService(&service, brpc::SERVER_DOESNT_OWN_SERVICE) == 0 && server.Start("127.0.0.1:0", nullptr) == 0, "quick server failed");
    const std::string endpoint = butil::endpoint2str(server.listen_address()).c_str();
    std::atomic<unsigned> failed{0};
    // Repeatedly destroy controller, awaiter, channel and TLS mailbox directly
    // after callback publication, while other network completions are active.
    for (unsigned round = 0; round < 20; ++round) {
        std::vector<std::jthread> owners;
        for (unsigned i = 0; i < 8; ++i) owners.emplace_back([&] {
            try {
                cs::ChunkClient client(endpoint);
                for (unsigned n = 0; n < 8; ++n)
                    if (!client.read_chunk_async("chunk", 0, 1).get().equals("x")) ++failed;
            } catch (...) { ++failed; }
        });
    }
    server.Stop(0); server.Join();
    check(!failed.load(), "callback publication lost a result during owner exit");
}
}
int main() { return unit::run({{"token_reuse_does_not_detach_active_call", token_reuse_does_not_detach_active_call},
    {"completed_rpc_allows_immediate_owner_exit", completed_rpc_allows_immediate_owner_exit}}); }
