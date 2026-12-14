#include "sdk/c/fstore.h"
#include "sdk/c/fstore_fha.h"
#include "support/unit.hpp"
#include <thread>
#include <string>
using unit::check;
namespace {
fstore_bytes bytes(const char* s){return {s,std::char_traits<char>::length(s)};}
void boundary(){
 fstore_error error{};fstore_client* client=nullptr;
 fstore_options options{FSTORE_ABI_VERSION,sizeof(fstore_options),bytes("127.0.0.1:1"),bytes("logs"),20,20,1};
 check(!fstore_open(&options,&client,&error)&&client,"C open failed");
 fstore_request request{};request.version=FSTORE_ABI_VERSION;request.size=sizeof(request);request.operation=FSTORE_BLOB_READ_CHUNK;request.length=9*1024*1024;
 uint64_t id=0;check(!fstore_submit(client,&request,&id,&error)&&id,"async request rejected");
 uint64_t second;check(fstore_submit(client,&request,&second,&error)==FSTORE_BUSY,"pending bound ignored");
 check(fstore_close(client,&error)==FSTORE_BUSY,"close discarded outstanding result");
 check(fstore_release_result(client,id,&error)==FSTORE_INVALID,"unobserved result released");
 std::thread foreign([&]{fstore_result out{};fstore_error e{};check(fstore_poll(client,0,&out,&e)==-1 && e.category==FSTORE_INVALID,"wrong-thread poll accepted");check(fstore_close(client,&e)==FSTORE_INVALID,"wrong-thread close accepted");fstore_wake(client);});foreign.join();
 fstore_result result{};check(fstore_poll(client,0,&result,&error)==1 && result.id==id && result.error.category==FSTORE_INVALID,"C++ exception crossed ABI/lost domain");
 check(fstore_poll(client,0,&result,&error)==0,"result delivered twice");check(!fstore_release_result(client,id,&error),"release failed");
 check(fstore_release_result(client,id,&error)==FSTORE_INVALID,"double release accepted");
 request.size=0;check(fstore_submit(client,&request,&id,&error)==FSTORE_INVALID,"bad ABI accepted");
 request.size=sizeof(request);request.operation=FSTORE_WRITE;request.mutation_count=1;request.mutations=nullptr;
 check(fstore_submit(client,&request,&id,&error)==FSTORE_INVALID,"null array accepted");
 check(!fstore_close(client,&error),"C close failed");
}
void fha_boundary() {
    fstore_error error{};
    fstore_fha* group = nullptr;
    fstore_fha_options options{};
    options.version = FSTORE_FHA_ABI_VERSION;
    options.size = sizeof options;
    options.group = "boundary";
    options.shard_id = 1;
    options.node_id = "sdk-test";
    options.callback = [](uintptr_t, uint32_t, uint64_t, fstore_bytes, fstore_fha_image*, fstore_error*) { return 0; };
    options.voters[0] = "127.0.0.1:65530";
    options.voters[1] = "127.0.0.1:65531";
    options.voters[2] = "127.0.0.1:65532";
    options.voters[3] = "127.0.0.1:65533";
    options.voters[4] = options.voters[2];
    check(fstore_fha_open(&options, &group, &error) == FSTORE_INVALID && !group, "duplicate voter");
    options.voters[4] = "127.0.0.1:65534";
    check(fstore_fha_open(&options, &group, &error) == 0 && group, "FHA open");
    fstore_fha_term term{};
    check(fstore_fha_read_begin(group, &term, &error) == FSTORE_REMOTE &&
          error.code == FSTORE_FHA_NOT_LEADER, "follower authorized strong read");
    uint64_t id = 0;
    check(fstore_fha_submit(group, {nullptr, 1}, &id, &error) == FSTORE_INVALID, "null command");
    check(fstore_fha_submit(group, bytes("command"), &id, &error) == FSTORE_REMOTE &&
          error.code == FSTORE_FHA_NOT_LEADER, "follower accepted command");
    std::thread foreign([&] {
        fstore_fha_status info{};
        fstore_error e{};
        check(fstore_fha_inspect(group, &info, &e) == FSTORE_INVALID, "wrong-thread inspect");
        check(fstore_fha_close(group, &e) == FSTORE_INVALID, "wrong-thread close");
    });
    foreign.join();
    check(!fstore_fha_close(group, &error), "FHA close");
}
void invalid_arguments(){fstore_error e{};fstore_client* c=nullptr;check(fstore_open(nullptr,&c,&e)==FSTORE_INVALID,"null options accepted");fstore_result r{};check(fstore_poll(nullptr,0,&r,&e)==-1,"null client accepted");fstore_wake(nullptr);}
}
int main(){return unit::run({{"FHA C ABI owner, role and membership",fha_boundary},{"C ABI lifecycle bounded async results and owner affinity",boundary},{"C ABI validates null arguments",invalid_arguments}});}
