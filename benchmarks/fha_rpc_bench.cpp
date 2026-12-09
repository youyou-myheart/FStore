#include "fha/fha_storage_rpc.hpp"
#include "fha/fha_manifest.hpp"
#include <algorithm>
#include <barrier>
#include <charconv>
#include <chrono>
#include <cstring>
#include <cstdlib>
#include <iostream>
#include <memory>
#include <numeric>
#include <thread>
#include <sys/resource.h>
using namespace chunkstore::fha;
using Clock=std::chrono::steady_clock;
int main(int argc,char**argv) try {
    if(argc<6) throw std::runtime_error("mode threads operations bytes endpoint...");
    const std::string mode=argv[1]; const unsigned threads=std::stoul(argv[2]), operations=std::stoul(argv[3]), bytes=std::stoul(argv[4]);
    const bool quorum=mode=="quorum", write=mode=="write" || quorum;
    if(!threads||!operations||bytes<4||bytes>1048576||threads>64||(quorum && argc!=10)) throw std::runtime_error("bad parameters");
    std::vector<std::string> endpoints(argv+5,argv+argc);
    RpcReplicaOptions rpc_options;
    if (const char* lanes = std::getenv("FHA_BENCH_CONNECTION_LANES")) {
        const auto* end = lanes + std::strlen(lanes);
        const auto [parsed, error] = std::from_chars(lanes, end, rpc_options.connection_lanes);
        if (error != std::errc{} || parsed != end || !rpc_options.connection_lanes || rpc_options.connection_lanes > 64)
            throw std::runtime_error("FHA_BENCH_CONNECTION_LANES must be 1..64");
    }
    const char* run_namespace = std::getenv("FHA_BENCH_NAMESPACE");
    if (run_namespace && (std::strlen(run_namespace) > 32 ||
        !std::all_of(run_namespace, run_namespace + std::strlen(run_namespace), [](unsigned char c) {
            return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_';
        }))) throw std::runtime_error("FHA_BENCH_NAMESPACE must be <=32 alphanumeric, dash or underscore characters");
    std::vector<double> samples(threads*operations);
    struct Result { unsigned count=0; char error[512]{}; };
    std::vector<Result> results(threads);
    std::barrier ready(threads+1), start(threads+1), finish(threads+1);
    std::vector<std::jthread> workers;
    for(unsigned t=0;t<threads;++t) workers.emplace_back([&,t]{
        std::unique_ptr<RpcReplica> peer; std::unique_ptr<ShardJournal> journal;
        std::string payload(bytes,'x'); payload.replace(0,4,"FJM1"); std::string id;
        std::uint64_t offset=0,lsn=0;
        auto operation=[&]{
            if(quorum) journal->append(++lsn,payload);
            else if(write) {peer->write(id,offset,payload); offset+=bytes;}
            else if(mode=="head") { if(peer->head(id).length!=bytes) throw std::runtime_error("bad head"); }
            else if(mode=="read") {auto data=peer->read_range(id,0,bytes);if(data.data.size()!=bytes) throw std::runtime_error("bad read");}
            else throw std::runtime_error("unknown mode");
        };
        auto error=[&](const std::exception&e){std::strncpy(results[t].error,e.what(),511);};
        try {
            for(unsigned n=0;;++n) {
                id="bench-"+mode+"-"+std::to_string(bytes)+"-"+std::to_string(threads)+"-"+std::to_string(t)+"-"+std::to_string(n);
                if(FileReplica::metadata_bucket(id)==t) break;
            }
            // Isolate runs on a persistent server without changing the original
            // metadata-owner placement (including the first quorum LogChunk).
            // Selection and all allocations happen before the timed workload.
            if (run_namespace && *run_namespace) {
                const auto bucket = FileReplica::metadata_bucket(id), log_bucket = FileReplica::metadata_bucket(id + "-l0");
                for (unsigned n = 0;; ++n) {
                    if (n == 10000000) throw std::runtime_error("cannot preserve benchmark owner placement");
                    auto candidate = "ns-" + std::string(run_namespace) + "-" + id + "-" + std::to_string(n);
                    if (FileReplica::metadata_bucket(candidate) == bucket && (!quorum || FileReplica::metadata_bucket(candidate + "-l0") == log_bucket)) {
                        id = std::move(candidate); break;
                    }
                }
            }
            if(quorum) {
                std::vector<std::shared_ptr<Replica>> replicas;
                for(const auto&e:endpoints) replicas.push_back(std::make_shared<RpcReplica>(e,2000,0,rpc_options));
                journal=std::make_unique<ShardJournal>(std::move(replicas),id); journal->prepare(); journal->activate();
            } else {
                peer=std::make_unique<RpcReplica>(endpoints[0],2000,0,rpc_options); peer->create_journal(id,max_chunk_bytes);
                if(!write) peer->write(id,0,payload);
            }
            for(unsigned n=0;n<32;++n) operation();
        } catch(const std::exception&e) {error(e);}
        ready.arrive_and_wait(); start.arrive_and_wait();
        if(!results[t].error[0]) try {
            for(unsigned i=0;i<operations;++i){
                const auto begin=Clock::now(); operation();
                samples[t*operations+i]=std::chrono::duration<double,std::micro>(Clock::now()-begin).count();
                ++results[t].count;
            }
        } catch(const std::exception&e){error(e);}
        finish.arrive_and_wait();
    });
    ready.arrive_and_wait(); rusage cpu_before{}, cpu_after{};
    if (getrusage(RUSAGE_SELF, &cpu_before)) throw std::runtime_error("getrusage before benchmark failed");
    const auto begin=Clock::now(); start.arrive_and_wait(); finish.arrive_and_wait();
    const double seconds=std::chrono::duration<double>(Clock::now()-begin).count();
    if (getrusage(RUSAGE_SELF, &cpu_after)) throw std::runtime_error("getrusage after benchmark failed");
    workers.clear();
    unsigned successful=0,failed=0;for(const auto&r:results){successful+=r.count;if(r.error[0]){++failed;std::cerr<<r.error<<'\n';}}
    if(failed){std::cout<<"{\"errors\":"<<failed<<",\"successes\":"<<successful<<"}\n";return 2;}
    std::sort(samples.begin(),samples.end());
    const auto micros = [](timeval t) { return static_cast<long long>(t.tv_sec) * 1000000 + t.tv_usec; };
    std::cout<<"{\"mode\":\""<<mode<<"\",\"threads\":"<<threads<<",\"connection_lanes\":"<<rpc_options.connection_lanes<<",\"bytes\":"<<bytes<<",\"operations\":"<<successful
      <<",\"seconds\":"<<seconds<<",\"ops_per_second\":"<<successful/seconds<<",\"p50_us\":"<<samples[(samples.size()-1)/2]
      <<",\"p99_us\":"<<samples[(samples.size()-1)*99/100]<<",\"max_us\":"<<samples.back()
      <<",\"mean_us\":"<<std::accumulate(samples.begin(),samples.end(),0.0)/samples.size()
      <<",\"client_user_us\":"<<micros(cpu_after.ru_utime)-micros(cpu_before.ru_utime)
      <<",\"client_system_us\":"<<micros(cpu_after.ru_stime)-micros(cpu_before.ru_stime)
      <<",\"client_voluntary_switches\":"<<cpu_after.ru_nvcsw-cpu_before.ru_nvcsw
      <<",\"client_involuntary_switches\":"<<cpu_after.ru_nivcsw-cpu_before.ru_nivcsw
      <<",\"errors\":0}\n";
} catch(const std::exception&e){std::cerr<<e.what()<<'\n';return 1;}
