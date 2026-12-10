#include "sdk/c/fstore.h"
#include "sdk/blob_writer.hpp"
#include <algorithm>
#include <climits>
#include <cstdio>
#include <map>
#include <thread>

using namespace chunkstore;
namespace mw = meta::wire;
namespace {
struct ApiError : std::runtime_error {int category;ApiError(int c,const char* s):runtime_error(s),category(c){}};
void failure(fstore_error* out,int category,int code,const char* message) noexcept {
    if(out){*out={};out->category=category;out->code=code;std::snprintf(out->message,sizeof(out->message),"%s",message);}
}
int caught(fstore_error* out) noexcept {
    try {throw;}
    catch(const ApiError& e){failure(out,e.category,0,e.what());return e.category;}
    catch(const master::RemoteError& e){failure(out,FSTORE_REMOTE,e.code(),e.what());return FSTORE_REMOTE;}
    catch(const RemoteChunkError& e){failure(out,FSTORE_CHUNK_ERROR,e.code(),e.what());return FSTORE_CHUNK_ERROR;}
    catch(const master::RpcError& e){failure(out,FSTORE_TRANSPORT,e.code(),e.what());return FSTORE_TRANSPORT;}
    catch(const RpcError& e){failure(out,FSTORE_TRANSPORT,e.code(),e.what());return FSTORE_TRANSPORT;}
    catch(const std::invalid_argument& e){failure(out,FSTORE_INVALID,0,e.what());return FSTORE_INVALID;}
    catch(const std::exception& e){failure(out,FSTORE_INTERNAL,0,e.what());return FSTORE_INTERNAL;}
    catch(...){failure(out,FSTORE_INTERNAL,0,"unknown C++ exception");return FSTORE_INTERNAL;}
}
std::string bytes(fstore_bytes b) {
    if(b.size>16*1024*1024 || (b.size&&!b.data))throw std::invalid_argument("invalid input bytes");
    return b.size?std::string(static_cast<const char*>(b.data),b.size):std::string{};
}
fstore_bytes view(const std::string& s){return {s.data(),s.size()};}
struct Input {
    fstore_request fields{};
    std::string route,key,value,request_id,start,end,after,cursor,session;
    std::vector<mw::KVMutation> mutations;std::vector<mw::KVCompare> compares;
    explicit Input(const fstore_request& r):fields(r),route(bytes(r.route)),key(bytes(r.key)),value(bytes(r.value)),
        request_id(bytes(r.request_id)),start(bytes(r.start)),end(bytes(r.end)),after(bytes(r.after)),cursor(bytes(r.cursor)),session(bytes(r.session)) {
        if(r.version!=FSTORE_ABI_VERSION || r.size!=sizeof(r) || r.operation<FSTORE_GET || r.operation>FSTORE_REFRESH || (r.flags&~127u))
            throw std::invalid_argument("unsupported request ABI, operation or flags");
        if(r.mutation_count>4090 || r.compare_count>4090 || r.mutation_count+r.compare_count>4090 ||
            (r.mutation_count&&!r.mutations)||(r.compare_count&&!r.compares))throw std::invalid_argument("invalid batch");
        size_t size=0;
        for(size_t i=0;i<r.mutation_count;++i){const auto& m=r.mutations[i];if(m.operation>1)throw std::invalid_argument("invalid mutation");
            auto& v=mutations.emplace_back();v.set_operation(static_cast<mw::KVMutation::Operation>(m.operation));v.set_key(bytes(m.key));v.set_value(bytes(m.value));size+=v.ByteSizeLong();if(size>16*1024*1024)throw std::invalid_argument("batch is too large");}
        for(size_t i=0;i<r.compare_count;++i){const auto& c=r.compares[i];if(c.flags&~3u)throw std::invalid_argument("invalid comparison flags");
            auto& v=compares.emplace_back();v.set_key(bytes(c.key));if(c.flags&FSTORE_COMPARE_EXISTS)v.set_expected_exists(c.exists!=0);if(c.flags&FSTORE_COMPARE_VALUE)v.set_expected_value(bytes(c.value));size+=v.ByteSizeLong();if(size>16*1024*1024)throw std::invalid_argument("batch is too large");}
        if(size>16*1024*1024)throw std::invalid_argument("batch is too large");
        // Do not retain any caller-owned pointer, including unused fields.
        fields.route={};fields.key={};fields.value={};fields.request_id={};fields.start={};fields.end={};fields.after={};fields.cursor={};fields.session={};fields.mutations=nullptr;fields.compares=nullptr;
    }
    template<class T> void group(T& r) const {if(fields.flags&FSTORE_ROUTE)r.set_route_key(route);}
    mw::LeaseRequest lease() const {mw::LeaseRequest r;r.set_shard_id(fields.shard_id);r.set_lease_id(fields.lease_id);r.set_generation(fields.generation);r.set_session_id(session);return r;}
};
struct Row {std::string key,value;uint64_t length=0,revision=0;uint32_t flags=0;};
struct Job {
    fstore_result result{};std::string value,cursor;std::vector<Row> rows;std::vector<fstore_entry> entries;
    async::Task<void> task;bool delivered=false;
    void expose(){entries.reserve(rows.size());for(const auto& row:rows)entries.push_back({view(row.key),view(row.value),row.length,row.revision,row.flags});
        result.value=view(value);result.cursor=view(cursor);result.entries=entries.data();result.entry_count=entries.size();}
};
struct Writer {std::unique_ptr<BlobWriter> writer;bool busy=false;};
}
struct fstore_client {
    const uint64_t owner=async::Loop::current().token();
    std::string master,pool;ClientOptions options;meta::DistributedClient metadata;
    std::map<uint64_t,std::unique_ptr<Job>> jobs;std::map<uint64_t,Writer> writers;
    async::Notification wake;uint64_t next_id=1,next_writer=1;size_t limit;
    fstore_client(const fstore_options& o):master(bytes(o.master)),pool(bytes(o.pool)),
        options{int(o.connect_timeout_ms?o.connect_timeout_ms:1000),int(o.timeout_ms?o.timeout_ms:5000),0},
        metadata(master,pool,options.connect_timeout_ms,options.timeout_ms),limit(o.max_pending?o.max_pending:256){}
    void check(){if(owner!=async::Loop::current().token())throw ApiError(FSTORE_INVALID,"client used outside its owner OS thread");}
    async::Task<void> run(Job& job,Input in) {
        auto& out=job.result;const auto& r=in.fields;
        try {
            switch(r.operation) {
            case FSTORE_GET:{mw::KVGetRequest q;in.group(q);q.set_key(in.key);const auto a=co_await metadata.GetKVAsync(std::move(q));out.found=a.found();job.value=a.value();out.shard_id=a.shard_id();out.lsn=a.applied_lsn();break;}
            case FSTORE_WRITE:{mw::KVWriteRequest q;in.group(q);q.set_request_id(in.request_id);for(auto& m:in.mutations)*q.add_mutations()=std::move(m);const auto a=co_await metadata.WriteKVAsync(std::move(q));out.lsn=a.lsn();out.shard_id=a.shard_id();break;}
            case FSTORE_CONDITIONAL_WRITE:{mw::ConditionalWriteKVRequest q;in.group(q);q.set_request_id(in.request_id);for(auto& m:in.mutations)*q.add_mutations()=std::move(m);for(auto& c:in.compares)*q.add_compares()=std::move(c);if(r.flags&FSTORE_LEASE_GUARD)*q.mutable_lease_guard()=in.lease();const auto a=co_await metadata.ConditionalWriteAsync(std::move(q));out.lsn=a.lsn();out.shard_id=a.shard_id();out.matched=a.matched();out.failed_compare=a.has_failed_compare()?a.failed_compare():UINT32_MAX;break;}
            case FSTORE_SCAN:{mw::KVScanRequest q;in.group(q);q.set_shard_id(r.shard_id);q.set_prefix(in.key);q.set_limit(r.limit);q.set_cursor(in.cursor);q.set_reverse(r.flags&FSTORE_REVERSE);if(r.flags&FSTORE_START)q.set_start_key(in.start);if(r.flags&FSTORE_END)q.set_end_key(in.end);if(r.flags&FSTORE_AFTER)q.set_start_after(in.after);if(r.flags&FSTORE_EXPECT_REVISION)q.set_expected_group_revision(r.revision);
                const auto a=co_await metadata.ScanKVAsync(std::move(q));out.lsn=a.applied_lsn();out.shard_id=a.shard_id();out.group_revision=a.group_revision();out.more=a.has_next_after();job.cursor=a.next_cursor();for(const auto& e:a.entries())job.rows.push_back({e.key(),e.value()});break;}
            case FSTORE_REFRESH:co_await metadata.RefreshAsync();break;
            case FSTORE_SHARD_FOR:out.shard_id=co_await metadata.ShardForAsync(in.key);break;
            case FSTORE_SHARDS:for(const auto id:co_await metadata.ShardsAsync())job.rows.push_back({{}, {},id});break;
            case FSTORE_GRANT_LEASE:case FSTORE_KEEP_ALIVE:case FSTORE_REVOKE_LEASE:{mw::LeaseResponse a;
                if(r.operation==FSTORE_GRANT_LEASE){mw::GrantLeaseRequest q;q.set_shard_id(r.shard_id);q.set_session_id(in.session);q.set_request_id(in.request_id);q.set_ttl_ms(r.ttl_ms);a=co_await metadata.GrantLeaseAsync(std::move(q));}
                else if(r.operation==FSTORE_KEEP_ALIVE)a=co_await metadata.KeepAliveAsync(in.lease());else a=co_await metadata.RevokeLeaseAsync(in.lease());
                out.lease_id=a.lease().id();out.generation=a.lease().generation();out.shard_id=a.shard_id();out.ttl_ms=a.remaining_ms();out.lsn=a.revision();break;}
            case FSTORE_BLOB_CREATE:{auto w=co_await BlobWriter::create_async(master,pool,in.key,in.request_id,options);if(next_writer==0)throw std::overflow_error("writer handles exhausted");out.writer=next_writer++;out.seq_id=w->seq_id();job.value=w->chunk_id();writers.emplace(out.writer,Writer{std::move(w)});break;}
            case FSTORE_BLOB_APPEND:case FSTORE_BLOB_CLOSE:case FSTORE_BLOB_RELEASE:{auto it=writers.find(r.writer);if(it==writers.end())throw std::invalid_argument("invalid Blob writer handle");auto& w=it->second;if(w.busy)throw ApiError(FSTORE_BUSY,"Blob writer already has an operation in flight");
                w.busy=true;try {if(r.operation==FSTORE_BLOB_APPEND)(void)co_await w.writer->append_async(std::move(in.value),r.wait_ms);else if(r.operation==FSTORE_BLOB_CLOSE)co_await w.writer->close_async();out.writer=r.writer;out.seq_id=w.writer->seq_id();out.length=w.writer->length();job.value=w.writer->chunk_id();w.busy=false;}catch(...){w.busy=false;throw;}
                if(r.operation==FSTORE_BLOB_RELEASE)writers.erase(it);break;}
            case FSTORE_BLOB_GET:{const auto a=r.seq_id?co_await metadata.get_blob_async(r.seq_id):co_await metadata.get_blob_async(in.key);out.seq_id=a.blob().seq_id();out.length=a.blob().logical_length();out.finalized=a.blob().finalized();out.freeze_pending=a.blob().freeze_pending();out.lsn=a.applied_lsn();break;}
            case FSTORE_BLOB_CHUNKS:{const auto a=co_await metadata.list_blob_chunks_async(r.seq_id,r.limit?r.limit:100,(r.flags&FSTORE_AFTER)?std::optional<uint64_t>(r.offset):std::nullopt);out.seq_id=a.blob().seq_id();out.more=a.has_next_after_cursor();out.next_after=a.next_after_cursor();out.lsn=a.applied_lsn();
                for(const auto& id:a.chunk_ids()){Row row;row.key=id;for(const auto& e:a.closed_chunks())if(e.chunk_id()==id){row.length=e.length();row.flags=1u|(e.freeze_pending()?2u:0u);}job.rows.push_back(std::move(row));}break;}
            case FSTORE_BLOB_READ_CHUNK:{if(r.length>8*1024*1024)throw std::invalid_argument("read exceeds 8 MiB");const auto data=co_await read_blob_chunk_async(metadata,in.key,r.offset,r.length,options);data.copy_to(&job.value);out.length=job.value.size();break;}
            case FSTORE_BLOB_FREEZE_CHUNK:{const auto a=co_await metadata.freeze_blob_chunk_async(in.key);out.length=a.closed().length();out.freeze_pending=a.closed().freeze_pending();out.lsn=a.applied_lsn();break;}
            case FSTORE_BLOB_FINALIZE:{const auto a=co_await metadata.finalize_blob_async(r.seq_id);out.seq_id=a.blob().seq_id();out.length=a.blob().logical_length();out.finalized=a.blob().finalized();out.freeze_pending=a.blob().freeze_pending();break;}
            case FSTORE_BLOB_DELETE:case FSTORE_BLOB_DELETION:{const auto a=r.operation==FSTORE_BLOB_DELETE?co_await metadata.delete_blob_async(r.seq_id):co_await metadata.get_blob_deletion_async(r.seq_id);out.seq_id=a.deletion().blob().seq_id();out.cleanup_complete=a.cleanup_complete();job.value=a.deletion().last_error();for(const auto& t:a.deletion().targets())job.rows.push_back({t.endpoint(),{},t.has_after_cursor()?t.after_cursor():0,0,t.complete()?1u:0u});break;}
            case FSTORE_WATCH:{mw::WatchRequest q;in.group(q);q.set_shard_id(r.shard_id);q.set_prefix(in.key);q.set_from_revision(r.revision);q.set_limit(r.limit);q.set_wait_ms(r.wait_ms);const auto a=co_await metadata.WatchAsync(std::move(q));out.shard_id=a.shard_id();out.lsn=a.revision();out.next_after=a.next_revision();out.group_revision=a.compacted_revision();out.more=a.more();for(const auto& b:a.batches())for(const auto& e:b.events())job.rows.push_back({e.key(),e.value(),e.index(),b.revision(),static_cast<uint32_t>(e.operation())});break;}
            default:throw std::invalid_argument("unknown operation");
            }
        }catch(...){caught(&out.error);}
        co_return;
    }
};
namespace {void check(fstore_client* c){if(!c)throw std::invalid_argument("null client");c->check();}}
extern "C" int fstore_open(const fstore_options* o,fstore_client** result,fstore_error* error) {
    if(result)*result=nullptr;if(error)*error={};
    try{if(!o||!result||o->version!=FSTORE_ABI_VERSION||o->size!=sizeof(*o)||o->connect_timeout_ms>INT_MAX||o->timeout_ms>INT_MAX||o->max_pending>65536||o->master.size==0||o->pool.size==0)throw std::invalid_argument("invalid client options or ABI");*result=new fstore_client(*o);return FSTORE_OK;}catch(...){return caught(error);}
}
extern "C" int fstore_submit(fstore_client* c,const fstore_request* r,uint64_t* id,fstore_error* error) {
    if(id)*id=0;if(error)*error={};
    try{check(c);if(!r||!id)throw std::invalid_argument("null request/output");if(r->version!=FSTORE_ABI_VERSION||r->size!=sizeof(*r))throw std::invalid_argument("unsupported request ABI");if(c->jobs.size()>=c->limit)throw ApiError(FSTORE_BUSY,"maximum pending requests reached");if(c->next_id==0)throw std::overflow_error("request handles exhausted");Input in(*r);auto job=std::make_unique<Job>();const auto number=c->next_id++;job->result.id=number;auto* ptr=job.get();c->jobs.emplace(number,std::move(job));try{ptr->task=c->run(*ptr,std::move(in));}catch(...){c->jobs.erase(number);throw;}*id=number;return FSTORE_OK;}catch(...){return caught(error);}
}
extern "C" int fstore_poll(fstore_client* c,int wait,fstore_result* result,fstore_error* error) {
    if(error)*error={};if(result)*result={};
    try{check(c);if(!result)throw std::invalid_argument("null result");async::poll(128);
        auto ready=[&]()->Job*{for(auto& [id,j]:c->jobs)if(!j->delivered&&j->task.ready())return j.get();return nullptr;};auto* job=ready();
        bool pending=false;for(const auto& [id,j]:c->jobs)pending=pending||!j->task.ready();
        if(!job&&wait&&pending){async::Loop::current().run_one(true);job=ready();}
        if(!job)return 0;job->expose();job->task.get();job->delivered=true;*result=job->result;return 1;
    }catch(...){caught(error);return -1;}
}
extern "C" int fstore_release_result(fstore_client* c,uint64_t id,fstore_error* error) {
    if(error)*error={};try{check(c);auto it=c->jobs.find(id);if(it==c->jobs.end()||!it->second->delivered)throw std::invalid_argument("result not delivered or already released");c->jobs.erase(it);return FSTORE_OK;}catch(...){return caught(error);}
}
extern "C" int fstore_close(fstore_client* c,fstore_error* error) {
    if(error)*error={};try{check(c);if(!c->jobs.empty())throw ApiError(FSTORE_BUSY,"release outstanding results before close");delete c;return FSTORE_OK;}catch(...){return caught(error);}
}
extern "C" void fstore_wake(fstore_client* c){if(c)c->wake.notify();}
