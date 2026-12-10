#include "fserver/chunk_store.hpp"
#include "common/chunk_id.hpp"
#include "support/unit.hpp"
#include <filesystem>
#include <chrono>
#include <unistd.h>
using namespace chunkstore;
using unit::check;
namespace {
struct Directory {
    std::filesystem::path path;
    Directory(){char p[]="/tmp/fstore-delete-XXXXXX";if(!mkdtemp(p))throw std::runtime_error("mkdtemp");path=p;}
    ~Directory(){std::filesystem::remove_all(path);}
};
const std::string id=ChunkId{1,2,3}.str();
void permanent_rejects_all_recreation_paths() {
    Directory dir;ChunkStore store(dir.path);store.create_chunk(id,64);store.append(id,"committed");
    const int staged=store.open_repair_file(ChunkId{2,2,3}.str());
    const auto timestamp=store.delete_chunk(id,0,true);check(timestamp>0,"existing file did not enter trash");
    check(store.delete_chunk(id,999,true)==0 && store.inventory().deleted(id),"permanent retry is not idempotent across PG epochs");
    unit::expect<ChunkDeleted>([&]{store.create_chunk(id,64);});unit::expect<ChunkDeleted>([&]{store.read_chunk(id,0,1);});
    unit::expect<ChunkDeleted>([&]{store.restore_chunk(id,timestamp);});unit::expect<ChunkDeleted>([&]{store.open_repair_file(id);});
    unit::expect<ChunkDeleted>([&]{store.install_replica(id,staged,{0,64,State::Frozen});});::close(staged);
    const auto later=static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::system_clock::now().time_since_epoch()).count())+25ULL*3600*1000000000;
    store.collect_trash(later);unit::expect<ChunkDeleted>([&]{store.create_chunk(id,64);});
}
void restart_between_tombstone_and_trash() {
    Directory dir;
    {ChunkStore store(dir.path);store.create_chunk(id,64);store.append(id,"payload");store.inventory().tombstone(id);check(store.inventory().chunk_count()==0,"tombstoned Chunk still in repair inventory");}
    {ChunkStore restarted(dir.path);check(restarted.inventory().chunk_count()==0 && restarted.inventory().deleted(id),"restart scanned deleted active file back into inventory");unit::expect<ChunkDeleted>([&]{restarted.inspect_chunk(id);});check(restarted.delete_chunk(id,0,true)>0,"resumed GC did not trash leftover file");}
    {ChunkStore restarted(dir.path);unit::expect<ChunkDeleted>([&]{restarted.create_chunk(id,64);});}
}
void missing_chunk_stays_deleted_and_metadata_is_protected() {
    Directory dir;{ChunkStore store(dir.path);check(store.delete_chunk(id,0,true)==0,"missing deletion was not acknowledged");unit::expect<std::invalid_argument>([&]{store.delete_chunk(ChunkId{1,255,1}.str(),0,true);});}
    ChunkStore store(dir.path);unit::expect<ChunkDeleted>([&]{store.create_chunk(id,64);});
}
}
int main(){return unit::run({{"permanent tombstone survives 24-hour trash GC",permanent_rejects_all_recreation_paths},{"restart after tombstone before trash rename",restart_between_tombstone_and_trash},{"missing replica tombstone and metaspace isolation",missing_chunk_stays_deleted_and_metadata_is_protected}});}
