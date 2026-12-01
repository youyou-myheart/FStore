#include "support/fmaster_fixture.hpp"
#include "common/chunk_id.hpp"
#include "support/unit.hpp"

#include <fstream>
#include <future>
#include <set>
#include <system_error>
#include <unistd.h>

using namespace fmaster_test;
using unit::check;
namespace fs = std::filesystem;
namespace {
struct Directory {
    fs::path path;
    Directory() {
        char pattern[] = "/tmp/fstore-create-blob-XXXXXX";
        if (!::mkdtemp(pattern)) throw std::runtime_error("mkdtemp failed");
        path = pattern;
    }
    ~Directory() { std::error_code ignored; fs::remove_all(path, ignored); }
};
void configure(master::Store& store) {
    for (unsigned i = 1; i <= 3; ++i) node(store, i, "a");
    wire::SpaceResponse response;
    store.create_space(creation("logs", wire::PlacementPolicy::SINGLE_DATACENTER), response);
}
wire::CreateBlobRequest request(std::uint32_t count = 1, const std::string& space = "logs") {
    wire::CreateBlobRequest result; result.set_space(space); result.set_preallocate_chunks(count); return result;
}
wire::CreateBlobResponse create(master::Store& store, std::uint32_t count = 1, const std::string& space = "logs") {
    wire::CreateBlobResponse result; store.create_blob(request(count, space), result); return result;
}
std::string bytes(const fs::path& path) {
    std::ifstream input(path, std::ios::binary);
    if (!input) throw std::runtime_error("cannot read catalog");
    return {(std::istreambuf_iterator<char>(input)), {}};
}
void rejected(master::Store& store, const wire::CreateBlobRequest& req, wire::Code code) {
    wire::CreateBlobResponse result;
    result.set_revision(123); result.mutable_blob()->set_seq_id(456); result.add_chunks()->set_chunk_id("sentinel");
    const auto before = result.SerializeAsString();
    check(unit::expect<master::Error>([&] { store.create_blob(req, result); }).code() == code, "wrong rejection code");
    check(result.SerializeAsString() == before, "failed creation leaked a partial response");
}
void initial_routes_and_continuation() {
    Directory root; master::Store store(root.path); configure(store);
    wire::BindPGsRequest remove; remove.set_name("logs"); remove.set_start(1); remove.set_count(199);
    wire::SpaceResponse space; store.unbind_pgs(remove, space);
    wire::BindPGsRequest bind; bind.set_name("logs"); bind.set_start(7000000); bind.set_count(2);
    store.bind_pgs(bind, space);
    const auto result = create(store, 1024);
    check(result.has_status() && result.has_blob() && result.blob().seq_id() == 1 && result.chunks_size() == 1024,
          "missing Blob or initial batch");
    check(result.blob().space_id() == space.space().id() && result.revision() == space.revision(), "wrong Space or revision");
    check(chunkstore::hash_chunk_index(chunkstore::ChunkId::parse(result.chunks(0).chunk_id()).index) == result.blob().start_cursor(),
          "initial cursor does not match first Chunk");
    std::set<std::string> ids;
    for (const auto& chunk : result.chunks()) {
        const auto id = chunkstore::ChunkId::parse(chunk.chunk_id());
        check(id.seq_id == result.blob().seq_id() && id.space_id == result.blob().space_id() && id.pg() == chunk.pg().id(),
              "wrong Blob, Space or PG in initial batch");
        check((id.pg() == 0 || id.pg() == 7000000 || id.pg() == 7000001) && ids.insert(chunk.chunk_id()).second,
              "unbound PG or duplicate Chunk");
        check(chunk.space().spec().chunk_size() == 65536 && chunk.pg().replicas_size() == 3 && !chunk.pg().recovering(),
              "missing Space specification or replicas");
    }
    check(result.has_next_cursor(), "missing continuation");
    const auto next = chunks(store, "logs", result.blob().seq_id(), result.next_cursor(), 1024);
    for (const auto& chunk : next.chunks()) check(ids.insert(chunk.chunk_id()).second, "continuation reused an ID");
    const auto replay = chunks(store, "logs", result.blob().seq_id(), result.blob().start_cursor(), 1024);
    for (int i = 0; i < 1024; ++i) check(replay.chunks(i).SerializeAsString() == result.chunks(i).SerializeAsString(), "initial batch cannot be replayed");
    auto default_count = request(); default_count.clear_preallocate_chunks();
    wire::CreateBlobResponse one; store.create_blob(default_count, one);
    check(one.chunks_size() == 1 && one.blob().seq_id() == 2, "default count or sequence incorrect");
}
void invalid_and_unhealthy_are_atomic() {
    Directory root; master::Store store(root.path); configure(store);
    const auto before = bytes(root.path / "spaces.pb");
    rejected(store, request(0), wire::INVALID_ARGUMENT);
    rejected(store, request(1025), wire::INVALID_ARGUMENT);
    rejected(store, request(1, ""), wire::INVALID_ARGUMENT);
    rejected(store, request(1, "missing"), wire::NOT_FOUND);
    node(store, 4, "a");
    wire::BindPGsRequest bind; bind.set_name("logs"); bind.set_start(7000000); bind.set_count(200);
    wire::SpaceResponse space; store.bind_pgs(bind, space);
    check(bytes(root.path / "spaces.pb") != before, "fixture binding was not persisted");
    const auto bound = bytes(root.path / "spaces.pb");
    wire::SetServerStateRequest disable; disable.set_id("s4"); disable.set_disabled(true); store.set_server_state(disable);
    rejected(store, request(1024), wire::CONFLICT);
    check(bytes(root.path / "spaces.pb") == bound, "failed routes persisted a sequence range");
    node(store, 4, "a");
    check(create(store, 1024).blob().seq_id() == 1, "failed creation consumed a sequence");
    const auto reserved = bytes(root.path / "spaces.pb");
    disable.set_id("s1"); store.set_server_state(disable);
    rejected(store, request(1024), wire::CONFLICT);
    check(bytes(root.path / "spaces.pb") == reserved, "failure changed existing reservation");
    node(store, 1, "a");
    check(create(store).blob().seq_id() == 2, "failure consumed a cached sequence");
    store.create_space(creation("empty", wire::PlacementPolicy::SINGLE_DATACENTER), space);
    wire::BindPGsRequest remove; remove.set_name("empty"); remove.set_start(200); remove.set_count(200);
    store.unbind_pgs(remove, space);
    rejected(store, request(1, "empty"), wire::CONFLICT);
}
void restart_rollover_and_concurrency() {
    Directory root; std::uint64_t highest = 0;
    {
        master::Store store(root.path); configure(store);
        check(create(store).blob().seq_id() == 1, "first sequence incorrect");
        wire::AllocateBlobsRequest reserve; reserve.set_name("logs"); reserve.set_count(1024);
        wire::AllocateBlobsResponse response;
        for (int i = 0; i < 3; ++i) store.allocate_blobs(reserve, response);
        reserve.set_count(1023); store.allocate_blobs(reserve, response);
        check(response.blobs(1022).seq_id() == 4096 && create(store).blob().seq_id() == 4097, "reservation rollover failed");
        wire::SpaceResponse space; store.create_space(creation("other", wire::PlacementPolicy::SINGLE_DATACENTER), space);
        std::vector<std::future<wire::CreateBlobResponse>> pending;
        for (unsigned i = 0; i < 32; ++i) pending.push_back(std::async(std::launch::async, [&, i] {
            return create(store, 3, i % 2 ? "logs" : "other");
        }));
        std::set<std::uint64_t> sequences; std::set<std::string> ids;
        for (auto& work : pending) {
            const auto result = work.get();
            check(sequences.insert(result.blob().seq_id()).second, "concurrent Blob sequence collision");
            highest = std::max(highest, result.blob().seq_id());
            for (const auto& chunk : result.chunks()) {
                check(ids.insert(chunk.chunk_id()).second, "concurrent Chunk collision");
                check(chunkstore::ChunkId::parse(chunk.chunk_id()).space_id == result.blob().space_id(), "cross-Space batch");
            }
        }
    }
    master::Store store(root.path); configure(store);
    for (const auto* name : {"logs", "other"}) {
        const auto result = create(store, 2, name);
        check(result.blob().seq_id() > highest, "restart reused an issued sequence");
    }
}
void persistence_failure_does_not_reply() {
    Directory root;
    {
        master::Store store(root.path); configure(store);
        fs::create_directory(root.path / ".spaces.tmp");
        wire::CreateBlobResponse response;
        response.mutable_blob()->set_seq_id(123);
        const auto before = response.SerializeAsString();
        // Store exposes syscall errors; the RPC service maps these to STORAGE_ERROR.
        check(unit::expect<std::system_error>([&] { store.create_blob(request(2), response); }).code().value() == EISDIR,
              "unexpected persistence failure");
        check(response.SerializeAsString() == before, "failed persistence exposed a partial response");
        rejected(store, request(2), wire::STORAGE_ERROR);
        fs::remove(root.path / ".spaces.tmp");
    }
    master::Store store(root.path); configure(store);
    check(create(store, 2).blob().seq_id() == 1, "failed persistence acknowledged a reservation");
}
}
int main() {
    return unit::run({{"initial_routes_and_continuation", initial_routes_and_continuation},
        {"invalid_and_unhealthy_are_atomic", invalid_and_unhealthy_are_atomic},
        {"restart_rollover_and_concurrency", restart_rollover_and_concurrency},
        {"persistence_failure_does_not_reply", persistence_failure_does_not_reply}});
}
