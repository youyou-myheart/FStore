#include "support/chunk_ids.hpp"
#include "fserver/chunk_service.hpp"
#include "fserver/chunk_store.hpp"
#include "fserver/chunk_repair.hpp"
#include "fha/fha_storage_rpc.hpp"
#include "sdk/chunk_client.hpp"
#include "common/chunk_id.hpp"
#include "common/metaspace.hpp"
#include "support/unit.hpp"
#include <brpc/server.h>
#include <brpc/channel.h>
#include <brpc/controller.h>
#include <butil/endpoint.h>
#include <butil/crc32c.h>
#include <sys/uio.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <unistd.h>
#include <array>
#include <atomic>
#include <condition_variable>
#include <cstdio>
#include <future>
#include <map>
#include <mutex>
#include <set>

using namespace chunkstore;
using namespace std::chrono_literals;
using unit::check;
namespace {
pid_t tid() { return ::syscall(SYS_gettid); }
std::string fd_path(int fd) {
    char name[64], path[4096];
    std::snprintf(name, sizeof(name), "/proc/self/fd/%d", fd);
    const auto size = ::readlink(name, path, sizeof(path));
    return size > 0 ? std::string(path, size) : std::string{};
}
struct Trace {
    struct Target { std::string root, id; pid_t expected; std::set<std::string> operations; };
    std::atomic<bool> enabled{false};
    std::mutex mutex;
    std::vector<Target> targets;
    std::string wrong;
    void add(const std::filesystem::path& root, const std::string& id, pid_t thread) {
        std::lock_guard lock(mutex); targets.push_back({root.string() + "/", id, thread, {}});
    }
    void path(const std::string& path, const char* op) {
        if (!enabled.load()) return;
        std::lock_guard lock(mutex);
        for (auto& target : targets) {
            if (!path.starts_with(target.root) || path.find(target.id) == path.npos) continue;
            target.operations.insert(op);
            if (tid() != target.expected && wrong.empty()) wrong = std::string(op) + " on wrong thread: " + path;
        }
    }
    void fd(int fd, const char* op) { if (enabled.load()) path(fd_path(fd), op); }
    void verify(const std::set<std::string>& required) {
        std::lock_guard lock(mutex);
        check(wrong.empty(), wrong.c_str());
        std::set<std::string> seen;
        for (const auto& target : targets) {
            check(!target.operations.empty(), "no real file operations observed for tracked Chunk");
            seen.insert(target.operations.begin(), target.operations.end());
        }
        for (const auto& op : required) check(seen.contains(op), ("missing observed syscall: " + op).c_str());
    }
} trace;
struct Tracing {
    Tracing() { trace.targets.clear(); trace.wrong.clear(); trace.enabled = true; }
    ~Tracing() { trace.enabled = false; }
};
struct SyncGate {
    std::mutex mutex;
    std::condition_variable changed;
    std::string path;
    bool entered = false, released = true;
    std::atomic<bool> armed{false};
    void arm(std::string target) {
        std::lock_guard lock(mutex); path = std::move(target); entered = false; released = false; armed = true;
    }
    void at(int fd) {
        if (!armed.load()) return;
        const auto actual = fd_path(fd);
        std::unique_lock lock(mutex);
        if (actual != path || released) return;
        entered = true; changed.notify_all();
        if (!changed.wait_for(lock, 5s, [&] { return released; })) std::terminate();
    }
    void wait() { std::unique_lock lock(mutex); check(changed.wait_for(lock, 2s, [&] { return entered; }), "write did not reach actual fdatasync"); }
    void release() { std::lock_guard lock(mutex); released = true; armed = false; changed.notify_all(); }
} gate;
struct Unblock { ~Unblock() { gate.release(); } };
struct Directory {
    std::filesystem::path path;
    Directory() { char name[] = "/tmp/fstore-owner-XXXXXX"; if (!mkdtemp(name)) throw std::runtime_error("mkdtemp"); path = name; }
    ~Directory() { std::error_code ignored; std::filesystem::remove_all(path, ignored); }
};
struct Node {
    Directory dir;
    ChunkStore store{dir.path};
    fha::MetaService meta{dir.path / ".meta_space", {}, {4, 256, 64 * 1024 * 1024}};
    std::unique_ptr<rpc::v1::ChunkService> service = make_chunk_service(store, 4, 64, {}, &meta.store());
    brpc::Server server;
    Node() {
        check(server.AddService(service.get(), brpc::SERVER_DOESNT_OWN_SERVICE) == 0, "add chunk service");
        check(server.AddService(&meta, brpc::SERVER_DOESNT_OWN_SERVICE) == 0, "add metadata service");
        brpc::ServerOptions options; options.num_threads = 8;
        check(server.Start("127.0.0.1:0", &options) == 0, "start server");
    }
    ~Node() { server.Stop(0); server.Join(); }
    std::string endpoint() { return butil::endpoint2str(server.listen_address()).c_str(); }
    pid_t track(const std::string& id, bool metadata = false) {
        auto& store_ref = metadata ? static_cast<OwnerBound&>(meta.store()) : store;
        auto thread = store_ref.on_owner(id, [] { return tid(); });
        check(thread != tid(), "Chunk assigned to coordinator instead of worker");
        trace.add(dir.path, id, thread); return thread;
    }
};
std::string id_for(unsigned lane, unsigned start = 1) {
    for (unsigned i = start; ; ++i) {
        const auto id = ChunkId{i, 1, i}.str();
        if (std::hash<std::string_view>{}(id) % 4 == lane) return id;
    }
}
void ordinary_lifetime_and_background() {
    Node node;
    Tracing tracing;
    const auto id = id_for(0), other = id_for(1);
    const auto first = node.track(id), second = node.track(other);
    check(first != second, "different owners are the same OS thread");
    ChunkClient client(node.endpoint());
    client.create_chunk(id, 4096); client.create_chunk(other, 4096);
    client.append(other, 0, "fast", 0);
    for (unsigned n = 0; n < 12; ++n) {
        client.append(id, n, "x", 0);
        check(client.read_chunk(id, 0, n + 1).size() == n + 1, "read lost an acknowledged append");
        std::this_thread::sleep_for(2ms); // drain to idle; ownership must not expire
        check(node.store.on_owner(id, [] { return tid(); }) == first, "idle Chunk migrated");
    }
    gate.arm((node.dir.path / id.substr(0, 2) / (id + ".open")).string());
    auto write = client.append_async(id, 12, std::string("y"), 0);
    Unblock release;
    gate.wait();
    ChunkClient deadline(node.endpoint(), {1000, 50});
    auto read = deadline.read_chunk_async(id, 0, 12);
    check(client.read_chunk(other, 0, 4).to_string() == "fast", "unrelated owner stalled");
    unit::expect<RpcError>([&] { read.get(); });
    gate.release(); write.get();
    check(client.read_chunk(id, 12, 1).to_string() == "y", "same-owner read did not see completed write");
    check(client.sync_chunk(id, 13) == 13, "sync length");
    client.freeze_chunk(id);
    auto stamp = client.delete_chunk(id); client.restore_chunk(id, stamp);
    check(client.read_chunk(id, 0, 13).size() == 13, "restore content");
    stamp = client.delete_chunk(id);
    node.store.collect_trash(stamp + 25ULL * 3600 * 1000000000);
    const auto trash = node.dir.path / id.substr(0, 2) / ".trash" / (id + "." + std::to_string(stamp) + ".frozen");
    check(!std::filesystem::exists(trash), "TTL sweep did not delete trash");
    unit::expect<std::logic_error>([&] { node.store.on_owner(id, [&] { node.store.on_owner(other, [] {}); }); });
    trace.verify({"pread", "pwritev", "fdatasync", "unlink"});
}
void bidirectional_replication_and_digest() {
    Node a, b;
    Tracing tracing;
    // Both chunks share a lane on each node. Holding source owners across the
    // peer RPC would deadlock two simultaneous repairs.
    const auto x = id_for(0);
    const auto ax = a.track(x), bx = b.track(x);
    std::string y;
    for (unsigned i = 100; i < 1000; ++i) {
        const auto candidate = ChunkId{i, 1, i}.str();
        const auto at = a.store.on_owner(candidate, [] { return tid(); });
        const auto bt = b.store.on_owner(candidate, [] { return tid(); });
        if (at == ax && bt == bx) { y = candidate; break; }
    }
    check(!y.empty() && a.track(y) == ax && b.track(y) == bx, "repair fixture must share owner lanes");
    trace.add(a.dir.path, "/#", ax); trace.add(b.dir.path, "/#", bx);
    ChunkClient ac(a.endpoint()), bc(b.endpoint());
    const std::string bytes(256 * 1024, 'r');
    ac.create_chunk(x, bytes.size()); ac.append(x, 0, bytes, 0); ac.freeze_chunk(x);
    bc.create_chunk(y, bytes.size()); bc.append(y, 0, bytes, 0); bc.freeze_chunk(y);
    auto ab = std::async(std::launch::async, [&] { return ac.repair_chunk(x, b.endpoint(), 3000); });
    auto ba = std::async(std::launch::async, [&] { return bc.repair_chunk(y, a.endpoint(), 3000); });
    check(ab.get() == bytes.size() && ba.get() == bytes.size(), "bidirectional repair failed");
    check(ac.read_chunk(y, 0, bytes.size()).to_string() == bytes && bc.read_chunk(x, 0, bytes.size()).to_string() == bytes, "repair data differs");
    // Single-chunk digest and PG enumeration use control coordinators, then
    // hand individual file work back to its owner.
    brpc::Channel channel; brpc::ChannelOptions options; options.protocol = brpc::PROTOCOL_BAIDU_STD;
    check(channel.Init(a.endpoint().c_str(), &options) == 0, "channel");
    rpc::v1::ChunkService_Stub stub(&channel);
    rpc::v1::PGInventoryRequest q; q.set_pg_id(ChunkId::parse(x).pg()); q.set_only_chunk(x); q.set_digest_length(bytes.size());
    rpc::v1::PGInventoryResponse r; brpc::Controller call;
    stub.GetPGInventory(&call, &q, &r, nullptr);
    check(!call.Failed() && r.status().code() == rpc::v1::OK && r.chunks_size() == 1 && r.chunks(0).crc32c() == butil::crc32c::Value(bytes.data(), bytes.size()), "digest request failed");
    trace.verify({"pread", "pwritev", "repair-read", "repair-write", "close"});
}
void partial_repair_expires_on_owner() {
    Node node;
    Tracing tracing;
    const auto id = id_for(0);
    const auto owner = node.store.on_owner(id, [] { return tid(); });
    trace.add(node.dir.path, "/#", owner);
    RepairReceiver receiver(node.store, &node.meta.store(), 20ms);
    rpc::v1::RepairBlock block; block.set_chunk_id(id); block.set_transfer_id("partial");
    block.set_total_length(2); block.set_capacity(8); block.set_close_reason(rpc::v1::USER_FREEZE);
    block.set_crc32c(butil::crc32c::Value("a", 1));
    butil::IOBuf data; data.append("a", 1);
    check(receiver.receive(block, data) == 1, "partial repair offset");
    const auto until = std::chrono::steady_clock::now() + 2s;
    bool closed = false;
    do {
        { std::lock_guard lock(trace.mutex); closed = trace.targets.front().operations.contains("close"); }
        if (closed) break;
        std::this_thread::sleep_for(1ms);
    } while (std::chrono::steady_clock::now() < until);
    check(closed, "expired staging FD was not closed");
    block.set_offset(1);
    unit::expect<RepairConflict>([&] { receiver.receive(block, data); });
    trace.verify({"close", "repair-write"});
}

void metadata_rpc_repair_inventory_gc() {
    Node a, b;
    Tracing tracing;
    const std::string id = test::part("owner-journal");
    a.track(id, true); b.track(id, true);
    fha::RpcReplica peer(a.endpoint()), target(b.endpoint());
    peer.create_journal(id, 8192);
    peer.write(id, 0, "FJM1-data");
    for (unsigned i = 0; i < 10; ++i) {
        check(peer.head(id).length == 9 && peer.read_range(id, 0, 9).data == "FJM1-data", "metadata read differs");
        std::this_thread::sleep_for(2ms);
    }
    check(a.meta.store().seal_journal(id) == 9, "journal seal");
    check(a.meta.store().inventory(metaspace::pg(id), "", 10).size() == 1, "metadata inventory");
    check(a.meta.store().journals(metaspace::pg(id), "", 10).size() == 1, "journal inventory");
    brpc::Channel channel; brpc::ChannelOptions options; options.protocol = brpc::PROTOCOL_BAIDU_STD;
    check(channel.Init(a.endpoint().c_str(), &options) == 0, "channel");
    rpc::v1::ChunkService_Stub stub(&channel);
    rpc::v1::RepairRequest q; q.set_chunk_id(id); q.set_metadata(true); q.set_extend_only(true); q.set_destination(b.endpoint());
    rpc::v1::RepairResponse r; brpc::Controller call;
    stub.RepairChunk(&call, &q, &r, nullptr);
    check(!call.Failed() && r.status().code() == rpc::v1::OK && target.read(id).data == "FJM1-data", "metadata repair failed");
    peer.retire_journal(id);
    const auto now = std::chrono::duration_cast<std::chrono::seconds>(std::chrono::system_clock::now().time_since_epoch()).count();
    check(a.meta.store().collect_trash(now + 25 * 3600, 256) == 1, "metadata TTL collection");
    trace.verify({"pread", "pwrite", "pwritev", "fsync", "fdatasync", "unlinkat"});
}
} // namespace

extern "C" int __real_fsync(int);
extern "C" int __wrap_fsync(int fd) { trace.fd(fd, "fsync"); return __real_fsync(fd); }
extern "C" int __real_fdatasync(int);
extern "C" int __wrap_fdatasync(int fd) { trace.fd(fd, "fdatasync"); gate.at(fd); return __real_fdatasync(fd); }
extern "C" ssize_t __real_pread(int, void*, size_t, off_t);
extern "C" ssize_t __wrap_pread(int fd, void* data, size_t size, off_t offset) { trace.fd(fd, "pread"); return __real_pread(fd, data, size, offset); }
extern "C" ssize_t __real_pwrite(int, const void*, size_t, off_t);
extern "C" ssize_t __wrap_pwrite(int fd, const void* data, size_t size, off_t offset) { trace.fd(fd, "pwrite"); return __real_pwrite(fd, data, size, offset); }
extern "C" ssize_t __real_preadv(int, const struct iovec*, int, off_t);
extern "C" ssize_t __wrap_preadv(int fd, const struct iovec* data, int count, off_t offset) { trace.fd(fd, "preadv"); return __real_preadv(fd, data, count, offset); }
extern "C" ssize_t __real_pwritev(int, const struct iovec*, int, off_t);
extern "C" ssize_t __wrap_pwritev(int fd, const struct iovec* data, int count, off_t offset) { trace.fd(fd, "pwritev"); return __real_pwritev(fd, data, count, offset); }
extern "C" int __real_close(int);
extern "C" int __wrap_close(int fd) { trace.fd(fd, "close"); return __real_close(fd); }
extern "C" int __real_unlink(const char*);
extern "C" int __wrap_unlink(const char* path) { trace.path(path, "unlink"); return __real_unlink(path); }
extern "C" int __real_unlinkat(int, const char*, int);
extern "C" int __wrap_unlinkat(int fd, const char* name, int flags) { if (trace.enabled.load()) trace.path(fd_path(fd) + "/" + name, "unlinkat"); return __real_unlinkat(fd, name, flags); }
// bRPC is a shared library: --wrap(preadv/pwritev/close) does not interpose
// its internal calls. Observe its out-of-line synchronous I/O entry points too.
extern "C" void real_scoped_free(int) asm("__real__ZN5butil8internal19ScopedFDCloseTraits4FreeEi");
extern "C" void wrap_scoped_free(int) asm("__wrap__ZN5butil8internal19ScopedFDCloseTraits4FreeEi");
extern "C" void wrap_scoped_free(int fd) { trace.fd(fd, "close"); real_scoped_free(fd); }
extern "C" ssize_t real_pcut(butil::IOBuf*, int, off_t, size_t) asm("__real__ZN5butil5IOBuf25pcut_into_file_descriptorEilm");
extern "C" ssize_t wrap_pcut(butil::IOBuf*, int, off_t, size_t) asm("__wrap__ZN5butil5IOBuf25pcut_into_file_descriptorEilm");
extern "C" ssize_t wrap_pcut(butil::IOBuf* buffer, int fd, off_t offset, size_t size) {
    trace.fd(fd, "repair-write"); return real_pcut(buffer, fd, offset, size);
}
extern "C" ssize_t real_pappend(butil::IOPortal*, int, off_t, size_t) asm("__real__ZN5butil8IOPortal28pappend_from_file_descriptorEilm");
extern "C" ssize_t wrap_pappend(butil::IOPortal*, int, off_t, size_t) asm("__wrap__ZN5butil8IOPortal28pappend_from_file_descriptorEilm");
extern "C" ssize_t wrap_pappend(butil::IOPortal* buffer, int fd, off_t offset, size_t size) {
    trace.fd(fd, "repair-read"); return real_pappend(buffer, fd, offset, size);
}

int main() {
    return unit::run({
        {"ordinary RPCs, idle ownership, blocked owner, TTL GC", ordinary_lifetime_and_background},
        {"bidirectional same-lane repair and digest", bidirectional_replication_and_digest},
        {"metadata read/write, repair, inventory and TTL GC", metadata_rpc_repair_inventory_gc},
        {"partial repair timeout cleans up on owner", partial_repair_expires_on_owner},
    });
}
