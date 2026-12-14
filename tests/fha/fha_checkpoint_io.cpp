#include "fha/fha_local_checkpoint.hpp"
#include "fha/fha_checkpoint_io.hpp"
#include "support/unit.hpp"
#include <algorithm>
#include <cerrno>
#include <fstream>
#include <unistd.h>

using namespace chunkstore::fha;
using unit::check;
namespace {
thread_local bool trace = false, fail_sync = false;
thread_local std::size_t dirty = 0, maximum = 0, syncs = 0, writes = 0;
struct Directory {
    std::filesystem::path path;
    Directory() { char p[] = "/tmp/fha-checkpoint-io-XXXXXX"; if (!mkdtemp(p)) throw std::runtime_error("mkdtemp"); path = p; }
    ~Directory() { std::filesystem::remove_all(path); }
};
struct Trace {
    Trace() { dirty = maximum = syncs = writes = 0; trace = true; }
    ~Trace() { trace = fail_sync = false; }
};
std::string read(const std::filesystem::path& path) {
    std::ifstream file(path, std::ios::binary); return {std::istreambuf_iterator<char>(file), {}};
}
void local_sync_is_bounded_and_atomic() {
    Directory d; LocalCheckpoint local; local.directory(d.path);
    ControlCommand control; control.type = ControlType::Checkpoint; control.id = "bounded";
    control.manifest = "manifest"; control.at_lsn = 42;
    const std::string part(100, 'q'); std::string output;
    unsigned maintenance = 0;
    {
        Trace scope;
        const auto digest = local.capture(control, [&](const auto& sink) {
            for (unsigned i = 0; i < 20000; ++i) sink(part);
        }, [&](auto bytes) { output.append(bytes); }, [&] { ++maintenance; });
        check(digest.bytes == 2000000 && output == std::string(2000000, 'q'), "buffering altered snapshot data");
        check(maximum <= CheckpointIo::local_sync_bytes + 1024 && syncs == 4 && writes < 10,
              "local snapshot did not bound dirty bytes and coalesce tiny FSM writes");
        check(maintenance >= 4, "local sync batches did not maintain the lease");
    }
    const auto good = read(d.path / "checkpoint.current");
    {
        Trace scope; fail_sync = true;
        unit::expect<std::system_error>([&] { local.capture(control, [&](const auto& sink) { sink(output); }); });
    }
    check(read(d.path / "checkpoint.current") == good, "failed batch sync replaced published checkpoint");
    unit::expect<Unavailable>([&] {
        local.capture(control, [&](const auto& sink) { sink(output); }, [](auto) { throw Unavailable("shared publication failed"); });
    });
    check(read(d.path / "checkpoint.current") == good, "failed destination replaced local checkpoint");
    LocalCheckpoint restarted; restarted.directory(d.path);
    restarted.capture(control, [&](const auto& sink) { sink(output); });
    check(read(d.path / "checkpoint.current") == good, "restart did not replace a failed temporary checkpoint exactly");
    control.digest = SnapshotDigest{1, 1};
    unit::expect<Corrupt>([&] { restarted.capture(control, [&](const auto& sink) { sink("wrong"); }); });
    check(read(d.path / "checkpoint.current") == good, "digest mismatch published a new checkpoint");
}
}
extern "C" ssize_t __real_write(int, const void*, size_t);
extern "C" int __real_fdatasync(int);
extern "C" ssize_t __wrap_write(int fd, const void* data, size_t bytes) {
    const auto n = __real_write(fd, data, bytes);
    if (trace && n > 0) { ++writes; dirty += n; maximum = std::max(maximum, dirty); }
    return n;
}
extern "C" int __wrap_fdatasync(int fd) {
    if (trace) { ++syncs; if (fail_sync) { errno = EIO; return -1; } dirty = 0; }
    return __real_fdatasync(fd);
}
int main() { return unit::run({{"bounded local snapshot sync and atomic publication", local_sync_is_bounded_and_atomic}}); }
