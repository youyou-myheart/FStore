#include "support/chunk_ids.hpp"
#include "fha/fha_storage.hpp"
#include "support/unit.hpp"

#include <algorithm>
#include <cerrno>
#include <filesystem>
#include <limits>
#include <sys/stat.h>
#include <sys/uio.h>
#include <vector>
#include <unistd.h>

namespace fha = chunkstore::fha;
namespace fs = std::filesystem;
using unit::check;

namespace {
// Exercise the syscall contract at the actual FileReplica boundary. These
// injected short/error returns do not model a disk's physical write granularity
// or claim to reproduce power-loss persistence from the kernel page cache.
enum class SyncFailure { None, File, Directory };
struct Calls {
    unsigned reads = 0, writes = 0, syncs = 0, file_syncs = 0, directory_syncs = 0;
    unsigned vector_writes = 0, data_syncs = 0, full_syncs = 0;
    unsigned write_interrupts = 0, sync_interrupts = 0;
    std::size_t short_write_limit = std::numeric_limits<std::size_t>::max();
    std::size_t fail_after_bytes = std::numeric_limits<std::size_t>::max();
    std::size_t written = 0;
    int write_error = 0; // Zero means a zero-progress return, otherwise errno.
    SyncFailure sync_failure = SyncFailure::None;
    unsigned fail_sync_number = 0;
};
thread_local Calls* armed = nullptr;
struct Inject {
    Calls calls;
    Inject() {
        if (armed) throw std::logic_error("nested IO injection");
        armed = &calls;
    }
    ~Inject() { armed = nullptr; }
};
struct Directory {
    fs::path path;
    Directory() {
        char name[] = "/tmp/fha-storage-faults-XXXXXX";
        if (!::mkdtemp(name)) throw std::runtime_error("mkdtemp failed");
        path = name;
    }
    ~Directory() { std::error_code ignored; fs::remove_all(path, ignored); }
};

void check_latched(fha::FileReplica& replica) {
    unit::expect<fha::Unavailable>([&] { replica.read(test::part("log")); });
    unit::expect<fha::Unavailable>([&] { replica.head(test::part("log")); });
    unit::expect<fha::Unavailable>([&] { replica.write(test::part("log"), 4, "replacement"); });
    unit::expect<fha::Unavailable>([&] { replica.create(test::part("blocked"), 32); });
}

void hot_append_and_stat_do_not_read_history() {
    Directory root; fha::FileReplica replica(root.path); replica.create(test::part("log"), 4 * 1024 * 1024);
    (void)replica.head(test::part("log")); const std::string record(4096, 'x');
    Inject injection;
    for (unsigned i = 0; i < 1024; ++i) {
        replica.write(test::part("log"), i * record.size(), record);
        check(replica.head(test::part("log")).length == (i + 1) * record.size(), "cached tail was not published");
    }
    check(injection.calls.reads == 0 && injection.calls.file_syncs == 1024 &&
          injection.calls.data_syncs == 1024 && injection.calls.full_syncs == 0 &&
          injection.calls.writes == 1024 && injection.calls.vector_writes == 1024,
          "hot append/Stat read historical payloads or skipped durability");
}
void data_sync_and_namespace_barriers_are_separate() {
    Directory root; fha::FileReplica replica(root.path);
    {
        Inject calls; replica.create_journal(test::part("log"), 128); replica.create_paxos(chunkstore::metaspace::root(1), 128);
        check(calls.calls.full_syncs >= 6 && !calls.calls.data_syncs && calls.calls.directory_syncs,
              "creation or xattr barriers were weakened to data sync");
    }
    const auto verify = [&](const auto& operation) {
        Inject calls; operation();
        check(calls.calls.data_syncs == 1 && !calls.calls.full_syncs &&
              calls.calls.writes == 1 && calls.calls.vector_writes == 1,
              "record did not use exactly one vectored write and a durable data sync");
    };
    verify([&] { replica.write(test::part("log"), 0, "FJM1"); });
    const std::array<fha::FileReplica::Append, 2> group{{{4, "aa"}, {6, "bb"}}};
    verify([&] { replica.append_batch(test::part("log"), group); });
    verify([&] { replica.write(test::part("log"), 8, {}, true); });
    verify([&] { replica.write(chunkstore::metaspace::root(1), 0, "FHP1"); });
    check(replica.read(test::part("log")).data == "FJM1aabb" && replica.head(test::part("log")).sealed,
          "data sync changed contents or empty seal semantics");
    {
        Inject calls; replica.retire_journal(test::part("log"));
        check(calls.calls.full_syncs && !calls.calls.data_syncs && calls.calls.directory_syncs,
              "retirement or namespace barriers were weakened to data sync");
    }
}
void range_read_coalesces_frame_io() {
    Directory root; fha::FileReplica replica(root.path); replica.create(test::part("log"), 8192);
    const std::string payload(4096, 'x'); replica.write(test::part("log"), 0, payload);
    Inject injection;
    check(replica.read_range(test::part("log"), 0, payload.size()).data == payload, "buffered range changed bytes");
    check(injection.calls.reads == 1, "small frame header, payload and trailer were not read together");
}

void interrupted_and_short_syscalls_complete_record() {
    Directory root;
    const std::string payload("binary\0data\xff", 12);
    {
        fha::FileReplica replica(root.path); replica.create(test::part("log"), 64);
        const auto before = fs::file_size(root.path / (test::part("log") + ".meta"));
        {
            Inject injection;
            injection.calls.write_interrupts = 2;
            injection.calls.sync_interrupts = 2;
            injection.calls.short_write_limit = 3;
            replica.write(test::part("log"), 0, payload);
            check(injection.calls.write_interrupts == 0 && injection.calls.sync_interrupts == 0,
                  "EINTR injection did not reach both write and sync retry paths");
            check(injection.calls.writes > 5 && injection.calls.syncs == 3,
                  "short write or interrupted fsync was not retried");
            check(injection.calls.written == fs::file_size(root.path / (test::part("log") + ".meta")) - before,
                  "short write retries skipped or duplicated physical bytes");
        }
        check(replica.read(test::part("log")).data == payload && replica.head(test::part("log")).length == payload.size(),
              "successful retried append did not publish the complete binary record");
    }
    fha::FileReplica restarted(root.path);
    check(restarted.read(test::part("log")).data == payload, "retried complete record failed restart validation");
}

void partial_write_error_or_zero_progress_never_acknowledges() {
    for (const int error : {0, ENOSPC}) {
        Directory root;
        std::uintmax_t accepted_prefix;
        {
            fha::FileReplica replica(root.path); replica.create(test::part("log"), 128); replica.write(test::part("log"), 0, "safe");
            accepted_prefix = fs::file_size(root.path / (test::part("log") + ".meta"));
            {
                Inject injection;
                // Force progress through the 32-byte metadata frame header and
                // three payload bytes, then fail the next syscall.
                injection.calls.fail_after_bytes = 35;
                injection.calls.write_error = error;
                unit::expect<fha::Unavailable>([&] { replica.write(test::part("log"), 4, "incomplete-payload"); });
                check(injection.calls.written == 35 && injection.calls.syncs == 0,
                      "write fault missed the partial-frame path or synced a failed append");
            }
            check_latched(replica);
            check(fs::file_size(root.path / (test::part("log") + ".meta")) == accepted_prefix + 35,
                  "failed partial append was acknowledged or subsequent requests changed its tail");
        }
        fha::FileReplica restarted(root.path);
        check(restarted.read(test::part("log")).data == "safe" && !restarted.head(test::part("log")).sealed,
              "restart exposed a partially written record or lost the accepted prefix");
        check(fs::file_size(root.path / (test::part("log") + ".meta")) == accepted_prefix,
              "restart did not discard the incomplete physical tail");
        restarted.write(test::part("log"), 4, "replacement");
        check(restarted.read(test::part("log")).data == "safereplacement", "recovered partial tail remained unwritable");
    }
}

void append_sync_error_latches_and_recovers_uncertain_record() {
    Directory root;
    {
        fha::FileReplica replica(root.path); replica.create(test::part("log"), 128); replica.write(test::part("log"), 0, "safe");
        {
            Inject injection; injection.calls.sync_failure = SyncFailure::File;
            unit::expect<fha::Unavailable>([&] { replica.write(test::part("log"), 4, "uncertain"); });
            check(injection.calls.data_syncs == 1 && injection.calls.writes == 1,
                  "data-sync error was not injected after a complete appended frame");
        }
        check_latched(replica);
    }
    // All bytes are still visible in this process-crash fixture. Recovery may
    // preserve a complete record even though its original operation failed.
    fha::FileReplica restarted(root.path);
    check(restarted.read(test::part("log")).data == "safeuncertain", "complete unacknowledged frame was discarded");
    restarted.write(test::part("log"), 4, "uncertain");
    restarted.write(test::part("log"), 13, "!");
    check(restarted.read(test::part("log")).data == "safeuncertain!", "uncertain exact retry duplicated or replaced the frame");
}

void group_partial_write_keeps_complete_frames_only() {
    Directory root;
    {
        fha::FileReplica replica(root.path); replica.create_journal(test::part("log"), 128); replica.write(test::part("log"), 0, "safe");
        const std::array<fha::FileReplica::Append, 2> group{{{4, "aaaa"}, {8, "bbbb"}}};
        {
            Inject injection;
            injection.calls.fail_after_bytes = 44 + 35; // Complete first frame, partial second.
            injection.calls.write_error = ENOSPC;
            unit::expect<fha::Unavailable>([&] { replica.append_batch(test::part("log"), group); });
            check(injection.calls.written == 79 && !injection.calls.syncs, "group did not exercise partial vector write");
        }
        check_latched(replica);
    }
    fha::FileReplica restarted(root.path);
    check(restarted.read(test::part("log")).data == "safeaaaa", "group restart exposed partial frame or lost complete prefix");
    restarted.write(test::part("log"), 4, "aaaa"); restarted.write(test::part("log"), 8, "bbbb");
    check(restarted.read(test::part("log")).data == "safeaaaabbbb", "group exact retry did not retain original boundaries");
}

void paxos_creation_guards_recover_each_failed_durability_barrier() {
    for (unsigned barrier = 1; barrier <= 4; ++barrier) {
        Directory root;
        {
            fha::FileReplica replica(root.path);
            {
                Inject injection; injection.calls.fail_sync_number = barrier;
                unit::expect<fha::Unavailable>([&] { replica.create_paxos(chunkstore::metaspace::root(1), 8192); });
                check(injection.calls.syncs == barrier, "wrong Paxos creation durability barrier");
            }
            check_latched(replica);
        }
        fha::FileReplica restarted(root.path);
        restarted.create_paxos(chunkstore::metaspace::root(1), 8192);
        check(fs::exists(root.path / (chunkstore::metaspace::root(1) + ".paxos")), "Paxos creation guard missing after retry");
        fs::remove(root.path / (chunkstore::metaspace::root(1) + ".meta"));
        unit::expect<fha::Conflict>([&] { restarted.create_paxos(chunkstore::metaspace::root(1), 8192); });
    }
}

void create_sync_errors_never_acknowledge_publication() {
    for (const auto failure : {SyncFailure::File, SyncFailure::Directory}) {
        Directory root;
        {
            fha::FileReplica replica(root.path); replica.create(test::part("log"), 64); replica.write(test::part("log"), 0, "safe");
            {
                Inject injection; injection.calls.sync_failure = failure;
                unit::expect<fha::Unavailable>([&] { replica.create(test::part("new"), 32); });
                check(injection.calls.file_syncs == 1 &&
                      injection.calls.directory_syncs == (failure == SyncFailure::Directory ? 1U : 0U),
                      "create failed at the wrong durability barrier");
            }
            check_latched(replica);
            check(fs::exists(root.path / (test::part("new") + ".meta")) == (failure == SyncFailure::Directory),
                  "create publication order crossed the failed file-sync barrier");
            check(fs::exists(root.path / (test::part("new") + ".creating")) == (failure == SyncFailure::File),
                  "failed create did not preserve the expected recovery fixture");
        }
        fha::FileReplica restarted(root.path);
        check(restarted.read(test::part("log")).data == "safe" && !fs::exists(root.path / (test::part("new") + ".creating")),
              "create recovery damaged accepted data or retained abandoned staging file");
        if (failure == SyncFailure::File) {
            unit::expect<fha::NotFound>([&] { restarted.read(test::part("new")); });
        } else {
            check(restarted.read(test::part("new")).data.empty() && restarted.head(test::part("new")).capacity == 32,
                  "complete uncertain create was not recovered safely");
        }
        restarted.create(test::part("new"), 32); restarted.write(test::part("new"), 0, "new-data");
        check(restarted.read(test::part("new")).data == "new-data", "create could not be retried after recovery");
    }
    // Directory creation itself must also reject a failed parent fsync. The
    // partially created namespace can be opened on a subsequent healthy start.
    Directory root;
    {
        Inject injection; injection.calls.sync_failure = SyncFailure::Directory;
        unit::expect<fha::Unavailable>([&] { fha::FileReplica replica(root.path / "new-parent" / "meta"); });
        check(injection.calls.directory_syncs == 1, "parent directory sync failure was not exercised");
    }
    fha::FileReplica restarted(root.path / "new-parent" / "meta");
    restarted.create(test::part("log"), 8); restarted.write(test::part("log"), 0, "healthy");
    check(restarted.read(test::part("log")).data == "healthy", "interrupted namespace initialization could not restart");
}

void seal_sync_error_never_acknowledges_and_still_fences_after_recovery() {
    for (const auto& payload : {std::string{}, std::string("tail")}) {
        Directory root;
        {
            fha::FileReplica replica(root.path); replica.create(test::part("log"), 64); replica.write(test::part("log"), 0, "safe");
            {
                Inject injection; injection.calls.sync_failure = SyncFailure::File;
                unit::expect<fha::Unavailable>([&] { replica.write(test::part("log"), 4, payload, true); });
                check(injection.calls.file_syncs == 1, "seal did not reach its failing durability barrier");
            }
            check_latched(replica);
        }
        fha::FileReplica restarted(root.path);
        check(restarted.read(test::part("log")).data == "safe" + payload && restarted.head(test::part("log")).sealed,
              "complete uncertain seal did not survive validated restart");
        restarted.write(test::part("log"), 4, payload, true);
        restarted.write(test::part("log"), 4 + payload.size(), {}, true);
        unit::expect<fha::Conflict>([&] { restarted.write(test::part("log"), 4 + payload.size(), "forbidden"); });
    }
}
} // namespace

extern "C" ssize_t __real_pwrite(int, const void*, std::size_t, off_t);
extern "C" ssize_t __real_pwritev(int, const iovec*, int, off_t);
extern "C" int __real_fsync(int);
extern "C" int __real_fdatasync(int);

extern "C" ssize_t __real_pread(int, void*, std::size_t, off_t);
extern "C" ssize_t __wrap_pread(int fd, void* buffer, std::size_t count, off_t offset) {
    if (armed) ++armed->reads;
    return __real_pread(fd, buffer, count, offset);
}
extern "C" ssize_t __wrap_pwrite(int fd, const void* buffer, std::size_t count, off_t offset) {
    if (!armed) return __real_pwrite(fd, buffer, count, offset);
    ++armed->writes;
    if (armed->write_interrupts) { --armed->write_interrupts; errno = EINTR; return -1; }
    if (armed->written >= armed->fail_after_bytes) {
        if (armed->write_error) { errno = armed->write_error; return -1; }
        return 0;
    }
    count = std::min({count, armed->short_write_limit, armed->fail_after_bytes - armed->written});
    const auto result = __real_pwrite(fd, buffer, count, offset);
    if (result > 0) armed->written += static_cast<std::size_t>(result);
    return result;
}

extern "C" ssize_t __wrap_pwritev(int fd, const iovec* vectors, int count, off_t offset) {
    if (!armed) return __real_pwritev(fd, vectors, count, offset);
    ++armed->writes; ++armed->vector_writes;
    if (armed->write_interrupts) { --armed->write_interrupts; errno = EINTR; return -1; }
    if (armed->written >= armed->fail_after_bytes) {
        if (armed->write_error) { errno = armed->write_error; return -1; }
        return 0;
    }
    auto remaining = std::min(armed->short_write_limit, armed->fail_after_bytes - armed->written);
    std::vector<iovec> limited;
    for (int i = 0; i < count && remaining; ++i) {
        auto part = vectors[i]; part.iov_len = std::min(part.iov_len, remaining);
        limited.push_back(part); remaining -= part.iov_len;
    }
    const auto result = __real_pwritev(fd, limited.data(), static_cast<int>(limited.size()), offset);
    if (result > 0) armed->written += static_cast<std::size_t>(result);
    return result;
}

static int intercepted_sync(int fd, bool data_only) {
    const auto real = data_only ? __real_fdatasync : __real_fsync;
    if (!armed) return real(fd);
    ++armed->syncs;
    if (data_only) ++armed->data_syncs; else ++armed->full_syncs;
    if (armed->fail_sync_number == armed->syncs) { errno = EIO; return -1; }
    struct stat status{};
    if (::fstat(fd, &status) != 0) return -1;
    const bool directory = S_ISDIR(status.st_mode);
    if (directory) ++armed->directory_syncs;
    else ++armed->file_syncs;
    if (armed->sync_interrupts) { --armed->sync_interrupts; errno = EINTR; return -1; }
    if ((directory && armed->sync_failure == SyncFailure::Directory) ||
        (!directory && armed->sync_failure == SyncFailure::File)) {
        errno = EIO; return -1;
    }
    return real(fd);
}
extern "C" int __wrap_fsync(int fd) { return intercepted_sync(fd, false); }
extern "C" int __wrap_fdatasync(int fd) { return intercepted_sync(fd, true); }

int main() {
    return unit::run({{"hot append and Stat avoid historical reads", hot_append_and_stat_do_not_read_history},
        {"data sync and namespace durability barriers", data_sync_and_namespace_barriers_are_separate},
        {"range read coalesces frame IO", range_read_coalesces_frame_io},
        {"paxos_creation_guards_recover_each_failed_durability_barrier", paxos_creation_guards_recover_each_failed_durability_barrier},
        {"interrupted_and_short_syscalls_complete_record", interrupted_and_short_syscalls_complete_record},
        {"partial_write_error_or_zero_progress_never_acknowledges", partial_write_error_or_zero_progress_never_acknowledges},
        {"append_sync_error_latches_and_recovers_uncertain_record", append_sync_error_latches_and_recovers_uncertain_record},
        {"group partial write recovery", group_partial_write_keeps_complete_frames_only},
        {"create_sync_errors_never_acknowledge_publication", create_sync_errors_never_acknowledge_publication},
        {"seal_sync_error_never_acknowledges_and_still_fences_after_recovery", seal_sync_error_never_acknowledges_and_still_fences_after_recovery},
    });
}
