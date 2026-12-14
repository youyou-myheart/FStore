#include "fha/fha_local_checkpoint.hpp"
#include "fha/fha_checkpoint_io.hpp"
#include <butil/crc32c.h>
#include <cerrno>
#include <fcntl.h>
#include <unistd.h>
#include <system_error>

namespace chunkstore::fha {
namespace {
struct File {
    int fd = -1;
    ~File() { if (fd >= 0) ::close(fd); }
};
void checked(int value, const char* what) { if (value < 0) throw std::system_error(errno, std::generic_category(), what); }
void write_all(int fd, std::string_view bytes) {
    while (!bytes.empty()) {
        const auto n = ::write(fd, bytes.data(), bytes.size());
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) { if (!n) errno = EIO; checked(-1, "write local checkpoint"); }
        bytes.remove_prefix(n);
    }
}
void u64(std::string& out, std::uint64_t n) { for (int shift = 56; shift >= 0; shift -= 8) out.push_back(static_cast<char>(n >> shift)); }
}
SnapshotDigest LocalCheckpoint::capture(const ControlCommand& control,
        const std::function<void(const ShardJournal::SnapshotSink&)>& producer,
        const ShardJournal::SnapshotSink& destination, const std::function<void()>& maintenance) {
    File file;
    if (!path_.empty()) {
        std::filesystem::create_directories(path_);
        file.fd = ::open((path_ / "checkpoint.tmp").c_str(), O_CREAT | O_TRUNC | O_WRONLY | O_CLOEXEC | O_NOFOLLOW, 0600);
        checked(file.fd, "open local checkpoint");
        const auto command = encode_control(control);
        std::string header("FLC1"); u64(header, control.manifest.size()); header += control.manifest;
        u64(header, command.size()); header += command; write_all(file.fd, header);
    }
    SnapshotDigest digest;
    std::string buffer;
    if (file.fd >= 0) buffer.reserve(CheckpointIo::local_sync_bytes);
    const auto flush = [&] {
        if (buffer.empty()) return;
        CheckpointIo::admit(buffer.size(), maintenance);
        write_all(file.fd, buffer);
        checked(::fdatasync(file.fd), "sync local checkpoint batch");
        buffer.clear();
        if (maintenance) maintenance();
    };
    producer([&](std::string_view bytes) {
        digest.bytes += bytes.size(); digest.crc = butil::crc32c::Extend(digest.crc, bytes.data(), bytes.size());
        if (file.fd >= 0) {
            auto remaining = bytes;
            while (!remaining.empty()) {
                const auto n = std::min(remaining.size(), CheckpointIo::local_sync_bytes - buffer.size());
                buffer.append(remaining.substr(0, n)); remaining.remove_prefix(n);
                if (buffer.size() == CheckpointIo::local_sync_bytes) flush();
            }
        }
        if (destination) destination(bytes);
    });
    if (control.digest && *control.digest != digest) throw Corrupt("same-LSN checkpoint digest differs from leader");
    if (file.fd >= 0) {
        flush();
        std::string trailer; u64(trailer, digest.bytes); u64(trailer, digest.crc); write_all(file.fd, trailer);
        checked(::fsync(file.fd), "sync local checkpoint");
        checked(::rename((path_ / "checkpoint.tmp").c_str(), (path_ / "checkpoint.current").c_str()), "publish local checkpoint");
        File directory{::open(path_.c_str(), O_DIRECTORY | O_RDONLY | O_CLOEXEC)}; checked(directory.fd, "open checkpoint directory");
        checked(::fsync(directory.fd), "sync checkpoint directory");
    }
    return digest;
}
}
