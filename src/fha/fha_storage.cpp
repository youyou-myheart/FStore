#include "fha/fha_storage.hpp"
#include "common/metaspace.hpp"
#include <optional>

#include <algorithm>
#include <array>
#include <cerrno>
#include <cstring>
#include <fcntl.h>
#include <mutex>
#include <sys/file.h>
#include <sys/stat.h>
#include <unistd.h>

namespace chunkstore::fha {
namespace {
namespace fs = std::filesystem;
constexpr std::size_t file_header_size = 24;
constexpr std::size_t frame_header_size = 32;
constexpr std::size_t frame_trailer_size = 8;
constexpr std::string_view file_magic = "FMETA001";
constexpr std::string_view frame_magic = "FMWR0001";

[[noreturn]] void io_error(const char* operation) {
    const auto error = errno;
    throw Unavailable(std::string(operation) + ": " + std::strerror(error));
}
struct File {
    int fd = -1;
    explicit File(int descriptor = -1) : fd(descriptor) {}
    ~File() { if (fd >= 0) ::close(fd); }
    File(const File&) = delete;
    File& operator=(const File&) = delete;
};
void valid_id(const std::string& id) {
    if (id.empty() || id.size() > 128 || id == "." || id == ".." ||
        id.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_.-") != id.npos) {
        throw std::invalid_argument("metadata Chunk ID must be 1..128 safe ASCII characters");
    }
}
void valid_capacity(std::uint64_t capacity) {
    if (!capacity || capacity > max_chunk_bytes) throw std::invalid_argument("metadata Chunk capacity must be 1..8 MiB");
}
void regular(int fd) {
    struct stat info{};
    if (::fstat(fd, &info) < 0) io_error("stat metadata file");
    if (!S_ISREG(info.st_mode) || info.st_nlink != 1) throw Corrupt("metadata path must be a regular file without hard links");
}
void sync(int fd) {
    int result;
    do { result = ::fsync(fd); } while (result < 0 && errno == EINTR);
    if (result < 0) io_error("sync metadata file");
}
void write_all(int fd, std::uint64_t offset, std::string_view bytes) {
    while (!bytes.empty()) {
        const auto count = ::pwrite(fd, bytes.data(), bytes.size(), static_cast<off_t>(offset));
        if (count < 0 && errno == EINTR) continue;
        if (count < 0) io_error("write metadata frame");
        if (!count) throw Unavailable("metadata write made no progress");
        bytes.remove_prefix(static_cast<std::size_t>(count)); offset += count;
    }
}
void read_all(int fd, std::uint64_t offset, char* data, std::size_t size) {
    while (size) {
        const auto count = ::pread(fd, data, size, static_cast<off_t>(offset));
        if (count < 0 && errno == EINTR) continue;
        if (count < 0) io_error("read metadata frame");
        if (!count) throw Corrupt("unexpected metadata EOF");
        data += count; size -= static_cast<std::size_t>(count); offset += count;
    }
}
void put32(char* output, std::uint32_t value) {
    for (int i = 3; i >= 0; --i) { output[i] = static_cast<char>(value & 255); value >>= 8; }
}
void put64(char* output, std::uint64_t value) {
    for (int i = 7; i >= 0; --i) { output[i] = static_cast<char>(value & 255); value >>= 8; }
}
std::uint32_t get32(const char* input) {
    std::uint32_t value = 0;
    for (int i = 0; i < 4; ++i) value = (value << 8) | static_cast<unsigned char>(input[i]);
    return value;
}
std::uint64_t get64(const char* input) {
    std::uint64_t value = 0;
    for (int i = 0; i < 8; ++i) value = (value << 8) | static_cast<unsigned char>(input[i]);
    return value;
}
constexpr auto crc_table = [] {
    std::array<std::uint32_t, 256> result{};
    for (std::uint32_t i = 0; i < result.size(); ++i) {
        auto crc = i;
        for (int bit = 0; bit < 8; ++bit) crc = (crc >> 1) ^ (0x82f63b78U & (0U - (crc & 1)));
        result[i] = crc;
    }
    return result;
}();
std::uint32_t crc32c(std::string_view bytes, std::uint32_t previous = 0) {
    auto crc = ~previous;
    for (const unsigned char byte : bytes) crc = crc_table[(crc ^ byte) & 255] ^ (crc >> 8);
    return ~crc;
}
std::string_view view(const auto& bytes) { return {bytes.data(), bytes.size()}; }

struct Match {
    std::uint64_t offset;
    std::string_view data;
    bool seal;
};
struct Scanned {
    View view;
    std::uint64_t logical_length = 0;
    std::uint64_t disk_end = file_header_size;
    bool exact_retry = false;
};
Scanned scan(int fd, const Match* match = nullptr, bool head_only = false) {
    struct stat info{};
    if (::fstat(fd, &info) < 0) io_error("stat metadata Chunk");
    if (!S_ISREG(info.st_mode) || info.st_nlink != 1 || info.st_size < static_cast<off_t>(file_header_size)) {
        throw Corrupt("invalid metadata Chunk file");
    }
    const auto end = static_cast<std::uint64_t>(info.st_size);
    std::array<char, file_header_size> file_header{};
    read_all(fd, 0, file_header.data(), file_header.size());
    if (std::string_view(file_header.data(), 8) != file_magic || get32(file_header.data() + 20) != 0 ||
        get32(file_header.data() + 16) != crc32c(std::string_view(file_header.data(), 16))) {
        throw Corrupt("invalid metadata Chunk header checksum");
    }
    Scanned result;
    result.view.capacity = get64(file_header.data() + 8);
    if (!result.view.capacity || result.view.capacity > max_chunk_bytes) throw Corrupt("invalid metadata Chunk capacity");
    // The directory is exclusively locked and every operation is serialized.
    // Only a physically incomplete final frame is discardable, never a bad CRC.
    while (result.disk_end < end) {
        if (end - result.disk_end < frame_header_size) break;
        std::array<char, frame_header_size> header{};
        read_all(fd, result.disk_end, header.data(), header.size());
        if (std::string_view(header.data(), 8) != frame_magic ||
            get32(header.data() + 28) != crc32c(std::string_view(header.data(), 28))) {
            throw Corrupt("invalid metadata frame header checksum");
        }
        const auto offset = get64(header.data() + 8), length = get64(header.data() + 16);
        const auto flags = get32(header.data() + 24);
        if (result.view.sealed || flags > 1 || offset != result.logical_length ||
            length > result.view.capacity - offset || (!length && !flags)) {
            throw Corrupt("invalid metadata frame offset, length or seal");
        }
        const auto frame_size = frame_header_size + length + frame_trailer_size;
        if (end - result.disk_end < frame_size) break;
        auto crc = crc32c(std::string_view(header.data(), 28));
        if (head_only) {
            // Validate all persisted records without allocating/transferring
            // the complete payload. This still scans the file; it is not a
            // cached constant-time metadata lookup.
            std::array<char, 64 * 1024> buffer;
            for (std::uint64_t position = 0; position < length;) {
                const auto count = static_cast<std::size_t>(std::min<std::uint64_t>(buffer.size(), length - position));
                read_all(fd, result.disk_end + frame_header_size + position, buffer.data(), count);
                crc = crc32c(std::string_view(buffer.data(), count), crc);
                position += count;
            }
        } else {
            result.view.data.resize(static_cast<std::size_t>(offset + length));
            read_all(fd, result.disk_end + frame_header_size, result.view.data.data() + offset, static_cast<std::size_t>(length));
            crc = crc32c(std::string_view(result.view.data).substr(offset, length), crc);
        }
        std::array<char, frame_trailer_size> trailer{};
        read_all(fd, result.disk_end + frame_header_size + length, trailer.data(), trailer.size());
        if (std::string_view(trailer.data() + 4, 4) != "DONE" || get32(trailer.data()) != crc) {
            throw Corrupt("invalid metadata frame content checksum");
        }
        result.view.sealed = flags != 0;
        result.logical_length = offset + length;
        if (match && !head_only && offset == match->offset && length == match->data.size() &&
            std::string_view(result.view.data).substr(offset, length) == match->data &&
            (!match->seal || result.view.sealed)) result.exact_retry = true;
        result.disk_end += frame_size;
    }
    if (result.disk_end != end) {
        if (::ftruncate(fd, static_cast<off_t>(result.disk_end)) < 0) io_error("truncate incomplete metadata frame");
        sync(fd);
    }
    return result;
}

void prepare_directory(const fs::path& directory) {
    // Refuse symlink components rather than allowing a metadata namespace to
    // escape into another directory through path resolution.
    const auto absolute = fs::absolute(directory).lexically_normal();
    fs::path current;
    for (const auto& component : absolute) {
        current /= component;
        std::error_code error;
        const auto status = fs::symlink_status(current, error);
        if (error && error != std::errc::no_such_file_or_directory) throw Unavailable("inspect metadata directory: " + error.message());
        if (fs::is_symlink(status)) throw Corrupt("metadata directory cannot contain symlinks");
        if (!fs::exists(status)) {
            if (::mkdir(current.c_str(), 0700) < 0 && errno != EEXIST) io_error("create metadata directory");
            File parent(::open(current.parent_path().c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW));
            if (parent.fd < 0) io_error("open metadata parent directory");
            sync(parent.fd);
        } else if (!fs::is_directory(status)) {
            throw Corrupt("metadata parent is not a directory");
        }
    }
}
} // namespace

struct FileReplica::Impl {
    fs::path directory;
    File directory_fd;
    File lock_fd;
    std::mutex mutex;
    bool failed = false;
    const bool pg_layout;
    std::array<File, metaspace::pg_count> pg_directories;

    explicit Impl(const fs::path& path, bool layout) : directory(fs::absolute(path).lexically_normal()), directory_fd(-1), lock_fd(-1), pg_layout(layout) {
        if (path.empty()) throw std::invalid_argument("metadata directory must not be empty");
        prepare_directory(directory);
        directory_fd.fd = ::open(directory.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
        if (directory_fd.fd < 0) io_error("open metadata directory");
        lock_fd.fd = ::openat(directory_fd.fd, ".lock", O_WRONLY | O_CREAT | O_CLOEXEC | O_NOFOLLOW, 0600);
        if (lock_fd.fd < 0) io_error("open metadata lock");
        regular(lock_fd.fd);
        if (::flock(lock_fd.fd, LOCK_EX | LOCK_NB) < 0) io_error("lock metadata directory");
        // Recover both layouts first. A process crash during migration leaves
        // a mixture of flat files and PG directories, which is safe to resume.
        for (const auto& entry : fs::directory_iterator(directory)) {
            const auto name = entry.path().filename().string();
            if (name == ".lock") continue;
            if (pg_layout && name.starts_with("pg-") && fs::is_directory(entry.symlink_status())) {
                std::uint32_t pg = 0;
                const auto [end, error] = std::from_chars(name.data() + 3, name.data() + name.size(), pg);
                if (error != std::errc{} || end != name.data() + name.size() || !metaspace::contains(pg) ||
                    name != "pg-" + std::to_string(pg)) throw Corrupt("invalid metaspace PG directory");
                const auto fd = pg_directory(pg);
                for (const auto& child : fs::directory_iterator(entry.path())) recover(fd, child.path().filename().string(), pg);
                sync(fd);
            } else recover(directory_fd.fd, name, std::nullopt);
        }
        sync(directory_fd.fd);
    }
    int pg_directory(std::uint32_t pg) {
        auto& slot = pg_directories.at(pg - metaspace::pg_begin);
        if (slot.fd >= 0) return slot.fd;
        const auto name = "pg-" + std::to_string(pg);
        if (::mkdirat(directory_fd.fd, name.c_str(), 0700) < 0 && errno != EEXIST) io_error("create metaspace PG directory");
        File file(::openat(directory_fd.fd, name.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW));
        if (file.fd < 0) io_error("open metaspace PG directory");
        sync(directory_fd.fd);
        slot.fd = file.fd; file.fd = -1; return slot.fd;
    }
    int chunk_directory(const std::string& id) { return pg_layout ? pg_directory(metaspace::pg(id)) : directory_fd.fd; }
    void recover(int directory, const std::string& name, std::optional<std::uint32_t> pg) {
        const bool temporary = name.ends_with(".creating");
        if (!temporary && !name.ends_with(".meta")) throw Corrupt("unexpected file in metadata directory");
        const auto id = name.substr(0, name.size() - (temporary ? 9 : 5)); valid_id(id);
        if (pg && metaspace::pg(id) != *pg) throw Corrupt("metadata Chunk stored in the wrong PG");
        File file(::openat(directory, name.c_str(), O_RDWR | O_CLOEXEC | O_NOFOLLOW));
        if (file.fd < 0) io_error("open metadata recovery file");
        regular(file.fd);
        if (temporary) {
            if (::unlinkat(directory, name.c_str(), 0) < 0) io_error("remove incomplete metadata create");
        } else {
            scan(file.fd, nullptr, true); sync(file.fd);
            if (pg_layout && !pg) {
                const auto target = chunk_directory(id);
                struct stat info{};
                if (::fstatat(target, name.c_str(), &info, AT_SYMLINK_NOFOLLOW) == 0) throw Corrupt("duplicate metadata Chunk during PG migration");
                if (errno != ENOENT) io_error("inspect metadata migration target");
                if (::renameat(directory, name.c_str(), target, name.c_str()) < 0) io_error("migrate metadata Chunk to PG");
                sync(target); sync(directory);
            }
        }
    }
    void available() const {
        if (failed) throw Unavailable("metadata persistence failed; restart before serving requests");
    }
    int open(const std::string& id) {
        const auto name = id + ".meta";
        const int fd = ::openat(chunk_directory(id), name.c_str(), O_RDWR | O_CLOEXEC | O_NOFOLLOW);
        if (fd < 0 && errno == ENOENT) throw NotFound("metadata Chunk does not exist: " + id);
        if (fd < 0) { failed = true; io_error("open metadata Chunk"); }
        return fd;
    }
    Scanned load(int fd, const Match* match = nullptr, bool head_only = false) {
        try { return scan(fd, match, head_only); }
        catch (const Corrupt&) { failed = true; throw; }
        catch (const Unavailable&) { failed = true; throw; }
    }
};

FileReplica::FileReplica(const fs::path& directory, bool pg_layout) : impl_(std::make_unique<Impl>(directory, pg_layout)) {}
FileReplica::~FileReplica() = default;

void FileReplica::create(const std::string& id, std::uint64_t capacity) {
    valid_id(id); valid_capacity(capacity);
    std::lock_guard lock(impl_->mutex); impl_->available();
    try {
        File existing(impl_->open(id));
        if (impl_->load(existing.fd, nullptr, true).view.capacity != capacity) throw Conflict("metadata Chunk capacity differs");
        return;
    } catch (const NotFound&) {}
    const auto directory = impl_->chunk_directory(id);
    const auto temporary = id + ".creating", destination = id + ".meta";
    std::array<char, file_header_size> header{};
    std::memcpy(header.data(), file_magic.data(), file_magic.size());
    put64(header.data() + 8, capacity); put32(header.data() + 16, crc32c(std::string_view(header.data(), 16)));
    impl_->failed = true;
    File file(::openat(directory, temporary.c_str(), O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC | O_NOFOLLOW, 0600));
    if (file.fd < 0) io_error("create metadata temporary file");
    write_all(file.fd, 0, view(header)); sync(file.fd);
    if (::renameat(directory, temporary.c_str(), directory, destination.c_str()) < 0) {
        io_error("publish metadata Chunk");
    }
    sync(directory);
    impl_->failed = false;
}

View FileReplica::read(const std::string& id) {
    valid_id(id); std::lock_guard lock(impl_->mutex); impl_->available();
    File file(impl_->open(id));
    return impl_->load(file.fd).view;
}

Head FileReplica::head(const std::string& id) {
    valid_id(id); std::lock_guard lock(impl_->mutex); impl_->available();
    File file(impl_->open(id));
    const auto state = impl_->load(file.fd, nullptr, true);
    return {state.view.capacity, state.view.sealed, state.logical_length};
}

void FileReplica::write(const std::string& id, std::uint64_t offset, std::string_view data, bool seal) {
    valid_id(id);
    if (offset > max_chunk_bytes || data.size() > max_chunk_bytes || (!seal && data.empty())) {
        throw std::invalid_argument("invalid metadata write offset or length");
    }
    std::lock_guard lock(impl_->mutex); impl_->available();
    File file(impl_->open(id));
    const Match match{offset, data, seal};
    const auto state = impl_->load(file.fd, &match);
    if (state.exact_retry) return;
    if (state.view.sealed) {
        if (seal && data.empty() && offset == state.view.data.size()) return;
        throw Conflict("metadata Chunk is sealed");
    }
    if (offset != state.view.data.size()) throw Conflict("metadata Chunk tail changed");
    if (data.size() > state.view.capacity - offset) throw Conflict("metadata write exceeds Chunk capacity");
    std::array<char, frame_header_size> header{};
    std::memcpy(header.data(), frame_magic.data(), frame_magic.size());
    put64(header.data() + 8, offset); put64(header.data() + 16, data.size()); put32(header.data() + 24, seal ? 1 : 0);
    put32(header.data() + 28, crc32c(std::string_view(header.data(), 28)));
    std::array<char, frame_trailer_size> trailer{};
    put32(trailer.data(), crc32c(data, crc32c(std::string_view(header.data(), 28))));
    std::memcpy(trailer.data() + 4, "DONE", 4);
    impl_->failed = true;
    write_all(file.fd, state.disk_end, view(header));
    write_all(file.fd, state.disk_end + header.size(), data);
    write_all(file.fd, state.disk_end + header.size() + data.size(), view(trailer));
    sync(file.fd);
    impl_->failed = false;
}
} // namespace chunkstore::fha
