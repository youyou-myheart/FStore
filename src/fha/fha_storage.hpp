#pragma once

#include <cstdint>
#include <filesystem>
#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>

namespace chunkstore::fha {
inline constexpr std::uint64_t max_chunk_bytes = 8ULL * 1024 * 1024;

class Error : public std::runtime_error { public: using std::runtime_error::runtime_error; };
class Conflict : public Error { public: using Error::Error; };
class Unavailable : public Error { public: using Error::Error; };
class Corrupt : public Error { public: using Error::Error; };
class NotFound : public Error { public: using Error::Error; };

struct View {
    std::uint64_t capacity = 0;
    bool sealed = false;
    std::string data;
};

struct Head {
    std::uint64_t capacity = 0;
    bool sealed = false;
    std::uint64_t length = 0;
};

// Generic durable conditional append. Protocol records are opaque to storage.
// Implementations must never acknowledge volatile or partial records.
class Replica {
public:
    virtual ~Replica() = default;
    virtual void create(const std::string& id, std::uint64_t capacity) = 0;
    virtual View read(const std::string& id) = 0;
    // Implementations may avoid fetching payloads. The default preserves
    // compatibility for in-memory/fault-injection replicas.
    virtual Head head(const std::string& id) {
        const auto snapshot = read(id);
        return {snapshot.capacity, snapshot.sealed, snapshot.data.size()};
    }
    virtual void write(const std::string& id, std::uint64_t offset, std::string_view data, bool seal = false) = 0;
};

class FileReplica final : public Replica {
public:
    // pg_layout is used by FServer; flat mode remains for local replicas/tools.
    explicit FileReplica(const std::filesystem::path& directory, bool pg_layout = false);
    ~FileReplica() override;
    FileReplica(const FileReplica&) = delete;
    FileReplica& operator=(const FileReplica&) = delete;
    void create(const std::string& id, std::uint64_t capacity) override;
    View read(const std::string& id) override;
    Head head(const std::string& id) override;
    void write(const std::string& id, std::uint64_t offset, std::string_view data, bool seal = false) override;

private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};
} // namespace chunkstore::fha
