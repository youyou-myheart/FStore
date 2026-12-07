#pragma once

#include "common/chunk_owner.hpp"
#include <unistd.h>

namespace chunkstore {
// A coordinator may hold a snapshot descriptor across network waits, but its
// open/read/close belong to the source Chunk's owner. The ID is borrowed.
class OwnerFD {
public:
    OwnerFD(OwnerBound& owner, std::string_view id, int fd = -1)
        : owner_(owner), id_(id), fd_(fd) {}
    ~OwnerFD() { reset(); }
    OwnerFD(const OwnerFD&) = delete;
    OwnerFD& operator=(const OwnerFD&) = delete;
    int get() const noexcept { return fd_; }
    bool is_valid() const noexcept { return fd_ >= 0; }
    void reset(int fd = -1) {
        if (fd_ >= 0) owner_.on_owner(id_, [&] { ::close(fd_); });
        fd_ = fd;
    }
private:
    OwnerBound& owner_;
    std::string_view id_;
    int fd_;
};
}
