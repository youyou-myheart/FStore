#pragma once
#include "common/async.hpp"
#include "fmaster.pb.h"
#include <memory>
#include <optional>
#include <vector>
namespace chunkstore::meta {
// Each element is one configured replica's durable Freeze response. A missing
// file/transport error is not a frozen empty file and never counts as an ACK.
class BlobFreezer {
public:
    virtual ~BlobFreezer() = default;
    // Permanent, idempotent data deletion. False keeps the durable GC cursor pending.
    virtual async::Task<bool> Delete(std::string, std::string) { co_return false; }
    virtual async::Task<std::vector<std::optional<std::uint64_t>>> Freeze(
        const ::fstore::master::v1::ChunkRoute&) = 0;
};
std::shared_ptr<BlobFreezer> make_blob_freezer();
}
