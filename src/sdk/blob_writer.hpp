#pragma once

#include "sdk/chunk_client.hpp"
#include "sdk/fmeta_distributed_client.hpp"

namespace chunkstore::meta { class LeaseSession; }
namespace chunkstore {
// A single-owner, sequential Pool/Blob writer. Each append fits one Chunk and
// one RPC (at most 8 MiB). Failed replica writes abandon the current Chunk;
// its logical boundary is committed to FMeta before allocating a replacement.
// A failed append is retried once on a fresh Chunk, never on its old ID.
class BlobWriter {
public:
    BlobWriter(const std::string& master, const std::string& pool, std::string_view name,
               std::string_view request_id, ClientOptions options = {});
    ~BlobWriter();
    static async::Task<std::unique_ptr<BlobWriter>> create_async(std::string master, std::string pool, std::string name,
                                                              std::string request_id, ClientOptions options = {});
    async::Task<AppendResult> append_async(std::string data, std::uint32_t wait_ms = 0);
    async::Task<AppendResult> append_async(butil::IOBuf data, std::uint32_t wait_ms = 0);
    async::Task<void> close_async();
    // Stop new writes, drain any in-flight append, then atomically publish the
    // final length and execution ACK through FMeta. No physical Freeze needed.
    async::Task<meta::wire::NotifyResponse> handoff_async(meta::LeaseSession&, std::string notification_id);
    BlobWriter(const BlobWriter&) = delete;
    BlobWriter& operator=(const BlobWriter&) = delete;
    AppendResult append(std::string_view data, std::uint32_t wait_ms = 0);
    AppendResult append(const butil::IOBuf& data, std::uint32_t wait_ms = 0);
    // Explicit and retryable. Destruction never performs network I/O.
    void close();
    std::uint64_t seq_id() const;
    std::uint64_t length() const;
    const std::string& chunk_id() const;
private:
    struct Impl;
    explicit BlobWriter(std::unique_ptr<Impl> impl);
    std::unique_ptr<Impl> impl_;
};

// Uses FMeta's logical boundary even when the physical Chunk contains an
// unacknowledged tail that background repair deliberately preserves.
async::Task<butil::IOBuf> read_blob_chunk_async(meta::DistributedClient&, std::string id,
                            std::uint64_t offset, std::size_t length, ClientOptions options = {});
butil::IOBuf read_blob_chunk(meta::DistributedClient&, std::string_view id,
                            std::uint64_t offset, std::size_t length, ClientOptions options = {});
}
