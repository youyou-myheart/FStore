#ifndef FSTORE_C_H
#define FSTORE_C_H
#include <stddef.h>
#include <stdint.h>
#ifdef __cplusplus
extern "C" {
#endif
#define FSTORE_ABI_VERSION 1u
typedef struct fstore_client fstore_client;
typedef struct { const void* data; size_t size; } fstore_bytes;
typedef struct { int32_t category, code; char message[512]; } fstore_error;
enum { FSTORE_OK=0, FSTORE_INVALID=1, FSTORE_TRANSPORT=2, FSTORE_REMOTE=3,
       FSTORE_CHUNK_ERROR=4, FSTORE_BUSY=5, FSTORE_INTERNAL=6 };
enum {
 FSTORE_GET=1, FSTORE_WRITE=2, FSTORE_CONDITIONAL_WRITE=3, FSTORE_SCAN=4,
 FSTORE_SHARD_FOR=5, FSTORE_SHARDS=6, FSTORE_GRANT_LEASE=7, FSTORE_KEEP_ALIVE=8,
 FSTORE_REVOKE_LEASE=9, FSTORE_BLOB_CREATE=10, FSTORE_BLOB_APPEND=11,
 FSTORE_BLOB_CLOSE=12, FSTORE_BLOB_RELEASE=13, FSTORE_BLOB_GET=14,
 FSTORE_BLOB_CHUNKS=15, FSTORE_BLOB_READ_CHUNK=16, FSTORE_BLOB_FREEZE_CHUNK=17,
 FSTORE_BLOB_FINALIZE=18, FSTORE_BLOB_DELETE=19, FSTORE_BLOB_DELETION=20,
 FSTORE_WATCH=21, FSTORE_REFRESH=22
};
enum { FSTORE_ROUTE=1u, FSTORE_START=2u, FSTORE_END=4u, FSTORE_AFTER=8u,
       FSTORE_REVERSE=16u, FSTORE_EXPECT_REVISION=32u, FSTORE_LEASE_GUARD=64u };
enum { FSTORE_COMPARE_EXISTS=1u, FSTORE_COMPARE_VALUE=2u };
typedef struct { uint32_t operation; fstore_bytes key, value; } fstore_mutation; /* 0 Put, 1 Delete */
typedef struct { uint32_t flags, exists; fstore_bytes key, value; } fstore_compare;
typedef struct {
 uint32_t version, size;
 fstore_bytes master, pool;
 uint32_t connect_timeout_ms, timeout_ms, max_pending;
} fstore_options;
/* All input slices are copied by submit. Zero initialize; set version and size.
 * key: KV key, Blob name or Chunk ID; value: append bytes; route is optional.
 * lease identity is also used by guarded ConditionalWrite. */
typedef struct {
 uint32_t version, size, operation, flags;
 fstore_bytes route, key, value, request_id, start, end, after, cursor, session;
 const fstore_mutation* mutations; size_t mutation_count;
 const fstore_compare* compares; size_t compare_count;
 uint64_t seq_id, writer, offset, length, revision, lease_id, generation;
 uint32_t shard_id, limit, ttl_ms, wait_ms;
} fstore_request;
typedef struct {
 fstore_bytes key, value;
 uint64_t length, revision;
 uint32_t flags; /* Blob extent: bit 0 closed, bit 1 freeze pending; Watch: operation */
} fstore_entry;
/* Borrowed until release_result on the owner. Copy before returning to Go. */
typedef struct {
 uint64_t id;
 fstore_error error;
 fstore_bytes value, cursor;
 const fstore_entry* entries; size_t entry_count;
 uint64_t lsn, group_revision, seq_id, writer, length, next_after, lease_id, generation;
 uint32_t shard_id, found, matched, failed_compare, more, finalized, freeze_pending, cleanup_complete, ttl_ms;
} fstore_result;
/* All calls except wake must use the SAME OS thread. No background threads
 * own SDK tasks/results. max_pending bounds retained tasks and result memory.
 * close returns BUSY until all results are released. Never implicitly closes a Blob.
 * A transport timeout/caller cancellation may leave a committed mutation.
 * Retry conditional writes with the SAME request_id and payload. */
int fstore_open(const fstore_options*, fstore_client**, fstore_error*);
int fstore_submit(fstore_client*, const fstore_request*, uint64_t* id, fstore_error*);
/* 1: result, 0: no ready result/woken, -1: invalid call (error filled).
 * wait sleeps only if outstanding work exists; wake interrupts this sleep. */
int fstore_poll(fstore_client*, int wait, fstore_result*, fstore_error*);
int fstore_release_result(fstore_client*, uint64_t id, fstore_error*);
int fstore_close(fstore_client*, fstore_error*);
/* Thread safe ONLY while client is alive. Synchronize callers with close. */
void fstore_wake(fstore_client*);
#ifdef __cplusplus
}
#endif
#endif
