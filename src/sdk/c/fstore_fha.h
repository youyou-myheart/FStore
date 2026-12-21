#ifndef FSTORE_FHA_H
#define FSTORE_FHA_H
#include "fstore.h"
#ifdef __cplusplus
extern "C" {
#endif

/* Application-owned state machine. All API calls and callbacks for a group
 * execute on ONE OS thread (or one pinned worker thread in a shared pool).
 * Never re-enter this group from a callback. Data is borrowed for the callback.
 * A nonzero return rejects the operation. APPLY must either apply the complete
 * command or leave the FSM unchanged. RESTORE(0,empty) resets the FSM.
 * SNAPSHOT must be deterministic at its LSN and may stream arbitrarily large
 * images via repeated fstore_fha_image_append() calls. */
#define FSTORE_FHA_ABI_VERSION 1u
typedef struct fstore_fha fstore_fha;
typedef struct fstore_fha_image fstore_fha_image;
enum {
    FSTORE_FHA_VALIDATE = 1,
    FSTORE_FHA_APPLY,
    FSTORE_FHA_SNAPSHOT,
    FSTORE_FHA_RESTORE,
    /* Streaming restore events (used when enabled via fstore_fha_enable_streaming_restore
     * or when snapshot size exceeds the legacy 64 MiB single-buffer limit).
     * RESTORE_BEGIN passes total_bytes in data.size (data.data == NULL). */
    FSTORE_FHA_RESTORE_BEGIN,
    FSTORE_FHA_RESTORE_CHUNK,
    FSTORE_FHA_RESTORE_END
};
typedef int (*fstore_fha_callback)(uintptr_t user, uint32_t event, uint64_t lsn,
    fstore_bytes data, fstore_fha_image* image, fstore_error* error);
/* Only valid during SNAPSHOT. Streams directly into the FHA snapshot sink when
 * available (no 64 MiB cap); otherwise copies the supplied fragment. */
int fstore_fha_image_append(fstore_fha_image*, fstore_bytes);

typedef struct {
    uint32_t version, size;
    const char *group, *node_id;
    const char *master; /* Resolve with FMaster & subscribe to metaspace topology, or NULL for standalone. */
    uint32_t shard_id, provision; /* Standalone: 1..1048575. Managed: 0, provision only on first registration. */
    const char *voters[5]; /* ordered, initial FServer IPv4:port endpoints */
    uint32_t timeout_ms, auto_elect;
    uintptr_t user;
    fstore_fha_callback callback;
} fstore_fha_options;

enum {
    FSTORE_FHA_BOOTSTRAP = 1,
    FSTORE_FHA_CAMPAIGN,
    FSTORE_FHA_TICK,
    FSTORE_FHA_STEP_DOWN,
    FSTORE_FHA_CHECKPOINT,
    FSTORE_FHA_CATCH_UP,
    FSTORE_FHA_REFRESH_TOPOLOGY
};
enum { FSTORE_FHA_NOT_LEADER=1, FSTORE_FHA_CONFLICT, FSTORE_FHA_CORRUPT,
       FSTORE_FHA_FSM_ERROR, FSTORE_FHA_NO_LEASE };
typedef struct {
    uint64_t config_epoch, slot, last_lsn, applied_lsn, checkpoint_lsn;
    uint32_t leader, readable;
} fstore_fha_status;
typedef struct { uint64_t id, lsn; fstore_error error; } fstore_fha_result;

typedef struct {
    const char *change_id;     /* Unique idempotency ID for this membership change. */
    uint64_t epoch;            /* Target config_epoch (must equal current config_epoch + 1). */
    const char *new_root;      /* Optional destination Root Chunk ID; NULL auto-derives on next PG. */
    const char *manifest_id;   /* Current leader manifest ID (NULL -> use current local status). */
    const char *new_voters[5]; /* Target 5 distinct FServer IPv4:port endpoints. */
    uint32_t excluded_mask;    /* Bitmask of removed/lost positions in old_voters. */
} fstore_fha_member_change;

int fstore_fha_open(const fstore_fha_options*, fstore_fha**, fstore_error*);
/* Opt-in to streaming RESTORE_BEGIN / RESTORE_CHUNK / RESTORE_END callbacks
 * so snapshots of arbitrary size (> 64 MiB) restore with O(chunk) memory. */
int fstore_fha_enable_streaming_restore(fstore_fha*, fstore_error*);
/* Execute an online voter membership change on the running FHA group. */
int fstore_fha_change_member(fstore_fha*, const fstore_fha_member_change*, fstore_error*);
/* Copy the 5 active voter endpoints into out[0..4] (null-terminated). */
int fstore_fha_members(fstore_fha*, char out[5][128], fstore_error*);
/* Call TICK every 100ms, between batches. BOOTSTRAP is initial provisioning
 * only. The other controls never recreate missing voter history. */
int fstore_fha_control(fstore_fha*, uint32_t op, fstore_error*);
int fstore_fha_inspect(fstore_fha*, fstore_fha_status*, fstore_error*);
/* bracket local reads with begin/end, discard data on either error */
typedef struct { uint64_t config_epoch, slot; } fstore_fha_term;
/* Optional owner-only snapshot for external, independently synchronized data.
 * Returns 1 only for a caught-up leader. Invalidate BEFORE submit/poll/control,
 * and close. Check CLOCK_BOOTTIME in [sent_ns, deadline_ns) on every use.
 * This never permits access to the owner-thread FSM from another thread. */
typedef struct {
    fstore_fha_term term;
    int64_t sent_ns, deadline_ns;
} fstore_fha_window;
int fstore_fha_read_window(fstore_fha*, fstore_fha_window*);
int fstore_fha_read_begin(fstore_fha*, fstore_fha_term*, fstore_error*);
int fstore_fha_read_end(fstore_fha*, fstore_fha_term, fstore_error*);
/* submit copies the command, id is a local completion token, not a durable
 * request ID. poll returns 1 for a completion, 0 if none, -1 on API error.
 * A failed proposal may have committed. The application owns deduplication. */
int fstore_fha_submit(fstore_fha*, fstore_bytes, uint64_t* id, fstore_error*);
int fstore_fha_poll(fstore_fha*, int wait, fstore_fha_result*, fstore_error*);
int fstore_fha_close(fstore_fha*, fstore_error*);
#ifdef __cplusplus
}
#endif
#endif
