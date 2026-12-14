#ifndef FSTORE_FHA_H
#define FSTORE_FHA_H
#include "fstore.h"
#ifdef __cplusplus
extern "C" {
#endif

/* Application-owned state machine. All API calls and callbacks for a group
 * execute on ONE OS thread. Never re-enter this group from a callback.
 * Data is borrowed for the callback. A nonzero return rejects the operation.
 * APPLY must either apply the complete command or leave the FSM unchanged.
 * RESTORE(0,empty) resets the FSM. SNAPSHOT must be deterministic at its LSN. */
#define FSTORE_FHA_ABI_VERSION 1u
typedef struct fstore_fha fstore_fha;
typedef struct fstore_fha_image fstore_fha_image;
enum { FSTORE_FHA_VALIDATE=1, FSTORE_FHA_APPLY, FSTORE_FHA_SNAPSHOT, FSTORE_FHA_RESTORE };
typedef int (*fstore_fha_callback)(uintptr_t user, uint32_t event, uint64_t lsn,
    fstore_bytes data, fstore_fha_image* image, fstore_error* error);
/* Only valid during SNAPSHOT. Copies the supplied fragment before return. */
int fstore_fha_image_append(fstore_fha_image*, fstore_bytes);

typedef struct {
    uint32_t version, size;
    const char *group, *node_id;
    const char *master; /* Resolve with FMaster, or NULL for standalone. */
    uint32_t shard_id, provision; /* Standalone: 1..1048575. Managed: 0, provision only on first registration. */
    const char *voters[5]; /* ordered, fixed FServer IPv4:port endpoints */
    uint32_t timeout_ms, auto_elect;
    uintptr_t user;
    fstore_fha_callback callback;
} fstore_fha_options;

enum { FSTORE_FHA_BOOTSTRAP=1, FSTORE_FHA_CAMPAIGN, FSTORE_FHA_TICK,
       FSTORE_FHA_STEP_DOWN, FSTORE_FHA_CHECKPOINT, FSTORE_FHA_CATCH_UP };
enum { FSTORE_FHA_NOT_LEADER=1, FSTORE_FHA_CONFLICT, FSTORE_FHA_CORRUPT,
       FSTORE_FHA_FSM_ERROR, FSTORE_FHA_NO_LEASE };
typedef struct {
    uint64_t config_epoch, slot, last_lsn, applied_lsn, checkpoint_lsn;
    uint32_t leader, readable;
} fstore_fha_status;
typedef struct { uint64_t id, lsn; fstore_error error; } fstore_fha_result;

int fstore_fha_open(const fstore_fha_options*, fstore_fha**, fstore_error*);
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
