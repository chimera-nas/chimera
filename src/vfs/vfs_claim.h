// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#pragma once

#include "common/export.h"

#include <stdint.h>
#include <stdbool.h>
#include <stdatomic.h>
#include "common/thread.h"

#include "vfs/vfs.h"
#include "vfs/sdk/vfs_fh.h"
#include "vfs/vfs_claim_types.h"

struct chimera_vfs_request;

/*
 * The claim core: unified lease/lock/share/cache arbitration.
 *
 * One in-memory anchor per file handle (chimera_vfs_file_state -- the name
 * and lifecycle survive from the previous lease core so the open-handle
 * cache's CAS attach and every state_get/put call site keep their shape).
 * The anchor holds three claim class lists (access / cache / range) walked
 * by the admission predicate, the trigger engine, and the mandatory-lock
 * I/O predicate.
 *
 * SYNC CONTRACT (local arbiter): every verb completes synchronously.
 * chimera_vfs_claim_acquire fires its callback inside the call for GRANTED
 * and DENIED; BREAKING+wait queues the ticket (blocked_cb fires exactly
 * once, synchronously, after enqueue); a hard-DENIED lock acquire with
 * wait_hard queues likewise.  Release is always synchronous -- callers may
 * free the embedding struct immediately after.  Admission-driven breaks are
 * kicked on the acquisition ATTEMPT regardless of wait and regardless of
 * whether the claim inserts (a wait=false BREAKING caller gets the recall
 * started plus a synchronous BREAKING result -- the NFSv4 LOCK triple).
 *
 * Persistence remains out of scope: all state is in memory.
 */

/* -------------------------------------------------------------------- */
/* Per-file anchor                                                      */
/* -------------------------------------------------------------------- */

#define CHIMERA_VFS_STATE_NUM_SHARDS    1024
#define CHIMERA_VFS_STATE_INITIAL_SLOTS 16

struct chimera_vfs_delete_record;

struct chimera_vfs_file_state {
    uint8_t                             fh[CHIMERA_VFS_FH_SIZE];
    uint8_t                             fh_len;
    uint64_t                            fh_hash;
    evpl_mutex_t                        lock;

    /* Claim class lists (all guarded by file->lock). */
    struct chimera_vfs_claim           *claims[CHIMERA_CLAIM_CLASS_COUNT];

    /* Owner/key-indexed cache grants on this file; each grant's embedded
     * claim is also on claims[CACHE]. */
    struct chimera_vfs_claim_grant     *grants;

    /* Implicit I/O claim, embedded (no allocation on the I/O fast path). */
    struct chimera_vfs_claim            implicit_claim;
    uint8_t                             implicit_active;
    uint8_t                             implicit_draining;
    uint32_t                            implicit_inflight;
    uint64_t                            implicit_last_used;

    /* FIFO of protocol acquires waiting on a break. */
    struct chimera_vfs_pending_acquire *pending_head;
    struct chimera_vfs_pending_acquire *pending_tail;

    /* Protocol requests that were granted a (capped) claim and are holding
     * their reply until a break on THIS file settles -- SMB's MS-SMB2 3.3.5.9
     * pending open, which parks on conn->parked_requests rather than on
     * pending_head above.  The claim layer cannot see that park, but it has to
     * know it exists: it is the difference between a mid-break holder whose
     * disappearance nobody is waiting on and one that is blocking an opener.
     * Guarded by file->lock. */
    uint32_t                            break_waiters;

    /* FIFO of parked I/O / namespace requests. */
    struct chimera_vfs_pending_acquire *io_wait_head;
    struct chimera_vfs_pending_acquire *io_wait_tail;

    struct chimera_vfs_state           *state;

    /* Backend lease projection (CHIMERA_VFS_CAP_CLAIM_AGGREGATE).  One revocable
     * AGGREGATE token per file covering the union of local holders, held
     * lazily with escalate-or-reuse; state guarded by file->lock, the work
     * linkage by state->service_lock.  bl_want_used carries an implicit-I/O
     * need that parked before its claim activated, so the union it is
     * waiting for is already in the acquire. */
    uint8_t                             bl_state;      /* NONE/ACQUIRING/... */
    uint8_t                             bl_probed;     /* module resolved     */
    uint8_t                             bl_disabled;   /* module lacks CAP    */
    uint8_t                             bl_range_probed;   /* ditto, for the  */
    uint8_t                             bl_range_disabled; /* RANGE capability */
    uint8_t                             bl_cache_probed;   /* cache mode resolved */
    uint8_t                             bl_cache_mode;     /* CHIMERA_VFS_CACHE_* */
    uint8_t                             bl_held_used;
    uint8_t                             bl_held_deny;
    uint8_t                             bl_want_used;
    uint8_t                             bl_refused;    /* bits the backend
                                                        * denied; cleared on
                                                        * any state change or
                                                        * when it ages out    */
    uint64_t                            bl_refused_at; /* stopwatch ticks of
                                                        * the last refusal    */
    enum chimera_vfs_error              bl_refused_status; /* what waiters get */
    uint8_t                             bl_retry;      /* the refusal said
                                                        * "try again": the
                                                        * idle sweep asks
                                                        * once its window
                                                        * has passed         */
    uint8_t                             bl_refused_perm; /* set on a plain
                                                          * aggregate-token
                                                          * backend (no cache
                                                          * records): bl_refused
                                                          * never expires by
                                                          * itself and stays
                                                          * plain EACCES, as a
                                                          * backend without
                                                          * cache records
                                                          * behaved before     */
    uint8_t                             bl_waiting;    /* bits the backend
                                                        * asked us to wait for */
    uint64_t                            bl_waiting_at; /* stopwatch ticks of
                                                        * that answer         */
    uint8_t                             bl_recall_retain;
    uint8_t                             bl_pending_recall; /* a recall
                                                            * arrived for the
                                                            * live token while an
                                                            * acquire for it was
                                                            * in flight (ACQUIRING):
                                                            * applied once that
                                                            * acquire completes,
                                                            * instead of being
                                                            * dropped             */
    uint8_t                             bl_pending_recall_retain; /* its retain
                                                                   * bits                */
    uint8_t                             bl_ref_held;   /* token holds a file
                                                        * self-reference      */
    uint64_t                            bl_token;
    uint64_t                            bl_last_used;  /* stopwatch ticks     */
    uint32_t                            meta_w_inflight; /* metadata operations that need W covered; no claim */
    uint8_t                             bl_idle_now;     /* the last user was a metadata operation: drop an empty cover now */
    uint8_t                             bl_work_queued;
    struct chimera_vfs_file_state      *bl_work_next;
    /* On a list of files that wait for room in the module's window, by window
     * class (see struct chimera_vfs_close_slot).  Apart from bl_work_queued, so
     * that a file that waits can still be posted when something else happens to
     * it.  Service thread only. */
    uint8_t                             bl_deferred[CHIMERA_VFS_WINDOW_CLASSES];
    struct chimera_vfs_file_state      *bl_deferred_next[CHIMERA_VFS_WINDOW_CLASSES];
    struct chimera_vfs_bl_record       *bl_record_head; /* record requests parked on the token */
    struct chimera_vfs_bl_rec_recall   *bl_rec_recall_head; /* record recalls not yet matched to a claim */
    uint32_t                            bl_rec_inflight;    /* record requests sent to the backend, not completed */

    /* Share-record queue (guarded by file->lock, ordered FIFO per file): the
     * share operations (acquire/update/release/test) not yet sent, and those
     * the backend has.  At most one per claim session is in flight, so an
     * update never overtakes the acquire or release before it.  Guarded by
     * file->lock for the lists, by service_lock for bl_work_queued. */
    struct chimera_vfs_bl_share        *bl_share_head;
    struct chimera_vfs_bl_share        *bl_share_tail;
    struct chimera_vfs_bl_share        *bl_share_active;
    uint8_t                             bl_share_probed;
    uint8_t                             bl_share_disabled; /* the file's module lacks CAP_CLAIM_SHARE */
    /* Releases that have failed and are not finished: waiting on the state's
     * retry list, or back in the FIFO. */
    uint32_t                            bl_share_retries;

    /* SMB protocol annex (delete-on-close deferral, stream holders).  Kept
     * verbatim: honest protocol bookkeeping, not arbitration. */
    uint8_t                             delete_pending;
    uint32_t                            stream_holders;
    /* A delete owed on this file, or NULL (chimera_vfs_state_delete_post). */
    struct chimera_vfs_delete_record   *delete_record;

    uint32_t                            refcount;
    struct chimera_vfs_file_state      *bucket_next;
};

struct chimera_vfs_state_shard {
    evpl_mutex_t                    lock;
    uint32_t                        count;
    uint32_t                        nslots;
    struct chimera_vfs_file_state **slots;
};

/* Backend-lease aggregate states. */
enum chimera_vfs_backend_lease_state {
    CHIMERA_VFS_BL_NONE = 0,
    CHIMERA_VFS_BL_ACQUIRING,
    CHIMERA_VFS_BL_HELD,
    CHIMERA_VFS_BL_RECALLING,
    CHIMERA_VFS_BL_RELEASING,
};

struct chimera_vfs_state {
    struct chimera_vfs_state_shard    shards[CHIMERA_VFS_STATE_NUM_SHARDS];
    uint32_t                          default_break_deadline_ms;
    uint32_t                          implicit_idle_ms;

    /* A protocol layer's window in which the revoke clock of a backend recall
     * is held (chimera_vfs_claim_set_grace).  grace_close_ticks is written
     * before grace_open is cleared, so a reader that sees the window closed
     * sees when. */
    _Atomic bool                      grace_open;
    _Atomic uint64_t                  grace_close_ticks;

    /* Record recall counters and histogram; NULL when metrics are off. */
    struct chimera_vfs_claim_metrics *claim_metrics;

    /* Backend lease projection service: work is posted here from any thread
     * and drained on the service thread (the VFS close thread), which owns
     * every backend lease dispatch for AGGREGATE tokens.  lease_capable is
     * false when no registered module declares CHIMERA_VFS_CAP_CLAIM_AGGREGATE, making
     * every projection hook a cheap no-op. */
    /* Atomic: the probe is resolved lazily on first use and is read from
     * any thread, including callers outside the VFS threads (posix fcntl
     * decides on the app's own thread whether an acquire has to marshal
     * onto a VFS thread at all).  Two racing probes reach the same answer,
     * so the pair needs release/acquire ordering, not a lock. */
    _Atomic uint8_t                   lease_capable;
    _Atomic uint8_t                   lease_probed;    /* modules scanned (lazy: the
                                                       * close thread attaches
                                                       * before modules register) */
    /* The same probe for CHIMERA_VFS_CAP_CLAIM_RANGE, kept separate because
     * a backend commonly arbitrates byte ranges without arbitrating the
     * cache aggregate (a passthrough backend fronting a real OS lock). */
    _Atomic uint8_t                   range_capable;
    _Atomic uint8_t                   range_probed;
    /* The same probe for CHIMERA_VFS_CAP_CLAIM_RECORD. */
    _Atomic uint8_t                   record_capable;
    _Atomic uint8_t                   record_probed;
    /* The same probe for CHIMERA_VFS_CAP_CLAIM_SESSION. */
    _Atomic uint8_t                   session_capable;
    _Atomic uint8_t                   session_probed;
    /* The same probe for CHIMERA_VFS_CAP_CLAIM_SHARE. */
    _Atomic uint8_t                   share_capable;
    _Atomic uint8_t                   share_probed;
    /* How long a session-capable backend should keep the claims of a claim
     * session when the server goes away; set once at start-up. */
    uint32_t                          keep_ms;
    struct chimera_vfs               *vfs;
    struct chimera_claim_owner        node_owner;    /* this node's wire identity */
    evpl_mutex_t                      service_lock;
    /* Serializes SELECTION+DISPATCH of backend RANGE ops.  Without it the
     * service drain and an inline confirm's chimera_vfs_claim_backend_
     * drain_releases race: the drain can only find a release still ON the
     * FIFO, so once the service thread has popped one, an acquire for the
     * same range reaches the backend while that release is still in flight
     * and the arbiter refuses it -- an NLM LOCK that should be GRANTED
     * comes back DENIED.  Both hold this across the release dispatch, so
     * whichever loses the race observes the other's release delivered.
     *
     * Order: bl_dispatch_lock BEFORE service_lock, and never held across an
     * acquire confirm -- that runs protocol code and must not sit under a
     * core lock. */
    evpl_mutex_t                      bl_dispatch_lock;
    struct chimera_vfs_file_state    *service_head;
    struct chimera_vfs_file_state    *service_tail;
    struct chimera_vfs_thread        *service_thread;
    struct evpl_doorbell             *service_doorbell;
    /* ONE ordered FIFO for every backend RANGE operation (acquire confirms,
     * token releases and claim session ends alike), drained in arrival order on the service
     * thread.  Ordering is load-bearing: an unlock's token release queued
     * before a subsequent lock's confirm MUST reach the backend first, or
     * the confirm collides with the stale record (smb2.lock.stacking /
     * unlock / zerobytelength, pynfs LOCK13). */
    struct chimera_vfs_bl_work       *work_head;
    struct chimera_vfs_bl_work       *work_tail;
    /* Failed share releases waiting to be retried, off their file's FIFO so
     * they block nothing.  The list and share_draining are guarded by
     * service_lock (file->lock is taken first where both are held).
     * share_releases counts every release not yet finished. */
    struct chimera_vfs_bl_share      *share_retry_head;
    bool                              share_draining;
    _Atomic uint32_t                  share_releases;
    /* Set while a TICKET popped from the FIFO has a backend confirm in
     * flight; guarded by service_lock.  The lane is strictly serial: the
     * drain stops here and is resumed by the confirm's completion, so an
     * unlock's queued token release can never overtake -- or be overtaken
     * by -- the confirm ahead of it, whether the backend answers inline or
     * from a delegation thread. */
    bool                              work_confirming;
    /* Entries that the drain has taken off the FIFO since the start.  Service
     * thread only. */
    uint64_t                          work_taken;
    /* Releases that a thread took off the FIFO to send itself (a flush, or a
     * drain before a request for the same file) and that the module has not
     * answered.  They are in no queue and are no request of the close thread, so
     * this is where umount finds them.  Guarded by service_lock, under which
     * they also leave the FIFO: there is no moment at which one is in neither. */
    struct chimera_vfs_bl_work       *direct_head;
    /* Umounts that want to know of new work for their mount.  Guarded by
     * service_lock, like the two queues that the work goes through. */
    struct chimera_vfs_bl_watch      *watches;
    /* Files on the lists of the close thread's slots, by window class.  Service
     * thread only. */
    uint32_t                          bl_deferred_count[CHIMERA_VFS_WINDOW_CLASSES];
    /* Above 0 while a pass of the service is running, which has taken files off
     * the queue that nothing else can see.  A count, because a module can
     * re-enter the thread's event loop, and so the service.  Guarded by
     * service_lock. */
    uint32_t                          service_running;
    /* The last id given to a watch.  Guarded by service_lock. */
    uint32_t                          watch_ids;
};

enum chimera_vfs_bl_work_type {
    CHIMERA_VFS_BL_WORK_TICKET = 1, /* deferred RANGE acquire confirm      */
    CHIMERA_VFS_BL_WORK_RELEASE,    /* token release, maybe waited on      */
    CHIMERA_VFS_BL_WORK_SESSION_END, /* claim session ended; not waited on */
    CHIMERA_VFS_BL_WORK_RECLAIM_DONE, /* session finished reclaiming; not waited on */
};

/* Counts the backend releases and share shrinks an operation has queued and
 * fires `done` once the backend has answered every one.  The owner arms it
 * with one reference of its own, queues them (each takes a reference while
 * queued), then disarms.  So `done` cannot fire while the owner is still
 * queuing, however fast the backend answers.  `done` runs on whichever thread
 * drops the last reference: the backend's completion, or the owner's disarm.
 * An owner that finds the wait idle after queuing may skip the disarm.  Work
 * the owner leaves to a later step, which queues the releases, takes a hold
 * first and puts it after queuing them; `done` cannot fire in between. */
struct chimera_vfs_release_wait {
    _Atomic int outstanding;
    void        (*done)(
        void *private_data);
    void       *private_data;
};

/* An umount that watches for work of its mount: see
 * chimera_vfs_claim_backend_watch. */
struct chimera_vfs_bl_watch {
    struct chimera_vfs_bl_watch *next;
    uint8_t                      mount_id[CHIMERA_VFS_MOUNT_ID_SIZE];
    bool                         on;
    bool                         news;
    /* Set when the watch is turned on, never 0; names the umount to the share
     * releases it has hurried. */
    uint32_t                     id;
};

struct chimera_vfs_bl_work {
    enum chimera_vfs_bl_work_type       type;
    struct chimera_vfs_pending_acquire *ticket; /* TICKET                  */
    uint8_t                             fh[CHIMERA_VFS_FH_SIZE]; /* TICKET, RELEASE */
    uint8_t                             fh_len;
    uint64_t                            fh_hash;
    uint64_t                            token;  /* RELEASE                 */
    uint8_t                             klass;  /* RELEASE: the klass the release is addressed to */
    uint64_t                            session_id; /* SESSION_END, RECLAIM_DONE */
    struct chimera_vfs_release_wait    *wait;   /* RELEASE, NULL if unwaited */
    struct chimera_vfs_bl_work         *next;
    /* A RELEASE that a thread took off the FIFO to send itself, from then until
     * the module has answered: its place on direct_head, and the flush that
     * waits for it (NULL for a drain). */
    struct chimera_vfs_bl_work         *direct_prev;
    struct chimera_vfs_bl_work         *direct_next;
    struct chimera_vfs_state           *direct_state;
    struct chimera_vfs_bl_flush        *flush;
};

/* -------------------------------------------------------------------- */
/* Lifecycle / lookup (unchanged shape)                                 */
/* -------------------------------------------------------------------- */

SYMBOL_EXPORT struct chimera_vfs_state *
chimera_vfs_state_init(
    void);

SYMBOL_EXPORT void
chimera_vfs_state_destroy(
    struct chimera_vfs_state *state);

SYMBOL_EXPORT struct chimera_vfs_file_state *
chimera_vfs_state_get(
    struct chimera_vfs_state *state,
    const uint8_t            *fh,
    uint8_t                   fh_len,
    uint64_t                  fh_hash,
    bool                      create);

SYMBOL_EXPORT void
chimera_vfs_state_ref(
    struct chimera_vfs_state      *state,
    struct chimera_vfs_file_state *file);

SYMBOL_EXPORT void
chimera_vfs_state_put(
    struct chimera_vfs_state      *state,
    struct chimera_vfs_file_state *file);

/* Visit every SMB open registered on `file`.
 *
 * Every SMB open takes an ACCESS claim on the file it opened and stamps its
 * chimera_smb_open_file into cb_private (smb_proc_create.c), attribute-only
 * opens included -- those build the INERT construct, which conflicts with
 * nothing but is still a registration.  So this claim list IS the set of SMB
 * handles on a file, across every session and tree, and it is the only place
 * that set exists: the SMB layer hashes its open files per TREE, so nothing
 * above the VFS can enumerate the holders of one file.
 *
 * Used by RENAME, which renames the FILE and must therefore move the cached
 * path every one of those handles keeps.
 *
 * `cb` runs under file->lock, so it must not call back into the VFS or take a
 * lock of its own; updating fields on the open it is handed is what it is for.
 */
typedef void (*chimera_vfs_smb_open_cb_t)(
    void *smb_open_file,
    void *private_data);

SYMBOL_EXPORT void
chimera_vfs_claim_foreach_smb_open(
    struct chimera_vfs_file_state *file,
    chimera_vfs_smb_open_cb_t      cb,
    void                          *private_data);

/* -------------------------------------------------------------------- */
/* Claim constructors — the admission mask table                        */
/* -------------------------------------------------------------------- */

/* Consumers build claims ONLY through these; each stamps the construct that
* drives the deny/MAND/revocability derivation in vfs_claim.c.  Bits use
* the CHIMERA_CLAIM_* vocabulary (data R/W/D; cache CR/CW/H; lock LR/LW). */

/* SMB share reservation: access ⊆ R|W|D, deny ⊆ R|W|D.  A zero/zero pair
 * builds the inert attribute-only registration (query-visible, conflicts
 * with nothing). */
SYMBOL_EXPORT void
chimera_vfs_claim_init_smb_open(
    struct chimera_vfs_claim         *claim,
    uint8_t                           access,
    uint8_t                           deny,
    const struct chimera_claim_owner *owner);

/* NFSv4 OPEN share/deny: access ⊆ R|W, deny ⊆ R|W. */
SYMBOL_EXPORT void
chimera_vfs_claim_init_nfs4_open(
    struct chimera_vfs_claim         *claim,
    uint8_t                           access,
    uint8_t                           deny,
    const struct chimera_claim_owner *owner);

/* SMB2 RqLs lease: used ⊆ CR|CW|H (owner->key carries the LeaseKey). */
SYMBOL_EXPORT void
chimera_vfs_claim_init_rqls(
    struct chimera_vfs_claim         *claim,
    uint8_t                           used,
    const struct chimera_claim_owner *owner);

/* Legacy oplock at LEVEL_II (CR), EXCLUSIVE (CR|CW), or BATCH (CR|CW|H) —
 * the construct is derived from `used`. */
SYMBOL_EXPORT void
chimera_vfs_claim_init_oplock(
    struct chimera_vfs_claim         *claim,
    uint8_t                           used,
    const struct chimera_claim_owner *owner);

/* SMB3 directory lease: used ⊆ CR|H. */
SYMBOL_EXPORT void
chimera_vfs_claim_init_dir_lease(
    struct chimera_vfs_claim         *claim,
    uint8_t                           used,
    const struct chimera_claim_owner *owner);

/* NFSv4 delegation.  A read delegation carries R|CR; a write delegation
 * R|W|CR|CW (delegations perform real I/O under their stateids, which is
 * also what makes deny-read opens conflict with them). */
SYMBOL_EXPORT void
chimera_vfs_claim_init_delegation(
    struct chimera_vfs_claim         *claim,
    bool                              write,
    const struct chimera_claim_owner *owner);

/* Byte-range lock.  smb selects the mandatory (LOCK_SMB) construct; the
* owner's key should carry the open's grant LeaseKey when it holds one so
* the fresh-cache denial self-exempts at KEY (brl2 across two opens). */
/* FUSE kernel read-cache grant (one per mount+file; owner.client_key =
 * mount identity): DELEG_R-shaped rows and awaited-class breaks, but
 * sweep-revocable at the break deadline (the liveness backstop). */
SYMBOL_EXPORT void
chimera_vfs_claim_init_fuse_grant(
    struct chimera_vfs_claim         *claim,
    const struct chimera_claim_owner *owner);

SYMBOL_EXPORT void
chimera_vfs_claim_init_range(
    struct chimera_vfs_claim         *claim,
    bool                              exclusive,
    bool                              smb,
    uint64_t                          offset,
    uint64_t                          length,
    const struct chimera_claim_owner *owner);

/* Transient share-mode probe: an ACCESS-class claim that asks for `access`
 * and denies `deny`, inserted only for the length of one admission check
 * (the SMB rename dp_probe: used W, deny D). */
SYMBOL_EXPORT void
chimera_vfs_claim_init_share_probe(
    struct chimera_vfs_claim         *claim,
    uint8_t                           access,
    uint8_t                           deny,
    const struct chimera_claim_owner *owner);

/* -------------------------------------------------------------------- */
/* Acquire / release / test (single entrance)                           */
/* -------------------------------------------------------------------- */

/* Synchronous acquire: admit-or-break-or-deny, no ticket.  On GRANTED the
 * claim is inserted (ownership with the core until release).  On BREAKING
 * the recalls have been started; the caller retries (or uses the ticketed
 * form).  conflict_out (optional) is filled BY VALUE. */
SYMBOL_EXPORT enum chimera_vfs_claim_result
chimera_vfs_claim_try_acquire(
    struct chimera_vfs_state          *state,
    struct chimera_vfs_file_state     *file,
    struct chimera_vfs_claim          *claim,
    struct chimera_vfs_claim_conflict *conflict_out);

/* Ticketed acquire.  wait queues on BREAKING; wait_hard (lock claims)
 * additionally queues on hard DENIED.  blocked_cb (may be NULL) fires
 * exactly once, synchronously, iff the ticket queued.
 *
 * `thread` (may be NULL) enables backend RANGE projection on CAP_LEASE
 * files: a locally-granted byte-range lock is confirmed with the backend
 * BEFORE the callback fires GRANTED (optimistic local insert, rollback and
 * DENIED on backend refusal).  NULL skips projection (tests, callers with
 * no dispatch context); AGGREGATE projection is unaffected (it rides the
 * service thread). */
SYMBOL_EXPORT void
chimera_vfs_claim_acquire(
    struct chimera_vfs_thread          *thread,
    struct chimera_vfs_state           *state,
    struct chimera_vfs_file_state      *file,
    struct chimera_vfs_claim           *claim,
    struct chimera_vfs_pending_acquire *ticket,
    bool                                wait,
    bool                                wait_hard,
    chimera_vfs_claim_acquire_cb_t      cb,
    chimera_vfs_claim_blocked_cb_t      blocked_cb,
    void                               *private_data);

/* Confirm a range claim the core already holds with the backend, in place: it
 * is neither released nor admitted again, so no waiter can take its bytes
 * meanwhile.  cb fires once, GRANTED (claim->backend_token set) or DENIED.  A
 * refusal leaves the claim linked, without a token: the bytes stay held on
 * this node, and what covers them at the backend is the caller's business.
 * The ticket is the caller's and must stay valid until cb fires. */
SYMBOL_EXPORT void
chimera_vfs_claim_project_held(
    struct chimera_vfs_thread          *thread,
    struct chimera_vfs_state           *state,
    struct chimera_vfs_file_state      *file,
    struct chimera_vfs_claim           *claim,
    struct chimera_vfs_pending_acquire *ticket,
    chimera_vfs_claim_acquire_cb_t      cb,
    void                               *private_data);

/* Always synchronous; pumps waiters.  Callers may free the embedding
 * struct immediately after. */
SYMBOL_EXPORT void
chimera_vfs_claim_release_ranged(
    struct chimera_vfs_thread     *thread,
    struct chimera_vfs_state      *state,
    struct chimera_vfs_file_state *file,
    struct chimera_vfs_claim      *claim);

/* Release a claim of any kind, with the backend release of its token and of
 * its share record counted against `wait` (which may be NULL).  Returns true
 * when a release was queued: the caller's wait is then held until the backend
 * has first answered it, whether or not that attempt succeeded.  Returns false
 * when the claim held no backend record, and nothing was queued. */
SYMBOL_EXPORT bool
chimera_vfs_claim_release_ranged_wait(
    struct chimera_vfs_state        *state,
    struct chimera_vfs_file_state   *file,
    struct chimera_vfs_claim        *claim,
    struct chimera_vfs_release_wait *wait);

/* chimera_vfs_release_wait: arm takes the owner's reference, disarm drops
 * it.  Disarm fires `done` if no releases remain outstanding. */
SYMBOL_EXPORT void
chimera_vfs_release_wait_arm(
    struct chimera_vfs_release_wait *wait,
    void (                          *done )(void *private_data),
    void                            *private_data);

SYMBOL_EXPORT void
chimera_vfs_release_wait_disarm(
    struct chimera_vfs_release_wait *wait);

/* A reference of its own, for releases to be queued later on any thread.  The
 * caller holds one already.  Put drops it, and fires `done` if it was the
 * last. */
SYMBOL_EXPORT void
chimera_vfs_release_wait_hold(
    struct chimera_vfs_release_wait *wait);

SYMBOL_EXPORT void
chimera_vfs_release_wait_put(
    struct chimera_vfs_release_wait *wait);

/* True when only the owner's reference is left: nothing was queued, or the
* backend has answered all of it.  Nobody else touches `wait` then, and `done`
* has not fired.  Only the owner may ask, once it has queued everything. */
SYMBOL_EXPORT bool
chimera_vfs_release_wait_idle(
    struct chimera_vfs_release_wait *wait);

SYMBOL_EXPORT void
chimera_vfs_claim_release(
    struct chimera_vfs_state      *state,
    struct chimera_vfs_file_state *file,
    struct chimera_vfs_claim      *claim);

/* Release without waking waiters -- the claim counterpart of
 * chimera_vfs_claim_grant_release(pump=false), for teardown where a woken
 * waiter would complete against a connection that is already gone.  The
 * claim is still unlinked, so the embedding struct may be freed after. */
SYMBOL_EXPORT void
chimera_vfs_claim_release_nopump(
    struct chimera_vfs_state      *state,
    struct chimera_vfs_file_state *file,
    struct chimera_vfs_claim      *claim);

/* Release a claim at server shutdown.  A claim of a claim session
 * (owner.session_id or record_session_id != 0) on a module with CHIMERA_VFS_CAP_CLAIM_SESSION is
 * only dropped from this process: the claim is unlinked and its backend
 * token forgotten, and the module is not told, so it can keep the range for
 * the client to reclaim after the restart.  Returns true then.  Any other
 * claim is released as chimera_vfs_claim_release does, and false is returned.
 * Waiters are not woken: at shutdown they would complete against a connection
 * that is already gone. */
SYMBOL_EXPORT bool
chimera_vfs_claim_release_keep(
    struct chimera_vfs_thread     *thread,
    struct chimera_vfs_state      *state,
    struct chimera_vfs_file_state *file,
    struct chimera_vfs_claim      *claim);

/* Release an open's ACCESS claim and its reference to a cache grant under
 * the same file lock, then pump waiters. The optional grant must belong to
 * file; the caller must detach its protocol member before calling. A shared
 * grant remains until its final reference is dropped. */
SYMBOL_EXPORT void
chimera_vfs_claim_release_open(
    struct chimera_vfs_state       *state,
    struct chimera_vfs_file_state  *file,
    struct chimera_vfs_claim       *claim,
    struct chimera_vfs_claim_grant *grant);

/* Release an SMB open's share claim, as chimera_vfs_claim_release_open does
 * (grant may be NULL; pump = false leaves waiters asleep, for shutdown).
 *
 * If this leaves the file without a holder and a delete is owed on it
 * (chimera_vfs_state_delete_post), the record is detached under the same lock
 * hold as the claim and returned.  The caller then owns it: it removes the
 * name, calls chimera_vfs_state_clear_delete_pending whatever the outcome, and
 * frees the record.  The file stays delete-pending until then.  Returns NULL
 * when nothing is owed by this caller. */
SYMBOL_EXPORT struct chimera_vfs_delete_record *
chimera_vfs_claim_release_smb_open(
    struct chimera_vfs_state       *state,
    struct chimera_vfs_file_state  *file,
    struct chimera_vfs_claim       *claim,
    struct chimera_vfs_claim_grant *grant,
    bool                            pump);

/* Shrink an inserted ACCESS claim's masks in place (truncating-open W drop,
 * OPEN_DOWNGRADE).  Never conflicts; pumps waiters. */
SYMBOL_EXPORT void
chimera_vfs_claim_shrink(
    struct chimera_vfs_file_state *file,
    struct chimera_vfs_claim      *claim,
    uint8_t                        new_used,
    uint8_t                        new_denied);

/* As chimera_vfs_claim_shrink, with the change of the claim's share record
 * counted against `wait` (which may be NULL) until the backend has answered
 * it.  Nothing is counted when the claim has no share record. */
SYMBOL_EXPORT void
chimera_vfs_claim_shrink_wait(
    struct chimera_vfs_file_state   *file,
    struct chimera_vfs_claim        *claim,
    uint8_t                          new_used,
    uint8_t                          new_denied,
    struct chimera_vfs_release_wait *wait);

/* An open that is upgraded in place gains access bits its claim does not
 * carry (the claim keeps what admission saw).  Record `bits` (R and W only,
 * and only those the claim does not already hold) for the backend token target
 * and nothing else: admission, conflict tests and every other protocol still
 * see the claim as it was.  Does nothing when the claim is no longer linked to
 * `file` or has been revoked.  Re-evaluates the token when a bit was added; it
 * wakes no waiter, since nothing a waiter tests has changed.  The next shrink
 * of the claim drops the extra bits. */
SYMBOL_EXPORT void
chimera_vfs_claim_token_widen(
    struct chimera_vfs_file_state *file,
    struct chimera_vfs_claim      *claim,
    uint8_t                        bits);

/* Does `owner` hold a range claim other than `except` overlapping
 * [offset, offset+length) on this file?  A cheap membership test, not an
 * arbitration: callers use it to skip work they would otherwise pay for
 * unconditionally -- a POSIX close has to release the process's locks on
 * the file, and a re-lock has to replace the owner's older coverage, but
 * neither should pay for the release machinery when there is nothing to
 * release. */
SYMBOL_EXPORT bool
chimera_vfs_claim_range_owner_holds(
    struct chimera_vfs_file_state    *file,
    const struct chimera_claim_owner *owner,
    const struct chimera_vfs_claim   *except,
    uint64_t                          offset,
    uint64_t                          length);

/* Pure probe (LOCKT / NLM TEST / F_GETLK / FAIL_IMMEDIATELY pre-check). */
SYMBOL_EXPORT enum chimera_vfs_claim_result
chimera_vfs_claim_test(
    struct chimera_vfs_file_state     *file,
    const struct chimera_vfs_claim    *probe,
    struct chimera_vfs_claim_conflict *conflict_out);

/* Exactly-once cancel of a ticket whose acquire has not completed.  Never
 * blocks, and never re-enters the caller: safe to call with the caller's
 * own state lock held.
 *
 *   true  -- WE own the ticket.  The acquire callback will NEVER be
 *            invoked; the optimistic local grant has been rolled back and
 *            the caller may free the ticket's containing memory.
 *   false -- the acquire CALLBACK owns the completion.  It is running, or
 *            about to run, on this or another thread, so the caller must
 *            neither free what the callback uses nor assume the callback's
 *            side effects are visible yet: arbitrate with the callback
 *            through the caller's own lock (both sides take it), never by
 *            waiting here.
 *
 * A ticket stops being claimable once its backend confirm is DISPATCHED.
 * It cannot be taken back at that point: the claim is caller-owned, so the
 * local rollback has to happen before this returns, while the backend
 * record can only be dropped once the confirm completes -- and in that gap
 * a new acquire of the same range would be granted locally and then
 * refused by an arbiter still holding the old record. */
SYMBOL_EXPORT bool
chimera_vfs_claim_cancel(
    struct chimera_vfs_state           *state,
    struct chimera_vfs_pending_acquire *ticket);

/* Atomic same-owner REPLACE carve for POSIX-geometry range sets: remove the
 * owner's coverage of [offset, offset+length).  v1 is carve-only —
 * new_mask MUST be 0 (aborts otherwise); the replacement extent, when any,
 * is the caller's subsequent acquire.  The core consumes fresh claim
 * structs from `spare` (caller-provided, n_spare of them: a claim that
 * straddles both edges of the range needs two) for split remainders and
 * hands released fragments back via the release callback.  Used by the
 * POSIX client (and later NFSv4 LOCKU); SMB stays exact-stack.
 *
 * `except`, when non-NULL, is left alone: it is how a re-lock expresses
 * POSIX's replace rule, having already inserted the new claim, without
 * carving the very claim it just took. */
SYMBOL_EXPORT void
chimera_vfs_claim_range_replace(
    struct chimera_vfs_state         *state,
    struct chimera_vfs_file_state    *file,
    const struct chimera_claim_owner *owner,
    const struct chimera_vfs_claim   *except,
    uint64_t                          offset,
    uint64_t                          length,
    uint8_t                           new_mask,
    struct chimera_vfs_claim        **spare,
    int                               n_spare,
    int                              *spare_used,
    void (                           *released_cb )(
        struct chimera_vfs_claim *claim,
        void                     *arg),
    void                             *released_arg);

/* The same carve without waking waiters afterwards.  The pump at the end of
 * chimera_vfs_claim_range_replace completes waiters inline, and a completed
 * waiter may carve the same owner again before the caller has recorded the
 * remainders this carve handed it; a caller that keeps its own record of
 * the owner's claims (NLM's per-client lock list) records them first and
 * then pumps with chimera_vfs_claim_pump. */
SYMBOL_EXPORT void
chimera_vfs_claim_range_replace_nopump(
    struct chimera_vfs_state         *state,
    struct chimera_vfs_file_state    *file,
    const struct chimera_claim_owner *owner,
    const struct chimera_vfs_claim   *except,
    uint64_t                          offset,
    uint64_t                          length,
    uint8_t                           new_mask,
    struct chimera_vfs_claim        **spare,
    int                               n_spare,
    int                              *spare_used,
    void (                           *released_cb )(
        struct chimera_vfs_claim *claim,
        void                     *arg),
    void                             *released_arg);

/* Wake what a preceding _nopump mutation left waiting: grant queued
 * acquires the file now admits, resume parked I/O, and re-evaluate the
 * backend cover.  Takes no lock the caller could hold; waiter callbacks run
 * inline on this thread. */
SYMBOL_EXPORT void
chimera_vfs_claim_pump(
    struct chimera_vfs_state      *state,
    struct chimera_vfs_file_state *file);

/* -------------------------------------------------------------------- */
/* Cache grants                                                         */
/* -------------------------------------------------------------------- */

/* Grant acquisition flavors. */
enum chimera_vfs_claim_grant_flavor {
    CHIMERA_CLAIM_GRANT_EXACT = 0,     /* try the requested mode as-is      */
    CHIMERA_CLAIM_GRANT_BREAK_NONE,    /* decline instead of breaking       */
};

/* Coalesce-or-create.  The core allocates and frees grants; the claim
 * template supplies construct/owner/used and the break/alive/revoked
 * callbacks.  is_v2 selects epoch semantics.  R31's four sub-rules
 * (strict-superset upgrade; never mid-break + BREAK_IN_PROGRESS re-open;
 * ACKED-at-0 / dir re-arm with epoch bump; rescue only at refcount-1 +
 * sole cache) are implemented here verbatim.
 *
 * member_seed (optional): stored as a FRESH grant's members head BEFORE the
 * embedded claim is inserted, so a break callback can never observe a
 * memberless mid-insert grant (the old pre-registered-member discipline).
 * The seed must be walk-ready: its protocol next-link NULL, its state
 * consistent for a break callback's live-member scan.  *member_seeded (may
 * be NULL) reports whether the seed was consumed — false on a coalesce hit
 * or a racing-create collapse, where the caller registers its member on the
 * returned grant itself. */
SYMBOL_EXPORT enum chimera_vfs_claim_result
chimera_vfs_claim_grant_acquire(
    struct chimera_vfs_state           *state,
    struct chimera_vfs_file_state      *file,
    const struct chimera_vfs_claim     *template_claim,
    int                                 upgrade_ok,
    uint8_t                             is_v2,
    enum chimera_vfs_claim_grant_flavor flavor,
    void                               *member_seed,
    bool                               *member_seeded,
    struct chimera_vfs_claim_grant    **grant_out,
    struct chimera_vfs_claim_conflict  *conflict_out);

/* Coalesce-only: returns an existing same-owner / same-LeaseKey grant with
 * its refcount bumped (upgrading per R31 when upgrade_ok), or NULL. */
SYMBOL_EXPORT struct chimera_vfs_claim_grant *
chimera_vfs_claim_grant_coalesce(
    struct chimera_vfs_file_state    *file,
    const struct chimera_claim_owner *owner,
    uint8_t                           want,
    int                               upgrade_ok);

/* Deferred-open rescue upgrade (refcount-1 + IDLE + sole cache claim). */
SYMBOL_EXPORT uint8_t
chimera_vfs_claim_grant_try_upgrade(
    struct chimera_vfs_file_state  *file,
    struct chimera_vfs_claim_grant *grant,
    uint8_t                         want_used);

/* Cap a requested cache mode to the largest subset grantable without
 * breaking another owner (MS-SMB2 3.3.5.9 "granting never breaks"); steps
 * W then H toward the CR floor.  strict returns 0 when even CR conflicts
 * (oplock-transparent stat-opens). */
SYMBOL_EXPORT uint8_t
chimera_vfs_claim_grant_cap_mode(
    struct chimera_vfs_file_state  *file,
    const struct chimera_vfs_claim *template_claim,
    bool                            strict);

SYMBOL_EXPORT void
chimera_vfs_claim_grant_release(
    struct chimera_vfs_state       *state,
    struct chimera_vfs_claim_grant *grant,
    bool                            pump);

/* Same-client cache queries used by the SMB create path's grant-capping
 * policy (the sole-opener rule lives HERE, not in the admission masks). */
SYMBOL_EXPORT bool
chimera_vfs_claim_client_holds_handle_cache(
    struct chimera_vfs_file_state *file,
    uint64_t                       client_key);

SYMBOL_EXPORT bool
chimera_vfs_claim_client_holds_cache(
    struct chimera_vfs_file_state *file,
    uint64_t                       client_key);

/* -------------------------------------------------------------------- */
/* Break machinery                                                      */
/* -------------------------------------------------------------------- */

SYMBOL_EXPORT void
chimera_vfs_claim_ack(
    struct chimera_vfs_claim *claim,
    uint8_t                   resulting_used);

/* Revoke `claim` with the caller already holding file->lock, handing back the
 * revoked callback instead of firing it.
 *
 * An acquirer only ever borrows a conflicting claim: ACCESS and RANGE claims
 * carry no refcount (their `grant` is NULL), so the lock admission found the
 * conflict under is the only thing keeping it alive.  A caller that drops the
 * lock and then revokes races the holder's owner tearing it down -- the NFSv4
 * lease sweeper frees a lock-owner's range leases outright -- so the mutation
 * has to happen while the lock is still held.  Fire the returned callback
 * after unlocking; it must not dereference the claim, which may be gone by
 * then (all implementations take their state from cb_private).
 *
 * *out_cb is set only when this call is what newly revoked the claim.  The
 * caller owns the post-revoke pumps that chimera_vfs_claim_revoke() does. */
SYMBOL_EXPORT void
chimera_vfs_claim_revoke_locked(
    struct chimera_vfs_file_state  *file,
    struct chimera_vfs_claim       *claim,
    chimera_vfs_claim_revoked_cb_t *out_cb,
    void                          **out_private);

SYMBOL_EXPORT void
chimera_vfs_claim_revoke(
    struct chimera_vfs_claim *claim);

/* True when the backend started the break of `claim`, the claim is still
 * breaking, and the break deadline has passed.  Reads claim fields without a
 * lock and takes none: the caller holds a reference that keeps the claim
 * alive, and a stale answer is corrected by revoke_if_expired. */
SYMBOL_EXPORT bool
chimera_vfs_claim_recall_expired(
    const struct chimera_vfs_state *state,
    const struct chimera_vfs_claim *claim);

/* What a backend recall found on a file: the two halves of
 * chimera_vfs_claim_trigger_backend_recall.  The pick runs under file->lock and
 * pins the claim's owner; the delivery runs with no lock held and breaks or
 * revokes it, then gives the pin back.  A claim released between the two is not
 * broken.  They are separate so that window can be driven in a test. */
struct chimera_vfs_claim_recall {
    struct chimera_vfs_claim       *victim;
    struct chimera_vfs_claim_grant *pin;
    chimera_vfs_claim_revoked_cb_t  revoked_cb;
    void                           *cb_private;
    uint32_t                        deadline_ms;
    bool                            revoked;
    bool                            do_break;
    bool                            held;
};

/* Mark a linked cache claim as recalled by the backend with no notification
 * sent: the claim holder is told by other means (the recall flag of the
 * delegation it is handed).  An idle claim starts its break and its revoke clock
 * now.  A claim that is already breaking keeps its deadline and is only marked
 * as a backend recall.  The clock counts from the close of the grace window when
 * that is later.  A claim in any other break state is left alone. */
SYMBOL_EXPORT void
chimera_vfs_claim_recall_arm(
    struct chimera_vfs_file_state *file,
    struct chimera_vfs_claim      *claim);

SYMBOL_EXPORT void
chimera_vfs_claim_recall_pick(
    struct chimera_vfs_state        *state,
    struct chimera_vfs_file_state   *file,
    uint64_t                         token,
    uint64_t                         received_ticks,
    struct chimera_vfs_claim_recall *out);

SYMBOL_EXPORT void
chimera_vfs_claim_recall_deliver(
    struct chimera_vfs_state              *state,
    struct chimera_vfs_file_state         *file,
    const struct chimera_vfs_claim_recall *pick);

/* Revoke `claim` when its recall is still expired once file->lock is held.
 * Returns true when this call revoked it.  Idempotent: a claim that is already
 * revoked, released or no longer expired returns false and changes nothing.
 * The caller holds a reference that keeps the claim alive.  Runs revoked_cb and
 * pumps after the lock is dropped, as chimera_vfs_claim_revoke does. */
SYMBOL_EXPORT bool
chimera_vfs_claim_revoke_if_expired(
    struct chimera_vfs_state *state,
    struct chimera_vfs_claim *claim);

/* Durable park/unpark: masks the claim's advertised H and H denial while
 * parked (R48).  Takes file->lock; use the _locked form from a context that
 * already holds it (e.g. a grant member walk). */
SYMBOL_EXPORT void
chimera_vfs_claim_park(
    struct chimera_vfs_claim *claim,
    bool                      parked);

static inline void
chimera_vfs_claim_park_locked(
    struct chimera_vfs_claim *claim,
    bool                      parked)
{
    claim->parked = parked ? 1 : 0;
} /* chimera_vfs_claim_park_locked */

/* True while an ack-required break by another grant is outstanding (the
 * conflicting-CREATE park predicate, R39). */
SYMBOL_EXPORT bool
chimera_vfs_claim_ack_pending(
    struct chimera_vfs_state             *state,
    const uint8_t                        *fh,
    uint8_t                               fh_len,
    uint64_t                              fh_hash,
    const struct chimera_vfs_claim_grant *except);

/* Notified-edge machinery (R40): true while a begun break's notification
 * has not yet been sent; mark it sent by lease key. */
SYMBOL_EXPORT bool
chimera_vfs_claim_break_pending_notify(
    struct chimera_vfs_state *state,
    const uint8_t            *fh,
    uint8_t                   fh_len,
    uint64_t                  fh_hash);

SYMBOL_EXPORT void
chimera_vfs_claim_mark_break_notified(
    struct chimera_vfs_state *state,
    const uint8_t            *fh,
    uint8_t                   fh_len,
    uint64_t                  fh_hash,
    const uint8_t            *lease_key,
    uint64_t                  client_key);

/* Register/retire a protocol request that is holding its reply until a break on
 * this file settles (see chimera_vfs_file_state::break_waiters).  Add on park,
 * remove on resume or park-deadline -- exactly once each. */
SYMBOL_EXPORT void
chimera_vfs_claim_break_waiter_add(
    struct chimera_vfs_state *state,
    const uint8_t            *fh,
    uint8_t                   fh_len,
    uint64_t                  fh_hash);

SYMBOL_EXPORT void
chimera_vfs_claim_break_waiter_remove(
    struct chimera_vfs_state *state,
    const uint8_t            *fh,
    uint8_t                   fh_len,
    uint64_t                  fh_hash);

/* Is anyone holding a reply on a break on this file? */
SYMBOL_EXPORT bool
chimera_vfs_claim_has_break_waiter(
    struct chimera_vfs_state *state,
    const uint8_t            *fh,
    uint8_t                   fh_len,
    uint64_t                  fh_hash);

/* Revoke every mid-break cache claim except `except` (parked-open deadline
 * expiry). */
SYMBOL_EXPORT void
chimera_vfs_claim_revoke_breaks(
    struct chimera_vfs_state             *state,
    const uint8_t                        *fh,
    uint8_t                               fh_len,
    uint64_t                              fh_hash,
    const struct chimera_vfs_claim_grant *except);

/* -------------------------------------------------------------------- */
/* Trigger engine (Table 2)                                             */
/* -------------------------------------------------------------------- */

/* Fire a non-parking invalidation trigger.  `retain` applies to the rows
 * that take a caller floor (OPEN_H/OPEN_H_FORCE/OPEN_W/NS_UNLINK); other
 * rows fix their own.  actor may be NULL for a leaseless mutator (breaks
 * every eligible holder). */
SYMBOL_EXPORT void
chimera_vfs_claim_invalidate(
    struct chimera_vfs_state         *state,
    const uint8_t                    *fh,
    uint8_t                           fh_len,
    uint64_t                          fh_hash,
    enum chimera_claim_trigger        trigger,
    const struct chimera_claim_actor *actor,
    uint8_t                           retain);

/* NS_FULL as a synchronous query: kick the full recall and report whether
 * any holder still blocks (NFSv4 REMOVE/RENAME's NFS4ERR_DELAY loop). */
SYMBOL_EXPORT bool
chimera_vfs_claim_break_caching(
    struct chimera_vfs_state *state,
    const uint8_t            *fh,
    uint8_t                   fh_len,
    uint64_t                  fh_hash);

/* -------------------------------------------------------------------- */
/* I/O path                                                             */
/* -------------------------------------------------------------------- */

/* Mediate `request` through the claim layer then invoke next(request).
 * A NULL actor means the implicit INTERNAL claim mediates; an actor with a
 * real owner self-exempts its own cache and fires WRITE invalidation for
 * writes (R61). */
SYMBOL_EXPORT void
chimera_vfs_io_claim_acquire(
    struct chimera_vfs_request       *request,
    const struct chimera_claim_actor *actor,
    void (                           *next )(
        struct chimera_vfs_request *request));

SYMBOL_EXPORT void
chimera_vfs_io_claim_release(
    struct chimera_vfs_request *request);

SYMBOL_EXPORT void
chimera_vfs_state_io_resume(
    struct chimera_vfs_request *request);

/* Parking namespace recalls (unchanged shape from the old core). */
SYMBOL_EXPORT void
chimera_vfs_io_recall(
    struct chimera_vfs_request *request,
    const uint8_t              *fh,
    uint8_t                     fh_len,
    uint64_t                    fh_hash,
    int                         flush_only,
    void (                     *next )(
        struct chimera_vfs_request *request));

SYMBOL_EXPORT void
chimera_vfs_io_recall_single(
    struct chimera_vfs_request *request,
    const uint8_t              *fh,
    uint8_t                     fh_len,
    uint64_t                    fh_hash,
    uint8_t                     retain,
    void (                     *next )(
        struct chimera_vfs_request *request));

#define CHIMERA_VFS_COVER_UNBOUNDED UINT32_MAX /* bound_ms of a wait that never gives up */
#define CHIMERA_VFS_COVER_BOUND_MS  1000       /* the one finite bound, in milliseconds */

/* Take `need` into the node's token for the duration of one operation, then
 * call `next`; chimera_vfs_io_cover_release gives it up again. */
SYMBOL_EXPORT void
chimera_vfs_io_cover_acquire(
    struct chimera_vfs_request *request,
    const uint8_t              *fh,
    int                         fh_len,
    uint64_t                    fh_hash,
    uint8_t                     need,
    bool                        hold,
    uint32_t                    bound_ms,
    void (                     *next )(
        struct chimera_vfs_request *request));

SYMBOL_EXPORT void
chimera_vfs_io_cover_release(
    struct chimera_vfs_request *request);

/* result: CHIMERA_VFS_OK when the token covers `need` (or there is no token),
 * CHIMERA_VFS_ERETRY when the bound passed first, CHIMERA_VFS_EACCES when the
 * backend refused the bits.  Runs on the thread that started the wait. */
typedef void (*chimera_vfs_cover_wait_cb)(
    enum chimera_vfs_error result,
    void                  *private_data);

/* For a caller that has no VFS request.  Calls cb inline, before returning,
 * when chimera_vfs_backend_has_token is false.  The wait takes nothing: no
 * cover is held when cb runs.  The cred pointer must outlive the wait. */
SYMBOL_EXPORT void
chimera_vfs_cover_wait(
    struct chimera_vfs_thread     *thread,
    const struct chimera_vfs_cred *cred,
    const uint8_t                 *fh,
    int                            fh_len,
    uint64_t                       fh_hash,
    uint8_t                        need,
    uint32_t                       bound_ms,
    chimera_vfs_cover_wait_cb      cb,
    void                          *private_data);

/* For a caller that already holds the file state (the range paths): the same
 * wait without the backend gate.  No file->lock held on entry. */
SYMBOL_EXPORT void
chimera_vfs_cover_wait_for_claim(
    struct chimera_vfs_thread     *thread,
    struct chimera_vfs_file_state *file,
    uint8_t                        need,
    uint32_t                       bound_ms,
    chimera_vfs_cover_wait_cb      cb,
    void                          *private_data);

/* Mandatory-lock I/O predicate (SMB data path only; inline local bool).
 * Zero-length reads are exempt before the walk.  MAND rows are stamped on
 * every range lock regardless of protocol: shared denies W globally (its
 * own owner included), exclusive denies R|W exempting its own actor. */
SYMBOL_EXPORT bool
chimera_vfs_claim_io_denied(
    struct chimera_vfs_state         *state,
    const uint8_t                    *fh,
    uint8_t                           fh_len,
    uint64_t                          fh_hash,
    uint64_t                          offset,
    uint64_t                          length,
    bool                              is_write,
    const struct chimera_claim_actor *actor);

/* Idle reaper (100ms sweep from the close thread; virtual-clock driven). */
SYMBOL_EXPORT void
chimera_vfs_state_reap_idle(
    struct chimera_vfs_state *state,
    uint64_t                  idle_ms);

/* -------------------------------------------------------------------- */
/* Backend lease projection (CHIMERA_VFS_CAP_CLAIM_AGGREGATE)                     */
/* -------------------------------------------------------------------- */

/* True when any registered module declares CHIMERA_VFS_CAP_CLAIM_AGGREGATE, i.e. a
 * claim could have to be confirmed with a backend.  Resolved lazily on
 * first use (modules register after the service attaches) and safe to call
 * from any thread.  Callers outside the VFS threads use this to decide
 * whether an acquire has to marshal onto a VFS thread at all: with no such
 * module every projection hook is a no-op, so nothing is gained by it. */
SYMBOL_EXPORT bool
chimera_vfs_claim_backend_capable(
    struct chimera_vfs_state *state);

/* The same question for byte ranges: is any registered module a RANGE
 * arbiter?  Callers outside the VFS threads use this to decide whether a
 * lock acquire has to marshal onto a VFS thread at all. */
SYMBOL_EXPORT bool
chimera_vfs_claim_backend_range_capable(
    struct chimera_vfs_state *state);

/* The same question for per-session range claims: does any registered module
 * declare CHIMERA_VFS_CAP_CLAIM_SESSION?  The probe is global: it is true when
 * any module declares the bit, not when the module serving a given file does,
 * so a session end must still be routed by the file's own module.  The bit is
 * only meaningful together with CHIMERA_VFS_CAP_CLAIM_RANGE. */
SYMBOL_EXPORT bool
chimera_vfs_claim_backend_session_capable(
    struct chimera_vfs_state *state);

/* A claim session ended while the server keeps running.  Queues one
 * CLAIM_SESSION_END, for each module with CHIMERA_VFS_CAP_CLAIM_SESSION, on
 * the ordered work list; it is dispatched in queue order, after the items
 * queued before it.  That is a dispatch order only: a release for the
 * session can still reach a module after the session end (a synchronous
 * flush of releases bypasses the list, and delegation threads can reorder
 * dispatched requests), so a module must tolerate a late release.  Ignored
 * when session_id is 0 or no module has the capability. */
SYMBOL_EXPORT void
chimera_vfs_claim_backend_session_end(
    struct chimera_vfs_state *state,
    uint64_t                  session_id);

/* A claim session finished reclaiming while the server keeps running.  Queues
 * one CLAIM_RECLAIM_DONE for each module with CHIMERA_VFS_CAP_CLAIM_SESSION, on
 * the ordered work list, with the same ordering rules as the session end.
 * Idempotent for the module.  Ignored when session_id is 0 or no module has the
 * capability. */
SYMBOL_EXPORT void
chimera_vfs_claim_backend_reclaim_done(
    struct chimera_vfs_state *state,
    uint64_t                  session_id);

/* How the backend behind a file treats cache claims (delegations, leases).
 * LOCAL: chimera decides alone, optionally projecting the token (today).
 * RECORD: a cache claim is also confirmed by the backend as a record, after
 * the token covers its data bits.  NONE: the backend is a shared store that
 * does not arbitrate, so no cache claim may be granted.  Resolved once per
 * file and cached.  Callable from any thread. */
/* After the backend answers "waiting" for some token bits, the file leaves
 * them out of what it asks for for this long. */
#define CHIMERA_VFS_BL_WAIT_GATE_MS 200

/* How long a refused or failed backend ask is remembered: for this long the
 * refused bits are answered to every waiter without asking the backend again.
 * After it the bits are asked for again by the next waiter. */
#define CHIMERA_VFS_BL_REFUSED_MS   1000

enum chimera_vfs_cache_mode {
    CHIMERA_VFS_CACHE_LOCAL = 0,
    CHIMERA_VFS_CACHE_RECORD,
    CHIMERA_VFS_CACHE_NONE,
};

/* True when the module serving this handle keeps the token and also records
 * cache claims (both CHIMERA_VFS_CAP_CLAIM_AGGREGATE and CLAIM_RECORD).  Only
 * such a module needs a metadata operation to take the token first; a module
 * with the aggregate capability alone arbitrates for itself and pays
 * nothing.  An unresolved module answers false.  Never reads per-file state. */
SYMBOL_EXPORT bool
chimera_vfs_backend_has_token(
    struct chimera_vfs_thread *thread,
    const void                *fh,
    int                        fh_len);

SYMBOL_EXPORT enum chimera_vfs_cache_mode
chimera_vfs_claim_cache_mode(
    struct chimera_vfs_thread     *thread,
    struct chimera_vfs_file_state *file);

SYMBOL_EXPORT void
chimera_vfs_claim_set_session_keep_ms(
    struct chimera_vfs_state *state,
    uint32_t                  keep_ms);

/* A protocol layer may declare a window in which the revoke clock of a backend
 * recall is held: while it is open a recall the holder has not answered is not
 * revoked, and when it closes the holder gets the recall's own span again,
 * counted from the close, if the recall began before it.  Opening is a flag;
 * closing records the time.  Takes no lock. */
SYMBOL_EXPORT void
chimera_vfs_claim_set_grace(
    struct chimera_vfs_state *state,
    bool                      open);

/* Attach the projection service (called once from the close-thread setup):
 * scans the registered modules for CAP_LEASE, mints the node owner, and
 * records the service thread + doorbell.  Absent a CAP_LEASE module every
 * projection hook is a no-op. */
SYMBOL_EXPORT void
chimera_vfs_claim_backend_attach(
    struct chimera_vfs_state  *state,
    struct chimera_vfs        *vfs,
    struct chimera_vfs_thread *service_thread,
    struct evpl_doorbell      *service_doorbell);

/* Detach the service doorbell (called by the service thread before it
* destroys the doorbell): late posts from teardown traffic on other threads
* then enqueue without ringing instead of ringing a closed eventfd. */
SYMBOL_EXPORT void
chimera_vfs_claim_backend_detach(
    struct chimera_vfs_state *state);

/* Queue a fire-and-forget release of a projected RANGE token, ordered
 * behind every previously queued backend op so a later acquire of the same
 * range cannot overtake it.  For holders the core does not track as claims
 * (a SEEK_END grant, whose absolute range only the backend knows). */
SYMBOL_EXPORT void
chimera_vfs_claim_backend_release_token(
    struct chimera_vfs_state      *state,
    struct chimera_vfs_file_state *file,
    uint64_t                       token);

/* As chimera_vfs_claim_backend_release_token, counted against `wait` when
 * one is queued (returns true).  Returns false, queueing nothing, when the
 * token is 0 or the backend does not arbitrate ranges. */
SYMBOL_EXPORT bool
chimera_vfs_claim_backend_release_token_wait(
    struct chimera_vfs_state        *state,
    struct chimera_vfs_file_state   *file,
    uint64_t                         token,
    struct chimera_vfs_release_wait *wait);

/* A record release is the same queued, ordered work item as a range token
 * release, addressed to the record capability. */
SYMBOL_EXPORT bool
chimera_vfs_claim_backend_release_record_wait(
    struct chimera_vfs_state        *state,
    struct chimera_vfs_file_state   *file,
    uint64_t                         token,
    struct chimera_vfs_release_wait *wait);

/* Release `token`, taken off `claim` by the caller under file->lock, by the
 * klass of the claim: a record for a cache claim, a range token otherwise. */
SYMBOL_EXPORT bool
chimera_vfs_claim_backend_release_claim_wait(
    struct chimera_vfs_state        *state,
    struct chimera_vfs_file_state   *file,
    const struct chimera_vfs_claim  *claim,
    uint64_t                         token,
    struct chimera_vfs_release_wait *wait);

SYMBOL_EXPORT bool
chimera_vfs_claim_backend_record_capable(
    struct chimera_vfs_state *state);

typedef void (*chimera_vfs_claim_record_cb_t)(
    uint8_t outcome,   /* CHIMERA_VFS_CLAIM_OUTCOME_GRANTED / _REFUSED / _WAITING */
    void   *private_data);

/* Ask the backend to confirm a linked cache claim as a record.  See the
 * contract above chimera_vfs_claim_record_acquire in vfs_claim_backend.c. */
SYMBOL_EXPORT void
chimera_vfs_claim_record_acquire(
    struct chimera_vfs_thread     *thread,
    struct chimera_vfs_state      *state,
    struct chimera_vfs_file_state *file,
    struct chimera_vfs_claim      *claim,
    chimera_vfs_claim_record_cb_t  cb,
    void                          *private_data);

/* Like chimera_vfs_claim_record_acquire, for a claim that is being reclaimed
 * after a restart.  The caller sets claim->reclaim_first before linking the
 * claim.  The record is asked for at once, with the reclaim flag and the
 * claim's session id, without waiting for the token.  A token is asked for
 * only after the answer.  `cb` fires exactly once, on the thread that asked. */
SYMBOL_EXPORT void
chimera_vfs_claim_record_reclaim(
    struct chimera_vfs_thread     *thread,
    struct chimera_vfs_state      *state,
    struct chimera_vfs_file_state *file,
    struct chimera_vfs_claim      *claim,
    chimera_vfs_claim_record_cb_t  cb,
    void                          *private_data);

/* True when any registered module declares CHIMERA_VFS_CAP_CLAIM_SHARE. */
SYMBOL_EXPORT bool
chimera_vfs_claim_share_capable(
    struct chimera_vfs_state *state);

/* Ask the backend to confirm a linked ACCESS share claim as a share record.
 * The core snapshots the owner, share masks and claim session under the file
 * lock and queues the request on the file's ordered share FIFO.  `cb` fires
 * once, on the thread that asked, with GRANTED, REFUSED or WAITING. */
SYMBOL_EXPORT void
chimera_vfs_claim_share_acquire(
    struct chimera_vfs_thread     *thread,
    struct chimera_vfs_state      *state,
    struct chimera_vfs_file_state *file,
    struct chimera_vfs_claim      *claim,
    chimera_vfs_claim_record_cb_t  cb,
    void                          *private_data);

/* As chimera_vfs_claim_share_acquire, with CHIMERA_VFS_CLAIM_OWNER_RECLAIM
 * and CHIMERA_VFS_CLAIM_RECLAIM.  The claim is linked with reclaim_first set.
 * A refused reclaim falls back to one ordinary acquire; WAITING is the
 * caller's retry. */
SYMBOL_EXPORT void
chimera_vfs_claim_share_reclaim(
    struct chimera_vfs_thread     *thread,
    struct chimera_vfs_state      *state,
    struct chimera_vfs_file_state *file,
    struct chimera_vfs_claim      *claim,
    chimera_vfs_claim_record_cb_t  cb,
    void                          *private_data);

/* Update a projected share claim to new masks.  The claim's masks change only
* when the backend grants; `cb` may be NULL for a fire-and-forget shrink.
* A claim that is not projected takes the masks inline and answers GRANTED. */
SYMBOL_EXPORT void
chimera_vfs_claim_share_update(
    struct chimera_vfs_thread     *thread,
    struct chimera_vfs_state      *state,
    struct chimera_vfs_file_state *file,
    struct chimera_vfs_claim      *claim,
    uint8_t                        access,
    uint8_t                        deny,
    chimera_vfs_claim_record_cb_t  cb,
    void                          *private_data);

/* Test `access` against the share holds of the file: first the file's local
 * share claims, with the rule of RFC 8881 §9.7 and no owner exemption, then
 * (when the module has CHIMERA_VFS_CAP_CLAIM_SHARE) a KLASS_SHARE TEST at the
 * backend.  `cb` fires once with GRANTED (no conflict), REFUSED or WAITING. */
SYMBOL_EXPORT void
chimera_vfs_claim_share_test(
    struct chimera_vfs_thread     *thread,
    struct chimera_vfs_state      *state,
    struct chimera_vfs_file_state *file,
    uint8_t                        access,
    uint8_t                        deny,
    chimera_vfs_claim_record_cb_t  cb,
    void                          *private_data);

/* The service thread is draining for shutdown: every failed share release
 * gets one last attempt now, and no failure after this is retried. */
SYMBOL_EXPORT void
chimera_vfs_claim_backend_share_drain(
    struct chimera_vfs_state *state);

/* Share releases not finished yet: queued, in flight or waiting to retry. */
SYMBOL_EXPORT uint32_t
chimera_vfs_claim_backend_share_releases(
    struct chimera_vfs_state *state);

/* Take a claim's backend RANGE token off it and return it (0 if the claim
 * was not projected).  For a protocol that reshapes an owner's ranges on the
 * node -- merging two grants into one claim, cutting one where a new grant
 * overlaps it -- and must keep the backend holding the bytes meanwhile: the
 * reshaped claims are node-local, so the records of the grants they came from
 * are what still backs them.  The caller releases the token with
 * chimera_vfs_claim_backend_release_token(). */
SYMBOL_EXPORT uint64_t
chimera_vfs_claim_backend_take_token(
    struct chimera_vfs_file_state *file,
    struct chimera_vfs_claim      *claim);

/* Dispatch every queued backend release for `file` on `thread` and invoke
* `cb` once the backend has completed all of them (immediately when there
* are none).  An unlock path must wait for this before reporting success:
* ordering alone only settles the node's own view, while another process
* asking the same shared arbiter has no way to wait for our work queue. */
SYMBOL_EXPORT void
chimera_vfs_claim_backend_flush_releases(
    struct chimera_vfs_thread     *thread,
    struct chimera_vfs_state      *state,
    struct chimera_vfs_file_state *file,
    void (                        *cb )(
        void *private_data),
    void                          *private_data);

/* Drain the projection work queue; runs ONLY on the service thread (wired
 * into the close thread's timer and doorbell).  Work that the module's window
 * has no room for stays queued, and the request that frees the room rings the
 * service doorbell.  Returns whether releases are waiting for room. */
SYMBOL_EXPORT bool
chimera_vfs_claim_backend_service(
    struct chimera_vfs_state *state);

/* Take every file off the lists of those that wait for room, without sending
 * anything.  For the end of the service thread. */
SYMBOL_EXPORT void
chimera_vfs_claim_backend_drop_deferred(
    struct chimera_vfs_state *state);

/* How many entries are waiting to be sent, all told.  Service thread only. */
SYMBOL_EXPORT uint64_t
chimera_vfs_claim_backend_waiting(
    struct chimera_vfs_state *state);

/* How many claim requests of the mount are on their way to the module, short of
 * those that are requests of the service thread already: releases and range
 * confirms in the FIFO, files that wait to be served or for room, and releases
 * that another thread sends.  Adds to `moved` a number that changes when a queue
 * they are in has moved on.  Service thread only. */
SYMBOL_EXPORT uint64_t
chimera_vfs_claim_backend_mount_work(
    struct chimera_vfs_state *state,
    const uint8_t            *mount_id,
    uint64_t                 *moved);

/* Watch for work of the mount that is queued from now on, by any thread; forgets
 * what there was before.  Call it before looking at what is queued. */
SYMBOL_EXPORT void
chimera_vfs_claim_backend_watch(
    struct chimera_vfs_state    *state,
    struct chimera_vfs_bl_watch *watch,
    const uint8_t               *mount_id);

SYMBOL_EXPORT void
chimera_vfs_claim_backend_unwatch(
    struct chimera_vfs_state    *state,
    struct chimera_vfs_bl_watch *watch);

/* Call `fn` if nothing was queued for the mount since the watch was last set.
 * No thread can queue anything while it runs, so what fn does (taking the mount
 * out of the table) and the look are one step: work that was queued before is
 * seen, and work that comes later finds the mount gone.  Returns whether fn was
 * called.  fn runs under service_lock. */
SYMBOL_EXPORT bool
chimera_vfs_claim_backend_if_no_news(
    struct chimera_vfs_state    *state,
    struct chimera_vfs_bl_watch *watch,
    void (                      *fn )(void *private_data),
    void                        *private_data);

/* Have the share record releases of the watch's mount that failed, and wait to
 * be sent again, sent now, unless this watch has hurried them before: each
 * umount gives each such release one extra attempt, whenever it fails.  The
 * watch must be on. */
SYMBOL_EXPORT void
chimera_vfs_claim_backend_share_hurry(
    struct chimera_vfs_state          *state,
    const struct chimera_vfs_bl_watch *watch);

/* Whether the caller runs inside a pass of the service, which holds work that
 * no queue shows.  Service thread only. */
SYMBOL_EXPORT bool
chimera_vfs_claim_backend_busy(
    struct chimera_vfs_state *state);

/* Give back the tokens of the mount's files that nothing uses, without waiting
 * until they have been idle for long enough.  Only posts the files.  Service
 * thread only. */
SYMBOL_EXPORT void
chimera_vfs_state_give_back_mount(
    struct chimera_vfs_state *state,
    const uint8_t            *mount_id);

/* Recompute the file's union {rev_used, bind_deny} from its local claims
 * and post service work when the backend cover must change.  Cheap no-op
 * when no CAP_LEASE module exists.  Called from every claim mutation site
 * (the single-entrance property: acquire/release/shrink/ack/revoke/drain
 * all funnel here). */
SYMBOL_EXPORT void
chimera_vfs_claim_backend_reeval(
    struct chimera_vfs_state      *state,
    struct chimera_vfs_file_state *file);

/* The recall upcall handed to backends (as acquire.recall_cb with
 * recall_arg = the chimera_vfs_state).  Any thread; marshals internally;
 * tolerates an unknown file or stale token as a no-op. */
SYMBOL_EXPORT void
chimera_vfs_claim_backend_recall(
    void          *recall_arg,
    const uint8_t *fh,
    uint8_t        fh_len,
    uint64_t       fh_hash,
    uint64_t       token,
    uint8_t        retain);

/* The recall upcall for a RECORD token (as acquire.recall_cb with recall_arg
 * = the chimera_vfs_state).  Any thread; it parks the recall on the file and
 * the service step breaks the claim that holds the record.  A recall for a
 * record nothing holds is dropped. */
SYMBOL_EXPORT void
chimera_vfs_claim_backend_record_recall(
    void          *recall_arg,
    const uint8_t *fh,
    uint8_t        fh_len,
    uint64_t       fh_hash,
    uint64_t       token,
    uint8_t        retain);

/* A listener for a backend's report that claims it kept may have been lost
 * (chimera_vfs_claims_maybe_lost, vfs_utils.h).  The caller owns the
 * storage.  fn gets the time of the report (CLOCK_MONOTONIC_COARSE ns, the
 * clock of nfs_lease_now_ns).  It runs once per report on the thread that
 * calls chimera_vfs_claims_maybe_lost, which may be any thread, and once more
 * at registration on the thread that calls chimera_vfs_claims_lost_listen
 * (see there).  It runs under the registry mutex, which is not recursive: fn
 * must be quick, must not block, and must not call
 * chimera_vfs_claims_lost_listen, chimera_vfs_claims_lost_unlisten or
 * chimera_vfs_claims_maybe_lost.  Process-wide: a module holds no handle to
 * the VFS it serves. */
struct chimera_vfs_claims_lost_cb {
    void                               (*fn)(
        void    *arg,
        uint64_t reported_ns);
    void                              *arg;
    struct chimera_vfs_claims_lost_cb *prev, *next;
};

/* If a report has been made in this process, fn also runs once at
 * registration, before this returns, with the time of the last report: a
 * report made before the listener existed is not lost, and the listener
 * judges from its time whether it still matters. */
SYMBOL_EXPORT void
chimera_vfs_claims_lost_listen(
    struct chimera_vfs_claims_lost_cb *listener,
    void (                            *fn )(
        void    *arg,
        uint64_t reported_ns),
    void                              *arg);

/* Once it returns, fn is not running and is not called again. */
SYMBOL_EXPORT void
chimera_vfs_claims_lost_unlisten(
    struct chimera_vfs_claims_lost_cb *listener);

/* -------------------------------------------------------------------- */
/* Queries and SMB annex                                                */
/* -------------------------------------------------------------------- */

/* Filtered holder scan, by value + policy_tag, under file->lock; visit_cb
 * must not re-enter the core.  Covers the CB_GETATTR write-delegation
 * query, parked scans, and AppInstanceId resolution. */
struct chimera_vfs_claim_filter {
    uint8_t  klass_mask;      /* bitmask of (1 << CHIMERA_CLAIM_CLASS_*)   */
    uint8_t  used_any;        /* 0 = any                                   */
    uint8_t  proto;           /* 0 = any                                   */
    uint64_t exclude_client;  /* 0 = none                                  */
    uint8_t  breaking_only;
    uint8_t  include_inert;
};

typedef void (*chimera_vfs_claim_visit_cb_t)(
    const struct chimera_vfs_claim *claim,
    void                           *arg);

SYMBOL_EXPORT void
chimera_vfs_claim_scan(
    struct chimera_vfs_file_state         *file,
    const struct chimera_vfs_claim_filter *filter,
    chimera_vfs_claim_visit_cb_t           visit_cb,
    void                                  *arg);

SYMBOL_EXPORT bool
chimera_vfs_state_has_other_share_holder(
    struct chimera_vfs_file_state  *file,
    const struct chimera_vfs_claim *exclude);

SYMBOL_EXPORT void
chimera_vfs_state_set_delete_pending(
    struct chimera_vfs_file_state *file);

SYMBOL_EXPORT void
chimera_vfs_state_clear_delete_pending(
    struct chimera_vfs_file_state *file);

SYMBOL_EXPORT bool
chimera_vfs_state_is_delete_pending(
    struct chimera_vfs_file_state *file);

/* A delete owed on a file.  The SMB open that armed delete-on-close posts one
 * when it goes away while another SMB open still holds the file; the release
 * of the file's last SMB open takes it and removes the name.  name is not
 * NUL-terminated. */
struct chimera_vfs_delete_record {
    struct chimera_vfs_cred cred;
    uint16_t                parent_fh_len;
    uint16_t                name_len;
    uint8_t                 parent_fh[CHIMERA_VFS_FH_SIZE];
    char                    name[CHIMERA_VFS_NAME_MAX];
};

/* The open that armed delete-on-close is going away.  `self` is its own share
 * claim if that is still linked, else NULL.  A holder is an SMB open claim
 * (data or attribute-only) or a stream holder; an NFSv4 OPEN is not one.
 *
 * A record already posted is freed first.  With no holder other than `self`,
 * returns false: nothing is stored, delete-pending is left as it is, and the
 * caller removes the name itself.  Otherwise a copy of the arguments is
 * stored, the file becomes delete-pending, and true is returned: the removal
 * now belongs to whoever releases the last SMB open claim
 * (chimera_vfs_claim_release_smb_open).  A NULL file returns false. */
SYMBOL_EXPORT bool
chimera_vfs_state_delete_post(
    struct chimera_vfs_file_state  *file,
    const struct chimera_vfs_claim *self,
    const struct chimera_vfs_cred  *cred,
    const uint8_t                  *parent_fh,
    uint16_t                        parent_fh_len,
    const char                     *name,
    uint16_t                        name_len);

/* The link (old_parent_fh, old_name) of the file was renamed to (parent_fh,
 * name).  A posted record that names that link now names the new one.  A
 * record on another link of the file is left as it is: a delete is armed on
 * the link it was opened through (MS-FSA Open.Link), and renaming one hard
 * link does not move it.  Does nothing when no record is posted. */
SYMBOL_EXPORT void
chimera_vfs_state_delete_repath(
    struct chimera_vfs_file_state *file,
    const uint8_t                 *old_parent_fh,
    uint16_t                       old_parent_fh_len,
    const char                    *old_name,
    uint16_t                       old_name_len,
    const uint8_t                 *parent_fh,
    uint16_t                       parent_fh_len,
    const char                    *name,
    uint16_t                       name_len);

SYMBOL_EXPORT void
chimera_vfs_state_stream_holder_inc(
    struct chimera_vfs_file_state *file);

SYMBOL_EXPORT void
chimera_vfs_state_stream_holder_dec(
    struct chimera_vfs_file_state *file);

SYMBOL_EXPORT uint32_t
chimera_vfs_state_stream_holders(
    struct chimera_vfs_file_state *file);
