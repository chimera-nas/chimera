// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#pragma once

#include "vfs_claim.h"
#include "vfs_clock.h"

/* Internal interfaces shared by vfs_claim.c / vfs_claim_break.c /
 * vfs_claim_io.c.  Nothing here is consumed outside the claim core. */

#define CHIMERA_VFS_CLAIM_DEFAULT_BREAK_DEADLINE_MS 30000
#define CHIMERA_VFS_CLAIM_MAX_BREAK_BATCH           64
#define CHIMERA_VFS_CLAIM_DEFAULT_IMPLICIT_IDLE_MS  10000
#define CHIMERA_VFS_NFS_DELEG_RECALL_MS             15000
#define CHIMERA_VFS_NFS_DELEG_METAOP_MS             5000

/* Force-revoke backstop for a FUSE cache grant.  Breaking one is a single
 * non-reply write to the mount's own /dev/fuse channel answered by a local
 * kernel, not a callback to a client across a network, so the deadlines above
 * are the wrong order of magnitude: a conflicting writer parks until the break
 * is acked, and inheriting the 30s default meant one missed ack stalled that
 * writer for thirty seconds.  Two seconds is still several orders of magnitude
 * more than the notification costs and keeps the sweep a backstop rather than
 * something a caller ever waits out. */
#define CHIMERA_VFS_FUSE_GRANT_BREAK_MS             2000

/* ------------------------------------------------------------------ */
/* Deny rows (derived, never stored)                                  */
/* ------------------------------------------------------------------ */

enum chimera_claim_circle {
    CHIMERA_CIRCLE_OWNER = 0,
    CHIMERA_CIRCLE_KEY,
    CHIMERA_CIRCLE_CLIENT,
    CHIMERA_CIRCLE_OWNER_OR_KEY,
};

#define CHIMERA_CLAIM_TARGET_ACCESS (1u << CHIMERA_CLAIM_CLASS_ACCESS)
#define CHIMERA_CLAIM_TARGET_CACHE  (1u << CHIMERA_CLAIM_CLASS_CACHE)
#define CHIMERA_CLAIM_TARGET_RANGE  (1u << CHIMERA_CLAIM_CLASS_RANGE)

struct chimera_claim_deny_row {
    uint8_t mask;
    uint8_t circle;     /* enum chimera_claim_circle                     */
    uint8_t targets;    /* CHIMERA_CLAIM_TARGET_* the row applies to     */
    uint8_t admit_only; /* blocked-term only: never displaces standing   */
    uint8_t raw;        /* row exists at the claim's RAW used mode (lock */
                        /* rows: a mid-break W-cache still parks locks)  */
};

#define CHIMERA_CLAIM_MAX_DENY_ROWS 3

/* The admission mask table in executable form: derive `claim`'s deny rows
 * at its current advertised/raw mode.  Returns the row count. */
int
chimera_vfs_claim_deny_rows(
    const struct chimera_vfs_claim *claim,
    struct chimera_claim_deny_row   rows[CHIMERA_CLAIM_MAX_DENY_ROWS]);

/* Circle predicates over a (holder-side claim, counterparty claim) pair. */
bool
chimera_vfs_claim_same_holder(
    const struct chimera_vfs_claim *a,
    const struct chimera_vfs_claim *b);

bool
chimera_vfs_claim_circle_exempt(
    uint8_t                         circle,
    const struct chimera_vfs_claim *holder,
    const struct chimera_vfs_claim *probe);

/* Effective advertised mode (REVOKED contributes nothing; parked masks H). */
uint8_t
chimera_vfs_claim_advertised(
    const struct chimera_vfs_claim *claim);

bool
chimera_vfs_claim_revocable(
    const struct chimera_vfs_claim *claim);

/* Advertise-drop policy is a CONSTRUCT property (see
 * chimera_claim_advertise_drop): the SMB constructs drop advertised at
 * break-begin (a coexisting acquirer settles immediately, R29); every
 * other construct -- NFSv4 delegations (R11), the INTERNAL implicit
 * claim, FUSE sync grants -- holds advertised until ack/revoke, so a
 * conflicting acquirer keeps waiting for the real invalidation. */
static inline enum chimera_claim_advertise_drop
chimera_vfs_claim_advertise_policy(enum chimera_claim_construct construct)
{
    switch (construct) {
        case CHIMERA_CONSTRUCT_SMB_OPEN:
        case CHIMERA_CONSTRUCT_SMB_OPEN_INERT:
        case CHIMERA_CONSTRUCT_RQLS:
        case CHIMERA_CONSTRUCT_OPLOCK_II:
        case CHIMERA_CONSTRUCT_OPLOCK_EX:
        case CHIMERA_CONSTRUCT_OPLOCK_BATCH:
        case CHIMERA_CONSTRUCT_DIR_LEASE:
        case CHIMERA_CONSTRUCT_LOCK_SMB:
            return CHIMERA_CLAIM_ADVERTISE_AT_BEGIN;
        default:
            return CHIMERA_CLAIM_ADVERTISE_NEVER;
    } // switch
} /* chimera_vfs_claim_advertise_policy */

/* Awaited-class break victims: conflicting actors wait for the ACK, not
 * merely for break-begin (NFSv4 delegations; FUSE coherence=sync grants). */
static inline bool
chimera_vfs_claim_awaited(const struct chimera_vfs_claim *claim)
{
    return claim->construct == CHIMERA_CONSTRUCT_DELEG_R ||
           claim->construct == CHIMERA_CONSTRUCT_DELEG_W ||
           claim->construct == CHIMERA_CONSTRUCT_FUSE_GRANT;
} /* chimera_vfs_claim_awaited */

/* The data bits a linked open or byte-range claim adds to the backend token
 * target in record mode.  An open adds the access it holds plus any it gained
 * after admission (token_extra); a range adds W when exclusive, else R.  The
 * implicit claim and cache claims are counted by the target itself, and a
 * transient share probe holds nothing.  A revoked claim adds nothing. */
/* A token held for the write bit also covers reads.  The effective bit set is
 * what the node's token actually permits. */
static inline uint8_t
chimera_vfs_token_effective(uint8_t held)
{
    return (held & CHIMERA_CLAIM_W) ? (uint8_t) (held | CHIMERA_CLAIM_R) : held;
} /* chimera_vfs_token_effective */

static inline bool
chimera_vfs_token_covers(
    uint8_t held,
    uint8_t need)
{
    return (need & ~chimera_vfs_token_effective(held)) == 0;
} /* chimera_vfs_token_covers */

static inline uint8_t
chimera_vfs_claim_token_bits(const struct chimera_vfs_claim *claim)
{
    if (claim->break_state == CHIMERA_CLAIM_BREAK_REVOKED) {
        return 0;
    }
    if (claim->reclaim_first) {
        /* A reclaimed open: its share record is settled before the token. */
        return 0;
    }
    if (claim->klass == CHIMERA_CLAIM_CLASS_ACCESS) {
        if (claim->construct == CHIMERA_CONSTRUCT_IMPLICIT ||
            claim->construct == CHIMERA_CONSTRUCT_SHARE_PROBE) {
            return 0;
        }
        return (claim->used | claim->token_extra) &
               (CHIMERA_CLAIM_R | CHIMERA_CLAIM_W);
    }
    if (claim->klass == CHIMERA_CLAIM_CLASS_RANGE) {
        if (claim->used & CHIMERA_CLAIM_LW) {
            return CHIMERA_CLAIM_W;
        }
        if (claim->used & CHIMERA_CLAIM_LR) {
            return CHIMERA_CLAIM_R;
        }
    }
    return 0;
} /* chimera_vfs_claim_token_bits */

/* 128-bit-safe half-open overlap; UINT64_MAX = to-EOF, 0 = zero-byte. */
bool
chimera_vfs_claim_range_overlap(
    uint64_t a_off,
    uint64_t a_len,
    uint64_t b_off,
    uint64_t b_len);

/* ------------------------------------------------------------------ */
/* Admission internals                                                */
/* ------------------------------------------------------------------ */

/* Pure admission probe; caller holds file->lock.  On non-GRANTED,
 * *conflict_claim points at the first conflicting claim (internal pointer,
 * valid under the lock only) -- public callers get the by-value form. */
enum chimera_vfs_claim_result
chimera_vfs_claim_admit_locked(
    struct chimera_vfs_file_state  *file,
    const struct chimera_vfs_claim *probe,
    struct chimera_vfs_claim      **conflict_claim);

/* Fill a by-value conflict record from an internal claim pointer. */
void
chimera_vfs_claim_conflict_fill(
    const struct chimera_vfs_claim    *claim,
    struct chimera_vfs_claim_conflict *out);

/* The CONTENDED floor map (with the delegation full-recall override and
 * the dir-lease / RqLs-H share-conflict H-only override). */
uint8_t
chimera_vfs_claim_contended_floor(
    const struct chimera_vfs_claim *probe,
    const struct chimera_vfs_claim *holder);

/* Insert / remove a claim on its file class list; caller holds file->lock. */
void
chimera_vfs_claim_link_locked(
    struct chimera_vfs_file_state *file,
    struct chimera_vfs_claim      *claim);

void
chimera_vfs_claim_unlink_locked(
    struct chimera_vfs_file_state *file,
    struct chimera_vfs_claim      *claim);

/* ------------------------------------------------------------------ */
/* Break internals                                                    */
/* ------------------------------------------------------------------ */

void
chimera_vfs_claim_begin_break_ex(
    struct chimera_vfs_state *state,
    struct chimera_vfs_claim *claim,
    uint8_t                   floor,
    uint32_t                  deadline_ms,
    bool                      one_shot);

/* Pin a cache claim's grant across an unlocked begin_break; caller holds
 * file->lock.  Returns NULL for grant-less claims. */
struct chimera_vfs_claim_grant *
chimera_vfs_claim_pin_grant(
    struct chimera_vfs_claim *claim);

/* The backend asks for the record `token` back (service thread): break the
 * cache claim that holds it, or revoke it at once when its client is dead. */
void
chimera_vfs_claim_trigger_backend_recall(
    struct chimera_vfs_state      *state,
    struct chimera_vfs_file_state *file,
    uint64_t                       token,
    uint64_t                       received_ticks);

/* Free the record recalls still parked on a file that is being torn down. */
void
chimera_vfs_claim_backend_free_rec_recalls(
    struct chimera_vfs_file_state *file);

/* True when a cache claim of `file` holds the record `token`; caller holds
 * file->lock. */
static inline bool
chimera_vfs_claim_has_backend_token_locked(
    const struct chimera_vfs_file_state *file,
    uint64_t                             token)
{
    const struct chimera_vfs_claim *cur;

    for (cur = file->claims[CHIMERA_CLAIM_CLASS_CACHE]; cur; cur = cur->next) {
        if (cur->backend_token == token) {
            return true;
        }
    }
    return false;
} // chimera_vfs_claim_has_backend_token_locked

bool
chimera_vfs_claim_deadline_passed(
    const struct chimera_vfs_claim *claim);

/* The deadline test for a breaking holder seen by a conflicting operation: a
 * recall that came from the backend uses the grace-aware clock of
 * chimera_vfs_claim_recall_expired, any other break the plain deadline. */
bool
chimera_vfs_claim_holder_deadline_passed(
    const struct chimera_vfs_file_state *file,
    const struct chimera_vfs_claim      *holder);

/* The rule behind chimera_vfs_claim_recall_expired, on plain numbers so a test
 * can walk it without a clock. */
SYMBOL_EXPORT bool
chimera_vfs_claim_recall_expired_at(
    uint64_t now,
    uint64_t start,
    uint64_t deadline,
    uint64_t close,
    bool     grace_open);

/* Courtesy reclaim (R13): holder's client is dead AND differs from the
 * probe's client. */
bool
chimera_vfs_claim_holder_reclaimable(
    const struct chimera_vfs_claim *holder,
    const struct chimera_vfs_claim *probe);

/* The trigger engine's collect/pin/break loop over an already-pinned file.
 * For CHIMERA_TRIGGER_RANGE_LOCK, retain != 0 flags an exclusive lock. */
void
chimera_vfs_claim_trigger_fire(
    struct chimera_vfs_state         *state,
    struct chimera_vfs_file_state    *file,
    enum chimera_claim_trigger        trigger,
    const struct chimera_claim_actor *actor,
    uint8_t                           retain);

/* NS_FULL / FLUSH / NS_UNLINK engines (return true while still blocked);
 * used by the parking io path and the public query verbs. */
SYMBOL_EXPORT bool
chimera_vfs_claim_trigger_ns_full(
    struct chimera_vfs_state             *state,
    struct chimera_vfs_file_state        *file,
    const struct chimera_vfs_open_handle *skip_handle,
    bool                                  flush_only,
    const struct chimera_claim_actor     *actor);

SYMBOL_EXPORT bool
chimera_vfs_claim_trigger_ns_unlink(
    struct chimera_vfs_state             *state,
    struct chimera_vfs_file_state        *file,
    const struct chimera_vfs_open_handle *skip_handle,
    uint8_t                               retain);

/* ------------------------------------------------------------------ */
/* Backend projection internals                                       */
/* ------------------------------------------------------------------ */

/* chimera_vfs_claim_backend_capable() is declared in vfs_claim.h: callers
 * outside the claim core use it to decide whether an acquire has to reach a
 * VFS thread at all. */

/* Confirm a locally-granted RANGE claim with the backend before its ticket
 * callback fires; `thread` must be the CALLING vfs thread (its request pool
 * is per-thread and unlocked). */

void
chimera_vfs_claim_backend_project_range(
    struct chimera_vfs_thread          *thread,
    struct chimera_vfs_state           *state,
    struct chimera_vfs_pending_acquire *ticket,
    bool                                serial_lane,
    bool                                held);

/* The same for the caller-thread paths: when the backend keeps a token for the
 * file, wait for the token to cover the claim's bit first.  A wait that ends in
 * anything but OK rolls the claim back and answers DENIED with
 * conflict.retry (the bound passed) or conflict.refused (the backend said no). */
void
chimera_vfs_claim_backend_project_range_covered(
    struct chimera_vfs_thread          *thread,
    struct chimera_vfs_state           *state,
    struct chimera_vfs_pending_acquire *ticket,
    bool                                held);

bool
chimera_vfs_claim_backend_range_projects(
    struct chimera_vfs_state       *state,
    struct chimera_vfs_file_state  *file,
    struct chimera_vfs_thread      *thread,
    const struct chimera_vfs_claim *claim);

/* Cancel a pump-deferred RANGE confirm TICKET: true = yanked from the work
 * FIFO (cb will never fire; caller rolls back the local grant); false only
 * after the cb has fired (waits out an in-flight inline confirm). */
bool
chimera_vfs_claim_backend_ticket_cancel(
    struct chimera_vfs_state           *state,
    struct chimera_vfs_pending_acquire *ticket);

/* Drain queued RELEASE work for `file` inline on `thread` (ordered before
 * a same-file confirm). */
void
chimera_vfs_claim_backend_drain_releases(
    struct chimera_vfs_thread     *thread,
    struct chimera_vfs_state      *state,
    struct chimera_vfs_file_state *file);

/* The same, keyed by the file handle, for a caller with no file state. */
void
chimera_vfs_claim_backend_drain_releases_fh(
    struct chimera_vfs_thread *thread,
    struct chimera_vfs_state  *state,
    const uint8_t             *fh,
    uint8_t                    fh_len,
    uint64_t                   fh_hash);

/* chimera_vfs_claim_backend_release_token() is declared in vfs_claim.h:
 * holders outside the core (the posix client's SEEK_END records) release
 * by token too. */


/* Hand a pump-granted projectable ticket to the service thread (the pump
 * has no vfs thread of its own to dispatch from). */
void
chimera_vfs_claim_backend_defer_ticket(
    struct chimera_vfs_state           *state,
    struct chimera_vfs_pending_acquire *ticket);

/* ------------------------------------------------------------------ */
/* Trigger rows                                                       */
/* ------------------------------------------------------------------ */

/* One trigger row, resolved per (trigger, victim, actor). */
struct chimera_claim_trigger_row {
    bool     selects;  /* is this claim a victim?                        */
    uint8_t  floor;
    bool     one_shot;
    uint32_t deadline_ms;
};

SYMBOL_EXPORT void
chimera_vfs_claim_trigger_row(
    enum chimera_claim_trigger        trigger,
    const struct chimera_vfs_claim   *victim,
    const struct chimera_claim_actor *actor,
    uint8_t                           retain,
    struct chimera_claim_trigger_row *row);

/* True when a handle of this type waits for the node's token. */
SYMBOL_EXPORT bool
chimera_vfs_cover_is_regular(
    struct chimera_vfs_thread *thread,
    uint32_t                   mode,
    const uint8_t             *fh,
    int                        fh_len,
    uint64_t                   fh_hash);

/* ------------------------------------------------------------------ */
/* Pumps                                                              */
/* ------------------------------------------------------------------ */

void
chimera_vfs_claim_pump_pending(
    struct chimera_vfs_state      *state,
    struct chimera_vfs_file_state *file);

void
chimera_vfs_claim_pump_io(
    struct chimera_vfs_state      *state,
    struct chimera_vfs_file_state *file);

/* ------------------------------------------------------------------ */
/* Small helpers                                                      */
/* ------------------------------------------------------------------ */

/* Milliseconds elapsed from `then` to `now` (stopwatch ticks; clamps to 0). */
static inline uint64_t
chimera_vfs_claim_elapsed_ms(
    uint64_t then,
    uint64_t now)
{
    return now > then ? chimera_vfs_ticks_to_ns(now - then) / 1000000ULL : 0;
} /* chimera_vfs_claim_elapsed_ms */

/* The bits the backend refused, still inside their window.  Caller holds
 * file->lock.  An expired refusal is cleared here, so the bits are asked for
 * again by the next waiter.  A plain aggregate-token backend (no cache
 * records: bl_refused_perm) has no window: nothing but a state change (a
 * recall, a release) clears its refusal, matching how every CAP_LEASE
 * backend behaved before cache records existed. */
static inline uint8_t
chimera_vfs_bl_refused_locked(struct chimera_vfs_file_state *file)
{
    if (!file->bl_refused) {
        return 0;
    }
    if (file->bl_refused_perm) {
        return file->bl_refused;
    }
    if (chimera_vfs_claim_elapsed_ms(file->bl_refused_at, chimera_vfs_now_ticks()) >=
        CHIMERA_VFS_BL_REFUSED_MS) {
        file->bl_refused        = 0;
        file->bl_refused_status = 0;
        return 0;
    }
    return file->bl_refused;
} /* chimera_vfs_bl_refused_locked */

/* Share-record release queued from the release path under file->lock (the
 * claim's backend_share is cleared by the caller), in the request `r` the
 * claim reserved (backend_share_rel); it allocates nothing.  Post the file
 * after unlocking to let the service thread run the FIFO. */
void chimera_vfs_claim_backend_share_release_locked(
    struct chimera_vfs_state         *state,
    struct chimera_vfs_file_state    *file,
    struct chimera_vfs_bl_share      *r,
    const struct chimera_claim_owner *owner,
    uint64_t                          token,
    struct chimera_vfs_release_wait  *wait);

/* Queue the change of a share record to narrower masks, counted against
 * `wait` when it is queued. */
void
chimera_vfs_claim_backend_share_shrink(
    struct chimera_vfs_thread       *thread,
    struct chimera_vfs_state        *state,
    struct chimera_vfs_file_state   *file,
    struct chimera_vfs_claim        *claim,
    uint8_t                          access,
    uint8_t                          deny,
    struct chimera_vfs_release_wait *wait);

void
chimera_vfs_claim_backend_share_post(
    struct chimera_vfs_state      *state,
    struct chimera_vfs_file_state *file);

/* Free the failed share releases still waiting, during state teardown. */
void
chimera_vfs_claim_backend_free_share_retries(
    struct chimera_vfs_state *state);

/* Free the per-file share-operation FIFO during state teardown. */
void
chimera_vfs_claim_backend_free_share_queue(
    struct chimera_vfs_file_state *file);
