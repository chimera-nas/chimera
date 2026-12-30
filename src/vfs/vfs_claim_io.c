// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#include "common/atomic.h"
#include "common/platform.h"
#include "common/misc.h"
#include "common/thread.h"
#include <stdlib.h>
#include <string.h>

#include "vfs_claim.h"
#include "vfs_attr_cache.h"
#include "vfs_claim_internal.h"
#include "vfs_internal.h"
#include "common/macros.h"

/*
 * vfs_claim_io.c — the implicit INTERNAL claim, request parking and resume,
 * the parking namespace-recall wrappers, the mandatory-lock I/O predicate,
 * and the idle reaper.  Ported from the lease core with the claim
 * vocabulary; the fast-path shape (CAS handle attach, per-I/O borrow,
 * owning-thread doorbell resume — R63/R65) is preserved bit for bit.
 */

static void
chimera_vfs_implicit_break_cb(
    struct chimera_vfs_claim *claim,
    uint8_t                   needed_mode,
    void                     *private_data);

static void
chimera_vfs_implicit_finish_drain(
    struct chimera_vfs_state      *state,
    struct chimera_vfs_file_state *file);

static void
chimera_vfs_io_try(
    struct chimera_vfs_state      *state,
    struct chimera_vfs_file_state *file,
    struct chimera_vfs_request    *request);

static void
chimera_vfs_io_cover_try(
    struct chimera_vfs_state      *state,
    struct chimera_vfs_file_state *file,
    struct chimera_vfs_request    *request);

/* Deterministic per-file owner for the implicit claim: never coalesces with
 * any real client owner, so it always recalls / is recalled by a client's
 * delegation, oplock, or deny-mode open.  (The node-uuid component the
 * projection phase needs is deferred with it.) */
static void
chimera_vfs_implicit_owner(
    struct chimera_vfs_file_state *file,
    struct chimera_claim_owner    *out)
{
    memset(out, 0, sizeof(*out));
    out->proto      = CHIMERA_CLAIM_PROTO_INTERNAL;
    out->client_key = 0;
    out->owner_lo   = file->fh_hash;
    out->owner_hi   = 0;
} /* chimera_vfs_implicit_owner */

static void
chimera_vfs_implicit_break_cb(
    struct chimera_vfs_claim *claim,
    uint8_t                   needed_mode,
    void                     *private_data)
{
    struct chimera_vfs_state      *state = private_data;
    struct chimera_vfs_file_state *file  = claim->file;
    bool                           drop_now;

    (void) needed_mode;

    if (!file) {
        return;
    }

    evpl_mutex_lock(&file->lock);
    file->implicit_draining = 1;
    drop_now                = (file->implicit_inflight == 0);
    evpl_mutex_unlock(&file->lock);

    if (drop_now) {
        chimera_vfs_implicit_finish_drain(state, file);
    }
} /* chimera_vfs_implicit_break_cb */

static void
chimera_vfs_implicit_finish_drain(
    struct chimera_vfs_state      *state,
    struct chimera_vfs_file_state *file)
{
    bool removed = false;

    evpl_mutex_lock(&file->lock);
    if (file->implicit_active) {
        chimera_vfs_claim_unlink_locked(file, &file->implicit_claim);
        file->implicit_active            = 0;
        file->implicit_claim.break_state = CHIMERA_CLAIM_BREAK_IDLE;
        removed                          = true;
    }
    file->implicit_draining = 0;
    evpl_mutex_unlock(&file->lock);

    if (removed) {
        chimera_vfs_claim_pump_pending(state, file);
        chimera_vfs_claim_pump_io(state, file);
        chimera_vfs_claim_backend_reeval(state, file);
        chimera_vfs_state_put(state, file);
    }
} /* chimera_vfs_implicit_finish_drain */

/* Drive begin_break / revoke on every breakable holder conflicting with
 * `probe` until none remain IDLE (the io-side mirror of try_acquire's
 * break loop).  Caller must NOT hold file->lock. */
static enum chimera_vfs_claim_result
chimera_vfs_claim_drive_breaks(
    struct chimera_vfs_state       *state,
    struct chimera_vfs_file_state  *file,
    const struct chimera_vfs_claim *probe)
{
    struct chimera_vfs_claim     *conflict = NULL;
    enum chimera_vfs_claim_result result;

    evpl_mutex_lock(&file->lock);
    result = chimera_vfs_claim_admit_locked(file, probe, &conflict);
    evpl_mutex_unlock(&file->lock);

    while (result == CHIMERA_CLAIM_BREAKING && conflict) {
        if (conflict->break_state == CHIMERA_CLAIM_BREAK_IDLE ||
            conflict->break_state == CHIMERA_CLAIM_BREAK_ACKED) {
            uint32_t deadline_ms =
                (conflict->owner.proto == CHIMERA_CLAIM_PROTO_NFSV4)
                ? CHIMERA_VFS_NFS_DELEG_RECALL_MS : 0;

            uint8_t io_floor =
                chimera_vfs_claim_contended_floor(probe, conflict);

            chimera_vfs_claim_begin_break_ex(
                state, conflict, io_floor, deadline_ms, false);
        } else if (chimera_vfs_claim_holder_deadline_passed(file, conflict)) {
            chimera_vfs_claim_revoke(conflict);
        } else {
            break;
        }
        conflict = NULL;
        evpl_mutex_lock(&file->lock);
        result = chimera_vfs_claim_admit_locked(file, probe, &conflict);
        evpl_mutex_unlock(&file->lock);
    }

    return result;
} /* chimera_vfs_claim_drive_breaks */

/* Park `request` on the file's I/O wait queue.  Caller holds file->lock.
 *
 * The queue doubles as the file's I/O SUBMISSION-ORDER BARRIER: a parked
 * ticket stays queued across pump/resume (the wait flag below marks
 * "resume posted") and is only unlinked when its request finally proceeds
 * or fails, so io_try can refuse to let later same-file I/O leapfrog it.
 * Protocol streams depend on same-thread same-file completions arriving in
 * submission order (S3 GET appends read chunks to the HTTP response in
 * completion order); without the barrier, the backend-cover gate's
 * first-I/O park lets chunks submitted after the cover lands complete
 * ahead of the parked ones, scrambling the stream (rocky boto3
 * multipart/streaming content mismatches).
 *
 * A request re-parking after a resume attempt therefore KEEPS ITS
 * POSITION; only the wait flag is cleared so a future pump re-posts it. */
static void
chimera_vfs_io_park_locked(
    struct chimera_vfs_file_state *file,
    struct chimera_vfs_request    *request)
{
    struct chimera_vfs_pending_acquire *ticket = &request->io_lease_ticket;

    if (ticket->queued) {
        ticket->wait = false;
        return;
    }

    ticket->claim        = NULL;
    ticket->cb           = NULL;
    ticket->private_data = request;
    ticket->file         = file;
    ticket->queued       = true;
    ticket->wait         = false;
    ticket->next         = NULL;
    ticket->prev         = file->io_wait_tail;

    if (file->io_wait_tail) {
        file->io_wait_tail->next = ticket;
    } else {
        file->io_wait_head = ticket;
    }
    file->io_wait_tail = ticket;
} /* chimera_vfs_io_park_locked */

/* The want is derived: the union of the bits the tickets still parked have
 * asked the backend for.  Recomputed whenever a ticket leaves the queue, so no
 * waiter edits it on the way out and a bit nobody waits for cannot linger.
 * Caller holds file->lock. */
static void
chimera_vfs_io_want_recompute_locked(struct chimera_vfs_file_state *file)
{
    struct chimera_vfs_pending_acquire *t;
    uint8_t                             want = 0;

    for (t = file->io_wait_head; t; t = t->next) {
        want |= ((struct chimera_vfs_request *) t->private_data)->io_want_need;
    }
    file->bl_want_used = want;
} /* chimera_vfs_io_want_recompute_locked */

/* Unlink `request`'s ticket from the wait queue if present.  Caller holds
 * file->lock.  Returns true when it was queued: the caller must then pump
 * (outside the lock) so the next-in-line waiter blocked on the departing
 * ticket's barrier position is re-posted. */
static bool
chimera_vfs_io_unpark_locked(
    struct chimera_vfs_file_state *file,
    struct chimera_vfs_request    *request)
{
    struct chimera_vfs_pending_acquire *ticket = &request->io_lease_ticket;

    if (!ticket->queued) {
        return false;
    }

    if (ticket->prev) {
        ticket->prev->next = ticket->next;
    } else {
        file->io_wait_head = ticket->next;
    }
    if (ticket->next) {
        ticket->next->prev = ticket->prev;
    } else {
        file->io_wait_tail = ticket->prev;
    }
    ticket->prev          = NULL;
    ticket->next          = NULL;
    ticket->queued        = false;
    ticket->wait          = false;
    request->io_want_need = 0;
    chimera_vfs_io_want_recompute_locked(file);
    return true;
} /* chimera_vfs_io_unpark_locked */

/* Scan for an awaited-class sync grant (FUSE coherence=sync) still
 * advertising for a foreign client.  Caller holds file->lock.  Advertised
 * survives break-begin for these constructs (ADVERTISE_NEVER), so the scan
 * clears exactly when every victim has acked or been revoked. */
static struct chimera_vfs_claim *
chimera_vfs_io_sync_victim_locked(
    struct chimera_vfs_file_state    *file,
    const struct chimera_claim_actor *actor)
{
    struct chimera_vfs_claim *cur;

    for (cur = file->claims[CHIMERA_CLAIM_CLASS_CACHE]; cur;
         cur = cur->next) {
        if (cur->construct != CHIMERA_CONSTRUCT_FUSE_GRANT) {
            continue;
        }
        if (chimera_vfs_claim_advertised(cur) == 0) {
            continue;
        }
        if (chimera_claim_owner_same_client(&cur->owner, &actor->owner)) {
            continue;
        }
        return cur;
    }
    return NULL;
} /* chimera_vfs_io_sync_victim_locked */

/* Park an owned write until every awaited sync-grant victim of its
 * invalidation acks.  Returns true when parked (the pump resumes into
 * io_try's io_sync_write branch, which RE-FIRES the trigger each retry --
 * a peer's rearm-on-demand can install a fresh grant while the writer is
 * parked, and nothing else will ever break it). */
/*
 * The file identity the claim layer arbitrates on.
 *
 * Normally that is the request's own handle.  It differs for a pNFS DS-resident
 * file: the request is allocated against the DS BACKING file so the backend
 * resolves the right object, but leases, delegations and oplocks are held
 * against the MDS file the caller actually named -- that is where every other
 * subsystem anchors, and arbitrating on the backing file would split one file's
 * identity in two.  request->io_handle is the caller-named handle, so it is the
 * claim identity whenever it is set (which is every I/O path that takes a
 * claim; the fallback only covers requests that never set it).
 */
static inline void
chimera_vfs_io_claim_key(
    const struct chimera_vfs_request *request,
    const uint8_t                   **r_fh,
    uint32_t                         *r_fh_len,
    uint64_t                         *r_fh_hash)
{
    if (request->io_handle) {
        *r_fh      = request->io_handle->fh;
        *r_fh_len  = request->io_handle->fh_len;
        *r_fh_hash = request->io_handle->fh_hash;
    } else {
        *r_fh      = request->fh;
        *r_fh_len  = request->fh_len;
        *r_fh_hash = request->fh_hash;
    }
} /* chimera_vfs_io_claim_key */

static bool
chimera_vfs_io_sync_gate(
    struct chimera_vfs_state         *state,
    struct chimera_vfs_request       *request,
    const struct chimera_claim_actor *actor,
    void (                           *next )(
        struct chimera_vfs_request *request))
{
    struct chimera_vfs_file_state *file;
    const uint8_t                 *key_fh;
    uint32_t                       key_fh_len;
    uint64_t                       key_fh_hash;

    chimera_vfs_io_claim_key(request, &key_fh, &key_fh_len, &key_fh_hash);

    if (!state || key_fh_len == 0) {
        return false;
    }

    file = chimera_vfs_state_get(state, key_fh, key_fh_len,
                                 key_fh_hash, false);
    if (!file) {
        return false;
    }

    evpl_mutex_lock(&file->lock);
    if (!chimera_vfs_io_sync_victim_locked(file, actor)) {
        evpl_mutex_unlock(&file->lock);
        chimera_vfs_state_put(state, file);
        return false;
    }

    request->io_next           = next;
    request->io_sync_write     = 1;
    request->io_owns_lease_ref = 1;
    chimera_vfs_io_park_locked(file, request);
    request->io_lease_file = file;
    evpl_mutex_unlock(&file->lock);

    return true;
} /* chimera_vfs_io_sync_gate */

/* Retry every parked I/O request, marshaled back to its owning thread
 * (thread-local connection iovecs — the R63 arbiter contract).  Tickets
 * REMAIN queued (the submission-order barrier above): the wait flag marks
 * a posted resume so a ticket is never double-posted onto its thread's
 * pending_io_resume list; the resumed request either proceeds (unparking
 * itself and pumping the next in line) or re-parks in place with wait
 * cleared, to be re-posted by the next pump. */
void
chimera_vfs_claim_pump_io(
    struct chimera_vfs_state      *state,
    struct chimera_vfs_file_state *file)
{
#define CHIMERA_VFS_IO_PUMP_BATCH 64
    struct chimera_vfs_request         *reqs[CHIMERA_VFS_IO_PUMP_BATCH];
    struct chimera_vfs_pending_acquire *t;
    int                                 n, i;

    (void) state;

    do {
        n = 0;
        evpl_mutex_lock(&file->lock);
        for (t = file->io_wait_head;
             t && n < CHIMERA_VFS_IO_PUMP_BATCH;
             t = t->next) {
            if (!t->wait) {
                t->wait   = true;
                reqs[n++] = t->private_data;
            }
        }
        evpl_mutex_unlock(&file->lock);

        for (i = 0; i < n; i++) {
            chimera_vfs_io_resume_post(reqs[i]);
        }
    } while (n == CHIMERA_VFS_IO_PUMP_BATCH);
#undef CHIMERA_VFS_IO_PUMP_BATCH
} /* chimera_vfs_claim_pump_io */

SYMBOL_EXPORT void
chimera_vfs_state_io_resume(struct chimera_vfs_request *request)
{
    struct chimera_vfs_file_state *file = request->io_lease_file;

    if (!file) {
        return;
    }

    chimera_vfs_io_try(request->thread->vfs->vfs_state, file, request);
} /* chimera_vfs_state_io_resume */

static void
chimera_vfs_io_try(
    struct chimera_vfs_state      *state,
    struct chimera_vfs_file_state *file,
    struct chimera_vfs_request    *request)
{
    struct chimera_vfs_claim      probe;
    enum chimera_vfs_claim_result result;
    uint8_t                       need;
    uint8_t                       target;
    bool                          was_active;
    bool                          activated = false;
    bool                          repump    = false;
    struct chimera_claim_owner    iowner;

    /* Sync-gated owned write: re-drive the invalidation (rearm-on-demand
     * can install a fresh grant while we were parked), then proceed only
     * when no awaited victim still advertises. */
    if (request->io_sync_write) {
        const struct chimera_claim_actor *actor = &request->io_owner;

        chimera_vfs_claim_trigger_fire(state, file, CHIMERA_TRIGGER_WRITE,
                                       actor, 0);
        evpl_mutex_lock(&file->lock);
        if (chimera_vfs_io_sync_victim_locked(file, actor)) {
            chimera_vfs_io_park_locked(file, request);  /* re-park in place */
            request->io_lease_file = file;
            evpl_mutex_unlock(&file->lock);
            return;
        }
        repump = chimera_vfs_io_unpark_locked(file, request);
        evpl_mutex_unlock(&file->lock);
        if (repump) {
            chimera_vfs_claim_pump_io(state, file);
        }
        request->io_lease_file = NULL;
        request->io_sync_write = 0;
        if (request->io_owns_lease_ref) {
            request->io_owns_lease_ref = 0;
            chimera_vfs_state_put(state, file);
        }
        request->io_next(request);
        return;
    }

    /* Single-step namespace recall (NS_UNLINK): exactly one break per peer
     * down to retain, await the real acks (smb2.lease.unlink). */
    if (request->io_recall_single) {
        if (chimera_vfs_claim_trigger_ns_unlink(state, file,
                                                request->io_handle,
                                                request->io_recall_retain)) {
            evpl_mutex_lock(&file->lock);
            chimera_vfs_io_park_locked(file, request);
            request->io_lease_file = file;
            evpl_mutex_unlock(&file->lock);
            return;
        }
        evpl_mutex_lock(&file->lock);
        repump = chimera_vfs_io_unpark_locked(file, request);
        evpl_mutex_unlock(&file->lock);
        if (repump) {
            chimera_vfs_claim_pump_io(state, file);
        }
        request->io_lease_file = NULL;
        chimera_vfs_state_put(state, file);
        request->io_next(request);
        return;
    }

    /* Full/flush namespace recall (NS_FULL / FLUSH). */
    if (request->io_recall_all) {
        if (chimera_vfs_claim_trigger_ns_full(state, file,
                                              request->io_handle,
                                              request->io_recall_flush_only,
                                              request->io_owner_valid ? &request->io_owner : NULL)) {
            evpl_mutex_lock(&file->lock);
            chimera_vfs_io_park_locked(file, request);
            request->io_lease_file = file;
            evpl_mutex_unlock(&file->lock);
            return;
        }
        evpl_mutex_lock(&file->lock);
        repump = chimera_vfs_io_unpark_locked(file, request);
        evpl_mutex_unlock(&file->lock);
        if (repump) {
            chimera_vfs_claim_pump_io(state, file);
        }
        request->io_lease_file = NULL;
        chimera_vfs_state_put(state, file);
        request->io_next(request);
        return;
    }

    /* A metadata operation waiting for the node's token to cover W (the
     * recall step of the operation has finished: the flags above are 0). */
    if (request->io_cover_need) {
        chimera_vfs_io_cover_try(state, file, request);
        return;
    }

    need = (request->opcode == CHIMERA_VFS_OP_WRITE)
        ? CHIMERA_CLAIM_W : CHIMERA_CLAIM_R;

    evpl_mutex_lock(&file->lock);

    /* Park while our own claim drains, and behind any earlier parked I/O
     * (the submission-order barrier — see chimera_vfs_io_park_locked; the
     * queue HEAD is exempt so the front of the line can always make
     * progress and drive the barrier forward). */
    if (file->implicit_draining ||
        (file->io_wait_head &&
         file->io_wait_head != &request->io_lease_ticket)) {
        chimera_vfs_io_park_locked(file, request);
        request->io_lease_file = file;
        evpl_mutex_unlock(&file->lock);
        return;
    }

    was_active = file->implicit_active;
    target     = was_active
        ? (uint8_t) (file->implicit_claim.used | need)
        : need;

    chimera_vfs_implicit_owner(file, &iowner);
    memset(&probe, 0, sizeof(probe));
    probe.construct  = CHIMERA_CONSTRUCT_IMPLICIT;
    probe.klass      = CHIMERA_CLAIM_CLASS_ACCESS;
    probe.used       = target;
    probe.advertised = target;
    probe.owner      = iowner;
    probe.length     = UINT64_MAX;
    probe.break_cb   = chimera_vfs_implicit_break_cb;
    probe.cb_private = state;

    {
        struct chimera_vfs_claim *conflict = NULL;

        result = chimera_vfs_claim_admit_locked(file, &probe, &conflict);
    }

    if (result == CHIMERA_CLAIM_GRANTED) {
        /* Backend cover gate (CAP_LEASE): the implicit claim's bits must be
         * inside the node's aggregate token before the I/O proceeds.  Not
         * covered: park (want recorded so the union in flight includes it)
         * unless the backend refused or failed the bit lately -- then answer
         * with the status it stored, whatever the token state. */
        if (!file->bl_disabled && !chimera_vfs_token_covers(file->bl_held_used, need) &&
            chimera_vfs_claim_backend_capable(state)) {
            if (chimera_vfs_bl_refused_locked(file) & need) {
                enum chimera_vfs_error answer = file->bl_refused_status;

                repump = chimera_vfs_io_unpark_locked(file, request);
                evpl_mutex_unlock(&file->lock);
                if (repump) {
                    chimera_vfs_claim_pump_io(state, file);
                }
                request->io_lease_file = NULL;
                if (request->io_owns_lease_ref) {
                    chimera_vfs_state_put(state, file);
                }
                request->status = answer;
                request->complete(request);
                return;
            }
            request->io_want_need = need;
            file->bl_want_used   |= need;
            chimera_vfs_io_park_locked(file, request);
            request->io_lease_file = file;
            evpl_mutex_unlock(&file->lock);
            chimera_vfs_claim_backend_reeval(state, file);
            return;
        }

        if (!was_active) {
            file->implicit_claim = probe;
            chimera_vfs_claim_link_locked(file, &file->implicit_claim);
            file->implicit_active = 1;
            activated             = true;
        } else {
            file->implicit_claim.used       = target;
            file->implicit_claim.advertised = target;
        }
        file->implicit_inflight++;
        file->implicit_last_used = chimera_vfs_now_ticks();
        file->bl_last_used       = chimera_vfs_now_ticks();
        file->bl_idle_now        = 0;
        repump                   = chimera_vfs_io_unpark_locked(file, request);
        evpl_mutex_unlock(&file->lock);

        if (repump) {
            /* We were the barrier head; re-post the next in line. */
            chimera_vfs_claim_pump_io(state, file);
        }

        if (activated) {
            /* Reference for the claim itself, dropped by finish_drain. */
            chimera_vfs_state_get(state, file->fh, file->fh_len,
                                  file->fh_hash, false);
        }

        request->io_lease_file = file;
        if (need == CHIMERA_CLAIM_W) {
            struct chimera_claim_actor actor = { 0 };

            actor.owner = iowner;
            chimera_vfs_claim_trigger_fire(state, file, CHIMERA_TRIGGER_WRITE,
                                           &actor, 0);
        }
        request->io_next(request);
        return;
    }

    if (result == CHIMERA_CLAIM_DENIED) {
        repump = chimera_vfs_io_unpark_locked(file, request);
        evpl_mutex_unlock(&file->lock);
        if (repump) {
            chimera_vfs_claim_pump_io(state, file);
        }
        request->io_lease_file = NULL;
        if (request->io_owns_lease_ref) {
            chimera_vfs_state_put(state, file);
        }
        request->status = CHIMERA_VFS_EACCES;
        request->complete(request);
        return;
    }

    /* BREAKING: park atomically with the conflict observation, then drive
     * the recalls outside the lock (no lost wakeup). */
    chimera_vfs_io_park_locked(file, request);
    request->io_lease_file = file;
    evpl_mutex_unlock(&file->lock);

    if (chimera_vfs_claim_drive_breaks(state, file, &probe) !=
        CHIMERA_CLAIM_BREAKING) {
        chimera_vfs_claim_pump_io(state, file);
    }
} /* chimera_vfs_io_try */

SYMBOL_EXPORT void
chimera_vfs_io_claim_acquire(
    struct chimera_vfs_request       *request,
    const struct chimera_claim_actor *actor,
    void (                           *next )(
        struct chimera_vfs_request *request))
{
    struct chimera_vfs_state      *state = request->thread->vfs->vfs_state;
    struct chimera_vfs_file_state *file;
    const uint8_t                 *key_fh;
    uint32_t                       key_fh_len;
    uint64_t                       key_fh_hash;

    chimera_vfs_io_claim_key(request, &key_fh, &key_fh_len, &key_fh_hash);

    request->io_next       = next;
    request->io_lease_file = NULL;

    /* A claim-holding client supplies its own actor: no implicit claim is
     * held; a write fires read-cache invalidation for other holders (R61).
     * When an awaited-class sync grant (FUSE coherence=sync) is among the
     * victims, the writer PARKS until its break acks -- the invalidation
     * must be visible before the write returns, not merely begun. */
    if (actor) {
        if (request->opcode == CHIMERA_VFS_OP_WRITE) {
            chimera_vfs_claim_invalidate(state, key_fh, key_fh_len,
                                         key_fh_hash,
                                         CHIMERA_TRIGGER_WRITE, actor, 0);
            if (chimera_vfs_io_sync_gate(state, request, actor, next)) {
                return;
            }
        }
        next(request);
        return;
    }

    if (!state) {
        next(request);
        return;
    }

    /* Fast path: borrow the cached open handle's anchored reference (R65). */
    if (request->io_handle &&
        request->io_handle->cache_id != CHIMERA_VFS_OPEN_ID_SYNTHETIC) {
        struct chimera_vfs_open_handle *handle = request->io_handle;

        file = chimera_atomic_load_n(&handle->file_state, CHIMERA_MEMORY_ACQUIRE);
        if (!file) {
            struct chimera_vfs_file_state *expected = NULL;

            file = chimera_vfs_state_get(state, key_fh, key_fh_len,
                                         key_fh_hash, true);
            if (file &&
                !chimera_atomic_compare_exchange_n(&handle->file_state, &expected,
                                                   file, false, CHIMERA_MEMORY_ACQ_REL,
                                                   CHIMERA_MEMORY_ACQUIRE)) {
                chimera_vfs_state_put(state, file);
                file = expected;
            }
        }

        if (file) {
            request->io_owns_lease_ref = 0;
            chimera_vfs_io_try(state, file, request);
            return;
        }
    }

    file = chimera_vfs_state_get(state, key_fh, key_fh_len,
                                 key_fh_hash, true);
    if (!file) {
        next(request);
        return;
    }

    request->io_owns_lease_ref = 1;
    chimera_vfs_io_try(state, file, request);
} /* chimera_vfs_io_claim_acquire */

SYMBOL_EXPORT void
chimera_vfs_io_recall(
    struct chimera_vfs_request *request,
    const uint8_t              *fh,
    uint8_t                     fh_len,
    uint64_t                    fh_hash,
    int                         flush_only,
    void (                     *next )(
        struct chimera_vfs_request *request))
{
    struct chimera_vfs_state      *state = request->thread->vfs->vfs_state;
    struct chimera_vfs_file_state *file;

    request->io_next              = next;
    request->io_lease_file        = NULL;
    request->io_recall_all        = 1;
    request->io_recall_flush_only = flush_only ? 1 : 0;
    request->io_owns_lease_ref    = 1;

    if (!state || fh_len == 0) {
        next(request);
        return;
    }

    file = chimera_vfs_state_get(state, fh, fh_len, fh_hash, false);
    if (!file) {
        next(request);
        return;
    }

    chimera_vfs_io_try(state, file, request);
} /* chimera_vfs_io_recall */

SYMBOL_EXPORT void
chimera_vfs_io_recall_single(
    struct chimera_vfs_request *request,
    const uint8_t              *fh,
    uint8_t                     fh_len,
    uint64_t                    fh_hash,
    uint8_t                     retain,
    void (                     *next )(
        struct chimera_vfs_request *request))
{
    struct chimera_vfs_state      *state = request->thread->vfs->vfs_state;
    struct chimera_vfs_file_state *file;

    request->io_next           = next;
    request->io_lease_file     = NULL;
    request->io_recall_all     = 0;
    request->io_recall_single  = 1;
    request->io_recall_retain  = retain;
    request->io_owns_lease_ref = 1;

    if (!state || fh_len == 0) {
        next(request);
        return;
    }

    file = chimera_vfs_state_get(state, fh, fh_len, fh_hash, false);
    if (!file) {
        next(request);
        return;
    }

    chimera_vfs_io_try(state, file, request);
} /* chimera_vfs_io_recall_single */

SYMBOL_EXPORT void
chimera_vfs_io_claim_release(struct chimera_vfs_request *request)
{
    struct chimera_vfs_state      *state;
    struct chimera_vfs_file_state *file = request->io_lease_file;
    bool                           finish;

    if (!file) {
        return;
    }

    request->io_lease_file = NULL;
    state                  = request->thread->vfs->vfs_state;

    evpl_mutex_lock(&file->lock);
    if (file->implicit_inflight > 0) {
        file->implicit_inflight--;
    }
    finish = (file->implicit_inflight == 0 &&
              file->implicit_draining &&
              file->implicit_active);
    evpl_mutex_unlock(&file->lock);

    if (finish) {
        chimera_vfs_implicit_finish_drain(state, file);
    }

    if (request->io_owns_lease_ref) {
        chimera_vfs_state_put(state, file);
    }
} /* chimera_vfs_io_claim_release */

/* -------------------------------------------------------------------- */
/* Mandatory-lock I/O predicate                                         */
/* -------------------------------------------------------------------- */

SYMBOL_EXPORT bool
chimera_vfs_claim_io_denied(
    struct chimera_vfs_state         *state,
    const uint8_t                    *fh,
    uint8_t                           fh_len,
    uint64_t                          fh_hash,
    uint64_t                          offset,
    uint64_t                          length,
    bool                              is_write,
    const struct chimera_claim_actor *actor)
{
    struct chimera_vfs_file_state *file;
    struct chimera_vfs_claim      *cur;
    bool                           conflict = false;

    /* Zero-length reads are exempt (R25's carve-out, owned here). */
    if (!is_write && length == 0) {
        return false;
    }

    file = chimera_vfs_state_get(state, fh, fh_len, fh_hash, false);
    if (!file) {
        return false;
    }

    evpl_mutex_lock(&file->lock);
    for (cur = file->claims[CHIMERA_CLAIM_CLASS_RANGE]; cur; cur = cur->next) {
        if (cur->break_state == CHIMERA_CLAIM_BREAK_REVOKED) {
            continue;
        }
        if (!chimera_vfs_claim_range_overlap(cur->offset, cur->length,
                                             offset, length)) {
            continue;
        }
        if (cur->used & CHIMERA_CLAIM_LW) {
            /* Exclusive lock: blocks all I/O from other actors; the lock's
             * own actor (owner, its grant's lease key, or its very handle
             * -- the HOLDER-exempt MAND row) passes. */
            bool self = actor &&
                (chimera_claim_owner_equal(&cur->owner, &actor->owner) ||
                 chimera_claim_owner_same_lease(&cur->owner, &actor->owner) ||
                 (actor->op_handle && cur->op_handle == actor->op_handle));

            if (!self) {
                conflict = true;
                break;
            }
        } else {
            /* Shared lock: denies writes GLOBALLY, its own owner included
             * (MS-FSA). */
            if (is_write) {
                conflict = true;
                break;
            }
        }
    }
    evpl_mutex_unlock(&file->lock);

    chimera_vfs_state_put(state, file);
    return conflict;
} /* chimera_vfs_claim_io_denied */

/* -------------------------------------------------------------------- */
/* Idle reaper                                                          */
/* -------------------------------------------------------------------- */

static bool
chimera_vfs_claim_revoke_expired_breaks(
    struct chimera_vfs_state      *state,
    struct chimera_vfs_file_state *file)
{
    struct chimera_vfs_claim *expired[CHIMERA_VFS_CLAIM_MAX_BREAK_BATCH];
    struct chimera_vfs_claim *cur;
    int                       n = 0;
    int                       i;

    (void) state;

    evpl_mutex_lock(&file->lock);
    for (cur = file->claims[CHIMERA_CLAIM_CLASS_CACHE]; cur; cur = cur->next) {
        /* NFSv4 delegations are never force-revoked by the sweep: their
         * lifetime is governed by the NFSv4 client lease / CB_PATH_DOWN
         * path (DELEG6).  The sweep exists for SMB break-ack timeouts. */
        if (cur->owner.proto == CHIMERA_CLAIM_PROTO_NFSV4) {
            continue;
        }
        if (cur->break_state == CHIMERA_CLAIM_BREAK_BREAKING &&
            chimera_vfs_claim_deadline_passed(cur) &&
            n < CHIMERA_VFS_CLAIM_MAX_BREAK_BATCH) {
            expired[n++] = cur;
        }
    }
    evpl_mutex_unlock(&file->lock);

    for (i = 0; i < n; i++) {
        chimera_vfs_claim_revoke(expired[i]);
    }
    return n > 0;
} /* chimera_vfs_claim_revoke_expired_breaks */

SYMBOL_EXPORT void
chimera_vfs_state_reap_idle(
    struct chimera_vfs_state *state,
    uint64_t                  idle_ms)
{
#define CHIMERA_VFS_CLAIM_REAP_BATCH 256
    uint64_t now = chimera_vfs_now_ticks();
    int      b;

    for (b = 0; b < CHIMERA_VFS_STATE_NUM_SHARDS; b++) {
        struct chimera_vfs_state_shard *shard = &state->shards[b];
        struct chimera_vfs_file_state  *cand[CHIMERA_VFS_CLAIM_REAP_BATCH];
        struct chimera_vfs_file_state  *file;
        uint32_t                        s;
        int                             n = 0;
        int                             i;

        evpl_mutex_lock(&shard->lock);

        if (shard->count == 0) {
            evpl_mutex_unlock(&shard->lock);
            continue;
        }

        for (s = 0; s < shard->nslots && n < CHIMERA_VFS_CLAIM_REAP_BATCH; s++) {
            for (file = shard->slots[s];
                 file && n < CHIMERA_VFS_CLAIM_REAP_BATCH;
                 file = file->bucket_next) {
                if (file->implicit_active || file->io_wait_head ||
                    file->claims[CHIMERA_CLAIM_CLASS_CACHE] ||
                    file->bl_state != CHIMERA_VFS_BL_NONE ||
                    file->bl_retry) {
                    file->refcount++;
                    cand[n++] = file;
                }
            }
        }
        evpl_mutex_unlock(&shard->lock);

        for (i = 0; i < n; i++) {
            bool reapable;
            bool has_waiters;
            bool has_caching;
            bool retry;

            file = cand[i];

            evpl_mutex_lock(&file->lock);
            reapable = file->implicit_active &&
                !file->implicit_draining &&
                file->implicit_inflight == 0 &&
                chimera_vfs_claim_elapsed_ms(file->implicit_last_used, now) >=
                idle_ms;
            if (reapable) {
                file->implicit_draining = 1;
            }
            has_waiters = (file->io_wait_head != NULL);
            has_caching = (file->claims[CHIMERA_CLAIM_CLASS_CACHE] != NULL);
            evpl_mutex_unlock(&file->lock);

            if (has_caching) {
                chimera_vfs_claim_revoke_expired_breaks(state, file);
            }

            if (reapable) {
                chimera_vfs_implicit_finish_drain(state, file);
            } else if (has_waiters) {
                chimera_vfs_claim_pump_io(state, file);
            }

            /* A refusal that says "try again" means the request may succeed
             * later, so once its window has passed the file is asked again,
             * if a claim still needs the bit (the reeval decides).  The flag
             * makes such a file a candidate; any other refusal status is left
             * alone, and the next request that needs the bit asks.  If the
             * new request is refused the same way, the flag is set again.
             * While a wait gate holds a needed bit the reeval cannot ask, so
             * the flag stays for the next pass. */
            evpl_mutex_lock(&file->lock);
            retry = file->bl_retry &&
                chimera_vfs_claim_elapsed_ms(file->bl_refused_at, now) >=
                CHIMERA_VFS_BL_REFUSED_MS;
            if (retry && !file->bl_waiting) {
                file->bl_retry = 0;
            }
            if (retry ||
                /* An idle backend cover is released lazily: post the file so
                 * the service step re-derives the union and drops an empty,
                 * idle token (escalate-or-reuse keeps a live one). */
                (file->bl_state == CHIMERA_VFS_BL_HELD &&
                 chimera_vfs_claim_elapsed_ms(file->bl_last_used, now) >=
                 idle_ms)) {
                evpl_mutex_unlock(&file->lock);
                chimera_vfs_claim_backend_reeval(state, file);
            } else {
                evpl_mutex_unlock(&file->lock);
            }

            chimera_vfs_state_put(state, file);
        }
    }
#undef CHIMERA_VFS_CLAIM_REAP_BATCH
} /* chimera_vfs_state_reap_idle */

/* What the reaper does for a file that has been idle for long enough, now, for
 * the files of a mount that is going away: once it has gone, nothing can be
 * given back any more.  A file that something still uses is left alone. */
SYMBOL_EXPORT void
chimera_vfs_state_give_back_mount(
    struct chimera_vfs_state *state,
    const uint8_t            *mount_id)
{
    if (!state || !chimera_vfs_claim_backend_capable(state)) {
        return;
    }

    for (int b = 0; b < CHIMERA_VFS_STATE_NUM_SHARDS; b++) {
        struct chimera_vfs_state_shard *shard = &state->shards[b];
        struct chimera_vfs_file_state  *file, **found = NULL;
        uint32_t                        n = 0, cap = 0;

        evpl_mutex_lock(&shard->lock);
        for (uint32_t s = 0; shard->count && s < shard->nslots; s++) {
            for (file = shard->slots[s]; file; file = file->bucket_next) {
                if (memcmp(file->fh, mount_id, CHIMERA_VFS_MOUNT_ID_SIZE) != 0 ||
                    (!file->implicit_active && file->bl_state != CHIMERA_VFS_BL_HELD)) {
                    continue;
                }
                if (n == cap) {
                    cap   = cap ? cap * 2 : 64;
                    found = realloc(found, cap * sizeof(*found));
                    chimera_vfs_abort_if(!found, "out of memory giving back a mount's tokens");
                }
                file->refcount++;
                found[n++] = file;
            }
        }
        evpl_mutex_unlock(&shard->lock);

        for (uint32_t i = 0; i < n; i++) {
            bool drain;

            file = found[i];

            evpl_mutex_lock(&file->lock);
            drain = file->implicit_active && !file->implicit_draining &&
                file->implicit_inflight == 0;
            if (drain) {
                file->implicit_draining = 1;
            }
            if (file->bl_state == CHIMERA_VFS_BL_HELD) {
                /* The reeval takes this back when a claim needs the token. */
                file->bl_idle_now = 1;
            }
            evpl_mutex_unlock(&file->lock);

            if (drain) {
                chimera_vfs_implicit_finish_drain(state, file);
            } else {
                chimera_vfs_claim_backend_reeval(state, file);
            }
            chimera_vfs_state_put(state, file);
        }
        free(found);
    }
} /* chimera_vfs_state_give_back_mount */

/* A token protects cached file data, so only a regular file waits for one.
 * `mode` is the file type the caller already has (0 when it has none).  With
 * no type, the handle's cached attributes answer: an RCU read, no lock, no
 * backend call.  A handle's type never changes, so a cached type is never
 * stale.  When nobody knows, the answer is yes: the wait is right for any
 * file, only slower for a directory. */
SYMBOL_EXPORT bool
chimera_vfs_cover_is_regular(
    struct chimera_vfs_thread *thread,
    uint32_t                   mode,
    const uint8_t             *fh,
    int                        fh_len,
    uint64_t                   fh_hash)
{
    struct chimera_vfs_attrs cached;

    if ((mode & S_IFMT) == 0 && thread->vfs->vfs_attr_cache &&
        chimera_vfs_attr_cache_lookup(thread->vfs->vfs_attr_cache, fh_hash, fh,
                                      fh_len, &cached) == 0 &&
        (cached.va_set_mask & CHIMERA_VFS_ATTR_MODE)) {
        mode = cached.va_mode;
    }

    if ((mode & S_IFMT) == 0) {
        return true;
    }
    return S_ISREG(mode);
} /* chimera_vfs_cover_is_regular */

/* Take `need` into the node's token for the duration of one operation, then
 * call `next`.  `hold` says the operation keeps the cover until
 * chimera_vfs_io_cover_release (every caller so far passes true: the file
 * counter is the hold; false only waits for the cover and takes nothing).
 * `bound_ms` is how long the request may stay parked, measured from its first
 * park and tested whenever it resumes: CHIMERA_VFS_COVER_UNBOUNDED never gives
 * up, any other value answers ERETRY once it has passed.  A backend without
 * the token capability, or a file that is not a regular file, costs next to
 * nothing. */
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
        struct chimera_vfs_request *request))
{
    struct chimera_vfs_state      *state = request->thread->vfs->vfs_state;
    struct chimera_vfs_file_state *file;
    uint32_t                       mode = request->io_cover_mode;

    request->io_cover_mode    = 0; /* a hint is good for one acquire */
    request->io_next          = next;
    request->io_lease_file    = NULL;
    request->io_recall_all    = 0;
    request->io_recall_single = 0;
    request->io_recall_retain = 0;

    if (!state || fh_len <= 0 ||
        !chimera_vfs_backend_has_token(request->thread, fh, fh_len) ||
        !chimera_vfs_cover_is_regular(request->thread, mode, fh, fh_len, fh_hash)) {
        next(request);
        return;
    }

    file = chimera_vfs_state_get(state, fh, fh_len, fh_hash, true);
    if (!file) {
        next(request);
        return;
    }

    request->io_cover_need       = need;
    request->io_cover_hold       = hold ? 1 : 0;
    request->io_cover_bound_ms   = bound_ms;
    request->io_cover_park_ticks = 0;
    request->io_owns_lease_ref   = 1;
    chimera_vfs_io_cover_try(state, file, request);
} /* chimera_vfs_io_cover_acquire */

static void
chimera_vfs_io_cover_try(
    struct chimera_vfs_state      *state,
    struct chimera_vfs_file_state *file,
    struct chimera_vfs_request    *request)
{
    uint8_t need = request->io_cover_need;
    bool    repump;

    evpl_mutex_lock(&file->lock);

    if (!file->bl_cache_probed) {
        /* Resolve the file's cache mode before deciding anything: a file
         * nobody has asked about yet reads as "not a record file" until
         * then.  Only a cold file pays the extra lock round. */
        evpl_mutex_unlock(&file->lock);
        (void) chimera_vfs_claim_cache_mode(request->thread, file);
        evpl_mutex_lock(&file->lock);
    }

    if (file->bl_disabled || !chimera_vfs_claim_backend_capable(state) ||
        !file->bl_cache_probed || file->bl_cache_mode != CHIMERA_VFS_CACHE_RECORD) {
        /* The module does not arbitrate this file, or has not said so yet
         * (an unresolved module is no verdict, and nothing parks on it):
         * nothing to take. */
        repump = chimera_vfs_io_unpark_locked(file, request);
        evpl_mutex_unlock(&file->lock);
        if (repump) {
            chimera_vfs_claim_pump_io(state, file);
        }
        request->io_lease_file     = NULL;
        request->io_owns_lease_ref = 0;
        request->io_cover_need     = 0;
        chimera_vfs_state_put(state, file);
        request->io_next(request);
        return;
    }

    /* An escalation (more used bits, or deny bits) names the token it replaces
     * in prev_token.  The backend swaps it only when it grants the replacement;
     * a refused or waiting answer keeps the old one (see
     * chimera_vfs_bl_acquire_complete).  So a read need inside the held bits
     * may ride the old token while the escalation is in flight (bl_token != 0
     * tells it from a first acquire).  A write need may not: the answer can
     * install a deny, or come back without W, so it waits for it.  A token
     * that a recall drains or a release drops covers nothing. */
    if (((file->bl_state == CHIMERA_VFS_BL_HELD) ||
         (file->bl_state == CHIMERA_VFS_BL_ACQUIRING && file->bl_token != 0 &&
          !(need & CHIMERA_CLAIM_W))) &&
        chimera_vfs_token_covers(file->bl_held_used, need)) {
        /* Covered.  A holding operation is counted in: the target now
         * includes the bits, so the token stays until the operation has given
         * the count up.  A wait-only one takes nothing, and leaves the same
         * idle hold an I/O leaves. */
        if (request->io_cover_hold) {
            file->meta_w_inflight++;
            file->bl_idle_now = 0;
        }
        file->bl_last_used = chimera_vfs_now_ticks();
        repump             = chimera_vfs_io_unpark_locked(file, request);
        evpl_mutex_unlock(&file->lock);
        if (repump) {
            chimera_vfs_claim_pump_io(state, file);
        }
        request->io_lease_file     = NULL;
        request->io_owns_lease_ref = 0;
        if (request->io_cover_hold) {
            request->io_cover_file = file; /* the request's reference moves here */
        } else {
            request->io_cover_need = 0;
            chimera_vfs_state_put(state, file);
        }
        request->io_next(request);
        return;
    }

    if (chimera_vfs_bl_refused_locked(file) & need) {
        /* Refused or failed lately, whatever the token state: the same
         * answer an I/O gets, with the status the ask ended with. */
        enum chimera_vfs_error answer = file->bl_refused_status;

        repump = chimera_vfs_io_unpark_locked(file, request);
        evpl_mutex_unlock(&file->lock);
        if (repump) {
            chimera_vfs_claim_pump_io(state, file);
        }
        request->io_lease_file     = NULL;
        request->io_owns_lease_ref = 0;
        request->io_cover_need     = 0;
        chimera_vfs_state_put(state, file);
        request->status = answer;
        request->complete(request);
        return;
    }

    /* Not covered (a first acquire, an escalation and a need with W, recalling,
     * releasing, or a token without the bits).
     * The bound runs from the first park and is tested at every resume; the
     * idle sweep resumes every parked request, so no timer is needed. */
    if (request->io_cover_bound_ms != CHIMERA_VFS_COVER_UNBOUNDED) {
        uint64_t now = chimera_vfs_now_ticks();

        if (request->io_cover_park_ticks == 0) {
            request->io_cover_park_ticks = now ? now : 1;
        }
        if (chimera_vfs_claim_elapsed_ms(request->io_cover_park_ticks, now) >=
            request->io_cover_bound_ms) {
            /* Give up.  The backend request already in flight keeps the bits
             * it was sent with and its grant idles out; leaving the queue
             * drops this request's bits from the want, and only those. */
            repump = chimera_vfs_io_unpark_locked(file, request);
            evpl_mutex_unlock(&file->lock);
            chimera_vfs_claim_backend_reeval(state, file);
            if (repump) {
                chimera_vfs_claim_pump_io(state, file);
            }
            request->io_lease_file     = NULL;
            request->io_owns_lease_ref = 0;
            request->io_cover_need     = 0;
            chimera_vfs_state_put(state, file);
            request->status = CHIMERA_VFS_ERETRY;
            request->complete(request);
            return;
        }
    }
    request->io_want_need = need;
    file->bl_want_used   |= need;
    chimera_vfs_io_park_locked(file, request);
    request->io_lease_file = file;
    evpl_mutex_unlock(&file->lock);
    chimera_vfs_claim_backend_reeval(state, file);
} /* chimera_vfs_io_cover_try */

/* Give the count up as soon as the operation is done.  Safe to call when
 * nothing was taken.  Posts the service step; an empty, covered token is then
 * released by the HELD arm without the idle wait (bl_idle_now). */
SYMBOL_EXPORT void
chimera_vfs_io_cover_release(struct chimera_vfs_request *request)
{
    struct chimera_vfs_state      *state;
    struct chimera_vfs_file_state *file = request->io_cover_file;

    request->io_cover_need = 0;
    request->io_cover_file = NULL;
    if (!file) {
        return;
    }

    state = request->thread->vfs->vfs_state;

    evpl_mutex_lock(&file->lock);
    if (file->meta_w_inflight > 0) {
        file->meta_w_inflight--;
    }
    if (file->meta_w_inflight == 0) {
        file->bl_idle_now  = 1;
        file->bl_last_used = chimera_vfs_now_ticks();
    }
    evpl_mutex_unlock(&file->lock);

    chimera_vfs_claim_backend_reeval(state, file);
    chimera_vfs_state_put(state, file);
} /* chimera_vfs_io_cover_release */

/* The state of a cover wait that has no VFS request of its own. */
struct chimera_vfs_cover_wait_ctx {
    chimera_vfs_cover_wait_cb cb;
    void                     *private_data;
};

/* Both the covered and the refused or timed out exits land here: the cover
 * request is only a carrier, so free it and tell the caller. */
static void
chimera_vfs_cover_wait_finish(struct chimera_vfs_request *request)
{
    struct chimera_vfs_cover_wait_ctx ctx;
    struct chimera_vfs_thread        *thread = request->thread;
    enum chimera_vfs_error            result = request->status;

    memcpy(&ctx, request->plugin_data, sizeof(ctx));
    chimera_vfs_request_free(thread, request);
    ctx.cb(result, ctx.private_data);
} /* chimera_vfs_cover_wait_finish */

/* Carrier request for a wait: wait-only, so nothing outlives the callback. */
static void
chimera_vfs_cover_wait_start(
    struct chimera_vfs_request    *request,
    struct chimera_vfs_file_state *file,
    uint8_t                        need,
    uint32_t                       bound_ms,
    chimera_vfs_cover_wait_cb      cb,
    void                          *private_data)
{
    struct chimera_vfs_cover_wait_ctx ctx = { .cb = cb, .private_data = private_data };

    memcpy(request->plugin_data, &ctx, sizeof(ctx));
    request->status   = CHIMERA_VFS_OK;
    request->complete = chimera_vfs_cover_wait_finish;
    request->io_next  = chimera_vfs_cover_wait_finish;

    request->io_lease_file       = NULL;
    request->io_recall_all       = 0;
    request->io_recall_single    = 0;
    request->io_recall_retain    = 0;
    request->io_cover_mode       = 0;
    request->io_cover_need       = need;
    request->io_cover_hold       = 0;
    request->io_cover_bound_ms   = bound_ms;
    request->io_cover_park_ticks = 0;
    request->io_owns_lease_ref   = 1;
    chimera_vfs_io_cover_try(request->thread->vfs->vfs_state, file, request);
} /* chimera_vfs_cover_wait_start */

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
    void                          *private_data)
{
    struct chimera_vfs_state      *state = thread->vfs->vfs_state;
    struct chimera_vfs_file_state *file;
    struct chimera_vfs_request    *request;

    /* The same gates as the operations that hold a cover, ahead of any
     * allocation: a backend without a token pays nothing here, and a handle
     * known not to be a regular file is not covered.  An unknown type waits. */
    if (!state || fh_len <= 0 ||
        !chimera_vfs_backend_has_token(thread, fh, fh_len) ||
        !chimera_vfs_cover_is_regular(thread, 0, fh, fh_len, fh_hash)) {
        cb(CHIMERA_VFS_OK, private_data);
        return;
    }

    file = chimera_vfs_state_get(state, fh, fh_len, fh_hash, true);
    if (!file) {
        cb(CHIMERA_VFS_ERETRY, private_data);
        return;
    }

    request = chimera_vfs_request_alloc(thread, cred, fh, fh_len);
    if (CHIMERA_VFS_IS_ERR(request)) {
        chimera_vfs_state_put(state, file);
        cb(CHIMERA_VFS_PTR_ERR(request), private_data);
        return;
    }

    chimera_vfs_cover_wait_start(request, file, need, bound_ms, cb, private_data);
} /* chimera_vfs_cover_wait */

SYMBOL_EXPORT void
chimera_vfs_cover_wait_for_claim(
    struct chimera_vfs_thread     *thread,
    struct chimera_vfs_file_state *file,
    uint8_t                        need,
    uint32_t                       bound_ms,
    chimera_vfs_cover_wait_cb      cb,
    void                          *private_data)
{
    struct chimera_vfs_state   *state = thread->vfs->vfs_state;
    struct chimera_vfs_request *request;

    /* The caller holds the file, so it cannot go away; the wait needs a
     * reference of its own, which the carrier gives back when it ends. */
    chimera_vfs_state_ref(state, file);

    request = chimera_vfs_request_alloc(thread, NULL, file->fh, file->fh_len);
    if (CHIMERA_VFS_IS_ERR(request)) {
        chimera_vfs_state_put(state, file);
        cb(CHIMERA_VFS_PTR_ERR(request), private_data);
        return;
    }

    chimera_vfs_cover_wait_start(request, file, need, bound_ms, cb, private_data);
} /* chimera_vfs_cover_wait_for_claim */
