// SPDX-FileCopyrightText: 2026-2027 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#include "common/thread.h"
#include <stdlib.h>
#include <string.h>
#include <time.h>
#ifdef _WIN32
#include "common/platform.h"
#else  /* ifdef _WIN32 */
#include <unistd.h>
#endif /* ifdef _WIN32 */

#include <utlist.h>

#include "vfs_claim.h"
#include "vfs_claim_internal.h"
#include "vfs_internal.h"
#include "vfs_claim_metrics.h"
#include "vfs_procs.h"
#include "common/macros.h"

static void
chimera_vfs_release_wait_complete(
    enum chimera_vfs_error error_code,
    void                  *private_data);

/*
 * vfs_claim_backend.c — the CHIMERA_VFS_CAP_CLAIM_AGGREGATE projection.
 *
 * Two claim shapes cross the boundary (see vfs.h at CHIMERA_VFS_CAP_CLAIM_AGGREGATE):
 *
 *   AGGREGATE: one revocable per-node token per file covering the union of
 *   local holders — rev_used (R|W) + bind_deny (R|W|D).  Held lazily with
 *   escalate-or-reuse; every aggregate dispatch runs on the SERVICE thread
 *   (the VFS close thread) with one in-flight op per file.
 *
 *   RANGE: binding, per-owner, all-or-nothing records for byte-range locks,
 *   confirmed before the local grant's callback fires (optimistic local
 *   insert + rollback on refusal).  Dispatched on the acquirer's own thread
 *   when it has one, else via the service thread (the pending-queue pump).
 *
 * The recall path is fully asynchronous end to end: the backend invokes the
 * recall_cb captured at grant time from ANY context; we marshal to the
 * service thread, drive the trigger engine — which recalls the frontend
 * stacks (NFSv4 CB_RECALL, SMB OPLOCK_BREAK, the implicit claim's drain;
 * FUSE invalidation when it lands) through their existing break callbacks —
 * and acknowledge by releasing the token with the retained mask once the
 * local unions have actually shrunk.
 */

/* ------------------------------------------------------------------ */
/* Union computation                                                  */
/* ------------------------------------------------------------------ */

/* Compute the file's projection target from its local claims.  Caller holds
 * file->lock.  rev_used maps cache use onto data bits (CR->R, CW->W; not in
 * record mode, where the token holds data bits only) and
 * folds in the implicit claim and any parked implicit want; bind_deny is
 * the union of binding share-deny bits (R|W|D).  held_rev_out (optional)
 * reports the claim-derived union WITHOUT bl_want_used: a parked want is a
 * bit we are ASKING for, not one we hold, so a recall's drain-completion
 * check must ignore it — otherwise the parked I/O (waiting for the recall
 * to finish) and the recall ack (waiting for rev to shrink) deadlock.
 * The bits of linked open and range claims are kept apart in claim_rev_out
 * (optional): they are part of the target but not of held_rev_out.  Nothing
 * breaks such a claim, so a recall that waited for them would never drain;
 * the recall releases the token anyway and the claims' bits are asked for
 * again once the release completes, as for a parked want. */
static void
chimera_vfs_bl_target_locked(
    struct chimera_vfs_file_state *file,
    uint8_t                       *rev_used_out,
    uint8_t                       *bind_deny_out,
    uint8_t                       *held_rev_out,
    uint8_t                       *claim_rev_out)
{
    struct chimera_vfs_claim *cur;
    uint8_t                   rev    = 0;
    uint8_t                   crev   = 0;
    uint8_t                   deny   = 0;
    bool                      record = file->bl_cache_probed &&
        file->bl_cache_mode == CHIMERA_VFS_CACHE_RECORD;

    for (cur = file->claims[CHIMERA_CLAIM_CLASS_CACHE]; cur; cur = cur->next) {
        uint8_t u = cur->used;

        if (cur->break_state == CHIMERA_CLAIM_BREAK_REVOKED) {
            continue;
        }
        if (cur->reclaim_first) {
            /* A reclaimed claim: its record is asked for before the token. */
            continue;
        }
        if (!record && (u & CHIMERA_CLAIM_CR)) {
            rev |= CHIMERA_CLAIM_R;
        }
        if (!record && (u & CHIMERA_CLAIM_CW)) {
            rev |= CHIMERA_CLAIM_W;
        }
        /* Delegations carry data bits directly. */
        rev |= u & (CHIMERA_CLAIM_R | CHIMERA_CLAIM_W);
    }

    for (cur = file->claims[CHIMERA_CLAIM_CLASS_ACCESS]; cur; cur = cur->next) {
        if (cur->break_state == CHIMERA_CLAIM_BREAK_REVOKED) {
            continue;
        }
        if (cur->construct == CHIMERA_CONSTRUCT_IMPLICIT) {
            rev |= cur->used & (CHIMERA_CLAIM_R | CHIMERA_CLAIM_W);
            continue;
        }
        deny |= cur->denied & (CHIMERA_CLAIM_R | CHIMERA_CLAIM_W |
                               CHIMERA_CLAIM_D);
        /* In record mode an open keeps the token bits it holds, so a quiet
         * open does not let the token idle out under it. */
        if (record) {
            crev |= chimera_vfs_claim_token_bits(cur);
        }
    }

    /* The same for a byte-range lock: it keeps the bit it needs. */
    if (record) {
        for (cur = file->claims[CHIMERA_CLAIM_CLASS_RANGE]; cur; cur = cur->next) {
            crev |= chimera_vfs_claim_token_bits(cur);
        }
    }

    /* A metadata operation in flight needs W covered; it holds no claim. */
    if (file->meta_w_inflight) {
        rev |= CHIMERA_CLAIM_W;
    }

    if (held_rev_out) {
        *held_rev_out = rev;
    }
    if (claim_rev_out) {
        *claim_rev_out = crev;
    }
    *rev_used_out  = (uint8_t) (rev | crev | file->bl_want_used);
    *bind_deny_out = deny;
} /* chimera_vfs_bl_target_locked */

/* A linked open or range claim that would add a token bit in record mode.
 * Caller holds file->lock. */
static bool
chimera_vfs_bl_token_claims_locked(struct chimera_vfs_file_state *file)
{
    struct chimera_vfs_claim *cur;

    for (cur = file->claims[CHIMERA_CLAIM_CLASS_ACCESS]; cur; cur = cur->next) {
        if (chimera_vfs_claim_token_bits(cur)) {
            return true;
        }
    }
    for (cur = file->claims[CHIMERA_CLAIM_CLASS_RANGE]; cur; cur = cur->next) {
        if (chimera_vfs_claim_token_bits(cur)) {
            return true;
        }
    }
    return false;
} /* chimera_vfs_bl_token_claims_locked */

/* ------------------------------------------------------------------ */
/* Service queue                                                      */
/* ------------------------------------------------------------------ */

/* Tell the umounts that wait for this file's mount that there is something new
 * for the module.  Caller holds service_lock. */
static inline void
chimera_vfs_bl_note_work(
    struct chimera_vfs_state *state,
    const uint8_t            *fh)
{
    struct chimera_vfs_bl_watch *watch;

    for (watch = state->watches; unlikely(watch != NULL); watch = watch->next) {
        if (memcmp(fh, watch->mount_id, CHIMERA_VFS_MOUNT_ID_SIZE) == 0) {
            watch->news = true;
        }
    }
} /* chimera_vfs_bl_note_work */

/* Post `file` onto the service queue (idempotent).  Takes a file reference
 * that the service drain drops. */
static void
chimera_vfs_bl_post(
    struct chimera_vfs_state      *state,
    struct chimera_vfs_file_state *file)
{
    evpl_mutex_lock(&state->service_lock);
    if (!file->bl_work_queued) {
        chimera_vfs_bl_note_work(state, file->fh);
        file->bl_work_queued = 1;
        file->bl_work_next   = NULL;
        if (state->service_tail) {
            state->service_tail->bl_work_next = file;
        } else {
            state->service_head = file;
        }
        state->service_tail = file;
        /* Reference for the queue entry. */
        chimera_vfs_state_get(state, file->fh, file->fh_len, file->fh_hash,
                              false);
        /* Ring under service_lock: detach NULLs the doorbell under the same
         * lock, so a late post during teardown cannot ring a doorbell whose
         * eventfd the service thread has already closed. */
        if (state->service_doorbell) {
            evpl_ring_doorbell(state->service_doorbell);
        }
    }
    evpl_mutex_unlock(&state->service_lock);
} /* chimera_vfs_bl_post */

/* ------------------------------------------------------------------ */
/* Room in the module's window (service thread only)                  */
/* ------------------------------------------------------------------ */

/* The window that a request for `fh` from the service thread counts against, or
 * NULL when nothing limits it: the service thread is not the close thread (a
 * test can attach its own), or no module serves the handle, in which case the
 * request fails by itself. */
static struct chimera_vfs_close_slot *
chimera_vfs_bl_slot(
    struct chimera_vfs_state *state,
    const uint8_t            *fh,
    uint8_t                   fh_len)
{
    struct chimera_vfs_thread *thread = state->service_thread;
    struct chimera_vfs_module *module;

    if (!thread || !thread->close_slots) {
        return NULL;
    }

    /* A mount that is going away still gets its releases. */
    module = chimera_vfs_resolve_mount(thread, fh, fh_len, 0, NULL);

    return module ? chimera_vfs_close_slot_get(thread, module) : NULL;
} /* chimera_vfs_bl_slot */

static inline bool
chimera_vfs_bl_room(
    const struct chimera_vfs_close_slot *slot,
    enum chimera_vfs_window_class        klass)
{
    return !slot || chimera_vfs_close_slot_room(slot, klass);
} /* chimera_vfs_bl_room */

/* Put `file` aside until the slot has room for a request of the class.  This
 * does not post the file: that would ring the doorbell, and the service would
 * spin until something completed. */
static void
chimera_vfs_bl_defer(
    struct chimera_vfs_state      *state,
    struct chimera_vfs_close_slot *slot,
    struct chimera_vfs_file_state *file,
    enum chimera_vfs_window_class  klass)
{
    slot->waiting[klass] = 1;

    if (file->bl_deferred[klass]) {
        return;
    }

    /* Reference for the list.  The caller holds one, so this cannot miss. */
    chimera_vfs_state_ref(state, file);

    file->bl_deferred[klass]      = 1;
    file->bl_deferred_next[klass] = NULL;

    if (slot->deferred_tail[klass]) {
        slot->deferred_tail[klass]->bl_deferred_next[klass] = file;
    } else {
        slot->deferred_head[klass] = file;
    }
    slot->deferred_tail[klass] = file;
    state->bl_deferred_count[klass]++;
} /* chimera_vfs_bl_defer */

/* Take the first file off a list; its reference goes to the caller. */
static struct chimera_vfs_file_state *
chimera_vfs_bl_undefer(
    struct chimera_vfs_state      *state,
    struct chimera_vfs_close_slot *slot,
    enum chimera_vfs_window_class  klass)
{
    struct chimera_vfs_file_state *file;

    file = slot->deferred_head[klass];
    if (file) {
        slot->deferred_head[klass] = file->bl_deferred_next[klass];
        if (!slot->deferred_head[klass]) {
            slot->deferred_tail[klass] = NULL;
        }
        file->bl_deferred_next[klass] = NULL;
        file->bl_deferred[klass]      = 0;
        state->bl_deferred_count[klass]--;
        slot->taken[klass]++;
    }

    return file;
} /* chimera_vfs_bl_undefer */

/* Lazy module scan: the close thread attaches before backends register, so
 * the capability probe happens on first use.  The modules array is stable
 * once serving begins.  Two racing probes reach the same answer, so the
 * pair only needs release/acquire ordering -- the answer is published
 * before the probed flag, so a reader that sees probed sees the answer. */
static bool
chimera_vfs_bl_probe(
    struct chimera_vfs_state *state,
    uint64_t                  cap,
    _Atomic uint8_t          *probed,
    _Atomic uint8_t          *answer)
{
    uint8_t capable = 0;
    int     i;

    if (atomic_load_explicit(probed, memory_order_acquire)) {
        return atomic_load_explicit(answer, memory_order_relaxed);
    }
    if (!state->vfs) {
        return false;
    }
    for (i = 0; i < CHIMERA_VFS_MAX_MODULES; i++) {
        if (state->vfs->modules[i] &&
            (state->vfs->modules[i]->capabilities & cap)) {
            capable = 1;
            break;
        }
    }
    atomic_store_explicit(answer, capable, memory_order_relaxed);
    atomic_store_explicit(probed, 1, memory_order_release);
    return capable;
} /* chimera_vfs_bl_probe */

SYMBOL_EXPORT bool
chimera_vfs_claim_backend_capable(struct chimera_vfs_state *state)
{
    return chimera_vfs_bl_probe(state, CHIMERA_VFS_CAP_CLAIM_AGGREGATE,
                                &state->lease_probed, &state->lease_capable);
} /* chimera_vfs_claim_backend_capable */

SYMBOL_EXPORT bool
chimera_vfs_claim_backend_range_capable(struct chimera_vfs_state *state)
{
    return chimera_vfs_bl_probe(state, CHIMERA_VFS_CAP_CLAIM_RANGE,
                                &state->range_probed, &state->range_capable);
} /* chimera_vfs_claim_backend_range_capable */

SYMBOL_EXPORT bool
chimera_vfs_claim_backend_record_capable(struct chimera_vfs_state *state)
{
    return chimera_vfs_bl_probe(state, CHIMERA_VFS_CAP_CLAIM_RECORD,
                                &state->record_probed, &state->record_capable);
} /* chimera_vfs_claim_backend_record_capable */

SYMBOL_EXPORT bool
chimera_vfs_claim_backend_session_capable(struct chimera_vfs_state *state)
{
    return chimera_vfs_bl_probe(state, CHIMERA_VFS_CAP_CLAIM_SESSION,
                                &state->session_probed, &state->session_capable);
} /* chimera_vfs_claim_backend_session_capable */

/* The one place a module's capabilities become a cache mode.  It never reads
 * the per-file cache for the verdict. */
static enum chimera_vfs_cache_mode
chimera_vfs_cache_mode_from_caps(uint64_t caps)
{
    if (caps & CHIMERA_VFS_CAP_CLAIM_RECORD) {
        /* A record is requested only behind a token. */
        return (caps & CHIMERA_VFS_CAP_CLAIM_AGGREGATE)
               ? CHIMERA_VFS_CACHE_RECORD : CHIMERA_VFS_CACHE_NONE;
    }
    if ((caps & CHIMERA_VFS_CAP_SHARED_STORE) &&
        !(caps & CHIMERA_VFS_CAP_CLAIM_AGGREGATE)) {
        return CHIMERA_VFS_CACHE_NONE;
    }
    return CHIMERA_VFS_CACHE_LOCAL;
} /* chimera_vfs_cache_mode_from_caps */

SYMBOL_EXPORT bool
chimera_vfs_backend_has_token(
    struct chimera_vfs_thread *thread,
    const void                *fh,
    int                        fh_len)
{
    struct chimera_vfs_module *module;

    if (!chimera_vfs_claim_backend_capable(thread->vfs->vfs_state)) {
        return false;
    }
    module = chimera_vfs_get_module(thread, fh, fh_len);
    return module &&
           chimera_vfs_cache_mode_from_caps(module->capabilities) ==
           CHIMERA_VFS_CACHE_RECORD;
} /* chimera_vfs_backend_has_token */

SYMBOL_EXPORT enum chimera_vfs_cache_mode
chimera_vfs_claim_cache_mode(
    struct chimera_vfs_thread     *thread,
    struct chimera_vfs_file_state *file)
{
    enum chimera_vfs_cache_mode mode = CHIMERA_VFS_CACHE_LOCAL;
    struct chimera_vfs_module  *module;

    evpl_mutex_lock(&file->lock);
    if (file->bl_cache_probed) {
        mode = (enum chimera_vfs_cache_mode) file->bl_cache_mode;
        evpl_mutex_unlock(&file->lock);
        return mode;
    }
    evpl_mutex_unlock(&file->lock);

    /* Not gated on the mount going away: the answer is kept, and the mount stays
     * when its umount fails. */
    module = chimera_vfs_resolve_mount(thread, file->fh, file->fh_len, 0, NULL);
    if (module) {
        mode = chimera_vfs_cache_mode_from_caps(module->capabilities);
    }

    /* An unresolved module is not a verdict: ask again next time. */
    if (module) {
        evpl_mutex_lock(&file->lock);
        file->bl_cache_mode   = (uint8_t) mode;
        file->bl_cache_probed = 1;
        evpl_mutex_unlock(&file->lock);
    }
    return mode;
} /* chimera_vfs_claim_cache_mode */

SYMBOL_EXPORT void
chimera_vfs_claim_set_session_keep_ms(
    struct chimera_vfs_state *state,
    uint32_t                  keep_ms)
{
    state->keep_ms = keep_ms;
} /* chimera_vfs_claim_set_session_keep_ms */

SYMBOL_EXPORT void
chimera_vfs_claim_set_grace(
    struct chimera_vfs_state *state,
    bool                      open)
{
    if (!state) {
        return;
    }
    if (open) {
        atomic_store_explicit(&state->grace_open, true, memory_order_release);
    } else {
        /* The stamp is stored before the flag is cleared with release: a
         * reader that loads the flag with acquire and sees it clear then
         * reads this stamp, not an older one. */
        atomic_store_explicit(&state->grace_close_ticks, chimera_vfs_now_ticks(),
                              memory_order_relaxed);
        atomic_store_explicit(&state->grace_open, false, memory_order_release);
    }
} /* chimera_vfs_claim_set_grace */

/* The bits still inside the wait gate.  Caller holds file->lock.  An expired
 * gate is cleared here, so the bits are asked for again. */
static uint8_t
chimera_vfs_bl_gated_locked(struct chimera_vfs_file_state *file)
{
    if (!file->bl_waiting) {
        return 0;
    }
    if (chimera_vfs_claim_elapsed_ms(file->bl_waiting_at, chimera_vfs_now_ticks()) >=
        CHIMERA_VFS_BL_WAIT_GATE_MS) {
        file->bl_waiting = 0;
        return 0;
    }
    return file->bl_waiting;
} /* chimera_vfs_bl_gated_locked */

/* A cache record request parked on a file until the token covers it. */
struct chimera_vfs_bl_record {
    struct chimera_vfs_bl_record  *next;
    struct chimera_vfs_state      *state;
    struct chimera_vfs_file_state *file;
    struct chimera_vfs_claim      *claim;
    chimera_vfs_claim_record_cb_t  cb;
    void                          *private_data;
    struct chimera_vfs_thread     *thread;  /* the owner: cb runs here */
    struct chimera_vfs_thread     *dthread; /* the thread that dispatched */
    struct chimera_vfs_thread_call call;    /* hands the outcome to `thread` */
    struct chimera_claim_owner     owner;   /* copied at park time */
    uint8_t                        used;    /* the claim's bits, copied at park time */
    uint8_t                        need;    /* data bits the token must cover */
    bool                           reclaim; /* asked for with the reclaim flag, before the token */
    uint8_t                        outcome; /* carried by `call` */
    struct chimera_vfs_close_slot *slot;    /* holds a place in this window until dispatched */
};

/* A record recall the backend sent, parked on the file until the service
 * step matches it to the claim that holds the token. */
struct chimera_vfs_bl_rec_recall {
    struct chimera_vfs_bl_rec_recall *next;
    uint64_t                          token;
    uint8_t                           retain;
    uint64_t                          received; /* stopwatch ticks */
};

/* An empty cover is dropped once it has been idle long enough, or at once
 * when its last user was a metadata operation.  Caller holds file->lock. */
static bool
chimera_vfs_bl_idle_locked(
    struct chimera_vfs_state      *state,
    struct chimera_vfs_file_state *file)
{
    return file->bl_idle_now ||
           chimera_vfs_claim_elapsed_ms(file->bl_last_used,
                                        chimera_vfs_now_ticks()) >=
           state->implicit_idle_ms;
} /* chimera_vfs_bl_idle_locked */

/* A read cache record parked on a token that still holds the write bit.
 * A read delegation needs the I/O lock in read mode, not write mode, so the
 * token must shrink before this record can be asked for.  Caller holds
 * file->lock. */
static bool
chimera_vfs_bl_read_record_waiting_locked(struct chimera_vfs_file_state *file)
{
    struct chimera_vfs_bl_record *r;

    for (r = file->bl_record_head; r; r = r->next) {
        if (r->claim == NULL || r->claim->file != file ||
            r->claim->break_state != CHIMERA_CLAIM_BREAK_IDLE || r->reclaim) {
            continue;
        }
        if ((r->need & CHIMERA_CLAIM_R) != 0 && (r->need & CHIMERA_CLAIM_W) == 0) {
            return true;
        }
    }
    return false;
} /* chimera_vfs_bl_read_record_waiting_locked */

SYMBOL_EXPORT void
chimera_vfs_claim_backend_reeval(
    struct chimera_vfs_state      *state,
    struct chimera_vfs_file_state *file)
{
    uint8_t rev, deny, held_rev, claim_rev, gated, refused;
    bool    post = false;

    if (!state || !file || file->bl_disabled ||
        !chimera_vfs_claim_backend_capable(state)) {
        return;
    }

    evpl_mutex_lock(&file->lock);
    chimera_vfs_bl_target_locked(file, &rev, &deny, &held_rev, &claim_rev);
    gated   = chimera_vfs_bl_gated_locked(file);
    refused = chimera_vfs_bl_refused_locked(file);

    /* Whether a linked open or range lock counts depends on the cache mode,
     * which is resolved on the service thread.  Until it is, let that thread
     * decide: the first step resolves the mode and derives the target. */
    if (!file->bl_cache_probed && chimera_vfs_bl_token_claims_locked(file)) {
        post = true;
    }

    /* A parked record whose claim was released or revoked is never going to
     * be confirmed: have the service thread refuse it. */
    for (struct chimera_vfs_bl_record *pr = file->bl_record_head; pr; pr = pr->next) {
        if (pr->claim->file != file ||
            pr->claim->break_state != CHIMERA_CLAIM_BREAK_IDLE) {
            post = true;
            break;
        }
    }

    switch (file->bl_state) {
        case CHIMERA_VFS_BL_NONE:
            post |= ((rev & ~gated & ~refused) | deny) != 0;
            break;
        case CHIMERA_VFS_BL_HELD:
            /* The cover release asked for an immediate drop of an empty
             * token.  A claim that keeps the token cancels that, so its own
             * later release does not drop the token without the idle wait. */
            if ((rev | deny) != 0) {
                file->bl_idle_now = 0;
            }
            /* Escalate when the union outgrew the cover; shrink is lazy
             * (the reaper posts an idle file here; the step below drops an
             * empty idle token).  A refused bit is not re-requested while
             * its refusal is remembered (a recall, a release and the end of
             * the window all clear it). */
            post = post ||
                ((rev & ~chimera_vfs_token_effective(file->bl_held_used)) & ~refused & ~gated) !=
                0 ||
                (deny & ~file->bl_held_deny) != 0 ||
                /* the step gives the write bit back for it */
                ((file->bl_held_used & CHIMERA_CLAIM_W) != 0 && (rev & CHIMERA_CLAIM_W) == 0 &&
                 chimera_vfs_bl_read_record_waiting_locked(file)) ||
                ((rev | deny) == 0 && chimera_vfs_bl_idle_locked(state, file));
            break;
        case CHIMERA_VFS_BL_RECALLING:
            /* Completion check: the drain is done when the HELD union fits
             * the recall's retained mask (binding denials cannot be drained
             * and stall the recall — documented posture; parked wants and
             * the bits of open and range claims are excluded, see
             * bl_target_locked). */
            post = post || ((held_rev & ~file->bl_recall_retain) == 0 && deny == 0);
            break;
        default:
            break;
    } /* switch */

    /* A read record cannot be had while something needs the write bit,
     * whatever the token is doing: have the step refuse it. */
    if ((rev & CHIMERA_CLAIM_W) && chimera_vfs_bl_read_record_waiting_locked(file)) {
        post = true;
    }
    evpl_mutex_unlock(&file->lock);

    if (post) {
        chimera_vfs_bl_post(state, file);
    }
} /* chimera_vfs_claim_backend_reeval */

/* ------------------------------------------------------------------ */
/* Cache records                                                      */
/* ------------------------------------------------------------------ */


/* The record of a reclaimed claim was granted or refused: the claim's data bits
 * now go into the token target.  Caller holds no lock; the claim's memory is
 * valid until the record callback fires. */
static void
chimera_vfs_bl_reclaim_lift(
    struct chimera_vfs_state      *state,
    struct chimera_vfs_file_state *file,
    struct chimera_vfs_claim      *claim)
{
    evpl_mutex_lock(&file->lock);
    if (claim->file == file) {
        claim->reclaim_first = 0;
    }
    evpl_mutex_unlock(&file->lock);
    chimera_vfs_claim_backend_reeval(state, file);
} /* chimera_vfs_bl_reclaim_lift */

static void
chimera_vfs_bl_record_finish(
    struct chimera_vfs_bl_record *r,
    uint8_t                       outcome)
{
    struct chimera_vfs_state      *state = r->state;
    struct chimera_vfs_file_state *file  = r->file;

    r->cb(outcome, r->private_data);
    chimera_vfs_state_put(state, file); /* the request's reference */
    free(r);
} /* chimera_vfs_bl_record_finish */

static void
chimera_vfs_bl_record_finish_call(void *private_data)
{
    struct chimera_vfs_bl_record *r = private_data;

    chimera_vfs_bl_record_finish(r, r->outcome);
} /* chimera_vfs_bl_record_finish_call */

/* Decide the record from `thread`, the thread this code runs on.  The
 * callback runs on the thread that asked: when that is another thread, the
 * outcome is handed over, so nothing the caller owns is touched from here. */
static void
chimera_vfs_bl_record_deliver(
    struct chimera_vfs_bl_record *r,
    struct chimera_vfs_thread    *thread,
    uint8_t                       outcome)
{
    if (thread == r->thread) {
        chimera_vfs_bl_record_finish(r, outcome);
        return;
    }

    r->outcome           = outcome;
    r->call.fn           = chimera_vfs_bl_record_finish_call;
    r->call.private_data = r;
    chimera_vfs_thread_call_post(r->thread, &r->call);
} /* chimera_vfs_bl_record_deliver */

static void
chimera_vfs_bl_record_complete(
    enum chimera_vfs_error                     error_code,
    uint8_t                                    granted,
    uint64_t                                   token,
    const struct chimera_claim_range_conflict *conflict,
    void                                      *private_data)
{
    struct chimera_vfs_bl_record  *r     = private_data;
    struct chimera_vfs_state      *state = r->state;
    struct chimera_vfs_file_state *file  = r->file;
    uint8_t                        said  = conflict ? conflict->outcome
                                                    : CHIMERA_VFS_CLAIM_OUTCOME_DEFAULT;
    uint8_t                        outcome  = CHIMERA_VFS_CLAIM_OUTCOME_REFUSED;
    bool                           attached = false;
    bool                           recall_waiting;

    if (error_code == CHIMERA_VFS_OK) {
        if (said == CHIMERA_VFS_CLAIM_OUTCOME_WAITING) {
            outcome = CHIMERA_VFS_CLAIM_OUTCOME_WAITING;
        } else if (said != CHIMERA_VFS_CLAIM_OUTCOME_REFUSED && granted && token) {
            outcome = CHIMERA_VFS_CLAIM_OUTCOME_GRANTED;
        }
    }

    /* Attach under file->lock, in the same critical section that checks
     * the claim is still ours: a release that unlinked it, or a local
     * conflict that started to break it, makes the record useless.  The
     * in-flight count drops in the same section, so a recall that finds the
     * count at zero knows no token is about to be attached. */
    evpl_mutex_lock(&file->lock);
    if (outcome == CHIMERA_VFS_CLAIM_OUTCOME_GRANTED &&
        r->claim->file == file &&
        r->claim->break_state == CHIMERA_CLAIM_BREAK_IDLE) {
        r->claim->backend_token = token;
        attached                = true;
    }
    if (file->bl_rec_inflight > 0) {
        file->bl_rec_inflight--;
    }
    recall_waiting = (file->bl_rec_recall_head != NULL);
    evpl_mutex_unlock(&file->lock);

    if (outcome == CHIMERA_VFS_CLAIM_OUTCOME_GRANTED && !attached) {
        (void) chimera_vfs_claim_backend_release_record_wait(state, file,
                                                             token, NULL);
        outcome = CHIMERA_VFS_CLAIM_OUTCOME_REFUSED;
    }

    if (r->reclaim && outcome != CHIMERA_VFS_CLAIM_OUTCOME_WAITING) {
        chimera_vfs_bl_reclaim_lift(state, file, r->claim);
    }

    if (recall_waiting) {
        chimera_vfs_claim_metrics_count(state, CHIMERA_VFS_CLAIM_RECALL_HELD);
        /* A recall arrived while this request was in flight: run it now that
         * the token is attached.  A plain open with no recall costs no wake. */
        chimera_vfs_bl_post(state, file);
    }

    chimera_vfs_bl_record_deliver(r, r->dthread, outcome);
} /* chimera_vfs_bl_record_complete */

/* The queued releases of the file have reached the backend: ask for the record. */
static void
chimera_vfs_bl_record_dispatch(void *private_data)
{
    struct chimera_vfs_bl_record  *r    = private_data;
    struct chimera_vfs_file_state *file = r->file;
    struct chimera_vfs_close_slot *slot = r->slot;

    r->slot = NULL;

    chimera_vfs_claim_acquire_backend(r->dthread, file->fh, file->fh_len,
                                      file->fh_hash,
                                      CHIMERA_VFS_CLAIM_KLASS_RECORD,
                                      r->used, 0, 0, 0, SEEK_SET, 0, 0,
                                      &r->owner, 0, NULL,
                                      chimera_vfs_claim_backend_record_recall,
                                      r->state,
                                      chimera_vfs_bl_record_complete, r);

    /* The request is counted by itself now, or it is over; `r` may be gone. */
    if (slot) {
        chimera_vfs_close_slot_done(slot, CHIMERA_VFS_WINDOW_ACQUIRE);
    }
} /* chimera_vfs_bl_record_dispatch */

/* Decide every parked record request of `file` that can be decided now, from
 * `thread`, the calling thread: the backend request and the flush are
 * allocated on it and complete on it.  A request is taken off the list under
 * file->lock, so each is dispatched or finished exactly once.
 *
 * On the service thread a request that could be dispatched stays parked while
 * the module's window has no room for it, and the file waits for that room. */
static void
chimera_vfs_bl_pump_records(
    struct chimera_vfs_thread     *thread,
    struct chimera_vfs_state      *state,
    struct chimera_vfs_file_state *file)
{
    struct chimera_vfs_close_slot *slot = NULL;

    if (thread == state->service_thread) {
        slot = chimera_vfs_bl_slot(state, file->fh, file->fh_len);
    }

    for (;;) {
        struct chimera_vfs_bl_record *r, **pp;
        uint8_t                       action = 0; /* 1 dispatch, 2 refuse, 3 wait */
        uint8_t                       gated, refused, wanted, deny;
        bool                          room = chimera_vfs_bl_room(slot, CHIMERA_VFS_WINDOW_ACQUIRE);
        bool                          held = false;

        evpl_mutex_lock(&file->lock);
        gated   = chimera_vfs_bl_gated_locked(file);
        refused = chimera_vfs_bl_refused_locked(file);
        chimera_vfs_bl_target_locked(file, &wanted, &deny, NULL, NULL);
        for (pp = &file->bl_record_head; (r = *pp) != NULL; pp = &r->next) {
            if (r->claim->file != file ||
                r->claim->break_state != CHIMERA_CLAIM_BREAK_IDLE) {
                /* Released or revoked while parked: nothing is left to confirm. */
                action = 2;
            } else if (r->reclaim) {
                /* A reclaim does not wait for the token, and a refusal or a
                 * gate on the token's bits does not apply to it. */
                action = 1;
            } else if (file->bl_disabled || (r->need & refused)) {
                action = 2;
            } else if (!(r->need & CHIMERA_CLAIM_W) &&
                       (wanted & CHIMERA_CLAIM_W)) {
                /* A read record cannot be had while the token holds the write
                 * bit, and something here still needs it, such as a write open
                 * that stays until its client closes it.  That client may be
                 * waiting for this very answer, so refuse now.  The token gives
                 * the bit back (chimera_vfs_claim_backend_reeval) only for the
                 * records this leaves parked. */
                action = 2;
            } else if (file->bl_state == CHIMERA_VFS_BL_HELD &&
                       chimera_vfs_token_covers(file->bl_held_used, r->need) &&
                       ((r->need & CHIMERA_CLAIM_W) != 0 ||
                        (file->bl_held_used & CHIMERA_CLAIM_W) == 0)) {
                action = 1;
            } else if (r->need & gated) {
                action = 3;
            }
            if (action == 1 && !room) {
                action = 0;
                held   = true;
            }
            if (action) {
                *pp     = r->next;
                r->next = NULL;
                break;
            }
        }
        if (action == 1) {
            file->bl_rec_inflight++;
        }
        evpl_mutex_unlock(&file->lock);

        if (!action) {
            if (held) {
                chimera_vfs_bl_defer(state, slot, file, CHIMERA_VFS_WINDOW_ACQUIRE);
            }
            return;
        }
        if (action == 2) {
            if (r->reclaim) {
                chimera_vfs_bl_reclaim_lift(state, file, r->claim);
            }
            chimera_vfs_bl_record_deliver(r, thread, CHIMERA_VFS_CLAIM_OUTCOME_REFUSED);
        } else if (action == 3) {
            chimera_vfs_bl_record_deliver(r, thread, CHIMERA_VFS_CLAIM_OUTCOME_WAITING);
        } else {
            r->dthread = thread;
            if (slot) {
                /* The request may have to wait for the file's releases, so take
                 * its place now. */
                r->slot = slot;
                slot->count[CHIMERA_VFS_WINDOW_ACQUIRE]++;
            }
            chimera_vfs_claim_backend_flush_releases(thread, state, file,
                                                     chimera_vfs_bl_record_dispatch, r);
        }
    }
} /* chimera_vfs_bl_pump_records */

/*
 * Ask the backend to confirm `claim`, a cache claim the caller has linked,
 * as a record.  The request parks on the file until the token covers the
 * claim's data bits (the token step runs because the claim is linked: its
 * bits are in the target), then the record is requested.  The claim's memory
 * must stay valid until `cb` fires; `cb` fires exactly once, on any thread.
 */
static void
chimera_vfs_claim_record_ask(
    struct chimera_vfs_thread     *thread,
    struct chimera_vfs_state      *state,
    struct chimera_vfs_file_state *file,
    struct chimera_vfs_claim      *claim,
    chimera_vfs_claim_record_cb_t  cb,
    void                          *private_data,
    bool                           reclaim)
{
    struct chimera_vfs_bl_record *r, **pp;
    struct chimera_claim_owner    owner;
    uint8_t                       used;

    if (!chimera_vfs_claim_backend_record_capable(state) ||
        !chimera_vfs_claim_backend_capable(state)) {
        if (reclaim) {
            chimera_vfs_bl_reclaim_lift(state, file, claim);
        }
        cb(CHIMERA_VFS_CLAIM_OUTCOME_REFUSED, private_data);
        return;
    }

    /* Snapshot the claim under the lock: the record carries its own copy of
     * the bits and the owner, and is decided from those. */
    evpl_mutex_lock(&file->lock);
    if (claim->file != file) {
        evpl_mutex_unlock(&file->lock);
        cb(CHIMERA_VFS_CLAIM_OUTCOME_REFUSED, private_data);
        return;
    }
    used  = claim->used;
    owner = claim->owner;
    if (claim->record_session_id) {
        owner.session_id = claim->record_session_id;
    }
    evpl_mutex_unlock(&file->lock);

    /* A record with no data bits needs no token and would wait for one that
     * never comes. */
    if (!(used & (CHIMERA_CLAIM_R | CHIMERA_CLAIM_W))) {
        if (reclaim) {
            chimera_vfs_bl_reclaim_lift(state, file, claim);
        }
        cb(CHIMERA_VFS_CLAIM_OUTCOME_REFUSED, private_data);
        return;
    }

    r               = calloc(1, sizeof(*r));
    r->state        = state;
    r->file         = file;
    r->claim        = claim;
    r->cb           = cb;
    r->private_data = private_data;
    r->thread       = thread;
    r->owner        = owner;
    r->used         = used;
    r->need         = used & (CHIMERA_CLAIM_R | CHIMERA_CLAIM_W);
    r->reclaim      = reclaim;
    if (reclaim) {
        r->owner.flags |= CHIMERA_CLAIM_OWNER_RECLAIM;
    }

    chimera_vfs_state_get(state, file->fh, file->fh_len, file->fh_hash, false);

    evpl_mutex_lock(&file->lock);
    for (pp = &file->bl_record_head; *pp; pp = &(*pp)->next) {
    }
    *pp = r;
    evpl_mutex_unlock(&file->lock);

    chimera_vfs_claim_backend_reeval(state, file);
    chimera_vfs_bl_pump_records(thread, state, file);
} /* chimera_vfs_claim_record_ask */

SYMBOL_EXPORT void
chimera_vfs_claim_record_acquire(
    struct chimera_vfs_thread     *thread,
    struct chimera_vfs_state      *state,
    struct chimera_vfs_file_state *file,
    struct chimera_vfs_claim      *claim,
    chimera_vfs_claim_record_cb_t  cb,
    void                          *private_data)
{
    chimera_vfs_claim_record_ask(thread, state, file, claim, cb, private_data, false);
} /* chimera_vfs_claim_record_acquire */

/*
 * Like chimera_vfs_claim_record_acquire, for a claim that is being reclaimed
 * after a restart.  The claim was linked with reclaim_first set, so its data
 * bits are not in the token target.  The record is asked for at once, with the
 * reclaim flag and the claim's session id, without waiting for the token.  On
 * a grant or a refusal reclaim_first is cleared and the file is re-evaluated,
 * so the token is asked for as usual.  On a waiting answer the field stays
 * set: the caller drops the claim, and no record is held.  `cb` fires exactly
 * once, on the thread that asked.
 */
SYMBOL_EXPORT void
chimera_vfs_claim_record_reclaim(
    struct chimera_vfs_thread     *thread,
    struct chimera_vfs_state      *state,
    struct chimera_vfs_file_state *file,
    struct chimera_vfs_claim      *claim,
    chimera_vfs_claim_record_cb_t  cb,
    void                          *private_data)
{
    chimera_vfs_claim_record_ask(thread, state, file, claim, cb, private_data, true);
} /* chimera_vfs_claim_record_reclaim */


/* ------------------------------------------------------------------ */
/* Share records (CHIMERA_VFS_CAP_CLAIM_SHARE)                        */
/* ------------------------------------------------------------------ */

/* One share operation on a file, queued on the ordered FIFO and then on the
 * active list while the backend has it.  A share record is addressed by owner
 * and removed by owner, not by a token, so the queue carries a snapshot of the
 * owner and masks.  At most one operation per file and claim session is in
 * flight, so an update never overtakes the acquire or release before it and a
 * release never overtakes an update.  Operations of different sessions run
 * side by side, but one that asks for something never overtakes an earlier
 * release or shrink (chimera_vfs_bl_share_waits_for). */
struct chimera_vfs_bl_share {
    struct chimera_vfs_bl_share     *next;
    struct chimera_vfs_state        *state;
    struct chimera_vfs_file_state   *file;
    struct chimera_vfs_claim        *claim;   /* NULL for a release or test */
    struct chimera_claim_owner       owner;
    uint64_t                         token;    /* release: generation to match */
    uint64_t                         prev_token; /* update: the claim's record generation */
    uint8_t                          access;
    uint8_t                          deny;
    uint8_t                          flags;   /* CHIMERA_VFS_CLAIM_RECLAIM / TEST */
    uint8_t                          reclaim;  /* a reclaim acquire */
    uint8_t                          test;     /* a share test: no claim */
    uint8_t                          update;   /* apply masks when granted */
    uint8_t                          shrink;   /* an update that only gives up */
    uint8_t                          turnback; /* a shrink undoing a refused widening */
    uint8_t                          release;  /* release the owner's record */
    uint8_t                          klass;    /* the window class whose place it has taken */
    uint8_t                          outcome;
    struct chimera_vfs_thread       *thread;   /* thread to deliver cb on */
    struct chimera_vfs_thread       *dthread;  /* thread it was dispatched on */
    chimera_vfs_claim_record_cb_t    cb;
    void                            *private_data;
    struct chimera_vfs_thread_call   call;
    /* Links the requests one pump pass is about to dispatch. */
    struct chimera_vfs_bl_share     *dispatch_next;
    /* An acquire or reclaim: the release of the record it may be granted,
     * allocated up front so that releasing never needs an allocation. */
    struct chimera_vfs_bl_share     *rel;
    /* A release the backend failed: how often, when last, and how long to
     * wait before the next attempt. */
    uint32_t                         attempts;
    uint32_t                         retry_ms;
    /* The id of the last umount watch that hurried it (0: none), so that each
     * umount gives it one extra attempt, whenever it fails. */
    uint32_t                         hurried_by;
    uint64_t                         failed_at; /* stopwatch ticks */
    /* A release or shrink someone waits for: counted down once, when the
     * backend first answers.  NULL when unwaited. */
    struct chimera_vfs_release_wait *wait;
};

#define CHIMERA_VFS_BL_SHARE_RETRY_MIN_MS 1000
#define CHIMERA_VFS_BL_SHARE_RETRY_MAX_MS 30000

SYMBOL_EXPORT bool
chimera_vfs_claim_share_capable(struct chimera_vfs_state *state)
{
    if (!state) {
        return false;
    }
    return chimera_vfs_bl_probe(state, CHIMERA_VFS_CAP_CLAIM_SHARE,
                                &state->share_probed, &state->share_capable);
} /* chimera_vfs_claim_share_capable */

/* Does the module serving this file arbitrate share claims?  Resolved per
 * file and cached; an unresolved module is asked again next time. */
static bool
chimera_vfs_bl_share_file_capable(
    struct chimera_vfs_thread     *thread,
    struct chimera_vfs_state      *state,
    struct chimera_vfs_file_state *file)
{
    struct chimera_vfs_module *module;
    bool                       capable;

    if (!state || !file || !chimera_vfs_claim_share_capable(state)) {
        return false;
    }
    if (!thread) {
        thread = state->service_thread;
    }
    if (!thread) {
        return false;
    }

    evpl_mutex_lock(&file->lock);
    if (file->bl_share_probed) {
        capable = !file->bl_share_disabled;
        evpl_mutex_unlock(&file->lock);
        return capable;
    }
    evpl_mutex_unlock(&file->lock);

    /* Not gated on the mount going away: without the module an open would be
     * answered as granted with no record, and would stay so when the umount
     * fails. */
    module = chimera_vfs_resolve_mount(thread, file->fh, file->fh_len, 0, NULL);
    if (!module) {
        return false;
    }
    capable = (module->capabilities & CHIMERA_VFS_CAP_CLAIM_SHARE) != 0;

    evpl_mutex_lock(&file->lock);
    file->bl_share_probed   = 1;
    file->bl_share_disabled = capable ? 0 : 1;
    evpl_mutex_unlock(&file->lock);
    return capable;
} /* chimera_vfs_bl_share_file_capable */

static uint8_t
chimera_vfs_bl_share_outcome(
    enum chimera_vfs_error                     error_code,
    const struct chimera_claim_range_conflict *conflict)
{
    uint8_t said = conflict ? conflict->outcome : CHIMERA_VFS_CLAIM_OUTCOME_DEFAULT;

    if (error_code == CHIMERA_VFS_ERETRY ||
        (error_code != CHIMERA_VFS_OK && said == CHIMERA_VFS_CLAIM_OUTCOME_WAITING)) {
        return CHIMERA_VFS_CLAIM_OUTCOME_WAITING;
    }
    if (error_code != CHIMERA_VFS_OK) {
        /* A backend failure is not a share conflict: only a refusal the module
         * actually decided maps to SHARE_DENIED.  Transient failures and a
         * stale handle ask the client to retry with NFS4ERR_DELAY instead of
         * misreporting them as NFS4ERR_SHARE_DENIED; explicit request errors
         * stay refusals. */
        switch (error_code) {
            case CHIMERA_VFS_EINVAL:
            case CHIMERA_VFS_ENOTSUP:
            case CHIMERA_VFS_EACCES:
            case CHIMERA_VFS_EPERM:
            case CHIMERA_VFS_ENOENT:
                return CHIMERA_VFS_CLAIM_OUTCOME_REFUSED;
            default:
                return CHIMERA_VFS_CLAIM_OUTCOME_WAITING;
        } /* switch */
    }
    if (said == CHIMERA_VFS_CLAIM_OUTCOME_WAITING) {
        return CHIMERA_VFS_CLAIM_OUTCOME_WAITING;
    }
    if (said == CHIMERA_VFS_CLAIM_OUTCOME_REFUSED) {
        return CHIMERA_VFS_CLAIM_OUTCOME_REFUSED;
    }
    return CHIMERA_VFS_CLAIM_OUTCOME_GRANTED;
} /* chimera_vfs_bl_share_outcome */

static void
chimera_vfs_bl_share_finish(
    struct chimera_vfs_bl_share *r,
    uint8_t                      outcome)
{
    struct chimera_vfs_state        *state = r->state;
    struct chimera_vfs_file_state   *file  = r->file;
    struct chimera_vfs_release_wait *wait  = r->wait;

    if (r->cb) {
        r->cb(outcome, r->private_data);
    } else if (outcome != CHIMERA_VFS_CLAIM_OUTCOME_GRANTED && !r->test) {
        chimera_vfs_error("share record %s failed (outcome %u, fh_hash %llx): "
                          "the backend record may be stale until the next change",
                          r->release ? "release" :
                          (r->update ? "update" : "acquire"),
                          outcome,
                          (unsigned long long) file->fh_hash);
    }
    chimera_vfs_state_put(state, file); /* the request's reference */
    free(r->rel); /* the reservation of an acquire that granted nothing */
    free(r);
    if (wait) {
        chimera_vfs_release_wait_complete(CHIMERA_VFS_OK, wait);
    }
} /* chimera_vfs_bl_share_finish */

static void
chimera_vfs_bl_share_finish_call(void *private_data)
{
    struct chimera_vfs_bl_share *r = private_data;

    chimera_vfs_bl_share_finish(r, r->outcome);
} /* chimera_vfs_bl_share_finish_call */

static void
chimera_vfs_bl_share_deliver(
    struct chimera_vfs_bl_share *r,
    struct chimera_vfs_thread   *thread,
    uint8_t                      outcome)
{
    if (!r->cb || r->thread == thread) {
        chimera_vfs_bl_share_finish(r, outcome);
        return;
    }
    r->outcome           = outcome;
    r->call.fn           = chimera_vfs_bl_share_finish_call;
    r->call.private_data = r;
    chimera_vfs_thread_call_post(r->thread, &r->call);
} /* chimera_vfs_bl_share_deliver */

/* Append `r` to the file's share FIFO.  Caller holds file->lock. */
static void
chimera_vfs_bl_share_link_locked(
    struct chimera_vfs_file_state *file,
    struct chimera_vfs_bl_share   *r)
{
    r->next = NULL;
    if (file->bl_share_tail) {
        file->bl_share_tail->next = r;
    } else {
        file->bl_share_head = r;
    }
    file->bl_share_tail = r;
} /* chimera_vfs_bl_share_link_locked */

/* Take a request the backend has answered off the active list.  Caller holds
 * file->lock. */
static void
chimera_vfs_bl_share_unlink_active_locked(
    struct chimera_vfs_file_state *file,
    struct chimera_vfs_bl_share   *r)
{
    struct chimera_vfs_bl_share **pp;

    for (pp = &file->bl_share_active; *pp != r; pp = &(*pp)->next) {
    }
    *pp = r->next;
} /* chimera_vfs_bl_share_unlink_active_locked */

/* May `r` not start before `ahead`, which is in flight or queued before it, is
 * over?  Within one claim session nothing overtakes.  Across sessions only an
 * operation that asks for something waits, and only for one that gives
 * something up: local admission let it in because those bits are gone here,
 * so overtaking would get it refused.  A test takes nothing and names no
 * session. */
static bool
chimera_vfs_bl_share_waits_for(
    const struct chimera_vfs_bl_share *r,
    const struct chimera_vfs_bl_share *ahead)
{
    if (!r->test && !ahead->test &&
        r->owner.session_id == ahead->owner.session_id) {
        return true;
    }
    return !r->release && !r->shrink && (ahead->release || ahead->shrink);
} /* chimera_vfs_bl_share_waits_for */

/* Queue the fire-and-forget release of an owner's share record, using the
 * request `r` reserved when the record was asked for.  The caller holds
 * file->lock and a reference on the file. */
static void
chimera_vfs_bl_share_release_locked(
    struct chimera_vfs_state         *state,
    struct chimera_vfs_file_state    *file,
    struct chimera_vfs_bl_share      *r,
    const struct chimera_claim_owner *owner,
    uint64_t                          token,
    struct chimera_vfs_release_wait  *wait)
{
    struct chimera_vfs_file_state *ref;

    /* Every granted record has a reservation. */
    chimera_vfs_abort_if(!r, "share record release without a reserved request");

    r->state   = state;
    r->file    = file;
    r->owner   = *owner;
    r->token   = token;
    r->release = 1;
    r->wait    = wait;
    if (wait) {
        atomic_fetch_add(&wait->outstanding, 1);
    }

    /* The caller's reference keeps the file in the table, so this finds it. */
    ref = chimera_vfs_state_get(state, file->fh, file->fh_len, file->fh_hash, false);
    chimera_vfs_abort_if(ref != file, "share record release on a file not in the table");

    atomic_fetch_add_explicit(&state->share_releases, 1, memory_order_relaxed);
    chimera_vfs_bl_share_link_locked(file, r);
} /* chimera_vfs_bl_share_release_locked */

/* Take the share record off `claim`, if it has one, and queue its release.  The
 * caller holds file->lock and a reference on the file, and posts the file.
 * Returns true when a release was queued. */
bool
chimera_vfs_claim_backend_share_drop_locked(
    struct chimera_vfs_state        *state,
    struct chimera_vfs_file_state   *file,
    struct chimera_vfs_claim        *claim,
    struct chimera_vfs_release_wait *wait)
{
    struct chimera_claim_owner   owner = claim->owner;
    struct chimera_vfs_bl_share *r     = claim->backend_share_rel;
    uint64_t                     token = claim->backend_share_token;

    if (!claim->backend_share) {
        return false;
    }
    if (claim->record_session_id) {
        owner.session_id = claim->record_session_id;
    }
    claim->backend_share       = 0;
    claim->backend_share_token = 0;
    claim->backend_share_rel   = NULL;
    chimera_vfs_bl_share_release_locked(state, file, r, &owner, token, wait);
    return true;
} /* chimera_vfs_claim_backend_share_drop_locked */

/* A release is over: done, dropped or obsolete.  Drops its file reference and
 * frees it.  The caller holds no lock and has already taken it off every
 * list. */
static void
chimera_vfs_bl_share_release_free(struct chimera_vfs_bl_share *r)
{
    struct chimera_vfs_state        *state = r->state;
    struct chimera_vfs_release_wait *wait  = r->wait;

    chimera_vfs_state_put(state, r->file);
    free(r);
    if (wait) {
        chimera_vfs_release_wait_complete(CHIMERA_VFS_OK, wait);
    }
    /* Last: shutdown waits for this count. */
    atomic_fetch_sub_explicit(&state->share_releases, 1, memory_order_release);
} /* chimera_vfs_bl_share_release_free */

static bool
chimera_vfs_bl_share_same_owner(
    const struct chimera_claim_owner *a,
    const struct chimera_claim_owner *b)
{
    return a->proto == b->proto && a->client_key == b->client_key &&
           a->owner_lo == b->owner_lo && a->owner_hi == b->owner_hi &&
           a->session_id == b->session_id;
} /* chimera_vfs_bl_share_same_owner */

/* The backend just granted `owner` a record, which replaces any older one: the
 * failed releases of that owner on this file have nothing left to remove, and
 * a backend without tokens would let one remove the new record.  Moves them,
 * waiting or queued, to *dead.  None can be in flight: an owner belongs to one
 * claim session, whose operations on a file run one at a time.  This relies on
 * that.  Caller holds file->lock. */
static void
chimera_vfs_bl_share_obsolete_locked(
    struct chimera_vfs_state         *state,
    struct chimera_vfs_file_state    *file,
    const struct chimera_claim_owner *owner,
    struct chimera_vfs_bl_share     **dead)
{
    struct chimera_vfs_bl_share **pp, *r, *tail = NULL;

    evpl_mutex_lock(&state->service_lock);
    for (pp = &state->share_retry_head; (r = *pp) != NULL;) {
        if (r->file == file && chimera_vfs_bl_share_same_owner(&r->owner, owner)) {
            *pp     = r->next;
            r->next = *dead;
            *dead   = r;
            file->bl_share_retries--;
        } else {
            pp = &r->next;
        }
    }
    evpl_mutex_unlock(&state->service_lock);

    for (pp = &file->bl_share_head; (r = *pp) != NULL;) {
        if (r->release && r->attempts &&
            chimera_vfs_bl_share_same_owner(&r->owner, owner)) {
            *pp     = r->next;
            r->next = *dead;
            *dead   = r;
            file->bl_share_retries--;
        } else {
            tail = r;
            pp   = &r->next;
        }
    }
    file->bl_share_tail = tail;
} /* chimera_vfs_bl_share_obsolete_locked */

/* Has a waiting release's delay passed?  Caller holds state->service_lock. */
static bool
chimera_vfs_bl_share_retry_is_due(const struct chimera_vfs_bl_share *r)
{
    return chimera_vfs_claim_elapsed_ms(r->failed_at, chimera_vfs_now_ticks()) >=
           r->retry_ms;
} /* chimera_vfs_bl_share_retry_is_due */

/* Move the failed releases that are due back to their file's FIFO.  Service
 * thread only. */
static void
chimera_vfs_bl_share_retry_due(struct chimera_vfs_state *state)
{
    struct chimera_vfs_bl_share  **pp, *r;
    struct chimera_vfs_file_state *file;

    for (;;) {
        file = NULL;

        evpl_mutex_lock(&state->service_lock);
        for (r = state->share_retry_head; r; r = r->next) {
            if (chimera_vfs_bl_share_retry_is_due(r)) {
                /* Our own reference: a grant may free the entry as soon as
                 * the lock is dropped. */
                file = chimera_vfs_state_get(state, r->file->fh, r->file->fh_len,
                                             r->file->fh_hash, false);
                break;
            }
        }
        evpl_mutex_unlock(&state->service_lock);

        if (!file) {
            return;
        }

        /* Off the list and into the FIFO under file->lock, so a grant sees
         * the release in one place or the other. */
        evpl_mutex_lock(&file->lock);
        evpl_mutex_lock(&state->service_lock);
        for (pp = &state->share_retry_head; (r = *pp) != NULL;) {
            if (r->file == file && chimera_vfs_bl_share_retry_is_due(r)) {
                *pp = r->next;
                chimera_vfs_bl_share_link_locked(file, r);
                /* One at a time: the outer loop picks up the rest. */
                break;
            }
            pp = &r->next;
        }
        evpl_mutex_unlock(&state->service_lock);
        evpl_mutex_unlock(&file->lock);

        chimera_vfs_bl_post(state, file);
        chimera_vfs_state_put(state, file);
    }
} /* chimera_vfs_bl_share_retry_due */

SYMBOL_EXPORT void
chimera_vfs_claim_backend_share_drain(struct chimera_vfs_state *state)
{
    struct chimera_vfs_bl_share *r;

    evpl_mutex_lock(&state->service_lock);
    state->share_draining = true;
    for (r = state->share_retry_head; r; r = r->next) {
        r->retry_ms = 0;
    }
    evpl_mutex_unlock(&state->service_lock);
} /* chimera_vfs_claim_backend_share_drain */

SYMBOL_EXPORT uint32_t
chimera_vfs_claim_backend_share_releases(struct chimera_vfs_state *state)
{
    return atomic_load_explicit(&state->share_releases, memory_order_acquire);
} /* chimera_vfs_claim_backend_share_releases */

void
chimera_vfs_claim_backend_share_post(
    struct chimera_vfs_state      *state,
    struct chimera_vfs_file_state *file)
{
    chimera_vfs_bl_post(state, file);
} /* chimera_vfs_claim_backend_share_post */

void
chimera_vfs_claim_backend_free_share_queue(struct chimera_vfs_file_state *file)
{
    struct chimera_vfs_bl_share *r, *next;

    for (r = file->bl_share_head; r; r = next) {
        next = r->next;
        free(r->rel);
        free(r);
    }
    file->bl_share_head = NULL;
    file->bl_share_tail = NULL;
    /* Active requests are with the backend and are left to it. */
    file->bl_share_active = NULL;
} /* chimera_vfs_claim_backend_free_share_queue */

/* Teardown: the releases still waiting for a retry.  Their file references go
 * with the files. */
void
chimera_vfs_claim_backend_free_share_retries(struct chimera_vfs_state *state)
{
    struct chimera_vfs_bl_share *r;

    while ((r = state->share_retry_head) != NULL) {
        state->share_retry_head = r->next;
        free(r);
    }
} /* chimera_vfs_claim_backend_free_share_retries */

/* The open linked on the file that a share claim asking for `access` and
 * denying `deny` conflicts with, or NULL.  `self` is left out.  A nonzero
 * `session_id` limits the check to the opens of that claim session.  RFC 8881
 * §9.7: (access & other.deny) || (other.access & deny), no owner exemption.
 * NFSv4 and SMB opens are both local share holders.  Caller holds
 * file->lock. */
static struct chimera_vfs_claim *
chimera_vfs_bl_share_claims_conflict_locked(
    struct chimera_vfs_file_state  *file,
    const struct chimera_vfs_claim *self,
    uint64_t                        session_id,
    uint8_t                         access,
    uint8_t                         deny)
{
    struct chimera_vfs_claim *cur;

    for (cur = file->claims[CHIMERA_CLAIM_CLASS_ACCESS]; cur; cur = cur->next) {
        if (cur == self ||
            (cur->construct != CHIMERA_CONSTRUCT_NFS4_OPEN &&
             cur->construct != CHIMERA_CONSTRUCT_SMB_OPEN) ||
            cur->break_state == CHIMERA_CLAIM_BREAK_REVOKED ||
            cur->break_state == CHIMERA_CLAIM_BREAK_ACKED) {
            continue;
        }
        if (session_id &&
            session_id != (cur->record_session_id ? cur->record_session_id
                           : cur->owner.session_id)) {
            continue;
        }
        if ((cur->denied & access) ||
            (deny & cur->advertised &
             (CHIMERA_CLAIM_R | CHIMERA_CLAIM_W | CHIMERA_CLAIM_D))) {
            return cur;
        }
    }
    return NULL;
} /* chimera_vfs_bl_share_claims_conflict_locked */

/* Lock the file and look for a holder that conflicts with a share claim, as
 * chimera_vfs_bl_share_claims_conflict_locked does for every session.  An open
 * whose client is gone (its lease lapsed) is revoked on the way instead of
 * being reported, as chimera_vfs_claim_try_acquire does for a new claim: a
 * retry would meet it again until the client's state is torn down.  Returns
 * with file->lock held and true when a live holder is in the way. */
static bool
chimera_vfs_bl_share_lock_and_check(
    struct chimera_vfs_file_state  *file,
    const struct chimera_vfs_claim *self,
    uint8_t                         access,
    uint8_t                         deny)
{
    struct chimera_vfs_claim      *holder;
    chimera_vfs_claim_revoked_cb_t revoked_cb;
    void                          *cb_private;

    for ( ; ; ) {
        evpl_mutex_lock(&file->lock);
        holder = chimera_vfs_bl_share_claims_conflict_locked(file, self, 0, access, deny);
        if (!holder) {
            return false;
        }
        if (!holder->is_alive_cb ||
            (self && holder->owner.client_key == self->owner.client_key) ||
            holder->is_alive_cb(holder, holder->cb_private)) {
            return true;
        }
        /* The lock is all that keeps `holder` from being freed; the callback
         * works from its private pointer. */
        chimera_vfs_claim_revoke_locked(file, holder, &revoked_cb, &cb_private);
        evpl_mutex_unlock(&file->lock);

        if (revoked_cb) {
            revoked_cb(NULL, cb_private);
        }
        if (file->state) {
            chimera_vfs_claim_pump_pending(file->state, file);
            chimera_vfs_claim_pump_io(file->state, file);
            chimera_vfs_claim_backend_reeval(file->state, file);
        }
    }
} /* chimera_vfs_bl_share_lock_and_check */

static void
chimera_vfs_bl_share_acquire_complete(
    enum chimera_vfs_error                     error_code,
    uint8_t                                    granted,
    uint64_t                                   token,
    const struct chimera_claim_range_conflict *conflict,
    void                                      *private_data)
{
    struct chimera_vfs_bl_share   *r     = private_data;
    struct chimera_vfs_state      *state = r->state;
    struct chimera_vfs_file_state *file  = r->file;
    uint8_t                        outcome;
    bool                           late     = false;
    bool                           fallback = false;
    bool                           turnback = false;
    bool                           stuck    = false;
    uint8_t                        said;
    bool                           lift  = false;
    bool                           more  = false;
    struct chimera_claim_owner     owner = r->owner;
    struct chimera_vfs_bl_share   *dead     = NULL, *next;

    (void) granted;

    outcome = chimera_vfs_bl_share_outcome(error_code, conflict);
    said    = outcome;

    evpl_mutex_lock(&file->lock);
    if (outcome == CHIMERA_VFS_CLAIM_OUTCOME_GRANTED && !r->test && !r->update &&
        file->bl_share_retries) {
        /* Before any late release is queued below. */
        chimera_vfs_bl_share_obsolete_locked(state, file, &owner, &dead);
    }
    if (!r->test && r->claim &&
        (r->claim->file != file ||
         r->claim->break_state == CHIMERA_CLAIM_BREAK_REVOKED)) {
        /* The claim was released or revoked while the request was in flight.
         * A revoked claim may still be linked, and gets nothing back.
         * A record an acquire/reclaim just granted must not outlive it; a
         * refusal leaves nothing behind.  An update already had a record: its
         * release was queued when the claim was released (or the record is
         * kept), so queuing another release here would race a later acquire
         * by the same owner. */
        if (outcome == CHIMERA_VFS_CLAIM_OUTCOME_GRANTED && !r->update) {
            late = true;
        }
        r->claim = NULL;
        outcome  = CHIMERA_VFS_CLAIM_OUTCOME_REFUSED;
    }
    if (r->claim && r->turnback) {
        /* The backend has, or has failed to take, the masks the claim kept
         * all along.  Either way the widening was refused. */
        if (outcome != CHIMERA_VFS_CLAIM_OUTCOME_GRANTED) {
            stuck = true;
        } else if (token) {
            r->claim->backend_share_token = token;
        }
        outcome = CHIMERA_VFS_CLAIM_OUTCOME_REFUSED;
    } else if (r->claim && outcome == CHIMERA_VFS_CLAIM_OUTCOME_GRANTED &&
               r->update && r->cb &&
               chimera_vfs_bl_share_claims_conflict_locked(file, r->claim,
                                                           r->owner.session_id,
                                                           r->access, r->deny)) {
        /* Another owner of this claim session was admitted while the widening
         * was with the backend, which keeps one holder per session and so need
         * not have seen it.  Give the widening back before answering. */
        if (token) {
            r->claim->backend_share_token = token;
        }
        r->turnback   = 1;
        r->shrink     = 1;
        r->access     = r->claim->used;
        r->deny       = r->claim->denied;
        r->prev_token = r->claim->backend_share_token;
        turnback      = true;
    } else if (r->claim) {
        if (outcome == CHIMERA_VFS_CLAIM_OUTCOME_GRANTED) {
            if (r->update || r->reclaim) {
                r->claim->used        = r->access;
                r->claim->advertised  = r->access;
                r->claim->denied      = r->deny;
                r->claim->token_extra = 0;
            }
            r->claim->backend_share = 1;
            if (!r->claim->backend_share_rel) {
                r->claim->backend_share_rel = r->rel;
                r->rel                      = NULL;
            }
            if (token || !r->update) {
                r->claim->backend_share_token = token;
            }
        }
        if (r->reclaim) {
            if (outcome == CHIMERA_VFS_CLAIM_OUTCOME_REFUSED) {
                /* A refused reclaim falls back to one ordinary acquire, so
                 * the OPEN is not refused because the keep time ended. */
                fallback = true;
            }
            if (outcome != CHIMERA_VFS_CLAIM_OUTCOME_WAITING) {
                lift = true;
            }
        }
    }
    /* A request that is going to ask again stays active until it is back in
     * the queue, so nothing of its session slips past it. */
    if (!fallback && !turnback) {
        chimera_vfs_bl_share_unlink_active_locked(file, r);
    }
    if (late) {
        chimera_vfs_bl_share_release_locked(state, file, r->rel, &owner, token,
                                            NULL);
        r->rel = NULL;
    }
    more = (file->bl_share_head != NULL);
    evpl_mutex_unlock(&file->lock);

    for (; dead; dead = next) {
        next = dead->next;
        chimera_vfs_bl_share_release_free(dead);
    }

    if (lift) {
        chimera_vfs_bl_reclaim_lift(state, file, r->claim);
    }

    if (stuck) {
        chimera_vfs_error("share record update failed (outcome %u, fh_hash %llx): "
                          "the backend record may be stale until the next change",
                          said, (unsigned long long) file->fh_hash);
    }

    if (fallback || turnback) {
        /* Ask again with the same request: its file reference, callback and
         * reserved release go on.  For a refused reclaim, without the reclaim
         * flag; the reclaim_first lift above already made the claim an
         * ordinary one. */
        r->reclaim      = 0;
        r->flags        = 0;
        r->owner.flags &= (uint8_t) ~CHIMERA_CLAIM_OWNER_RECLAIM;
        evpl_mutex_lock(&file->lock);
        chimera_vfs_bl_share_unlink_active_locked(file, r);
        /* At the head: it was queued before everything that is there. */
        r->next             = file->bl_share_head;
        file->bl_share_head = r;
        if (!file->bl_share_tail) {
            file->bl_share_tail = r;
        }
        evpl_mutex_unlock(&file->lock);
        chimera_vfs_bl_post(state, file);
        return;
    }

    if (more) {
        chimera_vfs_bl_post(state, file);
    }
    chimera_vfs_bl_share_deliver(r, r->dthread, outcome);
} /* chimera_vfs_bl_share_acquire_complete */

static void
chimera_vfs_bl_share_release_complete(
    enum chimera_vfs_error error_code,
    void                  *private_data)
{
    struct chimera_vfs_bl_share     *r         = private_data;
    struct chimera_vfs_state        *state     = r->state;
    struct chimera_vfs_file_state   *file      = r->file;
    bool                             failed    = false;
    bool                             transient = false;
    bool                             waiting   = false;
    bool                             first     = false;
    bool                             more;
    uint64_t                         token   = r->token;
    uint64_t                         fh_hash = file->fh_hash;
    struct chimera_vfs_release_wait *wait    = NULL;

    switch (error_code) {
        case CHIMERA_VFS_OK:
        case CHIMERA_VFS_ENOENT:
            break;
        case CHIMERA_VFS_EINVAL:
        case CHIMERA_VFS_ENOTSUP:
        case CHIMERA_VFS_EBADF:
        case CHIMERA_VFS_ESTALE:
        case CHIMERA_VFS_EACCES:
        case CHIMERA_VFS_EPERM:
            failed = true;
            break;
        default:
            failed    = true;
            transient = true;
            break;
    } /* switch */

    evpl_mutex_lock(&file->lock);
    chimera_vfs_bl_share_unlink_active_locked(file, r);
    more = (file->bl_share_head != NULL);
    if (transient) {
        /* Wait off the FIFO, so other share operations go on.  In one step
        * with leaving the active list, so a later grant cannot miss it. */
        evpl_mutex_lock(&state->service_lock);
        if (!state->share_draining) {
            first = (r->attempts == 0);
            if (first) {
                file->bl_share_retries++;
                r->retry_ms = CHIMERA_VFS_BL_SHARE_RETRY_MIN_MS;
            } else if (r->retry_ms == 0) {
                /* It was hurried, and still fails. */
                r->retry_ms = CHIMERA_VFS_BL_SHARE_RETRY_MIN_MS;
            } else if (r->retry_ms < CHIMERA_VFS_BL_SHARE_RETRY_MAX_MS / 2) {
                r->retry_ms *= 2;
            } else {
                r->retry_ms = CHIMERA_VFS_BL_SHARE_RETRY_MAX_MS;
            }
            r->attempts++;
            r->failed_at            = chimera_vfs_now_ticks();
            r->next                 = state->share_retry_head;
            state->share_retry_head = r;
            waiting                 = true;
            /* A waiter never waits for retries.  Taken while the request is
             * still ours: a later grant may free it. */
            wait    = r->wait;
            r->wait = NULL;
        }
        evpl_mutex_unlock(&state->service_lock);
    }
    if (!waiting && r->attempts) {
        file->bl_share_retries--;
    }
    evpl_mutex_unlock(&file->lock);

    if (more) {
        chimera_vfs_bl_post(state, file);
    }
    if (waiting) {
        /* A grant may already have freed the request. */
        if (first) {
            chimera_vfs_error("share record release failed (error %d, fh_hash "
                              "%llx, token %llu): will retry",
                              (int) error_code,
                              (unsigned long long) fh_hash,
                              (unsigned long long) token);
        }
        if (wait) {
            chimera_vfs_release_wait_complete(CHIMERA_VFS_OK, wait);
        }
        return;
    }
    if (failed) {
        chimera_vfs_error("share record release dropped (error %d, fh_hash %llx, "
                          "token %llu): the record stays at the backend until the "
                          "claim session ends",
                          (int) error_code,
                          (unsigned long long) file->fh_hash,
                          (unsigned long long) r->token);
    }
    chimera_vfs_bl_share_release_free(r);
} /* chimera_vfs_bl_share_release_complete */

/* Send one request to the backend.  It may complete, and be freed, before
 * this returns. */
static void
chimera_vfs_bl_share_dispatch(
    struct chimera_vfs_thread     *thread,
    struct chimera_vfs_file_state *file,
    struct chimera_vfs_bl_share   *r)
{
    r->dthread = thread;

    if (r->release) {
        chimera_vfs_claim_release_backend(thread, file->fh, file->fh_len, file->fh_hash,
                                          CHIMERA_VFS_CLAIM_KLASS_SHARE, r->token, 0, SEEK_SET, 0,
                                          0, &r->owner, chimera_vfs_bl_share_release_complete, r);
        return;
    }

    chimera_vfs_claim_acquire_backend(thread, file->fh, file->fh_len, file->fh_hash,
                                      CHIMERA_VFS_CLAIM_KLASS_SHARE, r->access, r->deny, 0,
                                      r->flags, SEEK_SET, 0, 0, &r->owner, r->prev_token, NULL,
                                      NULL, NULL, chimera_vfs_bl_share_acquire_complete, r);
} /* chimera_vfs_bl_share_dispatch */

/* Dispatch every queued share operation of `file` that may start now.
 * `thread` is the thread the backend requests are allocated on and the share
 * callbacks are delivered to (the service thread when called from the drain).
 * The caller holds a reference on the file. */
static void
chimera_vfs_bl_pump_share(
    struct chimera_vfs_thread     *thread,
    struct chimera_vfs_state      *state,
    struct chimera_vfs_file_state *file)
{
    struct chimera_vfs_bl_share  **pp, **startp, *start = NULL, *tail = NULL;
    struct chimera_vfs_bl_share   *r, *ahead, *next;
    struct chimera_vfs_close_slot *slot;
    bool                           held[CHIMERA_VFS_WINDOW_CLASSES] = { false };

    /* This runs for every file that is served, and few have share operations. */
    evpl_mutex_lock(&file->lock);
    ahead = file->bl_share_head;
    evpl_mutex_unlock(&file->lock);

    if (!ahead) {
        return;
    }

    slot = chimera_vfs_bl_slot(state, file->fh, file->fh_len);

    evpl_mutex_lock(&file->lock);
    startp = &start;
    for (pp = &file->bl_share_head; (r = *pp) != NULL;) {
        /* What only gives something up counts as a release: another node can
         * be waiting for it. */
        r->klass = r->release || r->shrink ? CHIMERA_VFS_WINDOW_RELEASE
                                           : CHIMERA_VFS_WINDOW_ACQUIRE;

        /* No room was found for this class in this pass, so it cannot start
         * either.  Leaving it queued here keeps a pass over very many waiting
         * operations short. */
        if (held[r->klass]) {
            tail = r;
            pp   = &r->next;
            continue;
        }

        for (ahead = file->bl_share_active; ahead; ahead = ahead->next) {
            if (chimera_vfs_bl_share_waits_for(r, ahead)) {
                break;
            }
        }
        /* What stays queued before it holds it back just the same. */
        if (!ahead) {
            for (ahead = file->bl_share_head; ahead != r; ahead = ahead->next) {
                if (chimera_vfs_bl_share_waits_for(r, ahead)) {
                    break;
                }
            }
            if (ahead == r) {
                ahead = NULL;
            }
        }
        if (!ahead) {
            if (!chimera_vfs_bl_room(slot, r->klass)) {
                /* It waits where it is, and holds back what must not overtake
                 * it, like any other that cannot start yet. */
                held[r->klass] = true;
                ahead          = r;
            }
        }
        if (ahead) {
            tail = r;
            pp   = &r->next;
            continue;
        }
        if (slot) {
            /* Several can start at once: take the place now. */
            slot->count[r->klass]++;
        }
        *pp                   = r->next;
        r->next               = file->bl_share_active;
        file->bl_share_active = r;
        r->dispatch_next      = NULL;
        *startp               = r;
        startp                = &r->dispatch_next;
    }
    file->bl_share_tail = tail;
    evpl_mutex_unlock(&file->lock);

    for (r = start; r; r = next) {
        enum chimera_vfs_window_class klass = r->klass;

        next = r->dispatch_next;

        if (slot) {
            slot->close_thread->gives_up = r->shrink;
        }
        chimera_vfs_bl_share_dispatch(thread, file, r);
        if (slot) {
            /* The request is counted by itself now, or it is over. */
            slot->close_thread->gives_up = 0;
            chimera_vfs_close_slot_done(slot, klass);
        }
    }

    for (int c = CHIMERA_VFS_WINDOW_ACQUIRE; c <= CHIMERA_VFS_WINDOW_RELEASE; c++) {
        if (held[c]) {
            chimera_vfs_bl_defer(state, slot, file, c);
        }
    }
} /* chimera_vfs_bl_pump_share */

/* Enqueue one share operation and let the service thread run it. */
static void
chimera_vfs_claim_share_ask(
    struct chimera_vfs_thread       *thread,
    struct chimera_vfs_state        *state,
    struct chimera_vfs_file_state   *file,
    struct chimera_vfs_claim        *claim,
    uint8_t                          access,
    uint8_t                          deny,
    uint8_t                          kind,   /* 0 acquire, 1 reclaim, 2 update, 3 test */
    uint8_t                          flags,
    chimera_vfs_claim_record_cb_t    cb,
    void                            *private_data,
    struct chimera_vfs_release_wait *wait)
{
    struct chimera_vfs_bl_share *r;
    struct chimera_claim_owner   owner;
    uint64_t                     prev_token = 0;
    bool                         capable;

    memset(&owner, 0, sizeof(owner));
    if (kind == 3) {
        /* A test names no owner and takes nothing. */
        owner   = state->node_owner;
        access &= (CHIMERA_CLAIM_R | CHIMERA_CLAIM_W | CHIMERA_CLAIM_D);
        deny   &= (CHIMERA_CLAIM_R | CHIMERA_CLAIM_W | CHIMERA_CLAIM_D);
        capable = chimera_vfs_bl_share_file_capable(thread, state, file);
        if (!capable || !access) {
            if (cb) {
                cb(CHIMERA_VFS_CLAIM_OUTCOME_GRANTED, private_data);
            }
            return;
        }
    } else {
        bool ok = false;

        evpl_mutex_lock(&file->lock);
        if (claim && claim->file == file) {
            owner = claim->owner;
            if (claim->record_session_id) {
                owner.session_id = claim->record_session_id;
            }
            if (kind == 0 || kind == 1) {
                access = claim->used;
                deny   = claim->denied;
            }
            if (kind == 2) {
                prev_token = claim->backend_share_token;
            }
            ok = true;
        }
        evpl_mutex_unlock(&file->lock);

        capable = chimera_vfs_bl_share_file_capable(thread, state, file);

        if (!ok) {
            if (cb) {
                cb(CHIMERA_VFS_CLAIM_OUTCOME_REFUSED, private_data);
            }
            return;
        }
        if (!capable || owner.session_id == 0) {
            if (owner.session_id == 0 && capable) {
                chimera_vfs_debug("share claim of proto %u not projected: no claim session",
                                  owner.proto);
            }
            if (kind == 1) {
                chimera_vfs_bl_reclaim_lift(state, file, claim);
            }
            if (cb) {
                cb(CHIMERA_VFS_CLAIM_OUTCOME_GRANTED, private_data);
            }
            return;
        }
    }

    r = calloc(1, sizeof(*r));
    if (r && (kind == 0 || kind == 1)) {
        r->rel = calloc(1, sizeof(*r->rel));
        if (!r->rel) {
            free(r);
            r = NULL;
        }
    }
    if (!r) {
        /* Nothing was sent, so this is not a conflict: ask again. */
        if (cb) {
            cb(CHIMERA_VFS_CLAIM_OUTCOME_WAITING, private_data);
        }
        return;
    }
    r->state = state;
    r->file  = file;
    /* A shrink's masks are already applied locally and it has no callback;
     * retaining its claim pointer would let completion touch a claim that the
     * close path may free before the backend answers. */
    r->claim      = (kind == 2 && !cb) ? NULL : claim;
    r->owner      = owner;
    r->prev_token = prev_token;
    r->access     = access;
    r->deny       = deny;
    r->flags      = flags;
    r->reclaim    = (kind == 1);
    r->update     = (kind == 2);
    r->shrink     = (kind == 2 && !cb);
    r->test       = (kind == 3);
    if (kind == 1) {
        r->owner.flags |= CHIMERA_CLAIM_OWNER_RECLAIM;
        r->flags       |= CHIMERA_VFS_CLAIM_RECLAIM;
    }
    if (kind == 3) {
        r->flags |= CHIMERA_VFS_CLAIM_TEST;
    }
    r->thread       = thread;
    r->cb           = cb;
    r->private_data = private_data;

    if (!chimera_vfs_state_get(state, file->fh, file->fh_len, file->fh_hash, false)) {
        free(r->rel);
        free(r);
        if (cb) {
            cb(CHIMERA_VFS_CLAIM_OUTCOME_REFUSED, private_data);
        }
        return;
    }

    evpl_mutex_lock(&file->lock);
    /* Counted only now that the request is certain to be queued. */
    r->wait = wait;
    if (wait) {
        atomic_fetch_add(&wait->outstanding, 1);
    }
    chimera_vfs_bl_share_link_locked(file, r);
    evpl_mutex_unlock(&file->lock);

    chimera_vfs_bl_post(state, file);
} /* chimera_vfs_claim_share_ask */

SYMBOL_EXPORT void
chimera_vfs_claim_share_acquire(
    struct chimera_vfs_thread     *thread,
    struct chimera_vfs_state      *state,
    struct chimera_vfs_file_state *file,
    struct chimera_vfs_claim      *claim,
    chimera_vfs_claim_record_cb_t  cb,
    void                          *private_data)
{
    chimera_vfs_claim_share_ask(thread, state, file, claim, 0, 0, 0, 0,
                                cb, private_data, NULL);
} /* chimera_vfs_claim_share_acquire */

SYMBOL_EXPORT void
chimera_vfs_claim_share_reclaim(
    struct chimera_vfs_thread     *thread,
    struct chimera_vfs_state      *state,
    struct chimera_vfs_file_state *file,
    struct chimera_vfs_claim      *claim,
    chimera_vfs_claim_record_cb_t  cb,
    void                          *private_data)
{
    chimera_vfs_claim_share_ask(thread, state, file, claim, 0, 0, 1, 0,
                                cb, private_data, NULL);
} /* chimera_vfs_claim_share_reclaim */

static void
chimera_vfs_bl_share_change(
    struct chimera_vfs_thread       *thread,
    struct chimera_vfs_state        *state,
    struct chimera_vfs_file_state   *file,
    struct chimera_vfs_claim        *claim,
    uint8_t                          access,
    uint8_t                          deny,
    chimera_vfs_claim_record_cb_t    cb,
    void                            *private_data,
    struct chimera_vfs_release_wait *wait)
{
    bool linked, projected, conflict;

    access   &= (CHIMERA_CLAIM_R | CHIMERA_CLAIM_W | CHIMERA_CLAIM_D);
    deny     &= (CHIMERA_CLAIM_R | CHIMERA_CLAIM_W | CHIMERA_CLAIM_D);
    conflict  = chimera_vfs_bl_share_lock_and_check(file, claim, access, deny);
    linked    = claim->file == file;
    projected = linked && claim->backend_share != 0;
    if (linked) {
        /* Widening a local share reservation must be checked against the other
         * local holders too, whether or not a backend record is projected: a
         * backend without CHIMERA_VFS_CAP_CLAIM_SHARE has only this check.
         * NFSv4 and SMB opens both take part in local share admission; SMB
         * opens are not yet projected to a backend share record. */
        if (!conflict && !projected) {
            /* No share record to update: the admission/share_test masks change
            * inline, under the same lock that they read them.  The raw `used`
            * and token_extra masks stay as before; a waited open upgrade widens
            * token_extra separately through token_widen once it is granted. */
            claim->advertised = access;
            claim->denied     = deny;
        }
    }
    evpl_mutex_unlock(&file->lock);

    if (!linked || conflict) {
        if (cb) {
            cb(CHIMERA_VFS_CLAIM_OUTCOME_REFUSED, private_data);
        }
        return;
    }

    if (!projected) {
        if (file->state) {
            chimera_vfs_claim_pump_pending(file->state, file);
            chimera_vfs_claim_pump_io(file->state, file);
            chimera_vfs_claim_backend_reeval(file->state, file);
        }
        if (cb) {
            cb(CHIMERA_VFS_CLAIM_OUTCOME_GRANTED, private_data);
        }
        return;
    }

    chimera_vfs_claim_share_ask(thread, state, file, claim, access, deny, 2, 0,
                                cb, private_data, wait);
} /* chimera_vfs_bl_share_change */

SYMBOL_EXPORT void
chimera_vfs_claim_share_update(
    struct chimera_vfs_thread     *thread,
    struct chimera_vfs_state      *state,
    struct chimera_vfs_file_state *file,
    struct chimera_vfs_claim      *claim,
    uint8_t                        access,
    uint8_t                        deny,
    chimera_vfs_claim_record_cb_t  cb,
    void                          *private_data)
{
    chimera_vfs_bl_share_change(thread, state, file, claim, access, deny,
                                cb, private_data, NULL);
} /* chimera_vfs_claim_share_update */

void
chimera_vfs_claim_backend_share_shrink(
    struct chimera_vfs_thread       *thread,
    struct chimera_vfs_state        *state,
    struct chimera_vfs_file_state   *file,
    struct chimera_vfs_claim        *claim,
    uint8_t                          access,
    uint8_t                          deny,
    struct chimera_vfs_release_wait *wait)
{
    chimera_vfs_bl_share_change(thread, state, file, claim, access, deny,
                                NULL, NULL, wait);
} /* chimera_vfs_claim_backend_share_shrink */

static bool
chimera_vfs_bl_share_local_conflict(
    struct chimera_vfs_file_state *file,
    uint8_t                        access,
    uint8_t                        deny)
{
    bool conflict;

    access &= (CHIMERA_CLAIM_R | CHIMERA_CLAIM_W | CHIMERA_CLAIM_D);
    deny   &= (CHIMERA_CLAIM_R | CHIMERA_CLAIM_W | CHIMERA_CLAIM_D);

    /* Counting SMB opens here also for a backend without
     * CHIMERA_VFS_CAP_CLAIM_SHARE keeps a no-stateid NFS share test consistent
     * with local NFSv4 OPEN admission; SMB share records are not projected to
     * the backend yet. */
    conflict = chimera_vfs_bl_share_lock_and_check(file, NULL, access, deny);
    evpl_mutex_unlock(&file->lock);
    return conflict;
} /* chimera_vfs_bl_share_local_conflict */

SYMBOL_EXPORT void
chimera_vfs_claim_share_test(
    struct chimera_vfs_thread     *thread,
    struct chimera_vfs_state      *state,
    struct chimera_vfs_file_state *file,
    uint8_t                        access,
    uint8_t                        deny,
    chimera_vfs_claim_record_cb_t  cb,
    void                          *private_data)
{
    if (chimera_vfs_bl_share_local_conflict(file, access, deny)) {
        cb(CHIMERA_VFS_CLAIM_OUTCOME_REFUSED, private_data);
        return;
    }
    chimera_vfs_claim_share_ask(thread, state, file, NULL, access, deny, 3, 0,
                                cb, private_data, NULL);
} /* chimera_vfs_claim_share_test */

/* ------------------------------------------------------------------ */
/* Aggregate state machine (service thread only)                      */
/* ------------------------------------------------------------------ */

struct chimera_vfs_bl_op {
    struct chimera_vfs_state      *state;
    struct chimera_vfs_file_state *file;
    uint8_t                        req_used;
    uint8_t                        req_deny;
    uint8_t                        retained; /* bits a release keeps (release ops only) */
    uint64_t                       token;    /* the token a release names (release ops only) */
};

static void
chimera_vfs_bl_acquire_complete(
    enum chimera_vfs_error                     error_code,
    uint8_t                                    granted,
    uint64_t                                   token,
    const struct chimera_claim_range_conflict *conflict,
    void                                      *private_data)
{
    struct chimera_vfs_bl_op      *op           = private_data;
    struct chimera_vfs_state      *state        = op->state;
    struct chimera_vfs_file_state *file         = op->file;
    bool                           take_ref     = false;
    bool                           apply_recall = false;

    evpl_mutex_lock(&file->lock);
    if (error_code != CHIMERA_VFS_OK ||
        (conflict && conflict->outcome == CHIMERA_VFS_CLAIM_OUTCOME_REFUSED)) {
        /* The backend refused or failed the ask.  The missing bits are
         * remembered for the waiters it answers: on a record-arbitrated
         * backend, for CHIMERA_VFS_BL_REFUSED_MS only, with the module's own
         * error (so a module that wants the caller to try again completes
         * with CHIMERA_VFS_ERETRY, else access denied) -- a record backend's
         * holder set can change behind this node's back, so a short,
         * re-askable window is right.  A plain aggregate-token backend has no
         * such outside holder: a backend without cache records behaves as
         * before this PR added those two refinements -- EACCES, kept until
         * something here changes it (chimera_vfs_bl_refused_locked never
         * expires it without the record flag; a recall or a release still
         * clears it).  The bits leave the want either way, so nothing asks
         * again for a waiter that has been answered.  Any prior cover is
         * kept. */
        uint8_t missing = op->req_used & ~chimera_vfs_token_effective(file->bl_held_used);
        bool    record  = file->bl_cache_probed &&
            file->bl_cache_mode == CHIMERA_VFS_CACHE_RECORD;

        file->bl_refused       |= missing;
        file->bl_refused_at     = chimera_vfs_now_ticks();
        file->bl_refused_status = (record && error_code != CHIMERA_VFS_OK)
            ? error_code : CHIMERA_VFS_EACCES;
        file->bl_retry = record && missing != 0 &&
            file->bl_refused_status == CHIMERA_VFS_ERETRY;
        file->bl_want_used   &= (uint8_t) ~missing;
        file->bl_refused_perm = !record;
        file->bl_state        = file->bl_token ? CHIMERA_VFS_BL_HELD
                                                 : CHIMERA_VFS_BL_NONE;
    } else if (conflict && conflict->outcome == CHIMERA_VFS_CLAIM_OUTCOME_WAITING) {
        /* Not refused: the backend asked the holders to give the bits back.
         * Keep any prior cover and remember to wait before asking again. */
        file->bl_waiting   |= op->req_used & ~chimera_vfs_token_effective(file->bl_held_used);
        file->bl_waiting_at = chimera_vfs_now_ticks();
        file->bl_state      = file->bl_token ? CHIMERA_VFS_BL_HELD
                                             : CHIMERA_VFS_BL_NONE;
    } else {
        uint8_t missing = op->req_used & (uint8_t) ~granted;

        file->bl_waiting = 0;
        if (missing) {
            /* A grant that lacks requested bits is a refusal of those. */
            file->bl_refused       |= missing;
            file->bl_refused_at     = chimera_vfs_now_ticks();
            file->bl_refused_status = CHIMERA_VFS_EACCES;
            file->bl_retry          = 0;
            file->bl_want_used     &= (uint8_t) ~missing;
            file->bl_refused_perm   = 1;
        }
        file->bl_held_used = granted;
        file->bl_held_deny = op->req_deny;
        file->bl_token     = token;
        file->bl_state     = CHIMERA_VFS_BL_HELD;
        file->bl_last_used = chimera_vfs_now_ticks();
        file->bl_idle_now  = 0;
        if (!file->bl_ref_held) {
            file->bl_ref_held = 1;
            take_ref          = true;
        }
    }

    /* A recall arrived for this very token while this acquire was in
     * flight (see chimera_vfs_claim_backend_recall) and was parked rather
     * than dropped.  Apply it now, against whatever the node ends up
     * holding: if the acquire left it holding nothing, there is nothing
     * here for the backend to reclaim and the parked recall lapses. */
    if (file->bl_pending_recall) {
        file->bl_pending_recall = 0;
        if (file->bl_token) {
            file->bl_state          = CHIMERA_VFS_BL_RECALLING;
            file->bl_recall_retain  = file->bl_pending_recall_retain;
            file->bl_refused        = 0;
            file->bl_refused_status = 0;
            file->bl_refused_perm   = 0;
            file->bl_retry          = 0;
            apply_recall            = true;
        }
    }
    evpl_mutex_unlock(&file->lock);

    if (take_ref) {
        /* The held token keeps the file anchored (dropped at release). */
        chimera_vfs_state_get(state, file->fh, file->fh_len, file->fh_hash,
                              false);
    }

    /* Wake anything gated on the cover, and re-evaluate (the target may
     * have grown while the op was in flight). */
    chimera_vfs_claim_pump_io(state, file);
    chimera_vfs_claim_pump_pending(state, file);
    chimera_vfs_bl_pump_records(state->service_thread, state, file);
    if (apply_recall) {
        /* Drive the frontend recalls the same way a direct recall does;
         * reeval would not post a just-begun RECALLING file (the drain
         * has not run yet, so nothing looks done). */
        chimera_vfs_bl_post(state, file);
    } else {
        chimera_vfs_claim_backend_reeval(state, file);
    }

    chimera_vfs_state_put(state, file); /* op reference */
    free(op);
} /* chimera_vfs_bl_acquire_complete */

static void
chimera_vfs_bl_release_complete(
    enum chimera_vfs_error error_code,
    void                  *private_data)
{
    struct chimera_vfs_bl_op      *op    = private_data;
    struct chimera_vfs_state      *state = op->state;
    struct chimera_vfs_file_state *file  = op->file;
    bool                           drop_ref;

    (void) error_code; /* best-effort: local state advances regardless */

    evpl_mutex_lock(&file->lock);
    file->bl_idle_now = 0;
    if (op->retained != 0 && file->bl_token == op->token) {
        /* A partial release: the backend keeps the token with the retained
         * bits.  The node keeps it too, so nothing is asked for again. */
        file->bl_held_used = op->retained;
        if (!(op->retained & CHIMERA_CLAIM_W)) {
            file->bl_held_deny = 0;
        }
        file->bl_refused        = 0;
        file->bl_refused_status = 0;
        file->bl_refused_perm   = 0;
        file->bl_retry          = 0;
        file->bl_waiting        = 0;
        file->bl_recall_retain  = 0;
        file->bl_pending_recall = 0;
        file->bl_state          = CHIMERA_VFS_BL_HELD;
        drop_ref                = false; /* still holding: bl_ref_held stays */
    } else {
        drop_ref                = file->bl_ref_held;
        file->bl_ref_held       = 0;
        file->bl_token          = 0;
        file->bl_held_used      = 0;
        file->bl_held_deny      = 0;
        file->bl_refused        = 0;
        file->bl_refused_status = 0;
        file->bl_refused_perm   = 0;
        file->bl_retry          = 0;
        file->bl_waiting        = 0;
        file->bl_pending_recall = 0;
        file->bl_state          = CHIMERA_VFS_BL_NONE;
    }
    evpl_mutex_unlock(&file->lock);

    if (drop_ref) {
        chimera_vfs_state_put(state, file);
    }

    /* A partial release can leave HELD with bits that already cover a
     * request that parked while the release was in flight: wake it, the
     * same as a fresh grant does. */
    chimera_vfs_claim_pump_io(state, file);
    chimera_vfs_claim_pump_pending(state, file);
    chimera_vfs_bl_pump_records(state->service_thread, state, file);
    chimera_vfs_claim_backend_reeval(state, file); /* re-acquire if needed */

    chimera_vfs_state_put(state, file); /* op reference */
    free(op);
} /* chimera_vfs_bl_release_complete */

void
chimera_vfs_claim_backend_free_rec_recalls(struct chimera_vfs_file_state *file)
{
    struct chimera_vfs_bl_rec_recall *rr;

    while ((rr = file->bl_rec_recall_head) != NULL) {
        file->bl_rec_recall_head = rr->next;
        free(rr);
    }
} /* chimera_vfs_claim_backend_free_rec_recalls */

/* Match the parked record recalls of `file` to claims (service thread).  A
 * recall whose record is still being acquired stays until that acquire has
 * completed; one that matches nothing after that is stale and is dropped. */
static void
chimera_vfs_bl_rec_recalls_run(
    struct chimera_vfs_state      *state,
    struct chimera_vfs_file_state *file)
{
    for (;;) {
        struct chimera_vfs_bl_rec_recall *rr, **pp;
        bool                              matched = false;
        bool                              taken   = false;

        evpl_mutex_lock(&file->lock);
        for (pp = &file->bl_rec_recall_head; (rr = *pp) != NULL; pp = &rr->next) {
            if (chimera_vfs_claim_has_backend_token_locked(file, rr->token)) {
                matched = true;
                taken   = true;
            } else if (file->bl_rec_inflight == 0) {
                taken = true;
            }
            if (taken) {
                *pp      = rr->next;
                rr->next = NULL;
                break;
            }
        }
        evpl_mutex_unlock(&file->lock);

        if (!taken) {
            return;
        }
        if (matched) {
            chimera_vfs_claim_trigger_backend_recall(state, file, rr->token,
                                                     rr->received);
        } else {
            chimera_vfs_claim_metrics_count(state, CHIMERA_VFS_CLAIM_RECALL_STALE);
        }
        free(rr);
    }
} /* chimera_vfs_bl_rec_recalls_run */

/* One service step for `file`; runs on the service thread. */
static void
chimera_vfs_bl_step(
    struct chimera_vfs_state      *state,
    struct chimera_vfs_file_state *file)
{
    struct chimera_vfs_bl_op      *op;
    struct chimera_vfs_close_slot *slot;
    enum chimera_vfs_window_class  klass;
    uint8_t                        rev, deny, held_rev, claim_rev, gated, refused;
    uint8_t                        action     = 0; /* 1=acquire, 2=release(ack) */
    uint64_t                       token      = 0;
    uint8_t                        retained   = 0;
    uint64_t                       prev_token = 0;
    bool                           room_acquire, room_release;
    int                            was;
    bool                           again;

    (void) chimera_vfs_claim_cache_mode(state->service_thread, file);

    /* Decide parked records first: one whose claim went away is refused
     * here, on this thread, whatever the token is doing. */
    chimera_vfs_bl_pump_records(state->service_thread, state, file);
    chimera_vfs_bl_rec_recalls_run(state, file);
    chimera_vfs_bl_pump_share(state->service_thread, state, file);

    /* Resolve the module once: a non-CAP_LEASE file disables projection. */
    if (!file->bl_probed) {
        struct chimera_vfs_module *module =
            chimera_vfs_resolve_mount(state->service_thread, file->fh, file->fh_len, 0, NULL);

        evpl_mutex_lock(&file->lock);
        file->bl_probed = 1;
        if (!module || !(module->capabilities & CHIMERA_VFS_CAP_CLAIM_AGGREGATE)) {
            file->bl_disabled = 1;
        }
        evpl_mutex_unlock(&file->lock);
    }

    if (file->bl_disabled) {
        /* Anything parked on the gate proceeds unprojected. */
        chimera_vfs_claim_pump_io(state, file);
        return;
    }

    slot         = chimera_vfs_bl_slot(state, file->fh, file->fh_len);
    room_acquire = chimera_vfs_bl_room(slot, CHIMERA_VFS_WINDOW_ACQUIRE);
    room_release = chimera_vfs_bl_room(slot, CHIMERA_VFS_WINDOW_RELEASE);

    evpl_mutex_lock(&file->lock);
    chimera_vfs_bl_target_locked(file, &rev, &deny, &held_rev, &claim_rev);
    gated   = chimera_vfs_bl_gated_locked(file);
    refused = chimera_vfs_bl_refused_locked(file);
    was     = file->bl_state;

    switch (file->bl_state) {
        case CHIMERA_VFS_BL_NONE:
            if (((rev & ~gated & ~refused) | deny) != 0) {
                file->bl_state = CHIMERA_VFS_BL_ACQUIRING;
                action         = 1;
            }
            break;
        case CHIMERA_VFS_BL_HELD:
            if (file->bl_cache_probed && file->bl_cache_mode == CHIMERA_VFS_CACHE_RECORD &&
                (file->bl_held_used & CHIMERA_CLAIM_W) != 0 && (rev & CHIMERA_CLAIM_W) == 0 &&
                (rev & (CHIMERA_CLAIM_R | CHIMERA_CLAIM_W)) != 0 &&
                chimera_vfs_bl_read_record_waiting_locked(file)) {
                /* A read delegation needs a read-mode token.  Drop the write
                 * bit while keeping the read bit the target still needs; the
                 * backend converts its I/O lock down in place. */
                file->bl_state = CHIMERA_VFS_BL_RELEASING;
                token          = file->bl_token;
                retained       = rev & (CHIMERA_CLAIM_R | CHIMERA_CLAIM_W);
                action         = 2;
            } else if (((rev & ~chimera_vfs_token_effective(file->bl_held_used)) & ~refused &
                        ~gated) != 0 ||
                       (deny & ~file->bl_held_deny) != 0) {
                /* Escalate: request the new union, replacing the held
                 * token atomically at the backend (prev_token). */
                file->bl_state = CHIMERA_VFS_BL_ACQUIRING;
                prev_token     = file->bl_token;
                action         = 1;
            } else if ((rev | deny) == 0 && chimera_vfs_bl_idle_locked(state, file)) {
                /* Idle empty cover: drop the token (the reaper posted us). */
                file->bl_state = CHIMERA_VFS_BL_RELEASING;
                token          = file->bl_token;
                retained       = 0;
                action         = 2;
            }
            break;
        case CHIMERA_VFS_BL_RECALLING:
            if ((held_rev & ~file->bl_recall_retain) == 0 && deny == 0) {
                /* Drained to the recall floor: acknowledge by releasing
                 * down to what the HELD union still needs and the floor
                 * allows.  A parked want, or a bit that only an open or
                 * range claim needs, is asked for again after the release
                 * completes -- the release_complete reeval sees it and
                 * posts a fresh acquire, whose completion pumps the
                 * parked I/O. */
                file->bl_state = CHIMERA_VFS_BL_RELEASING;
                token          = file->bl_token;
                retained       = (held_rev | claim_rev) & file->bl_recall_retain;
                action         = 2;
            }
            break;
        default:
            break;
    } /* switch */

    klass = action == 2 ? CHIMERA_VFS_WINDOW_RELEASE : CHIMERA_VFS_WINDOW_ACQUIRE;

    if ((action == 1 && !room_acquire) || (action == 2 && !room_release)) {
        /* No room to ask now.  Leave the state as it was, before anyone has
         * seen it change; the step is decided afresh when there is room. */
        file->bl_state = was;
        evpl_mutex_unlock(&file->lock);
        chimera_vfs_bl_defer(state, slot, file, klass);
        return;
    }
    /* A read record still parked here while something needs the write bit:
     * the bit was asked for after the records were pumped, and not every
     * such change posts the file.  Another step refuses the record. */
    again = !action && file->bl_state == CHIMERA_VFS_BL_HELD &&
        (file->bl_held_used & CHIMERA_CLAIM_W) != 0 &&
        (rev & CHIMERA_CLAIM_W) != 0 &&
        chimera_vfs_bl_read_record_waiting_locked(file);
    evpl_mutex_unlock(&file->lock);

    if (!action) {
        if (again) {
            chimera_vfs_bl_post(state, file);
        }
        return;
    }

    op           = calloc(1, sizeof(*op));
    op->state    = state;
    op->file     = file;
    op->req_used = rev;
    op->req_deny = deny;
    op->retained = retained;
    op->token    = token;

    /* Reference for the in-flight op. */
    chimera_vfs_state_get(state, file->fh, file->fh_len, file->fh_hash, false);

    if (action == 1) {
        chimera_vfs_claim_acquire_backend(
            state->service_thread, file->fh, file->fh_len, file->fh_hash,
            CHIMERA_VFS_CLAIM_KLASS_AGGREGATE, rev, deny,
            /* exclusive */ 0, /* flags */ 0, SEEK_SET,
            /* offset */ 0, /* length */ 0,
            &state->node_owner, prev_token, NULL,
            chimera_vfs_claim_backend_recall, state,
            chimera_vfs_bl_acquire_complete, op);
    } else {
        chimera_vfs_claim_release_backend(state->service_thread,
                                          file->fh, file->fh_len, file->fh_hash,
                                          CHIMERA_VFS_CLAIM_KLASS_AGGREGATE,
                                          token, retained,
                                          SEEK_SET, 0, 0, NULL,
                                          chimera_vfs_bl_release_complete, op);
    }
} /* chimera_vfs_bl_step */

/* ------------------------------------------------------------------ */
/* Recall upcall (any thread)                                         */
/* ------------------------------------------------------------------ */

SYMBOL_EXPORT void
chimera_vfs_claim_backend_recall(
    void          *recall_arg,
    const uint8_t *fh,
    uint8_t        fh_len,
    uint64_t       fh_hash,
    uint64_t       token,
    uint8_t        retain)
{
    struct chimera_vfs_state      *state = recall_arg;
    struct chimera_vfs_file_state *file;
    bool                           accept;

    if (!state || fh_len == 0) {
        return;
    }

    /* Ordinary during teardown races: a recall for a file this node no
     * longer tracks is a no-op. */
    file = chimera_vfs_state_get(state, fh, fh_len, fh_hash, false);
    if (!file) {
        return;
    }

    evpl_mutex_lock(&file->lock);
    accept = (file->bl_state == CHIMERA_VFS_BL_HELD &&
              file->bl_token == token);
    if (accept) {
        file->bl_state          = CHIMERA_VFS_BL_RECALLING;
        file->bl_recall_retain  = retain;
        file->bl_refused        = 0; /* the world changed; requests may work */
        file->bl_refused_status = 0;
        file->bl_refused_perm   = 0;
        file->bl_retry          = 0;
    } else if (file->bl_state == CHIMERA_VFS_BL_ACQUIRING &&
               file->bl_token == token) {
        /* An escalation (HELD -> ACQUIRING, prev_token = this very token) is
         * in flight: the backend still sees this node holding `token` until
         * that exchange resolves, so its recall is real, not stale.  Park it
         * instead of dropping it; chimera_vfs_bl_acquire_complete applies it
         * the moment the in-flight acquire finishes, against whatever token
         * the node then holds. */
        file->bl_pending_recall        = 1;
        file->bl_pending_recall_retain = retain;
    }
    evpl_mutex_unlock(&file->lock);

    if (accept) {
        /* Drive the frontend recalls on the service thread: the trigger
         * engine reaches NFSv4 (CB_RECALL), SMB (OPLOCK_BREAK), and the
         * implicit claim's drain through their break callbacks; the ack is
         * the eventual release once the unions shrink. */
        chimera_vfs_bl_post(state, file);
    }

    chimera_vfs_state_put(state, file);
} /* chimera_vfs_claim_backend_recall */

/* The backend asks for one record back.  Runs on any thread: it only parks the
* request on the file and wakes the service step, which matches it to the
* claim.  A recall for a record this node no longer tracks is dropped there. */
SYMBOL_EXPORT void
chimera_vfs_claim_backend_record_recall(
    void          *recall_arg,
    const uint8_t *fh,
    uint8_t        fh_len,
    uint64_t       fh_hash,
    uint64_t       token,
    uint8_t        retain)
{
    struct chimera_vfs_state         *state = recall_arg;
    struct chimera_vfs_file_state    *file;
    struct chimera_vfs_bl_rec_recall *rr;

    if (!state || fh_len == 0) {
        return;
    }

    file = chimera_vfs_state_get(state, fh, fh_len, fh_hash, false);
    if (!file) {
        return;
    }

    rr           = calloc(1, sizeof(*rr));
    rr->token    = token;
    rr->retain   = retain;
    rr->received = chimera_vfs_now_ticks();

    evpl_mutex_lock(&file->lock);
    rr->next                 = file->bl_rec_recall_head;
    file->bl_rec_recall_head = rr;
    evpl_mutex_unlock(&file->lock);

    chimera_vfs_claim_metrics_count(state, CHIMERA_VFS_CLAIM_RECALL_RECEIVED);
    chimera_vfs_bl_post(state, file);
    chimera_vfs_state_put(state, file);
} /* chimera_vfs_claim_backend_record_recall */

/* ------------------------------------------------------------------ */
/* Claims-lost upcall (any thread)                                    */
/* ------------------------------------------------------------------ */

static evpl_mutex_t                       chimera_vfs_claims_lost_lock =
    EVPL_MUTEX_INITIALIZER;
static struct chimera_vfs_claims_lost_cb *chimera_vfs_claims_lost_listeners;
/* CLOCK_MONOTONIC_COARSE ns of the last report (0 = none): replayed to each
 * listener as it registers, so a report made before the server set up its
 * state is not lost. */
static uint64_t                           chimera_vfs_claims_lost_reported_ns;

SYMBOL_EXPORT void
chimera_vfs_claims_lost_listen(
    struct chimera_vfs_claims_lost_cb *listener,
    void (                            *fn )(
        void    *arg,
        uint64_t reported_ns),
    void                              *arg)
{
    listener->fn  = fn;
    listener->arg = arg;
    evpl_mutex_lock(&chimera_vfs_claims_lost_lock);
    DL_APPEND(chimera_vfs_claims_lost_listeners, listener);
    if (chimera_vfs_claims_lost_reported_ns) {
        fn(arg, chimera_vfs_claims_lost_reported_ns);
    }
    evpl_mutex_unlock(&chimera_vfs_claims_lost_lock);
} /* chimera_vfs_claims_lost_listen */

SYMBOL_EXPORT void
chimera_vfs_claims_lost_unlisten(struct chimera_vfs_claims_lost_cb *listener)
{
    evpl_mutex_lock(&chimera_vfs_claims_lost_lock);
    DL_DELETE(chimera_vfs_claims_lost_listeners, listener);
    evpl_mutex_unlock(&chimera_vfs_claims_lost_lock);
} /* chimera_vfs_claims_lost_unlisten */

SYMBOL_EXPORT void
chimera_vfs_claims_maybe_lost(void)
{
    struct chimera_vfs_claims_lost_cb *listener;
    struct timespec                    ts;
    uint64_t                           now;

    clock_gettime(CLOCK_MONOTONIC_COARSE, &ts);
    now = (uint64_t) ts.tv_sec * 1000000000ULL + (uint64_t) ts.tv_nsec;

    evpl_mutex_lock(&chimera_vfs_claims_lost_lock);
    chimera_vfs_claims_lost_reported_ns = now;
    DL_FOREACH(chimera_vfs_claims_lost_listeners, listener)
    {
        listener->fn(listener->arg, now);
    }
    evpl_mutex_unlock(&chimera_vfs_claims_lost_lock);
} /* chimera_vfs_claims_maybe_lost */

/* Drive the local drain for a RECALLING file (service thread). */
static void
chimera_vfs_bl_recall_drive(
    struct chimera_vfs_state      *state,
    struct chimera_vfs_file_state *file)
{
    uint8_t retain     = file->bl_recall_retain;
    bool    flush_only = (retain & CHIMERA_CLAIM_R) != 0;

    /* Recall the cache-class holders (delegations, oplocks, leases) via the
     * namespace-recall engine: full drain for a to-zero recall, flush-style
     * when the backend lets the node keep its read cover. */
    chimera_vfs_claim_trigger_ns_full(state, file, NULL, flush_only, NULL);

    /* Drain the implicit claim when it holds bits beyond the floor. */
    evpl_mutex_lock(&file->lock);
    {
        bool drain = file->implicit_active &&
            (file->implicit_claim.used & (uint8_t) ~retain) != 0;

        evpl_mutex_unlock(&file->lock);
        if (drain) {
            chimera_vfs_claim_begin_break_ex(state, &file->implicit_claim,
                                             0, 0, true);
        }
    }
} /* chimera_vfs_bl_recall_drive */

/* ------------------------------------------------------------------ */
/* Service drain and attach                                           */
/* ------------------------------------------------------------------ */

static void chimera_vfs_release_wait_complete(
    enum chimera_vfs_error error_code,
    void                  *private_data);

/* A RANGE release dispatched by the drain.  Its completion logs a failed
 * release with the handle and token, then counts down the wait it was queued
 * with, if any. */
struct chimera_vfs_bl_release_report {
    struct chimera_vfs_release_wait *wait;
    uint64_t                         fh_hash;
    uint64_t                         token;
};

static void
chimera_vfs_bl_release_report_complete(
    enum chimera_vfs_error error_code,
    void                  *private_data)
{
    struct chimera_vfs_bl_release_report *r = private_data;

    if (error_code != CHIMERA_VFS_OK) {
        chimera_vfs_error("range release failed (error %d, fh_hash %llx, "
                          "token %llu): the backend may still hold the range",
                          (int) error_code,
                          (unsigned long long) r->fh_hash,
                          (unsigned long long) r->token);
    }
    if (r->wait) {
        chimera_vfs_release_wait_complete(error_code, r->wait);
    }
    free(r);
} /* chimera_vfs_bl_release_report_complete */

/* Items that must be selected and dispatched under bl_dispatch_lock: a
 * RELEASE, so an inline confirm's drain cannot miss it, and a SESSION_END or
 * RECLAIM_DONE, so that the drain cannot slip between the selection and the
 * dispatch of a session notice that follows releases still queued.  This orders dispatch
 * only: it does not stop chimera_vfs_claim_backend_flush_releases, which
 * pops releases without this lock, nor a delegation thread, from delivering
 * a release after the session notice.  A TICKET must not hold the lock,
 * because its project_range takes it. */
static inline bool
chimera_vfs_bl_work_takes_dispatch_lock(const struct chimera_vfs_bl_work *w)
{
    return w && (w->type == CHIMERA_VFS_BL_WORK_RELEASE ||
                 w->type == CHIMERA_VFS_BL_WORK_SESSION_END ||
                 w->type == CHIMERA_VFS_BL_WORK_RECLAIM_DONE);
} /* chimera_vfs_bl_work_takes_dispatch_lock */

static void
chimera_vfs_bl_session_end_dispatch(
    struct chimera_vfs_state *state,
    uint64_t                  session_id)
{
    int i;

    for (i = 0; i < CHIMERA_VFS_MAX_MODULES; i++) {
        struct chimera_vfs_module *module = state->vfs->modules[i];

        if (module && (module->capabilities & CHIMERA_VFS_CAP_CLAIM_SESSION)) {
            chimera_vfs_claim_session_end_backend(state->service_thread, module,
                                                  session_id, NULL, NULL);
        }
    }
} /* chimera_vfs_bl_session_end_dispatch */

static void
chimera_vfs_bl_reclaim_done_dispatch(
    struct chimera_vfs_state *state,
    uint64_t                  session_id)
{
    int i;

    for (i = 0; i < CHIMERA_VFS_MAX_MODULES; i++) {
        struct chimera_vfs_module *module = state->vfs->modules[i];

        if (module && (module->capabilities & CHIMERA_VFS_CAP_CLAIM_SESSION)) {
            chimera_vfs_claim_reclaim_done_backend(state->service_thread, module,
                                                   session_id, NULL, NULL);
        }
    }
} /* chimera_vfs_bl_reclaim_done_dispatch */

/* Take the files that waited for room, releases before acquires, for as long as
 * there is some.  Every file taken is stepped, which sends its request, finds
 * that nothing is needed any more, or puts it aside again. */
static void
chimera_vfs_bl_run_deferred(struct chimera_vfs_state *state)
{
    static const enum chimera_vfs_window_class order[] = {
        CHIMERA_VFS_WINDOW_RELEASE, CHIMERA_VFS_WINDOW_ACQUIRE
    };
    struct chimera_vfs_thread                 *thread = state->service_thread;
    struct chimera_vfs_file_state             *file;

    if (!thread || !thread->close_slots) {
        return;
    }

    for (int o = 0; o < 2; o++) {
        enum chimera_vfs_window_class klass = order[o];

        for (int i = 0; i < CHIMERA_VFS_MAX_MODULES && state->bl_deferred_count[klass]; i++) {
            struct chimera_vfs_close_slot *slot = &thread->close_slots[i];

            while (slot->deferred_head[klass]) {
                if (!chimera_vfs_close_slot_room(slot, klass)) {
                    slot->waiting[klass] = 1;
                    break;
                }

                file = chimera_vfs_bl_undefer(state, slot, klass);
                chimera_vfs_bl_step(state, file);
                chimera_vfs_state_put(state, file); /* list reference */
            }
        }
    }
} /* chimera_vfs_bl_run_deferred */

SYMBOL_EXPORT void
chimera_vfs_claim_backend_drop_deferred(struct chimera_vfs_state *state)
{
    struct chimera_vfs_thread     *thread = state->service_thread;
    struct chimera_vfs_file_state *file;

    if (!thread || !thread->close_slots) {
        return;
    }

    for (int i = 0; i < CHIMERA_VFS_MAX_MODULES; i++) {
        for (int c = 0; c < CHIMERA_VFS_WINDOW_CLASSES; c++) {
            while ((file = chimera_vfs_bl_undefer(state, &thread->close_slots[i], c)) != NULL) {
                chimera_vfs_state_put(state, file);
            }
        }
    }
} /* chimera_vfs_claim_backend_drop_deferred */

SYMBOL_EXPORT uint64_t
chimera_vfs_claim_backend_waiting(struct chimera_vfs_state *state)
{
    struct chimera_vfs_bl_work *w;
    uint64_t                    n;

    if (!state) {
        return 0;
    }

    n = state->bl_deferred_count[CHIMERA_VFS_WINDOW_RELEASE];

    evpl_mutex_lock(&state->service_lock);
    for (w = state->work_head; w; w = w->next) {
        n++;
    }
    evpl_mutex_unlock(&state->service_lock);

    return n;
} /* chimera_vfs_claim_backend_waiting */

static inline bool
chimera_vfs_bl_on_mount(
    const uint8_t *fh,
    const uint8_t *mount_id)
{
    return memcmp(fh, mount_id, CHIMERA_VFS_MOUNT_ID_SIZE) == 0;
} /* chimera_vfs_bl_on_mount */

SYMBOL_EXPORT uint64_t
chimera_vfs_claim_backend_mount_work(
    struct chimera_vfs_state *state,
    const uint8_t            *mount_id,
    uint64_t                 *moved)
{
    const struct chimera_vfs_close_slot *slots;
    struct chimera_vfs_file_state       *file;
    struct chimera_vfs_bl_share         *r;
    struct chimera_vfs_bl_work          *w;
    uint64_t                             n = 0, before;

    if (!state) {
        return 0;
    }

    evpl_mutex_lock(&state->service_lock);

    for (w = state->work_head; w; w = w->next) {
        n += (w->type == CHIMERA_VFS_BL_WORK_RELEASE || w->type == CHIMERA_VFS_BL_WORK_TICKET) &&
            chimera_vfs_bl_on_mount(w->fh, mount_id);
    }
    if (n) {
        /* All mounts share this queue, and it is served in order: whatever was
         * taken off it was in front of these, or one of them. */
        *moved += state->work_taken;
    }

    for (w = state->direct_head; w; w = w->direct_next) {
        n += chimera_vfs_bl_on_mount(w->fh, mount_id);
    }

    for (file = state->service_head; file; file = file->bl_work_next) {
        n += chimera_vfs_bl_on_mount(file->fh, mount_id);
    }

    /* A share record release that has failed and is to be sent again now.  One
     * that has failed again after the umount hurried it waits for its next
     * attempt, and nothing waits for that. */
    for (r = state->share_retry_head; r; r = r->next) {
        n += r->retry_ms == 0 && chimera_vfs_bl_on_mount(r->file->fh, mount_id);
    }

    evpl_mutex_unlock(&state->service_lock);

    slots = state->service_thread ? state->service_thread->close_slots : NULL;

    for (int c = CHIMERA_VFS_WINDOW_ACQUIRE; c <= CHIMERA_VFS_WINDOW_RELEASE; c++) {
        for (int i = 0; slots && state->bl_deferred_count[c] && i < CHIMERA_VFS_MAX_MODULES; i++) {
            before = n;
            for (file = slots[i].deferred_head[c]; file; file = file->bl_deferred_next[c]) {
                n += chimera_vfs_bl_on_mount(file->fh, mount_id);
            }
            if (n != before) {
                *moved += slots[i].taken[c];
            }
        }
    }

    return n;
} /* chimera_vfs_claim_backend_mount_work */

SYMBOL_EXPORT void
chimera_vfs_claim_backend_watch(
    struct chimera_vfs_state    *state,
    struct chimera_vfs_bl_watch *watch,
    const uint8_t               *mount_id)
{
    evpl_mutex_lock(&state->service_lock);
    if (!watch->on) {
        memcpy(watch->mount_id, mount_id, CHIMERA_VFS_MOUNT_ID_SIZE);
        watch->on = true;
        /* 0 means no watch, so the id skips it when the counter wraps. */
        if (++state->watch_ids == 0) {
            ++state->watch_ids;
        }
        watch->id      = state->watch_ids;
        watch->next    = state->watches;
        state->watches = watch;
    }
    watch->news = false;
    evpl_mutex_unlock(&state->service_lock);
} /* chimera_vfs_claim_backend_watch */

SYMBOL_EXPORT void
chimera_vfs_claim_backend_unwatch(
    struct chimera_vfs_state    *state,
    struct chimera_vfs_bl_watch *watch)
{
    struct chimera_vfs_bl_watch **pp;

    evpl_mutex_lock(&state->service_lock);
    if (watch->on) {
        for (pp = &state->watches; *pp != watch; pp = &(*pp)->next) {
        }
        *pp       = watch->next;
        watch->on = false;
    }
    evpl_mutex_unlock(&state->service_lock);
} /* chimera_vfs_claim_backend_unwatch */

SYMBOL_EXPORT bool
chimera_vfs_claim_backend_if_no_news(
    struct chimera_vfs_state    *state,
    struct chimera_vfs_bl_watch *watch,
    void (                      *fn )(void *private_data),
    void                        *private_data)
{
    bool quiet;

    evpl_mutex_lock(&state->service_lock);
    quiet = !watch->news;
    if (quiet) {
        fn(private_data);
    }
    evpl_mutex_unlock(&state->service_lock);

    return quiet;
} /* chimera_vfs_claim_backend_if_no_news */

SYMBOL_EXPORT void
chimera_vfs_claim_backend_share_hurry(
    struct chimera_vfs_state          *state,
    const struct chimera_vfs_bl_watch *watch)
{
    struct chimera_vfs_bl_share *r;
    bool                         any = false;

    evpl_mutex_lock(&state->service_lock);
    for (r = state->share_retry_head; r; r = r->next) {
        /* Once per release and umount: a release that fails again after this
         * umount hurried it is not hurried again by the same umount. */
        if (r->hurried_by != watch->id &&
            chimera_vfs_bl_on_mount(r->file->fh, watch->mount_id)) {
            r->hurried_by = watch->id;
            r->retry_ms   = 0;
            any           = true;
        }
    }
    if (any && state->service_doorbell) {
        evpl_ring_doorbell(state->service_doorbell);
    }
    evpl_mutex_unlock(&state->service_lock);
} /* chimera_vfs_claim_backend_share_hurry */

SYMBOL_EXPORT bool
chimera_vfs_claim_backend_busy(struct chimera_vfs_state *state)
{
    bool busy;

    if (!state) {
        return false;
    }

    evpl_mutex_lock(&state->service_lock);
    busy = state->service_running != 0;
    evpl_mutex_unlock(&state->service_lock);

    return busy;
} /* chimera_vfs_claim_backend_busy */

/* Whether the head of the ordered lane can be sent now.  `w` is a copy taken
 * under service_lock: a cancel or a flush can free the entry itself.  A session
 * notice goes to every module that keeps claim sessions, so all of them need
 * room.  A lane entry counts as a release even when it is a TICKET, since
 * releases queue behind it and only one is outstanding at a time. */
static bool
chimera_vfs_bl_lane_room(
    struct chimera_vfs_state         *state,
    const struct chimera_vfs_bl_work *w)
{
    struct chimera_vfs_thread     *thread = state->service_thread;
    struct chimera_vfs_close_slot *slot;
    bool                           room = true;

    if (w->type == CHIMERA_VFS_BL_WORK_TICKET || w->type == CHIMERA_VFS_BL_WORK_RELEASE) {
        slot = chimera_vfs_bl_slot(state, w->fh, w->fh_len);
        room = chimera_vfs_bl_room(slot, CHIMERA_VFS_WINDOW_RELEASE);

        if (!room) {
            slot->waiting[CHIMERA_VFS_WINDOW_RELEASE] = 1;
        }
        return room;
    }

    if (!thread || !thread->close_slots) {
        return true;
    }

    for (int i = 0; i < CHIMERA_VFS_MAX_MODULES; i++) {
        struct chimera_vfs_module *module = state->vfs->modules[i];

        if (module && (module->capabilities & CHIMERA_VFS_CAP_CLAIM_SESSION)) {
            slot = chimera_vfs_close_slot_get(thread, module);

            if (!chimera_vfs_close_slot_room(slot, CHIMERA_VFS_WINDOW_RELEASE)) {
                slot->waiting[CHIMERA_VFS_WINDOW_RELEASE] = 1;
                room                                      = false;
            }
        }
    }

    return room;
} /* chimera_vfs_bl_lane_room */

SYMBOL_EXPORT bool
chimera_vfs_claim_backend_service(struct chimera_vfs_state *state)
{
    struct chimera_vfs_file_state *head, *file, *next;
    struct chimera_vfs_bl_work    *w, *checked, peek;
    bool                           locked;
    bool                           lane_held = false;

    /* A module that arbitrates ranges but not the cache aggregate still has
     * queued range releases (and session ends) to deliver. */
    if (!state || (!chimera_vfs_claim_backend_capable(state) &&
                   !chimera_vfs_claim_backend_range_capable(state) &&
                   !chimera_vfs_claim_share_capable(state))) {
        return false;
    }

    /* Before the splice, so the files it posts are served in this pass. */
    chimera_vfs_bl_share_retry_due(state);

    evpl_mutex_lock(&state->service_lock);
    state->service_running++;
    evpl_mutex_unlock(&state->service_lock);

    /* What waited longest goes first. */
    chimera_vfs_bl_run_deferred(state);

    evpl_mutex_lock(&state->service_lock);
    head                = state->service_head;
    state->service_head = NULL;
    state->service_tail = NULL;
    evpl_mutex_unlock(&state->service_lock);

    /* bl_work_queued stays SET across the splice and is cleared per file
     * just before its step: while it is set, bl_post leaves the node —
     * including its bl_work_next link — untouched, so the spliced chain
     * cannot be cross-linked into the live queue by a concurrent post.
     * (Clearing the flags at splice time let a concurrent bl_post re-link
     * a spliced-but-unprocessed file into the NEW queue; this walk then
     * nulled that shared node's bl_work_next, severing the live queue and
     * stranding everything behind it with bl_work_queued=1 — permanently
     * unserviceable parked I/O: the elbencho dirmode hang.) */
    for (file = head; file; file = next) {
        next               = file->bl_work_next;
        file->bl_work_next = NULL;

        evpl_mutex_lock(&state->service_lock);
        file->bl_work_queued = 0;
        evpl_mutex_unlock(&state->service_lock);

        if (file->bl_state == CHIMERA_VFS_BL_RECALLING) {
            chimera_vfs_bl_recall_drive(state, file);
        }
        chimera_vfs_bl_step(state, file);

        chimera_vfs_state_put(state, file); /* queue reference */
    }

    /* The ordered RANGE lane: acquire confirms and token releases execute
     * in exactly the order the local state changed.  Entries are popped ONE
     * AT A TIME under service_lock -- never spliced -- so a concurrent
     * chimera_vfs_claim_cancel can always find (and yank) a still-pending
     * TICKET in the FIFO.
     *
     * The lane is STRICTLY SERIAL across a confirm: dispatching a TICKET
     * sets work_confirming and the drain stops until that confirm
     * completes.  Nothing here may assume the backend answers inline --
     * chimera_vfs_dispatch routes a module's op to a delegation thread
     * whenever async delegation is configured, and a clustered arbiter will
     * never answer inline -- and if the next entry dispatched anyway, an
     * unlock's token release could reach the backend BEFORE the confirm it
     * was queued behind, which is exactly the collision this FIFO exists to
     * prevent.  When the backend does answer inline the completion clears
     * the gate before project_range returns, so this loop keeps draining
     * without a doorbell round trip.
     *
     * An entry whose module has no room stays at the head and holds the lane,
     * as a confirm does, because what is behind it must not overtake it.  The
     * request that frees the room rings the doorbell. */
    for (;;) {
        /* Peek the head's type before committing.  A RELEASE or a
         * SESSION_END has to be selected AND dispatched under
         * bl_dispatch_lock, so that an inline confirm's drain cannot slip
         * between the two and miss it; a TICKET must NOT hold that lock,
         * because its project_range takes it. */
        evpl_mutex_lock(&state->service_lock);
        if (state->work_confirming) {
            /* A confirm is in flight; its completion resumes the drain. */
            lane_held = state->work_head != NULL;
            evpl_mutex_unlock(&state->service_lock);
            break;
        }
        checked = state->work_head;
        locked  = chimera_vfs_bl_work_takes_dispatch_lock(checked);
        if (checked) {
            peek = *checked;
        }
        evpl_mutex_unlock(&state->service_lock);

        if (!checked) {
            break;
        }

        if (!chimera_vfs_bl_lane_room(state, &peek)) {
            lane_held = true;
            break;
        }

        if (locked) {
            evpl_mutex_lock(&state->bl_dispatch_lock);
        }

        /* Re-read: the head may have changed while the lock was not held.
         * Only take it if it is still the entry we prepared for. */
        evpl_mutex_lock(&state->service_lock);
        w = state->work_head;
        if (w != checked || (w && (w->type != peek.type || w->fh_hash != peek.fh_hash))) {
            w = NULL;
        }
        if (w) {
            state->work_head = w->next;
            if (!state->work_head) {
                state->work_tail = NULL;
            }
            w->next = NULL;
            state->work_taken++;
            if (w->type == CHIMERA_VFS_BL_WORK_TICKET && !state->vfs->close_thread.last_service) {
                state->work_confirming = true;
            }
        }
        evpl_mutex_unlock(&state->service_lock);

        if (!w) {
            if (locked) {
                evpl_mutex_unlock(&state->bl_dispatch_lock);
            }
            continue;
        }

        switch (w->type) {
            case CHIMERA_VFS_BL_WORK_TICKET:
                /* In the last service nothing is asked for any more, and the one
                 * who waits for the answer is gone: the entry is dropped, as
                 * chimera_vfs_state_destroy() drops what is left. */
                if (!state->vfs->close_thread.last_service) {
                    chimera_vfs_claim_backend_project_range(state->service_thread,
                                                            state, w->ticket, true,
                                                            false);
                }
                break;
            case CHIMERA_VFS_BL_WORK_RELEASE: {
                struct chimera_vfs_bl_release_report *r =
                    calloc(1, sizeof(*r));

                if (r) {
                    r->wait    = w->wait;
                    r->fh_hash = w->fh_hash;
                    r->token   = w->token;
                    chimera_vfs_claim_release_backend(state->service_thread,
                                                      w->fh, w->fh_len,
                                                      w->fh_hash,
                                                      w->klass,
                                                      w->token, 0,
                                                      SEEK_SET, 0, 0, NULL,
                                                      chimera_vfs_bl_release_report_complete,
                                                      r);
                } else {
                    /* Out of memory for the report: release without it, as
                     * before, so the wait is still counted down. */
                    chimera_vfs_claim_release_backend(state->service_thread,
                                                      w->fh, w->fh_len,
                                                      w->fh_hash,
                                                      w->klass,
                                                      w->token, 0,
                                                      SEEK_SET, 0, 0, NULL,
                                                      w->wait ?
                                                      chimera_vfs_release_wait_complete :
                                                      NULL,
                                                      w->wait);
                }
                evpl_mutex_unlock(&state->bl_dispatch_lock);
                break;
            }
            case CHIMERA_VFS_BL_WORK_SESSION_END:
                chimera_vfs_bl_session_end_dispatch(state, w->session_id);
                evpl_mutex_unlock(&state->bl_dispatch_lock);
                break;
            case CHIMERA_VFS_BL_WORK_RECLAIM_DONE:
                chimera_vfs_bl_reclaim_done_dispatch(state, w->session_id);
                evpl_mutex_unlock(&state->bl_dispatch_lock);
                break;
        } /* switch */
        free(w);
    }

    evpl_mutex_lock(&state->service_lock);
    state->service_running--;
    evpl_mutex_unlock(&state->service_lock);

    return lane_held || state->bl_deferred_count[CHIMERA_VFS_WINDOW_RELEASE] > 0;
} /* chimera_vfs_claim_backend_service */

SYMBOL_EXPORT void
chimera_vfs_claim_backend_attach(
    struct chimera_vfs_state  *state,
    struct chimera_vfs        *vfs,
    struct chimera_vfs_thread *service_thread,
    struct evpl_doorbell      *service_doorbell)
{
    state->vfs              = vfs;
    state->service_thread   = service_thread;
    state->service_doorbell = service_doorbell;

    /* Mint this node's wire identity: an INTERNAL-class owner whose
     * client_key distinguishes the node instance (R71's node component).
     * Boot-time ticks XOR pid is sufficient for the in-memory lifetime of
     * the state; a configured cluster node UUID replaces it when
     * projection goes multi-node. */
    memset(&state->node_owner, 0, sizeof(state->node_owner));
    state->node_owner.proto      = CHIMERA_CLAIM_PROTO_INTERNAL;
    state->node_owner.client_key =
        chimera_vfs_now_ticks() ^ ((uint64_t) getpid() << 32);
    state->node_owner.owner_lo = 0;
    state->node_owner.owner_hi = 0;
} /* chimera_vfs_claim_backend_attach */

/* Called by the service thread before it destroys its doorbell.  Work
 * enqueued after detach is never serviced (teardown traffic on other vfs
 * threads can still release claims); chimera_vfs_state_destroy sweeps the
 * leftover entries. */
SYMBOL_EXPORT void
chimera_vfs_claim_backend_detach(struct chimera_vfs_state *state)
{
    evpl_mutex_lock(&state->service_lock);
    state->service_doorbell = NULL;
    state->share_draining   = true; /* nothing is retried from here on */
    evpl_mutex_unlock(&state->service_lock);
} /* chimera_vfs_claim_backend_detach */

/* ------------------------------------------------------------------ */
/* RANGE projection                                                   */
/* ------------------------------------------------------------------ */

/* One in-flight backend RANGE confirm.  Core-owned, and carrying a SNAPSHOT
 * of what the completion needs out of the ticket: a cancel that loses hands
 * the completion to the callback, and the core reads nothing more from the
 * ticket once the confirm is dispatched. */
struct chimera_vfs_bl_range_op {
    struct chimera_vfs_state      *state;
    struct chimera_vfs_file_state *file;
    struct chimera_vfs_claim      *claim;
    chimera_vfs_claim_acquire_cb_t cb;
    void                          *cb_private;
    bool                           serial_lane;
    /* The claim was held before the confirm: a refusal leaves it linked. */
    bool                           held;
};

static void
chimera_vfs_bl_range_complete(
    enum chimera_vfs_error                     error_code,
    uint8_t                                    granted,
    uint64_t                                   token,
    const struct chimera_claim_range_conflict *bconflict,
    void                                      *private_data)
{
    struct chimera_vfs_bl_range_op *op          = private_data;
    struct chimera_vfs_state       *state       = op->state;
    struct chimera_vfs_file_state  *file        = op->file;
    struct chimera_vfs_claim       *claim       = op->claim;
    chimera_vfs_claim_acquire_cb_t  cb          = op->cb;
    void                           *cb_private  = op->cb_private;
    bool                            serial_lane = op->serial_lane;
    bool                            held        = op->held;

    free(op);

    /* The hint was only good for the backend call that just completed. */
    claim->open_hint = NULL;

    /* Resume the serial lane before the callback runs: the callback is
     * protocol code that can take arbitrary locks, and nothing it does
     * needs the lane held. */
    if (serial_lane) {
        evpl_mutex_lock(&state->service_lock);
        state->work_confirming = false;
        if (state->work_head && state->service_doorbell) {
            evpl_ring_doorbell(state->service_doorbell);
        }
        evpl_mutex_unlock(&state->service_lock);
    }

    if (error_code == CHIMERA_VFS_ENOTSUP) {
        /* The backend does not arbitrate ranges (the capability gate in
         * chimera_vfs_claim_acquire_backend answered for it).  That is not a
         * refusal -- nobody outside this node has an opinion -- so the local
         * grant stands, and the file is marked so we stop asking. */
        evpl_mutex_lock(&file->lock);
        file->bl_range_disabled = 1;
        file->bl_range_probed   = 1;
        evpl_mutex_unlock(&file->lock);

        cb(CHIMERA_CLAIM_GRANTED, claim, NULL, cb_private);
        chimera_vfs_state_put(state, file);
        return;
    }

    if (error_code == CHIMERA_VFS_OK && granted) {
        uint64_t old_token;

        evpl_mutex_lock(&file->lock);
        old_token            = claim->backend_token;
        claim->backend_token = token;
        /* A reclaim is one-shot.  A later carve or regrant copies this
         * claim's owner and must not ask the backend to reclaim again. */
        claim->owner.flags &= (uint8_t) ~CHIMERA_CLAIM_OWNER_RECLAIM;
        if (old_token && old_token != token) {
            /* A re-projection of a claim the backend already granted (a lock
             * upgrade re-confirms the same claim record) must retire the
             * record the old token names, or the backend keeps its per-token
             * state -- and the handle under it -- forever.  Enqueued under
             * file->lock, exactly as chimera_vfs_claim_release does. */
            chimera_vfs_claim_backend_release_token(state, file, old_token);
        }
        evpl_mutex_unlock(&file->lock);

        cb(CHIMERA_CLAIM_GRANTED, claim, NULL, cb_private);
    } else {
        struct chimera_vfs_claim_conflict conflict;
        uint64_t                          req_offset = claim->offset;
        uint64_t                          req_length = claim->length;

        /* Rollback the optimistic local insert, unless the claim was held
         * before the confirm; the conflict is remote and reported empty
         * (whole-file, no local holder to describe). */
        if (!held) {
            chimera_vfs_claim_release(state, file, claim);
        }

        /* Describe the winner as precisely as the backend could: a
         * passthrough arbiter knows the real holder's range and pid, and a
         * caller answering F_GETLK needs them.  Backends that cannot say
         * report no conflict type, and the record degrades to the honest
         * whole-file "somewhere remote". */
        memset(&conflict, 0, sizeof(conflict));
        if (error_code == CHIMERA_VFS_ERETRY) {
            /* The backend has no answer yet (for example an arbiter that is
             * still starting).  Not a failure worth logging, and not a
             * holder: the caller is told to try again, naming only the
             * requested range.  This is RANGE claim acquire only.  The
             * denial is final for this call: a blocking acquire is not
             * requeued, and when to try again is the protocol layer's
             * decision. */
            conflict.retry  = 1;
            conflict.offset = req_offset;
            conflict.length = req_length;
        } else if (error_code != CHIMERA_VFS_OK) {
            /* The backend could not decide at all (I/O or transport error),
             * so nothing names a holder.  The grant is still denied, since it
             * is not confirmed, but only the requested range: a whole-file
             * conflict would misreport the file as locked. */
            chimera_vfs_error("range confirm failed (error %d, fh_hash %llx, "
                              "range %llu+%llu): denying the requested range",
                              (int) error_code,
                              (unsigned long long) file->fh_hash,
                              (unsigned long long) claim->offset,
                              (unsigned long long) claim->length);
            conflict.error  = 1;
            conflict.offset = req_offset;
            conflict.length = req_length;
        } else if (bconflict && bconflict->type != CHIMERA_VFS_LOCK_UNLOCK) {
            conflict.offset = bconflict->offset;
            conflict.length = bconflict->length;
            conflict.used   = (bconflict->type == CHIMERA_VFS_LOCK_WRITE)
                ? (CHIMERA_CLAIM_LR | CHIMERA_CLAIM_LW) : CHIMERA_CLAIM_LR;
            conflict.owner.owner_lo = bconflict->pid;
        } else {
            conflict.offset = 0;
            conflict.length = UINT64_MAX;
        }
        cb(CHIMERA_CLAIM_DENIED, NULL, &conflict, cb_private);
    }

    chimera_vfs_state_put(state, file);
} /* chimera_vfs_bl_range_complete */

/* Confirm a locally-granted RANGE claim with the backend before its
 * callback fires.  `thread` must be the calling vfs thread.  Fires the
 * ticket's callback on completion (GRANTED with the token recorded, or
 * DENIED, after rollback unless the claim was `held`), unless a concurrent
 * cancel claims the ticket first.  `serial_lane` is true only for the service drain's dispatch, so
 * the completion knows whether to release the lane gate. */
void
chimera_vfs_claim_backend_project_range(
    struct chimera_vfs_thread          *thread,
    struct chimera_vfs_state           *state,
    struct chimera_vfs_pending_acquire *ticket,
    bool                                serial_lane,
    bool                                held)
{
    struct chimera_vfs_claim       *claim = ticket->claim;
    struct chimera_vfs_file_state  *file  = ticket->file;
    struct chimera_vfs_bl_range_op *op;

    /* Any queued releases for this file's records must land first. */
    chimera_vfs_claim_backend_drain_releases(thread, state, file);

    op              = calloc(1, sizeof(*op));
    op->state       = state;
    op->file        = file;
    op->serial_lane = serial_lane;
    op->held        = held;
    /* Snapshot the ticket now, while it is unambiguously ours: from the
     * moment a cancel claims this op the ticket is the canceller's to free
     * and the completion must not read it. */
    op->claim      = claim;
    op->cb         = ticket->cb;
    op->cb_private = ticket->private_data;

    chimera_vfs_state_get(state, file->fh, file->fh_len, file->fh_hash, false);

    chimera_vfs_claim_acquire_backend(
        thread, file->fh, file->fh_len, file->fh_hash,
        CHIMERA_VFS_CLAIM_KLASS_RANGE, 0, 0,
        (claim->used & CHIMERA_CLAIM_LW) ? 1 : 0,
        ticket->wait ? CHIMERA_VFS_CLAIM_WAIT : 0, SEEK_SET,
        claim->offset, claim->length,
        &claim->owner, 0, claim->open_hint,
        chimera_vfs_claim_backend_recall, state,
        chimera_vfs_bl_range_complete, op);
} /* chimera_vfs_claim_backend_project_range */

struct chimera_vfs_bl_range_cover {
    struct chimera_vfs_thread          *thread;
    struct chimera_vfs_state           *state;
    struct chimera_vfs_pending_acquire *ticket;
    bool                                held;
};

static void
chimera_vfs_bl_range_after_cover(
    enum chimera_vfs_error result,
    void                  *private_data)
{
    struct chimera_vfs_bl_range_cover  *ctx    = private_data;
    struct chimera_vfs_thread          *thread = ctx->thread;
    struct chimera_vfs_state           *state  = ctx->state;
    struct chimera_vfs_pending_acquire *ticket = ctx->ticket;
    bool                                held   = ctx->held;

    free(ctx);

    if (result == CHIMERA_VFS_OK) {
        chimera_vfs_claim_backend_project_range(thread, state, ticket, false,
                                                held);
    } else {
        struct chimera_vfs_file_state    *file  = ticket->file;
        struct chimera_vfs_claim         *claim = ticket->claim;
        chimera_vfs_claim_acquire_cb_t    cb    = ticket->cb;
        void                             *priv  = ticket->private_data;
        struct chimera_vfs_claim_conflict conflict;

        /* The same rollback as a refused confirm: the optimistic local grant
         * goes (a claim held before the confirm stays), and the answer names
         * only the range that was asked for.  A bound that passed asks for a
         * retry; a refusal is final. */
        memset(&conflict, 0, sizeof(conflict));
        conflict.retry   = (result == CHIMERA_VFS_ERETRY);
        conflict.refused = (result == CHIMERA_VFS_EACCES);
        conflict.offset  = claim->offset;
        conflict.length  = claim->length;

        if (!held) {
            chimera_vfs_claim_release(state, file, claim);
        }
        cb(CHIMERA_CLAIM_DENIED, NULL, &conflict, priv);
    }
} /* chimera_vfs_bl_range_after_cover */

/* Confirm a range claim with the backend, after the backend's token covers the
 * bit the claim needs.  Runs on the caller's thread and never inside the
 * service lane: a wait there would hold up the releases queued behind it. */
void
chimera_vfs_claim_backend_project_range_covered(
    struct chimera_vfs_thread          *thread,
    struct chimera_vfs_state           *state,
    struct chimera_vfs_pending_acquire *ticket,
    bool                                held)
{
    struct chimera_vfs_bl_range_cover *ctx;
    struct chimera_vfs_claim          *claim = ticket->claim;

    if (ticket->wait ||
        chimera_vfs_claim_cache_mode(thread, ticket->file) != CHIMERA_VFS_CACHE_RECORD) {
        chimera_vfs_claim_backend_project_range(thread, state, ticket, false,
                                                held);
        return;
    }

    ctx         = calloc(1, sizeof(*ctx));
    ctx->thread = thread;
    ctx->state  = state;
    ctx->ticket = ticket;
    ctx->held   = held;

    /* The claim is linked already, so the token's target carries its bit. */
    chimera_vfs_cover_wait_for_claim(thread, ticket->file,
                                     (claim->used & CHIMERA_CLAIM_LW) ?
                                     CHIMERA_CLAIM_W : CHIMERA_CLAIM_R,
                                     CHIMERA_VFS_COVER_BOUND_MS,
                                     chimera_vfs_bl_range_after_cover, ctx);
} /* chimera_vfs_claim_backend_project_range_covered */

SYMBOL_EXPORT void
chimera_vfs_claim_backend_test_range(
    struct chimera_vfs_thread             *thread,
    struct chimera_vfs_state              *state,
    struct chimera_vfs_file_state         *file,
    const uint8_t                         *fh,
    uint8_t                                fh_len,
    uint64_t                               fh_hash,
    uint8_t                                exclusive,
    uint64_t                               offset,
    uint64_t                               length,
    const struct chimera_claim_owner      *owner,
    chimera_vfs_claim_acquire_backend_cb_t callback,
    void                                  *private_data)
{
    /* Same ordering as an acquire confirm: queued releases for this file go
    * out before the probe, so the answer reflects every unlock this node
    * has already replied to.  Drain by handle: a node with no file state
    * can still hold a queued release for the file (a CLOSE just before). */
    (void) file;
    chimera_vfs_claim_backend_drain_releases_fh(thread, state, fh, fh_len,
                                                fh_hash);

    chimera_vfs_claim_acquire_backend(
        thread, fh, fh_len, fh_hash,
        CHIMERA_VFS_CLAIM_KLASS_RANGE, 0, 0,
        exclusive, CHIMERA_VFS_CLAIM_TEST, SEEK_SET,
        offset, length, owner, 0, NULL,
        chimera_vfs_claim_backend_recall, state,
        callback, private_data);
} /* chimera_vfs_claim_backend_test_range */

/* True when a RANGE claim on `file` must be confirmed with a backend before
 * its grant completes.  Resolves/caches the module's RANGE capability per
 * file, separately from the AGGREGATE probe: a backend commonly arbitrates
 * one and not the other.
 *
 * The construct check is the synchrony gate.  A backend confirm reaches a
 * module that lists CLAIM_ACQUIRE in blocking_ops through a delegation
 * thread, so its callback lands on another thread later; callers that can
 * wait (POSIX fcntl on its condvar, NLM and NFSv4 on their ticket queues)
 * are fine with that, but the SMB byte-range path resolves a whole
 * multi-element request synchronously and rolls earlier elements back on a
 * later failure, which a deferred answer would break.  SMB locks therefore stay node-local against
 * a blocking arbiter -- exactly what they did before ranges projected at
 * all -- rather than being made to wait for an answer they cannot wait
 * for.  An inline arbiter (memfs) serves everyone. */
bool
chimera_vfs_claim_backend_range_projects(
    struct chimera_vfs_state       *state,
    struct chimera_vfs_file_state  *file,
    struct chimera_vfs_thread      *thread,
    const struct chimera_vfs_claim *claim)
{
    struct chimera_vfs_module *module;

    if (!state || !thread || file->bl_range_disabled ||
        !chimera_vfs_claim_backend_range_capable(state)) {
        return false;
    }

    module = chimera_vfs_resolve_mount(thread, file->fh, file->fh_len, 0, NULL);

    if (!file->bl_range_probed) {
        evpl_mutex_lock(&file->lock);
        file->bl_range_probed = 1;
        if (!module || !(module->capabilities & CHIMERA_VFS_CAP_CLAIM_RANGE)) {
            file->bl_range_disabled = 1;
        }
        evpl_mutex_unlock(&file->lock);
    }
    if (file->bl_range_disabled) {
        return false;
    }

    if (claim && claim->construct == CHIMERA_CONSTRUCT_LOCK_SMB && module &&
        (module->blocking_ops & CHIMERA_VFS_OP_BIT(CHIMERA_VFS_OP_CLAIM_ACQUIRE))) {
        return false;
    }

    /* An unlock must be observable to other PROCESSES the instant it
     * returns, so whoever releases a projected range has to wait for the
     * backend to actually drop it (chimera_vfs_claim_backend_flush_releases).
     * The POSIX client can wait -- it is a synchronous API on an application
     * thread.  The NLM and NFSv4 handlers cannot block, so they wait by
     * continuation instead: the unlock path arms a release wait and replies
     * from its completion.
     *
     * NFSv4 projects, and its LOCKU answers only after the backend has
     * dropped the released records (nfs4_proc_locku.c), so no other node sees
     * those bytes held once the client has its reply.  The remainders of a
     * partial unlock are confirmed in place
     * (chimera_vfs_claim_project_held) before the old record goes.
     *
     * NLM keeps arbitrating node-locally, exactly as it did before ranges
     * projected at all: it also cancels, and a cancel of a projected ticket
     * is not exercised by anything yet. */
    if (claim &&
        claim->owner.proto != CHIMERA_CLAIM_PROTO_POSIX &&
        claim->owner.proto != CHIMERA_CLAIM_PROTO_NFSV4) {
        return false;
    }

    return true;
} /* chimera_vfs_claim_backend_range_projects */

/* Take the queued releases of one file off the FIFO, in order, for the calling
 * thread to send.  They go on the state's direct list under the same lock.
 * Returns them linked through `next`, and how many there are. */
static struct chimera_vfs_bl_work *
chimera_vfs_bl_take_releases(
    struct chimera_vfs_state *state,
    const uint8_t            *fh,
    uint8_t                   fh_len,
    uint64_t                  fh_hash,
    int                      *r_n)
{
    struct chimera_vfs_bl_work *w, **pp;
    struct chimera_vfs_bl_work *mine = NULL, **mtail = &mine;
    int                         n = 0;

    evpl_mutex_lock(&state->service_lock);
    pp = &state->work_head;
    while ((w = *pp)) {
        if (w->type == CHIMERA_VFS_BL_WORK_RELEASE &&
            w->fh_hash == fh_hash &&
            w->fh_len == fh_len &&
            memcmp(w->fh, fh, w->fh_len) == 0) {
            *pp = w->next;
            if (state->work_tail == w) {
                state->work_tail = NULL; /* recomputed below */
            }
            w->next = NULL;
            *mtail = w;
            mtail = &w->next;
            n++;

            w->direct_state = state;
            w->direct_prev  = NULL;
            w->direct_next  = state->direct_head;
            if (w->direct_next) {
                w->direct_next->direct_prev = w;
            }
            state->direct_head = w;
            continue;
        }
        pp = &w->next;
    }
    if (!state->work_tail) {
        for (w = state->work_head; w; w = w->next) {
            state->work_tail = w;
        }
    }
    evpl_mutex_unlock(&state->service_lock);

    *r_n = n;
    return mine;
} /* chimera_vfs_bl_take_releases */

/* A drain that tells the caller when the backend has actually let
 * the ranges go.
 *
 * Ordering the releases is enough WITHIN a node -- a later acquire drains
 * them first -- but an unlock has to be observable OUTSIDE it too: POSIX
 * says that when the unlock call returns, the range is free, and another
 * process asking the shared arbiter cannot be made to wait on this node's
 * work queue.  So an unlock path dispatches its releases here and waits for
 * `cb`, which fires once every one of them has completed (immediately, if
 * there were none). */
struct chimera_vfs_bl_flush {
    void        (*cb)(
        void *private_data);
    void       *private_data;
    _Atomic int outstanding;
};

static void
chimera_vfs_bl_flush_complete(struct chimera_vfs_bl_flush *fl)
{
    if (atomic_fetch_sub(&fl->outstanding, 1) == 1) {
        fl->cb(fl->private_data);
        free(fl);
    }
} /* chimera_vfs_bl_flush_complete */

/* The module has answered a release that a thread sent itself: it reports to the
 * wait it was queued with, and then to the flush, when it is part of one. */
static void
chimera_vfs_bl_direct_complete(
    enum chimera_vfs_error error_code,
    void                  *private_data)
{
    struct chimera_vfs_bl_work      *w     = private_data;
    struct chimera_vfs_state        *state = w->direct_state;
    struct chimera_vfs_release_wait *wait  = w->wait;
    struct chimera_vfs_bl_flush     *fl    = w->flush;

    evpl_mutex_lock(&state->service_lock);
    if (w->direct_prev) {
        w->direct_prev->direct_next = w->direct_next;
    } else {
        state->direct_head = w->direct_next;
    }
    if (w->direct_next) {
        w->direct_next->direct_prev = w->direct_prev;
    }
    evpl_mutex_unlock(&state->service_lock);

    free(w);

    if (wait) {
        chimera_vfs_release_wait_complete(error_code, wait);
    }
    if (fl) {
        chimera_vfs_bl_flush_complete(fl);
    }
} /* chimera_vfs_bl_direct_complete */

static void
chimera_vfs_bl_send_direct(
    struct chimera_vfs_thread   *thread,
    struct chimera_vfs_bl_work  *mine,
    struct chimera_vfs_bl_flush *fl)
{
    struct chimera_vfs_bl_work *w;

    while ((w = mine)) {
        mine     = w->next; /* the completion frees it */
        w->flush = fl;
        chimera_vfs_claim_release_backend(thread, w->fh, w->fh_len, w->fh_hash,
                                          w->klass,
                                          w->token, 0,
                                          SEEK_SET, 0, 0, NULL,
                                          chimera_vfs_bl_direct_complete, w);
    }
} /* chimera_vfs_bl_send_direct */

SYMBOL_EXPORT void
chimera_vfs_claim_backend_flush_releases(
    struct chimera_vfs_thread     *thread,
    struct chimera_vfs_state      *state,
    struct chimera_vfs_file_state *file,
    void (                        *cb )(void *private_data),
    void                          *private_data)
{
    struct chimera_vfs_bl_work  *mine;
    struct chimera_vfs_bl_flush *fl;
    int                          n;

    mine = chimera_vfs_bl_take_releases(state, file->fh, file->fh_len, file->fh_hash, &n);

    if (n == 0) {
        cb(private_data);
        return;
    }

    fl               = calloc(1, sizeof(*fl));
    fl->cb           = cb;
    fl->private_data = private_data;
    /* Seeded one above the dispatch count so an early completion cannot
     * fire the callback before the last release has been issued. */
    atomic_store(&fl->outstanding, n + 1);

    chimera_vfs_bl_send_direct(thread, mine, fl);
    chimera_vfs_bl_flush_complete(fl);
} /* chimera_vfs_claim_backend_flush_releases */

/* Drain queued RELEASE entries matching `file` and dispatch them inline on
 * `thread`, IN ORDER, before a confirm for the same file: any admit that
 * observed the range free happens-after the release was enqueued (the
 * enqueue runs under file->lock), so draining here closes every
 * release-then-relock ordering regardless of which path released. */
void
chimera_vfs_claim_backend_drain_releases_fh(
    struct chimera_vfs_thread *thread,
    struct chimera_vfs_state  *state,
    const uint8_t             *fh,
    uint8_t                    fh_len,
    uint64_t                   fh_hash)
{
    int n;

    /* Selection and dispatch together: see bl_dispatch_lock in vfs_claim.h. */
    evpl_mutex_lock(&state->bl_dispatch_lock);
    chimera_vfs_bl_send_direct(thread,
                               chimera_vfs_bl_take_releases(state, fh, fh_len, fh_hash, &n),
                               NULL);
    evpl_mutex_unlock(&state->bl_dispatch_lock);
} /* chimera_vfs_claim_backend_drain_releases_fh */

void
chimera_vfs_claim_backend_drain_releases(
    struct chimera_vfs_thread     *thread,
    struct chimera_vfs_state      *state,
    struct chimera_vfs_file_state *file)
{
    chimera_vfs_claim_backend_drain_releases_fh(thread, state, file->fh,
                                                file->fh_len, file->fh_hash);
} /* chimera_vfs_claim_backend_drain_releases */

/* Cancel a RANGE acquire confirm that is still QUEUED on the work FIFO --
 * the confirm has not started, so yanking the entry means the callback will
 * never be invoked and the caller owns the ticket.  Returns true then.
 *
 * NEVER blocks.  False means the callback owns the completion: it is
 * running, or about to run, on the thread that dispatched the confirm.  A
 * ticket whose confirm has been dispatched is deliberately NOT reclaimable
 * (see chimera_vfs_claim_cancel in vfs_claim.h for why the caller-owned
 * claim makes that unsafe).
 *
 * This used to spin on sched_yield() until the in-flight confirm's callback
 * returned, so that false could promise the callback had FINISHED.  That
 * turned any caller holding a lock its callback also takes into a deadlock:
 * an NLM client teardown cancels under nlm_state.mutex while the confirm it
 * waits for is blocked taking that same mutex in NLM's acquire callback. */
bool
chimera_vfs_claim_backend_ticket_cancel(
    struct chimera_vfs_state           *state,
    struct chimera_vfs_pending_acquire *ticket)
{
    struct chimera_vfs_bl_work *w, **pp;
    struct chimera_vfs_bl_work *yanked = NULL;

    evpl_mutex_lock(&state->service_lock);

    pp = &state->work_head;
    while ((w = *pp)) {
        if (w->type == CHIMERA_VFS_BL_WORK_TICKET && w->ticket == ticket) {
            *pp = w->next;
            if (state->work_tail == w) {
                state->work_tail = NULL;
                if (state->work_head) {
                    struct chimera_vfs_bl_work *t;

                    for (t = state->work_head; t; t = t->next) {
                        state->work_tail = t;
                    }
                }
            }
            yanked = w;
            break;
        }
        pp = &w->next;
    }

    evpl_mutex_unlock(&state->service_lock);

    free(yanked);

    return yanked != NULL;
} /* chimera_vfs_claim_backend_ticket_cancel */

/* Append one entry to the ordered backend-RANGE work FIFO. */
static void
chimera_vfs_bl_work_enqueue(
    struct chimera_vfs_state   *state,
    struct chimera_vfs_bl_work *work)
{
    evpl_mutex_lock(&state->service_lock);
    if (work->fh_len) {
        chimera_vfs_bl_note_work(state, work->fh);
    }
    work->next = NULL;
    if (state->work_tail) {
        state->work_tail->next = work;
    } else {
        state->work_head = work;
    }
    state->work_tail = work;
    /* Ring under service_lock: see chimera_vfs_bl_post. */
    if (state->service_doorbell) {
        evpl_ring_doorbell(state->service_doorbell);
    }
    evpl_mutex_unlock(&state->service_lock);
} /* chimera_vfs_bl_work_enqueue */

/* Called once per queued RELEASE that carries a wait, when the backend has
 * completed it (or the attempt failed).  The count is taken before the item
 * is queued, so it cannot reach zero while a release is still outstanding. */
static void
chimera_vfs_release_wait_complete(
    enum chimera_vfs_error error_code,
    void                  *private_data)
{
    struct chimera_vfs_release_wait *wait = private_data;

    (void) error_code;

    if (atomic_fetch_sub(&wait->outstanding, 1) == 1) {
        wait->done(wait->private_data);
    }
} /* chimera_vfs_release_wait_complete */

SYMBOL_EXPORT void
chimera_vfs_release_wait_arm(
    struct chimera_vfs_release_wait *wait,
    void (                          *done )(void *private_data),
    void                            *private_data)
{
    atomic_store(&wait->outstanding, 1);
    wait->done         = done;
    wait->private_data = private_data;
} /* chimera_vfs_release_wait_arm */

SYMBOL_EXPORT void
chimera_vfs_release_wait_disarm(struct chimera_vfs_release_wait *wait)
{
    chimera_vfs_release_wait_complete(CHIMERA_VFS_OK, wait);
} /* chimera_vfs_release_wait_disarm */

SYMBOL_EXPORT void
chimera_vfs_release_wait_hold(struct chimera_vfs_release_wait *wait)
{
    atomic_fetch_add(&wait->outstanding, 1);
} /* chimera_vfs_release_wait_hold */

SYMBOL_EXPORT void
chimera_vfs_release_wait_put(struct chimera_vfs_release_wait *wait)
{
    chimera_vfs_release_wait_complete(CHIMERA_VFS_OK, wait);
} /* chimera_vfs_release_wait_put */

SYMBOL_EXPORT bool
chimera_vfs_release_wait_idle(struct chimera_vfs_release_wait *wait)
{
    return atomic_load(&wait->outstanding) == 1;
} /* chimera_vfs_release_wait_idle */

/* Release of a projected RANGE token, queued behind every previously queued
 * backend op: a subsequent acquire of the freed range must not overtake this
 * release at the backend.  When wait is given, it is counted down when the
 * backend answers; the caller does not block here. */
static bool
chimera_vfs_bl_release_wait(
    struct chimera_vfs_state        *state,
    struct chimera_vfs_file_state   *file,
    uint64_t                         token,
    uint8_t                          klass,
    struct chimera_vfs_release_wait *wait)
{
    struct chimera_vfs_bl_work *work;

    work        = calloc(1, sizeof(*work));
    work->type  = CHIMERA_VFS_BL_WORK_RELEASE;
    work->klass = klass;
    memcpy(work->fh, file->fh, file->fh_len);
    work->fh_len  = file->fh_len;
    work->fh_hash = file->fh_hash;
    work->token   = token;
    work->wait    = wait;

    if (wait) {
        atomic_fetch_add(&wait->outstanding, 1);
    }
    chimera_vfs_bl_work_enqueue(state, work);
    return true;
} /* chimera_vfs_bl_release_wait */

SYMBOL_EXPORT bool
chimera_vfs_claim_backend_release_token_wait(
    struct chimera_vfs_state        *state,
    struct chimera_vfs_file_state   *file,
    uint64_t                         token,
    struct chimera_vfs_release_wait *wait)
{
    /* RANGE tokens: ask about ranges.  Gating this on the aggregate
     * capability would silently drop the release on a node whose only
     * arbitrating backend does ranges -- leaking the record and leaving a
     * range locked against everyone. */
    if (!state || !token || !chimera_vfs_claim_backend_range_capable(state)) {
        return false;
    }

    return chimera_vfs_bl_release_wait(state, file, token,
                                       CHIMERA_VFS_CLAIM_KLASS_RANGE, wait);
} /* chimera_vfs_claim_backend_release_token_wait */

SYMBOL_EXPORT bool
chimera_vfs_claim_backend_release_record_wait(
    struct chimera_vfs_state        *state,
    struct chimera_vfs_file_state   *file,
    uint64_t                         token,
    struct chimera_vfs_release_wait *wait)
{
    if (!state || !token || !chimera_vfs_claim_backend_record_capable(state)) {
        return false;
    }

    return chimera_vfs_bl_release_wait(state, file, token,
                                       CHIMERA_VFS_CLAIM_KLASS_RECORD, wait);
} /* chimera_vfs_claim_backend_release_record_wait */

/* Release the backend token of `claim`, by the klass that acquired it: a
 * cache claim holds a record, every other claim a range token.  The same
 * ordered work item either way. */
SYMBOL_EXPORT bool
chimera_vfs_claim_backend_release_claim_wait(
    struct chimera_vfs_state        *state,
    struct chimera_vfs_file_state   *file,
    const struct chimera_vfs_claim  *claim,
    uint64_t                         token,
    struct chimera_vfs_release_wait *wait)
{
    return claim->klass == CHIMERA_CLAIM_CLASS_CACHE
        ? chimera_vfs_claim_backend_release_record_wait(state, file, token, wait)
        : chimera_vfs_claim_backend_release_token_wait(state, file, token, wait);
} /* chimera_vfs_claim_backend_release_claim_wait */

SYMBOL_EXPORT void
chimera_vfs_claim_backend_session_end(
    struct chimera_vfs_state *state,
    uint64_t                  session_id)
{
    struct chimera_vfs_bl_work *work;

    if (!state || !session_id || !chimera_vfs_claim_backend_session_capable(state)) {
        return;
    }

    work = calloc(1, sizeof(*work));
    chimera_vfs_abort_if(!work, "out of memory queueing a claim session end");
    work->type       = CHIMERA_VFS_BL_WORK_SESSION_END;
    work->session_id = session_id;
    chimera_vfs_bl_work_enqueue(state, work);
} /* chimera_vfs_claim_backend_session_end */

SYMBOL_EXPORT void
chimera_vfs_claim_backend_reclaim_done(
    struct chimera_vfs_state *state,
    uint64_t                  session_id)
{
    struct chimera_vfs_bl_work *work;

    if (!state || !session_id || !chimera_vfs_claim_backend_session_capable(state)) {
        return;
    }

    work = calloc(1, sizeof(*work));
    chimera_vfs_abort_if(!work, "out of memory queueing a claim reclaim done");
    work->type       = CHIMERA_VFS_BL_WORK_RECLAIM_DONE;
    work->session_id = session_id;
    chimera_vfs_bl_work_enqueue(state, work);
} /* chimera_vfs_claim_backend_reclaim_done */

SYMBOL_EXPORT void
chimera_vfs_claim_backend_release_token(
    struct chimera_vfs_state      *state,
    struct chimera_vfs_file_state *file,
    uint64_t                       token)
{
    (void) chimera_vfs_claim_backend_release_token_wait(state, file, token,
                                                        NULL);
} /* chimera_vfs_claim_backend_release_token */

/* Take a claim's backend RANGE token off it.  The claim stays linked and
 * held on this node, but releasing it no longer releases the backend record:
 * the caller owns the record from here and hands the token to
 * chimera_vfs_claim_backend_release_token() once nothing depends on it. */
SYMBOL_EXPORT uint64_t
chimera_vfs_claim_backend_take_token(
    struct chimera_vfs_file_state *file,
    struct chimera_vfs_claim      *claim)
{
    uint64_t token;

    evpl_mutex_lock(&file->lock);
    token                = claim->backend_token;
    claim->backend_token = 0;
    evpl_mutex_unlock(&file->lock);

    return token;
} /* chimera_vfs_claim_backend_take_token */

/* Queue a projectable RANGE acquire confirm on the same ordered lane. */
void
chimera_vfs_claim_backend_defer_ticket(
    struct chimera_vfs_state           *state,
    struct chimera_vfs_pending_acquire *ticket)
{
    struct chimera_vfs_file_state *file = ticket->file;
    struct chimera_vfs_bl_work    *work;

    work         = calloc(1, sizeof(*work));
    work->type   = CHIMERA_VFS_BL_WORK_TICKET;
    work->ticket = ticket;
    memcpy(work->fh, file->fh, file->fh_len);
    work->fh_len  = file->fh_len;
    work->fh_hash = file->fh_hash;

    chimera_vfs_bl_work_enqueue(state, work);
} /* chimera_vfs_claim_backend_defer_ticket */
