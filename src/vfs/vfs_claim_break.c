// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#include "common/thread.h"
#include <stdlib.h>
#include <string.h>

#include "vfs_claim.h"
#include "vfs_claim_internal.h"
#include "vfs_internal.h"
#include "vfs_claim_metrics.h"
#include "common/macros.h"

/*
 * vfs_claim_break.c — the break state machine and the trigger engine
 * (Table 2).  One collect/pin/break loop replaces the six walkers of the
 * old lease core; per-trigger semantics (victim selection, floor,
 * exemptions, style) are the rows of chimera_vfs_claim_trigger_row().
 */

/* -------------------------------------------------------------------- */
/* Cascade helpers                                                      */
/* -------------------------------------------------------------------- */

/* -------------------------------------------------------------------- */
/* begin_break / ack / revoke / park                                    */
/* -------------------------------------------------------------------- */

/* The break itself.  `file` is the file the caller found the claim on.  With
 * `require_linked` the claim must still be linked to it once the lock is held:
 * a caller that dropped the lock after finding the claim can find it released,
 * and then nothing is broken.  Returns false when it was skipped for that
 * reason. */
static bool
chimera_vfs_claim_begin_break_core(
    struct chimera_vfs_state      *state,
    struct chimera_vfs_file_state *file,
    struct chimera_vfs_claim      *claim,
    uint8_t                        floor,
    uint32_t                       deadline_ms,
    bool                           one_shot,
    bool                           require_linked)
{
    chimera_vfs_claim_break_cb_t cb;
    void                        *cb_priv;
    uint8_t                      step = 0;
    uint64_t                     now;
    bool                         should_invoke;

    if (deadline_ms == 0) {
        deadline_ms = state ? state->default_break_deadline_ms
            : CHIMERA_VFS_CLAIM_DEFAULT_BREAK_DEADLINE_MS;
    }

    if (file) {
        evpl_mutex_lock(&file->lock);
    }

    if (require_linked && claim->file != file) {
        evpl_mutex_unlock(&file->lock);
        return false;
    }

    /* An ACKED holder settled at 0 and grants nothing: step computes to
     * used (0) below and the call no-ops, exactly like the old core (which
     * treated ACKED as not-BREAKING without re-arming it).  Re-arming to
     * IDLE happens only through a real re-open (grant_coalesce). */

    if (claim->break_state == CHIMERA_CLAIM_BREAK_BREAKING) {
        /* Cascade already running: only deepen the floor. */
        claim->break_floor &= floor;
        should_invoke       = false;
    } else {
        /* Break to the floor the triggering operation computed, in a single
         * notification (MS-SMB2 3.3.4.7): the NewLeaseState a break carries is
         * the caching that operation leaves valid, and a client acknowledges
         * straight down to it.  A plain conflicting open floors at R|H (its
         * only conflict is the write cache) and a write / truncate floors at
         * NONE (it invalidates the read cache too); multi-step reductions come
         * from SUCCESSIVE distinct conflicts, each breaking to its own floor,
         * not from laddering a single break one cache bit at a time. */
        (void) one_shot;
        step          = (uint8_t) (claim->used & floor);
        should_invoke = (step != claim->used) && (claim->break_cb != NULL);
    }

    if (should_invoke) {
        claim->break_state       = CHIMERA_CLAIM_BREAK_BREAKING;
        claim->break_floor       = floor;
        claim->break_needed_mode = step;
        claim->break_notified    = 0;
        now                      = chimera_vfs_now_ticks();
        claim->break_start_ticks = now;
        claim->break_deadline    = now +
            chimera_vfs_ns_to_ticks((uint64_t) deadline_ms * 1000000ULL);

        /* Publish {break_state, ack_required, advertised} ATOMICALLY under
         * file->lock (R38: the arm64 store-reorder class).  The advertised
         * drop happens HERE, at break-begin -- not at the notify edge --
         * for AT_BEGIN policies (SMB: a coexisting acquirer settles at
         * LEVEL_II immediately, R29).  NFSv4 delegations advertise NEVER:
         * they keep full mode until DELEGRETURN/revoke (R11).  The
         * INTERNAL implicit claim likewise keeps its full mode while
         * draining -- its I/O is still in flight, so a conflicting
         * deny-open or delegation grant must keep waiting until the drain
         * actually drops the claim (the old effective_granted downgraded
         * mid-break holders for PROTO_SMB2 only, R60/R62).  Lock-bit deny
         * rows read RAW used regardless, so a lock acquirer keeps waiting
         * for the real ack (lock1). */
        if (claim->grant) {
            claim->grant->break_ack_required =
                ((claim->used & (uint8_t) ~step) &
                 (CHIMERA_CLAIM_CW | CHIMERA_CLAIM_H)) != 0;
        }
        if (chimera_vfs_claim_advertise_policy(claim->construct) ==
            CHIMERA_CLAIM_ADVERTISE_AT_BEGIN) {
            claim->advertised = step;
        }

        cb      = claim->break_cb;
        cb_priv = claim->cb_private;

        /* One break EVENT bumps the (v2) epoch exactly once (R37). */
        if (claim->grant && claim->grant->is_v2) {
            claim->grant->epoch++;
        }
    } else {
        cb      = NULL;
        cb_priv = NULL;
    }

    if (file) {
        evpl_mutex_unlock(&file->lock);
    }

    if (cb) {
        cb(claim, step, cb_priv);
    }
    return true;
} /* chimera_vfs_claim_begin_break_core */

void
chimera_vfs_claim_begin_break_ex(
    struct chimera_vfs_state *state,
    struct chimera_vfs_claim *claim,
    uint8_t                   floor,
    uint32_t                  deadline_ms,
    bool                      one_shot)
{
    (void) chimera_vfs_claim_begin_break_core(state, claim->file, claim, floor,
                                              deadline_ms, one_shot, false);
} /* chimera_vfs_claim_begin_break_ex */

SYMBOL_EXPORT void
chimera_vfs_claim_ack(
    struct chimera_vfs_claim *claim,
    uint8_t                   resulting_used)
{
    struct chimera_vfs_file_state *file    = claim->file;
    bool                           mutated = false;
    chimera_vfs_claim_break_cb_t   cb      = NULL;
    void                          *cb_priv = NULL;
    uint8_t                        step    = 0;
    uint64_t                       now;

    if (file) {
        evpl_mutex_lock(&file->lock);
    }

    if (claim->break_state == CHIMERA_CLAIM_BREAK_BREAKING) {
        claim->used       = resulting_used;
        claim->advertised = resulting_used;

        /* The holder acked down to resulting_used.  It settles there unless a
         * conflict that arrived mid-break deepened break_floor below what was
         * kept -- then re-notify to the deepened floor.  This is the same
         * break-to-floor rule as begin_break, applied to the post-ack state;
         * it is NOT the old per-ack cache-bit ladder. */
        step = (uint8_t) (resulting_used & claim->break_floor);

        if (step != resulting_used && claim->break_cb) {
            uint32_t deadline_ms = (file && file->state)
                ? file->state->default_break_deadline_ms
                : CHIMERA_VFS_CLAIM_DEFAULT_BREAK_DEADLINE_MS;

            claim->break_needed_mode = step;
            claim->advertised        = step;
            now                      = chimera_vfs_now_ticks();
            claim->break_start_ticks = now;
            claim->break_deadline    = now +
                chimera_vfs_ns_to_ticks((uint64_t) deadline_ms * 1000000ULL);
            cb      = claim->break_cb;
            cb_priv = claim->cb_private;
        } else {
            claim->break_state = resulting_used ? CHIMERA_CLAIM_BREAK_IDLE
                                                : CHIMERA_CLAIM_BREAK_ACKED;
            mutated = true;
        }
    }

    if (file) {
        evpl_mutex_unlock(&file->lock);
    }

    if (cb) {
        cb(claim, step, cb_priv);
        return;
    }

    if (mutated && file && file->state) {
        chimera_vfs_claim_pump_pending(file->state, file);
        chimera_vfs_claim_pump_io(file->state, file);
        chimera_vfs_claim_backend_reeval(file->state, file);
    }
} /* chimera_vfs_claim_ack */

SYMBOL_EXPORT void
chimera_vfs_claim_revoke_locked(
    struct chimera_vfs_file_state  *file,
    struct chimera_vfs_claim       *claim,
    chimera_vfs_claim_revoked_cb_t *out_cb,
    void                          **out_private)
{
    bool     newly_revoked;
    uint64_t token;

    *out_cb      = NULL;
    *out_private = NULL;

    if (file) {
        /* A revoked claim's backend record must not outlive it: a courtesy
         * reclaim that leaves the token behind blocks every other client at
         * the arbiter forever (pynfs COUR2).  Enqueued under file->lock so
         * the inline-confirm drain orders it before any relock confirm. */
        token                = claim->backend_token;
        claim->backend_token = 0;
        if (token && file->state && claim->recall_started) {
            chimera_vfs_claim_metrics_recall_done(file->state, claim->recall_started);
            claim->recall_started = 0;
        }
        if (token && file->state) {
            (void) chimera_vfs_claim_backend_release_claim_wait(file->state, file,
                                                                claim, token, NULL);
        }
        /* The same for the share record of an open.  A request that is asked
         * for after this waits for the release (see
         * chimera_vfs_bl_share_waits_for), so whoever takes this holder's
         * place is not refused by what it left at the backend. */
        if (file->state &&
            chimera_vfs_claim_backend_share_drop_locked(file->state, file, claim, NULL)) {
            chimera_vfs_claim_backend_share_post(file->state, file);
        }
    }

    newly_revoked      = (claim->break_state != CHIMERA_CLAIM_BREAK_REVOKED);
    claim->used        = 0;
    claim->advertised  = 0;
    claim->denied      = 0;
    claim->token_extra = 0;
    claim->break_state = CHIMERA_CLAIM_BREAK_REVOKED;

    if (newly_revoked) {
        *out_cb      = claim->revoked_cb;
        *out_private = claim->cb_private;
    }
} /* chimera_vfs_claim_revoke_locked */

SYMBOL_EXPORT void
chimera_vfs_claim_revoke(struct chimera_vfs_claim *claim)
{
    struct chimera_vfs_file_state *file = claim->file;
    chimera_vfs_claim_revoked_cb_t revoked_cb;
    void                          *cb_private;

    if (file) {
        evpl_mutex_lock(&file->lock);
    }

    chimera_vfs_claim_revoke_locked(file, claim, &revoked_cb, &cb_private);

    if (file) {
        evpl_mutex_unlock(&file->lock);
    }

    if (revoked_cb) {
        revoked_cb(claim, cb_private);
    }

    if (file && file->state) {
        chimera_vfs_claim_pump_pending(file->state, file);
        chimera_vfs_claim_pump_io(file->state, file);
        chimera_vfs_claim_backend_reeval(file->state, file);
    }
} /* chimera_vfs_claim_revoke */

/* The revoke clock of a backend recall.  A recall that is pending while the
 * protocol layer's window is open is held; one that was pending when the
 * window closed is given the span it was armed with, counted from the close.
 * A window that closed before the break began has no effect.  Only additions
 * on tick values: the one subtraction is the stored span. */
SYMBOL_EXPORT bool
chimera_vfs_claim_recall_expired_at(
    uint64_t now,
    uint64_t start,
    uint64_t deadline,
    uint64_t close,
    bool     grace_open)
{
    uint64_t span = deadline > start ? deadline - start : 0;
    uint64_t eff  = deadline;

    if (grace_open) {
        return false;
    }
    if (close > start && close + span > eff) {
        eff = close + span;
    }
    return now >= eff;
} /* chimera_vfs_claim_recall_expired_at */

SYMBOL_EXPORT bool
chimera_vfs_claim_recall_expired(
    const struct chimera_vfs_state *state,
    const struct chimera_vfs_claim *claim)
{
    uint64_t close = 0;

    if (!claim->recall_from_backend ||
        claim->break_state != CHIMERA_CLAIM_BREAK_BREAKING) {
        return false;
    }
    /* The window flag is read first, with acquire, and the close stamp only
     * after it shows the window closed: the setter stores the stamp before it
     * clears the flag with release, so a reader that sees the flag clear also
     * sees that stamp.  Read as two arguments, the order is unspecified and
     * a stale stamp could be paired with a closed window.  A caller with no
     * state has no grace window. */
    if (state && atomic_load_explicit(&state->grace_open, memory_order_acquire)) {
        return false;
    }
    if (state) {
        close = atomic_load_explicit(&state->grace_close_ticks, memory_order_relaxed);
    }
    return chimera_vfs_claim_recall_expired_at(
        chimera_vfs_now_ticks(), claim->break_start_ticks, claim->break_deadline,
        close, false);
} /* chimera_vfs_claim_recall_expired */

SYMBOL_EXPORT bool
chimera_vfs_claim_revoke_if_expired(
    struct chimera_vfs_state *state,
    struct chimera_vfs_claim *claim)
{
    struct chimera_vfs_file_state *file = claim->file;
    chimera_vfs_claim_revoked_cb_t revoked_cb;
    void                          *cb_private;
    bool                           expired;

    if (!file) {
        return false;                       /* released: nothing to do */
    }

    evpl_mutex_lock(&file->lock);
    /* The test is repeated under the lock: the claim may have been released,
     * revoked or satisfied since the caller looked. */
    expired = claim->file == file && chimera_vfs_claim_recall_expired(state, claim);
    if (expired) {
        chimera_vfs_claim_revoke_locked(file, claim, &revoked_cb, &cb_private);
    }
    evpl_mutex_unlock(&file->lock);

    if (!expired) {
        return false;
    }

    if (revoked_cb) {
        revoked_cb(claim, cb_private);
    }
    chimera_vfs_claim_metrics_count(state, CHIMERA_VFS_CLAIM_RECALL_REVOKED_DEADLINE);

    chimera_vfs_claim_pump_pending(state, file);
    chimera_vfs_claim_pump_io(state, file);
    chimera_vfs_claim_backend_reeval(state, file);
    return true;
} /* chimera_vfs_claim_revoke_if_expired */

SYMBOL_EXPORT void
chimera_vfs_claim_park(
    struct chimera_vfs_claim *claim,
    bool                      parked)
{
    struct chimera_vfs_file_state *file = claim->file;

    if (file) {
        evpl_mutex_lock(&file->lock);
    }
    claim->parked = parked ? 1 : 0;
    if (file) {
        evpl_mutex_unlock(&file->lock);
    }
} /* chimera_vfs_claim_park */

/* -------------------------------------------------------------------- */
/* Notified edge / ack-pending / revoke-breaks queries (ported)         */
/* -------------------------------------------------------------------- */

SYMBOL_EXPORT bool
chimera_vfs_claim_ack_pending(
    struct chimera_vfs_state             *state,
    const uint8_t                        *fh,
    uint8_t                               fh_len,
    uint64_t                              fh_hash,
    const struct chimera_vfs_claim_grant *except)
{
    struct chimera_vfs_file_state *file;
    struct chimera_vfs_claim      *cur;
    bool                           breaking = false;

    if (!state || fh_len == 0) {
        return false;
    }

    file = chimera_vfs_state_get(state, fh, fh_len, fh_hash, false);
    if (!file) {
        return false;
    }

    evpl_mutex_lock(&file->lock);
    for (cur = file->claims[CHIMERA_CLAIM_CLASS_CACHE]; cur; cur = cur->next) {
        if (cur->break_state == CHIMERA_CLAIM_BREAK_BREAKING &&
            cur->grant && cur->grant->break_ack_required &&
            cur->grant != except) {
            breaking = true;
            break;
        }
    }
    evpl_mutex_unlock(&file->lock);

    chimera_vfs_state_put(state, file);
    return breaking;
} /* chimera_vfs_claim_ack_pending */

SYMBOL_EXPORT bool
chimera_vfs_claim_break_pending_notify(
    struct chimera_vfs_state *state,
    const uint8_t            *fh,
    uint8_t                   fh_len,
    uint64_t                  fh_hash)
{
    struct chimera_vfs_file_state *file;
    struct chimera_vfs_claim      *cur;
    bool                           pending = false;

    if (!state || fh_len == 0) {
        return false;
    }

    file = chimera_vfs_state_get(state, fh, fh_len, fh_hash, false);
    if (!file) {
        return false;
    }

    evpl_mutex_lock(&file->lock);
    for (cur = file->claims[CHIMERA_CLAIM_CLASS_CACHE]; cur; cur = cur->next) {
        if (cur->break_state == CHIMERA_CLAIM_BREAK_BREAKING &&
            !cur->break_notified) {
            pending = true;
            break;
        }
    }
    evpl_mutex_unlock(&file->lock);

    chimera_vfs_state_put(state, file);
    return pending;
} /* chimera_vfs_claim_break_pending_notify */

SYMBOL_EXPORT void
chimera_vfs_claim_mark_break_notified(
    struct chimera_vfs_state *state,
    const uint8_t            *fh,
    uint8_t                   fh_len,
    uint64_t                  fh_hash,
    const uint8_t            *lease_key,
    uint64_t                  client_key)
{
    struct chimera_vfs_file_state *file;
    struct chimera_vfs_claim      *cur;

    if (!state || fh_len == 0) {
        return;
    }

    file = chimera_vfs_state_get(state, fh, fh_len, fh_hash, false);
    if (!file) {
        return;
    }

    evpl_mutex_lock(&file->lock);
    for (cur = file->claims[CHIMERA_CLAIM_CLASS_CACHE]; cur; cur = cur->next) {
        /* (client, key) -- the same LeaseKey from two clients names two
         * different leases (MS-SMB2 3.3.5.9.8), and both can be mid-break on
         * one file, so marking on the key alone could mark the wrong one. */
        if (cur->break_state == CHIMERA_CLAIM_BREAK_BREAKING &&
            cur->owner.client_key == client_key &&
            memcmp(cur->owner.key, lease_key, 16) == 0) {
            cur->break_notified = 1;
            break;
        }
    }
    evpl_mutex_unlock(&file->lock);

    chimera_vfs_state_put(state, file);
} /* chimera_vfs_claim_mark_break_notified */

/* -------------------------------------------------------------------- */
/* Break waiters (protocol replies held on a break)                     */
/* -------------------------------------------------------------------- */

SYMBOL_EXPORT void
chimera_vfs_claim_break_waiter_add(
    struct chimera_vfs_state *state,
    const uint8_t            *fh,
    uint8_t                   fh_len,
    uint64_t                  fh_hash)
{
    struct chimera_vfs_file_state *file;

    if (!state || fh_len == 0) {
        return;
    }

    file = chimera_vfs_state_get(state, fh, fh_len, fh_hash, false);
    if (!file) {
        return;
    }

    evpl_mutex_lock(&file->lock);
    file->break_waiters++;
    evpl_mutex_unlock(&file->lock);

    chimera_vfs_state_put(state, file);
} /* chimera_vfs_claim_break_waiter_add */

SYMBOL_EXPORT void
chimera_vfs_claim_break_waiter_remove(
    struct chimera_vfs_state *state,
    const uint8_t            *fh,
    uint8_t                   fh_len,
    uint64_t                  fh_hash)
{
    struct chimera_vfs_file_state *file;

    if (!state || fh_len == 0) {
        return;
    }

    file = chimera_vfs_state_get(state, fh, fh_len, fh_hash, false);
    if (!file) {
        return;
    }

    evpl_mutex_lock(&file->lock);
    if (file->break_waiters) {
        file->break_waiters--;
    }
    evpl_mutex_unlock(&file->lock);

    chimera_vfs_state_put(state, file);
} /* chimera_vfs_claim_break_waiter_remove */

SYMBOL_EXPORT bool
chimera_vfs_claim_has_break_waiter(
    struct chimera_vfs_state *state,
    const uint8_t            *fh,
    uint8_t                   fh_len,
    uint64_t                  fh_hash)
{
    struct chimera_vfs_file_state *file;
    bool                           waiting;

    if (!state || fh_len == 0) {
        return false;
    }

    file = chimera_vfs_state_get(state, fh, fh_len, fh_hash, false);
    if (!file) {
        return false;
    }

    evpl_mutex_lock(&file->lock);
    waiting = file->break_waiters != 0;
    evpl_mutex_unlock(&file->lock);

    chimera_vfs_state_put(state, file);
    return waiting;
} /* chimera_vfs_claim_has_break_waiter */

SYMBOL_EXPORT void
chimera_vfs_claim_revoke_breaks(
    struct chimera_vfs_state             *state,
    const uint8_t                        *fh,
    uint8_t                               fh_len,
    uint64_t                              fh_hash,
    const struct chimera_vfs_claim_grant *except)
{
    struct chimera_vfs_file_state *file;
    struct chimera_vfs_claim      *to_revoke[CHIMERA_VFS_CLAIM_MAX_BREAK_BATCH];
    struct chimera_vfs_claim      *cur;
    int                            n = 0;
    int                            i;

    if (!state || fh_len == 0) {
        return;
    }

    file = chimera_vfs_state_get(state, fh, fh_len, fh_hash, false);
    if (!file) {
        return;
    }

    evpl_mutex_lock(&file->lock);
    for (cur = file->claims[CHIMERA_CLAIM_CLASS_CACHE]; cur; cur = cur->next) {
        if (cur->break_state == CHIMERA_CLAIM_BREAK_BREAKING &&
            cur->grant != except &&
            n < CHIMERA_VFS_CLAIM_MAX_BREAK_BATCH) {
            to_revoke[n++] = cur;
        }
    }
    evpl_mutex_unlock(&file->lock);

    for (i = 0; i < n; i++) {
        chimera_vfs_claim_revoke(to_revoke[i]);
    }

    chimera_vfs_state_put(state, file);
} /* chimera_vfs_claim_revoke_breaks */

/* -------------------------------------------------------------------- */
/* The trigger engine (Table 2)                                         */
/* -------------------------------------------------------------------- */

/* The trigger table.  `retain` is the caller floor for the rows that take
 * one (OPEN_H / OPEN_H_FORCE / OPEN_W / NS_UNLINK). */
SYMBOL_EXPORT void
chimera_vfs_claim_trigger_row(
    enum chimera_claim_trigger        trigger,
    const struct chimera_vfs_claim   *victim,
    const struct chimera_claim_actor *actor,
    uint8_t                           retain,
    struct chimera_claim_trigger_row *row)
{
    bool legacy_oplock = (victim->construct == CHIMERA_CONSTRUCT_OPLOCK_II ||
                          victim->construct == CHIMERA_CONSTRUCT_OPLOCK_EX ||
                          victim->construct == CHIMERA_CONSTRUCT_OPLOCK_BATCH);
    bool is_dir   = (victim->construct == CHIMERA_CONSTRUCT_DIR_LEASE);
    bool is_deleg = (victim->construct == CHIMERA_CONSTRUCT_DELEG_R ||
                     victim->construct == CHIMERA_CONSTRUCT_DELEG_W);
    /* A backend that confirms cache records holds a read delegation as a
     * whole-file record of its own, which the client's own writes and locks
     * would meet there.  Read under file->lock, and resolved before any
     * delegation is granted. */
    bool own_rdeleg = is_deleg && !(victim->used & CHIMERA_CLAIM_CW) &&
        victim->file && victim->file->bl_cache_probed &&
        victim->file->bl_cache_mode == CHIMERA_VFS_CACHE_RECORD;
    bool awaited    = chimera_vfs_claim_awaited(victim);
    bool same_owner = actor &&
        chimera_claim_owner_equal(&victim->owner, &actor->owner);
    bool same_key = actor &&
        chimera_claim_owner_same_key(&victim->owner, &actor->owner);
    bool same_handle = actor && actor->op_handle &&
        victim->op_handle == actor->op_handle;

    memset(row, 0, sizeof(*row));
    row->one_shot = true;

    if (!chimera_vfs_claim_revocable(victim)) {
        return;
    }

    switch (trigger) {
        case CHIMERA_TRIGGER_WRITE:
        case CHIMERA_TRIGGER_SMB_LOCK:
            /* A write (or an SMB byte-range lock, MS-FSA 2.1.4.12 "Algorithm to
             * Check for an Oplock Break") stales every read cache to 0.  RqLs
             * and W-coherent holders self-exempt by owner/KEY; a legacy oplock
             * WITHOUT the write cache (a LEVEL_II grant, or an exclusive/batch
             * already downgraded to a read cache) confers no write coherence
             * and NEVER self-exempts (batch6: a write by one LEVEL_II holder
             * breaks BOTH LEVEL_II oplocks, including the writer's own).  An
             * exclusive/batch holder still holding CW is coherent and
             * self-exempts like a lease.  (Mode-scored, not construct-scored:
             * the old rule was is_oplock && !(granted & W).) */
            if (!(victim->used & CHIMERA_CLAIM_CR)) {
                return;
            }
            if (is_dir) {
                return; /* dir caches break via DIR_CONTENT only */
            }
            /* The writer's own delegation, lease or coherent oplock is
             * exempt, except a read delegation with a record at the backend. */
            if (!own_rdeleg &&
                (same_owner || same_key ||
                 (awaited && actor &&
                  chimera_claim_owner_same_client(&victim->owner,
                                                  &actor->owner))) &&
                !(legacy_oplock && !(victim->used & CHIMERA_CLAIM_CW))) {
                /* Awaited-class holders self-exempt at the CLIENT circle:
                 * a client's own write never recalls its own delegation /
                 * a mount's own write never invalidates its own grant. */
                return;
            }
            row->selects = true;
            row->floor   = 0;
            break;

        case CHIMERA_TRIGGER_RANGE_LOCK:
            /* Core-side lock-vs-cache displacement for the PURE-READ-CACHE
             * residue only: W/H caches carry raw LR|LW deny rows and are
             * handled at admission (the acquirer parks until their break
             * ACKS).  A pure-R cache has no admission row, so the trigger
             * breaks it -- no-ack, floor 0, so the acquirer's synchronous
             * re-probe then grants (brl1/brl3, R51).  retain != 0 flags an
             * EXCLUSIVE lock (documented at chimera_vfs_claim_invalidate):
             * an exclusive lock stales every pure-R cache; a shared lock
             * stales only the locker's OWN pure-R cache (a foreign pure-R
             * cache coexists with a shared lock, R23).  NFSv4 same-client
             * exempt unconditionally (a client's own lock never recalls
             * its own delegation -- delegations are not pure-R anyway). */
        {
            bool excl      = retain != 0;
            bool pure_read = (victim->used & CHIMERA_CLAIM_CR) &&
                !(victim->used & (CHIMERA_CLAIM_CW | CHIMERA_CLAIM_H));

            if (!pure_read || awaited || is_dir) {
                return;
            }
            if (victim->owner.proto == CHIMERA_CLAIM_PROTO_NFSV4 && actor &&
                actor->owner.proto == CHIMERA_CLAIM_PROTO_NFSV4 &&
                chimera_claim_owner_same_client(&victim->owner, &actor->owner)) {
                return;
            }
            if (!excl && !(same_owner || same_key || same_handle)) {
                return;
            }
            row->selects = true;
            row->floor   = 0;
            break;
        }

        case CHIMERA_TRIGGER_OPEN_H:
            /* Phase-1 pre-share-check handle break: legacy batch only;
             * RqLs and dir leases keep H on a mere open. */
            if (victim->construct != CHIMERA_CONSTRUCT_OPLOCK_BATCH) {
                return;
            }
            if (!(victim->used & CHIMERA_CLAIM_H & (uint8_t) ~retain)) {
                return;
            }
            if (same_owner || same_key) {
                return;
            }
            row->selects = true;
            row->floor   = retain;
            break;

        case CHIMERA_TRIGGER_OPEN_H_FORCE:
            /* A genuine share conflict strips an RqLs lease's H too
             * (break_twice): any H holder beyond retain. */
            if (!(victim->used & CHIMERA_CLAIM_H & (uint8_t) ~retain)) {
                return;
            }
            if (same_owner || same_key) {
                return;
            }
            row->selects = true;
            row->floor   = victim->used & (uint8_t) ~CHIMERA_CLAIM_H;
            break;

        case CHIMERA_TRIGGER_OPEN_W:
            /* Phase-2 post-grant write-cache break: retain R|H shape (a
             * plain open vs an RWH lease = one RWH->RH break, v2_epoch2). */
            if (!(victim->used & CHIMERA_CLAIM_CW & (uint8_t) ~retain)) {
                return;
            }
            if (same_owner || same_key) {
                return;
            }
            row->selects = true;
            row->floor   = retain;
            break;

        case CHIMERA_TRIGGER_NS_UNLINK:
            /* Unlink/DoC of an open file: strip holders beyond R to R,
             * single-step, awaited (smb2.lease.unlink; R-only peers are
             * untouched). */
            if ((victim->used & (uint8_t) ~retain) == 0) {
                return;
            }
            if (same_owner || same_key || same_handle) {
                return;
            }
            row->selects = true;
            row->floor   = retain;
            break;

        case CHIMERA_TRIGGER_NS_FULL:
            /* Full namespace recall: everyone, including the operating
             * client's own delegation (RFC 7530 10.4.5); only the very
             * handle performing the op is spared. */
            if (victim->used == 0) {
                return;
            }
            if (same_handle) {
                return;
            }
            row->selects     = true;
            row->floor       = 0;
            row->one_shot    = false; /* cascades: RENAME's RH->R and
                                       * UNLINK's ->NONE share the path */
            row->deadline_ms = CHIMERA_VFS_NFS_DELEG_METAOP_MS;
            break;

        case CHIMERA_TRIGGER_FLUSH:
            /* Attr-only setattr: CW holders flush; awaited-class holders
             * (NFSv4 delegations -- attribute stability, DELEG20; FUSE sync
             * grants -- attr invalidation) are always recalled. */
            if (same_handle) {
                return;
            }
            if (!(victim->used & CHIMERA_CLAIM_CW) && !awaited) {
                return;
            }
            row->selects     = true;
            row->floor       = 0;
            row->one_shot    = false;
            row->deadline_ms = CHIMERA_VFS_NFS_DELEG_METAOP_MS;
            break;

        case CHIMERA_TRIGGER_DIR_CONTENT:
            /* Directory content change: dir leases to 0 in one ack-required
             * notification; ParentLeaseKey exemption keyed on the lease key
             * alone regardless of client (R44). */
            if (!is_dir || victim->used == 0) {
                return;
            }
            if (same_key) {
                return;
            }
            row->selects = true;
            row->floor   = 0;
            break;

        default:
            break;
    } /* switch */

    if (awaited) {
        /* Awaited-class victims always floor 0 and never cascade
         * (CB_RECALL / FUSE_NOTIFY_INVAL_INODE are all-or-nothing).  Both
         * recall deadlines are construct-specific: an NFSv4 delegation is
         * recalled over the network, a FUSE grant by a local write to the
         * mount's own channel, so they are orders of magnitude apart. */
        row->floor    = 0;
        row->one_shot = true;
        if (row->deadline_ms == 0) {
            if (is_deleg) {
                row->deadline_ms = CHIMERA_VFS_NFS_DELEG_RECALL_MS;
            } else if (victim->construct == CHIMERA_CONSTRUCT_FUSE_GRANT) {
                row->deadline_ms = CHIMERA_VFS_FUSE_GRANT_BREAK_MS;
            }
        }
    }
} /* chimera_vfs_claim_trigger_row */

/* Triggers whose row may also select a holder ALREADY mid-break, to DEEPEN
 * its floor (begin_break's BREAKING branch: break_floor &= floor, no new
 * notification, no epoch bump).  This is how a write / truncating open
 * arriving behind an in-flight RWH->RH open-break drives the cascade on to
 * NONE once the holder acks (smb2.lease.breaking3 / v2_breaking3) -- the
 * old walkers (break_reads_for_write, break_caching_for_open,
 * break_caching_for_namespace) never filtered on break_state.  The
 * dir-content walker skipped mid-break holders (old dir_lease_break's IDLE
 * check), and RANGE_LOCK / NS_FULL / FLUSH handle mid-break holders in
 * their own engines, so those keep the IDLE/ACKED-only prefilter. */
static inline bool
chimera_vfs_claim_trigger_deepens(enum chimera_claim_trigger trigger)
{
    switch (trigger) {
        case CHIMERA_TRIGGER_WRITE:
        case CHIMERA_TRIGGER_SMB_LOCK:
        case CHIMERA_TRIGGER_OPEN_H:
        case CHIMERA_TRIGGER_OPEN_H_FORCE:
        case CHIMERA_TRIGGER_OPEN_W:
        case CHIMERA_TRIGGER_NS_UNLINK:
            return true;
        default:
            return false;
    } /* switch */
} /* chimera_vfs_claim_trigger_deepens */

/* The ONE collect/pin/break loop. */
void
chimera_vfs_claim_trigger_fire(
    struct chimera_vfs_state         *state,
    struct chimera_vfs_file_state    *file,
    enum chimera_claim_trigger        trigger,
    const struct chimera_claim_actor *actor,
    uint8_t                           retain)
{
    struct chimera_vfs_claim        *cur;
    struct chimera_vfs_claim        *to_break[CHIMERA_VFS_CLAIM_MAX_BREAK_BATCH];
    struct chimera_vfs_claim_grant  *break_pin[CHIMERA_VFS_CLAIM_MAX_BREAK_BATCH];
    struct chimera_claim_trigger_row rowv[CHIMERA_VFS_CLAIM_MAX_BREAK_BATCH];
    int                              n = 0;
    int                              i;

    evpl_mutex_lock(&file->lock);
    for (cur = file->claims[CHIMERA_CLAIM_CLASS_CACHE]; cur; cur = cur->next) {
        struct chimera_claim_trigger_row row;

        if (cur->break_state == CHIMERA_CLAIM_BREAK_REVOKED) {
            continue;
        }
        if (cur->break_state == CHIMERA_CLAIM_BREAK_BREAKING &&
            !chimera_vfs_claim_trigger_deepens(trigger)) {
            continue;
        }
        chimera_vfs_claim_trigger_row(trigger, cur, actor, retain, &row);
        if (!row.selects) {
            continue;
        }
        if (n < CHIMERA_VFS_CLAIM_MAX_BREAK_BATCH) {
            break_pin[n] = chimera_vfs_claim_pin_grant(cur);
            to_break[n]  = cur;
            rowv[n]      = row;
            n++;
        }
    }
    evpl_mutex_unlock(&file->lock);

    for (i = 0; i < n; i++) {
        chimera_vfs_claim_begin_break_ex(state, to_break[i], rowv[i].floor,
                                         rowv[i].deadline_ms, rowv[i].one_shot);
        if (break_pin[i]) {
            chimera_vfs_claim_grant_release(state, break_pin[i], true);
        }
    }
} /* chimera_vfs_claim_trigger_fire */

/* The backend asks for the record `token` back.  Find the cache claim that
 * holds it and break it to nothing in one notification, with the holder's own
 * recall deadline.  A holder whose client is dead is revoked at once, which
 * also gives the record back.  Runs on the service thread. */
SYMBOL_EXPORT void
chimera_vfs_claim_recall_pick(
    struct chimera_vfs_state        *state,
    struct chimera_vfs_file_state   *file,
    uint64_t                         token,
    uint64_t                         received,
    struct chimera_vfs_claim_recall *out)
{
    struct chimera_vfs_claim *cur, *victim = NULL;

    (void) state;
    memset(out, 0, sizeof(*out));

    evpl_mutex_lock(&file->lock);
    for (cur = file->claims[CHIMERA_CLAIM_CLASS_CACHE]; cur; cur = cur->next) {
        if (cur->backend_token == token &&
            cur->break_state != CHIMERA_CLAIM_BREAK_REVOKED) {
            victim = cur;
            break;
        }
    }
    if (victim && victim->hold_cb) {
        /* The callbacks after the unlock run with no lock held, and the
         * protocol object that embeds the claim can be freed in that window.
         * Pin it now, while the claim is known to be linked. */
        out->held = victim->hold_cb(victim, victim->cb_private);
        if (!out->held) {
            /* The owner is going away: its cleanup is waiting for file->lock
             * to release this claim, and that release gives the record back.
             * Treat the recall as satisfied by it. */
            victim = NULL;
        }
    }
    if (victim) {
        out->victim = victim;
        if (victim->is_alive_cb && !victim->is_alive_cb(victim, victim->cb_private)) {
            chimera_vfs_claim_revoke_locked(file, victim, &out->revoked_cb,
                                            &out->cb_private);
            out->revoked = true;
        } else {
            victim->recall_from_backend = 1;
            if (victim->recall_started == 0) {
                victim->recall_started = received;
            }
            out->deadline_ms = victim->recall_deadline_ms;
            out->do_break    = (victim->break_state == CHIMERA_CLAIM_BREAK_IDLE ||
                                victim->break_state == CHIMERA_CLAIM_BREAK_ACKED);
            if (victim->break_state == CHIMERA_CLAIM_BREAK_ACKED) {
                victim->break_state = CHIMERA_CLAIM_BREAK_IDLE;
            }
            if (out->do_break) {
                out->pin = chimera_vfs_claim_pin_grant(victim);
            }
        }
    }
    evpl_mutex_unlock(&file->lock);
} /* chimera_vfs_claim_recall_pick */

SYMBOL_EXPORT void
chimera_vfs_claim_recall_arm(
    struct chimera_vfs_file_state *file,
    struct chimera_vfs_claim      *claim)
{
    uint64_t now = chimera_vfs_now_ticks();

    evpl_mutex_lock(&file->lock);
    if (claim->file == file) {
        if (claim->break_state == CHIMERA_CLAIM_BREAK_IDLE) {
            uint32_t deadline_ms = claim->recall_deadline_ms
                ? claim->recall_deadline_ms
                : file->state->default_break_deadline_ms;

            claim->recall_started    = now;
            claim->break_state       = CHIMERA_CLAIM_BREAK_BREAKING;
            claim->break_floor       = 0;
            claim->break_needed_mode = 0;
            claim->break_notified    = 1; /* told by the recall flag of the reply */
            claim->break_start_ticks = now;
            claim->break_deadline    = now + chimera_vfs_ns_to_ticks(
                (uint64_t) deadline_ms * 1000000ULL);
        }
        if (claim->break_state == CHIMERA_CLAIM_BREAK_BREAKING) {
            /* Idle or already breaking, the revoke clock now counts from the
             * close of grace.  An existing break keeps its deadline fields. */
            claim->recall_from_backend = 1;
        }
    }
    evpl_mutex_unlock(&file->lock);
} /* chimera_vfs_claim_recall_arm */

SYMBOL_EXPORT void
chimera_vfs_claim_recall_deliver(
    struct chimera_vfs_state              *state,
    struct chimera_vfs_file_state         *file,
    const struct chimera_vfs_claim_recall *pick)
{
    struct chimera_vfs_claim *victim = pick->victim;

    if (pick->revoked) {
        if (pick->revoked_cb) {
            pick->revoked_cb(victim, pick->cb_private);
        }
        chimera_vfs_claim_metrics_count(state, CHIMERA_VFS_CLAIM_RECALL_REVOKED_DEAD);
        chimera_vfs_claim_pump_pending(state, file);
        chimera_vfs_claim_pump_io(state, file);
        chimera_vfs_claim_backend_reeval(state, file);
    } else if (pick->do_break) {
        /* The claim can have been released since the pick: the hold keeps
         * its memory but not its place on the file.  Then there is nothing to
         * break and the owner is told nothing. */
        if (chimera_vfs_claim_begin_break_core(state, file, victim, 0,
                                               pick->deadline_ms, true, true)) {
            chimera_vfs_claim_metrics_count(state, CHIMERA_VFS_CLAIM_RECALL_BROKEN);
        }
        if (pick->pin) {
            chimera_vfs_claim_grant_release(state, pick->pin, true);
        }
    }

    if (pick->held) {
        /* The last use of the claim: when this was the final reference the
         * owner is released and freed here. */
        victim->unhold_cb(state, victim, victim->cb_private);
    }
} /* chimera_vfs_claim_recall_deliver */

void
chimera_vfs_claim_trigger_backend_recall(
    struct chimera_vfs_state      *state,
    struct chimera_vfs_file_state *file,
    uint64_t                       token,
    uint64_t                       received)
{
    struct chimera_vfs_claim_recall pick;

    chimera_vfs_claim_recall_pick(state, file, token, received, &pick);
    chimera_vfs_claim_recall_deliver(state, file, &pick);
} /* chimera_vfs_claim_trigger_backend_recall */

SYMBOL_EXPORT void
chimera_vfs_claim_invalidate(
    struct chimera_vfs_state         *state,
    const uint8_t                    *fh,
    uint8_t                           fh_len,
    uint64_t                          fh_hash,
    enum chimera_claim_trigger        trigger,
    const struct chimera_claim_actor *actor,
    uint8_t                           retain)
{
    struct chimera_vfs_file_state *file;

    if (!state || fh_len == 0) {
        return;
    }

    file = chimera_vfs_state_get(state, fh, fh_len, fh_hash, false);
    if (!file) {
        return;
    }

    chimera_vfs_claim_trigger_fire(state, file, trigger, actor, retain);

    chimera_vfs_state_put(state, file);
} /* chimera_vfs_claim_invalidate */

/* -------------------------------------------------------------------- */
/* NS_FULL / FLUSH / NS_UNLINK blocking engines                         */
/* -------------------------------------------------------------------- */

/* Drive the full/flush recall loop; return true while any holder still
 * blocks.  NS_FULL blocks while any effective mode remains; FLUSH blocks
 * only on effective CW -- except NFSv4 delegations, which always block
 * until returned or revoked (DELEG20). */
SYMBOL_EXPORT bool
chimera_vfs_claim_trigger_ns_full(
    struct chimera_vfs_state             *state,
    struct chimera_vfs_file_state        *file,
    const struct chimera_vfs_open_handle *skip_handle,
    bool                                  flush_only,
    const struct chimera_claim_actor     *actor)
{
    bool had;

    for ( ; ; ) {
        struct chimera_vfs_claim       *cur;
        struct chimera_vfs_claim       *to_break  = NULL;
        struct chimera_vfs_claim       *to_revoke = NULL;
        struct chimera_vfs_claim_grant *break_pin = NULL;
        bool                            is_deleg;

        evpl_mutex_lock(&file->lock);
        for (cur = file->claims[CHIMERA_CLAIM_CLASS_CACHE]; cur;
             cur = cur->next) {
            if (cur->used == 0 || !chimera_vfs_claim_revocable(cur)) {
                continue;
            }
            if (actor ? (chimera_claim_owner_equal(&cur->owner, &actor->owner) ||
                         chimera_claim_owner_same_lease(&cur->owner, &actor->owner))
                      : (skip_handle && cur->op_handle == skip_handle)) {
                continue;
            }
            is_deleg = chimera_vfs_claim_awaited(cur);
            if (flush_only && !(cur->used & CHIMERA_CLAIM_CW) && !is_deleg) {
                continue;
            }
            if (cur->break_state == CHIMERA_CLAIM_BREAK_IDLE ||
                cur->break_state == CHIMERA_CLAIM_BREAK_ACKED) {
                if (cur->break_state == CHIMERA_CLAIM_BREAK_ACKED) {
                    cur->break_state = CHIMERA_CLAIM_BREAK_IDLE;
                }
                to_break = cur;
                break;
            }
            if (cur->break_state == CHIMERA_CLAIM_BREAK_BREAKING &&
                chimera_vfs_claim_holder_deadline_passed(file, cur)) {
                to_revoke = cur;
                break;
            }
        }
        if (to_break) {
            break_pin = chimera_vfs_claim_pin_grant(to_break);
        }
        evpl_mutex_unlock(&file->lock);

        if (to_break) {
            /* Cascading (not one-shot): a namespace recall fans out across
             * the retain levels its callers need (RENAME's RH->R vs
             * UNLINK's ->NONE); rename_last depends on the cascade.  But a
             * recall that strips the holder's read cache (a truncating
             * setattr -- the deferred data replacement of an OVERWRITE
             * CREATE -- reaches this engine as a full recall to NONE)
             * collapses to that floor in a SINGLE notification: the
             * intermediate R|H the step would advertise carries a read cache
             * the truncate is invalidating (smb2.lease.breaking2 expects one
             * RWH->NONE break, not RWH->RH). */
            chimera_vfs_claim_begin_break_ex(state, to_break, 0,
                                             CHIMERA_VFS_NFS_DELEG_METAOP_MS,
                                             false);
            if (break_pin) {
                chimera_vfs_claim_grant_release(state, break_pin, true);
            }
        } else if (to_revoke) {
            chimera_vfs_claim_revoke(to_revoke);
        } else {
            break;
        }
    }

    /* Still blocked iff some holder retains an effective mode: a notified
     * SMB holder counts at its dropped advertised mode (the metadata op
     * proceeds; the ack arrives asynchronously), an NFSv4 delegation at its
     * full mode until DELEGRETURN (advertise NEVER). */
    evpl_mutex_lock(&file->lock);
    had = false;
    {
        struct chimera_vfs_claim *cur;
        uint8_t                   block_mask =
            flush_only ? CHIMERA_CLAIM_CW : 0xFF;

        for (cur = file->claims[CHIMERA_CLAIM_CLASS_CACHE]; cur;
             cur = cur->next) {
            uint8_t mask = block_mask;

            if (actor ? (chimera_claim_owner_equal(&cur->owner, &actor->owner) ||
                         chimera_claim_owner_same_lease(&cur->owner, &actor->owner))
                      : (skip_handle && cur->op_handle == skip_handle)) {
                continue;
            }
            if (chimera_vfs_claim_awaited(cur)) {
                mask = 0xFF;
            }
            if (chimera_vfs_claim_advertised(cur) & mask) {
                had = true;
                break;
            }
        }
    }
    evpl_mutex_unlock(&file->lock);

    return had;
} /* chimera_vfs_claim_trigger_ns_full */

SYMBOL_EXPORT bool
chimera_vfs_claim_trigger_ns_unlink(
    struct chimera_vfs_state             *state,
    struct chimera_vfs_file_state        *file,
    const struct chimera_vfs_open_handle *skip_handle,
    uint8_t                               retain)
{
    bool had = false;

    for ( ; ; ) {
        struct chimera_vfs_claim       *cur;
        struct chimera_vfs_claim       *to_break  = NULL;
        struct chimera_vfs_claim       *to_revoke = NULL;
        struct chimera_vfs_claim_grant *break_pin = NULL;

        evpl_mutex_lock(&file->lock);
        for (cur = file->claims[CHIMERA_CLAIM_CLASS_CACHE]; cur;
             cur = cur->next) {
            if (!chimera_vfs_claim_revocable(cur)) {
                continue;
            }
            if (skip_handle && cur->op_handle == skip_handle) {
                continue;
            }
            if ((cur->used & (uint8_t) ~retain) == 0) {
                continue;
            }
            if (cur->break_state == CHIMERA_CLAIM_BREAK_IDLE) {
                to_break = cur;
                break;
            }
            if (cur->break_state == CHIMERA_CLAIM_BREAK_BREAKING &&
                chimera_vfs_claim_holder_deadline_passed(file, cur)) {
                to_revoke = cur;
                break;
            }
        }
        if (to_break) {
            break_pin = chimera_vfs_claim_pin_grant(to_break);
        }
        evpl_mutex_unlock(&file->lock);

        if (to_break) {
            chimera_vfs_claim_begin_break_ex(state, to_break, retain,
                                             CHIMERA_VFS_NFS_DELEG_METAOP_MS,
                                             true /* single-step */);
            if (break_pin) {
                chimera_vfs_claim_grant_release(state, break_pin, true);
            }
        } else if (to_revoke) {
            chimera_vfs_claim_revoke(to_revoke);
        } else {
            break;
        }
    }

    /* Blocked while any non-spared holder is still BREAKING: the
     * delete-on-close caller must WAIT for the real break ACK before
     * replying (smb2.lease.unlink). */
    evpl_mutex_lock(&file->lock);
    {
        struct chimera_vfs_claim *cur;

        for (cur = file->claims[CHIMERA_CLAIM_CLASS_CACHE]; cur;
             cur = cur->next) {
            if (skip_handle && cur->op_handle == skip_handle) {
                continue;
            }
            if (cur->break_state == CHIMERA_CLAIM_BREAK_BREAKING) {
                had = true;
                break;
            }
        }
    }
    evpl_mutex_unlock(&file->lock);

    return had;
} /* chimera_vfs_claim_trigger_ns_unlink */

SYMBOL_EXPORT bool
chimera_vfs_claim_break_caching(
    struct chimera_vfs_state *state,
    const uint8_t            *fh,
    uint8_t                   fh_len,
    uint64_t                  fh_hash)
{
    struct chimera_vfs_file_state *file;
    bool                           had;

    file = chimera_vfs_state_get(state, fh, fh_len, fh_hash, false);
    if (!file) {
        return false;
    }

    had = chimera_vfs_claim_trigger_ns_full(state, file, NULL, false, NULL);

    chimera_vfs_state_put(state, file);
    return had;
} /* chimera_vfs_claim_break_caching */
