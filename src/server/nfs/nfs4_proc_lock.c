// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#include "common/thread.h"
#include <stdlib.h>
#include <xxhash.h>

#include "nfs4_procs.h"
#include "nfs4_cb.h"
#include "nfs4_status.h"
#include "nfs4_session.h"
#include "nfs4_state.h"
#include "vfs/vfs_procs.h"
#include "vfs/vfs_release.h"
#include "vfs/vfs_claim.h"
#include "common/atomic.h"

/*
 * RFC 7530 §9.1.7 LOCK completion wrapper.  Advances the owner seqid(s)
 * and caches the reply for every outcome that nfs4_seqid_should_advance()
 * accepts.  Routing rules per the LOCK4args.locker.new_lock_owner flag:
 *
 *   new_lock_owner=true:
 *     - advance open_owner.seqid to args->locker.open_owner.open_seqid;
 *     - advance lock_owner.seqid to args->locker.open_owner.lock_seqid
 *       (this is the initialization step for a brand-new lock_owner);
 *     - cache the reply on the open_owner keyed by open_seqid (that is
 *       the seqid the client retransmits).
 *
 *   new_lock_owner=false:
 *     - advance lock_owner.seqid to args->locker.lock_owner.lock_seqid;
 *     - cache the reply on the lock_owner keyed by lock_seqid.
 *
 * Called instead of chimera_nfs4_compound_complete on every LOCK
 * response path (entry-time short-circuits, length validation, VFS
 * completion).  Safe to call when the lock_4_0_* fields are NULL --
 * that means classification didn't run (4.1+ or pre-classification
 * NOFILEHANDLE etc.), and the wrapper falls through.
 */
static void
chimera_nfs4_lock_finish(
    struct nfs_request *req,
    nfsstat4            status)
{
    if (req->minorversion == 0 &&
        nfs4_seqid_should_advance(status)) {

        struct LOCK4args      *args =
            &req->args_compound->argarray[req->index].oplock;
        struct LOCK4res       *res =
            &req->res_compound.resarray[req->index].oplock;
        const struct stateid4 *cache_stateid =
            (status == NFS4_OK) ? &res->resok4.lock_stateid : NULL;

        if (args->locker.new_lock_owner) {
            struct nfs_open_owner *oo         = req->lock_4_0_open_owner;
            struct nfs_lock_owner *lo         = req->lock_4_0_lock_owner;
            uint32_t               open_seqid =
                args->locker.open_owner.open_seqid;
            uint32_t               lock_seqid =
                args->locker.open_owner.lock_seqid;

            if (oo) {
                evpl_mutex_lock(&oo->lock);
                oo->seqid = open_seqid;
                nfs4_replay_record(&oo->replay, open_seqid, OP_LOCK,
                                   status, cache_stateid);
                evpl_mutex_unlock(&oo->lock);
            }
            if (lo) {
                evpl_mutex_lock(&lo->lock);
                lo->seqid = lock_seqid;
                /* The initial LOCK is replayed through the open_owner seqid,
                 * but the lock_owner must still be marked initialized so the
                 * next existing-lock-owner request cannot pick an arbitrary
                 * fresh seqid. */
                nfs4_replay_record(&lo->replay, lock_seqid, OP_LOCK,
                                   status, cache_stateid);
                evpl_mutex_unlock(&lo->lock);
            }
        } else {
            struct nfs_lock_owner *lo         = req->lock_4_0_lock_owner;
            uint32_t               lock_seqid =
                args->locker.lock_owner.lock_seqid;

            if (lo) {
                evpl_mutex_lock(&lo->lock);
                lo->seqid = lock_seqid;
                nfs4_replay_record(&lo->replay, lock_seqid, OP_LOCK,
                                   status, cache_stateid);
                evpl_mutex_unlock(&lo->lock);
            }
        }
    }

    /* Drop the owner borrow refs transferred onto the request during
     * dispatch.  Unconditional so every status/minorversion path releases
     * them exactly once; NULL to guard against a double drop. */
    if (req->lock_4_0_open_owner) {
        nfs_open_owner_put(req->lock_4_0_open_owner);
        req->lock_4_0_open_owner = NULL;
    }
    if (req->lock_4_0_lock_owner) {
        nfs_lock_owner_put(req->lock_4_0_lock_owner);
        req->lock_4_0_lock_owner = NULL;
    }

    chimera_nfs4_compound_complete(req, status);
} /* chimera_nfs4_lock_finish */

/* Grant a LOCK whose range is admitted and projected: coalesce it with the
 * owner's same-mode neighbours it abuts, then send the reply. */
static void
chimera_nfs4_lock_granted(
    struct nfs_request      *req,
    struct nfs4_range_lease *rl)
{
    struct LOCK4args         *args       = &req->args_compound->argarray[req->index].oplock;
    struct LOCK4res          *res        = &req->res_compound.resarray[req->index].oplock;
    struct nfs_state_table   *table      = &req->thread->shared->nfs4_state_table;
    struct nfs_lock_state    *lock_state = req->nfs_state_ref;
    struct chimera_vfs_state *vfs_state  = req->thread->vfs->vfs_state;

    nfs4_range_merge(req->thread->vfs_thread, vfs_state, lock_state, rl);

    /* RFC 7530 §9.1.3: stateid.seqid starts at 1 for a new lock_stateid;
     * only increment when modifying an existing lock state -- including a
     * new_lock_owner request that re-established (reused) an emptied one. */
    if (!args->locker.new_lock_owner || req->lock_reused) {
        lock_state->seqid = nfs4_stateid_seqid_next(lock_state->seqid);
    }

    nfs4_stateid_encode(&res->resok4.lock_stateid, lock_state->seqid,
                        NFS4_STATEID_TYPE_LOCK,
                        lock_state->shard, lock_state->slot_idx,
                        lock_state->generation, table->epoch);

    /* Drop the pin taken at dispatch.  Its unlock publishes the linked range
     * and the advanced seqid to a FREE_STATEID waiting on lock_owner->lock,
     * which then answers LOCKS_HELD or OLD_STATEID instead of destroying the
     * state. */
    nfs_lock_state_lock_end(lock_state);

    res->status = NFS4_OK;
    chimera_nfs4_set_current_stateid(req, &res->resok4.lock_stateid);

    nfs_state_table_release(table, lock_state, NFS4_SLOT_TYPE_LOCK,
                            req->thread->vfs_thread);
    req->nfs_state_ref = NULL;
    chimera_nfs4_lock_finish(req, NFS4_OK);
} /* chimera_nfs4_lock_granted */

/* A LOCK over bytes the owner already holds (nfs4_range_replace) replies only
 * once the backend has dropped every record it released: until then another
 * node may still be refused what the new lock allows.  The release wait is
 * armed before the surgery and disarmed after the last old record is queued,
 * as for LOCKU. */
struct chimera_nfs4_lock_replace {
    struct chimera_vfs_release_wait wait;
    struct nfs_request             *req;
    struct nfs4_range_lease        *rl;
};

static void
chimera_nfs4_lock_replace_run(void *arg)
{
    struct chimera_nfs4_lock_replace *rep = arg;
    struct nfs_request               *req = rep->req;
    struct nfs4_range_lease          *rl  = rep->rl;

    free(rep);
    chimera_nfs4_lock_granted(req, rl);
} /* chimera_nfs4_lock_replace_run */

static void
chimera_nfs4_lock_wait_done(void *private_data)
{
    struct chimera_nfs4_lock_replace *rep = private_data;

    nfs4_thread_run(rep->req->thread, chimera_nfs4_lock_replace_run, rep);
} /* chimera_nfs4_lock_wait_done */

/* Every remainder has answered.  Release the old records, or keep them when
 * one was refused (nfs4_regrant_finish), and let the wait run down. */
static void
chimera_nfs4_regrant_run(void *arg)
{
    struct nfs4_regrant              *g   = arg;
    struct chimera_nfs4_lock_replace *rep = g->done_arg;

    nfs4_regrant_finish(g, &rep->wait);
    chimera_vfs_release_wait_disarm(&rep->wait);
} /* chimera_nfs4_regrant_run */

static void
chimera_nfs4_regrant_done(
    struct nfs4_regrant *g,
    void                *arg)
{
    struct chimera_nfs4_lock_replace *rep = arg;

    nfs4_thread_run(rep->req->thread, chimera_nfs4_regrant_run, g);
} /* chimera_nfs4_regrant_done */

/* Whether the owner already holds any byte of `rl`. */
static bool
chimera_nfs4_lock_overlaps(
    const struct nfs_lock_state   *lock_state,
    const struct nfs4_range_lease *rl)
{
    const struct nfs4_range_lease *e;
    uint64_t                       end = (rl->claim.offset + rl->claim.length < rl->claim.offset)
        ? UINT64_MAX : rl->claim.offset + rl->claim.length;

    for (e = lock_state->range_leases; e; e = e->next) {
        uint64_t e_end = (e->claim.offset + e->claim.length < e->claim.offset)
            ? UINT64_MAX : e->claim.offset + e->claim.length;

        if (e->claim.offset < end && rl->claim.offset < e_end) {
            return true;
        }
    }
    return false;
} /* chimera_nfs4_lock_overlaps */

/* Grant an admitted LOCK that overlaps the owner's older ranges. */
static void
chimera_nfs4_lock_replace(
    struct nfs_request      *req,
    struct nfs_lock_state   *lock_state,
    struct nfs4_range_lease *rl)
{
    struct chimera_nfs4_lock_replace *rep = calloc(1, sizeof(*rep));
    struct nfs4_regrant              *g;

    chimera_nfs_abort_if(!rep, "out of memory deferring an NFSv4 LOCK reply");
    rep->req = req;
    rep->rl  = rl;
    chimera_vfs_release_wait_arm(&rep->wait, chimera_nfs4_lock_wait_done, rep);

    g = nfs4_range_replace(req->thread->vfs_thread, req->thread->vfs->vfs_state,
                           lock_state, rl, &rep->wait);
    if (g) {
        /* The reply also waits for the remainders' own records.  Nothing here
         * touches req after the start. */
        g->done     = chimera_nfs4_regrant_done;
        g->done_arg = rep;
        nfs4_regrant_start(g);
        return;
    }

    /* The reply follows from the wait; nothing here touches req after this. */
    chimera_vfs_release_wait_disarm(&rep->wait);
} /* chimera_nfs4_lock_replace */

/* The claim answer may come from any thread, but the reply is sent on the
* request's own evpl.  The answer is copied and run on the home thread. */
struct nfs4_lock_done {
    struct nfs_request               *req;
    enum chimera_vfs_claim_result result;
    bool                              has_conflict;
    struct chimera_vfs_claim_conflict conflict;
};

static void
chimera_nfs4_lock_complete_run(
    struct nfs_request                      *req,
    enum chimera_vfs_claim_result            result,
    const struct chimera_vfs_claim_conflict *conflict)
{
    struct LOCK4args         *args       = &req->args_compound->argarray[req->index].oplock;
    struct LOCK4res          *res        = &req->res_compound.resarray[req->index].oplock;
    struct nfs_state_table   *table      = &req->thread->shared->nfs4_state_table;
    struct nfs_lock_state    *lock_state = req->nfs_state_ref;
    struct nfs4_range_lease  *rl         = req->nfs_inflight_range;
    struct chimera_vfs_state *vfs_state  = req->thread->vfs->vfs_state;

    req->nfs_inflight_range = NULL;

    if (result == CHIMERA_CLAIM_GRANTED) {
        if (chimera_nfs4_lock_overlaps(lock_state, rl)) {
            chimera_nfs4_lock_replace(req, lock_state, rl);
        } else {
            chimera_nfs4_lock_granted(req, rl);
        }
        return;
    }

    /* Asked while the lock state, and so its handle, is still held.  During
     * grace the holder of a non-reclaim LOCK's range may be one nobody
     * reclaims, gone once grace ends: that LOCK is told to ask again, not
     * that it lost.  The reclaim's client is the lock-owner's: NFSv4.0 has
     * no session, and on 4.1 it is the session's client (checked at
     * dispatch). */
    if (args->reclaim) {
        res->status = chimera_nfs4_reclaim_denied_status(
            &req->thread->shared->nfs4_recovery,
            lock_state->lock_owner->client,
            lock_state->handle->vfs_module->reclaim_retry_window_s,
            result, conflict);
    } else {
        res->status = chimera_nfs4_claim_denied_status(conflict);
        if (res->status == NFS4ERR_DENIED &&
            chimera_nfs4_conflict_is_grace(req, lock_state->handle->vfs_module)) {
            res->status = NFS4ERR_GRACE;
        }
    }

    /* DENIED, DELAY (retry) or wait=false BREAKING: discard the half-built
     * range claim. */
    chimera_vfs_state_put(vfs_state, rl->file_state);
    free(rl);

    /* Drop the pin taken at dispatch: the state is as it was before this
     * LOCK, so a FREE_STATEID of it may proceed. */
    nfs_lock_state_lock_end(lock_state);

    /* Tear down the freshly-allocated lock_state if this was a new
     * lock_owner request that created one and no other LOCK has reused it
     * since; otherwise (existing stateid, or a new_lock_owner that reused an
     * emptied one) just drop the acquire ref. */
    nfs_lock_state_lock_abandon(lock_state,
                                args->locker.new_lock_owner &&
                                !req->lock_reused,
                                table, req->thread->vfs_thread);
    req->nfs_state_ref = NULL;

    /* DELAY, GRACE and RECLAIM_CONFLICT carry no holder. */
    if (res->status == NFS4ERR_DENIED) {
        res->denied.offset = conflict ? conflict->offset : 0;
        /* conflict->length already uses UINT64_MAX for a to-EOF holder. */
        res->denied.length = conflict ? conflict->length : UINT64_MAX;
        /* WRITE_LT iff the holder writes: a write delegation (CW) must
         * report WRITE_LT though it holds no LW. */
        res->denied.locktype = (conflict &&
                                (conflict->used & (CHIMERA_CLAIM_W |
                                                   CHIMERA_CLAIM_CW |
                                                   CHIMERA_CLAIM_LW))) ?
            WRITE_LT : READ_LT;
        /* Name the conflicting holder (RFC 7530 §16.10.5): clientid directly,
         * owner byte-string reconstructed from the claim's owner hash. */
        nfs4_fill_denied_owner(&req->thread->shared->nfs4_shared_clients,
                               conflict, &res->denied.owner,
                               req->encoding->dbuf);
    }
    chimera_nfs4_lock_finish(req, res->status);
} /* chimera_nfs4_lock_complete_run */

static void
chimera_nfs4_lock_done_run(void *arg)
{
    struct nfs4_lock_done *d = arg;

    chimera_nfs4_lock_complete_run(d->req, d->result,
                                   d->has_conflict ? &d->conflict : NULL);
    free(d);
} /* chimera_nfs4_lock_done_run */

static void
chimera_nfs4_lock_complete(
    enum chimera_vfs_claim_result            result,
    struct chimera_vfs_claim                *granted,
    const struct chimera_vfs_claim_conflict *conflict,
    void                                    *private_data)
{
    struct nfs_request    *req = private_data;
    struct nfs4_lock_done *d   = malloc(sizeof(*d));

    (void) granted;

    chimera_nfs_abort_if(!d, "out of memory deferring an NFSv4 LOCK reply");
    d->req          = req;
    d->result       = result;
    d->has_conflict = conflict != NULL;
    if (conflict) {
        d->conflict = *conflict;
    }
    nfs4_thread_run(req->thread, chimera_nfs4_lock_done_run, d);
} /* chimera_nfs4_lock_complete */

/*
 * Shared rejection tail for the new-lock-owner entry-time checks: release the
 * open_state acquire ref and the lock_owner find_or_create ref,
 * then complete without touching owner seqid/replay state (replay and the
 * no-advance statuses land here).
 */
static void
chimera_nfs4_lock_new_owner_reject(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_open_state            *open_state,
    struct nfs_lock_owner            *lock_owner,
    nfsstat4                          status)
{
    nfs_state_table_release(&thread->shared->nfs4_state_table, open_state,
                            NFS4_SLOT_TYPE_OPEN, thread->vfs_thread);
    nfs_lock_owner_put(lock_owner);
    chimera_nfs4_compound_complete(req, status);
} /* chimera_nfs4_lock_new_owner_reject */

void
chimera_nfs4_lock(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop)
{
    struct LOCK4args               *args  = &argop->oplock;
    struct LOCK4res                *res   = &resop->oplock;
    struct nfs_state_table         *table = &thread->shared->nfs4_state_table;
    struct nfs_open_state          *open_state;
    struct nfs_lock_state          *lock_state;
    struct chimera_vfs_open_handle *handle;
    void                           *state_void;
    uint8_t                         state_type;
    uint32_t                        lock_type;
    nfsstat4                        status;

    req->lock_reused = false;

    /* RFC 7530 §16.10.3: current filehandle must be set */
    if (req->fhlen == 0) {
        res->status = NFS4ERR_NOFILEHANDLE;
        chimera_nfs4_lock_finish(req, res->status);
        return;
    }

    /* RFC 7530 §9.6.2/§9.6.3 (RFC 8881 §8.4.2): LOCK carries its own reclaim
     * flag and takes part in the reboot-recovery state machine exactly as OPEN
     * does.  Inside the grace window only reclaims are admitted (non-reclaim ->
     * NFS4ERR_GRACE); outside it a reclaim has nothing left to reclaim
     * (-> NFS4ERR_NO_GRACE), and a reclaim from a client with no persisted
     * pre-restart record is NFS4ERR_RECLAIM_BAD.  Without this the byte-range
     * half of recovery was unsound: stale reclaims were granted as fresh locks
     * and ordinary locks taken during grace could conflict with a lock another
     * client had not reclaimed yet.  A session backend arbitrates byte ranges
     * across nodes, so there a non-reclaim LOCK goes on to the backend and
     * only a conflict is NFS4ERR_GRACE (chimera_nfs4_lock_complete_run). */
    {
        nfsstat4 g_status = chimera_nfs4_grace_check(
            req,
            req->session ? req->session->client_unified : NULL,
            NFS_RECOVERY_OP_LOCK,
            args->reclaim != 0);

        if (g_status != NFS4_OK) {
            res->status = g_status;
            chimera_nfs4_lock_finish(req, res->status);
            return;
        }
    }

    if (args->locktype == READ_LT || args->locktype == READW_LT) {
        lock_type = CHIMERA_VFS_LOCK_READ;
    } else {
        lock_type = CHIMERA_VFS_LOCK_WRITE;
    }

    if (args->locker.new_lock_owner) {
        struct state_owner4   *lo_args = &args->locker.open_owner.lock_owner;
        struct nfs_client     *client;
        struct nfs_lock_owner *lock_owner;
        bool                   created;
        /* An emptied-but-alive lock stateid for this (lock-owner, file) is
         * re-established in place rather than replaced (see below). */
        bool                   have_reuse  = false;
        uint8_t                reuse_shard = 0;
        uint32_t               reuse_slot  = 0, reuse_gen = 0;

        /* Validate the supplied open stateid. */
        status = chimera_nfs4_state_acquire(req, table,
                                            &args->locker.open_owner.open_stateid,
                                            NFS4_SLOT_TYPE_OPEN,
                                            &state_void, &state_type);
        status = nfs4_stateid_acquire_status(status, req->minorversion);
        if (status != NFS4_OK) {
            res->status = status;
            chimera_nfs4_lock_finish(req, res->status);
            return;
        }
        open_state = state_void;
        client     = open_state->owner->client;

        /* RFC 8881 §8.2.2: a stateid presented on a session designates state
         * owned by that session's client, so an open stateid belonging to a
         * different client cannot anchor a lock here.  The 4.0 clientid test
         * below covers only the wire clientid; this is the same check the
         * I/O operations already make. */
        status = nfs_state_check_client(open_state, NFS4_SLOT_TYPE_OPEN,
                                        req->session ?
                                        req->session->client_unified : NULL);
        if (status != NFS4_OK) {
            nfs_state_table_release(table, open_state, NFS4_SLOT_TYPE_OPEN,
                                    thread->vfs_thread);
            res->status = status;
            chimera_nfs4_lock_finish(req, res->status);
            return;
        }

        /* RFC 8881 §8.2.2: a superseded (old) or never-issued open-stateid
         * seqid must be refused on 4.1+ as well -- under OPEN/CLOSE pipelining
         * the open stateid this LOCK cites may have been re-published by a
         * concurrent OPEN.  The 4.0 path runs the same check below, after its
         * owner-seqid replay classification. */
        if (req->minorversion != 0) {
            status = nfs4_stateid_check_seqid(
                open_state->seqid,
                args->locker.open_owner.open_stateid.seqid);
            if (status != NFS4_OK) {
                nfs_state_table_release(table, open_state, NFS4_SLOT_TYPE_OPEN,
                                        thread->vfs_thread);
                res->status = status;
                chimera_nfs4_lock_finish(req, res->status);
                return;
            }
        }

        /* RFC 7530 §9.1.4: the new lock-owner's clientid must be the client
         * that holds the open being locked.  A mismatched (e.g. stale)
         * clientid is a bad stateid. */
        if (req->minorversion == 0 &&
            lo_args->clientid != client->client_id) {
            nfs_state_table_release(table, open_state, NFS4_SLOT_TYPE_OPEN,
                                    thread->vfs_thread);
            res->status = NFS4ERR_BAD_STATEID;
            chimera_nfs4_lock_finish(req, res->status);
            return;
        }

        /* RFC 7530 §9.1.4: lock_owner is scoped to the client.  Find or
         * create one and link the new lock_state to both the lock_owner and
         * the open_state. */
        lock_owner = nfs_lock_owner_find_or_create(client,
                                                   lo_args->owner.data,
                                                   lo_args->owner.len,
                                                   &created);

        /* RFC 7530 §9.1.7 entry-time seqid classification on the open_owner
         * (whose open_seqid the client advanced to perform this LOCK).
         * The lock_owner may be brand new; its seqid is initialized on
         * success in chimera_nfs4_lock_finish.  Done BEFORE the lock_state
         * is created so a replay short-circuits without leaving stray state. */
        if (req->minorversion == 0) {
            struct nfs_open_owner *oo = open_state->owner;
            evpl_mutex_lock(&oo->lock);
            int                    cls = nfs4_owner_seqid_classify(
                oo->seqid, &oo->replay,
                args->locker.open_owner.open_seqid);

            if (cls == NFS4_SEQID_REPLAY) {
                res->status              = oo->replay.status;
                res->resok4.lock_stateid = oo->replay.stateid;
                evpl_mutex_unlock(&oo->lock);
                chimera_nfs4_lock_new_owner_reject(thread, req, open_state,
                                                   lock_owner, res->status);
                return;
            }
            if (cls != NFS4_SEQID_NEW) {
                evpl_mutex_unlock(&oo->lock);
                res->status = NFS4ERR_BAD_SEQID;
                chimera_nfs4_lock_new_owner_reject(thread, req, open_state,
                                                   lock_owner, res->status);
                return;
            }
            evpl_mutex_unlock(&oo->lock);

            /* RFC 7530 §9.1.4.2: the supplied open stateid must not be a
             * superseded (old) or never-issued seqid. */
            status = nfs4_stateid_check_seqid(
                open_state->seqid,
                args->locker.open_owner.open_stateid.seqid);
            if (status != NFS4_OK) {
                res->status = status;
                if (nfs4_seqid_should_advance(status)) {
                    nfs_open_owner_get(open_state->owner);
                    req->lock_4_0_open_owner = open_state->owner;
                    req->lock_4_0_lock_owner = lock_owner;
                    nfs_state_table_release(table, open_state,
                                            NFS4_SLOT_TYPE_OPEN,
                                            thread->vfs_thread);
                    chimera_nfs4_lock_finish(req, status);
                } else {
                    chimera_nfs4_lock_new_owner_reject(thread, req, open_state,
                                                       lock_owner, res->status);
                }
                return;
            }

            /* RFC 7530 §16.10.5 / §9.1.4.2: an existing lock stateid for this
             * (lock-owner, file) governs how new_lock_owner=TRUE resolves.  If
             * it *holds* byte-range locks the re-establish is NFS4ERR_BAD_SEQID
             * (sole exception: a retransmission of the establishing LOCK, with
             * matching lock_seqid, answered as a replay).  If it exists but
             * holds no ranges (every lock LOCKU'd) it is re-established *in
             * place* -- the "other" is stable for a stateid's life, so we reuse
             * the emptied stateid rather than mint a fresh one (matches pynfs
             * LOCK24 and the model's one-stateid-per-(owner,file) reuse).  The
             * owner list is stable and every entry's open_state is alive while
             * lock_owner->lock is held (nfs_lock_state_destroy unlinks under the
             * same lock before releasing the open_state). */
            if (!created) {
                struct nfs_lock_state *ls, *match = NULL;

                evpl_mutex_lock(&lock_owner->lock);
                for (ls = lock_owner->states; ls; ls = ls->next_in_owner) {
                    if (ls->open_state &&
                        ls->open_state->fh_len == req->fhlen &&
                        memcmp(ls->open_state->fh, req->fh, req->fhlen) == 0) {
                        match = ls;
                        break;
                    }
                }
                if (match && match->range_leases != NULL) {
                    int lcls = nfs4_owner_seqid_classify(
                        lock_owner->seqid, &lock_owner->replay,
                        args->locker.open_owner.lock_seqid);

                    if (lcls == NFS4_SEQID_REPLAY) {
                        res->status              = lock_owner->replay.status;
                        res->resok4.lock_stateid = lock_owner->replay.stateid;
                    } else {
                        res->status = NFS4ERR_BAD_SEQID;
                    }
                    evpl_mutex_unlock(&lock_owner->lock);
                    chimera_nfs4_lock_new_owner_reject(thread, req, open_state,
                                                       lock_owner, res->status);
                    return;
                }
                if (match) {
                    /* Empty existing stateid: capture its slot so it can be
                     * re-acquired and reused below. */
                    have_reuse  = true;
                    reuse_shard = match->shard;
                    reuse_slot  = match->slot_idx;
                    reuse_gen   = match->generation;
                }
                evpl_mutex_unlock(&lock_owner->lock);
            }

            /* Transfer the borrow refs onto the request; dropped in
             * chimera_nfs4_lock_finish.  open_state is acquire-held here, so
             * open_state->owner (== oo) is guaranteed alive for the get.  The
             * lock_owner ref is the find_or_create ref, transferred directly. */
            nfs_open_owner_get(oo);
            req->lock_4_0_open_owner = oo;
            req->lock_4_0_lock_owner = lock_owner;
        } else if (!created) {
            /* 4.1+ has neither lock seqids nor an open_to_lock_owner replay
             * cache, so the arm above does not apply to it -- but the stateid
             * identity rule does.  RFC 8881 9.1.4.2: a stateid's "other" is
             * stable for the life of the state, and a (lock-owner, file) pair
             * has exactly one lock stateid.  A new_lock_owner LOCK naming a
             * lock-owner that already has one must therefore re-establish
             * that stateid, not mint a second one for the same pair.
             *
             * It matters most after LOCKU: 4.1 keeps a lock stateid alive
             * with no ranges until FREE_STATEID (RFC 8881 18.12), so a client
             * that unlocks every range and then locks again must get the same
             * "other" back with its seqid continuing.  Until now it got a
             * fresh stateid whose seqid restarted at 1, orphaning the old
             * one.  The reuse was only ever wired into the 4.0 path. */
            struct nfs_lock_state *ls;

            evpl_mutex_lock(&lock_owner->lock);
            for (ls = lock_owner->states; ls; ls = ls->next_in_owner) {
                if (ls->open_state &&
                    ls->open_state->fh_len == req->fhlen &&
                    memcmp(ls->open_state->fh, req->fh, req->fhlen) == 0) {
                    have_reuse  = true;
                    reuse_shard = ls->shard;
                    reuse_slot  = ls->slot_idx;
                    reuse_gen   = ls->generation;
                    break;
                }
            }
            evpl_mutex_unlock(&lock_owner->lock);
        }
        /* Re-establish an emptied stateid in place: re-acquire it by its slot
         * (the lookup checks shard/slot/generation, not the stateid seqid) and
         * reuse it instead of creating a fresh one, so its "other" is stable
         * and its seqid continues.  It already carries its own handle and
         * open_state pin, so the current open_state acquire ref is dropped.
         * A raced teardown (acquire fails) falls back to a fresh create. */
        if (have_reuse) {
            struct stateid4 reuse_sid;

            nfs4_stateid_encode(&reuse_sid, 0, NFS4_STATEID_TYPE_LOCK,
                                reuse_shard, reuse_slot, reuse_gen,
                                table->epoch);
            status = nfs_state_table_acquire(table, &reuse_sid,
                                             NFS4_SLOT_TYPE_LOCK,
                                             &state_void, &state_type);
            if (status == NFS4_OK) {
                lock_state          = state_void;
                handle              = lock_state->handle;
                req->lock_reused    = true;
                req->nfs_state_ref  = lock_state;
                req->nfs_state_type = NFS4_SLOT_TYPE_LOCK;
                nfs_state_table_release(table, open_state, NFS4_SLOT_TYPE_OPEN,
                                        thread->vfs_thread);
                if (req->minorversion != 0) {
                    /* 4.1+ transfers no owner ref onto the request (only the
                     * 4.0 arm above does), and the create path below -- which
                     * normally drops this borrow -- is skipped when the
                     * stateid is reused.  Drop it here: the reused state
                     * carries its own pin on the owner. */
                    nfs_lock_owner_put(lock_owner);
                }
            } else {
                have_reuse = false;
            }
        }

        /* 4.1+: the find_or_create ref is held across nfs_lock_state_create
         * (whose internal get needs the owner alive) and dropped right after
         * it -- the state's own pin covers the owner from then on. */

        /* Take a distinct +1 dup on the VFS handle: lock_state's lifetime
         * is independent of the open_state's. */
        if (!have_reuse) {
            handle = open_state->handle;
            chimera_vfs_dup_handle(thread->vfs_thread, handle);

            lock_state = nfs_lock_state_create(lock_owner, open_state, handle,
                                               table, &res->resok4.lock_stateid);

            if (req->minorversion != 0) {
                /* chimera_nfs4_lock_finish never touches the owners on 4.1+, so
                 * the borrow ref is not transferred to the request; drop it now
                 * that the state (if created) holds its own pin. */
                nfs_lock_owner_put(lock_owner);
            }

            if (!lock_state) {
                /* The client's lease was reaped while this LOCK was in flight:
                 * the lock_owner is unpublished and/or the open_state destroyed,
                 * so installing lock state now would orphan it. */
                chimera_vfs_release(thread->vfs_thread, handle);
                nfs_state_table_release(table, open_state, NFS4_SLOT_TYPE_OPEN,
                                        thread->vfs_thread);
                res->status = NFS4ERR_EXPIRED;
                chimera_nfs4_lock_finish(req, res->status);
                return;
            }

            /* Release the open_state acquire ref.  The lock_state holds its
             * own dup of the handle; the open_state's lifetime remains its
             * own concern. */
            nfs_state_table_release(table, open_state, NFS4_SLOT_TYPE_OPEN,
                                    thread->vfs_thread);

            /* For the async VFS call, hold an acquire ref on the lock_state.
             * Acquire it via the slot table so the refcount machinery is
             * consistent (avoid manual increments). */
            struct stateid4 lock_stateid_for_acquire;
            nfs4_stateid_encode(&lock_stateid_for_acquire, lock_state->seqid,
                                NFS4_STATEID_TYPE_LOCK,
                                lock_state->shard, lock_state->slot_idx,
                                lock_state->generation,
                                table->epoch);
            status = nfs_state_table_acquire(table, &lock_stateid_for_acquire,
                                             NFS4_SLOT_TYPE_LOCK,
                                             &state_void, &state_type);
            chimera_nfs_abort_if(status != NFS4_OK,
                                 "freshly-created lock_state not findable");

            req->nfs_state_ref  = lock_state;
            req->nfs_state_type = NFS4_SLOT_TYPE_LOCK;
        } /* if (!have_reuse) */

    } else {
        /* Subsequent lock under an existing lock stateid. */
        status = chimera_nfs4_state_acquire(req, table,
                                            &args->locker.lock_owner.lock_stateid,
                                            NFS4_SLOT_TYPE_LOCK,
                                            &state_void, &state_type);
        status = nfs4_stateid_acquire_status(status, req->minorversion);
        if (status != NFS4_OK) {
            res->status = status;
            chimera_nfs4_lock_finish(req, res->status);
            return;
        }
        /* RFC 8881 §8.2.2: the lock stateid must designate state owned by the
         * client issuing the request; another client's lock stateid designates
         * no state for this one. */
        status = nfs_state_check_client(state_void, NFS4_SLOT_TYPE_LOCK,
                                        req->session ?
                                        req->session->client_unified : NULL);
        if (status != NFS4_OK) {
            nfs_state_table_release(table, state_void, NFS4_SLOT_TYPE_LOCK,
                                    thread->vfs_thread);
            res->status = status;
            chimera_nfs4_lock_finish(req, res->status);
            return;
        }

        lock_state          = state_void;
        handle              = lock_state->handle;
        req->nfs_state_ref  = lock_state;
        req->nfs_state_type = NFS4_SLOT_TYPE_LOCK;

        /* RFC 8881 §8.2.2: a superseded (old) or never-issued lock-stateid
         * seqid must be refused on 4.1+ as well.  The 4.0 path runs the same
         * check below, after its owner-seqid replay classification. */
        if (req->minorversion != 0) {
            status = nfs4_stateid_check_seqid(
                lock_state->seqid,
                args->locker.lock_owner.lock_stateid.seqid);
            if (status != NFS4_OK) {
                nfs_state_table_release(table, lock_state, NFS4_SLOT_TYPE_LOCK,
                                        thread->vfs_thread);
                req->nfs_state_ref = NULL;
                res->status        = status;
                chimera_nfs4_compound_complete(req, res->status);
                return;
            }
        }

        /* RFC 7530 §9.1.7 entry-time seqid classification on the lock_owner. */
        if (req->minorversion == 0) {
            struct nfs_lock_owner *lo = lock_state->lock_owner;
            evpl_mutex_lock(&lo->lock);
            int                    cls = nfs4_owner_seqid_classify(
                lo->seqid, &lo->replay,
                args->locker.lock_owner.lock_seqid);

            if (cls == NFS4_SEQID_REPLAY) {
                res->status              = lo->replay.status;
                res->resok4.lock_stateid = lo->replay.stateid;
                evpl_mutex_unlock(&lo->lock);
                nfs_state_table_release(table, lock_state,
                                        NFS4_SLOT_TYPE_LOCK,
                                        thread->vfs_thread);
                req->nfs_state_ref = NULL;
                chimera_nfs4_compound_complete(req, res->status);
                return;
            }
            if (cls != NFS4_SEQID_NEW) {
                evpl_mutex_unlock(&lo->lock);
                nfs_state_table_release(table, lock_state,
                                        NFS4_SLOT_TYPE_LOCK,
                                        thread->vfs_thread);
                req->nfs_state_ref = NULL;
                res->status        = NFS4ERR_BAD_SEQID;
                chimera_nfs4_compound_complete(req, res->status);
                return;
            }
            evpl_mutex_unlock(&lo->lock);

            /* Transfer a borrow ref onto the request; dropped in
             * chimera_nfs4_lock_finish.  lock_state is acquire-held here, so
             * lock_state->lock_owner (== lo) is guaranteed alive. */
            nfs_lock_owner_get(lo);
            req->lock_4_0_lock_owner = lo;

            /* RFC 7530 §9.1.4.2: the supplied lock stateid must not be a
             * superseded (old) or never-issued seqid.  An OLD_STATEID still
             * consumes the lock_owner seqid, so finish advances and caches. */
            status = nfs4_stateid_check_seqid(
                lock_state->seqid,
                args->locker.lock_owner.lock_stateid.seqid);
            if (status != NFS4_OK) {
                nfs_state_table_release(table, lock_state,
                                        NFS4_SLOT_TYPE_LOCK,
                                        thread->vfs_thread);
                req->nfs_state_ref = NULL;
                res->status        = status;
                chimera_nfs4_lock_finish(req, status);
                return;
            }
        }
    }

    /* RFC 7530 §16.10.4: length must not be zero; if not the all-ones
     * "to-EOF" sentinel, offset+length must not exceed UINT64_MAX. */
    if (args->length == 0 ||
        (args->length != UINT64_MAX && args->offset > UINT64_MAX - args->length)) {
        nfs_lock_state_lock_abandon(lock_state,
                                    args->locker.new_lock_owner &&
                                    !req->lock_reused,
                                    table, thread->vfs_thread);
        req->nfs_state_ref = NULL;
        res->status        = NFS4ERR_INVAL;
        chimera_nfs4_lock_finish(req, res->status);
        return;
    }

    /* Acquire the byte-range claim through the claim core for cross-protocol
     * (NLM / SMB) coordination. */
    {
        struct chimera_vfs_state      *vfs_state = thread->vfs->vfs_state;
        struct chimera_vfs_file_state *file_state;
        struct chimera_claim_owner     owner;
        struct nfs4_range_lease       *rl;

        rl = calloc(1, sizeof(*rl));
        if (!rl) {
            nfs_lock_state_lock_abandon(lock_state,
                                        args->locker.new_lock_owner &&
                                        !req->lock_reused,
                                        table, thread->vfs_thread);
            req->nfs_state_ref = NULL;
            res->status        = NFS4ERR_RESOURCE;
            chimera_nfs4_lock_finish(req, res->status);
            return;
        }

        file_state = chimera_vfs_state_get(vfs_state,
                                           handle->fh, handle->fh_len,
                                           handle->fh_hash, true);
        if (!file_state) {
            free(rl);
            nfs_lock_state_lock_abandon(lock_state,
                                        args->locker.new_lock_owner &&
                                        !req->lock_reused,
                                        table, thread->vfs_thread);
            req->nfs_state_ref = NULL;
            res->status        = NFS4ERR_RESOURCE;
            chimera_nfs4_lock_finish(req, res->status);
            return;
        }

        rl->file_state = file_state;

        memset(&owner, 0, sizeof(owner));
        owner.proto      = CHIMERA_CLAIM_PROTO_NFSV4;
        owner.client_key = lock_state->lock_owner->client->client_id;
        owner.owner_lo   = XXH3_64bits(lock_state->lock_owner->owner,
                                       lock_state->lock_owner->owner_len);
        owner.owner_hi = 0;
        nfs_claim_owner_set_session(&owner,
                                    lock_state->lock_owner->client->claim_session_id,
                                    args->reclaim != 0);

        /* NFSv4 and the claim core share UINT64_MAX as the to-EOF sentinel,
         * so the wire length is stored unchanged. */
        chimera_vfs_claim_init_range(&rl->claim,
                                     lock_type != CHIMERA_VFS_LOCK_READ,
                                     /*smb=*/ false,
                                     args->offset, args->length,
                                     &owner);
        /* Courteous server: report this lock dead once the owning client's
         * lease lapses, so a conflicting acquire reclaims it; reclaim flags
         * the client for sweep teardown. */
        rl->claim.is_alive_cb = nfs_client_lease_alive;
        rl->claim.revoked_cb  = nfs_client_lease_revoked_cb;
        rl->claim.cb_private  = lock_state->lock_owner->client;

        /* The open the lock came in on, for a backend that locks through an
         * open.  The lock state holds its own reference on the handle and the
         * request holds the lock state, so it outlives the acquire.  A reclaim
         * LOCK carries an open stateid too, so it has one as well. */
        rl->claim.open_hint = handle;

        /* Pin the lock_state until chimera_nfs4_lock_granted or the DENIED
         * or DELAY path drops it, so a FREE_STATEID cannot destroy it while
         * this LOCK's claim is in flight: the Linux client reuses a lock-owner
         * as soon as it frees its stateid, and under nconnect that FREE can land
         * after this LOCK re-established the same stateid.  The pin also
         * keeps a second LOCK on this state from carving range_leases while
         * this one's carve and regrant are running.  A failed pin means
         * FREE_STATEID, CLOSE, expiry, or another LOCK still in flight got
         * there first; DELAY makes the client re-send, and the retry creates
         * a fresh state or waits for the other LOCK. */
        if (!nfs_lock_state_lock_begin(lock_state)) {
            chimera_vfs_state_put(vfs_state, file_state);
            free(rl);
            nfs_lock_state_lock_abandon(lock_state,
                                        args->locker.new_lock_owner &&
                                        !req->lock_reused,
                                        table, thread->vfs_thread);
            req->nfs_state_ref = NULL;
            res->status        = NFS4ERR_DELAY;
            chimera_nfs4_lock_finish(req, res->status);
            return;
        }

        req->nfs_inflight_range = rl;

        /* wait=false: NFSv4 LOCK returns DENIED on conflict (matching the
         * prior backend behavior).  A cross-protocol breakable conflict
         * still kicks off the break inside the acquire (the NFSv4 LOCK
         * triple: recall started + synchronous BREAKING result). */
        chimera_vfs_claim_acquire(req->thread->vfs_thread, vfs_state,
                                  file_state,
                                  &rl->claim, &rl->ticket,
                                  /*wait=*/ false, /*wait_hard=*/ false,
                                  chimera_nfs4_lock_complete, NULL, req);
    }
} /* chimera_nfs4_lock */
