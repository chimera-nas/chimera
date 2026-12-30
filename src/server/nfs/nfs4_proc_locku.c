// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#include "common/thread.h"
#include <stdlib.h>

#include "nfs4_procs.h"
#include "nfs4_cb.h"
#include "nfs4_status.h"
#include "nfs4_session.h"
#include "nfs4_state.h"
#include "vfs/vfs_procs.h"
#include "vfs/vfs_release.h"
#include "vfs/vfs_claim.h"

/* LOCKU replies only once the backend has dropped every RANGE record the
 * unlock released: the reply tells the client the bytes are free, and no
 * other node may still see them held.  An unlock that cuts a lock in two
 * leaves remainders that need backend records of their own before the old
 * record goes (nfs4_range_unlock), so the pin on the lock state and the
 * seqid advance both wait for that too.
 *
 * The release wait is armed before the surgery and disarmed after the last
 * old record is queued, so nothing completes during the surgery.  The last
 * release to finish (on any thread) hands the reply back to the request's
 * thread. */
struct chimera_nfs4_locku_finish {
    struct chimera_vfs_release_wait   wait;
    struct chimera_server_nfs_thread *thread;
    struct nfs_request               *req;
    struct nfs_state_table           *table;
    struct nfs_lock_state            *lock_state;
};

static void
chimera_nfs4_locku_finish_error(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_state_table           *table,
    struct nfs_lock_state            *lock_state,
    nfsstat4                          status)
{
    struct LOCKU4args     *args       = &req->args_compound->argarray[req->index].oplocku;
    struct LOCKU4res      *res        = &req->res_compound.resarray[req->index].oplocku;
    struct nfs_lock_owner *lock_owner = lock_state->lock_owner;

    /* RFC 7530 §9.1.7: record the reply and advance the lock_owner seqid for
     * every status outside the no-advance set, including NFS4ERR_DELAY. */
    if (req->minorversion == 0 && lock_owner &&
        nfs4_seqid_should_advance(status)) {
        evpl_mutex_lock(&lock_owner->lock);
        lock_owner->seqid = args->seqid;
        nfs4_replay_record(&lock_owner->replay, args->seqid, OP_LOCKU,
                           status, NULL);
        evpl_mutex_unlock(&lock_owner->lock);
    }
    nfs_state_table_release(table, lock_state, NFS4_SLOT_TYPE_LOCK,
                            thread->vfs_thread);
    req->nfs_state_ref = NULL;
    res->status        = status;
    chimera_nfs4_compound_complete(req, status);
} /* chimera_nfs4_locku_finish_error */

static void
chimera_nfs4_locku_finish_run(void *arg)
{
    struct chimera_nfs4_locku_finish *fin        = arg;
    struct nfs_request               *req        = fin->req;
    struct LOCKU4args                *args       = &req->args_compound->argarray[req->index].oplocku;
    struct LOCKU4res                 *res        = &req->res_compound.resarray[req->index].oplocku;
    struct nfs_lock_state            *lock_state = fin->lock_state;
    struct nfs_lock_owner            *lock_owner = lock_state->lock_owner;
    struct nfs_state_table           *table      = fin->table;

    /* The pin held since dispatch ends here, after the remainders' records
     * are confirmed: a LOCK or another LOCKU on this state saw it busy until
     * now. */
    nfs_lock_state_locku_end(lock_state);

    lock_state->seqid = nfs4_stateid_seqid_next(lock_state->seqid);
    nfs4_stateid_encode(&res->lock_stateid, lock_state->seqid,
                        NFS4_STATEID_TYPE_LOCK,
                        lock_state->shard, lock_state->slot_idx,
                        lock_state->generation, table->epoch);
    res->status = NFS4_OK;
    chimera_nfs4_set_current_stateid(req, &res->lock_stateid);

    /* RFC 7530 §9.1.7: record cached reply for the lock_owner. */
    if (req->minorversion == 0 && lock_owner) {
        evpl_mutex_lock(&lock_owner->lock);
        lock_owner->seqid = args->seqid;
        nfs4_replay_record(&lock_owner->replay, args->seqid, OP_LOCKU,
                           NFS4_OK, &res->lock_stateid);
        evpl_mutex_unlock(&lock_owner->lock);
    }

    nfs_state_table_release(table, lock_state, NFS4_SLOT_TYPE_LOCK,
                            fin->thread->vfs_thread);
    req->nfs_state_ref = NULL;
    free(fin);
    chimera_nfs4_compound_complete(req, NFS4_OK);
} /* chimera_nfs4_locku_finish_run */

static void
chimera_nfs4_locku_wait_done(void *private_data)
{
    struct chimera_nfs4_locku_finish *fin = private_data;

    nfs4_thread_run(fin->thread, chimera_nfs4_locku_finish_run, fin);
} /* chimera_nfs4_locku_wait_done */

/* Every remainder of the cut has answered.  Release the old records, or keep
 * them when one was refused (nfs4_regrant_finish), and let the wait run
 * down. */
static void
chimera_nfs4_locku_regrant_run(void *arg)
{
    struct nfs4_regrant              *g   = arg;
    struct chimera_nfs4_locku_finish *fin = g->done_arg;

    nfs4_regrant_finish(g, &fin->wait);
    chimera_vfs_release_wait_disarm(&fin->wait);
} /* chimera_nfs4_locku_regrant_run */

static void
chimera_nfs4_locku_regrant_done(
    struct nfs4_regrant *g,
    void                *arg)
{
    struct chimera_nfs4_locku_finish *fin = arg;

    nfs4_thread_run(fin->thread, chimera_nfs4_locku_regrant_run, g);
} /* chimera_nfs4_locku_regrant_done */

void
chimera_nfs4_locku(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop)
{
    struct LOCKU4args                *args      = &argop->oplocku;
    struct LOCKU4res                 *res       = &resop->oplocku;
    struct nfs_state_table           *table     = &thread->shared->nfs4_state_table;
    struct chimera_vfs_state         *vfs_state = thread->vfs->vfs_state;
    bool                              is_v40    = (req->minorversion == 0);
    void                             *state_void;
    uint8_t                           state_type;
    struct nfs_lock_state            *lock_state;
    struct nfs_lock_owner            *lock_owner;
    struct chimera_nfs4_locku_finish *fin;
    struct nfs4_regrant              *g;
    nfsstat4                          status;

    /* RFC 7530 §16.12.3: current filehandle must be set */
    if (req->fhlen == 0) {
        res->status = NFS4ERR_NOFILEHANDLE;
        chimera_nfs4_compound_complete(req, res->status);
        return;
    }

    /* NFS4.1 current-stateid substitution (RFC 8881 §16.2.3.1.2). */
    chimera_nfs4_resolve_current_stateid(req, &args->lock_stateid);

    status = chimera_nfs4_state_acquire(req, table, &args->lock_stateid,
                                        NFS4_SLOT_TYPE_LOCK,
                                        &state_void, &state_type);
    status = nfs4_stateid_acquire_status(status, req->minorversion);
    if (status != NFS4_OK) {
        res->status = status;
        chimera_nfs4_compound_complete(req, res->status);
        return;
    }

    lock_state          = state_void;
    lock_owner          = lock_state->lock_owner;
    req->nfs_state_ref  = lock_state;
    req->nfs_state_type = NFS4_SLOT_TYPE_LOCK;

    /* A LOCK stateid's lock_state always carries a lock_owner (set at
     * nfs_lock_state_create); the deref below relies on it. */
    chimera_nfs_abort_if(!lock_owner, "lock_state without lock_owner");

    if (is_v40 && lock_owner) {
        evpl_mutex_lock(&lock_owner->lock);
        int seqid_class = nfs4_owner_seqid_classify(lock_owner->seqid,
                                                    &lock_owner->replay,
                                                    args->seqid);
        if (seqid_class == NFS4_SEQID_REPLAY) {
            res->status       = lock_owner->replay.status;
            res->lock_stateid = lock_owner->replay.stateid;
            evpl_mutex_unlock(&lock_owner->lock);
            nfs_state_table_release(table, lock_state, NFS4_SLOT_TYPE_LOCK,
                                    thread->vfs_thread);
            req->nfs_state_ref = NULL;
            chimera_nfs4_compound_complete(req, res->status);
            return;
        }
        if (seqid_class != NFS4_SEQID_NEW) {
            evpl_mutex_unlock(&lock_owner->lock);
            nfs_state_table_release(table, lock_state, NFS4_SLOT_TYPE_LOCK,
                                    thread->vfs_thread);
            req->nfs_state_ref = NULL;
            res->status        = NFS4ERR_BAD_SEQID;
            chimera_nfs4_compound_complete(req, res->status);
            return;
        }
        evpl_mutex_unlock(&lock_owner->lock);
    }

    /* RFC 7530 §9.1.4.2 / RFC 8881 §8.2.2: a stale lock-stateid seqid is
     * NFS4ERR_OLD_STATEID (and a never-issued one NFS4ERR_BAD_STATEID) on
     * every minor version; this takes precedence over the byte-range check
     * below. */
    status = nfs4_stateid_check_seqid(lock_state->seqid,
                                      args->lock_stateid.seqid);
    if (status != NFS4_OK) {
        chimera_nfs4_locku_finish_error(thread, req, table, lock_state, status);
        return;
    }

    /* RFC 7530 §16.12.4: same length rules as LOCK */
    if (args->length == 0 ||
        (args->length != UINT64_MAX && args->offset > UINT64_MAX - args->length)) {
        chimera_nfs4_locku_finish_error(thread, req, table, lock_state,
                                        NFS4ERR_INVAL);
        return;
    }

    /* A LOCK still pinned on this state is carving and regranting range_leases
     * under its pin; walking beside it could release a piece that is still
     * being confirmed.  DELAY leaves the ranges untouched; the seqid advances
     * as for every DELAY reply and the client retries with the next seqid. */
    if (!nfs_lock_state_locku_begin(lock_state)) {
        chimera_nfs4_locku_finish_error(thread, req, table, lock_state,
                                        NFS4ERR_DELAY);
        return;
    }

    fin = calloc(1, sizeof(*fin));
    chimera_nfs_abort_if(!fin, "out of memory deferring LOCKU");
    fin->thread     = thread;
    fin->req        = req;
    fin->table      = table;
    fin->lock_state = lock_state;
    chimera_vfs_release_wait_arm(&fin->wait, chimera_nfs4_locku_wait_done, fin);

    /* RFC 7530 §16.12.4 / POSIX: remove the unlocked region [u_start, u_end)
     * from every interval of this lock-owner that it overlaps, splitting an
     * interval into its left and/or right remainders as needed.  Unlocking a
     * region that holds no lock is a successful no-op (LOCKU always succeeds).
     * NFSv4 and the VFS range layer share UINT64_MAX as the to-EOF sentinel. */
    g = nfs4_range_unlock(thread->vfs_thread, vfs_state, lock_state,
                          args->offset,
                          (args->offset + args->length < args->offset)
                          ? UINT64_MAX : args->offset + args->length,
                          &fin->wait);

    if (g) {
        /* The cut left remainders that need records of their own.  The wait
         * stays armed until the old records are released, and the reply, the
         * seqid and the pin follow it; nothing here touches req after the
         * start. */
        g->done     = chimera_nfs4_locku_regrant_done;
        g->done_arg = fin;
        nfs4_regrant_start(g);
        return;
    }

    /* The compound completes in chimera_nfs4_locku_finish_run, after the
     * backend has released the bytes.  The request and its lock_state
     * reference stay with the finish; nothing here touches req after this. */
    chimera_vfs_release_wait_disarm(&fin->wait);
} /* chimera_nfs4_locku */
