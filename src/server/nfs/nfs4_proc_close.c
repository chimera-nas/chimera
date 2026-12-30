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

/* CLOSE replies only once the backend has answered the releases it made: the
 * reply tells the client that the share reservation and the locks are gone,
 * and no other node may still be refused by them.  Where another request still
 * uses the open or one of its lock states, the releases are made when it lets
 * go, and the reply follows them.  The wait may then end on that request's
 * thread; the reply is still sent from this one. */
struct chimera_nfs4_close_finish {
    struct chimera_vfs_release_wait   wait;
    struct chimera_server_nfs_thread *thread;
    struct nfs_request               *req;
};

static void
chimera_nfs4_close_finish_run(void *arg)
{
    struct chimera_nfs4_close_finish *fin = arg;
    struct nfs_request               *req = fin->req;

    free(fin);
    chimera_nfs4_compound_complete(req, NFS4_OK);
} /* chimera_nfs4_close_finish_run */

static void
chimera_nfs4_close_wait_done(void *private_data)
{
    struct chimera_nfs4_close_finish *fin = private_data;

    nfs4_thread_run(fin->thread, chimera_nfs4_close_finish_run, fin);
} /* chimera_nfs4_close_wait_done */

void
chimera_nfs4_close(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop)
{
    struct CLOSE4args                *args   = &argop->opclose;
    struct CLOSE4res                 *res    = &resop->opclose;
    struct nfs_state_table           *table  = &thread->shared->nfs4_state_table;
    bool                              is_v40 = (req->minorversion == 0);
    struct chimera_nfs4_close_finish *fin;
    void                             *state_void;
    uint8_t                           state_type;
    nfsstat4                          status;

    if (req->fhlen == 0) {
        res->status = NFS4ERR_NOFILEHANDLE;
        chimera_nfs4_compound_complete(req, res->status);
        return;
    }

    /* NFS4.1 current-stateid substitution (RFC 8881 §16.2.3.1.2). */
    chimera_nfs4_resolve_current_stateid(req, &args->open_stateid);

    status = chimera_nfs4_state_acquire(req, table,
                                        &args->open_stateid,
                                        NFS4_SLOT_TYPE_OPEN,
                                        &state_void,
                                        &state_type);
    status = nfs4_stateid_acquire_status(status, req->minorversion);

    if (status != NFS4_OK) {
        struct nfs4_replay_cache replay;
        struct nfs_state_scope   scope = chimera_nfs4_request_scope(req);

        if (is_v40 &&
            nfs_state_table_lookup_replay(table, &scope, &args->open_stateid,
                                          OP_CLOSE, args->seqid,
                                          &replay) == NFS4_OK) {
            res->status       = replay.status;
            res->open_stateid = replay.stateid;
            chimera_nfs4_compound_complete(req, res->status);
            return;
        }

        res->status = status;
        chimera_nfs4_compound_complete(req, res->status);
        return;
    }

    struct nfs_open_state *open_state = state_void;
    struct nfs_open_owner *owner      = open_state->owner;

    if (is_v40 && owner) {
        evpl_mutex_lock(&owner->lock);

        int seqid_class = nfs4_owner_seqid_classify(owner->seqid,
                                                    &owner->replay,
                                                    args->seqid);

        if (seqid_class == NFS4_SEQID_REPLAY) {
            /* RFC 7530 §9.1.7: return cached reply.  Replay does NOT
             * destroy the state -- the original CLOSE already did that
             * (or, if it didn't, our re-execution would have side
             * effects we must avoid). */
            res->status       = owner->replay.status;
            res->open_stateid = owner->replay.stateid;
            evpl_mutex_unlock(&owner->lock);
            nfs_state_table_release(table, open_state, NFS4_SLOT_TYPE_OPEN,
                                    thread->vfs_thread);
            chimera_nfs4_compound_complete(req, res->status);
            return;
        }

        if (seqid_class != NFS4_SEQID_NEW) {
            evpl_mutex_unlock(&owner->lock);
            nfs_state_table_release(table, open_state, NFS4_SLOT_TYPE_OPEN,
                                    thread->vfs_thread);
            res->status = NFS4ERR_BAD_SEQID;
            chimera_nfs4_compound_complete(req, res->status);
            return;
        }

        /* RFC 7530 9.1.4.2: reject a superseded (old) or never-issued
         * stateid seqid.  Per 9.1.7 the owner seqid still advances for a
         * consuming error (OLD_STATEID) but not for BAD_STATEID, so the
         * owner's next request carries seqid+1 as the client expects. */
        status = nfs4_stateid_check_seqid(open_state->seqid,
                                          args->open_stateid.seqid);
        if (status != NFS4_OK) {
            if (nfs4_seqid_should_advance(status)) {
                owner->seqid = args->seqid;
                nfs4_replay_record(&owner->replay, args->seqid, OP_CLOSE,
                                   status, NULL);
            }
            evpl_mutex_unlock(&owner->lock);
            nfs_state_table_release(table, open_state, NFS4_SLOT_TYPE_OPEN,
                                    thread->vfs_thread);
            res->status = status;
            chimera_nfs4_compound_complete(req, res->status);
            return;
        }

        evpl_mutex_unlock(&owner->lock);
    }

    if (!is_v40) {
        /* RFC 8881 8.2.2: a 4.1+ CLOSE presenting a seqid a concurrent OPEN
         * has since superseded is refused, not honored -- honoring it
         * destroys an open the client is still using and strands its locks.
         * The 4.0 owner-seqid machinery above is not engaged here, so there
         * is no owner lock to drop (unlike OPEN_DOWNGRADE). */
        status = nfs4_stateid_check_seqid(open_state->seqid,
                                          args->open_stateid.seqid);
        if (status != NFS4_OK) {
            nfs_state_table_release(table, open_state, NFS4_SLOT_TYPE_OPEN,
                                    thread->vfs_thread);
            res->status = status;
            chimera_nfs4_compound_complete(req, res->status);
            return;
        }
    }

    /* Bump stateid.seqid per RFC 7530 §16.2.4, then encode the returned
     * stateid before destroying.  Destroy cascades through any lock_states
     * rooted on this open. */
    open_state->seqid = nfs4_stateid_seqid_next(open_state->seqid);

    nfs4_stateid_encode(&res->open_stateid, open_state->seqid,
                        NFS4_STATEID_TYPE_OPEN,
                        open_state->shard, open_state->slot_idx,
                        open_state->generation, table->epoch);

    /* Record reply BEFORE destroying the state -- after destroy, the owner
     * may also be torn down by client teardown.  In practice the owner
     * persists until DESTROY_CLIENTID / expiry, so recording here keeps
     * the cached stateid available for any retransmit. */
    if (is_v40 && owner) {
        evpl_mutex_lock(&owner->lock);
        owner->seqid = args->seqid;
        nfs4_replay_record(&owner->replay, args->seqid, OP_CLOSE,
                           NFS4_OK, &res->open_stateid);
        evpl_mutex_unlock(&owner->lock);
    }

    fin = calloc(1, sizeof(*fin));
    chimera_nfs_abort_if(!fin, "out of memory deferring CLOSE");
    fin->thread = thread;
    fin->req    = req;
    chimera_vfs_release_wait_arm(&fin->wait, chimera_nfs4_close_wait_done, fin);

    /* Destroy while we still hold the acquire-ref, then drop the ref.  The
     * acquire-ref pins the state across destroy so it cannot be freed under
     * us; destroy unhashes it (no new acquire can find it) and marks it
     * destroyed.  Dropping the acquire-ref last performs final cleanup -- or,
     * if a concurrent READ/WRITE still holds an acquire-ref, cleanup runs when
     * that last ref is released, and CLOSE is answered after it.  Releasing
     * before destroy would leave the state findable with destroyed=0, letting
     * a racing destroyer (e.g. a retransmitted CLOSE on another nconnect
     * connection, or lease teardown) free it before we dereference open_state
     * below. */
    nfs_open_state_close(open_state, table, thread->vfs_thread, &fin->wait);

    /* RFC 8881 §16.2.3.1.2: CLOSE destroys the open state, so the COMPOUND's
     * current stateid must not continue to name it.  Invalidate it -- a
     * following op that uses the current stateid then fails with
     * NFS4ERR_BAD_STATEID instead of resolving to destroyed state. */
    chimera_nfs4_clear_current_stateid(req);

    res->status = NFS4_OK;

    if (chimera_vfs_release_wait_idle(&fin->wait)) {
        /* Nothing to wait for: answer from here, without a thread hop. */
        chimera_nfs4_close_finish_run(fin);
        return;
    }

    /* The compound completes in chimera_nfs4_close_finish_run;
     * nothing here touches req after this. */
    chimera_vfs_release_wait_disarm(&fin->wait);
} /* chimera_nfs4_close */
