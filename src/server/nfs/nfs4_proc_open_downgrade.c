// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

/*
 * RFC 7530 §16.19: OPEN_DOWNGRADE
 *
 * Reduces the share_access / share_deny bits on an existing open_state
 * without closing it.  Args: open_stateid, seqid, share_access, share_deny.
 * The new bits must be a subset of the current bits (downgrade only).
 *
 * 4.1+ also has OPEN_DOWNGRADE (no seqid check), Phase 0 already routes it
 * for both minors.  This proc gates the seqid check on req->minorversion.
 */

#include "common/thread.h"
#include <stdlib.h>

#include "nfs4_procs.h"
#include "nfs4_cb.h"
#include "nfs4_state.h"
#include "vfs/vfs_release.h"
#include "vfs/vfs_claim.h"

/* OPEN_DOWNGRADE replies only once the backend has the narrower share record:
 * no other node may still be refused by what the client gave up. */
struct chimera_nfs4_open_downgrade_finish {
    struct chimera_vfs_release_wait   wait;
    struct chimera_server_nfs_thread *thread;
    struct nfs_request               *req;
};

static void
chimera_nfs4_open_downgrade_finish_run(void *arg)
{
    struct chimera_nfs4_open_downgrade_finish *fin = arg;
    struct nfs_request                        *req = fin->req;

    free(fin);
    chimera_nfs4_compound_complete(req, NFS4_OK);
} /* chimera_nfs4_open_downgrade_finish_run */

static void
chimera_nfs4_open_downgrade_wait_done(void *private_data)
{
    struct chimera_nfs4_open_downgrade_finish *fin = private_data;

    nfs4_thread_run(fin->thread, chimera_nfs4_open_downgrade_finish_run, fin);
} /* chimera_nfs4_open_downgrade_wait_done */

void
chimera_nfs4_open_downgrade(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop)
{
    struct OPEN_DOWNGRADE4args                *args  = &argop->opopen_downgrade;
    struct OPEN_DOWNGRADE4res                 *res   = &resop->opopen_downgrade;
    struct nfs_state_table                    *table = &thread->shared->nfs4_state_table;
    void                                      *state_void;
    uint8_t                                    state_type;
    struct nfs_open_state                     *open_state;
    struct nfs_open_owner                     *owner;
    nfsstat4                                   status;
    bool                                       is_v40 = (req->minorversion == 0);
    struct chimera_nfs4_open_downgrade_finish *fin;

    if (req->fhlen == 0) {
        res->status = NFS4ERR_NOFILEHANDLE;
        chimera_nfs4_compound_complete(req, res->status);
        return;
    }

    /* NFS4.1 current-stateid substitution (RFC 8881 §16.2.3.1.2). */
    chimera_nfs4_resolve_current_stateid(req, &args->open_stateid);

    status = chimera_nfs4_state_acquire(req, table, &args->open_stateid,
                                        NFS4_SLOT_TYPE_OPEN,
                                        &state_void, &state_type);
    status = nfs4_stateid_acquire_status(status, req->minorversion);
    if (status != NFS4_OK) {
        res->status = status;
        chimera_nfs4_compound_complete(req, res->status);
        return;
    }

    open_state = state_void;
    owner      = open_state->owner;

    evpl_mutex_lock(&owner->lock);

    if (is_v40) {
        int seqid_class = nfs4_owner_seqid_classify(owner->seqid,
                                                    &owner->replay,
                                                    args->seqid);
        if (seqid_class == NFS4_SEQID_REPLAY) {
            res->status              = owner->replay.status;
            res->resok4.open_stateid = owner->replay.stateid;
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

        /* RFC 7530 §9.1.4.2: reject a superseded (old) or never-issued
         * stateid seqid.  Per §9.1.7 the owner seqid still advances for a
         * consuming error (e.g. OLD_STATEID) but not for BAD_STATEID. */
        status = nfs4_stateid_check_seqid(open_state->seqid,
                                          args->open_stateid.seqid);
        if (status != NFS4_OK) {
            if (nfs4_seqid_should_advance(status)) {
                owner->seqid = args->seqid;
                nfs4_replay_record(&owner->replay, args->seqid,
                                   OP_OPEN_DOWNGRADE, status, NULL);
            }
            evpl_mutex_unlock(&owner->lock);
            nfs_state_table_release(table, open_state, NFS4_SLOT_TYPE_OPEN,
                                    thread->vfs_thread);
            res->status = status;
            chimera_nfs4_compound_complete(req, res->status);
            return;
        }
    }

    if (!is_v40) {
        /* RFC 8881 §8.2.2: the same seqid rules hold on 4.1+ (without the
         * owner-seqid machinery above); a superseded stateid must not
         * downgrade the open a concurrent OPEN has since re-published. */
        status = nfs4_stateid_check_seqid(open_state->seqid,
                                          args->open_stateid.seqid);
        if (status != NFS4_OK) {
            evpl_mutex_unlock(&owner->lock);
            nfs_state_table_release(table, open_state, NFS4_SLOT_TYPE_OPEN,
                                    thread->vfs_thread);
            res->status = status;
            chimera_nfs4_compound_complete(req, res->status);
            return;
        }
    }

    /* A share-record change (the initial acquire, a coalescing OPEN's update,
     * or another downgrade's shrink) is in flight: do not race it.  The
     * retry re-executes the downgrade once the change settles; per RFC 7530
     * §9.1.7 the DELAY reply still advances the owner seqid. */
    if (open_state->share_pending) {
        if (is_v40) {
            owner->seqid = args->seqid;
            nfs4_replay_record(&owner->replay, args->seqid,
                               OP_OPEN_DOWNGRADE, NFS4ERR_DELAY, NULL);
        }
        evpl_mutex_unlock(&owner->lock);
        nfs_state_table_release(table, open_state, NFS4_SLOT_TYPE_OPEN,
                                thread->vfs_thread);
        res->status = NFS4ERR_DELAY;
        chimera_nfs4_compound_complete(req, res->status);
        return;
    }

    /* RFC 7530 §16.19.4: the new (access, deny) must be non-empty, a subset
     * of the current bits, and match the union of some subset of the OPENs in
     * effect for this owner+file -- checked jointly against the recorded event
     * set, so e.g. OPEN(WRITE,NONE)+OPEN(READ,READ) cannot be downgraded to
     * (READ,NONE) (no single OPEN, nor their union, is (READ,NONE)). */
    if (args->share_access == 0 ||
        (args->share_access & ~open_state->share_access) ||
        (args->share_deny   & ~open_state->share_deny) ||
        !nfs_open_downgrade_expressible(open_state->share_combos,
                                        args->share_access,
                                        args->share_deny)) {
        /* RFC 7530 §9.1.7: NFS4ERR_INVAL is not in the no-consume list, so
        * a failed downgrade still advances the owner seqid and caches the
        * (error) reply for replay.  Not doing so left the owner's seqid
        * stuck, turning the client's next op into a spurious BAD_SEQID. */
        if (is_v40) {
            owner->seqid = args->seqid;
            nfs4_replay_record(&owner->replay, args->seqid,
                               OP_OPEN_DOWNGRADE, NFS4ERR_INVAL, NULL);
        }
        evpl_mutex_unlock(&owner->lock);
        nfs_state_table_release(table, open_state, NFS4_SLOT_TYPE_OPEN,
                                thread->vfs_thread);
        res->status = NFS4ERR_INVAL;
        chimera_nfs4_compound_complete(req, res->status);
        return;
    }

    open_state->share_access = args->share_access;
    open_state->share_deny   = args->share_deny;
    /* The downgrade collapses the event history to the single surviving
     * (access, deny) pair (matching the model's `events` reset). */
    open_state->share_combos = nfs_open_combo_bit(args->share_access,
                                                  args->share_deny);
    open_state->seqid = nfs4_stateid_seqid_next(open_state->seqid);
    if (open_state->share_claim_held) {
        open_state->share_pending = 1;
    }

    nfs4_stateid_encode(&res->resok4.open_stateid,
                        open_state->seqid,
                        NFS4_STATEID_TYPE_OPEN,
                        open_state->shard, open_state->slot_idx,
                        open_state->generation,
                        table->epoch);

    if (is_v40) {
        owner->seqid = args->seqid;
        nfs4_replay_record(&owner->replay, args->seqid, OP_OPEN_DOWNGRADE,
                           NFS4_OK, &res->resok4.open_stateid);
    }

    evpl_mutex_unlock(&owner->lock);

    fin = calloc(1, sizeof(*fin));
    chimera_nfs_abort_if(!fin, "out of memory deferring OPEN_DOWNGRADE");
    fin->thread = thread;
    fin->req    = req;
    chimera_vfs_release_wait_arm(&fin->wait,
                                 chimera_nfs4_open_downgrade_wait_done, fin);

    /* RFC 7530 §16.19: the downgrade changes the *effective* share
     * reservation, so the cross-protocol claim that arbitrates against SMB
     * and NLM has to narrow with it -- otherwise the old, broader deny keeps
     * blocking opens this state no longer denies.  The new bits are a subset
     * of the standing ones (checked above), which is what shrink requires.
     * Done outside owner->lock: shrink pumps the claim waiters, whose
     * completions take that lock. */
    if (open_state->share_claim_held) {
        uint8_t granted = 0, denied = 0;

        if (args->share_access & OPEN4_SHARE_ACCESS_READ) {
            granted |= CHIMERA_CLAIM_R;
        }
        if (args->share_access & OPEN4_SHARE_ACCESS_WRITE) {
            granted |= CHIMERA_CLAIM_W;
        }
        if (args->share_deny & OPEN4_SHARE_DENY_READ) {
            denied |= CHIMERA_CLAIM_R;
        }
        if (args->share_deny & OPEN4_SHARE_DENY_WRITE) {
            denied |= CHIMERA_CLAIM_W;
        }

        chimera_vfs_claim_shrink_wait(open_state->share_file_state,
                                      &open_state->share_claim, granted, denied,
                                      &fin->wait);
        /* The shrunk masks are now queued on the ordered share FIFO; let a
         * coalescing OPEN run behind them. */
        evpl_mutex_lock(&owner->lock);
        open_state->share_pending = 0;
        evpl_mutex_unlock(&owner->lock);
    }

    /* Released before the wait: the queued shrink names neither the state nor
     * its claim, and a ref held across it would make a concurrent CLOSE leave
     * its release unwaited. */
    nfs_state_table_release(table, open_state, NFS4_SLOT_TYPE_OPEN,
                            thread->vfs_thread);

    res->status = NFS4_OK;
    chimera_nfs4_set_current_stateid(req, &res->resok4.open_stateid);

    if (chimera_vfs_release_wait_idle(&fin->wait)) {
        /* Nothing to wait for: answer from here, without a thread hop. */
        chimera_nfs4_open_downgrade_finish_run(fin);
        return;
    }

    /* The compound completes in chimera_nfs4_open_downgrade_finish_run;
     * nothing here touches req after this. */
    chimera_vfs_release_wait_disarm(&fin->wait);
} /* chimera_nfs4_open_downgrade */
