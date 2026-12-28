// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#include "nfs4_procs.h"
#include "nfs4_session.h"
#include "nfs4_state.h"
#include "nfs4_callback.h"
#include "nfs4_drc.h"
#include "evpl/evpl_rpc2.h"

/*
 * BIND_CONN_TO_SESSION (RFC 8881 §18.34 / §2.10.3.1).  Associates the
 * connection this request arrived on with an existing session, in the fore
 * channel, the back channel, or both.
 *
 * The fore-channel association is normally implicit: SEQUENCE already
 * associates its connection (under SP4_NONE; see nfs4_proc_sequence.c), so a
 * client doing nconnect-style trunking never needs this op for the fore
 * channel.  The reason this op matters is the *back* channel: delegation
 * recalls go over the session's most recently bound back channel (the
 * connection that carried CREATE_SESSION with
 * CREATE_SESSION4_FLAG_CONN_BACK_CHAN or a later bind here), falling back to
 * an older one when it closes.  When none is left, a client re-establishes
 * callbacks by binding the back channel to a surviving connection here -- the
 * same recall re-drive that CREATE_SESSION performs (see
 * nfs4_proc_create_session.c).
 *
 * The op carries no cb_program / sec_parms of its own.  A back-direction bind
 * gives the client's callback path the program and credentials the session
 * already has (from CREATE_SESSION or BACKCHANNEL_CTL), which differ from the
 * path's when the session was created without a backchannel, and repoints the
 * transport.
 *
 * Chimera multiplexes both channels over a single TCP connection, so binding
 * either direction makes both available at no extra cost; the _OR_BOTH
 * variants are therefore honored as "both" on a connection not yet associated
 * with the session (matching Linux nfsd).
 *
 * On a connection already associated with the session the op changes nothing
 * unless the request demands a different set of channels, which is
 * NFS4ERR_INVAL (RFC 8881 Section 18.34.3); see nfs4_assoc_dir_for_bind.
 */
void
chimera_nfs4_bind_conn_to_session(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop)
{
    struct BIND_CONN_TO_SESSION4args *args = &argop->opbind_conn_to_session;
    struct BIND_CONN_TO_SESSION4res  *res  = &resop->opbind_conn_to_session;
    struct nfs4_session              *session;
    enum nfs4_assoc_dir               cur, dir;
    enum nfs4_assoc_bind_result       bind_rc;
    bool                              bind_back;
    channel_dir_from_server4          reply_dir;

    /* BIND_CONN_TO_SESSION MUST be the only operation in the COMPOUND
     * (RFC 8881 §18.34.3, §15.1.3.3).  The rule is unconditional, so a
     * SEQUENCE-prefixed compound is rejected too -- SEQUENCE itself already
     * makes num_argarray > 1. */
    if (req->args_compound->num_argarray != 1) {
        res->bctsr_status = NFS4ERR_NOT_ONLY_OP;
        chimera_nfs4_compound_complete(req, NFS4ERR_NOT_ONLY_OP);
        return;
    }

    session = nfs4_session_lookup(&thread->shared->nfs4_shared_clients,
                                  args->bctsa_sessid);
    if (!session) {
        /* Lazily reconstruct a failed-over client's session from the shared KV
         * store (NFS4ERR_DELAY = retry shortly); see nfs4_proc_sequence.c. */
        nfsstat4 hs = (nfs4_drc_session_hydrate(thread, args->bctsa_sessid) ==
                       NFS4_DRC_HYDRATE_INFLIGHT) ? NFS4ERR_DELAY
                                                  : NFS4ERR_BADSESSION;
        res->bctsr_status = hs;
        chimera_nfs4_compound_complete(req, hs);
        return;
    }

    /* Admit before touching the session: a retired session answers BADSESSION
     * (a late BIND), a hydrating one DELAY, and while this request is admitted
     * the session cannot be reclaimed, so its cleanup runs when this request is
     * freed, after the backchannel fields are written below, and reads the
     * owner this thread recorded. */
    {
        nfsstat4 as = nfs4_request_admit(req, session);

        if (as != NFS4_OK) {
            if (as == NFS4ERR_DELAY) {
                nfs4_drc_session_hydrate_resume(thread, args->bctsa_sessid);
            }
            nfs4_session_put_for(session, NFS4_REF_CALLER);
            res->bctsr_status = as;
            chimera_nfs4_compound_complete(req, as);
            return;
        }
    }

    /* Only a request under the acceptor of the session's client may bind a
     * connection to the session; and SP4_MACH_CRED: only the bound machine
     * credential may (RFC 8881 §2.10.8.3). */
    {
        const struct nfs4_client_principal p = {
            .flavor          = req->principal_flavor,
            .uid             = req->principal_uid,
            .gid             = req->principal_gid,
            .machinename     = req->principal_machinename,
            .machinename_len = req->principal_machinename_len,
            .acceptor        = req->acceptor_principal,
        };
        if (!nfs4_session_may_manage(session, req->acceptor_principal) ||
            !nfs4_session_mach_cred_ok(&thread->shared->nfs4_shared_clients,
                                       session, &p)) {
            nfs4_session_put_for(session, NFS4_REF_CALLER);
            res->bctsr_status = NFS4ERR_WRONG_CRED;
            chimera_nfs4_compound_complete(req, NFS4ERR_WRONG_CRED);
            return;
        }
    }

    /* The direction to bind: on a fresh connection the one asked (the _OR_BOTH
     * variants as both), on one already associated with the session the
     * association as it is, or both for FORE_OR_BOTH.  A request that demands
     * a change to the connection's channels, or an unknown direction, is
     * refused here, before anything is bound, the back channel is moved or a
     * recall is sent again.  The reply gives the channels the connection is
     * associated with once bound. */
    cur = nfs4_conn_assoc_dir(thread, req->conn, session);
    dir = nfs4_assoc_dir_for_bind(cur, args->bctsa_dir);

    if (dir == NFS4_ASSOC_DIR_INVALID) {
        nfs4_session_put_for(session, NFS4_REF_CALLER);
        res->bctsr_status = NFS4ERR_INVAL;
        chimera_nfs4_compound_complete(req, NFS4ERR_INVAL);
        return;
    }

    switch ((enum nfs4_assoc_dir) (cur | dir)) {
        case NFS4_ASSOC_FORE:
            reply_dir = CDFS4_FORE;
            break;
        case NFS4_ASSOC_BACK:
            reply_dir = CDFS4_BACK;
            break;
        default:
            reply_dir = CDFS4_BOTH;
            break;
    } /* switch */
    bind_back = (dir & NFS4_ASSOC_BACK) != 0;

    /* Associate the connection (idempotent; a new direction widens the
     * association).  This holds a ref before we drop the lookup ref below,
     * mirroring SEQUENCE.  A retired session or a closing connection links
     * nothing and is answered here, before the callback state is touched. */
    bind_rc = nfs4_conn_bind(thread, req->conn, session, dir);

    if (bind_rc != NFS4_ASSOC_BIND_OK) {
        nfsstat4 bs = nfs4_assoc_bind_status(bind_rc);

        nfs4_session_put_for(session, NFS4_REF_CALLER);
        res->bctsr_status = bs;
        chimera_nfs4_compound_complete(req, bs);
        return;
    }

    if (bind_back) {
        /* The association just bound carries the back channel; callbacks
         * select the session's most recently bound one at send time.  Re-drive
         * any delegation recall that was stuck with no live backchannel (RFC
         * 8881 §20.4.1; the same path CREATE_SESSION uses for DSESS9003).
         * Record the backchannel's minor version and the session's program and
         * callback security on the client. */
        nfs4_client_note_backchannel(&thread->shared->nfs4_shared_clients,
                                     session, req->minorversion);
        /* The rebind rebuilds the channel on req->session, which the
         * dispatcher took from the connection's binding when this COMPOUND
         * arrived: none on a fresh connection, or another session.  Point it
         * at the session just bound, as SEQUENCE does. */
        nfs4_request_set_session(req, session);
        nfs4_cb_resend_recalls_on_rebind(thread, session->client_unified, req);
    }

    /* Drop the +1 from nfs4_session_lookup; the request's own ref keeps the
     * session alive for the rest of this compound. */
    nfs4_session_put_for(session, NFS4_REF_CALLER);

    res->bctsr_status = NFS4_OK;
    memcpy(res->bctsr_resok4.bctsr_sessid, session->nfs4_session_id,
           NFS4_SESSIONID_SIZE);
    res->bctsr_resok4.bctsr_dir = reply_dir;
    /* We never run an RDMA backchannel; honestly decline RDMA mode. */
    res->bctsr_resok4.bctsr_use_conn_in_rdma_mode = false;

    chimera_nfs4_compound_complete(req, NFS4_OK);
} /* chimera_nfs4_bind_conn_to_session */
