// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#include "nfs4_procs.h"
#include "nfs4_session.h"
#include "nfs4_drc.h"
#include "server/server.h"
#include "evpl/evpl_rpc2.h"

void
chimera_nfs4_destroy_session(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop)
{
    struct chimera_server_nfs_shared *shared = thread->shared;
    struct DESTROY_SESSION4args      *args   = &argop->opdestroy_session;
    struct DESTROY_SESSION4res       *res    = &resop->opdestroy_session;
    struct nfs4_session              *session;
    struct nfs4_session              *reclaim;
    bool                              persisted;
    bool                              associated;

    /* RFC 8881 §18.37.3: after a SEQUENCE for the same session,
     * DESTROY_SESSION must be the final operation; after a SEQUENCE for
     * another session it may sit anywhere but first; without SEQUENCE it must
     * be the sole operation. */
    if (req->seen_sequence) {
        if (req->index != req->args_compound->num_argarray - 1 &&
            req->session &&
            memcmp(req->session->nfs4_session_id, args->dsa_sessionid,
                   NFS4_SESSIONID_SIZE) == 0) {
            res->dsr_status = NFS4ERR_NOT_ONLY_OP;
            chimera_nfs4_compound_complete(req, res->dsr_status);
            return;
        }
    } else if (req->args_compound->num_argarray != 1) {
        res->dsr_status = NFS4ERR_NOT_ONLY_OP;
        chimera_nfs4_compound_complete(req, res->dsr_status);
        return;
    }

    session = nfs4_session_lookup(&shared->nfs4_shared_clients,
                                  args->dsa_sessionid);
    if (session == NULL) {
        /* A hydrate of this id that has not published the session yet would
         * rebuild it from its stored records and undo a destroy answered now.
         * Hold the client off: its retry finds the session in the table and
         * takes the checks and retirement below.  A deferred hydrate is
         * restarted here, as a SEQUENCE would, so the wait is bounded. */
        if (nfs4_drc_session_hydrate_pending(shared, args->dsa_sessionid) &&
            nfs4_drc_session_hydrate(thread, args->dsa_sessionid) ==
            NFS4_DRC_HYDRATE_INFLIGHT) {
            res->dsr_status = NFS4ERR_DELAY;
            chimera_nfs4_compound_complete(req, res->dsr_status);
            return;
        }
        /* A hydrate on another thread may have published the session after
         * the lookup above and settled before the check here.  It publishes
         * before it sets DONE or REPLY_RETRY under the hydrate lock, so a
         * fresh lookup finds it. */
        session = nfs4_session_lookup(&shared->nfs4_shared_clients,
                                      args->dsa_sessionid);
        if (session == NULL) {
            res->dsr_status = NFS4ERR_BADSESSION;
            chimera_nfs4_compound_complete(req, res->dsr_status);
            return;
        }
    }

    /* RFC 8881 §18.37.3: DESTROY_SESSION must arrive over a connection
     * associated with the session.  A client that negotiated SP4_MACH_CRED has
     * that enforced exactly: the connection's own association with this
     * session decides.  Otherwise a connection associated with any session of
     * the same client is accepted, as before, so a client can clean up a
     * sibling session over its new connection.  A connection with no
     * association with the client, or one with another client's session only,
     * is rejected with CONN_NOT_BOUND_TO_SESSION.  SP4_MACH_CRED still gates
     * the principal below. */
    {
        struct nfs4_conn_assocs *ca = nfs4_conn_assocs_get(thread, req->conn);

        associated = ca && (nfs4_assoc_find(ca, session) ||
                            (!nfs4_session_mach_cred_enforced(
                                 &shared->nfs4_shared_clients, session) &&
                             nfs4_assoc_client_bound(
                                 ca, session->nfs4_session_clientid)));
    }

    if (!associated) {
        nfs4_session_put_for(session, NFS4_REF_CALLER);
        res->dsr_status = NFS4ERR_CONN_NOT_BOUND_TO_SESSION;
        chimera_nfs4_compound_complete(req, res->dsr_status);
        return;
    }

    /* SP4_MACH_CRED: only the bound machine credential may destroy the
     * session (RFC 8881 §2.10.8.3). */
    {
        const struct nfs4_client_principal p = {
            .flavor          = req->principal_flavor,
            .uid             = req->principal_uid,
            .gid             = req->principal_gid,
            .machinename     = req->principal_machinename,
            .machinename_len = req->principal_machinename_len,
        };
        if (!nfs4_session_mach_cred_ok(&shared->nfs4_shared_clients, session,
                                       &p)) {
            nfs4_session_put_for(session, NFS4_REF_CALLER);
            res->dsr_status = NFS4ERR_WRONG_CRED;
            chimera_nfs4_compound_complete(req, res->dsr_status);
            return;
        }
    }

    persisted = session->nfs4_session_persist;
    nfs4_session_put_for(session, NFS4_REF_CALLER);

    /* Retire only: never waits for admitted work and never refuses.  This
    * compound is itself admitted on the session when it carries a SEQUENCE
    * for it, so the session normally reaches RECLAIMABLE when this request is
    * freed, and the cleanup (KV records, callback, table reference) runs
    * there.  A session with nothing admitted is cleaned up just below. */
    nfs4_destroy_session(&shared->nfs4_shared_clients, args->dsa_sessionid);

    /* Delete the session record now, before the reply, so a SEQUENCE on the
     * destroyed id cannot hydrate it back while admitted work drains.  The
     * reply entries are deleted with the rest of the cleanup. */
    if (persisted && shared->nfs4_recovery.nfs4_drc) {
        nfs4_drc_delete_session_record(thread->vfs_thread,
                                       args->dsa_sessionid);
    }

    evpl_mutex_lock(&shared->nfs4_shared_clients.nfs4_ct_lock);
    reclaim = nfs4_client_take_reclaimable_locked(&shared->nfs4_shared_clients);
    evpl_mutex_unlock(&shared->nfs4_shared_clients.nfs4_ct_lock);
    nfs4_session_reclaim_run(thread, reclaim);

    res->dsr_status = NFS4_OK;

    chimera_nfs4_compound_complete(req, NFS4_OK);
} /* chimera_nfs4_setclientid */
