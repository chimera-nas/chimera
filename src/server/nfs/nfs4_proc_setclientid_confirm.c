// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

/*
 * RFC 7530 §16.34: SETCLIENTID_CONFIRM
 *
 * Confirms the unconfirmed client record named by {clientid, verifier} that a
 * prior SETCLIENTID created.  On success the clientid becomes usable, so the
 * implicit NFSv4.0 session (how non-SEQUENCE ops resolve the client) is
 * created and bound to the connection here -- not at SETCLIENTID, so that an
 * unconfirmed clientid cannot be used.  A client reboot purges the superseded
 * record's state inside nfs4_client_setclientid_confirm.
 */

#include <string.h>

#include "nfs4_procs.h"
#include "nfs4_recovery.h"
#include "nfs4_session.h"
#include "nfs4_state.h"
#include "nfs4_callback.h"

void
chimera_nfs4_setclientid_confirm(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop)
{
    struct SETCLIENTID_CONFIRM4args  *args            = &argop->opsetclientid_confirm;
    struct chimera_server_nfs_shared *shared          = thread->shared;
    struct nfs_client                *destroy_unified = NULL;
    struct nfs4_session              *session;
    struct nfs4_client_principal      principal;
    nfsstat4                          status;

    /* RFC 7530 §16.34.5 binds the confirm to the principal that issued the
     * SETCLIENTID, so it travels into the record match. */
    principal.flavor          = req->principal_flavor;
    principal.uid             = req->principal_uid;
    principal.gid             = req->principal_gid;
    principal.machinename     = req->principal_machinename;
    principal.machinename_len = req->principal_machinename_len;
    principal.acceptor        = req->acceptor_principal;

    status = nfs4_client_setclientid_confirm(&shared->nfs4_shared_clients,
                                             args->clientid,
                                             args->setclientid_confirm,
                                             &principal,
                                             &destroy_unified);

    /* A superseded (rebooted) client's state hierarchy is torn down outside
     * the table lock. */
    if (destroy_unified) {
        nfs_client_destroy(destroy_unified,
                           &shared->nfs4_state_table,
                           thread->vfs_thread,
                           false);
    }

    if (status != NFS4_OK) {
        resop->opsetclientid_confirm.status = status;
        chimera_nfs4_compound_complete(req, status);
        return;
    }

    /* RFC 7530 §16.34.5: this is the step that modifies the recorded and
     * confirmed callback information, so apply the path the matching
     * SETCLIENTID staged.  One-shot -- a retransmitted confirm finds nothing
     * staged and leaves the path (and any channel built on it) alone. */
    nfs4_client_commit_cb_path(&shared->nfs4_shared_clients, args->clientid);

    /* The clientid is now confirmed and usable.  Ensure it has an implicit
     * (NFS4.0) session and bind it to this connection so subsequent
     * non-SEQUENCE operations resolve the client. */
    session = nfs4_session_find_by_clientid(&shared->nfs4_shared_clients,
                                            args->clientid);
    if (!session) {
        session = nfs4_create_session(&shared->nfs4_shared_clients,
                                      args->clientid, 1, 0, 0, NULL, NULL, NULL,
                                      false);
    }

    if (session) {
        struct nfs_client *uc = session->client_unified;

        /* NFSv4.0: the implicit session is the connection's current one, which
         * the compound dispatcher starts the next compound on.  A refused
         * bind (closing connection) leaves the connection without one, so the
         * next compound finds none and answers as for an unknown client. */
        (void) nfs4_conn_bind(thread, req->conn, session, NFS4_ASSOC_FORE);
        nfs4_request_set_session(req, session);
        nfs4_session_put_for(session, NFS4_REF_CALLER);

        if (uc) {
            uc->confirmed = 1;
            nfs_recovery_persist(thread->vfs_thread,
                                 &thread->shared->nfs4_recovery, uc);
            /* Whether the client failed over from another node is decided in
             * the background (nfs_recovery_check_owner). */
            nfs_recovery_check_owner(thread->vfs_thread,
                                     &thread->shared->nfs4_recovery,
                                     uc->owner_string, uc->owner_len);

            /* If the client re-registered a new callback address while holding
             * delegations (RFC 7530 §16.33), its stale channel was torn down
             * by nfs4_client_commit_cb_path above.  Rebuild a channel to the
             * new address now, on this (the client's) thread, so a subsequent
             * recall reaches the new callback server rather than being revoked
             * for want of a path. */
            if (uc->delegations) {
                nfs4_cb_ensure_probe(thread, uc, req);
            }
        }
    }

    resop->opsetclientid_confirm.status = NFS4_OK;
    chimera_nfs4_compound_complete(req, NFS4_OK);
} /* chimera_nfs4_setclientid_confirm */
