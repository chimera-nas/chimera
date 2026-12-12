// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#include "common/thread.h"
#include "nfs4_procs.h"
#include "nfs4_session.h"
#include "nfs4_state.h"
#include "nfs4_callback.h"

/* RFC 7530 §16.28: RENEW refreshes the lease for the given client. Chimera
 * does enforce lease expiry (nfs4_lease.c sweeps expired leases at ~1 Hz), so
 * RENEW returns NFS4ERR_STALE_CLIENTID for an unknown client and
 * NFS4ERR_EXPIRED when the client's lease has been lost to a conflicting
 * acquirer.
 *
 * One exception: if the client holds delegations but its callback path is
 * down -- a probe or a CB_RECALL failed, or the client registered no callback
 * program (nfs4_cb_path_reported_down) -- RENEW returns NFS4ERR_CB_PATH_DOWN
 * (RFC 7530 §16.28.4) so the client knows to re-establish the callback path;
 * the server retains the delegations meanwhile. */
void
chimera_nfs4_renew(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop)
{
    struct RENEW4args   *args = &argop->oprenew;
    struct RENEW4res    *res  = &resop->oprenew;
    struct nfs4_session *session;

    session = nfs4_session_find_by_clientid(&thread->shared->nfs4_shared_clients,
                                            args->clientid);
    if (!session || !session->client_unified) {
        res->status = NFS4ERR_STALE_CLIENTID;
    } else {
        struct nfs_client *client = session->client_unified;
        nfsstat4           acc;

        /* A client record created under a Kerberos acceptor is not renewed
         * by requests under another one. */
        acc = nfs4_clientid_acceptor_status(&thread->shared->nfs4_shared_clients,
                                            args->clientid,
                                            req->acceptor_principal);
        if (acc != NFS4_OK) {
            res->status = acc;
        } else if (nfs_client_lease_cancelled(client)) {
            /* The lease was reaped, or a conflicting acquirer reclaimed the
             * courtesy client's state (RFC 7530 §16.30). */
            res->status = NFS4ERR_EXPIRED;
        } else {
            res->status = NFS4_OK;
            nfs_client_touch(client);

            if (nfs4_cb_path_reported_down(client)) {
                bool has_deleg;

                evpl_mutex_lock(&client->lock);
                has_deleg = (client->delegations != NULL);
                evpl_mutex_unlock(&client->lock);

                if (has_deleg) {
                    res->status = NFS4ERR_CB_PATH_DOWN;
                }
            }
        }
    }

    if (session) {
        nfs4_session_put_for(session, NFS4_REF_CALLER);
    }

    chimera_nfs4_compound_complete(req, res->status);
} /* chimera_nfs4_renew */
