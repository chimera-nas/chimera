// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#include "nfs4_procs.h"
#include "nfs4_session.h"
#include "nfs4_state.h"

void
chimera_nfs4_test_stateid(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop)
{
    struct TEST_STATEID4args  *args  = &argop->optest_stateid;
    struct TEST_STATEID4res   *res   = &resop->optest_stateid;
    struct TEST_STATEID4resok *resok = &res->tsr_resok4;
    struct nfs_state_table    *table = &thread->shared->nfs4_state_table;
    /* "All stateids are interpreted as being associated with the client for
     * the current session" (RFC 8881 §18.48.3). */
    struct nfs_client         *client = req->session ?
        req->session->client_unified : NULL;
    uint32_t                   i;

    resok->num_tsr_status_codes = args->num_ts_stateids;
    resok->tsr_status_codes     = xdr_dbuf_alloc_space(
        sizeof(nfsstat4) * args->num_ts_stateids,
        req->encoding->dbuf);

    /* ts_stateids<> is unbounded on the wire, so a large enough array does not
     * fit the remaining response buffer.  Report that as REP_TOO_BIG (RFC 8881
     * §18.48.3; NFS4ERR_RESOURCE is not a 4.1 error) rather than writing the
     * per-stateid results through a NULL pointer. */
    if (resok->tsr_status_codes == NULL) {
        resok->num_tsr_status_codes = 0;
        res->tsr_status             = NFS4ERR_REP_TOO_BIG;
        chimera_nfs4_compound_complete(req, res->tsr_status);
        return;
    }

    for (i = 0; i < args->num_ts_stateids; i++) {
        /* Each stateid gets "the status code that would be returned if that
         * stateid were to be used in normal operation" (RFC 8881 §18.48.3):
         * another client's stateid is NFS4ERR_BAD_STATEID, a superseded
         * seqid NFS4ERR_OLD_STATEID, a never-issued one NFS4ERR_BAD_STATEID.
         * NFS4ERR_STALE_STATEID is not a valid per-stateid status here
         * (§15.1.16.5); a wrong-epoch or older-generation stateid is reported
         * as NFS4ERR_BAD_STATEID. */
        resok->tsr_status_codes[i] = nfs4_stateid_acquire_status(
            nfs_state_table_test(table, &args->ts_stateids[i], client),
            req->minorversion);
    }

    res->tsr_status = NFS4_OK;

    chimera_nfs4_compound_complete(req, NFS4_OK);
} /* chimera_nfs4_test_stateid */
