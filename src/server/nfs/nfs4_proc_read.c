// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#include "nfs4_procs.h"
#include "server/server.h"
#include "nfs4_status.h"
#include "nfs4_session.h"
#include "nfs4_state.h"
#include "vfs/vfs_procs.h"
#include "vfs/vfs_release.h"
#include <sys/stat.h>
#ifdef _WIN32
#include "common/platform.h"
#endif /* ifdef _WIN32 */

static void
chimera_nfs4_read_complete(
    enum chimera_vfs_error    error_code,
    uint32_t                  count,
    uint32_t                  eof,
    struct evpl_iovec        *iov,
    int                       niov,
    struct chimera_vfs_attrs *attr,
    void                     *private_data)
{
    struct nfs_request *req = private_data;
    struct READ4res    *res = &req->res_compound.resarray[req->index].opread;

    if (error_code == CHIMERA_VFS_OK) {
        res->status             = NFS4_OK;
        res->resok4.eof         = eof;
        res->resok4.data.length = count;
        res->resok4.data.iov    = iov;
        res->resok4.data.niov   = niov;
    } else {
        res->status = chimera_nfs4_errno_to_nfsstat4(error_code);
        evpl_iovecs_release(req->thread->evpl, iov, niov);
    }

    if (req->nfs_state_ref) {
        nfs_state_table_release(&req->thread->shared->nfs4_state_table,
                                req->nfs_state_ref, req->nfs_state_type,
                                req->thread->vfs_thread);
        req->nfs_state_ref = NULL;
    } else if (req->handle) {
        /* Anonymous stateid: release the on-the-fly handle we opened. */
        chimera_vfs_release(req->thread->vfs_thread, req->handle);
        req->handle = NULL;
    }

    chimera_nfs4_compound_complete(req, res->status);

} /* chimera_nfs4_read_complete */

static void
chimera_nfs4_read_open_callback(
    enum chimera_vfs_error          error_code,
    struct chimera_vfs_open_handle *handle,
    void                           *private_data)
{
    struct nfs_request *req  = private_data;
    struct READ4args   *args = &req->args_compound->argarray[req->index].opread;
    struct READ4res    *res  = &req->res_compound.resarray[req->index].opread;
    struct evpl_iovec  *iov;

    if (error_code != CHIMERA_VFS_OK) {
        res->status = chimera_nfs4_errno_to_nfsstat4(error_code);
        chimera_nfs4_compound_complete(req, res->status);
        return;
    }

    req->handle = handle;

    iov = xdr_dbuf_alloc_space(sizeof(*iov) * 256, req->encoding->dbuf);
    chimera_nfs_abort_if(iov == NULL, "Failed to allocate space");

    if (req->io_owner_valid) {
        /* A delegation-authorized read: present the delegation holder's own
        * claim actor (same protocol/client/fh as the cache claim created at
        * OPEN) so the VFS I/O path recognises the reader as the delegation
        * holder and does not recall the client's own delegation.  Other
        * (anonymous-stateid / pNFS-DS) on-the-fly reads keep the implicit
        * claim so they still recall *other* clients' conflicting claims. */
        struct chimera_claim_actor io_owner = {
            .owner          = {
                .proto      = CHIMERA_CLAIM_PROTO_NFSV4,
                .client_key = req->io_owner_client_id,
                .owner_lo   = handle->fh_hash,
                .owner_hi   = 0,
            },
        };

        chimera_vfs_read_owned(req->thread->vfs_thread, &req->cred,
                               handle,
                               args->offset,
                               args->count,
                               iov,
                               256,
                               0,
                               &io_owner,
                               chimera_nfs4_read_complete,
                               req);
        return;
    }

    chimera_vfs_read(req->thread->vfs_thread, &req->cred,
                     handle,
                     args->offset,
                     args->count,
                     iov,
                     256,
                     0,
                     chimera_nfs4_read_complete,
                     req);
} /* chimera_nfs4_read_open_callback */

static void
chimera_nfs4_read_special_resume(
    struct nfs_request *req,
    nfsstat4            status)
{
    struct READ4res *res = &req->res_compound.resarray[req->index].opread;

    if (status != NFS4_OK) {
        res->status = status;
        chimera_nfs4_compound_complete(req, res->status);
        return;
    }
    chimera_vfs_open_fh(req->thread->vfs_thread, &req->cred,
                        req->fh,
                        req->fhlen,
                        CHIMERA_VFS_OPEN_INFERRED |
                        CHIMERA_VFS_OPEN_READ_ONLY |
                        CHIMERA_VFS_OPEN_NOFOLLOW |
                        CHIMERA_VFS_OPEN_REGULAR_ONLY,
                        chimera_nfs4_read_open_callback,
                        req);
} /* chimera_nfs4_read_special_resume */

void
chimera_nfs4_read(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop)
{
    struct READ4args               *args  = &argop->opread;
    struct READ4res                *res   = &resop->opread;
    struct nfs_state_table         *table = &thread->shared->nfs4_state_table;
    void                           *state_void;
    uint8_t                         state_type;
    struct chimera_vfs_open_handle *state_handle;
    struct nfs_open_state          *open_state;
    struct nfs_lock_state          *lock_state;
    uint32_t                        current_seqid;
    nfsstat4                        status;

    req->nfs_state_ref      = NULL;
    req->handle             = NULL;
    req->io_owner_valid     = false;
    req->io_owner_client_id = 0;

    /* RFC 7530 §9.6.2: READ is refused with NFS4ERR_GRACE while the
     * server-reboot grace window is open, because a byte-range lock that
     * would conflict with it may not have been reclaimed yet.  A session
     * backend's locks are advisory, so there READ is served. */
    status = chimera_nfs4_grace_check(req, NULL, NFS_RECOVERY_OP_IO, false);
    if (status != NFS4_OK) {
        res->status = status;
        chimera_nfs4_compound_complete(req, status);
        return;
    }

    /*
     * NFS4.1 current-stateid substitution (RFC 8881 §16.2.3.1.2).
     */
    chimera_nfs4_resolve_current_stateid(req, &args->stateid);

    /*
     * RFC 7530 9.1.4.3 / RFC 8881 8.2.3 require READ to honor special
     * stateids.  Open the current FH on the fly
     * instead of consulting the state table.
     */
    /* A pNFS data server serves READ by file handle without consulting its
     * (empty) state table; the MDS authorizes the I/O via the layout. */
    if (nfs4_stateid_is_special(&args->stateid) ||
        chimera_server_config_get_nfs_data_server(thread->shared->config)) {
        if (req->fhlen == 0) {
            res->status = NFS4ERR_NOFILEHANDLE;
            chimera_nfs4_compound_complete(req, res->status);
            return;
        }

        /* RFC 7530 §9.1.4.3 / RFC 8881 §9.7: special-stateid READ against
         * a deny-READ share reservation held by ANY owner of ANY client is
         * NFS4ERR_LOCKED.  Honoring the all-ones READ-bypass stateid is a
         * MAY (RFC 8881 §8.2.3) chimera does not exercise: the unified VFS
         * lease machinery enforces deny modes below this layer anyway, so
         * the bypass is treated as anonymous and gets the RFC errno here. */
        if (!chimera_server_config_get_nfs_data_server(
                thread->shared->config)) {
            nfs4_clients_check_io_share_test(req, req->fh, req->fhlen, OPEN4_SHARE_ACCESS_READ,
                                             chimera_nfs4_read_special_resume,
                                             NULL);
            return;
        }

        chimera_vfs_open_fh(thread->vfs_thread, &req->cred,
                            req->fh,
                            req->fhlen,
                            CHIMERA_VFS_OPEN_INFERRED |
                            CHIMERA_VFS_OPEN_READ_ONLY |
                            CHIMERA_VFS_OPEN_NOFOLLOW |
                            CHIMERA_VFS_OPEN_REGULAR_ONLY,
                            chimera_nfs4_read_open_callback,
                            req);
        return;
    }

    status = chimera_nfs4_state_acquire(req, table, &args->stateid, 0,
                                        &state_void, &state_type);
    status = nfs4_stateid_acquire_status(status, req->minorversion);
    if (status != NFS4_OK) {
        res->status = status;
        chimera_nfs4_compound_complete(req, res->status);
        return;
    }

    status = nfs_state_check_client(
        state_void, state_type,
        req->session ? req->session->client_unified : NULL);
    if (status != NFS4_OK) {
        nfs_state_table_release(table, state_void, state_type,
                                thread->vfs_thread);
        res->status = status;
        chimera_nfs4_compound_complete(req, res->status);
        return;
    }

    /* A delegation stateid authorizes the READ but carries no open handle
     * (only open/lock states do).  Drop the ref and open the current FH on
     * the fly, as for the anonymous stateid. */
    if (state_type == NFS4_SLOT_TYPE_DELEG) {
        struct nfs_delegation *deleg = state_void;

        if (req->fhlen == 0) {
            status = NFS4ERR_NOFILEHANDLE;
        } else {
            /* A delegation on another file designates no state for this
             * one; either delegation type grants the read. */
            status = nfs_delegation_check_io_for_fh(deleg, req->fh,
                                                    req->fhlen,
                                                    OPEN4_SHARE_ACCESS_READ);
        }
        if (status == NFS4_OK) {
            /* This read is the delegation holder's own: carry the holder as
             * the claim actor on the on-the-fly read so it does not recall
             * the client's own delegation.  The holder is the delegation's
             * client, which a 4.0 compound (no session) names through the
             * stateid alone. */
            req->io_owner_valid     = true;
            req->io_owner_client_id = deleg->client->client_id;
        }
        nfs_state_table_release(table, state_void, state_type,
                                thread->vfs_thread);
        if (status != NFS4_OK) {
            res->status = status;
            chimera_nfs4_compound_complete(req, res->status);
            return;
        }
        chimera_vfs_open_fh(thread->vfs_thread, &req->cred,
                            req->fh,
                            req->fhlen,
                            CHIMERA_VFS_OPEN_INFERRED |
                            CHIMERA_VFS_OPEN_READ_ONLY |
                            CHIMERA_VFS_OPEN_NOFOLLOW |
                            CHIMERA_VFS_OPEN_REGULAR_ONLY,
                            chimera_nfs4_read_open_callback,
                            req);
        return;
    }

    /* Only open and lock stateids carry an open handle here (delegations
     * were handled above).  A layout stateid names layout state, not an
     * open, so it designates no state usable for I/O to this server; data
     * servers are given the anonymous stateid (nfs4_pnfs.c). */
    if (state_type != NFS4_SLOT_TYPE_OPEN && state_type != NFS4_SLOT_TYPE_LOCK) {
        nfs_state_table_release(table, state_void, state_type,
                                thread->vfs_thread);
        res->status = NFS4ERR_BAD_STATEID;
        chimera_nfs4_compound_complete(req, res->status);
        return;
    }

    if (state_type == NFS4_SLOT_TYPE_OPEN) {
        open_state    = state_void;
        current_seqid = open_state->seqid;
    } else {
        lock_state    = state_void;
        open_state    = lock_state->open_state;
        current_seqid = lock_state->seqid;
    }
    state_handle = nfs_state_io_handle(state_void, state_type, OPEN4_SHARE_ACCESS_READ);

    /* RFC 7530 §9.1.4.2: a superseded or never-issued open/lock stateid seqid
     * is refused.  Gated on 4.0: RFC 8881 §8.2.2 lets a 4.1+ client send a
     * zero seqid to mean "the most current", which is the common choice for
     * READ/WRITE, and does not require it to track every server-side OPEN
     * upgrade's seqid for I/O it issues through a cached stateid.  The
     * stateid-modifying ops (LOCK/LOCKU/OPEN_DOWNGRADE) do enforce it
     * on every minor version. */
    if (req->minorversion == 0) {
        status = nfs4_stateid_check_seqid(current_seqid, args->stateid.seqid);
        if (status != NFS4_OK) {
            nfs_state_table_release(table, state_void, state_type,
                                    thread->vfs_thread);
            res->status = status;
            chimera_nfs4_compound_complete(req, res->status);
            return;
        }
    }

    /* RFC 7530 §9.1.4 / RFC 8881 §9.1.2: I/O through an open (or lock) stateid
     * is limited to the associated open's granted access mode; a READ needs
     * OPEN4_SHARE_ACCESS_READ (WRITE enforces the symmetric check). */
    if ((open_state->share_access & OPEN4_SHARE_ACCESS_READ) == 0) {
        nfs_state_table_release(table, state_void, state_type,
                                thread->vfs_thread);
        res->status = NFS4ERR_OPENMODE;
        chimera_nfs4_compound_complete(req, res->status);
        return;
    }

    status = nfs_open_state_check_io_denied(open_state,
                                            OPEN4_SHARE_ACCESS_READ);
    if (status != NFS4_OK) {
        nfs_state_table_release(table, state_void, state_type,
                                thread->vfs_thread);
        res->status = status;
        chimera_nfs4_compound_complete(req, res->status);
        return;
    }

    if (!nfs_open_state_check_principal(open_state,
                                        req->principal_flavor,
                                        req->principal_machinename,
                                        req->principal_machinename_len)) {
        nfs_state_table_release(table, state_void, state_type,
                                thread->vfs_thread);
        res->status = NFS4ERR_ACCESS;
        chimera_nfs4_compound_complete(req, res->status);
        return;
    }

    req->nfs_state_ref  = state_void;
    req->nfs_state_type = state_type;

    struct chimera_claim_actor io_owner = {
        .owner          = {
            .proto      = CHIMERA_CLAIM_PROTO_NFSV4,
            .client_key = open_state->owner->client->client_id,
            .owner_lo   = state_handle->fh_hash,
            .owner_hi   = 0,
        },
    };
    struct evpl_iovec         *iov = xdr_dbuf_alloc_space(sizeof(*iov) * 256,
                                                          req->encoding->dbuf);
    chimera_nfs_abort_if(iov == NULL, "Failed to allocate space");

    chimera_vfs_read_owned(thread->vfs_thread, &req->cred,
                           state_handle,
                           args->offset,
                           args->count,
                           iov,
                           256,
                           0,
                           &io_owner,
                           chimera_nfs4_read_complete,
                           req);
} /* chimera_nfs4_read */
