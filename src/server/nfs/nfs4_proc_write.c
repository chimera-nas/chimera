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
#include "evpl/evpl.h"
#include <sys/stat.h>
#ifdef _WIN32
#include "common/platform.h"
#endif /* ifdef _WIN32 */

static inline int
chimera_nfs4_write_stateid_is_special(const struct stateid4 *sid)
{
    return nfs4_stateid_is_special(sid);
} /* chimera_nfs4_write_stateid_is_special */

static void
chimera_nfs4_write_complete(
    enum chimera_vfs_error    error_code,
    uint32_t                  length,
    uint32_t                  sync,
    struct chimera_vfs_attrs *pre_attr,
    struct chimera_vfs_attrs *post_attr,
    void                     *private_data)
{
    struct nfs_request *req  = private_data;
    struct WRITE4args  *args = req->args_write4;
    struct WRITE4res   *res  = &req->res_compound.resarray[req->index].opwrite;

    /* Release write iovecs here on the server thread, not in VFS backend.
     * The iovecs were allocated on this thread and must be released here
     * to avoid cross-thread access to non-atomic refcounts.
     */
    evpl_iovecs_release(req->thread->evpl, args->data.iov, args->data.niov);

    if (error_code == CHIMERA_VFS_OK) {
        res->status       = NFS4_OK;
        res->resok4.count = length;
        /* Achieved durability (UNSTABLE/DATA_SYNC/FILE_SYNC = 0/1/2 match the
         * stable_how4 enum); the backend may make data durable but defer
         * metadata, reporting DATA_SYNC4. */
        res->resok4.committed = sync;

        memcpy(res->resok4.writeverf,
               &req->thread->shared->nfs_verifier,
               sizeof(res->resok4.writeverf));
    } else {
        res->status = chimera_nfs4_errno_to_nfsstat4(error_code);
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
} /* chimera_nfs4_write_complete */

static void
chimera_nfs4_write_open_callback(
    enum chimera_vfs_error          error_code,
    struct chimera_vfs_open_handle *handle,
    void                           *private_data)
{
    struct nfs_request *req  = private_data;
    struct WRITE4args  *args = &req->args_compound->argarray[req->index].opwrite;
    struct WRITE4res   *res  = &req->res_compound.resarray[req->index].opwrite;

    if (error_code != CHIMERA_VFS_OK) {
        res->status = chimera_nfs4_errno_to_nfsstat4(error_code);
        evpl_iovecs_release(req->thread->evpl, args->data.iov, args->data.niov);
        chimera_nfs4_compound_complete(req, res->status);
        return;
    }

    req->handle      = handle;
    req->args_write4 = args;

    if (req->io_owner_valid) {
        /* A delegation-authorized write: present the delegation holder's own
         * claim actor (same protocol/client/fh as the cache claim created at
         * OPEN) so the VFS I/O path recognises the writer as the delegation
         * holder and does not recall the client's own delegation.  Other
         * (anonymous-stateid / pNFS-DS) on-the-fly writes keep the implicit
         * claim so they still recall *other* clients' conflicting claims. */
        struct chimera_claim_actor io_owner = {
            .owner          = {
                .proto      = CHIMERA_CLAIM_PROTO_NFSV4,
                .client_key = req->io_owner_client_id,
                .owner_lo   = handle->fh_hash,
                .owner_hi   = 0,
            },
        };

        chimera_vfs_write_owned(req->thread->vfs_thread, &req->cred,
                                handle,
                                args->offset,
                                args->data.length,
                                args->stable,       /* 3-level requested stability */
                                0,
                                0,
                                args->data.iov,
                                args->data.niov,
                                &io_owner,
                                chimera_nfs4_write_complete,
                                req);
        return;
    }

    chimera_vfs_write(req->thread->vfs_thread, &req->cred,
                      handle,
                      args->offset,
                      args->data.length,
                      args->stable,               /* 3-level requested stability */
                      0,
                      0,
                      args->data.iov,
                      args->data.niov,
                      chimera_nfs4_write_complete,
                      req);
} /* chimera_nfs4_write_open_callback */

static void
chimera_nfs4_write_special_resume(
    struct nfs_request *req,
    nfsstat4            status)
{
    struct WRITE4res *res = &req->res_compound.resarray[req->index].opwrite;

    if (status != NFS4_OK) {
        struct WRITE4args *args = &req->args_compound->argarray[req->index].opwrite;

        res->status = status;
        evpl_iovecs_release(req->thread->evpl, args->data.iov, args->data.niov);
        chimera_nfs4_compound_complete(req, res->status);
        return;
    }
    chimera_vfs_open_fh(req->thread->vfs_thread, &req->cred,
                        req->fh,
                        req->fhlen,
                        CHIMERA_VFS_OPEN_INFERRED |
                        CHIMERA_VFS_OPEN_NOFOLLOW |
                        CHIMERA_VFS_OPEN_REGULAR_ONLY,
                        chimera_nfs4_write_open_callback,
                        req);
} /* chimera_nfs4_write_special_resume */

void
chimera_nfs4_write(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop)
{
    struct WRITE4args              *args  = &argop->opwrite;
    struct WRITE4res               *res   = &resop->opwrite;
    struct nfs_state_table         *table = &thread->shared->nfs4_state_table;
    void                           *state_void;
    uint8_t                         state_type;
    struct chimera_vfs_open_handle *state_handle;
    struct nfs_open_state          *open_state;
    nfsstat4                        status;

    req->nfs_state_ref      = NULL;
    req->handle             = NULL;
    req->io_owner_valid     = false;
    req->io_owner_client_id = 0;

    /* RFC 7530 §9.6.2: WRITE is refused with NFS4ERR_GRACE while the
     * server-reboot grace window is open, because a byte-range lock that
     * would conflict with it may not have been reclaimed yet.  Checked
     * before the read chunk is taken below, so the RPC layer still owns the
     * payload iovecs on this path.  A session backend's locks are advisory,
     * so there WRITE is served. */
    status = chimera_nfs4_grace_check(req, NULL, NFS_RECOVERY_OP_IO, false);
    if (status != NFS4_OK) {
        res->status = status;
        chimera_nfs4_compound_complete(req, status);
        return;
    }

    /* NFS4.1 current-stateid substitution (RFC 8881 §16.2.3.1.2). */
    chimera_nfs4_resolve_current_stateid(req, &args->stateid);

    /*
     * Transfer ownership of write iovecs from the RPC2 message to prevent
     * msg_free from double-releasing (args->data.iov points to msg->read_chunk.iov
     * via XDR zerocopy).  The iovecs will be released in the write completion
     * callback on this server thread, not in the VFS backend (which may run on
     * a different delegation thread).
     */
    evpl_rpc2_encoding_take_read_chunk(req->encoding, NULL, NULL);

    /*
     * RFC 7530 9.1.4.3 / RFC 8881 8.2.3 require WRITE to honor special
     * stateids.  Open the current FH on the fly instead of consulting the
     * state table.
     *
     * A pNFS data server does not hold open state for the files it stores --
     * the metadata server authorizes the client's I/O via the layout -- so it
     * likewise serves WRITE by file handle without a state-table lookup.
     */
    if (chimera_nfs4_write_stateid_is_special(&args->stateid) ||
        chimera_server_config_get_nfs_data_server(thread->shared->config)) {
        if (req->fhlen == 0) {
            res->status = NFS4ERR_NOFILEHANDLE;
            evpl_iovecs_release(thread->evpl, args->data.iov, args->data.niov);
            chimera_nfs4_compound_complete(req, res->status);
            return;
        }

        /* RFC 7530 §9.1.4.3 / RFC 8881 §9.7: a special-stateid WRITE
         * against a deny-WRITE share reservation held by ANY owner of ANY
         * client is NFS4ERR_LOCKED (the all-ones stateid bypasses only
         * READ deny checking). */
        if (!chimera_server_config_get_nfs_data_server(
                thread->shared->config)) {
            nfs4_clients_check_io_share_test(req, req->fh, req->fhlen, OPEN4_SHARE_ACCESS_WRITE,
                                             chimera_nfs4_write_special_resume,
                                             NULL);
            return;
        }

        chimera_vfs_open_fh(thread->vfs_thread, &req->cred,
                            req->fh,
                            req->fhlen,
                            CHIMERA_VFS_OPEN_INFERRED |
                            CHIMERA_VFS_OPEN_NOFOLLOW |
                            CHIMERA_VFS_OPEN_REGULAR_ONLY,
                            chimera_nfs4_write_open_callback,
                            req);
        return;
    }

    status = chimera_nfs4_state_acquire(req, table, &args->stateid, 0,
                                        &state_void, &state_type);
    status = nfs4_stateid_acquire_status(status, req->minorversion);
    if (status != NFS4_OK) {
        res->status = status;
        evpl_iovecs_release(thread->evpl, args->data.iov, args->data.niov);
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
        evpl_iovecs_release(thread->evpl, args->data.iov, args->data.niov);
        chimera_nfs4_compound_complete(req, res->status);
        return;
    }

    /* A delegation stateid authorizes the WRITE when it is a write
     * delegation of the current filehandle: a read delegation grants no
     * write (NFS4ERR_OPENMODE, as a read-only open), and a delegation on
     * another file designates no state for this one.  It carries no open
     * handle; drop the ref and open the current FH on the fly. */
    if (state_type == NFS4_SLOT_TYPE_DELEG) {
        struct nfs_delegation *deleg = state_void;

        if (req->fhlen == 0) {
            status = NFS4ERR_NOFILEHANDLE;
        } else {
            status = nfs_delegation_check_io_for_fh(deleg, req->fh,
                                                    req->fhlen,
                                                    OPEN4_SHARE_ACCESS_WRITE);
        }
        if (status == NFS4_OK) {
            /* This write is the delegation holder's own: carry the holder
             * as the claim actor on the on-the-fly write so it does not
             * recall the client's own delegation.  The holder is the
             * delegation's client, which a 4.0 compound (no session) names
             * through the stateid alone. */
            req->io_owner_valid     = true;
            req->io_owner_client_id = deleg->client->client_id;
        }
        nfs_state_table_release(table, state_void, state_type,
                                thread->vfs_thread);
        if (status != NFS4_OK) {
            res->status = status;
            evpl_iovecs_release(thread->evpl, args->data.iov, args->data.niov);
            chimera_nfs4_compound_complete(req, res->status);
            return;
        }
        req->args_write4 = args;
        chimera_vfs_open_fh(thread->vfs_thread, &req->cred,
                            req->fh,
                            req->fhlen,
                            CHIMERA_VFS_OPEN_INFERRED |
                            CHIMERA_VFS_OPEN_NOFOLLOW |
                            CHIMERA_VFS_OPEN_REGULAR_ONLY,
                            chimera_nfs4_write_open_callback,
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
        open_state = state_void;
    } else {
        open_state = ((struct nfs_lock_state *) state_void)->open_state;
    }
    state_handle = nfs_state_io_handle(state_void, state_type, OPEN4_SHARE_ACCESS_WRITE);

    /* RFC 7530 §9.1.4.2: a superseded or never-issued open/lock stateid seqid
     * is refused.  Gated on 4.0: RFC 8881 §8.2.2 lets a 4.1+ client send a
     * zero seqid to mean "the most current", which is the common choice for
     * READ/WRITE, and does not require it to track every server-side OPEN
     * upgrade's seqid for I/O it issues through a cached stateid.  The
     * stateid-modifying ops (LOCK/LOCKU/OPEN_DOWNGRADE) do enforce it
     * on every minor version. */
    if (req->minorversion == 0) {
        uint32_t current_seqid = (state_type == NFS4_SLOT_TYPE_OPEN) ?
            open_state->seqid :
            ((struct nfs_lock_state *) state_void)->seqid;

        status = nfs4_stateid_check_seqid(current_seqid,
                                          args->stateid.seqid);
        if (status != NFS4_OK) {
            nfs_state_table_release(table, state_void, state_type,
                                    thread->vfs_thread);
            res->status = status;
            evpl_iovecs_release(thread->evpl, args->data.iov, args->data.niov);
            chimera_nfs4_compound_complete(req, res->status);
            return;
        }
    }

    if ((open_state->share_access & OPEN4_SHARE_ACCESS_WRITE) == 0) {
        nfs_state_table_release(table, state_void, state_type,
                                thread->vfs_thread);
        res->status = NFS4ERR_OPENMODE;
        evpl_iovecs_release(thread->evpl, args->data.iov, args->data.niov);
        chimera_nfs4_compound_complete(req, res->status);
        return;
    }

    status = nfs_open_state_check_io_denied(open_state,
                                            OPEN4_SHARE_ACCESS_WRITE);
    if (status != NFS4_OK) {
        nfs_state_table_release(table, state_void, state_type,
                                thread->vfs_thread);
        res->status = status;
        evpl_iovecs_release(thread->evpl, args->data.iov, args->data.niov);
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
        evpl_iovecs_release(thread->evpl, args->data.iov, args->data.niov);
        chimera_nfs4_compound_complete(req, res->status);
        return;
    }

    req->nfs_state_ref  = state_void;
    req->nfs_state_type = state_type;
    req->args_write4    = args;

    if (args->data.length == 0) {
        chimera_nfs4_write_complete(CHIMERA_VFS_OK, 0, FILE_SYNC4, NULL, NULL, req);
        return;
    }

    struct chimera_claim_actor io_owner = {
        .owner          = {
            .proto      = CHIMERA_CLAIM_PROTO_NFSV4,
            .client_key = open_state->owner->client->client_id,
            .owner_lo   = state_handle->fh_hash,
            .owner_hi   = 0,
        },
    };

    chimera_vfs_write_owned(thread->vfs_thread, &req->cred,
                            state_handle,
                            args->offset,
                            args->data.length,
                            args->stable,         /* 3-level requested stability */
                            0,
                            0,
                            args->data.iov,
                            args->data.niov,
                            &io_owner,
                            chimera_nfs4_write_complete,
                            req);
} /* chimera_nfs4_write */
