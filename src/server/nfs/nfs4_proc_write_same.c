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

/*
 * WRITE_SAME (RFC 7862 15.13) writes an Application Data Block pattern -- a
 * small pattern replicated across a run of fixed-size blocks -- so the client
 * initializes a large region with a tiny request.  Chimera projects the
 * expansion into the backend (chimera_vfs_write_same); backends without
 * CAP_WRITE_SAME surface NFS4ERR_NOTSUPP.
 *
 * Phase 1 does not stamp per-block numbers: an ADB requesting block-number
 * stamping (adb_reloff_blocknum != NFS4_UINT64_MAX) is rejected with
 * NFS4ERR_UNION_NOTSUPP (the unsupported arm of the operation).
 */

static void
chimera_nfs4_write_same_complete(
    enum chimera_vfs_error    error_code,
    uint64_t                  count,
    uint32_t                  sync,
    struct chimera_vfs_attrs *pre_attr,
    struct chimera_vfs_attrs *post_attr,
    void                     *private_data)
{
    struct nfs_request    *req = private_data;
    struct WRITE_SAME4res *res = &req->res_compound.resarray[req->index].opwrite_same;

    if (error_code == CHIMERA_VFS_OK) {
        res->wsr_status                = NFS4_OK;
        res->resok4.num_wr_callback_id = 0;
        res->resok4.wr_callback_id     = NULL;
        res->resok4.wr_count           = count;
        res->resok4.wr_committed       = sync;
        memcpy(res->resok4.wr_writeverf,
               &req->thread->shared->nfs_verifier,
               sizeof(res->resok4.wr_writeverf));
    } else {
        res->wsr_status = chimera_nfs4_errno_to_nfsstat4(error_code);
    }

    if (req->nfs_state_ref) {
        nfs_state_table_release(&req->thread->shared->nfs4_state_table,
                                req->nfs_state_ref, req->nfs_state_type,
                                req->thread->vfs_thread);
        req->nfs_state_ref = NULL;
    } else if (req->handle) {
        chimera_vfs_release(req->thread->vfs_thread, req->handle);
        req->handle = NULL;
    }

    chimera_nfs4_compound_complete(req, res->wsr_status);
} /* chimera_nfs4_write_same_complete */

static void
chimera_nfs4_write_same_issue(
    struct nfs_request             *req,
    struct chimera_vfs_open_handle *handle)
{
    struct WRITE_SAME4args *args = &req->args_compound->argarray[req->index].opwrite_same;

    if (req->io_owner_valid) {
        /* The WRITE_SAME is a client's own, authorized by its open, lock or
         * delegation stateid: carry that client as the claim actor so the
         * writes the VFS expands the pattern into (on a backend without
         * native WRITE_SAME) do not recall the client's own delegation,
         * exactly as WRITE does.  A special-stateid WRITE_SAME keeps the
         * implicit claim and still recalls other clients' claims. */
        struct chimera_claim_actor io_owner = {
            .owner          = {
                .proto      = CHIMERA_CLAIM_PROTO_NFSV4,
                .client_key = req->io_owner_client_id,
                .owner_lo   = handle->fh_hash,
                .owner_hi   = 0,
            },
        };

        chimera_vfs_write_same_owned(req->thread->vfs_thread, &req->cred,
                                     handle,
                                     args->wsa_adb.adb_offset,
                                     (uint32_t) args->wsa_adb.adb_block_size,
                                     args->wsa_adb.adb_block_count,
                                     args->wsa_adb.adb_pattern.data,
                                     args->wsa_adb.adb_pattern.len,
                                     (uint32_t) args->wsa_adb.adb_reloff_pattern,
                                     args->wsa_stable,
                                     0, 0,
                                     &io_owner,
                                     chimera_nfs4_write_same_complete,
                                     req);
        return;
    }

    chimera_vfs_write_same(req->thread->vfs_thread, &req->cred,
                           handle,
                           args->wsa_adb.adb_offset,
                           (uint32_t) args->wsa_adb.adb_block_size,
                           args->wsa_adb.adb_block_count,
                           args->wsa_adb.adb_pattern.data,
                           args->wsa_adb.adb_pattern.len,
                           (uint32_t) args->wsa_adb.adb_reloff_pattern,
                           args->wsa_stable,
                           0, 0,
                           chimera_nfs4_write_same_complete,
                           req);
} /* chimera_nfs4_write_same_issue */

static void
chimera_nfs4_write_same_open_callback(
    enum chimera_vfs_error          error_code,
    struct chimera_vfs_open_handle *handle,
    void                           *private_data)
{
    struct nfs_request    *req = private_data;
    struct WRITE_SAME4res *res = &req->res_compound.resarray[req->index].opwrite_same;

    if (error_code != CHIMERA_VFS_OK) {
        res->wsr_status = chimera_nfs4_errno_to_nfsstat4(error_code);
        chimera_nfs4_compound_complete(req, res->wsr_status);
        return;
    }

    req->handle = handle;
    chimera_nfs4_write_same_issue(req, handle);
} /* chimera_nfs4_write_same_open_callback */

static void
chimera_nfs4_write_same_special_resume(
    struct nfs_request *req,
    nfsstat4            status)
{
    struct WRITE_SAME4res *res = &req->res_compound.resarray[req->index].opwrite_same;

    if (status != NFS4_OK) {
        res->wsr_status = status;
        chimera_nfs4_compound_complete(req, res->wsr_status);
        return;
    }
    chimera_vfs_open_fh(req->thread->vfs_thread, &req->cred,
                        req->fh, req->fhlen,
                        CHIMERA_VFS_OPEN_INFERRED,
                        chimera_nfs4_write_same_open_callback,
                        req);
} /* chimera_nfs4_write_same_special_resume */

void
chimera_nfs4_write_same(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop)
{
    struct WRITE_SAME4args         *args  = &argop->opwrite_same;
    struct WRITE_SAME4res          *res   = &resop->opwrite_same;
    struct app_data_block4         *adb   = &args->wsa_adb;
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

    /* Reject per-block-number stamping (Phase 1): the union arm is unsupported. */
    if (adb->adb_reloff_blocknum != NFS4_UINT64_MAX) {
        res->wsr_status = NFS4ERR_UNION_NOTSUPP;
        chimera_nfs4_compound_complete(req, res->wsr_status);
        return;
    }

    /* Validate the ADB geometry.  block_size is length4 (64-bit) but a sane
     * block fits in 32 bits; oversize or zero is invalid. */
    if (adb->adb_block_size == 0 || adb->adb_block_size > UINT32_MAX ||
        adb->adb_reloff_pattern > adb->adb_block_size ||
        adb->adb_reloff_pattern + adb->adb_pattern.len > adb->adb_block_size) {
        res->wsr_status = NFS4ERR_INVAL;
        chimera_nfs4_compound_complete(req, res->wsr_status);
        return;
    }

    /* Guard against block_size * block_count overflowing 64 bits. */
    if (adb->adb_block_count != 0 &&
        adb->adb_block_size > NFS4_UINT64_MAX / adb->adb_block_count) {
        res->wsr_status = NFS4ERR_INVAL;
        chimera_nfs4_compound_complete(req, res->wsr_status);
        return;
    }

    /* NFS4.1 current-stateid substitution (RFC 8881 16.2.3.1.2). */
    chimera_nfs4_resolve_current_stateid(req, &args->wsa_stateid);

    /* Special/anonymous stateids carry no state-table entry: open the current
     * FH on the fly.  The backend enforces the regular-file requirement. */
    if (nfs4_stateid_is_special(&args->wsa_stateid)) {
        if (req->fhlen == 0) {
            res->wsr_status = NFS4ERR_NOFILEHANDLE;
            chimera_nfs4_compound_complete(req, res->wsr_status);
            return;
        }

        /* RFC 7530 9.1.4.3 / RFC 8881 9.7: a special-stateid write against a
         * deny-WRITE share reservation held by ANY owner of ANY client is
         * NFS4ERR_LOCKED.  WRITE_SAME is a write, so it owes the same answer
         * as WRITE -- the open-state path below already checks its own
         * reservation, but the special-stateid path names no state and must
         * consult the shared client table. */
        if (!chimera_server_config_get_nfs_data_server(
                thread->shared->config)) {
            nfs4_clients_check_io_share_test(req, req->fh, req->fhlen, OPEN4_SHARE_ACCESS_WRITE,
                                             chimera_nfs4_write_same_special_resume,
                                             NULL);
            return;
        }

        chimera_vfs_open_fh(thread->vfs_thread, &req->cred,
                            req->fh, req->fhlen,
                            CHIMERA_VFS_OPEN_INFERRED,
                            chimera_nfs4_write_same_open_callback,
                            req);
        return;
    }

    status = chimera_nfs4_state_acquire(req, table, &args->wsa_stateid, 0,
                                        &state_void, &state_type);
    status = nfs4_stateid_acquire_status(status, req->minorversion);
    if (status != NFS4_OK) {
        res->wsr_status = status;
        chimera_nfs4_compound_complete(req, res->wsr_status);
        return;
    }

    status = nfs_state_check_client(
        state_void, state_type,
        req->session ? req->session->client_unified : NULL);
    if (status != NFS4_OK) {
        nfs_state_table_release(table, state_void, state_type,
                                thread->vfs_thread);
        res->wsr_status = status;
        chimera_nfs4_compound_complete(req, res->wsr_status);
        return;
    }

    /* A delegation stateid authorizes the WRITE_SAME when it is a write
    * delegation of the current filehandle: a read delegation grants no
    * write (NFS4ERR_OPENMODE, as a read-only open), and a delegation on
    * another file designates no state for this one -- exactly as for
    * WRITE.  It carries no open handle; drop the ref and open the current
    * FH on the fly (a delegation is only granted on a regular file). */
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
            /* The holder's own WRITE_SAME: the actor keeps its delegation
             * out of the recall the expanded writes would otherwise
             * trigger.  The holder is the delegation's client, which a 4.0
             * compound names through the stateid alone. */
            req->io_owner_valid     = true;
            req->io_owner_client_id = deleg->client->client_id;
        }
        nfs_state_table_release(table, state_void, state_type,
                                thread->vfs_thread);
        if (status != NFS4_OK) {
            res->wsr_status = status;
            chimera_nfs4_compound_complete(req, res->wsr_status);
            return;
        }
        chimera_vfs_open_fh(thread->vfs_thread, &req->cred,
                            req->fh, req->fhlen,
                            CHIMERA_VFS_OPEN_INFERRED |
                            CHIMERA_VFS_OPEN_NOFOLLOW |
                            CHIMERA_VFS_OPEN_REGULAR_ONLY,
                            chimera_nfs4_write_same_open_callback,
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
        res->wsr_status = NFS4ERR_BAD_STATEID;
        chimera_nfs4_compound_complete(req, res->wsr_status);
        return;
    }

    if (state_type == NFS4_SLOT_TYPE_OPEN) {
        open_state = state_void;
    } else {
        open_state = ((struct nfs_lock_state *) state_void)->open_state;
    }
    state_handle = nfs_state_io_handle(state_void, state_type, OPEN4_SHARE_ACCESS_WRITE);

    if ((open_state->share_access & OPEN4_SHARE_ACCESS_WRITE) == 0) {
        nfs_state_table_release(table, state_void, state_type,
                                thread->vfs_thread);
        res->wsr_status = NFS4ERR_OPENMODE;
        chimera_nfs4_compound_complete(req, res->wsr_status);
        return;
    }

    status = nfs_open_state_check_io_denied(open_state,
                                            OPEN4_SHARE_ACCESS_WRITE);
    if (status != NFS4_OK) {
        nfs_state_table_release(table, state_void, state_type,
                                thread->vfs_thread);
        res->wsr_status = status;
        chimera_nfs4_compound_complete(req, res->wsr_status);
        return;
    }

    if (!nfs_open_state_check_principal(open_state,
                                        req->principal_flavor,
                                        req->principal_machinename,
                                        req->principal_machinename_len)) {
        nfs_state_table_release(table, state_void, state_type,
                                thread->vfs_thread);
        res->wsr_status = NFS4ERR_ACCESS;
        chimera_nfs4_compound_complete(req, res->wsr_status);
        return;
    }

    req->nfs_state_ref  = state_void;
    req->nfs_state_type = state_type;

    /* The open's own WRITE_SAME: attribute the expanded writes to the
     * open's client, as WRITE attributes its own. */
    req->io_owner_valid     = true;
    req->io_owner_client_id = open_state->owner->client->client_id;

    chimera_nfs4_write_same_issue(req, state_handle);
} /* chimera_nfs4_write_same */
