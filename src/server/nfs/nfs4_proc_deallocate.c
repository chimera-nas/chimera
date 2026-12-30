// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#include "nfs4_procs.h"
#include "nfs4_status.h"
#include "nfs4_state.h"
#include "nfs4_session.h"
#include "vfs/vfs_procs.h"
#include "vfs/vfs_release.h"

static void
chimera_nfs4_deallocate_complete(
    enum chimera_vfs_error    error_code,
    struct chimera_vfs_attrs *pre_attr,
    struct chimera_vfs_attrs *post_attr,
    void                     *private_data)
{
    struct nfs_request    *req = private_data;
    struct DEALLOCATE4res *res = &req->res_compound.resarray[req->index].opdeallocate;

    if (error_code == CHIMERA_VFS_OK) {
        res->dr_status = NFS4_OK;
    } else {
        res->dr_status = chimera_nfs4_errno_to_nfsstat4(error_code);
    }

    if (req->nfs_state_ref) {
        nfs_state_table_release(&req->thread->shared->nfs4_state_table,
                                req->nfs_state_ref, req->nfs_state_type,
                                req->thread->vfs_thread);
        req->nfs_state_ref = NULL;
    } else if (req->handle) {
        /* Special stateid: release the on-the-fly handle we opened. */
        chimera_vfs_release(req->thread->vfs_thread, req->handle);
        req->handle = NULL;
    }

    chimera_nfs4_compound_complete(req, res->dr_status);
} /* chimera_nfs4_deallocate_complete */

static void
chimera_nfs4_deallocate_open_callback(
    enum chimera_vfs_error          error_code,
    struct chimera_vfs_open_handle *handle,
    void                           *private_data)
{
    struct nfs_request     *req  = private_data;
    struct DEALLOCATE4args *args = &req->args_compound->argarray[req->index].
        opdeallocate;
    struct DEALLOCATE4res  *res = &req->res_compound.resarray[req->index].
        opdeallocate;

    if (error_code != CHIMERA_VFS_OK) {
        res->dr_status = chimera_nfs4_errno_to_nfsstat4(error_code);
        chimera_nfs4_compound_complete(req, res->dr_status);
        return;
    }

    req->handle = handle;

    chimera_vfs_allocate(req->thread->vfs_thread, &req->cred,
                         handle,
                         args->da_offset,
                         args->da_length,
                         CHIMERA_VFS_ALLOCATE_DEALLOCATE,
                         0, 0,
                         chimera_nfs4_deallocate_complete,
                         req);
} /* chimera_nfs4_deallocate_open_callback */

static void
chimera_nfs4_deallocate_typecheck_complete(
    enum chimera_vfs_error    error_code,
    struct chimera_vfs_attrs *attr,
    void                     *private_data)
{
    struct nfs_request    *req = private_data;
    struct DEALLOCATE4res *res = &req->res_compound.resarray[req->index].opdeallocate;

    if (error_code != CHIMERA_VFS_OK) {
        res->dr_status = chimera_nfs4_errno_to_nfsstat4(error_code);
        chimera_vfs_release(req->thread->vfs_thread, req->handle);
        req->handle = NULL;
        chimera_nfs4_compound_complete(req, res->dr_status);
        return;
    }

    if ((attr->va_set_mask & CHIMERA_VFS_ATTR_MODE) &&
        !S_ISREG(attr->va_mode)) {
        res->dr_status = chimera_nfs4_sparse_nonreg_status(attr->va_mode);
        chimera_vfs_release(req->thread->vfs_thread, req->handle);
        req->handle = NULL;
        chimera_nfs4_compound_complete(req, res->dr_status);
        return;
    }

    chimera_vfs_release(req->thread->vfs_thread, req->handle);
    req->handle = NULL;

    chimera_vfs_open_fh(req->thread->vfs_thread, &req->cred,
                        req->fh,
                        req->fhlen,
                        CHIMERA_VFS_OPEN_INFERRED,
                        chimera_nfs4_deallocate_open_callback,
                        req);
} /* chimera_nfs4_deallocate_typecheck_complete */

/*
 * The current filehandle of a special-stateid DEALLOCATE is not guaranteed to be
 * a regular file: nothing has OPENed it, so no earlier op rejected the type.
 * RFC 7862 §11.9: DEALLOCATE operates on a regular file, so a
 * directory cfh is NFS4ERR_ISDIR rather than a backend-level success.
 */
static void
chimera_nfs4_deallocate_typecheck_open_callback(
    enum chimera_vfs_error          error_code,
    struct chimera_vfs_open_handle *handle,
    void                           *private_data)
{
    struct nfs_request    *req = private_data;
    struct DEALLOCATE4res *res = &req->res_compound.resarray[req->index].opdeallocate;

    if (error_code != CHIMERA_VFS_OK) {
        res->dr_status = chimera_nfs4_errno_to_nfsstat4(error_code);
        chimera_nfs4_compound_complete(req, res->dr_status);
        return;
    }

    req->handle = handle;
    chimera_vfs_getattr(req->thread->vfs_thread, &req->cred,
                        handle,
                        CHIMERA_VFS_ATTR_MODE,
                        chimera_nfs4_deallocate_typecheck_complete,
                        req);
} /* chimera_nfs4_deallocate_typecheck_open_callback */

static void
chimera_nfs4_deallocate_special_resume(
    struct nfs_request *req,
    nfsstat4            status)
{
    struct DEALLOCATE4res *res = &req->res_compound.resarray[req->index].opdeallocate;

    if (status != NFS4_OK) {
        res->dr_status = status;
        chimera_nfs4_compound_complete(req, res->dr_status);
        return;
    }
    chimera_vfs_open_fh(req->thread->vfs_thread, &req->cred,
                        req->fh,
                        req->fhlen,
                        CHIMERA_VFS_OPEN_INFERRED | CHIMERA_VFS_OPEN_PATH |
                        CHIMERA_VFS_OPEN_NOFOLLOW,
                        chimera_nfs4_deallocate_typecheck_open_callback,
                        req);
} /* chimera_nfs4_deallocate_special_resume */

void
chimera_nfs4_deallocate(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop)
{
    struct DEALLOCATE4args         *args  = &argop->opdeallocate;
    struct DEALLOCATE4res          *res   = &resop->opdeallocate;
    struct nfs_state_table         *table = &thread->shared->nfs4_state_table;
    void                           *state_void;
    uint8_t                         state_type;
    struct chimera_vfs_open_handle *state_handle;
    nfsstat4                        status;

    req->nfs_state_ref = NULL;
    req->handle        = NULL;

    /* NFS4.1 current-stateid substitution (RFC 8881 §16.2.3.1.2). */
    chimera_nfs4_resolve_current_stateid(req, &args->da_stateid);

    /* Every path below acts on the current filehandle: the special-stateid
     * path opens it directly, and the state-table path must name it. */
    if (req->fhlen == 0) {
        res->dr_status = NFS4ERR_NOFILEHANDLE;
        chimera_nfs4_compound_complete(req, res->dr_status);
        return;
    }

    /* RFC 7862 §15.2 punches [da_offset, da_offset + da_length); a range whose
     * end does not fit in a uint64 names no such interval, so reject it rather
     * than letting the wrapped end reach a backend. */
    if (args->da_length &&
        args->da_offset > UINT64_MAX - args->da_length) {
        res->dr_status = NFS4ERR_INVAL;
        chimera_nfs4_compound_complete(req, res->dr_status);
        return;
    }

    /*
     * RFC 8881 §8.2.3 requires DEALLOCATE to honor the special stateids.  These
     * carry no state-table entry, so open the current FH on the fly instead of
     * consulting the state table.
     */
    if (nfs4_stateid_is_special(&args->da_stateid)) {
        /* A special-stateid write op must still honor share-reservation
         * deny-WRITE modes held by any owner of any client (RFC 8881
         * §9.7): DEALLOCATE modifies file data, so a conflicting
         * deny-WRITE open makes it NFS4ERR_LOCKED, exactly as WRITE. */
        nfs4_clients_check_io_share_test(req, req->fh, req->fhlen, OPEN4_SHARE_ACCESS_WRITE,
                                         chimera_nfs4_deallocate_special_resume,
                                         NULL);
        return;
    }

    status = chimera_nfs4_state_acquire(req, table, &args->da_stateid, 0,
                                        &state_void, &state_type);
    status = nfs4_stateid_acquire_status(status, req->minorversion);
    if (status != NFS4_OK) {
        res->dr_status = status;
        chimera_nfs4_compound_complete(req, res->dr_status);
        return;
    }

    status = nfs_state_check_client(
        state_void, state_type,
        req->session ? req->session->client_unified : NULL);
    if (status != NFS4_OK) {
        nfs_state_table_release(table, state_void, state_type,
                                thread->vfs_thread);
        res->dr_status = status;
        chimera_nfs4_compound_complete(req, res->dr_status);
        return;
    }

    /* A delegation stateid: what a Linux FALLOC_FL_PUNCH_HOLE sends while
     * the client holds a delegation on the file and no POSIX lock.  Judged
     * exactly as ALLOCATE judges it (see nfs4_proc_allocate.c): a write
     * delegation of the current filehandle authorizes the hole punch, a
     * read delegation is NFS4ERR_OPENMODE, another file's delegation is
     * NFS4ERR_BAD_STATEID, and the filehandle is opened on the fly.  No
     * claim actor: chimera_vfs_allocate is not claim-mediated. */
    if (state_type == NFS4_SLOT_TYPE_DELEG) {
        status = nfs_delegation_check_io_for_fh(state_void, req->fh,
                                                req->fhlen,
                                                OPEN4_SHARE_ACCESS_WRITE);
        nfs_state_table_release(table, state_void, state_type,
                                thread->vfs_thread);
        if (status != NFS4_OK) {
            res->dr_status = status;
            chimera_nfs4_compound_complete(req, res->dr_status);
            return;
        }
        chimera_vfs_open_fh(thread->vfs_thread, &req->cred,
                            req->fh,
                            req->fhlen,
                            CHIMERA_VFS_OPEN_INFERRED |
                            CHIMERA_VFS_OPEN_NOFOLLOW |
                            CHIMERA_VFS_OPEN_REGULAR_ONLY,
                            chimera_nfs4_deallocate_open_callback,
                            req);
        return;
    }

    status = nfs_state_check_write_for_fh(state_void, state_type,
                                          req->fh, req->fhlen);
    if (status != NFS4_OK) {
        nfs_state_table_release(table, state_void, state_type,
                                thread->vfs_thread);
        res->dr_status = status;
        chimera_nfs4_compound_complete(req, res->dr_status);
        return;
    }

    state_handle = nfs_state_io_handle(state_void, state_type, OPEN4_SHARE_ACCESS_WRITE);

    req->nfs_state_ref  = state_void;
    req->nfs_state_type = state_type;

    chimera_vfs_allocate(thread->vfs_thread, &req->cred,
                         state_handle,
                         args->da_offset,
                         args->da_length,
                         CHIMERA_VFS_ALLOCATE_DEALLOCATE,
                         0, 0,
                         chimera_nfs4_deallocate_complete,
                         req);
} /* chimera_nfs4_deallocate */
