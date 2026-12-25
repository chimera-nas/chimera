// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#include "nfs4_procs.h"
#include "nfs4_attr.h"
#include "server/server.h"
#include "vfs/vfs_procs.h"
#include "vfs/vfs_release.h"
#include "nfs4_status.h"

static void
chimera_nfs4_rename_complete(
    enum chimera_vfs_error    error_code,
    struct chimera_vfs_attrs *fromdir_pre_attr,
    struct chimera_vfs_attrs *fromdir_post_attr,
    struct chimera_vfs_attrs *todir_pre_attr,
    struct chimera_vfs_attrs *todir_post_attr,
    void                     *private_data)
{
    struct nfs_request *req = private_data;
    struct RENAME4res  *res = &req->res_compound.resarray[req->index].oprename;
    nfsstat4            status;

    if (error_code != CHIMERA_VFS_OK) {
        status      = chimera_nfs4_errno_to_nfsstat4(error_code);
        res->status = status;
        chimera_vfs_release(req->thread->vfs_thread, req->handle);
        chimera_nfs4_compound_complete(req, status);
        return;
    }

    res->status = NFS4_OK;

    chimera_nfs4_set_changeinfo(&res->resok4.source_cinfo, fromdir_pre_attr, fromdir_post_attr);
    chimera_nfs4_set_changeinfo(&res->resok4.target_cinfo, todir_pre_attr, todir_post_attr);

    chimera_vfs_release(req->thread->vfs_thread, req->handle);

    chimera_nfs4_compound_complete(req, res->status);
} /* chimera_nfs4_rename_complete */

/* RFC 7530 section 10.4.4: a RENAME recalls a delegation on the file being
 * moved and on a file being renamed over.  The VFS does that recall and waits
 * for the holders to return the delegation (or for the recall deadline to
 * revoke it) before it renames, so the compound is answered once, with the
 * rename's own result, and the client has no NFS4ERR_DELAY back-off to sit out
 * while its readers are granted a new delegation. */
static void
chimera_nfs4_rename_do(struct nfs_request *req)
{
    struct RENAME4args *args = &req->args_compound->argarray[req->index].oprename;

    chimera_vfs_rename_at(
        req->thread->vfs_thread,
        &req->cred,
        req->saved_fh,
        req->saved_fhlen,
        args->oldname.data,
        args->oldname.len,
        req->fh,
        req->fhlen,
        args->newname.data,
        args->newname.len,
        NULL,
        0,
        CHIMERA_VFS_REMOVE_RECALL,
        (CHIMERA_VFS_ATTR_CHANGE | CHIMERA_VFS_ATTR_CTIME),
        (CHIMERA_VFS_ATTR_CHANGE | CHIMERA_VFS_ATTR_CTIME),
        NULL,
        NULL,
        chimera_nfs4_rename_complete,
        req);
} /* chimera_nfs4_rename_do */

static void
chimera_nfs4_rename_open_callback(
    enum chimera_vfs_error          error_code,
    struct chimera_vfs_open_handle *handle,
    void                           *private_data)
{
    struct nfs_request *req = private_data;
    struct RENAME4res  *res = &req->res_compound.resarray[req->index].oprename;

    if (error_code != CHIMERA_VFS_OK) {
        res->status = NFS4ERR_IO;
        chimera_nfs4_compound_complete(req,
                                       chimera_nfs4_errno_to_nfsstat4(error_code));
        return;
    }

    req->handle = handle;

    chimera_nfs4_rename_do(req);
} /* chimera_nfs4_rename_open_callback */



void
chimera_nfs4_rename(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop)
{
    struct RENAME4args *args = &argop->oprename;
    struct RENAME4res  *res  = &resop->oprename;
    nfsstat4            status;

    if (req->fhlen == 0 || req->saved_fhlen == 0) {
        res->status = NFS4ERR_NOFILEHANDLE;
        chimera_nfs4_compound_complete(req, res->status);
        return;
    }

    status = chimera_nfs4_validate_name(&args->oldname);

    if (status == NFS4_OK) {
        status = chimera_nfs4_validate_name(&args->newname);
    }

    /* A rename from one export into another would move a directory out of
     * the export whose id the client's handles to it keep, and ".." from one
     * of them would walk up from its new place.  Refused as a rename across
     * filesystems, as Linux nfsd does. */
    if (status == NFS4_OK && req->saved_export_id != req->export_id) {
        status = NFS4ERR_XDEV;
    }

    if (status != NFS4_OK) {
        res->status = status;
        chimera_nfs4_compound_complete(req, status);
        return;
    }

    chimera_vfs_open_fh(thread->vfs_thread, &req->cred,
                        req->fh,
                        req->fhlen,
                        CHIMERA_VFS_OPEN_INFERRED | CHIMERA_VFS_OPEN_PATH | CHIMERA_VFS_OPEN_DIRECTORY,
                        chimera_nfs4_rename_open_callback,
                        req);

} /* chimera_nfs4_create */