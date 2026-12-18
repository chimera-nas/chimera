// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#include "nfs4_procs.h"
#include "nfs4_status.h"
#include "nfs4_state.h"
#include "nfs4_session.h"
#include "vfs/vfs_ref.h"
#include "server/server.h"
#include "nfs4_named_attr.h"
#include "vfs/vfs_procs.h"
#include "vfs/vfs_release.h"

/* A synthetic named-attribute-directory handle (OPENATTR result): validate that
 * the underlying base file still exists, then keep the *decoded* marked handle
 * (already in req->fh from PUTFH's decode) as the current fh so GETFH/SAVEFH
 * round-trip it back to the client.  The attr-dir-aware ops (READDIR/LOOKUP/
 * OPEN/REMOVE/GETATTR) recognise it on req->fh. */
static void
chimera_nfs4_putfh_attrdir_complete(
    enum chimera_vfs_error          error_code,
    struct chimera_vfs_open_handle *handle,
    void                           *private_data)
{
    struct nfs_request *req = private_data;
    struct PUTFH4res   *res = &req->res_compound.resarray[req->index].opputfh;

    if (error_code != CHIMERA_VFS_OK) {
        res->status = (error_code == CHIMERA_VFS_ENOENT ||
                       error_code == CHIMERA_VFS_ESTALE) ?
            NFS4ERR_STALE : chimera_nfs4_errno_to_nfsstat4(error_code);
        chimera_nfs4_compound_complete(req, res->status);
        return;
    }

    chimera_vfs_release(req->thread->vfs_thread, handle);

    /* req->fh already holds the decoded marked (MAGIC-prefixed) handle from the
     * PUTFH decode; leave it current unchanged. */
    res->status = NFS4_OK;
    chimera_nfs4_compound_complete(req, NFS4_OK);
} /* chimera_nfs4_putfh_attrdir_complete */

static void
chimera_nfs4_putfh_getattr_complete(
    enum chimera_vfs_error    error_code,
    struct chimera_vfs_attrs *attr,
    void                     *private_data)
{
    struct nfs_request             *req    = private_data;
    struct PUTFH4args              *args   = &req->args_compound->argarray[req->index].opputfh;
    struct PUTFH4res               *res    = &req->res_compound.resarray[req->index].opputfh;
    struct chimera_vfs_open_handle *handle = req->handle;

    req->handle = NULL;

    if (error_code != CHIMERA_VFS_OK) {
        res->status = (error_code == CHIMERA_VFS_ENOENT ||
                       error_code == CHIMERA_VFS_ESTALE) ?
            NFS4ERR_STALE : chimera_nfs4_errno_to_nfsstat4(error_code);
        chimera_vfs_release(req->thread->vfs_thread, handle);
        chimera_nfs4_compound_complete(req, res->status);
        return;
    }

    chimera_vfs_release(req->thread->vfs_thread, handle);

    /* req->fh already holds the decoded (inner VFS) handle, which is also the
     * key under which open state is tracked.  A zero-link inode is only still
     * valid if something holds it.  NFSv4.0 counts NFSv4 open state alone.
     * From NFSv4.1 on the VFS's account also counts, which covers a layout (a
     * layout is a reference, and LAYOUTRETURN needs this PUTFH), and an open
     * from another protocol.  Either may belong to any client (the REMOVE and
     * this PUTFH can arrive on a different connection than the OPEN), so the
     * check is server-wide, not per-connection. */
    (void) args;
    if ((attr->va_set_mask & CHIMERA_VFS_ATTR_NLINK) &&
        attr->va_nlink == 0 &&
        !nfs4_clients_have_open_state(&req->thread->shared->nfs4_shared_clients,
                                      req->fh, req->fhlen) &&
        !(req->minorversion >= 1 &&
          chimera_vfs_ref_unlinked_referenced(req->thread->shared->vfs,
                                              req->fh, (uint16_t) req->fhlen))) {
        res->status = NFS4ERR_STALE;
        chimera_nfs4_compound_complete(req, res->status);
        return;
    }

    res->status = NFS4_OK;
    chimera_nfs4_compound_complete(req, NFS4_OK);
} /* chimera_nfs4_putfh_getattr_complete */

static void
chimera_nfs4_putfh_validate_complete(
    enum chimera_vfs_error          error_code,
    struct chimera_vfs_open_handle *handle,
    void                           *private_data)
{
    struct nfs_request *req = private_data;
    struct PUTFH4res   *res = &req->res_compound.resarray[req->index].opputfh;

    if (error_code != CHIMERA_VFS_OK) {
        res->status = (error_code == CHIMERA_VFS_ENOENT ||
                       error_code == CHIMERA_VFS_ESTALE) ?
            NFS4ERR_STALE : chimera_nfs4_errno_to_nfsstat4(error_code);
        chimera_nfs4_compound_complete(req, res->status);
        return;
    }

    req->handle = handle;
    chimera_vfs_getattr(req->thread->vfs_thread, &req->cred,
                        handle,
                        CHIMERA_VFS_ATTR_NLINK,
                        chimera_nfs4_putfh_getattr_complete,
                        req);
} /* chimera_nfs4_putfh_validate_complete */

void
chimera_nfs4_putfh(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop)
{
    struct PUTFH4args *args = &argop->opputfh;
    struct  PUTFH4res *res  = &resop->opputfh;

    /* The synthetic NFSv4 pseudo-root handle is not a wrapped VFS handle (it is
     * resolved by the server's fh_is_nfs4_root fast path), so accept it
     * explicitly; the kernel client PUTFHs it during mount.  It belongs to no
     * export, so clear the current export and drop any squash.
     *
     * When a "/" export exists the namespace root is that export's real
     * backend directory and the synthetic handle is never minted; a client
     * presenting one holds it from a configuration that no longer exists
     * (the "/" export was added at runtime), so it is stale and the client
     * must remount. */
    if (fh_is_nfs4_root(args->object.data, args->object.len)) {
        if (thread->shared->root_export_id != 0) {
            res->status = NFS4ERR_STALE;
            chimera_nfs4_compound_complete(req, res->status);
            return;
        }
        memcpy(req->fh, args->object.data, args->object.len);
        req->fhlen     = args->object.len;
        req->export_id = 0;
        req->cred      = req->orig_cred;
        res->status    = NFS4_OK;
        chimera_nfs4_compound_complete(req, NFS4_OK);
        return;
    }

    /* RFC 7530 §16.20.5: a structurally invalid handle (wrong length, unknown
     * mount) is NFS4ERR_BADHANDLE.  Decode authenticates the wire handle and
     * recovers the inner VFS handle (into req->fh), the owning export id and
     * the squashed credential.  A forged/tampered handle fails authentication
     * here; a well-formed but deleted handle surfaces NFS4ERR_STALE on the
     * operation that dereferences it. */
    int decode_rc = args->object.len > NFS4_FHSIZE ? CHIMERA_NFS_FH_BADHANDLE :
        chimera_nfs_fh_decode(req, args->object.data, args->object.len,
                              req->fh, &req->fhlen);

    if (decode_rc == CHIMERA_NFS_FH_WRONGSEC) {
        /* Handle is valid but its export does not permit this RPC security
         * flavor; the client renegotiates via SECINFO (RFC 7530 §16.20.5). */
        res->status = NFS4ERR_WRONGSEC;
        chimera_nfs4_compound_complete(req, res->status);
        return;
    }

    if (decode_rc == CHIMERA_NFS_FH_ACCESS) {
        /* Handle is valid but its export names another acceptor; no flavor
         * would help, so this is a permission error, not WRONGSEC. */
        res->status = NFS4ERR_ACCESS;
        chimera_nfs4_compound_complete(req, res->status);
        return;
    }

    if (decode_rc != CHIMERA_NFS_FH_OK) {
        res->status = NFS4ERR_BADHANDLE;
        chimera_nfs4_compound_complete(req, res->status);
        return;
    }

    /* A named-attribute-directory handle is the base file's VFS fh with a magic
     * prefix.  It is wrapped on the wire like any handle (OPENATTR builds the
     * marked inner fh; GETFH wraps it), so the marker is only visible AFTER
     * decode -- checking the wire bytes would miss it behind the wrap header.
     * Validate the base it wraps; the decoded marked form stays the current fh
     * so the attr-dir-aware ops (READDIR/LOOKUP/OPEN/REMOVE/GETATTR) route on
     * it. */
    if (chimera_nfs4_fh_is_attrdir(req->fh, req->fhlen)) {
        const uint8_t *base;
        int            base_len;

        chimera_nfs4_attrdir_base(req->fh, req->fhlen, &base, &base_len);

        if (base_len > NFS4_FHSIZE ||
            !chimera_vfs_fh_is_plausible(thread->vfs_thread, base, base_len)) {
            res->status = NFS4ERR_BADHANDLE;
            chimera_nfs4_compound_complete(req, res->status);
            return;
        }

        chimera_vfs_open_fh(thread->vfs_thread, &req->cred,
                            base, base_len,
                            CHIMERA_VFS_OPEN_INFERRED | CHIMERA_VFS_OPEN_PATH,
                            chimera_nfs4_putfh_attrdir_complete,
                            req);
        return;
    }

    if (!chimera_vfs_fh_is_plausible(thread->vfs_thread, req->fh, req->fhlen)) {
        res->status = NFS4ERR_BADHANDLE;
        chimera_nfs4_compound_complete(req, res->status);
        return;
    }

    res->status = NFS4_OK;
    chimera_vfs_open_fh(thread->vfs_thread, &req->cred,
                        req->fh,
                        req->fhlen,
                        CHIMERA_VFS_OPEN_INFERRED | CHIMERA_VFS_OPEN_PATH,
                        chimera_nfs4_putfh_validate_complete,
                        req);
} /* chimera_nfs4_putfh */
