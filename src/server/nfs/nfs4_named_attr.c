// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#include "nfs4_procs.h"
#include "nfs4_named_attr.h"
#include "vfs/vfs_procs.h"
#include "vfs/vfs_release.h"
#include "vfs/sdk/vfs_access.h"

uint64_t
chimera_nfs4_named_attr_gate_mask(
    const struct nfs_request             *req,
    const struct chimera_vfs_open_handle *handle)
{
    if (!chimera_vfs_gate_needed(handle->vfs_module->capabilities, &req->cred)) {
        return 0;
    }

    return CHIMERA_VFS_ATTR_MASK_STAT | CHIMERA_VFS_ATTR_ACL;
} /* chimera_nfs4_named_attr_gate_mask */

enum chimera_vfs_error
chimera_nfs4_named_attr_gate(
    const struct nfs_request             *req,
    const struct chimera_vfs_open_handle *handle,
    const struct chimera_vfs_attrs       *attr,
    uint32_t                              required)
{
    uint64_t capabilities = handle->vfs_module->capabilities;
    uint64_t missing;

    if (!chimera_vfs_gate_needed(capabilities, &req->cred)) {
        return CHIMERA_VFS_OK;
    }

    /* Without the ACL of a file that may have one, the mode alone would
     * decide, and could grant what the ACL denies. */
    missing = chimera_vfs_gate_attrs_missing(attr, capabilities);

    if (missing) {
        chimera_nfs_error("named attributes: module %s replied without attrs "
                          "0x%llx the access gate needs; refusing the caller",
                          handle->vfs_module->name,
                          (unsigned long long) missing);
        return CHIMERA_VFS_EIO;
    }

    return chimera_vfs_gate(attr, &req->cred, required);
} /* chimera_nfs4_named_attr_gate */

struct chimera_nfs4_attrdir_open_ctx {
    struct nfs_request             *req;
    struct chimera_vfs_open_handle *handle;
    uint64_t                        attr_mask;
    uint32_t                        required;
    chimera_nfs4_attrdir_callback_t callback;
    void                           *private_data;
};

static void
chimera_nfs4_attrdir_getattr_callback(
    enum chimera_vfs_error    error_code,
    struct chimera_vfs_attrs *attr,
    void                     *private_data)
{
    struct chimera_nfs4_attrdir_open_ctx *ctx = private_data;
    struct nfs_request                   *req = ctx->req;

    if (error_code == CHIMERA_VFS_OK) {
        error_code = chimera_nfs4_named_attr_gate(req, ctx->handle, attr,
                                                  ctx->required);
    }

    if (error_code != CHIMERA_VFS_OK) {
        chimera_vfs_release(req->thread->vfs_thread, ctx->handle);
        ctx->callback(error_code, NULL, NULL, ctx->private_data);
        return;
    }

    ctx->callback(CHIMERA_VFS_OK, ctx->handle, attr, ctx->private_data);
} /* chimera_nfs4_attrdir_getattr_callback */

static void
chimera_nfs4_attrdir_open_callback(
    enum chimera_vfs_error          error_code,
    struct chimera_vfs_open_handle *handle,
    void                           *private_data)
{
    struct chimera_nfs4_attrdir_open_ctx *ctx = private_data;
    struct nfs_request                   *req = ctx->req;

    if (error_code != CHIMERA_VFS_OK) {
        ctx->callback(error_code, NULL, NULL, ctx->private_data);
        return;
    }

    ctx->handle = handle;

    chimera_vfs_getattr(req->thread->vfs_thread, &req->cred,
                        handle,
                        ctx->attr_mask |
                        chimera_nfs4_named_attr_gate_mask(req, handle),
                        chimera_nfs4_attrdir_getattr_callback,
                        ctx);
} /* chimera_nfs4_attrdir_open_callback */

void
chimera_nfs4_attrdir_open(
    struct nfs_request             *req,
    uint64_t                        attr_mask,
    uint32_t                        required,
    chimera_nfs4_attrdir_callback_t callback,
    void                           *private_data)
{
    struct chimera_nfs4_attrdir_open_ctx *ctx;
    const uint8_t                        *base;
    int                                   base_len;

    ctx = xdr_dbuf_alloc_space(sizeof(*ctx), req->encoding->dbuf);
    chimera_nfs_abort_if(ctx == NULL, "Failed to allocate space");

    ctx->req          = req;
    ctx->handle       = NULL;
    ctx->attr_mask    = attr_mask;
    ctx->required     = required;
    ctx->callback     = callback;
    ctx->private_data = private_data;

    chimera_nfs4_attrdir_base(req->fh, req->fhlen, &base, &base_len);

    chimera_vfs_open_fh(req->thread->vfs_thread, &req->cred,
                        base, base_len,
                        CHIMERA_VFS_OPEN_INFERRED | CHIMERA_VFS_OPEN_PATH,
                        chimera_nfs4_attrdir_open_callback,
                        ctx);
} /* chimera_nfs4_attrdir_open */
