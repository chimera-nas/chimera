// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#pragma once

#include <stdint.h>
#include <string.h>
#include "nfs_common.h"
#include "vfs/vfs.h"
#include "vfs/sdk/vfs_attrs.h"

/*
 * NFSv4 named attributes (RFC 7530/8881 sec 5.3) are projected onto the VFS
 * named-stream primitives (the same backend storage as SMB alternate data
 * streams).  The per-file "named attribute directory" returned by OPENATTR is a
 * purely server-side synthetic object: its file handle is the base file's VFS fh
 * with an 8-byte magic prefix.  The directory's *entries* (the named streams)
 * use the real backend stream fh that open_stream returns, so READ/WRITE/CLOSE
 * on a stream need no special handling here.
 *
 * The marker is a fixed 8-byte magic prefix rather than a single sentinel byte:
 * a real chimera fh begins with a 16-byte XXH128 mount-id hash (effectively
 * random), so a 1-byte sentinel would alias ~1/256 of real handles.  An 8-byte
 * magic collides with probability ~2^-64, the same order as the fh-hash
 * collisions the system already tolerates.
 */
#define CHIMERA_NFS4_ATTRDIR_MAGIC     "\xc4NMADIR"
#define CHIMERA_NFS4_ATTRDIR_MAGIC_LEN 8

/* True iff `fh` is a synthetic named-attribute-directory handle. */
static inline int
chimera_nfs4_fh_is_attrdir(
    const uint8_t *fh,
    int            fh_len)
{
    return fh_len > CHIMERA_NFS4_ATTRDIR_MAGIC_LEN &&
           memcmp(fh, CHIMERA_NFS4_ATTRDIR_MAGIC,
                  CHIMERA_NFS4_ATTRDIR_MAGIC_LEN) == 0;
} /* chimera_nfs4_fh_is_attrdir */

/*
 * Build the attr-dir handle for a base file fh into `out` (must hold at least
 * base_len + CHIMERA_NFS4_ATTRDIR_MAGIC_LEN bytes, which stays within
 * NFS4_FHSIZE for every backend fh).  Returns the encoded length.
 */
static inline int
chimera_nfs4_make_attrdir_fh(
    uint8_t       *out,
    const uint8_t *base_fh,
    int            base_len)
{
    memcpy(out, CHIMERA_NFS4_ATTRDIR_MAGIC, CHIMERA_NFS4_ATTRDIR_MAGIC_LEN);
    memcpy(out + CHIMERA_NFS4_ATTRDIR_MAGIC_LEN, base_fh, base_len);
    return base_len + CHIMERA_NFS4_ATTRDIR_MAGIC_LEN;
} /* chimera_nfs4_make_attrdir_fh */

/*
 * Strip the magic prefix, yielding the underlying base-file fh.  `*r_base` points
 * into `fh`; valid for the lifetime of `fh`.  Caller must have checked
 * chimera_nfs4_fh_is_attrdir().
 */
static inline void
chimera_nfs4_attrdir_base(
    const uint8_t  *fh,
    int             fh_len,
    const uint8_t **r_base,
    int            *r_base_len)
{
    *r_base     = fh + CHIMERA_NFS4_ATTRDIR_MAGIC_LEN;
    *r_base_len = fh_len - CHIMERA_NFS4_ATTRDIR_MAGIC_LEN;
} /* chimera_nfs4_attrdir_base */

struct nfs_request;

/*
 * Who may use a file's named attributes is decided by the file's ACL, or its
 * mode (RFC 7530 sec 6.2.1.3.1): ACE4_READ_NAMED_ATTRS to reach, list and look
 * up, ACE4_WRITE_NAMED_ATTRS to create and remove.
 *
 * chimera_nfs4_named_attr_gate() decides it: CHIMERA_VFS_OK if `handle`, the
 * file, grants req's caller `required` (CHIMERA_ACE_*), CHIMERA_VFS_EACCES if it
 * does not.  `attr` must have been fetched with the mask
 * chimera_nfs4_named_attr_gate_mask() returns, which is 0 for a caller that is
 * exempt: one that needs no ACL is not failed by an ACL that cannot be read.
 */
uint64_t
chimera_nfs4_named_attr_gate_mask(
    const struct nfs_request             *req,
    const struct chimera_vfs_open_handle *handle);

enum chimera_vfs_error
chimera_nfs4_named_attr_gate(
    const struct nfs_request             *req,
    const struct chimera_vfs_open_handle *handle,
    const struct chimera_vfs_attrs       *attr,
    uint32_t                              required);

/* `attr`, and what it points at, is valid only during the callback.  On an
 * error `handle` and `attr` are NULL. */
typedef void (*chimera_nfs4_attrdir_callback_t)(
    enum chimera_vfs_error          error_code,
    struct chimera_vfs_open_handle *handle,
    struct chimera_vfs_attrs       *attr,
    void                           *private_data);

/*
 * Open the file behind the attr-dir handle in req->fh for a caller the file
 * grants `required` (CHIMERA_ACE_*), CHIMERA_VFS_EACCES otherwise, and read its
 * `attr_mask` attributes.  Every operation on the entries of an attr directory
 * starts here, so that each is decided by the file as it is now.  The caller
 * releases the file's handle.
 */
void
chimera_nfs4_attrdir_open(
    struct nfs_request             *req,
    uint64_t                        attr_mask,
    uint32_t                        required,
    chimera_nfs4_attrdir_callback_t callback,
    void                           *private_data);
