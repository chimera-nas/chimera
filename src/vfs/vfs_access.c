// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#include <sys/stat.h>
#ifdef _WIN32
#include "common/platform.h"
#endif /* ifdef _WIN32 */

#include "vfs.h"
#include "sdk/vfs_access.h"
#include "sdk/vfs_attrs.h"
#include "sdk/vfs_acl.h"
#include "sdk/vfs_cred.h"
#include "common/macros.h"

SYMBOL_EXPORT uint32_t
chimera_vfs_access_check(
    const struct chimera_vfs_attrs *attr,
    const struct chimera_vfs_cred  *cred,
    uint32_t                        requested)
{
    const struct chimera_acl *acl = NULL;
    uint32_t                  mode;
    uint64_t                  owner_uid, owner_gid;
    int                       is_dir;

    /* AUTH_NONE means the caller did not establish an identity; treat as a
     * full grant (the protocol layer is responsible for export-level policy).
     * For an AUTH_NONE caller, anonymous access is therefore an export-level
     * decision only: an ANONYMOUS@ ACE on an object is never consulted, so a
     * DENY ANONYMOUS@ ACE cannot restrict one.  An anonymous caller that the
     * protocol marks with CHIMERA_VFS_CRED_FLAG_ANONYMOUS (an SMB null
     * session) is not AUTH_NONE and is evaluated below like any other. */
    if (cred->flavor == CHIMERA_VFS_AUTH_NONE) {
        return requested;
    }

    /* Grant nothing on under-filled attrs.  Reading 0 for a missing mode,
     * uid or gid does not deny -- it evaluates the object as if owned by
     * root:root, which hands the real owner the group or other class and
     * every gid-0 member the group class.  Root is decided without looking
     * at the object (the ACL engine's root bypass) and keeps its answer. */
    if (cred->uid != 0 && chimera_vfs_gate_attrs_missing(attr, 0)) {
        return 0;
    }

    if (attr->va_set_mask & CHIMERA_VFS_ATTR_ACL) {
        acl = attr->va_acl;
    }

    mode      = (attr->va_set_mask & CHIMERA_VFS_ATTR_MODE) ? attr->va_mode : 0;
    owner_uid = (attr->va_set_mask & CHIMERA_VFS_ATTR_UID) ? attr->va_uid : 0;
    owner_gid = (attr->va_set_mask & CHIMERA_VFS_ATTR_GID) ? attr->va_gid : 0;
    is_dir    = S_ISDIR(mode);

    return chimera_acl_access_check(acl, mode, owner_uid, owner_gid,
                                    cred, requested, is_dir);
} /* chimera_vfs_access_check */

SYMBOL_EXPORT int
chimera_vfs_gate_needed(
    uint64_t                       module_capabilities,
    const struct chimera_vfs_cred *cred)
{
    /* Backend enforces DAC itself (kernel): the engine would double-evaluate. */
    if (module_capabilities & CHIMERA_VFS_CAP_DELEGATES_DAC) {
        return 0;
    }

    /* AUTH_NONE and root are granted unconditionally by the engine; skip the
     * pre-step attr/ACL fetch the gate would otherwise need. */
    if (cred->flavor == CHIMERA_VFS_AUTH_NONE) {
        return 0;
    }

    if (cred->uid == 0) {
        return 0;
    }

    return 1;
} /* chimera_vfs_gate_needed */

SYMBOL_EXPORT int
chimera_vfs_gate_needed_dac(
    uint64_t                       module_capabilities,
    const struct chimera_vfs_cred *cred)
{
    /* Whether the engine must evaluate path-prefix search (EXECUTE) on lookup,
     * and WRITE on a link/rename destination directory.  This is identical to
     * chimera_vfs_gate_needed() for every case EXCEPT one: a DELEGATES_DAC
     * (passthrough) backend with an AUTH_UNIX (POSIX-semantics) caller.
     *
     * Passthrough resolves every component by file handle (open_by_handle_at),
     * which bypasses the kernel's directory-traversal DAC -- the kernel only
     * checks the *leaf* under the impersonated fsuid, never the prefix -- so for
     * a POSIX caller the engine has to enforce the prefix itself against the
     * real on-disk attributes (which passthrough getattr returns faithfully).
     *
     * Everything else is unchanged from gate_needed(): root and AUTH_NONE are
     * exempt; engine backends enforce as before; and SMB (AUTH_ATTR) is never
     * subjected to POSIX prefix DAC on a passthrough backend because it carries
     * its own NT security-descriptor model and authorizes in the protocol
     * layer (the kernel still enforces the leaf under the mapped fsuid). */
    if (chimera_vfs_gate_needed(module_capabilities, cred)) {
        return 1;
    }

    /* A remote-DAC proxy has no bypass to compensate for: the server it
     * forwards to authorizes every operation itself, with the credential the
     * proxy chooses to send (the opening credential for I/O -- see
     * nfs3_open_state.h).  Engine-side per-op gating on top would re-check
     * with the per-call credential and break rights-bind-at-open.  (The
     * lookup prefix is the exception -- see gate_needed_prefix below.) */
    if (module_capabilities & CHIMERA_VFS_CAP_REMOTE_DAC) {
        return 0;
    }

    if (cred->flavor != CHIMERA_VFS_AUTH_UNIX || cred->uid == 0) {
        return 0;
    }

    return (module_capabilities & CHIMERA_VFS_CAP_DELEGATES_DAC) ? 1 : 0;
} /* chimera_vfs_gate_needed_dac */

SYMBOL_EXPORT int
chimera_vfs_gate_needed_prefix(
    uint64_t                       module_capabilities,
    const struct chimera_vfs_cred *cred)
{
    /* Whether the engine must evaluate path-prefix search (EXECUTE) on
     * lookup.  Everything chimera_vfs_gate_needed_dac() gates is gated here
     * too, plus one case it deliberately exempts: a remote-DAC proxy.  The
     * proxy's server does authorize each wire operation -- but the engine
     * resolves components through the name and attribute caches, so a
     * repeated traversal never reaches the server at all, and the follow-on
     * operation arrives there parent-by-handle with no prefix left to check.
     * Nobody but the engine can evaluate prefix search once resolution is
     * cache-served, so the proxy takes the same engine-side prefix gate as a
     * DELEGATES_DAC passthrough.  Only the lookup gate widens: the per-op
     * data gates stay deferred to the server, preserving
     * rights-bind-at-open (see gate_needed_dac). */
    if (chimera_vfs_gate_needed_dac(module_capabilities, cred)) {
        return 1;
    }

    return (module_capabilities & CHIMERA_VFS_CAP_REMOTE_DAC) &&
           cred->flavor == CHIMERA_VFS_AUTH_UNIX && cred->uid != 0;
} /* chimera_vfs_gate_needed_prefix */

SYMBOL_EXPORT int
chimera_vfs_open_gate_needed(
    uint64_t                       module_capabilities,
    const struct chimera_vfs_cred *cred)
{
    if (chimera_vfs_gate_needed(module_capabilities, cred)) {
        return 1;
    }

    /* Remote-DAC proxy: the server enforces per-op but has no open on the
     * wire to enforce open(2) access against, so the engine gates the open
     * itself from the looked-up attributes -- what a kernel NFS client's
     * ACCESS call at open does.  Root and AUTH_NONE stay exempt.
     *
     * A DELEGATES_DAC passthrough needs the same gate for a POSIX caller:
     * the module opens by handle under a privileged process, so the kernel
     * never evaluates open(2) access for the caller -- and the grant this
     * gate stamps on the handle is what binds I/O rights at open time.
     * Without it the first per-op READ/WRITE gate evaluates the file's
     * CURRENT mode instead, denying a creator its own descriptor on a
     * mode-restricted create (the created-file exemption lives in the open
     * gate) and revoking descriptors on a later chmod. */
    if (!(module_capabilities &
          (CHIMERA_VFS_CAP_REMOTE_DAC | CHIMERA_VFS_CAP_DELEGATES_DAC))) {
        return 0;
    }

    if (cred->flavor != CHIMERA_VFS_AUTH_UNIX || cred->uid == 0) {
        return 0;
    }

    return 1;
} /* chimera_vfs_open_gate_needed */

SYMBOL_EXPORT uint64_t
chimera_vfs_gate_attrs_missing(
    const struct chimera_vfs_attrs *attr,
    uint64_t                        module_capabilities)
{
    uint64_t need = CHIMERA_VFS_ATTR_MODE | CHIMERA_VFS_ATTR_UID |
        CHIMERA_VFS_ATTR_GID;

    if (module_capabilities & CHIMERA_VFS_CAP_ACL_NATIVE) {
        need |= CHIMERA_VFS_ATTR_ACL;
    }

    return need & ~attr->va_set_mask;
} /* chimera_vfs_gate_attrs_missing */

SYMBOL_EXPORT enum chimera_vfs_error
chimera_vfs_gate(
    const struct chimera_vfs_attrs *attr,
    const struct chimera_vfs_cred  *cred,
    uint32_t                        required)
{
    if (required == 0) {
        return CHIMERA_VFS_OK;
    }

    if (chimera_vfs_access_allowed(attr, cred, required)) {
        return CHIMERA_VFS_OK;
    }

    return CHIMERA_VFS_EACCES;
} /* chimera_vfs_gate */

SYMBOL_EXPORT int
chimera_vfs_delete_allowed(
    const struct chimera_vfs_attrs *parent_attr,
    const struct chimera_vfs_attrs *child_attr,
    const struct chimera_vfs_cred  *cred)
{
    int      dc, d, allow;
    uint32_t parent_mode;

    /* NFSv4/Windows: a name may be deleted if the parent grants DELETE_CHILD or
     * the child itself grants DELETE.  On mode-only objects DELETE_CHILD is
     * synthesised from the directory's write+execute bits (see
     * mode_access_check) and DELETE is held implicitly by the child's owner. */
    dc = chimera_vfs_access_allowed(parent_attr, cred, CHIMERA_ACE_DELETE_CHILD);
    d  = child_attr &&
        chimera_vfs_access_allowed(child_attr, cred, CHIMERA_ACE_DELETE);

    allow = dc || d;

    if (!allow) {
        return 0;
    }

    /* POSIX sticky directory (S_ISVTX): even with delete rights, only the
     * child's owner, the directory's owner, or root may remove the entry. */
    parent_mode = (parent_attr->va_set_mask & CHIMERA_VFS_ATTR_MODE) ?
        parent_attr->va_mode : 0;

    if (parent_mode & S_ISVTX) {
        uint64_t child_uid = (child_attr &&
                              (child_attr->va_set_mask & CHIMERA_VFS_ATTR_UID)) ?
            child_attr->va_uid : (uint64_t) -1;
        uint64_t parent_uid = (parent_attr->va_set_mask & CHIMERA_VFS_ATTR_UID) ?
            parent_attr->va_uid : (uint64_t) -1;

        if (cred->uid != 0 &&
            (uint64_t) cred->uid != child_uid &&
            (uint64_t) cred->uid != parent_uid) {
            return 0;
        }
    }

    return 1;
} /* chimera_vfs_delete_allowed */
