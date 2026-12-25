// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#include <stdio.h>
#include <string.h>
#include <stdlib.h>
#include <sys/stat.h>
#ifdef _WIN32
#include "common/platform.h"
#endif /* ifdef _WIN32 */
#include "vfs_procs.h"
#include "vfs_claim.h"
#include "vfs/vfs_pnfs.h"
#include "vfs_internal.h"
#include "vfs_release.h"
#include "vfs_attr_cache.h"
#include "sdk/vfs_access.h"
#include "sdk/vfs_acl.h"
#include "sdk/vfs_sid.h"
#include "common/misc.h"
#include "common/macros.h"

/*
 * Map the attributes a SETATTR is changing to the canonical ACE rights the
 * caller must hold.  A chmod (or an explicit ACL set) rewrites the special-who
 * ACEs, so it is treated as an ACL write; chown/chgrp require WRITE_OWNER; a
 * size change is a data write; a metadata-time set requires WRITE_ATTRIBUTES,
 * except utimes-to-now ("touch"), which a data writer is allowed to do.
 *
 * `cur` is the object's current attributes (NULL if not yet fetched).  When
 * present, an owner/group field set to the value it already holds is not a
 * change and does not require WRITE_OWNER -- which matters because a SET_INFO
 * security descriptor commonly restates the existing owner alongside a DACL,
 * and the owner holds WRITE_ACL but not WRITE_OWNER implicitly.  The native
 * owner/group SID companions follow the same rule: restating the SID the
 * object already carries is not a chown.
 */
static uint32_t
chimera_vfs_setattr_required(
    const struct chimera_vfs_attrs *set_attr,
    const struct chimera_vfs_attrs *cur)
{
    uint64_t m        = set_attr->va_set_mask;
    uint32_t required = 0;
    int      chowns;

    if (m & (CHIMERA_VFS_ATTR_ACL | CHIMERA_VFS_ATTR_MODE)) {
        required |= CHIMERA_ACE_WRITE_ACL;
    }

    chowns = ((m & CHIMERA_VFS_ATTR_UID) &&
              !(cur && (cur->va_set_mask & CHIMERA_VFS_ATTR_UID) &&
                cur->va_uid == set_attr->va_uid)) ||
        ((m & CHIMERA_VFS_ATTR_GID) &&
         !(cur && (cur->va_set_mask & CHIMERA_VFS_ATTR_GID) &&
           cur->va_gid == set_attr->va_gid)) ||
        ((m & CHIMERA_VFS_ATTR_OWNER_SID) &&
         !(cur && (cur->va_set_mask & CHIMERA_VFS_ATTR_OWNER_SID) &&
           chimera_sid_equal(cur->va_owner_sid, set_attr->va_owner_sid))) ||
        ((m & CHIMERA_VFS_ATTR_GROUP_SID) &&
         !(cur && (cur->va_set_mask & CHIMERA_VFS_ATTR_GROUP_SID) &&
           chimera_sid_equal(cur->va_group_sid, set_attr->va_group_sid)));

    if (chowns) {
        required |= CHIMERA_ACE_WRITE_OWNER;
    }

    if (m & CHIMERA_VFS_ATTR_SIZE) {
        required |= CHIMERA_ACE_WRITE_DATA;
    }

    if (m & CHIMERA_VFS_ATTR_DOS_ATTRIBUTES) {
        required |= CHIMERA_ACE_WRITE_ATTRIBUTES;
    }

    if (m & CHIMERA_VFS_ATTR_ATIME) {
        required |= (set_attr->va_atime.tv_nsec == CHIMERA_VFS_TIME_NOW) ?
            CHIMERA_ACE_WRITE_DATA : CHIMERA_ACE_WRITE_ATTRIBUTES;
    }

    if (m & CHIMERA_VFS_ATTR_MTIME) {
        required |= (set_attr->va_mtime.tv_nsec == CHIMERA_VFS_TIME_NOW) ?
            CHIMERA_ACE_WRITE_DATA : CHIMERA_ACE_WRITE_ATTRIBUTES;
    }

    /* A birth time (SMB CreationTime, NFSv4 time_create) has no "touch" form
     * a data writer may use: setting it is an attribute write (RFC 7530
     * 6.2.1.3.1), so only the owner, through the timestamp exemption in the
     * gate, or a WRITE_ATTRIBUTES grant may do it.  TIME_OMIT leaves it
     * alone. */
    if ((m & CHIMERA_VFS_ATTR_BTIME) &&
        set_attr->va_btime.tv_nsec != CHIMERA_VFS_TIME_OMIT) {
        required |= CHIMERA_ACE_WRITE_ATTRIBUTES;
    }

    return required;
} /* chimera_vfs_setattr_required */

/*
 * Map a denied setattr to the POSIX errno.  Operations that require ownership
 * of the file -- chmod (mode/ACL), chown/chgrp (uid/gid), and setting a
 * timestamp to an explicit value -- fail with EPERM for a non-owner without
 * privilege.  Operations that merely require write permission -- truncate
 * (size) and setting a timestamp to "now" -- fail with EACCES.  When both
 * classes are present, the ownership requirement dominates (EPERM).
 */
/* Is `cred` a member of group `gid` (primary or supplementary)? */
static int
chimera_vfs_setattr_cred_in_group(
    const struct chimera_vfs_cred *cred,
    uint64_t                       gid)
{
    if ((uint64_t) cred->gid == gid) {
        return 1;
    }
    for (uint32_t i = 0; i < cred->ngids; i++) {
        if ((uint64_t) cred->gids[i] == gid) {
            return 1;
        }
    }
    return 0;
} /* chimera_vfs_setattr_cred_in_group */

/*
 * POSIX chown(2) eligibility for a non-privileged caller against the file's
 * current owner/group.  Only the super-user may change the owner (uid); the
 * group (gid) may be changed only by the file's owner and only to a group in
 * the caller's group set.  A field left unset, or set to its current value, is
 * not a change.  The native owner/group SID companions are governed as part
 * of the identity they accompany: naming one is a chown for the ownership
 * test, and the owner may attach, restate or clear its SID but not replace a
 * stored owner SID with a different one.  Returns CHIMERA_VFS_OK when
 * permitted, else CHIMERA_VFS_EPERM.
 */
static enum chimera_vfs_error
chimera_vfs_setattr_chown_check(
    const struct chimera_vfs_cred  *cred,
    const struct chimera_vfs_attrs *set_attr,
    const struct chimera_vfs_attrs *cur)
{
    uint64_t m  = set_attr->va_set_mask;
    int has_uid = (m & CHIMERA_VFS_ATTR_UID) != 0;
    int has_gid = (m & CHIMERA_VFS_ATTR_GID) != 0;
    int has_sid = (m & (CHIMERA_VFS_ATTR_OWNER_SID |
                        CHIMERA_VFS_ATTR_GROUP_SID)) != 0;

    if (cred->uid == 0) {
        return CHIMERA_VFS_OK;
    }

    /* chown(path, -1, -1) names no owner, group or SID and is always
     * permitted. */
    if (!has_uid && !has_gid && !has_sid) {
        return CHIMERA_VFS_OK;
    }

    /* To perform any chown a non-privileged caller must own the file. */
    if (!(cur->va_set_mask & CHIMERA_VFS_ATTR_UID) ||
        (uint64_t) cred->uid != cur->va_uid) {
        return CHIMERA_VFS_EPERM;
    }

    /* The owner may not change the owner (uid) to a different value. */
    if (has_uid &&
        (cur->va_set_mask & CHIMERA_VFS_ATTR_UID) &&
        set_attr->va_uid != cur->va_uid) {
        return CHIMERA_VFS_EPERM;
    }

    /* Nor replace a native owner SID the object already carries with a
    * different one: that names another Windows principal as owner, which is
    * an ownership change (Windows demands WRITE_OWNER for it as well).
    * Attaching a SID to an object that has none, restating it, or clearing
    * it leaves the identity the uid names and is permitted -- a domain user
    * saving a DACL on a file created over NFS relies on the attach. */
    if ((m & CHIMERA_VFS_ATTR_OWNER_SID) &&
        (cur->va_set_mask & CHIMERA_VFS_ATTR_OWNER_SID) &&
        chimera_sid_present(set_attr->va_owner_sid) &&
        !chimera_sid_equal(cur->va_owner_sid, set_attr->va_owner_sid)) {
        return CHIMERA_VFS_EPERM;
    }

    /* The owner may change the group only to one it is a member of.  The
     * group SID follows the gid and needs no rule of its own. */
    if (has_gid &&
        (cur->va_set_mask & CHIMERA_VFS_ATTR_GID) &&
        set_attr->va_gid != cur->va_gid &&
        !chimera_vfs_setattr_cred_in_group(cred, set_attr->va_gid)) {
        return CHIMERA_VFS_EPERM;
    }

    return CHIMERA_VFS_OK;
} /* chimera_vfs_setattr_chown_check */

/*
 * NFSv4 ACL_WRITE_OWNER eligibility for a non-owner who has been granted the
 * WRITE_OWNER right by an explicit ACE.  Unlike POSIX chown(2) (which lets only
 * the super-user change the uid), WRITE_OWNER lets the holder "take" the object:
 * but, following the BSD/Solaris NFSv4 implementations, only to its own identity
 * -- the new uid must equal the caller's uid, and the new gid must be a group
 * the caller is a member of.  A field left unset, or restated to its current
 * value, is not a change.  A native owner/group SID is accepted only as a
 * restatement of the stored one or as the companion of a uid (gid) the caller
 * is taking to its own identity in the same call: the engine cannot compare a
 * SID with the caller, so the numeric identity vouches for it.  Returns
 * CHIMERA_VFS_OK when permitted, else EPERM.
 */
static enum chimera_vfs_error
chimera_vfs_setattr_write_owner_check(
    const struct chimera_vfs_cred  *cred,
    const struct chimera_vfs_attrs *set_attr,
    const struct chimera_vfs_attrs *cur)
{
    uint64_t m = set_attr->va_set_mask;

    if ((m & CHIMERA_VFS_ATTR_UID) &&
        !(cur && (cur->va_set_mask & CHIMERA_VFS_ATTR_UID) &&
          cur->va_uid == set_attr->va_uid) &&
        set_attr->va_uid != (uint64_t) cred->uid) {
        return CHIMERA_VFS_EPERM;
    }

    if ((m & CHIMERA_VFS_ATTR_GID) &&
        !(cur && (cur->va_set_mask & CHIMERA_VFS_ATTR_GID) &&
          cur->va_gid == set_attr->va_gid) &&
        !chimera_vfs_setattr_cred_in_group(cred, set_attr->va_gid)) {
        return CHIMERA_VFS_EPERM;
    }

    if ((m & CHIMERA_VFS_ATTR_OWNER_SID) &&
        !(cur && (cur->va_set_mask & CHIMERA_VFS_ATTR_OWNER_SID) &&
          chimera_sid_equal(cur->va_owner_sid, set_attr->va_owner_sid)) &&
        !((m & CHIMERA_VFS_ATTR_UID) &&
          set_attr->va_uid == (uint64_t) cred->uid)) {
        return CHIMERA_VFS_EPERM;
    }

    if ((m & CHIMERA_VFS_ATTR_GROUP_SID) &&
        !(cur && (cur->va_set_mask & CHIMERA_VFS_ATTR_GROUP_SID) &&
          chimera_sid_equal(cur->va_group_sid, set_attr->va_group_sid)) &&
        !((m & CHIMERA_VFS_ATTR_GID) &&
          chimera_vfs_setattr_cred_in_group(cred, set_attr->va_gid))) {
        return CHIMERA_VFS_EPERM;
    }

    return CHIMERA_VFS_OK;
} /* chimera_vfs_setattr_write_owner_check */

static enum chimera_vfs_error
chimera_vfs_setattr_denied_error(
    const struct chimera_vfs_attrs *set_attr,
    const struct chimera_vfs_attrs *cur)
{
    uint64_t m = set_attr->va_set_mask;

    if (m & (CHIMERA_VFS_ATTR_MODE | CHIMERA_VFS_ATTR_ACL |
             CHIMERA_VFS_ATTR_UID | CHIMERA_VFS_ATTR_GID |
             CHIMERA_VFS_ATTR_OWNER_SID | CHIMERA_VFS_ATTR_GROUP_SID)) {
        return CHIMERA_VFS_EPERM;
    }

    if ((m & CHIMERA_VFS_ATTR_ATIME) &&
        set_attr->va_atime.tv_nsec != CHIMERA_VFS_TIME_NOW) {
        return CHIMERA_VFS_EPERM;
    }

    if ((m & CHIMERA_VFS_ATTR_MTIME) &&
        set_attr->va_mtime.tv_nsec != CHIMERA_VFS_TIME_NOW) {
        return CHIMERA_VFS_EPERM;
    }

    if ((m & CHIMERA_VFS_ATTR_BTIME) &&
        set_attr->va_btime.tv_nsec != CHIMERA_VFS_TIME_OMIT) {
        return CHIMERA_VFS_EPERM;
    }

    /* A size change on something that cannot hold one fails on type grounds
     * before permission is ever considered -- Linux vfs_truncate() takes
     * EISDIR/EINVAL first, and the backend applies the same rule once it is
     * reached (memfs_setattr).  Reporting the denial as EACCES here would
     * shadow that with a different, less informative error purely because the
     * caller also lacked write permission.  Only the errno of an
     * already-failing setattr changes: an authorized resize never reaches
     * this path, so a named stream on a directory -- which is sizeable, and
     * whose attributes report the base object's mode -- is unaffected. */
    if ((m & CHIMERA_VFS_ATTR_SIZE) && cur &&
        (cur->va_set_mask & CHIMERA_VFS_ATTR_MODE) &&
        !S_ISREG(cur->va_mode)) {
        return S_ISDIR(cur->va_mode) ? CHIMERA_VFS_EISDIR : CHIMERA_VFS_EINVAL;
    }

    return CHIMERA_VFS_EACCES;
} /* chimera_vfs_setattr_denied_error */

static void
chimera_vfs_setattr_complete(struct chimera_vfs_request *request)
{
    struct chimera_vfs_thread     *thread   = request->thread;
    chimera_vfs_setattr_callback_t callback = request->proto_callback;

    chimera_vfs_io_cover_release(request);

    if (request->status == CHIMERA_VFS_OK) {
        chimera_vfs_attr_cache_insert(thread, thread->vfs->vfs_attr_cache,
                                      request->fh_hash,
                                      request->fh,
                                      request->fh_len,
                                      &request->setattr.r_post_attr);
    }

    chimera_vfs_complete(request);

    if (request->io_pnfs_backing) {
        chimera_vfs_release(thread, request->io_pnfs_backing);
        request->io_pnfs_backing = NULL;
    }

    callback(request->status,
             &request->setattr.r_pre_attr,
             request->setattr.set_attr,
             &request->setattr.r_post_attr,
             request->proto_private_data);

    chimera_vfs_request_free(thread, request);
} /* chimera_vfs_setattr_complete */

/* Only entered after the MDS permission gate and cache recall.  Mutate the
 * backing file first; an error must leave the MDS size unchanged. */
static void
chimera_vfs_setattr_pnfs_trunc_cb(
    enum chimera_vfs_error    error_code,
    struct chimera_vfs_attrs *pre_attr,
    struct chimera_vfs_attrs *set_attr,
    struct chimera_vfs_attrs *post_attr,
    void                     *private_data)
{
    struct chimera_vfs_request *request = private_data;

    if (error_code != CHIMERA_VFS_OK) {
        request->status = error_code;
        request->complete(request);
        return;
    }
    chimera_vfs_dispatch(request);
} /* chimera_vfs_setattr_pnfs_trunc_cb */

static void
chimera_vfs_setattr_pnfs_resolved(
    enum chimera_vfs_error          error_code,
    struct chimera_vfs_open_handle *io_handle,
    int                             redirected,
    void                           *private_data)
{
    struct chimera_vfs_request *request = private_data;
    struct chimera_vfs_attrs   *trunc   = &request->io_pnfs_sync_attr;

    if (error_code != CHIMERA_VFS_OK) {
        request->status = error_code;
        request->complete(request);
        return;
    }
    if (!redirected) {
        chimera_vfs_dispatch(request);
        return;
    }

    request->io_pnfs_backing = io_handle;
    memset(trunc, 0, sizeof(*trunc));
    trunc->va_set_mask = CHIMERA_VFS_ATTR_SIZE;
    trunc->va_size     = request->setattr.set_attr->va_size;
    chimera_vfs_fsetattr(request->thread, request->cred, io_handle, trunc,
                         0, 0, chimera_vfs_setattr_pnfs_trunc_cb, request);
} /* chimera_vfs_setattr_pnfs_resolved */

static void
chimera_vfs_setattr_pnfs_dispatch(struct chimera_vfs_request *request)
{
    struct chimera_vfs_attrs *attr = request->setattr.set_attr;

    if ((attr->va_set_mask & CHIMERA_VFS_ATTR_SIZE) &&
        chimera_vfs_pnfs_io_possible(request->thread, request->setattr.handle)) {
        chimera_vfs_pnfs_resolve_io(request->thread, request->cred,
                                    request->setattr.handle, attr->va_size > 0,
                                    chimera_vfs_setattr_pnfs_resolved, request);
        return;
    }
    chimera_vfs_dispatch(request);
} /* chimera_vfs_setattr_pnfs_dispatch */

static void
chimera_vfs_setattr_take_w(struct chimera_vfs_request *request)
{
    if (!chimera_vfs_backend_has_token(request->thread, request->fh,
                                       request->fh_len)) {
        chimera_vfs_setattr_pnfs_dispatch(request);
        return;
    }
    chimera_vfs_io_cover_acquire(request, request->fh, request->fh_len,
                                 request->fh_hash, CHIMERA_CLAIM_W, true,
                                 CHIMERA_VFS_COVER_UNBOUNDED,
                                 chimera_vfs_setattr_pnfs_dispatch);
} /* chimera_vfs_setattr_take_w */

static void
chimera_vfs_setattr_dispatch(
    struct chimera_vfs_thread        *thread,
    const struct chimera_vfs_cred    *cred,
    struct chimera_vfs_open_handle   *handle,
    struct chimera_vfs_attrs         *set_attr,
    uint64_t                          pre_attr_mask,
    uint64_t                          post_attr_mask,
    chimera_vfs_setattr_callback_t    callback,
    void                             *private_data,
    int                               after_write,
    const struct chimera_claim_actor *actor)
{
    struct chimera_vfs_request *request;

    request = chimera_vfs_request_alloc_by_handle(thread, cred, handle);

    if (CHIMERA_VFS_IS_ERR(request)) {
        callback(CHIMERA_VFS_PTR_ERR(request), NULL, NULL, NULL, private_data);
        return;
    }

    request->opcode         = CHIMERA_VFS_OP_SETATTR;
    request->complete       = chimera_vfs_setattr_complete;
    request->setattr.handle = handle;
    /* Identify the mutating handle so the caching recall below skips a
     * claim anchored to this same handle (the holder is coherent with its own
     * setattr -- the trigger engine's HOLDER-circle op_handle exemption). */
    request->io_handle = handle;
    if (actor) {
        request->io_owner       = *actor;
        request->io_owner_valid = 1;
    }
    request->setattr.set_attr                = set_attr;
    request->setattr.r_pre_attr.va_req_mask  = pre_attr_mask;
    request->setattr.r_pre_attr.va_set_mask  = 0;
    request->setattr.r_post_attr.va_req_mask = post_attr_mask | CHIMERA_VFS_ATTR_MASK_CACHEABLE;
    request->setattr.r_post_attr.va_set_mask = 0;
    request->proto_callback                  = callback;
    request->proto_private_data              = private_data;

    if (after_write) {
        chimera_vfs_dispatch(request);
        return;
    }

    /* Recall flavor depends on whether this setattr changes file *data*:
     *
     *   - A SIZE change (truncate/extend) alters the bytes, so a holder's cached
     *     read data is now stale: recall fully (flush_only = 0 -> break to NONE),
     *     invalidating the read cache.  Retaining R here returns stale bytes
     *     (fsx MAPREAD corruption).
     *   - An attribute-only setattr (mtime/atime/DOS/ACL/owner -- no data change)
     *     must still flush a write-caching holder's dirty pages, because the
     *     resulting mtime bump makes other clients revalidate and re-read from
     *     the backend; but the holder's read cache stays valid (the data did not
     *     change), so flush_only = 1 keeps R|H.  This is what stops a single
     *     client's metadata storm (rewinddir/fsstress Create+SetInfo+Close churn)
     *     from recalling its own lease on every attribute set while preserving
     *     coherence. */
    int flush_only = (set_attr->va_set_mask & CHIMERA_VFS_ATTR_SIZE) ? 0 : 1;

    chimera_vfs_io_recall(request, request->fh, request->fh_len,
                          request->fh_hash, flush_only,
                          chimera_vfs_setattr_take_w);
} /* chimera_vfs_setattr_dispatch */

/*
 * Continuation context for the enforcement pre-step: a getattr+ACL is issued
 * before the mutation so the gate can authorize it, then the real SETATTR is
 * dispatched (or the caller's callback is completed with EACCES).
 */
struct chimera_vfs_setattr_gate {
    struct chimera_vfs_thread      *thread;
    const struct chimera_vfs_cred  *cred;
    struct chimera_vfs_open_handle *handle;
    struct chimera_vfs_attrs       *set_attr;
    uint64_t                        pre_attr_mask;
    uint64_t                        post_attr_mask;
    chimera_vfs_setattr_callback_t  callback;
    void                           *private_data;
    struct chimera_claim_actor      actor;
    int                             actor_valid;
    uint32_t                        granted;
};

_Static_assert(sizeof(struct chimera_vfs_setattr_gate) <= CHIMERA_VFS_GATE_SCRATCH_SIZE,
               "setattr gate context outgrew the request gate scratch area");

static void
chimera_vfs_setattr_gate_complete(
    enum chimera_vfs_error    error_code,
    struct chimera_vfs_attrs *attr,
    void                     *private_data)
{
    struct chimera_vfs_setattr_gate *gate = private_data;
    uint32_t                         required;

    if (error_code != CHIMERA_VFS_OK) {
        gate->callback(error_code, NULL, NULL, NULL, gate->private_data);
        chimera_vfs_gate_scratch_free(gate->thread, gate);
        return;
    }

    /* Recompute against the now-known current attributes so a no-op
     * owner/group restate does not demand WRITE_OWNER. */
    required = chimera_vfs_setattr_required(gate->set_attr, attr);

    /* Rights the caller's protocol granted on this handle are not required
     * again (chimera_vfs_setattr_granted). */
    required &= ~gate->granted;

    /* POSIX: the file's owner (and the super-user) may always update its
     * timestamps -- to an explicit value or to "now" -- regardless of write
     * permission.  For a setattr that changes only timestamps, the owner is
     * therefore unconditionally authorized.
     *
     * The exempt set includes BTIME and CTIME: the SMB
     * SetInfo(FileBasicInformation) path always carries all four timestamps
     * (the untouched ones as TIME_OMIT sentinels), so an owner's plain `touch`
     * arrives with BTIME and CTIME in set_mask.  Excluding them made the
     * exemption miss, leaving required=WRITE_ATTRIBUTES -- a right the
     * mode-only owner is not granted (mode_access_check withholds it,
     * Windows-style) -- so the owner's own touch was denied
     * (STATUS_INTERNAL_ERROR over SMB).  NFS never sets BTIME on a touch,
     * which is why it was unaffected.
     *
     * DOS_ATTRIBUTES is exempt only when it is genuinely a no-op.  Unlike the
     * timestamps it is not always present: MS-FSCC 2.4.7 gives FileAttributes
     * == 0 the meaning "no change" and chimera_smb_unmarshal_basic_info sets
     * the bit only for a non-zero value, so its presence signals either a real
     * attribute change or a client restating the attributes it already sees.
     * Exempting it unconditionally let the first case ride in on the timestamp
     * exemption: an owner's `attrib +h` matched "only timestamps" and skipped
     * the ACL gate, succeeding past an explicit Deny FILE_WRITE_ATTRIBUTES ACE.
     * Compare against the current value instead -- a restate stays a sentinel,
     * a real change faces the gate.  Backends store exactly the settable bits
     * the SMB layer masked on the way in (SPARSE and friends are added by the
     * SMB marshaller, not persisted), so the comparison is exact; a backend
     * that does not report DOS attributes at all leaves the bit unexempt,
     * which errs toward gating. */
    {
        uint64_t       m     = gate->set_attr->va_set_mask;
        int            owner = (gate->cred->uid == 0) ||
            ((attr->va_set_mask & CHIMERA_VFS_ATTR_UID) &&
             (uint64_t) gate->cred->uid == attr->va_uid);

        const uint64_t time_trigger = CHIMERA_VFS_ATTR_ATIME |
            CHIMERA_VFS_ATTR_MTIME |
            CHIMERA_VFS_ATTR_BTIME;
        uint64_t       owner_exempt = time_trigger |
            CHIMERA_VFS_ATTR_CTIME;

        if ((m & CHIMERA_VFS_ATTR_DOS_ATTRIBUTES) &&
            (attr->va_set_mask & CHIMERA_VFS_ATTR_DOS_ATTRIBUTES) &&
            attr->va_dos_attributes == gate->set_attr->va_dos_attributes) {
            owner_exempt |= CHIMERA_VFS_ATTR_DOS_ATTRIBUTES;
        }

        /* Owner setting only timestamps (+ benign SMB sentinels): skip ACL. */
        if (owner && (m & time_trigger) && !(m & ~owner_exempt)) {
            required = 0;
        }

        /* Owner override for a SIZE change, as Linux nfsd applies to
         * truncates (NFSD_MAY_OWNER_OVERRIDE covers them like READ/WRITE):
         * ftruncate(2)/posix_fallocate(2) bound their rights at open, the
         * stateless wire re-checks per operation, and an owner must not
         * lose the ability to resize through a descriptor they legitimately
         * opened.  AUTH_UNIX only, as in the I/O gates -- an SMB caller's
         * rights come from the security descriptor. */
        if (owner &&
            (gate->cred->flags & CHIMERA_VFS_CRED_FLAG_OWNER_OVERRIDE) &&
            gate->cred->flavor == CHIMERA_VFS_AUTH_UNIX &&
            (m & CHIMERA_VFS_ATTR_SIZE)) {
            required &= ~CHIMERA_ACE_WRITE_DATA;
        }
    }

    /* WRITE_OWNER (the chown/chgrp right) is authorized separately below; gate
     * the remaining rights (chmod/ACL/size/timestamp) here. */
    if (chimera_vfs_gate(attr, gate->cred, required & ~CHIMERA_ACE_WRITE_OWNER) != CHIMERA_VFS_OK) {
        gate->callback(chimera_vfs_setattr_denied_error(gate->set_attr, attr),
                       NULL, NULL, NULL, gate->private_data);
        chimera_vfs_gate_scratch_free(gate->thread, gate);
        return;
    }

    /* Authorize an owner/group change.  The POSIX chown(2) rules
     * (chimera_vfs_setattr_chown_check: only root changes uid; the owner may
     * chgrp to a group it belongs to) are always required.  On top of that the
     * caller must hold the chown right: either it is the file's owner (a POSIX
     * owner may chgrp its own object -- on a mode-only object this is the only
     * signal, since Windows withholds the owner's implicit WRITE_OWNER) or an
     * explicit WRITE_OWNER ACE grants it.  This keeps the synthesised-ACL and
     * mode-only (e.g. NFSv3) representations consistent: an owner's POSIX-legal
     * chgrp is permitted in both, while a uid change still demands privilege.
     * The native owner/group SID companions enter the same block, so a
     * SID-only set faces these rules rather than a WRITE_OWNER requirement
     * that nothing else checks. */
    if (gate->set_attr->va_set_mask & (CHIMERA_VFS_ATTR_UID | CHIMERA_VFS_ATTR_GID |
                                       CHIMERA_VFS_ATTR_OWNER_SID |
                                       CHIMERA_VFS_ATTR_GROUP_SID)) {
        int is_owner = (attr->va_set_mask & CHIMERA_VFS_ATTR_UID) &&
            (uint64_t) gate->cred->uid == attr->va_uid;

        /* A non-owner who is not root, but who holds the NFSv4 WRITE_OWNER right
         * via an explicit ACE, is authorized under WRITE_OWNER semantics
         * (chimera_vfs_setattr_write_owner_check: take ownership to one's own
         * uid / a group one belongs to) rather than the POSIX chown(2) rules
         * (which would reject any non-owner change).  This is what lets a
         * WRITE_OWNER-granted user chgrp a file they do not own.  The owner and
         * root keep the POSIX rules (the owner may chgrp to a group it belongs
         * to; only root may change uid). */
        int has_write_owner = !is_owner && gate->cred->uid != 0 &&
            (required & CHIMERA_ACE_WRITE_OWNER) &&
            chimera_vfs_gate(attr, gate->cred, CHIMERA_ACE_WRITE_OWNER) == CHIMERA_VFS_OK;

        if (has_write_owner) {
            if (chimera_vfs_setattr_write_owner_check(gate->cred, gate->set_attr, attr) != CHIMERA_VFS_OK) {
                gate->callback(CHIMERA_VFS_EPERM, NULL, NULL, NULL, gate->private_data);
                chimera_vfs_gate_scratch_free(gate->thread, gate);
                return;
            }
        } else {
            /* POSIX chown(2) rules are always required when a uid/gid is named
             * (even a no-op restate by a non-owner is EPERM).  An actual change
             * (required & WRITE_OWNER) additionally needs the chown right: the
             * caller is the owner, is root, or an explicit WRITE_OWNER ACE
             * grants it.  A no-op restate carries no WRITE_OWNER requirement. */
            if (chimera_vfs_setattr_chown_check(gate->cred, gate->set_attr, attr) != CHIMERA_VFS_OK ||
                ((required & CHIMERA_ACE_WRITE_OWNER) && !is_owner && gate->cred->uid != 0 &&
                 chimera_vfs_gate(attr, gate->cred, CHIMERA_ACE_WRITE_OWNER) != CHIMERA_VFS_OK)) {
                gate->callback(CHIMERA_VFS_EPERM, NULL, NULL, NULL, gate->private_data);
                chimera_vfs_gate_scratch_free(gate->thread, gate);
                return;
            }
        }
    }

    /* A successful change of owner or group by a non-privileged caller clears
     * the set-user-ID and set-group-ID bits of a non-directory (POSIX/Linux
     * kill-priv: don't let a privileged binary survive an ownership change). */
    if (gate->cred->uid != 0 &&
        !(gate->set_attr->va_set_mask & CHIMERA_VFS_ATTR_MODE) &&
        (attr->va_set_mask & CHIMERA_VFS_ATTR_MODE) &&
        (attr->va_mode & S_IFMT) != S_IFDIR &&
        (attr->va_mode & (S_ISUID | S_ISGID))) {
        uint64_t m            = gate->set_attr->va_set_mask;
        int      owner_change =
            ((m & CHIMERA_VFS_ATTR_UID) && (attr->va_set_mask & CHIMERA_VFS_ATTR_UID) &&
             gate->set_attr->va_uid != attr->va_uid) ||
            ((m & CHIMERA_VFS_ATTR_GID) && (attr->va_set_mask & CHIMERA_VFS_ATTR_GID) &&
             gate->set_attr->va_gid != attr->va_gid);

        if (owner_change) {
            gate->set_attr->va_mode      = attr->va_mode & ~(uint64_t) (S_ISUID | S_ISGID);
            gate->set_attr->va_set_mask |= CHIMERA_VFS_ATTR_MODE;
        }
    }

    /* POSIX: when a non-privileged process whose group set does not include the
     * file's owning group chmods a non-directory, the set-group-ID bit is
     * cleared on success (it would otherwise let a user grant themselves the
     * file group's identity on execution). */
    if ((gate->set_attr->va_set_mask & CHIMERA_VFS_ATTR_MODE) &&
        (gate->set_attr->va_mode & S_ISGID) &&
        gate->cred->uid != 0 &&
        (attr->va_set_mask & CHIMERA_VFS_ATTR_MODE) &&
        (attr->va_mode & S_IFMT) != S_IFDIR &&
        (attr->va_set_mask & CHIMERA_VFS_ATTR_GID) &&
        !chimera_vfs_setattr_cred_in_group(gate->cred, attr->va_gid)) {
        gate->set_attr->va_mode &= ~(uint64_t) S_ISGID;
    }

    chimera_vfs_setattr_dispatch(gate->thread, gate->cred, gate->handle,
                                 gate->set_attr, gate->pre_attr_mask,
                                 gate->post_attr_mask, gate->callback,
                                 gate->private_data, 0, gate->actor_valid ? &gate->actor : NULL);
    chimera_vfs_gate_scratch_free(gate->thread, gate);
} /* chimera_vfs_setattr_gate_complete */

static void
chimera_vfs_setattr_common(
    struct chimera_vfs_thread        *thread,
    const struct chimera_vfs_cred    *cred,
    struct chimera_vfs_open_handle   *handle,
    struct chimera_vfs_attrs         *set_attr,
    uint64_t                          pre_attr_mask,
    uint64_t                          post_attr_mask,
    int                               fd_rights,
    uint32_t                          granted,
    chimera_vfs_setattr_callback_t    callback,
    void                             *private_data,
    const struct chimera_claim_actor *actor)
{
    struct chimera_vfs_setattr_gate *gate;
    uint32_t                         required;

    /* Size changes need an engine check even on delegated backends: their
     * ftruncate uses a privileged cached fd, which does not recheck current
     * DAC for a stateless NFS SETATTR or a path-based truncate. Other metadata
     * operations still receive the kernel's per-operation permission checks. */
    if (chimera_vfs_gate_needed(handle->vfs_module->capabilities, cred) ||
        ((set_attr->va_set_mask & CHIMERA_VFS_ATTR_SIZE) &&
         chimera_vfs_gate_needed_dac(handle->vfs_module->capabilities, cred))) {
        /* Preliminary (current attrs unknown): worst-case required set, just to
         * decide whether the pre-step is needed.  The real check in the gate
         * callback recomputes once the current owner/group is known. */
        required = chimera_vfs_setattr_required(set_attr, NULL) & ~granted;

        /* POSIX binds I/O rights at open: a descriptor-originated mutation
         * whose entire requirement is WRITE_DATA (ftruncate,
         * futimens-to-now through a writable descriptor) is authorized by
         * the handle's open-time grant and stays valid across later mode
         * changes.  Only fd_rights callers (chimera_vfs_fsetattr) qualify:
         * path-based setattr (truncate, utimensat) must check the file's
         * current permissions even though the internal path-open may share
         * a cached handle with a user descriptor.  Anything needing more
         * than WRITE_DATA (chmod/chown/explicit timestamps) keeps the
         * per-operation owner rules -- ownership does not bind at open --
         * except the FILE_WRITE_ATTRIBUTES a protocol granted at its own open
         * (`granted`, chimera_vfs_setattr_granted), which is subtracted above. */
        if (fd_rights && required != 0 &&
            (required & ~(uint32_t) CHIMERA_ACE_WRITE_DATA) == 0 &&
            handle->granted_valid && handle->granted_bound &&
            (handle->granted_access & CHIMERA_ACE_WRITE_DATA)) {
            required = 0;
        }

        if (required) {
            gate = chimera_vfs_gate_scratch_alloc(thread);

            gate->thread         = thread;
            gate->cred           = cred;
            gate->handle         = handle;
            gate->set_attr       = set_attr;
            gate->pre_attr_mask  = pre_attr_mask;
            gate->post_attr_mask = post_attr_mask;
            gate->callback       = callback;
            gate->private_data   = private_data;
            gate->actor_valid    = actor != NULL;
            gate->granted        = granted;
            if (actor) {
                gate->actor = *actor;
            }

            chimera_vfs_getattr(thread, cred, handle,
                                CHIMERA_VFS_ATTR_MASK_STAT | CHIMERA_VFS_ATTR_ACL |
                                CHIMERA_VFS_ATTR_OWNER_SID |
                                CHIMERA_VFS_ATTR_GROUP_SID,
                                chimera_vfs_setattr_gate_complete, gate);
            return;
        }
    }

    chimera_vfs_setattr_dispatch(thread, cred, handle, set_attr,
                                 pre_attr_mask, post_attr_mask,
                                 callback, private_data, 0, actor);
} /* chimera_vfs_setattr_common */

SYMBOL_EXPORT void
chimera_vfs_setattr(
    struct chimera_vfs_thread      *thread,
    const struct chimera_vfs_cred  *cred,
    struct chimera_vfs_open_handle *handle,
    struct chimera_vfs_attrs       *set_attr,
    uint64_t                        pre_attr_mask,
    uint64_t                        post_attr_mask,
    chimera_vfs_setattr_callback_t  callback,
    void                           *private_data)
{
    chimera_vfs_setattr_common(thread, cred, handle, set_attr,
                               pre_attr_mask, post_attr_mask, 0, 0,
                               callback, private_data, NULL);
} /* chimera_vfs_setattr */

/* Descriptor-originated setattr (ftruncate/futimens family): mutations whose
 * whole requirement is WRITE_DATA are authorized by the descriptor's
 * open-time grant (POSIX rights retention) instead of the file's current
 * mode.  Everything else behaves exactly like chimera_vfs_setattr. */
SYMBOL_EXPORT void
chimera_vfs_fsetattr(
    struct chimera_vfs_thread      *thread,
    const struct chimera_vfs_cred  *cred,
    struct chimera_vfs_open_handle *handle,
    struct chimera_vfs_attrs       *set_attr,
    uint64_t                        pre_attr_mask,
    uint64_t                        post_attr_mask,
    chimera_vfs_setattr_callback_t  callback,
    void                           *private_data)
{
    chimera_vfs_setattr_common(thread, cred, handle, set_attr,
                               pre_attr_mask, post_attr_mask, 1, 0,
                               callback, private_data, NULL);
} /* chimera_vfs_fsetattr */

SYMBOL_EXPORT void
chimera_vfs_fsetattr_owned(
    struct chimera_vfs_thread        *thread,
    const struct chimera_vfs_cred    *cred,
    struct chimera_vfs_open_handle   *handle,
    struct chimera_vfs_attrs         *set_attr,
    uint64_t                          pre_attr_mask,
    uint64_t                          post_attr_mask,
    chimera_vfs_setattr_callback_t    callback,
    void                             *private_data,
    const struct chimera_claim_actor *actor)
{
    chimera_vfs_setattr_common(thread, cred, handle, set_attr,
                               pre_attr_mask, post_attr_mask, 1, 0,
                               callback, private_data, actor);
} /* chimera_vfs_fsetattr_owned */

SYMBOL_EXPORT void
chimera_vfs_setattr_owned(
    struct chimera_vfs_thread        *thread,
    const struct chimera_vfs_cred    *cred,
    struct chimera_vfs_open_handle   *handle,
    struct chimera_vfs_attrs         *set_attr,
    uint64_t                          pre_attr_mask,
    uint64_t                          post_attr_mask,
    chimera_vfs_setattr_callback_t    callback,
    void                             *private_data,
    const struct chimera_claim_actor *actor)
{
    chimera_vfs_setattr_common(thread, cred, handle, set_attr,
                               pre_attr_mask, post_attr_mask, 0, 0,
                               callback, private_data, actor);
} /* chimera_vfs_setattr_owned */

/* A setattr whose caller's protocol granted it access on this handle in its
 * own access model, as SMB grants it at CREATE.  Only FILE_WRITE_ATTRIBUTES is
 * taken from `granted`: it is not required again of the object's ACL or mode,
 * so its holder may set explicit times and DOS attributes whoever owns the
 * object.  Any other bit is ignored, so a grant of WRITE_ACL or WRITE_OWNER
 * never skips the ownership rules.  `granted` only lifts that requirement:
 * nothing here refuses a setattr because its right is missing from `granted`,
 * and the rest is judged against the object as chimera_vfs_fsetattr_owned
 * (fd_rights) or chimera_vfs_setattr_owned judges it.  On a backend that
 * delegates DAC (CHIMERA_VFS_CAP_DELEGATES_DAC) the engine's gate does not run
 * for these setattrs, so `granted` has no effect there. */
SYMBOL_EXPORT void
chimera_vfs_setattr_granted(
    struct chimera_vfs_thread        *thread,
    const struct chimera_vfs_cred    *cred,
    struct chimera_vfs_open_handle   *handle,
    struct chimera_vfs_attrs         *set_attr,
    uint64_t                          pre_attr_mask,
    uint64_t                          post_attr_mask,
    int                               fd_rights,
    uint32_t                          granted,
    chimera_vfs_setattr_callback_t    callback,
    void                             *private_data,
    const struct chimera_claim_actor *actor)
{
    chimera_vfs_setattr_common(thread, cred, handle, set_attr,
                               pre_attr_mask, post_attr_mask, !!fd_rights,
                               granted & CHIMERA_ACE_WRITE_ATTRIBUTES,
                               callback, private_data, actor);
} /* chimera_vfs_setattr_granted */

/* Publish metadata for an already authorized data mutation.  The original
 * operation owns its MDS claim until this finishes: do not re-authorize an
 * explicit mtime as a client SETATTR, recall that claim, or truncate the DS. */
SYMBOL_EXPORT void
chimera_vfs_setattr_after_write(
    struct chimera_vfs_thread      *thread,
    const struct chimera_vfs_cred  *cred,
    struct chimera_vfs_open_handle *handle,
    struct chimera_vfs_attrs       *set_attr,
    uint64_t                        pre_attr_mask,
    uint64_t                        post_attr_mask,
    chimera_vfs_setattr_callback_t  callback,
    void                           *private_data)
{
    chimera_vfs_setattr_dispatch(thread, cred, handle, set_attr,
                                 pre_attr_mask, post_attr_mask,
                                 callback, private_data, 1, NULL);
} /* chimera_vfs_setattr_after_write */
