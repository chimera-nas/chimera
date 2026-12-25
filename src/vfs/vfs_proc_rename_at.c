// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#include <stdlib.h>
#include "vfs_procs.h"
#include "vfs_claim.h"
#include "vfs_internal.h"
#include "vfs_mount_table.h"
#include "vfs_name_cache.h"
#include "vfs_attr_cache.h"
#include "vfs_notify.h"
#include "vfs_unlink_track.h"
#include "sdk/vfs_access.h"
#include "sdk/vfs_acl.h"
#include "common/macros.h"

static void
chimera_vfs_rename_at_complete(struct chimera_vfs_request *request)
{
    struct chimera_vfs_thread       *thread     = request->thread;
    struct chimera_vfs_name_cache   *name_cache = thread->vfs->vfs_name_cache;
    struct chimera_vfs_attr_cache   *attr_cache = thread->vfs->vfs_attr_cache;
    chimera_vfs_rename_at_callback_t callback   = request->proto_callback;

    chimera_vfs_io_cover_release(request);
    request->io_cover_file          = request->rename_at.w_first_file;
    request->rename_at.w_first_file = NULL;
    chimera_vfs_io_cover_release(request);

    if (request->status == CHIMERA_VFS_OK) {
        int cross_dir = (request->fh_len != request->rename_at.new_fhlen) ||
            memcmp(request->fh, request->rename_at.new_fh,
                   request->fh_len) != 0;

        /* SMB3 directory-lease self-exemption: spare the directory lease named
         * by the operating open's ParentLeaseKey (set by the SMB rename path)
         * from the RENAMED break.  For a same-dir rename this spares the one
         * dir; for a cross-dir rename it spares whichever parent's lease the key
         * matches (the source, since the open lived there), naturally breaking
         * the other.  NULL caller (NFS/S3) breaks every directory lease. */
        uint64_t skip_lo = 0, skip_hi = 0;
        bool     has_skip = request->rename_at.parent_lease_skip_valid;

        if (has_skip) {
            memcpy(&skip_lo, request->rename_at.parent_lease_skip, 8);
            memcpy(&skip_hi, request->rename_at.parent_lease_skip + 8, 8);
        }

        /* Which NAME filter sees this is decided by the renamed object's
         * type (MS-FSCC 2.7.1), not by the fact that it was a rename. */
        uint32_t rn_class =
            (request->rename_at.flags & CHIMERA_VFS_RENAME_SRC_IS_DIR)
            ? CHIMERA_VFS_NOTIFY_RENAMED_DIR : CHIMERA_VFS_NOTIFY_RENAMED;

        if (!cross_dir) {
            /* Intra-directory rename: a single RENAMED event on the
             * directory carrying both old and new names. */
            chimera_vfs_notify_emit_lease(thread->vfs->vfs_notify,
                                          request->fh,
                                          request->fh_len,
                                          rn_class,
                                          request->rename_at.new_name,
                                          request->rename_at.new_namelen,
                                          request->rename_at.name,
                                          request->rename_at.namelen,
                                          skip_lo, skip_hi, has_skip);
        } else {
            /* Cross-directory rename: source dir sees the OLD name only,
             * destination sees the NEW name only. */
            chimera_vfs_notify_emit_lease(thread->vfs->vfs_notify,
                                          request->fh,
                                          request->fh_len,
                                          rn_class,
                                          NULL, 0,
                                          request->rename_at.name,
                                          request->rename_at.namelen,
                                          skip_lo, skip_hi, has_skip);
            chimera_vfs_notify_emit_lease(thread->vfs->vfs_notify,
                                          request->rename_at.new_fh,
                                          request->rename_at.new_fhlen,
                                          rn_class,
                                          request->rename_at.new_name,
                                          request->rename_at.new_namelen,
                                          NULL, 0,
                                          skip_lo, skip_hi, has_skip);
        }

        /* Remove cache entries for both old and new paths.
         * We don't insert a negative entry for the old path because
         * if the source and destination are hard links to the same inode,
         * the backend may treat the rename as a no-op and leave both
         * paths valid. Inserting a negative entry would incorrectly
         * mark the old path as deleted. */

        chimera_vfs_name_cache_remove(name_cache,
                                      request->fh_hash,
                                      request->fh,
                                      request->fh_len,
                                      request->rename_at.name_hash,
                                      request->rename_at.name,
                                      request->rename_at.namelen);

        chimera_vfs_name_cache_remove(name_cache,
                                      request->rename_at.new_fh_hash,
                                      request->rename_at.new_fh,
                                      request->rename_at.new_fhlen,
                                      request->rename_at.new_name_hash,
                                      request->rename_at.new_name,
                                      request->rename_at.new_namelen);

        /* A rename mutates both parent directories' attributes (mtime/ctime,
         * and on a cross-directory directory move their link counts).  Refresh
         * the attr cache with the post-rename attributes the backend reported,
         * or a subsequent getattr/stat would serve a stale nlink/timestamp.
         * For a same-directory rename both FHs are identical and the second
         * insert simply re-inserts the same fresh entry. */
        chimera_vfs_attr_cache_insert(thread, attr_cache,
                                      request->fh_hash,
                                      request->fh,
                                      request->fh_len,
                                      &request->rename_at.r_fromdir_post_attr);

        chimera_vfs_attr_cache_insert(thread, attr_cache,
                                      request->rename_at.new_fh_hash,
                                      request->rename_at.new_fh,
                                      request->rename_at.new_fhlen,
                                      &request->rename_at.r_todir_post_attr);

        /* A rename that replaced an existing destination changed that inode's
         * link count -- a hard-link survivor drops to nlink-1, or it was the
         * last link and is now gone.  Its file handle is stable across the
         * rename, so an attr-cache entry keyed by it now holds a stale nlink.
         * Invalidate it by inserting a STAT-less entry for its FH, which evicts
         * the prior one (same mechanism the unlink path uses in
         * vfs_proc_remove_at for hard-link survivors). */
        if (request->rename_at.target_fh_len > 0) {
            struct chimera_vfs_attrs inval;

            inval.va_req_mask = 0;
            inval.va_set_mask = 0;
            chimera_vfs_attr_cache_insert(
                thread, attr_cache,
                chimera_vfs_hash(request->rename_at.target_fh,
                                 request->rename_at.target_fh_len),
                request->rename_at.target_fh,
                request->rename_at.target_fh_len,
                &inval);
        }

        /* The renamed object's OWN attributes moved too: POSIX marks its
         * status-change time, and a cross-directory move of a directory also
         * re-homes its "..".  Its file handle is stable across the rename, so
         * an attr-cache entry keyed by it now holds a stale ctime and a
         * getattr served from the cache reports the pre-rename value.  Evict
         * it the same way the replaced destination is evicted just above.
         *
         * Caught by the FUSE model cell, whose kernel stand-in caches nothing:
         * a stat three steps after the rename still reported the old ctime,
         * and the next stat past the eviction reported the new one, so a
         * timestamp the model holds constant appeared to move.
         *
         * Best-effort in the same sense as the destination: source_fh is
         * resolved only when the lease subsystem is active (see
         * chimera_vfs_rename_at_recall_source).  Without it there is no handle
         * to key the eviction on. */
        if (request->rename_at.source_fh_len > 0) {
            struct chimera_vfs_attrs sinval;

            sinval.va_req_mask = 0;
            sinval.va_set_mask = 0;
            chimera_vfs_attr_cache_insert(
                thread, attr_cache,
                chimera_vfs_hash(request->rename_at.source_fh,
                                 request->rename_at.source_fh_len),
                request->rename_at.source_fh,
                request->rename_at.source_fh_len,
                &sinval);
        }

        /* A cross-directory move of a directory re-homes its ".." entry to the
         * new parent.  The name cache keys ".." under the moved directory's own
         * FH (unchanged by the rename), so a ".." lookup cached before the move
         * would still resolve to the old parent.  Drop that entry; the backend
         * resolves ".." authoritatively from the moved directory on the next
         * lookup.  source_fh is the moved object's FH resolved during the
         * delegation-recall pre-step. */
        if (cross_dir && request->rename_at.source_fh_len > 0) {
            static const char dotdot[2] = { '.', '.' };

            chimera_vfs_name_cache_remove(name_cache,
                                          chimera_vfs_hash(request->rename_at.source_fh,
                                                           request->rename_at.source_fh_len),
                                          request->rename_at.source_fh,
                                          request->rename_at.source_fh_len,
                                          chimera_vfs_hash(dotdot, 2),
                                          dotdot,
                                          2);
        }
    }

    chimera_vfs_complete(request);

    callback(request->status,
             &request->rename_at.r_fromdir_pre_attr,
             &request->rename_at.r_fromdir_post_attr,
             &request->rename_at.r_todir_pre_attr,
             &request->rename_at.r_todir_post_attr,
             request->proto_private_data);

    chimera_vfs_request_free(request->thread, request);
} /* chimera_vfs_rename_at_complete */

/*
 * Recall any delegation/oplock on the doomed destination (the file being
 * overwritten, if any) before it is replaced, then perform the rename.
 */
/* True when file handle a sorts before b: one fixed order for every node. */
static bool
chimera_vfs_rename_fh_before(
    const uint8_t *a,
    int            alen,
    const uint8_t *b,
    int            blen)
{
    int n = alen < blen ? alen : blen;
    int c = memcmp(a, b, n);

    return c < 0 || (c == 0 && alen < blen);
} /* chimera_vfs_rename_fh_before */

static void
chimera_vfs_rename_at_w_second(struct chimera_vfs_request *request)
{
    /* Keep the first hold aside (NULL when the first file was gated out): the
     * second take reuses io_cover_file. */
    request->rename_at.w_first_file = request->io_cover_file;
    request->io_cover_file          = NULL;
    request->io_cover_mode          = request->rename_at.w_second_mode;
    chimera_vfs_io_cover_acquire(request, request->rename_at.w_second_fh,
                                 request->rename_at.w_second_fh_len,
                                 chimera_vfs_hash(request->rename_at.w_second_fh,
                                                  request->rename_at.w_second_fh_len),
                                 CHIMERA_CLAIM_W, true,
                                 CHIMERA_VFS_COVER_UNBOUNDED,
                                 chimera_vfs_dispatch);
} /* chimera_vfs_rename_at_w_second */

/* W on the renamed file and on the file the rename replaces, taken in file
 * handle order.  Two nodes renaming files over each other would otherwise
 * each hold one and wait for the other: a recall of a token waits for the
 * operation that holds W (bl_target_locked), so the wait would never end. */
static void
chimera_vfs_rename_at_take_w(struct chimera_vfs_request *request)
{
    const uint8_t *src     = request->rename_at.source_fh;
    int            src_len = request->rename_at.source_fh_len;
    const uint8_t *tgt     = request->rename_at.target_fh;
    int            tgt_len = request->rename_at.target_fh_len;
    const uint8_t *first, *second = NULL;
    int            first_len, second_len = 0;
    uint32_t       first_mode, second_mode = 0;

    /* Only a module that keeps the token needs W on the files. */
    if (!chimera_vfs_backend_has_token(request->thread, request->fh,
                                       request->fh_len)) {
        chimera_vfs_dispatch(request);
        return;
    }

    if (src_len > 0 && tgt_len > 0 &&
        (src_len != tgt_len || memcmp(src, tgt, src_len) != 0)) {
        if (chimera_vfs_rename_fh_before(src, src_len, tgt, tgt_len)) {
            first  = src; first_len = src_len; first_mode = request->rename_at.source_mode;
            second = tgt; second_len = tgt_len; second_mode = request->rename_at.target_mode;
        } else {
            first  = tgt; first_len = tgt_len; first_mode = request->rename_at.target_mode;
            second = src; second_len = src_len; second_mode = request->rename_at.source_mode;
        }
    } else if (src_len > 0) {
        first = src; first_len = src_len; first_mode = request->rename_at.source_mode;
    } else if (tgt_len > 0) {
        first = tgt; first_len = tgt_len; first_mode = request->rename_at.target_mode;
    } else {
        chimera_vfs_dispatch(request);
        return;
    }

    if (second) {
        request->rename_at.w_second_fh     = second;
        request->rename_at.w_second_fh_len = second_len;
        request->rename_at.w_second_mode   = second_mode;
    }
    request->io_cover_mode = first_mode;
    chimera_vfs_io_cover_acquire(request, first, first_len,
                                 chimera_vfs_hash(first, first_len),
                                 CHIMERA_CLAIM_W, true,
                                 CHIMERA_VFS_COVER_UNBOUNDED,
                                 second ? chimera_vfs_rename_at_w_second
                                        : chimera_vfs_dispatch);
} /* chimera_vfs_rename_at_take_w */

static void
chimera_vfs_rename_at_recall_target(struct chimera_vfs_request *request)
{
    if (request->rename_at.target_no_recall) {
        /* Found only to take W on it: the caller did not ask for a recall. */
        chimera_vfs_rename_at_take_w(request);
        return;
    }

    chimera_vfs_io_recall(request,
                          request->rename_at.target_fh,
                          request->rename_at.target_fh_len,
                          request->rename_at.target_fh_len ?
                          chimera_vfs_hash(request->rename_at.target_fh,
                                           request->rename_at.target_fh_len) : 0,
                          0 /* namespace recall: revoke fully */,
                          chimera_vfs_rename_at_take_w);
} /* chimera_vfs_rename_at_recall_target */

/*
 * The source file is being moved: renaming it changes its ctime and directory
 * linkage, which invalidates a delegation holder's cached state, so recall any
 * delegation on it first (matching the Linux VFS, which breaks the source
 * lease on rename).  Then fall through to the destination recall.
 */
static void
chimera_vfs_rename_at_source_lookup_complete(
    enum chimera_vfs_error    error_code,
    struct chimera_vfs_attrs *attr,
    void                     *private_data)
{
    struct chimera_vfs_request *request = private_data;

    if (error_code == CHIMERA_VFS_OK && attr->va_fh_len) {
        memcpy(request->rename_at.source_fh, attr->va_fh, attr->va_fh_len);
        request->rename_at.source_fh_len = attr->va_fh_len;
        request->rename_at.source_mode   =
            (attr->va_set_mask & CHIMERA_VFS_ATTR_MODE) ? (attr->va_mode & S_IFMT) : 0;

        /* How hard to recall the source's caching holders depends on the caller:
         *
         *  - SMB (op_handle != NULL): the renamed file SURVIVES with its data
         *    intact -- only the name/handle binding is invalidated -- so an SMB
         *    v2 lease is broken with a SINGLE handle recall (RH->R), preserving
         *    the read cache.  A full revoke would cascade RH->R->NONE, sending
         *    two break notifications where the client expects one
         *    (smb2.lease.v2_rename).
         *
         *  - NFS / S3 (op_handle == NULL): an NFSv4 delegation on the source must
         *    be RECALLED outright on rename (RFC 7530 namespace recall) -- there
         *    is no "keep the read cache" downgrade for a delegation, and the
         *    explicit NFSv4-rename recall does not cover every backend/path -- so
         *    fall back to a full revoke (retain NONE).  Single-stepping a
         *    delegation to R here would leave it un-recalled and the client
         *    would never see CB_RECALL (pynfs DELEG6/17/18).
         *
         * The doomed DESTINATION (recall_target) is always destroyed and so is
         * always fully revoked. */
        if (request->io_handle) {
            chimera_vfs_io_recall_single(request,
                                         request->rename_at.source_fh,
                                         request->rename_at.source_fh_len,
                                         chimera_vfs_hash(request->rename_at.source_fh,
                                                          request->rename_at.source_fh_len),
                                         CHIMERA_CLAIM_CR,
                                         chimera_vfs_rename_at_recall_target);
        } else {
            chimera_vfs_io_recall(request,
                                  request->rename_at.source_fh,
                                  request->rename_at.source_fh_len,
                                  chimera_vfs_hash(request->rename_at.source_fh,
                                                   request->rename_at.source_fh_len),
                                  0 /* namespace recall: revoke fully */,
                                  chimera_vfs_rename_at_recall_target);
        }
    } else {
        /* Source not resolvable (e.g. ENOENT); the backend rename will return
         * the appropriate error.  Just recall the destination and proceed. */
        request->rename_at.source_fh_len = 0;
        chimera_vfs_rename_at_recall_target(request);
    }
} /* chimera_vfs_rename_at_source_lookup_complete */

/* Recall the source file being moved, then (via the chain above) the target.
 * The source FH is resolved only when the lease subsystem is active; otherwise
 * we go straight to the destination recall (which fast-paths to dispatch when
 * there is nothing to break).  Uses the source dir FH / cred / name stashed on
 * the request so it can run after an optional target-FH resolution. */
static void
chimera_vfs_rename_at_recall_source(struct chimera_vfs_request *request)
{
    struct chimera_vfs_thread *thread = request->thread;

    if (thread->vfs->vfs_state) {
        chimera_vfs_lookup(thread, request->cred, request->fh, request->fh_len,
                           request->rename_at.name, request->rename_at.namelen,
                           CHIMERA_VFS_ATTR_FH |
                           (chimera_vfs_backend_has_token(thread, request->fh,
                                                          request->fh_len)
                            ? CHIMERA_VFS_ATTR_MODE : 0), 0,
                           chimera_vfs_rename_at_source_lookup_complete,
                           request);
    } else {
        chimera_vfs_rename_at_recall_target(request);
    }
} /* chimera_vfs_rename_at_recall_source */

/* Completion of the VFS-driven destination lookup (CHIMERA_VFS_REMOVE_RECALL):
 * a resolved FH means the destination exists and will be clobbered, so stash it
 * for the target recall; an error (e.g. ENOENT -- the common no-overwrite case)
 * just proceeds with no target recall. */
static void
chimera_vfs_rename_at_target_lookup_complete(
    enum chimera_vfs_error    error_code,
    struct chimera_vfs_attrs *attr,
    void                     *private_data)
{
    struct chimera_vfs_request *request = private_data;

    if (error_code == CHIMERA_VFS_OK &&
        (attr->va_set_mask & CHIMERA_VFS_ATTR_FH)) {
        memcpy(request->rename_at.resolved_target_fh, attr->va_fh, attr->va_fh_len);
        request->rename_at.target_fh     = request->rename_at.resolved_target_fh;
        request->rename_at.target_fh_len = attr->va_fh_len;
        request->rename_at.target_mode   =
            (attr->va_set_mask & CHIMERA_VFS_ATTR_MODE) ? (attr->va_mode & S_IFMT) : 0;
        request->rename_at.target_no_recall =
            !(request->rename_at.flags & CHIMERA_VFS_REMOVE_RECALL);
    }

    chimera_vfs_rename_at_recall_source(request);
} /* chimera_vfs_rename_at_target_lookup_complete */

static void
chimera_vfs_rename_at_dispatch(
    struct chimera_vfs_thread       *thread,
    const struct chimera_vfs_cred   *cred,
    const void                      *fh,
    int                              fhlen,
    const char                      *name,
    int                              namelen,
    const void                      *new_fh,
    int                              new_fhlen,
    const char                      *new_name,
    int                              new_namelen,
    const uint8_t                   *target_fh,
    int                              target_fh_len,
    unsigned int                     flags,
    uint64_t                         pre_attr_mask,
    uint64_t                         post_attr_mask,
    const uint8_t                   *parent_lease_skip,
    struct chimera_vfs_open_handle  *op_handle,
    chimera_vfs_rename_at_callback_t callback,
    void                            *private_data)
{
    struct chimera_vfs_request *request;

    request = chimera_vfs_request_alloc(thread, cred, fh, fhlen);

    if (CHIMERA_VFS_IS_ERR(request)) {
        callback(CHIMERA_VFS_PTR_ERR(request), NULL, NULL, NULL, NULL, private_data);
        return;
    }

    request->opcode                  = CHIMERA_VFS_OP_RENAME_AT;
    request->complete                = chimera_vfs_rename_at_complete;
    request->rename_at.name          = name;
    request->rename_at.namelen       = namelen;
    request->rename_at.name_hash     = chimera_vfs_hash(name, namelen);
    request->rename_at.new_fh        = new_fh;
    request->rename_at.new_fhlen     = new_fhlen;
    request->rename_at.new_fh_hash   = chimera_vfs_hash(new_fh, new_fhlen);
    request->rename_at.new_name      = new_name;
    request->rename_at.new_namelen   = new_namelen;
    request->rename_at.new_name_hash = chimera_vfs_hash(new_name, new_namelen);
    request->rename_at.flags         = flags;
    /* Copy any supplied/resolved clobbered-target FH into request-owned storage:
     * the gate that resolved it frees itself right after this dispatch, so the
     * completion (which invalidates the clobbered inode's attr cache) cannot
     * borrow the gate's buffer. */
    if (target_fh && target_fh_len > 0) {
        memcpy(request->rename_at.resolved_target_fh, target_fh, target_fh_len);
        request->rename_at.target_fh     = request->rename_at.resolved_target_fh;
        request->rename_at.target_fh_len = target_fh_len;
    } else {
        request->rename_at.target_fh     = NULL;
        request->rename_at.target_fh_len = 0;
    }
    request->rename_at.r_fromdir_pre_attr.va_req_mask  = pre_attr_mask;
    request->rename_at.r_fromdir_pre_attr.va_set_mask  = 0;
    request->rename_at.r_fromdir_post_attr.va_req_mask = post_attr_mask | CHIMERA_VFS_ATTR_MASK_CACHEABLE;
    request->rename_at.r_fromdir_post_attr.va_set_mask = 0;
    request->rename_at.r_todir_pre_attr.va_req_mask    = pre_attr_mask;
    request->rename_at.r_todir_pre_attr.va_set_mask    = 0;
    request->rename_at.r_todir_post_attr.va_req_mask   = post_attr_mask | CHIMERA_VFS_ATTR_MASK_CACHEABLE;
    request->rename_at.r_todir_post_attr.va_set_mask   = 0;
    request->proto_callback                            = callback;
    request->proto_private_data                        = private_data;
    request->rename_at.source_fh_len                   = 0;
    request->rename_at.w_first_file                    = NULL;
    request->rename_at.target_no_recall                = 0;
    request->rename_at.source_mode                     = 0;
    request->rename_at.target_mode                     = 0;
    if (parent_lease_skip) {
        memcpy(request->rename_at.parent_lease_skip, parent_lease_skip, 16);
        request->rename_at.parent_lease_skip_valid = 1;
    } else {
        request->rename_at.parent_lease_skip_valid = 0;
    }
    /* Self-exempt the operating handle's own caching lease from the source-file
     * recall below: the renamer is coherent with its own rename, so renaming a
     * file it holds a lease on must not break that lease (the inode is unchanged;
     * MS-SMB2 / dirlease.rename).  A NULL caller (NFS/S3) recalls every holder,
     * preserving the RFC 7530 namespace-recall behaviour. */
    request->io_handle = op_handle;

    /* Recall delegations before the directory change: first on the source file
     * being moved (its ctime/linkage changes invalidate cached state), then on
     * any file overwritten at the destination.
     *
     * When the caller opted into VFS recall (CHIMERA_VFS_REMOVE_RECALL) and did
     * not supply the clobbered destination's FH, resolve it here so a
     * delegation/lease on the doomed target is recalled before it is replaced
     * -- rather than making every by-name caller (NFSv3 RENAME) do that lookup
     * itself.  Only when a caching protocol is enabled. */
    if (!target_fh && thread->vfs->vfs_state &&
        (((flags & CHIMERA_VFS_REMOVE_RECALL) && thread->vfs->caching_enabled) ||
         chimera_vfs_backend_has_token(thread, new_fh, new_fhlen))) {
        chimera_vfs_lookup(thread, cred, new_fh, new_fhlen, new_name, new_namelen,
                           CHIMERA_VFS_ATTR_FH |
                           (chimera_vfs_backend_has_token(thread, new_fh, new_fhlen)
                            ? CHIMERA_VFS_ATTR_MODE : 0), 0,
                           chimera_vfs_rename_at_target_lookup_complete,
                           request);
        return;
    }

    chimera_vfs_rename_at_recall_source(request);
} /* chimera_vfs_rename_at_dispatch */

/*
 * Enforcement pre-step context for rename.  Chained checks on
 * engine-authoritative backends:
 *   1. delete_allowed on the source name (DELETE_CHILD on the source directory
 *      or DELETE on the source object, plus the POSIX sticky-bit owner rule).
 *      The source object's FH is resolved up front with a LOOKUP so the sticky
 *      owner check can run -- a sticky source directory (e.g. /tmp) only lets a
 *      non-owner rename an entry it owns.
 *   2. ADD_FILE/WRITE_DATA on the destination directory (create the new name).
 *   3. if an existing name is being replaced, delete_allowed on it (which also
 *      applies the sticky-bit rule to the destination directory).
 *
 * Note: renaming a subdirectory is authorized via WRITE_DATA rather than
 * distinguishing APPEND_DATA on the destination.
 */
struct chimera_vfs_rename_at_gate {
    struct chimera_vfs_gate_ctx      gate_ctx;
    struct chimera_vfs_thread       *thread;
    const struct chimera_vfs_cred   *cred;
    const void                      *fh;
    int                              fhlen;
    const char                      *name;
    int                              namelen;
    const void                      *new_fh;
    int                              new_fhlen;
    const char                      *new_name;
    int                              new_namelen;
    const uint8_t                   *target_fh;
    int                              target_fh_len;
    unsigned int                     flags;
    uint8_t                          src_child_fh[CHIMERA_VFS_FH_SIZE];
    int                              src_child_fh_len;
    uint8_t                          dst_target_fh[CHIMERA_VFS_FH_SIZE];
    int                              dst_target_fh_len;
    uint64_t                         pre_attr_mask;
    uint64_t                         post_attr_mask;
    uint8_t                          parent_lease_skip[16];
    uint8_t                          parent_lease_skip_valid;
    uint8_t                          src_is_dir;
    struct chimera_vfs_open_handle  *op_handle;
    chimera_vfs_rename_at_callback_t callback;
    void                            *private_data;
};

_Static_assert(sizeof(struct chimera_vfs_rename_at_gate) <= CHIMERA_VFS_GATE_SCRATCH_SIZE,
               "rename_at gate context outgrew the request gate scratch area");

static void
chimera_vfs_rename_at_gate_fail(
    struct chimera_vfs_rename_at_gate *gate,
    enum chimera_vfs_error             status)
{
    gate->callback(status, NULL, NULL, NULL, NULL, gate->private_data);
    chimera_vfs_gate_scratch_free(gate->thread, gate);
} /* chimera_vfs_rename_at_gate_fail */

static void
chimera_vfs_rename_at_gate_dispatch(struct chimera_vfs_rename_at_gate *gate)
{
    chimera_vfs_rename_at_dispatch(gate->thread, gate->cred, gate->fh,
                                   gate->fhlen, gate->name, gate->namelen,
                                   gate->new_fh, gate->new_fhlen,
                                   gate->new_name, gate->new_namelen,
                                   gate->dst_target_fh_len ?
                                   gate->dst_target_fh : gate->target_fh,
                                   gate->dst_target_fh_len ?
                                   gate->dst_target_fh_len : gate->target_fh_len,
                                   gate->flags,
                                   gate->pre_attr_mask, gate->post_attr_mask,
                                   gate->parent_lease_skip_valid ?
                                   gate->parent_lease_skip : NULL,
                                   gate->op_handle,
                                   gate->callback, gate->private_data);
    chimera_vfs_gate_scratch_free(gate->thread, gate);
} /* chimera_vfs_rename_at_gate_dispatch */

/*
 * Step 4: moving a DIRECTORY to a different parent rewrites its ".." entry, so
 * it needs write permission on the directory BEING MOVED -- not merely on the
 * two parents, which steps 1-3 covered.  POSIX rename() names it: "write
 * permission is required and is denied for a directory pointed to by the old
 * or new arguments".  Within a single parent ".." does not change and nothing
 * is asked of the subject.
 *
 * Verified against ext4: a 0000 directory moved out of its parent by its own
 * owner is EACCES, and the same move at 0700 succeeds.  The engine backends
 * did not enforce it, so a host passthrough and an in-engine backend gave
 * different answers for the same corpus.
 *
 * Skipped when the source FH never resolved -- the same best-effort fallback
 * the sticky checks above take, for the callers that do not resolve the name.
 */
static void
chimera_vfs_rename_at_gate_dotdot_done(
    enum chimera_vfs_error status,
    void                  *private_data)
{
    struct chimera_vfs_rename_at_gate *gate = private_data;

    if (status != CHIMERA_VFS_OK) {
        chimera_vfs_rename_at_gate_fail(gate, status);
        return;
    }
    chimera_vfs_rename_at_gate_dispatch(gate);
} /* chimera_vfs_rename_at_gate_dotdot_done */

static void
chimera_vfs_rename_at_gate_dotdot(struct chimera_vfs_rename_at_gate *gate)
{
    if (!gate->src_is_dir || gate->src_child_fh_len == 0 ||
        (gate->fhlen == gate->new_fhlen &&
         memcmp(gate->fh, gate->new_fh, (size_t) gate->fhlen) == 0)) {
        chimera_vfs_rename_at_gate_dispatch(gate);
        return;
    }

    chimera_vfs_gate_fh_always(&gate->gate_ctx, gate->thread, gate->cred,
                               gate->src_child_fh, gate->src_child_fh_len,
                               CHIMERA_ACE_WRITE_DATA,
                               chimera_vfs_rename_at_gate_dotdot_done, gate);
} /* chimera_vfs_rename_at_gate_dotdot */

/* Step 3 complete: replaced-target delete authorized -> step 4. */
static void
chimera_vfs_rename_at_gate_target(
    enum chimera_vfs_error status,
    void                  *private_data)
{
    struct chimera_vfs_rename_at_gate *gate = private_data;

    if (status != CHIMERA_VFS_OK) {
        chimera_vfs_rename_at_gate_fail(gate, status);
        return;
    }
    chimera_vfs_rename_at_gate_dotdot(gate);
} /* chimera_vfs_rename_at_gate_target */

/* Destination name resolved -> if it names an existing object, authorize its
 * replacement (delete_allowed on the destination directory, which applies the
 * sticky-bit owner rule); a missing name replaces nothing. */
static void
chimera_vfs_rename_at_gate_dst_lookup(
    enum chimera_vfs_error    status,
    struct chimera_vfs_attrs *attr,
    void                     *private_data)
{
    struct chimera_vfs_rename_at_gate *gate = private_data;

    /* No existing destination object -> nothing to replace, proceed. */
    if (status == CHIMERA_VFS_ENOENT) {
        chimera_vfs_rename_at_gate_dotdot(gate);
        return;
    }

    if (status != CHIMERA_VFS_OK) {
        chimera_vfs_rename_at_gate_fail(gate, status);
        return;
    }

    if ((attr->va_set_mask & CHIMERA_VFS_ATTR_FH) &&
        attr->va_fh_len > 0 && attr->va_fh_len <= CHIMERA_VFS_FH_SIZE) {
        memcpy(gate->dst_target_fh, attr->va_fh, attr->va_fh_len);
        gate->dst_target_fh_len = attr->va_fh_len;

        chimera_vfs_gate_delete_always(&gate->gate_ctx, gate->thread, gate->cred,
                                       gate->new_fh, gate->new_fhlen,
                                       gate->dst_target_fh, gate->dst_target_fh_len,
                                       chimera_vfs_rename_at_gate_target, gate);
        return;
    }

    /* Existing object but no FH resolved: the sticky owner check needs the
     * object's attrs, so fall back to permitting the replace (best effort). */
    chimera_vfs_rename_at_gate_dotdot(gate);
} /* chimera_vfs_rename_at_gate_dst_lookup */

/* Step 2 complete: destination ADD authorized -> check replaced target. */
static void
chimera_vfs_rename_at_gate_dst(
    enum chimera_vfs_error status,
    void                  *private_data)
{
    struct chimera_vfs_rename_at_gate *gate = private_data;

    if (status != CHIMERA_VFS_OK) {
        chimera_vfs_rename_at_gate_fail(gate, status);
        return;
    }

    if (gate->target_fh && gate->target_fh_len > 0) {
        chimera_vfs_gate_delete_always(&gate->gate_ctx, gate->thread, gate->cred,
                                       gate->new_fh, gate->new_fhlen,
                                       gate->target_fh, gate->target_fh_len,
                                       chimera_vfs_rename_at_gate_target, gate);
        return;
    }

    /* The caller supplied no replaced-target FH (e.g. the NFS server rename,
     * which does not resolve the destination name up front).  Resolve it here
     * so a sticky destination directory's owner rule is enforced against the
     * object actually being replaced. */
    chimera_vfs_lookup(gate->thread, gate->cred, gate->new_fh, gate->new_fhlen,
                       gate->new_name, gate->new_namelen,
                       CHIMERA_VFS_ATTR_FH, 0,
                       chimera_vfs_rename_at_gate_dst_lookup, gate);
} /* chimera_vfs_rename_at_gate_dst */

/* Step 1 complete: source DELETE_CHILD authorized -> check destination ADD. */
static void
chimera_vfs_rename_at_gate_src(
    enum chimera_vfs_error status,
    void                  *private_data)
{
    struct chimera_vfs_rename_at_gate *gate = private_data;

    if (status != CHIMERA_VFS_OK) {
        chimera_vfs_rename_at_gate_fail(gate, status);
        return;
    }

    chimera_vfs_gate_fh_always(&gate->gate_ctx, gate->thread, gate->cred,
                               gate->new_fh, gate->new_fhlen,
                               CHIMERA_ACE_WRITE_DATA,
                               chimera_vfs_rename_at_gate_dst, gate);
} /* chimera_vfs_rename_at_gate_src */

/* Source name resolved -> authorize its removal (delete_allowed: DELETE_CHILD
 * on the source dir or DELETE on the object, plus the sticky-bit owner rule). */
static void
chimera_vfs_rename_at_gate_lookup(
    enum chimera_vfs_error    status,
    struct chimera_vfs_attrs *attr,
    void                     *private_data)
{
    struct chimera_vfs_rename_at_gate *gate = private_data;

    if (status != CHIMERA_VFS_OK) {
        chimera_vfs_rename_at_gate_fail(gate, status);
        return;
    }

    gate->src_is_dir = (attr->va_set_mask & CHIMERA_VFS_ATTR_MODE) &&
        S_ISDIR(attr->va_mode);

    if ((attr->va_set_mask & CHIMERA_VFS_ATTR_FH) &&
        attr->va_fh_len > 0 && attr->va_fh_len <= CHIMERA_VFS_FH_SIZE) {
        memcpy(gate->src_child_fh, attr->va_fh, attr->va_fh_len);
        gate->src_child_fh_len = attr->va_fh_len;

        chimera_vfs_gate_delete_always(&gate->gate_ctx, gate->thread, gate->cred,
                                       gate->fh, gate->fhlen,
                                       gate->src_child_fh, gate->src_child_fh_len,
                                       chimera_vfs_rename_at_gate_src, gate);
        return;
    }

    /* No FH resolved: fall back to DELETE_CHILD on the source directory alone
     * (sticky owner check needs the object's attrs). */
    chimera_vfs_gate_fh(&gate->gate_ctx, gate->thread, gate->cred,
                        gate->fh, gate->fhlen,
                        CHIMERA_ACE_DELETE_CHILD,
                        chimera_vfs_rename_at_gate_src, gate);
} /* chimera_vfs_rename_at_gate_lookup */

static void
chimera_vfs_rename_at_toolong(
    enum chimera_vfs_error status,
    void                  *private_data)
{
    struct chimera_vfs_toolong_ctx  *ctx      = private_data;
    chimera_vfs_rename_at_callback_t callback = ctx->callback;
    void                            *arg      = ctx->private_data;

    chimera_vfs_toolong_free(ctx);

    callback(status, NULL, NULL, NULL, NULL, arg);
} /* chimera_vfs_rename_at_toolong */

static void
chimera_vfs_rename_at_checked(
    struct chimera_vfs_thread       *thread,
    const struct chimera_vfs_cred   *cred,
    const void                      *fh,
    int                              fhlen,
    const char                      *name,
    int                              namelen,
    const void                      *new_fh,
    int                              new_fhlen,
    const char                      *new_name,
    int                              new_namelen,
    const uint8_t                   *target_fh,
    int                              target_fh_len,
    unsigned int                     flags,
    uint64_t                         pre_attr_mask,
    uint64_t                         post_attr_mask,
    const uint8_t                   *parent_lease_skip,
    struct chimera_vfs_open_handle  *op_handle,
    chimera_vfs_rename_at_callback_t callback,
    void                            *private_data)
{
    struct chimera_vfs_module         *module;
    struct chimera_vfs_rename_at_gate *gate;

    module = chimera_vfs_get_module(thread, fh, fhlen);

    /* gate_needed_dac, not gate_needed: a DELEGATES_DAC passthrough resolves
     * both parents by handle, so the kernel path-resolution permission checks
     * a real rename(2) would hit never run -- and inside vfs_rename the
     * kernel's into-own-subtree EINVAL precedes its may_create/may_delete
     * checks, inverting POSIX's observable order (resolution EACCES first).
     * The engine's own source/destination gates below restore it. */
    if (module && chimera_vfs_gate_needed_dac(module->capabilities, cred)) {
        gate                 = chimera_vfs_gate_scratch_alloc(thread);
        gate->thread         = thread;
        gate->cred           = cred;
        gate->fh             = fh;
        gate->fhlen          = fhlen;
        gate->name           = name;
        gate->namelen        = namelen;
        gate->new_fh         = new_fh;
        gate->new_fhlen      = new_fhlen;
        gate->new_name       = new_name;
        gate->new_namelen    = new_namelen;
        gate->target_fh      = target_fh;
        gate->target_fh_len  = target_fh_len;
        gate->flags          = flags;
        gate->pre_attr_mask  = pre_attr_mask;
        gate->post_attr_mask = post_attr_mask;
        if (parent_lease_skip) {
            memcpy(gate->parent_lease_skip, parent_lease_skip, 16);
            gate->parent_lease_skip_valid = 1;
        } else {
            gate->parent_lease_skip_valid = 0;
        }
        gate->op_handle         = op_handle;
        gate->callback          = callback;
        gate->private_data      = private_data;
        gate->src_child_fh_len  = 0;
        gate->dst_target_fh_len = 0;

        /* Resolve the source object's FH first so the sticky-bit owner check on
         * the source directory can be evaluated (no-follow: rename operates on
         * the name itself). */
        chimera_vfs_lookup(thread, cred, fh, fhlen, name, namelen,
                           CHIMERA_VFS_ATTR_FH | CHIMERA_VFS_ATTR_MODE, 0,
                           chimera_vfs_rename_at_gate_lookup, gate);
        return;
    }

    chimera_vfs_rename_at_dispatch(thread, cred, fh, fhlen, name, namelen,
                                   new_fh, new_fhlen, new_name, new_namelen,
                                   target_fh, target_fh_len, flags, pre_attr_mask,
                                   post_attr_mask, parent_lease_skip,
                                   op_handle, callback, private_data);
} /* chimera_vfs_rename_at_checked */


/*
 * A regular file that a rename replaces is tracked like one that an unlink
 * removes (see vfs_unlink_track.h): the replaced target is pinned before the
 * rename and its link count read through the pin afterwards.  A rename onto the
 * same file, or onto another link of it, replaces nothing and is left alone.
 */
struct chimera_vfs_rename_at_tracked {
    struct chimera_vfs_thread       *thread;
    const struct chimera_vfs_cred   *cred;
    const void                      *fh;
    int                              fhlen;
    const char                      *name;
    int                              namelen;
    const void                      *new_fh;
    int                              new_fhlen;
    const char                      *new_name;
    int                              new_namelen;
    const uint8_t                   *target_fh;
    int                              target_fh_len;
    unsigned int                     flags;
    uint64_t                         pre_attr_mask;
    uint64_t                         post_attr_mask;
    const uint8_t                   *parent_lease_skip;
    struct chimera_vfs_open_handle  *op_handle;
    chimera_vfs_rename_at_callback_t callback;
    void                            *private_data;
    struct chimera_vfs_unlink_victim victim;
    struct chimera_vfs_unlink_pin   *pin;
    enum chimera_vfs_error           status;
    /* Copies of the reply's attributes, minus the pointers they may carry. */
    struct chimera_vfs_attrs         attr[4];
    int                              have[4];
};

static void
chimera_vfs_rename_at_tracked_go(
    struct chimera_vfs_rename_at_tracked *t,
    chimera_vfs_rename_at_callback_t      callback,
    void                                 *private_data)
{
    chimera_vfs_rename_at_checked(t->thread, t->cred, t->fh, t->fhlen, t->name, t->namelen,
                                  t->new_fh, t->new_fhlen, t->new_name, t->new_namelen,
                                  t->target_fh, t->target_fh_len, t->flags, t->pre_attr_mask,
                                  t->post_attr_mask, t->parent_lease_skip, t->op_handle,
                                  callback, private_data);
} /* chimera_vfs_rename_at_tracked_go */

static void
chimera_vfs_rename_at_tracked_replied(void *private_data)
{
    struct chimera_vfs_rename_at_tracked *t        = private_data;
    chimera_vfs_rename_at_callback_t      callback = t->callback;
    void                                 *arg      = t->private_data;
    enum chimera_vfs_error                status   = t->status;
    struct chimera_vfs_attrs              attr[4];
    int                                   have[4];

    memcpy(attr, t->attr, sizeof(attr));
    memcpy(have, t->have, sizeof(have));
    free(t);

    callback(status, have[0] ? &attr[0] : NULL, have[1] ? &attr[1] : NULL,
             have[2] ? &attr[2] : NULL, have[3] ? &attr[3] : NULL, arg);
} /* chimera_vfs_rename_at_tracked_replied */

static void
chimera_vfs_rename_at_tracked_renamed(
    enum chimera_vfs_error    error_code,
    struct chimera_vfs_attrs *fromdir_pre_attr,
    struct chimera_vfs_attrs *fromdir_post_attr,
    struct chimera_vfs_attrs *todir_pre_attr,
    struct chimera_vfs_attrs *todir_post_attr,
    void                     *private_data)
{
    struct chimera_vfs_rename_at_tracked *t     = private_data;
    struct chimera_vfs_attrs             *in[4] = { fromdir_pre_attr, fromdir_post_attr, todir_pre_attr, todir_post_attr
    };

    t->status = error_code;

    for (int i = 0; i < 4; i++) {
        t->have[i] = in[i] != NULL;
        if (in[i]) {
            t->attr[i]              = *in[i];
            t->attr[i].va_acl       = NULL;
            t->attr[i].va_owner_sid = NULL;
            t->attr[i].va_group_sid = NULL;
            t->attr[i].va_set_mask &= ~(uint64_t) (CHIMERA_VFS_ATTR_ACL | CHIMERA_VFS_ATTR_OWNER_SID |
                                                   CHIMERA_VFS_ATTR_GROUP_SID);
        }
    }

    chimera_vfs_unlink_pin_finish(t->pin, error_code, chimera_vfs_rename_at_tracked_replied, t);
} /* chimera_vfs_rename_at_tracked_renamed */

static void
chimera_vfs_rename_at_tracked_pinned(
    struct chimera_vfs_unlink_pin *pin,
    void                          *private_data)
{
    struct chimera_vfs_rename_at_tracked *t = private_data;

    if (!pin) {
        chimera_vfs_rename_at_tracked_go(t, t->callback, t->private_data);
        free(t);
        return;
    }

    t->pin = pin;
    chimera_vfs_rename_at_tracked_go(t, chimera_vfs_rename_at_tracked_renamed, t);
} /* chimera_vfs_rename_at_tracked_pinned */

static void
chimera_vfs_rename_at_tracked_source(
    int                                     found,
    const struct chimera_vfs_unlink_victim *source,
    void                                   *private_data)
{
    struct chimera_vfs_rename_at_tracked *t = private_data;

    /* The source resolving to the victim's own handle means the two names are
     * links of one file: the rename replaces nothing. */
    if (found && source->fh_len == t->victim.fh_len &&
        memcmp(source->fh, t->victim.fh, source->fh_len) == 0) {
        chimera_vfs_rename_at_tracked_pinned(NULL, t);
        return;
    }

    chimera_vfs_unlink_pin_take(t->thread, t->cred, &t->victim, chimera_vfs_rename_at_tracked_pinned, t);
} /* chimera_vfs_rename_at_tracked_source */

static void
chimera_vfs_rename_at_tracked_victim(
    int                                     found,
    const struct chimera_vfs_unlink_victim *victim,
    void                                   *private_data)
{
    struct chimera_vfs_rename_at_tracked *t = private_data;

    if (!found || (victim->type_known && !victim->regular)) {
        /* Nothing is replaced, or what is replaced is not a regular file. */
        chimera_vfs_rename_at_tracked_pinned(NULL, t);
        return;
    }

    t->victim = *victim;

    chimera_vfs_unlink_victim_lookup(t->thread, t->cred, t->fh, t->fhlen, t->name, t->namelen,
                                     chimera_vfs_rename_at_tracked_source, t);
} /* chimera_vfs_rename_at_tracked_victim */

SYMBOL_EXPORT void
chimera_vfs_rename_at(
    struct chimera_vfs_thread       *thread,
    const struct chimera_vfs_cred   *cred,
    const void                      *fh,
    int                              fhlen,
    const char                      *name,
    int                              namelen,
    const void                      *new_fh,
    int                              new_fhlen,
    const char                      *new_name,
    int                              new_namelen,
    const uint8_t                   *target_fh,
    int                              target_fh_len,
    unsigned int                     flags,
    uint64_t                         pre_attr_mask,
    uint64_t                         post_attr_mask,
    const uint8_t                   *parent_lease_skip,
    struct chimera_vfs_open_handle  *op_handle,
    chimera_vfs_rename_at_callback_t callback,
    void                            *private_data)
{
    struct chimera_vfs_rename_at_tracked *t;

    /* POSIX: renaming to/from "." or ".." is invalid (EINVAL); a final
     * component longer than {NAME_MAX} is ENAMETOOLONG. */
    if ((namelen == 1 && name[0] == '.') ||
        (namelen == 2 && name[0] == '.' && name[1] == '.') ||
        (new_namelen == 1 && new_name[0] == '.') ||
        (new_namelen == 2 && new_name[0] == '.' && new_name[1] == '.')) {
        callback(CHIMERA_VFS_EINVAL, NULL, NULL, NULL, NULL, private_data);
        return;
    }

    /* As on Linux, a mount point can be neither renamed nor replaced while
     * something is mounted on it. */
    if (chimera_vfs_mount_table_cover_root(thread->vfs->mount_table, fh, fhlen,
                                           name, namelen, NULL, NULL, NULL) == 0 ||
        chimera_vfs_mount_table_cover_root(thread->vfs->mount_table, new_fh, new_fhlen,
                                           new_name, new_namelen, NULL, NULL, NULL) == 0) {
        callback(CHIMERA_VFS_EBUSY, NULL, NULL, NULL, NULL, private_data);
        return;
    }

    /* Both names are bounded before dispatch, but the VERDICT is not
     * unconditionally ENAMETOOLONG: search permission on the directory holding
     * the over-long name is owed first (chimera_vfs_name_too_long_fh).  When
     * both are over-long POSIX orders neither, so the source directory decides.
     */
    if (namelen >= CHIMERA_VFS_NAME_MAX) {
        chimera_vfs_name_too_long_fh(thread, cred, fh, fhlen,
                                     chimera_vfs_rename_at_toolong,
                                     callback, private_data);
        return;
    }

    if (new_namelen >= CHIMERA_VFS_NAME_MAX) {
        chimera_vfs_name_too_long_fh(thread, cred, new_fh, new_fhlen,
                                     chimera_vfs_rename_at_toolong,
                                     callback, private_data);
        return;
    }

    /* POSIX rename(2): the source and destination must be on the same file
     * system.  A file handle's first CHIMERA_VFS_MOUNT_ID_SIZE bytes are its
     * mount id; differing source- and destination-directory mount ids mean the
     * rename would span mounts -> EXDEV (pjd rename/15). */
    if (fhlen >= CHIMERA_VFS_MOUNT_ID_SIZE && new_fhlen >= CHIMERA_VFS_MOUNT_ID_SIZE &&
        memcmp(fh, new_fh, CHIMERA_VFS_MOUNT_ID_SIZE) != 0) {
        callback(CHIMERA_VFS_EXDEV, NULL, NULL, NULL, NULL, private_data);
        return;
    }

    if (!chimera_vfs_unlink_track_wanted(thread, new_fh, new_fhlen, new_name, new_namelen) ||
        target_fh_len > CHIMERA_VFS_FH_SIZE) {
        chimera_vfs_rename_at_checked(thread, cred, fh, fhlen, name, namelen, new_fh, new_fhlen,
                                      new_name, new_namelen, target_fh, target_fh_len, flags,
                                      pre_attr_mask, post_attr_mask, parent_lease_skip,
                                      op_handle, callback, private_data);
        return;
    }

    t = calloc(1, sizeof(*t));

    t->thread            = thread;
    t->cred              = cred;
    t->fh                = fh;
    t->fhlen             = fhlen;
    t->name              = name;
    t->namelen           = namelen;
    t->new_fh            = new_fh;
    t->new_fhlen         = new_fhlen;
    t->new_name          = new_name;
    t->new_namelen       = new_namelen;
    t->target_fh         = target_fh;
    t->target_fh_len     = target_fh_len;
    t->flags             = flags;
    t->pre_attr_mask     = pre_attr_mask;
    t->post_attr_mask    = post_attr_mask;
    t->parent_lease_skip = parent_lease_skip;
    t->op_handle         = op_handle;
    t->callback          = callback;
    t->private_data      = private_data;

    if (target_fh && target_fh_len > 0) {
        struct chimera_vfs_unlink_victim victim;

        memset(&victim, 0, sizeof(victim));
        memcpy(victim.fh, target_fh, target_fh_len);
        victim.fh_len = (uint16_t) target_fh_len;
        chimera_vfs_rename_at_tracked_victim(1, &victim, t);
        return;
    }

    chimera_vfs_unlink_victim_lookup(thread, cred, new_fh, new_fhlen, new_name, new_namelen,
                                     chimera_vfs_rename_at_tracked_victim, t);
} /* chimera_vfs_rename_at */
