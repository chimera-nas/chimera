// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#include <stdlib.h>
#ifdef _WIN32
#include "common/platform.h"
#else  /* ifdef _WIN32 */
#include <strings.h>
#endif /* ifdef _WIN32 */

#include "smb_internal.h"
#include "smb_procs.h"
#include "common/misc.h"
#include "vfs/vfs.h"
#include "vfs/vfs_procs.h"
#include "vfs/vfs_release.h"
#include "vfs/vfs_claim.h"
#include "vfs/vfs_notify.h"

/* Forward declaration */
static void chimera_smb_set_info_rename_check_dest_callback(
    enum chimera_vfs_error    error_code,
    struct chimera_vfs_attrs *attr,
    struct chimera_vfs_attrs *dir_attr,
    void                     *private_data);

/* The link a rename moves (old_*) and where it moves it to. */
struct chimera_smb_rename_path {
    uint32_t old_parent_fh_len;
    uint8_t  old_parent_fh[CHIMERA_VFS_FH_SIZE];
    uint32_t old_name_len;
    char     old_name[SMB_FILENAME_MAX];
    uint32_t parent_fh_len;
    uint8_t  parent_fh[CHIMERA_VFS_FH_SIZE];
    uint32_t name_len;
    char     name[SMB_FILENAME_MAX];
};

static void
chimera_smb_rename_repath(
    struct chimera_smb_open_file         *open_file,
    const struct chimera_smb_rename_path *p)
{
    if (p->parent_fh_len > 0) {
        memcpy(open_file->parent_fh, p->parent_fh, p->parent_fh_len);
    }
    open_file->parent_fh_len = p->parent_fh_len;
    memcpy(open_file->name, p->name, p->name_len);
    open_file->name[p->name_len] = '\0';
    open_file->name_len          = p->name_len;
} /* chimera_smb_rename_repath */

/* Runs under the file state's lock (chimera_vfs_claim_foreach_smb_open), so it
 * writes fields and nothing else.  Only an open made through the link that was
 * renamed follows it: one made through another hard link of the file still
 * names a link that is there. */
static void
chimera_smb_rename_repath_cb(
    void *smb_open_file,
    void *private_data)
{
    struct chimera_smb_open_file         *open_file = smb_open_file;
    const struct chimera_smb_rename_path *p         = private_data;

    if (open_file->parent_fh_len != p->old_parent_fh_len ||
        open_file->name_len != p->old_name_len ||
        memcmp(open_file->parent_fh, p->old_parent_fh,
               p->old_parent_fh_len) != 0 ||
        memcmp(open_file->name, p->old_name, p->old_name_len) != 0) {
        return;
    }

    chimera_smb_rename_repath(open_file, p);
} /* chimera_smb_rename_repath_cb */

static void
chimera_smb_set_info_rename_callback(
    enum chimera_vfs_error    error_code,
    struct chimera_vfs_attrs *fromdir_pre_attr,
    struct chimera_vfs_attrs *fromdir_post_attr,
    struct chimera_vfs_attrs *todir_pre_attr,
    struct chimera_vfs_attrs *todir_post_attr,
    void                     *private_data)
{
    struct chimera_smb_request     *request     = private_data;
    struct chimera_smb_open_file   *open_file   = request->set_info.open_file;
    struct chimera_smb_rename_info *rename_info = &request->set_info.rename_info;

    if (!error_code) {
        /* A rename renames the FILE, not the handle that asked for it.  Every
         * open handle carries the file's path as its own (parent_fh, name) --
         * that pair is the ONLY path the SMB layer keeps, and every later path
         * operation reads it: the source of the next rename, the remove a
         * delete-on-close issues, the name in a CHANGE_NOTIFY record.  A
         * sibling left holding the old name does not merely fail (a rename
         * through it answers STATUS_OBJECT_NAME_NOT_FOUND for a file that is
         * plainly there); if another file later takes the old name, that
         * sibling's delete-on-close unlinks IT.
         *
         * So update every open of this file made through the renamed link,
         * not just this one.  The claim layer is where that set lives -- each
         * SMB open registers an ACCESS claim on the file and points it back at
         * itself -- and it spans sessions and trees, which the SMB layer's own
         * per-tree open-file hashes cannot.  An open made through another
         * hard link keeps its path: that link is still there, and a delete
         * armed through it is to remove it, not the renamed one. */
        struct chimera_vfs_open_handle *new_parent = rename_info->new_parent_handle
                                                     ? rename_info->new_parent_handle
                                                     : request->set_info.parent_handle;
        struct chimera_smb_rename_path  newpath;

        newpath.old_parent_fh_len = open_file->parent_fh_len;
        memcpy(newpath.old_parent_fh, open_file->parent_fh,
               open_file->parent_fh_len);
        newpath.old_name_len = open_file->name_len;
        memcpy(newpath.old_name, open_file->name, open_file->name_len);

        newpath.parent_fh_len = open_file->parent_fh_len;
        memcpy(newpath.parent_fh, open_file->parent_fh,
               open_file->parent_fh_len);

        if (new_parent) {
            newpath.parent_fh_len = new_parent->fh_len;
            memcpy(newpath.parent_fh, new_parent->fh, new_parent->fh_len);
        }

        newpath.name_len = rename_info->new_name_len;
        memcpy(newpath.name, rename_info->new_name, rename_info->new_name_len);
        newpath.name[rename_info->new_name_len] = '\0';

        /* The operating handle first and unconditionally: it is the one case
         * that must be right even if the claim registration is not there to be
         * walked (a stream open, or a state torn down under us). */
        chimera_smb_rename_repath(open_file, &newpath);

        chimera_vfs_claim_foreach_smb_open(open_file->share_file_state,
                                           chimera_smb_rename_repath_cb,
                                           &newpath);

        /* And the delete an open that has already gone left to be performed
         * at the file's last close, if it was armed through this link. */
        chimera_vfs_state_delete_repath(open_file->share_file_state,
                                        newpath.old_parent_fh,
                                        newpath.old_parent_fh_len,
                                        newpath.old_name,
                                        newpath.old_name_len,
                                        newpath.parent_fh,
                                        newpath.parent_fh_len,
                                        newpath.name, newpath.name_len);

        /* Sharing reservations are VFS claims keyed by the file handle, so
         * they survive a rename without re-keying. Do not touch the legacy
         * sharemode table: TREE_DISCONNECT may have released tree->share
         * while the backend rename was in flight. The request holds the open
         * alive until this callback releases it below. */

        /* Update VFS handle DOC path so close deletes the new name.  A file
         * rename issued on a stream handle gets here too; the VFS declines to
         * mark that handle, so the renamed base file is not deleted with it. */
        if ((open_file->flags & CHIMERA_SMB_OPEN_FILE_FLAG_DELETE_ON_CLOSE) &&
            open_file->handle) {
            chimera_vfs_set_delete_on_close(
                request->compound->thread->vfs_thread,
                open_file->handle,
                open_file->parent_fh,
                open_file->parent_fh_len,
                open_file->name,
                open_file->name_len,
                &request->session_handle->session->cred);
        }

    }

    if (request->set_info.parent_handle) {
        chimera_vfs_release(request->compound->thread->vfs_thread, request->set_info.parent_handle);
        request->set_info.parent_handle = NULL;
    }

    if (rename_info->new_parent_handle) {
        chimera_vfs_release(request->compound->thread->vfs_thread, rename_info->new_parent_handle);
        rename_info->new_parent_handle = NULL;
    }

    chimera_smb_open_file_release(request, open_file);

    /* Map the rename_at failure (if any) back to the SMB status the client
    * needs.  EACCES/EPERM commonly surface from the engine's DELETE_CHILD /
    * sharing-violation gates and must be reported as ACCESS_DENIED, not
    * INTERNAL_ERROR — a STATUS_INTERNAL_ERROR makes smbtorture treat the
    * server as broken instead of asserting on the actual returned code. */
    uint32_t status;
    switch (error_code) {
        case CHIMERA_VFS_OK:        status = SMB2_STATUS_SUCCESS; break;
        case CHIMERA_VFS_EACCES:
        case CHIMERA_VFS_EPERM:     status = SMB2_STATUS_ACCESS_DENIED; break;
        case CHIMERA_VFS_EEXIST:    status = SMB2_STATUS_OBJECT_NAME_COLLISION; break;
        case CHIMERA_VFS_ENOENT:
        case CHIMERA_VFS_ESTALE:    status = SMB2_STATUS_OBJECT_NAME_NOT_FOUND; break;
        case CHIMERA_VFS_ENOTEMPTY: status = SMB2_STATUS_DIRECTORY_NOT_EMPTY; break;
        case CHIMERA_VFS_EISDIR:    status = SMB2_STATUS_FILE_IS_A_DIRECTORY; break;
        case CHIMERA_VFS_ENOTDIR:   status = SMB2_STATUS_NOT_A_DIRECTORY; break;
        case CHIMERA_VFS_EINVAL:    status = SMB2_STATUS_INVALID_PARAMETER; break;
        default:                    status = SMB2_STATUS_INTERNAL_ERROR; break;
    } /* switch */

    chimera_smb_complete_request(request, status);
} /* chimera_smb_set_info_rename_callback */

/* Release the transient destination-parent share probe (if it was inserted)
 * and drop the file-state reference taken for it. */
static void
chimera_smb_set_info_rename_dp_release(struct chimera_smb_request *request)
{
    struct chimera_vfs_thread *vfs_thread = request->compound->thread->vfs_thread;
    struct chimera_vfs_state  *vfs_state  = vfs_thread->vfs->vfs_state;

    if (request->set_info.dp_probe_active) {
        chimera_vfs_claim_release(vfs_state, request->set_info.dp_file_state,
                                  &request->set_info.dp_probe);
        request->set_info.dp_probe_active = 0;
    }
    if (request->set_info.dp_file_state) {
        chimera_vfs_state_put(vfs_state, request->set_info.dp_file_state);
        request->set_info.dp_file_state = NULL;
    }
} /* chimera_smb_set_info_rename_dp_release */

/* Issue the rename once the destination-parent share check has passed (a
 * conflicting directory lease, if any, having yielded its HANDLE caching). */
static void
chimera_smb_set_info_rename_emit(struct chimera_smb_request *request)
{
    struct chimera_smb_open_file   *open_file      = request->set_info.open_file;
    char                           *dest_name      = request->set_info.rename_info.new_name;
    size_t                          dest_name_len  = request->set_info.rename_info.new_name_len;
    struct chimera_vfs_open_handle *dest_parent_oh = request->set_info.rename_info.new_parent_handle
                                                     ? request->set_info.rename_info.new_parent_handle
                                                     : request->set_info.parent_handle;

    chimera_vfs_rename_at(
        request->compound->thread->vfs_thread,
        &request->session_handle->session->cred,
        open_file->parent_fh,
        open_file->parent_fh_len,
        open_file->name,
        open_file->name_len,
        dest_parent_oh->fh,
        dest_parent_oh->fh_len,
        dest_name,
        dest_name_len,
        NULL,
        0,
        /* The open carries the object's type, and it is the only layer that
         * does -- so it is the only one that can tell a file rename from a
         * directory one for the name filters (MS-FSCC 2.7.1). */
        (open_file->flags & CHIMERA_SMB_OPEN_FILE_FLAG_DIRECTORY)
        ? CHIMERA_VFS_RENAME_SRC_IS_DIR : 0,
        0,
        0,
        /* Self-exempt the directory lease named by the operating open's
         * ParentLeaseKey (dirlease.rename correct-parent-leaskey case). */
        open_file->parent_lease_key,
        /* ...and self-exempt the renamer's own file lease from the source
         * recall (renaming a file it holds a lease on must not break it). */
        open_file->handle,
        chimera_smb_set_info_rename_callback,
        request);
} /* chimera_smb_set_info_rename_emit */

/* Resume after the destination-parent share probe resolves.
 * GRANTED: no conflicting open of the dst parent remains (none, or a leased one
 * closed in response to the RH->R break) -> proceed with the rename.  DENIED: a
 * conflicting open stays -> SHARING_VIOLATION (MS-FSA 2.1.5.15.12
 * FileRenameInformation; dirlease.rename_dst_parent,
 * rename.no_share_delete_no_delete_access). */
static void
chimera_smb_set_info_rename_dp_cb(
    enum chimera_vfs_claim_result            result,
    struct chimera_vfs_claim                *claim,
    const struct chimera_vfs_claim_conflict *conflict,
    void                                    *private_data)
{
    struct chimera_smb_request *request    = private_data;
    struct chimera_vfs_thread  *vfs_thread = request->compound->thread->vfs_thread;

    (void) claim;
    (void) conflict;

    if (result == CHIMERA_CLAIM_GRANTED) {
        /* claim_acquire inserted the probe; drop it (its only purpose was the
         * share check and any dir-lease break) and rename. */
        request->set_info.dp_probe_active = 1;
        chimera_smb_set_info_rename_dp_release(request);
        chimera_smb_set_info_rename_emit(request);
        return;
    }

    chimera_smb_set_info_rename_dp_release(request);

    if (request->set_info.rename_info.new_parent_handle) {
        chimera_vfs_release(vfs_thread,
                            request->set_info.rename_info.new_parent_handle);
        request->set_info.rename_info.new_parent_handle = NULL;
    }
    if (request->set_info.parent_handle) {
        chimera_vfs_release(vfs_thread, request->set_info.parent_handle);
        request->set_info.parent_handle = NULL;
    }
    chimera_smb_open_file_release(request, request->set_info.open_file);
    chimera_smb_complete_request(request, SMB2_STATUS_SHARING_VIOLATION);
} /* chimera_smb_set_info_rename_dp_cb */

static void
chimera_smb_set_info_rename_do_rename(struct chimera_smb_request *request)
{
    struct chimera_smb_open_file   *open_file      = request->set_info.open_file;
    struct chimera_vfs_thread      *vfs_thread     = request->compound->thread->vfs_thread;
    struct chimera_vfs_state       *vfs_state      = vfs_thread->vfs->vfs_state;
    struct chimera_vfs_open_handle *dest_parent_oh = request->set_info.rename_info.new_parent_handle
                                                     ? request->set_info.rename_info.new_parent_handle
                                                     : request->set_info.parent_handle;
    struct chimera_vfs_file_state  *fs;
    struct chimera_claim_owner      dp_owner;

    request->set_info.dp_probe_active = 0;
    request->set_info.dp_file_state   = NULL;

    /* MS-FSA 2.1.5.15.12 FileRenameInformation: the rename opens the
     * destination directory for FILE_ADD_FILE (FILE_ADD_SUBDIRECTORY for a
     * directory) sharing READ|WRITE (product note <185>: no SHARE_DELETE), and
     * fails with that open's error.  Both access rights are the W share bit, so
     * model the open as a transient share probe (access=W, deny=D) on the dst
     * parent: it conflicts with an open of the parent that does not share write
     * (rename.no_share_delete_no_delete_access) or that holds DELETE access.
     * When that open holds a directory lease, the probe breaks its HANDLE
     * caching (RH->R): the holder may close in response and free the rename,
     * else the rename fails SHARING_VIOLATION (dirlease.rename_dst_parent).
     * Opens that share write and hold no DELETE (dirlease.rename holders) do
     * not conflict.  No dst-parent state => no other open => rename
     * directly. */
    fs = dest_parent_oh ? chimera_vfs_state_get(vfs_state, dest_parent_oh->fh,
                                                dest_parent_oh->fh_len,
                                                dest_parent_oh->fh_hash, false)
                        : NULL;

    if (!fs) {
        chimera_smb_set_info_rename_emit(request);
        return;
    }

    request->set_info.dp_file_state = fs;

    /* Self-exempt the directory lease named by the operating open's
     * ParentLeaseKey: a rename issued under the dst parent's own lease must not
     * break (and then deny against) that lease.  The 16-byte key rides in
     * owner.key (the KEY circle replaces the old break-skip fields; an all-zero
     * key means no exemption -- every dir lease breaks).  The exemption also
     * skips the break when that same-key holder conflicts on share mode (holds
     * DELETE, or does not share write): the probe is denied without an RH->R
     * break, where Windows breaks HANDLE caching first.  The status is the
     * same, and clients open the directories they lease with full sharing,
     * so the case does not arise in practice. */
    memset(&dp_owner, 0, sizeof(dp_owner));
    dp_owner.proto      = CHIMERA_CLAIM_PROTO_SMB2;
    dp_owner.client_key = request->session_handle->session->client_key;
    dp_owner.owner_lo   = open_file->file_id.pid;
    dp_owner.owner_hi   = open_file->file_id.vid;
    memcpy(dp_owner.key, open_file->parent_lease_key, 16);

    chimera_vfs_claim_init_share_probe(&request->set_info.dp_probe,
                                       CHIMERA_CLAIM_W, CHIMERA_CLAIM_D,
                                       &dp_owner);
    request->set_info.dp_probe.policy_tag = open_file->file_id.pid;

    struct chimera_server_smb_thread *thread = request->compound->thread;

    chimera_vfs_claim_acquire(request->compound->thread->vfs_thread,
                              vfs_state, fs, &request->set_info.dp_probe,
                              &request->set_info.dp_ticket, true,
                              false /* wait_hard */,
                              chimera_smb_set_info_rename_dp_cb, NULL, request);

    /* If the probe parked on a dir-lease break, that break targets the dst
     * parent's holder on THIS connection (the rename's own conn is mid-compound,
     * so the break was deferred for reply-before-break ordering).  The rename
     * will not reply until the break resolves, so flush the deferred break now or
     * the holder never sees it and the rename deadlocks (it never gets the chance
     * to close / ack).  Harmless if the probe resolved synchronously. */
    chimera_smb_lease_break_flush(thread);
} /* chimera_smb_set_info_rename_do_rename */

/* ---- Directory-rename contained-open recall (smb2.lease.rename_dir_openfile) ----
 *
 * Renaming a directory breaks the HANDLE lease of every file open inside it.
 * Each contained holder gets an RH->R break; a well-behaved holder closes (and
 * frees the rename), a holder that keeps the file open makes the rename fail
 * ACCESS_DENIED.  Only a directory rename enters this path -- file renames are
 * untouched. */

static void chimera_smb_set_info_rename_recall_next(
    struct chimera_smb_request *request);

static void chimera_smb_set_info_rename_recall_scan(
    struct chimera_smb_request *request);

static void
chimera_smb_set_info_rename_recall_free(struct chimera_smb_request *request)
{
    if (request->set_info.recall_children) {
        free(request->set_info.recall_children);
        request->set_info.recall_children = NULL;
    }
    request->set_info.recall_child_count = 0;
    request->set_info.recall_child_cap   = 0;
    request->set_info.recall_child_idx   = 0;
} /* chimera_smb_set_info_rename_recall_free */

/* Abandon the rename with ACCESS_DENIED: a contained holder kept its file open
 * across the handle-lease break (or a new open raced the rename), or the
 * directory handle went away before the scan could check every child. */
static void
chimera_smb_set_info_rename_recall_deny(struct chimera_smb_request *request)
{
    struct chimera_vfs_thread *vfs_thread = request->compound->thread->vfs_thread;

    chimera_smb_set_info_rename_recall_free(request);

    if (request->set_info.rename_info.new_parent_handle) {
        chimera_vfs_release(vfs_thread,
                            request->set_info.rename_info.new_parent_handle);
        request->set_info.rename_info.new_parent_handle = NULL;
    }
    if (request->set_info.parent_handle) {
        chimera_vfs_release(vfs_thread, request->set_info.parent_handle);
        request->set_info.parent_handle = NULL;
    }
    chimera_smb_open_file_release(request, request->set_info.open_file);
    chimera_smb_complete_request(request, SMB2_STATUS_ACCESS_DENIED);
} /* chimera_smb_set_info_rename_recall_deny */

/* Per-child recall completion.  A holder that kept the file open (still_open) --
 * because it acked the handle-lease break without closing, or never held a lease
 * to break -- denies the rename IMMEDIATELY: matching Windows, the scan stops at
 * the first non-releasing open and does not break any further contained holders.
 * Otherwise advance to the next child. */
static void
chimera_smb_set_info_rename_recall_cb(
    enum chimera_vfs_error error_code,
    int                    still_open,
    void                  *private_data)
{
    struct chimera_smb_request *request = private_data;

    if (error_code != CHIMERA_VFS_OK || still_open) {
        chimera_smb_set_info_rename_recall_deny(request);
        return;
    }

    request->set_info.recall_child_idx++;
    chimera_smb_set_info_rename_recall_next(request);
} /* chimera_smb_set_info_rename_recall_cb */

/* Drive the per-child recall loop.  When every collected child has released, run
 * a second enumeration pass (recall_final) to catch a child opened DURING the
 * break wave: such a racing open denies the rename.  The second pass finding no
 * open child lets the rename proceed. */
static void
chimera_smb_set_info_rename_recall_next(struct chimera_smb_request *request)
{
    struct chimera_server_smb_thread *thread     = request->compound->thread;
    struct chimera_vfs_thread        *vfs_thread = thread->vfs_thread;
    struct chimera_smb_rename_recall *rc;

    if (request->set_info.recall_child_idx >= request->set_info.recall_child_count) {
        if (!request->set_info.recall_final) {
            /* First wave drained with every holder releasing; re-scan for a
             * child that was opened while the breaks were in flight. */
            request->set_info.recall_final = 1;
            chimera_smb_set_info_rename_recall_scan(request);
            return;
        }
        chimera_smb_set_info_rename_recall_free(request);
        chimera_smb_set_info_rename_do_rename(request);
        return;
    }

    rc = &request->set_info.recall_children[request->set_info.recall_child_idx];

    chimera_vfs_recall_caching_fh(vfs_thread,
                                  &request->session_handle->session->cred,
                                  rc->fh, rc->fh_len,
                                  chimera_smb_set_info_rename_recall_cb,
                                  request);

    /* The contained holder is on another connection; if its break was deferred
     * for reply-before-break ordering, flush it now so it actually fires while
     * the rename is parked on the recall.  (Harmless if the recall already
     * completed inline -- it operates on the thread, not the request.) */
    chimera_smb_lease_break_flush(thread);
} /* chimera_smb_set_info_rename_recall_next */

/* readdir callback: collect each child that currently has a live share holder
 * (a real protocol open) so its caching lease can be recalled before the
 * directory rename. */
static int
chimera_smb_set_info_rename_recall_readdir_cb(
    uint64_t                        inum,
    uint64_t                        cookie,
    const char                     *name,
    int                             namelen,
    const struct chimera_vfs_attrs *attrs,
    void                           *arg)
{
    struct chimera_smb_request       *request    = arg;
    struct chimera_vfs_thread        *vfs_thread = request->compound->thread->vfs_thread;
    struct chimera_smb_rename_recall *rc;

    (void) inum;

    /* Every entry handed over moves the resume point, whether it is kept or
     * not: the next pass starts after the last entry this one saw. */
    request->set_info.recall_readdir_cookie = cookie;

    if ((namelen == 1 && name[0] == '.') ||
        (namelen == 2 && name[0] == '.' && name[1] == '.')) {
        return 0;
    }

    if (!(attrs->va_set_mask & CHIMERA_VFS_ATTR_FH) || attrs->va_fh_len == 0) {
        return 0;
    }

    if (!chimera_vfs_fh_has_share_holder(vfs_thread, attrs->va_fh,
                                         attrs->va_fh_len)) {
        return 0;
    }

    if (request->set_info.recall_child_count == request->set_info.recall_child_cap) {
        uint32_t                          newcap = request->set_info.recall_child_cap
            ? request->set_info.recall_child_cap * 2 : 8;
        struct chimera_smb_rename_recall *grown = realloc(
            request->set_info.recall_children, newcap * sizeof(*grown));

        if (!grown) {
            /* Out of memory: deny conservatively rather than rename past an
             * un-recalled open. */
            request->set_info.recall_deny = 1;
            return 0;
        }
        request->set_info.recall_children  = grown;
        request->set_info.recall_child_cap = newcap;
    }

    rc = &request->set_info.recall_children[request->set_info.recall_child_count++];
    memcpy(rc->fh, attrs->va_fh, attrs->va_fh_len);
    rc->fh_len = attrs->va_fh_len;

    return 0;
} /* chimera_smb_set_info_rename_recall_readdir_cb */

static void
chimera_smb_set_info_rename_recall_readdir_complete(
    enum chimera_vfs_error          error_code,
    struct chimera_vfs_open_handle *handle,
    uint64_t                        cookie,
    uint64_t                        verifier,
    uint32_t                        eof,
    struct chimera_vfs_attrs       *attr,
    void                           *private_data)
{
    struct chimera_smb_request *request = private_data;

    (void) handle;
    (void) cookie;
    (void) attr;

    if (!request->set_info.open_file->handle) {
        /* A CLOSE of this open, pipelined behind the rename, cleared the
         * directory handle while the page was in flight: CLOSE does not wait
         * for the rename (a CLOSE in the same compound does, as compound
         * elements run in turn).  Refuse the rename, as
         * chimera_smb_set_info_rename_recall_scan does when the handle is gone
         * before a scan starts: without the handle the scan cannot read the
         * rest of the directory.  Test this before the error branch below,
         * which would rename unchecked if that page failed. */
        chimera_smb_set_info_rename_recall_deny(request);
        return;
    }

    if (error_code != CHIMERA_VFS_OK) {
        /* Could not enumerate (e.g. the dir handle lacks list access): fall back
         * to the plain rename rather than failing one that would have worked. */
        chimera_smb_set_info_rename_recall_free(request);
        chimera_smb_set_info_rename_do_rename(request);
        return;
    }

    if (!eof) {
        /* Resume after the last entry the callback saw, not from the cookie
         * the pass completed with.  A blocking module's pass ends at the first
         * entry that does not fit the VFS bounce buffer, and the cookie the
         * module returns then lies past that entry: resuming there would skip
         * it, and a child open at that point would never be checked.  A pass
         * that is not at the end has always handed over at least one entry --
         * an empty bounce buffer takes any entry, and
         * chimera_smb_set_info_rename_recall_readdir_cb refuses none -- so the
         * scan always moves forward. */
        chimera_vfs_readdir(
            request->compound->thread->vfs_thread,
            &request->session_handle->session->cred,
            request->set_info.open_file->handle,
            CHIMERA_VFS_ATTR_FH,
            0,
            request->set_info.recall_readdir_cookie,
            verifier,
            0,
            NULL, 0,
            chimera_smb_set_info_rename_recall_readdir_cb,
            chimera_smb_set_info_rename_recall_readdir_complete,
            request);
        return;
    }

    if (request->set_info.recall_final) {
        /* Second pass: any child still (or newly) open denies the rename;
        * otherwise the directory is quiescent and the rename proceeds. */
        if (request->set_info.recall_deny ||
            request->set_info.recall_child_count > 0) {
            chimera_smb_set_info_rename_recall_deny(request);
        } else {
            chimera_smb_set_info_rename_recall_free(request);
            chimera_smb_set_info_rename_do_rename(request);
        }
        return;
    }

    request->set_info.recall_child_idx = 0;
    chimera_smb_set_info_rename_recall_next(request);
} /* chimera_smb_set_info_rename_recall_readdir_complete */

/* Enumerate the source directory, collecting children that currently have a
 * live share holder.  Used for both the initial collect-and-recall pass and the
 * final race-detection re-scan (distinguished by recall_final). */
static void
chimera_smb_set_info_rename_recall_scan(struct chimera_smb_request *request)
{
    chimera_smb_set_info_rename_recall_free(request);

    /* The directory handle can be gone by now: a CLOSE of this open clears
     * open_file->handle without waiting for the rename, and so does the purge
     * or expiry of a durable open that a dropped connection left parked while
     * a child recall was pending.  Abort the scan cleanly rather than
     * dereferencing a NULL directory handle in readdir (recall_deny releases
     * the parent handles + the open file and replies). */
    if (!request->set_info.open_file || !request->set_info.open_file->handle) {
        chimera_smb_set_info_rename_recall_deny(request);
        return;
    }

    request->set_info.recall_readdir_cookie = 0;

    chimera_vfs_readdir(
        request->compound->thread->vfs_thread,
        &request->session_handle->session->cred,
        request->set_info.open_file->handle,
        CHIMERA_VFS_ATTR_FH, /* per-entry attr: need the child FH */
        0,                   /* dir_attr_mask */
        0,                   /* cookie */
        0,                   /* verifier */
        0,                   /* flags: no EMIT_DOT */
        NULL, 0,             /* match everything */
        chimera_smb_set_info_rename_recall_readdir_cb,
        chimera_smb_set_info_rename_recall_readdir_complete,
        request);
} /* chimera_smb_set_info_rename_recall_scan */

/* Entry point: for a directory rename, enumerate the source directory's
 * children and recall the caching leases of any that are open before issuing
 * the rename.  Non-directory renames go straight to do_rename. */
static void
chimera_smb_set_info_rename_recall_children(struct chimera_smb_request *request)
{
    struct chimera_smb_open_file   *open_file   = request->set_info.open_file;
    struct chimera_smb_rename_info *rename_info = &request->set_info.rename_info;

    request->set_info.recall_children       = NULL;
    request->set_info.recall_child_count    = 0;
    request->set_info.recall_child_cap      = 0;
    request->set_info.recall_child_idx      = 0;
    request->set_info.recall_readdir_cookie = 0;
    request->set_info.recall_deny           = 0;
    request->set_info.recall_final          = 0;

    /* POSIX rename semantics (the POSIX-over-SMB loopback): a rename never fails
     * because of open handles -- on the source, on a file inside the renamed
     * directory, or on the destination parent.  Skip the SMB contained-open
     * recall and the destination-parent share probe entirely and go straight
     * to rename_at, which enforces the POSIX rename(2) error rules. */
    if (request->compound->thread->shared->config.posix_rename) {
        chimera_smb_set_info_rename_emit(request);
        return;
    }

    if (!open_file->handle ||
        !(open_file->flags & CHIMERA_SMB_OPEN_FILE_FLAG_DIRECTORY)) {
        chimera_smb_set_info_rename_do_rename(request);
        return;
    }

    /* Renaming a directory into itself (the new parent IS the source directory,
     * i.e. "mv c c/d") is POSIX EINVAL -- a structural invalidity that precedes
     * every SMB lease/recall gate.  The contained-open recall would enumerate
     * the source's children (including the just-probed destination name) and
     * deny ACCESS_DENIED, and the destination-parent share probe would
     * conflict with the source's own open (its DELETE access, or a share mode
     * without write) and deny SHARING_VIOLATION.
     * Go straight to rename_at, which returns EINVAL. */
    if (rename_info->new_parent_handle &&
        rename_info->new_parent_handle->fh_len == open_file->handle->fh_len &&
        memcmp(rename_info->new_parent_handle->fh, open_file->handle->fh,
               open_file->handle->fh_len) == 0) {
        chimera_smb_set_info_rename_emit(request);
        return;
    }

    chimera_smb_set_info_rename_recall_scan(request);
} /* chimera_smb_set_info_rename_recall_children */

static void
chimera_smb_set_info_rename_check_dest_callback(
    enum chimera_vfs_error    error_code,
    struct chimera_vfs_attrs *attr,
    struct chimera_vfs_attrs *dir_attr,
    void                     *private_data)
{
    struct chimera_smb_request     *request     = private_data;
    struct chimera_smb_rename_info *rename_info = &request->set_info.rename_info;

    if (error_code == CHIMERA_VFS_OK) {
        /* Destination exists.  Without ReplaceIfExists it is never replaced,
         * whatever it is: MS-FSA 2.1.5.15.12 FileRenameInformation answers
         * OBJECT_NAME_COLLISION for a directory destination too (IFSTest
         * FileInformation: ConflictingRenameInformationTest; renaming a
         * directory onto an empty one used to replace it silently).  With the
         * flag, a file destination is left to rename_at to replace; a directory
         * one is refused below unless the server runs POSIX rename semantics,
         * where rename_at enforces rename(2): replace an empty directory,
         * DIRECTORY_NOT_EMPTY otherwise, and FILE_IS_A_DIRECTORY when the
         * source is not itself a directory.  (The SMB "rename a file INTO a
         * directory" shell behaviour is not rename(2) and is deliberately not
         * applied here.) */
        uint32_t status = SMB2_STATUS_SUCCESS;

        /* A destination that is another link to the source itself (a rename
         * that only changes case) is not a conflict (MS-FSA
         * TargetExistsSameFile). */
        int      same_file = request->set_info.open_file->handle &&
            (attr->va_set_mask & CHIMERA_VFS_ATTR_FH) &&
            attr->va_fh_len == request->set_info.open_file->handle->fh_len &&
            memcmp(attr->va_fh, request->set_info.open_file->handle->fh,
                   attr->va_fh_len) == 0;

        if (same_file) {
            status = SMB2_STATUS_SUCCESS;
        } else if (!rename_info->replace_if_exist) {
            status = SMB2_STATUS_OBJECT_NAME_COLLISION;
        } else if (!request->compound->thread->shared->config.posix_rename &&
                   (S_ISDIR(attr->va_mode) ||
                    ((attr->va_set_mask & CHIMERA_VFS_ATTR_DOS_ATTRIBUTES) &&
                     (attr->va_dos_attributes & SMB2_FILE_ATTRIBUTE_READONLY)))) {
            /* Even with ReplaceIfExists, Windows never replaces a directory or
             * a read-only file (MS-FSA 2.1.5.15.12 FileRenameInformation;
             * IFSTest ConflictingRenameInformationTest).  POSIX rename(2) would
             * replace an empty directory, so the POSIX rename mode keeps
             * that. */
            status = SMB2_STATUS_ACCESS_DENIED;
        } else if (attr->va_set_mask & CHIMERA_VFS_ATTR_FH) {
            /* A destination that is delete-pending -- marked for deletion
             * while an open still holds it -- is not replaced either
             * (MS-FSA 2.1.5.15.12: TargetLink.IsDeleted). */
            struct chimera_vfs_state      *vfs_state =
                request->compound->thread->vfs_thread->vfs->vfs_state;
            struct chimera_vfs_file_state *fs =
                chimera_vfs_state_get(vfs_state, attr->va_fh, attr->va_fh_len,
                                      chimera_vfs_hash(attr->va_fh,
                                                       attr->va_fh_len),
                                      false);

            if (fs) {
                if (chimera_vfs_state_is_delete_pending(fs)) {
                    status = SMB2_STATUS_DELETE_PENDING;
                }
                chimera_vfs_state_put(vfs_state, fs);
            }
        }

        if (status != SMB2_STATUS_SUCCESS) {
            if (rename_info->new_parent_handle) {
                chimera_vfs_release(request->compound->thread->vfs_thread,
                                    rename_info->new_parent_handle);
            }
            if (request->set_info.parent_handle) {
                chimera_vfs_release(request->compound->thread->vfs_thread,
                                    request->set_info.parent_handle);
            }
            chimera_smb_open_file_release(request, request->set_info.open_file);
            chimera_smb_complete_request(request, status);
            return;
        }
        /* Fall through: rename_at replaces the destination per POSIX. */
    }
    /* Destination doesn't exist or we're overwriting - proceed with rename.
     * For a directory rename, first break the handle leases of any files open
     * inside the source directory (smb2.lease.rename_dir_openfile). */
    chimera_smb_set_info_rename_recall_children(request);
} /* chimera_smb_set_info_rename_check_dest_callback */

static void
chimera_smb_set_info_rename_open_dest_parent_callback(
    enum chimera_vfs_error          error_code,
    struct chimera_vfs_open_handle *oh,
    void                           *private_data)
{
    struct chimera_smb_request     *request       = private_data;
    struct chimera_smb_rename_info *rename_info   = &request->set_info.rename_info;
    char                           *dest_name     = rename_info->new_name;
    size_t                          dest_name_len = rename_info->new_name_len;

    if (error_code != CHIMERA_VFS_OK) {
        chimera_smb_open_file_release(request, request->set_info.open_file);
        chimera_smb_complete_request(request, SMB2_STATUS_OBJECT_PATH_NOT_FOUND);
        return;
    }

    if (rename_info->new_parent_len) {
        /* We looked up a parent path, store it */
        rename_info->new_parent_handle = oh;
    } else {
        /* Simple rename - tree root */
        request->set_info.parent_handle = oh;
    }

    /* Check if destination exists */
    chimera_vfs_lookup_at(
        request->compound->thread->vfs_thread,
        &request->session_handle->session->cred,
        oh,
        dest_name,
        dest_name_len,
        CHIMERA_VFS_ATTR_MODE | CHIMERA_VFS_ATTR_FH | CHIMERA_VFS_ATTR_DOS_ATTRIBUTES,
        0,
        chimera_smb_set_info_rename_check_dest_callback,
        request);

} /* chimera_smb_set_info_rename_open_dest_parent_callback */

static void
chimera_smb_set_info_rename_lookup_dest_parent_callback(
    enum chimera_vfs_error    error_code,
    struct chimera_vfs_attrs *attr,
    void                     *private_data)
{
    struct chimera_smb_request *request    = private_data;
    struct chimera_vfs_thread  *vfs_thread = request->compound->thread->vfs_thread;

    if (error_code != CHIMERA_VFS_OK) {
        chimera_smb_open_file_release(request, request->set_info.open_file);
        chimera_smb_complete_request(request, SMB2_STATUS_OBJECT_PATH_NOT_FOUND);
        return;
    }

    chimera_vfs_open_fh(
        vfs_thread,
        &request->session_handle->session->cred,
        attr->va_fh,
        attr->va_fh_len,
        CHIMERA_VFS_OPEN_PATH | CHIMERA_VFS_OPEN_INFERRED | CHIMERA_VFS_OPEN_DIRECTORY,
        chimera_smb_set_info_rename_open_dest_parent_callback,
        request);
} /* chimera_smb_set_info_rename_lookup_dest_parent_callback */

static void
chimera_smb_set_info_rename_open_callback(
    enum chimera_vfs_error          error_code,
    struct chimera_vfs_open_handle *oh,
    void                           *private_data)
{
    struct chimera_smb_request     *request       = private_data;
    struct chimera_smb_rename_info *rename_info   = &request->set_info.rename_info;
    char                           *dest_name     = rename_info->new_name;
    size_t                          dest_name_len = rename_info->new_name_len;

    request->set_info.parent_handle = oh;

    if (error_code != CHIMERA_VFS_OK) {
        chimera_smb_open_file_release(request, request->set_info.open_file);
        chimera_smb_complete_request(request, SMB2_STATUS_INTERNAL_ERROR);
        return;
    }

    /* Check if destination exists */
    chimera_vfs_lookup_at(
        request->compound->thread->vfs_thread,
        &request->session_handle->session->cred,
        oh,
        dest_name,
        dest_name_len,
        CHIMERA_VFS_ATTR_MODE | CHIMERA_VFS_ATTR_FH | CHIMERA_VFS_ATTR_DOS_ATTRIBUTES,
        0,
        chimera_smb_set_info_rename_check_dest_callback,
        request);

} /* chimera_smb_set_info_rename_open_callback */

/* ---- stream rename (MS-FSA 2.1.5.15.12.1) ----
 *
 * MS-FSA 2.1.5.15.12.1 "Algorithm for Performing Stream Rename".  A rename
 * target beginning with ':' names a stream of the same file, not a new path for
 * the file: "<:stream>[:$DATA]".  It renames the stream in place on the base
 * file, which keeps every open of it valid. */

static void
chimera_smb_set_info_rename_stream_done(
    enum chimera_vfs_error          error_code,
    const struct chimera_vfs_attrs *pre_attr,
    const struct chimera_vfs_attrs *post_attr,
    void                           *private_data)
{
    struct chimera_smb_request     *request     = private_data;
    struct chimera_smb_open_file   *open_file   = request->set_info.open_file;
    struct chimera_smb_rename_info *rename_info = &request->set_info.rename_info;
    uint32_t                        status;

    (void) pre_attr;
    (void) post_attr;

    chimera_vfs_release(request->compound->thread->vfs_thread, request->set_info.parent_handle);
    request->set_info.parent_handle = NULL;

    switch (error_code) {
        case CHIMERA_VFS_OK:
            status = SMB2_STATUS_SUCCESS;
            break;
        case CHIMERA_VFS_EEXIST:
            status = SMB2_STATUS_OBJECT_NAME_COLLISION;
            break;
        case CHIMERA_VFS_EINVAL:
            status = SMB2_STATUS_INVALID_PARAMETER;
            break;
        case CHIMERA_VFS_ENOENT:
            status = SMB2_STATUS_OBJECT_NAME_NOT_FOUND;
            break;
        default:
            status = SMB2_STATUS_INTERNAL_ERROR;
            break;
    } /* switch */

    if (status == SMB2_STATUS_SUCCESS) {
        char     nname[CHIMERA_SMB_STREAM_NOTIFY_NAME_MAX];
        uint32_t nlen;

        if (open_file->parent_fh_len > 0) {
            nlen = chimera_smb_open_file_notify_name(open_file, nname);
            chimera_vfs_notify_emit(request->compound->thread->shared->vfs->vfs_notify,
                                    open_file->parent_fh, open_file->parent_fh_len,
                                    CHIMERA_VFS_NOTIFY_STREAM_NAME |
                                    CHIMERA_VFS_NOTIFY_STREAM_REMOVED,
                                    nname, nlen, NULL, 0);
        }
        /* A stream handle follows its stream; a handle on the file stays on
         * its (new, empty) unnamed data stream. */
        if (open_file->flags & CHIMERA_SMB_OPEN_FILE_FLAG_STREAM) {
            memcpy(open_file->stream_name, rename_info->new_name + 1, rename_info->new_name_len - 1);
            open_file->stream_name_len = rename_info->new_name_len - 1;
        }
        if (open_file->parent_fh_len > 0) {
            nlen = chimera_smb_open_file_notify_name(open_file, nname);
            chimera_vfs_notify_emit(request->compound->thread->shared->vfs->vfs_notify,
                                    open_file->parent_fh, open_file->parent_fh_len,
                                    CHIMERA_VFS_NOTIFY_STREAM_NAME |
                                    CHIMERA_VFS_NOTIFY_STREAM_ADDED,
                                    nname, nlen, NULL, 0);
        }
    }

    chimera_smb_open_file_release(request, open_file);
    chimera_smb_complete_request(request, status);
} /* chimera_smb_set_info_rename_stream_done */

static void
chimera_smb_set_info_rename_stream_base_cb(
    enum chimera_vfs_error          error_code,
    struct chimera_vfs_open_handle *oh,
    void                           *private_data)
{
    struct chimera_smb_request     *request     = private_data;
    struct chimera_smb_open_file   *open_file   = request->set_info.open_file;
    struct chimera_smb_rename_info *rename_info = &request->set_info.rename_info;

    if (error_code != CHIMERA_VFS_OK) {
        chimera_smb_open_file_release(request, open_file);
        chimera_smb_complete_request(request, SMB2_STATUS_INTERNAL_ERROR);
        return;
    }
    request->set_info.parent_handle = oh;

    chimera_vfs_rename_stream(request->compound->thread->vfs_thread,
                              &request->session_handle->session->cred,
                              oh,
                              open_file->stream_name, open_file->stream_name_len,
                              rename_info->new_name + 1, rename_info->new_name_len - 1,
                              rename_info->replace_if_exist ?
                              CHIMERA_VFS_RENAME_STREAM_REPLACE : 0,
                              chimera_smb_set_info_rename_stream_done,
                              request);
} /* chimera_smb_set_info_rename_stream_base_cb */

/* Returns 1 if the rename was a stream rename (and has been dispatched or
 * answered), 0 if it is an ordinary rename. */
static int
chimera_smb_set_info_rename_stream(struct chimera_smb_request *request)
{
    struct chimera_smb_rename_info *rename_info = &request->set_info.rename_info;
    struct chimera_smb_open_file   *open_file   = request->set_info.open_file;
    char                           *name        = rename_info->new_name;
    uint32_t                        len         = rename_info->new_name_len;
    uint32_t                        status      = SMB2_STATUS_SUCCESS;
    char                           *type;

    if (rename_info->new_parent_len || len == 0 || name[0] != ':') {
        return 0;
    }

    /* The handle's DELETE is for the name it opened, not for the streams. */
    if (open_file->flags & CHIMERA_SMB_OPEN_FILE_FLAG_NAME_DELETE) {
        chimera_smb_open_file_release(request, open_file);
        chimera_smb_complete_request(request, SMB2_STATUS_ACCESS_DENIED);
        return 1;
    }

    /* ":<stream>[:<type>]": only a data stream can be renamed. */
    type = memchr(name + 1, ':', len - 1);
    if (type) {
        uint32_t type_len = len - (uint32_t) (type - name) - 1;

        if (type_len == 0 || memchr(type + 1, ':', type_len)) {
            status = SMB2_STATUS_INVALID_PARAMETER;
        } else if (type_len != 5 || strncasecmp(type + 1, "$DATA", 5) != 0) {
            status = SMB2_STATUS_OBJECT_TYPE_MISMATCH;
        }
        len = (uint32_t) (type - name);
    }

    /* ":" alone names nothing; "::$DATA" is the file's unnamed data stream,
     * which a directory does not have. */
    if (status == SMB2_STATUS_SUCCESS &&
        ((len < 2 && !type) || len - 1 > 255 ||
         (len < 2 && (open_file->flags & CHIMERA_SMB_OPEN_FILE_FLAG_DIRECTORY)))) {
        status = SMB2_STATUS_INVALID_PARAMETER;
    }
    /* A directory has no data stream of its own to rename. */
    if (status == SMB2_STATUS_SUCCESS &&
        (open_file->flags & CHIMERA_SMB_OPEN_FILE_FLAG_DIRECTORY) &&
        !(open_file->flags & CHIMERA_SMB_OPEN_FILE_FLAG_STREAM)) {
        status = SMB2_STATUS_INVALID_PARAMETER;
    }
    /* The unnamed data stream cannot be renamed onto itself. */
    if (status == SMB2_STATUS_SUCCESS && len < 2 &&
        !(open_file->flags & CHIMERA_SMB_OPEN_FILE_FLAG_STREAM)) {
        chimera_smb_open_file_release(request, open_file);
        chimera_smb_complete_request(request, SMB2_STATUS_SUCCESS);
        return 1;
    }
    /* A server or backend without named streams makes none by a rename either:
     * the name is refused as the CREATE of it is. */
    if (status == SMB2_STATUS_SUCCESS &&
        !chimera_smb_named_streams_enabled(
            open_file->handle->vfs_module->capabilities,
            request->compound->thread->shared->config.named_streams)) {
        status = SMB2_STATUS_OBJECT_NAME_INVALID;
    }
    if (status != SMB2_STATUS_SUCCESS) {
        chimera_smb_open_file_release(request, open_file);
        chimera_smb_complete_request(request, status);
        return 1;
    }

    rename_info->new_name_len = len;

    /* The same stream (names compare without case): nothing to do. */
    if ((open_file->flags & CHIMERA_SMB_OPEN_FILE_FLAG_STREAM) &&
        open_file->stream_name_len == len - 1 &&
        strncasecmp(open_file->stream_name, name + 1, len - 1) == 0) {
        chimera_smb_open_file_release(request, open_file);
        chimera_smb_complete_request(request, SMB2_STATUS_SUCCESS);
        return 1;
    }

    if (open_file->flags & CHIMERA_SMB_OPEN_FILE_FLAG_STREAM) {
        chimera_vfs_open_fh(request->compound->thread->vfs_thread,
                            &request->session_handle->session->cred,
                            open_file->base_fh, open_file->base_fh_len,
                            CHIMERA_VFS_OPEN_PATH | CHIMERA_VFS_OPEN_INFERRED,
                            chimera_smb_set_info_rename_stream_base_cb,
                            request);
    } else {
        chimera_vfs_open_fh(request->compound->thread->vfs_thread,
                            &request->session_handle->session->cred,
                            open_file->handle->fh, open_file->handle->fh_len,
                            CHIMERA_VFS_OPEN_PATH | CHIMERA_VFS_OPEN_INFERRED,
                            chimera_smb_set_info_rename_stream_base_cb,
                            request);
    }
    return 1;
} /* chimera_smb_set_info_rename_stream */

void
chimera_smb_set_info_rename_process(struct chimera_smb_request *request)
{
    struct chimera_vfs_thread      *vfs_thread  = request->compound->thread->vfs_thread;
    struct chimera_smb_tree        *tree        = request->tree;
    struct chimera_smb_rename_info *rename_info = &request->set_info.rename_info;
    struct chimera_smb_open_file   *open_file   = request->set_info.open_file;

    /* MS-FSA 2.1.5.15.12 FileRenameInformation: if the handle was
     * not opened with DELETE access, the rename MUST fail with ACCESS_DENIED
     * (the rename removes the old name from its parent and adds a new one, so
     * the source handle's GrantedAccess must include DELETE).  Gate here, ahead
     * of the destination-existence probe — otherwise a target collision would
     * surface as OBJECT_NAME_COLLISION and mask the real authorization error. */
    if (!(open_file->granted_access & SMB2_DELETE)) {
        chimera_smb_open_file_release(request, open_file);
        chimera_smb_complete_request(request, SMB2_STATUS_ACCESS_DENIED);
        return;
    }

    if (chimera_smb_set_info_rename_stream(request)) {
        return;
    }

    if (rename_info->new_parent_len) {
        /* Moving to a different directory - lookup the new parent path */
        chimera_vfs_lookup(
            vfs_thread,
            &request->session_handle->session->cred,
            tree->fh,
            tree->fh_len,
            rename_info->new_parent,
            rename_info->new_parent_len,
            CHIMERA_VFS_ATTR_FH,
            0,
            chimera_smb_set_info_rename_lookup_dest_parent_callback,
            request);
    } else {
        /* Destination is in tree root (no parent path specified) */
        chimera_vfs_open_fh(
            vfs_thread,
            &request->session_handle->session->cred,
            tree->fh,
            tree->fh_len,
            CHIMERA_VFS_OPEN_INFERRED | CHIMERA_VFS_OPEN_PATH | CHIMERA_VFS_OPEN_DIRECTORY,
            chimera_smb_set_info_rename_open_callback,
            request);
    }
} /* chimera_smb_set_info_rename_process */


/* Parse functions for SET_INFO SMB2_FILE_RENAME_INFO
 * request structures
 * Structure:
 *  Offset  Size  Field
 *  0       1     ReplaceIfExists (BOOLEAN)
 *  1       7     Reserved (ignored)
 *  8       8     RootDirectory (handle) -> MUST be 0 for network ops
 *  16      4     FileNameLength (bytes)
 *  20      N     FileName (UTF-16LE, NOT null-terminated)
 *  20+N    P     Padding (optional; ignored). Total size >= 24 bytes.
 */

int
chimera_smb_parse_rename_info(
    struct evpl_iovec_cursor   *cursor,
    struct chimera_smb_request *request)
{
    struct chimera_smb_rename_info *rename_info = &request->set_info.rename_info;
    uint64_t                        root_dir;
    uint16_t                        name16[SMB_FILENAME_MAX];  /* UTF-16LE bytes */
    uint32_t                        name_len;

    /* Initialize the new_parent_handle to NULL */
    rename_info->new_parent_handle = NULL;

    int                             prc = 0;
    prc |= evpl_iovec_cursor_try_get_uint8(cursor, &rename_info->replace_if_exist);
    prc |= evpl_iovec_cursor_try_skip(cursor, 7); /* Reserved */
    prc |= evpl_iovec_cursor_try_get_uint64(cursor, &root_dir);
    prc |= evpl_iovec_cursor_try_get_uint32(cursor, &name_len);

    if (unlikely(prc)) {
        chimera_smb_error("SET_INFO RENAME_INFO request truncated in fixed body");
        request->status = SMB2_STATUS_INFO_LENGTH_MISMATCH;
        return -1;
    }

    if (root_dir != 0) {
        // Non-zero root directory not supported
        chimera_smb_error("SET_INFO RENAME_INFO with non-zero root directory not supported");
        request->status = SMB2_STATUS_INVALID_PARAMETER;
        return -1;
    }
    if (name_len > sizeof(name16)) {
        chimera_smb_error("SET_INFO RENAME_INFO request: UTF-16 name too long (%u bytes)",
                          name_len);
        request->status = SMB2_STATUS_INFO_LENGTH_MISMATCH;
        return -1;
    }

    if (unlikely(evpl_iovec_cursor_try_copy(cursor, (uint8_t *) name16, name_len) != 0)) {
        chimera_smb_error("SET_INFO RENAME_INFO name runs past the input buffer");
        request->status = SMB2_STATUS_INFO_LENGTH_MISMATCH;
        return -1;
    }
    /* Convert UTF-16LE name to UTF-8 */
    rename_info->new_parent_len = chimera_smb_utf16le_to_utf8(&request->compound->thread->iconv_ctx,
                                                              name16,
                                                              name_len,
                                                              rename_info->new_parent,
                                                              sizeof(rename_info->new_parent));

    if (rename_info->new_parent_len < 0) {
        chimera_smb_error("SET_INFO RENAME_INFO failed to convert new name to UTF-8");
        request->status = SMB2_STATUS_OBJECT_NAME_INVALID;
        return -1;
    }

    /* Split into parent path and name, similar to chimera_smb_parse_create */
    char *slash = strrchr(rename_info->new_parent, '\\');

    if (slash) {
        *slash                      = '\0';
        rename_info->new_name       = slash + 1;
        rename_info->new_name_len   = rename_info->new_parent_len - (slash - rename_info->new_parent) - 1;
        rename_info->new_parent_len = slash - rename_info->new_parent;

        chimera_smb_slash_back_to_forward(rename_info->new_parent, rename_info->new_parent_len);
    } else {
        rename_info->new_name       = rename_info->new_parent;
        rename_info->new_name_len   = rename_info->new_parent_len;
        rename_info->new_parent_len = 0;
    }

    return 0;
} /* chimera_smb_parse_rename_info */
