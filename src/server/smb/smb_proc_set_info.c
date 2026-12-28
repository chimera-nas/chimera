// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#include "smb_internal.h"
#include "smb_procs.h"
#include "smb_ea.h"
#include "smb_access.h"
#include "common/misc.h"
#include "vfs/vfs.h"
#include "vfs/vfs_procs.h"
#include "vfs/vfs_release.h"
#include "vfs/vfs_notify.h"

static inline uint32_t chimera_smb_set_info_error_status(
    enum chimera_vfs_error error_code);

static void
chimera_smb_set_info_callback(
    enum chimera_vfs_error    error_code,
    struct chimera_vfs_attrs *pre_attr,
    struct chimera_vfs_attrs *set_attr,
    struct chimera_vfs_attrs *post_attr,
    void                     *private_data)
{
    struct chimera_smb_request *request = private_data;

    if (!error_code && request->set_info.open_file->parent_fh_len > 0) {
        struct chimera_server_smb_thread *thread = request->compound->thread;
        uint32_t                          mask   = request->set_info.notify_mask ?
            request->set_info.notify_mask : CHIMERA_VFS_NOTIFY_ATTRS_CHANGED;

        /* Self-exempt the parent directory lease named by the operating open's
         * ParentLeaseKey: a setinfo issued through a handle that supplied the
         * correct parent key must not break that directory's lease (MS-SMB2
         * dirlease; dirlease.set{eof,dos,*time} cases 1.1/2.1). */
        uint64_t                          skip_lo, skip_hi;
        bool                              has_skip = chimera_smb_parent_lease_skip(
            request->set_info.open_file->parent_lease_key, &skip_lo, &skip_hi);

        char                              nname[CHIMERA_SMB_STREAM_NOTIFY_NAME_MAX];
        uint32_t                          nlen = chimera_smb_open_file_notify_name(
            request->set_info.open_file, nname);

        /* A size change on a named stream changes that stream only. */
        if ((request->set_info.open_file->flags & CHIMERA_SMB_OPEN_FILE_FLAG_STREAM) &&
            (mask & CHIMERA_VFS_NOTIFY_STREAM_SIZE)) {
            mask = CHIMERA_VFS_NOTIFY_STREAM_SIZE;
        }

        chimera_vfs_notify_emit_lease(thread->shared->vfs->vfs_notify,
                                      request->set_info.open_file->parent_fh,
                                      request->set_info.open_file->parent_fh_len,
                                      mask,
                                      nname,
                                      nlen,
                                      NULL, 0,
                                      skip_lo, skip_hi, has_skip);
    }

    chimera_smb_open_file_release(request, request->set_info.open_file);

    chimera_smb_complete_request(request, chimera_smb_set_info_error_status(error_code));
} /* chimera_smb_set_info_callback */

/* Size mutations are made through an authorized open. Preserve its cache
 * owner so resizing never recalls the caller's own shared lease. */
static void
chimera_smb_set_info_size(struct chimera_smb_request *request)
{
    struct chimera_smb_open_file *open_file = request->set_info.open_file;
    struct chimera_claim_actor    actor     = {
        .owner          = {
            .proto      = CHIMERA_CLAIM_PROTO_SMB2,
            .client_key = request->session_handle->session->client_key,
            .owner_lo   = open_file->file_id.pid,
            .owner_hi   = open_file->file_id.vid,
        },
        .op_handle      = open_file->handle,
    };

    if (open_file->grant) {
        actor.owner = open_file->grant->claim.owner;
    }
    chimera_vfs_fsetattr_owned(request->compound->thread->vfs_thread,
                               &request->session_handle->session->cred,
                               open_file->handle, &request->set_info.vfs_attrs,
                               0, 0, chimera_smb_set_info_callback, request, &actor);
} /* chimera_smb_set_info_size */

/* Map a VFS error from a SetInfo operation (hard link, rename, etc.) to the
 * SMB2 status the client expects, instead of collapsing every failure to
 * INTERNAL_ERROR (which surfaces as EIO).  A hard link onto an existing name is
 * the important one: OBJECT_NAME_COLLISION -> EEXIST, matching link(2). */
static inline uint32_t
chimera_smb_set_info_error_status(enum chimera_vfs_error error_code)
{
    switch (error_code) {
        case CHIMERA_VFS_OK:           return SMB2_STATUS_SUCCESS;
        case CHIMERA_VFS_EEXIST:       return SMB2_STATUS_OBJECT_NAME_COLLISION;
        case CHIMERA_VFS_ENOENT:
        /* An object that is gone: SMB has one status for that and for a name
         * that was never there. */
        case CHIMERA_VFS_ESTALE:       return SMB2_STATUS_OBJECT_NAME_NOT_FOUND;
        case CHIMERA_VFS_EACCES:
        case CHIMERA_VFS_EPERM:        return SMB2_STATUS_ACCESS_DENIED;
        case CHIMERA_VFS_EISDIR:       return SMB2_STATUS_FILE_IS_A_DIRECTORY;
        case CHIMERA_VFS_ENOTDIR:      return SMB2_STATUS_NOT_A_DIRECTORY;
        case CHIMERA_VFS_ENOTEMPTY:    return SMB2_STATUS_DIRECTORY_NOT_EMPTY;
        case CHIMERA_VFS_EXDEV:        return SMB2_STATUS_NOT_SAME_DEVICE;
        case CHIMERA_VFS_EMLINK:       return SMB2_STATUS_TOO_MANY_LINKS;
        case CHIMERA_VFS_ENOSPC:
        case CHIMERA_VFS_EDQUOT:       return SMB2_STATUS_DISK_FULL;
        case CHIMERA_VFS_ENAMETOOLONG: return SMB2_STATUS_NAME_TOO_LONG;
        case CHIMERA_VFS_EROFS:        return SMB2_STATUS_MEDIA_WRITE_PROTECTED;
        default:                       return SMB2_STATUS_INTERNAL_ERROR;
    } /* switch */
} /* chimera_smb_set_info_error_status */

static void
chimera_smb_set_info_link_callback(
    enum chimera_vfs_error    error_code,
    struct chimera_vfs_attrs *r_attr,
    struct chimera_vfs_attrs *r_dir_pre_attr,
    struct chimera_vfs_attrs *r_dir_post_attr,
    void                     *private_data)
{
    struct chimera_smb_request *request = private_data;

    if (request->set_info.parent_handle) {
        chimera_vfs_release(request->compound->thread->vfs_thread, request->set_info.parent_handle);
        request->set_info.parent_handle = NULL;
    }

    if (request->set_info.rename_info.new_parent_handle) {
        chimera_vfs_release(request->compound->thread->vfs_thread,
                            request->set_info.rename_info.new_parent_handle);
        request->set_info.rename_info.new_parent_handle = NULL;
    }

    chimera_smb_open_file_release(request, request->set_info.open_file);

    chimera_smb_complete_request(request,
                                 chimera_smb_set_info_error_status(error_code));
} /* chimera_smb_set_info_link_callback */

/* The destination directory is open and the caller may link the file. */
static void
chimera_smb_set_info_link_dispatch(struct chimera_smb_request *request)
{
    struct chimera_smb_open_file   *open_file   = request->set_info.open_file;
    struct chimera_smb_rename_info *rename_info = &request->set_info.rename_info;
    struct chimera_vfs_open_handle *oh          = rename_info->new_parent_len ?
        rename_info->new_parent_handle : request->set_info.parent_handle;

    chimera_vfs_link_at(
        request->compound->thread->vfs_thread,
        &request->session_handle->session->cred,
        open_file->handle->fh,
        open_file->handle->fh_len,
        oh->fh,
        oh->fh_len,
        rename_info->new_name,
        rename_info->new_name_len,
        rename_info->replace_if_exist,
        0,
        0,
        0,
        /* SMB rename via link: self-exempt the directory lease named by the
         * operating open's ParentLeaseKey (dirlease.rename correct-parent case). */
        open_file->parent_lease_key,
        /* ...and self-exempt the linker's own file lease from the source recall. */
        open_file->handle,
        chimera_smb_set_info_link_callback,
        request);
} /* chimera_smb_set_info_link_dispatch */

/* The file's attributes are read: judge whether the caller may link it. */
static void
chimera_smb_set_info_link_getattr_callback(
    enum chimera_vfs_error    error_code,
    struct chimera_vfs_attrs *attr,
    void                     *private_data)
{
    struct chimera_smb_request    *request   = private_data;
    struct chimera_smb_open_file  *open_file = request->set_info.open_file;
    const struct chimera_vfs_cred *cred      = &request->session_handle->session->cred;

    if (error_code == CHIMERA_VFS_OK && cred->uid != 0 &&
        chimera_vfs_gate_attrs_missing(attr,
                                       open_file->handle->vfs_module->capabilities)) {
        error_code = CHIMERA_VFS_EIO;
    }

    if (error_code == CHIMERA_VFS_OK &&
        !chimera_smb_access_check(attr, cred, SMB2_FILE_WRITE_ATTRIBUTES)) {
        /* No directory can be linked, and that is answered first. */
        error_code = (open_file->flags & CHIMERA_SMB_OPEN_FILE_FLAG_DIRECTORY) ?
            CHIMERA_VFS_EISDIR : CHIMERA_VFS_EACCES;
    }

    if (error_code != CHIMERA_VFS_OK) {
        chimera_smb_set_info_link_callback(error_code, NULL, NULL, NULL, request);
        return;
    }

    chimera_smb_set_info_link_dispatch(request);
} /* chimera_smb_set_info_link_getattr_callback */

static void
chimera_smb_set_info_link_open_dir_callback(
    enum chimera_vfs_error          error_code,
    struct chimera_vfs_open_handle *oh,
    void                           *private_data)
{
    struct chimera_smb_request     *request     = private_data;
    struct chimera_smb_open_file   *open_file   = request->set_info.open_file;
    struct chimera_smb_rename_info *rename_info = &request->set_info.rename_info;

    if (rename_info->new_parent_len) {
        rename_info->new_parent_handle = oh;
    } else {
        request->set_info.parent_handle = oh;
    }

    if (error_code != CHIMERA_VFS_OK) {
        chimera_smb_open_file_release(request, request->set_info.open_file);
        chimera_smb_complete_request(request, SMB2_STATUS_INTERNAL_ERROR);
        return;
    }

    /* Linking a file takes FILE_WRITE_ATTRIBUTES on it, as on NTFS: held by
     * the handle, or granted by the file's descriptor as it is now.  MS-FSA
     * 2.1.5.15.7 names no right on the file. */
    if (open_file->granted_access & SMB2_FILE_WRITE_ATTRIBUTES) {
        chimera_smb_set_info_link_dispatch(request);
        return;
    }

    chimera_vfs_getattr(
        request->compound->thread->vfs_thread,
        &request->session_handle->session->cred,
        open_file->handle,
        CHIMERA_VFS_ATTR_MASK_STAT | CHIMERA_VFS_ATTR_ACL,
        chimera_smb_set_info_link_getattr_callback,
        request);
} /* chimera_smb_set_info_link_open_dir_callback */

static void
chimera_smb_set_info_link_lookup_parent_callback(
    enum chimera_vfs_error    error_code,
    struct chimera_vfs_attrs *attr,
    void                     *private_data)
{
    struct chimera_smb_request *request = private_data;

    if (error_code != CHIMERA_VFS_OK) {
        chimera_smb_open_file_release(request, request->set_info.open_file);
        chimera_smb_complete_request(request, SMB2_STATUS_OBJECT_PATH_NOT_FOUND);
        return;
    }

    chimera_vfs_open_fh(
        request->compound->thread->vfs_thread,
        &request->session_handle->session->cred,
        attr->va_fh,
        attr->va_fh_len,
        CHIMERA_VFS_OPEN_PATH | CHIMERA_VFS_OPEN_INFERRED | CHIMERA_VFS_OPEN_DIRECTORY,
        chimera_smb_set_info_link_open_dir_callback,
        request);
} /* chimera_smb_set_info_link_lookup_parent_callback */

static void
chimera_smb_set_info_link_process(struct chimera_smb_request *request)
{
    struct chimera_vfs_thread      *vfs_thread  = request->compound->thread->vfs_thread;
    struct chimera_smb_tree        *tree        = request->tree;
    struct chimera_smb_rename_info *rename_info = &request->set_info.rename_info;

    /* A named stream has no directory entry to add (MS-FSA 2.1.5.15.7). */
    if (request->set_info.open_file->flags & CHIMERA_SMB_OPEN_FILE_FLAG_STREAM) {
        chimera_smb_open_file_release(request, request->set_info.open_file);
        chimera_smb_complete_request(request, SMB2_STATUS_INVALID_PARAMETER);
        return;
    }

    if (rename_info->new_parent_len) {
        chimera_vfs_lookup(
            vfs_thread,
            &request->session_handle->session->cred,
            tree->fh,
            tree->fh_len,
            rename_info->new_parent,
            rename_info->new_parent_len,
            CHIMERA_VFS_ATTR_FH,
            0,
            chimera_smb_set_info_link_lookup_parent_callback,
            request);
    } else {
        chimera_vfs_open_fh(
            vfs_thread,
            &request->session_handle->session->cred,
            tree->fh,
            tree->fh_len,
            CHIMERA_VFS_OPEN_INFERRED | CHIMERA_VFS_OPEN_PATH | CHIMERA_VFS_OPEN_DIRECTORY,
            chimera_smb_set_info_link_open_dir_callback,
            request);
    }
} /* chimera_smb_set_info_link_process */

/* Let the backend stamp the ChangeTime with the current time: it does so for
 * a set that does not carry the ChangeTime at all. */
static inline void
chimera_smb_set_info_stamp_change_time(struct chimera_vfs_attrs *attr)
{
    attr->va_req_mask &= ~CHIMERA_VFS_ATTR_CTIME;
    attr->va_set_mask &= ~CHIMERA_VFS_ATTR_CTIME;
} /* chimera_smb_set_info_stamp_change_time */

/* A handle that took control of the ChangeTime keeps it through its own size
 * changes as well (MS-FSA 2.1.4.18 moves it only while Open.UserSetChangeTime
 * is clear): carry it as "preserve", or the backend stamps it. */
static inline void
chimera_smb_set_info_keep_change_time(struct chimera_smb_request *request)
{
    struct chimera_vfs_attrs *attr = &request->set_info.vfs_attrs;

    if (request->set_info.open_file->flags & CHIMERA_SMB_OPEN_FILE_CHANGE_TIME_STICKY) {
        attr->va_ctime.tv_sec  = 0;
        attr->va_ctime.tv_nsec = CHIMERA_VFS_TIME_OMIT;
        attr->va_req_mask     |= CHIMERA_VFS_ATTR_CTIME;
        attr->va_set_mask     |= CHIMERA_VFS_ATTR_CTIME;
    }
} /* chimera_smb_set_info_keep_change_time */

/* Decide what a FileBasicInformation set does to the ChangeTime, and keep the
 * handle's Open.UserSetChangeTime, in the order of MS-FSA 2.1.5.15.2.
 *
 * The request's ChangeTime is a value to store, -1 (keep it and take control
 * of it), -2 (hand control back) or 0 (neither).  A value is already in
 * vfs_attrs; every other case arrives here as "keep" (TIME_OMIT) and stays so
 * unless the set changes the file while nothing holds the ChangeTime:
 *
 *  - the attributes really change (step 4.5.4), judged with the control the
 *    handle had BEFORE this request -- a -2 sent with new attributes does not
 *    move the ChangeTime, the next change does;
 *  - one of the other three times is set (steps 8.5, 10.1.2.5, 12.1.2.5),
 *    judged with the control the handle has AFTER it.
 *
 * Whether the attributes really change is only known once the stored ones are
 * read, so that half is left to chimera_smb_set_info_basic_getattr_callback
 * through ctime_follows_attrs. */
static void
chimera_smb_set_info_basic_change_time(struct chimera_smb_request *request)
{
    struct chimera_smb_open_file   *open_file = request->set_info.open_file;
    const struct chimera_smb_attrs *in        = &request->set_info.attrs;
    struct chimera_vfs_attrs       *attr      = &request->set_info.vfs_attrs;
    int                             was_sticky;
    int                             time_set;

    was_sticky = !!(open_file->flags & CHIMERA_SMB_OPEN_FILE_CHANGE_TIME_STICKY);
    time_set   = !chimera_smb_time_is_omit(in->smb_crttime) ||
        !chimera_smb_time_is_omit(in->smb_atime) ||
        !chimera_smb_time_is_omit(in->smb_mtime);

    request->set_info.ctime_follows_attrs = 0;

    if (in->smb_ctime == UINT64_MAX - 1) {
        open_file->flags &= ~CHIMERA_SMB_OPEN_FILE_CHANGE_TIME_STICKY;
    } else if (in->smb_ctime != 0) {
        open_file->flags |= CHIMERA_SMB_OPEN_FILE_CHANGE_TIME_STICKY;
    }

    /* A value to store, or -1: nothing else in the request moves it. */
    if (in->smb_ctime != 0 && in->smb_ctime != UINT64_MAX - 1) {
        return;
    }

    if (time_set &&
        !(open_file->flags & CHIMERA_SMB_OPEN_FILE_CHANGE_TIME_STICKY)) {
        chimera_smb_set_info_stamp_change_time(attr);
    } else if (!was_sticky &&
               (attr->va_set_mask & CHIMERA_VFS_ATTR_DOS_ATTRIBUTES)) {
        request->set_info.ctime_follows_attrs = 1;
    }
} /* chimera_smb_set_info_basic_change_time */

/* Merge a FileBasicInformation attribute change into the stored DOS set. */
static void
chimera_smb_set_info_basic_getattr_callback(
    enum chimera_vfs_error    error_code,
    struct chimera_vfs_attrs *attr,
    void                     *private_data)
{
    struct chimera_smb_request *request = private_data;
    int                         have    = !error_code &&
        (attr->va_set_mask & CHIMERA_VFS_ATTR_DOS_ATTRIBUTES);

    /* The ChangeTime waited on whether the attributes really change (MS-FSA
     * 2.1.5.15.2 step 4.5).  A backend that reports none has nothing to
     * compare with: take the set for a change. */
    if (request->set_info.ctime_follows_attrs &&
        !(have &&
          (attr->va_dos_attributes & SMB_DOS_ATTR_SETTABLE) ==
          (request->set_info.vfs_attrs.va_dos_attributes & SMB_DOS_ATTR_SETTABLE))) {
        chimera_smb_set_info_stamp_change_time(&request->set_info.vfs_attrs);
    }

    if (have) {
        request->set_info.vfs_attrs.va_dos_attributes |=
            attr->va_dos_attributes & ~(SMB_DOS_ATTR_SETTABLE | SMB2_FILE_ATTRIBUTE_NORMAL);
    }

    chimera_vfs_setattr_granted(
        request->compound->thread->vfs_thread,
        &request->session_handle->session->cred,
        request->set_info.open_file->handle,
        &request->set_info.vfs_attrs,
        0,
        0,
        0,
        chimera_smb_setattr_rights(request->set_info.open_file->granted_access,
                                   request->set_info.open_file->maximal_access),
        chimera_smb_set_info_callback,
        request,
        NULL);
} /* chimera_smb_set_info_basic_getattr_callback */

/* An EndOfFile set that truncates a data file leaves its AllocationSize where
 * it was until the handle closes: NTFS gives back the clusters past the new EOF
 * at cleanup, not at the set (IFSTest EndOfFileInformationTest reads the old
 * allocation back through the open handle).  Keep the old allocation as the
 * backend's reservation and have the close drop it. */
static void
chimera_smb_set_info_eof_getattr_callback(
    enum chimera_vfs_error    error_code,
    struct chimera_vfs_attrs *attr,
    void                     *private_data)
{
    struct chimera_smb_request *request  = private_data;
    uint64_t                    new_size = request->set_info.vfs_attrs.va_size;

    if (!error_code && (attr->va_set_mask & CHIMERA_VFS_ATTR_SIZE) &&
        new_size < attr->va_size) {
        uint64_t alloc = chimera_smb_alloc_size(attr);

        if (alloc > chimera_smb_round_cluster(new_size)) {
            request->set_info.vfs_attrs.va_alloc_size = alloc;
            request->set_info.vfs_attrs.va_req_mask  |= CHIMERA_VFS_ATTR_ALLOC_SIZE;
            request->set_info.vfs_attrs.va_set_mask  |= CHIMERA_VFS_ATTR_ALLOC_SIZE;
            request->set_info.open_file->flags       |= CHIMERA_SMB_OPEN_FILE_TRUNCATED;
        }
    }

    chimera_smb_set_info_size(request);
} /* chimera_smb_set_info_eof_getattr_callback */

/* Resolve a FileAllocationInformation set once the current size is known.
 * Truncate (and advance LastWriteTime) only when the requested allocation is
 * below the current EOF; otherwise leave the data/EOF alone and just touch the
 * inode so ChangeTime advances. */
static void
chimera_smb_set_info_allocation_getattr_callback(
    enum chimera_vfs_error    error_code,
    struct chimera_vfs_attrs *attr,
    void                     *private_data)
{
    struct chimera_smb_request *request    = private_data;
    uint64_t                    alloc_size = request->set_info.vfs_attrs.va_size;
    uint64_t                    cur_size;

    if (unlikely(error_code)) {
        chimera_smb_open_file_release(request, request->set_info.open_file);
        chimera_smb_complete_request(request, SMB2_STATUS_INTERNAL_ERROR);
        return;
    }

    cur_size = attr->va_size;

    /* The allocation becomes the request rounded to whole clusters (MS-FSA
     * 2.1.5.15.1 FileAllocationInformation); the backend keeps the part past
     * EOF as a reservation. */
    request->set_info.vfs_attrs.va_req_mask   = CHIMERA_VFS_ATTR_SIZE | CHIMERA_VFS_ATTR_ALLOC_SIZE;
    request->set_info.vfs_attrs.va_set_mask   = CHIMERA_VFS_ATTR_SIZE | CHIMERA_VFS_ATTR_ALLOC_SIZE;
    request->set_info.vfs_attrs.va_alloc_size = chimera_smb_round_cluster(alloc_size);

    if (alloc_size < cur_size) {
        request->set_info.vfs_attrs.va_size = alloc_size;
        if (!(request->set_info.open_file->flags & CHIMERA_SMB_OPEN_FILE_WRITE_TIME_STICKY)) {
            request->set_info.vfs_attrs.va_mtime.tv_nsec = CHIMERA_VFS_TIME_NOW;
            request->set_info.vfs_attrs.va_req_mask     |= CHIMERA_VFS_ATTR_MTIME;
            request->set_info.vfs_attrs.va_set_mask     |= CHIMERA_VFS_ATTR_MTIME;
        }
    } else {
        /* No EOF change: re-set the unchanged size so the backend advances
         * ChangeTime without disturbing LastWriteTime. */
        request->set_info.vfs_attrs.va_size = cur_size;
    }

    chimera_smb_set_info_keep_change_time(request);

    chimera_smb_set_info_size(request);
} /* chimera_smb_set_info_allocation_getattr_callback */

/* Completion for the delete-on-close caching-lease recall: the recall has
 * drained (every OTHER holder's handle lease was broken and acknowledged), so the
 * peer's break is now visible to the client.  Reply to the SetInfo.  Replying
 * only after the recall drains is what makes the break deterministically precede
 * the reply (the client checks lease_break_info.count synchronously right after
 * smb2_setinfo_file -- smb2.lease.unlink). */
static void
chimera_smb_set_info_doc_recall_callback(
    enum chimera_vfs_error error_code,
    void                  *private_data)
{
    struct chimera_smb_request *request = private_data;

    (void) error_code;

    chimera_smb_open_file_release(request, request->set_info.open_file);
    chimera_smb_complete_request(request, SMB2_STATUS_SUCCESS);
} /* chimera_smb_set_info_doc_recall_callback */

/* Mark the open's file, or its named stream, for deletion and answer. */
static void
chimera_smb_set_info_disposition_set(struct chimera_smb_request *request)
{
    struct chimera_smb_open_file *open_file = request->set_info.open_file;

    open_file->flags |= CHIMERA_SMB_OPEN_FILE_FLAG_DELETE_ON_CLOSE;

    /* A POSIX-semantics delete takes the name away when this open closes, not
     * when the file's last open does (chimera_smb_open_file_release_doc). */
    if (request->set_info.attrs.smb_disposition_posix) {
        open_file->flags |= CHIMERA_SMB_OPEN_FILE_FLAG_POSIX_DELETE;
    } else {
        open_file->flags &= ~CHIMERA_SMB_OPEN_FILE_FLAG_POSIX_DELETE;
    }

    /* A named-stream delete-on-close removes only the stream (via
     * chimera_vfs_remove_stream in the close handler), never the base file --
     * so do NOT arm the VFS doc mechanism (which would remove_at the whole
     * file). */
    if (open_file->flags & CHIMERA_SMB_OPEN_FILE_FLAG_STREAM) {
        chimera_smb_open_file_release(request, open_file);
        chimera_smb_complete_request(request, SMB2_STATUS_SUCCESS);
        return;
    }

    /* The file is now delete-pending: a subsequent name open is answered
     * STATUS_DELETE_PENDING while this handle keeps it open (MS-FSA;
     * smb2.oplock.doc). */
    chimera_vfs_state_set_delete_pending(open_file->share_file_state);

    /* Propagate to VFS handle for final-close deletion */
    chimera_vfs_set_delete_on_close(
        request->compound->thread->vfs_thread,
        open_file->handle,
        open_file->parent_fh,
        open_file->parent_fh_len,
        open_file->name,
        open_file->name_len,
        &request->session_handle->session->cred);

    /* A directory marked for deletion completes the CHANGE_NOTIFYs watching it
     * with DELETE_PENDING now, as Windows does, rather than when the last
     * handle closes (IFSTest NotificationDeleteTest watches and deletes through
     * one handle). */
    if (open_file->flags & CHIMERA_SMB_OPEN_FILE_FLAG_DIRECTORY) {
        chimera_vfs_notify_emit_delete(
            request->compound->thread->shared->vfs->vfs_notify,
            open_file->handle->fh,
            open_file->handle->fh_len);
    }

    /* Setting delete-on-close on an open file is a pending namespace mutation:
     * recall every OTHER holder's HANDLE cache so a peer that cached the open
     * handle re-validates against the impending removal (MS-SMB2;
     * smb2.lease.unlink).  The operating client's own lease is spared.  This
     * PARKS until the recall drains (the peer's break is acked), then replies
     * -- so the break deterministically precedes the SetInfo reply. */
    chimera_vfs_recall_handle_lease(
        request->compound->thread->vfs_thread,
        &request->session_handle->session->cred,
        open_file->handle,
        chimera_smb_set_info_doc_recall_callback,
        request);
} /* chimera_smb_set_info_disposition_set */

/* Take a deletion mark off again and answer. */
static void
chimera_smb_set_info_disposition_clear(struct chimera_smb_request *request)
{
    struct chimera_smb_open_file *open_file = request->set_info.open_file;

    /* A mark still waiting for its checks was asked for before this. */
    open_file->disposition_clears++;

    open_file->flags &= ~(CHIMERA_SMB_OPEN_FILE_FLAG_DELETE_ON_CLOSE |
                          CHIMERA_SMB_OPEN_FILE_FLAG_POSIX_DELETE);

    if (!(open_file->flags & CHIMERA_SMB_OPEN_FILE_FLAG_STREAM)) {
        chimera_vfs_clear_delete_on_close(
            request->compound->thread->vfs_thread,
            open_file->handle);
        /* Disposition turned back off: no longer delete-pending, so new opens
         * succeed again. */
        chimera_vfs_state_clear_delete_pending(open_file->share_file_state);
    }

    chimera_smb_open_file_release(request, open_file);
    chimera_smb_complete_request(request, SMB2_STATUS_SUCCESS);
} /* chimera_smb_set_info_disposition_clear */

/* Has the request's session ended since the request began?  Its handle is then
 * marked closing, or back in the thread's pool, where another logon may have
 * taken it (chimera_smb_compound_advance). */
static bool
chimera_smb_set_info_disposition_session_ended(const struct chimera_smb_request *request)
{
    const struct chimera_smb_session_handle *session_handle = request->session_handle;

    return !session_handle || session_handle->closing || !session_handle->session ||
           session_handle->session_id !=
           ((request->smb2_hdr.flags & SMB2_FLAGS_RELATED_OPERATIONS) ?
            request->compound->saved_session_id : request->smb2_hdr.session_id);
} /* chimera_smb_set_info_disposition_session_ended */

/* The checks that precede a deletion mark wait on the backend, and a request
 * pipelined behind the SET_INFO does not wait for them.  Returns SUCCESS if the
 * open can still be marked, else why not: a CLOSE or TREE_DISCONNECT ended the
 * open, or a LOGOFF or lost connection the session.  A durable open outlives its
 * session, but no request of that session may act on it any more. */
static uint32_t
chimera_smb_set_info_disposition_overtaken(struct chimera_smb_request *request)
{
    struct chimera_smb_open_file *open_file = request->set_info.open_file;
    struct chimera_smb_tree      *tree      = open_file->tree;
    int                           bucket;
    bool                          gone;

    if (chimera_smb_set_info_disposition_session_ended(request)) {
        return SMB2_STATUS_USER_SESSION_DELETED;
    }

    bucket = open_file->file_id.vid & CHIMERA_SMB_OPEN_FILE_BUCKET_MASK;

    evpl_mutex_lock(&tree->open_files_lock[bucket]);
    gone = (open_file->flags & (CHIMERA_SMB_OPEN_FILE_CLOSED |
                                CHIMERA_SMB_OPEN_FILE_PARKED)) ||
        !open_file->handle;
    evpl_mutex_unlock(&tree->open_files_lock[bucket]);

    return gone ? SMB2_STATUS_FILE_CLOSED : SMB2_STATUS_SUCCESS;
} /* chimera_smb_set_info_disposition_overtaken */

/* Answer a SET_INFO that marked nothing, and drop its hold on the open. */
static void
chimera_smb_set_info_disposition_done(
    struct chimera_smb_request *request,
    uint32_t                    status)
{
    struct chimera_server_smb_thread *thread    = request->compound->thread;
    struct chimera_smb_open_file     *open_file = request->set_info.open_file;
    struct chimera_smb_tree          *tree      = open_file->tree;
    struct chimera_vfs_doc_info       doc_info;
    int                               bucket;
    bool                              last;

    /* A teardown leaves the VFS handle to whoever holds the open last.  If that
     * is this request, a mark the open already had is still to be acted on.
     * Nothing can take another reference on a closed open. */
    bucket = open_file->file_id.vid & CHIMERA_SMB_OPEN_FILE_BUCKET_MASK;
    evpl_mutex_lock(&tree->open_files_lock[bucket]);
    last = (open_file->flags & CHIMERA_SMB_OPEN_FILE_CLOSED) &&
        open_file->refcnt == 1 && open_file->handle;
    evpl_mutex_unlock(&tree->open_files_lock[bucket]);

    if (last && chimera_smb_open_file_release_doc(thread, open_file, &doc_info)) {
        chimera_smb_teardown_doc_unlink(thread, &doc_info);
    }
    chimera_smb_open_file_release(request, open_file);

    if (chimera_smb_set_info_disposition_session_ended(request)) {
        /* Answered without the session, so not signed, as a request that names
         * a session the connection no longer has. */
        request->session_handle  = NULL;
        request->flags          &= ~CHIMERA_SMB_REQUEST_FLAG_SIGN;
        request->smb2_hdr.flags &= ~SMB2_FLAGS_SIGNED;
    }
    chimera_smb_complete_request(request, status);
} /* chimera_smb_set_info_disposition_done */

/* The checks that precede a deletion mark are over: `status` is SUCCESS if the
 * file may be marked, else the refusal. */
static void
chimera_smb_set_info_disposition_checked(
    struct chimera_smb_request *request,
    uint32_t                    status)
{
    struct chimera_server_smb_thread *thread    = request->compound->thread;
    struct chimera_smb_open_file     *open_file = request->set_info.open_file;
    struct chimera_vfs_open_handle   *handle    = request->set_info.disposition_handle;
    struct chimera_vfs_doc_info       doc_info;
    uint32_t                          overtaken;

    /* Opens of one file share its VFS handle, so this can be the last
     * reference to a handle that another open marked, if the opens closed
     * while the checks ran.  Their CLOSEs then left the removal to it. */
    request->set_info.disposition_handle = NULL;
    if (handle && chimera_smb_open_file_release_handle_doc(thread, open_file,
                                                           handle, &doc_info)) {
        chimera_smb_teardown_doc_unlink(thread, &doc_info);
    }

    /* A mark set on an open that has gone would have nothing left to act on it.
     * That the open or session has gone is the answer even where the file's
     * state refuses the mark: there is no open left to say it of. */
    overtaken = chimera_smb_set_info_disposition_overtaken(request);
    if (overtaken != SMB2_STATUS_SUCCESS) {
        status = overtaken;
    }

    /* A mark that a later SET_INFO took off again is not set after it. */
    if (status != SMB2_STATUS_SUCCESS ||
        open_file->disposition_clears != request->set_info.disposition_clears) {
        chimera_smb_set_info_disposition_done(request, status);
        return;
    }

    chimera_smb_set_info_disposition_set(request);
} /* chimera_smb_set_info_disposition_checked */

/* An entry of a directory to be marked for deletion: one is enough. */
static int
chimera_smb_set_info_disposition_dirent_callback(
    uint64_t                        inum,
    uint64_t                        cookie,
    const char                     *name,
    int                             namelen,
    const struct chimera_vfs_attrs *attrs,
    void                           *arg)
{
    struct chimera_smb_request *request = arg;

    (void) inum;
    (void) cookie;
    (void) attrs;

    if ((namelen == 1 && name[0] == '.') ||
        (namelen == 2 && name[0] == '.' && name[1] == '.')) {
        return 0;
    }
    request->set_info.disposition_dir_nonempty = 1;
    return 1;
} /* chimera_smb_set_info_disposition_dirent_callback */

static void
chimera_smb_set_info_disposition_readdir_complete(
    enum chimera_vfs_error          error_code,
    struct chimera_vfs_open_handle *handle,
    uint64_t                        cookie,
    uint64_t                        verifier,
    uint32_t                        eof,
    struct chimera_vfs_attrs       *attr,
    void                           *private_data)
{
    struct chimera_smb_request *request = private_data;
    uint32_t                    status;

    (void) handle;
    (void) cookie;
    (void) verifier;
    (void) eof;
    (void) attr;

    if (request->set_info.disposition_dir_nonempty) {
        status = SMB2_STATUS_DIRECTORY_NOT_EMPTY;
    } else if (error_code == CHIMERA_VFS_EACCES || error_code == CHIMERA_VFS_EPERM) {
        /* The backend does not let this handle list the directory, as another
         * SMB server does not where it was opened for DELETE alone.  That is no
         * reason to refuse the delete: the CLOSE reports a directory that has
         * entries. */
        status = SMB2_STATUS_SUCCESS;
    } else {
        status = chimera_smb_set_info_error_status(error_code);
    }
    chimera_smb_set_info_disposition_checked(request, status);
} /* chimera_smb_set_info_disposition_readdir_complete */

/* The file is not READONLY, or the caller overrides that.  A directory must
 * also be empty; a named stream of one is deleted without regard to it. */
static void
chimera_smb_set_info_disposition_check_empty(struct chimera_smb_request *request)
{
    struct chimera_smb_open_file *open_file = request->set_info.open_file;

    if (!(open_file->flags & CHIMERA_SMB_OPEN_FILE_FLAG_DIRECTORY) ||
        (open_file->flags & CHIMERA_SMB_OPEN_FILE_FLAG_STREAM) ||
        chimera_smb_set_info_disposition_overtaken(request) != SMB2_STATUS_SUCCESS) {
        chimera_smb_set_info_disposition_checked(request, SMB2_STATUS_SUCCESS);
        return;
    }

    request->set_info.disposition_dir_nonempty = 0;

    chimera_vfs_readdir(
        request->compound->thread->vfs_thread,
        &request->session_handle->session->cred,
        open_file->handle,
        0,       /* attr_mask: the names are enough */
        0,       /* dir_attr_mask */
        0,       /* cookie */
        0,       /* verifier */
        0,       /* flags: no EMIT_DOT */
        NULL, 0, /* match everything */
        chimera_smb_set_info_disposition_dirent_callback,
        chimera_smb_set_info_disposition_readdir_complete,
        request);
} /* chimera_smb_set_info_disposition_check_empty */

static void
chimera_smb_set_info_disposition_getattr_callback(
    enum chimera_vfs_error    error_code,
    struct chimera_vfs_attrs *attr,
    void                     *private_data)
{
    struct chimera_smb_request *request = private_data;

    if (error_code != CHIMERA_VFS_OK) {
        chimera_smb_set_info_disposition_checked(
            request, chimera_smb_set_info_error_status(error_code));
        return;
    }

    if ((attr->va_set_mask & CHIMERA_VFS_ATTR_DOS_ATTRIBUTES) &&
        (attr->va_dos_attributes & SMB2_FILE_ATTRIBUTE_READONLY)) {
        chimera_smb_set_info_disposition_checked(request, SMB2_STATUS_CANNOT_DELETE);
        return;
    }

    chimera_smb_set_info_disposition_check_empty(request);
} /* chimera_smb_set_info_disposition_getattr_callback */

/* MS-FSA 2.1.5.15.3 FileDispositionInformation and 2.1.5.15.4
 * FileDispositionInformationEx.  A READONLY file cannot be marked for deletion:
 * STATUS_CANNOT_DELETE, before anything changes.  The attribute is the file's,
 * so it covers a directory and an open of a named stream too.  The Ex class's
 * FILE_DISPOSITION_IGNORE_READONLY_ATTRIBUTE overrides it, if the handle was
 * granted FILE_WRITE_ATTRIBUTES: that caller could clear the attribute.  Then a
 * directory that has entries is refused with STATUS_DIRECTORY_NOT_EMPTY; told
 * at CLOSE instead, a client has already taken the directory for gone. */
static void
chimera_smb_set_info_disposition(struct chimera_smb_request *request)
{
    struct chimera_smb_open_file *open_file = request->set_info.open_file;

    if (!request->set_info.attrs.smb_disposition) {
        chimera_smb_set_info_disposition_clear(request);
        return;
    }

    request->set_info.disposition_handle = NULL;
    request->set_info.disposition_clears = open_file->disposition_clears;

    /* A CLOSE pipelined behind this request does not wait for it, and would
     * close the handle under the checks. */
    if (open_file->handle->cache_id != CHIMERA_VFS_OPEN_ID_SYNTHETIC) {
        chimera_vfs_dup_handle(request->compound->thread->vfs_thread, open_file->handle);
        request->set_info.disposition_handle = open_file->handle;
    }

    if (request->set_info.attrs.smb_disposition_ignore_readonly &&
        (open_file->granted_access & SMB2_FILE_WRITE_ATTRIBUTES)) {
        chimera_smb_set_info_disposition_check_empty(request);
        return;
    }

    chimera_vfs_getattr(
        request->compound->thread->vfs_thread,
        &request->session_handle->session->cred,
        open_file->handle,
        CHIMERA_VFS_ATTR_DOS_ATTRIBUTES,
        chimera_smb_set_info_disposition_getattr_callback,
        request);
} /* chimera_smb_set_info_disposition */

/* ---- FILE_FULL_EA_INFORMATION apply engine (shared by SetInfo and CREATE
 * ExtA): applies a client EA list to the VFS xattr store one entry at a time
 * (zero-length value deletes; names canonicalized case-insensitively against the
 * existing user.* set, Samba-style).  The caller owns ea_buf for the duration
 * and is invoked via `done` with the resulting NTSTATUS.  State lives in a heap
 * context so the engine is independent of the request union. ---- */

struct chimera_smb_ea_apply {
    struct chimera_server_smb_thread *thread;
    const struct chimera_vfs_cred    *cred;
    struct chimera_vfs_open_handle   *handle;
    const uint8_t                    *ea_buf;
    uint32_t                          ea_buf_len;
    uint32_t                          ea_off;
    void                              (*done)(
        uint32_t status,
        void    *arg);
    void                             *arg;
    uint32_t                          list_len;
    uint32_t                          name_len;
    uint8_t                           list[4096];
    char                              name[CHIMERA_VFS_XATTR_NAME_MAX];
};

static void chimera_smb_ea_apply_step(
    struct chimera_smb_ea_apply *a);

static void
chimera_smb_ea_apply_finish(
    struct chimera_smb_ea_apply *a,
    uint32_t                     status)
{
    void  (*done)(
        uint32_t,
        void *) = a->done;
    void *arg = a->arg;

    free(a);
    done(status, arg);
} /* chimera_smb_ea_apply_finish */

static void
chimera_smb_ea_apply_op_cb(
    enum chimera_vfs_error          error_code,
    const struct chimera_vfs_attrs *pre_attr,
    const struct chimera_vfs_attrs *post_attr,
    void                           *private_data)
{
    struct chimera_smb_ea_apply *a = private_data;

    (void) pre_attr;
    (void) post_attr;

    /* Deleting an EA that does not exist is a no-op success. */
    if (error_code != CHIMERA_VFS_OK && error_code != CHIMERA_VFS_ENODATA) {
        chimera_smb_ea_apply_finish(a, chimera_smb_ea_status(error_code));
        return;
    }

    chimera_smb_ea_apply_step(a);
} /* chimera_smb_ea_apply_op_cb */

static void
chimera_smb_ea_apply_step(struct chimera_smb_ea_apply *a)
{
    struct chimera_smb_ea_entry entry;
    const char                 *p, *end;
    int                         found = 0;

    if (a->ea_off >= a->ea_buf_len) {
        chimera_smb_ea_apply_finish(a, SMB2_STATUS_SUCCESS);
        return;
    }

    if (chimera_smb_ea_full_parse_one(a->ea_buf, a->ea_buf_len,
                                      &a->ea_off, &entry) != 0) {
        chimera_smb_ea_apply_finish(a, SMB2_STATUS_EA_LIST_INCONSISTENT);
        return;
    }

    if (entry.name_len == 0 ||
        !chimera_smb_ea_name_valid(entry.name, entry.name_len)) {
        chimera_smb_ea_apply_finish(a, SMB2_STATUS_INVALID_EA_NAME);
        return;
    }

    /* Only Flags 0 and FILE_NEED_EA are defined (MS-FSCC 2.4.15); any other bit
     * makes the entry malformed (MS-FSA fails the set with INVALID_EA_NAME). */
    if (entry.flags & ~FILE_NEED_EA) {
        chimera_smb_ea_apply_finish(a, SMB2_STATUS_INVALID_EA_NAME);
        return;
    }

    /* Reuse an existing case-variant's stored spelling if present. */
    p   = (const char *) a->list;
    end = p + a->list_len;
    while (p < end) {
        uint32_t llen = strlen(p);

        if (chimera_vfs_xattr_is_user(p, llen) &&
            chimera_smb_ea_name_eq(p + CHIMERA_VFS_XATTR_USER_PREFIX_LEN,
                                   llen - CHIMERA_VFS_XATTR_USER_PREFIX_LEN,
                                   entry.name, entry.name_len)) {
            memcpy(a->name, p, llen);
            a->name_len = llen;
            found       = 1;
            break;
        }
        p += llen + 1;
    }

    if (!found) {
        int n = chimera_vfs_xattr_build_user(a->name, sizeof(a->name),
                                             entry.name, entry.name_len);
        if (n < 0) {
            chimera_smb_ea_apply_finish(a, SMB2_STATUS_INVALID_EA_NAME);
            return;
        }
        a->name_len = (uint32_t) n;
    }

    if (entry.value_len == 0) {
        chimera_vfs_remove_xattr(a->thread->vfs_thread, a->cred, a->handle,
                                 a->name, a->name_len,
                                 chimera_smb_ea_apply_op_cb, a);
    } else {
        chimera_vfs_set_xattr(a->thread->vfs_thread, a->cred, a->handle,
                              CHIMERA_VFS_XATTR_EITHER, a->name, a->name_len,
                              entry.value, entry.value_len,
                              chimera_smb_ea_apply_op_cb, a);
    }
} /* chimera_smb_ea_apply_step */

static void
chimera_smb_ea_apply_list_cb(
    enum chimera_vfs_error error_code,
    const char            *names,
    uint32_t               names_len,
    uint32_t               count,
    uint32_t               eof,
    uint64_t               cookie,
    void                  *private_data)
{
    struct chimera_smb_ea_apply *a = private_data;

    (void) names;       /* == a->list (the buffer we passed) */
    (void) count;
    (void) eof;
    (void) cookie;

    /* On error (e.g. ERANGE) just skip case canonicalization. */
    a->list_len = (error_code == CHIMERA_VFS_OK) ? names_len : 0;
    a->ea_off   = 0;
    chimera_smb_ea_apply_step(a);
} /* chimera_smb_ea_apply_list_cb */

void
chimera_smb_ea_apply(
    struct chimera_server_smb_thread *thread,
    const struct chimera_vfs_cred    *cred,
    struct chimera_vfs_open_handle   *handle,
    const uint8_t                    *ea_buf,
    uint32_t                          ea_buf_len,
    void (                           *done )(
        uint32_t status,
        void    *arg),
    void                             *arg)
{
    struct chimera_smb_ea_apply *a;

    if (!(handle->vfs_module->capabilities & CHIMERA_VFS_CAP_XATTR)) {
        done(SMB2_STATUS_EAS_NOT_SUPPORTED, arg);
        return;
    }

    if (ea_buf_len == 0) {
        done(SMB2_STATUS_SUCCESS, arg);
        return;
    }

    a             = calloc(1, sizeof(*a));
    a->thread     = thread;
    a->cred       = cred;
    a->handle     = handle;
    a->ea_buf     = ea_buf;
    a->ea_buf_len = ea_buf_len;
    a->done       = done;
    a->arg        = arg;

    /* List the existing user.* names first so each set can match case-
     * insensitively and reuse the stored spelling. */
    chimera_vfs_list_xattrs(thread->vfs_thread, cred, handle, 0,
                            a->list, sizeof(a->list),
                            chimera_smb_ea_apply_list_cb, a);
} /* chimera_smb_ea_apply */

static void
chimera_smb_set_ea_done(
    uint32_t status,
    void    *arg)
{
    struct chimera_smb_request *request = arg;

    if (request->set_info.ea_buf) {
        free(request->set_info.ea_buf);
        request->set_info.ea_buf = NULL;
    }

    /* A successful EA change fires FILE_NOTIFY_CHANGE_EA on the parent
     * (smb2.change_notify ChangeEa). */
    if (status == SMB2_STATUS_SUCCESS &&
        request->set_info.open_file->parent_fh_len > 0) {
        struct chimera_server_smb_thread *thread = request->compound->thread;

        chimera_vfs_notify_emit(thread->shared->vfs->vfs_notify,
                                request->set_info.open_file->parent_fh,
                                request->set_info.open_file->parent_fh_len,
                                CHIMERA_VFS_NOTIFY_ATTRS_CHANGED,
                                request->set_info.open_file->name,
                                request->set_info.open_file->name_len,
                                NULL, 0);
    }

    chimera_smb_open_file_release(request, request->set_info.open_file);
    chimera_smb_complete_request(request, status);
} /* chimera_smb_set_ea_done */

static void
chimera_smb_set_ea(struct chimera_smb_request *request)
{
    chimera_smb_ea_apply(request->compound->thread,
                         &request->session_handle->session->cred,
                         request->set_info.open_file->handle,
                         request->set_info.ea_buf,
                         request->set_info.ea_buf_len,
                         chimera_smb_set_ea_done, request);
} /* chimera_smb_set_ea */

void
chimera_smb_set_info(struct chimera_smb_request *request)
{
    request->set_info.open_file     = chimera_smb_open_file_resolve(request, &request->set_info.file_id);
    request->set_info.parent_handle = NULL;
    /* Default change-notify event for this SET_INFO; info classes that mutate
     * size override it below.  Cleared here since the request is pooled. */
    request->set_info.notify_mask = 0;

    /* The early exits below answer without reaching the EA path that
     * frees set_info.ea_buf. */
    if (unlikely(!request->set_info.open_file)) {
        chimera_smb_request_release_input(request);
        chimera_smb_complete_request(request, SMB2_STATUS_FILE_CLOSED);
        return;
    }

    /* Named-pipe FIDs carry open_file->handle == NULL (see
     * chimera_smb_create_gen_open_file_pipe); every set-info branch below
     * eventually calls chimera_vfs_setattr / chimera_vfs_getattr on that
     * handle and would deref NULL.  SET_INFO is not defined for named pipe
     * FIDs -- reject cleanly with STATUS_INVALID_DEVICE_REQUEST (what a real
     * pipe filesystem returns). */
    if (unlikely(request->set_info.open_file->type == CHIMERA_SMB_OPEN_FILE_TYPE_PIPE)) {
        chimera_smb_request_release_input(request);
        chimera_smb_open_file_release(request, request->set_info.open_file);
        chimera_smb_complete_request(request, SMB2_STATUS_INVALID_DEVICE_REQUEST);
        return;
    }

    /* MS-SMB2 §3.3.5.2.10: SET_INFO is a mutating op; reject a stale
     * ChannelSequence with FILE_NOT_AVAILABLE. */
    if (chimera_smb_channel_sequence_stale(request->set_info.open_file,
                                           request->channel_sequence, 1)) {
        chimera_smb_request_release_input(request);
        chimera_smb_open_file_release(request, request->set_info.open_file);
        chimera_smb_complete_request(request, SMB2_STATUS_FILE_NOT_AVAILABLE);
        return;
    }

    /* MS-SMB2 3.3.5.21.1: the handle must have been granted the right the
    * information class needs.  Checked against the grant CREATE resolved
    * (generic rights expanded, MAXIMUM_ALLOWED evaluated and trimmed), so a
    * MAXIMUM_ALLOWED handle on a READONLY file cannot change its size. */
    if (request->set_info.info_type == SMB2_INFO_FILE) {
        uint32_t required = chimera_smb_set_info_required_access(
            request->set_info.info_class);

        if (required && !(request->set_info.open_file->granted_access & required)) {
            if (request->set_info.ea_buf) {
                /* FileFullEaInformation's buffer, parsed for chimera_smb_set_ea. */
                free(request->set_info.ea_buf);
                request->set_info.ea_buf = NULL;
            }
            chimera_smb_open_file_release(request, request->set_info.open_file);
            chimera_smb_complete_request(request, SMB2_STATUS_ACCESS_DENIED);
            return;
        }
    }

    switch (request->set_info.info_type) {
        case SMB2_INFO_FILE:
            switch (request->set_info.info_class) {
                case SMB2_FILE_BASIC_INFO:

                    /* FILE_ATTRIBUTE_DIRECTORY says what the object is and
                     * cannot be given to a data stream: MS-FSA 2.1.5.15.2
                     * fails the set with STATUS_INVALID_PARAMETER before it
                     * applies anything.  Dropping the bit and applying the
                     * rest would clear every attribute the request leaves
                     * out.  Only a directory open may carry it; a named
                     * stream's open is never one, whatever it is a stream
                     * of. */
                    if ((request->set_info.attrs.smb_attributes &
                         SMB2_FILE_ATTRIBUTE_DIRECTORY) &&
                        !(request->set_info.open_file->flags &
                          CHIMERA_SMB_OPEN_FILE_FLAG_DIRECTORY)) {
                        chimera_smb_open_file_release(request, request->set_info.open_file);
                        chimera_smb_complete_request(request,
                                                     SMB2_STATUS_INVALID_PARAMETER);
                        break;
                    }

                    /* FILE_ATTRIBUTE_TEMPORARY is meaningful only for a data
                     * stream; a directory has none, so setting it on a directory
                     * is STATUS_INVALID_PARAMETER (MS-FSCC 2.6 / smb2.create
                     * dosattr_tmp_dir). */
                    if ((request->set_info.open_file->flags &
                         CHIMERA_SMB_OPEN_FILE_FLAG_DIRECTORY) &&
                        (request->set_info.attrs.smb_attributes &
                         SMB2_FILE_ATTRIBUTE_TEMPORARY)) {
                        chimera_smb_open_file_release(request, request->set_info.open_file);
                        chimera_smb_complete_request(request,
                                                     SMB2_STATUS_INVALID_PARAMETER);
                        break;
                    }

                    /* MS-FSA 2.1.5.15.2 FileBasicInformation: a
                     * FileBasicInformation timestamp is either a valid
                     * (non-negative) FILETIME or one of the sentinels 0 (omit),
                     * -1 (freeze) or -2 (thaw); any value below -2 is rejected
                     * with STATUS_INVALID_PARAMETER (WPTS MS-FSAModel
                     * SetFileBasicInformation {Creation,LastAccess,
                     * LastWrite,Change}TimeLessthanM1). */
                    if ((int64_t) request->set_info.attrs.smb_crttime < -2 ||
                        (int64_t) request->set_info.attrs.smb_atime < -2 ||
                        (int64_t) request->set_info.attrs.smb_mtime < -2 ||
                        (int64_t) request->set_info.attrs.smb_ctime < -2) {
                        chimera_smb_open_file_release(request, request->set_info.open_file);
                        chimera_smb_complete_request(request, SMB2_STATUS_INVALID_PARAMETER);
                        break;
                    }

                    chimera_smb_unmarshal_basic_info(&request->set_info.attrs, &request->set_info.vfs_attrs);

                    /* An explicit write-time set -- or the -1 "freeze" value --
                     * hands control of the LastWriteTime to this handle: its own
                     * subsequent writes and size-sets must stop advancing it
                     * (MS-FSA Open.UserSetModificationTime); -2 hands it back.
                     * A zero leaves it as it was: setting only the attributes
                     * must not freeze the write time. */
                    if (request->set_info.attrs.smb_mtime == UINT64_MAX - 1) {
                        request->set_info.open_file->flags &= ~CHIMERA_SMB_OPEN_FILE_WRITE_TIME_STICKY;
                    } else if (request->set_info.attrs.smb_mtime != 0) {
                        request->set_info.open_file->flags |= CHIMERA_SMB_OPEN_FILE_WRITE_TIME_STICKY;
                    }

                    /* The same for the LastAccessTime, whose explicit value is
                     * put back after a read (Open.UserSetAccessTime). */
                    if (request->set_info.attrs.smb_atime == UINT64_MAX - 1) {
                        request->set_info.open_file->flags &= ~CHIMERA_SMB_OPEN_FILE_ACCESS_TIME_STICKY;
                    } else if (!chimera_smb_time_is_omit(request->set_info.attrs.smb_atime)) {
                        request->set_info.open_file->flags       |= CHIMERA_SMB_OPEN_FILE_ACCESS_TIME_STICKY;
                        request->set_info.open_file->sticky_atime = request->set_info.vfs_attrs.va_atime;
                    }

                    /* And for the ChangeTime (Open.UserSetChangeTime), which
                     * this set also moves or keeps. */
                    chimera_smb_set_info_basic_change_time(request);

                    /* New attributes replace only the bits a client may set:
                     * read the stored set first so SPARSE and REPARSE_POINT,
                     * which the FSCTLs own, survive. */
                    if (request->set_info.vfs_attrs.va_set_mask & CHIMERA_VFS_ATTR_DOS_ATTRIBUTES) {
                        chimera_vfs_getattr(
                            request->compound->thread->vfs_thread,
                            &request->session_handle->session->cred,
                            request->set_info.open_file->handle,
                            CHIMERA_VFS_ATTR_DOS_ATTRIBUTES,
                            chimera_smb_set_info_basic_getattr_callback,
                            request);
                        break;
                    }

                    chimera_vfs_setattr_granted(
                        request->compound->thread->vfs_thread,
                        &request->session_handle->session->cred,
                        request->set_info.open_file->handle,
                        &request->set_info.vfs_attrs,
                        0,
                        0,
                        0,
                        chimera_smb_setattr_rights(request->set_info.open_file->granted_access,
                                                   request->set_info.open_file->maximal_access),
                        chimera_smb_set_info_callback,
                        request,
                        NULL);
                    break;
                case SMB2_FILE_ENDOFFILE_INFO:

                    /* EndOfFile/Allocation apply to a data stream; a directory
                     * has none, so Windows fails the set with
                     * STATUS_INVALID_PARAMETER (MS-FSCC 2.4.14 / MS-FSA
                     * 2.1.5.15.5 FileEndOfFileInformation; issue #1261). */
                    if (request->set_info.open_file->flags &
                        CHIMERA_SMB_OPEN_FILE_FLAG_DIRECTORY) {
                        chimera_smb_open_file_release(request, request->set_info.open_file);
                        chimera_smb_complete_request(request,
                                                     SMB2_STATUS_INVALID_PARAMETER);
                        break;
                    }

                    /* MS-FSA 2.1.5.15.5 FileEndOfFileInformation: a
                     * SetEndOfFile whose size exceeds the maximum supported
                     * file size is rejected with STATUS_INVALID_PARAMETER --
                     * the same bound the write path enforces, which also covers
                     * every value that is negative when read as a signed
                     * LONGLONG (WPTS MS-FSAModel SetFileEndOfFileInformation
                     * isEndOfFileGreatThanMaxSize). */
                    if (request->set_info.attrs.smb_size > CHIMERA_SMB_MAX_FILE_SIZE) {
                        chimera_smb_open_file_release(request, request->set_info.open_file);
                        chimera_smb_complete_request(request, SMB2_STATUS_INVALID_PARAMETER);
                        break;
                    }

                    chimera_smb_unmarshal_end_of_file_info(&request->set_info.attrs, &request->set_info.vfs_attrs);

                    /* A size change fires FILE_NOTIFY_CHANGE_SIZE (and, via the
                     * advanced LastWriteTime below, FILE_NOTIFY_CHANGE_LAST_WRITE). */
                    request->set_info.notify_mask = CHIMERA_VFS_NOTIFY_SIZE_CHANGED |
                        CHIMERA_VFS_NOTIFY_FILE_MODIFIED |
                        CHIMERA_VFS_NOTIFY_STREAM_SIZE;

                    /* Setting EndOfFile advances the LastWriteTime (it changes
                     * the file's data extent), unless this handle has taken
                     * sticky control of the write time. */
                    if (!(request->set_info.open_file->flags & CHIMERA_SMB_OPEN_FILE_WRITE_TIME_STICKY)) {
                        request->set_info.vfs_attrs.va_mtime.tv_nsec = CHIMERA_VFS_TIME_NOW;
                        request->set_info.vfs_attrs.va_req_mask     |= CHIMERA_VFS_ATTR_MTIME;
                        request->set_info.vfs_attrs.va_set_mask     |= CHIMERA_VFS_ATTR_MTIME;
                    }

                    chimera_smb_set_info_keep_change_time(request);

                    /* A data file's truncation keeps its clusters until the
                     * handle closes, which needs the size it had. */
                    if (request->set_info.open_file->flags & CHIMERA_SMB_OPEN_FILE_FLAG_STREAM) {
                        chimera_smb_set_info_size(request);
                        break;
                    }
                    chimera_vfs_getattr(
                        request->compound->thread->vfs_thread,
                        &request->session_handle->session->cred,
                        request->set_info.open_file->handle,
                        CHIMERA_VFS_ATTR_SIZE | CHIMERA_VFS_ATTR_SPACE_USED |
                        CHIMERA_VFS_ATTR_ALLOC_SIZE | CHIMERA_VFS_ATTR_DOS_ATTRIBUTES,
                        chimera_smb_set_info_eof_getattr_callback,
                        request);
                    break;
                case SMB2_FILE_ALLOCATION_INFO:

                    /* A directory has no data stream to (de)allocate; reject with
                    * STATUS_INVALID_PARAMETER (MS-FSCC 2.4.4 / MS-FSA; #1261). */
                    if (request->set_info.open_file->flags &
                        CHIMERA_SMB_OPEN_FILE_FLAG_DIRECTORY) {
                        chimera_smb_open_file_release(request, request->set_info.open_file);
                        chimera_smb_complete_request(request,
                                                     SMB2_STATUS_INVALID_PARAMETER);
                        break;
                    }

                    /* AllocationInfo only changes the file when the requested
                     * allocation is below the current EOF, in which case the
                     * file is truncated to it (MS-FSCC §2.4.4).  A truncation
                     * advances LastWriteTime; a grow/hint only touches
                     * ChangeTime.  Both need the current size to decide, so this
                     * is resolved in the getattr callback. */
                    /* MS-FSA 2.1.5.15.1 FileAllocationInformation: a
                     * SetAllocation whose size exceeds the maximum supported
                     * file size is rejected with STATUS_INVALID_PARAMETER (also
                     * covers every value negative when read as a signed
                     * LONGLONG) -- WPTS MS-FSAModel
                     * SetFileAllocOrObjIdInformation. */
                    if (request->set_info.attrs.smb_size > CHIMERA_SMB_MAX_FILE_SIZE) {
                        chimera_smb_open_file_release(request, request->set_info.open_file);
                        chimera_smb_complete_request(request, SMB2_STATUS_INVALID_PARAMETER);
                        break;
                    }

                    request->set_info.notify_mask = CHIMERA_VFS_NOTIFY_SIZE_CHANGED |
                        CHIMERA_VFS_NOTIFY_FILE_MODIFIED |
                        CHIMERA_VFS_NOTIFY_STREAM_SIZE;
                    chimera_smb_unmarshal_end_of_file_info(&request->set_info.attrs, &request->set_info.vfs_attrs);

                    chimera_vfs_getattr(
                        request->compound->thread->vfs_thread,
                        &request->session_handle->session->cred,
                        request->set_info.open_file->handle,
                        CHIMERA_VFS_ATTR_SIZE,
                        chimera_smb_set_info_allocation_getattr_callback,
                        request);
                    break;
                case SMB2_FILE_DISPOSITION_INFO:
                case SMB2_FILE_DISPOSITION_INFO_EX:
                    chimera_smb_set_info_disposition(request);
                    break;
                case SMB2_FILE_RENAME_INFO:
                    chimera_smb_set_info_rename_process(request);
                    break;
                case SMB2_FILE_LINK_INFO:
                    chimera_smb_set_info_link_process(request);
                    break;
                case SMB2_FILE_FULL_EA_INFO:
                    chimera_smb_set_ea(request);
                    break;
                case SMB2_FILE_POSITION_INFO:
                    /* MS-FSA 2.1.5.15.10 FilePositionInformation:
                     * CurrentByteOffset is a signed LONGLONG; a negative value
                     * is rejected with STATUS_INVALID_PARAMETER (WPTS
                     * MS-FSAModel SetFilePositionInformation). */
                    if ((int64_t) request->set_info.attrs.smb_position < 0) {
                        chimera_smb_open_file_release(request, request->set_info.open_file);
                        chimera_smb_complete_request(request, SMB2_STATUS_INVALID_PARAMETER);
                        break;
                    }
                    request->set_info.open_file->position = request->set_info.attrs.smb_position;
                    chimera_smb_open_file_release(request, request->set_info.open_file);
                    chimera_smb_complete_request(request, SMB2_STATUS_SUCCESS);
                    break;
                case SMB2_FILE_MODE_INFO:
                    /* FileModeInformation (MS-FSCC 2.4.26) is a single Mode DWORD
                     * of per-handle I/O hints (write-through, sequential-only,
                     * no-buffering, ...); chimera tracks none of them, so accept
                     * the set and report success (pike set test_set_file_mode_info). */
                    chimera_smb_open_file_release(request, request->set_info.open_file);
                    chimera_smb_complete_request(request, SMB2_STATUS_SUCCESS);
                    break;
                default:
                    chimera_smb_error("SET_INFO info_class %u not implemented", request->set_info.info_class);
                    chimera_smb_open_file_release(request, request->set_info.open_file);
                    chimera_smb_complete_request(request, SMB2_STATUS_NOT_IMPLEMENTED);
            } /* switch */
            break;
        case SMB2_INFO_SECURITY:
            chimera_smb_set_security(request);
            break;
        default:
            chimera_smb_error("SET_INFO info_type %u not implemented", request->set_info.info_type);
            chimera_smb_open_file_release(request, request->set_info.open_file);
            chimera_smb_complete_request(request, SMB2_STATUS_NOT_IMPLEMENTED);
    } /* switch */
} /* chimera_smb_set_info */

void
chimera_smb_set_info_reply(
    struct evpl_iovec_cursor   *reply_cursor,
    struct chimera_smb_request *request)
{
    evpl_iovec_cursor_append_uint16(reply_cursor, SMB2_SET_INFO_REPLY_SIZE);
} /* chimera_smb_set_info_reply */


int
chimera_smb_parse_set_info(
    struct evpl_iovec_cursor   *request_cursor,
    struct chimera_smb_request *request)
{
    int rc = 0;

    if (unlikely(request->request_struct_size != SMB2_SET_INFO_REQUEST_SIZE)) {
        chimera_smb_error("Received SMB2 SET_INFO request with invalid struct size (%u expected %u)",
                          request->smb2_hdr.struct_size,
                          SMB2_SET_INFO_REQUEST_SIZE);
        request->status = SMB2_STATUS_INVALID_PARAMETER;
        return -1;
    }

    /* The request is pooled and set_info shares its storage with the other
     * commands' fields, so the EA buffer is cleared here: only a
     * FileFullEaInformation set allocates it, and chimera_smb_set_info frees
     * it when the handle's grant refuses the request, whatever the class. */
    request->set_info.ea_buf     = NULL;
    request->set_info.ea_buf_len = 0;

    int prc = 0;
    prc |= evpl_iovec_cursor_try_get_uint8(request_cursor, &request->set_info.info_type);
    prc |= evpl_iovec_cursor_try_get_uint8(request_cursor, &request->set_info.info_class);
    prc |= evpl_iovec_cursor_try_get_uint32(request_cursor, &request->set_info.buffer_length);
    prc |= evpl_iovec_cursor_try_get_uint16(request_cursor, &request->set_info.buffer_offset);
    prc |= evpl_iovec_cursor_try_get_uint32(request_cursor, &request->set_info.addl_info);
    prc |= evpl_iovec_cursor_try_get_uint64(request_cursor, &request->set_info.file_id.pid);
    prc |= evpl_iovec_cursor_try_get_uint64(request_cursor, &request->set_info.file_id.vid);

    if (unlikely(prc)) {
        chimera_smb_error("Received SMB2 SET_INFO request truncated in fixed body");
        return chimera_smb_parse_reject(request, SMB2_STATUS_INVALID_PARAMETER);
    }

    /* Seek to the client-declared input buffer and fence the cursor to exactly
     * buffer_length bytes, so the per-info-class sub-parsers below can read only
     * within the declared buffer (and reject cleanly if it is too short). */
    if (unlikely(smb_cursor_seek_to(request_cursor, request->set_info.buffer_offset) != 0 ||
                 request->set_info.buffer_length > (uint32_t) evpl_iovec_cursor_remaining(request_cursor))) {
        chimera_smb_error("Received SMB2 SET_INFO with input buffer out of range");
        return chimera_smb_parse_reject(request, SMB2_STATUS_INVALID_PARAMETER);
    }
    evpl_iovec_cursor_set_limit(request_cursor, request->set_info.buffer_length);

    request->set_info.attrs.smb_attr_mask = 0;

    switch (request->set_info.info_type) {
        case SMB2_INFO_FILE:
            switch (request->set_info.info_class) {
                case SMB2_FILE_BASIC_INFO:
                    /* [MS-FSA] 2.1.5.15.2 FileBasicInformation / [MS-FSCC]
                     * 2.4.7: the input buffer must be at least
                     * sizeof(FILE_BASIC_INFORMATION) (40 bytes: four 8-byte
                     * timestamps + 4-byte FileAttributes + 4-byte Reserved).  A
                     * shorter buffer is rejected with
                     * STATUS_INFO_LENGTH_MISMATCH rather than silently accepted
                     * (WPTS MS-FSAModel SetFileBasicInformation cases). */
                    if (unlikely(request->set_info.buffer_length < SMB2_FILE_BASIC_INFO_SIZE)) {
                        return chimera_smb_parse_reject(request, SMB2_STATUS_INFO_LENGTH_MISMATCH);
                    }
                    rc = chimera_smb_parse_basic_info(request_cursor, &request->set_info.attrs);
                    break;
                case SMB2_FILE_DISPOSITION_INFO:
                    rc = chimera_smb_parse_disposition_info(request_cursor, &request->set_info.attrs);
                    break;
                case SMB2_FILE_DISPOSITION_INFO_EX:
                    rc = chimera_smb_parse_disposition_info_ex(request_cursor, &request->set_info.attrs);
                    break;
                case SMB2_FILE_ENDOFFILE_INFO:
                case SMB2_FILE_ALLOCATION_INFO:
                    rc = chimera_smb_parse_end_of_file_info(
                        request_cursor,
                        &request->set_info.attrs);
                    break;
                case SMB2_FILE_RENAME_INFO:
                case SMB2_FILE_LINK_INFO:
                    rc = chimera_smb_parse_rename_info(request_cursor, request);
                    break;
                case SMB2_FILE_FULL_EA_INFO:
                    /* Capture the client's FILE_FULL_EA_INFORMATION buffer; the
                     * process phase parses and applies it to the VFS xattr
                     * store one EA at a time. */
                    if (request->set_info.buffer_length > CHIMERA_SMB_EA_VALUE_MAX) {
                        request->status = SMB2_STATUS_EA_TOO_LARGE;
                        rc              = -1;
                        break;
                    }
                    if (request->set_info.buffer_length) {
                        request->set_info.ea_buf = malloc(request->set_info.buffer_length);
                        if (evpl_iovec_cursor_try_copy(request_cursor,
                                                       request->set_info.ea_buf,
                                                       request->set_info.buffer_length) != 0) {
                            free(request->set_info.ea_buf);
                            request->set_info.ea_buf = NULL;
                            return chimera_smb_parse_reject(request,
                                                            SMB2_STATUS_INFO_LENGTH_MISMATCH);
                        }
                        request->set_info.ea_buf_len = request->set_info.buffer_length;
                    }
                    break;
                case SMB2_FILE_POSITION_INFO:
                    rc = chimera_smb_parse_position_info(request_cursor, &request->set_info.attrs);
                    break;
                case SMB2_FILE_MODE_INFO:
                    /* FileModeInformation: a 4-byte Mode DWORD (MS-FSCC 2.4.26).
                     * Nothing to capture (the flags are per-handle I/O hints we
                     * do not track); just validate the length. */
                    if (unlikely(request->set_info.buffer_length < SMB2_FILE_MODE_INFO_SIZE)) {
                        return chimera_smb_parse_reject(request,
                                                        SMB2_STATUS_INFO_LENGTH_MISMATCH);
                    }
                    break;

                default:
                    chimera_smb_error("parse_set_info: SET_INFO info_class %u not implemented",
                                      request->set_info.info_class);
                    request->status = SMB2_STATUS_NOT_IMPLEMENTED;
                    rc              = -1;
                    break;
            } /* switch */
            break;
        case SMB2_INFO_SECURITY:
            if (request->set_info.buffer_length <= sizeof(request->set_info.sec_buf)) {
                if (unlikely(evpl_iovec_cursor_try_copy(request_cursor, request->set_info.sec_buf,
                                                        request->set_info.buffer_length) != 0)) {
                    return chimera_smb_parse_reject(request, SMB2_STATUS_INFO_LENGTH_MISMATCH);
                }
                request->set_info.sec_buf_len = request->set_info.buffer_length;
            } else {
                chimera_smb_error("parse_set_info: security descriptor too large (%u bytes)",
                                  request->set_info.buffer_length);
                request->status = SMB2_STATUS_INVALID_PARAMETER;
                rc              = -1;
            }
            break;
        default:
            chimera_smb_error("parse_set_info: SET_INFO info_type %u not implemented", request->set_info.info_type);
            request->status = SMB2_STATUS_NOT_IMPLEMENTED;
            rc              = -1;
            break;
    } /* switch */

    /* A sub-parser that ran off the end of the declared buffer returns -1
     * without setting a status; answer that cleanly as a length mismatch rather
     * than letting the dispatcher tear down the connection. */
    if (rc != 0 && request->status == SMB2_STATUS_SUCCESS) {
        return chimera_smb_parse_reject(request, SMB2_STATUS_INFO_LENGTH_MISMATCH);
    }

    return rc;
} /* chimera_smb_parse_set_info */