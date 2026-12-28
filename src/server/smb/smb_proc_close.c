// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#include "smb_internal.h"
#include "smb_procs.h"
#include "smb_sharemode.h"
#include "smb_notify.h"
#include "common/misc.h"
#include "vfs/vfs.h"
#include "vfs/vfs_procs.h"
#include "vfs/vfs_release.h"

static void chimera_smb_close_release(
    struct chimera_smb_request *request);

void
chimera_smb_break_caching_for_namespace(
    struct chimera_smb_request   *request,
    struct chimera_smb_open_file *open_file)
{
    struct chimera_vfs_thread      *vfs_thread =
        request->compound->thread->vfs_thread;
    struct chimera_vfs_state       *vfs_state = vfs_thread->vfs->vfs_state;
    struct chimera_vfs_open_handle *oh        = open_file->handle;
    struct chimera_claim_actor      actor     = {
        .owner          = {
            .proto      = CHIMERA_CLAIM_PROTO_SMB2,
            .client_key = request->session_handle->session->client_key,
            .owner_lo   = open_file->file_id.pid,
            .owner_hi   = open_file->file_id.vid,
        },
        .op_handle      = open_file->handle,
    };

    if (!oh) {
        return;
    }

    /* An RqLs open is owned by its lease key, not its file_id: identify the
    * operating open by the key so its OWN lease is spared by the recall. */
    if (open_file->oplock_level == SMB2_OPLOCK_LEVEL_LEASE) {
        memcpy(actor.owner.key, open_file->lease_key, 16);
        memcpy(&actor.owner.owner_lo, open_file->lease_key, 8);
        memcpy(&actor.owner.owner_hi, open_file->lease_key + 8, 8);
    }

    chimera_vfs_claim_invalidate(
        vfs_state, oh->fh, oh->fh_len, oh->fh_hash,
        CHIMERA_TRIGGER_NS_UNLINK, &actor,
        CHIMERA_CLAIM_CR /* strip beyond-R holders to a read cache */);
} /* chimera_smb_break_caching_for_namespace */

/* Fire-and-forget completion for the persistent-handle record delete. */
static void
chimera_smb_close_durable_delete_callback(
    enum chimera_vfs_error error_code,
    void                  *private_data)
{
    (void) error_code;
    (void) private_data;
} /* chimera_smb_close_durable_delete_callback */

/* Map a delete-on-close remove_at failure to the SMB CLOSE response status.
 * MS-FSA close semantics: the close itself succeeds, but the delete failure
 * (ENOTEMPTY on a non-empty directory most commonly, also EACCES) must be
 * reported to the client so it knows the object survived.  Silently turning
 * every failure into SUCCESS makes smb2_deltree believe its recursive teardown
 * worked, leaving a stale BASEDIR / leftover entries that wreck the next
 * subtest's setup. */
static inline uint32_t
chimera_smb_close_doc_status(enum chimera_vfs_error error_code)
{
    switch (error_code) {
        case CHIMERA_VFS_OK:        return SMB2_STATUS_SUCCESS;
        case CHIMERA_VFS_ENOTEMPTY: return SMB2_STATUS_DIRECTORY_NOT_EMPTY;
        case CHIMERA_VFS_EACCES:
        case CHIMERA_VFS_EPERM:     return SMB2_STATUS_ACCESS_DENIED;
        case CHIMERA_VFS_ENOENT:
        /* A handle whose object is gone reports ESTALE now that the backends
         * distinguish it from a name that was never there; SMB has one status
         * for both. */
        case CHIMERA_VFS_ESTALE:    return SMB2_STATUS_OBJECT_NAME_NOT_FOUND;
        default:                    return SMB2_STATUS_INTERNAL_ERROR;
    } /* switch */
} /* chimera_smb_close_doc_status */

static void
chimera_smb_close_doc_remove_callback(
    enum chimera_vfs_error    error_code,
    struct chimera_vfs_attrs *pre_attr,
    struct chimera_vfs_attrs *post_attr,
    void                     *private_data)
{
    struct chimera_smb_request *request    = private_data;
    struct chimera_vfs_thread  *vfs_thread = request->compound->thread->vfs_thread;

    if (error_code) {
        chimera_smb_debug("delete-on-close: remove_at failed for '%.*s' (error %d)",
                          request->close.doc_info.name_len,
                          request->close.doc_info.name,
                          error_code);
    }

    chimera_vfs_release(vfs_thread, request->close.parent_handle);

    /* Close the backend VFS module handle that was detached from the cache */
    chimera_vfs_close_ref_dispatch(vfs_thread, &request->close.doc_info.close_ref,
                                   NULL, NULL);

    /* The removal has run.  If it failed the file is still there, and it is
     * not to stay delete-pending with no open left to delete it. */
    chimera_vfs_state_clear_delete_pending(
        request->close.open_file->share_file_state);

    chimera_smb_open_file_release(request, request->close.open_file);

    chimera_smb_complete_request(request, chimera_smb_close_doc_status(error_code));
} /* chimera_smb_close_doc_remove_callback */

static void
chimera_smb_close_doc_open_parent_callback(
    enum chimera_vfs_error          error_code,
    struct chimera_vfs_open_handle *oh,
    void                           *private_data)
{
    struct chimera_smb_request *request    = private_data;
    struct chimera_vfs_thread  *vfs_thread = request->compound->thread->vfs_thread;

    if (error_code != CHIMERA_VFS_OK) {
        /* Cannot open parent directory — skip deletion, but still close backend */
        chimera_smb_debug("delete-on-close: failed to open parent dir for '%.*s' (error %d)",
                          request->close.doc_info.name_len,
                          request->close.doc_info.name,
                          error_code);

        chimera_vfs_close_ref_dispatch(vfs_thread, &request->close.doc_info.close_ref,
                                       NULL, NULL);

        chimera_vfs_state_clear_delete_pending(
            request->close.open_file->share_file_state);

        chimera_smb_open_file_release(request, request->close.open_file);
        chimera_smb_complete_request(request, SMB2_STATUS_SUCCESS);
        return;
    }

    request->close.parent_handle = oh;

    /* Self-exempt a directory lease ONLY when the handle being closed here is the
     * one that carried delete-on-close: its ParentLeaseKey names the directory
     * lease whose cached view is coherent with the removal it caused, so spare it
     * (dirlease.unlink_same_*).  When the last handle to close is NOT the one that
     * set delete-on-close (a different open triggers the actual removal), the set
     * and closing parent keys differ, so no lease is spared and ALL directory
     * leases break (MS-SMB2; dirlease.unlink_different_*). */
    const uint8_t *unlink_skip = NULL;

    if (request->close.open_file &&
        (request->close.open_file->flags &
         CHIMERA_SMB_OPEN_FILE_FLAG_DELETE_ON_CLOSE)) {
        unlink_skip = request->close.open_file->parent_lease_key;
    }

    /* Only while the name still names this file: it stayed in the namespace
    * while the delete was armed, and another file may have taken the name
    * meanwhile (a hard link replacing it, a client of another protocol). */
    chimera_vfs_remove_at_match_fh(
        vfs_thread,
        &request->close.doc_info.cred,
        oh,
        request->close.doc_info.name,
        request->close.doc_info.name_len,
        request->close.doc_info.close_ref.fh,
        request->close.doc_info.close_ref.fh_len,
        CHIMERA_VFS_REMOVE_NO_RECALL,
        0,
        0,
        unlink_skip,
        chimera_smb_close_doc_remove_callback,
        request);
} /* chimera_smb_close_doc_open_parent_callback */

/*
 * Request-less delete-on-close unlink for the abrupt-teardown path
 * (connection disconnect / session logoff / tree disconnect).
 *
 * The clean-CLOSE DOC path above threads parent_handle, doc_info and the
 * VFS-module close state through the live chimera_smb_request.  Teardown frees
 * open files with no request in hand, so this self-contained context carries a
 * heap-owned copy of the doc_info returned by chimera_vfs_release_doc and runs
 * the same open-parent -> remove_at -> close-backend sequence as a
 * fire-and-forget operation on the SMB thread's VFS thread.
 *
 * Only invoked for opens teardown is genuinely DISCARDING: a preserved
 * (courtesy-held / parked) durable handle never reaches release_doc in the
 * teardown path, so its file is never deleted on disconnect.
 */
struct chimera_smb_teardown_doc_ctx {
    struct chimera_vfs_thread      *vfs_thread;
    struct chimera_vfs_doc_info     doc_info;
    struct chimera_vfs_open_handle *parent_handle;
};

static void
chimera_smb_teardown_doc_close_backend(struct chimera_smb_teardown_doc_ctx *ctx)
{
    chimera_vfs_close_ref_dispatch(ctx->vfs_thread, &ctx->doc_info.close_ref,
                                   NULL, NULL);
    free(ctx);
} /* chimera_smb_teardown_doc_close_backend */

static void
chimera_smb_teardown_doc_remove_callback(
    enum chimera_vfs_error    error_code,
    struct chimera_vfs_attrs *pre_attr,
    struct chimera_vfs_attrs *post_attr,
    void                     *private_data)
{
    struct chimera_smb_teardown_doc_ctx *ctx = private_data;

    (void) pre_attr;
    (void) post_attr;

    if (error_code) {
        chimera_smb_debug("teardown delete-on-close: remove_at failed for "
                          "'%.*s' (error %d)",
                          ctx->doc_info.name_len,
                          ctx->doc_info.name,
                          error_code);
    }

    chimera_vfs_release(ctx->vfs_thread, ctx->parent_handle);
    chimera_smb_teardown_doc_close_backend(ctx);
} /* chimera_smb_teardown_doc_remove_callback */

static void
chimera_smb_teardown_doc_open_parent_callback(
    enum chimera_vfs_error          error_code,
    struct chimera_vfs_open_handle *oh,
    void                           *private_data)
{
    struct chimera_smb_teardown_doc_ctx *ctx = private_data;

    if (error_code != CHIMERA_VFS_OK) {
        /* Cannot open parent — skip the unlink but still close the backend
         * handle that release_doc detached from the cache. */
        chimera_smb_debug("teardown delete-on-close: failed to open parent dir "
                          "for '%.*s' (error %d)",
                          ctx->doc_info.name_len,
                          ctx->doc_info.name,
                          error_code);
        chimera_smb_teardown_doc_close_backend(ctx);
        return;
    }

    ctx->parent_handle = oh;

    /* No lease self-exemption here: teardown is dropping every handle this
     * connection/session/tree owned, so all directory leases break.  The child
     * FH only scopes the removal to this file (the name may have been taken
     * over meanwhile); it recalls nothing (no cross-client file-lease recall):
     * the delete-on-close lease-recall semantics are owned by the parallel
     * smb-lease-crossclient-rh work, and the clean-CLOSE DOC path likewise does
     * not recall here. */
    chimera_vfs_remove_at_match_fh(
        ctx->vfs_thread,
        &ctx->doc_info.cred,
        oh,
        ctx->doc_info.name,
        ctx->doc_info.name_len,
        ctx->doc_info.close_ref.fh,
        ctx->doc_info.close_ref.fh_len,
        CHIMERA_VFS_REMOVE_NO_RECALL,
        0,
        0,
        NULL,
        chimera_smb_teardown_doc_remove_callback,
        ctx);
} /* chimera_smb_teardown_doc_open_parent_callback */

void
chimera_smb_teardown_doc_unlink(
    struct chimera_server_smb_thread  *thread,
    const struct chimera_vfs_doc_info *doc_info)
{
    struct chimera_smb_teardown_doc_ctx *ctx;

    if (doc_info->parent_fh_len == 0) {
        /* No parent fh recorded — cannot unlink, just close the backend
         * handle that release_doc detached from the cache. */
        chimera_vfs_close_ref_dispatch(thread->vfs_thread, &doc_info->close_ref,
                                       NULL, NULL);
        return;
    }

    ctx                = calloc(1, sizeof(*ctx));
    ctx->vfs_thread    = thread->vfs_thread;
    ctx->doc_info      = *doc_info;
    ctx->parent_handle = NULL;

    chimera_vfs_open_fh(
        ctx->vfs_thread,
        &ctx->doc_info.cred,
        ctx->doc_info.parent_fh,
        ctx->doc_info.parent_fh_len,
        CHIMERA_VFS_OPEN_INFERRED | CHIMERA_VFS_OPEN_PATH,
        chimera_smb_teardown_doc_open_parent_callback,
        ctx);
} /* chimera_smb_teardown_doc_unlink */

/*
 * Removal of a file whose delete was deferred.
 *
 * The open that armed delete-on-close went away while another SMB open still
 * held the file, so it posted the delete on the file state
 * (chimera_smb_open_file_release_doc) instead of removing the name.  The
 * release of the file's last SMB open took the record back, and this removes
 * the name it carries -- with the credential that armed the delete, since
 * the open performing the removal may belong to someone else.
 *
 * The name is removed only while it still names the file the delete was armed
 * on.  The file stayed in the namespace while its delete was pending, so the
 * name may have been given to another file meanwhile -- a hard link replacing
 * it, or a client of another protocol, which knows nothing of delete-pending
 * -- and that file is not this delete's to remove.
 *
 * No lease key is spared: the open that set delete-on-close is gone, so every
 * directory lease breaks, as on teardown.
 */
struct chimera_smb_owed_delete_ctx {
    struct chimera_server_smb_thread *thread;
    struct chimera_smb_owed_delete    owed;
    struct chimera_vfs_open_handle   *parent_handle;
    struct chimera_smb_request       *request;
};

static void
chimera_smb_owed_delete_finish(struct chimera_smb_owed_delete_ctx *ctx)
{
    struct chimera_vfs_thread  *vfs_thread = ctx->thread->vfs_thread;
    struct chimera_smb_request *request    = ctx->request;

    /* Removed or not, the delete has been tried and no SMB open is left to
     * try it again: the file must not stay delete-pending. */
    chimera_vfs_state_clear_delete_pending(ctx->owed.file_state);
    chimera_vfs_state_put(vfs_thread->vfs->vfs_state, ctx->owed.file_state);
    free(ctx->owed.record);
    free(ctx);

    if (request) {
        chimera_smb_complete_request(request, SMB2_STATUS_SUCCESS);
    }
} /* chimera_smb_owed_delete_finish */

static void
chimera_smb_owed_delete_remove_callback(
    enum chimera_vfs_error    error_code,
    struct chimera_vfs_attrs *pre_attr,
    struct chimera_vfs_attrs *post_attr,
    void                     *private_data)
{
    struct chimera_smb_owed_delete_ctx *ctx = private_data;

    (void) pre_attr;
    (void) post_attr;

    if (error_code) {
        chimera_smb_debug("deferred delete-on-close: remove_at failed for "
                          "'%.*s' (error %d)",
                          ctx->owed.record->name_len,
                          ctx->owed.record->name,
                          error_code);
    }

    chimera_vfs_release(ctx->thread->vfs_thread, ctx->parent_handle);
    chimera_smb_owed_delete_finish(ctx);
} /* chimera_smb_owed_delete_remove_callback */

static void
chimera_smb_owed_delete_lookup_callback(
    enum chimera_vfs_error    error_code,
    struct chimera_vfs_attrs *attr,
    struct chimera_vfs_attrs *dir_attr,
    void                     *private_data)
{
    struct chimera_smb_owed_delete_ctx  *ctx  = private_data;
    const struct chimera_vfs_file_state *file = ctx->owed.file_state;

    (void) dir_attr;

    if (error_code != CHIMERA_VFS_OK ||
        !(attr->va_set_mask & CHIMERA_VFS_ATTR_FH) ||
        attr->va_fh_len != file->fh_len ||
        memcmp(attr->va_fh, file->fh, file->fh_len) != 0) {
        chimera_smb_debug("deferred delete-on-close: '%.*s' no longer names "
                          "the file (error %d), left alone",
                          ctx->owed.record->name_len,
                          ctx->owed.record->name,
                          error_code);
        chimera_vfs_release(ctx->thread->vfs_thread, ctx->parent_handle);
        chimera_smb_owed_delete_finish(ctx);
        return;
    }

    /* Inode-scoped where the backend can do it, which also closes the window
     * between the lookup above and the removal. */
    chimera_vfs_remove_at_match_fh(
        ctx->thread->vfs_thread,
        &ctx->owed.record->cred,
        ctx->parent_handle,
        ctx->owed.record->name,
        ctx->owed.record->name_len,
        file->fh,
        file->fh_len,
        0,
        0,
        0,
        NULL,
        chimera_smb_owed_delete_remove_callback,
        ctx);
} /* chimera_smb_owed_delete_lookup_callback */

static void
chimera_smb_owed_delete_open_parent_callback(
    enum chimera_vfs_error          error_code,
    struct chimera_vfs_open_handle *oh,
    void                           *private_data)
{
    struct chimera_smb_owed_delete_ctx *ctx = private_data;

    if (error_code != CHIMERA_VFS_OK) {
        chimera_smb_debug("deferred delete-on-close: failed to open parent dir "
                          "for '%.*s' (error %d)",
                          ctx->owed.record->name_len,
                          ctx->owed.record->name,
                          error_code);
        chimera_smb_owed_delete_finish(ctx);
        return;
    }

    ctx->parent_handle = oh;

    chimera_vfs_lookup_at(
        ctx->thread->vfs_thread,
        &ctx->owed.record->cred,
        oh,
        ctx->owed.record->name,
        ctx->owed.record->name_len,
        CHIMERA_VFS_ATTR_FH,
        0,
        chimera_smb_owed_delete_lookup_callback,
        ctx);
} /* chimera_smb_owed_delete_open_parent_callback */

void
chimera_smb_owed_delete_unlink(
    struct chimera_server_smb_thread *thread,
    struct chimera_smb_owed_delete   *owed,
    struct chimera_smb_request       *request)
{
    struct chimera_smb_owed_delete_ctx *ctx;

    ctx                = calloc(1, sizeof(*ctx));
    ctx->thread        = thread;
    ctx->owed          = *owed;
    ctx->parent_handle = NULL;
    ctx->request       = request;

    owed->record     = NULL;
    owed->file_state = NULL;

    chimera_vfs_open_fh(
        thread->vfs_thread,
        &ctx->owed.record->cred,
        ctx->owed.record->parent_fh,
        ctx->owed.record->parent_fh_len,
        CHIMERA_VFS_OPEN_INFERRED | CHIMERA_VFS_OPEN_PATH,
        chimera_smb_owed_delete_open_parent_callback,
        ctx);
} /* chimera_smb_owed_delete_unlink */

bool
chimera_smb_open_file_release_handle_doc(
    struct chimera_server_smb_thread *thread,
    struct chimera_smb_open_file     *open_file,
    struct chimera_vfs_open_handle   *handle,
    struct chimera_vfs_doc_info      *doc_info)
{
    struct chimera_vfs_thread      *vfs_thread = thread->vfs_thread;
    struct chimera_vfs_state       *vfs_state  = vfs_thread->vfs->vfs_state;
    struct chimera_vfs_file_state  *file_state;
    const struct chimera_vfs_claim *self   = NULL;
    bool                            looked = false;
    bool                            posted;
    uint8_t                         fh[CHIMERA_VFS_FH_SIZE];
    uint32_t                        fh_len;
    uint64_t                        fh_hash;

    /* release_doc consumes the handle; keep what finds the file's state. */
    fh_len  = handle->fh_len;
    fh_hash = handle->fh_hash;
    memcpy(fh, handle->fh, fh_len);

    if (!chimera_vfs_release_doc(vfs_thread, handle, doc_info)) {
        return false;
    }

    /* The name to remove is the one this open knows the file by.  A rename
     * through another open keeps every open's path current but re-arms only
     * its own handle, so the path the handle was armed with can be stale. */
    if (open_file->parent_fh_len > 0) {
        doc_info->parent_fh_len = open_file->parent_fh_len;
        memcpy(doc_info->parent_fh, open_file->parent_fh,
               open_file->parent_fh_len);
        doc_info->name_len = open_file->name_len;
        memcpy(doc_info->name, open_file->name, open_file->name_len);
    }

    if (doc_info->parent_fh_len == 0) {
        /* Armed, but with no parent to remove the name from. */
        chimera_vfs_close_ref_dispatch(vfs_thread, &doc_info->close_ref,
                                       NULL, NULL);
        return false;
    }

    /* Before its claims are drained the open still holds its file state, and
     * its own share claim must not count as a holder.  After the drain the
     * state is looked up, and is there only if something else keeps it. */
    file_state = open_file->share_file_state;
    if (file_state) {
        if (open_file->share_lease_inserted) {
            self = &open_file->share_lease;
        }
    } else {
        file_state = chimera_vfs_state_get(vfs_state, fh, fh_len, fh_hash, false);
        looked     = true;
    }

    if (open_file->flags & CHIMERA_SMB_OPEN_FILE_FLAG_POSIX_DELETE) {
        /* A POSIX-semantics delete: the name goes now, with this open, and
         * the other opens keep the unlinked file.  It is no longer a file a
         * name can reach, so it is no longer delete-pending either. */
        if (file_state) {
            chimera_vfs_state_clear_delete_pending(file_state);
            if (looked) {
                chimera_vfs_state_put(vfs_state, file_state);
            }
        }
        return true;
    }

    posted = chimera_vfs_state_delete_post(file_state, self, &doc_info->cred,
                                           doc_info->parent_fh,
                                           doc_info->parent_fh_len,
                                           doc_info->name, doc_info->name_len);

    if (looked && file_state) {
        chimera_vfs_state_put(vfs_state, file_state);
    }

    if (posted) {
        /* Another SMB open holds the file: it stays, delete-pending, and the
         * last of them to go removes it.  Only the backend handle release_doc
         * detached is closed here. */
        chimera_vfs_close_ref_dispatch(vfs_thread, &doc_info->close_ref,
                                       NULL, NULL);

        /* A directory that has just become delete-pending completes the
         * CHANGE_NOTIFYs watching it with DELETE_PENDING now, as setting the
         * disposition on it does, rather than when the last open closes
         * (smb2.notify.rmdir2, rmdir4). */
        if (open_file->flags & CHIMERA_SMB_OPEN_FILE_FLAG_DIRECTORY) {
            chimera_vfs_notify_emit_delete(thread->shared->vfs->vfs_notify,
                                           fh, fh_len);
        }
        return false;
    }

    return true;
} /* chimera_smb_open_file_release_handle_doc */

bool
chimera_smb_open_file_release_doc(
    struct chimera_server_smb_thread *thread,
    struct chimera_smb_open_file     *open_file,
    struct chimera_vfs_doc_info      *doc_info)
{
    struct chimera_vfs_open_handle *handle = open_file->handle;

    open_file->handle = NULL;
    return chimera_smb_open_file_release_handle_doc(thread, open_file, handle,
                                                    doc_info);
} /* chimera_smb_open_file_release_doc */

bool
chimera_smb_open_file_drain_release_doc(
    struct chimera_server_smb_thread *thread,
    struct chimera_smb_open_file     *open_file,
    struct chimera_vfs_doc_info      *doc_info)
{
    struct chimera_vfs_thread     *vfs_thread = thread->vfs_thread;
    struct chimera_smb_owed_delete owed       = { 0 };
    bool                           own        = false;

    chimera_smb_open_file_drain_locks_owed(thread, open_file, &owed);

    if (open_file->handle) {
        own = chimera_smb_open_file_release_doc(thread, open_file, doc_info);
    }

    if (!owed.record) {
        return own;
    }

    if (own &&
        owed.record->parent_fh_len == doc_info->parent_fh_len &&
        owed.record->name_len == doc_info->name_len &&
        memcmp(owed.record->parent_fh, doc_info->parent_fh,
               doc_info->parent_fh_len) == 0 &&
        memcmp(owed.record->name, doc_info->name, doc_info->name_len) == 0) {
        /* This open was the file's last and armed the delete itself, so its
         * own removal runs.  The delete an earlier open left names the same
         * entry: removing it twice could take a file created under that name
         * after the first removal. */
        chimera_vfs_state_clear_delete_pending(owed.file_state);
        chimera_vfs_state_put(vfs_thread->vfs->vfs_state, owed.file_state);
        free(owed.record);
        return own;
    }

    chimera_smb_owed_delete_unlink(thread, &owed, NULL);
    return own;
} /* chimera_smb_open_file_drain_release_doc */

/* End a CLOSE whose own handle left nothing to remove: drop the open, and if
 * that was the last SMB open of a file with a delete owed, remove the file
 * before answering, so the client that closed the last handle finds the name
 * gone. */
static void
chimera_smb_close_release_open(struct chimera_smb_request *request)
{
    struct chimera_smb_owed_delete owed;

    chimera_smb_open_file_release_owed(request, request->close.open_file, &owed);

    if (owed.record) {
        chimera_smb_owed_delete_unlink(request->compound->thread, &owed, request);
        return;
    }

    chimera_smb_complete_request(request, SMB2_STATUS_SUCCESS);
} /* chimera_smb_close_release_open */

/* Completion of a stream delete-on-close remove_stream. */
static void
chimera_smb_close_stream_remove_callback(
    enum chimera_vfs_error          error_code,
    const struct chimera_vfs_attrs *pre_attr,
    const struct chimera_vfs_attrs *post_attr,
    void                           *private_data)
{
    struct chimera_smb_request *request    = private_data;
    struct chimera_vfs_thread  *vfs_thread = request->compound->thread->vfs_thread;

    if (error_code) {
        chimera_smb_debug("stream delete-on-close: remove_stream failed (error %d)",
                          error_code);
    } else if (request->close.open_file->parent_fh_len > 0) {
        char     nname[CHIMERA_SMB_STREAM_NOTIFY_NAME_MAX];
        uint32_t nlen = chimera_smb_open_file_notify_name(request->close.open_file, nname);

        /* FILE_ACTION_REMOVED_STREAM, named "<file>:<stream>". */
        chimera_vfs_notify_emit(request->compound->thread->shared->vfs->vfs_notify,
                                request->close.open_file->parent_fh,
                                request->close.open_file->parent_fh_len,
                                CHIMERA_VFS_NOTIFY_STREAM_NAME |
                                CHIMERA_VFS_NOTIFY_STREAM_REMOVED,
                                nname, nlen, NULL, 0);
    }

    chimera_vfs_release(vfs_thread, request->close.parent_handle);
    chimera_smb_close_release_open(request);
} /* chimera_smb_close_stream_remove_callback */

/* The base file is open; remove the named stream that was flagged
 * delete-on-close. */
static void
chimera_smb_close_stream_open_callback(
    enum chimera_vfs_error          error_code,
    struct chimera_vfs_open_handle *oh,
    void                           *private_data)
{
    struct chimera_smb_request   *request    = private_data;
    struct chimera_vfs_thread    *vfs_thread = request->compound->thread->vfs_thread;
    struct chimera_smb_open_file *open_file  = request->close.open_file;

    if (error_code != CHIMERA_VFS_OK) {
        chimera_smb_close_release_open(request);
        return;
    }

    request->close.parent_handle = oh;

    chimera_vfs_remove_stream(
        vfs_thread,
        &request->session_handle->session->cred,
        oh,
        open_file->stream_name,
        open_file->stream_name_len,
        chimera_smb_close_stream_remove_callback,
        request);
} /* chimera_smb_close_stream_open_callback */

/*
 * Release the VFS handle and act on delete-on-close.
 *
 * A file marked for deletion goes when its last SMB open does (MS-FSA,
 * "Server Requests Closing an Open").  If this open armed the delete and no
 * other SMB open holds the file, the name is removed here, before the CLOSE
 * is answered.  If another one does, the delete is posted on the file's
 * shared state and the file stays, delete-pending.  And if this open armed
 * nothing but is the last one of a file with a delete posted, releasing it
 * hands that delete back and it is performed here, again before the answer.
 */
static void
chimera_smb_close_release(struct chimera_smb_request *request)
{
    struct chimera_smb_open_file     *open_file  = request->close.open_file;
    struct chimera_server_smb_thread *thread     = request->compound->thread;
    struct chimera_vfs_thread        *vfs_thread = thread->vfs_thread;
    bool                              need_doc;
    int                               stream_delete;

    if (!open_file->handle) {
        chimera_smb_close_release_open(request);
        return;
    }

    /* A named stream flagged delete-on-close removes only the stream (never
     * the base file).  Its handle is never armed for the VFS doc mechanism:
     * chimera_vfs_set_delete_on_close declines a stream handle. */
    stream_delete = (open_file->flags & CHIMERA_SMB_OPEN_FILE_FLAG_STREAM) &&
        (open_file->flags & CHIMERA_SMB_OPEN_FILE_FLAG_DELETE_ON_CLOSE) &&
        open_file->base_fh_len > 0;

    /* The VFS handle is released (or consumed by delete-on-close) here. */
    need_doc = chimera_smb_open_file_release_doc(thread, open_file,
                                                 &request->close.doc_info);

    if (stream_delete) {
        /* The stream handle is released above; open the base file and remove
         * the stream.  open_file (with stream_name/base_fh) stays valid until
         * the remove completes. */
        chimera_vfs_open_fh(
            vfs_thread,
            &request->session_handle->session->cred,
            open_file->base_fh,
            open_file->base_fh_len,
            CHIMERA_VFS_OPEN_INFERRED | CHIMERA_VFS_OPEN_PATH,
            chimera_smb_close_stream_open_callback,
            request);
        return;
    }

    if (need_doc) {
        chimera_vfs_open_fh(
            vfs_thread,
            &request->close.doc_info.cred,
            request->close.doc_info.parent_fh,
            request->close.doc_info.parent_fh_len,
            CHIMERA_VFS_OPEN_INFERRED | CHIMERA_VFS_OPEN_PATH,
            chimera_smb_close_doc_open_parent_callback,
            request);
        return;
    }

    /* Nothing of this open's own to remove.  A named stream closing here may
     * be what kept a delete-pending base file alive, and any open may be the
     * last one of a file whose delete was deferred (smb2.streams.delete,
     * smb2.dir.modify). */
    chimera_smb_close_release_open(request);
} /* chimera_smb_close_release */

static void
chimera_smb_close_getattr_callback(
    enum chimera_vfs_error    error_code,
    struct chimera_vfs_attrs *attr,
    void                     *private_data)
{
    struct chimera_smb_request *request = private_data;

    if (unlikely(error_code)) {
        memset(&request->close.r_attrs, 0, sizeof(request->close.r_attrs));
    } else {
        chimera_smb_marshal_attrs(attr, &request->close.r_attrs);
    }

    /* Always go through close_release so DOC fires even if getattr failed */
    chimera_smb_close_release(request);
} /* chimera_smb_close_getattr_callback */


static void chimera_smb_close_finish(
    struct chimera_smb_request *request);

/* The close released a truncating handle's reserved clusters; a failure only
 * leaves the allocation reported larger, so the close goes on regardless. */
static void
chimera_smb_close_trim_callback(
    enum chimera_vfs_error    error_code,
    struct chimera_vfs_attrs *pre_attr,
    struct chimera_vfs_attrs *set_attr,
    struct chimera_vfs_attrs *post_attr,
    void                     *private_data)
{
    (void) error_code;
    (void) pre_attr;
    (void) set_attr;
    (void) post_attr;

    chimera_smb_close_finish(private_data);
} /* chimera_smb_close_trim_callback */

void
chimera_smb_close(struct chimera_smb_request *request)
{
    struct chimera_server_smb_thread *thread = request->compound->thread;

    request->close.open_file = chimera_smb_open_file_close(request, &request->close.file_id);

    if (unlikely(!request->close.open_file)) {
        chimera_smb_complete_request(request, SMB2_STATUS_FILE_CLOSED);
        return;
    }

    /* A blocking byte-range LOCK still parked on this handle is aborted by the
     * close and completed with RANGE_NOT_LOCKED (MS-SMB2; smb2.lock.cancel
     * "cancel by close").  The open is already unhashed + marked CLOSED above, so
     * the parked request's deferred grant can no longer land; finishing it here
     * drops the open_file reference it held. */
    {
        struct chimera_smb_request *parked =
            chimera_smb_lock_abort_parked(thread, request->close.open_file);

        if (parked) {
            chimera_smb_lock_park_finish(parked, parked->lock.resume_status);
        }
    }

    /* Clean up any notify watches on this open file */
    if (request->close.open_file->notify_state) {
        chimera_smb_notify_close(thread->shared->vfs->vfs_notify,
                                 request->close.open_file->notify_state);
        request->close.open_file->notify_state = NULL;
    }

    /* Deferred directory-lease content break for a modified file: a write does
     * not break the parent dir lease at write time (the file's directory-visible
     * size/mtime settle only at close), so emit the break now.  Self-exempt the
     * directory lease named by this handle's ParentLeaseKey -- a writer that
     * holds the parent's lease keeps its cached view coherent (MS-SMB2;
     * dirlease.v2_request "only the close on the modified file break[s] the
     * directory lease", and the valid-parent-key write closes without a break). */
    if ((request->close.open_file->flags & CHIMERA_SMB_OPEN_FILE_FLAG_MODIFIED) &&
        request->close.open_file->parent_fh_len > 0) {
        uint64_t skip_lo, skip_hi;
        bool     has_skip = chimera_smb_parent_lease_skip(
            request->close.open_file->parent_lease_key, &skip_lo, &skip_hi);

        chimera_vfs_notify_emit_lease(thread->shared->vfs->vfs_notify,
                                      request->close.open_file->parent_fh,
                                      request->close.open_file->parent_fh_len,
                                      CHIMERA_VFS_NOTIFY_FILE_MODIFIED,
                                      request->close.open_file->name,
                                      request->close.open_file->name_len,
                                      NULL, 0,
                                      skip_lo, skip_hi, has_skip);
    }

    /* Release share mode entry for regular file opens */
    if (request->close.open_file->type == CHIMERA_SMB_OPEN_FILE_TYPE_FILE &&
        request->tree->share) {
        chimera_smb_sharemode_release(&request->tree->share->sharemode,
                                      request->close.open_file);
    }

    /* Persistent handle: delete its backend record so a server restart does
    * not resurrect a handle the client explicitly closed.  Best-effort and
    * fire-and-forget; routed to the share's backend via the file handle. */
    if ((request->close.open_file->flags & CHIMERA_SMB_OPEN_FILE_PERSISTED) &&
        request->close.open_file->handle) {
        uint8_t  dkey[CHIMERA_SMB_DURABLE_KEY_LEN];
        uint32_t dkey_len = chimera_smb_durable_key(dkey, request->close.open_file->file_id.pid);

        chimera_vfs_delete_key_at(thread->vfs_thread,
                                  &request->session_handle->session->cred,
                                  request->close.open_file->handle->fh,
                                  request->close.open_file->handle->fh_len,
                                  dkey, dkey_len,
                                  chimera_smb_close_durable_delete_callback, NULL);
    }

    /* A handle that truncated the file kept its old clusters reserved; give
     * them back now, before any post-query reads the allocation.  The
     * truncation was the change; the close is none, so the ChangeTime goes
     * along as "preserve": the backend stamps it for a setattr that does not
     * carry it. */
    if ((request->close.open_file->flags & CHIMERA_SMB_OPEN_FILE_TRUNCATED) &&
        request->close.open_file->handle) {
        request->close.open_file->flags           &= ~CHIMERA_SMB_OPEN_FILE_TRUNCATED;
        request->close.trim_attrs.va_req_mask      = CHIMERA_VFS_ATTR_ALLOC_SIZE | CHIMERA_VFS_ATTR_CTIME;
        request->close.trim_attrs.va_set_mask      = CHIMERA_VFS_ATTR_ALLOC_SIZE | CHIMERA_VFS_ATTR_CTIME;
        request->close.trim_attrs.va_alloc_size    = 0;
        request->close.trim_attrs.va_ctime.tv_sec  = 0;
        request->close.trim_attrs.va_ctime.tv_nsec = CHIMERA_VFS_TIME_OMIT;
        chimera_vfs_setattr(thread->vfs_thread,
                            &request->session_handle->session->cred,
                            request->close.open_file->handle,
                            &request->close.trim_attrs,
                            0,
                            0,
                            chimera_smb_close_trim_callback,
                            request);
        return;
    }

    chimera_smb_close_finish(request);
} /* chimera_smb_close */

static void
chimera_smb_close_finish(struct chimera_smb_request *request)
{
    struct chimera_server_smb_thread *thread = request->compound->thread;

    if ((request->close.flags & SMB2_CLOSE_FLAG_POSTQUERY_ATTRIB) &&
        request->close.open_file->handle) {

        /* Named-pipe FIDs carry handle==NULL; fall through to the zero-attrs
         * path rather than dereferencing NULL in getattr (MS-SMB2 3.3.5.10). */
        /* The POSTQUERY response is FILE_NETWORK_OPEN_INFORMATION whose first
         * field is CreationTime (BTIME).  MASK_STAT deliberately omits BTIME, so
         * request it explicitly or CreationTime is emitted as 0 (issue #1117). */
        chimera_vfs_getattr(thread->vfs_thread,
                            &request->session_handle->session->cred,
                            request->close.open_file->handle,
                            CHIMERA_VFS_ATTR_MASK_STAT | CHIMERA_VFS_ATTR_BTIME,
                            chimera_smb_close_getattr_callback,
                            request);

    } else {
        memset(&request->close.r_attrs, 0, sizeof(request->close.r_attrs));
        chimera_smb_close_release(request);
    }
} /* chimera_smb_close_finish */

void
chimera_smb_close_reply(
    struct evpl_iovec_cursor   *reply_cursor,
    struct chimera_smb_request *request)
{

    evpl_iovec_cursor_append_uint16(reply_cursor, SMB2_CLOSE_REPLY_SIZE);
    /* Emit only the defined POSTQUERY_ATTRIB bit; do not reflect reserved client
     * Flags bits (MS-SMB2 3.3.5.10 / 2.2.16). */
    evpl_iovec_cursor_append_uint16(reply_cursor,
                                    request->close.flags & SMB2_CLOSE_FLAG_POSTQUERY_ATTRIB);

    if (request->close.flags & SMB2_CLOSE_FLAG_POSTQUERY_ATTRIB) {
        chimera_smb_append_network_open_info(reply_cursor, &request->close.r_attrs);
    } else {
        chimera_smb_append_null_network_open_info_null(reply_cursor);
    }

} /* chimera_smb_close_reply */

int
chimera_smb_parse_close(
    struct evpl_iovec_cursor   *request_cursor,
    struct chimera_smb_request *request)
{

    if (unlikely(request->request_struct_size != SMB2_CLOSE_REQUEST_SIZE)) {
        chimera_smb_error("Received SMB2 CLOSE request with invalid struct size (%u expected %u)",
                          request->smb2_hdr.struct_size,
                          SMB2_CLOSE_REQUEST_SIZE);
        request->status = SMB2_STATUS_INVALID_PARAMETER;
        return -1;
    }

    int prc = 0;
    prc |= evpl_iovec_cursor_try_get_uint16(request_cursor, &request->close.flags);
    prc |= evpl_iovec_cursor_try_get_uint64(request_cursor, &request->close.file_id.pid);
    prc |= evpl_iovec_cursor_try_get_uint64(request_cursor, &request->close.file_id.vid);

    if (unlikely(prc)) {
        chimera_smb_error("Received SMB2 CLOSE request truncated in fixed body");
        return chimera_smb_parse_reject(request, SMB2_STATUS_INVALID_PARAMETER);
    }

    return 0;
} /* chimera_smb_parse_close */
