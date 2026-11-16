// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#include "common/atomic.h"
#include "common/thread.h"
#include "smb_internal.h"
#include "smb_procs.h"
#include "common/misc.h"
#include "vfs/vfs.h"
#include "smb_string.h"

uint32_t
chimera_smb_tree_connect_admit(
    const struct chimera_smb_session *session,
    const struct chimera_smb_share   *share)
{
    /* Only a session whose logon has completed connects anything, IPC$
     * included (MS-SMB2 3.3.5.7: "the authenticated session"). */
    if (!(session->flags & CHIMERA_SMB_SESSION_AUTHORIZED)) {
        return SMB2_STATUS_ACCESS_DENIED;
    }

    /* IPC$ carries the RPC pipes (srvsvc, lsarpc, ...) every client opens
     * before it knows anything else; it stays open to every session. */
    if (!share) {
        return SMB2_STATUS_SUCCESS;
    }

    /* A null session (anonymous logon) reaches a disk share only when that
     * share allows it (anonymous_access; off by default, as Windows refuses a
     * null session on every share not listed for it). */
    if ((session->flags & CHIMERA_SMB_SESSION_NULL) &&
        !share->anonymous_access) {
        return SMB2_STATUS_ACCESS_DENIED;
    }

    return SMB2_STATUS_SUCCESS;
} /* chimera_smb_tree_connect_admit */

void
chimera_smb_tree_connect(struct chimera_smb_request *request)
{
    struct chimera_server_smb_thread *thread = request->compound->thread;
    struct chimera_server_smb_shared *shared = thread->shared;
    struct chimera_smb_share         *share  = NULL, *cur_share;
    struct chimera_smb_tree          *tree    = NULL;
    struct chimera_smb_session       *session = request->session_handle->session;
    char                             *request_pathp;
    int                               i;
    uint32_t                          status;

    request_pathp = request->tree_connect.path;

    while (*request_pathp == '\\') {
        request_pathp++;
    }

    while (*request_pathp != '\0' && *request_pathp != '\\') {
        request_pathp++;
    }

    while (*request_pathp == '\\') {
        request_pathp++;
    }

    request->tree_connect.is_ipc = strcasecmp(request_pathp, "IPC$") == 0;

    if (!request->tree_connect.is_ipc) {

        evpl_mutex_lock(&shared->shares_lock);

        LL_FOREACH(shared->shares, cur_share)
        {
            if (strcasecmp(cur_share->name, request_pathp) == 0) {
                share = cur_share;
                break;
            }
        }

        /* Take the tree's reference while still holding shares_lock, so it
         * cannot race chimera_smb_remove_share unlinking and releasing the
         * share between the lookup and the store into tree->share. */
        if (share) {
            chimera_atomic_fetch_add(&share->refcnt, 1, CHIMERA_MEMORY_RELAXED);
        }

        evpl_mutex_unlock(&shared->shares_lock);

        if (!share) {
            chimera_smb_error("Received SMB2 TREE_CONNECT request for unknown share '%s'", request->tree_connect.path);
            chimera_smb_complete_request(request, SMB2_STATUS_BAD_NETWORK_NAME);
            return;
        }
    }

    status = chimera_smb_tree_connect_admit(session, share);

    if (status != SMB2_STATUS_SUCCESS) {
        chimera_smb_info("TREE_CONNECT to '%s' refused for %s session",
                         request->tree_connect.path,
                         !(session->flags & CHIMERA_SMB_SESSION_AUTHORIZED) ?
                         "an unauthenticated" :
                         (session->flags & CHIMERA_SMB_SESSION_NULL) ?
                         "an anonymous" : "this");
        if (share) {
            chimera_smb_share_release(share);
        }
        chimera_smb_complete_request(request, status);
        return;
    }

    /* Each TREE_CONNECT establishes a distinct tree connection with its own
     * unique TreeId, even when several connections target the same share
     * (MS-SMB2 3.3.5.7).  Allocating a fresh tree per request keeps a file
     * opened under one TID from being reachable via another TID, since open
     * files are scoped to their tree. */
    tree        = chimera_smb_tree_alloc(shared);
    tree->type  = request->tree_connect.is_ipc ? CHIMERA_SMB_TREE_TYPE_PIPE : CHIMERA_SMB_TREE_TYPE_SHARE;
    tree->share = share;

    evpl_mutex_lock(&session->lock);

    for (i = 1; i < session->max_trees; i++) {

        if (!session->trees[i]) {
            break;
        }
    }

    if (i < session->max_trees) {
        tree->tree_id     = i;
        session->trees[i] = tree;
    } else {

        tree->tree_id = session->max_trees;

        struct chimera_smb_tree **grown =
            realloc(session->trees,
                    session->max_trees * 2 * sizeof(struct chimera_smb_tree *));

        if (unlikely(!grown)) {
            /* realloc failed: the original array is intact (not freed); reject
             * the tree connect rather than dereferencing NULL (MS-SMB2 3.3.5.7). */
            evpl_mutex_unlock(&session->lock);
            chimera_smb_complete_request(request, SMB2_STATUS_INSUFFICIENT_RESOURCES);
            return;
        }

        /* realloc() does not zero the newly grown region.  The free-slot scan
         * above and the dispatcher's TreeId resolution both rely on unused
         * slots being NULL, so zero every newly added slot before publishing
         * the grown array. */
        memset(&grown[session->max_trees], 0,
               session->max_trees * sizeof(struct chimera_smb_tree *));

        session->max_trees           *= 2;
        session->trees                = grown;
        session->trees[tree->tree_id] = tree;
    }

    evpl_mutex_unlock(&session->lock);

    request->tree = tree;

    chimera_smb_complete_request(request, SMB2_STATUS_SUCCESS);
} /* chimera_smb_tree_connect */

void
chimera_smb_tree_connect_reply(
    struct evpl_iovec_cursor   *reply_cursor,
    struct chimera_smb_request *request)
{
    evpl_iovec_cursor_append_uint16(reply_cursor, SMB2_TREE_CONNECT_REPLY_SIZE);

    /* share type */
    if (request->tree_connect.is_ipc) {
        evpl_iovec_cursor_append_uint8(reply_cursor, 0x2);
    } else {
        evpl_iovec_cursor_append_uint8(reply_cursor, 0x1);
    }

    /* reserved */
    evpl_iovec_cursor_append_uint8(reply_cursor, 0);

    /* Share Flags */
    {
        uint32_t share_flags = 0;

        if (request->tree && request->tree->share &&
            request->tree->share->access_based_enum) {
            share_flags |= SMB2_SHAREFLAG_ACCESS_BASED_DIRECTORY_ENUM;
        }
        /* Force level-2 oplocks: advertise so the client knows this share grants
         * at most a read (LEVEL_II) cache (MS-SMB2 §2.2.10). */
        if (request->tree && request->tree->share &&
            request->tree->share->force_level2_oplock) {
            share_flags |= SMB2_SHAREFLAG_FORCE_LEVELII_OPLOCK;
        }
        /* Per-share encryption: tell the client to encrypt all traffic on this
         * tree (MS-SMB2 §2.2.10 / §3.3.5.7). */
        if (request->tree && request->tree->share &&
            request->tree->share->encrypt_data) {
            share_flags |= SMB2_SHAREFLAG_ENCRYPT_DATA;
        }
        /* SMB3 transport compression is a global server capability (no per-share
         * knob).  When it is enabled, advertise that disk shares support
         * compressing their data so conforming clients may compress traffic on
         * this tree (MS-SMB2 §2.2.10 SMB2_SHAREFLAG_COMPRESS_DATA). */
        if (!request->tree_connect.is_ipc &&
            request->compound->thread->shared->config.compression) {
            share_flags |= SMB2_SHAREFLAG_COMPRESS_DATA;
        }
        evpl_iovec_cursor_append_uint32(reply_cursor, share_flags);
    }

    /* Capabilities — advertise continuous availability for disk shares backed
    * by a CA-enabled share (gates persistent-handle grants on the client). */
    uint32_t share_caps = 0;

    if (!request->tree_connect.is_ipc && request->tree &&
        request->tree->share && request->tree->share->continuous_availability) {
        share_caps |= SMB2_SHARE_CAP_CONTINUOUS_AVAILABILITY;
    }
    evpl_iovec_cursor_append_uint32(reply_cursor, share_caps);

    /* Maximal Access 0x001F01FF (ful RW) */
    evpl_iovec_cursor_append_uint32(reply_cursor, 0x001F01FF);

} /* chimera_smb_tree_connect_reply */

int
chimera_smb_parse_tree_connect(
    struct evpl_iovec_cursor   *request_cursor,
    struct chimera_smb_request *request)
{
    uint16_t path16[SMB_FILENAME_MAX];
    int      name_size;

    if (unlikely(request->request_struct_size != SMB2_TREE_CONNECT_REQUEST_SIZE)) {
        chimera_smb_error("Received SMB2 TREE_CONNECT request with invalid struct size (%u expected %u)",
                          request->request_struct_size,
                          SMB2_TREE_CONNECT_REQUEST_SIZE);
        request->status = SMB2_STATUS_INVALID_PARAMETER;
        return -1;
    }

    int prc = 0;
    prc |= evpl_iovec_cursor_try_get_uint16(request_cursor, &request->tree_connect.flags);
    prc |= evpl_iovec_cursor_try_get_uint16(request_cursor, &request->tree_connect.path_offset);
    prc |= evpl_iovec_cursor_try_get_uint16(request_cursor, &request->tree_connect.path_length);

    if (unlikely(prc)) {
        chimera_smb_error("Received SMB2 TREE_CONNECT request truncated in fixed body");
        return chimera_smb_parse_reject(request, SMB2_STATUS_INVALID_PARAMETER);
    }

    /* Bound against the UTF-16 staging buffer (path16), NOT CHIMERA_VFS_PATH_MAX:
     * path16 holds SMB_FILENAME_MAX uint16 units, so a PathLength above its byte
     * size would overflow this stack buffer. */
    if (unlikely(request->tree_connect.path_length > sizeof(path16))) {
        chimera_smb_error("Received SMB2 TREE_CONNECT request with invalid path length (%u max %zu)",
                          request->tree_connect.path_length,
                          sizeof(path16));
        request->status = SMB2_STATUS_INVALID_PARAMETER;
        return -1;
    }

    /* Honor the client-declared PathOffset (previously read but ignored) and
     * pull the path with the bounds-checked reader. */
    if (request->tree_connect.path_length > 0) {
        if (unlikely(smb_cursor_seek_to(request_cursor, request->tree_connect.path_offset) != 0 ||
                     evpl_iovec_cursor_try_copy(request_cursor, path16,
                                                request->tree_connect.path_length) != 0)) {
            chimera_smb_error("Received SMB2 TREE_CONNECT with path out of range");
            return chimera_smb_parse_reject(request, SMB2_STATUS_INVALID_PARAMETER);
        }
    }

    name_size = chimera_smb_utf16le_to_utf8(&request->compound->thread->iconv_ctx,
                                            path16,
                                            request->tree_connect.path_length,
                                            request->tree_connect.path,
                                            sizeof(request->tree_connect.path));
    if (name_size < 0) {
        chimera_smb_error("Failed to convert TREE_CONNECT path from UTF-16LE to UTF-8");
        request->status = SMB2_STATUS_OBJECT_NAME_INVALID;
        return -1;
    }
    request->tree_connect.path_length = name_size;
    return 0;
} /* chimera_smb_parse_tree_connect */
