// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#include "smb_internal.h"
#include "smb_procs.h"
#include "smb_pipe.h"
#include "smb_session.h"
#include "vfs/vfs.h"
#include "vfs/vfs_notify.h"
#include "vfs/vfs_claim.h"

/* Map a VFS error from a WRITE to the SMB2 status the client expects instead
 * of collapsing every failure to INTERNAL_ERROR, which Windows reports as "an
 * internal error occurred" and hides the cause.  A write the access gate
 * refuses is ACCESS_DENIED, a full filesystem DISK_FULL. */
static inline uint32_t
chimera_smb_write_error_status(enum chimera_vfs_error error_code)
{
    switch (error_code) {
        case CHIMERA_VFS_OK:     return SMB2_STATUS_SUCCESS;
        case CHIMERA_VFS_EACCES:
        case CHIMERA_VFS_EPERM:  return SMB2_STATUS_ACCESS_DENIED;
        case CHIMERA_VFS_ENOSPC:
        case CHIMERA_VFS_EDQUOT: return SMB2_STATUS_DISK_FULL;
        case CHIMERA_VFS_EROFS:  return SMB2_STATUS_MEDIA_WRITE_PROTECTED;
        default:                 return SMB2_STATUS_INTERNAL_ERROR;
    } /* switch */
} /* chimera_smb_write_error_status */

/* A handle that took control of the write time or of the change time needs
 * the pre-write value back from the VFS so the write callback can restore it;
 * otherwise no pre-attrs are requested. */
static inline uint64_t
chimera_smb_write_pre_attr_mask(const struct chimera_smb_open_file *open_file)
{
    uint64_t mask = 0;

    if (open_file->flags & CHIMERA_SMB_OPEN_FILE_WRITE_TIME_STICKY) {
        mask |= CHIMERA_VFS_ATTR_MTIME;
    }
    if (open_file->flags & CHIMERA_SMB_OPEN_FILE_CHANGE_TIME_STICKY) {
        mask |= CHIMERA_VFS_ATTR_CTIME;
    }
    return mask;
} /* chimera_smb_write_pre_attr_mask */

/* The first write through a handle asks for the file's DOS attributes after
 * the write, so the callback can set ARCHIVE if it is clear. */
static inline uint64_t
chimera_smb_write_post_attr_mask(const struct chimera_smb_open_file *open_file)
{
    return (open_file->flags & (CHIMERA_SMB_OPEN_FILE_ARCHIVE_NOTED |
                                CHIMERA_SMB_OPEN_FILE_FLAG_STREAM))
           ? 0 : CHIMERA_VFS_ATTR_DOS_ATTRIBUTES;
} /* chimera_smb_write_post_attr_mask */

/* Completion for the setattr issued after a write to restore the times a
 * handle took control of and/or set ARCHIVE.  The write itself already
 * succeeded; a failed setattr leaves a slightly-advanced write time or a clear
 * ARCHIVE bit but is not worth failing the write over, so we always report
 * success. */
static void
chimera_smb_write_sticky_restore_callback(
    enum chimera_vfs_error    error_code,
    struct chimera_vfs_attrs *pre_attr,
    struct chimera_vfs_attrs *set_attr,
    struct chimera_vfs_attrs *post_attr,
    void                     *private_data)
{
    struct chimera_smb_request *request = private_data;

    chimera_smb_open_file_release(request, request->write.open_file);
    chimera_smb_complete_request(request, SMB2_STATUS_SUCCESS);
} /* chimera_smb_write_sticky_restore_callback */

static void
chimera_smb_write_callback(
    enum chimera_vfs_error    error_code,
    uint32_t                  length,
    uint32_t                  sync,
    struct chimera_vfs_attrs *pre_attr,
    struct chimera_vfs_attrs *post_attr,
    void                     *private_data)
{
    struct chimera_smb_request       *request = private_data;
    struct chimera_server_smb_thread *thread  = request->compound->thread;

    /* Release write iovecs here on the server thread, not in VFS backend.
     * The iovecs were allocated on this thread and must be released here
     * to avoid cross-thread access to non-atomic refcounts.
     */
    evpl_iovecs_release(thread->evpl, request->write.iov, request->write.niov);

    if (!error_code && request->write.open_file->parent_fh_len > 0) {
        /* A write changes the file's data and length.  Beyond the generic
         * FILE_MODIFIED class this also touches the (default or named) data
         * stream's contents and size, so set the STREAM_WRITE/STREAM_SIZE
         * classes too — a watcher requesting only
         * FILE_NOTIFY_CHANGE_STREAM_{WRITE,SIZE} must still be notified
         * (WPTS BVT_SMB2Basic_ChangeNotify_ChangeStream{Write,Size}).
         *
         * Deliver the change-notify event WITHOUT breaking the parent directory
         * lease: a write's effect on the file's directory-visible metadata
         * (size/mtime) is not observable until the handle closes, so the
         * dir-lease content break is deferred to close (the open is flagged
         * MODIFIED for chimera_smb_close to emit it).  MS-SMB2;
         * dirlease.v2_request. */
        /* A write to a named stream changes that stream only:
        * FILE_ACTION_MODIFIED_STREAM on "<file>:<stream>". */
        char     nname[CHIMERA_SMB_STREAM_NOTIFY_NAME_MAX];
        uint32_t nlen   = chimera_smb_open_file_notify_name(request->write.open_file, nname);
        uint32_t action = CHIMERA_VFS_NOTIFY_STREAM_WRITE | CHIMERA_VFS_NOTIFY_STREAM_SIZE;

        if (!(request->write.open_file->flags & CHIMERA_SMB_OPEN_FILE_FLAG_STREAM)) {
            action |= CHIMERA_VFS_NOTIFY_FILE_MODIFIED;
        }
        chimera_vfs_notify_emit_nobreak(thread->shared->vfs->vfs_notify,
                                        request->write.open_file->parent_fh,
                                        request->write.open_file->parent_fh_len,
                                        action,
                                        nname,
                                        nlen,
                                        NULL, 0);
        request->write.open_file->flags |= CHIMERA_SMB_OPEN_FILE_FLAG_MODIFIED;
    }

    request->write.restore_attrs.va_req_mask = 0;
    request->write.restore_attrs.va_set_mask = 0;

    /* A handle that explicitly set its write time has "taken control" of it:
     * the backend bumped mtime as a side effect of this write, so restore it to
     * the pre-write value (reported in pre_attr) to keep it frozen. */
    if (!error_code &&
        (request->write.open_file->flags & CHIMERA_SMB_OPEN_FILE_WRITE_TIME_STICKY) &&
        (pre_attr->va_set_mask & CHIMERA_VFS_ATTR_MTIME)) {
        request->write.restore_attrs.va_set_mask |= CHIMERA_VFS_ATTR_MTIME;
        request->write.restore_attrs.va_mtime     = pre_attr->va_mtime;
    }

    /* Writing a data file marks it for backup (MS-FSA 2.1.4.17 "Algorithm for
     * Noting That a File Modification Time is Updated"): set ARCHIVE if the
     * first write through this handle found it clear (IFSTest
     * UpdateOnCloseTest, ArchiveAttributeTest). */
    if (!error_code &&
        !(request->write.open_file->flags & CHIMERA_SMB_OPEN_FILE_ARCHIVE_NOTED)) {
        request->write.open_file->flags |= CHIMERA_SMB_OPEN_FILE_ARCHIVE_NOTED;
        if (post_attr && (post_attr->va_set_mask & CHIMERA_VFS_ATTR_DOS_ATTRIBUTES) &&
            !(post_attr->va_dos_attributes &
              (SMB2_FILE_ATTRIBUTE_ARCHIVE | SMB2_FILE_ATTRIBUTE_DIRECTORY))) {
            request->write.restore_attrs.va_set_mask      |= CHIMERA_VFS_ATTR_DOS_ATTRIBUTES;
            request->write.restore_attrs.va_dos_attributes =
                (post_attr->va_dos_attributes & ~SMB2_FILE_ATTRIBUTE_NORMAL) |
                SMB2_FILE_ATTRIBUTE_ARCHIVE;
        }
    }

    /* The same for a handle that took control of the ChangeTime (MS-FSA
     * 2.1.4.17 moves it only while Open.UserSetChangeTime is clear).  The
     * setattr that puts it back is the last word on it: a setattr that does
     * not carry the ChangeTime makes the backend stamp it, so one going out
     * for the write time or ARCHIVE alone would move it again.  Without a
     * pre-write value -- the handle took control while this write was in
     * flight -- at least keep such a setattr from doing that. */
    if (!error_code &&
        (request->write.open_file->flags & CHIMERA_SMB_OPEN_FILE_CHANGE_TIME_STICKY)) {
        if (pre_attr->va_set_mask & CHIMERA_VFS_ATTR_CTIME) {
            request->write.restore_attrs.va_set_mask |= CHIMERA_VFS_ATTR_CTIME;
            request->write.restore_attrs.va_ctime     = pre_attr->va_ctime;
        } else if (request->write.restore_attrs.va_set_mask) {
            request->write.restore_attrs.va_set_mask     |= CHIMERA_VFS_ATTR_CTIME;
            request->write.restore_attrs.va_ctime.tv_sec  = 0;
            request->write.restore_attrs.va_ctime.tv_nsec = CHIMERA_VFS_TIME_OMIT;
        }
    }

    if (request->write.restore_attrs.va_set_mask) {
        chimera_vfs_setattr_granted(thread->vfs_thread,
                                    &request->session_handle->session->cred,
                                    request->write.open_file->handle,
                                    &request->write.restore_attrs,
                                    0,
                                    0,
                                    0,
                                    chimera_smb_setattr_rights(request->write.open_file->granted_access,
                                                               request->write.open_file->maximal_access),
                                    chimera_smb_write_sticky_restore_callback,
                                    request,
                                    NULL);
        return;
    }

    chimera_smb_open_file_release(private_data, request->write.open_file);
    chimera_smb_complete_request(private_data, chimera_smb_write_error_status(error_code));
} /* chimera_smb_write_callback */

static void
chimera_smb_rdma_read_callback(
    int   status,
    void *private_data)
{
    struct chimera_smb_request       *request = private_data;
    struct chimera_server_smb_thread *thread  = request->compound->thread;
    struct evpl                      *evpl    = thread->evpl;
    int                               i;

    chimera_smb_abort_if(request->write.pending_rdma_reads == 0, "Pending RDMA reads is 0");

    if (status) {
        request->write.r_rdma_status = status;
    }

    request->write.pending_rdma_reads--;

    if (request->write.pending_rdma_reads == 0) {

        /* Release all chunk_iovs that were cloned for RDMA reads.
         * Each clone added a reference to the underlying buffer.
         */
        for (i = 0; i < request->write.num_rdma_elements; i++) {
            evpl_iovec_release(evpl, &request->write.chunk_iov[i]);
        }

        if (request->write.r_rdma_status) {
            /* Error path: release the allocated iovec since VFS won't, and the
             * open: chimera_smb_write_callback, which releases it on the
             * other outcomes, is not going to run. */
            evpl_iovec_release(evpl, &request->write.iov[0]);
            chimera_smb_open_file_release(request, request->write.open_file);
            chimera_smb_complete_request(private_data, SMB2_STATUS_INTERNAL_ERROR);
            return;
        }

        struct chimera_claim_actor io_owner = {
            .owner          = {
                .proto      = CHIMERA_CLAIM_PROTO_SMB2,
                .client_key = request->session_handle->session->client_key,
                .owner_lo   = request->write.open_file->file_id.pid,
                .owner_hi   = request->write.open_file->file_id.vid,
            },
            .op_handle      = request->write.open_file->handle,
        };

        if (request->write.open_file->grant) {
            io_owner.owner = request->write.open_file->grant->claim.owner;
        }

        chimera_vfs_write_owned(
            thread->vfs_thread,
            &request->session_handle->session->cred,
            request->write.open_file->handle,
            request->write.offset,
            request->write.length,
            !!(request->write.flags & SMB2_WRITEFLAG_WRITE_THROUGH),
            chimera_smb_write_pre_attr_mask(request->write.open_file),
            chimera_smb_write_post_attr_mask(request->write.open_file),
            request->write.iov,
            request->write.niov,
            &io_owner,
            chimera_smb_write_callback,
            request);
    }

} /* chimera_smb_rdma_read_callback */



/* The WRITE leg's pipe call is over (inline or after it parked): stash the
 * reply PDU for the following READ(s), then complete the WRITE -- so a READ the
 * client sends once the WRITE completes always finds it.
 *
 * Known limitation: a READ the client pipelines before this WRITE completes
 * (while an LSARPC lookup keeps the WRITE parked) finds nothing stashed, parks
 * as a blocking pipe READ, and nothing here wakes it -- it waits until it is
 * cancelled or the connection ends.  Windows and Samba use WRITE and READ for
 * the bind and FSCTL_PIPE_TRANSCEIVE for a single-PDU request, and only a
 * lookup request can park, so they are not expected to hit this.  Serving a
 * READ parked on the same FileId from here, once the reply is stashed, would
 * lift the limitation. */
static void
chimera_smb_pipe_write_done(
    struct chimera_smb_request *request,
    int                         status)
{
    struct evpl                  *evpl       = request->compound->thread->evpl;
    struct chimera_smb_open_file *open_file  = request->pipe.open_file;
    struct evpl_iovec            *output_iov = &request->pipe.write_output;

    if (unlikely(status != 0)) {
        evpl_iovec_release(evpl, output_iov);
        chimera_smb_open_file_release(request, open_file);
        chimera_smb_complete_request(request, SMB2_STATUS_INTERNAL_ERROR);
        return;
    }

    /* Replace any still-undrained prior response, then copy the new PDU into a
     * stable heap buffer (the evpl iovec is thread-local and released now). */
    if (open_file->rpc_resp) {
        free(open_file->rpc_resp);
    }
    open_file->rpc_resp_len = output_iov->length;
    open_file->rpc_resp_off = 0;
    open_file->rpc_resp     = malloc(output_iov->length ? output_iov->length : 1);
    memcpy(open_file->rpc_resp, output_iov->data, output_iov->length);

    evpl_iovec_release(evpl, output_iov);
    chimera_smb_open_file_release(request, open_file);

    /* chimera_smb_write_reply reports request->write.length bytes accepted. */
    chimera_smb_complete_request(request, SMB2_STATUS_SUCCESS);
} /* chimera_smb_pipe_write_done */

/*
 * DCE/RPC over a named pipe (ncacn_np), SMB2 WRITE leg: feed the written request
 * PDU through the pipe's transceive handler and stash the response for the
 * client's following SMB2 READ(s) to drain.  This is the WRITE/READ transport
 * Windows and smbtorture use for the bind, distinct from the single-shot
 * FSCTL_PIPE_TRANSCEIVE IOCTL transport.  A request PDU is assumed to arrive in
 * one WRITE (true for the small LSARPC/SRVSVC calls in scope).
 */
static void
chimera_smb_pipe_write(struct chimera_smb_request *request)
{
    evpl_iovec_alloc(request->compound->thread->evpl, 65535, 8, 1, 0,
                     &request->pipe.write_output);

    chimera_smb_pipe_call(request, request->write.open_file, request->write.iov,
                          request->write.niov, &request->pipe.write_output,
                          chimera_smb_pipe_write_done);
} /* chimera_smb_pipe_write */

void
chimera_smb_write(struct chimera_smb_request *request)
{
    struct chimera_server_smb_thread *thread    = request->compound->thread;
    struct evpl                      *evpl      = thread->evpl;
    struct evpl_iovec                *chunk_iov = request->write.chunk_iov;
    int                               i, offset = 0;

    request->write.open_file = chimera_smb_open_file_resolve(request, &request->write.file_id);

    if (unlikely(!request->write.open_file)) {
        /* The file id does not resolve to a live open under this tree (e.g. a
         * write issued against a foreign/wrong TID).  Release the write payload
         * iovecs that parse cloned, since the normal completion path in
         * chimera_smb_write_callback is being skipped. */
        evpl_iovecs_release(evpl, request->write.iov, request->write.niov);
        chimera_smb_complete_request(request, SMB2_STATUS_FILE_CLOSED);
        return;
    }

    /* Named-pipe FIDs carry no VFS handle; route RPC writes to the ncacn_np
     * transport before any handle-backed file logic. */
    if (request->write.open_file->type == CHIMERA_SMB_OPEN_FILE_TYPE_PIPE) {
        chimera_smb_pipe_write(request);
        return;
    }

    /* MS-SMB2 3.3.5.13: a WRITE request must be rejected with ACCESS_DENIED
     * when the open was not granted write access.  Test the open's
     * GrantedAccess, not the access it asked for: CREATE has already resolved
     * the generic rights and MAXIMUM_ALLOWED to specific rights, and trimmed a
     * MAXIMUM_ALLOWED grant for a FILE_ATTRIBUTE_READONLY file or a read-only
     * backend handle.  Without this gate, native backends -- which run the
     * write through the VFS regardless of the per-handle access mask --
     * silently accept writes on handles that may not write. */
    if (!(request->write.open_file->granted_access &
          (SMB2_FILE_WRITE_DATA | SMB2_FILE_APPEND_DATA))) {
        evpl_iovecs_release(evpl, request->write.iov, request->write.niov);
        chimera_smb_open_file_release(request, request->write.open_file);
        chimera_smb_complete_request(request, SMB2_STATUS_ACCESS_DENIED);
        return;
    }

    /* MS-SMB2 3.3.5.13: reject writes whose offset is beyond the maximum file
    * size (INT64_MAX) and writes whose last byte would extend past the
    * server's maximum supported file size.  A zero-length write at any
    * in-range offset is permitted (it changes nothing).  The first clause
    * bounds offset to INT64_MAX, so the offset+length sum cannot overflow. */
    if (request->write.offset > 0x7FFFFFFFFFFFFFFFULL ||
        (request->write.length > 0 &&
         request->write.offset + request->write.length > CHIMERA_SMB_MAX_FILE_SIZE)) {
        evpl_iovecs_release(evpl, request->write.iov, request->write.niov);
        chimera_smb_open_file_release(request, request->write.open_file);
        chimera_smb_complete_request(request, SMB2_STATUS_INVALID_PARAMETER);
        return;
    }

    /* MS-SMB2 3.3.5.13: Length greater than MaxWriteSize is INVALID_PARAMETER.
     * This was missing entirely -- the clause above bounds where the write
     * lands, not how much it carries -- so a write of any size the transport
     * would deliver was accepted, whatever this connection advertised.  The
     * bound is the negotiated value: without SMB2_GLOBAL_CAP_LARGE_MTU that is
     * 64 KiB, not the 8 MiB a LARGE_MTU connection gets. */
    if (request->write.length > chimera_smb_max_rw_size(request->compound->conn)) {
        evpl_iovecs_release(evpl, request->write.iov, request->write.niov);
        chimera_smb_open_file_release(request, request->write.open_file);
        chimera_smb_complete_request(request, SMB2_STATUS_INVALID_PARAMETER);
        return;
    }

    /* The connection's disconnect may have begun (disconnecting) while an
     * earlier request in the compound ran asynchronously, or its bind may be
     * closing before DISCONNECTED arrives.  A freed or recycled conn never
     * gets here: chimera_smb_compound_advance stops it on the generation.
     * For a closing bind libevpl does not abort (it aborts only on
     * DISCONNECTING or CLOSED); a queued RDMA operation completes with
     * ECONNRESET into the error branch of chimera_smb_rdma_read_callback.
     * Check before the RDMA Read is issued. */
    if (chimera_smb_channel_is_rdma(request->write.channel) &&
        chimera_smb_compound_conn_gone(request->compound)) {
        evpl_iovecs_release(evpl, request->write.iov, request->write.niov);
        chimera_smb_open_file_release(request, request->write.open_file);
        chimera_smb_complete_request(request, SMB2_STATUS_CONNECTION_DISCONNECTED);
        return;
    }

    /* MS-SMB2 §3.3.5.13: an RDMA channel is only valid over an RDMA transport.
    * The Channel field is client-controlled; honoring RDMA_V1 on a plain-TCP
    * connection would dispatch evpl_rdma_read on a non-RDMA bind.  Reject with
    * INVALID_PARAMETER (the spec-required status) before touching the data. */
    if (chimera_smb_channel_is_rdma(request->write.channel) &&
        !evpl_bind_is_rdma(request->compound->conn->bind)) {
        evpl_iovecs_release(evpl, request->write.iov, request->write.niov);
        chimera_smb_open_file_release(request, request->write.open_file);
        chimera_smb_complete_request(request, SMB2_STATUS_INVALID_PARAMETER);
        return;
    }

    /* MS-SMB2 §3.3.5.2.10: a WRITE carrying a stale ChannelSequence (the client
     * has since failed over to a higher sequence) must be rejected with
     * FILE_NOT_AVAILABLE so a delayed retry cannot clobber newer data. */
    if (chimera_smb_channel_sequence_stale(request->write.open_file,
                                           request->channel_sequence, 1)) {
        evpl_iovecs_release(evpl, request->write.iov, request->write.niov);
        chimera_smb_open_file_release(request, request->write.open_file);
        chimera_smb_complete_request(request, SMB2_STATUS_FILE_NOT_AVAILABLE);
        return;
    }

    /* A zero-length write accesses no byte range: per MS-FSA 2.1.5.4 "Server
     * Requests a Write" it completes immediately with Count 0.  It must take NO
     * byte-range-lock conflict (a 0-byte write inside another owner's exclusive
     * lock is allowed -- smb2.lock.allow_zero_byte_write) and break NO
     * oplock/lease (it changes no data, so cached readers stay valid -- smb2
     * readwrite write_none_*).  Short-circuit here, before the lock-conflict
     * check and the VFS write that would otherwise drive a read-cache break. */
    if (request->write.length == 0) {
        evpl_iovecs_release(evpl, request->write.iov, request->write.niov);
        chimera_smb_open_file_release(request, request->write.open_file);
        chimera_smb_complete_request(request, SMB2_STATUS_SUCCESS);
        return;
    }

    /* When the open holds a caching lease, use the lease's owner identity for
     * the write so the WRITE trigger self-exempts (an RqLs holder self-exempts
     * by owner/KEY unconditionally): the holder is writing through its own
     * granted write cache and must NOT break itself.  For RqLs leases the owner
     * carries the lease_key (owner.key); for legacy oplocks it is the open's
     * file_id with a zero key -- a legacy LEVEL_II oplock is NOT same-key-exempt
     * and breaks its own read cache on write (smb2.oplock.batch6).  Without this
     * the lease is broken on every self-write, which races a server-initiated
     * OPLOCK_BREAK notification with the WRITE response and surfaces as
     * INVALID_NETWORK_RESPONSE on the client. */
    struct chimera_claim_actor io_owner;
    memset(&io_owner, 0, sizeof(io_owner));
    io_owner.owner.proto      = CHIMERA_CLAIM_PROTO_SMB2;
    io_owner.owner.client_key = request->session_handle->session->client_key;
    if (request->write.open_file->grant) {
        /* Carry the grant's own identity -- including its KEY-circle lease key
         * -- so the write self-exempts only against a genuine RqLs lease key. */
        io_owner.owner = request->write.open_file->grant->claim.owner;
    } else {
        io_owner.owner.owner_lo = request->write.open_file->file_id.pid;
        io_owner.owner.owner_hi = request->write.open_file->file_id.vid;
    }
    io_owner.op_handle = request->write.open_file->handle;

    /* Mandatory byte-range lock enforcement: a shared lock denies writes from
     * everyone, an exclusive lock denies writes from other opens.  (The
     * read-cache invalidation that used to follow here is now driven by the
     * VFS write path via chimera_vfs_write_owned().) */
    if (chimera_vfs_claim_io_denied(
            thread->vfs_thread->vfs->vfs_state,
            request->write.open_file->handle->fh,
            request->write.open_file->handle->fh_len,
            request->write.open_file->handle->fh_hash,
            request->write.offset, request->write.length,
            true, &io_owner)) {
        /* Release the write payload iovecs here: the normal path frees
        * them in chimera_smb_write_callback, which we are skipping. */
        evpl_iovecs_release(evpl, request->write.iov, request->write.niov);
        chimera_smb_open_file_release(request, request->write.open_file);
        chimera_smb_complete_request(request, SMB2_STATUS_FILE_LOCK_CONFLICT);
        return;
    }

    if (chimera_smb_channel_is_rdma(request->write.channel)) {
        /* We need to read in the data we're supposed to be writing first */

        request->write.pending_rdma_reads = request->write.num_rdma_elements;
        request->write.r_rdma_status      = 0;

        for (i = 0; i < request->write.num_rdma_elements; i++) {

            evpl_iovec_clone_segment(chunk_iov, &request->write.iov[0], offset, request->write.rdma_elements[i].length);

            evpl_rdma_read(
                evpl,
                request->compound->conn->bind,
                request->write.rdma_elements[i].token,
                request->write.rdma_elements[i].offset,
                chunk_iov,
                1,
                chimera_smb_rdma_read_callback,
                request);

            offset += request->write.rdma_elements[i].length;
            chunk_iov++;
        }
    } else {
        chimera_vfs_write_owned(
            thread->vfs_thread,
            &request->session_handle->session->cred,
            request->write.open_file->handle,
            request->write.offset,
            request->write.length,
            !!(request->write.flags & SMB2_WRITEFLAG_WRITE_THROUGH),
            chimera_smb_write_pre_attr_mask(request->write.open_file),
            chimera_smb_write_post_attr_mask(request->write.open_file),
            request->write.iov,
            request->write.niov,
            &io_owner,
            chimera_smb_write_callback,
            request);
    }
} /* chimera_smb_write */


int
chimera_smb_parse_write(
    struct evpl_iovec_cursor   *request_cursor,
    struct chimera_smb_request *request)
{
    struct evpl *evpl = request->compound->thread->evpl;
    uint16_t     data_offset, blob_offset, blob_length;
    uint32_t     total_length;
    int          i;

    int          prc = 0;

    /* MS-SMB2 3.3.5.13 / 2.2.21: a WRITE StructureSize that is not exactly 49
     * is a per-request STATUS_INVALID_PARAMETER. */
    if (unlikely(request->request_struct_size != SMB2_WRITE_REQUEST_SIZE)) {
        chimera_smb_error("Received SMB2 WRITE request with invalid struct size (%u expected %u)",
                          request->request_struct_size, SMB2_WRITE_REQUEST_SIZE);
        return chimera_smb_parse_reject(request, SMB2_STATUS_INVALID_PARAMETER);
    }

    prc |= evpl_iovec_cursor_try_get_uint16(request_cursor, &data_offset);
    prc |= evpl_iovec_cursor_try_get_uint32(request_cursor, &request->write.length);
    prc |= evpl_iovec_cursor_try_get_uint64(request_cursor, &request->write.offset);
    prc |= evpl_iovec_cursor_try_get_uint64(request_cursor, &request->write.file_id.pid);
    prc |= evpl_iovec_cursor_try_get_uint64(request_cursor, &request->write.file_id.vid);
    prc |= evpl_iovec_cursor_try_get_uint32(request_cursor, &request->write.channel);
    prc |= evpl_iovec_cursor_try_get_uint32(request_cursor, &request->write.remaining);
    prc |= evpl_iovec_cursor_try_get_uint16(request_cursor, &blob_offset);
    prc |= evpl_iovec_cursor_try_get_uint16(request_cursor, &blob_length);
    prc |= evpl_iovec_cursor_try_get_uint32(request_cursor, &request->write.flags);

    if (unlikely(prc)) {
        chimera_smb_error("Received SMB2 WRITE request truncated in fixed body");
        return chimera_smb_parse_reject(request, SMB2_STATUS_INVALID_PARAMETER);
    }

    if (chimera_smb_channel_is_rdma(request->write.channel)) {

        if (unlikely(smb_cursor_seek_to(request_cursor, blob_offset) != 0)) {
            chimera_smb_error("Received SMB2 WRITE with RDMA channel offset out of range");
            return chimera_smb_parse_reject(request, SMB2_STATUS_INVALID_PARAMETER);
        }

        request->write.num_rdma_elements = blob_length >> 4;

        if (unlikely(request->write.num_rdma_elements > CHIMERA_SMB_MAX_RDMA_ELEMENTS)) {
            chimera_smb_error("Received SMB2 message with too many RDMA elements");
            request->status = SMB2_STATUS_INVALID_PARAMETER;
            return -1;
        }

        total_length = 0;

        for (i = 0; i < request->write.num_rdma_elements; i++) {
            prc          |= evpl_iovec_cursor_try_get_uint64(request_cursor, &request->write.rdma_elements[i].offset);
            prc          |= evpl_iovec_cursor_try_get_uint32(request_cursor, &request->write.rdma_elements[i].token);
            prc          |= evpl_iovec_cursor_try_get_uint32(request_cursor, &request->write.rdma_elements[i].length);
            total_length += request->write.rdma_elements[i].length;
        }

        if (unlikely(prc)) {
            chimera_smb_error("Received SMB2 WRITE with RDMA descriptor list past message");
            return chimera_smb_parse_reject(request, SMB2_STATUS_INVALID_PARAMETER);
        }

        if (unlikely(total_length != request->write.remaining)) {
            chimera_smb_error("Received SMB2 message with total length (%u) that does not match remaining (%u)",
                              total_length, request->write.remaining);
            request->status = SMB2_STATUS_INVALID_PARAMETER;
            return -1;
        }
        request->write.length = request->write.remaining;

        request->write.niov = evpl_iovec_alloc(evpl, request->write.length, 4096, 1, 0, request->write.iov);

    } else {
        /* The payload sits at the client-declared DataOffset and must fit inside
         * this request's window; otherwise the move would pull bytes from the
         * next compound element or off the end of the received data. */
        if (request->write.length > 0) {
            if (unlikely(smb_cursor_seek_to(request_cursor, data_offset) != 0 ||
                         request->write.length > (uint32_t) evpl_iovec_cursor_remaining(request_cursor))) {
                chimera_smb_error("Received SMB2 WRITE with data offset/length out of range");
                return chimera_smb_parse_reject(request, SMB2_STATUS_INVALID_PARAMETER);
            }
        }
        request->write.niov = evpl_iovec_cursor_move(request_cursor, request->write.iov, 256, request->write.length, 1);
    }

    return 0;
} /* chimera_smb_parse_write */


void
chimera_smb_write_reply(
    struct evpl_iovec_cursor   *reply_cursor,
    struct chimera_smb_request *request)
{
    evpl_iovec_cursor_append_uint16(reply_cursor, SMB2_WRITE_REPLY_SIZE);
    evpl_iovec_cursor_append_uint32(reply_cursor, request->write.length);
    evpl_iovec_cursor_append_uint32(reply_cursor, 0); /* remaining */
    evpl_iovec_cursor_append_uint16(reply_cursor, 0); /* write channel offset */
    evpl_iovec_cursor_append_uint16(reply_cursor, 0); /* write channel length */

} /* chimera_smb_write_reply */
