// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#include "common/evpl_iovec_cursor.h"
#include "smb_internal.h"
#include "smb_async_interim.h"
#include "smb_procs.h"
#include "smb_session.h"
#include "vfs/vfs.h"
#include "vfs/vfs_claim.h"

/*
 * Completion for one RDMA-channel read transfer (RDMA Write to a client
 * buffer descriptor).  evpl invokes this once per evpl_rdma_write issued by
 * chimera_smb_read_callback.  The SMB2 READ response must not be sent until all
 * descriptors have been written -- otherwise the client is told SUCCESS while
 * data is still in flight (MS-SMB2 3.3.5.12) -- so the request is held until the
 * last write completes here.  The data iovecs were handed to evpl with
 * EVPL_RDMA_FLAG_TAKE_REF, so the library owns and releases them; this callback
 * only accounts for completion.
 */
static void
chimera_smb_rdma_write_callback(
    int   status,
    void *private_data)
{
    struct chimera_smb_request *request = private_data;

    chimera_smb_abort_if(request->read.pending_rdma_writes == 0,
                         "Pending RDMA writes is 0");

    if (status) {
        request->read.r_rdma_status = status;
    }

    request->read.pending_rdma_writes--;

    if (request->read.pending_rdma_writes == 0) {
        chimera_smb_complete_request(request,
                                     request->read.r_rdma_status ?
                                     SMB2_STATUS_INTERNAL_ERROR :
                                     SMB2_STATUS_SUCCESS);
    }
} /* chimera_smb_rdma_write_callback */

static void chimera_smb_read_send(
    struct chimera_smb_request *request);

/* Completion for putting a handle's explicitly set LastAccessTime back after
 * the backend stamped it on a read.  The read itself succeeded; a failed
 * restore leaves the access time advanced but is not worth failing it over. */
static void
chimera_smb_read_sticky_restore_callback(
    enum chimera_vfs_error    error_code,
    struct chimera_vfs_attrs *pre_attr,
    struct chimera_vfs_attrs *set_attr,
    struct chimera_vfs_attrs *post_attr,
    void                     *private_data)
{
    struct chimera_smb_request *request = private_data;

    (void) error_code;
    (void) pre_attr;
    (void) set_attr;
    (void) post_attr;

    chimera_smb_open_file_release(request, request->read.open_file);
    chimera_smb_read_send(request);
} /* chimera_smb_read_sticky_restore_callback */

static void
chimera_smb_read_callback(
    enum chimera_vfs_error    error_code,
    uint32_t                  count,
    uint32_t                  eof,
    struct evpl_iovec        *iov,
    int                       niov,
    struct chimera_vfs_attrs *attr,
    void                     *private_data)
{
    struct chimera_smb_request       *request   = private_data;
    struct chimera_server_smb_thread *thread    = request->compound->thread;
    struct evpl                      *evpl      = thread->evpl;
    struct chimera_smb_open_file     *open_file = request->read.open_file;

    if (!error_code) {
        open_file->position = request->read.offset + count;
    }

    request->read.niov     = niov;
    request->read.r_length = count;

    (void) eof;
    (void) iov;
    (void) attr;

    /* The data iovecs the VFS filled into request->read.iov are injected into
     * the reply (and so released) only on the SUCCESS path below.  Any path
     * that completes with an error status emits a bare SMB2 error response
     * instead, so those iovecs must be released here to avoid a leak. */
    if (error_code) {
        chimera_smb_open_file_release(request, open_file);
        evpl_iovecs_release(evpl, request->read.iov, niov);
        chimera_smb_complete_request(private_data, SMB2_STATUS_INTERNAL_ERROR);
        return;
    }

    if (count == 0 && request->read.length > 0) {
        chimera_smb_open_file_release(request, open_file);
        evpl_iovecs_release(evpl, request->read.iov, niov);
        chimera_smb_complete_request(private_data, SMB2_STATUS_END_OF_FILE);
        return;
    }

    /* MS-SMB2 §3.3.5.12: if MinimumCount is set and the actual bytes read
     * is less than MinimumCount, return STATUS_END_OF_FILE. */
    if (request->read.minimum > 0 && count < request->read.minimum) {
        chimera_smb_open_file_release(request, open_file);
        evpl_iovecs_release(evpl, request->read.iov, niov);
        chimera_smb_complete_request(private_data, SMB2_STATUS_END_OF_FILE);
        return;
    }

    /* A handle that explicitly set its access time keeps it: the backend
     * stamped atime on this read, so put the set value back before replying
     * (MS-FSA Open.UserSetAccessTime; IFSTest FileDirectoryInformationTest).
     * The read changed nothing, so the ChangeTime goes along as "preserve":
     * the backend stamps it for a setattr that does not carry it. */
    if (open_file->flags & CHIMERA_SMB_OPEN_FILE_ACCESS_TIME_STICKY) {
        request->read.restore_attrs.va_req_mask      = 0;
        request->read.restore_attrs.va_set_mask      = CHIMERA_VFS_ATTR_ATIME | CHIMERA_VFS_ATTR_CTIME;
        request->read.restore_attrs.va_atime         = open_file->sticky_atime;
        request->read.restore_attrs.va_ctime.tv_sec  = 0;
        request->read.restore_attrs.va_ctime.tv_nsec = CHIMERA_VFS_TIME_OMIT;

        chimera_vfs_setattr_granted(thread->vfs_thread,
                                    &request->session_handle->session->cred,
                                    open_file->handle,
                                    &request->read.restore_attrs,
                                    0,
                                    0,
                                    0,
                                    chimera_smb_setattr_rights(open_file->granted_access,
                                                               open_file->maximal_access),
                                    chimera_smb_read_sticky_restore_callback,
                                    request,
                                    NULL);
        return;
    }

    chimera_smb_open_file_release(request, open_file);
    chimera_smb_read_send(request);
} /* chimera_smb_read_callback */

/* Send a successful read's data: by RDMA Write when the client gave buffer
 * descriptors, otherwise in the READ response. */
static void
chimera_smb_read_send(struct chimera_smb_request *request)
{
    struct chimera_server_smb_thread *thread = request->compound->thread;
    struct evpl                      *evpl   = thread->evpl;
    struct evpl_iovec_cursor          cursor;
    struct evpl_iovec                *chunk_iov = request->read.chunk_iov;
    struct evpl_iovec                *iov       = request->read.iov;
    int                               niov      = request->read.niov;
    int                               chunk_niovs[CHIMERA_SMB_MAX_RDMA_ELEMENTS];
    int                               i;

    if (chimera_smb_channel_is_rdma(request->read.channel) &&
        request->read.num_rdma_elements > 0) {

        /* The VFS read ran asynchronously, so the client may have gone since
         * the request arrived.  libevpl aborts on an RDMA Write against a
         * disconnected bind; end the request instead and let the reply path
         * drop the compound.  The caller already released the open. */
        if (unlikely(chimera_smb_compound_conn_gone(request->compound))) {
            evpl_iovecs_release(evpl, iov, niov);
            chimera_smb_complete_request(request,
                                         SMB2_STATUS_CONNECTION_DISCONNECTED);
            return;
        }

        request->read.pending_rdma_writes = 0;
        request->read.r_rdma_status       = 0;

        evpl_iovec_cursor_init(&cursor, iov, niov);

        /* The carve loop sets every entry the send loop reads; zeroing them
         * first lets static analysis see that too. */
        memset(chunk_niovs, 0, sizeof(chunk_niovs));

        /* Carve the read data into one chunk per descriptor before sending
         * any of it.  Each chunk takes its own references: a descriptor
         * boundary can fall inside one read iovec, and the two chunks that
         * then share it are released separately.  A short read can leave the
         * last descriptors with no data; those get no RDMA Write, which
         * would never complete. */
        for (i = 0; i < request->read.num_rdma_elements; i++) {

            /* Each descriptor gets its OWN slice of the read data and its OWN
             * remote token/offset -- index [i], not [0].  Writing every chunk
             * to rdma_elements[0] corrupts/overruns the first registration and
             * leaves the rest empty (issue #950). */
            chunk_niovs[i] = evpl_iovec_cursor_move(&cursor, chunk_iov, 64,
                                                    request->read.rdma_elements[i].length, 1);

            if (chunk_niovs[i]) {
                request->read.pending_rdma_writes++;
            }

            chunk_iov += chunk_niovs[i];
        }

        /* The chunks hold the data now, so drop the read's own references. */
        evpl_iovecs_release(evpl, iov, niov);

        if (request->read.pending_rdma_writes == 0) {
            chimera_smb_complete_request(request, SMB2_STATUS_SUCCESS);
            return;
        }

        chunk_iov = request->read.chunk_iov;

        for (i = 0; i < request->read.num_rdma_elements; i++) {

            if (chunk_niovs[i] == 0) {
                continue;
            }

            evpl_rdma_write(
                evpl,
                request->compound->conn->bind,
                request->read.rdma_elements[i].token,
                request->read.rdma_elements[i].offset,
                chunk_iov,
                chunk_niovs[i],
                EVPL_RDMA_FLAG_TAKE_REF,
                chimera_smb_rdma_write_callback,
                request);

            chunk_iov += chunk_niovs[i];
        }

        /* SUCCESS is sent from chimera_smb_rdma_write_callback once the final
         * descriptor's RDMA Write completes, not here. */
        return;
    }

    chimera_smb_complete_request(request, SMB2_STATUS_SUCCESS);
} /* chimera_smb_read_send */

/*
 * DCE/RPC over a named pipe (ncacn_np), SMB2 READ leg.
 *
 * Fill a READ from the pipe's pending output (smb_rpc.h): up to the requested
 * length of the current fragment.  A fragment that does not fit is a message
 * the client must keep reading: STATUS_BUFFER_OVERFLOW with the part that fit,
 * as Windows answers a message-mode pipe read.  Returns 0, leaving the request
 * untouched, when there is nothing to read.
 */
static int
chimera_smb_pipe_read_fill(
    struct chimera_smb_request   *request,
    struct chimera_smb_open_file *open_file,
    uint32_t                     *status)
{
    struct evpl *evpl = request->compound->thread->evpl;
    uint32_t     cap, n;
    int          more = 0;

    if (!chimera_smb_rpc_pipe_has_output(open_file->rpc_pipe)) {
        return 0;
    }

    /* A fragment is at most 64KiB (frag_len is 16 bits). */
    cap = request->read.length < 65536 ? request->read.length : 65536;

    if (cap == 0) {
        return 0;
    }

    request->read.niov = evpl_iovec_alloc(evpl, cap, 8, 1, 0, request->read.iov);
    n                  = chimera_smb_rpc_pipe_read(open_file->rpc_pipe,
                                                   request->read.iov[0].data, cap, &more);

    if (n == 0) {
        evpl_iovecs_release(evpl, request->read.iov, request->read.niov);
        request->read.niov = 0;
        return 0;
    }

    request->read.iov[0].length = n;
    request->read.r_length      = n;
    *status                     = more ? SMB2_STATUS_BUFFER_OVERFLOW : SMB2_STATUS_SUCCESS;
    return 1;
} /* chimera_smb_pipe_read_fill */

/*
 * A READ with no output pending is a blocking message-mode pipe read: it does
 * not complete now.  Such reads are made async (STATUS_PENDING) up to a
 * per-connection ceiling; past it they fail with INSUFFICIENT_RESOURCES.  This
 * is the contract smb2.credits.*_ipc_max_async_credits asserts.  A parked read
 * completes when a WRITE produces output (chimera_smb_pipe_read_wake), or when
 * the client cancels it or the connection tears down.
 */
static void
chimera_smb_pipe_read(struct chimera_smb_request *request)
{
    struct chimera_server_smb_thread *thread    = request->compound->thread;
    struct chimera_smb_open_file     *open_file = request->read.open_file;
    uint32_t                          status;

    if (chimera_smb_pipe_read_fill(request, open_file, &status)) {
        chimera_smb_open_file_release(request, open_file);
        chimera_smb_complete_request(request, status);
        return;
    }

    {
        struct chimera_smb_conn          *conn   = request->compound->conn;
        struct chimera_server_smb_shared *shared = thread->shared;

        /* The fid stays open; once parked the request needs nothing from the
         * open until it is woken or cancelled, so drop our handle reference
         * now. */
        chimera_smb_open_file_release(request, open_file);

        if (conn->async_outstanding >=
            (uint32_t) shared->config.smb2_max_async_credits - 1) {
            chimera_smb_complete_request(request,
                                         SMB2_STATUS_INSUFFICIENT_RESOURCES);
            return;
        }

        conn->async_outstanding++;
        request->async.pipe_read = 1;
        chimera_smb_async_interim_begin(request);
    }
} /* chimera_smb_pipe_read */

void
chimera_smb_pipe_read_wake(
    struct chimera_smb_conn      *conn,
    struct chimera_smb_open_file *open_file)
{
    struct chimera_smb_request *parked;
    uint32_t                    status;

    /* Completing a parked request unlinks it, so rescan after each one. */
    for (;;) {
        for (parked = conn->parked_requests; parked;
             parked = parked->async.park_next) {
            if (parked->async.pipe_read &&
                parked->read.file_id.pid == open_file->file_id.pid &&
                parked->read.file_id.vid == open_file->file_id.vid) {
                break;
            }
        }

        if (!parked || !chimera_smb_pipe_read_fill(parked, open_file, &status)) {
            return;
        }

        parked->async.pipe_read = 0;
        if (conn->async_outstanding) {
            conn->async_outstanding--;
        }
        chimera_smb_complete_request(parked, status);
    }
} /* chimera_smb_pipe_read_wake */

void
chimera_smb_read(struct chimera_smb_request *request)
{
    struct chimera_server_smb_thread *thread = request->compound->thread;

    request->read.open_file = chimera_smb_open_file_resolve(request, &request->read.file_id);

    if (unlikely(!request->read.open_file)) {
        chimera_smb_complete_request(request, SMB2_STATUS_FILE_CLOSED);
        return;
    }

    /* Named-pipe FIDs carry no VFS handle; serve RPC reads from the stashed
     * ncacn_np response before any handle-backed file logic. */
    if (request->read.open_file->type == CHIMERA_SMB_OPEN_FILE_TYPE_PIPE) {
        chimera_smb_pipe_read(request);
        return;
    }

    if (request->read.open_file->flags & CHIMERA_SMB_OPEN_FILE_FLAG_DIRECTORY) {
        chimera_smb_open_file_release(request, request->read.open_file);
        chimera_smb_complete_request(request, SMB2_STATUS_INVALID_DEVICE_REQUEST);
        return;
    }

    /* MS-SMB2 3.3.5.12: a READ must be rejected with ACCESS_DENIED when the
     * open was not granted read access.  Test the open's GrantedAccess, not
     * the access it asked for: CREATE has already resolved the generic rights
     * and MAXIMUM_ALLOWED to specific rights, so a MAXIMUM_ALLOWED open whose
     * ACL evaluation excludes reading cannot read.  FILE_EXECUTE also
     * authorizes a read, as on Windows (an executable image is read through
     * an execute-only handle). */
    if (!(request->read.open_file->granted_access &
          (SMB2_FILE_READ_DATA | SMB2_FILE_EXECUTE))) {
        chimera_smb_open_file_release(request, request->read.open_file);
        chimera_smb_complete_request(request, SMB2_STATUS_ACCESS_DENIED);
        return;
    }

    /* MS-SMB2 3.3.5.12: fail with INVALID_PARAMETER when the starting offset
     * is beyond the maximum file size (INT64_MAX), when the last byte to read
     * would extend past it, or when Length exceeds MaxReadSize.  A
     * MinimumCount larger than Length (or than the bytes actually available)
     * is NOT a parameter error: the read proceeds and the callback returns
     * END_OF_FILE when fewer than MinimumCount bytes are read.  Because the
     * first clause bounds offset to INT64_MAX, the offset+length sum cannot
     * overflow uint64.
     *
     * MaxReadSize is this connection's negotiated value, not the largest the
     * server ever advertises: without SMB2_GLOBAL_CAP_LARGE_MTU it is 64 KiB,
     * and the 8 MiB literal this used to compare against accepted reads 128x
     * over the advertised limit. */
    if (request->read.offset > 0x7FFFFFFFFFFFFFFFULL ||
        request->read.offset + request->read.length > 0x7FFFFFFFFFFFFFFFULL ||
        request->read.length >
        chimera_smb_max_rw_size(request->compound->conn)) {
        chimera_smb_open_file_release(request, request->read.open_file);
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
     * The read below would only be dropped, so end the request first. */
    if (chimera_smb_channel_is_rdma(request->read.channel) &&
        chimera_smb_compound_conn_gone(request->compound)) {
        chimera_smb_open_file_release(request, request->read.open_file);
        chimera_smb_complete_request(request, SMB2_STATUS_CONNECTION_DISCONNECTED);
        return;
    }

    /* MS-SMB2 §3.3.5.12: an RDMA channel is only valid when the connection was
     * established over an RDMA transport.  The Channel field is fully
     * client-controlled, so a plain-TCP client can request RDMA_V1 and supply a
     * parseable descriptor list; dispatching that to evpl_rdma_write on a
     * non-RDMA bind would call through a NULL rdma op and crash the thread.
     * Reject before issuing the read. */
    if (chimera_smb_channel_is_rdma(request->read.channel) &&
        !evpl_bind_is_rdma(request->compound->conn->bind)) {
        chimera_smb_open_file_release(request, request->read.open_file);
        chimera_smb_complete_request(request, SMB2_STATUS_INVALID_PARAMETER);
        return;
    }

    /* MS-SMB2 §3.3.5.2.10: a READ is never rejected for a stale ChannelSequence,
     * but it still advances the Open's tracked sequence (the third argument 0
     * marks this as a non-mutating op). */
    chimera_smb_channel_sequence_stale(request->read.open_file,
                                       request->channel_sequence, 0);

    struct chimera_claim_actor io_owner = {
        .owner          = {
            .proto      = CHIMERA_CLAIM_PROTO_SMB2,
            .client_key = request->session_handle->session->client_key,
            .owner_lo   = request->read.open_file->file_id.pid,
            .owner_hi   = request->read.open_file->file_id.vid,
        },
        .op_handle      = request->read.open_file->handle,
    };

    /* Carry the open's grant LeaseKey (when it holds one) so the actor
     * self-exempts against its own (or a coalesced peer's) cache. */
    if (request->read.open_file->grant) {
        memcpy(io_owner.owner.key,
               request->read.open_file->grant->claim.owner.key, 16);
    }

    /* Mandatory byte-range lock enforcement: an exclusive lock held by a
     * different open denies reads of the locked range.  A zero-length read
     * touches no bytes, so it can conflict with no lock and is exempt
     * (MS-SMB2 zerobyteread; the core also exempts zero-length reads before
     * the MAND walk). */
    if (request->read.length != 0 &&
        chimera_vfs_claim_io_denied(
            thread->vfs_thread->vfs->vfs_state,
            request->read.open_file->handle->fh,
            request->read.open_file->handle->fh_len,
            request->read.open_file->handle->fh_hash,
            request->read.offset, request->read.length,
            false, &io_owner)) {
        chimera_smb_open_file_release(request, request->read.open_file);
        chimera_smb_complete_request(request, SMB2_STATUS_FILE_LOCK_CONFLICT);
        return;
    }

    /* Attribute the read to this open's owner so it is mediated against
     * other holders without recalling the client's own oplock/lease. */
    chimera_vfs_read_owned(
        thread->vfs_thread,
        &request->session_handle->session->cred,
        request->read.open_file->handle,
        request->read.offset,
        request->read.length,
        request->read.iov,
        request->read.niov,
        0,
        &io_owner,
        chimera_smb_read_callback,
        request);
} /* chimera_smb_read */


int
chimera_smb_parse_read(
    struct evpl_iovec_cursor   *request_cursor,
    struct chimera_smb_request *request)
{
    uint16_t blob_offset, blob_length;
    uint8_t  padding;
    int      i;

    /* MS-SMB2 3.3.5.12 / 2.2.19: a READ StructureSize that is not exactly 49 is
     * a per-request STATUS_INVALID_PARAMETER -- the truncation check below
     * catches a too-short body but not a wrong-yet-large-enough StructureSize. */
    if (unlikely(request->request_struct_size != SMB2_READ_REQUEST_SIZE)) {
        chimera_smb_error("Received SMB2 READ request with invalid struct size (%u expected %u)",
                          request->request_struct_size, SMB2_READ_REQUEST_SIZE);
        return chimera_smb_parse_reject(request, SMB2_STATUS_INVALID_PARAMETER);
    }

    /* MS-SMB2 §2.2.19: StructureSize(2, already consumed) is followed by
     * Padding(1) then Flags(1).  Read both explicitly — the Length uint32 read
     * below realigns to a 4-byte boundary, so a single byte read here would
     * capture Padding and silently skip the Flags field (which carries
     * SMB2_READFLAG_REQUEST_COMPRESSED). */
    int prc = 0;

    prc |= evpl_iovec_cursor_try_get_uint8(request_cursor, &padding);
    prc |= evpl_iovec_cursor_try_get_uint8(request_cursor, &request->read.flags);
    prc |= evpl_iovec_cursor_try_get_uint32(request_cursor, &request->read.length);
    prc |= evpl_iovec_cursor_try_get_uint64(request_cursor, &request->read.offset);
    prc |= evpl_iovec_cursor_try_get_uint64(request_cursor, &request->read.file_id.pid);
    prc |= evpl_iovec_cursor_try_get_uint64(request_cursor, &request->read.file_id.vid);
    prc |= evpl_iovec_cursor_try_get_uint32(request_cursor, &request->read.minimum);
    prc |= evpl_iovec_cursor_try_get_uint32(request_cursor, &request->read.channel);
    prc |= evpl_iovec_cursor_try_get_uint32(request_cursor, &request->read.remaining);
    prc |= evpl_iovec_cursor_try_get_uint16(request_cursor, &blob_offset);
    prc |= evpl_iovec_cursor_try_get_uint16(request_cursor, &blob_length);

    if (unlikely(prc)) {
        chimera_smb_error("Received SMB2 READ request truncated in fixed body");
        return chimera_smb_parse_reject(request, SMB2_STATUS_INVALID_PARAMETER);
    }

    if (chimera_smb_channel_is_rdma(request->read.channel)) {
        if (unlikely(smb_cursor_seek_to(request_cursor, blob_offset) != 0)) {
            chimera_smb_error("Received SMB2 READ with RDMA channel offset out of range");
            return chimera_smb_parse_reject(request, SMB2_STATUS_INVALID_PARAMETER);
        }

        request->read.num_rdma_elements = blob_length >> 4;

        if (unlikely(request->read.num_rdma_elements > CHIMERA_SMB_MAX_RDMA_ELEMENTS)) {
            chimera_smb_error("Received SMB2 message with too many RDMA elements");
            request->status = SMB2_STATUS_INVALID_PARAMETER;
            return -1;
        }

        for (i = 0; i < request->read.num_rdma_elements; i++) {
            prc |= evpl_iovec_cursor_try_get_uint64(request_cursor, &request->read.rdma_elements[i].offset);
            prc |= evpl_iovec_cursor_try_get_uint32(request_cursor, &request->read.rdma_elements[i].token);
            prc |= evpl_iovec_cursor_try_get_uint32(request_cursor, &request->read.rdma_elements[i].length);
        }

        if (unlikely(prc)) {
            chimera_smb_error("Received SMB2 READ with RDMA descriptor list past message");
            return chimera_smb_parse_reject(request, SMB2_STATUS_INVALID_PARAMETER);
        }
    }

    request->read.niov = 256;

    return 0;
} /* chimera_smb_parse_write */


void
chimera_smb_read_reply(
    struct evpl_iovec_cursor   *reply_cursor,
    struct chimera_smb_request *request)
{
    evpl_iovec_cursor_append_uint16(reply_cursor, SMB2_READ_REPLY_SIZE);

    if (chimera_smb_channel_is_rdma(request->read.channel)) {
        /* The data went by RDMA Write: DataLength is 0, DataRemaining carries
         * the count, and DataOffset still names the empty Buffer field
         * (MS-SMB2 3.3.5.12). */
        evpl_iovec_cursor_append_uint16(reply_cursor, 64 + 16); /* data offset */
        evpl_iovec_cursor_append_uint32(reply_cursor, 0);
        evpl_iovec_cursor_append_uint32(reply_cursor, request->read.r_length); /* remaining */
        /* Reserved2, the last of the 16 fixed bytes.  With data in the reply
         * the pad in front of the data stands in for it; here nothing
         * follows, and Windows refuses a READ response shorter than the
         * fixed body. */
        evpl_iovec_cursor_append_uint32(reply_cursor, 0);
    } else {
        evpl_iovec_cursor_append_uint16(reply_cursor, 64 + 16); /* data offset */
        evpl_iovec_cursor_append_uint32(reply_cursor, request->read.r_length);
        evpl_iovec_cursor_append_uint32(reply_cursor, 0); /* remaining */

        evpl_iovec_cursor_inject(reply_cursor, request->read.iov, request->read.niov, request->read.r_length);
    }
} /* chimera_smb_write_reply */
