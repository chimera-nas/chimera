// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#pragma once

#include "common/export.h"

#include "vfs/vfs_idmap.h"
#include "vfs/sdk/vfs_sid.h"

void
chimera_smb_complete_request(
    struct chimera_smb_request *request,
    unsigned int                status);

/* Give back the buffers parsing `request` took and only its handler would
 * release (a WRITE's data, a SESSION_SETUP's security blob, a TRANSCEIVE
 * IOCTL's input, a SET_INFO FileFullEaInformation buffer), for a request that
 * is answered or dropped without its handler running.  Idempotent: the fields
 * are cleared, so a second call releases nothing. */
void
chimera_smb_request_release_input(
    struct chimera_smb_request *request);

/* chimera_smb_request_release_input for every request of `compound` from
 * index `first` on: for a compound dropped before those requests ran. */
void
chimera_smb_compound_release_payloads(
    struct chimera_smb_compound *compound,
    int                          first);

/* Drop a deferred CREATE's registration on tree->pending_creates (see
 * smb_proc_create.c).  Idempotent; safe on a request that was never registered. */
void
chimera_smb_create_pending_unregister(
    struct chimera_smb_request *request);

/* Tear down a CREATE parked on a share-acquire ticket whose connection is going
 * away (called from the async-interim drain). */
void
chimera_smb_create_abandon_share_park(
    struct chimera_smb_request *request);

int chimera_smb_parse_negotiate(
    struct evpl_iovec_cursor   *request_cursor,
    struct chimera_smb_request *request);

void chimera_smb_negotiate_reply(
    struct evpl_iovec_cursor   *reply_cursor,
    struct chimera_smb_request *request);

/* Phase 0 test hooks. Exposed so tests/phase0_contexts_test.c can drive the
 * negotiate-context and CREATE-context dispatch paths directly without
 * standing up a full SMB compound + connection. Not used outside tests. */
SYMBOL_EXPORT int chimera_smb_parse_one_negotiate_context(
    struct chimera_smb_request *request,
    uint16_t                    type,
    const uint8_t              *data,
    uint16_t                    data_len);

SYMBOL_EXPORT int chimera_smb_parse_create_contexts(
    const uint8_t              *buf,
    uint32_t                    buf_len,
    struct chimera_smb_request *request);

SYMBOL_EXPORT uint32_t chimera_smb_build_create_response_contexts(
    struct chimera_smb_request *request,
    uint8_t                    *ctx_buf,
    uint32_t                    ctx_buf_size);

int chimera_smb_parse_session_setup(
    struct evpl_iovec_cursor   *request_cursor,
    struct chimera_smb_request *request);

void chimera_smb_session_setup_reply(
    struct evpl_iovec_cursor   *reply_cursor,
    struct chimera_smb_request *request);

int chimera_smb_parse_tree_connect(
    struct evpl_iovec_cursor   *request_cursor,
    struct chimera_smb_request *request);

void chimera_smb_tree_connect_reply(
    struct evpl_iovec_cursor   *reply_cursor,
    struct chimera_smb_request *request);

int chimera_smb_parse_create(
    struct evpl_iovec_cursor   *request_cursor,
    struct chimera_smb_request *request);

void chimera_smb_create_reply(
    struct evpl_iovec_cursor   *reply_cursor,
    struct chimera_smb_request *request);

void chimera_smb_create_emit_symlink_error(
    struct evpl_iovec_cursor   *cursor,
    struct chimera_smb_request *request);

int chimera_smb_parse_close(
    struct evpl_iovec_cursor   *request_cursor,
    struct chimera_smb_request *request);

void chimera_smb_close_reply(
    struct evpl_iovec_cursor   *reply_cursor,
    struct chimera_smb_request *request);

int chimera_smb_parse_write(
    struct evpl_iovec_cursor   *request_cursor,
    struct chimera_smb_request *request);

void chimera_smb_write_reply(
    struct evpl_iovec_cursor   *reply_cursor,
    struct chimera_smb_request *request);

int chimera_smb_parse_read(
    struct evpl_iovec_cursor   *request_cursor,
    struct chimera_smb_request *request);

void chimera_smb_read_reply(
    struct evpl_iovec_cursor   *reply_cursor,
    struct chimera_smb_request *request);

int chimera_smb_parse_flush(
    struct evpl_iovec_cursor   *request_cursor,
    struct chimera_smb_request *request);

void chimera_smb_flush_reply(
    struct evpl_iovec_cursor   *reply_cursor,
    struct chimera_smb_request *request);

int chimera_smb_parse_ioctl(
    struct evpl_iovec_cursor   *request_cursor,
    struct chimera_smb_request *request);

SYMBOL_EXPORT void chimera_smb_ioctl_reply(
    struct evpl_iovec_cursor   *reply_cursor,
    struct chimera_smb_request *request);

int chimera_smb_parse_query_info(
    struct evpl_iovec_cursor   *request_cursor,
    struct chimera_smb_request *request);

int chimera_smb_parse_query_directory(
    struct evpl_iovec_cursor   *request_cursor,
    struct chimera_smb_request *request);

void chimera_smb_query_info_reply(
    struct evpl_iovec_cursor   *reply_cursor,
    struct chimera_smb_request *request);

void chimera_smb_query_directory_reply(
    struct evpl_iovec_cursor   *reply_cursor,
    struct chimera_smb_request *request);

int chimera_smb_parse_set_info(
    struct evpl_iovec_cursor   *request_cursor,
    struct chimera_smb_request *request);

void chimera_smb_set_info_reply(
    struct evpl_iovec_cursor   *reply_cursor,
    struct chimera_smb_request *request);

int chimera_smb_parse_tree_disconnect(
    struct evpl_iovec_cursor   *request_cursor,
    struct chimera_smb_request *request);

void chimera_smb_tree_disconnect_reply(
    struct evpl_iovec_cursor   *reply_cursor,
    struct chimera_smb_request *request);

int chimera_smb_parse_logoff(
    struct evpl_iovec_cursor   *request_cursor,
    struct chimera_smb_request *request);

void chimera_smb_logoff_reply(
    struct evpl_iovec_cursor   *reply_cursor,
    struct chimera_smb_request *request);

void chimera_smb_negotiate(
    struct chimera_smb_request *request);

void chimera_smb_session_setup(
    struct chimera_smb_request *request);

void chimera_smb_logoff(
    struct chimera_smb_request *request);

/* Admission decision for a TREE_CONNECT: SMB2_STATUS_SUCCESS or
 * SMB2_STATUS_ACCESS_DENIED.  `share` is NULL for IPC$.  The single point
 * for TREE_CONNECT where who may connect to which share is decided (MS-SMB2
 * 3.3.5.7); a CREATE by a session that turned anonymous after connecting is
 * checked again in chimera_smb_compound_advance. */
uint32_t chimera_smb_tree_connect_admit(
    const struct chimera_smb_session *session,
    const struct chimera_smb_share   *share);

void chimera_smb_tree_connect(
    struct chimera_smb_request *request);

void chimera_smb_tree_disconnect(
    struct chimera_smb_request *request);

void chimera_smb_create(
    struct chimera_smb_request *request);

void chimera_smb_close(
    struct chimera_smb_request *request);

void chimera_smb_write(
    struct chimera_smb_request *request);

void chimera_smb_read(
    struct chimera_smb_request *request);

/* Complete READs parked on named pipe open_file now that it has output. */
void chimera_smb_pipe_read_wake(
    struct chimera_smb_conn      *conn,
    struct chimera_smb_open_file *open_file);

void chimera_smb_flush(
    struct chimera_smb_request *request);

void chimera_smb_ioctl(
    struct chimera_smb_request *request);

void chimera_smb_query_info(
    struct chimera_smb_request *request);

void chimera_smb_query_directory(
    struct chimera_smb_request *request);

void chimera_smb_set_info(
    struct chimera_smb_request *request);

/* Apply a client FILE_FULL_EA_INFORMATION buffer to an open object's xattrs,
 * one EA at a time (shared by SetInfo and CREATE ExtA).  The caller owns ea_buf
 * for the duration; `done` is invoked with the resulting NTSTATUS. */
void chimera_smb_ea_apply(
    struct chimera_server_smb_thread *thread,
    const struct chimera_vfs_cred    *cred,
    struct chimera_vfs_open_handle   *handle,
    const uint8_t                    *ea_buf,
    uint32_t                          ea_buf_len,
    void (                           *done )(
        uint32_t status,
        void    *arg),
    void                             *arg);

void chimera_smb_set_security(
    struct chimera_smb_request *request);

void chimera_smb_query_security(
    struct chimera_smb_request *request);

void chimera_smb_query_security_reply(
    struct evpl_iovec_cursor   *reply_cursor,
    struct chimera_smb_request *request);

void chimera_smb_parse_sd_to_attrs(
    const uint8_t            *sd_buf,
    uint32_t                  sd_len,
    struct chimera_vfs_attrs *attrs);

/* SECURITY_INFORMATION bits (MS-DTYP 2.4.7): the AdditionalInformation of a
 * security QUERY_INFO / SET_INFO names the descriptor components the client is
 * reading or replacing.  Everything else in the descriptor it sends is context
 * the server MUST leave alone (MS-FSA 2.1.5.17 "Server Requests Setting of
 * Security Information"). */
#define SMB_OWNER_SECURITY_INFORMATION               0x00000001
#define SMB_GROUP_SECURITY_INFORMATION               0x00000002
#define SMB_DACL_SECURITY_INFORMATION                0x00000004
#define SMB_SACL_SECURITY_INFORMATION                0x00000008
#define SMB_LABEL_SECURITY_INFORMATION               0x00000010
#define SMB_ATTRIBUTE_SECURITY_INFORMATION           0x00000020
#define SMB_SCOPE_SECURITY_INFORMATION               0x00000040
#define SMB_PROCESS_TRUST_LABEL_SECURITY_INFORMATION 0x00000080
#define SMB_ACCESS_FILTER_SECURITY_INFORMATION       0x00000100
#define SMB_BACKUP_SECURITY_INFORMATION              0x00010000

/* The components chimera's model stores: what a whole-descriptor decode (the
 * create-time SecD context) selects. */
#define SMB_SD_ALL_SECURITY_INFORMATION \
        (SMB_OWNER_SECURITY_INFORMATION | SMB_GROUP_SECURITY_INFORMATION | \
         SMB_DACL_SECURITY_INFORMATION)

/* Collects real (non-algorithmic) SID strings a decode pass could not resolve,
* so the SET_SECURITY handler can resolve them off the event loop and retry. */
#define SMB_MAX_UNRES_SIDS                           16
struct smb_unres_sids {
    char sids[SMB_MAX_UNRES_SIDS][CHIMERA_IDMAP_SID_MAX];
    int  count;
};

struct chimera_vfs;

/*
 * Decode a self-relative security descriptor into owner/group ids (and their
 * native-SID companions, written into *owner_sid_out / *group_sid_out when
 * non-NULL and the SID resolved through the identity authority), a POSIX mode
 * from the modefromsid ACE, and a canonical DACL of at most `acl_max_aces`.
 * With `unres` non-NULL (the first SET_SECURITY pass) a real SID that is not
 * yet cached is recorded there and its ACE skipped; with `unres` NULL (the
 * final pass, or the create-time path) it is kept as an opaque
 * CHIMERA_PRINCIPAL_SID.  `sec_info` is the SECURITY_INFORMATION mask naming
 * the components to decode: only the owner (OWNER), the group (GROUP) and the
 * DACL including its modefromsid mode ACE (DACL) sections it selects are read;
 * the rest of the descriptor is ignored and leaves attrs untouched.  Returns 0
 * on success.  Exported for the SMB unit tests.
 */
SYMBOL_EXPORT int chimera_smb_sd_to_acl(
    const uint8_t            *sd_buf,
    uint32_t                  sd_len,
    uint32_t                  sec_info,
    struct chimera_vfs_attrs *attrs,
    struct chimera_acl       *acl,
    unsigned                  acl_max_aces,
    struct chimera_vfs       *vfs,
    struct smb_unres_sids    *unres,
    struct chimera_sid       *owner_sid_out,
    struct chimera_sid       *group_sid_out,
    int                       canonicalize_inherited);

/*
 * Build a self-relative security descriptor from owner/group ids, their
 * optional native-SID companions, and a canonical ACL into `out` (capacity
 * `cap`).  A stored native SID (owner_sid / group_sid / an ACE principal's
 * sid) is emitted verbatim; otherwise the identity cache is consulted and the
 * algorithmic modefromsid SID is the last resort.  Returns the SD length, or
 * -1 if it does not fit.  Exported for the SMB unit tests.
 */
SYMBOL_EXPORT int chimera_smb_acl_to_sd(
    uint32_t                  uid,
    uint32_t                  gid,
    uint32_t                  mode,
    const struct chimera_acl *acl,
    const struct chimera_sid *owner_sid,
    const struct chimera_sid *group_sid,
    int                       has_owner,
    int                       has_group,
    int                       has_dacl,
    uint8_t                  *out,
    uint32_t                  cap,
    struct chimera_vfs       *vfs);

/*
 * The ACL the SMB server presents and evaluates for `attr`: its mode-derived
 * entries (chimera_ace_is_from_mode) in Windows terms, r, w and x as
 * FILE_GENERIC_READ, FILE_GENERIC_WRITE and FILE_GENERIC_EXECUTE; any other
 * entry as it is.  With `from_mode`, an object with no ACL gets one derived from
 * its mode, in Windows terms; without, it stays NULL.  A returned copy lives in
 * a per-thread buffer, valid until the next call on the thread.
 */
SYMBOL_EXPORT const struct chimera_acl *
chimera_smb_acl_view(
    const struct chimera_vfs_attrs *attr,
    int                             from_mode);

/*
 * chimera_vfs_access_check() against chimera_smb_acl_view(attr, 1): the access
 * the SMB server grants `cred` on the object.
 */
SYMBOL_EXPORT uint32_t
chimera_smb_access_check(
    const struct chimera_vfs_attrs *attr,
    const struct chimera_vfs_cred  *cred,
    uint32_t                        requested);

/*
 * Decode a self-relative security descriptor into owner/group/mode AND a full
 * canonical DACL.  The decoded ACL is written into `acl_buf` (capacity
 * `acl_buf_len` bytes) and, when non-empty, attrs->va_acl is pointed at it with
 * the ATTR_ACL set-mask bit raised.  `vfs` (may be NULL) is the identity
 * authority used to map real SIDs that are already cached; a real SID that is
 * not cached is kept as an opaque CHIMERA_PRINCIPAL_SID (no async resolution
 * here -- this is the create-time path).
 */
SYMBOL_EXPORT void chimera_smb_parse_sd_to_acl(
    const uint8_t            *sd_buf,
    uint32_t                  sd_len,
    struct chimera_vfs_attrs *attrs,
    void                     *acl_buf,
    uint32_t                  acl_buf_len,
    struct chimera_vfs       *vfs,
    int                       canonicalize_inherited);

int chimera_smb_parse_echo(
    struct evpl_iovec_cursor   *request_cursor,
    struct chimera_smb_request *request);

void chimera_smb_echo_reply(
    struct evpl_iovec_cursor   *reply_cursor,
    struct chimera_smb_request *request);

void chimera_smb_echo(
    struct chimera_smb_request *request);

void chimera_smb_ioctl_set_reparse(
    struct chimera_smb_request *request);

void chimera_smb_ioctl_get_reparse(
    struct chimera_smb_request *request);
void chimera_smb_ioctl_delete_reparse(
    struct chimera_smb_request *request);
void chimera_smb_ioctl_object_id(
    struct chimera_smb_request *request);

void chimera_smb_ioctl_get_retrieval_pointers(
    struct chimera_smb_request *request);

void chimera_smb_ioctl_set_sparse(
    struct chimera_smb_request *request);

void chimera_smb_ioctl_set_zero_data(
    struct chimera_smb_request *request);

void chimera_smb_ioctl_query_allocated_ranges(
    struct chimera_smb_request *request);

void chimera_smb_ioctl_request_resume_key(
    struct chimera_smb_request *request);

void chimera_smb_ioctl_copychunk(
    struct chimera_smb_request *request);

void chimera_smb_ioctl_duplicate_extents(
    struct chimera_smb_request *request);

void chimera_smb_ioctl_offload_read(
    struct chimera_smb_request *request);

void chimera_smb_ioctl_offload_write(
    struct chimera_smb_request *request);

int chimera_smb_parse_change_notify(
    struct evpl_iovec_cursor   *request_cursor,
    struct chimera_smb_request *request);

void chimera_smb_change_notify(
    struct chimera_smb_request *request);

void chimera_smb_change_notify_reply(
    struct evpl_iovec_cursor   *reply_cursor,
    struct chimera_smb_request *request);

int chimera_smb_parse_cancel(
    struct evpl_iovec_cursor   *request_cursor,
    struct chimera_smb_request *request);

void chimera_smb_cancel(
    struct chimera_smb_request *request);

int chimera_smb_parse_lock(
    struct evpl_iovec_cursor   *request_cursor,
    struct chimera_smb_request *request);

void chimera_smb_lock(
    struct chimera_smb_request *request);

void chimera_smb_lock_reply(
    struct evpl_iovec_cursor   *reply_cursor,
    struct chimera_smb_request *request);

/* Complete a parked blocking byte-range LOCK on its owning thread with `status`
 * (the stashed grant result, SMB2_STATUS_CANCELLED, or
 * SMB2_STATUS_RANGE_NOT_LOCKED).  Cancels the VFS ticket bookkeeping, installs or
 * tears down the entry, drops the open_file reference the park held, and replies. */
SYMBOL_EXPORT void chimera_smb_lock_park_finish(
    struct chimera_smb_request *request,
    uint32_t                    status);

/* Abort a blocking LOCK parked on `open_file` (handle close, tree disconnect,
 * logoff, or connection teardown): cancel its VFS acquire and complete it with
 * SMB2_STATUS_RANGE_NOT_LOCKED.  No-op when no lock is parked.  Must run on the
 * open's owning thread.  Returns the aborted request (whose open_file reference
 * the caller's completion drops), or NULL. */
SYMBOL_EXPORT struct chimera_smb_request *
chimera_smb_lock_abort_parked(
    struct chimera_server_smb_thread *thread,
    struct chimera_smb_open_file     *open_file);

/* Drain (release + free) every byte-range lock entry held by `open_file`.
 * Called at close before the underlying VFS handle is released. */
SYMBOL_EXPORT void chimera_smb_open_file_drain_locks(
    struct chimera_server_smb_thread *thread,
    struct chimera_smb_open_file     *open_file);

/* The same, but a delete owed on a file whose last SMB open this was is
 * reported in *owed (record == NULL when there is none) and left to the
 * caller, where chimera_smb_open_file_drain_locks removes the name itself. */
SYMBOL_EXPORT void chimera_smb_open_file_drain_locks_owed(
    struct chimera_server_smb_thread *thread,
    struct chimera_smb_open_file     *open_file,
    struct chimera_smb_owed_delete   *owed);

/* The same without waking waiters, for final shutdown (no live connection
 * is left to answer one).  A delete owed is dropped. */
SYMBOL_EXPORT void chimera_smb_open_file_drain_locks_nopump(
    struct chimera_server_smb_thread *thread,
    struct chimera_smb_open_file     *open_file);

/* break_cb wired onto SMB cache claims at CREATE time.  Sends an
 * OPLOCK_BREAK Notification on the conn the open was created on, or
 * forcibly revokes if the conn is gone. */
SYMBOL_EXPORT void chimera_smb_lease_break_cb(
    struct chimera_vfs_claim *claim,
    uint8_t                   needed_mode,
    void                     *private_data);

/* Recall every OTHER holder's HANDLE cache on the file backing `open_file`
 * because of a pending namespace mutation (delete-on-close / unlink / rename):
 * an RqLs lease's RH is broken to R, and the operating client's own lease is
 * spared.  Called from the set-info delete-on-close and the close-time remove
 * paths (smb2.lease.unlink). */
void chimera_smb_break_caching_for_namespace(
    struct chimera_smb_request   *request,
    struct chimera_smb_open_file *open_file);

void chimera_smb_lease_break_thread_init(
    struct chimera_server_smb_thread *thread);

/* Send all lease-break notifications queued for this thread's connections.
 * Called from the request reply path so op-triggered breaks follow the reply. */
SYMBOL_EXPORT void chimera_smb_lease_break_flush(
    struct chimera_server_smb_thread *thread);

void chimera_smb_lease_break_thread_destroy(
    struct chimera_server_smb_thread *thread);

SYMBOL_EXPORT int chimera_smb_parse_oplock_break(
    struct evpl_iovec_cursor   *request_cursor,
    struct chimera_smb_request *request);

SYMBOL_EXPORT void chimera_smb_oplock_break(
    struct chimera_smb_request *request);

/* Resume CREATEs parked whose triggered lease break has now settled.  Called
 * from the OPLOCK_BREAK ack handler after the lease is acked: sweeps the ack's
 * own connection, then broadcasts a resume doorbell to peer threads (a CREATE
 * that triggered the break can be parked on another connection/thread). */
void chimera_smb_create_resume_parked(
    struct chimera_smb_request *ack_request);

/* Ring every peer SMB thread's resume doorbell so each re-scans its own
 * connections for parked CREATEs the just-settled lease break unblocked. */
void chimera_smb_create_resume_parked_broadcast(
    struct chimera_server_smb_thread *origin);

/* Resume doorbell handler (runs on its owning thread). */
SYMBOL_EXPORT void chimera_smb_create_resume_doorbell_callback(
    struct evpl          *evpl,
    struct evpl_doorbell *doorbell);

SYMBOL_EXPORT void chimera_smb_oplock_break_reply(
    struct evpl_iovec_cursor   *reply_cursor,
    struct chimera_smb_request *request);
