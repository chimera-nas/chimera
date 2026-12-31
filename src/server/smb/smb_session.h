// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#pragma once

#include <stdint.h>
#include <string.h>
#include <stdbool.h>
#include <stdatomic.h>
#include "common/thread.h"
#include <uthash.h>

#include "vfs/vfs.h"
#include "vfs/sdk/vfs_cred.h"
#include "vfs/sdk/vfs_sid.h"
#include "vfs/vfs_claim.h"
#include "smb_common/smb2.h"

struct chimera_smb_share;
struct chimera_smb_conn;

struct chimera_smb_file_id {
    uint64_t pid;
    uint64_t vid;
};

#define CHIMERA_SMB_OPEN_FILE_FLAG_DIRECTORY       0x00000001
#define CHIMERA_SMB_OPEN_FILE_FLAG_DELETE_ON_CLOSE 0x00000002
#define CHIMERA_SMB_OPEN_FILE_CLOSED               0x00000004
/* Open survived its owning connection's teardown and is parked in the shared
 * durable-handle table awaiting reconnect or expiry.  While set, the open is
 * not present in any tree's open_files[] hash and is owned solely by the
 * durable table (refcnt == 1). Cleared when a reconnect re-homes it. */
#define CHIMERA_SMB_OPEN_FILE_PARKED               0x00000008
/* A persistent-handle record for this open was written to the share's backend
 * (atomically with the open).  On final close the record must be deleted from
 * that backend so a restart doesn't resurrect a closed handle. */
#define CHIMERA_SMB_OPEN_FILE_PERSISTED            0x00000010
/* The client explicitly set the LastWriteTime on this handle (a real value, not
 * an omit/freeze sentinel).  Per MS-FSA, the handle has "taken control" of the
 * write time: subsequent implicit updates from this handle (data writes,
 * EndOfFile/Allocation sets) must not advance it for the life of the open. */
#define CHIMERA_SMB_OPEN_FILE_WRITE_TIME_STICKY    0x00000020
/* This open targets a named stream (SMB ADS).  open_file->handle is the VFS
 * stream handle; stream_name + base_fh identify the stream for enumeration and
 * delete-on-close (which removes only the stream, not the base file). */
#define CHIMERA_SMB_OPEN_FILE_FLAG_STREAM          0x00000040
/* While this open sat disconnected (parked durable), its write-caching
 * oplock/lease was forcibly revoked to admit a conflicting open: the
 * disconnected handle has yielded (MS-SMB2 3.3.4.6/3.3.4.7 close a
 * disconnected open whose batch oplock / write-caching lease breaks).  Had the
 * conflicting open found it already parked it would have been purged outright
 * (chimera_smb_create_purge_parked_writers); when the revoke wins that race
 * instead, this flag makes a later durable reconnect fail with
 * OBJECT_NAME_NOT_FOUND and leaves the carcass to the grace-timer sweep. */
#define CHIMERA_SMB_OPEN_FILE_YIELDED              0x00000080
/* This durable open is still eligible to be returned by a DH2Q create_guid
 * replay (MS-SMB2 3.3.5.9.10 Open.IsReplayEligible).  Set when the durable open
 * is granted or reclaimed; cleared the first time a non-replay request operates
 * on the handle.  Once cleared, a replayed create that matches the live open is
 * "ignored" and handled as a normal open (reports EXISTED, not the original
 * CREATED): smb2.replay.replay-twice-durable. */
#define CHIMERA_SMB_OPEN_FILE_REPLAY_ELIGIBLE      0x00000100
/* This open's CREATE is still in flight: it parked waiting for a conflicting
 * holder to acknowledge a lease/oplock break (MS-SMB2 3.3.5.9 pending open).
 * The handle is already in the tree (so its durable create_guid is visible) but
 * the open has not completed.  A replayed durable create whose create_guid
 * matches a still-pending open is answered from the pending open rather than
 * parking a second time and timing out: STATUS_FILE_NOT_AVAILABLE by default,
 * STATUS_ACCESS_DENIED under the Windows profile
 * (server.protocols.smb.replay_pending_windows -- MS-SMB2 3.3.5.9 /
 * 3.3.5.9.10 do not cover a create that has not completed, so the two
 * implementations diverge).  Covers both halves of
 * smb2.replay.dhv2-pending{1,2,3}{l,n,o}-vs-{lease,oplock}-{sane,windows}.
 * Cleared on resume / break-deadline.  A create deferred BEFORE it is hashed
 * (share conflict) is not covered here -- see tree->pending_creates. */
#define CHIMERA_SMB_OPEN_FILE_CREATE_PENDING       0x00000200
/* The file's data was modified through this open (a write occurred).  A write
 * does NOT immediately break the parent directory lease -- the file's size/mtime
 * become visible in the directory only at close -- so the parent dir-lease
 * content break is deferred to this open's close (MS-SMB2; dirlease.v2_request
 * "write ... only the close ... break the directory lease"). */
#define CHIMERA_SMB_OPEN_FILE_FLAG_MODIFIED        0x00000400
/* A CREATE_PENDING open whose originating connection disconnected while it was
 * still parked on a break ack: chimera_smb_async_interim_drain dropped the parked
 * request without a resume, so the open's CREATE can never complete.  It is left
 * hashed + CREATE_PENDING so a replayed durable create with this create_guid still
 * gets the pending answer -- until the break it waited on settles (the holder
 * closed/acked), at which point chimera_smb_create_guid_replay lazy-evicts the
 * resolved zombie and a replay falls through to a fresh open
 * (smb2.replay.dhv2-pending2*-vs-{lease,oplock}-{sane,windows}). */
#define CHIMERA_SMB_OPEN_FILE_PENDING_ORPHANED     0x00000800
/* A write through this handle has already marked the file ARCHIVE (MS-FSA
 * 2.1.4.17 "Algorithm for Noting That a File Modification Time is Updated":
 * modifying a data file sets FILE_ATTRIBUTE_ARCHIVE), so its later writes need
 * not ask the backend for the DOS attributes again. */
#define CHIMERA_SMB_OPEN_FILE_ARCHIVE_NOTED        0x00001000
/* The client explicitly set the LastAccessTime on this handle; reads through
 * it must not advance it (MS-FSA Open.UserSetAccessTime).  The value set is
 * kept in sticky_atime and put back after a read the backend stamped. */
#define CHIMERA_SMB_OPEN_FILE_ACCESS_TIME_STICKY   0x00002000
/* An EndOfFile set through this handle truncated the file and left its old
 * allocation reserved; the close releases it (NTFS frees truncated clusters at
 * cleanup). */
#define CHIMERA_SMB_OPEN_FILE_TRUNCATED            0x00004000
/* Opened with FILE_OPEN_FOR_BACKUP_INTENT: the open may set and delete object
 * IDs (MS-FSA Open.HasRestoreAccess). */
#define CHIMERA_SMB_OPEN_FILE_BACKUP_INTENT        0x00008000
/* The delete this open set has POSIX semantics (FileDispositionInformationEx
 * with FILE_DISPOSITION_POSIX_SEMANTICS, MS-FSCC 2.4.12): the name is removed
 * when THIS open closes, whatever else holds the file, where an ordinary
 * delete waits for the file's last open. */
#define CHIMERA_SMB_OPEN_FILE_FLAG_POSIX_DELETE    0x00010000
/* The client took control of the ChangeTime on this handle: it set a value, or
 * passed -1 (MS-FSA Open.UserSetChangeTime).  Until the client passes -2, the
 * handle's FileBasicInformation, EndOfFile and Allocation sets and its writes
 * no longer move the ChangeTime.  Its other changes (extended attributes,
 * security descriptor, rename, link, FSCTLs) still do. */
#define CHIMERA_SMB_OPEN_FILE_CHANGE_TIME_STICKY   0x00020000

/* When this open was made the file had other names, or its backend reported no
 * link count, and it did not itself grant DELETE.  So a DELETE this open was
 * granted comes from the parent directory alone: it is for the name that was
 * opened, and does not extend to the file's streams
 * (chimera_smb_create_note_name_delete).  Names added or removed later do not
 * change it. */
#define CHIMERA_SMB_OPEN_FILE_FLAG_NAME_DELETE     0x00040000

/* Bits identifying which CREATE contexts a client supplied on the open. Mirrored
 * from request->create.ctx_present_mask into the open file so later phases
 * (lease break, durable reconnect) can tell which contracts the client expects. */
#define CHIMERA_SMB_CREATE_CTX_SECD                (1u << 0)
#define CHIMERA_SMB_CREATE_CTX_EXTA                (1u << 1)
#define CHIMERA_SMB_CREATE_CTX_DHNQ                (1u << 2)
#define CHIMERA_SMB_CREATE_CTX_DHNC                (1u << 3)
#define CHIMERA_SMB_CREATE_CTX_DH2Q                (1u << 4)
#define CHIMERA_SMB_CREATE_CTX_DH2C                (1u << 5)
#define CHIMERA_SMB_CREATE_CTX_RQLS                (1u << 6)
#define CHIMERA_SMB_CREATE_CTX_RQLS_V2             (1u << 7)
#define CHIMERA_SMB_CREATE_CTX_MXAC                (1u << 8)
#define CHIMERA_SMB_CREATE_CTX_TWRP                (1u << 9)
#define CHIMERA_SMB_CREATE_CTX_QFID                (1u << 10)
#define CHIMERA_SMB_CREATE_CTX_ALSI                (1u << 11)
/* App-instance contexts (SMB2_CREATE_APP_INSTANCE_ID / *_VERSION) use 16-byte
 * GUID names, matched in a dedicated name_len==16 branch of the context parser.
 * CTX_APP marks that an AppInstanceId was supplied (drives the version-gated
 * force-close in MS-SMB2 3.3.5.9.7); CTX_APP_VERSION marks that an
 * AppInstanceVersion (3.3.5.9.16) accompanied it. */
#define CHIMERA_SMB_CREATE_CTX_APP                 (1u << 12)
#define CHIMERA_SMB_CREATE_CTX_APP_VERSION         (1u << 13)

/* Bits for chimera_smb_open_file.durable_flags */
#define CHIMERA_SMB_DURABLE_V1                     (1u << 0)
#define CHIMERA_SMB_DURABLE_V2                     (1u << 1)
#define CHIMERA_SMB_DURABLE_PERSISTENT             (1u << 2)

enum chimera_smb_open_file_type {
    CHIMERA_SMB_OPEN_FILE_TYPE_FILE,
    CHIMERA_SMB_OPEN_FILE_TYPE_PIPE,
};

enum chimera_smb_pipe_magic {
    CHIMERA_SMB_OPEN_FILE_LSA_RPC,
    CHIMERA_SMB_OPEN_FILE_SRV_RPC,
    CHIMERA_SMB_OPEN_FILE_SAMR_RPC,
    CHIMERA_SMB_OPEN_FILE_WKSSVC_RPC,
};

struct chimera_smb_request;

typedef int (*chimera_smb_pipe_transceive_t)(
    struct chimera_smb_request *request,
    struct evpl_iovec          *input_iov,
    int                         input_niov,
    struct evpl_iovec          *output_iov);

/* The most DCE/RPC presentation contexts one pipe holds.  A client holds one
 * or two: Windows binds LSA (one of the three contexts it offers is accepted)
 * and adds DSSETUP by an alter-context, so this is ample; a context past it is
 * refused. */
#define CHIMERA_SMB_RPC_MAX_CONTEXTS 8

/* The presentation contexts the binds on a pipe accepted (DCE C706 12.6.3.1):
 * each names the client's p_cont_id and the interface, by its index in the
 * table the pipe's transceive passes to dce_rpc(), that the context selected.
 * A request is dispatched by its p_cont_id, so one pipe can serve more than
 * one interface (lsarpc serves LSA and DSSETUP). */
struct chimera_smb_rpc_assoc {
    uint32_t ncontexts;
    struct {
        uint16_t p_cont_id;
        uint16_t iface;
    }        contexts[CHIMERA_SMB_RPC_MAX_CONTEXTS];
};

/* How a transport finishes a pipe call (smb_pipe.h): status is the
 * transceive's, 0 on success. */
typedef void (*chimera_smb_pipe_done_t)(
    struct chimera_smb_request *request,
    int                         status);

struct chimera_smb_notify_state;
struct chimera_smb_lock_entry;

struct chimera_smb_open_file {
    enum chimera_smb_open_file_type  type;
    enum chimera_smb_pipe_magic      pipe_magic;
    chimera_smb_pipe_transceive_t    pipe_transceive;
    /* DCE/RPC-over-named-pipe (ncacn_np) transport via SMB2 WRITE/READ: a WRITE
     * runs the request PDU through pipe_transceive and stashes the response PDU
     * here for one or more following READs to drain.  NULL when no response is
     * pending.  (The IOCTL FSCTL_PIPE_TRANSCEIVE transport does not use this.) */
    uint8_t                         *rpc_resp;
    uint32_t                         rpc_resp_len;
    uint32_t                         rpc_resp_off;
    /* The presentation contexts this pipe's binds and alter-contexts
     * accepted; empty until the first bind, and reset when the open is freed
     * (the pool is reused without zeroing). */
    struct chimera_smb_rpc_assoc     rpc_assoc;
    struct UT_hash_handle            hh;
    struct chimera_smb_file_id       file_id;
    struct chimera_vfs_open_handle  *handle;
    uint32_t                         desired_access;
    /* Access mask granted on this handle (FileAccessInformation), resolved at
     * open by chimera_smb_create_granted_access: the specific rights asked
     * for, generic rights expanded; for MAXIMUM_ALLOWED those plus the ACL
     * evaluation (full access for the open that created the file), trimmed
     * for a FILE_ATTRIBUTE_READONLY file or a read-only backend handle, so it
     * can be smaller than the maximal set.  WRITE and the other
     * per-operation access gates test it. */
    uint32_t                         granted_access;
    /* The caller's full effective rights against the object's ACL, regardless
     * of what was requested -- reported in the MxAc create-context response. */
    uint32_t                         maximal_access;
    uint32_t                         share_access;
    uint32_t                         name_len;
    uint32_t                         flags;
    /* Counts the SET_INFOs that took a deletion mark off this open: one that
     * sets a mark waits for its checks, and a later clear cancels it. */
    uint32_t                         disposition_clears;
    uint64_t                         position;
    /* Open.NextEaEntry (MS-FSA 2.1.5.12.12 FileFullEaInformation): the user.*
     * EA index, 0-based, a FileFullEaInformation scan without SL_RESTART_SCAN
     * resumes from. */
    uint32_t                         next_ea_index;
    /* The LastAccessTime last set explicitly through this handle (valid while
     * CHIMERA_SMB_OPEN_FILE_ACCESS_TIME_STICKY is set). */
    struct timespec                  sticky_atime;
    uint32_t                         parent_fh_len;
    uint32_t                         refcnt;
    /* MS-SMB2 §3.3.5.2.10 channel-sequence tracking.  channel_sequence holds
     * the highest ChannelSequence observed on this Open; a mutating op
     * (WRITE/SET_INFO/IOCTL) carrying a stale sequence -- behind by
     * [0x8000..0xFFFF] mod 0x10000 -- is rejected with FILE_NOT_AVAILABLE.
     * READ never rejects but advances the value.  _valid gates the first op. */
    uint16_t                         channel_sequence;
    uint8_t                          channel_sequence_valid;
    /* The CREATE Action reported when this handle was first opened
     * (CREATED/OPENED/...); replayed verbatim on a DH2Q create_guid replay. */
    uint32_t                         create_action;
    /* Phase-0 plumbing: fields populated by later phases. Zeroed on alloc. */
    uint32_t                         ctx_present_mask;
    uint8_t                          oplock_level;
    /* Set when an outstanding legacy oplock break to this handle expects an
     * acknowledgment (it broke an exclusive/batch oplock).  A break from
     * LEVEL_II to NONE is NOT acknowledged; a client ack for one is a protocol
     * error (MS-SMB2 -> NT_STATUS_INVALID_OPLOCK_PROTOCOL). */
    uint8_t                          oplock_break_ack_required;
    uint8_t                          lease_state;
    uint16_t                         lease_epoch;
    uint32_t                         lease_flags;
    uint32_t                         durable_flags;
    uint64_t                         durable_timeout_ms;
    /* FSCTL_LMR_REQUEST_RESILIENCY (MS-SMB2 2.2.31.3 / 3.3.5.15.9): set once a
     * client has been granted handle resiliency on this open.  resilient_timeout_ms
     * is the (server-capped) duration the open survives a network disconnect for
     * reclaim-by-reconnect. */
    bool                             resilient;
    uint64_t                         resilient_timeout_ms;
    uint8_t                          lease_key[16];
    uint8_t                          parent_lease_key[16];
    uint8_t                          create_guid[16];
    /* The ClientGuid of the connection that created this open.  Retained so a
     * conflicting CREATE can compare clients even after this open is parked (its
     * create_conn is cleared at disconnect) -- e.g. the AppInstanceId same-client
     * rule must not failover-displace a parked persistent handle of its own
     * client (pike appinstanceid test_appinstanceid_reconnect_same_clientguid). */
    uint8_t                          client_guid[16];
    /* SMB2_CREATE_APP_INSTANCE_ID / *_VERSION (MS-SMB2 2.2.13.2.13/14).
     * Recorded when the open carried an AppInstanceId so a later CREATE on a
     * different connection can match it and apply the version-gated
     * force-close rule (3.3.5.9.7 / 3.3.5.9.16). */
    uint8_t                          app_instance_id[16];
    uint64_t                         app_version_high;
    uint64_t                         app_version_low;
    uint8_t                          app_version_present;
    struct chimera_smb_open_file    *next;
    struct chimera_smb_notify_state *notify_state;
    /* Byte-range locks (SMB2_LOCK) held against this open.  Allocated
     * and linked on each granted lock op; freed on UNLOCK or on close. */
    struct chimera_smb_lock_entry   *lock_entries;
    /* A blocking byte-range LOCK (MS-SMB2 3.3.5.14) parked on this open waiting
     * for a conflicting range to release.  NULL when no lock is pending.  The
     * parked request holds an open_file reference, so the open is not freed while
     * a lock waits; close / tree-disconnect / logoff / connection teardown abort
     * the parked lock (cancel the VFS ticket, complete RANGE_NOT_LOCKED) so the
     * reference is dropped and the open can be reclaimed. */
    struct chimera_smb_request      *parked_lock_req;
    /* MS-SMB2 3.3.5.14 LockSequence replay cache.  A LOCK/UNLOCK carries a
     * 4-bit LockSequenceNumber (bucket, 1..64 valid) + 4-bit LockSequenceIndex.
     * For a durable / persistent / resilient / multichannel handle the server
     * caches, per bucket, the index of the last lock op and its status; a
     * re-send carrying the same bucket+index is a replay and returns the cached
     * status without re-applying (so a lost-reply retransmit is idempotent).
     * lock_seq_valid[b] is 0 until bucket b (1..64) has been used; the slot then
     * holds the last index and status.  Index 0 is a legal index, so a separate
     * valid flag is required.  Bucket 0 / >64 are never cached. */
    uint8_t                          lock_seq_valid[64];
    uint8_t                          lock_seq_index[64];
    uint32_t                         lock_seq_status[64];
    /* SHARE claim (whole-file access/deny reservation) held by this open
     * once CREATE succeeds.  Released at close. */
    struct chimera_vfs_claim         share_lease;
    struct chimera_vfs_file_state   *share_file_state;
    bool                             share_lease_inserted;
    /* For a named-stream open only: a second reservation on the BASE file's
     * state carrying just the DELETE dimension.  Stream R/W share modes are
     * per-stream (share_lease, on the stream fh), but DELETE is a file-level
     * property: a stream opened without FILE_SHARE_DELETE must block the base
     * file's deletion, and a base delete with a stream open held must defer
     * (smb2.streams.delete).  Released at close in drain_locks. */
    struct chimera_vfs_claim         base_share_lease;
    struct chimera_vfs_file_state   *base_share_file_state;
    bool                             base_share_lease_inserted;
    /* Cache claim (SMB2 lease / oplock) held by this open.  The lease is a
     * VFS-owned, owner-keyed, refcounted grant (chimera_vfs_claim_grant) that
     * may be shared by several opens under one lease key; this open holds one
     * reference, dropped at close or on OPLOCK_BREAK ack with mode=0.  NULL if
     * the open holds no caching lease.  caching_file_state holds this open's
     * reference on the per-file state (balanced separately from the grant ref). */
    struct chimera_vfs_claim_grant  *grant;
    struct chimera_vfs_file_state   *caching_file_state;
    bool                             caching_lease_inserted;
    /* Intrusive link on grant->members: every open referencing a shared cache
     * grant is threaded here so a break callback can pick a live member to notify
     * (the grant may outlive the open that created it once opens coalesce).
     * Manipulated under the grant's file->lock. */
    struct chimera_smb_open_file    *grant_member_next;
    /* Conn on which this open was created — used by the break path to
     * send unsolicited OPLOCK_BREAK Notifications.  Cleared by the
     * disconnect handler before the conn is freed; if NULL when a
     * break is needed, the lease is forcibly revoked instead. */
    struct chimera_smb_conn         *create_conn;
    /* Tree this open is hashed into (tree->open_files[]).  Lets an
     * AppInstanceId force-close locate and unhash the conflicting open
     * directly from the lease back-reference. */
    struct chimera_smb_tree         *tree;
    uint8_t                          parent_fh[CHIMERA_VFS_FH_SIZE];
    char                             name[SMB_FILENAME_MAX];
    /* Full path of this open relative to the share root, backslash-separated
     * with no leading separator (e.g. "dir\\sub\\file.txt").  `name` above is
     * only the final component (paired with parent_fh for VFS ops); this is the
     * canonical name reported in FileAllInformation / FileNameInformation
     * (MS-FSCC 2.1.7 / 2.4.2) and FileNormalizedNameInformation. */
    char                             full_path[SMB_PATH_MAX];
    uint32_t                         full_path_len;
    uint16_t                         pattern[SMB_FILENAME_MAX];
    /* Named-stream (ADS) identity, valid when CHIMERA_SMB_OPEN_FILE_FLAG_STREAM
     * is set.  base_fh is the file the stream hangs off (open_file->handle's fh
     * points at the stream itself). */
    uint16_t                         stream_name_len;
    char                             stream_name[SMB_FILENAME_MAX];
    uint16_t                         base_fh_len;
    uint8_t                          base_fh[CHIMERA_VFS_FH_SIZE];
    /* FSCTL_GET/SET_INTEGRITY_INFORMATION (MS-FSCC 2.3.54/2.3.55): the data
     * integrity (ReFS checksum) attributes round-trip per open.  memfs has no
     * real integrity streams, so we just remember what was set. */
    uint16_t                         integrity_algo;
    uint32_t                         integrity_flags;
};

#define CHIMERA_SMB_STREAM_NOTIFY_NAME_MAX (2 * SMB_FILENAME_MAX + 2)

/* The name a change notification reports for an event on this open: the
 * file's own, or "<file>:<stream>" for a named stream, as NTFS reports it.
 * Returns its length; buf holds at least CHIMERA_SMB_STREAM_NOTIFY_NAME_MAX. */
static inline uint32_t
chimera_smb_open_file_notify_name(
    const struct chimera_smb_open_file *open_file,
    char                               *buf)
{
    uint32_t n = open_file->name_len;

    memcpy(buf, open_file->name, n);
    if ((open_file->flags & CHIMERA_SMB_OPEN_FILE_FLAG_STREAM) && open_file->stream_name_len) {
        buf[n++] = ':';
        memcpy(buf + n, open_file->stream_name, open_file->stream_name_len);
        n += open_file->stream_name_len;
    }
    return n;
} /* chimera_smb_open_file_notify_name */

#define CHIMERA_SMB_OPEN_FILE_BUCKETS     256
#define CHIMERA_SMB_OPEN_FILE_BUCKET_MASK (CHIMERA_SMB_OPEN_FILE_BUCKETS - 1)

enum chimera_smb_tree_type {
    CHIMERA_SMB_TREE_TYPE_PIPE,
    CHIMERA_SMB_TREE_TYPE_SHARE,
};

struct chimera_smb_tree {
    enum chimera_smb_tree_type    type;
    uint32_t                      tree_id;
    uint32_t                      refcnt;
    uint64_t                      next_file_id;
    struct chimera_smb_share     *share;

    struct chimera_smb_open_file *open_files[CHIMERA_SMB_OPEN_FILE_BUCKETS];
    evpl_mutex_t                  open_files_lock[CHIMERA_SMB_OPEN_FILE_BUCKETS];

    /* DH2Q creates that are deferred BEFORE their open_file is hashed into
     * open_files[]: a hard share conflict against a holder whose handle-caching
     * oplock/lease is mid-break, which parks on that break (or retries a
     * disconnecting durable holder on a timer).  Such a create is invisible to
     * the CREATE_PENDING scan in chimera_smb_create_guid_replay -- the open is
     * hashed only once its share reservation is granted -- so a replay of it
     * would fall through to a fresh open and collide with the very conflict the
     * original is waiting out (smb2.replay.dhv2-pending1n-vs-violation-lease-*).
     * The entries live in the deferred requests themselves (no allocation) and
     * are unlinked when the create resolves, so an entry never outlives its
     * request.  Guarded by pending_creates_lock; the list is short (one entry per
     * deferred create on this tree). */
    struct chimera_smb_request   *pending_creates;
    evpl_mutex_t                  pending_creates_lock;

    struct chimera_smb_tree      *prev;
    struct chimera_smb_tree      *next;

    unsigned int                  fh_len;
    struct timespec               fh_expiration;
    uint8_t                       fh[CHIMERA_VFS_FH_SIZE];
};

#define CHIMERA_SMB_SESSION_AUTHORIZED   0x1
/* The session was closed out from under its connection by a SESSION_SETUP that
 * named it in PreviousSessionId (MS-SMB2 3.3.5.5.3).  It is unlinked from the
 * global table but kept alive while its original connection still references it;
 * requests arriving on that connection are answered STATUS_USER_SESSION_DELETED. */
#define CHIMERA_SMB_SESSION_DELETED      0x2
#define CHIMERA_SMB_SESSION_ENCRYPT_DATA 0x4
/* A null (anonymous) session established by an anonymous NTLMSSP AUTHENTICATE
 * (MS-SMB2 3.3.5.5.3 / MS-NLMP 3.2.5.1.2).  It has NO session key, so it is
 * never signed or encrypted: the server derives no signing/encryption keys for
 * it, advertises SMB2_SESSION_FLAG_IS_NULL in the SESSION_SETUP response, and
 * answers any signed request on it STATUS_ACCESS_DENIED (without verifying a
 * key it does not have, and without tearing the connection down). */
#define CHIMERA_SMB_SESSION_NULL         0x8

/* Maximum number of channels a single session may bind, matching the
 * Windows Server 2012R2/2016 limit asserted by smb2.multichannel.num_channels. */
#define SMB2_MAX_CHANNELS                32

/* DCE/RPC context (policy) handles one session can hold open at a time. */
#define CHIMERA_SMB_RPC_MAX_HANDLES      16

struct chimera_smb_session {
    uint64_t                    session_id;
    /* Stable per-CLIENT identity used as the owner key for cache claims,
     * SHARE reservations and byte-range locks (chimera_claim_owner.client_key).
     * Derived from the connection's ClientGuid, NOT the session id, because
     * MS-SMB2 keys leases by the client (3.3.5.9.8): two sessions of the same
     * client (same ClientGuid, e.g. a reconnect or a second channel) share one
     * lease namespace and must coalesce/upgrade rather than conflict.  Falls
     * back to session_id for guid-less clients (pre-3.0 dialects send a zero
     * ClientGuid) so distinct legacy clients are not collapsed onto one key. */
    uint64_t                    client_key;
    uint32_t                    refcnt;
    uint32_t                    flags;
    /* Dialect of the connection this session was established on (MS-SMB2
     * Session.Connection.Dialect).  A PreviousSessionId reconnect whose
     * connection negotiated a different dialect is rejected. */
    uint16_t                    dialect;
    /* Session.SupportsNotifications (MS-SMB2 3.3.5.5): copied from
     * Connection.SupportsNotifications on the SESSION_SETUP that first
     * authorized the session.  A later binding SESSION_SETUP on a connection
     * whose SupportsNotifications differs is rejected (3.1.1 only). */
    uint8_t                     supports_notifications;
    /* Signing algorithm (SMB2_SIGNING_*) negotiated on the connection the
     * session was established on.  A SESSION_SETUP response the client
     * verifies against Session.SigningKey (binding interim/error legs and
     * other non-final session-setup responses) must be signed with the
     * SESSION's dialect+algorithm, not the receiving connection's: the
     * client's session signing-key object carries the algorithm of the
     * establishing connection (smbtorture smb2.session.bind_negative_smb3to2*,
     * Samba bug 14512). */
    uint16_t                    sign_alg;
    /* Cipher (SMB2_ENCRYPTION_*) negotiated on the establishing connection,
     * recorded whether or not encryption is active.  A binding connection
     * whose negotiated cipher differs is rejected with
     * STATUS_INVALID_PARAMETER (MS-SMB2 3.3.5.5). */
    uint16_t                    conn_cipher_id;
    struct UT_hash_handle       hh;
    struct chimera_smb_session *prev;
    struct chimera_smb_session *next;

    evpl_mutex_t                lock;
    struct chimera_smb_tree   **trees;

    int                         max_trees;
    uint8_t                     signing_key[16];

    /* DCE/RPC context (policy) handles the session holds open on its named
     * pipes (smb_rpc_handles.h): each 16-byte slot holds an issued handle's
     * id, an all-zero slot is free.  An op presented a handle not in this set
     * -- issued to another session, already closed, or never issued -- faults
     * with nca_s_fault_context_mismatch (MS-LSAD, smbtorture rpc.handles).
     * The set belongs to the session, not to a connection or a pipe open: the
     * channels of a multichannel session carry the calls of one pipe on
     * different connections, and a client may use a handle through any pipe
     * it has open.  16 slots is far more than the one or two policy handles a
     * client holds at once.  Guarded by rpc_handles_lock, a leaf lock: the
     * session's channels run on different threads. */
    evpl_mutex_t                rpc_handles_lock;
    uint8_t                     rpc_handles[CHIMERA_SMB_RPC_MAX_HANDLES][16];

    /* Number of channels (connections) bound to this session, including the
     * primary.  Bounded at SMB2_MAX_CHANNELS so a client cannot bind an
     * unlimited number of channels (MS-SMB2 §3.3.5.5.3 returns
     * STATUS_INSUFFICIENT_RESOURCES once the server's limit is reached).
     * Guarded by shared->sessions_lock. */
    int                         num_channels;

    /* SMB3 transport encryption (set when CHIMERA_SMB_SESSION_ENCRYPT_DATA).
     * enc_key encrypts server->client responses; dec_key decrypts
     * client->server requests.  enc_nonce_counter is the server's strictly
     * monotonic per-session message counter (never reused for a key — GCM nonce
     * reuse is catastrophic), shared across all channels of the session. */
    uint8_t                     enc_key[32];
    uint8_t                     dec_key[32];
    size_t                      enc_key_len;
    uint16_t                    cipher_id;
    _Atomic uint64_t            enc_nonce_counter;

    struct chimera_vfs_cred     cred;

    /* The session's own native identity: the owner and primary-group SIDs
     * captured at SESSION_SETUP from the authority that answered the logon
     * (winbind, or the local user and group records), held for the session's
     * life.  A CREATE stamps them on the objects it makes.  len 0 = no
     * authority named one, and the create stores nothing native.
     *
     * Held here rather than probed per create: the identity cache is
     * TTL-bound (cache_ttl, 60 s by default) and a session is not, so a probe
     * alone stops answering on every session older than the TTL, and nothing
     * at logon warmed the group cache in the first place. */
    struct chimera_sid          owner_sid;
    struct chimera_sid          group_sid;

    /* Kerberos principal that ESTABLISHED the session, captured on the first
     * (authorizing) leg.  A multichannel bind over Kerberos compares the binding
     * connection's authenticated principal against this to enforce that the
     * binding user is the session owner (MS-SMB2 3.3.5.5.3); empty for an
     * NTLM-established session (which is matched by uid instead). */
    char                        principal[256];
};

/* Derive the stable per-client lease owner key from a 16-byte ClientGuid.
 * FNV-1a over the guid bytes; a guid of all zeros (pre-3.0 clients send none)
 * falls back to the unique session_id so distinct legacy clients keep distinct
 * keys rather than colliding on the zero-guid hash.  Never returns 0. */
static inline uint64_t
chimera_smb_lease_client_key(
    const uint8_t *client_guid,
    uint64_t       session_id)
{
    uint64_t h       = 1469598103934665603ULL; /* FNV-1a 64-bit offset basis */
    int      nonzero = 0;

    for (int i = 0; i < 16; i++) {
        nonzero |= client_guid[i];
        h       ^= client_guid[i];
        h       *= 1099511628211ULL;     /* FNV-1a 64-bit prime */
    }

    if (!nonzero) {
        return session_id;
    }
    return h ? h : 1;
} /* chimera_smb_lease_client_key */

static struct chimera_smb_session *
chimera_smb_session_create()
{
    struct chimera_smb_session *session = calloc(1, sizeof(struct chimera_smb_session));

    evpl_mutex_init(&session->lock, NULL);
    evpl_mutex_init(&session->rpc_handles_lock, NULL);

    session->max_trees = 32;
    session->flags     = 0;

    session->trees = calloc(session->max_trees, sizeof(struct chimera_smb_tree *));

    /* Initialize credentials to root for now.
     * TODO: Map authenticated SMB user to appropriate UID/GID
     */
    chimera_vfs_cred_init_attr(&session->cred, 0, 0, 0, NULL);
    memset(&session->owner_sid, 0, sizeof(session->owner_sid));
    memset(&session->group_sid, 0, sizeof(session->group_sid));

    return session;
} /* chimera_smb_session_create */

static void
chimera_smb_session_destroy(struct chimera_smb_session *session)
{
    evpl_mutex_destroy(&session->rpc_handles_lock);
    evpl_mutex_destroy(&session->lock);
    free(session->trees);
    free(session);
} /* chimera_smb_session_destroy */
