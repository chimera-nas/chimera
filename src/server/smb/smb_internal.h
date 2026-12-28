// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#pragma once

#include "common/atomic.h"
#include "common/thread.h"
#include "common/compiler.h"
#include <stdint.h>
#include <stddef.h>
#include <stdlib.h>
#include <string.h>
#include <stdatomic.h>
#include <time.h>
#include <utlist.h>
#ifdef _WIN32
#include "common/platform.h"
#else // ifdef _WIN32
#include <netinet/in.h>
#endif // ifdef _WIN32
#ifdef CHIMERA_HAVE_GSSAPI
#include <gssapi/gssapi.h>
#include <gssapi/gssapi_krb5.h>
#endif // ifdef CHIMERA_HAVE_GSSAPI
#include "evpl/evpl.h"
#include "common/logging.h"
#include "common/macros.h"
#include "common/misc.h"
#include "smb_common/smb2.h"
#include "smb_common/smb_encrypt.h"
#include "smb_secure_send.h"
#include "smb1.h"
#include "smb_attr.h"
#include "smb_session.h"
#include "smb_rpc_handles.h"
#include "smb_string.h"
#include "smb_ntlm.h"
#include "smb_gssapi.h"
#include "smb_sharemode.h"
#include "smb_notify.h"
#include "vfs/vfs.h"
#include "vfs/vfs_claim.h"
#include "common/tcp_flavor.h"
#include "vfs/sdk/vfs_acl.h"
#include "vfs/vfs_idmap.h"
#include "vfs/vfs_release.h"
#include "vfs/vfs_notify.h"
#include "vfs/sdk/vfs_xattr_name.h"

#define SMB2_MAX_DIALECTS             16
#define SMB2_MAX_NEGOTIATE_CONTEXTS   16

/* A reparse point chimera keeps verbatim: the file's whole
 * REPARSE_[GUID_]DATA_BUFFER (see smb_proc_reparse.c).  The name carries the
 * "user." namespace, the only one an unprivileged caller can set on a Linux
 * filesystem. */
#define CHIMERA_SMB_REPARSE_XATTR     "user.chimera.reparse"
#define CHIMERA_SMB_REPARSE_XATTR_LEN (sizeof(CHIMERA_SMB_REPARSE_XATTR) - 1)
/* Room for the largest reparse buffer a SET accepts. */
#define CHIMERA_SMB_REPARSE_READ_MAX  (16384 + 64)

#define chimera_smb_debug(...) chimera_debug("smb", \
                                             __FILE__, \
                                             __LINE__, \
                                             __VA_ARGS__)
#define chimera_smb_info(...)  chimera_info("smb", \
                                            __FILE__, \
                                            __LINE__, \
                                            __VA_ARGS__)
#define chimera_smb_error(...) chimera_error("smb", \
                                             __FILE__, \
                                             __LINE__, \
                                             __VA_ARGS__)
#define chimera_smb_fatal(...) chimera_fatal("smb", \
                                             __FILE__, \
                                             __LINE__, \
                                             __VA_ARGS__)
#define chimera_smb_abort(...) chimera_abort("smb", \
                                             __FILE__, \
                                             __LINE__, \
                                             __VA_ARGS__)

#define chimera_smb_fatal_if(cond, ...) \
        chimera_fatal_if(cond, "smb", \
                         __FILE__, \
                         __LINE__, \
                         __VA_ARGS__)

#define chimera_smb_abort_if(cond, ...) \
        chimera_abort_if(cond, "smb", \
                         __FILE__, \
                         __LINE__, \
                         __VA_ARGS__)

/*
 * Canonical mapping between the SMB caching-grant encodings and the claim
 * core's cache bits -- one source of truth shared by the create grant path and
 * the oplock/lease break-notification builder, which previously re-derived
 * these inline (and could drift).  The SMB2 lease bit layout (R=0x01, H=0x02,
 * W=0x04) differs from the claim vocabulary's CHIMERA_CLAIM_{CR,CW,H}, so map
 * field by field.
 */
static inline uint8_t
chimera_smb_vfs_to_lease_bits(uint8_t vfs_mode)
{
    uint8_t s = 0;

    if (vfs_mode & CHIMERA_CLAIM_CR) {
        s |= SMB2_LEASE_READ_CACHING;
    }
    if (vfs_mode & CHIMERA_CLAIM_H) {
        s |= SMB2_LEASE_HANDLE_CACHING;
    }
    if (vfs_mode & CHIMERA_CLAIM_CW) {
        s |= SMB2_LEASE_WRITE_CACHING;
    }
    return s;
} /* chimera_smb_vfs_to_lease_bits */

static inline uint8_t
chimera_smb_lease_bits_to_vfs(uint8_t smb_bits)
{
    uint8_t v = 0;

    if (smb_bits & SMB2_LEASE_READ_CACHING) {
        v |= CHIMERA_CLAIM_CR;
    }
    if (smb_bits & SMB2_LEASE_HANDLE_CACHING) {
        v |= CHIMERA_CLAIM_H;
    }
    if (smb_bits & SMB2_LEASE_WRITE_CACHING) {
        v |= CHIMERA_CLAIM_CW;
    }
    return v;
} /* chimera_smb_lease_bits_to_vfs */

/* Translate an open's stored ParentLeaseKey into the (lo, hi) owner-key pair the
 * VFS directory-lease break uses for self-exemption.  Returns true (a key is
 * present, so the matching directory lease must be spared) when the key is
 * non-zero; a zeroed key (the open carried no v2 ParentLeaseKey) yields false so
 * the break applies to every directory lease.  An all-zero lease key is not used
 * as a real key by any client, so testing non-zero is an unambiguous "was set". */
static inline bool
chimera_smb_parent_lease_skip(
    const uint8_t *parent_lease_key,
    uint64_t      *skip_lo,
    uint64_t      *skip_hi)
{
    uint64_t lo, hi;

    memcpy(&lo, parent_lease_key, 8);
    memcpy(&hi, parent_lease_key + 8, 8);
    *skip_lo = lo;
    *skip_hi = hi;
    return (lo | hi) != 0;
} /* chimera_smb_parent_lease_skip */

/* Collapse a granted cache mask to the closest legacy oplock level (used when
 * an open did not request an RqLs lease).  Legacy oplocks have no separate W/H,
 * so CR|CW|H -> BATCH, CR|CW (no H) -> EXCLUSIVE, CR-only -> LEVEL_II,
 * none -> NONE. */
static inline uint8_t
chimera_smb_vfs_to_oplock_level(uint8_t vfs_mode)
{
    uint8_t rwh = vfs_mode & (CHIMERA_CLAIM_CR |
                              CHIMERA_CLAIM_CW |
                              CHIMERA_CLAIM_H);

    if (rwh == (CHIMERA_CLAIM_CR | CHIMERA_CLAIM_CW |
                CHIMERA_CLAIM_H)) {
        return SMB2_OPLOCK_LEVEL_BATCH;
    }
    if (vfs_mode & CHIMERA_CLAIM_CW) {
        return SMB2_OPLOCK_LEVEL_EXCLUSIVE;
    }
    if (vfs_mode & CHIMERA_CLAIM_CR) {
        return SMB2_OPLOCK_LEVEL_II;
    }
    return SMB2_OPLOCK_LEVEL_NONE;
} /* chimera_smb_vfs_to_oplock_level */

/* Little-endian decoders for SMB2 wire fields. Used by the negotiate-context
 * and CREATE-context parsers; defined here so all SMB protocol code shares one
 * implementation. The SMB2 wire format is little-endian throughout. */
static inline uint16_t
smb_wire_le16(const uint8_t *p)
{
    return (uint16_t) p[0] | ((uint16_t) p[1] << 8);
} /* smb_wire_le16 */

static inline uint32_t
smb_wire_le32(const uint8_t *p)
{
    return (uint32_t) p[0] | ((uint32_t) p[1] << 8) |
           ((uint32_t) p[2] << 16) | ((uint32_t) p[3] << 24);
} /* smb_wire_le32 */

static inline uint64_t
smb_wire_le64(const uint8_t *p)
{
    return (uint64_t) smb_wire_le32(p) | ((uint64_t) smb_wire_le32(p + 4) << 32);
} /* smb_wire_le64 */

struct chimera_smb_nic_info {
    struct sockaddr_storage addr;
    uint64_t                speed;
    uint8_t                 rdma;
    /* Advertise RSS_CAPABLE in FSCTL_QUERY_NETWORK_INTERFACE_INFO.  A
     * client-side gate only: it lets a TCP client open several connections
     * to this address and never touches the transport. */
    uint8_t                 rss;
};

struct chimera_smb_rdma_element {
    uint32_t token;
    uint32_t length;
    uint64_t offset;
};

/* The most buffer descriptors one READ or WRITE may carry.  Windows describes
 * a buffer in pieces of up to 1 MB, so the 8 MB the server allows in one
 * READ or WRITE arrives as 9 descriptors when the buffer is not page aligned;
 * the rest is room for a client that registers smaller pieces. */
#define CHIMERA_SMB_MAX_RDMA_ELEMENTS 16

struct chimera_smb_auth_config {
    int                             winbind_enabled;
    int                             kerberos_enabled;
    /* Serve a Kerberos principal no identity source can map as uid/gid 65534
     * instead of refusing the logon.  Only consulted when winbind is off. */
    int                             kerberos_anonymous_fallback;
    char                            winbind_domain[256];
    char                            kerberos_keytab[256];
    char                            kerberos_realm[256];
    /* Resolved once at server init by smb_ntlm_resolve_server_identity();
     * the winbind lookup behind it must stay off the request path. */
    struct smb_ntlm_server_identity server_identity;
};

struct chimera_smb_config {
    char                           identity[80];
    int                            port;
    int                            rdma_port;
    int                            num_dialects;
    int                            num_nic_info;
    int                            soft_fail_bad_req;
    int                            persistent_handles;
    /* SMB3 directory leases: when set the server advertises
     * SMB2_GLOBAL_CAP_DIRECTORY_LEASING and grants R/H leases on directory
     * opens (SMB 3.0+, RqLs v2 only).  Off by default. */
    int                            directory_leases;
    int                            named_streams;
    /* When set, the server advertises signing as mandatory
     * (SMB2_SIGNING_REQUIRED) in NEGOTIATE and FSCTL_VALIDATE_NEGOTIATE_INFO,
     * so conforming clients sign every request. */
    int                            signing_required;
    /* SMB3 transport encryption policy, a CHIMERA_SMB_ENCRYPTION_* mode:
     * off, available, enabled or required. */
    int                            encryption;
    /* The ciphers the server may select: CHIMERA_SMB_CIPHER_* bits, one per
     * MS-SMB2 cipher id (bit id - 1). */
    uint32_t                       encryption_ciphers;
    /* SMB3 transport compression: 0 = off (no compression advertised),
     * 1 = enabled (offered, used when the client opts in). */
    int                            compression;
    /* SMB2 leases (RqLs) and legacy SMB oplocks: 0 = the server grants none
     * (clients run uncached, so no caching break can stall a conflicting open),
     * 1 = grant on request.  Both default off; opt in via
     * server.protocols.smb.leases / server.protocols.smb.oplocks. */
    int                            leases;
    int                            oplocks;
    /* MS-SMB2 AllowAnonymousAccess (3.3.1.5); see
     * chimera_smb_conn_constrained_refused.  Default 1. */
    int                            allow_anonymous_access;
    /* When set, CHANGE_NOTIFY is disabled for the server's shares: the
     * handler returns STATUS_NOT_IMPLEMENTED immediately instead of arming
     * a watch (the "change notify = no" share behaviour Windows exposes;
     * smb2.change_notify_disabled expects this). */
    int                            notify_disabled;
    /* Windows-style canonicalisation of the DACL_AUTO_INHERITED bit on
     * SET_SECURITY; see chimera_server_config_set_smb_acl_inherited_canonicalize
     * for semantics.  Default 1 (canonical). */
    int                            acl_inherited_canonicalize;
    /* Emit POSIX mode as an S-1-5-88-3 modefromsid ACE on QUERY SECURITY so a
     * POSIX/CIFS-style client reads the exact mode instead of the translated
     * Windows ACL memfs synthesizes.  Default 0; the POSIX-over-SMB loopback
     * enables it (chimera_server_config_set_smb_mode_from_sid). */
    int                            mode_from_sid;
    /* POSIX rename semantics: skip the contained-open recall and destination-
     * parent share probe (a POSIX rename never fails on open handles).
     * Default 0; the POSIX-over-SMB loopback enables it. */
    int                            posix_rename;
    /* Answer a replayed durable-v2 CREATE that matches a still-deferred CREATE
     * the Windows way (ACCESS_DENIED, and no replay detection while the original
     * is deferred on a share conflict) rather than the default Samba way
     * (FILE_NOT_AVAILABLE, which clients retry).  The two are mutually exclusive;
     * see chimera_server_config_set_smb_replay_pending_windows.  Default 0. */
    int                            replay_pending_windows;
    /* Per-connection ceiling on simultaneously outstanding async (STATUS_PENDING)
     * operations, counted in conn->async_outstanding.  A blocking named-pipe READ
     * that cannot be served now, a CHANGE_NOTIFY and an LSARPC lookup waiting on
     * the identity resolver are made async until the connection holds
     * (smb2_max_async_credits - 1) of them.  Beyond that the READ and the
     * CHANGE_NOTIFY are rejected with STATUS_INSUFFICIENT_RESOURCES (the
     * contracts smb2.credits.*_ipc_max_async_credits and
     * *_notify_max_async_credits assert), and the lookup is answered from the
     * caches without waiting.  A lookup is further limited to
     * CHIMERA_SMB_LSARPC_MAX_PARKED waiting at once on a connection.  Default
     * 512. */
    int                            smb2_max_async_credits;
    /* FileFsSectorSizeInformation values returned from SMB_QUERY_INFO. */
    uint32_t                       fs_physical_bytes_per_sector;
    uint32_t                       fs_sector_size_flags;
    uint32_t                       capabilities;
    uint32_t                       dialects[16];
    struct chimera_smb_nic_info    nic_info[16];
    struct chimera_smb_auth_config auth;
};

#pragma pack(push, 1)
struct netbios_header {
    uint32_t word;
};
#pragma pack(pop)

struct chimera_smb_share {
    /* References keeping this share alive: one for its place on
     * shared->shares (dropped by chimera_smb_remove_share) plus one per tree
     * connected to it.  A tree outlives the share's removal -- the connection
     * teardown that frees it runs asynchronously, and its open files release
     * their sharemode reservations from &share->sharemode as they go -- so the
     * share must not be freed while any tree still points at it.  Freeing it
     * regardless was a heap-use-after-free in
     * chimera_smb_sharemode_release(). */
    int                                refcnt;
    char                               name[81];
    char                               path[CHIMERA_VFS_PATH_MAX];
    /* Access-based directory enumeration: hide directory entries the caller
     * cannot read.  Advertised to clients via SMB2_SHAREFLAG_ACCESS_BASED_
     * DIRECTORY_ENUM and enforced in QUERY_DIRECTORY. */
    int                                access_based_enum;
    struct chimera_smb_share          *prev;
    struct chimera_smb_share          *next;
    struct chimera_smb_sharemode_table sharemode;
    /* Continuous-availability share: advertised to clients (SMB2_SHARE_CAP_
     * CONTINUOUS_AVAILABILITY) and required before a persistent (as opposed to
     * merely durable) handle may be granted.  For this initial pass it is set
     * from the global server.protocols.smb.persistent_handles flag; a
     * per-share config knob will replace that later. */
    bool                               continuous_availability;
    /* Per-share SMB3 encryption (MS-SMB2 §2.2.10 SMB2_SHAREFLAG_ENCRYPT_DATA):
     * advertised at TREE_CONNECT and enforced so all traffic on this tree must
     * be encrypted (an unsigned, unencrypted access is rejected).  Independent
     * of the global server.protocols.smb.encryption knob. */
    bool                               encrypt_data;
    /* Per-share SMB2_SHAREFLAG_FORCE_LEVELII_OPLOCK (MS-SMB2 §2.2.10): the share
     * forces level-2 oplocks, so the server grants at most a read (LEVEL_II)
     * cache -- an exclusive/batch oplock or a write/handle lease is downgraded
     * by clearing the W and H caching bits at grant time (3.3.5.9.x). */
    bool                               force_level2_oplock;
    /* An anonymous (null-session) logon may connect to this share.  Off unless
     * the share's configuration sets it: a null session's TREE_CONNECT is then
     * refused with STATUS_ACCESS_DENIED.  This is the share's connect policy
     * (MS-SMB2 3.3.5.7, Share.ConnectSecurity) in its smallest form. */
    bool                               anonymous_access;
    /* Set once the share's backend has been scanned for persisted handle
     * records at first use (best-effort, idempotent recovery). */
    bool                               durable_recovered;
};

/* Drop one share reference; the last one out destroys the sharemode table and
 * frees the share.  Safe to call with no lock held: the share is already
 * unlinked from shared->shares before its list reference is dropped, so no new
 * tree can find it, and every remaining reference is a tree's. */



static inline void
chimera_smb_share_release(struct chimera_smb_share *share)
{
    if (!share) {
        return;
    }

    if (chimera_atomic_sub_fetch(&share->refcnt, 1, CHIMERA_MEMORY_ACQ_REL) == 0) {
        chimera_smb_sharemode_destroy(&share->sharemode);
        free(share);
    }
} /* chimera_smb_share_release */

struct chimera_smb_conn;

#define CHIMERA_SMB_REQUEST_FLAG_SIGN         0x01
/* Set during compound parsing when a request cannot be set up (e.g. its header
* names an invalid session id).  The request is still added to the compound so
* the dispatcher completes it -- in order -- with request->status, instead of
* the parser completing it out of order and corrupting the compound counter. */
#define CHIMERA_SMB_REQUEST_FLAG_PARSE_FAILED 0x02

/* MaxTransactSize advertised in NEGOTIATE.  QUERY_DIRECTORY / QUERY_INFO
 * output is bounded by this per MS-SMB2, so it doubles as the cap on the
 * single contiguous reply buffer the server allocates for a FIND.  It must
 * stay <= the libevpl per-buffer size (2 MiB) because that reply buffer is
 * allocated as a single iovec (max_iovecs == 1); a request larger than one
 * evpl buffer cannot be satisfied with one iovec. */
#define CHIMERA_SMB_MAX_TRANSACT_SIZE         (1 * 1024 * 1024)

/* MaxReadSize/MaxWriteSize advertised in NEGOTIATE.  Per MS-SMB2 3.2.4.1.5, a
 * connection without SMB2_GLOBAL_CAP_LARGE_MTU (dialect < 2.1, or multi-credit
 * disabled) charges exactly one credit per request regardless of size, which
 * fixes the largest single payload at 64 KiB; only a connection granted
 * LARGE_MTU may advertise the larger multi-credit size. */
#define CHIMERA_SMB_MAX_RW_SIZE_LARGE_MTU     (8 * 1024 * 1024)
#define CHIMERA_SMB_MAX_RW_SIZE_SINGLE_CREDIT 65536


/* Maximum supported file size, matching the Windows/Samba value
 * (0xFFFFFFF0000 == 2^44 - 2^16).  A write, SetEndOfFile or SetAllocation whose
 * size would exceed this is rejected with STATUS_INVALID_PARAMETER. */
#define CHIMERA_SMB_MAX_FILE_SIZE             0xfffffff0000ULL

struct chimera_smb_rename_info {
    uint8_t                         replace_if_exist;
    struct chimera_vfs_open_handle *new_parent_handle;
    char                            new_parent[SMB_FILENAME_MAX];
    int                             new_parent_len;
    char                           *new_name;
    int                             new_name_len;
};

/* One child of a directory being renamed that holds a live share reservation;
 * its caching lease is recalled before the rename proceeds (see the
 * recall_children array in the set_info request). */
struct chimera_smb_rename_recall {
    uint8_t  fh[CHIMERA_VFS_FH_SIZE + 16];
    uint32_t fh_len;
};

int
chimera_smb_parse_rename_info(
    struct evpl_iovec_cursor   *cursor,
    struct chimera_smb_request *request);

void
chimera_smb_set_info_rename_process(
    struct chimera_smb_request *request);

/* SMB3 persistent-handle backend record.  Key is CHIMERA_SMB_DURABLE_KEY_PREFIX
 * + persistent_id; the value is the serialized chimera_smb_durable_record (see
 * below).  Defined here because the CREATE request carries scratch buffers
 * sized by these macros. */
#define CHIMERA_SMB_DURABLE_KEY_PREFIX     "smbdh"
#define CHIMERA_SMB_DURABLE_KEY_PREFIX_LEN 5
#define CHIMERA_SMB_DURABLE_KEY_LEN        (CHIMERA_SMB_DURABLE_KEY_PREFIX_LEN + 8)
#define CHIMERA_SMB_DURABLE_RECORD_MAGIC   0x31484453  /* 'SDH1' LE */
/* Fixed header bytes before the variable-length name in a serialized record:
 * magic(4) pid(8) create_guid(16) client_guid(16) session(8) durable_flags(4)
 * timeout(8) desired(4) share(4) name_len(4). */
#define CHIMERA_SMB_DURABLE_REC_HDR_LEN    (4 + 8 + 16 + 16 + 8 + 4 + 8 + 4 + 4 + 4)
#define CHIMERA_SMB_DURABLE_VALUE_MAX      (CHIMERA_SMB_DURABLE_REC_HDR_LEN + SMB_FILENAME_MAX)

struct chimera_smb_request {
    uint32_t                           status;
    uint16_t                           request_struct_size;
    uint16_t                           flags;
    uint64_t                           async_id; /* non-zero if async/parked */
    union {
        struct smb1_header smb1_hdr;
        struct smb2_header smb2_hdr;
    };
    /* MS-SMB2 §3.2.4.1.5 / §3.3.5.2.10: on a request the 4 bytes the header
     * struct calls "status" are ChannelSequence(2)+Reserved(2); captured here
     * (the reply emits the separate request->status field, so reading them off
     * smb2_hdr.status never corrupts the response Status).  is_replay mirrors
     * the SMB2_FLAGS_REPLAY_OPERATION header flag. */
    uint16_t                           channel_sequence;
    uint8_t                            is_replay;
    /* Set at dispatch for a channel-binding SESSION_SETUP whose signature did not
     * verify against the established Session.SigningKey.  The rejection is
     * applied in the handler AFTER its compatibility checks so their statuses
     * take precedence over ACCESS_DENIED (MS-SMB2 3.3.5.5). */
    uint8_t                            bind_sig_failed;
    struct chimera_smb_session_handle *session_handle;
    struct chimera_smb_tree           *tree;
    struct chimera_smb_compound       *compound;
    struct chimera_smb_request        *next;

    /* Generic async-interim (STATUS_PENDING) state, managed by
     * smb_async_interim.c.  Populated when a handler decides it must block on an
     * external event and calls chimera_smb_async_interim_begin; cleared by
     * chimera_smb_complete_request / _cancel.  armed == 0 outside a pending
     * window.  The timer field is reserved for a future block deadline driver
     * (begin does not arm it today; cancel/drain remove it as a safe no-op). */
    struct {
        struct evpl_timer              timer;
        struct chimera_smb_request    *park_next;
        /* Signing/encryption snapshot so the interim (and the eventual final
         * response) can be secured after the originating request is parked. */
        struct chimera_smb_secure_send secure;
        uint64_t                       session_id;
        uint16_t                       credit_charge;
        uint16_t                       credit_request;
        uint8_t                        armed;
        /* Set when this parked request is a blocking named-pipe READ counted
         * against conn->async_outstanding, so SMB2_CANCEL and teardown drain
         * decrement that counter when the request leaves the parked list. */
        uint8_t                        pipe_read;
    } async;

    /* A named-pipe call (smb_pipe.h) from the IOCTL or WRITE transport, kept
     * outside the union: a transceive that parks finishes the call from here,
     * after the handler that started it has returned.  Set by
     * chimera_smb_pipe_call. */
    struct {
        struct chimera_smb_open_file *open_file;    /* reference held for the call      */
        struct evpl_iovec            *input_iov;    /* request-owned; released by finish */
        int                           input_niov;
        struct evpl_iovec            *output_iov;   /* where the reply PDU is written   */
        struct evpl_iovec             write_output; /* WRITE's reply buffer             */
        chimera_smb_pipe_done_t       done;
    } pipe;

    union {

        struct {
            uint16_t dialect_count;
            uint8_t  security_mode;
            uint32_t capabilities;
            uint8_t  client_guid[16];
            uint32_t negotiate_context_offset;
            uint16_t negotiate_context_count;
            uint16_t r_dialect;
            uint16_t r_security_mode;
            uint8_t  r_server_guid[16];
            uint32_t r_capabilities;
            uint32_t r_max_transact_size;
            uint32_t r_max_read_size;
            uint32_t r_max_write_size;
            uint64_t r_system_time;
            uint64_t r_server_start_time;
            uint16_t dialects[SMB2_MAX_DIALECTS];
            /* Typed parse outputs for 3.1.1 negotiate contexts. The ctx_present_mask
             * is the canonical "client sent this context" record; the typed structs
             * carry the parsed fields. Phase 0 stores everything; Phase 2/4/5
             * consumes the chosen algorithms via conn->negotiated.*. */
            uint32_t ctx_present_mask;
            struct {
                uint16_t hash_alg_count;
                uint16_t salt_length;
                uint16_t hash_algs[8];
                uint8_t  salt[32];
            } preauth_in;
            struct {
                uint16_t cipher_count;
                uint16_t ciphers[8];
            } encryption_in;
            struct {
                uint16_t alg_count;
                uint32_t flags;
                uint16_t algs[8];
            } compression_in;
            struct {
                uint16_t alg_count;
                uint16_t algs[4];
            } signing_in;
            struct {
                uint16_t transform_count;
                uint16_t transforms[4];
            } rdma_transform_in;
            struct {
                uint32_t flags;
            } transport_in;
            struct {
                /* Wire length in bytes (not in UTF-16 code units). May be less
                 * than the on-wire NetnameNegotiateContextId if it exceeded
                 * sizeof(utf16le) — the parser truncates silently. Informational
                 * only in Phase 0; consumed by Phase 4 for virtual hosting. */
                uint16_t length_bytes;
                uint8_t  utf16le[256];
            } netname_in;
        } negotiate;

        struct {
            uint8_t           flags;
            uint8_t           security_mode;
            uint16_t          input_niov;
            uint32_t          capabilities;
            uint32_t          channel;
            uint64_t          prev_session_id;
            uint16_t          blob_offset;
            uint16_t          blob_length;
            struct evpl_iovec input_iov[64];
        } session_setup;

        struct {
            uint16_t flags;
            uint16_t path_offset;
            uint16_t path_length;
            uint8_t  is_ipc;
            char     path[SMB_FILENAME_MAX];
        } tree_connect;

        struct {
            uint64_t                        flags;
            uint8_t                         requested_oplock_level;
            uint32_t                        impersonation_level;
            uint32_t                        desired_access;
            uint32_t                        file_attributes;
            uint32_t                        share_access;
            uint32_t                        create_disposition;
            uint32_t                        create_options;
            uint16_t                        parent_path_len;
            uint16_t                        name_len;
            struct chimera_vfs_open_handle *parent_handle;
            struct chimera_smb_open_file   *r_open_file;
            struct chimera_smb_attrs        r_attrs;
            struct chimera_vfs_attrs        set_attr;
            /* The creator's native owner / group SIDs, copied from the session
             * at create time; set_attr.va_owner_sid / va_group_sid point here
             * so the backend can persist them beside the new object's uid /
             * gid.  Only meaningful under CHIMERA_VFS_ATTR_OWNER_SID /
             * CHIMERA_VFS_ATTR_GROUP_SID in set_attr.va_set_mask, which
             * chimera_smb_seed_creator_sids sets only when it fills these in. */
            struct chimera_sid              owner_sid;
            struct chimera_sid              group_sid;
            /* Set by the open/mkdir callbacks when this CREATE actually created
             * the file/dir (vs opened an existing one) — drives the OPENED vs
             * CREATED Create Action in the reply. */
            uint8_t                         r_created;
            /* Set when this CREATE made the file itself.  For a named-stream
             * CREATE that is the base file: r_created says only that the
             * stream is new.  A MAXIMUM_ALLOWED open that made the file is
             * granted full access (MS-FSA 2.1.5.1.1). */
            uint8_t                         r_file_created;
            /* Bounded re-getattr budget for an ACCESS_DENIED that may be the
             * transient server-owned state of an object a concurrent CREATE is
             * still constructing (see chimera_smb_create_open_at_callback). */
            uint8_t                         access_retries;
            /* Set when an open the backend refused read-write was re-issued
             * read-only (see chimera_smb_may_reopen_read_only).  A file
             * opened that way is not granted FILE_WRITE_DATA or
             * FILE_APPEND_DATA; a directory keeps its grant
             * (chimera_smb_max_allowed_trim). */
            uint8_t                         ro_retried;
            /* Set by the open callback when the existing file is fenced by
             * FILE_ATTRIBUTE_READONLY (MS-FSA 2.1.5.1.2.1): a data-write or
             * delete-on-close open is refused, and a MAXIMUM_ALLOWED grant
             * loses FILE_WRITE_DATA, FILE_APPEND_DATA and FILE_DELETE_CHILD. */
            uint8_t                         readonly_fenced;
            /* Set by the open callback when a named-stream CREATE that could
             * create the stream found its file already there, and the file
             * refuses the caller that: the status to answer if the stream is
             * missing (SMB2_STATUS_SUCCESS: it may be created).  The stream is
             * then opened if it exists, never created (MS-FSA 2.1.5.1.2). */
            uint32_t                        stream_create_status;
            /* Set when the parent's descriptor grants the caller
             * FILE_DELETE_CHILD, which grants DELETE on the object (MS-FSA
             * 2.1.5.1.2.1).  Known only once parent_access_read is set: a
             * MAXIMUM_ALLOWED open reads the parent before it opens the
             * object, any other only if the object itself refuses DELETE
             * (chimera_smb_create_read_parent_access). */
            uint8_t                         r_parent_delete_child;
            uint8_t                         parent_access_read;
            /* Set when the DELETE the parent grants is for the name opened and
             * not for the file's streams
             * (chimera_smb_create_note_name_delete). */
            uint8_t                         r_name_delete;
            /* Open handle parked across a getattr its access is judged on: the
             * access retry, the parent's, and the share root's. */
            struct chimera_vfs_open_handle *access_retry_oh;
            /* Bounded retry budget + parked handle for a share conflict against a
             * durable holder whose owning connection is mid-disconnect: the
             * holder will yield once its disconnect parks it, so re-attempt the
             * open completion on a short timer until it does (or the budget
             * lapses into a real SHARING_VIOLATION).  See
             * chimera_smb_create_open_at_callback. */
            uint16_t                        share_conflict_retries;
            struct chimera_vfs_open_handle *share_conflict_oh;
            /* Set by the durable-reconnect path: this CREATE is reclaiming a
            * surviving open, not opening a new one.  The access was granted at
            * the original open, and MS-SMB2 has the reconnect ignore the
            * DesiredAccess / CreateOptions / etc. fields entirely, so the
            * getattr-reply callback must not re-run the ACL access check. */
            uint8_t                         reconnect;
            /* Set by the DH2Q create_guid replay path (MS-SMB2 §3.3.5.9.7): this
             * CREATE re-presents an already-completed create, so the reply must
             * echo the ORIGINAL handle's create_action (stored on the open) and,
             * for an oplock (non-lease) handle, the REQUESTED oplock level rather
             * than the granted one. */
            uint8_t                         replay;
            /* CREATE contexts the client sent (CHIMERA_SMB_CREATE_CTX_* bits).
             * Phase-0 stubs set the bit and capture a minimum set of fields needed
             * by the response emit; Phase 1/3 will populate the rest. */
            uint32_t                        ctx_present_mask;
            struct {
                uint64_t persistent;
                uint64_t volatile_id;
            } dhnc;
            struct {
                uint32_t timeout_ms;
                uint32_t flags;
                uint8_t  create_guid[16];
            } dh2q;
            struct {
                uint64_t persistent;
                uint64_t volatile_id;
                uint8_t  create_guid[16];
                uint32_t flags;
            } dh2c;
            struct {
                uint8_t  key[16];
                uint32_t state;
                uint32_t flags;
                uint8_t  parent_key[16];
                uint16_t epoch;
                int      is_v2;
            } rqls;
            uint64_t                           alsi_alloc_size;
            uint64_t                           twrp_timestamp;
            /* SMB2_CREATE_APP_INSTANCE_ID / *_VERSION (MS-SMB2 2.2.13.2.13/14).
             * app_instance_id is the 16-byte GUID value; the AppInstanceVersion
             * (VersionHigh/Low) is present only when the version context was
             * also supplied (app_version_present). */
            uint8_t                            app_instance_id[16];
            uint64_t                           app_version_high;
            uint64_t                           app_version_low;
            uint8_t                            app_version_present;
            /* Status to return when gen_open_file refuses an open due to a
             * share conflict: defaults to SHARING_VIOLATION, but an
             * app-instance version reject overrides it with FILE_FORCED_CLOSED. */
            uint32_t                           force_close_status;
            /* Backing storage for a canonical ACL decoded from a SecD create
             * context (SMB2_CREATE_SD_BUFFER); set_attr.va_acl points here. */
            uint8_t                            acl_storage[sizeof(struct chimera_acl) +
                                                           64 * sizeof(struct chimera_ace)];
            /* SMB2_CREATE_EA_BUFFER ("ExtA") create context: the client's
             * FILE_FULL_EA_INFORMATION buffer, copied in parse and applied at
             * create completion to a file the CREATE made or overwrote
             * (chimera_smb_create_applies_eas in smb_proc_create.c).
             * ea_buf_len == 0 means no ExtA context.  The whole create-context
             * blob is capped at 1024 bytes (see chimera_smb_parse_create), so a
             * fixed buffer holds any ExtA payload without a heap allocation. */
            uint32_t                           ea_buf_len;
            uint8_t                            ea_buf[1024];
            /* SMB3 persistent-handle write-through.  persist_pid != 0 marks this
             * open as a persistent grant (fresh or cold reclaim): the record is
             * persisted atomically with the VFS open via persist_hs, and
             * gen_open_file adopts persist_pid as the file's persistent id. */
            uint64_t                           persist_pid;
            struct chimera_vfs_handle_state    persist_hs;
            uint8_t                            persist_key[CHIMERA_SMB_DURABLE_KEY_LEN];
            uint8_t                            persist_value[CHIMERA_SMB_DURABLE_VALUE_MAX];
            char                               parent_path[SMB_PATH_MAX];
            char                              *name;
            /* Named-stream (ADS) suffix parsed off the final path component.
             * has_stream is set when the create targets "file:stream[:$DATA]";
             * stream_name holds the bare stream name and `name`/name_len are
             * trimmed to the base file.  base_oh is the base file's open handle
             * held across the chained chimera_vfs_open_stream. */
            uint8_t                            has_stream;
            /* Set when the final component is the explicit default data fork
             * "file::$DATA" (has_stream stays 0; the base file is opened).  A
             * directory has no data fork, so the open path rejects this form on
             * a directory target (smb2.streams.dir). */
            uint8_t                            explicit_data_fork;
            /* "DNAME::$INDEX_ALLOCATION" names a directory's index stream (the
             * directory itself); valid only on a directory, so the open path
             * rejects this form on a non-directory target (MS-FSCC 2.1.5). */
            uint8_t                            explicit_index_fork;
            uint16_t                           stream_name_len;
            char                               stream_name[SMB_FILENAME_MAX];
            struct chimera_vfs_open_handle    *base_oh;
            /* Async share-acquire park (Phase 2 oplock).  A regular-file open
             * whose share reservation hard-conflicts with a batch-oplock holder
             * parks here until the holder closes (then granted) or merely acks
             * (then SHARING_VIOLATION).  gen_finish_cb resumes the open's tail on
             * a synchronous OR parked grant; the gen_* fields carry the parked
             * open's state across the wait. */
            void                               (*gen_finish_cb)(
                struct chimera_smb_request   *request,
                struct chimera_smb_open_file *open_file);
            struct chimera_smb_open_file      *gen_parked_open;
            struct chimera_vfs_file_state     *gen_parked_fs;
            struct chimera_vfs_pending_acquire gen_ticket;
            uint8_t                            gen_held_granted;
            uint8_t                            gen_held_denied;
            uint8_t                            gen_parked;
            /* Whether this open may PARK on a conflicting batch-oplock break.
             * Only the regular-file path (open_at_callback) may: the mkdir /
             * stream / pipe paths resolve a BREAKING conflict straight to
             * SHARING_VIOLATION.  Separate from gen_finish_cb, which every path
             * that can defer its tail now sets. */
            uint8_t                            gen_may_park;
            /* Deferred content replacement (MS-FSA 2.1.5.1.2 "Open of an
             * Existing File": an open is adjudicated BEFORE the file is
             * modified, so a refused CREATE must leave it untouched).  A
             * truncating disposition therefore does NOT carry
             * CHIMERA_VFS_OPEN_TRUNCATE into the VFS open; trunc_deferred
             * records that the replacement is still owed, and it is issued from
             * chimera_smb_create_issue_truncate once the share reservation is
             * granted -- while the transient write grant taken for the conflict
             * check is still held, and before chimera_smb_create_finish_share_
             * grant shrinks it away.  gen_truncating marks that setattr in
             * flight, so the open's caller knows the tail has been deferred
             * exactly as gen_parked does for a break park. */
            uint8_t                            trunc_deferred;
            uint8_t                            gen_truncating;
            struct chimera_vfs_attrs           trunc_attr;
            /* What a named-stream CREATE hands the stream open to put on the
             * base file: ARCHIVE and nothing else (see
             * chimera_smb_create_open_stream_chain). */
            struct chimera_vfs_attrs           stream_set_attr;
            /* Set by chimera_smb_create_gen_open_file_normal when the share
             * conflict it could not resolve is against a durable holder that will
             * park+yield shortly: an enum chimera_smb_durable_yield value telling
             * the open-completion path whether to retry on a timer instead of
             * failing SHARING_VIOLATION, and on which budget (CONFIRMED = full,
             * SPECULATIVE = short).  Re-evaluated (cleared first) per create
             * attempt. */
            uint8_t                            gen_share_retry;
            /* GRANTED/DENIED result stashed by chimera_smb_create_share_park_cb
             * when the share-park ticket resolves on another thread, so the
             * owning thread's resume doorbell can finish the open with it.
             * gen_resume_next is that queue's own link: it must NOT share
             * async.park_next, because a share-parked CREATE also emits an
             * async interim and is therefore linked on conn->parked_requests by
             * that field at the same time. */
            enum chimera_vfs_claim_result      gen_resume_result;
            struct chimera_smb_request        *gen_resume_next;
            /* Registration of this deferred DH2Q create on tree->pending_creates
            * (see the comment there): pending_link chains the list, and
            * pending_linked says whether this request is currently on it.  The
            * client GUID is snapshotted so the replay lookup can match
            * Open.ClientGuid without touching the (possibly gone) connection. */
            struct chimera_smb_request        *pending_link;
            uint8_t                            pending_linked;
            uint8_t                            pending_client_guid[16];
            uint8_t                            r_is_directory;
            uint32_t                           r_granted_access;
            uint32_t                           r_maximal_access;
            /* Set once r_granted_access is resolved for this open, before its
            * share-mode claim is placed (chimera_smb_create_claim_access). */
            uint8_t                            r_granted_valid;
            /* Deferred-response park (MS-SMB2 3.3.5.9 pending-open): when this open
             * triggered an ack-required lease break, its SUCCESS response is held
             * (via the async-interim path; the request links on conn->parked_
             * requests) until the holder acknowledges.  park_fh identifies the file
             * whose break it awaits (resumed when that file's caching leases
             * settle -- chimera_smb_create_resume_parked). */
            uint8_t                            park_fh[CHIMERA_VFS_FH_SIZE];
            uint8_t                            park_fh_len;
            uint64_t                           park_fh_hash;
            /* This parked open is a delete-on-close namespace mutation waiting
             * only for its triggered break to be NOTIFIED (sent on the wire),
             * not acked -- the holder need never ack.  Resumed when the file's
             * break leaves the pending-notify state, vs. park_fh's caching
             * leases settling for an ordinary ack-required park.  (smb2.lease.
             * unlink cross-connection ordering.) */
            uint8_t                            park_on_notify;
            /* This park is counted in the file state's break_waiters, so the
             * claim layer knows an opener is blocked on that break (see
             * chimera_vfs_claim_break_waiter_add).  Set at park, cleared by the
             * first path that retires the park -- resume, deadline, CANCEL or
             * connection teardown -- so the count is symmetric however the wait
             * ends. */
            uint8_t                            break_waiter_counted;
            /* Durable-reconnect retry: a reclaim that finds its handle still
             * flagged live (the previous connection's disconnect has not yet
             * been processed -- a cross-connection race) re-arms a short timer
             * and re-attempts the claim until the handle is parked or this
             * many attempts elapse. */
            uint16_t                           reconnect_retries;
            /* Deferred parent directory-lease content break: when a conflicting
             * open parks on a FILE caching break (overwrite), its parent
             * dir-lease content break must be SEQUENCED after the file break is
             * acked — so it is emitted on resume, not before the park (MS-SMB2;
             * smbtorture dirlease.overwrite expects break-then-ack-then-break).
             * The parent_handle is kept alive across the park for the emit. */
            uint8_t                            dir_break_pending;
            uint8_t                            dir_break_has_skip;
            uint32_t                           dir_break_action;
            uint64_t                           dir_break_skip_lo;
            uint64_t                           dir_break_skip_hi;
            /* A non-FILE_OPEN_REPARSE_POINT create that stops on a symbolic-link
             * leaf returns STATUS_STOPPED_ON_SYMLINK with a SymbolicLinkError
             * Response body (MS-SMB2 2.2.2.2.1) carrying the link target.  The
             * target is read back from the link and stashed here for the error
             * reply builder (smb.c); r_symlink_error gates the body emission. */
            uint8_t                            r_symlink_error;
            uint8_t                            r_symlink_relative;
            uint16_t                           r_symlink_target_len;
            /* UnparsedPathLength (bytes, UTF-16) for the SymbolicLinkError
             * Response: 0 for a final-component symlink, and the "/"+name suffix
             * for an intermediate (parent-path) symlink so the client resolves
             * the mid-path link and retries rather than seeing a bare ELOOP. */
            uint16_t                           r_symlink_unparsed;
            char                               r_symlink_target[CHIMERA_VFS_PATH_MAX];
            struct chimera_vfs_open_handle    *r_symlink_handle;
        } create;

        struct  {
            uint16_t                        flags;
            struct chimera_smb_file_id      file_id;
            struct chimera_smb_open_file   *open_file;
            struct chimera_vfs_open_handle *parent_handle;
            struct chimera_vfs_doc_info     doc_info;
            struct chimera_smb_attrs        r_attrs;
            /* Releases the clusters a truncating handle kept reserved. */
            struct chimera_vfs_attrs        trim_attrs;
        } close;

        struct {
            uint64_t                        offset;
            uint32_t                        length;
            uint32_t                        channel;
            uint32_t                        remaining;
            uint32_t                        flags;
            uint32_t                        niov;
            uint32_t                        num_rdma_elements;
            uint32_t                        pending_rdma_reads;
            uint32_t                        r_rdma_status;
            struct chimera_smb_file_id      file_id;
            struct chimera_smb_open_file   *open_file;
            /* Holds what is put back after a write: the pre-write mtime and
             * ctime of a handle that took control of them, and ARCHIVE
             * (chimera_vfs_setattr keeps this pointer across the async call,
             * so it must live in the request). */
            struct chimera_vfs_attrs        restore_attrs;
            struct chimera_smb_rdma_element rdma_elements[CHIMERA_SMB_MAX_RDMA_ELEMENTS];
            struct evpl_iovec               iov[256];
            struct evpl_iovec               chunk_iov[256];

        } write;

        struct {
            uint8_t                         flags;
            uint32_t                        length;
            uint32_t                        niov;
            uint64_t                        offset;
            uint32_t                        minimum;
            uint32_t                        channel;
            uint32_t                        remaining;
            uint32_t                        r_length;
            uint32_t                        num_rdma_elements;
            uint32_t                        pending_rdma_writes;
            uint32_t                        r_rdma_status;
            struct chimera_smb_file_id      file_id;
            struct chimera_smb_open_file   *open_file;
            struct chimera_smb_rdma_element rdma_elements[CHIMERA_SMB_MAX_RDMA_ELEMENTS];
            /* Puts back an explicitly set access time after the read. */
            struct chimera_vfs_attrs        restore_attrs;
            struct evpl_iovec               iov[256];
            struct evpl_iovec               chunk_iov[256];
        } read;

        struct {
            struct chimera_smb_file_id    file_id;
            struct chimera_smb_open_file *open_file;
        } flush;

        struct {
            struct chimera_smb_file_id     file_id;
            struct chimera_smb_open_file  *open_file;
            uint16_t                       lock_count;
            uint32_t                       lock_sequence;
            /* First lock element, kept for the common LockCount==1 path. */
            uint64_t                       l_offset;
            uint64_t                       l_length;
            uint32_t                       l_flags;
            /* All elements of a multi-element (LockCount>1) request.  A request
             * carrying more than CHIMERA_SMB_LOCK_MAX_ELEMENTS is rejected with
             * INVALID_PARAMETER (lock_too_many set by the parser). */
#define CHIMERA_SMB_LOCK_MAX_ELEMENTS 16
            struct {
                uint64_t offset;
                uint64_t length;
                uint32_t flags;
            }                              elements[CHIMERA_SMB_LOCK_MAX_ELEMENTS];
            bool                           lock_too_many;
            struct chimera_smb_lock_entry *entry;  /* live for the in-flight acquire */
            /* Blocking-lock (MS-SMB2 3.3.5.14) park state.  Set once a contended
             * LOCK without FAIL_IMMEDIATELY emits its STATUS_PENDING interim and
             * parks on the VFS pending-acquire queue.  The grant callback may fire
             * on ANOTHER thread (whoever released the conflicting range); it stashes
             * resume_status and enqueues the request on its owning thread's
             * lock_resume_head via lock_resume_next, then rings the resume doorbell.
             * The owning thread drains the queue, retires the interim, and completes
             * with resume_status.  parked stays set from interim until completion so
             * the close / teardown abort path can find and cancel it. */
            uint8_t                        parked;
            uint32_t                       resume_status;
            struct chimera_smb_request    *lock_resume_next;
            /* MS-SMB2 3.3.5.14 LockSequence replay bucket for this single-element
             * request: 1..64 when replay detection is active for the open and the
             * client supplied a valid bucket, else 0 (no caching).  Captured at
             * handler entry; the status of a non-replayed op is written back into
             * open_file->lock_seq_* under this bucket at completion. */
            uint8_t                        seq_bucket;
            uint8_t                        seq_index;
        } lock;

        struct {
            /* Discriminated by request_struct_size: 24 = legacy oplock
             * ack (§2.2.24.1); 36 = lease ack (§2.2.24.2). */
            bool                       is_lease;
            /* Legacy oplock ack fields. */
            uint8_t                    oplock_level;
            struct chimera_smb_file_id file_id;
            /* Lease ack fields. */
            uint8_t                    lease_key[16];
            uint8_t                    lease_state;
            uint32_t                   lease_flags;
        } oplock_break;

        struct {
            uint32_t                        ctl_code;
            struct chimera_smb_file_id      file_id;
            uint32_t                        input_offset;
            uint32_t                        input_count;
            uint32_t                        max_input_response;
            uint32_t                        output_offset;
            uint32_t                        output_count;
            uint32_t                        max_output_response;
            uint32_t                        input_niov;
            uint32_t                        flags;
            /* Validate Negotiate Info fields */
            uint32_t                        vni_capabilities;
            uint8_t                         vni_guid[16];
            uint8_t                         vni_security_mode;
            uint16_t                        vni_dialect_count;
            uint16_t                        vni_dialects[SMB2_MAX_DIALECTS];
            /* Response fields */
            uint32_t                        r_capabilities;
            uint8_t                         r_guid[16];
            uint8_t                         r_security_mode;

            uint16_t                        r_dialect;
            struct evpl_iovec               input_iov[64];
            struct evpl_iovec               output_iov;
            /* Reparse point fields */
            struct chimera_smb_open_file   *rp_open_file;
            struct chimera_vfs_open_handle *rp_parent_handle;
            uint32_t                        rp_reparse_tag;
            uint64_t                        rp_nfs_type;
            uint32_t                        rp_device_major;
            uint32_t                        rp_device_minor;
            int                             rp_target_len;
            char                            rp_target[CHIMERA_VFS_PATH_MAX];
            struct chimera_vfs_attrs        rp_set_attr;
            /* SET_REPARSE replaces the original object with a freshly-created
             * special file (symlink/device); its file handle is captured here so
             * the open's VFS handle can be re-bound to the new inode, keeping the
             * client's open valid for a following GET_REPARSE / handle op. */
            uint8_t                         rp_new_fh[CHIMERA_VFS_FH_SIZE + 16];
            uint32_t                        rp_new_fh_len;
            /* GET response buffer.  Sized for the largest layout: a SYMLINK-tag
             * SYMBOLIC_LINK_REPARSE_BUFFER (20-byte header + Substitute and Print
             * names, each up to the full UTF-16 target). */
            uint8_t                         rp_response[20 + (CHIMERA_VFS_PATH_MAX - 1) * 2 * 2];
            int                             rp_response_len;
            /* A reparse point of any other tag is kept verbatim (the whole
             * REPARSE_[GUID_]DATA_BUFFER, staged in rp_response by the parser)
             * as the file's chimera.reparse xattr.  rp_existing holds the one
             * already on the file while a SET/DELETE checks it; rp_dos and
             * rp_isdir carry the file's state between the async steps. */
            uint8_t                         rp_generic;
            uint32_t                        rp_generic_len;
            uint8_t                         rp_guid[16];
            uint16_t                        rp_data_len;
            uint8_t                        *rp_existing;
            uint32_t                        rp_dos;
            uint8_t                         rp_isdir;
            uint8_t                         rp_dir_nonempty;
            /* SET_SPARSE / SET_ZERO_DATA / QUERY_ALLOCATED_RANGES fields */
            struct chimera_smb_open_file   *sp_open_file;
            uint8_t                         sp_set_sparse;
            uint64_t                        sp_zero_offset;
            uint64_t                        sp_zero_beyond;
            uint64_t                        sp_qar_offset;
            uint64_t                        sp_qar_length;
            uint64_t                        sp_qar_end;
            uint64_t                        sp_qar_cursor;
            uint64_t                        sp_qar_data_start;
            uint32_t                        sp_qar_count;
            struct chimera_vfs_attrs        sp_set_attr;
#define CHIMERA_SMB_QAR_MAX 256
            struct {
                uint64_t offset;
                uint64_t length;
            }                               sp_qar_ranges[CHIMERA_SMB_QAR_MAX];
            /* SRV_REQUEST_RESUME_KEY / SRV_COPYCHUNK fields */
            struct chimera_smb_open_file   *cc_src_open_file;
            struct chimera_smb_open_file   *cc_dst_open_file;
            struct chimera_smb_file_id      cc_src_file_id;
            uint32_t                        cc_chunk_count;
            uint32_t                        cc_chunk_idx;
            uint32_t                        cc_chunks_written;
            /* SRV_COPYCHUNK_RESPONSE.ChunkBytesWritten: 0 on success, but on a
             * limit violation it carries MaxChunkSize so the client resubmits
             * within bounds (MS-SMB2 3.3.5.15.6). */
            uint32_t                        cc_chunk_bytes;
            uint64_t                        cc_total_written;
            /* Source file size, fetched before copying so an out-of-range chunk
             * (src_offset + length beyond EOF) can be rejected with
             * STATUS_INVALID_VIEW_SIZE (MS-SMB2 3.3.5.15.6). */
            uint64_t                        cc_src_size;
            /* When set, the COPYCHUNK error reply (STATUS_INVALID_PARAMETER on a
             * limit violation or STATUS_INVALID_VIEW_SIZE past EOF, MS-SMB2
             * 2.2.32.1/3.3.5.15.6) is still emitted as a full IOCTL Response
             * whose 12-byte output buffer carries a SRV_COPYCHUNK_RESPONSE
             * (progress/limits) so the client can react and resubmit. */
            uint8_t                         cc_limit_response;
#define CHIMERA_SMB_COPYCHUNK_MAX 256
            struct {
                uint64_t src_offset;
                uint64_t dst_offset;
                uint32_t length;
            }                               cc_chunks[CHIMERA_SMB_COPYCHUNK_MAX];
            /* FSCTL_CREATE_OR_GET_OBJECT_ID response buffer (MS-FSCC 2.4.28
             * FILE_OBJECTID_BUFFER, type 1): ObjectId(16) + BirthVolumeId(16)
             * + BirthObjectId(16) + DomainId(16) = 64 bytes. */
            uint8_t                         oid_buffer[64];
            /* SET_OBJECT_ID / SET_OBJECT_ID_EXTENDED input (64 / 48 bytes), the
             * file's open handle and the share root's (which indexes the
             * volume's object IDs) while the request runs. */
            /* FSCTL_GET_RETRIEVAL_POINTERS: STARTING_VCN_INPUT_BUFFER and the
             * RETRIEVAL_POINTERS_BUFFER answer (one extent). */
            uint64_t                        rpt_vcn;
            uint8_t                         rpt_out[32];
            uint8_t                         oid_in[64];
            struct chimera_smb_open_file   *oid_open_file;
            struct chimera_vfs_open_handle *oid_root;
            char                            oid_index_name[64];
            /* FSCTL_LMR_REQUEST_RESILIENCY (NETWORK_RESILIENCY_REQUEST,
             * MS-SMB2 2.2.31.3): requested resiliency Timeout in milliseconds. */
            uint32_t                        rr_timeout_ms;
            /* FSCTL_DUPLICATE_EXTENTS_TO_FILE (DUPLICATE_EXTENTS_DATA, MS-FSCC
             * 2.3.8 / MS-SMB2 2.2.31.1.1): SourceFileID(16) is an SMB2 FileId,
             * SourceFileOffset(8), TargetFileOffset(8), ByteCount(8). */
            struct chimera_smb_file_id      de_src_file_id;
            uint64_t                        de_src_offset;
            uint64_t                        de_dst_offset;
            uint64_t                        de_length;
            struct chimera_smb_open_file   *de_src_open_file;
            struct chimera_smb_open_file   *de_dst_open_file;
            /* Destination file size, fetched before the source so the dest
             * range can be validated against EOF (dup_extents must not extend
             * the destination). */
            uint64_t                        de_dst_size;
            uint8_t                         de_dst_sparse;
            /* Set once the zero-copy clone has fallen back to copy_range, so the
             * completion callback doesn't loop the fallback again. */
            uint8_t                         de_copy_fallback;
            /* FSCTL_OFFLOAD_READ / FSCTL_OFFLOAD_WRITE (ODX, MS-FSCC 2.3.79-82).
             * The 512-byte STORAGE_OFFLOAD_TOKEN is self-describing: it encodes
             * the source open's FileId, the OFFLOAD_READ base offset, and the
             * valid transfer length, so OFFLOAD_WRITE resolves the source the
             * same way COPYCHUNK resolves a resume key (no server-side token
             * table needed). */
            uint64_t                        od_file_offset;
            uint64_t                        od_copy_length;
            uint64_t                        od_transfer_offset;
            uint64_t                        od_transfer_length;
            struct chimera_smb_file_id      od_src_file_id;
            struct chimera_smb_open_file   *od_src_open_file;
            struct chimera_smb_open_file   *od_dst_open_file;
            uint8_t                         od_copy_fallback;
            uint8_t                         od_token[512];
            /* FSCTL_FILE_LEVEL_TRIM (MS-FSCC 2.3.75): Key must be 0; we
             * acknowledge the (advisory) trim of NumRanges ranges. */
            uint32_t                        tr_key;
            uint32_t                        tr_num_ranges;
            /* FSCTL_GET/SET_INTEGRITY_INFORMATION (MS-FSCC 2.3.54/2.3.55): the
             * checksum algorithm + flags carried in/out of the request. */
            uint16_t                        ii_algo;
            uint32_t                        ii_flags;
        } ioctl;
        struct {
            uint8_t                         info_type;
            uint8_t                         info_class;
            uint32_t                        addl_info;
            uint32_t                        flags;
            uint32_t                        output_length;
            /* Client-supplied OutputBufferLength (max bytes the client will
             * accept) and the info level's fixed minimum size, used to answer
             * INFO_LENGTH_MISMATCH / BUFFER_OVERFLOW before marshalling. */
            uint32_t                        max_response_size;
            uint32_t                        min_length;
            /* The reply was cut to max_response_size: it still carries the
             * part that fits, and completes STATUS_BUFFER_OVERFLOW. */
            int                             truncated;
            struct chimera_smb_file_id      file_id;
            struct chimera_smb_attrs        r_attrs;
            struct chimera_smb_fs_attrs     r_fs_attrs;
            struct chimera_smb_open_file   *open_file;
            /* Security descriptor built in the getattr callback and emitted by
             * the reply builder (SMB2_INFO_SECURITY). */
            uint8_t                         sec_buf[4096];
            uint32_t                        sec_buf_len;
            /* When the SD references identities not yet in the cache, the
             * getattr'd owner/group/mode + ACL are copied here so the SD can be
             * built after an async identity resolve completes (the live attrs
             * are only valid during the getattr callback). */
            uint32_t                        sd_uid;
            uint32_t                        sd_gid;
            uint32_t                        sd_mode;
            int                             sd_has_acl;
            int                             sd_pending;
            uint8_t                         sd_acl_storage[sizeof(struct chimera_acl) +
                                                           64 * sizeof(struct chimera_ace)];
            /* The stored native owner / group SIDs, copied out with the rest
             * (len 0 = none stored). */
            struct chimera_sid              sd_owner_sid;
            struct chimera_sid              sd_group_sid;
            /* FileStreamInformation: the packed VFS list_streams records are
             * held here from the list_streams callback until the reply builder
             * emits them as MS-FSCC FILE_STREAM_INFORMATION entries.
             * stream_base_handle is a temporary handle on the base file. */
            struct chimera_vfs_open_handle *stream_base_handle;
            uint32_t                        stream_record_len;
            uint32_t                        stream_record_count;
            uint8_t                         stream_records[4096];
            /* FILE_FULL_EA_INFORMATION query: stream_base_handle is reused as the
             * EA enumeration handle and stream_records holds the listed user.*
             * names.  Values are fetched one at a time and the wire FULL_EA list
             * is built into ea_out (malloc'd, freed by the reply emitter on
             * success or by the finish path on error). */
            uint8_t                        *ea_out;
            uint32_t                        ea_out_len;
            uint32_t                        ea_out_cap;
            uint32_t                        ea_last_off;
            const char                     *ea_cursor;
            /* The client's FILE_GET_EA_INFORMATION list (InputBuffer), when it
             * names the EAs to return; ea_in_off walks it.  Without a list the
             * user.* names are scanned from index ea_start (0-based), ea_index
             * counting the names passed so far; ea_single stops after one entry
             * (SL_RETURN_SINGLE_ENTRY) and ea_returned counts entries emitted. */
            uint8_t                         ea_in[4096];
            uint32_t                        ea_in_len;
            uint32_t                        ea_in_off;
            uint32_t                        ea_start;
            uint32_t                        ea_index;
            uint32_t                        ea_returned;
            uint8_t                         ea_single;
            /* The client-facing name of the entry whose value is being fetched. */
            const char                     *ea_name;
            uint32_t                        ea_name_len;
        } query_info;

        struct {
            uint8_t                            info_type;
            uint8_t                            info_class;
            uint32_t                           buffer_length;
            uint16_t                           buffer_offset;
            uint32_t                           addl_info;
            uint32_t                           flags;
            struct chimera_smb_open_file      *open_file;
            struct chimera_vfs_open_handle    *parent_handle;
            struct chimera_smb_file_id         file_id;
            struct chimera_smb_attrs           attrs;
            struct chimera_vfs_attrs           vfs_attrs;
            /* VFS notify event(s) the set_info callback fires on the parent on
             * success.  0 => default to ATTRS_CHANGED; EndOfFile/Allocation set
             * SIZE_CHANGED|FILE_MODIFIED so a FILE_NOTIFY_CHANGE_SIZE watch
             * fires (smb2.change_notify ChangeSize). */
            uint32_t                           notify_mask;
            /* FileBasicInformation: this set moves the ChangeTime only if it
             * really changes the attributes, which is known once the stored
             * ones are read. */
            uint8_t                            ctime_follows_attrs;
            /* FileDispositionInformation: the open's disposition_clears when the
             * checks that precede the mark began. */
            uint32_t                           disposition_clears;
            /* FileDispositionInformation: the reference held on the open's VFS
             * handle while the checks that precede the mark run. */
            struct chimera_vfs_open_handle    *disposition_handle;
            uint8_t                            disposition_dir_nonempty;
            /* Rename information */
            struct chimera_smb_rename_info     rename_info;
            /* Destination-parent share check (MS-FSA 2.1.5.15.12
             * FileRenameInformation): a transient share probe (access=W,
             * deny=D) on the dst parent.  An open of the parent that does not
             * share write, or that holds DELETE, conflicts with it; when that
             * open holds a directory lease, the probe triggers the HANDLE break
             * (RH->R) and parks the rename until the holder closes (GRANTED ->
             * rename proceeds) or keeps its handle (DENIED ->
             * SHARING_VIOLATION).  dirlease.rename_dst_parent,
             * rename.no_share_delete_no_delete_access. */
            struct chimera_vfs_claim           dp_probe;
            struct chimera_vfs_file_state     *dp_file_state;
            struct chimera_vfs_pending_acquire dp_ticket;
            uint8_t                            dp_probe_active;
            /* Directory-rename contained-open recall
             * (smb2.lease.rename_dir_openfile): renaming a directory breaks the
             * handle leases of files open INSIDE it.  readdir the source dir
             * collecting children that have a live (non-implicit) share holder,
             * recall each one's caching lease (RH->R) one at a time so a
             * well-behaved holder closes, then fail the rename ACCESS_DENIED if
             * any holder kept the file open.  Only the source-is-a-directory
             * path enters this; file renames skip it entirely. */
            struct chimera_smb_rename_recall  *recall_children; /* malloc'd */
            uint32_t                           recall_child_count;
            uint32_t                           recall_child_cap;
            uint32_t                           recall_child_idx;
            /* Cookie of the last entry the scan's readdir callback saw; the
             * scan's next pass resumes after it. */
            uint64_t                           recall_readdir_cookie;
            uint8_t                            recall_deny;
            /* Second enumeration pass: after the contained holders have been
             * broken and released, re-scan for a child opened DURING the break
             * wave (which races the rename and must deny it). */
            uint8_t                            recall_final;
            /* Security descriptor buffer for SMB2_INFO_SECURITY */
            uint8_t                            sec_buf[4096];
            uint32_t                           sec_buf_len;
            /* Outstanding async identity resolves before the SD is decoded for
             * the final time (fan-out join guard). */
            int                                sd_pending;
            /* Backing storage for the canonical ACL decoded from the incoming
             * security descriptor; vfs_attrs.va_acl points here. */
            uint8_t                            acl_storage[sizeof(struct chimera_acl) +
                                                           64 * sizeof(struct chimera_ace)];
            /* Native owner / group SIDs decoded from the descriptor when they
             * resolved through the identity authority; vfs_attrs.va_owner_sid
             * / va_group_sid point here so the backend stores them. */
            struct chimera_sid                 owner_sid;
            struct chimera_sid                 group_sid;
            /* FILE_FULL_EA_INFORMATION set: the client's EA buffer is captured
             * in parse (malloc'd, freed at completion) and applied one EA at a
             * time in an async set_xattr/remove_xattr loop.  ea_list holds the
             * object's existing user.* names so each set can reuse an existing
             * case-variant's spelling (Samba canonicalize_ea_name); ea_name is
             * the "user."+name built for the in-flight op. */
            uint8_t                           *ea_buf;
            uint32_t                           ea_buf_len;
            uint32_t                           ea_off;
            uint8_t                            ea_list[4096];
            uint32_t                           ea_list_len;
            uint32_t                           ea_list_count;
            char                               ea_name[CHIMERA_VFS_XATTR_NAME_MAX];
            uint32_t                           ea_name_len;
        } set_info;

        struct {
            uint8_t                       info_class;
            uint8_t                       flags;
            uint32_t                      file_index;
            uint8_t                       eof;
            uint16_t                      pattern_len;
            struct chimera_smb_file_id    file_id;
            uint16_t                      pattern_length;
            uint32_t                      output_length;
            uint32_t                      max_output_length;
            struct evpl_iovec             iov;
            struct chimera_smb_open_file *open_file;
            uint32_t                     *last_file_offset;
            /* Where the last entry's name ends: the reply stops there, not at
             * the alignment padding that would precede a further entry. */
            uint32_t                      last_entry_end;
            char                          pattern[SMB_FILENAME_MAX];
        } query_directory;

        struct {
            uint32_t                        completion_filter;
            uint16_t                        flags;
            uint32_t                        output_buffer_length;
            int                             watch_tree;
            struct chimera_smb_file_id      file_id;
            struct chimera_smb_open_file   *open_file;
            int                             nevents;
            int                             overflowed;
            struct chimera_vfs_notify_event events[16];
        } change_notify;
    };
};

#define CHIMERA_SMB_COMPOUND_MAX_REQUESTS 64
struct chimera_smb_compound {
    int                                num_requests;
    int                                complete_requests;
    /* Set when this compound arrived wrapped in a TRANSFORM header; its reply
     * MUST then be encrypted (MS-SMB2 §3.3.4.1.4). */
    int                                received_encrypted;
    /* Half-close the connection once this compound's reply is sent: an
     * element failed to parse and soft_fail_bad_req is off. */
    int                                finish_after_reply;
    uint64_t                           saved_session_id;
    uint64_t                           saved_tree_id;
    struct chimera_smb_file_id         saved_file_id;
    struct chimera_smb_session_handle *saved_session_handle;
    struct chimera_smb_tree           *saved_tree;
    struct chimera_server_smb_thread  *thread;
    struct chimera_smb_conn           *conn;
    /* conn->generation at compound creation; see the conn field. */
    uint64_t                           conn_generation;
    struct chimera_smb_compound       *next;
    struct otel_span                   otel;        /* compound (aggregate) span */
    struct otel_span                   op_otel;     /* current request span, child of otel */
    int                                op_span_active;
    struct chimera_smb_request        *requests[CHIMERA_SMB_COMPOUND_MAX_REQUESTS];
};

/*
 * Reject a request whose body is malformed.  Rather than tearing down the
 * transport, mark it PARSE_FAILED with an SMB2 status; the dispatcher then
 * completes it -- in order within the compound -- as an error reply (see
 * CHIMERA_SMB_REQUEST_FLAG_PARSE_FAILED).  Returns 0 so the compound parse loop
 * keeps walking the remaining (independently framed) elements.
 */
static inline int
chimera_smb_parse_reject(
    struct chimera_smb_request *request,
    uint32_t                    status)
{
    request->status = status;
    request->flags |= CHIMERA_SMB_REQUEST_FLAG_PARSE_FAILED;
    return 0;
} /* chimera_smb_parse_reject */

/*
 * Advance the cursor to a client-supplied absolute offset (measured, like all
 * SMB2 *Offset fields, from the start of this request's SMB2 header, which is
 * where the per-element cursor's `consumed` is rebased to 0).  Rejects offsets
 * that point backward (into already-parsed bytes) or beyond the message window.
 * Returns 0 on success, -1 if the offset is out of range.
 */
static inline int
smb_cursor_seek_to(
    struct evpl_iovec_cursor *cursor,
    uint32_t                  target_offset)
{
    int consumed = evpl_iovec_cursor_consumed(cursor);

    if (target_offset < (uint32_t) consumed) {
        return -1;
    }

    return evpl_iovec_cursor_try_skip(cursor, (int) (target_offset - (uint32_t) consumed));
} /* smb_cursor_seek_to */

struct chimera_smb_session_handle {
    uint64_t                           session_id;
    struct chimera_smb_session        *session;
    uint8_t                            signing_key[16];
    uint8_t                            enc_key[32];
    uint8_t                            dec_key[32];
    size_t                             enc_key_len;
    uint16_t                           cipher_id;
    /* Set when this handle represents an additional channel bound to an
     * existing session (a successful SMB2_SESSION_FLAG_BINDING session setup),
     * so its teardown decrements session->num_channels. */
    uint8_t                            bound_channel;
    /* Set when this connection legitimately owns a channel of the session:
     * either the session was established (or re-authenticated) on this
     * connection, or a SMB2_SESSION_FLAG_BINDING session setup completed here.
     * A handle attached by the dispatcher's global-session lookup (so a
     * binding SESSION_SETUP can be resolved and its responses signed with the
     * session key) starts at 0; any non-SESSION_SETUP request arriving through
     * such a handle is answered STATUS_USER_SESSION_DELETED (MS-SMB2
     * 3.3.5.2.9, Samba bug 14512). */
    uint8_t                            is_channel;
    /* Set once the handle is taken off its connection for good
     * (chimera_smb_conn_remove_session_handle).  A request of a compound
     * resolved its session handle when the compound was parsed, so one whose
     * turn comes after that point still holds this handle: it is answered
     * STATUS_USER_SESSION_DELETED instead of being run
     * (chimera_smb_compound_advance).  The handle then goes back to the
     * thread's pool, and the flag is cleared when another logon takes it
     * from there: from that point such a request tells it by the session id
     * the handle now carries. */
    uint8_t                            closing;
    struct UT_hash_handle              hh;
    struct chimera_smb_session_handle *next;
#ifdef CHIMERA_HAVE_GSSAPI
    gss_ctx_id_t                       ctx;
#endif // ifdef CHIMERA_HAVE_GSSAPI
};

#define CHIMERA_SMB_CONN_FLAG_SIGNING_REQUIRED      0x01
#define CHIMERA_SMB_CONN_FLAG_SMB_DIRECT_NEGOTIATED 0x02
/* A non-anonymous (real user/guest) session has been established on this
 * connection, lifting it out of the MS-SMB2 "constrained connection" state.
 * Until then the connection has only ever carried null (anonymous) sessions and
 * MUST reject SMB3-encrypted traffic by resetting (smb2.session.anon-
 * encryption1): a null session holds no key, so an encrypted request on an
 * exclusively-anonymous connection is invalid.  Once a real session exists, an
 * (otherwise unenforced) encrypted request on a null session is decrypted with
 * the null session's zero-derived key like any other (anon-encryption2). */
#define CHIMERA_SMB_CONN_FLAG_AUTHENTICATED         0x04

/* MS-SMB2 3.3.5.2.9: "If the server implements the SMB 3.x dialect family,
 * Connection.ConstrainedConnection is TRUE and AllowAnonymousAccess is FALSE,
 * the server MUST disconnect the connection."  A connection is constrained
 * until a non-anonymous logon succeeds on it (3.3.1.7), i.e. until
 * CHIMERA_SMB_CONN_FLAG_AUTHENTICATED is set; the flag is never cleared.  The
 * rule belongs to verifying a request's session.  NEGOTIATE and SESSION_SETUP
 * never do that.  ECHO does when it is signed, or unencrypted with a non-zero
 * SessionId (3.3.5.17); CANCEL does when it is signed (3.3.5.16).
 * `hdr_flags` and `session_id` are the request's SMB2 header Flags and
 * SessionId; `received_encrypted` is whether it arrived in a TRANSFORM
 * header.  Returns 1 when the request must close the connection. */
static inline int
chimera_smb_conn_constrained_refused(
    int      allow_anonymous_access,
    uint32_t conn_flags,
    uint16_t command,
    uint32_t hdr_flags,
    uint64_t session_id,
    int      received_encrypted)
{
    if (allow_anonymous_access ||
        (conn_flags & CHIMERA_SMB_CONN_FLAG_AUTHENTICATED)) {
        return 0;
    }

    switch (command) {
        case SMB2_NEGOTIATE:
        case SMB2_SESSION_SETUP:
            return 0;
        case SMB2_ECHO:
            return (hdr_flags & SMB2_FLAGS_SIGNED) ||
                   (!received_encrypted && session_id != 0);
        case SMB2_CANCEL:
            return (hdr_flags & SMB2_FLAGS_SIGNED) != 0;
        default:
            return 1;
    } /* switch */
} /* chimera_smb_conn_constrained_refused */

/* Whether `share` refuses a session with `session_flags`: a null session
 * (anonymous logon) reaches a disk share only when that share allows it
 * (anonymous_access).  `share` NULL is IPC$, open to every session.  Asked at
 * TREE_CONNECT (chimera_smb_tree_connect_admit) and again at each CREATE on
 * a tree, since a session can turn anonymous by re-authenticating after its
 * trees were connected. */
static inline int
chimera_smb_share_refuses_session(
    uint32_t                        session_flags,
    const struct chimera_smb_share *share)
{
    return (session_flags & CHIMERA_SMB_SESSION_NULL) && share &&
           !share->anonymous_access;
} /* chimera_smb_share_refuses_session */

/* Bits identifying which negotiate contexts the client sent (and that we
 * accepted on the wire). Phase 0 records this so unit tests can assert
 * dispatch behavior; Phase 2/4/5 will consume conn->negotiated.* values. */
#define CHIMERA_SMB_NEGOTIATE_CTX_PREAUTH        (1u << 0)
#define CHIMERA_SMB_NEGOTIATE_CTX_ENCRYPTION     (1u << 1)
#define CHIMERA_SMB_NEGOTIATE_CTX_COMPRESSION    (1u << 2)
#define CHIMERA_SMB_NEGOTIATE_CTX_NETNAME        (1u << 3)
#define CHIMERA_SMB_NEGOTIATE_CTX_TRANSPORT      (1u << 4)
#define CHIMERA_SMB_NEGOTIATE_CTX_RDMA_TRANSFORM (1u << 5)
#define CHIMERA_SMB_NEGOTIATE_CTX_SIGNING        (1u << 6)

struct chimera_smb_notify_request;
struct chimera_smb_lsarpc_pending;


/* Ceiling on the credit balance the server will let a single connection
 * accumulate.  A response grants the credits the client asked for, but never so
 * many that the client's balance would exceed this -- otherwise a client that
 * keeps requesting more (smb2.credits async flood requests 1,2,3,...) would
 * overflow its 16-bit credit window and fault the connection.  Matches Samba's
 * default `smb2 max credits`; the credits.c tests require >= 8192 grantable.
 * Defined here (ahead of struct chimera_smb_conn) because the connection's
 * sequence-window bitmap is sized to it. */
#define CHIMERA_SMB_MAX_CREDITS                  8192

/* The most iovecs the buffer an SMB Direct request is reassembled into may
 * span: one per libevpl buffer it fills, since evpl_iovec_alloc starts a
 * fresh buffer rather than use the rest of a part-used one.  A request of
 * SMB_DIRECT_MAX_FRAGMENTED_SIZE (1 MiB) takes one iovec with the daemon's
 * 8 MiB buffer_size or libevpl's 2 MiB default, and 16 covers a buffer_size
 * down to 64 KiB.  Defined here (ahead of struct chimera_smb_conn) because
 * the connection holds the iovecs. */
#define SMB_DIRECT_REASSEMBLY_MAX_IOV            16

/* An SMB Direct reply that is waiting for send credits
 * (chimera_smb_direct_send_reply): the reply's iovecs, which it owns, its
 * payload length, and how much of the payload has gone out in fragments
 * already. */
struct chimera_smb_direct_tx {
    struct chimera_smb_direct_tx *next;
    int                           niov;
    int                           length;
    int                           sent;
    struct evpl_iovec             iov[];
};

/* Why an empty SMB Direct message is owed to the peer (rdma_empty_owed): it
 * asked for a prompt response, or it is running low on credits. */
#define SMB_DIRECT_OWE_RESPONSE 0x01
#define SMB_DIRECT_OWE_GRANT    0x02

struct chimera_smb_conn {
#ifdef CHIMERA_HAVE_GSSAPI
    OM_uint32                          gss_major;
    OM_uint32                          gss_minor;
    OM_uint32                          gss_flags;
    gss_ctx_id_t                       nascent_ctx;
    gss_buffer_desc                    gss_output;
#endif // ifdef CHIMERA_HAVE_GSSAPI
    struct smb_ntlm_ctx                ntlm_ctx;
    struct smb_gssapi_ctx              gssapi_ctx;
    uint8_t                           *ntlm_output;
    size_t                             ntlm_output_len;
    unsigned int                       flags;
    /* Set under the owning thread's lease_break_lock while conn_free drains
     * this connection's queued lease-break notifications, so a break_cb racing
     * on another thread does not enqueue a send for a connection whose bind is
     * being torn down.  Reset on reuse in chimera_smb_conn_alloc. */
    uint8_t                            lease_break_tearing_down;
    /* Set at the very start of disconnect processing (EVPL_NOTIFY_DISCONNECTED),
     * BEFORE the heavyweight session/tree teardown that parks this connection's
     * durable handles.  A conflicting CREATE racing into that window on another
     * connection (the disconnect-vs-conflicting-open race: the durable holder's
     * share reservation is still live because its disconnect has not yet parked
     * it) reads this through the durable registry to tell "this durable's owner
     * is gone, it will yield -- retry briefly" from "a genuinely-live durable
     * holder -- real SHARING_VIOLATION".  Cleared on reuse in conn_alloc. */
    uint8_t                            disconnecting;
    /* Set when the SERVER half-closes this connection itself (evpl_finish on
     * the unparseable-request path).  That is a flush-then-close: replies
     * already in flight must still reach the client.  evpl_bind_is_closing()
     * cannot distinguish our own half-close from a peer FIN -- it reports
     * EVPL_BIND_FINISH, EVPL_BIND_PENDING_CLOSED and EVPL_BIND_CLOSED alike --
     * so the reply-drop guard consults this to keep the peer-initiated cases
     * dropping while letting our own graceful close flush.  Cleared on reuse in
     * conn_alloc. */
    uint8_t                            finishing;
    /* A request failed to parse on this connection with soft_fail_bad_req
     * off: it is to be half-closed once that compound's reply is sent, which
     * may wait on a request ahead of the failed one (a blocking LOCK, a pipe
     * READ).  Until then no further SMB2 message on it is served.  Cleared on
     * reuse in conn_alloc. */
    uint8_t                            input_stopped;
    /* Count of compounds in flight on THIS connection (guarded by the owning
    * thread's lease_break_lock).  A dir-lease break whose holder connection is
    * mid-compound is a self-break: the same connection's reply must precede the
    * break notification, so it is deferred and flushed at that reply.  A break
    * whose holder connection is idle (in_compound == 0) is a cross-connection
    * break — fired immediately, since a conflicting open may PARK on its ack and
    * the holder will never otherwise reply to trigger a flush (deadlock). */
    int                                in_compound;
    enum evpl_protocol_id              protocol;
    uint16_t                           dialect;
    uint16_t                           smbvers;
    uint32_t                           capabilities;
    /* Client values captured at NEGOTIATE, validated later by
     * FSCTL_VALIDATE_NEGOTIATE_INFO (MS-SMB2 3.3.5.15.12). */
    uint8_t                            client_guid[16];
    uint8_t                            client_security_mode;
    uint32_t                           client_capabilities;
    /* Connection.SupportsNotifications (MS-SMB2 3.3.5.4): set when the
     * negotiated dialect is 3.1.1 and the client advertised
     * SMB2_GLOBAL_CAP_NOTIFICATIONS in its NEGOTIATE capabilities.  A binding
     * SESSION_SETUP whose connection's value differs from the bound session's
     * is rejected with STATUS_INVALID_PARAMETER (MS-SMB2 3.3.5.5). */
    uint8_t                            supports_notifications;
    /* SMB 3.1.1 preauth-integrity running hash (SHA-512).  preauth_hash is the
     * per-session-setup running value: it is reset to negotiate_preauth_hash at
     * the start of every new authentication (a SESSION_SETUP whose header
     * SessionId is 0) and then extended over that session's SESSION_SETUP
     * request/response chain, so the signing key derives over the per-session
     * hash MS-SMB2 3.3.5.5.3 mandates -- not a value that keeps accumulating
     * across multiple sessions / logoff-reauth on the same connection.
     * negotiate_preauth_hash is the post-NEGOTIATE baseline (MS-SMB2
     * Connection.PreauthIntegrityHashValue).  Both reset per connection at
     * accept; only consumed when the negotiated dialect is 3.1.1. */
    uint8_t                            preauth_hash[SMB2_PREAUTH_HASH_SIZE];
    uint8_t                            negotiate_preauth_hash[SMB2_PREAUTH_HASH_SIZE];
    /* Snapshot of preauth_hash taken just before a SESSION_SETUP request is
     * folded in.  A SESSION_SETUP that completes with a hard error (anything
     * other than SUCCESS / MORE_PROCESSING_REQUIRED) must leave no trace in the
     * preauth-integrity hash -- the client only folds requests whose response
     * is SUCCESS or MORE_PROCESSING (MS-SMB2 3.3.5.5.3), so a failed
     * authentication leg (e.g. the deliberately-invalid first bind in
     * MultipleChannel_SecondChannelSessionSetupFailAtFirstTime) is rolled back
     * to this snapshot so the next, successful leg derives its signing key over
     * the same hash the client used. */
    uint8_t                            preauth_hash_presession[SMB2_PREAUTH_HASH_SIZE];
    /* Set while a multi-leg SESSION_SETUP exchange is in flight on this
     * connection (the previous SESSION_SETUP response was
     * STATUS_MORE_PROCESSING_REQUIRED).  A SESSION_SETUP arriving with this
     * clear starts a NEW authentication exchange, so its preauth-integrity
     * hash restarts from the post-NEGOTIATE baseline even when the header
     * carries a non-zero SessionId — a channel-binding or re-authentication
     * first leg does (MS-SMB2 3.3.5.5.3). */
    uint8_t                            session_setup_in_progress;
    uint32_t                           requests_completed;
    /* Lifecycle generation for pooled conns: bumped in chimera_smb_conn_free,
     * snapshotted into each compound at creation (conn_generation).  A
     * compound whose VFS work completes after its connection was torn down
     * (and possibly recycled for a NEW connection) sees a mismatch in
     * chimera_smb_compound_reply and drops its reply instead of writing a
     * stale response into the recycled bind -- which would corrupt the new
     * connection's stream (observed as smbtorture failing to connect with
     * NT_STATUS_INVALID_NETWORK_RESPONSE).  Only touched on the conn's owning
     * thread. */
    uint64_t                           generation;
    int                                rdma_max_send;
    /* SMB Direct request reassembly (MS-SMBD 3.1.5.8).  A request larger than
     * the peer's send size arrives in several data-transfer messages.  Each
     * one's payload is copied into rdma_reasm_iov while its message is being
     * handled, so no receive slot outlives its own message, and the request
     * is dispatched from this buffer once its last fragment lands.
     * rdma_reasm_niov is how many iovecs the buffer spans, 0 when no
     * reassembly is in progress; rdma_reasm_total is the request's size as
     * its first fragment announced it (DataLength + RemainingDataLength); and
     * rdma_reasm_length is how many bytes have been copied so far.  A request
     * that arrives in one message is dispatched where it lies and never
     * touches these. */
    struct evpl_iovec                  rdma_reasm_iov[SMB_DIRECT_REASSEMBLY_MAX_IOV];
    int                                rdma_reasm_niov;
    uint32_t                           rdma_reasm_length;
    uint32_t                           rdma_reasm_total;
    /* SMB Direct receive credits (MS-SMBD 3.1.1.1, 3.1.5.9).  A credit lets
     * the peer send one message.  rdma_recv_credits is how many the peer
     * holds: granted and not yet spent on a message received.
     * rdma_recv_credit_target is how many it asked to be kept at: the
     * CreditsRequested of its last message, cut to
     * SMB_DIRECT_RECV_CREDIT_MAX.  Every message sent grants the difference
     * (chimera_smb_direct_fill_hdr), so the peer never holds more than the
     * target.  The rest are counts for the disconnect log: messages sent,
     * those among them sent only to grant credits, and messages the peer sent
     * while holding no credit. */
    uint16_t                           rdma_recv_credits;
    uint16_t                           rdma_recv_credit_target;
    uint64_t                           rdma_msgs_sent;
    uint64_t                           rdma_credit_grants;
    uint64_t                           rdma_recv_overdrafts;
    /* SMB Direct send credits (MS-SMBD 3.1.5.1), the same thing in the other
     * direction: rdma_send_credits is how many data-transfer messages the
     * peer has granted and this side has not yet sent.  It starts at zero --
     * the peer's negotiate request grants nothing -- and grows by the
     * CreditsGranted of each message received.  Every message sent spends
     * one, and with none left nothing may be sent: Windows drops the
     * connection, as a protocol violation, on a message it gave no credit
     * for.  So a reply, or the rest of one, that finds no credit waits on
     * the rdma_tx list in order, and an empty message that does is noted in
     * rdma_empty_owed (SMB_DIRECT_OWE_*); both go out from
     * chimera_smb_direct_flush as credits arrive.  rdma_tx_waits counts the
     * replies that had to wait, for the disconnect log. */
    uint32_t                           rdma_send_credits;
    uint8_t                            rdma_empty_owed;
    struct chimera_smb_direct_tx      *rdma_tx_head;
    struct chimera_smb_direct_tx      *rdma_tx_tail;
    uint64_t                           rdma_tx_waits;
    /* Algorithms selected at NEGOTIATE time from the client's offer; consumed
     * by Phase 2 (preauth/encryption/signing), Phase 4 (RDMA transform), and
     * Phase 5 (RDMA path). Zero means "not selected / not supported". */
    struct {
        uint32_t ctx_present_mask;          /* CHIMERA_SMB_NEGOTIATE_CTX_* */
        uint16_t preauth_hash_alg;          /* 0 or SMB2_PREAUTH_HASH_SHA_512 */
        uint16_t cipher_id;                 /* 0 or SMB2_ENCRYPTION_* */
        uint16_t signing_alg;               /* SMB2_SIGNING_* */
        uint32_t compression_flags;         /* SMB2_COMPRESSION_FLAG_* */
        uint8_t  preauth_salt[32];          /* server-generated; Phase 2 will hash */
        uint8_t  compression_alg_count;
        uint8_t  rdma_transform_count;
        uint16_t compression_algs[8];
        uint16_t rdma_transforms[4];
    } negotiated;
    struct chimera_smb_session_handle *last_session_handle;
    struct chimera_smb_tree           *last_tree;
    struct chimera_smb_session_handle *session_handles;
    struct chimera_smb_notify_request *parked_notifies;  /* parked CHANGE_NOTIFY requests */
    /* Requests pending an async-interim (STATUS_PENDING already sent): a create
     * blocked on a lease break, a blocking lock, etc. (smb_async_interim.c).
     * SMB2_CANCEL walks this list by AsyncId; conn_free drains it before tearing
     * down the bind. */
    struct chimera_smb_request        *parked_requests;
    /* Count of currently-parked async operations on this connection, capped
     * at (config.smb2_max_async_credits - 1); see that field for what happens
     * at the cap.  Taken when one of them parks:
     *   - a blocking named-pipe READ (smb_proc_read.c), given back when it is
     *     cancelled;
     *   - a CHANGE_NOTIFY (smb_proc_change_notify.c), given back by
     *     chimera_smb_notify_unlink however it ends;
     *   - an LSARPC lookup waiting on the identity resolver (smb_lsarpc.c),
     *     given back when its last answer comes in, or earlier when its
     *     session leaves the connection.
     * chimera_smb_async_interim_drain zeroes it at teardown; a lookup that
     * finishes after that leaves it alone. */
    uint32_t                           async_outstanding;
    /* LSARPC lookups parked on this connection waiting on the identity
     * resolver (each also holds an async_outstanding credit), capped at
     * CHIMERA_SMB_LSARPC_MAX_PARKED: past the cap a lookup is answered from
     * the caches without waiting.  Taken and given back with that credit by
     * smb_lsarpc.c; a lookup that finishes after teardown leaves it alone, and
     * connection setup zeroes it. */
    uint32_t                           lsarpc_parked;
    /* Those parked lookups (smb_lsarpc.c), so that a session leaving the
     * connection can fail its own.  Teardown empties it: the lookups left
     * finish without touching the connection, and none parks on it again. */
    struct chimera_smb_lsarpc_pending *lsarpc_pending;
    /* Server-side estimate of the client's current SMB2 credit balance (granted
     * minus charged), used to cap how many credits a response grants so a client
     * that keeps requesting more (e.g. the smb2.credits async flood) cannot
     * overflow its 16-bit credit window.  See chimera_smb_grant_credits. */
    uint32_t                           credits_balance;
    /* Connection.CommandSequenceWindow (MS-SMB2 3.3.1.1).  The set of MessageIds
     * the server has granted credits for and the client has not yet consumed,
     * tracked as a sliding bitmap based at seq_low: bit i set means MessageId
     * (seq_low + i) is granted-and-unconsumed.  seq_high is one past the highest
     * MessageId ever granted (every credit granted in a response extends it).
     * Used by chimera_smb_seq_window_consume to reject a request whose
     * MessageId range falls outside the window (already used, or never granted),
     * which MS-SMB2 3.3.5.2.3 requires the server to terminate the connection
     * for.  Capped at CHIMERA_SMB_MAX_CREDITS outstanding ids (the same ceiling
     * credits_balance is clamped to), so the bitmap is fixed-size.  Only touched
     * on the conn's owning SMB thread. */
    uint64_t                           seq_low;
    uint64_t                           seq_high;
    uint64_t                           seq_bitmap[CHIMERA_SMB_MAX_CREDITS / 64];
    struct chimera_server_smb_thread  *thread;
    struct evpl_bind                  *bind;
    struct chimera_smb_conn           *prev;
    struct chimera_smb_conn           *next;
    /* Active-connection list links (thread->active_conns).  Distinct from
     * prev/next (the pooled free-list reuse) so an active conn can be walked by
     * its owning thread without disturbing free-list bookkeeping. */
    struct chimera_smb_conn           *active_prev;
    struct chimera_smb_conn           *active_next;
    char                               local_addr[128];
    char                               remote_addr[128];
};

/* The IANA smbdirect port.  Over the in-process transport it names the SMB
 * Direct endpoint (chimera-inproc-5445): inproc endpoint names are a single
 * namespace shared by stream and datagram listeners, so SMB Direct cannot
 * reuse the name the SMB stream listener already holds. */
#define SMB_DIRECT_INPROC_PORT         5445

/* Where the payload starts in an SMB Direct data-transfer message: the
 * 20-byte header (struct smb_direct_hdr) padded to 8 bytes (MS-SMBD 2.2.3). */
#define SMB_DIRECT_DATA_OFFSET         24

/* The MaxFragmentedSize this server advertises: the largest request a peer
 * may split over several messages, and so the largest buffer one connection
 * reassembles into.  A message whose DataLength + RemainingDataLength exceeds
 * it closes the connection (MS-SMBD 3.1.5.8). */
#define SMB_DIRECT_MAX_FRAGMENTED_SIZE (1024 * 1024)

/* The largest request reassembled on a connection that has no session yet.
 * Until a SESSION_SETUP succeeds, a peer has cause to send only NEGOTIATE and
 * SESSION_SETUP, and MS-SMB2 3.3.5.2 has the server terminate the connection
 * over a request of either that exceeds 68 KiB.  Applying that to the size a
 * first fragment announces keeps a peer that has not logged on from making
 * the server set aside a MaxFragmentedSize buffer with one small message. */
#define SMB_DIRECT_MAX_PRESESSION_SIZE (68 * 1024)

/* The most receive credits one connection is granted, whatever its peer asks
 * for (Connection.ReceiveCreditMax, MS-SMBD 3.1.1.1): 255, which is also what
 * Windows asks for.  A credit stands for a receive buffer the peer may count
 * on, and those come from the receive queue every connection of a thread
 * shares, so what one peer can hold has to be bounded. */
#define SMB_DIRECT_RECV_CREDIT_MAX     255

/* The smallest MaxReceiveSize a peer may offer: MS-SMBD requires at least
 * 128.  Enforcing it also keeps rdma_max_send (MaxReceiveSize less
 * SMB_DIRECT_DATA_OFFSET) positive, which chimera_smb_direct_send_reply
 * depends on. */
#define SMB_DIRECT_MIN_RECEIVE_SIZE    128

/* The MaxReceiveSize this server advertises, and the most it ever sends in
 * one fragment however large a buffer the peer offers.  The negotiate
 * response's PreferredSendSize is this or the peer's MaxReceiveSize,
 * whichever is smaller. */
#define SMB_DIRECT_MAX_SEND_SIZE       8192

/* The most iovecs one SMB Direct reply fragment is sent with: its header plus
 * up to seven payload segments.  On RDMA each iovec is one SGE of a single
 * send work request, so this must stay within the QP's send-SGE budget: the
 * smaller of libevpl's rdmacm_max_sge (default 31) and the device's own limit
 * (13 on bnxt_re). */
#define SMB_DIRECT_FRAGMENT_MAX_IOV    8

/* Does this connection speak SMB Direct (MS-SMBD) framing rather than
 * NetBIOS-framed TCP?  RDMA does; so does the in-process datagram transport,
 * which stands in for RDMA so that the SMB Direct paths -- the transport
 * negotiate, the data-transfer header and reply fragmentation -- are
 * testable without RDMA hardware. */
static inline int
chimera_smb_conn_is_direct(const struct chimera_smb_conn *conn)
{
    return conn->protocol == EVPL_DATAGRAM_RDMACM_RC ||
           conn->protocol == EVPL_DATAGRAM_INPROC;
} /* chimera_smb_conn_is_direct */

/* Has the connection this compound arrived on gone away since the compound
 * was created?  True when the conn was freed (possibly recycled) while work
 * was in flight, when its disconnect has begun, or when its bind is closing,
 * whether the peer closed it or this server called evpl_close; a
 * server-initiated flush-then-close (conn->finishing) does not count.  The
 * checks run in that order and short-circuit, so a recycled conn's bind, which
 * belongs to another connection by then, is never dereferenced.  The reply
 * path drops the reply when this holds, and any code that would start an RDMA
 * transfer on conn->bind after an asynchronous step must check it first.
 * libevpl aborts on an RDMA call against a disconnected bind, but only until
 * it reuses the bind (evpl_rdma.h says so); after that the call would go to
 * another connection, which is what the generation check protects against.
 * Runs on conn->thread. */
static inline int
chimera_smb_compound_conn_gone(const struct chimera_smb_compound *compound)
{
    const struct chimera_smb_conn *conn = compound->conn;

    return conn->generation != compound->conn_generation ||
           conn->disconnecting ||
           !conn->bind ||
           (evpl_bind_is_closing(conn->bind) && !conn->finishing);
} /* chimera_smb_compound_conn_gone */

/* Does a READ or WRITE Channel value (MS-SMB2 2.2.19, 2.2.21) move the data
 * by RDMA, through the buffer descriptors the request carries?  Both RDMA
 * values do.  RDMA_V1_INVALIDATE also asks for the first descriptor's token
 * to be invalidated remotely with the reply; MS-SMBD 3.1.5.1 lets the sender
 * ignore that, and this server does, so the client invalidates it itself.
 * Windows sends RDMA_V1_INVALIDATE on every RDMA read and write once the
 * dialect is 3.0.2 or later, so a test for RDMA_V1 alone misses all of its
 * RDMA I/O. */
static inline int
chimera_smb_channel_is_rdma(uint32_t channel)
{
    return channel == SMB2_CHANNEL_RDMA_V1 ||
           channel == SMB2_CHANNEL_RDMA_V1_INVALIDATE;
} /* chimera_smb_channel_is_rdma */

/* The MaxReadSize/MaxWriteSize this connection actually advertised, for the
 * READ/WRITE handlers to bound against.
 *
 * MS-SMB2 3.3.5.12 and 3.3.5.13 require INVALID_PARAMETER when Length exceeds
 * MaxReadSize / MaxWriteSize, and that means the value sent in THIS
 * connection's NEGOTIATE response -- not the largest the server is willing to
 * advertise to anyone.  READ compared against the LARGE_MTU constant directly,
 * which is 128x too permissive on a connection that negotiated the
 * single-credit size, and WRITE did not check at all.  Derived from the same
 * capability NEGOTIATE branches on, so it cannot drift from what was sent. */
static inline uint32_t
chimera_smb_max_rw_size(const struct chimera_smb_conn *conn)
{
    return (conn->capabilities & SMB2_GLOBAL_CAP_LARGE_MTU)
           ? CHIMERA_SMB_MAX_RW_SIZE_LARGE_MTU
           : CHIMERA_SMB_MAX_RW_SIZE_SINGLE_CREDIT;
} /* chimera_smb_max_rw_size */


/*
 * Compute the SMB2 CreditResponse for one response and update the connection's
 * running estimate of the client's credit balance.
 *
 * `consume` is the number of credits the client spent sending the request (its
 * effective CreditCharge), debited once per request -- callers pass 0 for the
 * final response of an async request whose interim already accounted the charge.
 * The grant is the client's CreditRequest, clamped so the balance stays at or
 * below CHIMERA_SMB_MAX_CREDITS, and never zero while the client holds none (so
 * the window cannot collapse).  Single-threaded on the conn's SMB thread.
 */
/* Mark MessageId `mid` as granted-and-unconsumed in the connection's sequence
 * window bitmap (see seq_bitmap above).  `mid` must be in [seq_low, seq_high). */
static inline void
chimera_smb_seq_window_set(
    struct chimera_smb_conn *conn,
    uint64_t                 mid)
{
    uint64_t off = mid - conn->seq_low;

    conn->seq_bitmap[off >> 6] |= (1ULL << (off & 63));
} /* chimera_smb_seq_window_set */

/* Slide the sequence-window base forward over any leading consumed (cleared)
 * bits, so the bitmap stays anchored at the lowest still-granted MessageId and
 * the window width never exceeds the granted-credit ceiling. */
static inline void
chimera_smb_seq_window_slide(struct chimera_smb_conn *conn)
{
    while (conn->seq_low < conn->seq_high && !(conn->seq_bitmap[0] & 1ULL)) {
        /* Lowest bit is clear (that MessageId was consumed) -- drop it by
         * shifting the whole bitmap down one and advancing the base. */
        for (int i = 0; i < CHIMERA_SMB_MAX_CREDITS / 64; i++) {
            uint64_t next = (i + 1 < CHIMERA_SMB_MAX_CREDITS / 64) ?
                conn->seq_bitmap[i + 1] : 0;

            conn->seq_bitmap[i] = (conn->seq_bitmap[i] >> 1) | (next << 63);
        }
        conn->seq_low++;
    }
} /* chimera_smb_seq_window_slide */

/*
 * Validate and consume a request's MessageId range against the connection's
 * sequence window (MS-SMB2 3.3.5.2.3 / 3.3.1.1).  `mid` is the request's
 * MessageId and `charge` its effective CreditCharge (>= 1).  Returns 0 if the
 * full range [mid, mid+charge) is currently granted-and-unconsumed (the bits are
 * then cleared); returns -1 if any MessageId in the range is already consumed
 * (below the window / cleared) or has never been granted (at or beyond
 * seq_high) -- an invalid identifier the caller must terminate the connection
 * for.  Single-threaded on the conn's owning SMB thread.
 */
static inline int
chimera_smb_seq_window_consume(
    struct chimera_smb_conn *conn,
    uint64_t                 mid,
    uint32_t                 charge)
{
    uint64_t m;

    if (mid < conn->seq_low || mid + charge > conn->seq_high) {
        return -1;
    }

    for (m = mid; m < mid + charge; m++) {
        uint64_t off = m - conn->seq_low;

        if (!(conn->seq_bitmap[off >> 6] & (1ULL << (off & 63)))) {
            return -1;
        }
    }

    for (m = mid; m < mid + charge; m++) {
        uint64_t off = m - conn->seq_low;

        conn->seq_bitmap[off >> 6] &= ~(1ULL << (off & 63));
    }

    chimera_smb_seq_window_slide(conn);
    return 0;
} /* chimera_smb_seq_window_consume */

static inline uint16_t
chimera_smb_grant_credits(
    struct chimera_smb_conn *conn,
    uint32_t                 consume,
    uint16_t                 credit_request)
{
    uint32_t want = credit_request ? credit_request : 1;
    uint32_t bal  = conn->credits_balance;
    uint32_t room, grant;

    bal   = bal > consume ? bal - consume : 0;
    room  = bal < CHIMERA_SMB_MAX_CREDITS ? CHIMERA_SMB_MAX_CREDITS - bal : 0;
    grant = want < room ? want : room;

    if (grant == 0 && bal == 0) {
        grant = 1;
    }

    conn->credits_balance = bal + grant;

    /* Extend Connection.CommandSequenceWindow by the granted credits: each new
     * credit makes one more MessageId (seq_high, seq_high+1, ...) valid for a
     * future request (MS-SMB2 3.3.1.1).  Guarded against the bitmap width -- the
     * balance clamp above keeps the unconsumed window within the ceiling, but
     * slide first to reclaim space from anything already consumed. */
    chimera_smb_seq_window_slide(conn);
    for (uint32_t i = 0; i < grant; i++) {
        if (conn->seq_high - conn->seq_low >= CHIMERA_SMB_MAX_CREDITS) {
            break;
        }
        chimera_smb_seq_window_set(conn, conn->seq_high);
        conn->seq_high++;
    }

    return (uint16_t) grant;
} /* chimera_smb_grant_credits */

/* Default and ceiling for a durable handle's reconnect grace window.  A v2
 * client may request a timeout; we honor it up to the ceiling, falling back to
 * the default when the client requests 0.  v1 handles have no timeout field on
 * the wire and always use the default. */
#define CHIMERA_SMB_DURABLE_TIMEOUT_DEFAULT_MS 60000
#define CHIMERA_SMB_DURABLE_TIMEOUT_MAX_MS     300000

/* One parked-or-live durable open, indexed by its (now globally unique)
 * persistent id.  For an initial in-memory pass this object IS the durable
 * state; the future persistence layer will serialize these fields. */
struct chimera_smb_durable_entry {
    uint64_t                          persistent_id; /* hash key == open_file->file_id.pid */
    uint8_t                           create_guid[16];
    /* Reconnect is matched on the client GUID (the connection's negotiated
     * identity), not the session id: a durable reconnect lands on a brand-new
     * session after the original connection dropped. */
    uint8_t                           client_guid[16];
    uint64_t                          session_id; /* original owning session (informational) */
    /* Owner identity (MS-SMB2 Open.DurableOwner): the uid of the security
     * context that created the durable/resilient handle.  A durable reconnect
     * (DH2C/DHnC, 3.3.5.9.7 step 9) by a different user MUST be denied with
     * STATUS_ACCESS_DENIED. */
    uint32_t                          owner_uid;
    /* ...and whether that security context was a null session: uid alone
     * cannot tell one from a real account mapped to the same uid (65534).  In
     * memory only; the persisted record is unchanged. */
    bool                              owner_anonymous;
    struct timespec                   deadline;  /* reconnect grace; valid only while parked */
    bool                              parked;    /* true => disconnected, awaiting reconnect */
    /* persistent: the record is also persisted in the share's backend (survives
     * server restart).  cold: recovered from the backend at startup — the open
     * is not in memory (open_file == NULL) and must be re-opened on reclaim. */
    bool                              persistent;
    bool                              cold;
    /* Captured at park time so the registry can reason about expiry without
     * dereferencing open_file: resilient => the open carried a resiliency
     * grant (its timeout governs the disconnect deadline, MS-SMB2 3.3.5.15.9);
     * never_expires => a pure persistent (CA) handle that holds the file until
     * an explicit reclaim/close (it is exempt from the grace-timer sweep and
     * blocks conflicting opens with STATUS_FILE_NOT_AVAILABLE indefinitely). */
    bool                              resilient;
    bool                              never_expires;
    struct chimera_smb_open_file     *open_file;
    uint32_t                          name_len;
    char                              name[SMB_FILENAME_MAX];
    /* Transient worklist link used by the sweeper after the entry has been
     * removed from the hash; not valid while the entry is in the table. */
    struct chimera_smb_durable_entry *reap_next;
    struct UT_hash_handle             hh;
};

struct chimera_smb_durable_table {
    evpl_mutex_t                      lock;
    struct chimera_smb_durable_entry *by_pid;
};

struct chimera_smb_durable_record {
    uint64_t persistent_id;
    uint8_t  create_guid[16];
    uint8_t  client_guid[16];
    uint64_t session_id;
    uint32_t durable_flags;
    uint64_t durable_timeout_ms;
    uint32_t desired_access;
    uint32_t share_access;
    uint32_t name_len;
    char     name[SMB_FILENAME_MAX];
};

struct chimera_smb_account_cache;

struct chimera_server_smb_shared {
    struct chimera_smb_config         config;
    int                               rdma;
    enum evpl_protocol_id             tcp_protocol;

    /* The flavor tcp_protocol came from.  Kept because the in-process
     * transport names a service instead of binding host and port, so
     * endpoint construction needs it too. */
    enum chimera_tcp_flavor           tcp_flavor;
    uint8_t                           guid[SMB2_GUID_SIZE];
    /* MS-SMB2 2.2.4 / 3.3.1.5 Global ServerStartTime: the instant this SMB
     * server instance started (NT time), captured once at init.  Reported in
     * NEGOTIATE so clients can detect an in-place restart -- distinct from the
     * OS boot time. */
    uint64_t                          server_start_time;
    /* Account-domain (machine) SID sub-authorities: S-1-5-21-X-Y-Z, derived once
     * at startup from a stable per-host id (see chimera_smb_server_init).  The
     * LSARPC/SAMR services issue domain-relative SIDs under this. */
    uint32_t                          machine_domain_sub[3];
    /* The winbind account answers the LSARPC lookups name SIDs and names
     * from; NULL unless winbind is enabled. */
    struct chimera_smb_account_cache *account_cache;
#ifdef CHIMERA_HAVE_GSSAPI
    gss_name_t                        svc;
    gss_cred_id_t                     srv_cred;
#endif // ifdef CHIMERA_HAVE_GSSAPI
    struct chimera_vfs               *vfs;
    struct prometheus_metrics        *metrics;
    struct evpl_endpoint             *endpoint;
    struct evpl_endpoint             *endpoint_rdma;
    struct evpl_listener             *listener;
    struct chimera_smb_session       *sessions;
    struct chimera_smb_session       *free_sessions;
    evpl_mutex_t                      sessions_lock;
    struct chimera_smb_share         *shares;
    evpl_mutex_t                      shares_lock;
    /* Set when any share has encrypt_data enabled.  With
     * server.protocols.smb.encryption off the server still supports
     * encryption when this is set (a client may tree-connect to a
     * per-share-encrypted share): NEGOTIATE then selects a cipher and, for
     * 3.0/3.0.2, echoes SMB2_GLOBAL_CAP_ENCRYPTION, and SESSION_SETUP derives
     * per-session encryption keys. */
    int                               any_share_encrypt;
    struct chimera_smb_tree          *free_trees;
    evpl_mutex_t                      trees_lock;
    /* Monotonic, process-global allocator for file persistent ids.  Replaces
     * the old per-tree counter so persistent ids stay unique across tree
     * teardowns — a precondition for durable-handle reconnect lookup. */
    _Atomic uint64_t                  next_persistent_id;
    /* In-memory durable/persistent handle registry (see struct above). */
    struct chimera_smb_durable_table  durable;
    /* Registry of all live SMB threads (chained on thread->next_thread).  Used
     * to broadcast a lease-break *resume* doorbell to peer threads when an
     * OPLOCK_BREAK ack settles a lease that a CREATE parked on another thread is
     * waiting for. */
    struct chimera_server_smb_thread *threads;
    evpl_mutex_t                      threads_lock;
};

/* Forward decl so the inline open_file release paths can call into
 * smb_proc_lock.c without including smb_procs.h here. */
SYMBOL_EXPORT void
chimera_smb_open_file_drain_locks(
    struct chimera_server_smb_thread *thread,
    struct chimera_smb_open_file     *open_file);

SYMBOL_EXPORT void
chimera_smb_open_file_drain_locks_nopump(
    struct chimera_server_smb_thread *thread,
    struct chimera_smb_open_file     *open_file);

/* Forward decls (defined in smb_proc_lock.c; also in smb_procs.h, which this
 * header cannot include) so the inline tree-teardown path can abort and complete
 * a blocking byte-range LOCK parked on an open being torn down. */
SYMBOL_EXPORT struct chimera_smb_request *
chimera_smb_lock_abort_parked(
    struct chimera_server_smb_thread *thread,
    struct chimera_smb_open_file     *open_file);
SYMBOL_EXPORT void
chimera_smb_lock_park_finish(
    struct chimera_smb_request *request,
    uint32_t                    status);

/* Ring every peer SMB thread's lease-resume doorbell so each re-sweeps its
 * connections for parked CREATEs an event on this thread unblocked (defined in
 * smb_proc_create.c; also declared in smb_procs.h, which this header cannot
 * include). */
void
chimera_smb_create_resume_parked_broadcast(
    struct chimera_server_smb_thread *origin);

/* Fire a request-less, fire-and-forget delete-on-close unlink during teardown
 * (defined in smb_proc_close.c).  The teardown handle-release paths free open
 * files without a live chimera_smb_request, so the clean-CLOSE DOC machinery
 * (which threads everything through the request) cannot be reused directly.
 * This drives the same open-parent -> remove_at -> close-backend sequence off a
 * self-contained, heap-owned copy of the doc_info returned by
 * chimera_vfs_release_doc.  Used only for opens teardown is genuinely
 * discarding (never a preserved/parked durable handle). */
void
chimera_smb_teardown_doc_unlink(
    struct chimera_server_smb_thread  *thread,
    const struct chimera_vfs_doc_info *doc_info);

/* A delete owed on a file whose last SMB open has just gone away: the record
 * the open that armed delete-on-close posted on the file state
 * (chimera_vfs_state_delete_post) and a reference on that state.  The file
 * stays delete-pending until whoever holds this has removed the name. */
struct chimera_smb_owed_delete {
    struct chimera_vfs_delete_record *record;     /* NULL: nothing is owed */
    struct chimera_vfs_file_state    *file_state;
};

SYMBOL_EXPORT void
chimera_smb_open_file_drain_locks_owed(
    struct chimera_server_smb_thread *thread,
    struct chimera_smb_open_file     *open_file,
    struct chimera_smb_owed_delete   *owed);

/* Remove the name an owed delete names (defined in smb_proc_close.c): open
 * the parent, remove the name, and -- whatever came of it -- end the file's
 * delete-pending state, drop the file-state reference and free the record.
 * Takes *owed over and clears it.  With a request, that request is completed
 * with STATUS_SUCCESS once the removal has run (a CLOSE answers only when the
 * file is gone); with NULL the removal is fire-and-forget. */
void
chimera_smb_owed_delete_unlink(
    struct chimera_server_smb_thread *thread,
    struct chimera_smb_owed_delete   *owed,
    struct chimera_smb_request       *request);

/* Release open_file->handle honoring delete-on-close (defined in
 * smb_proc_close.c).  open_file->handle is NULL afterwards.
 *
 * Returns true when the caller must remove the name now, through its own
 * unlink sequence: *doc_info then holds the open's own parent handle and name,
 * the credential that armed the delete, and the detached backend close.
 *
 * That is also the answer for a POSIX-semantics delete, whoever else holds
 * the file.
 *
 * Returns false when this caller owes nothing: the handle was not armed; or
 * it was but the open has no parent recorded; or another SMB open still holds
 * the file, in which case the delete has been posted on the file state for
 * the last of them to perform.  In the last two cases the detached backend
 * handle has already been closed. */
bool
chimera_smb_open_file_release_doc(
    struct chimera_server_smb_thread *thread,
    struct chimera_smb_open_file     *open_file,
    struct chimera_vfs_doc_info      *doc_info);

/* The same for a reference on the open's VFS handle that a request took for
 * itself (chimera_vfs_dup_handle): it is the last one if the open closed
 * meanwhile, and its release then owes what the CLOSE's would have. */
bool
chimera_smb_open_file_release_handle_doc(
    struct chimera_server_smb_thread *thread,
    struct chimera_smb_open_file     *open_file,
    struct chimera_vfs_open_handle   *handle,
    struct chimera_vfs_doc_info      *doc_info);

/* Tear down an open that leaves without a CLOSE -- a dropped connection, a
 * LOGOFF or TREE_DISCONNECT, a reaped durable handle: drain its claims and
 * locks, then release its handle as chimera_smb_open_file_release_doc does.
 * A delete some earlier open left on the file, which the drain took because
 * this was the file's last SMB open, is carried out here -- unless this open
 * armed the delete of the same name itself, in which case only the caller's
 * own removal runs.  Returns what chimera_smb_open_file_release_doc returns,
 * false when the open has no handle. */
bool
chimera_smb_open_file_drain_release_doc(
    struct chimera_server_smb_thread *thread,
    struct chimera_smb_open_file     *open_file,
    struct chimera_vfs_doc_info      *doc_info);

/* Is (uid_a, anon_a) the same owner as (uid_b, anon_b)?  The "same user?"
 * decisions that compare uids -- durable reconnect and replay,
 * PreviousSessionId, the NTLM channel bind -- go through here: uid alone
 * cannot tell a null session (anonymous NTLM logon) from a real account mapped
 * to the same uid (65534).  (A Kerberos channel bind compares principals.) */
static inline bool
chimera_smb_same_owner(
    uint32_t uid_a,
    bool     anon_a,
    uint32_t uid_b,
    bool     anon_b)
{
    return uid_a == uid_b && anon_a == anon_b;
} /* chimera_smb_same_owner */

/* Is this session's security context a null session? */
static inline bool
chimera_smb_cred_is_anonymous(const struct chimera_vfs_cred *cred)
{
    return chimera_vfs_cred_is_anonymous(cred);
} /* chimera_smb_cred_is_anonymous */

/* Durable/persistent handle registry (smb_durable.c). */
SYMBOL_EXPORT void
chimera_smb_durable_table_init(
    struct chimera_smb_durable_table *table);
SYMBOL_EXPORT void
chimera_smb_durable_table_destroy(
    struct chimera_smb_durable_table *table);
SYMBOL_EXPORT void
chimera_smb_durable_register(
    struct chimera_server_smb_shared *shared,
    struct chimera_smb_open_file     *open_file,
    uint64_t                          session_id,
    uint32_t                          owner_uid,
    bool                              owner_anonymous,
    const uint8_t                    *client_guid,
    const char                       *name,
    uint32_t                          name_len,
    bool                              persistent);
SYMBOL_EXPORT void
chimera_smb_durable_forget(
    struct chimera_server_smb_shared *shared,
    uint64_t                          persistent_id);
SYMBOL_EXPORT void
chimera_smb_durable_park(
    struct chimera_server_smb_shared *shared,
    struct chimera_smb_open_file     *open_file);

/* How a parked durable holder (identified by persistent id) behaves toward a
 * conflicting fresh open, per MS-SMB2 disconnected-handle rules.  Returned by
 * chimera_smb_durable_parked_hold(). */
enum chimera_smb_durable_hold {
    CHIMERA_SMB_DURABLE_HOLD_NONE = 0, /* durable-only, expired, or not parked:
                                        * yields to the conflicting open */
    CHIMERA_SMB_DURABLE_HOLD_CAP,      /* resilient within its timeout: courtesy-
                                       * held, the conflicting open caps its own
                                       * grant instead of evicting this holder */
    CHIMERA_SMB_DURABLE_HOLD_BLOCK,    /* persistent within its timeout: the
                                        * conflicting open fails FILE_NOT_AVAILABLE */
};
SYMBOL_EXPORT enum chimera_smb_durable_hold
chimera_smb_durable_parked_hold(
    struct chimera_server_smb_shared *shared,
    uint64_t                          persistent_id);
SYMBOL_EXPORT struct chimera_smb_open_file *
chimera_smb_durable_claim(
    struct chimera_server_smb_shared *shared,
    uint64_t                          persistent_id,
    const uint8_t                    *create_guid,
    const uint8_t                    *client_guid,
    uint32_t                          owner_uid,
    bool                              owner_anonymous,
    const char                       *name,
    uint32_t                          name_len,
    bool                              has_lease_ctx,
    const uint8_t                    *lease_key,
    bool                              reconnect_persistent,
    bool                             *r_cold,
    bool                             *r_retry,
    uint32_t                         *status);

/* Classification of a DH2Q create_guid replay against the durable registry. */
enum chimera_smb_guid_replay_result {
    CHIMERA_SMB_GUID_REPLAY_NONE = 0,  /* no match -- proceed with a fresh create */
    CHIMERA_SMB_GUID_REPLAY_RECLAIM,   /* parked open reclaimed -> *r_open_file */
    CHIMERA_SMB_GUID_REPLAY_DUPLICATE, /* live open on another conn -> DUPLICATE_OBJECTID */
    CHIMERA_SMB_GUID_REPLAY_DENIED,    /* another owner, or replay verify failed (lease key/type) -> ACCESS_DENIED */
};

SYMBOL_EXPORT enum chimera_smb_guid_replay_result
chimera_smb_durable_claim_by_guid(
    struct chimera_server_smb_shared *shared,
    const uint8_t                    *create_guid,
    const uint8_t                    *client_guid,
    const struct chimera_smb_conn    *req_conn,
    int                               is_replay,
    bool                              has_lease_ctx,
    const uint8_t                    *lease_key,
    uint32_t                          owner_uid,
    bool                              owner_anonymous,
    struct chimera_smb_open_file    **r_open_file);
void
chimera_smb_durable_sweep(
    struct chimera_server_smb_thread *thread);

/* Release every registry entry's live open at thread shutdown so the VFS
 * close thread can drain.  Without this a parked durable handle's VFS open
 * handle leaks and chimera_vfs_destroy hangs waiting for it. */
SYMBOL_EXPORT void
chimera_smb_durable_drain_all(
    struct chimera_server_smb_thread *thread);

/* Purge a parked (disconnected) durable open by persistent id when a new
 * conflicting open arrives.  Returns true iff found+purged.  No-op for live,
 * cold, or unknown ids.  Persistent parked opens are purged only when
 * include_persistent is set: an ordinary conflicting open must not displace a
 * persistent handle (it has to be reclaimed via CreateGuid), but an
 * AppInstanceId failover (MS-SMB2 3.3.5.9.7) does displace it. */
SYMBOL_EXPORT bool
chimera_smb_durable_purge_parked(
    struct chimera_server_smb_thread *thread,
    uint64_t                          persistent_id,
    bool                              include_persistent);

/* How a conflicting CREATE should treat a share conflict against a not-yet-parked
 * non-persistent durable holder it could not purge.  See
 * chimera_smb_durable_conn_disconnecting. */
enum chimera_smb_durable_yield {
    /* Genuinely-live holder on a fully-connected conn (or persistent/unknown):
     * the conflict is real, deny SHARING_VIOLATION immediately, no retry. */
    CHIMERA_SMB_DURABLE_YIELD_NONE        = 0,
    /* The holder's disconnect has been observed (create_conn cleared, conn
     * flagged disconnecting, bind already closing, or the entry already parked --
     * a purge that lost the park race by an instant): the park + MS-SMB2 yield is
     * imminent or done -- retry on the full (~3 s) budget for it to be reaped. */
    CHIMERA_SMB_DURABLE_YIELD_CONFIRMED   = 1,
    /* No disconnect signal yet, but the holder is a non-persistent durable open
     * (which MS-SMB2 requires to yield once its owner disconnects).  The conflict
     * can only resolve two ways: the holder is disconnecting (its FIN just has not
     * been read yet -- a later probe flips to CONFIRMED once it is) or it is
     * genuinely live and staying.  Retry on a SHORT budget that covers the
     * FIN-read latency; a genuinely-live holder simply lapses that short budget
     * into the same SHARING_VIOLATION it would have returned immediately. */
    CHIMERA_SMB_DURABLE_YIELD_SPECULATIVE = 2,
};

/* Classify a share conflict against a non-persistent durable open with this
* persistent id that a conflicting CREATE could not purge.  Returns
* CHIMERA_SMB_DURABLE_YIELD_NONE for a persistent handle or unknown id;
* _CONFIRMED once the holder's disconnect has been observed (the pre-notify
* window via its bind already closing, or later stages: conn flagged
* disconnecting, create_conn cleared, or the entry already parked); _SPECULATIVE
* when no disconnect signal is visible yet but the holder is a non-persistent
* durable open (and so must yield if its owner is in fact disconnecting). */
SYMBOL_EXPORT enum chimera_smb_durable_yield
chimera_smb_durable_conn_disconnecting(
    struct chimera_server_smb_shared *shared,
    uint64_t                          persistent_id);

/* Scan a share's backend (routed via `fh`) for persisted handle records and
 * rebuild cold registry entries.  Best-effort, idempotent. */
SYMBOL_EXPORT void
chimera_smb_durable_recover_share(
    struct chimera_server_smb_thread *thread,
    const void                       *fh,
    int                               fh_len);

/* Add a cold (recovered-from-backend, not-yet-reopened) entry from a record
 * read off the backend at startup.  Idempotent on persistent_id. */
SYMBOL_EXPORT void
chimera_smb_durable_recover_entry(
    struct chimera_server_smb_shared        *shared,
    const struct chimera_smb_durable_record *record);

/* Build the backend KV key for a persistent id into buf (>= CHIMERA_SMB_DURABLE_KEY_LEN). */
SYMBOL_EXPORT uint32_t
chimera_smb_durable_key(
    uint8_t *buf,
    uint64_t persistent_id);

/* Serialize a record into buf; returns bytes written (0 if buf too small). */
SYMBOL_EXPORT uint32_t
chimera_smb_durable_serialize(
    uint8_t                                 *buf,
    uint32_t                                 buf_size,
    const struct chimera_smb_durable_record *record);

/* Parse a serialized record; returns 0 on success, -1 on malformed input. */
SYMBOL_EXPORT int
chimera_smb_durable_deserialize(
    const uint8_t                     *buf,
    uint32_t                           buf_len,
    struct chimera_smb_durable_record *record);

/* A queued, self-contained SMB2 OPLOCK_BREAK notification, addressed to the
 * holder connection's owning thread. Carries values only (no pointers into
 * lease/open state that could be freed) plus the target conn; conn_free drains
 * any messages still queued for a connection being torn down. */
struct chimera_smb_lease_break_msg {
    struct chimera_smb_conn            *conn;
    bool                                is_lease;
    /* FH of the file whose lease is breaking, so the flush can mark the break
     * delivered (chimera_vfs_claim_mark_break_notified) once it is sent -- which
     * resumes a delete-on-close open parked waiting for that delivery. */
    uint8_t                             fh[CHIMERA_VFS_FH_SIZE];
    uint8_t                             fh_len;
    uint64_t                            fh_hash;
    uint8_t                             lease_key[16];
    /* The lease's owning client (the grant owner's client_key).  A LeaseKey
     * names a lease only within one client (MS-SMB2 3.3.5.9.8), so the
     * delivery marker below must match on both. */
    uint64_t                            lease_client_key;
    uint8_t                             current_state;
    uint8_t                             new_state;
    bool                                ack_required;
    uint16_t                            new_epoch;
    uint64_t                            file_id_pid;
    uint64_t                            file_id_vid;
    uint8_t                             new_oplock_level;
    struct chimera_smb_lease_break_msg *next;
};

struct chimera_server_smb_thread {
    struct evpl                        *evpl;
    struct chimera_vfs_thread          *vfs_thread;
    struct evpl_listener_binding       *binding;
    struct chimera_server_smb_shared   *shared;
    struct chimera_smb_request         *free_requests;
    struct chimera_smb_compound        *free_compounds;
    struct chimera_smb_conn            *free_conns;
    struct chimera_smb_session_handle  *free_session_handles;
    struct chimera_smb_open_file       *free_open_files;
    struct chimera_smb_signing_ctx     *signing_ctx;
    struct chimera_smb_encrypt_ctx     *encrypt_ctx;
    struct chimera_smb_compress_ctx    *compress_ctx;
    struct chimera_smb_iconv_ctx        iconv_ctx;

    /* Notify doorbell: VFS callbacks push ready notify requests here,
     * then ring the doorbell so the SMB thread processes them. */
    struct evpl_doorbell                notify_doorbell;
    struct chimera_smb_notify_request  *notify_ready;
    evpl_mutex_t                        notify_ready_lock;

    /* Lease-break doorbell: a lease break_cb may fire on any thread (the
     * breaker's), but the OPLOCK_BREAK notification must be sent on the holder
     * connection's owning thread (evpl iovec pools and binds are thread-local).
     * The break_cb enqueues a self-contained message addressed to the holder
     * thread and rings this doorbell; the handler sends it on the right thread.
     * Enqueue is cross-thread (lock-protected); the handler and conn_free both
     * run on this thread, so draining on disconnect needs no extra sync. */
    struct evpl_doorbell                lease_break_doorbell;
    struct chimera_smb_lease_break_msg *lease_break_ready;
    evpl_mutex_t                        lease_break_lock;
    /* Count of compounds this thread is currently processing (dispatch ..
     * reply).  A break_cb that queues a notification while this is non-zero
     * skips the doorbell: the in-flight request's reply path flushes the queue
     * right after its reply, so the reply reaches the client before the break
     * (MS-SMB2 ordering for op-triggered breaks).  Guarded by lease_break_lock. */
    uint32_t                            active_compounds;

    /* Lease-break *resume* doorbell: when an inbound OPLOCK_BREAK ack settles a
     * file's caching lease, CREATEs parked waiting on that break may live on a
     * different connection owned by a different thread (the two-client lease
     * break: A's ack arrives on A's thread, B's parked CREATE sits on B's
     * thread).  The deferred CREATE response's iovecs are thread-local, so the
     * ack handler cannot complete them; instead it rings every other thread's
     * resume doorbell, and each thread re-scans its own connections' parked
     * CREATEs and completes those whose break has now settled
     * (chimera_vfs_claim_ack_pending() is false).  The re-check makes a
     * parameterless broadcast safe -- only genuinely-settled creates complete. */
    struct evpl_doorbell                lease_resume_doorbell;

    /* Cross-thread queue of CREATEs parked on a share/handle-lease conflict
     * (chimera_smb_create_share_park_cb) whose vfs ticket resolved on ANOTHER
     * thread.  The deferred CREATE response's iovecs are thread-local, so the
     * resolving thread enqueues the request here (with the GRANTED/DENIED result
     * stashed on it) and rings this thread's lease_resume_doorbell; the handler
     * drains the queue and completes each on this, its owning, thread.  Guarded
     * by lease_break_lock. */
    struct chimera_smb_request         *share_resume_head;

    /* Cross-thread queue of blocking byte-range LOCKs (MS-SMB2 3.3.5.14) parked
     * on a conflicting range whose VFS acquire ticket was GRANTED on ANOTHER
     * thread (whichever released the conflicting lock).  The deferred LOCK
     * response's iovecs are thread-local, so the granting thread enqueues the
     * request here and rings this thread's lease_resume_doorbell; the handler
     * drains the queue and completes each blocking lock on its owning thread.
     * Guarded by lease_break_lock; link reuses request->async.park_next. */
    struct chimera_smb_request         *lock_resume_head;

    /* Active (non-pooled) connections owned by this thread, threaded on
     * conn->active_prev / conn->active_next.  Lets a thread walk every
     * connection it owns to find parked CREATEs to resume.  Only touched on the
     * owning thread (accept / conn_free / resume doorbell all run here), so no
     * lock is needed. */
    struct chimera_smb_conn            *active_conns;

    /* Process-global registry link: every SMB thread is chained here under
    * shared->threads_lock so the resume broadcast can reach every peer. */
    struct chimera_server_smb_thread   *next_thread;

    /* Periodic sweep of the shared durable-handle registry for parked opens
     * whose reconnect grace window has expired.  Each thread sweeps the shared
     * table; entries are claimed under the registry lock so peers never race. */
    struct evpl_timer                   durable_sweeper;
};


static inline void
chimera_smb_tree_free(
    struct chimera_server_smb_thread *thread,
    struct chimera_server_smb_shared *shared,
    struct chimera_smb_tree          *tree,
    bool                              preserve_durable);

/*
 * Open-file lifetime model (current; Phase 3 will change this):
 *
 *   - Allocation: thread-local LIFO free list per chimera_server_smb_thread;
 *     a freshly-popped open_file is NOT zeroed. Every caller (today only
 *     chimera_smb_create_gen_open_file) is responsible for explicitly setting
 *     every field that matters for its lifetime — see the explicit init block
 *     in smb_proc_create.c.
 *
 *   - Ownership: an open is owned by exactly one chimera_smb_tree at a time,
 *     hashed into the tree's open_files[] buckets by file_id (pid+vid). The
 *     tree's lifetime is bounded by the connection that established it; when
 *     the connection drops, the tree is torn down and every open it owns is
 *     freed back to its allocating thread's free list.
 *
 *   - Cross-references: the share-mode table and the change-notify state
 *     hold raw pointers into open_file objects. These are *only* safe while
 *     the owning tree is alive — there is currently no global open-instance
 *     registry, no disconnect-survival, and no cross-thread migration.
 *
 *   - Reconnect/durable: NOT supported. The ctx_present_mask / lease_* /
 *     durable_* fields added in Phase 0 are inert state slots; the durable
 *     handle lifecycle (which lets opens outlive their connection) lands in
 *     Phase 3 and will almost certainly need to lift these fields out of
 *     this struct into separate lease/durable objects with their own
 *     lifetimes.
 *
 *   - Phase-3 reviewer's checklist: before merging persistent-handle work,
 *     confirm (a) file_id no longer collides across tree teardowns, (b) lease
 *     and durable objects own their own backing store, and (c) the share-mode
 *     table either takes a strong reference or learns about open-instance
 *     migration.
 */
static inline struct chimera_smb_open_file *
chimera_smb_open_file_alloc(struct chimera_server_smb_thread *thread)
{
    struct chimera_smb_open_file *open_file = thread->free_open_files;

    if (open_file) {
        LL_DELETE(thread->free_open_files, open_file);
    } else {
        open_file = calloc(1, sizeof(*open_file));
    }

    return open_file;
} /* chimera_smb_open_file_alloc */

static inline void
chimera_smb_open_file_free(
    struct chimera_server_smb_thread *thread,
    struct chimera_smb_open_file     *open_file)
{
    /* The share claims are embedded in the open and a linked claim is
     * reachable from its file state's claim lists, which other threads walk:
     * freeing one still linked is a use-after-free that only surfaces when
     * a walker happens to run (unlink clears claim->file). */
    chimera_smb_abort_if(open_file->share_lease.file ||
                         open_file->base_share_lease.file ||
                         open_file->lock_entries,
                         "open file freed with claims still linked");

    /* Release any undrained ncacn_np pipe response and reset the stash so a
     * reused open_file (the free list does not zero) starts clean. */
    if (open_file->rpc_resp) {
        free(open_file->rpc_resp);
        open_file->rpc_resp = NULL;
    }
    open_file->rpc_resp_len = 0;
    open_file->rpc_resp_off = 0;
    /* Likewise the presentation contexts: a new pipe starts unbound. */
    open_file->rpc_assoc.ncontexts = 0;
    LL_PREPEND(thread->free_open_files, open_file);
} /* chimera_smb_open_file_free */

static inline struct chimera_smb_request *
chimera_smb_request_alloc(struct chimera_server_smb_thread *thread)
{
    struct chimera_smb_request *request = thread->free_requests;

    if (request) {
        LL_DELETE(thread->free_requests, request);
    } else {
        request = calloc(1, sizeof(*request));
    }

    request->status          = SMB2_STATUS_SUCCESS;
    request->flags           = 0;
    request->async_id        = 0;
    request->tree            = NULL;
    request->async.armed     = 0;
    request->async.pipe_read = 0;
    request->async.park_next = NULL;

    /* A request the parse rejects before it looks up a session is answered
     * with whatever is here: not the session of the request this record
     * served last, which may have logged off since. */
    request->session_handle = NULL;

    return request;
} /* chimera_smb_request_alloc */

static inline void
chimera_smb_request_free(
    struct chimera_server_smb_thread *thread,
    struct chimera_smb_request       *request)
{
    LL_PREPEND(thread->free_requests, request);
} /* chimera_smb_request_free */

static inline struct chimera_smb_session *
chimera_smb_session_alloc(struct chimera_server_smb_shared *shared)
{
    struct chimera_smb_session *session;

    evpl_mutex_lock(&shared->sessions_lock);

    session = shared->free_sessions;

    if (session) {
        LL_DELETE(shared->free_sessions, session);
    } else {
        session = chimera_smb_session_create();
        evpl_mutex_init(&session->lock, NULL);
    }

    /* Keep the session id within 32 bits (non-zero).  The wire field is 64
     * bits, but Windows/Samba hand out small ids and some clients (and the
     * smb2.session-id torture test) round-trip the id through a uint32_t.  A
     * full 64-bit random id would be silently truncated by such clients and
     * then fail to match on the next request. */
    do {
        session->session_id = chimera_rand64() & 0xFFFFFFFFULL;
    } while (session->session_id == 0);
    session->flags        = 0;
    session->refcnt       = 1;
    session->num_channels = 0;
    /* A recycled session starts with no RPC handle of the logon before it. */
    chimera_smb_rpc_handles_reset(session);

    evpl_mutex_unlock(&shared->sessions_lock);


    return session;
} /* chimera_smb_session_alloc */

static inline void
chimera_smb_session_authorize(
    struct chimera_server_smb_shared *shared,
    struct chimera_smb_session       *session)
{
    evpl_mutex_lock(&shared->sessions_lock);

    session->flags |= CHIMERA_SMB_SESSION_AUTHORIZED;

    HASH_ADD(hh, shared->sessions, session_id, sizeof(uint64_t), session);

    evpl_mutex_unlock(&shared->sessions_lock);


} // chimera_smb_session_authorize

static inline struct chimera_smb_session *
chimera_smb_session_lookup(
    struct chimera_server_smb_shared *shared,
    uint64_t                          session_id)
{
    struct chimera_smb_session *session;

    evpl_mutex_lock(&shared->sessions_lock);
    HASH_FIND(hh, shared->sessions, &session_id, sizeof(uint64_t), session);

    if (session) {
        session->refcnt++;
    }

    evpl_mutex_unlock(&shared->sessions_lock);

    return session;
} /* chimera_smb_session_lookup */


static inline void
chimera_smb_session_release(
    struct chimera_server_smb_thread *thread,
    struct chimera_server_smb_shared *shared,
    struct chimera_smb_session       *session,
    bool                              preserve_durable)
{
    struct chimera_smb_tree *tree;
    int                      destroy = 0;

    /* refcnt and shared->sessions membership are guarded by sessions_lock,
     * the same lock chimera_smb_session_alloc/lookup/authorize hold when they
     * set, increment, or HASH_ADD.  Releasing under session->lock instead would
     * race the lookup refcnt++ (lost update -> premature free) and modify the
     * shared hash unprotected (double HASH_DEL on an emptied table crashes). */
    evpl_mutex_lock(&shared->sessions_lock);

    chimera_smb_abort_if(session->refcnt == 0, "session refcnt is 0 at release");

    session->refcnt--;

    if (session->refcnt == 0) {
        destroy = 1;
        if (session->flags & CHIMERA_SMB_SESSION_AUTHORIZED) {
            HASH_DEL(shared->sessions, session);
        }
    }

    evpl_mutex_unlock(&shared->sessions_lock);

    if (destroy) {

        for (int i = 0; i < session->max_trees; i++) {
            tree = session->trees[i];

            if (tree) {
                session->trees[i] = NULL;
                chimera_smb_tree_free(thread, shared, tree, preserve_durable);
            }
        }

        evpl_mutex_lock(&shared->sessions_lock);

        LL_PREPEND(shared->free_sessions, session);

        evpl_mutex_unlock(&shared->sessions_lock);
    }
} /* chimera_smb_session_free */

/* Mark a session globally deleted: clear AUTHORIZED, set DELETED, and unlink it
 * from the GlobalSessionTable under sessions_lock.  After this, the dispatch
 * path answers any request that resolves to the session with
 * USER_SESSION_DELETED on EVERY channel, and the refcnt-driven
 * chimera_smb_session_release() will not HASH_DEL it a second time (it keys that
 * on AUTHORIZED, now cleared).  Only acts while the session is still AUTHORIZED,
 * so a redundant call is a no-op.  Mirrors the inline unlink in
 * chimera_smb_session_invalidate_previous (which additionally pins a refcnt
 * across a durable-handle park, so it keeps its own copy). */
static inline void
chimera_smb_session_mark_deleted(
    struct chimera_server_smb_shared *shared,
    struct chimera_smb_session       *session)
{
    evpl_mutex_lock(&shared->sessions_lock);

    if (session->flags & CHIMERA_SMB_SESSION_AUTHORIZED) {
        session->flags |= CHIMERA_SMB_SESSION_DELETED;
        session->flags &= ~CHIMERA_SMB_SESSION_AUTHORIZED;
        HASH_DEL(shared->sessions, session);
    }

    evpl_mutex_unlock(&shared->sessions_lock);
} /* chimera_smb_session_mark_deleted */

/* MS-SMB2 3.3.4.4 open-preservation rule: a durable open holding byte-range
 * locks survives a disconnect only if it also holds a batch oplock or a
 * WRITE-caching lease -- otherwise the locks cannot be safely maintained across
 * the gap, so the open is closed rather than parked (a later reconnect then gets
 * OBJECT_NAME_NOT_FOUND).  Every other durable open is preservable. */
static inline bool
chimera_smb_durable_open_preservable(const struct chimera_smb_open_file *open_file)
{
    /* A resilient handle (FSCTL_LMR_REQUEST_RESILIENCY) preserves its byte-range
     * locks across the disconnect for the resiliency timeout regardless of its
     * caching state (MS-SMB2 3.3.5.15.9), so it is always preservable -- unlike a
     * plain durable open, which yields its locks if it has no write-caching
     * oplock/lease to defend them. */
    if (open_file->resilient) {
        return true;
    }
    if (open_file->lock_entries) {
        bool write_caching =
            (open_file->oplock_level == SMB2_OPLOCK_LEVEL_BATCH) ||
            (open_file->lease_state & SMB2_LEASE_WRITE_CACHING);

        if (!write_caching) {
            return false;
        }
    }
    return true;
} /* chimera_smb_durable_open_preservable */

/* MS-SMB2 3.3.7.1 (connection loss): only an open whose oplock/lease is Held
 * survives as a disconnected durable handle.  One mid-break can never deliver
 * the ack its breaker is waiting on (the connection is gone), so preserving it
 * would wedge the conflicting CREATE behind the full break deadline and leave
 * a reclaimable handle that should have yielded -- close it instead.  An
 * already-revoked grant likewise holds nothing worth preserving.
 *
 * break_state is read without the grant's file lock: the teardown path holds
 * the tree bucket lock here and the bucket -> vfs_state order forbids nesting
 * the other way around, so a break that begins concurrently may be missed.
 * That race is benign: the break callback then finds no live member
 * (create_conn was cleared under this bucket lock first), revokes the lease,
 * and marks the open YIELDED, which a later reconnect refuses. */
static inline bool
chimera_smb_durable_open_break_in_flight(const struct chimera_smb_open_file *open_file)
{
    return open_file->grant &&
           open_file->grant->claim.break_state != CHIMERA_CLAIM_BREAK_IDLE;
} /* chimera_smb_durable_open_break_in_flight */

/* Park every durable/persistent open held by `session` for reconnect, leaving
 * the rest of the session in place.  Used when a PreviousSessionId reconnect
 * closes this session out from under its still-live connection (MS-SMB2
 * 3.3.5.5.3): the durable handles must be parked immediately so the new
 * connection can reclaim them, while the session's remaining (non-durable) opens
 * and trees are torn down normally when the old connection finally drops -- on
 * its own thread, avoiding a cross-thread VFS-handle release.  Parking is pure
 * shared-state manipulation under the bucket and registry locks, so it is safe
 * to run from the new connection's thread. */
static inline void
chimera_smb_session_park_durables(
    struct chimera_server_smb_shared *shared,
    struct chimera_smb_session       *session)
{
    int i, b;

    evpl_mutex_lock(&session->lock);

    for (i = 0; i < session->max_trees; i++) {
        struct chimera_smb_tree      *tree = session->trees[i];
        struct chimera_smb_open_file *open_file, *tmp;

        if (!tree) {
            continue;
        }

        for (b = 0; b < CHIMERA_SMB_OPEN_FILE_BUCKETS; b++) {
            evpl_mutex_lock(&tree->open_files_lock[b]);
            HASH_ITER(hh, tree->open_files[b], open_file, tmp)
            {
                if ((!open_file->durable_flags && !open_file->resilient) ||
                    (open_file->flags & CHIMERA_SMB_OPEN_FILE_PARKED) ||
                    !chimera_smb_durable_open_preservable(open_file) ||
                    /* Mid-break opens are not preserved (MS-SMB2 3.3.7.1);
                     * leave them in the tree for the old connection's own
                     * teardown to close on its thread. */
                    chimera_smb_durable_open_break_in_flight(open_file)) {
                    continue;
                }
                HASH_DELETE(hh, tree->open_files[b], open_file);
                open_file->flags      |= CHIMERA_SMB_OPEN_FILE_PARKED;
                open_file->create_conn = NULL;
                chimera_smb_durable_park(shared, open_file);
            }
            evpl_mutex_unlock(&tree->open_files_lock[b]);
        }
    }

    evpl_mutex_unlock(&session->lock);
} /* chimera_smb_session_park_durables */

/* Complete every parked CHANGE_NOTIFY held by `session`'s opens with
 * STATUS_NOTIFY_CLEANUP.  Used when a PreviousSessionId reconnect closes this
 * session out from under its still-live connection (MS-SMB2 3.3.5.5.3): the
 * session's opens are not torn down here (that happens on the old connection's
 * own thread when it finally drops), so the ordinary teardown path that would
 * complete their notifies (chimera_smb_tree_free) never runs.  Without this a
 * watcher parked on a non-durable directory open of the old session blocks
 * forever (smb2.notify.session-reconnect).  The completion is marshaled to each
 * request's owning thread via the notify doorbell, so it is safe to run from
 * the new connection's thread even when the old connection lives elsewhere. */
static inline void
chimera_smb_session_flush_notifies(struct chimera_smb_session *session)
{
    int i, b;

    evpl_mutex_lock(&session->lock);

    for (i = 0; i < session->max_trees; i++) {
        struct chimera_smb_tree      *tree = session->trees[i];
        struct chimera_smb_open_file *open_file, *tmp;

        if (!tree) {
            continue;
        }

        for (b = 0; b < CHIMERA_SMB_OPEN_FILE_BUCKETS; b++) {
            evpl_mutex_lock(&tree->open_files_lock[b]);
            HASH_ITER(hh, tree->open_files[b], open_file, tmp)
            {
                if (open_file->notify_state) {
                    chimera_smb_notify_queue_cleanup(open_file);
                }
            }
            evpl_mutex_unlock(&tree->open_files_lock[b]);
        }
    }

    evpl_mutex_unlock(&session->lock);
} /* chimera_smb_session_flush_notifies */

/* Do two sessions have the same owner (PreviousSessionId, MS-SMB2 3.3.5.5.3)? */
static inline bool
chimera_smb_session_same_owner(
    const struct chimera_smb_session *a,
    const struct chimera_smb_session *b)
{
    return chimera_smb_same_owner(a->cred.uid,
                                  chimera_smb_cred_is_anonymous(&a->cred),
                                  b->cred.uid,
                                  chimera_smb_cred_is_anonymous(&b->cred));
} /* chimera_smb_session_same_owner */

/* MS-SMB2 3.3.5.5.3: a SESSION_SETUP carrying a non-zero PreviousSessionId asks
 * the server to close that earlier session of the same user once the new one is
 * established (a client reconnecting on a fresh transport, e.g. for durable-
 * handle reclaim).  Mark the prior session deleted and unlink it from the global
 * table without freeing it: its original connection still holds a reference, so
 * requests still arriving there get STATUS_USER_SESSION_DELETED.  Its durable
 * handles are parked immediately so the new connection can reclaim them.  Never
 * invalidate the new session itself, and only act when the requesting user
 * matches the prior session's owner. */
static inline int
chimera_smb_session_invalidate_previous(
    struct chimera_server_smb_thread *thread,
    struct chimera_server_smb_shared *shared,
    uint64_t                          prev_session_id,
    struct chimera_smb_session       *new_session,
    uint16_t                          cur_dialect)
{
    struct chimera_smb_session *prev;

    if (prev_session_id == 0 || prev_session_id == new_session->session_id) {
        return 0;
    }

    evpl_mutex_lock(&shared->sessions_lock);

    HASH_FIND(hh, shared->sessions, &prev_session_id, sizeof(uint64_t), prev);

    if (prev && prev != new_session &&
        (prev->flags & CHIMERA_SMB_SESSION_AUTHORIZED) &&
        chimera_smb_session_same_owner(prev, new_session)) {
        /* MS-SMB2 3.3.5.5.1: a reconnect whose connection dialect differs from
         * the previous session's MUST be rejected.  Leave the previous session
         * intact and signal the caller to fail with USER_SESSION_DELETED. */
        if (prev->dialect != cur_dialect) {
            evpl_mutex_unlock(&shared->sessions_lock);
            return 1;
        }
        /* Clear AUTHORIZED and unlink here so the later refcnt-driven
         * chimera_smb_session_release() does not HASH_DEL a second time.  Hold a
         * reference across the park so a concurrent release cannot free it. */
        prev->flags |= CHIMERA_SMB_SESSION_DELETED;
        prev->flags &= ~CHIMERA_SMB_SESSION_AUTHORIZED;
        HASH_DEL(shared->sessions, prev);
        prev->refcnt++;
    } else {
        prev = NULL;
    }

    evpl_mutex_unlock(&shared->sessions_lock);

    if (prev) {
        chimera_smb_session_park_durables(shared, prev);
        /* Complete any CHANGE_NOTIFY parked on a non-durable open of the prior
         * session with STATUS_NOTIFY_CLEANUP: those opens are not torn down by
         * the release below (the old connection still references the session),
         * so the normal teardown that flushes their notifies never runs and a
         * watcher would otherwise hang (smb2.notify.session-reconnect). */
        chimera_smb_session_flush_notifies(prev);
        chimera_smb_session_release(thread, shared, prev, true);
    }
    return 0;
} /* chimera_smb_session_invalidate_previous */


static inline struct chimera_smb_session_handle *
chimera_smb_session_handle_alloc(struct chimera_server_smb_thread *thread)
{
    struct chimera_smb_session_handle *session_handle = thread->free_session_handles;

    if (session_handle) {
        LL_DELETE(thread->free_session_handles, session_handle);
    } else {
        session_handle = calloc(1, sizeof(*session_handle));
    }

    session_handle->bound_channel = 0;
    session_handle->is_channel    = 0;
    session_handle->closing       = 0;

    return session_handle;
} /* chimera_smb_session_handle_alloc */

static inline void
chimera_smb_session_handle_free(
    struct chimera_server_smb_thread  *thread,
    struct chimera_smb_session_handle *session_handle)
{
    LL_PREPEND(thread->free_session_handles, session_handle);
} /* chimera_smb_session_handle_free */

/* Take a session handle off its connection, as the first step of ending the
 * session there (LOGOFF, a SESSION_SETUP that tears the session down).  From
 * here on no request finds the session on this connection: a later message
 * does not resolve it, and a request that already holds the handle -- a later
 * element of a compound parsed before this point -- is refused when its turn
 * comes.  So nothing the rest of the teardown runs can start work on the
 * session, or begin tearing it down a second time. */
static inline void
chimera_smb_conn_remove_session_handle(
    struct chimera_smb_conn           *conn,
    struct chimera_smb_session_handle *session_handle)
{
    HASH_DELETE(hh, conn->session_handles, session_handle);
    conn->last_session_handle = NULL;
    session_handle->closing   = 1;
} /* chimera_smb_conn_remove_session_handle */

static inline struct chimera_smb_conn *
chimera_smb_conn_alloc(struct chimera_server_smb_thread *thread)
{
    struct chimera_smb_conn *conn = thread->free_conns;

    if (conn) {
        LL_DELETE(thread->free_conns, conn);
        conn->lease_break_tearing_down = 0;
        conn->disconnecting            = 0;
        conn->finishing                = 0;
        conn->input_stopped            = 0;
        conn->in_compound              = 0;
    } else {
        conn = calloc(1, sizeof(*conn));
    }

    return conn;
} /* chimera_smb_conn_alloc */

/* Defined in smb_notify.c */
void chimera_smb_notify_cancel(
    struct chimera_smb_notify_request *nr);
void chimera_smb_notify_drop(
    struct chimera_smb_notify_request *nr);

/*
 * Break-waiter accounting for an MS-SMB2 3.3.5.9 pending open.
 *
 * A CREATE that parks on another holder's ack-required break holds its reply on
 * conn->parked_requests, which the claim layer cannot see.  Count the park on
 * the file's claim state so the layer that owns the break can tell a holder
 * whose disappearance blocks an opener from one whose disappearance blocks
 * nobody -- the two want opposite handling when the holder's channel dies
 * mid-break.  Register once at park; retire on whichever path ends the wait.
 */
static inline void
chimera_smb_create_break_waiter_register(struct chimera_smb_request *request)
{
    struct chimera_vfs_state *vfs_state;

    if (request->create.break_waiter_counted ||
        request->create.park_fh_len == 0) {
        return;
    }

    vfs_state = request->compound->thread->vfs_thread->vfs->vfs_state;
    chimera_vfs_claim_break_waiter_add(vfs_state,
                                       request->create.park_fh,
                                       request->create.park_fh_len,
                                       request->create.park_fh_hash);
    request->create.break_waiter_counted = 1;
} /* chimera_smb_create_break_waiter_register */

/* Idempotent: safe to call from every path that retires a park, and on requests
 * that never parked (or are not CREATEs at all -- the parked list carries other
 * commands, whose union members must not be read). */
static inline void
chimera_smb_create_break_waiter_retire(struct chimera_smb_request *request)
{
    struct chimera_vfs_state *vfs_state;

    if (request->smb2_hdr.command != SMB2_CREATE ||
        !request->create.break_waiter_counted) {
        return;
    }

    request->create.break_waiter_counted = 0;
    vfs_state                            = request->compound->thread->vfs_thread->vfs->vfs_state;
    chimera_vfs_claim_break_waiter_remove(vfs_state,
                                          request->create.park_fh,
                                          request->create.park_fh_len,
                                          request->create.park_fh_hash);
} /* chimera_smb_create_break_waiter_retire */

/*
 * Opens whose undeliverable break conn_free resolves in one pass.  A dying
 * channel carries a handful at most; the cap just bounds the on-stack list, and
 * anything beyond it keeps the pre-existing lapse-at-deadline behaviour.
 */
#define CHIMERA_SMB_CONN_BREAK_FIXUP_MAX 64

/* Defined in smb_async_interim.c -- forward-declared so the inline conn_free
 * below can drain without including the header (which would create a cycle
 * through smb_internal.h). */
void chimera_smb_async_interim_drain(
    struct chimera_smb_conn *conn);

/* Abandon the SMB Direct request reassembly in progress on conn, if any:
 * release its buffer and zero the counters.  Idempotent. */
static inline void
chimera_smb_direct_reasm_reset(
    struct evpl             *evpl,
    struct chimera_smb_conn *conn)
{
    for (int i = 0; i < conn->rdma_reasm_niov; i++) {
        evpl_iovec_release(evpl, &conn->rdma_reasm_iov[i]);
    }

    conn->rdma_reasm_niov   = 0;
    conn->rdma_reasm_length = 0;
    conn->rdma_reasm_total  = 0;
} /* chimera_smb_direct_reasm_reset */

/* Drop the SMB Direct replies still waiting for send credits on conn, and
 * forget its send credits: the connection is gone or about to be reused.
 * Idempotent. */
static inline void
chimera_smb_direct_tx_reset(
    struct evpl             *evpl,
    struct chimera_smb_conn *conn)
{
    struct chimera_smb_direct_tx *tx;

    while ((tx = conn->rdma_tx_head)) {
        conn->rdma_tx_head = tx->next;
        evpl_iovecs_release(evpl, tx->iov, tx->niov);
        free(tx);
    }

    conn->rdma_tx_tail      = NULL;
    conn->rdma_send_credits = 0;
    conn->rdma_empty_owed   = 0;
} /* chimera_smb_direct_tx_reset */

static inline void
chimera_smb_conn_free(
    struct chimera_server_smb_thread *thread,
    struct chimera_smb_conn          *conn)
{
    struct chimera_smb_session_handle  *session_handle, *tmp;
    struct chimera_smb_lease_break_msg *bmsg, **bpp;

    /* Drop all parked CHANGE_NOTIFY requests silently — the bind is
     * being torn down so a CANCELLED reply would race the destroy and
     * the client is already gone. */
    while (conn->parked_notifies) {
        chimera_smb_notify_drop(conn->parked_notifies);
    }

    /* Drain requests pending an async-interim. CREATEs whose continuation can
     * be cancelled are reclaimed here. Requests still owned by a VFS callback
     * complete through the normal path; async.armed == 0 skips re-cancellation.
     */
    chimera_smb_async_interim_drain(conn);

    /* Drain any lease-break notifications still queued for this connection and
     * mark it tearing-down so a break_cb racing on another thread won't enqueue
     * a send against the bind we're about to free.  This runs on conn->thread,
     * the same thread as the lease-break doorbell handler, so the two never
     * interleave; only the cross-thread enqueue needs the lock. */
    evpl_mutex_lock(&thread->lease_break_lock);
    conn->lease_break_tearing_down = 1;
    bpp                            = &thread->lease_break_ready;
    while (*bpp) {
        if ((*bpp)->conn == conn) {
            bmsg = *bpp;
            *bpp = bmsg->next;
            free(bmsg);
        } else {
            bpp = &(*bpp)->next;
        }
    }
    evpl_mutex_unlock(&thread->lease_break_lock);

    /* Clear create_conn pointers on every open_file that references
     * this conn.  When the session refcount drops to zero below, the
     * trees and their opens get torn down — but if multi-channel keeps
     * the session alive past this conn, the opens persist with stale
     * create_conn pointers that the OPLOCK_BREAK path would dereference.
     *
     * A break notification is pinned to the connection that created the open,
     * so an open whose create_conn is this dying channel has an in-flight break
     * that can no longer be delivered -- while under multichannel the session,
     * and the client, outlive the channel.  Left alone the claim sits BREAKING
     * until the break deadline.
     *
     * Whether that is right depends on who is waiting.  If nobody is, abandon
     * it: a durable reconnect must get its full lease back, which is what
     * smb2.durable-open.lease-disconnect-race asserts, and applying the break
     * would cost the holder caching rights nobody asked it to give up.  If an
     * opener is parked on it, abandoning strands that opener for the whole
     * deadline -- 30 s, longer than the 20 s the MS-SMB2 adapter waits -- so
     * the break must be applied and the opener released.  Collect the affected
     * files here and resolve them below, once the tree/session locks this walk
     * holds are dropped (the claim layer takes file->lock). */
    uint64_t brk_fh_hash[CHIMERA_SMB_CONN_BREAK_FIXUP_MAX];
    uint8_t  brk_fh[CHIMERA_SMB_CONN_BREAK_FIXUP_MAX][CHIMERA_VFS_FH_SIZE];
    uint8_t  brk_fh_len[CHIMERA_SMB_CONN_BREAK_FIXUP_MAX];
    int      brk_n = 0;

    HASH_ITER(hh, conn->session_handles, session_handle, tmp)
    {
        struct chimera_smb_session *s = session_handle->session;
        int                         i;
        int                         sibling_channel;

        if (!s) {
            continue;
        }

        /* num_channels still counts this channel here -- conn_free does not
         * release the session handles (and decrement it) until below. */
        evpl_mutex_lock(&thread->shared->sessions_lock);
        sibling_channel = s->num_channels > 1;
        evpl_mutex_unlock(&thread->shared->sessions_lock);

        /* Walk the session's trees under session->lock, matching
         * chimera_smb_session_park_durables / _flush_notifies: a concurrent
         * chimera_smb_tree_disconnect on another channel clears s->trees[i] and
         * frees the tree under session->lock, so reading the slot and taking
         * tree->open_files_lock without it can touch a freed/recycled tree.  The
         * lock order session->lock -> open_files_lock matches those iterators. */
        evpl_mutex_lock(&s->lock);
        for (i = 0; i < s->max_trees; i++) {
            struct chimera_smb_tree      *t = s->trees[i];
            struct chimera_smb_open_file *of;
            struct chimera_smb_open_file *tmp_of;
            int                           b;

            if (!t) {
                continue;
            }
            for (b = 0; b < CHIMERA_SMB_OPEN_FILE_BUCKETS; b++) {
                evpl_mutex_lock(&t->open_files_lock[b]);
                HASH_ITER(hh, t->open_files[b], of, tmp_of)
                {
                    if (of->create_conn == conn) {
                        of->create_conn = NULL;
                        /* Only when the client is still reachable: a session
                         * with another bound channel is one whose holder is
                         * merely unreachable on THIS transport, so the break it
                         * never acked is ours to resolve.  A session losing its
                         * last channel is a holder that has genuinely gone away
                         * -- its durable handle is preserved for reconnect and
                         * must come back with the full lease it never gave up
                         * (smb2.durable-open.lease-disconnect-race), so leave
                         * that break exactly as it is. */
                        if (sibling_channel && of->handle && of->handle->fh_len &&
                            brk_n < CHIMERA_SMB_CONN_BREAK_FIXUP_MAX) {
                            memcpy(brk_fh[brk_n], of->handle->fh,
                                   of->handle->fh_len);
                            brk_fh_len[brk_n]  = of->handle->fh_len;
                            brk_fh_hash[brk_n] = of->handle->fh_hash;
                            brk_n++;
                        }
                    }
                }
                evpl_mutex_unlock(&t->open_files_lock[b]);
            }
        }
        evpl_mutex_unlock(&s->lock);
    }

    /* Resolve the undeliverable breaks collected above, now that no tree or
    * session lock is held.  Only the ones an opener is actually parked on:
    * everything else keeps today's behaviour of letting the break lapse. */
    if (brk_n) {
        struct chimera_vfs_state *vfs_state =
            thread->vfs_thread->vfs->vfs_state;
        int                       i;
        bool                      released = false;

        for (i = 0; i < brk_n; i++) {
            if (!chimera_vfs_claim_has_break_waiter(vfs_state, brk_fh[i],
                                                    brk_fh_len[i],
                                                    brk_fh_hash[i])) {
                continue;
            }
            chimera_smb_info(
                "break holder's channel died with an opener parked on it: "
                "fh_hash %016lx conn %p -- applying the break",
                (unsigned long) brk_fh_hash[i], (void *) conn);
            chimera_vfs_claim_revoke_breaks(vfs_state, brk_fh[i],
                                            brk_fh_len[i], brk_fh_hash[i],
                                            NULL);
            released = true;
        }

        /* The parked CREATE lives on some other connection, possibly on another
         * thread; ring every thread's resume doorbell so each completes its own. */
        if (released) {
            chimera_smb_create_resume_parked_broadcast(thread);
        }
    }

    HASH_ITER(hh, conn->session_handles, session_handle, tmp)
    {
        HASH_DELETE(hh, conn->session_handles, session_handle);

#ifdef CHIMERA_HAVE_GSSAPI
        if (session_handle->ctx != GSS_C_NO_CONTEXT) {

            chimera_smb_debug("chimera_smb_conn_free freeing context for "
                              "session_handle %p\n", session_handle);

            gss_delete_sec_context(&conn->gss_minor,
                                   &session_handle->ctx, NULL);
            session_handle->ctx = GSS_C_NO_CONTEXT;
        }
#endif // ifdef CHIMERA_HAVE_GSSAPI

        if (session_handle->session) {
            /* A bound additional channel is going away; free its slot so the
             * session can accept another channel later (MS-SMB2 §3.3.5.5.3). */
            if (session_handle->bound_channel) {
                evpl_mutex_lock(&thread->shared->sessions_lock);
                if (session_handle->session->num_channels > 0) {
                    session_handle->session->num_channels--;
                }
                evpl_mutex_unlock(&thread->shared->sessions_lock);
                session_handle->bound_channel = 0;
            }

            /* The transport for this connection has dropped: any durable handle
             * left open on a session whose last channel this was must be
             * preserved for reconnect (preserve_durable = true). */
            chimera_smb_session_release(thread, thread->shared, session_handle->session, true);
        }

        chimera_smb_session_handle_free(thread, session_handle);
    }

    /* last_session_handle is a raw cache into session_handles (above); the
     * loop just freed every entry, so drop the dangling pointer before this
     * conn struct is returned to the free list.  Otherwise a later reuse of
     * the pooled conn (chimera_smb_conn_alloc) inherits a pointer to a freed,
     * recycled handle, and the session-resolution fast path hands it out for
     * a request whose session id happens to match the recycled handle's
     * current session -- which then aborts in chimera_smb_logoff. */
    conn->last_session_handle = NULL;

#ifdef CHIMERA_HAVE_GSSAPI
    if (conn->nascent_ctx != GSS_C_NO_CONTEXT) {
        gss_delete_sec_context(&conn->gss_minor, &conn->nascent_ctx, NULL);
        conn->nascent_ctx = GSS_C_NO_CONTEXT;
    }

    if (conn->gss_output.value) {
        gss_release_buffer(&conn->gss_minor, &conn->gss_output);
        conn->gss_output.value  = NULL;
        conn->gss_output.length = 0;
    }
#endif // ifdef CHIMERA_HAVE_GSSAPI

    if (conn->ntlm_output) {
        free(conn->ntlm_output);
        conn->ntlm_output     = NULL;
        conn->ntlm_output_len = 0;
    }

    // Cleanup GSSAPI context if initialized
    smb_gssapi_cleanup(&conn->gssapi_ctx);

    /* A peer that went away part way through sending a request over SMB
     * Direct leaves its reassembly buffer behind. */
    chimera_smb_direct_reasm_reset(thread->evpl, conn);

    /* And one that stopped granting send credits leaves replies waiting. */
    chimera_smb_direct_tx_reset(thread->evpl, conn);

    /* Invalidate compounds still in flight for this connection: any whose VFS
     * work completes after this point sees the generation mismatch in
     * chimera_smb_compound_reply and drops its reply rather than sending into
     * a freed (or recycled) bind. */
    conn->generation++;

    /* The lookups still parked on this connection finish without it: they
     * are no longer its to list. */
    conn->lsarpc_pending = NULL;

    /* Drop from the owning thread's active-connection list before returning the
     * conn to the pool (the resume doorbell walks active_conns). */
    DL_DELETE2(thread->active_conns, conn, active_prev, active_next);

    LL_PREPEND(thread->free_conns, conn);
} /* chimera_smb_conn_free */


static inline struct chimera_smb_tree *
chimera_smb_tree_alloc(struct chimera_server_smb_shared *shared)
{
    struct chimera_smb_tree *tree;

    evpl_mutex_lock(&shared->trees_lock);

    tree = shared->free_trees;

    if (tree) {
        LL_DELETE(shared->free_trees, tree);
    } else {
        tree = calloc(1, sizeof(*tree));

        for (int i = 0; i < CHIMERA_SMB_OPEN_FILE_BUCKETS; i++) {
            evpl_mutex_init(&tree->open_files_lock[i], NULL);
        }
        evpl_mutex_init(&tree->pending_creates_lock, NULL);
    }

    tree->fh_expiration.tv_sec  = 0;
    tree->fh_expiration.tv_nsec = 0;
    tree->refcnt                = 1;

    evpl_mutex_unlock(&shared->trees_lock);
    return tree;
} /* chimera_smb_tree_alloc */

static inline void
chimera_smb_tree_free(
    struct chimera_server_smb_thread *thread,
    struct chimera_server_smb_shared *shared,
    struct chimera_smb_tree          *tree,
    bool                              preserve_durable)
{
    struct chimera_smb_open_file    *open_file, *tmp;
    struct chimera_smb_notify_state *gc_states = NULL;
    struct chimera_smb_notify_state *nstate;
    struct chimera_smb_request      *lock_aborts = NULL;
    struct chimera_smb_request      *labort;
    struct chimera_smb_request      *pcreate;
    bool                             closed_breaking = false;
    int                              i;

    for (i = 0; i < CHIMERA_SMB_OPEN_FILE_BUCKETS; i++) {

        evpl_mutex_lock(&tree->open_files_lock[i]);

        HASH_ITER(hh, tree->open_files[i], open_file, tmp)
        {
            chimera_smb_abort_if(open_file->refcnt == 0, "open file refcnt is 0 at tree destruction");
            HASH_DELETE(hh, tree->open_files[i], open_file);

            /* Detach any blocking byte-range LOCK parked on this open (MS-SMB2
             * smb2.lock.cancel-tdis / cancel-logoff) BEFORE the durable-preserve
             * decision: a blocking lock cannot survive a disconnect/teardown, so
             * abort it even when the handle itself is preserved durable.  Defer
             * its completion until the bucket lock is dropped — finishing it
             * releases the open_file reference it holds, which re-takes this same
             * bucket lock.  The parked request keeps refcnt > 0, so the open is not
             * freed in this loop; the deferred completion below drops that ref.
             * Aborts are chained on lock.lock_resume_next (the abort cleared it). */
            labort = chimera_smb_lock_abort_parked(thread, open_file);
            if (labort) {
                labort->lock.lock_resume_next = lock_aborts;
                lock_aborts                   = labort;
            }

            /* A durable/persistent open survives the teardown of its session
             * (connection loss or a graceful LOGOFF, MS-SMB2 3.3.5.6): keep the
             * object allocated with its leases, share reservation, byte-range
             * locks and VFS handle intact, and hand ownership to the durable
             * registry with a reconnect deadline.  Do NOT mark CLOSED (a
             * reconnect must be able to re-home it), drain locks, release
             * sharemode, or free.  The single tree reference becomes the
             * registry's reference, so refcnt is left untouched (steady-state 1).
             *
             * A TREE_DISCONNECT (preserve_durable == false) is the client
             * explicitly relinquishing every open on that tree (MS-SMB2
             * 3.3.5.7); the durable property does not apply, so fall through to
             * the normal close path, which also forgets the registry entry --
             * a later durable reconnect with the stale FileId then correctly
             * returns OBJECT_NAME_NOT_FOUND. */
            if ((open_file->durable_flags || open_file->resilient) && preserve_durable &&
                chimera_smb_durable_open_preservable(open_file)) {
                /* Clear create_conn BEFORE deciding park-vs-close: a break
                 * that begins after this point finds no live member, revokes
                 * the lease and marks the open YIELDED (so a reconnect is
                 * refused); one that began before is seen by the
                 * break_in_flight check below and the open is closed instead
                 * of parked (MS-SMB2 3.3.7.1) -- between them, an unackable
                 * break can no longer wedge a conflicting CREATE behind the
                 * full break deadline. */
                open_file->create_conn = NULL;
                if (!chimera_smb_durable_open_break_in_flight(open_file)) {
                    open_file->flags |= CHIMERA_SMB_OPEN_FILE_PARKED;
                    /* park acquires the registry lock under this bucket lock —
                     * the bucket -> registry order is observed everywhere. */
                    chimera_smb_durable_park(shared, open_file);
                    continue;
                }
                /* Mid-break at disconnect: fall through to the normal close,
                 * which releases the grant (resolving the break) and forgets
                 * the registry entry.  Wake the parked-CREATE sweeps once the
                 * bucket walk finishes. */
                closed_breaking = true;
            }

            /* Detach any CHANGE_NOTIFY watch/parked request from this open and
             * defer its teardown until after the bucket lock is dropped:
             * completing a parked request releases the open_file reference it
             * holds, which re-takes this same bucket lock.  A parked request
             * keeps refcnt > 0, so the open_file is NOT freed in this loop —
             * its final release happens in the deferred chimera_smb_notify_close
             * below.  A watch with no parked request holds no reference, so the
             * open_file is freed here and the deferred close just frees the
             * detached state + destroys the VFS watch. */
            nstate = open_file->notify_state;
            if (nstate) {
                open_file->notify_state = NULL;
                nstate->gc_next         = gc_states;
                gc_states               = nstate;
            }

            open_file->flags |= CHIMERA_SMB_OPEN_FILE_CLOSED;

            if (open_file->type == CHIMERA_SMB_OPEN_FILE_TYPE_FILE &&
                tree->share) {
                chimera_smb_sharemode_release(&tree->share->sharemode,
                                              open_file);
            }

            open_file->refcnt--;

            if (open_file->refcnt == 0) {
                /* Final teardown of a live durable open on a graceful
                 * tree/session teardown: drop its registry entry so a later
                 * reconnect with the stale FileId is not matched against a
                 * freed open_file. */
                if (open_file->durable_flags || open_file->resilient) {
                    chimera_smb_durable_forget(shared, open_file->file_id.pid);
                }
                {
                    /* Abrupt teardown (disconnect / LOGOFF / TREE_DISCONNECT)
                     * of an open this teardown is genuinely DISCARDING: route
                     * the VFS handle release through the delete-on-close-aware
                     * path, exactly as a clean CLOSE does
                     * (smb2.lease.initial_delete_*).  If this open armed the
                     * delete and no other SMB open holds the file, the file is
                     * unlinked now; if another does, the delete is left for
                     * the last of them.  A preserved/parked durable handle
                     * never reaches here -- it was parked via `continue` above
                     * with its VFS handle kept intact -- so its file is never
                     * deleted on disconnect. */
                    struct chimera_vfs_doc_info doc_info;

                    if (chimera_smb_open_file_drain_release_doc(thread,
                                                                open_file,
                                                                &doc_info)) {
                        chimera_smb_teardown_doc_unlink(thread, &doc_info);
                    }
                }
                chimera_smb_open_file_free(thread, open_file);
            }
        }

        evpl_mutex_unlock(&tree->open_files_lock[i]);
    }

    /* Tear down notify state detached above, now that no bucket lock is held.
     * For a still-parked request this sends STATUS_NOTIFY_CLEANUP (the
     * connection is alive on a TREE_DISCONNECT / LOGOFF) and releases the
     * open_file reference it held — its final reference, so the open is freed
     * here.  During hard connection teardown chimera_smb_conn_free has already
     * dropped the parked requests silently, so there is nothing to send and
     * only the watch + state are freed. */
    while (gc_states) {
        nstate    = gc_states;
        gc_states = nstate->gc_next;
        chimera_smb_notify_close(shared->vfs->vfs_notify, nstate);
    }

    /* Complete the blocking LOCKs aborted above with RANGE_NOT_LOCKED, now that
     * no bucket lock is held (the completion drops the open_file reference, which
     * re-takes the bucket lock and frees the open). */
    while (lock_aborts) {
        labort      = lock_aborts;
        lock_aborts = labort->lock.lock_resume_next;

        labort->lock.lock_resume_next = NULL;
        chimera_smb_lock_park_finish(labort, labort->lock.resume_status);
    }

    /* Closing a mid-break durable open above resolved its (unackable) break;
     * CREATEs parked on that break wait for a doorbell, not the VFS pump, so
     * wake this thread's sweep and every peer's (the conflicting CREATE
     * usually lives on another connection's thread). */
    if (closed_breaking) {
        evpl_ring_doorbell(&thread->lease_resume_doorbell);
        chimera_smb_create_resume_parked_broadcast(thread);
    }

    /* Detach any DH2Q creates still registered as deferred-and-not-yet-hashed on
     * this tree (tree->pending_creates).  A deferred CREATE holds no tree
     * reference -- refcnt is touched only by TREE_DISCONNECT -- so the tree can
     * reach here while a create is parked on a handle-lease break or retrying a
     * disconnecting durable holder, and the free list below does NOT zero the
     * tree.  A surviving head would be inherited by the next tree to take this
     * slot, where chimera_smb_create_pending_match would walk a request from a
     * different tree connect and could answer an unrelated replay
     * FILE_NOT_AVAILABLE (a client's two tree connects share one client_guid).
     * Clear each entry's link as well, so the unregister those requests still run
     * when they resolve is a no-op instead of a walk against a recycled list. */
    evpl_mutex_lock(&tree->pending_creates_lock);
    while ((pcreate = tree->pending_creates)) {
        tree->pending_creates          = pcreate->create.pending_link;
        pcreate->create.pending_link   = NULL;
        pcreate->create.pending_linked = 0;
    }
    evpl_mutex_unlock(&tree->pending_creates_lock);

    /* Every open on this tree has now released its sharemode reservation, so
     * the tree is done with the share: drop the reference taken at
     * TREE_CONNECT.  This may be the last one (the share was removed while the
     * connection was still tearing down), in which case the sharemode table is
     * destroyed here rather than under the client's feet. */
    if (tree->share) {
        chimera_smb_share_release(tree->share);
        tree->share = NULL;
    }

    evpl_mutex_lock(&shared->trees_lock);

    LL_PREPEND(shared->free_trees, tree);

    evpl_mutex_unlock(&shared->trees_lock);
} /* chimera_smb_tree_free */

static inline struct chimera_smb_compound *
chimera_smb_compound_alloc(struct chimera_server_smb_thread *thread)
{
    struct chimera_smb_compound *compound = thread->free_compounds;

    if (compound) {
        LL_DELETE(thread->free_compounds, compound);
    } else {
        compound = calloc(1, sizeof(*compound));
    }

    compound->finish_after_reply = 0;

    /* Root span for this SMB2 compound; parent the VFS ops its requests issue
     * (propagation in chimera_vfs_complete keeps the linkage across async ops). */
    otel_span_start(&compound->otel, "smb2", OTEL_SPAN_SERVER);
    thread->vfs_thread->otel_parent = &compound->otel;

    return compound;
} /* chimera_smb_compound_alloc */

static inline void
chimera_smb_compound_free(
    struct chimera_server_smb_thread *thread,
    struct chimera_smb_compound      *compound)
{
    otel_span_end(&compound->otel);
    thread->vfs_thread->otel_parent = NULL;

    for (int i = 0; i < compound->num_requests; i++) {
        chimera_smb_request_free(thread, compound->requests[i]);
    }

    LL_PREPEND(thread->free_compounds, compound);
} /* chimera_smb_compound_free */

static inline struct chimera_smb_open_file *
chimera_smb_open_file_resolve(
    struct chimera_smb_request *request,
    struct chimera_smb_file_id *file_id)
{
    struct chimera_smb_open_file *open_file;
    struct chimera_smb_tree      *tree = request->tree;
    int                           open_file_bucket;

    chimera_smb_abort_if(!tree, "tree is NULL");

    /* A UINT64_MAX FileId inherits the previous request's FileId, but only in a
     * related compound (MS-SMB2 3.3.5.2.7.2).  For an unrelated request it is
     * just an invalid handle and must resolve to FILE_CLOSED, not the prior
     * request's file. */
    if (unlikely(file_id->pid == UINT64_MAX || file_id->vid == UINT64_MAX)) {
        if (!(request->smb2_hdr.flags & SMB2_FLAGS_RELATED_OPERATIONS) ||
            request->compound->saved_file_id.pid == UINT64_MAX ||
            request->compound->saved_file_id.vid == UINT64_MAX) {
            return NULL;
        }
        /* A related request inherits the WHOLE saved FileId, not field-by-field:
         * Windows/Samba ignore the per-field bytes once the request is related
         * (some clients leave one half as a literal 0, e.g. the placeholder
         * { UINT64_MAX, 0 } compound_async.getinfo_middle sends), so a literal
         * value in the other half must not be HASH_FINDed as-is. */
        *file_id = request->compound->saved_file_id;
    }

    open_file_bucket = file_id->vid & CHIMERA_SMB_OPEN_FILE_BUCKET_MASK;

    evpl_mutex_lock(&tree->open_files_lock[open_file_bucket]);

    HASH_FIND(hh, tree->open_files[open_file_bucket], file_id, sizeof(*file_id), open_file);

    if (likely(open_file)) {
        if (likely(!(open_file->flags & CHIMERA_SMB_OPEN_FILE_CLOSED))) {
            open_file->refcnt++;
            /* A non-replay request operating on a durable open ends its
             * replay-eligibility window (MS-SMB2 3.3.5.9.10): a later replayed
             * create that matches this handle is then treated as a normal open
             * (smb2.replay.replay-twice-durable). */
            if (!request->is_replay) {
                open_file->flags &= ~CHIMERA_SMB_OPEN_FILE_REPLAY_ELIGIBLE;
            }
        } else {
            open_file = NULL;
        }
    }

    evpl_mutex_unlock(&tree->open_files_lock[open_file_bucket]);

    /* Record the FileId this op resolved so a subsequent compound-related
     * request can inherit it (FileId 0xFFFF.../0xFFFF...).  Only CREATE used to
     * seed saved_file_id, which left a related op chained behind a non-CREATE
     * lead (e.g. FLUSH+related CLOSE, or GETINFO in the middle of a chain)
     * unable to find the handle and failing FILE_CLOSED
     * (compound_async.flush_close / flush_flush / getinfo_middle).  Any op that
     * successfully resolved a concrete handle is a valid inheritance source. */
    if (likely(open_file)) {
        request->compound->saved_file_id = *file_id;
    }

    return open_file;
} /* chimera_smb_open_file_resolve */

/*
 * MS-SMB2 §3.3.5.2.10 "Verifying the Channel Sequence Number".  Compare the
 * request's ChannelSequence against the highest seen on this Open.  Returns true
 * when the op must be rejected as stale (only mutating ops -- WRITE/SET_INFO/
 * IOCTL -- reject; READ tolerates a stale sequence).  An equal-or-ahead sequence
 * advances the Open's tracked value; a behind sequence (delta in [0x8000,0xFFFF]
 * mod 0x10000) is stale.  The first op on a not-yet-seeded Open just seeds it
 * (opens are normally seeded from the CREATE's sequence at grant time).
 */
static inline bool
chimera_smb_channel_sequence_stale(
    struct chimera_smb_open_file *open_file,
    uint16_t                      req_cs,
    int                           mutating)
{
    uint16_t delta;

    if (!open_file->channel_sequence_valid) {
        open_file->channel_sequence       = req_cs;
        open_file->channel_sequence_valid = 1;
        return false;
    }

    delta = (uint16_t) (req_cs - open_file->channel_sequence);

    if (delta >= 0x8000) {
        /* Stale (behind).  Mutating ops are rejected; reads proceed without
         * advancing the tracked sequence. */
        return mutating ? true : false;
    }

    /* Equal or ahead: this becomes the new high-water sequence.  The forward
     * jump advances REGARDLESS of SMB2_FLAGS_REPLAY_OPERATION -- the Windows
     * reference behavior (smb2.replay.channel-sequence) treats a replayed and a
     * fresh forward jump identically, so the replay flag plays no role here
     * (the premise of #1290 is contradicted by that conformance test). */
    open_file->channel_sequence = req_cs;
    return false;
} /* chimera_smb_channel_sequence_stale */

/*
 * Resolve the open_file that owns the caching lease registered under `lease_key`
 * (an SMB2 RqLs lease).  A lease is a per-client (ClientGuid) identity in the
 * client's lease table (MS-SMB2 3.3.1.x / 3.3.5.22.1): the same lease key may be
 * used by opens under any tree-connect of the session, and the break ack may
 * arrive on a different tree than the one the lease-bearing open lives on (e.g.
 * a multichannel client, or one that reached the file via a different share).
 * So the lookup must span every tree of the session, not just request->tree --
 * mirroring chimera_smb_session_lease_key_conflict below.  Unlike file_id, lease
 * keys are not hashed, so this scans the open_files buckets -- a lease-break ack
 * is rare relative to I/O, so the linear scan is acceptable; a dedicated
 * lease-key index is a later optimization.  Multiple opens may share one lease
 * key (coalesced), but only the one that inserted the lease carries
 * caching_lease_inserted, so match on that.  On success the returned open_file
 * has had its refcnt bumped (release with chimera_smb_open_file_release).
 */
static inline struct chimera_smb_open_file *
chimera_smb_open_file_resolve_by_lease_key(
    struct chimera_smb_request *request,
    const uint8_t              *lease_key)
{
    struct chimera_smb_open_file *open_file, *tmp, *found = NULL;
    struct chimera_smb_session   *session;
    int                           t, b;

    chimera_smb_abort_if(!request->session_handle, "session_handle is NULL");
    session = request->session_handle->session;
    chimera_smb_abort_if(!session, "session is NULL");

    evpl_mutex_lock(&session->lock);
    for (t = 0; t < session->max_trees && !found; t++) {
        struct chimera_smb_tree *tree = session->trees[t];

        if (!tree) {
            continue;
        }
        for (b = 0; b < CHIMERA_SMB_OPEN_FILE_BUCKETS && !found; b++) {
            evpl_mutex_lock(&tree->open_files_lock[b]);
            HASH_ITER(hh, tree->open_files[b], open_file, tmp)
            {
                if (!(open_file->flags & CHIMERA_SMB_OPEN_FILE_CLOSED) &&
                    open_file->caching_lease_inserted &&
                    open_file->oplock_level == SMB2_OPLOCK_LEVEL_LEASE &&
                    memcmp(open_file->lease_key, lease_key, 16) == 0) {
                    open_file->refcnt++;
                    found = open_file;
                    break;
                }
            }
            evpl_mutex_unlock(&tree->open_files_lock[b]);
        }
    }
    evpl_mutex_unlock(&session->lock);

    return found;
} /* chimera_smb_open_file_resolve_by_lease_key */

/*
 * A lease key is bound to exactly one file per client (MS-SMB2 3.3.5.9.8): a
 * client may not use the same lease key on two different files.  Returns true if
 * any live open in the session already holds this lease key on a DIFFERENT file
 * than (fh, fh_len) -- in which case the create must be rejected with
 * STATUS_INVALID_PARAMETER.  A re-open of the SAME file under the key (coalesce)
 * is not a conflict.  Scans the session's trees' open_files (lease creates are
 * rare relative to I/O, so the linear scan is acceptable). A NULL fh asks
 * whether the key is bound to any file, before name lookup/materialization.
 */
static inline bool
chimera_smb_session_lease_key_conflict(
    struct chimera_smb_session *session,
    const uint8_t              *key,
    const uint8_t              *fh,
    uint32_t                    fh_len)
{
    bool conflict = false;
    int  t;

    evpl_mutex_lock(&session->lock);
    for (t = 0; t < session->max_trees && !conflict; t++) {
        struct chimera_smb_tree      *tree = session->trees[t];
        struct chimera_smb_open_file *of, *tmp;
        int                           b;

        if (!tree) {
            continue;
        }
        for (b = 0; b < CHIMERA_SMB_OPEN_FILE_BUCKETS && !conflict; b++) {
            evpl_mutex_lock(&tree->open_files_lock[b]);
            HASH_ITER(hh, tree->open_files[b], of, tmp)
            {
                if (!(of->flags & CHIMERA_SMB_OPEN_FILE_CLOSED) &&
                    of->oplock_level == SMB2_OPLOCK_LEVEL_LEASE &&
                    of->handle &&
                    memcmp(of->lease_key, key, 16) == 0 &&
                    (!fh || of->handle->fh_len != fh_len ||
                     memcmp(of->handle->fh, fh, fh_len) != 0)) {
                    conflict = true;
                    break;
                }
            }
            evpl_mutex_unlock(&tree->open_files_lock[b]);
        }
    }
    evpl_mutex_unlock(&session->lock);
    return conflict;
} /* chimera_smb_session_lease_key_conflict */

/*
 * Cache-grant membership.  A VFS-owned cache grant (chimera_vfs_claim_grant)
 * may be shared by several opens under one (client, lease key); each such open is
 * threaded onto grant->members so a break callback running on an arbitrary thread
 * can pick a still-connected member to deliver the OPLOCK_BREAK on (and revoke the
 * lease when no member is live).  The list is guarded by the grant's file->lock.
 */
static inline void
chimera_smb_grant_add_member(
    struct chimera_vfs_claim_grant *grant,
    struct chimera_smb_open_file   *open_file)
{
    evpl_mutex_lock(&grant->file->lock);
    open_file->grant_member_next = grant->members;
    grant->members               = open_file;
    evpl_mutex_unlock(&grant->file->lock);
} /* chimera_smb_grant_add_member */

static inline void
chimera_smb_grant_remove_member(
    struct chimera_vfs_claim_grant *grant,
    struct chimera_smb_open_file   *open_file)
{
    struct chimera_smb_open_file **pp;

    evpl_mutex_lock(&grant->file->lock);
    for (pp = (struct chimera_smb_open_file **) &grant->members; *pp;
         pp = &(*pp)->grant_member_next) {
        if (*pp == open_file) {
            *pp = open_file->grant_member_next;
            break;
        }
    }
    open_file->grant_member_next = NULL;
    evpl_mutex_unlock(&grant->file->lock);
} /* chimera_smb_grant_remove_member */

/*
 * The rights a setattr through an open holds from the open itself, for
 * chimera_vfs_setattr_granted: a handle granted FILE_WRITE_ATTRIBUTES may set
 * explicit times and DOS attributes, whoever owns the file.  The right counts
 * only where the open's maximal access holds it too: what the object's
 * descriptor grants, in the server's Windows-terms view, or full control for a
 * directory this CREATE made (the creator's grant, MS-FSA 2.1.5.1.1).  That
 * bound matters because not every CREATE path checks the access it records: a
 * FILE_CREATE that makes its file is granted what it asks for, whatever the
 * descriptor the file inherits says.
 */
static inline uint32_t
chimera_smb_setattr_rights(
    uint32_t granted_access,
    uint32_t maximal_access)
{
    return granted_access & maximal_access & SMB2_FILE_WRITE_ATTRIBUTES;
} /* chimera_smb_setattr_rights */

/* As chimera_smb_open_file_release, but when this drops the last reference
 * and the open was its file's last SMB open with a delete owed, the delete is
 * reported in *owed and left to the caller (a CLOSE removes the file before it
 * answers).  owed->record is NULL when there is none. */
static inline void
chimera_smb_open_file_release_owed(
    struct chimera_smb_request     *request,
    struct chimera_smb_open_file   *open_file,
    struct chimera_smb_owed_delete *owed)
{
    /* Lock the bucket of the tree the open is actually hashed into, not
     * request->tree: a lease-break ack may resolve an open living under a
     * different tree-connect of the same session (see
     * chimera_smb_open_file_resolve_by_lease_key). */
    struct chimera_smb_tree      *tree              = open_file->tree;
    struct chimera_smb_open_file *open_file_to_free = NULL;
    int                           open_file_bucket;
    bool                          released_cache = false;

    chimera_smb_abort_if(!tree, "tree is NULL");

    owed->record     = NULL;
    owed->file_state = NULL;

    open_file_bucket = open_file->file_id.vid & CHIMERA_SMB_OPEN_FILE_BUCKET_MASK;

    evpl_mutex_lock(&tree->open_files_lock[open_file_bucket]);

    chimera_smb_abort_if(open_file->refcnt == 0, "open file refcnt is 0 at release");

    open_file->refcnt--;

    if (open_file->refcnt == 0) {
        /* Final teardown of a live durable open (e.g. an explicit CLOSE):
         * drop its registry entry before the object is recycled. */
        if (open_file->durable_flags || open_file->resilient) {
            chimera_smb_durable_forget(request->compound->thread->shared,
                                       open_file->file_id.pid);
        }
        released_cache = open_file->grant != NULL;
        chimera_smb_open_file_drain_locks_owed(request->compound->thread,
                                               open_file, owed);
        if (open_file->handle) {
            chimera_vfs_release(request->compound->thread->vfs_thread, open_file->handle);
        }

        open_file_to_free = open_file;
    }

    evpl_mutex_unlock(&tree->open_files_lock[open_file_bucket]);

    if (open_file_to_free) {
        chimera_smb_open_file_free(request->compound->thread, open_file_to_free);
    }
    if (released_cache) {
        chimera_smb_create_resume_parked_broadcast(request->compound->thread);
    }
} // chimera_smb_open_file_release_owed

static inline void
chimera_smb_open_file_release(
    struct chimera_smb_request   *request,
    struct chimera_smb_open_file *open_file)
{
    struct chimera_smb_owed_delete owed;

    chimera_smb_open_file_release_owed(request, open_file, &owed);
    if (owed.record) {
        /* The open's last reference went with a request other than its CLOSE
         * (or its CLOSE had the removal to wait for already): nothing waits
         * on this removal. */
        chimera_smb_owed_delete_unlink(request->compound->thread, &owed, NULL);
    }
} // chimera_smb_open_file_release

/*
 * Release an open_file reference without a request context.
 * Used by parked notify requests which outlive their original request.
 */
static inline void
chimera_smb_open_file_release_nr(
    struct chimera_server_smb_thread *thread,
    struct chimera_smb_tree          *tree,
    struct chimera_smb_open_file     *open_file)
{
    struct chimera_smb_open_file  *open_file_to_free = NULL;
    struct chimera_smb_owed_delete owed              = { 0 };
    int                            open_file_bucket;
    bool                           released_cache = false;

    open_file_bucket = open_file->file_id.vid & CHIMERA_SMB_OPEN_FILE_BUCKET_MASK;

    evpl_mutex_lock(&tree->open_files_lock[open_file_bucket]);

    chimera_smb_abort_if(open_file->refcnt == 0, "open file refcnt is 0 at release");

    open_file->refcnt--;

    if (open_file->refcnt == 0) {
        if (open_file->durable_flags || open_file->resilient) {
            chimera_smb_durable_forget(thread->shared, open_file->file_id.pid);
        }
        released_cache = open_file->grant != NULL;
        chimera_smb_open_file_drain_locks_owed(thread, open_file, &owed);
        if (open_file->handle) {
            chimera_vfs_release(thread->vfs_thread, open_file->handle);
        }

        open_file_to_free = open_file;
    }

    evpl_mutex_unlock(&tree->open_files_lock[open_file_bucket]);

    if (open_file_to_free) {
        chimera_smb_open_file_free(thread, open_file_to_free);
    }
    if (owed.record) {
        chimera_smb_owed_delete_unlink(thread, &owed, NULL);
    }
    if (released_cache) {
        chimera_smb_create_resume_parked_broadcast(thread);
    }
} // chimera_smb_open_file_release_nr

static inline struct chimera_smb_open_file *
chimera_smb_open_file_close(
    struct chimera_smb_request *request,
    struct chimera_smb_file_id *file_id)
{
    struct chimera_smb_open_file *open_file;
    struct chimera_smb_tree      *tree = request->tree;
    int                           open_file_bucket;

    chimera_smb_abort_if(!tree, "tree is NULL");

    /* Only a related compound request inherits the previous request's FileId
     * from a UINT64_MAX placeholder; for an unrelated request it is an invalid
     * handle and must report FILE_CLOSED (MS-SMB2 3.3.5.2.7.2). */
    if (unlikely(file_id->pid == UINT64_MAX || file_id->vid == UINT64_MAX)) {
        if (!(request->smb2_hdr.flags & SMB2_FLAGS_RELATED_OPERATIONS) ||
            request->compound->saved_file_id.pid == UINT64_MAX ||
            request->compound->saved_file_id.vid == UINT64_MAX) {
            return NULL;
        }
        /* Inherit the whole saved FileId (see chimera_smb_open_file_resolve). */
        *file_id = request->compound->saved_file_id;
    }

    open_file_bucket = file_id->vid & CHIMERA_SMB_OPEN_FILE_BUCKET_MASK;

    evpl_mutex_lock(&tree->open_files_lock[open_file_bucket]);

    HASH_FIND(hh, tree->open_files[open_file_bucket], file_id, sizeof(*file_id), open_file);

    if (open_file) {

        chimera_smb_abort_if(open_file->refcnt == 0, "open file refcnt is 0 at close");

        if (open_file->flags & CHIMERA_SMB_OPEN_FILE_CLOSED) {
            chimera_smb_error("Attempted to close already closed file id %lx.%lx",
                              file_id->pid, file_id->vid);
            open_file = NULL;
        } else {
            open_file->flags |= CHIMERA_SMB_OPEN_FILE_CLOSED;
            HASH_DELETE(hh, tree->open_files[open_file_bucket], open_file);
        }
    }

    evpl_mutex_unlock(&tree->open_files_lock[open_file_bucket]);


    return open_file;
} /* chimera_smb_open_file_remove */

/* Is a reply on this session encrypted?  MS-SMB2 3.3.4.1.4: when the request
 * arrived encrypted, when the session is encrypt-all (Session.EncryptData), or
 * when its tree's share is marked encrypt_data (Share.EncryptData).  A session
 * with no keys never encrypts.  handshake is set for a NEGOTIATE or
 * SESSION_SETUP reply, which precedes the keys and is encrypted only when its
 * request was.  The one rule for every reply path: the compound reply
 * (chimera_smb_reply_encrypt_session in smb.c, for both its compression and
 * encryption decisions) and the async one (chimera_smb_secure_send_snapshot). */
static inline int
chimera_smb_reply_encrypts(
    const struct chimera_smb_session *session,
    int                               received_encrypted,
    int                               handshake,
    const struct chimera_smb_tree    *tree)
{
    if (!session || session->enc_key_len == 0) {
        return 0;
    }

    if (received_encrypted) {
        return 1;
    }

    if (handshake) {
        return 0;
    }

    return (session->flags & CHIMERA_SMB_SESSION_ENCRYPT_DATA) ||
           (tree && tree->share && tree->share->encrypt_data);
} /* chimera_smb_reply_encrypts */
