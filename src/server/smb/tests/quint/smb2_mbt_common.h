/* SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
 *
 * SPDX-License-Identifier: LGPL-2.1-only
 *
 * In-process SMB2 test harness: stands up the chimera SMB server with the
 * memfs backend over libevpl's inproc transport and drives it from a
 * hand-rolled SMB2 wire client on the same thread.  Nothing binds a real
 * port, needs a network namespace, or spawns a daemon -- every probe runs
 * fully parallel, exactly like the NFS MBT harness (nfs3_mbt_common.h).
 *
 * SMB2 is NOT ONC-RPC/XDR, so there are no code-generated stubs: this file
 * hand-builds each SMB2 message (NetBIOS framing + the 64-byte header + a
 * per-command body) and parses the reply, following the server's own
 * parser byte-for-byte (src/server/smb/smb.c, smb2.h, smb_proc_*.c,
 * smb_proc_oplock_break.c).
 *
 * A `smb2_env` owns the shared server + evpl loop; each `smb2_conn` is one
 * SMB2 connection (its own session/tree/FileIds).  Multiple connections
 * share the one loop, which the oplock/lease break lifecycle requires: an
 * ack-required break is delivered on the HOLDER's connection while the
 * conflicting opener's CREATE is deferred (STATUS_PENDING) on ITS
 * connection until the holder acknowledges (verified in the server source),
 * so a two-party test needs two connections.
 *
 * Conformance discipline (DEVIATIONS-SMB.md): this harness is spec-neutral
 * plumbing.  Probes built on it assert MS-SMB2/MS-FSA behavior and record
 * any chimera divergence explicitly -- the harness never encodes an
 * assumption that chimera is correct.
 *
 * Wire facts (all from the server source, verified):
 *   - Framing: 4-byte NetBIOS header, low 24 bits = big-endian length of the
 *     SMB2 message (smb.c:2613 / :1023).
 *   - Fields self-align to their natural boundary from the SMB2 header start;
 *     the header is 64 bytes, so standard MS-SMB2 body offsets match.  Send
 *     all Reserved/padding.
 *   - Auth: raw NTLMSSP (smb_auth.c:54).  Anonymous NTLM -> NULL session:
 *     SESSION_SETUP(Type-1) -> MORE_PROCESSING_REQUIRED + assigned SessionId,
 *     then SESSION_SETUP(Type-3 anonymous, NTLMSSP_NEGOTIATE_ANONYMOUS +
 *     empty NtChallengeResponse, >=88 bytes) -> SUCCESS, IS_NULL, no signing.
 *   - FileId is an opaque 16-byte (persistent, volatile) pair from the CREATE
 *     reply; echo it verbatim on READ/WRITE/CLOSE.
 *   - Lease state bits on the wire are R=0x01, H=0x02, W=0x04 (H and W are
 *     the reverse of the internal VFS mask; smb_internal.h:82).
 */

#ifndef SMB2_MBT_COMMON_H
#define SMB2_MBT_COMMON_H

#include "common/test_host.h"
#include "common/compiler.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#ifdef _WIN32
#include "common/platform.h"
#else // ifdef _WIN32
#include <unistd.h>
#endif // ifdef _WIN32
#include <stdint.h>
#include <inttypes.h>
#include <time.h>

#include "server/server.h"
#include "common/tcp_flavor.h"
#include "prometheus-c.h"
#include "common/mbt_artifacts.h"

#include "evpl/evpl.h"

/* smb2c_exit: how the harness stops. */
#include "smb2_mbt_exit.h"

/* Little-endian field access, UTF-16LE conversion, and the wire-protection
 * cryptography (NTLMv2, SMB3 key derivation, signing, transport encryption)
 * a protected connection profile needs. */
#include "smb2_mbt_wire.h"

/* ---- SMB2 wire constants (values verified in smb2.h) ------------------- */

#define SMB2_HDR_SIZE                           64

/* smb2_command (smb2.h:683) */
#define SMB2_NEGOTIATE                          0x0000
#define SMB2_SESSION_SETUP                      0x0001
#define SMB2_LOGOFF                             0x0002
#define SMB2_TREE_CONNECT                       0x0003
#define SMB2_TREE_DISCONNECT                    0x0004
#define SMB2_CREATE                             0x0005
#define SMB2_CLOSE                              0x0006
#define SMB2_FLUSH                              0x0007
#define SMB2_READ                               0x0008
#define SMB2_WRITE                              0x0009
#define SMB2_IOCTL                              0x000B
#define SMB2_CANCEL                             0x000C
#define SMB2_LOCK                               0x000A
#define SMB2_QUERY_INFO                         0x0010
#define SMB2_SET_INFO                           0x0011
#define SMB2_ECHO                               0x000D
#define SMB2_OPLOCK_BREAK                       0x0012
#define SMB2_QUERY_DIRECTORY                    0x000E
#define SMB2_CHANGE_NOTIFY                      0x000F

/* QUERY_DIRECTORY information classes (MS-FSCC 2.4) */
#define SMB2_FILE_DIRECTORY_INFO_T              0x01
#define SMB2_FILE_FULL_DIR_INFO_T               0x02
#define SMB2_FILE_BOTH_DIR_INFO_T               0x03
#define SMB2_FILE_NAMES_INFO_T                  0x0C
#define SMB2_FILE_ID_BOTH_DIR_INFO_T            0x25
#define SMB2_FILE_ID_FULL_DIR_INFO_T            0x26

/* smb2 header flags (smb2.h:789) */
#define SMB2_FLAGS_SERVER_TO_REDIR              0x00000001
#define SMB2_FLAGS_ASYNC_COMMAND                0x00000002
#define SMB2_FLAGS_RELATED_OPERATIONS           0x00000004
#define SMB2_FLAGS_SIGNED                       0x00000008
/* MS-SMB2 2.2.1.2: the client sets this on a request it is RE-SENDING after a
 * channel/transport failure, so the server can apply exactly-once semantics.
 * Note the value: 0x20000000, NOT 0x00000020 (smb2.h:795). */
#define SMB2_FLAGS_REPLAY_OPERATION             0x20000000

/* NTSTATUS (MS-ERREF) */
#define ST_SUCCESS                              0x00000000u
#define ST_PENDING                              0x00000103u
#define ST_MORE_PROCESSING_REQUIRED             0xC0000016u
#define ST_UNSUCCESSFUL                         0xC0000001u
#define ST_INVALID_PARAMETER                    0xC000000Du
#define ST_SHARING_VIOLATION                    0xC0000043u
#define ST_INVALID_DEVICE_STATE                 0xC0000184u
#define ST_INVALID_OPLOCK_PROTOCOL              0xC00000E3u
#define ST_REQUEST_NOT_ACCEPTED                 0xC00000D0u
#define ST_END_OF_FILE                          0xC0000011u
#define ST_ACCESS_DENIED                        0xC0000022u
#define ST_OBJECT_NAME_INVALID                  0xC0000033u
#define ST_OBJECT_NAME_NOT_FOUND                0xC0000034u
#define ST_OBJECT_NAME_COLLISION                0xC0000035u
#define ST_OBJECT_PATH_NOT_FOUND                0xC000003Au
#define ST_NOT_SUPPORTED                        0xC00000BBu
#define ST_CANCELLED                            0xC0000120u
#define ST_FILE_CLOSED                          0xC0000128u
#define ST_BUFFER_OVERFLOW                      0x80000005u
#define ST_NOT_A_REPARSE_POINT                  0xC0000275u
#define ST_STOPPED_ON_SYMLINK                   0x8000002Du
#define ST_NO_MORE_FILES                        0x80000006u
#define ST_INVALID_INFO_CLASS                   0xC0000003u
#define ST_BUFFER_TOO_SMALL                     0xC0000023u
/* 0xC000022A, STATUS_DUPLICATE_OBJECTID -- the reply to a NON-replay CREATE
* whose DH2Q CreateGuid collides with a live durable open of the same client
* (MS-SMB2 3.3.5.9.10).  It is NOT 0xC000021B (STATUS_DATA_NOT_ACCEPTED). */
#define ST_DUPLICATE_OBJECTID                   0xC000022Au
/* 0xC0000467, STATUS_FILE_NOT_AVAILABLE -- a stale ChannelSequence on a
 * mutating op (MS-SMB2 3.3.5.2.10), and a replayed create whose original is
 * still pending (3.3.5.9.10). */
#define ST_FILE_NOT_AVAILABLE                   0xC0000467u

/* Dialects (smb2.h:20) */
#define SMB2_DIALECT_0210                       0x0210
#define SMB2_DIALECT_0300                       0x0300
#define SMB2_DIALECT_0302                       0x0302
#define SMB2_DIALECT_0311                       0x0311

/* NEGOTIATE Capabilities bits (MS-SMB2 2.2.3) */
#define SMB2_GLOBAL_CAP_ENCRYPTION              0x00000040u


/* Oplock levels (smb2.h:858) */
#define SMB2_OPLOCK_LEVEL_NONE                  0x00
#define SMB2_OPLOCK_LEVEL_II                    0x01
#define SMB2_OPLOCK_LEVEL_EXCLUSIVE             0x08
#define SMB2_OPLOCK_LEVEL_BATCH                 0x09
#define SMB2_OPLOCK_LEVEL_LEASE                 0xFF

/* Lease state bits ON THE WIRE (smb2.h:867): note H=0x02, W=0x04. */
#define SMB2_LEASE_NONE                         0x00
#define SMB2_LEASE_READ                         0x01
#define SMB2_LEASE_HANDLE                       0x02
#define SMB2_LEASE_WRITE                        0x04
#define SMB2_LEASE_RWH                          (SMB2_LEASE_READ | SMB2_LEASE_HANDLE | \
                                                 SMB2_LEASE_WRITE)
#define SMB2_LEASE_RH                           (SMB2_LEASE_READ | SMB2_LEASE_HANDLE)

/* Lease flags (smb2.h:874) */
#define SMB2_LEASE_FLAG_BREAK_IN_PROGRESS       0x00000002

/* NTLMSSP negotiate flags (smb_ntlm.h) */
#define NTLMSSP_NEGOTIATE_ANONYMOUS             0x00000800u
#define NTLMSSP_NEGOTIATE_NTLM                  0x00000200u
#define NTLMSSP_REQUEST_TARGET                  0x00000004u
#define NTLMSSP_NEGOTIATE_UNICODE               0x00000001u

/* CREATE dispositions / access / options (MS-SMB2 2.2.13) */
#define MBT_FILE_SUPERSEDE                      0x00000000u
#define MBT_FILE_OPEN                           0x00000001u
#define MBT_FILE_CREATE                         0x00000002u
#define MBT_FILE_OPEN_IF                        0x00000003u
#define MBT_FILE_OVERWRITE                      0x00000004u
#define MBT_FILE_OVERWRITE_IF                   0x00000005u
#define MBT_FILE_ALL_ACCESS                     0x001F01FFu
#define MBT_FILE_READ_EA                        0x00000008u
#define MBT_FILE_READ_ATTRIBUTES                0x00000080u     /* attribute-only access */
#define MBT_FILE_WRITE_ATTRIBUTES               0x00000100u
#define MBT_FILE_LIST_DIRECTORY                 0x00000001u     /* == FILE_READ_DATA */
#define MBT_READ_CONTROL                        0x00020000u
#define MBT_MAXIMUM_ALLOWED                     0x02000000u
#define MBT_GENERIC_READ                        0x80000000u
#define MBT_GENERIC_WRITE                       0x40000000u
#define MBT_GENERIC_EXECUTE                     0x20000000u
#define MBT_FILE_READ_DATA                      0x00000001u
#define MBT_FILE_WRITE_DATA                     0x00000002u
#define MBT_SYNCHRONIZE                         0x00100000u
#define MBT_FILE_READ_ACCESS                    0x00120089u     /* R data/attr/EA + SYNC */
#define MBT_FILE_WRITE_ACCESS                   0x00120116u     /* W data/attr/EA + SYNC */
#define MBT_DELETE                              0x00010000u
#define MBT_FILE_ATTRIBUTE_NORMAL               0x00000080u
#define MBT_FILE_ATTRIBUTE_READONLY             0x00000001u
#define MBT_FILE_ATTRIBUTE_NOT_CONTENT_INDEXED  0x00002000u
#define MBT_FILE_DIRECTORY_FILE                 0x00000001u
#define MBT_FILE_DELETE_ON_CLOSE                0x00001000u
#define MBT_FILE_NON_DIRECTORY_FILE             0x00000040u
#define MBT_FILE_SHARE_READ                     0x00000001u
#define MBT_FILE_SHARE_WRITE                    0x00000002u
#define MBT_FILE_SHARE_DELETE                   0x00000004u
#define MBT_FILE_SHARE_RWD                      0x00000007u

/* CreateAction (smb2.h) */
#define MBT_FILE_ACT_SUPERSEDED                 0
#define MBT_FILE_ACT_OPENED                     1
#define MBT_FILE_ACT_CREATED                    2
#define MBT_FILE_ACT_OVERWRITTEN                3

/* Durable-handle context Flags (MS-SMB2 2.2.13.2.11). */
#define SMB2_DHANDLE_FLAG_PERSISTENT            0x00000002u

/* FSCTL codes + the IOCTL IsFsctl flag (MS-SMB2 2.2.31). */
/* SMB2_LOCK_ELEMENT Flags (MS-SMB2 2.2.26.1). */
#define SMB2_LOCKFLAG_SHARED                    0x00000001u
#define SMB2_LOCKFLAG_EXCLUSIVE                 0x00000002u
#define SMB2_LOCKFLAG_UNLOCK                    0x00000004u
#define SMB2_LOCKFLAG_FAIL_IMMEDIATELY          0x00000010u

#define ST_LOCK_NOT_GRANTED                     0xC0000055u
#define ST_NOTIFY_CLEANUP                       0x0000010Bu
#define ST_NOTIFY_ENUM_DIR                      0x0000010Cu
#define ST_DELETE_PENDING                       0xC0000056u
#define ST_DIRECTORY_NOT_EMPTY                  0xC0000101u
#define ST_INTERNAL_ERROR                       0xC00000E5u
#define ST_FILE_LOCK_CONFLICT                   0xC0000054u

#define SMB2_FSCTL_SET_SPARSE                   0x000900C4u
#define SMB2_FSCTL_LMR_REQUEST_RESILIENCY       0x001401D4u
#define SMB2_FSCTL_SET_REPARSE_POINT            0x000900A4u
#define SMB2_FSCTL_GET_REPARSE_POINT            0x000900A8u
#define SMB2_FSCTL_SET_ZERO_DATA                0x000980C8u
#define SMB2_FSCTL_QUERY_ALLOCATED_RANGES       0x000940CFu
#define SMB2_FSCTL_SRV_REQUEST_RESUME_KEY       0x00140078u
#define SMB2_FSCTL_SRV_COPYCHUNK                0x001440F2u
#define SMB2_FSCTL_SRV_COPYCHUNK_WRITE          0x001480F2u
#define SMB2_FSCTL_DUPLICATE_EXTENTS            0x00098344u
#define SMB2_FSCTL_OFFLOAD_READ                 0x00094264u
#define SMB2_FSCTL_OFFLOAD_WRITE                0x00098268u
#define SMB2_FSCTL_FILE_LEVEL_TRIM              0x00098208u
#define SMB2_FSCTL_GET_INTEGRITY_INFO           0x0009027Cu
#define SMB2_FSCTL_SET_INTEGRITY_INFO           0x0009C280u
#define SMB2_FSCTL_CREATE_OR_GET_OBJECT_ID      0x000900C0u
#define SMB2_FSCTL_SRV_ENUMERATE_SNAPSHOTS      0x00144064u
#define SMB2_FSCTL_VALIDATE_NEGOTIATE_INFO      0x00140204u
#define SMB2_FSCTL_QUERY_NETWORK_INTERFACE_INFO 0x001401FCu

/* IO_REPARSE_TAG values (MS-FSCC 2.1.2) the server can round-trip. */
#define SMB2_IO_REPARSE_TAG_SYMLINK             0xA000000Cu
#define SMB2C_IOCTL_IS_FSCTL                    1u

/* chimera's own resiliency/durable policy constants, mirrored here so a probe
 * asserts against a NAMED policy rather than a magic number (smb2.h:1073,
 * smb_proc_create.c).  A probe that disagrees with these is a finding. */
#define SMB2C_RESILIENCY_DEFAULT_MS             120000u
#define SMB2C_RESILIENCY_MAX_MS                 300000u
#define SMB2C_RESILIENCY_MIN_MS                 1000u
#define SMB2C_DURABLE_TIMEOUT_DEFAULT_MS        60000u
#define SMB2C_DURABLE_TIMEOUT_MAX_MS            300000u

#define SMB2C_BUFSZ                             (1 << 20) /* per-connection scratch */
#define SMB2C_MAX_BREAKS                        16
/* Async CHANGE_NOTIFY completions queued per connection, and records per
 * completion.  Both are ceilings on what one replay STEP can produce, not on a
 * trace: the replayer drains the queue after every message.  A step that
 * overruns either is reported, never silently truncated -- a dropped
 * completion would read as "the server sent nothing", which is the exact
 * failure this suite exists to catch. */
#define SMB2C_MAX_NOTIFY                        32
#define SMB2C_MAX_NOTIFY_RECS                   16

/* SMB Direct (MS-SMBD) framing, for a connection opened with
 * smb2_conn_open_direct.  Every data-transfer message starts with a 20-byte
 * header that the server pads to 24, so DataOffset is 24 both ways.  The
 * fragment bound is how many messages one reassembled SMB2 message may span
 * on the receive side: enough for a 64 KiB READ reply even at the 128-byte
 * MS-SMBD minimum MaxReceiveSize (about 630 fragments of 104 bytes), and a
 * reply that needs more stops the harness rather than overrunning the
 * record.  Requests are fragmented on the way out to the size the test sets
 * (direct_send_size).  The port is the IANA smbdirect port, which is also
 * what names the server's in-process SMB Direct endpoint. */
#define SMB2C_DIRECT_HDR                        24
#define SMB2C_DIRECT_MAX_FRAGS                  1024
#define SMB2C_DIRECT_PORT                       5445
/* Data-transfer Flags bit asking the peer to answer promptly (MS-SMBD 2.2.3);
 * a keepalive is an empty message carrying it. */
#define SMB2C_DIRECT_RESPONSE_REQUESTED         0x0001

/* SMB2 CHANGE_NOTIFY (MS-SMB2 2.2.35 / 2.2.36) */
#define SMB2_CHANGE_NOTIFY_REQ_SIZE             32
#define SMB2_WATCH_TREE                         0x0001

#define SMB2_NOTIFY_CHANGE_FILE_NAME            0x00000001
#define SMB2_NOTIFY_CHANGE_DIR_NAME             0x00000002
#define SMB2_NOTIFY_CHANGE_ATTRIBUTES           0x00000004
#define SMB2_NOTIFY_CHANGE_SIZE                 0x00000008
#define SMB2_NOTIFY_CHANGE_LAST_WRITE           0x00000010
#define SMB2_NOTIFY_CHANGE_LAST_ACCESS          0x00000020
#define SMB2_NOTIFY_CHANGE_CREATION             0x00000040
#define SMB2_NOTIFY_CHANGE_EA                   0x00000080
#define SMB2_NOTIFY_CHANGE_SECURITY             0x00000100
#define SMB2_NOTIFY_CHANGE_STREAM_NAME          0x00000200
#define SMB2_NOTIFY_CHANGE_STREAM_SIZE          0x00000400
#define SMB2_NOTIFY_CHANGE_STREAM_WRITE         0x00000800

/* FILE_ACTION_* (MS-FSCC 2.7.1) */
#define MBT_FILE_ACTION_ADDED                   0x00000001
#define MBT_FILE_ACTION_REMOVED                 0x00000002
#define MBT_FILE_ACTION_MODIFIED                0x00000003
#define MBT_FILE_ACTION_RENAMED_OLD_NAME        0x00000004
#define MBT_FILE_ACTION_RENAMED_NEW_NAME        0x00000005

/* Little-endian field access (p16/p32/p64, g16/g32/g64) and utf16le live in
 * smb2_mbt_wire.h alongside the protection cryptography that uses them. */

/* ---- harness types ------------------------------------------------------ */

struct smb2_env_opts {
    int oplocks;            /* advertise legacy oplocks (set_smb_oplocks) */
    int leases;             /* advertise SMB2 leases (set_smb_leases) */
    int directory_leases;   /* advertise directory leases */
    int persistent_handles; /* advertise durable/persistent handles */
    /* SMB2_SHAREFLAG_FORCE_LEVELII_OPLOCK on the share: the server caps every
     * caching grant to a read (LEVEL_II / R) cache (MS-SMB2 2.2.10; the WPTS
     * OplockOnShareWithForceLevel2 / ShareForceLevel2 families). */
    int force_level2;
    /* SMB2_SHARE_CAP_CONTINUOUS_AVAILABILITY on the share.  This is what makes
     * a PERSISTENT durable handle (DH2Q with SMB2_DHANDLE_FLAG_PERSISTENT)
     * grantable at all (MS-SMB2 3.3.5.9.10); on a non-CA share the server
     * grants an ordinary durable handle instead. */
    int continuous_availability;
    /* Advertise named streams (SMB2_FILE_ATTRIBUTE_* / the "file:stream" create
     * syntax).  Off by default in the server, and only meaningful on a backend
     * that implements the stream ops -- memfs does. */
    int named_streams;
    /* Advertise an RDMA-capable interface, which is what makes the server
     * listen for SMB Direct; on the in-process transport that listener is a
     * datagram endpoint smb2_conn_open_direct can reach. */
    int smb_direct;
    /* memfs block size in bytes, 0 keeping the module default.  memfs returns
     * one iovec per block from a read, so this sets how many pieces a READ
     * reply is assembled from. */
    int memfs_block_size;
    /* Configure the cairn module, rooted in the env's session directory, so a
     * test can mkfs and mount a cairn filesystem beside memfs. */
    int cairn;
    /* Anonymous (null-session) policy for the harness share, SMB2_ANON_*.
     * Zero, the harness default, opts the share in to anonymous access so
     * every trace runs as it always has; only the anonymous-access probe asks
     * for a share left at its default (refused). */
    int anon_policy;
    /* Turn the server's AllowAnonymousAccess off (MS-SMB2 3.3.1.5).  Zero,
     * the harness default, leaves the server default: allowed. */
    int anon_server_closed;
};

#define SMB2_ANON_HARNESS       0   /* the share allows anonymous access */
#define SMB2_ANON_SHARE_DEFAULT 1   /* a share's default: refused */

/* Do the two profiles configure the server identically?  Compared field by
 * field rather than with memcmp: the struct has padding, and a bytewise
 * compare would silently start reporting spurious differences the moment a
 * field of another width is added. */
static inline int
smb2_env_opts_eq(
    const struct smb2_env_opts *a,
    const struct smb2_env_opts *b)
{
    return a->oplocks == b->oplocks &&
           a->leases == b->leases &&
           a->directory_leases == b->directory_leases &&
           a->persistent_handles == b->persistent_handles &&
           a->force_level2 == b->force_level2 &&
           a->continuous_availability == b->continuous_availability &&
           a->named_streams == b->named_streams &&
           a->smb_direct == b->smb_direct &&
           a->memfs_block_size == b->memfs_block_size &&
           a->anon_policy == b->anon_policy &&
           a->anon_server_closed == b->anon_server_closed;
} /* smb2_env_opts_eq */

/* smb2_wire_profile.server_encryption: the server's encryption mode
 * (server.protocols.smb.encryption). */
#define SMB2W_SERVER_ENC_DEFAULT   0  /* required if the profile encrypts, else off */
#define SMB2W_SERVER_ENC_OFF       1
#define SMB2W_SERVER_ENC_AVAILABLE 2
#define SMB2W_SERVER_ENC_ENABLED   3
#define SMB2W_SERVER_ENC_REQUIRED  4
#define SMB2W_SERVER_ENC_INVALID   5  /* the setter is passed 4, outside the modes */

/* How a connection is negotiated, authenticated and protected.
 *
 * The corpus does not model any of this -- it is the same SMB2 conversation
 * either way -- so a profile is a property of the CONNECTION, chosen by the
 * test that opens it, and the same traces replay unchanged over any of them.
 * That is the whole point: the protection layer gets exercised on every packet
 * of every trace without a single new model step.
 *
 * A NULL profile is the harness default the probes and the plain corpus batch
 * have always run: 2.1 + 3.0 offered, anonymous logon, no signing, no
 * encryption. */
struct smb2_wire_profile {
    const char *name;
    /* Highest dialect to offer.  0 keeps the harness default (2.1 + 3.0). */
    uint16_t    max_dialect;
    /* Authenticate as a real local user instead of taking a null session.
    * Signing and encryption both need a session key, so both imply it. */
    int         ntlmv2;
    int         sign;
    int         encrypt;
    /* The server's encryption mode (server.protocols.smb.encryption), as
     * SMB2W_SERVER_ENC_*.  The default (0) is "required" when the profile
     * encrypts, off otherwise.  The other values set the mode explicitly, so a
     * probe can pair a client that encrypts on its own with a server that only
     * offers encryption, or with one that does not offer it at all. */
    int         server_encryption;
    /* SMB3 transport compression (MS-SMB2 2.2.3.1.3).  Offering the context is
    * what makes the server's compression path reachable at all: it compresses
    * a reply only for a connection that advertised an algorithm it shares.
    * Needs no session key, so unlike sign/encrypt it does not imply ntlmv2. */
    /* Two independent switches, because "the server can compress" and "this
     * client asked it to" are different facts and the probe needs to set them
     * apart: `compress` turns compression on in the SERVER config, while
     * `compress_alg` is the algorithm the CLIENT offers in its negotiate
     * context.  A profile with compress=1 and compress_alg=0 is a compression-
     * capable server talking to a client that never asked -- which must never
     * produce a compressed reply. */
    int         compress;
    uint16_t    compress_alg;
    /* Also offer SMB2_COMPRESSION_FLAG_CHAINED and Pattern_V1, which is what
     * lets the server answer with the chained form (run-length pattern
     * payloads around an LZ77 middle) instead of a single unchained payload. */
    int         compress_chained;
    /* 3.1.1 preferences, offered in the negotiate contexts. */
    uint16_t    signing_alg;
    uint16_t    cipher;
    /* A whole cipher list to offer instead of `cipher`, most preferred
     * first (MS-SMB2 2.2.3.1.2).  ncipher 0 offers `cipher` alone. */
    uint16_t    ciphers[4];
    int         ncipher;
    /* The server's server.protocols.smb.encryption_ciphers, as
     * CHIMERA_SMB_CIPHER_* bits.  0 keeps the server default (all four). */
    uint32_t    server_ciphers;
    /* Authenticate through winbind against this NetBIOS domain instead of as
     * the registered local account: the server gets winbind enabled for the
     * domain, no local account is registered, and the AUTHENTICATE names the
     * domain.  NULL keeps the local account. */
    const char *winbind_domain;
    /* Leave KEY_EXCH out of the NEGOTIATE and the AUTHENTICATE and send no
     * EncryptedRandomSessionKey, so the session is keyed with the key-exchange
     * key itself: what a client that follows the server's flags does, since
     * the server does not offer KEY_EXCH. */
    int         no_key_exch;
    /* Enable Kerberos on the SERVER.  No keytab is configured, so only what
     * the server decides before it would hand a token to GSSAPI is testable:
     * what NEGOTIATE advertises and how SESSION_SETUP routes a first leg.
     * Needs a build with a GSSAPI provider (CHIMERA_HAVE_GSSAPI); the server
     * aborts at startup otherwise. */
    int         server_kerberos;
};

/* Look up a wire profile by name, so a ctest command line can select one
* without restating the matrix.  NULL for an unknown name; "plain" resolves to
* NULL too, since the unprotected default IS the absence of a profile. */
static inline const struct smb2_wire_profile *
smb2_wire_profile_find(const char *name)
{
    /* *INDENT-OFF* */
    /* uncrustify 0.78.1 does not converge on aligned designated initializers --
     * each pass widens the '=' column -- so this table is guarded. */
    static const struct smb2_wire_profile table[] = {
        { .name = "ntlmv2",
          .max_dialect = 0x0300, .ntlmv2 = 1 },
        { .name = "signed30",
          .max_dialect = 0x0300, .ntlmv2 = 1, .sign = 1 },
        { .name = "signed311",
          .max_dialect = 0x0311, .ntlmv2 = 1, .sign = 1,
          .signing_alg = SMB2W_SIGN_AES_GMAC },
        { .name = "encrypted311",
          .max_dialect = 0x0311, .ntlmv2 = 1, .encrypt = 1,
          .cipher = SMB2W_CIPHER_AES128_GCM,
          .signing_alg = SMB2W_SIGN_AES_GMAC },
    };
    /* *INDENT-ON* */
    unsigned int i;

    if (!name || strcmp(name, "plain") == 0) {
        return NULL;
    }
    for (i = 0; i < sizeof(table) / sizeof(table[0]); i++) {
        if (strcmp(table[i].name, name) == 0) {
            return &table[i];
        }
    }
    fprintf(stderr, "smb2 harness: unknown wire profile '%s'\n", name);
    smb2c_exit(2);
} /* smb2_wire_profile_find */

/* The credentials smb2_env_open_opts registers when a profile authenticates.
 * Any local user will do -- what is under test is the NTLMv2 exchange and the
 * keys it yields, not the identity. */
#define SMB2W_USER      "smbtest"
#define SMB2W_PASSWORD  "Chimera!MBT1"
#define SMB2W_DOMAIN    "CHIMERA"
#define SMB2W_UID       1000u
#define SMB2W_GID       1000u

/* Connections are never recycled: a transport drop RETIRES a connection (it
 * keeps its slot so its struct outlives evpl_destroy) and the reconnect takes a
 * fresh one, so a long durable/replay walk consumes one slot per drop.
 * Measured on the registered stepDurable batch: 36 slots at depth 120, 44 at
 * 160, 67 at 240.  smb2_conn_open refuses to exceed this rather than running
 * off the end of the array, and smb2_mbt_replay.c static-asserts its own
 * MAX_SESS against it. */
#define SMB2C_MAX_CONNS 128

struct smb2_conn;

struct smb2_env {
    struct chimera_server          *server;
    struct prometheus_metrics      *metrics;
    struct evpl                    *evpl;
    char                            session_dir[256];
    /* Every connection stays owned by the env and is freed only AFTER
     * evpl_destroy: evpl dispatches a final DISCONNECTED to each bind during
     * teardown, and that notify dereferences the conn -- freeing earlier is a
     * use-after-free. */
    struct smb2_conn               *conns[SMB2C_MAX_CONNS];
    int                             nconns;
    /* Copied at open time so smb2_env_fs_setup(), which the batch replayer
     * calls once per trace with only (env, fsname), can still apply the
     * share-level feature options. */
    struct smb2_env_opts            opts;
    /* Default wire profile for connections opened on this env.  NULL means
     * the harness default: 2.1 + 3.0, anonymous logon, unprotected. */
    const struct smb2_wire_profile *wire;
    /* CreditsRequested in the SMB Direct negotiate of connections opened from
     * here on (smb2_conn_open_direct); 0 means 255, what Windows asks for. */
    uint16_t                        direct_negotiate_credits;
    /* How many send credits a direct connection opened on this env keeps the
     * server at (smb2c_direct_grant); 0 means 255.  A small value is a young
     * Windows connection, which starts the server at 15 and adds a few at a
     * time.  direct_rx_overdrafts totals, over every connection, the messages
     * the server sent while it held none, and direct_rx_last_ms is when the
     * last message on any of them arrived (smb2_pump).  direct_grant_hold
     * stops smb2_pump granting, which leaves a server that has spent its
     * credits with only what the next request brings. */
    uint16_t                        direct_grant_target;
    int                             direct_grant_hold;
    uint64_t                        direct_rx_overdrafts;
    uint64_t                        direct_rx_last_ms;
};

/* A break notification the server pushed to this connection (the holder). */
struct smb2_break {
    int      is_lease;
    /* legacy oplock break */
    uint8_t  file_id[16];
    uint8_t  oplock_level;   /* level the holder is asked to break down to */
    /* lease break */
    uint8_t  lease_key[16];
    uint16_t new_epoch;
    uint32_t flags;
    uint32_t cur_state;      /* SMB lease bits */
    uint32_t new_state;      /* SMB lease bits */
    int      ack_required;   /* flags & FLAG_ACK_REQUIRED */
};

/* One FILE_NOTIFY_INFORMATION record (MS-FSCC 2.7.1) as the client reads it. */
struct smb2_notify_rec {
    uint32_t action;
    char     name[64];
};

/* An ASYNC CHANGE_NOTIFY response: the completion of a request that PARKED.
 *
 * It is kept out of the ordinary reply path entirely.  It carries the ASYNC
 * flag and an AsyncId rather than answering the MessageId anything is waiting
 * on, it can land at any moment (whenever some OTHER client changes the
 * watched directory), and there may be several outstanding at once on one
 * connection.  Promoting one into rbuf would overwrite a reply the caller was
 * about to parse and would count as "a parked request completed" in the
 * barrier bookkeeping, which is how a break-driven suite would silently
 * mistake a notify for a create resuming.
 *
 * `async_id` is what ties a completion back to the request that parked: chimera
 * uses the original MessageId as the AsyncId (smb_proc_change_notify.c), and
 * the interim response carries the same value, so the replayer records it when
 * the request parks and matches on it here. */
struct smb2_notify_msg {
    uint32_t               status;
    uint64_t               async_id;
    int                    nrec;
    struct smb2_notify_rec rec[SMB2C_MAX_NOTIFY_RECS];
};

/* smb2_conn.compound_armed: how the next request is sent compounded. */
#define SMB2C_COMPOUND_LOGOFF_BEHIND    1
#define SMB2C_COMPOUND_LOGOFF_AHEAD     2
#define SMB2C_COMPOUND_BAD_SETUP_BEHIND 3
#define SMB2C_COMPOUND_BAD_SETUP_AHEAD  4
#define SMB2C_COMPOUND_BEHIND           5   /* smb2c_set_next_behind */

/* A probe's hook on each final reply of a connection (smb2_conn.on_reply). */
typedef void (*smb2_reply_hook_t)(
    struct smb2_conn *c);

struct smb2_conn {
    struct smb2_env                *env;
    int                             conn_index; /* stable per-env index (ClientGuid seed) */
    /* ClientGuid seed actually put on the wire by smb2_negotiate.  Defaults to
     * conn_index (one client per connection).  Set it equal to another
     * connection's guid_tag BEFORE the handshake to make the two connections
     * ONE client -- chimera derives the caching-grant owner's client key from
     * the ClientGuid (chimera_smb_lease_client_key), so this is the only way
     * for the harness to present two connections of a single client, which is
     * what the same-OplockKey / same-client arbitration rules turn on. */
    int                             guid_tag;
    struct evpl_bind               *bind;
    int                             connected;
    int                             disconnected;
    /* Set by smb2_conn_disconnect: THIS side closed the transport.  Without it
     * `disconnected` conflates "the server hung up on us" (a finding) with "we
     * dropped the link on purpose" (the premise of every durable/replay test),
     * and the pump loops would report the former for the latter. */
    int                             closed_by_client;

    uint64_t                        session_id;
    /* SESSION_SETUP's PreviousSessionId: a reconnect names the session it
     * replaces (MS-SMB2 2.2.5).  0 for an ordinary logon. */
    uint64_t                        prev_session_id;
    /* Set while smb2_session_bind_as runs: each SESSION_SETUP leg carries
     * SMB2_SESSION_FLAG_BINDING, asking the server to add this connection as
     * a channel of the session its header names (MS-SMB2 3.3.5.5.3). */
    int                             ss_binding;
    uint32_t                        tree_id;
    uint64_t                        msg_id;
    uint16_t                        dialect;

    uint8_t                        *sbuf; /* request scratch */
    uint8_t                        *rbuf; /* last reply (framed, NetBIOS included) */
    uint8_t                        *xbuf; /* receive scratch (breaks land here) */
    /* Optional CREATE mailbox for a model-controlled in-flight request.
     * ECHO and ACK replies must not overwrite its completion. */
    uint8_t                        *create_reply;
    uint64_t                        create_mid;
    uint64_t                        create_async_id;
    int                             capture_create;
    int                             create_ready;
    int                             create_pending;
    int                             create_len;
    int                             rlen;
    int                             reply_ready;
    /* Identity and count of FINAL replies (not interims, not breaks) promoted
     * into rbuf.  smb2_echo_barrier() needs both: it waits for the reply that
     * carries ITS MessageId, and reports how many other final replies -- i.e.
     * previously parked requests completing -- landed while it was
     * outstanding. */
    uint64_t                        reply_mid;
    int                             nreply;
    /* Final replies EXCLUDING the harness's own ECHO barrier round trips, so
     * a caller can sample it before posting a request and ask afterwards
     * "did anything of mine complete?" without having to subtract the
     * barrier's own traffic. */
    int                             nreply_app;
    /* Optional: called with each final reply right after it is promoted into
     * rbuf.  rbuf holds only the latest reply, and replies to requests a probe
     * keeps in flight together can land in the same pump, so a probe that needs
     * every one of them reads each here.  NULL (the default) for none. */
    smb2_reply_hook_t               on_reply;
    void                           *on_reply_arg;

    /* Async interim (STATUS_PENDING) accounting.  An interim tells the caller
     * the request PARKED server-side (smb_async_interim.c: the interim is sent
     * the instant a handler decides it must block, never on a latency
     * threshold), so observing one is a first-class fact -- the model's
     * ST_PENDING maps onto exactly this.  The final response carries the same
     * AsyncId, which is the original MessageId. */
    int                             ninterim; /* interims seen on this connection */
    uint64_t                        last_async_id;
    int                             interim_pending; /* an interim arrived, final not yet */

    /* One-shot request-header modifiers, armed by the smb2c_set_next_* /
     * smb2c_pin_msg_id helpers and CONSUMED (cleared) by the next smb2c_send.
     * They are one-shot on purpose: a replay test arms exactly one request and
     * must not silently taint every request that follows it. */
    uint32_t                        next_flags;  /* OR'd into the header Flags */
    int                             next_flags_armed;
    uint16_t                        next_cs;     /* header offset 8: ChannelSequence */
    int                             next_cs_armed;
    int                             compound_armed; /* SMB2C_COMPOUND_*: send it compounded */
    /* SMB2C_COMPOUND_BEHIND: the element sent behind the request -- its
     * command and body, and the session, tree and signing key it goes out
     * with (the request's own unless smb2c_set_next_behind_as named others). */
    uint16_t                        behind_command;
    uint64_t                        behind_session_id;
    uint32_t                        behind_tree_id;
    int                             behind_as;
    uint8_t                         behind_key[16];
    uint8_t                         behind_body[256];
    int                             behind_len;
    uint64_t                        pin_msg_id;  /* send with THIS MessageId ... */
    int                             pin_armed;   /* ... and do not advance msg_id */
    uint64_t                        last_msg_id; /* MessageId actually stamped */

    /* unsolicited oplock/lease break notifications, oldest first */
    struct smb2_break               brk[SMB2C_MAX_BREAKS];
    int                             nbrk;

    /* async CHANGE_NOTIFY completions, oldest first */
    struct smb2_notify_msg          ntf[SMB2C_MAX_NOTIFY];
    int                             nntf;
    /* Completions the queue could not hold.  Counted rather than dropped
     * silently so an overrun is a reported harness limit, not a phantom
     * "the server sent nothing". */
    int                             nntf_lost;

    /* ---- wire protection (see smb2_mbt_wire.h) --------------------------
     *
     * The profile is the env's, copied per connection so a probe can hand one
     * connection a different profile than its peer.  Everything below is
     * derived during the handshake and inert under the default (unprotected)
     * profile, which is what every existing probe and the plain corpus batch
     * run with. */
    const struct smb2_wire_profile *wire;
    uint16_t                        signing_alg;   /* SMB2W_SIGN_* (3.1.1) */
    uint16_t                        cipher;        /* SMB2W_CIPHER_* */
    uint8_t                         session_key[16];
    uint8_t                         signing_key[16];
    uint8_t                         send_key[32];  /* client -> server */
    uint8_t                         recv_key[32];  /* server -> client */
    size_t                          enc_key_len;
    uint8_t                         preauth[SMB2W_PREAUTH_HASH_SIZE];
    /* Post-NEGOTIATE preauth baseline: each SESSION_SETUP exchange restarts
     * the running hash from here (MS-SMB2 3.3.5.5.3), mirroring the server's
     * conn->negotiate_preauth_hash. */
    uint8_t                         preauth_base[SMB2W_PREAUTH_HASH_SIZE];
    /* Snapshot taken before folding a SESSION_SETUP request, so a leg that
     * fails authentication can be rolled back: the client folds an exchange
     * only when the response is SUCCESS or MORE_PROCESSING_REQUIRED, and
     * folding a hard error would desynchronize both sides' hashes. */
    uint8_t                         preauth_presession[SMB2W_PREAUTH_HASH_SIZE];
    /* Mirrors the server's conn->session_setup_in_progress: set while a
     * SESSION_SETUP exchange is mid-flight (MORE_PROCESSING_REQUIRED), which
     * is what distinguishes a continuation leg from the start of a new
     * session for preauth-hash purposes. */
    int                             ss_in_progress;
    int                             signing_on;    /* sign requests */
    /* Sign TREE_CONNECT even when signing_on is clear: set on an authenticated
     * 3.1.1 session that does not encrypt, where MS-SMB2 3.3.5.7 has the
     * server disconnect an unsigned one.  What a 3.1.1 client does whether or
     * not it signs anything else (MS-SMB2 3.2.4.2.4). */
    int                             sign_tree_connect;
    /* Also check the signature on every signed reply (smb2c_check_signatures).
     * Opt-in for now: the signed base replay draws a signed
     * STATUS_USER_SESSION_DELETED reply whose signature this check rejects,
     * which needs a look of its own before the check can be on everywhere. */
    int                             check_reply_sigs;
    int                             encrypt_on;    /* wrap in TRANSFORM */
    /* SMB3 transport compression.  compress_on means the client advertised a
     * COMPRESSION_CAPABILITIES context and the server echoed one back, which
     * is what allows the server to answer with a COMPRESSION_TRANSFORM frame;
     * compress_alg is the algorithm the server selected (read from its echo,
     * never assumed from our own offer).  compressed_replies counts the frames
     * actually unwrapped, so a test can assert that compression HAPPENED
     * rather than merely that it was negotiated -- the server compresses only
     * a READ reply whose data segment actually shrinks, so "negotiated" and
     * "used" are very different facts. */
    int                             compress_on;
    uint16_t                        compress_alg;
    uint32_t                        compressed_replies;
    /* What the server said about encryption, so a probe can assert on the
     * offer itself and not only on whether encrypted I/O happened to work:
     * the NEGOTIATE response's Capabilities, whether it carried an
     * ENCRYPTION_CAPABILITIES context (3.1.1), and the final SESSION_SETUP
     * response's SessionFlags (ENCRYPT_DATA is the server forcing it).
     * encrypted_replies counts TRANSFORM-framed replies actually decrypted,
     * which tells an encrypted answer from a cleartext one, including while
     * encrypt_on is off. */
    uint32_t                        server_caps;
    int                             encryption_ctx;
    uint16_t                        session_flags;
    uint32_t                        encrypted_replies;
    /* Send REQUESTS compressed as well, which is what reaches the server's
     * inbound decompression -- the path that parses bytes it did not produce.
     * Opt-in per connection rather than implied by compress_on, so the ordinary
     * compression profiles keep sending plaintext requests.  1 = unchained,
     * 2 = chained (which is what reaches the server's chained decoder). */
    int                             compress_requests;
    uint32_t                        compressed_sent;
    uint64_t                        nonce_counter;
    /* Scratch for the encrypted form of the request being sent, and for the
     * decrypted form of a reply.  Separate from sbuf/rbuf so the plaintext a
     * caller built (and the plaintext a caller parses) is never disturbed. */
    uint8_t                        *ebuf;
    uint8_t                        *dbuf;

    /* ---- SMB Direct (smb2_conn_open_direct) -----------------------------
     *
     * A direct connection carries each SMB2 message in one or more MS-SMBD
     * data-transfer messages over a datagram bind instead of behind a NetBIOS
     * header on a stream.  Requests are split into messages of at most
     * direct_send_size bytes (the server's MaxReceiveSize by default), each
     * carrying DataOffset 24; replies are reassembled
     * into xbuf and handed to the stream path with a synthesized NetBIOS
     * header, so everything above the transport is unchanged for traffic that
     * is a response to a request.  Server-initiated messages (oplock and
     * lease breaks, async interim responses, CHANGE_NOTIFY completions) are
     * still sent with NetBIOS framing on every transport, so a probe that
     * triggers one over SMB Direct stops with a stream desync.  dbuf, unused
     * otherwise because a direct connection refuses encryption and
     * compression, is the scratch each datagram is gathered into. */
    int      direct;
    int      direct_negotiated;                         /* negotiate reply, status 0 */
    uint32_t direct_peer_max_recv;                      /* server's MaxReceiveSize */
    uint32_t direct_peer_pref_send;                     /* server's PreferredSendSize */
    /* The largest message this side accepts: the MaxReceiveSize it offered,
     * cut to the server's PreferredSendSize once negotiated. */
    uint32_t direct_my_max_recv;
    /* Reassembly of the message in flight: bytes so far, the total its first
     * fragment announced, fragments so far, and each one's DataLength. */
    uint32_t direct_rx_len;
    uint32_t direct_rx_total;
    int      direct_rx_nfrag;
    uint32_t direct_rx_frag_len[SMB2C_DIRECT_MAX_FRAGS];
    /* The fragmentation of the last fully reassembled message: how many
     * fragments, and each one's DataLength.  Copied out of the in-flight
     * record only when a message completes, so a later message's fragments
     * never overwrite it before that message is complete. */
    int      direct_nfrag;
    uint32_t direct_frag_len[SMB2C_DIRECT_MAX_FRAGS];
    /* Messages received with no payload (keepalive answers, credit grants):
     * how many, and the header of the last one. */
    int      direct_nempty;
    uint16_t direct_empty_credits_granted;
    uint16_t direct_empty_flags;
    uint32_t direct_empty_data_offset;
    int      direct_empty_len;
    /* One-shot Flags for the next request's data-transfer header. */
    uint16_t direct_next_flags;
    /* The server's MaxFragmentedSize: the most one request may span. */
    uint32_t direct_peer_max_frag;
    /* The largest message sent, header included; 0 means the server's
     * MaxReceiveSize. */
    uint32_t direct_send_size;
    /* One-shot: after this many fragments of the next request, and only if
     * more follow, send a keepalive request, then clear.  0 means none. */
    int      direct_keepalive_after;
    /* How the last request went out: fragments, and payload bytes in the
     * last one. */
    int      direct_last_tx_nfrag;
    uint32_t direct_last_tx_last;
    /* Requests sent so far: in more than one fragment, and whole. */
    int      direct_tx_nsplit;
    int      direct_tx_nwhole;
    /* Send credits (MS-SMBD 3.1.5.1): what the server has granted, in its
     * negotiate response and then in the CreditsGranted of every message it
     * sends, less one for each message sent to it.  A message is held until
     * there is a credit to send it with, as a conforming client holds it, and
     * a credit that never comes is a wedge (smb2c_direct_take_credit).
     * direct_tx_nmsg counts the messages sent since the negotiate, which is
     * what places a wedge; direct_tx_held is set while one is held.
     * direct_send_credits_peak is the most this side ever held, and
     * direct_negotiate_granted what the negotiate response granted: the
     * balance cannot stand in for that, because this side spends a credit on
     * an empty message of its own as soon as the server has been quiet for a
     * while (smb2_pump). */
    uint32_t direct_send_credits;
    uint32_t direct_send_credits_peak;
    uint32_t direct_negotiate_granted;
    uint64_t direct_tx_nmsg;
    int      direct_tx_held;
    /* CreditsRequested in every data-transfer message sent, which is how many
     * send credits this side asks the server to keep it at; 0 means 255. */
    uint16_t direct_credits_requested;
    /* The other direction (MS-SMBD 3.1.5.1): the server spends one send
     * credit on every data-transfer message, and has only those this side
     * granted in the CreditsGranted of its own messages.  It starts with
     * none; the negotiate request grants nothing.  direct_peer_credits is
     * how many it holds, and direct_rx_overdrafts counts the messages it
     * sent while holding none, the first of which makes Windows drop the
     * connection as a protocol violation. */
    uint32_t direct_peer_credits;
    uint64_t direct_rx_overdrafts;
};


/* One CREATE context to serialize onto a request (MS-SMB2 2.2.13.2).  `name`
 * is the raw context-name bytes: a 4-byte tag ("RqLs", "DH2Q", ...) or a
 * 16-byte GUID for the GUID-named contexts. */
struct smb2_cctx {
    const uint8_t *name;
    int            name_len;
    const uint8_t *data;
    int            data_len;
};

/* A CREATE-response context, recorded VERBATIM.  The parser records every
 * context the server emitted, not just the ones it knows how to interpret:
 * "the server sent a context we did not expect" and "the server omitted one we
 * did" are both findings, and neither is observable if the parser only looks
 * for the tags it cares about. */
#define SMB2C_MAX_RSP_CTX      8
#define SMB2C_MAX_RSP_CTX_DATA 128

struct smb2_rsp_ctx {
    uint8_t  name[16];
    int      name_len;
    uint8_t  data[SMB2C_MAX_RSP_CTX_DATA];
    uint32_t data_len;     /* bytes captured (capped at the buffer size) */
    uint32_t wire_len;     /* DataLength as it was on the wire */
};

/* Durable-handle contexts to attach to a CREATE.  Request side: DHnQ (v1) /
 * DH2Q (v2).  Reconnect side: DHnC (v1) / DH2C (v2).  Combinations are
 * deliberately expressible -- several of them are ILLEGAL (MS-SMB2 3.3.5.9.12
 * rejects DH2C with any other durable context) and a probe must be able to
 * send an illegal one to pin the rejection. */
struct smb2_durable_req {
    int      dhnq;             /* request a v1 durable handle */
    int      dh2q;             /* request a v2 durable handle */
    uint32_t timeout_ms;       /* DH2Q Timeout (0 = server default) */
    uint32_t flags;            /* DH2Q Flags (SMB2_DHANDLE_FLAG_PERSISTENT) */
    uint8_t  create_guid[16];  /* DH2Q/DH2C CreateGuid: the replay identity */
    int      dhnc;             /* v1 reconnect */
    int      dh2c;             /* v2 reconnect */
    uint8_t  file_id[16];      /* DHnC/DH2C FileId being reclaimed */
    uint32_t reconnect_flags;  /* DH2C Flags */
};

/* Parsed CREATE reply. */
struct smb2_create_out {
    uint32_t            status;
    uint8_t             oplock; /* reply OplockLevel byte */
    uint32_t            action; /* CreateAction */
    uint64_t            end_of_file;
    uint64_t            change_time;
    uint8_t             file_id[16];
    int                 has_lease; /* an RqLs response context was present */
    uint32_t            lease_state; /* granted SMB lease bits */
    uint32_t            lease_flags;
    uint16_t            lease_epoch;

    /* Every response context, in wire order. */
    struct smb2_rsp_ctx ctx[SMB2C_MAX_RSP_CTX];
    int                 nctx;
    int                 ctx_overflow;   /* more than SMB2C_MAX_RSP_CTX arrived */

    /* Interpreted durable-handle response contexts. */
    int                 has_dh2q; /* a DH2Q response context was present */
    uint32_t            dh2q_timeout; /* granted Timeout, ms */
    uint32_t            dh2q_flags; /* granted Flags (PERSISTENT set or not) */
    int                 has_dhnq; /* a DHnQ response context was present */
};

/* An oplock/lease request attached to a CREATE. */
struct smb2_oplock_req {
    uint8_t  level;          /* legacy: SMB2_OPLOCK_LEVEL_*; 0 = none */
    int      is_lease;       /* request an RqLs lease instead */
    uint8_t  lease_key[16];
    uint32_t lease_state;    /* requested SMB lease bits (R/H/W) */
    uint16_t lease_epoch;    /* v2 request epoch */
    /* Force a v1 (32-byte) RqLs context even on a 3.x dialect.  A v1 lease is
     * not epoch-versioned (it breaks with epoch 0) and can never carry a
     * directory lease, so the v1/v2 split is a real behavioral axis rather
     * than a dialect artifact (MS-SMB2 2.2.13.2.8 vs 2.2.13.2.10). */
    int      force_v1;
};

/* ---- evpl stream plumbing ---------------------------------------------- */

/* NetBIOS framing: the next message is 4 + (big-endian low-24 of word). */
static int
smb2c_segment(
    struct evpl      *evpl,
    struct evpl_bind *bind,
    void             *private_data)
{
    uint8_t  hdr[4];
    int      n = evpl_peek(evpl, bind, hdr, 4);

    if (n < 4) {
        return 0;
    }
    uint32_t len = ((uint32_t) hdr[1] << 16) | ((uint32_t) hdr[2] << 8) |
        hdr[3];
    return 4 + (int) len;
} /* smb2c_segment */

static void
smb2c_record_break(
    struct smb2_conn *c,
    const uint8_t    *body)   /* points at the SMB2 body (rbuf+4+64) */
{
    if (c->nbrk >= SMB2C_MAX_BREAKS) {
        return;
    }
    struct smb2_break *b   = &c->brk[c->nbrk];
    uint16_t           ssz = g16(body, 0);

    memset(b, 0, sizeof(*b));
    if (ssz == 24) {
        /* OPLOCK_BREAK notification (MS-SMB2 2.2.23.1) */
        b->is_lease     = 0;
        b->oplock_level = body[2];
        memcpy(b->file_id, body + 8, 16);
        b->ack_required = 1;   /* legacy exclusive/batch breaks require ack */
        c->nbrk++;
    } else if (ssz == 44) {
        /* LEASE_BREAK notification (MS-SMB2 2.2.23.2) */
        b->is_lease  = 1;
        b->new_epoch = g16(body, 2);
        b->flags     = g32(body, 4);
        memcpy(b->lease_key, body + 8, 16);
        b->cur_state    = g32(body, 24);
        b->new_state    = g32(body, 28);
        b->ack_required = (b->flags & 0x01) != 0;   /* FLAG_ACK_REQUIRED */
        c->nbrk++;
    }
    /* any other struct size: not a break we model; ignore */
} /* smb2c_record_break */

/* Parse an async CHANGE_NOTIFY response into the connection's queue.  `msg`
 * points at the SMB2 header, `msglen` covers the header and everything after
 * it.
 *
 * A malformed or truncated body is recorded as a completion with ZERO records
 * rather than being dropped: the status is what most of the assertions turn
 * on, and a completion that arrives at all is a fact worth reporting even when
 * its payload does not parse.  The record count then disagrees with the model
 * and the replayer says so, which is the right failure -- far better than the
 * completion vanishing and the model being blamed for predicting one. */
static void
smb2c_parse_notify(
    struct smb2_notify_msg *n,
    const uint8_t          *msg,
    int                     msglen)
{
    uint16_t ssz, data_off;
    uint32_t data_len;
    int      p, end;

    if (msglen < SMB2_HDR_SIZE + 8) {
        return;
    }
    ssz = g16(msg, SMB2_HDR_SIZE);
    if (ssz != 9) {
        return;
    }
    /* OutputBufferOffset is relative to the START OF THE SMB2 HEADER, not to
     * the body (MS-SMB2 2.2.36), which is why `msg` is the header and not
     * msg + SMB2_HDR_SIZE. */
    data_off = g16(msg, SMB2_HDR_SIZE + 2);
    data_len = g32(msg, SMB2_HDR_SIZE + 4);
    if (data_len == 0 || data_off < SMB2_HDR_SIZE + 8 ||
        (int) data_off + (int) data_len > msglen) {
        return;
    }

    p   = (int) data_off;
    end = (int) data_off + (int) data_len;

    while (p + 12 <= end) {
        uint32_t                next = g32(msg, p);
        uint32_t                act  = g32(msg, p + 4);
        uint32_t                nlen = g32(msg, p + 8);
        struct smb2_notify_rec *r;
        int                     k = 0;

        if (n->nrec >= SMB2C_MAX_NOTIFY_RECS || p + 12 + (int) nlen > end) {
            break;
        }
        r         = &n->rec[n->nrec++];
        r->action = act;
        /* Every name the model draws is one ASCII character, so the UTF-16LE
        * name is decoded by taking the low byte of each unit.  A name that
        * needed real decoding would be a corpus the model cannot produce. */
        for (uint32_t i = 0; i + 1 < nlen && k < (int) sizeof(r->name) - 1;
             i += 2) {
            r->name[k++] = (char) msg[p + 12 + i];
        }
        r->name[k] = 0;

        if (next == 0) {
            break;
        }
        p += (int) next;
    }
} /* smb2c_parse_notify */

static void
smb2c_record_notify(
    struct smb2_conn *c,
    uint32_t          status,
    uint64_t          async_id,
    const uint8_t    *msg,
    int               msglen)
{
    struct smb2_notify_msg *n;

    if (c->nntf >= SMB2C_MAX_NOTIFY) {
        c->nntf_lost++;
        return;
    }
    n = &c->ntf[c->nntf++];
    memset(n, 0, sizeof(*n));
    n->status   = status;
    n->async_id = async_id;
    smb2c_parse_notify(n, msg, msglen);
} /* smb2c_record_notify */

/* Check the signature of every signed message in the reply framed in
 * c->xbuf[0, off), each element of a compound on its own: a signed element
 * covers itself up to its NextCommand, the last one up to the end (MS-SMB2
 * 3.2.5.1.3).  Without this, signing is only ever checked on requests, and a
 * server that signed the wrong bytes -- or the right bytes from the wrong
 * offset -- passes every signed run.  SESSION_SETUP responses are left out:
 * the final one is signed with the key it completes, which this side arms only
 * after it has arrived. */
static void
smb2c_check_signatures(
    struct smb2_conn *c,
    int               off)
{
    uint8_t *msg  = c->xbuf + 4;
    int      left = off - 4;

    while (left >= SMB2_HDR_SIZE) {
        uint32_t next = g32(msg, 20);
        int      len  = next ? (int) next : left;
        uint8_t  want[16], got[16];

        if (next && (next < SMB2_HDR_SIZE || next > (uint32_t) left)) {
            fprintf(stderr, "smb2 harness: reply NextCommand %u overruns the "
                    "%d bytes left of the compound\n", next, left);
            smb2c_exit(6);
        }
        if ((g32(msg, 16) & SMB2_FLAGS_SIGNED) &&
            g16(msg, 12) != SMB2_SESSION_SETUP) {
            memcpy(want, msg + 48, 16);
            memset(msg + 48, 0, 16);
            smb2w_sign(c->dialect, c->signing_alg, c->signing_key, msg, len,
                       got);
            memcpy(msg + 48, want, 16);
            if (memcmp(got, want, 16) != 0) {
                fprintf(stderr, "smb2 harness: bad signature on a reply on "
                        "conn %d (command %u, MessageId %llu, status 0x%08x, "
                        "%d bytes)\n", c->conn_index, g16(msg, 12),
                        (unsigned long long) g64(msg, 24), g32(msg, 8), len);
                smb2c_exit(6);
            }
        }
        if (next == 0) {
            break;
        }
        msg  += next;
        left -= (int) next;
    }
} /* smb2c_check_signatures */

/* Hand one complete message, framed with its 4-byte NetBIOS header in
 * c->xbuf[0, off), to the reply machinery: unwrap encryption and compression,
 * then classify it as a break, an interim, a CREATE completion, a CHANGE_NOTIFY
 * completion or an ordinary reply.  Both transports end here -- a stream
 * message as it arrived, an SMB Direct one once its fragments are
 * reassembled. */
static void
smb2c_deliver(
    struct smb2_conn *c,
    int               off)
{
    /* Unwrap before anything reads the message.  A TRANSFORM-framed
     * reply carries no SMB2 header until it is decrypted, so every
     * classification below (break? interim? which MessageId?) would
     * otherwise be reading ciphertext.  Breaks arrive encrypted too
     * once the session is protected, which is why this sits ahead of
     * the break check rather than in the reply path.  Any TRANSFORM is
     * decrypted and counted, whether or not this client is encrypting its
     * own requests right now: a probe that switches to cleartext must still
     * see an encrypted answer as one. */
    if (off >= 4 + SMB2W_XFORM_SIZE &&
        c->xbuf[4] == 0xFD && c->xbuf[5] == 'S' &&
        c->xbuf[6] == 'M' && c->xbuf[7] == 'B') {
        int plen;

        if (c->enc_key_len == 0) {
            fprintf(stderr, "smb2 harness: TRANSFORM-framed reply on a "
                    "connection with no encryption keys\n");
            smb2c_exit(6);
        }
        plen = smb2w_decrypt(c->cipher, c->recv_key, c->enc_key_len,
                             c->xbuf + 4, off - 4, c->dbuf);

        if (plen < 0) {
            fprintf(stderr, "smb2 harness: failed to decrypt a "
                    "TRANSFORM-framed reply (%d bytes)\n", off - 4);
            smb2c_exit(6);
        }
        memcpy(c->xbuf + 4, c->dbuf, (size_t) plen);
        off = 4 + plen;
        c->encrypted_replies++;
    }
    /* Then unwrap compression.  The server compresses BEFORE it
    * encrypts (MS-SMB2 3.1.4.4), so on the way in the order is
    * decrypt then decompress -- and on an encrypted session the
    * compression frame only becomes visible after the block above
    * has run.  Like the decrypt, this sits ahead of the break/interim
    * classification, which cannot read a compressed message. */
    if (c->compress_on && off >= 4 + SMB2W_CXFORM_CHAINED_SIZE &&
        c->xbuf[4] == 0xFC && c->xbuf[5] == 'S' &&
        c->xbuf[6] == 'M' && c->xbuf[7] == 'B') {
        int plen = smb2w_decompress(c->xbuf + 4, off - 4, c->dbuf,
                                    SMB2C_BUFSZ);

        if (plen < 0) {
            fprintf(stderr, "smb2 harness: failed to decompress a "
                    "COMPRESSION_TRANSFORM reply (%d bytes)\n", off - 4);
            smb2c_exit(6);
        }
        memcpy(c->xbuf + 4, c->dbuf, (size_t) plen);
        off = 4 + plen;
        c->compressed_replies++;
    }
    /* Then the signatures, over the plaintext: the server signs a reply before
     * it compresses or encrypts it (chimera_smb_compound_reply). */
    if (c->signing_on && c->check_reply_sigs) {
        smb2c_check_signatures(c, off);
    }
    if (off >= 4 + SMB2_HDR_SIZE) {
        uint16_t cmd    = g16(c->xbuf + 4, 12);
        uint64_t mid    = g64(c->xbuf + 4, 24);
        uint32_t status = g32(c->xbuf + 4, 8);
        uint32_t hflags = g32(c->xbuf + 4, 16);
        /* Unsolicited break: command 18, MessageId all-ones
         * (smb_proc_oplock_break.c:58). */
        if (cmd == SMB2_OPLOCK_BREAK &&
            mid == 0xFFFFFFFFFFFFFFFFull) {
            smb2c_record_break(c, c->xbuf + 4 + SMB2_HDR_SIZE);
            return;
        }
        /* Async interim: a parked op (e.g. a CREATE deferred behind
         * an oplock/lease break) gets a STATUS_PENDING response with
         * the ASYNC flag first, then the real reply on the SAME
         * request, tagged with the same AsyncId (= the original
         * MessageId).  Record it -- "did this request park?" is the
         * wire fact the model's ST_PENDING names -- and keep waiting
         * for the final response (smb_async_interim.c). */
        if (status == ST_PENDING &&
            (hflags & SMB2_FLAGS_ASYNC_COMMAND)) {
            c->ninterim++;
            c->interim_pending = 1;
            c->last_async_id   = g64(c->xbuf + 4, 32);
            if (cmd == SMB2_CREATE && c->capture_create &&
                g64(c->xbuf + 4, 24) == c->create_mid) {
                c->create_pending  = 1;
                c->create_async_id = c->last_async_id;
            }
            return;
        }
        if (cmd == SMB2_CREATE && c->capture_create &&
            g64(c->xbuf + 4, 24) == c->create_mid) {
            if (off > SMB2C_BUFSZ || c->create_ready ||
                (c->create_pending &&
                 (!(hflags & SMB2_FLAGS_ASYNC_COMMAND) ||
                  g64(c->xbuf + 4, 32) != c->create_async_id))) {
                fprintf(stderr, "invalid or duplicate CREATE completion\n");
                smb2c_exit(4);
            }
            memcpy(c->create_reply, c->xbuf, (size_t) off);
            c->create_len   = off;
            c->create_ready = 1;
            c->nreply++;
            c->nreply_app++;
            return;
        }
        /* The FINAL response to a parked CHANGE_NOTIFY: an async
         * message answering no outstanding MessageId, arriving
         * whenever the directory changed -- usually because some other
         * connection changed it.  Queue it; it is never a reply. */
        if (cmd == SMB2_CHANGE_NOTIFY &&
            (hflags & SMB2_FLAGS_ASYNC_COMMAND)) {
            smb2c_record_notify(c, status, g64(c->xbuf + 4, 32),
                                c->xbuf + 4, off - 4);
            return;
        }
    }
    /* Fold the NEGOTIATE / SESSION_SETUP response into the preauth
     * hash.  A SESSION_SETUP that failed outright contributes nothing
     * (MS-SMB2 3.3.5.5.3), so roll back to the snapshot taken when its
     * request was folded; NEGOTIATE always succeeds to here, and its
     * folded value becomes the baseline every later session restarts
     * from. */
    if (c->wire && c->wire->max_dialect == 0x0311 &&
        off >= 4 + SMB2_HDR_SIZE) {
        uint16_t cmd  = g16(c->xbuf + 4, 12);
        uint32_t stat = g32(c->xbuf + 4, 8);

        if (cmd == SMB2_NEGOTIATE || cmd == SMB2_SESSION_SETUP) {
            if (cmd == SMB2_SESSION_SETUP &&
                stat != ST_SUCCESS && stat != ST_MORE_PROCESSING_REQUIRED) {
                memcpy(c->preauth, c->preauth_presession,
                       sizeof(c->preauth));
            } else {
                smb2w_preauth_extend(c->preauth, c->xbuf + 4,
                                     (uint32_t) (off - 4));
                if (cmd == SMB2_NEGOTIATE) {
                    memcpy(c->preauth_base, c->preauth,
                           sizeof(c->preauth_base));
                }
            }
            if (cmd == SMB2_SESSION_SETUP) {
                c->ss_in_progress =
                    (stat == ST_MORE_PROCESSING_REQUIRED);
            }
        }
    }
    memcpy(c->rbuf, c->xbuf, (size_t) (off <= SMB2C_BUFSZ
                                       ? off : SMB2C_BUFSZ));
    c->rlen        = off;
    c->reply_ready = 1;
    if (off >= 4 + SMB2_HDR_SIZE) {
        c->reply_mid = g64(c->xbuf + 4, 24);
        c->nreply++;
        if (g16(c->xbuf + 4, 12) != SMB2_ECHO) {
            c->nreply_app++;
        }
    }
    if (c->on_reply) {
        c->on_reply(c);
    }
} /* smb2c_deliver */

/* A malformed or inconsistent SMB Direct message.  The harness cannot resync a
 * fragment stream it has lost its place in, and every later reply would be
 * read against the wrong bytes, so it stops rather than guess. */
CHIMERA_NORETURN
static void
smb2c_direct_desync(
    struct smb2_conn *c,
    const char       *what,
    int               len)
{
    fprintf(stderr, "smb2 harness: SMB Direct stream desync: %s "
            "(%d-byte datagram, fragment %d, %u of %u bytes reassembled)\n",
            what, len, c->direct_rx_nfrag, c->direct_rx_len,
            c->direct_rx_total);
    smb2c_exit(6);
} /* smb2c_direct_desync */

/* One SMB Direct datagram, the first len bytes of c->dbuf.
 *
 * Before the transport is negotiated the only legal message is the 32-byte
 * negotiate response (MS-SMBD 2.2.2): Status at 12, PreferredSendSize at 20,
 * MaxReceiveSize at 24.  PreferredSendSize is the most the server will send in
 * one message, and this side treats it as a conforming client must (MS-SMBD
 * 3.1.5.7): one larger than the MaxReceiveSize offered is a refusal, and
 * otherwise it becomes this side's MaxReceiveSize, so a later message larger
 * than it is a desync.  Windows sizes its receive buffers the same way and
 * drops the connection on such a message.  A refused negotiate leaves nothing
 * to talk over, so this side closes the transport, which is what ends
 * smb2_conn_open_direct's wait in that case.
 *
 * After it, each datagram is a data-transfer message (MS-SMBD 2.2.3):
 * RemainingDataLength at 8, DataOffset at 12, DataLength at 16.  The first
 * fragment of an SMB2 message announces its total size as DataLength plus
 * RemainingDataLength, and every later fragment has to agree with it; the
 * one with RemainingDataLength 0 completes the message. */
static inline void smb2_direct_send_empty(
    struct smb2_conn *c,
    uint16_t          flags);

static inline uint64_t smb2c_now_ms(
    void);

/* The send credits a message about to go out grants the server: what it is
 * short of the target this side keeps it at. */
static inline uint16_t
smb2c_direct_grant(struct smb2_conn *c)
{
    uint32_t target = c->env->direct_grant_target ? c->env->direct_grant_target : 255;
    uint32_t grant  = c->direct_peer_credits < target ? target - c->direct_peer_credits : 0;

    c->direct_peer_credits += grant;
    return (uint16_t) grant;
} /* smb2c_direct_grant */

static void
smb2c_direct_recv(
    struct smb2_conn *c,
    int               len)
{
    const uint8_t *dg = c->dbuf;
    uint32_t       remaining, doff, dlen, total;

    if (len > SMB2C_BUFSZ) {
        smb2c_direct_desync(c, "datagram larger than the receive scratch", len);
    }

    if (!c->direct_negotiated) {
        uint32_t status;

        if (len < 32) {
            smb2c_direct_desync(c, "negotiate response shorter than 32 bytes",
                                len);
        }
        status                   = g32(dg, 12);
        c->direct_peer_pref_send = g32(dg, 20);
        c->direct_peer_max_recv  = g32(dg, 24);
        c->direct_peer_max_frag  = g32(dg, 28);
        if (status == 0 && c->direct_peer_pref_send <= c->direct_my_max_recv) {
            c->direct_negotiated        = 1;
            c->direct_send_credits      = g16(dg, 10);  /* CreditsGranted */
            c->direct_send_credits_peak = c->direct_send_credits;
            c->direct_negotiate_granted = c->direct_send_credits;
            c->direct_my_max_recv       = c->direct_peer_pref_send > 128 ?
                c->direct_peer_pref_send : 128;
        } else {
            if (status != 0) {
                fprintf(stderr, "smb2 harness: SMB Direct negotiate refused "
                        "(status 0x%08x)\n", status);
            } else {
                fprintf(stderr, "smb2 harness: SMB Direct negotiate response "
                        "refused: PreferredSendSize %u is larger than the "
                        "MaxReceiveSize %u offered\n",
                        c->direct_peer_pref_send, c->direct_my_max_recv);
            }
            c->closed_by_client = 1;
            evpl_close(c->env->evpl, c->bind);
        }
        return;
    }

    if ((uint32_t) len > c->direct_my_max_recv) {
        smb2c_direct_desync(c, "datagram larger than the server's "
                            "PreferredSendSize", len);
    }

    if (len < 20) {
        smb2c_direct_desync(c, "message shorter than its header", len);
    }
    remaining = g32(dg, 8);
    doff      = g32(dg, 12);
    dlen      = g32(dg, 16);

    /* Every message grants send credits, an empty one included (MS-SMBD
     * 3.1.5.8). */
    c->direct_send_credits += g16(dg, 2);
    if (c->direct_send_credits > c->direct_send_credits_peak) {
        c->direct_send_credits_peak = c->direct_send_credits;
    }

    /* And every one cost the server a send credit.  More are granted by
     * the next message this side sends, or by smb2_pump once the server has
     * gone quiet; never from here, where a message the server sent before a
     * grant could have reached it would find the grant already counted. */
    if (c->direct_peer_credits) {
        c->direct_peer_credits--;
    } else {
        c->direct_rx_overdrafts++;
        c->env->direct_rx_overdrafts++;
    }
    c->env->direct_rx_last_ms = smb2c_now_ms();

    /* No payload: a keepalive or a credit grant, never part of a message.
     * Recorded so a probe can tell whether one arrived. */
    if (dlen == 0) {
        c->direct_nempty++;
        c->direct_empty_credits_granted = g16(dg, 2);
        c->direct_empty_flags           = g16(dg, 4);
        c->direct_empty_data_offset     = doff;
        c->direct_empty_len             = len;
        return;
    }

    if (c->direct_rx_nfrag == 0) {
        if ((uint64_t) dlen + remaining > SMB2C_BUFSZ - 4) {
            smb2c_direct_desync(c, "message larger than the receive scratch",
                                len);
        }
        c->direct_rx_total = dlen + remaining;
    }
    if (doff < SMB2C_DIRECT_HDR) {
        smb2c_direct_desync(c, "DataOffset inside the header", len);
    }
    if ((uint64_t) doff + dlen > (uint64_t) len) {
        smb2c_direct_desync(c, "data runs past the end of the datagram", len);
    }
    if ((uint64_t) c->direct_rx_len + dlen + remaining != c->direct_rx_total) {
        smb2c_direct_desync(c, "RemainingDataLength disagrees with the "
                            "message size", len);
    }
    if (c->direct_rx_nfrag >= SMB2C_DIRECT_MAX_FRAGS) {
        smb2c_direct_desync(c, "more fragments than SMB2C_DIRECT_MAX_FRAGS",
                            len);
    }

    memcpy(c->xbuf + 4 + c->direct_rx_len, dg + doff, dlen);
    c->direct_rx_frag_len[c->direct_rx_nfrag++] = dlen;
    c->direct_rx_len                           += dlen;

    if (remaining != 0) {
        return;
    }

    /* Complete: give it the NetBIOS header the stream path expects, publish
     * how it was fragmented, and hand it on. */
    total      = c->direct_rx_total;
    c->xbuf[0] = 0;
    c->xbuf[1] = (uint8_t) (total >> 16);
    c->xbuf[2] = (uint8_t) (total >> 8);
    c->xbuf[3] = (uint8_t) total;

    c->direct_nfrag = c->direct_rx_nfrag;
    memcpy(c->direct_frag_len, c->direct_rx_frag_len,
           sizeof(c->direct_frag_len[0]) * (size_t) c->direct_rx_nfrag);
    c->direct_rx_len   = 0;
    c->direct_rx_total = 0;
    c->direct_rx_nfrag = 0;

    smb2c_deliver(c, 4 + (int) total);
} /* smb2c_direct_recv */

static void
smb2c_notify(
    struct evpl        *evpl,
    struct evpl_bind   *bind,
    struct evpl_notify *notify,
    void               *private_data)
{
    struct smb2_conn *c = private_data;

    switch (notify->notify_type) {
        case EVPL_NOTIFY_CONNECTED:
            c->connected = 1;
            break;
        case EVPL_NOTIFY_DISCONNECTED:
            c->disconnected = 1;
            break;
        case EVPL_NOTIFY_RECV_MSG: {
            /* Receive into a scratch buffer, not rbuf: an unsolicited break
             * notification can arrive while a reply already sits in rbuf
             * (a holder connection that is itself mid-request), and copying
             * the break over it would corrupt the reply the caller is about
             * to parse.  Only a real reply is promoted into rbuf.  An SMB
             * Direct datagram is a fragment rather than a message, so it is
             * gathered into dbuf and reassembled into xbuf from there. */
            uint8_t *dst = c->direct ? c->dbuf : c->xbuf;
            int      off = 0;

            for (unsigned int i = 0; i < notify->recv_msg.niov; i++) {
                void *d   = evpl_iovec_data(&notify->recv_msg.iovec[i]);
                int   len = evpl_iovec_length(&notify->recv_msg.iovec[i]);
                if (off + len <= SMB2C_BUFSZ) {
                    memcpy(dst + off, d, len);
                }
                off += len;
            }
            for (unsigned int i = 0; i < notify->recv_msg.niov; i++) {
                evpl_iovec_release(evpl, &notify->recv_msg.iovec[i]);
            }
            if (c->direct) {
                smb2c_direct_recv(c, off);
            } else {
                smb2c_deliver(c, off);
            }
            break;
        } /* EVPL_NOTIFY_RECV_MSG */
    } /* switch */
} /* smb2c_notify */

/* ---- server + connection lifecycle -------------------------------------- */

/* Bring up the server + client evpl with NO filesystem or share mounted.  The
 * MBT batch replayer calls this once and then cycles a fresh filesystem per
 * trace via smb2_env_fs_setup/teardown, amortizing server init/start over the
 * whole corpus.  smb2_env_start_opts (below) keeps the one-shot
 * open+fs("fs0") shape the smoke/oplock probes rely on. */
static inline void
smb2_env_open_wire(
    struct smb2_env                *env,
    const struct smb2_env_opts     *opts,
    const struct smb2_wire_profile *wire)
{
    struct chimera_server_config *config;

    mbt_debug_log_start();

    memset(env, 0, sizeof(*env));
    env->wire = wire;

    /* Sweep the VFS open cache aggressively.  When a trace's connections are
     * disconnected (smb2_conn_reset), the server closes their file handles
     * asynchronously via the close thread's periodic sweep, and the memfs
     * filesystem stays EBUSY until that drains -- the batch replayer waits on
     * it before rmfs.  The production default is 1s per sweep, which would
     * dominate per-trace teardown (~0.85s each); 10ms shrinks it to ~40ms and
     * is purely a close-timing knob (handles are already protocol-released, so
     * this changes no observable behavior).  Respect an external override
     * (overwrite=0) so CI can tune it. */
    setenv("CHIMERA_CLOSE_SWEEP_INTERVAL_MS", "10", 0);

    snprintf(env->session_dir, sizeof(env->session_dir),
             "/tmp/smb2_mbt_XXXXXX");
    if (!mkdtemp(env->session_dir)) {
        fprintf(stderr, "mkdtemp(%s) failed\n", env->session_dir);
        smb2c_exit(1);
    }

    env->metrics = prometheus_metrics_create(NULL, NULL, 0);

    config = chimera_server_config_init();
    chimera_server_config_set_state_dir(config, env->session_dir);
    chimera_server_config_set_tcp_flavor(config, CHIMERA_TCP_FLAVOR_INPROC);
    chimera_server_config_set_smb_enabled(config, 1);

    /* Wire protection is demanded of the SERVER, not just offered by the
     * client: requiring it is what makes an unprotected request a protocol
     * violation, so a harness bug that silently stopped signing shows up as a
     * dropped connection instead of passing quietly. */
    if (env->wire && env->wire->sign) {
        chimera_server_config_set_smb_signing_required(config, 1);
    } else {
        chimera_server_config_set_smb_signing_required(config, 0);
    }
    if (env->wire && env->wire->server_kerberos) {
        chimera_server_config_set_smb_kerberos_enabled(config, 1);
    }
    if (env->wire) {
        switch (env->wire->server_encryption) {
            case SMB2W_SERVER_ENC_OFF:
                chimera_server_config_set_smb_encryption(config, CHIMERA_SMB_ENCRYPTION_OFF);
                break;
            case SMB2W_SERVER_ENC_AVAILABLE:
                chimera_server_config_set_smb_encryption(config, CHIMERA_SMB_ENCRYPTION_AVAILABLE);
                break;
            case SMB2W_SERVER_ENC_ENABLED:
                chimera_server_config_set_smb_encryption(config, CHIMERA_SMB_ENCRYPTION_ENABLED);
                break;
            case SMB2W_SERVER_ENC_REQUIRED:
                chimera_server_config_set_smb_encryption(config, CHIMERA_SMB_ENCRYPTION_REQUIRED);
                break;
            case SMB2W_SERVER_ENC_INVALID:
                chimera_server_config_set_smb_encryption(config, CHIMERA_SMB_ENCRYPTION_AVAILABLE + 1);
                break;
            default:
                if (env->wire->encrypt) {
                    chimera_server_config_set_smb_encryption(config, CHIMERA_SMB_ENCRYPTION_REQUIRED);
                }
                break;
        } /* switch */
        if (env->wire->server_ciphers) {
            chimera_server_config_set_smb_encryption_ciphers(config, env->wire->server_ciphers);
        }
    }
    if (env->wire && env->wire->compress) {
        /* Off by default in the server, so without this the COMPRESSION
         * context is parsed and then declined and nothing ever compresses. */
        chimera_server_config_set_smb_compression(config, 1);
    }
    if (env->wire && env->wire->max_dialect == 0x0311) {
        /* The floor, not the ceiling: the server offers everything at or above
         * it, and the client's own offer picks the dialect. */
        chimera_server_config_set_smb_min_dialect(config, 0x0210);
    }
    if (env->wire && env->wire->winbind_domain) {
        chimera_server_config_set_smb_winbind_enabled(config, 1);
        chimera_server_config_set_smb_winbind_domain(config,
                                                     env->wire->winbind_domain);
    }

    if (opts) {
        chimera_server_config_set_smb_oplocks(config, opts->oplocks);
        chimera_server_config_set_smb_leases(config, opts->leases);
        chimera_server_config_set_smb_directory_leases(config,
                                                       opts->directory_leases);
        chimera_server_config_set_smb_persistent_handles(config,
                                                         opts->persistent_handles);
        chimera_server_config_set_smb_named_streams(config,
                                                    opts->named_streams);
        if (opts->anon_server_closed) {
            chimera_server_config_set_smb_allow_anonymous_access(config, 0);
        }
    }

    /* Advertising an RDMA-capable interface is what makes the server listen
     * for SMB Direct at all.  On the in-process transport that listener is a
     * datagram endpoint, so the SMB Direct framing runs without RDMA
     * hardware. */
    if (opts && opts->smb_direct) {
        struct chimera_server_config_smb_nic nic = {
            .address = "127.0.0.1", .speed = 10, .rdma = 1
        };

        chimera_server_config_set_smb_nic_info(config, 1, &nic);
    }
    if (opts && opts->memfs_block_size) {
        char memfs_cfg[64];

        snprintf(memfs_cfg, sizeof(memfs_cfg), "{\"block_size\": %d}",
                 opts->memfs_block_size);
        chimera_server_config_add_module(config, "memfs", NULL, memfs_cfg);
    }

    if (opts && opts->cairn) {
        char cairn_cfg[sizeof(env->session_dir) + 64];

        snprintf(cairn_cfg, sizeof(cairn_cfg),
                 "{\"initialize\": true, \"path\": \"%s\"}", env->session_dir);
        chimera_server_config_add_module(config, "cairn", NULL, cairn_cfg);
    }

    if (opts) {
        env->opts = *opts;
    }

    env->server = chimera_server_init(config, env->metrics);
    chimera_server_start(env->server);

    /* A profile that authenticates needs an account to authenticate AS.  The
     * password is handed over in the clear because chimera stores it that way
     * (smb_ntlm.c derives the NT hash from user->smbpasswd at validation
     * time); it never crosses the wire. */
    if (env->wire && env->wire->ntlmv2 && !env->wire->winbind_domain) {
        const uint32_t gids[1] = { SMB2W_GID };

        if (chimera_server_add_user(env->server, SMB2W_USER, SMB2W_PASSWORD,
                                    SMB2W_PASSWORD, NULL,
                                    SMB2W_UID, SMB2W_GID, 1, gids, 1) != 0) {
            fprintf(stderr, "failed to register SMB test user %s\n", SMB2W_USER);
            smb2c_exit(1);
        }
    }

    /* The CLIENT loop's idle poll interval.  Not a test deadline: every wait
     * here is a `while (!condition) { pump; }`, so the value only trades pump
     * latency against CPU.  A bound is required rather than merely nice -- the
     * default (-1) parks evpl_continue in the poller until something happens,
     * and a pump that runs while this side is idle would block forever.
     * MEASURED: 0 (pure spin) is 3x SLOWER end to end for the smb_mbt suite
     * (33.8 s against 11.3 s at 1 ms), because the spinning client thread
     * starves the server's evpl threads on the container's CPU budget.
     * evpl_create() takes ownership of the config. */
    struct evpl_thread_config *tcfg = evpl_thread_config_init();

    evpl_thread_config_set_wait_ms(tcfg, 1);
    env->evpl = evpl_create(tcfg);
} /* smb2_env_open_wire */

static inline void
smb2_env_open_opts(
    struct smb2_env            *env,
    const struct smb2_env_opts *opts)
{
    smb2_env_open_wire(env, opts, NULL);
} /* smb2_env_open_opts */

/* Create a fresh memfs filesystem `fsname` and mount the "share" onto it.  A
 * unique fsname per trace yields a distinct fsid -> distinct FH mount-id, so
 * no server-side attr/name/handle cache entry can be hit across traces (memfs
 * is a named-filesystem backend, CHIMERA_VFS_CAP_MKFS).  Safe on the running
 * server because no requests are in flight between traces. */
static inline void
smb2_env_fs_setup(
    struct smb2_env *env,
    const char      *fsname)
{
    if (chimera_server_mkfs(env->server, "memfs", fsname, NULL) != 0) {
        fprintf(stderr, "failed to create memfs filesystem %s\n", fsname);
        smb2c_exit(1);
    }
    chimera_server_mount(env->server, "share", "memfs", fsname, NULL);
    /* The share carries the env's feature options: continuous availability
     * gates persistent handles, and force-level2 caps every caching grant on
     * the share (probe O10). */
    chimera_server_create_share(env->server, "share", "share",
                                env->opts.continuous_availability);

    if (env->opts.force_level2) {
        chimera_server_share_set_force_level2_oplock(env->server, "share");
    }

    /* The corpus logs on as a null session, so the harness share allows
     * anonymous access unless a test asks for a share's default. */
    if (env->opts.anon_policy != SMB2_ANON_SHARE_DEFAULT) {
        chimera_server_share_set_anonymous_access(env->server, "share");
    }
} /* smb2_env_fs_setup */

/* Tear the share/mount/filesystem back down.  rmfs is EBUSY while mounted, so
 * the order is remove_share -> unmount -> rmfs (mirrors the NFS harness).
 *
 * Unlike the stateless NFS3 harness, SMB holds file opens for the life of a
 * session; smb2_conn_reset disconnects those sessions, but the server closes
 * their VFS handles asynchronously on its close thread, so the filesystem
 * stays EBUSY (memfs open_count > 0) for a short window afterward.  Retry rmfs
 * until that drains rather than racing it -- the same bounded-retry shape the
 * NFS4 harness uses for NFS4ERR_DELAY. */
#define SMB2_RMFS_RETRY_MAX 5000            /* * 1ms = 5s ceiling */
static inline void
smb2_env_fs_teardown(
    struct smb2_env *env,
    const char      *fsname)
{
    int tries = 0;

    chimera_server_remove_share(env->server, "share");
    chimera_server_unmount(env->server, "share");
    while (chimera_server_rmfs(env->server, "memfs", fsname) != 0) {
        if (++tries >= SMB2_RMFS_RETRY_MAX) {
            fprintf(stderr, "failed to remove memfs filesystem %s "
                    "(still busy after %d retries)\n", fsname, tries);
            smb2c_exit(1);
        }
        usleep(1000);
    }
} /* smb2_env_fs_teardown */

static inline void
smb2_env_start_opts(
    struct smb2_env            *env,
    const struct smb2_env_opts *opts)
{
    smb2_env_open_opts(env, opts);
    smb2_env_fs_setup(env, "fs0");
} /* smb2_env_start_opts */

static inline void
smb2_env_start(struct smb2_env *env)
{
    struct smb2_env_opts opts = { 0 };

    smb2_env_start_opts(env, &opts);
} /* smb2_env_start */

/* How long the server has to have sent nothing before a direct connection
 * grants it send credits with a message of their own. */
#define SMB2C_DIRECT_GRANT_QUIET_MS 5

/* Run the event loop once, then grant send credits to a server that has run
 * low and gone quiet.  A server part way through a reply of more messages
 * than it holds credits for has to stop and wait, and nothing is due from
 * this side to carry the grant, so it goes in an empty message, as a Windows
 * client sends one.  It goes only once nothing has arrived on any connection
 * for SMB2C_DIRECT_GRANT_QUIET_MS: a server that does not stop keeps its
 * messages coming, they find no credit, and smb2c_direct_recv counts them.
 * A connection with no send credit of its own grants with its next message
 * instead. */
static inline void
smb2_pump(struct smb2_env *env)
{
    struct smb2_conn *c;
    uint32_t          target = env->direct_grant_target ? env->direct_grant_target : 255;

    evpl_continue(env->evpl);

    if (env->direct_grant_hold ||
        smb2c_now_ms() - env->direct_rx_last_ms < SMB2C_DIRECT_GRANT_QUIET_MS) {
        return;
    }

    for (int i = 0; i < env->nconns; i++) {
        c = env->conns[i];

        if (c->direct && c->direct_negotiated && !c->disconnected && !c->closed_by_client &&
            c->direct_peer_credits <= target / 2 && c->direct_send_credits) {
            smb2_direct_send_empty(c, 0);
        }
    }
} /* smb2_pump */

/* Allocate a connection and its buffers, unconnected and not yet registered
 * in env->conns[].  Shared by the stream and SMB Direct opens. */
static inline struct smb2_conn *
smb2c_conn_alloc(struct smb2_env *env)
{
    struct smb2_conn *c;

    if (env->nconns >= SMB2C_MAX_CONNS) {
        fprintf(stderr,
                "smb2 harness: out of connection slots (SMB2C_MAX_CONNS=%d).\n"
                "Connections are retired, never recycled, so a long walk with\n"
                "many transport drops needs a larger bound -- raise it (and\n"
                "MAX_SESS in smb2_mbt_replay.c) rather than reusing a slot.\n",
                SMB2C_MAX_CONNS);
        smb2c_exit(1);
    }

    c = calloc(1, sizeof(*c));

    c->env        = env;
    c->conn_index = env->nconns;
    c->guid_tag   = env->nconns;
    c->wire       = env->wire;
    c->sbuf       = malloc(SMB2C_BUFSZ);
    c->rbuf       = malloc(SMB2C_BUFSZ);
    c->xbuf       = malloc(SMB2C_BUFSZ);
    /* The wrap/unwrap scratch, needed by both transforms -- encryption's
     * TRANSFORM and compression's COMPRESSION_TRANSFORM -- so either profile
     * allocates the pair.  Left NULL otherwise, which keeps the plain path
     * allocation-identical to what it was before profiles existed. */
    if (c->wire && (c->wire->encrypt || c->wire->compress)) {
        c->ebuf = malloc(SMB2C_BUFSZ);
        c->dbuf = malloc(SMB2C_BUFSZ);
    }
    return c;
} /* smb2c_conn_alloc */

/* Open a fresh SMB2 connection to the in-process server. */
static inline struct smb2_conn *
smb2_conn_open(struct smb2_env *env)
{
    struct smb2_conn     *c = smb2c_conn_alloc(env);
    struct evpl_endpoint *ep;

    ep =
        chimera_tcp_flavor_endpoint_create(CHIMERA_TCP_FLAVOR_INPROC,
                                           "127.0.0.1", 445);

    c->bind = evpl_connect(env->evpl, EVPL_STREAM_INPROC, NULL, ep,
                           smb2c_notify, smb2c_segment, c);
    if (!c->bind) {
        fprintf(stderr, "failed to connect to in-process SMB server\n");
        smb2c_exit(1);
    }
    while (!c->connected) {
        smb2_pump(env);
    }
    env->conns[env->nconns++] = c;
    return c;
} /* smb2_conn_open */

/* Disconnect and free every connection a trace opened, dropping the
 * server-side sessions/trees/opens with them, so the next trace starts from a
 * clean protocol state and the filesystem it held can be unmounted/rmfs'd.
 * The batch replayer calls this once per trace, before smb2_env_fs_teardown.
 * env->conns[] is bounded (SMB2C_MAX_CONNS), so resetting nconns to 0 each
 * trace is also what keeps a whole corpus from overflowing it. */
static inline void
smb2_conn_reset(struct smb2_env *env)
{
    for (int i = 0; i < env->nconns; i++) {
        struct smb2_conn *c = env->conns[i];

        /* This connection may already be closed: a durable or replay trace
         * calls smb2_conn_disconnect to park its handles and reconnect, and
         * the server may have dropped it while the harness was waiting on
         * another connection, so no wait noticed.  evpl treats
         * closing a bind twice as fatal ("bind %p already closed"), and a
         * bind the server closed is already back on evpl's free list, where a
         * later connect may have reused it, so close only what is still open.
         * The wait below still runs either way -- a client-initiated close is
         * only complete once evpl has delivered DISCONNECTED. */
        if (!c->closed_by_client && !c->disconnected) {
            evpl_close(env->evpl, c->bind);
        }
        while (!c->disconnected) {
            smb2_pump(env);
        }
    }
    for (int i = 0; i < env->nconns; i++) {
        free(env->conns[i]->sbuf);
        free(env->conns[i]->rbuf);
        free(env->conns[i]->create_reply);
        /* xbuf too -- smb2_conn_open allocates three buffers per connection,
         * plus ebuf/dbuf for an encrypting profile.  Missing one leaks
         * SMB2C_BUFSZ per connection, which a batched run that resets its
         * connections once per trace turns into hundreds of megabytes.  The
         * encryption pair is NULL on an unprotected profile and free(NULL) is
         * a no-op, so no guard is needed. */
        free(env->conns[i]->xbuf);
        free(env->conns[i]->ebuf);
        free(env->conns[i]->dbuf);
        free(env->conns[i]);
    }
    env->nconns = 0;
} /* smb2_conn_reset */

static inline void
smb2_env_stop(struct smb2_env *env)
{


    /* evpl_destroy sends a final DISCONNECTED to each still-registered bind,
     * so the conn structs must outlive it. */
    evpl_destroy(env->evpl);
    for (int i = 0; i < env->nconns; i++) {
        free(env->conns[i]->sbuf);
        free(env->conns[i]->rbuf);
        free(env->conns[i]->create_reply);
        free(env->conns[i]->xbuf);
        free(env->conns[i]->ebuf);
        free(env->conns[i]->dbuf);
        free(env->conns[i]);
    }
    if (env->server) {
        chimera_server_destroy(env->server);
    }
    mbt_metrics_dump(env->metrics);
    prometheus_metrics_destroy(env->metrics);

    if (chimera_test_remove_tree(env->session_dir) != 0) {
        fprintf(stderr, "warning: failed to remove %s\n", env->session_dir);
    }
} /* smb2_env_stop */

/* ---- break queue helpers ------------------------------------------------ */

static inline int
smb2_conn_nbreaks(struct smb2_conn *c)
{
    return c->nbrk;
} /* smb2_conn_nbreaks */

static inline int
smb2_conn_pop_break(
    struct smb2_conn  *c,
    struct smb2_break *out)
{
    if (c->nbrk == 0) {
        return 0;
    }
    *out = c->brk[0];
    for (int i = 1; i < c->nbrk; i++) {
        c->brk[i - 1] = c->brk[i];
    }
    c->nbrk--;
    return 1;
} /* smb2_conn_pop_break */

/* ---- CHANGE_NOTIFY queue helpers ---------------------------------------- */

static inline int
smb2_conn_nnotify(struct smb2_conn *c)
{
    return c->nntf;
} /* smb2_conn_nnotify */

/* Take the queued completion whose AsyncId is `async_id`, or NULL.
 *
 * Matching by AsyncId rather than by arrival order is what makes the check
 * exact when several watchers fire at once: the order two connections'
 * completions reach the client is a scheduling detail, but which REQUEST each
 * one answers is a protocol fact. */
static inline int
smb2_conn_take_notify(
    struct smb2_conn       *c,
    uint64_t                async_id,
    struct smb2_notify_msg *out)
{
    for (int i = 0; i < c->nntf; i++) {
        if (c->ntf[i].async_id != async_id) {
            continue;
        }
        *out = c->ntf[i];
        for (int j = i + 1; j < c->nntf; j++) {
            c->ntf[j - 1] = c->ntf[j];
        }
        c->nntf--;
        return 1;
    }
    return 0;
} /* smb2_conn_take_notify */

/* What the harness is currently doing, for the wedge diagnostic.  A caller
 * that has a name for the step (the replayer names the trace and the command)
 * points this at it; NULL just omits the line. */
static const char *smb2c_context_str = NULL;

static inline void
smb2c_set_context(const char *ctx)
{
    smb2c_context_str = ctx;
} /* smb2c_set_context */

/* ---- one SMB2 request / response --------------------------------------- */

/* Build the 4-byte NetBIOS header + 64-byte SMB2 header into c->sbuf for
 * `command`; zero a generous body region so all Reserved bytes are clean;
 * returns the offset of the body (== 4 + SMB2_HDR_SIZE). */
/* Report a request built with no connection and die.  Marked noreturn so both
 * the reader and the static analyzer know the dereference below it is
 * unreachable with a NULL connection -- otherwise every builder that touches
 * c->sbuf after calling smb2c_begin looks like a null dereference. */
CHIMERA_NORETURN
static inline void
smb2c_no_conn(uint16_t command)
{
    fprintf(stderr,
            "smb2 harness: BUG -- request 0x%04x built with no connection"
            "%s%s\n", command,
            smb2c_context_str ? "\n  while replaying: " : "",
            smb2c_context_str ? smb2c_context_str : "");
    smb2c_exit(5);
} /* smb2c_no_conn */

static inline int
smb2c_begin(
    struct smb2_conn *c,
    uint16_t          command,
    uint32_t          flags)
{
    uint8_t *h;

    /* A PDU is built into a CONNECTION's send buffer, so there is no such
    * thing as building one without a connection.  Callers that resolve a
    * connection from a table -- the MBT replayer maps a model session id to
    * one -- can produce a NULL, and before this check that NULL reached
    * `c->sbuf` and died as a SEGV inside the harness, which reads as a server
    * crash and is not one.  Fail here instead, naming the command and the
    * replay context, so the caller's bookkeeping bug is the diagnosis. */
    if (!c) {
        smb2c_no_conn(command);
    }

    h = c->sbuf + 4;            /* SMB2 header start */

    memset(c->sbuf, 0, 4 + SMB2_HDR_SIZE + 256);
    h[0] = 0xFE;
    h[1] = 'S';
    h[2] = 'M';
    h[3] = 'B';
    p16(h, 4, SMB2_HDR_SIZE);
    p16(h, 6, 1);                 /* CreditCharge */
    p16(h, 12, command);
    p16(h, 14, 256);              /* CreditRequest */
    p32(h, 16, flags);
    p64(h, 24, c->msg_id);
    p32(h, 36, c->tree_id);
    p64(h, 40, c->session_id);
    return 4 + SMB2_HDR_SIZE;
} /* smb2c_begin */

static inline void smb2c_direct_take_credit(
    struct smb2_conn *c);

/* Send an empty data-transfer message (MS-SMBD 3.1.5.4) on a direct
 * connection: the bare 20-byte header with no payload, DataOffset and
 * DataLength 0.  With SMB2C_DIRECT_RESPONSE_REQUESTED in `flags` this is the
 * keepalive a peer's idle timer sends, which must be answered promptly.
 * Nothing is waited for; a following ECHO round trip (smb2_echo_barrier)
 * bounds when an answer would have arrived, since the transport keeps order. */
static inline void
smb2_direct_send_empty(
    struct smb2_conn *c,
    uint16_t          flags)
{
    struct evpl_iovec iov;
    uint8_t          *dt;

    smb2c_direct_take_credit(c);
    evpl_iovec_alloc(c->env->evpl, 20, 8, 1, 0, &iov);
    dt = evpl_iovec_data(&iov);
    p16(dt, 0, c->direct_credits_requested ? c->direct_credits_requested : 255); /* CreditsRequested */
    p16(dt, 2, smb2c_direct_grant(c)); /* CreditsGranted */
    p16(dt, 4, flags);                /* Flags */
    p16(dt, 6, 0);                    /* Reserved */
    p32(dt, 8, 0);                    /* RemainingDataLength */
    p32(dt, 12, 0);                   /* DataOffset */
    p32(dt, 16, 0);                   /* DataLength */
    evpl_iovec_set_length(&iov, 20);
    evpl_sendv(c->env->evpl, c->bind, &iov, 1, 20, EVPL_SEND_FLAG_TAKE_REF);
} /* smb2_direct_send_empty */

/* Put one framed message on the wire.  `framed` starts with the 4-byte
 * NetBIOS header, which a stream connection sends as is.  A direct connection
 * replaces it with SMB Direct data-transfer headers (MS-SMBD 2.2.3) and sends
 * the message as one datagram per direct_send_size - 24 bytes, each with
 * DataOffset 24 and RemainingDataLength counting the bytes still to follow.
 * A message the server could not take stops the harness instead of going out
 * malformed. */
static void
smb2c_xmit(
    struct smb2_conn *c,
    const uint8_t    *framed,
    int               len)
{
    struct evpl_iovec iov;
    uint8_t          *dt;
    uint32_t          n, size, chunk = 0, sent = 0;
    int               nfrag = 0;

    if (!c->direct) {
        evpl_send(c->env->evpl, c->bind, framed, len);
        return;
    }

    n    = (uint32_t) (len - 4);
    size = c->direct_send_size ? c->direct_send_size : c->direct_peer_max_recv;
    if (size <= SMB2C_DIRECT_HDR || size > c->direct_peer_max_recv) {
        fprintf(stderr, "smb2 harness: SMB Direct send size %u is not above "
                "%d or is over the server MaxReceiveSize %u\n",
                size, SMB2C_DIRECT_HDR, c->direct_peer_max_recv);
        smb2c_exit(1);
    }
    if (n > c->direct_peer_max_frag) {
        fprintf(stderr, "smb2 harness: a %u-byte request is over the server "
                "MaxFragmentedSize %u\n", n, c->direct_peer_max_frag);
        smb2c_exit(1);
    }

    while (sent < n) {
        chunk = n - sent;
        if (chunk > size - SMB2C_DIRECT_HDR) {
            chunk = size - SMB2C_DIRECT_HDR;
        }
        smb2c_direct_take_credit(c);
        evpl_iovec_alloc(c->env->evpl, SMB2C_DIRECT_HDR + chunk, 8, 1, 0, &iov);
        dt = evpl_iovec_data(&iov);
        p16(dt, 0, c->direct_credits_requested ? c->direct_credits_requested : 255); /* CreditsRequested */
        p16(dt, 2, smb2c_direct_grant(c)); /* CreditsGranted */
        p16(dt, 4, nfrag == 0 ? c->direct_next_flags : 0); /* Flags */
        p16(dt, 6, 0);                    /* Reserved */
        p32(dt, 8, n - sent - chunk);     /* RemainingDataLength */
        p32(dt, 12, SMB2C_DIRECT_HDR);    /* DataOffset */
        p32(dt, 16, chunk);               /* DataLength */
        p32(dt, 20, 0);                   /* Padding */
        memcpy(dt + SMB2C_DIRECT_HDR, framed + 4 + sent, chunk);
        evpl_iovec_set_length(&iov, SMB2C_DIRECT_HDR + chunk);
        evpl_sendv(c->env->evpl, c->bind, &iov, 1, SMB2C_DIRECT_HDR + chunk,
                   EVPL_SEND_FLAG_TAKE_REF);
        sent += chunk;
        nfrag++;
        if (c->direct_keepalive_after && nfrag == c->direct_keepalive_after &&
            sent < n) {
            smb2_direct_send_empty(c, SMB2C_DIRECT_RESPONSE_REQUESTED);
            c->direct_keepalive_after = 0;
        }
    }
    c->direct_next_flags      = 0;
    c->direct_keepalive_after = 0;
    c->direct_last_tx_nfrag   = nfrag;
    c->direct_last_tx_last    = chunk;
    if (nfrag > 1) {
        c->direct_tx_nsplit++;
    } else {
        c->direct_tx_nwhole++;
    }
} /* smb2c_xmit */

/* A data-transfer message with exactly the header fields given, for the
 * malformed-message cases.  The payload goes at max(20, data_offset) and the
 * wire length is that plus payload_len; nothing is checked or corrected. */
struct smb2_direct_raw {
    uint16_t credits_requested;
    uint32_t remaining;
    uint32_t data_offset;
    uint32_t data_length;
};

static inline void
smb2_direct_send_raw(
    struct smb2_conn             *c,
    const struct smb2_direct_raw *m,
    const void                   *payload,
    uint32_t                      payload_len)
{
    struct evpl_iovec iov;
    uint8_t          *dt;
    uint32_t          off   = m->data_offset > 20 ? m->data_offset : 20;
    uint32_t          total = off + payload_len;

    smb2c_direct_take_credit(c);
    evpl_iovec_alloc(c->env->evpl, total, 8, 1, 0, &iov);
    dt = evpl_iovec_data(&iov);
    memset(dt, 0, total);
    p16(dt, 0, m->credits_requested);
    p16(dt, 2, smb2c_direct_grant(c)); /* CreditsGranted */
    p16(dt, 4, 0);                    /* Flags */
    p16(dt, 6, 0);                    /* Reserved */
    p32(dt, 8, m->remaining);
    p32(dt, 12, m->data_offset);
    p32(dt, 16, m->data_length);
    if (payload_len) {
        memcpy(dt + off, payload, payload_len);
    }
    evpl_iovec_set_length(&iov, total);
    evpl_sendv(c->env->evpl, c->bind, &iov, 1, total, EVPL_SEND_FLAG_TAKE_REF);
} /* smb2_direct_send_raw */

/* Post a request (non-blocking): frame body_len bytes, send, clear the
 * reply flag.  The MessageId advances so the next request is fresh. */
static inline void
smb2c_send(
    struct smb2_conn *c,
    int               body_len)
{
    uint32_t payload = SMB2_HDR_SIZE + body_len;
    uint32_t first   = 0;    /* length of a compound's first element */
    uint8_t *h       = c->sbuf + 4;

    /* Apply the one-shot header modifiers.  They patch the header AFTER the
     * per-command builder wrote it, which is what makes them command-agnostic:
     * any request can be marked a replay, given a ChannelSequence, or pinned to
     * a specific MessageId without every builder growing three parameters. */
    if (c->next_flags_armed) {
        p32(h, 16, g32(h, 16) | c->next_flags);
    }
    if (c->next_cs_armed) {
        /* Header offset 8..11 is the (Status, Reserved) pair on a RESPONSE and
         * (ChannelSequence, Reserved) on a REQUEST -- the same four bytes
         * (MS-SMB2 2.2.1.2).  Status is only ever read out of c->rbuf, never
         * out of c->sbuf, so writing here cannot perturb status parsing. */
        p16(h, 8, c->next_cs);
        p16(h, 10, 0);
    }
    if (c->pin_armed) {
        p64(h, 24, c->pin_msg_id);
    }
    c->last_msg_id = g64(h, 24);

    /* smb2c_set_next_logoff / _logoff_ahead / _bad_setup / _bad_setup_ahead:
     * the request becomes one element of a compound of two unrelated requests
     * on its session, with consecutive MessageIds.  The other element is a
     * LOGOFF or a SESSION_SETUP whose security buffer holds no token of any
     * mechanism, behind the request or ahead of it.  smb2c_set_next_behind
     * puts a request of the caller's making behind it instead. */
    if (c->compound_armed == SMB2C_COMPOUND_LOGOFF_AHEAD ||
        c->compound_armed == SMB2C_COMPOUND_BAD_SETUP_AHEAD) {
        uint8_t *h2, *body1 = h + SMB2_HDR_SIZE;

        /* A LOGOFF padded to 8 bytes, or a SESSION_SETUP and its 8-byte
         * security buffer. */
        first = SMB2_HDR_SIZE +
            (c->compound_armed == SMB2C_COMPOUND_LOGOFF_AHEAD ? 8 : 24 + 8);
        h2 = h + first;
        memmove(h2, h, payload);
        memcpy(h, h2, SMB2_HDR_SIZE);
        memset(body1, 0, first - SMB2_HDR_SIZE);
        p32(h, 20, first);                /* NextCommand */
        if (c->compound_armed == SMB2C_COMPOUND_LOGOFF_AHEAD) {
            p16(h, 12, SMB2_LOGOFF);
            p16(body1, 0, 4);             /* StructureSize */
        } else {
            p16(h, 12, SMB2_SESSION_SETUP);
            p16(body1, 0, 25);            /* StructureSize */
            body1[3] = 1;                 /* SecurityMode = SIGNING_ENABLED */
            p16(body1, 12, SMB2_HDR_SIZE + 24); /* SecurityBufferOffset */
            p16(body1, 14, 8);            /* SecurityBufferLength */
            memcpy(body1 + 24, "no token", 8);
        }
        p64(h2, 24, g64(h, 24) + 1);      /* MessageId */
        payload += first;
    } else if (c->compound_armed) {
        uint8_t *h2, *body2;

        first = (payload + 7) & ~7u;
        memset(h + payload, 0, first - payload);
        p32(h, 20, first);                /* NextCommand */
        h2    = h + first;
        body2 = h2 + SMB2_HDR_SIZE;
        memcpy(h2, h, SMB2_HDR_SIZE);
        p32(h2, 20, 0);                   /* NextCommand */
        p64(h2, 24, g64(h, 24) + 1);      /* MessageId */
        if (c->compound_armed == SMB2C_COMPOUND_LOGOFF_BEHIND) {
            p16(h2, 12, SMB2_LOGOFF);
            p16(body2, 0, 4);             /* StructureSize */
            p16(body2, 2, 0);             /* Reserved */
            payload = first + SMB2_HDR_SIZE + 4;
        } else if (c->compound_armed == SMB2C_COMPOUND_BEHIND) {
            p16(h2, 12, c->behind_command);
            if (c->behind_as) {
                p32(h2, 36, c->behind_tree_id);
                p64(h2, 40, c->behind_session_id);
            }
            memcpy(body2, c->behind_body, c->behind_len);
            payload = first + SMB2_HDR_SIZE + c->behind_len;
        } else {
            memset(body2, 0, 24);
            p16(h2, 12, SMB2_SESSION_SETUP);
            p16(body2, 0, 25);            /* StructureSize */
            body2[3] = 1;                 /* SecurityMode = SIGNING_ENABLED */
            p16(body2, 12, SMB2_HDR_SIZE + 24); /* SecurityBufferOffset */
            p16(body2, 14, 8);            /* SecurityBufferLength */
            memcpy(body2 + 24, "no token", 8);
            payload = first + SMB2_HDR_SIZE + 24 + 8;
        }
    }

    c->sbuf[0] = 0;
    c->sbuf[1] = (uint8_t) (payload >> 16);
    c->sbuf[2] = (uint8_t) (payload >> 8);
    c->sbuf[3] = (uint8_t) payload;

    c->reply_ready     = 0;
    c->interim_pending = 0;

    /* Protection is applied here, after every builder and one-shot modifier has
     * finished with the header, because both operations cover the FINAL bytes:
     * a signature computed before a modifier patched the header would not
     * verify, and encryption must wrap whatever is ultimately sent.  Signing
     * before encrypting matches MS-SMB2 3.1.4.3 (and is what the server undoes
     * in the opposite order). */
    if (c->signing_on) {
        uint8_t sig[16];

        /* Each element of a compound is signed on its own, the first up to
         * its NextCommand (MS-SMB2 3.2.4.1.1). */
        p32(h, 16, g32(h, 16) | SMB2_FLAGS_SIGNED);
        memset(h + 48, 0, 16);
        smb2w_sign(c->dialect, c->signing_alg, c->signing_key,
                   h, (int) (first ? first : payload), sig);
        memcpy(h + 48, sig, 16);
        if (first) {
            uint8_t *h2 = h + first;

            p32(h2, 16, g32(h2, 16) | SMB2_FLAGS_SIGNED);
            memset(h2 + 48, 0, 16);
            smb2w_sign(c->dialect, c->signing_alg,
                       c->compound_armed == SMB2C_COMPOUND_BEHIND &&
                       c->behind_as ? c->behind_key : c->signing_key,
                       h2, (int) (payload - first), sig);
            memcpy(h2 + 48, sig, 16);
        }
    }

    /* SMB 3.1.1 preauth-integrity: fold NEGOTIATE and SESSION_SETUP into the
     * running hash, AFTER signing (the server folds the bytes it received, so
     * the signature is part of them) and BEFORE encryption (it folds the
     * decrypted plaintext).  A SESSION_SETUP that starts a new session restarts
     * from the post-NEGOTIATE baseline, and is snapshotted so a failed leg can
     * be rolled back -- both mirroring smb.c's request-fold path. */
    if (c->wire && c->wire->max_dialect == 0x0311) {
        uint16_t cmd = g16(h, 12);

        if (cmd == SMB2_NEGOTIATE || cmd == SMB2_SESSION_SETUP) {
            if (cmd == SMB2_SESSION_SETUP) {
                if (g64(h, 40) == 0 || !c->ss_in_progress) {
                    memcpy(c->preauth, c->preauth_base, sizeof(c->preauth));
                }
                memcpy(c->preauth_presession, c->preauth,
                       sizeof(c->preauth_presession));
            }
            smb2w_preauth_extend(c->preauth, h, payload);
        }
    }

    if (c->encrypt_on) {
        int elen = smb2w_encrypt(c->cipher, c->send_key, c->enc_key_len,
                                 c->nonce_counter++, c->session_id,
                                 h, (int) payload, c->ebuf + 4);

        c->ebuf[0] = 0;
        c->ebuf[1] = (uint8_t) (elen >> 16);
        c->ebuf[2] = (uint8_t) (elen >> 8);
        c->ebuf[3] = (uint8_t) elen;
        smb2c_xmit(c, c->ebuf, 4 + elen);
    } else if (c->compress_requests && c->compress_on) {
        /* Leave the SMB2 header uncompressed as the transform's prefix, the
         * same shape the server builds its replies in.  A request that does
         * not shrink is sent plaintext -- which is what a real client does,
         * and keeps small requests off this path. */
        int clen = c->compress_requests == 2
            ? smb2w_compress_chained(c->compress_alg, h, (int) payload,
                                     SMB2_HDR_SIZE, c->ebuf + 4,
                                     SMB2C_BUFSZ - 4)
            : smb2w_compress(c->compress_alg, h, (int) payload,
                             SMB2_HDR_SIZE, c->ebuf + 4, SMB2C_BUFSZ - 4);

        if (clen > 0) {
            c->ebuf[0] = 0;
            c->ebuf[1] = (uint8_t) (clen >> 16);
            c->ebuf[2] = (uint8_t) (clen >> 8);
            c->ebuf[3] = (uint8_t) clen;
            smb2c_xmit(c, c->ebuf, 4 + clen);
            c->compressed_sent++;
        } else {
            smb2c_xmit(c, c->sbuf, 4 + payload);
        }
    } else {
        smb2c_xmit(c, c->sbuf, 4 + payload);
    }

    if (!c->pin_armed) {
        c->msg_id += first ? 2 : 1;
    }
    c->compound_armed   = 0;
    c->next_flags       = 0;
    c->next_flags_armed = 0;
    c->next_cs          = 0;
    c->next_cs_armed    = 0;
    c->pin_armed        = 0;
} /* smb2c_send */

/* ---- one-shot request-header modifiers ---------------------------------
 *
 * MS-SMB2 3.2.4.1.2: after a channel/transport failure the client RE-SENDS the
 * request with SMB2_FLAGS_REPLAY_OPERATION set, and the server must apply it
 * exactly once.  What a conformant client does NOT do is reuse the MessageId:
 * 3.3.5.2.3 makes the server drop the connection when a MessageId falls outside
 * the command-sequence window, and chimera does exactly that (measured: it logs
 * "MessageId N ... outside the command sequence window" and closes, with no
 * reply).  So a WIRE replay is a FRESH MessageId carrying the replay flag,
 * correlated by DH2Q CreateGuid (creates) or ChannelSequence (mutating ops).
 *
 * smb2c_pin_msg_id is therefore NOT the replay primitive.  It exists for the
 * two things that legitimately reuse a MessageId: testing the sequence-window
 * rule itself, and SMB2_CANCEL (which addresses its target BY MessageId). */

/* Send the next request with `mid` as its MessageId and do NOT advance the
 * connection's counter. */
static inline void
smb2c_pin_msg_id(
    struct smb2_conn *c,
    uint64_t          mid)
{
    c->pin_msg_id = mid;
    c->pin_armed  = 1;
} /* smb2c_pin_msg_id */

/* OR `flags` into the next request's header Flags (SMB2_FLAGS_REPLAY_OPERATION,
 * SMB2_FLAGS_DFS_OPERATIONS, ...). */
static inline void
smb2c_set_next_flags(
    struct smb2_conn *c,
    uint32_t          flags)
{
    c->next_flags       = flags;
    c->next_flags_armed = 1;
} /* smb2c_set_next_flags */

/* Send the next request with a LOGOFF of its session compounded behind it,
 * as a second, unrelated element of the same message. */
static inline void
smb2c_set_next_logoff(struct smb2_conn *c)
{
    c->compound_armed = SMB2C_COMPOUND_LOGOFF_BEHIND;
} /* smb2c_set_next_logoff */

/* Send the next request compounded behind a LOGOFF of its session: the LOGOFF
 * is the first element of the message, the request its unrelated second. */
static inline void
smb2c_set_next_logoff_ahead(struct smb2_conn *c)
{
    c->compound_armed = SMB2C_COMPOUND_LOGOFF_AHEAD;
} /* smb2c_set_next_logoff_ahead */

/* Send the next request with a SESSION_SETUP for its session compounded
* behind it, as a second, unrelated element: a re-authentication that cannot
* succeed, since its security buffer holds no token of any mechanism. */
static inline void
smb2c_set_next_bad_setup(struct smb2_conn *c)
{
    c->compound_armed = SMB2C_COMPOUND_BAD_SETUP_BEHIND;
} /* smb2c_set_next_bad_setup */

/* Send the next request compounded behind such a SESSION_SETUP for its
 * session: the re-authentication is the first element of the message, the
 * request its unrelated second. */
static inline void
smb2c_set_next_bad_setup_ahead(struct smb2_conn *c)
{
    c->compound_armed = SMB2C_COMPOUND_BAD_SETUP_AHEAD;
} /* smb2c_set_next_bad_setup_ahead */

/* Send the next request with a request of the caller's making compounded
 * behind it, as a second, unrelated element: `command` with the `len`-byte
 * body `body`, on the request's session and tree. */
static inline void
smb2c_set_next_behind(
    struct smb2_conn *c,
    uint16_t          command,
    const uint8_t    *body,
    int               len)
{
    if (len < 0 || len > (int) sizeof(c->behind_body)) {
        fprintf(stderr, "smb2c_set_next_behind: a %d-byte body does not fit\n",
                len);
        abort();
    }
    c->behind_command = command;
    memcpy(c->behind_body, body, len);
    c->behind_len     = len;
    c->behind_as      = 0;
    c->compound_armed = SMB2C_COMPOUND_BEHIND;
} /* smb2c_set_next_behind */

/* After smb2c_set_next_behind: send that element on another session of the
 * connection, `session_id` on tree `tree_id`, signed with `key`. */
static inline void
smb2c_set_next_behind_as(
    struct smb2_conn *c,
    uint64_t          session_id,
    uint32_t          tree_id,
    const uint8_t     key[16])
{
    c->behind_session_id = session_id;
    c->behind_tree_id    = tree_id;
    memcpy(c->behind_key, key, sizeof(c->behind_key));
    c->behind_as = 1;
} /* smb2c_set_next_behind_as */

/* Stamp the next request's ChannelSequence (MS-SMB2 3.3.5.2.10). */
static inline void
smb2c_set_next_channel_sequence(
    struct smb2_conn *c,
    uint16_t          cs)
{
    c->next_cs       = cs;
    c->next_cs_armed = 1;
} /* smb2c_set_next_channel_sequence */

/* Disarm every pending one-shot without sending. */
static inline void
smb2c_clear_next(struct smb2_conn *c)
{
    c->next_flags       = 0;
    c->next_flags_armed = 0;
    c->next_cs          = 0;
    c->next_cs_armed    = 0;
    c->pin_armed        = 0;
} /* smb2c_clear_next */

static inline uint64_t
smb2c_now_ms(void)
{
    struct timespec ts;

    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t) ts.tv_sec * 1000u + (uint64_t) (ts.tv_nsec / 1000000);
} /* smb2c_now_ms */

/* ---- hang guard ---------------------------------------------------------
 *
 * No VERDICT in this harness is decided by elapsed wall-clock time.  Every
 * assertion is settled by an EVENT: a reply arriving, a break notification
 * arriving, or an echo barrier (below) completing.  What the ceiling here buys
 * is the opposite of a timing dependence -- when the server genuinely wedges,
 * the harness must fail loudly and name the wait it wedged on rather than
 * spin until ctest kills it and reports nothing.
 *
 * It is set far above any healthy wait (a healthy wait is microseconds, and
 * every one of them exits on its event) precisely so that a loaded machine can
 * never turn it into a verdict, and just under chimera's own oplock-break
 * deadline (CHIMERA_VFS_STATE_DEFAULT_BREAK_DEADLINE_MS = 30 s, armed by
 * smb_proc_create.c on a parked CREATE) so the harness's diagnostic fires
 * before the server starts force-revoking parked opens and rewriting the state
 * the diagnostic is meant to describe. */
#define SMB2C_HANG_MS 20000

/* The connection went away while we were waiting on it.  Which of the two
 * reasons it was decides whether this is a server finding or a harness bug, so
 * say which. */
static inline void
smb2c_dead(struct smb2_conn *c)
{
    if (c->closed_by_client) {
        fprintf(stderr,
                "smb2 harness: waiting for a reply on conn %d, which THIS side\n"
                "closed with smb2_conn_disconnect().  Use the connection\n"
                "returned by smb2_conn_reopen() instead.%s%s\n",
                c->conn_index,
                smb2c_context_str ? "\n  while replaying: " : "",
                smb2c_context_str ? smb2c_context_str : "");
        smb2c_exit(4);
    }
    fprintf(stderr, "SMB server dropped the connection%s%s\n",
            smb2c_context_str ? "\n  while replaying: " : "",
            smb2c_context_str ? smb2c_context_str : "");
    smb2c_exit(3);
} /* smb2c_dead */

static inline void
smb2c_hang(
    struct smb2_conn *c,
    const char       *what)
{
    fprintf(stderr,
            "smb2 harness: WEDGED waiting for %s on conn %d after %d ms "
            "(%d interim(s) seen, %d break(s) queued, reply_ready=%d).\n"
            "The request is parked on an event nobody is driving -- a server\n"
            "deferral that never resumed, or a harness step that forgot to\n"
            "acknowledge a break.\n",
            what, c->conn_index, SMB2C_HANG_MS, c->ninterim, c->nbrk,
            c->reply_ready);
    if (smb2c_context_str) {
        fprintf(stderr, "  while replaying: %s\n", smb2c_context_str);
    }
    smb2c_exit(4);
} /* smb2c_hang */

/* Pump the shared loop until `c`'s reply lands.  A reply that never arrives is
 * a wedge, not an outcome: abort with a diagnostic naming `what`. */
static inline void
smb2c_pump_for_reply(
    struct smb2_conn *c,
    const char       *what)
{
    uint64_t deadline = smb2c_now_ms() + SMB2C_HANG_MS;

    while (!c->reply_ready) {
        smb2_pump(c->env);
        if (c->disconnected) {
            smb2c_dead(c);
        }
        if (smb2c_now_ms() >= deadline) {
            smb2c_hang(c, what);
        }
    }
} /* smb2c_pump_for_reply */

/* Pump until a final non-barrier reply beyond `mark` (a previously sampled
 * c->nreply_app) lands.  Unlike smb2c_pump_for_reply this tolerates
 * c->reply_ready already being set by an unrelated reply -- notably an ECHO
 * barrier's own -- so it is the right wait for "the request I parked earlier
 * now completes".
 *
 * Returns 1 when it arrives.  On the hang ceiling it returns 0 after printing
 * a diagnostic, so the CALLER's assertion is what fails: a wedged deferral
 * reports as a named probe failure, never as an opaque ctest timeout. */
static inline int
smb2c_pump_for_nreply(
    struct smb2_conn *c,
    int               mark,
    const char       *what)
{
    uint64_t deadline = smb2c_now_ms() + SMB2C_HANG_MS;

    while (c->nreply_app <= mark) {
        smb2_pump(c->env);
        if (c->disconnected) {
            smb2c_dead(c);
        }
        if (smb2c_now_ms() >= deadline) {
            fprintf(stderr,
                    "smb2 harness: WEDGED waiting for %s on conn %d after "
                    "%d ms (%d interim(s) seen, %d break(s) queued)%s%s\n",
                    what, c->conn_index, SMB2C_HANG_MS, c->ninterim, c->nbrk,
                    smb2c_context_str ? "\n  while replaying: " : "",
                    smb2c_context_str ? smb2c_context_str : "");
            return 0;
        }
    }
    return 1;
} /* smb2c_pump_for_nreply */

/* Pump until THIS connection's reply lands.  Only safe when the reply does
 * not depend on another connection acting first (setup + quiescent ops);
 * break scenarios drive the loop explicitly instead. */
static inline uint32_t
smb2c_wait(struct smb2_conn *c)
{
    smb2c_pump_for_reply(c, "a request reply");
    return g32(c->rbuf + 4, 8);   /* reply header Status */
} /* smb2c_wait */

/* Pump until *done is set or the connection ends.  The server owes one or the
 * other, so a connect or SMB Direct negotiate it neither completes nor refuses
 * is a wedge, reported by name rather than left to ctest's timeout. */
static inline void
smb2c_direct_wait(
    struct smb2_conn *c,
    const int        *done,
    const char       *what)
{
    uint64_t deadline = smb2c_now_ms() + SMB2C_HANG_MS;

    while (!*done && !c->disconnected) {
        smb2_pump(c->env);
        if (smb2c_now_ms() >= deadline) {
            fprintf(stderr, "smb2 harness: WEDGED waiting for %s on SMB Direct "
                    "conn %d after %d ms: the server neither completed it nor "
                    "closed the connection\n", what, c->conn_index, SMB2C_HANG_MS);
            smb2c_exit(4);
        }
    }
} /* smb2c_direct_wait */

/* Spend one send credit on the data-transfer message about to go out, first
 * waiting for the server to grant one if this side holds none (MS-SMBD
 * 3.1.5.1).  Every message this side sends grants credits itself, so it may
 * spend its last one.  With no credit this side can send nothing at all, not
 * even a keepalive, so only the server can end the wait: a grant that does not
 * come is a wedge, reported with how many messages had gone out. */
static inline void
smb2c_direct_take_credit(struct smb2_conn *c)
{
    uint64_t deadline;

    if (c->direct_send_credits == 0) {
        if (c->direct_tx_held) {
            fprintf(stderr, "smb2 harness: a message was sent on SMB Direct "
                    "conn %d from inside the wait for a send credit\n",
                    c->conn_index);
            smb2c_exit(1);
        }
        c->direct_tx_held = 1;
        deadline          = smb2c_now_ms() + SMB2C_HANG_MS;

        while (c->direct_send_credits == 0 && !c->disconnected) {
            smb2_pump(c->env);
            if (smb2c_now_ms() >= deadline) {
                fprintf(stderr, "smb2 harness: WEDGED waiting for an SMB "
                        "Direct send credit on conn %d after %d ms: %" PRIu64
                        " messages sent since the negotiate, every credit the "
                        "server granted is spent, and it has sent nothing "
                        "that grants more\n",
                        c->conn_index, SMB2C_HANG_MS, c->direct_tx_nmsg);
                smb2c_exit(4);
            }
        }
        c->direct_tx_held = 0;

        if (c->disconnected) {
            smb2c_dead(c);
        }
    }

    c->direct_send_credits--;
    c->direct_tx_nmsg++;
} /* smb2c_direct_take_credit */

/* Open a fresh SMB Direct connection to the in-process server, which needs an
 * env started with opts.smb_direct, and run the SMB Direct negotiate (MS-SMBD
 * 2.2.1) offering `max_receive_size` as this side's MaxReceiveSize -- the
 * largest message the server may send, so it sets how the server fragments
 * its replies.
 *
 * Returns once the negotiate succeeded (direct_negotiated) or the connection
 * ended (disconnected: the server hung up, or answered with a failure status
 * or a PreferredSendSize above max_receive_size and this side closed);
 * refusing a malformed negotiate is behavior a probe
 * may want to assert, so the latter is reported, never fatal.  The
 * connection is registered with the env either way, which frees it at stop.
 * The SMB2 handshake is the caller's, exactly as after smb2_conn_open.
 *
 * Encryption and compression are refused: both rewrite the message after it
 * is built, and neither is implemented over SMB Direct on either side. */
static inline struct smb2_conn *
smb2_conn_open_direct(
    struct smb2_env *env,
    uint32_t         max_receive_size)
{
    struct smb2_conn     *c;
    struct evpl_endpoint *ep;
    struct evpl_iovec     iov;
    uint8_t              *req;

    if (env->wire && (env->wire->encrypt || env->wire->compress)) {
        fprintf(stderr, "smb2 harness: wire profile '%s' needs encryption or "
                "compression, which SMB Direct does not carry\n",
                env->wire->name);
        smb2c_exit(1);
    }

    c                     = smb2c_conn_alloc(env);
    c->direct             = 1;
    c->dbuf               = malloc(SMB2C_BUFSZ);
    c->direct_my_max_recv = max_receive_size;

    ep = chimera_tcp_flavor_endpoint_create(CHIMERA_TCP_FLAVOR_INPROC,
                                            "127.0.0.1", SMB2C_DIRECT_PORT);

    c->bind = evpl_connect(env->evpl, EVPL_DATAGRAM_INPROC, NULL, ep,
                           smb2c_notify, NULL, c);
    if (!c->bind) {
        fprintf(stderr, "failed to connect to in-process SMB Direct server\n");
        smb2c_exit(1);
    }
    env->conns[env->nconns++] = c;

    smb2c_direct_wait(c, &c->connected, "the SMB Direct connect");
    if (c->disconnected) {
        return c;
    }

    /* SMB Direct negotiate request (MS-SMBD 2.2.1), one 20-byte message. */
    evpl_iovec_alloc(env->evpl, 20, 8, 1, 0, &iov);
    req = evpl_iovec_data(&iov);
    p16(req, 0, 0x0100);              /* MinVersion */
    p16(req, 2, 0x0100);              /* MaxVersion */
    p16(req, 4, 0);                   /* Reserved */
    p16(req, 6, env->direct_negotiate_credits ? env->direct_negotiate_credits : 255); /* CreditsRequested */
    p32(req, 8, 1364);                /* PreferredSendSize */
    p32(req, 12, max_receive_size);   /* MaxReceiveSize */
    p32(req, 16, 1048576);            /* MaxFragmentedSize */
    evpl_iovec_set_length(&iov, 20);
    evpl_sendv(env->evpl, c->bind, &iov, 1, 20, EVPL_SEND_FLAG_TAKE_REF);

    smb2c_direct_wait(c, &c->direct_negotiated, "the SMB Direct negotiate response");
    return c;
} /* smb2_conn_open_direct */

/* ---- causal settle barrier ----------------------------------------------
 *
 * The hard question in this harness is "has the server finished reacting to
 * what I just did?", and its hard sub-case is "prove that NOTHING more is
 * coming" -- proving a negative.  Sleeping for N milliseconds answers neither:
 * it makes the verdict a function of machine load, which is the thing a test
 * must never be.
 *
 * SMB2 ECHO answers both, causally.  chimera completes an ECHO synchronously
 * on the connection's own server thread (smb_proc_echo.c: chimera_smb_echo ->
 * chimera_smb_complete_request, no VFS call, no deferral) and queues the reply
 * on the SAME evpl bind that thread uses for deferred completions and for the
 * oplock/lease break notifications it flushes from its doorbell.  So an ECHO
 * reply is proof that that thread ran complete event-loop passes after the
 * barrier was posted -- and it is proof no matter how long those passes took.
 *
 * TWO round trips, not one.  A break destined for this connection is queued by
 * whichever thread ran the conflicting operation, which then rings this
 * thread's doorbell (smb.c: lease_resume_doorbell / the lease-break flush).
 * That doorbell is pending before the barrier's first ECHO is even parsed, but
 * evpl does not promise to service doorbells ahead of socket reads within one
 * pass, so a single round trip could in principle overtake it.  It cannot
 * overtake two: whatever was pending when the barrier started has been
 * serviced by the end of the first pass, and the second round trip cannot
 * complete until a pass after that one has finished.  The second round trip is
 * load-bearing even inside smb2_quiesce()'s fixpoint loop, and for a reason
 * that is easy to miss: with one round the CLIENT stops pumping the instant
 * the echo reply lands, so a notification the server sent later in that same
 * server-side pass is still in flight when the quiesce loop reads its event
 * count, sees no change, and declares the system quiet.
 *
 * One barrier on one connection settles ONE thread against work that was
 * already queued for it.  It does NOT settle a CHAIN -- B's CREATE has to run
 * on B's thread before A's thread has anything to flush -- so a barrier is the
 * primitive, and smb2_quiesce() below is what callers should reach for.
 *
 * Returns the number of OTHER final replies that landed while the barrier was
 * outstanding -- i.e. how many previously-parked requests on this connection
 * completed.  Break notifications are unsolicited and keep accumulating in
 * c->brk as usual, so "has the break been delivered yet?" is answered by
 * reading smb2_conn_nbreaks() after the barrier returns.
 *
 * Costs one SMB2 round trip per round; it replaces multi-second sleeps. */
#define SMB2C_BARRIER_ROUNDS 2

static inline int
smb2_echo_barrier(struct smb2_conn *c)
{
    int others = 0;

    for (int round = 0; round < SMB2C_BARRIER_ROUNDS; round++) {
        uint64_t mid      = c->msg_id;
        int      napp0    = c->nreply_app;
        uint64_t deadline = smb2c_now_ms() + SMB2C_HANG_MS;
        int      b        = smb2c_begin(c, SMB2_ECHO, 0);
        uint8_t *body     = c->sbuf + b;

        p16(body, 0, 4);      /* StructureSize */
        p16(body, 2, 0);      /* Reserved */
        smb2c_send(c, 4);

        while (!(c->reply_ready && c->reply_mid == mid)) {
            smb2_pump(c->env);
            if (c->disconnected) {
                smb2c_dead(c);
            }
            if (smb2c_now_ms() >= deadline) {
                smb2c_hang(c, "an ECHO barrier round trip");
            }
        }
        /* Everything that arrived in this window other than the barrier's own
         * ECHO reply was a parked request completing. */
        others += c->nreply_app - napp0;
    }
    return others;
} /* smb2_echo_barrier */

/* Barrier EVERY connection of the env: one pass over all of them. */
static inline int
smb2_settle(struct smb2_env *env)
{
    int others = 0;

    for (int i = 0; i < env->nconns; i++) {
        struct smb2_conn *c = env->conns[i];

        if (c && c->connected && !c->disconnected && c->session_id) {
            others += smb2_echo_barrier(c);
        }
    }
    return others;
} /* smb2_settle */

/* Everything the harness can observe the server doing, summed over all
 * connections: break notifications delivered, async interims sent, and final
 * replies other than the barrier's own echoes. */
static inline int
smb2_event_count(struct smb2_env *env)
{
    int n = 0;

    for (int i = 0; i < env->nconns; i++) {
        struct smb2_conn *c = env->conns[i];

        if (c) {
            n += c->nbrk + c->ninterim + c->nreply_app + c->nntf +
                c->nntf_lost;
        }
    }
    return n;
} /* smb2_event_count */

/* Drive the server to QUIESCENCE: settle every connection repeatedly until a
 * whole pass produces no new observable event, then stop.
 *
 * This, not a single barrier, is what "the server has finished reacting to
 * what I just did" means, because reacting is a CHAIN across threads.  A
 * conflicting CREATE on B's thread has to run before it queues a break for A
 * and rings A's doorbell; only then does a barrier on A have anything to
 * flush.  Settling A first proves nothing -- and settling A then B exactly
 * once is a race, which is how a fixed two-barrier version of this failed
 * about 1 run in 20 under `ctest --repeat until-fail:20`, reporting
 * `A breaks pending=0` for a break that had simply not been handed off yet.
 *
 * The stopping rule is a fixpoint, not a duration: each pass advances every
 * server thread by at least one complete event-loop iteration, so a reaction
 * chain of depth d is exhausted in d passes and the (d+1)th pass observes
 * nothing new.  A quiet system therefore costs exactly ONE pass.  Nothing here
 * consults the clock except the per-round-trip wedge guard.
 *
 * The pass cap is a wedge guard, not a tuning knob: reaction chains in this
 * server are a handful of hops (break -> ack -> resume -> re-arbitrate), so
 * hitting 64 means something is generating events forever, which is a finding
 * rather than a wait to be extended.
 *
 * Returns the number of parked requests that completed while quiescing. */
#define SMB2C_QUIESCE_MAX_PASSES 64

static inline int
smb2_quiesce(struct smb2_env *env)
{
    int completed = 0;

    for (int pass = 0; pass < SMB2C_QUIESCE_MAX_PASSES; pass++) {
        int before = smb2_event_count(env);

        completed += smb2_settle(env);
        if (smb2_event_count(env) == before) {
            return completed;
        }
    }
    fprintf(stderr,
            "smb2 harness: the server never went quiet -- %d settle passes "
            "each produced new events%s%s\n", SMB2C_QUIESCE_MAX_PASSES,
            smb2c_context_str ? "\n  while replaying: " : "",
            smb2c_context_str ? smb2c_context_str : "");
    smb2c_exit(4);
} /* smb2_quiesce */

static inline uint32_t
smb2c_xfer(
    struct smb2_conn *c,
    int               body_len)
{
    smb2c_send(c, body_len);
    return smb2c_wait(c);
} /* smb2c_xfer */

/* Post a CHANGE_NOTIFY (MS-SMB2 2.2.35).  POSTED, not called: whether the
 * request answers immediately or parks behind an interim is the outcome under
 * test, so the caller settles the server and looks, rather than blocking on a
 * reply that may never come. */
static inline void
smb2c_post_change_notify(
    struct smb2_conn *c,
    const uint8_t     fid[16],
    uint16_t          flags,
    uint32_t          output_buffer_length,
    uint32_t          completion_filter)
{
    int      b    = smb2c_begin(c, SMB2_CHANGE_NOTIFY, 0);
    uint8_t *body = c->sbuf + b;

    p16(body, 0, SMB2_CHANGE_NOTIFY_REQ_SIZE);
    p16(body, 2, flags);
    p32(body, 4, output_buffer_length);
    memcpy(body + 8, fid, 16);
    p32(body, 24, completion_filter);
    p32(body, 28, 0);                 /* Reserved */
    smb2c_send(c, SMB2_CHANGE_NOTIFY_REQ_SIZE);
} /* smb2c_post_change_notify */

/* CANCEL the async request identified by `async_id` (MS-SMB2 2.2.30 / 3.2.4.24).
 *
 * CANCEL is never answered (3.3.5.17), so this posts and returns; what it
 * produces is STATUS_CANCELLED on the request it hit, which arrives on the
 * notify queue like any other completion.  The ASYNC flag is what selects
 * AsyncId addressing, and on an async header the AsyncId occupies the eight
 * bytes the sync header spends on Reserved + TreeId (2.2.1.2) -- so it is
 * written AFTER smb2c_begin has laid down the TreeId it replaces. */
static inline void
smb2c_post_cancel_async(
    struct smb2_conn *c,
    uint64_t          async_id)
{
    int      b    = smb2c_begin(c, SMB2_CANCEL, SMB2_FLAGS_ASYNC_COMMAND);
    uint8_t *h    = c->sbuf + 4;
    uint8_t *body = c->sbuf + b;

    p64(h, 32, async_id);
    p16(body, 0, 4);                  /* StructureSize */
    p16(body, 2, 0);                  /* Reserved */
    smb2c_send(c, 4);
} /* smb2c_post_cancel_async */

/* ---- NEGOTIATE ---------------------------------------------------------- */

/* Append one negotiate context (MS-SMB2 2.2.3.1) at `n` within `cx`, returning
 * the offset just past its data.  Contexts are 8-byte aligned relative to the
 * start of the list, so the CALLER aligns before each one but must not pad
 * after the last: the message ends at the final context's data, which is the
 * canonical form the preauth hash is computed over. */
static inline int
smb2c_neg_ctx(
    uint8_t       *cx,
    int            n,
    uint16_t       type,
    const uint8_t *data,
    int            data_len)
{
    p16(cx, n, type);
    p16(cx, n + 2, (uint16_t) data_len);
    p32(cx, n + 4, 0);                /* Reserved */
    memcpy(cx + n + 8, data, data_len);
    return n + 8 + data_len;
} /* smb2c_neg_ctx */

static inline uint32_t
smb2_negotiate(struct smb2_conn *c)
{
    int                             b       = smb2c_begin(c, SMB2_NEGOTIATE, 0);
    uint8_t                        *body    = c->sbuf + b;
    const struct smb2_wire_profile *w       = c->wire;
    int                             want311 = (w && w->max_dialect == 0x0311);
    uint16_t                        dialects[4];
    int                             nd = 0, blen, i;
    uint32_t                        st;

    /* Offer 2.1 + 3.0 by default: 3.0 unlocks lease v2 (epochs) needed for the
     * cascade test, and stops short of 3.1.1's mandatory negotiate contexts.
     * A profile's max_dialect is a CEILING on that offer: 2.1 alone pins the
     * pre-3.x signing algorithm, 3.0.2 adds itself, and 3.1.1 offers the full
     * ladder and sends the negotiate contexts. */
    dialects[nd++] = SMB2_DIALECT_0210;
    if (!w || w->max_dialect != SMB2_DIALECT_0210) {
        dialects[nd++] = SMB2_DIALECT_0300;
    }
    if (w && w->max_dialect == SMB2_DIALECT_0302) {
        dialects[nd++] = SMB2_DIALECT_0302;
    }
    if (want311) {
        dialects[nd++] = SMB2_DIALECT_0302;
        dialects[nd++] = SMB2_DIALECT_0311;
    }

    p16(body, 0, 36);                 /* StructureSize */
    p16(body, 2, (uint16_t) nd);      /* DialectCount */
    p16(body, 4, 1);                  /* SecurityMode = SIGNING_ENABLED */
    /* SMB 3.0/3.0.2 gate encryption on the client having advertised the
     * capability -- the server echoes SMB2_GLOBAL_CAP_ENCRYPTION only if the
     * request carried it (MS-SMB2 3.3.5.4), and without it an encrypted
     * request on a 3.0 connection is simply unexpected.  3.1.1 negotiates the
     * cipher through a context instead, but advertising here is harmless and
     * is what a real client does. */
    if (w && w->encrypt) {
        p32(body, 8, SMB2_GLOBAL_CAP_ENCRYPTION);
    }
    /* ClientGuid: DISTINCT per connection.  The server derives the lease owner
     * key from it (chimera_smb_lease_client_key, FNV-1a over the guid), so a
     * shared guid would make every connection ONE client -- silently coalescing
     * same-lease-key opens across what the model treats as separate clients,
     * and masking cross-client arbitration.  One guid per conn keeps the
     * harness's connections distinct clients, which is what the model means by
     * distinct sessions.  A probe that needs two connections of ONE client sets
     * c->guid_tag to the peer's before the handshake. */
    memset(body + 12, 0x11, 16);      /* ClientGuid */
    body[12] = (uint8_t) (0x40 + c->guid_tag);
    for (i = 0; i < nd; i++) {
        p16(body, 36 + 2 * i, dialects[i]);
    }
    blen = 36 + 2 * nd;

    if (want311) {
        int      abs_off = SMB2_HDR_SIZE + blen;
        int      pad     = (8 - (abs_off & 7)) & 7;
        uint8_t *cx      = body + blen + pad;
        uint8_t  data[64];
        int      n = 0, count = 0;

        memset(body + blen, 0, pad);

        /* PREAUTH_INTEGRITY_CAPABILITIES: SHA-512 with a 32-byte salt.  The
         * salt is never hashed by either side -- only the message bytes are --
         * so a fixed value keeps the handshake reproducible. */
        p16(data, 0, 1);                        /* HashAlgorithmCount */
        p16(data, 2, 32);                       /* SaltLength */
        p16(data, 4, SMB2W_PREAUTH_SHA_512);
        memset(data + 6, 0xA5, 32);
        n = smb2c_neg_ctx(cx, n, SMB2W_CTX_PREAUTH, data, 38);
        count++;

        n = (n + 7) & ~7;
        if (w->ncipher > 0) {
            int k;

            p16(data, 0, (uint16_t) w->ncipher);    /* CipherCount */
            for (k = 0; k < w->ncipher; k++) {
                p16(data, 2 + 2 * k, w->ciphers[k]);
            }
            n = smb2c_neg_ctx(cx, n, SMB2W_CTX_ENCRYPTION, data,
                              (uint16_t) (2 + 2 * w->ncipher));
        } else {
            p16(data, 0, 1);                    /* CipherCount */
            p16(data, 2, w->cipher ? w->cipher : SMB2W_CIPHER_AES128_GCM);
            n = smb2c_neg_ctx(cx, n, SMB2W_CTX_ENCRYPTION, data, 4);
        }
        count++;

        n = (n + 7) & ~7;
        p16(data, 0, 1);                        /* SigningAlgorithmCount */
        p16(data, 2, w->signing_alg);
        n = smb2c_neg_ctx(cx, n, SMB2W_CTX_SIGNING, data, 4);
        count++;

        /* SMB2_COMPRESSION_CAPABILITIES (MS-SMB2 2.2.3.1.3):
         *   CompressionAlgorithmCount (2), Padding (2), Flags (4),
         *   CompressionAlgorithms[count] (2 each).
         * Offered only on request: a server with compression enabled will
         * compress replies to any connection that advertises a shared
         * algorithm, and the unprotected batches want the plaintext wire. */
        if (w->compress && w->compress_alg) {
            int nalg = 0;

            n = (n + 7) & ~7;
            p16(data, 2, 0);                    /* Padding */
            p32(data, 4, w->compress_chained ? SMB2_COMPRESSION_FLAG_CHAINED
                : SMB2_COMPRESSION_FLAG_NONE);
            p16(data, 8 + 2 * nalg, w->compress_alg);
            nalg++;
            if (w->compress_chained) {
                /* Pattern_V1 is only ever a chained payload algorithm, so it
                 * is offered only alongside the CHAINED flag. */
                p16(data, 8 + 2 * nalg, SMB2_COMPRESSION_PATTERN_V1);
                nalg++;
            }
            p16(data, 0, (uint16_t) nalg);      /* CompressionAlgorithmCount */
            n = smb2c_neg_ctx(cx, n, SMB2W_CTX_COMPRESSION, data,
                              8 + 2 * nalg);
            count++;
        }

        p32(body, 28, (uint32_t) (abs_off + pad));  /* NegotiateContextOffset */
        p16(body, 32, (uint16_t) count);        /* NegotiateContextCount */
        blen += pad + n;
    }

    st = smb2c_xfer(c, blen);
    if (st == ST_SUCCESS) {
        const uint8_t *rb = c->rbuf + 4 + SMB2_HDR_SIZE;

        c->dialect        = g16(rb, 4);             /* DialectRevision */
        c->server_caps    = g32(rb, 24);            /* Capabilities */
        c->encryption_ctx = 0;

        /* Defaults for a dialect that carries no algorithm contexts: 2.x signs
         * with HMAC-SHA256, 3.0/3.0.2 with AES-CMAC (both implied by the
         * dialect alone), and 3.x encryption before 3.1.1 is AES-128-CCM. */
        c->signing_alg = SMB2W_SIGN_HMAC_SHA256;
        c->cipher      = SMB2W_CIPHER_AES128_CCM;

        if (c->dialect == 0x0311) {
            uint16_t ncx  = g16(rb, 6);
            uint32_t coff = g32(rb, 60);
            /* NegotiateContextOffset is absolute from the SMB2 header; `rb`
             * already points past it, so rebase onto the body. */
            int      pos = (int) coff - SMB2_HDR_SIZE;

            /* The server echoes back exactly one algorithm per context; read
             * them rather than assuming our own preference was honoured. */
            for (i = 0; i < ncx && pos + 8 <= c->rlen - 4 - SMB2_HDR_SIZE; i++) {
                const uint8_t *ctx  = rb + pos;
                uint16_t       type = g16(ctx, 0);
                uint16_t       dlen = g16(ctx, 2);

                if (type == SMB2W_CTX_ENCRYPTION && dlen >= 4) {
                    c->cipher         = g16(ctx, 10);
                    c->encryption_ctx = 1;
                } else if (type == SMB2W_CTX_SIGNING && dlen >= 4) {
                    c->signing_alg = g16(ctx, 10);
                } else if (type == SMB2W_CTX_COMPRESSION && dlen >= 8) {
                    /* The echo carries the count/padding/flags header, then
                     * the algorithms the server accepted.  Take the first as
                     * the selection; a count of zero means it declined, and
                     * compress_on stays off so the unwrap below never runs. */
                    if (g16(ctx, 8) >= 1 && dlen >= 10) {
                        c->compress_alg = g16(ctx, 16);
                        c->compress_on  = c->compress_alg != SMB2_COMPRESSION_NONE;
                    }
                }
                pos = (pos + 8 + dlen + 7) & ~7;
            }
        }
    }
    return st;
} /* smb2_negotiate */

/* ---- SESSION_SETUP (anonymous NTLM -> NULL session) --------------------- */

static inline int
ntlm_type1(uint8_t *o)
{
    memcpy(o, "NTLMSSP\0", 8);
    p32(o, 8, 1);                     /* MessageType = NEGOTIATE */
    p32(o, 12, NTLMSSP_NEGOTIATE_UNICODE | NTLMSSP_NEGOTIATE_NTLM |
        NTLMSSP_REQUEST_TARGET);
    return 32;
} /* ntlm_type1 */

static inline int
ntlm_type3_anon(uint8_t *o)
{
    memset(o, 0, 88);
    memcpy(o, "NTLMSSP\0", 8);
    p32(o, 8, 3);                     /* MessageType = AUTHENTICATE */
    p32(o, 16, 88);                   /* LmChallengeResponse BufferOffset */
    p32(o, 24, 88);                   /* NtChallengeResponse BufferOffset */
    p32(o, 32, 88);                   /* DomainName BufferOffset */
    p32(o, 40, 88);                   /* UserName BufferOffset */
    p32(o, 48, 88);                   /* Workstation BufferOffset */
    p32(o, 56, 88);                   /* EncryptedRandomSessionKey Offset */
    p32(o, 60, NTLMSSP_NEGOTIATE_ANONYMOUS | NTLMSSP_NEGOTIATE_UNICODE);
    return 88;
} /* ntlm_type3_anon */

/* One SESSION_SETUP round trip.  `preauth_out`, when given, receives the
 * preauth-integrity hash as it stands with this leg's REQUEST folded in but
 * not its response -- the value SMB 3.1.1 binds the session keys to, and the
 * reason send and wait are split here rather than going through smb2c_xfer. */
static inline uint32_t
smb2c_session_setup_leg_capture(
    struct smb2_conn *c,
    const uint8_t    *blob,
    int               blob_len,
    uint8_t          *preauth_out)
{
    int      b       = smb2c_begin(c, SMB2_SESSION_SETUP, 0);
    uint8_t *body    = c->sbuf + b;
    int      sec_off = SMB2_HDR_SIZE + 24;

    p16(body, 0, 25);                 /* StructureSize */
    body[2] = c->ss_binding ? 0x01 : 0; /* Flags: SMB2_SESSION_FLAG_BINDING */
    body[3] = 1;                      /* SecurityMode = SIGNING_ENABLED */
    p16(body, 12, sec_off);           /* SecurityBufferOffset */
    p16(body, 14, (uint16_t) blob_len); /* SecurityBufferLength */
    p64(body, 16, c->prev_session_id);  /* PreviousSessionId */
    memcpy(body + 24, blob, blob_len);

    smb2c_send(c, 24 + blob_len);
    if (preauth_out) {
        memcpy(preauth_out, c->preauth, SMB2W_PREAUTH_HASH_SIZE);
    }
    return smb2c_wait(c);
} /* smb2c_session_setup_leg_capture */

static inline uint32_t
smb2c_session_setup_leg(
    struct smb2_conn *c,
    const uint8_t    *blob,
    int               blob_len)
{
    return smb2c_session_setup_leg_capture(c, blob, blob_len, NULL);
} /* smb2c_session_setup_leg */

/* Derive the session's protection keys and arm signing/encryption.
 *
 * Ordering matters and is the whole subtlety of the 3.1.1 case: the keys bind
 * to the preauth hash as it stands after the FINAL SESSION_SETUP *request* is
 * folded but before its response is -- so this runs between the two, from
 * inside the last leg, using the snapshot taken there. */
static inline void
smb2c_arm_protection(
    struct smb2_conn *c,
    const uint8_t    *preauth_at_auth)
{
    const struct smb2_wire_profile *w = c->wire;
    int                             tcon_only;

    if (!w) {
        return;
    }

    /* An authenticated 3.1.1 session signs its TREE_CONNECTs even when the
     * profile signs nothing else, so it needs the signing key regardless. */
    tcon_only = !w->sign && !w->encrypt && w->ntlmv2 && c->dialect == 0x0311;

    if (!w->sign && !w->encrypt && !tcon_only) {
        return;
    }

    smb2w_derive_signing_key(c->dialect, c->session_key, preauth_at_auth,
                             c->signing_key);

    if (w->encrypt) {
        smb2w_derive_encryption_keys(c->dialect, c->cipher, c->session_key,
                                     preauth_at_auth, c->send_key, c->recv_key,
                                     &c->enc_key_len);
    }

    /* An encrypted request is not additionally signed (MS-SMB2 3.1.4.3: the
     * AEAD tag is the integrity check), which is also what the server expects
     * -- it strips SMB2_FLAGS_SIGNED off anything it decrypted. */
    c->signing_on        = w->sign && !w->encrypt;
    c->encrypt_on        = w->encrypt;
    c->sign_tree_connect = tcon_only;
    c->nonce_counter     = 1;
} /* smb2c_arm_protection */

/* SESSION_SETUP as a NAMED account of `domain`, or, when `domain` is NULL,
 * of the profile's winbind domain (SMB2W_DOMAIN without one).  The probes
 * that care about identity (who owns what a CREATE just made) need more than
 * one logon against one server, so the credentials are a parameter rather
 * than the harness-wide pair. */
static inline uint32_t
smb2_session_setup_in(
    struct smb2_conn *c,
    const char       *domain,
    const char       *user,
    const char       *password)
{
    const struct smb2_wire_profile *w = c->wire;
    uint8_t                         blob[2048];
    uint8_t                         preauth_at_auth[SMB2W_PREAUTH_HASH_SIZE];
    int                             n;
    uint32_t                        st;

    /* Set again by smb2c_arm_protection if this logon arms it.  A logon that
     * does not (an anonymous one, or one whose profile signs nothing) must not
     * inherit it from the session set up before it on this connection. */
    c->sign_tree_connect = 0;

    n  = w ? smb2w_ntlm_negotiate(blob, !w->ntlmv2, !w->no_key_exch) : ntlm_type1(blob);
    st = smb2c_session_setup_leg(c, blob, n);
    if (st != ST_MORE_PROCESSING_REQUIRED) {
        return st;
    }
    c->session_id = g64(c->rbuf + 4, 40);

    if (!w || !w->ntlmv2) {
        n = ntlm_type3_anon(blob);
        return smb2c_session_setup_leg(c, blob, n);
    }

    /* Real NTLMv2: answer the server's CHALLENGE and keep the session key the
     * exchange yields.  The security buffer sits at SecurityBufferOffset /
     * Length in the SESSION_SETUP response body. */
    {
        const uint8_t *rbody = c->rbuf + 4 + SMB2_HDR_SIZE;
        uint16_t       soff  = g16(rbody, 4);
        uint16_t       slen  = g16(rbody, 6);
        const uint8_t *chal  = c->rbuf + 4 + soff;

        if (!domain) {
            domain = w->winbind_domain ? w->winbind_domain : SMB2W_DOMAIN;
        }
        n = smb2w_ntlm_auth_ntlmv2(chal, slen, user, password, domain,
                                   !w->no_key_exch, blob, c->session_key);
    }

    /* The final leg's request is folded into the preauth hash by smb2c_send,
     * and the session keys bind to the hash at exactly that point -- after the
     * request, before the response.  smb2c_session_setup_leg_capture hands
     * back that intermediate value. */
    st = smb2c_session_setup_leg_capture(c, blob, n, preauth_at_auth);
    if (st == ST_SUCCESS) {
        c->session_flags = g16(c->rbuf + 4 + SMB2_HDR_SIZE, 2);  /* SessionFlags */
        smb2c_arm_protection(c, preauth_at_auth);
    }
    return st;
} /* smb2_session_setup_in */

static inline uint32_t
smb2_session_setup_as(
    struct smb2_conn *c,
    const char       *user,
    const char       *password)
{
    return smb2_session_setup_in(c, NULL, user, password);
} /* smb2_session_setup_as */

static inline uint32_t
smb2_session_setup(struct smb2_conn *c)
{
    return smb2_session_setup_as(c, SMB2W_USER, SMB2W_PASSWORD);
} /* smb2_session_setup */

/* Bind `chan` to the session `primary` holds, as a second channel of it
 * (multichannel, MS-SMB2 3.3.5.5.3).  `chan` is a connection of the SAME
 * client -- open it with smb2_conn_reopen_raw(env, primary) -- already through
 * NEGOTIATE with primary's profile, and the session is one a real account
 * logged on with signing (a null session has no key to bind with).
 *
 * The bind is a SESSION_SETUP that names the session in its header, carries
 * SMB2_SESSION_FLAG_BINDING and is signed with the SESSION's signing key --
 * the one derived on the primary -- while the logon it carries yields this
 * channel's own session key, from which the channel's signing key is derived
 * exactly as a session's is.  On SUCCESS `chan` signs with that channel key
 * and shares primary's session and tree ids, so a FileId opened on either
 * connection can be used on the other.  Returns the final status.
 *
 * For a profile that signs only.  An encrypting profile would re-derive the
 * session's encryption keys from the channel's key here, and a connection
 * that checks reply signatures would check the final bind response with the
 * channel key where the server uses the session's. */
static inline uint32_t
smb2_session_bind_as(
    struct smb2_conn       *chan,
    const struct smb2_conn *primary,
    const char             *user,
    const char             *password)
{
    uint32_t st;

    chan->session_id = primary->session_id;
    memcpy(chan->signing_key, primary->signing_key, sizeof(chan->signing_key));
    chan->signing_on = 1;
    chan->ss_binding = 1;

    st = smb2_session_setup_as(chan, user, password);

    chan->ss_binding = 0;
    if (st == ST_SUCCESS) {
        chan->tree_id = primary->tree_id;
    } else {
        chan->signing_on = 0;
        chan->session_id = 0;
    }
    return st;
} /* smb2_session_bind_as */

/* The first leg of a channel bind (MS-SMB2 3.2.4.2.3): a SESSION_SETUP with
 * SMB2_SESSION_FLAG_BINDING set, whose header SessionId names the session to
 * bind to and whose token is an NTLM NEGOTIATE.  Signed with `signing_key`
 * when `sign` is set; the caller supplies the key because this connection has
 * no session of its own.  Returns the status.  The connection is left with
 * signing off and no reply signature is checked, since an error reply to a
 * bind need not be signed. */
static inline uint32_t
smb2c_session_setup_bind_leg(
    struct smb2_conn *c,
    uint64_t          target_session_id,
    const uint8_t     signing_key[16],
    int               sign)
{
    uint8_t  blob[64];
    uint8_t *body;
    int      b, n;

    c->session_id = target_session_id;
    b             = smb2c_begin(c, SMB2_SESSION_SETUP, 0);
    body          = c->sbuf + b;
    n             = ntlm_type1(blob);

    p16(body, 0, 25);                   /* StructureSize */
    body[2] = 0x01;                     /* Flags = SMB2_SESSION_FLAG_BINDING */
    body[3] = 1;                        /* SecurityMode = SIGNING_ENABLED */
    p16(body, 12, SMB2_HDR_SIZE + 24);  /* SecurityBufferOffset */
    p16(body, 14, (uint16_t) n);        /* SecurityBufferLength */
    memcpy(body + 24, blob, n);

    if (sign) {
        memcpy(c->signing_key, signing_key, 16);
        c->signing_on = 1;
    }
    smb2c_send(c, 24 + n);
    c->signing_on = 0;
    return smb2c_wait(c);
} /* smb2c_session_setup_bind_leg */

/* ---- TREE_CONNECT ------------------------------------------------------- */

static inline uint32_t
smb2_tree_connect(
    struct smb2_conn *c,
    const char       *unc)
{
    int      b          = smb2c_begin(c, SMB2_TREE_CONNECT, 0);
    uint8_t *body       = c->sbuf + b;
    int      path_off   = SMB2_HDR_SIZE + 8;
    int      plen       = utf16le(unc, body + 8);
    int      signing_on = c->signing_on;
    uint32_t st;

    p16(body, 0, 9);                  /* StructureSize */
    p16(body, 4, path_off);           /* PathOffset */
    p16(body, 6, plen);               /* PathLength */

    if (c->sign_tree_connect && !c->encrypt_on) {
        c->signing_on = 1;
    }
    st            = smb2c_xfer(c, 8 + plen);
    c->signing_on = signing_on;
    if (st == ST_SUCCESS) {
        c->tree_id = g32(c->rbuf + 4, 36);
    }
    return st;
} /* smb2_tree_connect */

/* ---- CREATE ------------------------------------------------------------- */

/* Parse the CREATE reply currently in c->rbuf into `out`. */
static inline void
smb2c_parse_create(
    struct smb2_conn       *c,
    struct smb2_create_out *out)
{
    uint32_t       st = g32(c->rbuf + 4, 8);

    memset(out, 0, sizeof(*out));
    out->status = st;
    if (st != ST_SUCCESS) {
        return;
    }

    const uint8_t *rb = c->rbuf + 4 + SMB2_HDR_SIZE;   /* reply body */
    out->oplock      = rb[2];
    out->action      = g32(rb, 4);
    out->change_time = g64(rb, 32);
    out->end_of_file = g64(rb, 48);
    memcpy(out->file_id, rb + 64, 16);

    /* RqLs response context (MS-SMB2 2.2.14.2.10): CreateContextsOffset is
     * from the SMB2 header start (reply body offsets 80/84). */
    uint32_t       cc_off = g32(rb, 80);
    uint32_t       cc_len = g32(rb, 84);
    if (cc_len == 0 || cc_off == 0) {
        return;
    }
    const uint8_t *p     = c->rbuf + 4 + cc_off;
    const uint8_t *limit = c->rbuf + 4 + cc_off + cc_len;
    for (;;) {
        if (p + 16 > limit) {
            break;
        }
        uint32_t next     = g32(p, 0);
        uint16_t name_off = g16(p, 4);
        uint16_t name_len = g16(p, 6);
        uint16_t data_off = g16(p, 10);
        uint32_t data_len = g32(p, 12);

        /* Record it verbatim FIRST, whatever it is.  An unexpected response
         * context is as much a finding as a missing one, and neither is
         * observable to a caller if the parser only recognizes known tags. */
        if (out->nctx < SMB2C_MAX_RSP_CTX) {
            struct smb2_rsp_ctx *rc = &out->ctx[out->nctx];
            uint32_t             n  = data_len;

            memset(rc, 0, sizeof(*rc));
            rc->name_len = name_len > 16 ? 16 : name_len;
            if (p + name_off + rc->name_len <= limit) {
                memcpy(rc->name, p + name_off, (size_t) rc->name_len);
            }
            rc->wire_len = data_len;
            if (n > SMB2C_MAX_RSP_CTX_DATA) {
                n = SMB2C_MAX_RSP_CTX_DATA;
            }
            if (p + data_off + n <= limit) {
                memcpy(rc->data, p + data_off, (size_t) n);
                rc->data_len = n;
            }
            out->nctx++;
        } else {
            out->ctx_overflow = 1;
        }

        if (name_len == 4 && memcmp(p + name_off, "RqLs", 4) == 0 &&
            data_len >= 32) {
            const uint8_t *d = p + data_off;
            out->has_lease   = 1;
            out->lease_state = g32(d, 16);
            out->lease_flags = g32(d, 20);
            if (data_len >= 52) {
                out->lease_epoch = g16(d, 48);
            }
        }
        /* DH2Q response (MS-SMB2 2.2.14.2.12): Timeout(4) | Flags(4). */
        if (name_len == 4 && memcmp(p + name_off, "DH2Q", 4) == 0 &&
            data_len >= 8) {
            const uint8_t *d = p + data_off;
            out->has_dh2q     = 1;
            out->dh2q_timeout = g32(d, 0);
            out->dh2q_flags   = g32(d, 4);
        }
        /* DHnQ response (MS-SMB2 2.2.14.2.3) carries no fields at all: 8
         * reserved bytes.  Its PRESENCE is the entire grant signal. */
        if (name_len == 4 && memcmp(p + name_off, "DHnQ", 4) == 0) {
            out->has_dhnq = 1;
        }

        if (next == 0) {
            break;
        }
        p += next;
    }
} /* smb2c_parse_create */

/* Look up a recorded response context by its 4-byte tag; NULL if absent. */
static inline const struct smb2_rsp_ctx *
smb2c_create_ctx_find(
    const struct smb2_create_out *out,
    const char                   *tag)
{
    int tlen = (int) strlen(tag);

    for (int i = 0; i < out->nctx; i++) {
        if (out->ctx[i].name_len == tlen &&
            memcmp(out->ctx[i].name, tag, (size_t) tlen) == 0) {
            return &out->ctx[i];
        }
    }
    return NULL;
} /* smb2c_create_ctx_find */

/* Serialize a CREATE-context CHAIN into c->sbuf.
 *
 * `name_end` is the offset, FROM THE SMB2 HEADER START, one past the last byte
 * of the CREATE's Name field.  The chain starts at the next 8-aligned offset;
 * every context but the last carries Next = its own 8-PADDED size, and the last
 * carries Next = 0 and is NOT padded (MS-SMB2 2.2.13.2).
 *
 * Returns CreateContextsLength and stores the chain's header-relative offset in
 * *r_off (both 0 when n == 0).  With a single 4-byte-tagged context the output
 * is byte-identical to the hand-rolled single-RqLs builder this replaced.
 */
static inline uint32_t
smb2c_build_contexts(
    struct smb2_conn       *c,
    int                     name_end,
    const struct smb2_cctx *ctxs,
    int                     n,
    int                    *r_off)
{
    int base = (name_end + 7) & ~7;
    int pos  = 0;

    *r_off = 0;
    if (n <= 0) {
        return 0;
    }
    *r_off = base;

    /* Zero the alignment pad between the name and the chain. */
    memset(c->sbuf + 4 + name_end, 0, (size_t) (base - name_end));

    for (int i = 0; i < n; i++) {
        int      nl = ctxs[i].name_len;
        /* DataOffset is measured from the START OF THIS CONTEXT: the 16-byte
         * fixed part, then the name padded to 8.  A 4-byte tag gives 24; a
         * 16-byte GUID name gives 32. */
        int      doff   = 16 + ((nl + 7) & ~7);
        int      size   = doff + ctxs[i].data_len;
        int      padded = (size + 7) & ~7;
        int      last   = (i + 1 == n);
        uint8_t *p      = c->sbuf + 4 + base + pos;

        memset(p, 0, (size_t) padded);
        p32(p, 0, last ? 0u : (uint32_t) padded);   /* Next */
        p16(p, 4, 16);                              /* NameOffset */
        p16(p, 6, (uint16_t) nl);                   /* NameLength */
        p16(p, 10, (uint16_t) doff);                /* DataOffset */
        p32(p, 12, (uint32_t) ctxs[i].data_len);    /* DataLength */
        memcpy(p + 16, ctxs[i].name, (size_t) nl);
        if (ctxs[i].data_len > 0) {
            memcpy(p + doff, ctxs[i].data, (size_t) ctxs[i].data_len);
        }
        pos += last ? size : padded;
    }
    return (uint32_t) pos;
} /* smb2c_build_contexts */

/* Serialize a smb2_durable_req into up to four contexts appended to `out`
* (which must have room), using `buf` (>= 100 bytes) as their data scratch.
* Returns the number of contexts written.  Order is DHnQ, DH2Q, DHnC, DH2C.
*
* Every body layout below is cross-checked against the server's own parsers
* (smb_proc_create.c parse_ctx_dhnc / parse_ctx_dh2q / parse_ctx_dh2c). */
static inline int
smb2c_durable_contexts(
    const struct smb2_durable_req *d,
    uint8_t                       *buf,
    struct smb2_cctx              *out)
{
    int n = 0;

    if (!d) {
        return 0;
    }

    if (d->dhnq) {
        /* DHnQ request body: 16 reserved bytes (MS-SMB2 2.2.13.2.3). */
        memset(buf + 0, 0, 16);
        out[n].name     = (const uint8_t *) "DHnQ";
        out[n].name_len = 4;
        out[n].data     = buf + 0;
        out[n].data_len = 16;
        n++;
    }
    if (d->dh2q) {
        /* DH2Q: Timeout(4) | Flags(4) | Reserved(8) | CreateGuid(16). */
        memset(buf + 16, 0, 32);
        p32(buf + 16, 0, d->timeout_ms);
        p32(buf + 16, 4, d->flags);
        memcpy(buf + 16 + 16, d->create_guid, 16);
        out[n].name     = (const uint8_t *) "DH2Q";
        out[n].name_len = 4;
        out[n].data     = buf + 16;
        out[n].data_len = 32;
        n++;
    }
    if (d->dhnc) {
        /* DHnC: FileId(16). */
        memcpy(buf + 48, d->file_id, 16);
        out[n].name     = (const uint8_t *) "DHnC";
        out[n].name_len = 4;
        out[n].data     = buf + 48;
        out[n].data_len = 16;
        n++;
    }
    if (d->dh2c) {
        /* DH2C: FileId(16) | CreateGuid(16) | Flags(4). */
        memset(buf + 64, 0, 36);
        memcpy(buf + 64, d->file_id, 16);
        memcpy(buf + 64 + 16, d->create_guid, 16);
        p32(buf + 64, 32, d->reconnect_flags);
        out[n].name     = (const uint8_t *) "DH2C";
        out[n].name_len = 4;
        out[n].data     = buf + 64;
        out[n].data_len = 36;
        n++;
    }
    return n;
} /* smb2c_durable_contexts */

#define SMB2C_MAX_REQ_CTX 8

/* Build a CREATE into c->sbuf; returns the body length.  When req->is_lease an
 * RqLs context LEADS the chain (v2 with epoch on dialect >= 3.0, else v1);
 * `extra` follows in caller order. */
static inline int
smb2c_build_create_full(
    struct smb2_conn             *c,
    const char                   *name,
    uint32_t                      disp,
    uint32_t                      access,
    uint32_t                      share,
    uint32_t                      create_options,
    uint32_t                      file_attributes,
    const struct smb2_oplock_req *req,
    const struct smb2_cctx       *extra,
    int                           nextra)
{
    int              b        = smb2c_begin(c, SMB2_CREATE, 0);
    uint8_t         *body     = c->sbuf + b;
    int              name_off = SMB2_HDR_SIZE + 56;
    int              nlen     = utf16le(name, body + 56);
    uint8_t          oplevel  =
        req ? (req->is_lease ? SMB2_OPLOCK_LEVEL_LEASE : req->level)
            : SMB2_OPLOCK_LEVEL_NONE;
    struct smb2_cctx ctxs[SMB2C_MAX_REQ_CTX];
    uint8_t          rqls[52];
    int              nctx = 0;
    int              cc_hoff;
    uint32_t         cc_len;

    p16(body, 0, 57);                 /* StructureSize */
    body[3] = oplevel;                /* RequestedOplockLevel */
    p32(body, 4, 2);                  /* ImpersonationLevel = Impersonation */
    p32(body, 24, access);
    p32(body, 28, file_attributes);
    p32(body, 32, share);
    p32(body, 36, disp);
    p32(body, 40, create_options);
    p16(body, 44, name_off);          /* NameOffset */
    p16(body, 46, nlen);              /* NameLength */

    if (req && req->is_lease) {
        int v2   = c->dialect >= SMB2_DIALECT_0300 && !req->force_v1;
        int dlen = v2 ? 52 : 32;

        memset(rqls, 0, sizeof(rqls));
        memcpy(rqls, req->lease_key, 16);
        p32(rqls, 16, req->lease_state);
        p32(rqls, 20, 0);             /* LeaseFlags */
        p64(rqls, 24, 0);             /* LeaseDuration */
        if (v2) {
            /* ParentLeaseKey (16, zero) + Epoch (2) + Reserved (2) */
            p16(rqls, 48, req->lease_epoch);
        }
        ctxs[nctx].name     = (const uint8_t *) "RqLs";
        ctxs[nctx].name_len = 4;
        ctxs[nctx].data     = rqls;
        ctxs[nctx].data_len = dlen;
        nctx++;
    }

    for (int i = 0; i < nextra && nctx < SMB2C_MAX_REQ_CTX; i++) {
        ctxs[nctx++] = extra[i];
    }

    if (nctx == 0) {
        p32(body, 48, 0);             /* CreateContextsOffset */
        p32(body, 52, 0);             /* CreateContextsLength */
        return 56 + nlen;
    }

    cc_len = smb2c_build_contexts(c, SMB2_HDR_SIZE + 56 + nlen, ctxs, nctx,
                                  &cc_hoff);
    p32(body, 48, (uint32_t) cc_hoff);  /* CreateContextsOffset */
    p32(body, 52, cc_len);            /* CreateContextsLength */

    return (cc_hoff - SMB2_HDR_SIZE) + (int) cc_len;
} /* smb2c_build_create_full */

static inline int
smb2c_build_create(
    struct smb2_conn             *c,
    const char                   *name,
    uint32_t                      disp,
    uint32_t                      access,
    uint32_t                      share,
    uint32_t                      create_options,
    const struct smb2_oplock_req *req)
{
    return smb2c_build_create_full(c, name, disp, access, share,
                                   create_options, MBT_FILE_ATTRIBUTE_NORMAL,
                                   req, NULL, 0);
} /* smb2c_build_create */

/* Non-blocking CREATE with explicit CreateOptions (post only). */
static inline void
smb2_create_post_opts(
    struct smb2_conn             *c,
    const char                   *name,
    uint32_t                      disp,
    uint32_t                      access,
    uint32_t                      share,
    uint32_t                      create_options,
    const struct smb2_oplock_req *req)
{
    smb2c_send(c, smb2c_build_create(c, name, disp, access, share,
                                     create_options, req));
} /* smb2_create_post_opts */

/* Non-blocking CREATE of a non-directory file (post only). */
static inline void
smb2_create_post(
    struct smb2_conn             *c,
    const char                   *name,
    uint32_t                      disp,
    uint32_t                      access,
    uint32_t                      share,
    const struct smb2_oplock_req *req)
{
    smb2_create_post_opts(c, name, disp, access, share,
                          MBT_FILE_NON_DIRECTORY_FILE, req);
} /* smb2_create_post */

/* Blocking CREATE with explicit CreateOptions. */
static inline uint32_t
smb2_create_opts(
    struct smb2_conn             *c,
    const char                   *name,
    uint32_t                      disp,
    uint32_t                      access,
    uint32_t                      share,
    uint32_t                      create_options,
    const struct smb2_oplock_req *req,
    struct smb2_create_out       *out)
{
    smb2_create_post_opts(c, name, disp, access, share, create_options, req);
    smb2c_wait(c);
    smb2c_parse_create(c, out);
    return out->status;
} /* smb2_create_opts */

/* Blocking CREATE of a non-directory file carrying explicit FileAttributes. */
static inline uint32_t
smb2_create_attrs(
    struct smb2_conn       *c,
    const char             *name,
    uint32_t                disp,
    uint32_t                access,
    uint32_t                share,
    uint32_t                file_attributes,
    struct smb2_create_out *out)
{
    smb2c_send(c, smb2c_build_create_full(c, name, disp, access, share,
                                          MBT_FILE_NON_DIRECTORY_FILE,
                                          file_attributes, NULL, NULL, 0));
    smb2c_wait(c);
    smb2c_parse_create(c, out);
    return out->status;
} /* smb2_create_attrs */

/* Blocking CREATE of a non-directory file. */
static inline uint32_t
smb2_create(
    struct smb2_conn             *c,
    const char                   *name,
    uint32_t                      disp,
    uint32_t                      access,
    uint32_t                      share,
    const struct smb2_oplock_req *req,
    struct smb2_create_out       *out)
{
    return smb2_create_opts(c, name, disp, access, share,
                            MBT_FILE_NON_DIRECTORY_FILE, req, out);
} /* smb2_create */

/* ---- CREATE with durable-handle contexts -------------------------------- */

/* Non-blocking CREATE carrying an oplock/lease request and/or the durable
 * contexts described by `dur` (post only). */
static inline void
smb2_create_dur_post(
    struct smb2_conn              *c,
    const char                    *name,
    uint32_t                       disp,
    uint32_t                       access,
    uint32_t                       share,
    uint32_t                       create_options,
    const struct smb2_oplock_req  *req,
    const struct smb2_durable_req *dur)
{
    struct smb2_cctx ctxs[4];
    uint8_t          buf[100];
    int              n = smb2c_durable_contexts(dur, buf, ctxs);

    smb2c_send(c, smb2c_build_create_full(c, name, disp, access, share,
                                          create_options, MBT_FILE_ATTRIBUTE_NORMAL,
                                          req, ctxs, n));
} /* smb2_create_dur_post */

/* Blocking CREATE with durable contexts and explicit CreateOptions. */
static inline uint32_t
smb2_create_dur_opts(
    struct smb2_conn              *c,
    const char                    *name,
    uint32_t                       disp,
    uint32_t                       access,
    uint32_t                       share,
    uint32_t                       create_options,
    const struct smb2_oplock_req  *req,
    const struct smb2_durable_req *dur,
    struct smb2_create_out        *out)
{
    smb2_create_dur_post(c, name, disp, access, share, create_options, req,
                         dur);
    smb2c_wait(c);
    smb2c_parse_create(c, out);
    return out->status;
} /* smb2_create_dur_opts */

/* Blocking CREATE of a non-directory file with durable contexts.
 *
 * A DHnC/DH2C RECONNECT carries an EMPTY name: the open being reclaimed is
 * named by its FileId, not by a path (MS-SMB2 3.3.5.9.7 / 3.3.5.9.12). */
static inline uint32_t
smb2_create_dur(
    struct smb2_conn              *c,
    const char                    *name,
    uint32_t                       disp,
    uint32_t                       access,
    uint32_t                       share,
    const struct smb2_oplock_req  *req,
    const struct smb2_durable_req *dur,
    struct smb2_create_out        *out)
{
    return smb2_create_dur_opts(c, name, disp, access, share,
                                MBT_FILE_NON_DIRECTORY_FILE, req, dur, out);
} /* smb2_create_dur */

/* ---- WRITE / READ / CLOSE ----------------------------------------------- */

/* Build a WRITE into c->sbuf; returns the body length. */
static inline int
smb2c_build_write(
    struct smb2_conn *c,
    const uint8_t     file_id[16],
    uint64_t          offset,
    const void       *data,
    uint32_t          len)
{
    int      b        = smb2c_begin(c, SMB2_WRITE, 0);
    uint8_t *body     = c->sbuf + b;
    int      data_off = SMB2_HDR_SIZE + 48;

    p16(body, 0, 49);                 /* StructureSize */
    p16(body, 2, data_off);           /* DataOffset */
    p32(body, 4, len);                /* Length */
    p64(body, 8, offset);             /* Offset */
    memcpy(body + 16, file_id, 16);   /* FileId */
    memcpy(body + 48, data, len);
    return 48 + (int) len;
} /* smb2c_build_write */

/* Non-blocking WRITE (post only). */
static inline void
smb2_write_post(
    struct smb2_conn *c,
    const uint8_t     file_id[16],
    uint64_t          offset,
    const void       *data,
    uint32_t          len)
{
    smb2c_send(c, smb2c_build_write(c, file_id, offset, data, len));
} /* smb2_write_post */

/* Reply Count field of the WRITE currently in c->rbuf. */
static inline uint32_t
smb2c_write_count(struct smb2_conn *c)
{
    return g32(c->rbuf + 4 + SMB2_HDR_SIZE, 4);
} /* smb2c_write_count */

static inline uint32_t
smb2_write(
    struct smb2_conn *c,
    const uint8_t     file_id[16],
    uint64_t          offset,
    const void       *data,
    uint32_t          len,
    uint32_t         *count_out)
{
    uint32_t st = smb2c_xfer(c, smb2c_build_write(c, file_id, offset, data,
                                                  len));

    if (st == ST_SUCCESS && count_out) {
        *count_out = smb2c_write_count(c);
    }
    return st;
} /* smb2_write */

static inline uint32_t
smb2_read(
    struct smb2_conn *c,
    const uint8_t     file_id[16],
    uint64_t          offset,
    uint32_t          len,
    uint8_t          *out,
    uint32_t         *out_len)
{
    int      b    = smb2c_begin(c, SMB2_READ, 0);
    uint8_t *body = c->sbuf + b;
    uint32_t st;

    p16(body, 0, 49);                 /* StructureSize */
    body[2] = SMB2_HDR_SIZE + 16;     /* Padding: desired data offset (80) */
    /* Flags.  Compression is requested PER READ (MS-SMB2 2.2.19), not implied
     * by the negotiated context: a server compresses a read reply only when
     * this bit asks it to, exactly as Windows does.  Set it whenever the
     * connection negotiated an algorithm, so a compression profile compresses
     * its reads and every other profile keeps the plaintext wire. */
    body[3] = c->compress_on ? SMB2_READFLAG_REQUEST_COMPRESSED : 0;
    p32(body, 4, len);                /* Length */
    p64(body, 8, offset);             /* Offset */
    memcpy(body + 16, file_id, 16);   /* FileId */

    st = smb2c_xfer(c, 49);
    if (out_len) {
        *out_len = 0;
    }
    if (st == ST_SUCCESS) {
        const uint8_t *rb   = c->rbuf + 4 + SMB2_HDR_SIZE;
        uint8_t        doff = rb[2];
        uint32_t       dlen = g32(rb, 4);
        if (dlen > len) {
            dlen = len;
        }
        if (out) {
            memcpy(out, c->rbuf + 4 + doff, dlen);
        }
        if (out_len) {
            *out_len = dlen;
        }
    }
    return st;
} /* smb2_read */

static inline uint32_t
smb2_close(
    struct smb2_conn *c,
    const uint8_t     file_id[16])
{
    int      b    = smb2c_begin(c, SMB2_CLOSE, 0);
    uint8_t *body = c->sbuf + b;

    p16(body, 0, 24);                 /* StructureSize */
    memcpy(body + 8, file_id, 16);    /* FileId */

    return smb2c_xfer(c, 24);
} /* smb2_close */

/* ---- LOCK ---------------------------------------------------------------
 *
 * MS-SMB2 2.2.26: StructureSize 48, a 24-byte fixed body, then LockCount
 * SMB2_LOCK_ELEMENTs of 24 bytes each (Offset, Length, Flags, Reserved).  One
 * element is all this harness needs.  LOCK is NOT in the
 * ChannelSequence-checked set, which is exactly why it is useful for probing
 * WHERE the gate sits relative to lock enforcement on the ops that are. */
static inline uint32_t
smb2_lock(
    struct smb2_conn *c,
    const uint8_t     file_id[16],
    uint64_t          offset,
    uint64_t          length,
    uint32_t          flags)
{
    int      b    = smb2c_begin(c, SMB2_LOCK, 0);
    uint8_t *body = c->sbuf + b;

    p16(body, 0, 48);                 /* StructureSize */
    p16(body, 2, 1);                  /* LockCount */
    p32(body, 4, 0);                  /* LockSequenceNumber/Index */
    memcpy(body + 8, file_id, 16);    /* FileId */
    p64(body, 24, offset);            /* Element[0].Offset */
    p64(body, 32, length);            /* Element[0].Length */
    p32(body, 40, flags);             /* Element[0].Flags */
    p32(body, 44, 0);                 /* Element[0].Reserved */

    return smb2c_xfer(c, 48);
} /* smb2_lock */

/* ---- SET_INFO -----------------------------------------------------------
 *
 * MS-SMB2 2.2.39: StructureSize 33, a 32-byte fixed body, the input buffer
 * immediately after it (header(64) + 32 = 96, 8-aligned).  SET_INFO is one of
 * the ChannelSequence-checked mutating operations (MS-SMB2 3.3.5.2.10). */
#define SMB2_INFO_FILE_T              0x01
#define SMB2_INFO_FILESYSTEM_T        0x02
#define SMB2_FILE_BASIC_INFO_T        0x04
#define SMB2_FILE_STANDARD_INFO_T     0x05
#define SMB2_FILE_INTERNAL_INFO_T     0x06
#define SMB2_FILE_RENAME_INFO_T       0x0A
#define SMB2_FILE_DISPOSITION_T       0x0D
#define SMB2_FILE_ENDOFFILE_INFO_T    0x14
#define SMB2_FILE_ALL_INFO_T          0x12
#define SMB2_INFO_SECURITY_T          0x03
#define SMB2_INFO_QUOTA_T             0x04
#define SMB2_FILE_EA_INFO_T           0x07
#define SMB2_FILE_ACCESS_INFO_T       0x08
#define SMB2_FILE_LINK_INFO_T         0x0B
#define SMB2_FILE_COMPRESSION_INFO_T  0x1C
#define SMB2_FILE_POSITION_INFO_T     0x0E
#define SMB2_FILE_FULL_EA_INFO_T      0x0F
#define SMB2_FILE_MODE_INFO_T         0x10
#define SMB2_FILE_ALIGNMENT_INFO_T    0x11
#define SMB2_FILE_ALLOCATION_INFO_T   0x13
#define SMB2_FILE_ALTERNATE_NAME_T    0x15
#define SMB2_FILE_STREAM_INFO_T       0x16
#define SMB2_FILE_ATTRIBUTE_TAG_T     0x23
#define SMB2_FILE_NORMALIZED_NAME_T   0x30

/* InfoType FILESYSTEM classes (MS-FSCC 2.5) */
#define SMB2_FS_VOLUME_INFO_T         1
#define SMB2_FS_SIZE_INFO_T           3
#define SMB2_FS_DEVICE_INFO_T         4
#define SMB2_FS_ATTRIBUTE_INFO_T      5
#define SMB2_FS_CONTROL_INFO_T        6
#define SMB2_FS_FULL_SIZE_INFO_T      7
#define SMB2_FS_OBJECTID_INFO_T       8
#define SMB2_FS_SECTOR_SIZE_INFO_T    11
#define SMB2_FILE_NETWORK_OPEN_T      0x22

/* FILE_ATTRIBUTE_DIRECTORY (MS-FSCC 2.6): the one attribute bit the model
 * constrains, because it is the wire spelling of `ftype == FDir`. */
#define SMB2_FILE_ATTRIBUTE_DIRECTORY 0x00000010u

static inline uint32_t
smb2_set_info_addl(
    struct smb2_conn *c,
    uint8_t           info_type,
    uint8_t           info_class,
    const uint8_t     file_id[16],
    uint32_t          addl_info,
    const void       *buf,
    uint32_t          buf_len)
{
    int      b;
    uint8_t *body;

    if (!c) {
        smb2c_no_conn(SMB2_SET_INFO);
    }

    b    = smb2c_begin(c, SMB2_SET_INFO, 0);
    body = c->sbuf + b;
    int      buf_off = SMB2_HDR_SIZE + 32;

    p16(body, 0, 33);                  /* StructureSize */
    body[2] = info_type;
    body[3] = info_class;
    p32(body, 4, buf_len);             /* BufferLength */
    p16(body, 8, (uint16_t) buf_off);  /* BufferOffset */
    p16(body, 10, 0);                  /* Reserved */
    /* AdditionalInformation is what selects which parts of a SECURITY
     * descriptor are applied -- and what the access gate is evaluated
     * against -- so a security SET needs it set. */
    p32(body, 12, addl_info);
    memcpy(body + 16, file_id, 16);    /* FileId */
    if (buf_len > 0) {
        memcpy(body + 32, buf, buf_len);
    }
    return smb2c_xfer(c, 32 + (int) buf_len);
} /* smb2_set_info_addl */

static inline uint32_t
smb2_set_info(
    struct smb2_conn *c,
    uint8_t           info_type,
    uint8_t           info_class,
    const uint8_t     file_id[16],
    const void       *buf,
    uint32_t          buf_len)
{
    return smb2_set_info_addl(c, info_type, info_class, file_id, 0, buf,
                              buf_len);
} /* smb2_set_info */

/* FILE_END_OF_FILE_INFORMATION (MS-FSCC 2.4.13): a single EndOfFile LONGLONG.
 * Truncating a file is the cleanest NON-IDEMPOTENT-looking mutating op to test
 * the ChannelSequence rule against, because its EFFECT (the file size) is
 * directly observable afterwards. */
static inline uint32_t
smb2_set_eof(
    struct smb2_conn *c,
    const uint8_t     file_id[16],
    uint64_t          eof)
{
    uint8_t buf[8];

    p64(buf, 0, eof);
    return smb2_set_info(c, SMB2_INFO_FILE_T, SMB2_FILE_ENDOFFILE_INFO_T,
                         file_id, buf, sizeof(buf));
} /* smb2_set_eof */

/* FILE_RENAME_INFORMATION (MS-FSCC 2.4.37): ReplaceIfExists(1) | Reserved(7) |
 * RootDirectory(8) | FileNameLength(4) | FileName.  A rename is genuinely
 * non-idempotent -- applying it twice cannot succeed twice -- which is what
 * makes it the sharpest probe of whether a replayed mutation is re-applied. */
static inline uint32_t
smb2_rename(
    struct smb2_conn *c,
    const uint8_t     file_id[16],
    const char       *new_name,
    int               replace_if_exists)
{
    uint8_t buf[20 + 512];
    int     nlen = utf16le(new_name, buf + 20);

    memset(buf, 0, 20);
    buf[0] = (uint8_t) (replace_if_exists ? 1 : 0);
    p64(buf, 8, 0);                    /* RootDirectory */
    p32(buf, 16, (uint32_t) nlen);     /* FileNameLength */
    return smb2_set_info(c, SMB2_INFO_FILE_T, SMB2_FILE_RENAME_INFO_T,
                         file_id, buf, (uint32_t) (20 + nlen));
} /* smb2_rename */

/* FILE_DISPOSITION_INFORMATION (MS-FSCC 2.4.11): a single DeletePending byte.
 * This is the SMB spelling of "unlink on last close" -- there is no path-based
 * REMOVE -- so it is the mutation the delete-on-close lifecycle runs through
 * once a handle already exists. */
static inline uint32_t
smb2_set_disposition(
    struct smb2_conn *c,
    const uint8_t     file_id[16],
    int               delete_pending)
{
    uint8_t buf[1];

    buf[0] = (uint8_t) (delete_pending ? 1 : 0);
    return smb2_set_info(c, SMB2_INFO_FILE_T, SMB2_FILE_DISPOSITION_T,
                         file_id, buf, sizeof(buf));
} /* smb2_set_disposition */

/* ---- QUERY_INFO ---------------------------------------------------------
 *
 * MS-SMB2 2.2.37: StructureSize 41, a 40-byte fixed body, the (unused here)
 * input buffer after it.  The reply (2.2.38) is StructureSize 9 with
 * OutputBufferOffset / OutputBufferLength naming the payload inside the PDU.
 *
 * OutputBufferLength on the REQUEST is deliberately generous: a value below
 * the info level's fixed size is answered STATUS_INFO_LENGTH_MISMATCH
 * (MS-SMB2 3.3.5.20.1), which is a different behavior from the one the model
 * predicts and must not be reached by accident. */
static inline uint32_t
smb2_query_info_len(
    struct smb2_conn *c,
    uint8_t           info_type,
    uint8_t           info_class,
    const uint8_t     file_id[16],
    uint32_t          addl_info,
    uint32_t          out_buf_len,
    uint8_t          *out,
    uint32_t          out_cap,
    uint32_t         *out_len)
{
    int      b    = smb2c_begin(c, SMB2_QUERY_INFO, 0);
    uint8_t *body = c->sbuf + b;
    uint32_t st;

    p16(body, 0, 41);                  /* StructureSize */
    body[2] = info_type;               /* InfoType */
    body[3] = info_class;              /* FileInfoClass */
    /* OutputBufferLength is a PRECONDITION for most classes, not a truncation
     * hint: a class whose fixed-size output would not fit is refused outright,
     * so a test that wants to see that refusal has to be able to set it. */
    p32(body, 4, out_buf_len);
    p16(body, 8, 0);                   /* InputBufferOffset */
    p16(body, 10, 0);                  /* Reserved */
    p32(body, 12, 0);                  /* InputBufferLength */
    p32(body, 16, addl_info);          /* AdditionalInformation */
    p32(body, 20, 0);                  /* Flags */
    memcpy(body + 24, file_id, 16);    /* FileId */

    st = smb2c_xfer(c, 40);
    if (out_len) {
        *out_len = 0;
    }
    if (st == ST_SUCCESS) {
        const uint8_t *rb   = c->rbuf + 4 + SMB2_HDR_SIZE;
        uint16_t       doff = g16(rb, 2);
        uint32_t       dlen = g32(rb, 4);

        if (dlen > out_cap) {
            dlen = out_cap;
        }
        if (out) {
            memcpy(out, c->rbuf + 4 + doff, dlen);
        }
        if (out_len) {
            *out_len = dlen;
        }
    }
    return st;
} /* smb2_query_info_len */

/* The common case: ask for a generous output buffer so the class's own size is
 * what determines the reply. */
static inline uint32_t
smb2_query_info(
    struct smb2_conn *c,
    uint8_t           info_type,
    uint8_t           info_class,
    const uint8_t     file_id[16],
    uint32_t          addl_info,
    uint8_t          *out,
    uint32_t          out_cap,
    uint32_t         *out_len)
{
    return smb2_query_info_len(c, info_type, info_class, file_id, addl_info,
                               65536, out, out_cap, out_len);
} /* smb2_query_info */

/* ---- security descriptors (MS-DTYP 2.4.6) -------------------------------
 *
 * InfoType SECURITY carries a self-relative SECURITY_DESCRIPTOR, which is the
 * one info class whose payload is neither fixed-layout nor a flat list: the
 * 20-byte header names byte offsets, each of the owner and group is a
 * variable-length SID, and the DACL is a counted run of variable-length ACEs.
 * Reading it positionally the way the fixed classes are read stops at the
 * header, so everything below it -- which SID a principal actually got, and
 * whether an ACE survived a round trip -- cannot be asserted at all.
 *
 * These helpers decode a descriptor into a comparable form.  SIDs are rendered
 * to their string form rather than compared as bytes because that is what
 * makes a failure legible ("S-1-5-88-1-0" against "S-1-5-21-1-2-3-1001"), and
 * because the string is what every other layer of the server logs. */

#define SMB2_SID_STR_MAX      128   /* S-1-<auth>-<15 sub-authorities>   */
#define SMB2_SD_MAX_ACES      64

#define SMB2_SEC_OWNER        0x00000001u
#define SMB2_SEC_GROUP        0x00000002u
#define SMB2_SEC_DACL         0x00000004u
#define SMB2_SEC_SACL         0x00000008u

#define SMB2_SE_SELF_RELATIVE 0x8000u
#define SMB2_SE_DACL_PRESENT  0x0004u

struct smb2_sd_ace {
    uint8_t  type;
    uint8_t  flags;
    uint32_t access_mask;
    char     sid[SMB2_SID_STR_MAX];
};

struct smb2_sd {
    uint8_t            revision;
    uint16_t           control;
    int                have_owner;
    int                have_group;
    int                have_dacl;
    char               owner[SMB2_SID_STR_MAX];
    char               group[SMB2_SID_STR_MAX];
    int                nace;
    struct smb2_sd_ace ace[SMB2_SD_MAX_ACES];
};

/* Decode one binary SID (MS-DTYP 2.4.2.2) to its S-R-I-S-S string form.
 * Returns the number of bytes consumed, or -1 if it does not fit in avail.
 * The identifier authority is six bytes BIG-endian -- the only big-endian
 * field in the whole descriptor. */
static inline int
smb2_sid_to_str(
    const uint8_t *p,
    uint32_t       avail,
    char          *out,
    size_t         cap)
{
    uint64_t auth = 0;
    unsigned nsub, i;
    size_t   n = 0;
    int      len;

    if (avail < 8) {
        return -1;
    }

    nsub = p[1];

    if (nsub > 15 || avail < 8 + nsub * 4) {
        return -1;
    }

    for (i = 0; i < 6; i++) {
        auth = (auth << 8) | p[2 + i];
    }

    len = snprintf(out, cap, "S-%u-%llu", p[0], (unsigned long long) auth);

    if (len < 0 || (size_t) len >= cap) {
        return -1;
    }
    n = (size_t) len;

    for (i = 0; i < nsub; i++) {
        len = snprintf(out + n, cap - n, "-%u", g32(p, (int) (8 + i * 4)));

        if (len < 0 || n + (size_t) len >= cap) {
            return -1;
        }
        n += (size_t) len;
    }

    return (int) (8 + nsub * 4);
} /* smb2_sid_to_str */

/* Decode a self-relative descriptor.  Returns 0, or -1 if any offset, SID or
 * ACE runs outside the buffer -- a malformed descriptor is a probe failure,
 * not something to parse best-effort. */
static inline int
smb2_sd_parse(
    const uint8_t  *sd,
    uint32_t        len,
    struct smb2_sd *out)
{
    uint32_t off_owner, off_group, off_dacl;

    memset(out, 0, sizeof(*out));

    if (len < 20) {
        return -1;
    }

    out->revision = sd[0];
    out->control  = g16(sd, 2);
    off_owner     = g32(sd, 4);
    off_group     = g32(sd, 8);
    off_dacl      = g32(sd, 16);

    if (off_owner) {
        if (off_owner >= len ||
            smb2_sid_to_str(sd + off_owner, len - off_owner,
                            out->owner, sizeof(out->owner)) < 0) {
            return -1;
        }
        out->have_owner = 1;
    }

    if (off_group) {
        if (off_group >= len ||
            smb2_sid_to_str(sd + off_group, len - off_group,
                            out->group, sizeof(out->group)) < 0) {
            return -1;
        }
        out->have_group = 1;
    }

    if (off_dacl) {
        uint32_t acl_size, pos;
        uint16_t count, i;

        if (off_dacl + 8 > len) {
            return -1;
        }

        acl_size = g16(sd, (int) off_dacl + 2);
        count    = g16(sd, (int) off_dacl + 4);

        if (acl_size < 8 || off_dacl + acl_size > len) {
            return -1;
        }

        out->have_dacl = 1;
        pos            = off_dacl + 8;

        for (i = 0; i < count; i++) {
            struct smb2_sd_ace *a;
            uint16_t            ace_size;

            if (out->nace >= SMB2_SD_MAX_ACES) {
                return -1;
            }

            if (pos + 8 > off_dacl + acl_size) {
                return -1;
            }

            ace_size = g16(sd, (int) pos + 2);

            if (ace_size < 8 || pos + ace_size > off_dacl + acl_size) {
                return -1;
            }

            a              = &out->ace[out->nace];
            a->type        = sd[pos];
            a->flags       = sd[pos + 1];
            a->access_mask = g32(sd, (int) pos + 4);

            if (smb2_sid_to_str(sd + pos + 8, ace_size - 8,
                                a->sid, sizeof(a->sid)) < 0) {
                return -1;
            }

            out->nace++;
            pos += ace_size;
        }
    }

    return 0;
} /* smb2_sd_parse */

/* Encode an S-R-I-S-S string back to its binary form.  Returns the number of
 * bytes written, or -1 on a malformed string or insufficient room.  This is
 * the inverse of smb2_sid_to_str and exists so a probe can SET a descriptor
 * naming a principal the server did not author. */
static inline int
smb2_sid_str_to_bin(
    const char *str,
    uint8_t    *out,
    int         cap)
{
    unsigned long long auth;
    unsigned           rev, nsub = 0;
    const char        *p;
    char              *end;
    int                i;

    if (!str || str[0] != 'S' || str[1] != '-') {
        return -1;
    }

    rev = (unsigned) strtoul(str + 2, &end, 10);

    if (end == str + 2 || *end != '-' || rev != 1) {
        return -1;
    }

    auth = strtoull(end + 1, &end, 10);

    if (auth > 0xffffffffffffULL || (*end != '-' && *end != '\0')) {
        return -1;
    }

    /* Count the sub-authorities before writing anything, so a string that is
     * too long for the caller's buffer fails before it has scribbled. */
    for (p = end; *p == '-'; ) {
        strtoul(p + 1, &end, 10);

        if (end == p + 1) {
            return -1;
        }
        nsub++;
        p = end;
    }

    if (*p != '\0' || nsub > 15 || cap < (int) (8 + nsub * 4)) {
        return -1;
    }

    out[0] = (uint8_t) rev;
    out[1] = (uint8_t) nsub;

    for (i = 0; i < 6; i++) {
        out[2 + i] = (uint8_t) ((auth >> (8 * (5 - i))) & 0xff);
    }

    p = strchr(str + 2, '-');           /* skip revision */
    p = strchr(p + 1, '-');             /* skip authority */

    for (i = 0; i < (int) nsub; i++) {
        p32(out, 8 + i * 4, (uint32_t) strtoul(p + 1, &end, 10));
        p = end;
    }

    return (int) (8 + nsub * 4);
} /* smb2_sid_str_to_bin */

/* Build a minimal self-relative descriptor in canonical body order (owner SID,
 * group SID, DACL): the order real clients decode positionally, and the order
 * the server itself emits.  Any of the three may be omitted by passing NULL /
 * a zero ACE count.  Returns the length written, or -1 if it does not fit. */
static inline int
smb2_sd_build(
    uint8_t                  *out,
    uint32_t                  cap,
    const char               *owner,
    const char               *group,
    const struct smb2_sd_ace *aces,
    int                       nace)
{
    uint32_t off = 20, dacl_off = 0;
    uint16_t control = SMB2_SE_SELF_RELATIVE;
    int      i, n;

    if (cap < 20) {
        return -1;
    }
    memset(out, 0, 20);
    out[0] = 1;                                 /* Revision */

    if (owner) {
        n = smb2_sid_str_to_bin(owner, out + off, (int) (cap - off));

        if (n < 0) {
            return -1;
        }
        p32(out, 4, off);
        off += (uint32_t) n;
    }

    if (group) {
        n = smb2_sid_str_to_bin(group, out + off, (int) (cap - off));

        if (n < 0) {
            return -1;
        }
        p32(out, 8, off);
        off += (uint32_t) n;
    }

    if (nace > 0) {
        uint32_t acl_hdr = off;

        control |= SMB2_SE_DACL_PRESENT;

        if (off + 8 > cap) {
            return -1;
        }
        off += 8;

        for (i = 0; i < nace; i++) {
            uint32_t ace_pos = off;

            if (off + 8 > cap) {
                return -1;
            }

            n = smb2_sid_str_to_bin(aces[i].sid, out + off + 8,
                                    (int) (cap - off - 8));

            if (n < 0) {
                return -1;
            }

            out[ace_pos]     = aces[i].type;
            out[ace_pos + 1] = aces[i].flags;
            p16(out, (int) ace_pos + 2, (uint16_t) (8 + n));
            p32(out, (int) ace_pos + 4, aces[i].access_mask);
            off += 8 + (uint32_t) n;
        }

        out[acl_hdr]     = 2;                   /* ACL_REVISION */
        out[acl_hdr + 1] = 0;
        p16(out, (int) acl_hdr + 2, (uint16_t) (off - acl_hdr));
        p16(out, (int) acl_hdr + 4, (uint16_t) nace);
        p16(out, (int) acl_hdr + 6, 0);
        dacl_off = acl_hdr;
    }

    p16(out, 2, control);
    p32(out, 16, dacl_off);

    return (int) off;
} /* smb2_sd_build */

/* ---- QUERY_DIRECTORY ----------------------------------------------------
 *
 * MS-SMB2 2.2.33: StructureSize 33, FileInformationClass(1), Flags(1),
 * FileIndex(4), FileId(16), FileNameOffset(2), FileNameLength(2),
 * OutputBufferLength(4), then the search pattern as UTF-16LE.
 *
 * Enumeration is STATEFUL: the directory handle carries the resume position,
 * so a second call continues where the first stopped and eventually answers
 * STATUS_NO_MORE_FILES.  SMB2_RESTART_SCANS rewinds it. */
#define SMB2_RESTART_SCANS       0x01u
#define SMB2_RETURN_SINGLE_ENTRY 0x02u
#define SMB2_INDEX_SPECIFIED     0x04u
#define SMB2_REOPEN              0x10u

static inline uint32_t
smb2_query_directory(
    struct smb2_conn *c,
    uint8_t           info_class,
    uint8_t           flags,
    const uint8_t     file_id[16],
    const char       *pattern,
    uint32_t          max_output,
    uint8_t          *out,
    uint32_t          out_cap,
    uint32_t         *out_len)
{
    int      b        = smb2c_begin(c, SMB2_QUERY_DIRECTORY, 0);
    uint8_t *body     = c->sbuf + b;
    int      name_off = SMB2_HDR_SIZE + 32;
    int      plen     = pattern ? utf16le(pattern, body + 32) : 0;
    uint32_t st;

    p16(body, 0, 33);                  /* StructureSize */
    body[2] = info_class;
    body[3] = flags;
    p32(body, 4, 0);                   /* FileIndex */
    memcpy(body + 8, file_id, 16);
    p16(body, 24, (uint16_t) name_off);
    p16(body, 26, (uint16_t) plen);
    p32(body, 28, max_output);

    st = smb2c_xfer(c, 32 + plen);
    if (out_len) {
        *out_len = 0;
    }
    if (st == ST_SUCCESS) {
        const uint8_t *rb   = c->rbuf + 4 + SMB2_HDR_SIZE;
        uint16_t       doff = g16(rb, 2);
        uint32_t       dlen = g32(rb, 4);

        if (dlen > out_cap) {
            dlen = out_cap;
        }
        if (out && dlen) {
            memcpy(out, c->rbuf + 4 + doff, dlen);
        }
        if (out_len) {
            *out_len = dlen;
        }
    }
    return st;
} /* smb2_query_directory */

/* ---- FLUSH --------------------------------------------------------------
 *
 * MS-SMB2 2.2.17: StructureSize 24, Reserved1(2) | Reserved2(4) | FileId(16). */
static inline uint32_t
smb2_flush(
    struct smb2_conn *c,
    const uint8_t     file_id[16])
{
    int      b    = smb2c_begin(c, SMB2_FLUSH, 0);
    uint8_t *body = c->sbuf + b;

    p16(body, 0, 24);                 /* StructureSize */
    memcpy(body + 8, file_id, 16);    /* FileId */

    return smb2c_xfer(c, 24);
} /* smb2_flush */

/* ---- LOGOFF / TREE_DISCONNECT -------------------------------------------
 *
 * MS-SMB2 2.2.7 and 2.2.11: both are StructureSize 4 with a 2-byte Reserved,
 * and both are session/tree teardown the model owns -- a LOGOFF closes every
 * open on the session, a TREE_DISCONNECT every open on the tree. */
static inline uint32_t
smb2_logoff(struct smb2_conn *c)
{
    int      b    = smb2c_begin(c, SMB2_LOGOFF, 0);
    uint8_t *body = c->sbuf + b;

    p16(body, 0, 4);                  /* StructureSize */
    p16(body, 2, 0);                  /* Reserved */

    return smb2c_xfer(c, 4);
} /* smb2_logoff */

static inline uint32_t
smb2_tree_disconnect(struct smb2_conn *c)
{
    int      b    = smb2c_begin(c, SMB2_TREE_DISCONNECT, 0);
    uint8_t *body = c->sbuf + b;

    p16(body, 0, 4);                  /* StructureSize */
    p16(body, 2, 0);                  /* Reserved */

    return smb2c_xfer(c, 4);
} /* smb2_tree_disconnect */

/* ---- IOCTL --------------------------------------------------------------
 *
 * MS-SMB2 2.2.31: StructureSize 57, a 56-byte fixed body, the input buffer
 * immediately after it.  header(64) + 56 = 120, already 8-aligned, so no pad. */
static inline uint32_t
smb2_ioctl(
    struct smb2_conn *c,
    uint32_t          ctl_code,
    const uint8_t     file_id[16],
    const void       *in,
    uint32_t          in_len)
{
    int      b      = smb2c_begin(c, SMB2_IOCTL, 0);
    uint8_t *body   = c->sbuf + b;
    int      in_off = SMB2_HDR_SIZE + 56;

    p16(body, 0, 57);                 /* StructureSize */
    p32(body, 4, ctl_code);           /* CtlCode */
    memcpy(body + 8, file_id, 16);    /* FileId */
    p32(body, 24, (uint32_t) in_off); /* InputOffset */
    p32(body, 28, in_len);            /* InputCount */
    p32(body, 32, 0);                 /* MaxInputResponse */
    p32(body, 36, (uint32_t) in_off); /* OutputOffset */
    p32(body, 40, 0);                 /* OutputCount */
    p32(body, 44, 4096);              /* MaxOutputResponse */
    p32(body, 48, SMB2C_IOCTL_IS_FSCTL);
    if (in_len > 0) {
        memcpy(body + 56, in, in_len);
    }
    return smb2c_xfer(c, 56 + (int) in_len);
} /* smb2_ioctl */

/* Build a symlink REPARSE_DATA_BUFFER (MS-FSCC 2.1.2.4) for `target`, the
 * input of FSCTL_SET_REPARSE_POINT.  Returns the total length,
 * 20 + 4 * strlen(target). */
static inline int
smb2_symlink_reparse_buffer(
    uint8_t    *buf,
    const char *target)
{
    int nlen = (int) strlen(target) * 2;   /* UTF-16LE */

    p32(buf, 0, SMB2_IO_REPARSE_TAG_SYMLINK);
    p16(buf, 4, (uint16_t) (12 + 2 * nlen));   /* ReparseDataLength */
    p16(buf, 6, 0);                            /* Reserved */

    /* SYMBOLIC_LINK_REPARSE_BUFFER: the PathBuffer carries the substitute name
     * followed by the print name, both offsets relative to PathBuffer. */
    p16(buf, 8, 0);                            /* SubstituteNameOffset */
    p16(buf, 10, (uint16_t) nlen);             /* SubstituteNameLength */
    p16(buf, 12, (uint16_t) nlen);             /* PrintNameOffset */
    p16(buf, 14, (uint16_t) nlen);             /* PrintNameLength */
    p32(buf, 16, 1);                           /* SYMLINK_FLAG_RELATIVE */

    /* The parser skips SubstituteNameOffset bytes from just after the 12-byte
     * symlink header, so PathBuffer begins at 8 + 12 = 20. */
    utf16le(target, buf + 20);
    utf16le(target, buf + 20 + nlen);

    return 20 + 2 * nlen;
} /* smb2_symlink_reparse_buffer */

/* An IOCTL whose OUTPUT buffer the caller wants.
 *
 * `max_out` becomes MaxOutputResponse, which several FSCTLs check before they
 * will do any work at all (an output that would not fit is refused rather than
 * truncated), so it is a parameter rather than a fixed 4096.  On SUCCESS
 * *out_len receives the OutputCount and the return value points into the reply
 * buffer at OutputOffset -- valid until the next request on this connection.
 * Returns NULL and leaves *status set for any non-success reply. */
static inline const uint8_t *
smb2_ioctl_out(
    struct smb2_conn *c,
    uint32_t          ctl_code,
    const uint8_t     file_id[16],
    const void       *in,
    uint32_t          in_len,
    uint32_t          max_out,
    uint32_t         *status,
    uint32_t         *out_len)
{
    int      b      = smb2c_begin(c, SMB2_IOCTL, 0);
    uint8_t *body   = c->sbuf + b;
    int      in_off = SMB2_HDR_SIZE + 56;
    uint32_t st, off, len;

    p16(body, 0, 57);                 /* StructureSize */
    p32(body, 4, ctl_code);           /* CtlCode */
    memcpy(body + 8, file_id, 16);    /* FileId */
    p32(body, 24, (uint32_t) in_off); /* InputOffset */
    p32(body, 28, in_len);            /* InputCount */
    p32(body, 32, 0);                 /* MaxInputResponse */
    p32(body, 36, (uint32_t) in_off); /* OutputOffset */
    p32(body, 40, 0);                 /* OutputCount */
    p32(body, 44, max_out);           /* MaxOutputResponse */
    p32(body, 48, SMB2C_IOCTL_IS_FSCTL);
    if (in_len > 0) {
        memcpy(body + 56, in, in_len);
    }

    st = smb2c_xfer(c, 56 + (int) in_len);
    if (status) {
        *status = st;
    }
    /* STATUS_BUFFER_OVERFLOW is a WARNING, not a failure: the reply carries as
     * much output as fit, and refusing to parse it here would make the partial
     * result unobservable -- which is exactly the case worth checking. */
    if (st != ST_SUCCESS && st != ST_BUFFER_OVERFLOW) {
        return NULL;
    }

    /* A status-carrying reply is not necessarily an IOCTL reply: the SMB2 error
     * response (MS-SMB2 2.2.2) is 9 bytes, so its body has no OutputOffset to
     * read.  Reading one anyway would return whatever the PREVIOUS reply left
     * in rbuf, which reads as a plausible length and silently invents output
     * that was never sent.  Require a full IOCTL response body first. */
    if (out_len) {
        *out_len = 0;
    }
    if (c->rlen < 4 + SMB2_HDR_SIZE + 48 ||
        g16(c->rbuf + 4 + SMB2_HDR_SIZE, 0) != 49) {
        return NULL;
    }

    /* OutputOffset is absolute from the start of the SMB2 header; rbuf also
     * carries the 4-byte NetBIOS framing ahead of it. */
    off = g32(c->rbuf + 4 + SMB2_HDR_SIZE, 32);
    len = g32(c->rbuf + 4 + SMB2_HDR_SIZE, 36);
    if ((int) (4 + off + len) > c->rlen) {
        return NULL;
    }
    if (out_len) {
        *out_len = len;
    }
    if (len == 0) {
        return NULL;
    }
    return c->rbuf + 4 + off;
} /* smb2_ioctl_out */

/* FSCTL_LMR_REQUEST_RESILIENCY (MS-SMB2 2.2.31.3): a NETWORK_RESILIENCY_REQUEST
 * of Timeout(4) | Reserved(4).  A resilient handle survives a transport drop
 * WITHOUT any durable-handle context and without a caching precondition, which
 * is exactly what distinguishes it from a durable handle. */
static inline uint32_t
smb2_resiliency(
    struct smb2_conn *c,
    const uint8_t     file_id[16],
    uint32_t          timeout_ms)
{
    uint8_t req[8];

    memset(req, 0, sizeof(req));
    p32(req, 0, timeout_ms);
    return smb2_ioctl(c, SMB2_FSCTL_LMR_REQUEST_RESILIENCY, file_id, req,
                      sizeof(req));
} /* smb2_resiliency */

/* ---- CANCEL -------------------------------------------------------------
 *
 * MS-SMB2 2.2.30 / 3.2.4.24.  SMB2_CANCEL is the ONE command that legitimately
 * reuses a MessageId: it addresses its target by that id (or, once the target
 * has sent an async interim, by AsyncId with the ASYNC flag set).  It gets no
 * response of its own, so this is post-only. */
static inline void
smb2_cancel_post(
    struct smb2_conn *c,
    uint64_t          target_mid,
    uint64_t          async_id)
{
    int      b;
    uint8_t *body;

    if (async_id) {
        b    = smb2c_begin(c, SMB2_CANCEL, SMB2_FLAGS_ASYNC_COMMAND);
        body = c->sbuf + b;
        p64(c->sbuf + 4, 32, async_id);   /* AsyncId */
    } else {
        b    = smb2c_begin(c, SMB2_CANCEL, 0);
        body = c->sbuf + b;
    }
    p16(body, 0, 4);                      /* StructureSize */
    p16(body, 2, 0);                      /* Reserved */

    smb2c_pin_msg_id(c, target_mid);
    smb2c_send(c, 4);
} /* smb2_cancel_post */

/* ---- oplock / lease break acknowledgments ------------------------------- */

/* OPLOCK_BREAK acknowledgment (MS-SMB2 2.2.24.1): the holder downgrades to
 * `level` (II or NONE).  Command 18, body StructureSize 24. */
static inline uint32_t
smb2_oplock_break_ack(
    struct smb2_conn *c,
    const uint8_t     file_id[16],
    uint8_t           level)
{
    int      b    = smb2c_begin(c, SMB2_OPLOCK_BREAK, 0);
    uint8_t *body = c->sbuf + b;

    p16(body, 0, 24);                 /* StructureSize */
    body[2] = level;                  /* OplockLevel */
    memcpy(body + 8, file_id, 16);    /* FileId */

    return smb2c_xfer(c, 24);
} /* smb2_oplock_break_ack */

/* LEASE_BREAK acknowledgment (MS-SMB2 2.2.24.2): the holder settles the
 * lease to `state`.  Command 18, body StructureSize 36 (the server
 * discriminates lease vs oplock ack by this size). */
static inline uint32_t
smb2_lease_break_ack(
    struct smb2_conn *c,
    const uint8_t     lease_key[16],
    uint32_t          state)
{
    int      b    = smb2c_begin(c, SMB2_OPLOCK_BREAK, 0);
    uint8_t *body = c->sbuf + b;

    p16(body, 0, 36);                 /* StructureSize */
    memcpy(body + 8, lease_key, 16);  /* LeaseKey */
    p32(body, 24, state);             /* LeaseState */

    return smb2c_xfer(c, 36);
} /* smb2_lease_break_ack */

/* ---- convenience: full bring-up handshake on a connection --------------- */

static inline void
smb2_handshake(struct smb2_conn *c)
{
    uint32_t st;

    st = smb2_negotiate(c);
    if (st != ST_SUCCESS) {
        fprintf(stderr, "NEGOTIATE failed: 0x%08x\n", st);
        smb2c_exit(1);
    }
    st = smb2_session_setup(c);
    if (st != ST_SUCCESS) {
        fprintf(stderr, "SESSION_SETUP failed: 0x%08x\n", st);
        smb2c_exit(1);
    }
    st = smb2_tree_connect(c, "\\\\server\\share");
    if (st != ST_SUCCESS) {
        fprintf(stderr, "TREE_CONNECT failed: 0x%08x\n", st);
        smb2c_exit(1);
    }
} /* smb2_handshake */

/* The same bring-up as a named account. */
static inline void
smb2_handshake_as(
    struct smb2_conn *c,
    const char       *user,
    const char       *password)
{
    uint32_t st;

    st = smb2_negotiate(c);
    if (st != ST_SUCCESS) {
        fprintf(stderr, "NEGOTIATE failed: 0x%08x\n", st);
        smb2c_exit(1);
    }
    st = smb2_session_setup_as(c, user, password);
    if (st != ST_SUCCESS) {
        fprintf(stderr, "SESSION_SETUP as %s failed: 0x%08x\n", user, st);
        smb2c_exit(1);
    }
    st = smb2_tree_connect(c, "\\\\server\\share");
    if (st != ST_SUCCESS) {
        fprintf(stderr, "TREE_CONNECT failed: 0x%08x\n", st);
        smb2c_exit(1);
    }
} /* smb2_handshake_as */

/* ---- transport drop and reconnect ---------------------------------------
 *
 * A durable/persistent handle only means anything across a TRANSPORT FAILURE,
 * and a replay only happens because one occurred, so dropping the connection
 * from the client side is a first-class primitive rather than a teardown step.
 *
 * The connection struct is deliberately NOT freed: env->conns owns every
 * connection until after evpl_destroy (see smb2_env_stop), because evpl
 * dispatches a final DISCONNECTED to each registered bind during teardown and
 * that notify dereferences the conn.  A retired connection therefore keeps its
 * slot -- which is why SMB2C_MAX_CONNS is sized for one slot per drop. */
static inline void
smb2_conn_disconnect(struct smb2_conn *c)
{
    uint64_t deadline;

    if (!c || c->closed_by_client) {
        return;
    }
    c->closed_by_client = 1;
    evpl_close(c->env->evpl, c->bind);

    /* Return only once the drop has actually been DELIVERED.  "The connection
     * is gone" is then an event, not an elapsed interval -- a caller that goes
     * on to reclaim a durable handle is not racing a close that has merely been
     * requested.  (It still is not proof the server has PARKED the handle;
     * that needs a separate barrier -- see the park barrier in the durable
     * probe.) */
    deadline = smb2c_now_ms() + SMB2C_HANG_MS;
    while (!c->disconnected) {
        smb2_pump(c->env);
        if (smb2c_now_ms() >= deadline) {
            fprintf(stderr,
                    "smb2 harness: WEDGED waiting for conn %d to report the "
                    "close THIS side requested, after %d ms%s%s\n",
                    c->conn_index, SMB2C_HANG_MS,
                    smb2c_context_str ? "\n  while replaying: " : "",
                    smb2c_context_str ? smb2c_context_str : "");
            smb2c_exit(4);
        }
    }
} /* smb2_conn_disconnect */

/* Is `c` usable?  0 once either side has closed it. */
static inline int
smb2c_check_live(struct smb2_conn *c)
{
    return c && c->connected && !c->disconnected && !c->closed_by_client;
} /* smb2c_check_live */

/* Open a fresh connection, NOT yet handshaked.
 *
 * When `old` is non-NULL the new connection inherits its ClientGuid
 * (guid_tag), i.e. it is the SAME CLIENT reconnecting.  That is load-bearing,
 * not cosmetic: chimera refuses a leased or persistent reclaim whose ClientGuid
 * does not match the parked open's (chimera_smb_durable_claim), so a reconnect
 * that quietly took a fresh guid would turn every reclaim into a cross-client
 * one and report OBJECT_NAME_NOT_FOUND.
 *
 * Pass old = NULL for the deliberate cross-client case (a "stranger" trying to
 * steal someone else's parked handle); the connection then keeps its own
 * distinct guid_tag.  The caller drives NEGOTIATE itself, which is the point of
 * the _raw form: a probe that wants to vary the negotiated dialect, or to send
 * something before SESSION_SETUP, cannot use the packaged handshake. */
static inline struct smb2_conn *
smb2_conn_reopen_raw(
    struct smb2_env  *env,
    struct smb2_conn *old)
{
    struct smb2_conn *c = smb2_conn_open(env);

    if (old) {
        c->guid_tag = old->guid_tag;
    }
    return c;
} /* smb2_conn_reopen_raw */

/* The same client, reconnecting: fresh connection, inherited ClientGuid, fully
 * handshaked and ready to reclaim. */
static inline struct smb2_conn *
smb2_conn_reopen(
    struct smb2_env  *env,
    struct smb2_conn *old)
{
    struct smb2_conn *c = smb2_conn_reopen_raw(env, old);

    smb2_handshake(c);
    return c;
} /* smb2_conn_reopen */

#endif /* SMB2_MBT_COMMON_H */
