// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#pragma once

/*
 * Chimera VFS module SDK: the module contract.
 *
 * A backend module is a struct chimera_vfs_module of callbacks plus a
 * unique file-handle magic (vfs_fh_magic.h) and a capability mask.
 * In-tree modules are linked into chimera; out-of-tree modules are
 * built as shared objects exporting a `struct chimera_vfs_module
 * vfs_<name>` symbol and loaded via the share configuration's
 * module_path.
 */

#include <stdint.h>

#include "vfs_fh_magic.h"

struct evpl;
struct prometheus_metrics;
struct chimera_vfs_request;

/* Version of the module-facing SDK contract (this header, vfs_request.h,
 * and the types they include).  Bumped on any incompatible change;
 * chimera_vfs_register() refuses a module built against a different
 * version, so a stale out-of-tree binary fails loudly at load time
 * instead of corrupting memory. */
#define CHIMERA_VFS_SDK_VERSION            11

/* If set, module requires open handles for path operations
 * such as mkdir, remove, open_at, etc.  Equivalent to POSIX open
 * with O_PATH flag.
 *
 * If not set, VFS may create synthetic open handles that
 * only contain the file handle w/o an explicit open callout
 * to the module for stateless operation (ie NFS3).
 *
 * SET THIS ONLY IF THE HANDLE CARRIES THE ADDRESSING.  The question is not
 * whether the module has something useful to do at open time -- it is whether
 * a later operation can still find the object without having opened it.  A
 * module whose ops work from the file handle can always find it and does not
 * need this, however much per-open state it would like to keep; state that
 * only data operations consume is what a data open (always real) is for.
 * The modules that do need it are the ones where the open produces the only
 * thing that names the object afterwards: an O_PATH descriptor for the *at()
 * families (linux, io_uring), or the interning of a path id against the path
 * it resolved from (smb, which has no fh-relative ops at all).
 */
#define CHIMERA_VFS_CAP_OPEN_PATH_REQUIRED (1U << 0)

/*
 * Will the VFS keep the handle this open produces, and close it later?
 *
 * A module that holds per-open state -- a refcount on an inode, a descriptor --
 * has to take it exactly when the answer is yes, or it leaks what is never
 * closed and poisons what is.  The core asks the same question to decide
 * whether to cache the handle or synthesize one, so both ask it here rather
 * than each spelling out a rule the other could drift from.
 */
static inline int
chimera_vfs_open_handle_retained(
    unsigned int flags,
    uint64_t     capabilities)
{
    /* A data open is a capability and is always real. */
    if (!(flags & CHIMERA_VFS_OPEN_PATH)) {
        return 1;
    }

    if (capabilities & CHIMERA_VFS_CAP_OPEN_PATH_REQUIRED) {
        return 1;
    }

    /* An inferred path open is a name, and the file handle is already that. */
    return !(flags & CHIMERA_VFS_OPEN_INFERRED);
} /* chimera_vfs_open_handle_retained */

/* (1U << 1) was CHIMERA_VFS_CAP_OPEN_FILE_REQUIRED.  A data open is now always
 * a real open: see the note on CHIMERA_VFS_CAP_OPEN_PATH_REQUIRED. */

/* (1U << 2) was CHIMERA_VFS_CAP_BLOCKING.  Which ops block is now
 * chimera_vfs_module.blocking_ops; CHIMERA_VFS_BLOCKING_ALL is the old
 * meaning. */

/* Building blocks for chimera_vfs_module.blocking_ops: one bit per
 * CHIMERA_VFS_OP_* opcode.  A module builds its mask either up from
 * nothing, OR-ing in the ops that block:
 *
 *     CHIMERA_VFS_OP_BIT(CHIMERA_VFS_OP_READ) |
 *     CHIMERA_VFS_OP_BIT(CHIMERA_VFS_OP_WRITE)
 *
 * or down from CHIMERA_VFS_BLOCKING_ALL, removing the ops that do not:
 *
 *     CHIMERA_VFS_BLOCKING_ALL & ~CHIMERA_VFS_OP_BIT(CHIMERA_VFS_OP_GETATTR)
 */
#define CHIMERA_VFS_OP_BIT(op) (1ULL << (op))

/* Every op, including any opcode added after the module was written. */
#define CHIMERA_VFS_BLOCKING_ALL            (~0ULL)

/* If set, module supports chimera_vfs_create_unlinked()
 * Used primarily for S3 PUT.
 */
#define CHIMERA_VFS_CAP_CREATE_UNLINKED     (1U << 3)

/* If set, module supports filesystem operations (directories, files, etc.)
 * All current backends should declare this capability.
 */
#define CHIMERA_VFS_CAP_FS                  (1U << 4)

/* If set, module supports key-value operations
 * (put_key, get_key, delete_key, search_keys)
 */
#define CHIMERA_VFS_CAP_KV                  (1U << 5)

/* If set, module supports FH-relative operations (lookup_at, mkdir_at, etc.)
 * All current backends support this.
 */
#define CHIMERA_VFS_CAP_FS_RELATIVE_OP      (1U << 6)

/* If set, module supports path-based operations (open, mkdir, etc.)
 * Path-based operations take a full path relative to the mount point.
 * If a module does not support path ops, the VFS core will resolve
 * path components one at a time using FH-relative operations.
 *
 * A module that sets CAP_FS_PATH_OP and does NOT set CAP_FS_RELATIVE_OP is
 * "path-only" (see chimera_vfs_module_is_path_only): it has no persistent file
 * handles.  Metadata ops are dispatched as a single path-relative op against the
 * mount root; an open file's handle carries an OPAQUE per-open token (not a
 * path, not re-openable via open_fh -- only the mount-root fh is re-openable),
 * and read/write/getattr/setattr/commit/readdir/close operate through the open
 * handle's vfs_private.  This mirrors the Linux cifs client.  A path-only mount
 * therefore cannot be re-exported by a handle-based consumer (the NFS server):
 * open_fh of a child token returns ESTALE.
 */
#define CHIMERA_VFS_CAP_FS_PATH_OP          (1U << 7)

/* (1U << 8) was CHIMERA_VFS_CAP_FS_LOCK, a second, POSIX-shaped lock wire
 * (CHIMERA_VFS_OP_LOCK) that existed alongside the claim projection.  Byte
 * ranges now travel the claim wire like every other claim; a backend that
 * arbitrates them declares CHIMERA_VFS_CAP_CLAIM_RANGE below. */

/* If set, module supports reverse path lookup: given a directory FH,
 * resolve (parent_fh, name_in_parent).  Enables precise subtree
 * change notifications via CHIMERA_VFS_OP_GETPARENT. */
#define CHIMERA_VFS_CAP_RPL                 (1U << 9)

/* If set, module supports server-side byte-range copy between two
 * open handles served by the same module (chimera_vfs_copy_range). */
#define CHIMERA_VFS_CAP_COPY_RANGE          (1U << 10)

/* If set, module supports reflink/COW share of a byte range between
 * two open handles served by the same module (chimera_vfs_clone_range).
 * Modules backed by filesystems without reflink support should leave
 * this unset; the VFS layer will surface ENOTSUP. */
#define CHIMERA_VFS_CAP_CLONE_RANGE         (1U << 11)

/* If set, module supports zero-copy move of a byte range between two
 * open handles served by the same module (chimera_vfs_move_range): block
 * references are transferred from source to destination and the source
 * range becomes a hole. Not exposed over NFS; intended for server-internal
 * use (e.g. S3 multipart-upload completion). */
#define CHIMERA_VFS_CAP_MOVE_RANGE          (1U << 12)

/* If set, the module can persist an opaque "handle-state" record atomically
 * with an open/create (see struct chimera_vfs_handle_state below): the record
 * is committed in the same transaction as the open, so a crash cannot leave
 * the file created without its record (or vice versa).  Used by the SMB server
 * to persist SMB3 persistent-handle records.  Backends without this cap ignore
 * any handle_state passed on an open. */
#define CHIMERA_VFS_CAP_ATOMIC_HANDLE_STATE (1U << 13)

/* Opaque key/value record the caller asks the backend to persist atomically
 * as part of an open/create.  The VFS layer never interprets the bytes; for
 * the SMB server the key is "smbdh\0"+CreateGuid and the value is a serialized
 * persistent-handle record.  Stored in the backend's KV namespace, so it can
 * later be enumerated with chimera_vfs_search_keys and removed with
 * chimera_vfs_delete_key (clear-on-close / reap need not be atomic). */
struct chimera_vfs_handle_state {
    const void *key;
    uint32_t    key_len;
    const void *value;
    uint32_t    value_len;
};

/* If set, module supports extended attributes via
 * chimera_vfs_get_xattr / set_xattr / list_xattrs / remove_xattr.
 * Surfaced over NFSv4.2 (RFC 8276). Modules that leave this unset
 * cause the VFS layer to return ENOTSUP. */
#define CHIMERA_VFS_CAP_XATTR                 (1U << 18)

/* setxattr_option4 values (RFC 8276 §8) passed to chimera_vfs_set_xattr().
 * Kept numerically identical to the on-the-wire NFSv4.2 enum. */
#define CHIMERA_VFS_XATTR_EITHER              0 /* create or replace */
#define CHIMERA_VFS_XATTR_CREATE              1 /* must not already exist */
#define CHIMERA_VFS_XATTR_REPLACE             2 /* must already exist */

/* rename_stream flags */
#define CHIMERA_VFS_RENAME_STREAM_REPLACE     0x1 /* replace an empty stream */

/* Module persists the opaque CHIMERA_VFS_ATTR_PNFS_LAYOUT attribute, so the NFS
 * server can store per-file pNFS layout state on it and hand out pNFS layouts.
 * This is the "orchestrated" model: the module is a passive vessel and the NFS
 * server produces the layout (creating data-server backing files itself). */
#define CHIMERA_VFS_CAP_LAYOUT                (1U << 14)

/* Module SOURCES the layout itself: it already knows where a file's data
 * physically lives and synthesizes a protocol-neutral layout via
 * CHIMERA_VFS_OP_GET_LAYOUT.  The NFS server is the consumer (it only encodes
 * what the module returns) and does NO orchestration.  Mutually exclusive in
 * effect with CHIMERA_VFS_CAP_LAYOUT for a given file.  Exactly one of the
 * class bits below should accompany it. */
#define CHIMERA_VFS_CAP_LAYOUT_SOURCE         (1U << 15)
#define CHIMERA_VFS_CAP_LAYOUT_CLASS_FLEX     (1U << 16) /* produces flex-files (RFC 8435)  */
#define CHIMERA_VFS_CAP_LAYOUT_CLASS_BLOCK    (1U << 17) /* produces block volume (RFC 5663)*/
#define CHIMERA_VFS_CAP_LAYOUT_CLASS_SCSI     (1U << 19) /* produces SCSI volume (RFC 8154) */

/* If set, the backend provides the memory for READ data itself (e.g. memfs
 * returns refs to its in-memory SHARED block iovecs; the nfs proxy returns the
 * buffers handed up by its upstream RPC reply).  If UNSET, the VFS core
 * allocates the read buffers on the connection thread BEFORE dispatch and
 * places them in request->read.iov (request->read.buffers_provided != 0); the
 * backend MUST read into those buffers and must NOT allocate its own.  Keeping
 * read-buffer ownership on the connection thread is what makes the delegation
 * (worker-thread) read path safe without SHARED iovecs -- the buffers are
 * allocated and released on the same (connection) thread.  See
 * chimera_vfs_read_owned() / chimera_vfs_read_complete(). */
#define CHIMERA_VFS_CAP_READ_PROVIDES_BUFFERS (1U << 20)

/* If set, the module stores the canonical Windows/NFSv4 ACL (via va_acl)
 * losslessly.  If unset, the module is mode-only, and a mode-only module that
 * wants ACLs at all translates them itself: linux maps a set-ACL down to chmod
 * and synthesizes one back from the mode on query, io_uring does neither.  The
 * VFS core does not translate on a module's behalf -- it reads va_acl to
 * gate access and, on a CHIMERA_VFS_CAP_ACL_WINDOWS mount, rewrites the reply
 * ACL in place (see that capability).  There is no POSIX.1e capability by
 * design -- Chimera carries a single ACL model (see vfs_acl.h).
 *
 * This is a statement about fidelity, and the SMB server's
 * FILE_PERSISTENT_ACLS advertisement gates on it deliberately: a mode-bit
 * round trip is not preservation.  Explorer showing the Security tab on a
 * mode-only backend would invite a user to set per-user ACEs that then
 * collapse to owner/group/other, losing the policy they came to set, so the
 * hidden tab is the honest answer.  Do not widen this to cover mode-mapped
 * backends, and do not add a second capability for them.
 *
 * Setting this bit also obliges the module to set CHIMERA_VFS_ATTR_ACL when
 * va_req_mask asks for it on the replies the engine's access gates read --
 * open_at, lookup_at and getattr -- synthesizing one from the mode
 * (chimera_acl_from_mode) when none is stored or the stored one cannot be
 * mapped, as memfs, diskfs and cairn do.  For such a module the ACL, not the
 * mode, is the authority, so the engine's open gates refuse (EIO) a reply
 * that omits it rather than fall back to the mode bits; see
 * chimera_vfs_gate_attrs_missing(). */
#define CHIMERA_VFS_CAP_ACL_NATIVE            (1U << 23)

/* If set, the module stores ACL principals by SID identity only, and the
 * core resolves between Windows and POSIX identities on its behalf.  The
 * module's side of that contract:
 *
 *  - On writes the core hands it SID-only principals (CHIMERA_PRINCIPAL_SID
 *    or a SPECIAL principal); the numeric uid/gid the principal might map
 *    to is not part of what the module stores.
 *  - On reads the module returns the stored SID-only principals as they
 *    were written, and the core enriches them (SID to uid/gid) before they
 *    reach a protocol server.
 *  - The module must still return va_uid, va_gid and va_mode whenever
 *    va_req_mask asks for them, exactly as the existing reply contract
 *    requires of every module.
 *  - Because the core rewrites the reply ACL in place on such a mount, the
 *    module must return that ACL in private, writable storage: request
 *    memory (chimera_vfs_request_alloc_memory) always qualifies; module
 *    thread-local scratch only for an op completed on the dispatching
 *    thread, never for one the core runs on a delegation thread (a blocking
 *    op, or any op when async delegation threads are configured); memory
 *    shared with a cache or with other replies never.
 *  - The engine makes the parent traverse and create decisions for open_at
 *    against the resolved ACL and sets CHIMERA_VFS_OPEN_PARENT_CHECKED on
 *    the opens it checked.  A module should honor that flag: ignoring it is
 *    fail-closed, but the module's own parent checks (traverse and create
 *    alike) are SID-blind here and may refuse what the engine granted;
 *    docs/vfs-module-sdk.md has the full contract.
 *
 * Meaningful only alongside CHIMERA_VFS_CAP_ACL_NATIVE: a module declaring
 * this bit without it is a module bug, and a mount of such a module fails
 * with CHIMERA_VFS_EINVAL.  The same mount-time check refuses the
 * "windows_acl" mount option on a module without ACL_NATIVE.
 *
 * The bit lives above bit 31 because no unretired bit is left below it
 * (retired bits are not reused); capabilities is a uint64_t. */
#define CHIMERA_VFS_CAP_ACL_WINDOWS           (1ULL << 32)

/* If set, the module delegates discretionary access control to a real
 * underlying enforcer (e.g. the host kernel, via the seteuid/setegid
 * impersonation in chimera_setup_credential).  The central VFS access gate
 * (chimera_vfs_gate) is then a no-op for this module, since enforcing in the
 * engine on top of the kernel would double-evaluate and -- on a mode-only
 * backend whose ACL is mode-derived -- could only ever agree with it anyway.
 *
 * Modules WITHOUT this bit (memfs, cairn, ...) have no native DAC, so the VFS
 * engine is their sole authorization point and the gate enforces the canonical
 * ACL for them.  Note this is orthogonal to CAP_ACL_NATIVE: "stores the ACL"
 * and "enforces the ACL" are different properties (memfs/cairn store but do not
 * enforce; linux/io_uring enforce in-kernel but do not store the rich ACL).
 *
 * Whatever its DAC capabilities, a module must return mode, uid and gid
 * whenever va_req_mask asks for them.  The engine's open-time gates, which run
 * for DELEGATES_DAC and REMOTE_DAC modules too (chimera_vfs_open_gate_needed),
 * refuse with EIO an open whose reply lacks them, and chimera_vfs_access_check
 * grants nothing on such attrs: a zero read in place of a missing uid or gid
 * would evaluate the object as if owned by root:root. */
#define CHIMERA_VFS_CAP_DELEGATES_DAC         (1U << 21)

/* Refinement of CHIMERA_VFS_CAP_DELEGATES_DAC for PROXY modules (nfs, smb):
 * the real enforcer is a remote server that authorizes every operation with
 * the credential each RPC carries -- there is no open_by_handle_at-style
 * bypass for the engine to compensate for.  The engine therefore skips the
 * per-operation I/O and path-prefix gates entirely (they would re-evaluate
 * DAC with the per-call credential, breaking POSIX's rights-bind-at-open),
 * and instead runs the OPEN-time access gate, which the remote server cannot
 * provide (NFS3 has no open on the wire) -- the client-side equivalent of a
 * kernel NFS client's ACCESS check at open(2).  Meaningful only alongside
 * DELEGATES_DAC. */
#define CHIMERA_VFS_CAP_REMOTE_DAC            (1U << 29)

/* If set, the module supports named streams (SMB Alternate Data Streams) on
 * regular files via chimera_vfs_open_stream / list_streams / remove_stream.
 * A named stream is an independent data fork addressed by name; it shares the
 * base file's metadata (mode/owner/timestamps/ACL) but has its own size and
 * content.  Modules that leave this unset cause the VFS layer to return
 * ENOTSUP.  Currently only memfs advertises it. */
#define CHIMERA_VFS_CAP_NAMED_STREAMS         (1U << 22)

/* If set, the module supplies a native change attribute: a monotonically
 * increasing per-object version counter returned via va_change /
 * CHIMERA_VFS_ATTR_CHANGE, bumped on every data or metadata mutation.  This
 * lets the NFS server return the counter as fattr4_change and report
 * change_attr_type NFS4_CHANGE_TYPE_IS_MONOTONIC_INCR.  Modules that leave this
 * unset have change derived from ctime (change_attr_type TIME_METADATA). */
#define CHIMERA_VFS_CAP_CHANGE                (1U << 24)

/* If set, the module manages named filesystems via CHIMERA_VFS_OP_MKFS /
 * CHIMERA_VFS_OP_RMFS.  Filesystems are created by name, mounted with a
 * module path of "<name>[/subpath]" (the leading path component selects the
 * filesystem), and removed only while no mount references them (RMFS returns
 * CHIMERA_VFS_EBUSY otherwise).  Modules without this bit interpret the whole
 * module path themselves (e.g. as a host path for passthrough backends). */
#define CHIMERA_VFS_CAP_MKFS                  (1ULL << 25)

/* Backend claim arbitration (the claim-core projection boundary).
 *
 * A backend declaring either bit below is the ARBITER for that shape of
 * claim on its files: the claim core routes cross-node visibility through
 * it instead of deciding purely node-locally.  The wire is kindless --
 * masks, never protocol constructs -- and carries exactly two claim
 * shapes, one per capability bit, because they are arbitrated on entirely
 * different paths and a backend may serve one without the other:
 *
 *   AGGREGATE: one revocable per-node token per file covering the union of
 *     the node's local holders -- rev_used (R|W: data the node reads/writes
 *     or caches) plus bind_deny (R|W|D: the union of binding share-deny
 *     bits).  Held lazily (escalate-or-reuse): the hot I/O path never
 *     round-trips; only the first escalating acquire does.  The backend
 *     may grant a subset, and may later RECALL via the recall callback
 *     captured at acquire time; the node drains its local holders and
 *     releases (the release IS the recall ack).
 *
 *   RANGE: one binding, non-recallable record per byte-range lock, keyed by
 *     the cluster-stable owner identity (never a node id -- POSIX same-owner
 *     coalescing must survive a client landing on two nodes).  Confirmed
 *     before the local grant completes; all-or-nothing.  This is the wire a
 *     passthrough backend implements by taking a real lock on the file it
 *     is fronting, which is how cross-PROCESS conflicts (a host kernel, a
 *     remote NFS server) reach the arbitration the claim core is doing.
 *
 * The bits are separate because AGGREGATE rides the DATA path -- the core
 * re-evaluates the per-file union whenever local holders change, including
 * on first I/O -- while RANGE is only touched by byte-range locks.  A
 * passthrough backend wants ranges without paying a backend round trip per
 * file just to open one.
 *
 * A backend implements the same two ops (CHIMERA_VFS_OP_CLAIM_ACQUIRE /
 * _RELEASE) for whichever bits it sets.  The module invokes the recall
 * callback, recall_cb(arg, fh, fh_len, fh_hash, token, retain), when another
 * node needs the holder of `token` to give it up.  It is passed with an
 * AGGREGATE acquire and with a RECORD acquire (a RECORD recall names the
 * record's token), and may be called from any thread and any context (the
 * core marshals), but never with a lock of the module's held across the
 * call.  `token` names a live token: a token value is not reused while the
 * token exists.  `retain` is the bits the holder may keep (0: give it all
 * back).  The server gives the token back with a release request; the module
 * does not assume a reply. */
#define CHIMERA_VFS_CAP_CLAIM_AGGREGATE       (1U << 26)
#define CHIMERA_VFS_CAP_CLAIM_RANGE           (1U << 8)

/* If set (together with CHIMERA_VFS_CAP_CLAIM_RANGE), the module keeps
 * byte-range claims per claim session.  Every range CLAIM_ACQUIRE then
 * carries, in the claim_acquire payload, the claim session id (non-zero for
 * a protocol client that has one), a keep time in milliseconds, and the
 * CHIMERA_VFS_CLAIM_RECLAIM flag when the claim re-establishes one held
 * before a restart.  The module is told through CHIMERA_VFS_OP_CLAIM_SESSION_END
 * when a claim session ends, and through CHIMERA_VFS_OP_CLAIM_RECLAIM_DONE
 * when the client of a live session has finished reclaiming.  When the server shuts down cleanly chimera does
 * not release the claims of a claim session and does not call the module: it
 * drops its own records and leaves the module's, so the module can keep them
 * for the client to reclaim after the restart.  Bit 33: bit 32 is
 * ACL_WINDOWS. */
#define CHIMERA_VFS_CAP_CLAIM_SESSION         (1ULL << 33)

/* If set, the module can hold cache records: a binding record of one cache
 * claim (a delegation) per claim session, arbitrated across every node that
 * uses the same store.  CHIMERA_VFS_OP_CLAIM_ACQUIRE / _RELEASE with klass
 * CHIMERA_VFS_CLAIM_KLASS_RECORD are addressed to it, and carry the claim
 * session id, the keep time and the reclaim flag exactly as a range acquire
 * does on a CHIMERA_VFS_CAP_CLAIM_SESSION module.  A RECORD acquire carries
 * the session id under the same rule as a RANGE acquire, and a module may
 * refuse a record whose session id is 0.  Needs
 * CHIMERA_VFS_CAP_CLAIM_AGGREGATE: a record is only requested after the node
 * holds the token bits it needs.  Bit 34. */
#define CHIMERA_VFS_CAP_CLAIM_RECORD          (1ULL << 34)

/* If set, other parties than this server can change the backend's files, so
 * a cache claim granted here proves nothing about what the client may cache.
 * With this bit and without CHIMERA_VFS_CAP_CLAIM_AGGREGATE, chimera grants
 * no cache claims.  Bit 35. */
#define CHIMERA_VFS_CAP_SHARED_STORE          (1ULL << 35)

/* If set, the module arbitrates share claims (one open's share access and
 * deny masks) across servers that share a store: a binding share record of
 * one claim owner per server, arbitrated with CHIMERA_VFS_OP_CLAIM_ACQUIRE /
 * _RELEASE of klass CHIMERA_VFS_CLAIM_KLASS_SHARE.  It uses the claim
 * session, keep time and reclaim flag of CHIMERA_VFS_CAP_CLAIM_SESSION and
 * needs no token capability.  Chimera has at most one share operation in flight
 * per file and claim session; operations of different sessions, and share
 * tests, may be in flight on one file at once and complete in any order.
 * Bit 36. */
#define CHIMERA_VFS_CAP_CLAIM_SHARE           (1ULL << 36)

/* If set, the module can natively answer a sparse READ_PLUS (RFC 7862 15.10):
 * given an offset it classifies the leading byte-run as DATA or HOLE from its
 * own block/extent map and, for DATA, returns the bytes in one round trip
 * (chimera_vfs_read_plus).  Modules that leave this unset cause the VFS layer to
 * return ENOTSUP and the NFS server to report NFS4ERR_NOTSUPP, so the client
 * falls back to plain READ. */
#define CHIMERA_VFS_CAP_READ_PLUS             (1U << 27)

/* If set, the module can natively expand an NFSv4.2 WRITE_SAME (RFC 7862 15.13)
* Application Data Block -- writing a repeated pattern across a run of blocks --
* via chimera_vfs_write_same.  Modules that leave this unset surface ENOTSUP. */
#define CHIMERA_VFS_CAP_WRITE_SAME            (1U << 28)

/* If set, the module cannot derive a new object's POSIX group from its parent
 * directory, so the engine must name it.  Every create on such a backend
 * arrives as one authenticated identity (the mount session) and the caller's
 * owner is stamped on afterwards, which loses the set-group-ID inheritance
 * POSIX gives a file created in a set-group-ID directory -- the backend never
 * sees the parent's mode, and the server it talks to sees only the mount
 * identity.  The create wrappers fetch the parent's attrs for such a module
 * even when DAC gating would be skipped, and fill the group in (see
 * chimera_vfs_create_inherit_gid).  An engine backend, a passthrough whose
 * kernel applies the rule, and a proxy whose server applies it all leave this
 * unset. */
#define CHIMERA_VFS_CAP_CREATE_GID_ENGINE     (1U << 30)

/* If set, the module keeps files sparse: chimera_vfs_allocate can punch a hole
 * (deallocate a byte range so it reads as zeros without consuming storage) and
 * chimera_vfs_seek can classify a range as DATA or HOLE.  The SMB server
 * advertises FILE_SUPPORTS_SPARSE_FILES only for such modules, so a client
 * never issues FSCTL_SET_ZERO_DATA / QUERY_ALLOCATED_RANGES the backend would
 * refuse.
 *
 * Both halves are required.  The smb proxy forwards FSCTL_SET_ZERO_DATA but
 * has no SEEK, so it leaves this unset.  The nfs proxy does implement both
 * over NFSv4.2 (OP_DEALLOCATE and OP_SEEK) but only zero-write emulation of
 * the first over NFSv3, and the version is chosen per mount, so one
 * per-module bit cannot express it.  It declares the bit anyway: the SMB
 * server advertised sparse support on every backend before this capability
 * existed, so declaring it keeps v4.2 shares punching holes and leaves v3
 * shares exactly as over-advertised as they were (see vfs_nfs in nfs.c).
 *
 * Advisory only.  Unlike every other capability here, the VFS core does not
 * gate on this bit: chimera_vfs_seek and chimera_vfs_allocate dispatch to the
 * module unconditionally and backend ENOTSUP stays the enforcement, because
 * sparseness is a runtime property of the underlying filesystem for the
 * passthroughs and of the negotiated version for the proxies.  The bit exists
 * to answer FileFsAttributeInformation.  Do not turn it into a core gate. */
#define CHIMERA_VFS_CAP_SPARSE                (1U << 31)

struct chimera_vfs_module {
    /* Required
     * Set to CHIMERA_VFS_SDK_VERSION.  Checked at registration so a module
     * built against an incompatible SDK is rejected instead of loaded.
     */
    uint32_t    sdk_version;

    /* Required
     * Short name for the module to be used in creating shares
     */
    const char *name;

    /* Required
     * Set to CHIMERA_FS_FH_MAGIC value reserved in vfs_fh_magic.h
     */
    uint8_t     fh_magic;

    /* Required
     * Bitwise OR of CHIMERA_VFS_CAP_* above
     */
    uint64_t    capabilities;

    /* Optional
     * Bitwise OR of CHIMERA_VFS_OP_BIT(CHIMERA_VFS_OP_*): the ops whose
     * dispatch blocks and so must run on a sync delegation thread.  Ops not
     * listed are dispatched from the main threadpool (or the async
     * delegation pool) and must return quickly.  A module whose dispatch
     * blocks for everything sets CHIMERA_VFS_BLOCKING_ALL.  See dispatch
     * below.
     *
     * Listing only some ops gives up per-file serialization: when every op
     * is delegated, all requests on one file run on the same delegation
     * thread (FH-hash affinity), but an op dispatched inline can now run
     * concurrently with a delegated op on the same file, and the module
     * must tolerate that.  An opcode added to the SDK later is not
     * blocking unless the module lists it.
     */
    uint64_t blocking_ops;

    /* Optional, CHIMERA_VFS_CAP_CLAIM_SESSION modules only
     * How long, in seconds, the module may answer a reclaim range acquire
     * CHIMERA_VFS_ERETRY for a legitimate reason (a holder of the range that
     * belongs to a server which is gone but not yet evicted), counted from the
     * moment the server took the client into its recovery set.  Past it, the
     * NFSv4 server takes a retry to a reclaim as a conflict with a live holder
     * and answers NFS4ERR_RECLAIM_CONFLICT instead of NFS4ERR_DELAY.  0: no
     * bound, a retry is always NFS4ERR_DELAY.
     */
    uint32_t reclaim_retry_window_s;

    /* Optional
     * The most requests the close thread keeps outstanding to this module at
     * one time.  The close thread closes the open handles that have gone idle,
     * and it also sends the claim core's backend requests: the acquires and
     * releases of tokens, records and ranges, and the claim session notices.
     * Either can come thousands at a time.  A module whose requests wait in a
     * bounded queue (a submission ring, a connection's credits) may not be able
     * to take them all; it sets this to a value that fits, and chimera sends
     * the rest as earlier requests complete.  A handle that has to wait stays
     * in the open cache, a claim request stays queued.
     *
     * Closes, acquires and releases each have an eighth of the limit kept for
     * them, and the rest goes to whichever comes first, so one kind alone can
     * have about three quarters of a limit of 16 or more outstanding.  Nothing
     * is kept for acquires by a module with none of
     * CHIMERA_VFS_CAP_CLAIM_AGGREGATE, CHIMERA_VFS_CAP_CLAIM_RECORD and
     * CHIMERA_VFS_CAP_CLAIM_SHARE, since it is never sent one, and closes alone can then have about seven eighths of
     * the limit.  A module without a claim capability has the whole
     * limit for closes.  One with such a capability gets a limit of at least 4.
     * Below a limit of 16 an eighth is less than 2, and at least two places are
     * kept for releases then, since one can be taken for long by a range
     * confirm.
     *
     * The closes include those of unlinked files.  The steps by which such a
     * file is purged (a lookup, a remove on the data server) are not counted
     * apart from its close.  When the data server's files are in another
     * module, those steps are not held to that module's limit.
     *
     * The limit is for the close thread alone.  Other threads send the module
     * requests at the same time, among them the closes an umount issues for the
     * handles of its mount, the close of a handle evicted from a full open
     * cache, and claims that a client's request asks for directly.  A module
     * that shares one queue between threads should leave room for those.  Even
     * the queue of the close thread can still be found full: releases that must
     * reach the backend before another request for the same file go out with it
     * above the limit, and a module may send requests of its own.  So a module
     * must handle a full queue whatever it sets.
     *
     * 0 uses chimera's default, CHIMERA_VFS_CLOSE_WINDOW_DEFAULT, or the value
     * of the CHIMERA_CLOSE_SWEEP_MAX_INFLIGHT environment variable when that
     * is set.  A non-zero value set here takes precedence over both.  Closes of
     * handles that never had a backend open are not counted.
     */
    uint32_t max_inflight_closes;

    /* Optional
     * Called once at initialization to setup global state
     * Return a pointer to global state structure
     * Receives module-specific configuration JSON data as an argument.
     */
    void   * (*init)(
        const char                *cfgdata,
        struct prometheus_metrics *metrics);

    /* Optional
     * Called once at destruction to clean up global state
     * returned from the init function
     */
    void     (*destroy)(
        void *);

    /* Optional
     * Called once per thread at initialization to setup per-thread state
     * Receives global state pointer as an argument
     * Return a pointer to per-thread state structure
     */
    void   * (*thread_init)(
        struct evpl *evpl,
        void        *private_data);

    /* Optional
     * Called once per thread at destruction to clean up per-thread state
     * Receives per-thread state pointer as an argument
     */
    void     (*thread_destroy)(
        void *);

    /* Optional
     * Supplies the epoch for the NFSv4 Type 2 ("node + epoch") client ID
     * allocator (clientid_epoch_source_fn, clientid_allocator.h).  Receives
     * the module's own global state (what init() returned: a module whose
     * init() failed is refused as the source at startup).  Must be
     * synchronous and do no I/O: a local read of a value the module already
     * holds.
     *
     *   - returns 0 and sets *epoch (nonzero, below 2^40): an epoch is
     *     available.
     *   - returns EAGAIN: not ready yet; the allocator reports this as a
     *     transient failure (NFS4ERR_DELAY) rather than minting an ID with no
     *     epoch.
     *   - returns any other error, or 0 with *epoch 0: the source is broken;
     *     the allocator reports it as a permanent failure
     *     (NFS4ERR_SERVERFAULT) so the mount fails instead of retrying for
     *     ever.
     *
     * The epoch must never repeat or go backwards, and that must hold across
     * restarts of the server: the first epoch of a run has to be greater than
     * every epoch an earlier run of this server could have used.  The
     * allocator checks only that each epoch it reads is greater than the last
     * one it used in this run.  A module that cannot give the cross-restart
     * guarantee must leave this NULL.
     *
     * At most one loaded module may set this: the NFS server queries every
     * module once at startup (before any client ID can be minted) and
     * exits with an error if more than one module claims it, or if the
     * configured allocator needs one and none does.  A module not in this
     * role leaves it NULL.
     */
    int (*get_epoch)(
        void     *private_data,
        uint64_t *epoch);

    /* Required
     * Called to dispatch a request to the module
     * Receives request and per-thread state pointer as an argument
     *
     * Module shuold call request->complete(request) when the
     * request processing is completed.
     *
     * If dispatch logic is blocking for an op, list that op in
     * blocking_ops above.
     *
     * For an op not in blocking_ops, the request will be dispatched from
     * chimera's main threadpool, ie the same threadpool that is
     * pumping network traffic.  In this case the dispatch function is
     * expected to quickly complete and then asynchronously make the
     * complete callback later after any underlying slow operations
     * such as I/O have been asynchronously completed.
     *
     * For an op in blocking_ops, the request will be dispatched from a
     * separate dedicated pool of threads which will expect to process
     * only one request at a time.  The thread handoff adds overhead,
     * but nonetheless this scheme avoids stalling the main network
     * threads due to blocking inside VFS modules.
     *
     * Implementing VFS modules in a non-blocking manner is recommended
     * where feasible.
     */
    void (*dispatch)(
        struct chimera_vfs_request *request,
        void                       *private_data);
};

/* A module is "path-only" when it supports path-relative ops but has no
 * persistent file handles (no FH-relative ops).  See CAP_FS_PATH_OP. */
static inline int
chimera_vfs_module_is_path_only(const struct chimera_vfs_module *module)
{
    return (module->capabilities & CHIMERA_VFS_CAP_FS_PATH_OP) &&
           !(module->capabilities & CHIMERA_VFS_CAP_FS_RELATIVE_OP);
} /* chimera_vfs_module_is_path_only */
