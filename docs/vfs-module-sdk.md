<!--
SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors

SPDX-License-Identifier: LGPL-2.1-only
-->

# VFS Module SDK

`src/vfs/sdk/` is the complete compile-time contract between the chimera
VFS core and backend modules.  A module — in-tree or out-of-tree —
includes the umbrella header and nothing else from the chimera tree:

```c
#include "vfs/sdk/chimera_vfs_sdk.h"
```

An out-of-tree module compiles with `src/vfs/sdk` on its include path
plus the SDK's four declared external dependencies: libevpl
(`evpl/evpl.h`), prometheus-c, oteltracing-c, and xxhash (`<xxhash.h>`,
which the file-handle codec uses to derive a mount_id).
`examples/vfs_module/` is a buildable skeleton compiled exactly that way;
it doubles as the CI proof that the SDK is self-contained.

The SDK is also installed: `cmake --install` places the headers under
`<prefix>/include/chimera/vfs/sdk`, with prometheus-c.h, stopwatch.h and
oteltracing.h co-installed at `<prefix>/include/chimera` (those projects
install no headers of their own) and libevpl's headers at
`<prefix>/include/evpl` via libevpl's own install rules.  A module builds
against the installed tree with

```
-I<prefix>/include -I<prefix>/include/chimera
```

and the same `#include "vfs/sdk/chimera_vfs_sdk.h"` form used in-tree.
xxhash comes from the system (`libxxhash-dev` / `xxhash`).

## What is in the SDK

| Header | Contents |
| --- | --- |
| `vfs_fh_magic.h` | File-handle magic registry, including the VENDOR0–15 values (240–255) reserved for out-of-tree modules.  MIT licensed. |
| `vfs_module.h` | `struct chimera_vfs_module`, capability flags, `CHIMERA_VFS_SDK_VERSION` |
| `vfs_request.h` | Opcodes, per-op flag vocabularies, `struct chimera_vfs_open_handle`, `struct chimera_vfs_request` with the per-op payload union |
| `vfs_attrs.h` | `struct chimera_vfs_attrs`, attribute masks, time sentinels |
| `vfs_cred.h` | Credential layout and helper declarations (impersonation, hashing, kill-priv) |
| `vfs_error.h` | `enum chimera_vfs_error` |
| `vfs_claim_types.h` | Module-facing slice of the claim vocabulary: claim capability masks, owner/actor identity, the CAP_LEASE backend wire shapes, and the pending-acquire ticket the request embeds.  The claim machinery itself (`struct chimera_vfs_claim`, triggers, breaks) stays core-private and opaque. |
| `vfs_pnfs_layout.h` | Protocol-neutral pNFS layout descriptors for `CAP_LAYOUT_SOURCE` backends |
| `vfs_utils.h` | Exported helpers: `chimera_vfs_hash` (readdir-cookie contract), `chimera_vfs_realtime`, `chimera_vfs_request_tcp_flavor`, `chimera_vfs_claims_maybe_lost` |
| `vfs_log.h` | `chimera_vfs_debug/info/error/fatal/abort` macros, self-contained |
| `vfs_fh.h` | **The file-handle routing contract** (see below) and the encoders that satisfy it |
| `vfs_varint.h` | Varint primitives the inum-style file-handle encoders are built on |
| `vfs_sid.h` | `struct chimera_sid`, the native Windows SID value type (MS-DTYP binary form) carried on ACL principals and on the owner/group attrs, plus its binary/string codec and the owner/group SID pair record codec the native backends persist |
| `vfs_acl.h` | `struct chimera_acl` / `struct chimera_ace` — the canonical ACL carried by `chimera_vfs_attrs.va_acl`; each principal pairs a numeric uid/gid with an optional native SID |
| `vfs_acl_serialize.h` | Stable, versioned encoding of a `chimera_acl` for a backend's own persistence (v2 adds the per-ACE native SID; v1 blobs still decode) |
| `vfs_access.h` | Access-mask evaluation, so `ACCESS` answers agree across backends |
| `vfs_xattr_name.h` | The protocol-exported `user.` xattr keyspace NFS and SMB both normalize into |
| `vfs_tcp_flavor.h` | `enum chimera_tcp_flavor`, the value `chimera_vfs_request_tcp_flavor` returns |

## The file-handle contract

This is the one part of the SDK a backend cannot opt out of.  Core routes
every handle-addressed operation by looking the handle up in the mount
table, keyed on its **leading 16 bytes** (`CHIMERA_VFS_MOUNT_ID_SIZE`); the
entry is registered from the root handle the backend returns out of its
mount op.  A backend must guarantee:

1. every handle it emits for an object in a mount starts with the same 16
   bytes as that mount's root handle;
2. those 16 bytes are unique across all mounts live in the process,
   including mounts served by other backends;
3. `CHIMERA_VFS_MOUNT_ID_SIZE <= va_fh_len <= CHIMERA_VFS_FH_SIZE`.

Miss this and core resolves no module for the handle: every operation fails
`ESTALE`/`BADHANDLE`.  Everything after the mount_id is the backend's own
fragment, which core never interprets.  `chimera_vfs_encode_fh_mount()`
derives a conforming mount_id as `XXH3_128(fsid || fragment)` and
`chimera_vfs_encode_fh_parent()` copies a parent's onto a child; a backend
may compute the 16 bytes another way, but then it owns the uniqueness
argument in (2).

Note that `fh_magic` is **not** part of the handle — it identifies the
module in `struct chimera_vfs_module`.  See `vfs_fh_magic.h`.

## Boundary rules

* SDK headers carry **type/struct definitions, constants, and trivial
  inline accessors (ten lines or fewer) only**.  Substantive logic lives
  in the VFS core behind exported functions (`vfs_utils.h`,
  `vfs_cred.h`), so a module object incorporates no VFS code at compile
  time — the LGPL-2.1 §5 posture for proprietary modules dynamically
  linking against chimera.

  The file-handle codec (`vfs_fh.h`, `vfs_varint.h`) is the deliberate
  exception: it encodes the routing contract, runs on the per-attribute
  hot path, and no module can mint a routable handle without it, so it is
  inline and a module object does incorporate that much.  If the §5
  posture needs to be airtight, these are the functions to move behind
  exported symbols.
* Core structures a module holds pointers to but must not inspect
  (`struct chimera_vfs`, `struct chimera_vfs_thread`,
  `struct chimera_vfs_mount`, `struct chimera_vfs_file_state`, ...) stay
  opaque: forward declarations only.  When a module legitimately needs a
  core-owned value, it gets an exported accessor
  (`chimera_vfs_request_tcp_flavor`) rather than struct visibility.
* In-tree modules build against the same surface.
  `scripts/check_vfs_sdk_includes.sh` (run by `make check`) fails the
  build if a module includes a chimera-internal header.  The test for
  keeping something out of the SDK is **"could a third-party backend
  interoperate without it?"** — if not, it belongs here.  What remains
  allowed is in-tree convenience no out-of-tree module would reach for:
  `common/` utilities (a third party brings its own; module logging is
  `vfs_log.h`), `vfs_fsid.h` (Linux-passthrough `st_dev` mapping),
  `server/smb/smb2.h` (for speaking SMB to a third party, not to
  chimera), and `../linux/` (io_uring is the linux backend with a
  different I/O engine).  The `nfs` module is exempt: the NFS client
  backend is still entangled with the open cache.

## Versioning

The SDK contract is versioned by `CHIMERA_VFS_SDK_VERSION`
(`vfs_module.h`).  A module stamps it into
`chimera_vfs_module.sdk_version` (the struct's first member);
`chimera_vfs_register()` aborts on a mismatch, so a stale out-of-tree
binary fails loudly at load time instead of misinterpreting the request
structures.  Any incompatible change to an SDK header — struct layout,
enum values, capability semantics — must bump the version.

Version history: 1 was the initial SDK; 2 widened
`struct chimera_principal` with an inline native SID, added
`CHIMERA_PRINCIPAL_SID`, and added the `va_owner_sid` / `va_group_sid`
attrs and their `CHIMERA_VFS_ATTR_OWNER_SID` / `GROUP_SID` bits.  A module
built against version 1 must be rebuilt. Version 3 adds request-owned temporary
allocations (`chimera_vfs_request_alloc_memory`) and changes the request
layout; modules built against earlier SDK versions must be rebuilt.
Version 4 adds `chimera_vfs_module.blocking_ops`, the per-opcode mask of
ops whose dispatch blocks, and the `CHIMERA_VFS_OP_BIT()` /
`CHIMERA_VFS_BLOCKING_*` helpers, and removes `CHIMERA_VFS_CAP_BLOCKING`:
a module that set it sets `.blocking_ops = CHIMERA_VFS_BLOCKING_ALL`
instead.  The module struct layout changes, so modules built against
earlier SDK versions must be rebuilt.
Version 5 adds `put_key.flags` to the request and the
`CHIMERA_VFS_PUT_KEY_IF_ABSENT` flag: a KV module must store the value
only if the key is absent, atomically, and otherwise complete with
`CHIMERA_VFS_EEXIST` leaving the stored value untouched.  Callers treat
`CHIMERA_VFS_OK` as an exclusive win (the NFS server mints its fleet-wide
file-handle signing key this way), so a module that ignored the flag would
let racing callers each overwrite the key and each report success.
Registration refuses a module built against any other SDK version, so
all modules must be rebuilt; KV modules must also implement the flag.
Version 6 carries the windows-identity ACL capability
(`CHIMERA_VFS_CAP_ACL_WINDOWS`, the first capability above bit 31 of the
64-bit capability word):
the core-owned `acl_windows` block in `struct chimera_vfs_request` (the
completion wrapper that resolves SID-only ACL principals on a
windows-identity mount); in the request's readdir block, the mount flag
`readdir.acl_windows`, the warm-dedup fields `readdir.acl_warmed_n` /
`acl_warmed` (sized by `CHIMERA_VFS_ACL_WARM_MAX`) and the bounce-buffer
`readdir.bounce_status`;
`CHIMERA_VFS_ATTR_ACL_WITHHELD` (attribute bit 32), set on readdir entries
whose ACL the core withheld; the open flag `CHIMERA_VFS_OPEN_PARENT_CHECKED`
(bit 13), which tells a module the engine already evaluated the parent
access for that open, and the engine-internal `CHIMERA_VFS_OPEN_CREATE_REFUSED`
(bit 14); and a new obligation on modules, namely that
on such a mount the core rewrites the reply ACL in place, so the module
must return it in private, writable storage (see below).  The request
layout changes, so modules built against earlier SDK versions must be
rebuilt.  The open flags change no layout and ignoring them is fail-closed
(see the open parent gate contract below), so they need no further bump.
Version 7 changes what a module does with `open_stream.set_attr`.  It is
no longer applied to the base file the way an `open_at` create applies its
`set_attr`: when the open creates the stream, the module adds the DOS
attributes it carries to the ones the base file holds, in the step that
makes the stream, and ignores every other attribute.  A module may add them
as well when the open truncates a stream that exists, and on no other open:
memfs and cairn do, diskfs does not.  SMB now passes
`FILE_ATTRIBUTE_ARCHIVE` alone, so a module that still stored the word over
the file's would clear the file's READONLY, HIDDEN, SYSTEM and SPARSE_FILE
each time it gained a stream.  No layout changes, but registration refuses
a module built against any other SDK version, so all modules must be
rebuilt; one that implements named streams must also take up the new rule.
Version 8 adds claim sessions to byte-range claims.  `struct
chimera_claim_owner` gains `session_id`, the claim session of the client
that holds the claim (0 means none); it grows from 48 to 56 bytes and is not
part of the owner's identity, so `chimera_claim_owner_equal` ignores it.
`claim_acquire` gains `session_id` and `keep_ms` ahead of `r_token`, so the
result fields move.  A module that declares the new capability
`CHIMERA_VFS_CAP_CLAIM_SESSION` (bit 33 of the capability word, used
together with `CHIMERA_VFS_CAP_CLAIM_RANGE`) receives, on every range
acquire, the client's session id, a keep time in milliseconds, which is how
long the module should keep the claims of a session whose server went away
without releasing them, and the new flag `CHIMERA_VFS_CLAIM_RECLAIM`, which
marks a claim that re-establishes one held before a restart.  The core
clears the reclaim bit on the claim once the module grants it, so a later
carve or regrant of that claim never asks for a reclaim again.  For any
module without the capability, `session_id` and `keep_ms` are zero, the
reclaim flag is never set, and the owner copy in the request carries no
session id and no reclaim bit, so such a module behaves as before.  The
new opcode `CHIMERA_VFS_OP_CLAIM_SESSION_END` (47) is sent only to modules
with `CHIMERA_VFS_CAP_CLAIM_SESSION`, when a claim session ends while the
server keeps running; the session id is in `claim_session_end.session_id`.
It is dispatched in queue order, behind the range releases already queued,
but the core does not wait for those to complete, so a late `CLAIM_RELEASE`
for the session may still arrive after it and must be tolerated, and ending
a session the module does not know is a success.  The opcode
`CHIMERA_VFS_OP_CLAIM_RECLAIM_DONE` (48) is likewise sent only to modules with
`CHIMERA_VFS_CAP_CLAIM_SESSION`, when the client of a claim session has
finished reclaiming; the session id is in `claim_reclaim_done.session_id`.
Whatever the module kept for that session and the client did not reclaim may be
dropped, but the session itself is live and everything else stays.  The answer
is always success, and a session the module does not know, or one it already
dropped, is a success.  It is dispatched in queue order with the same
late-release caveat as the session end.  When the server shuts
down it does not release the range claims of a client that has a claim
session id: it unlinks them and forgets the module's token for them without
sending `CLAIM_RELEASE`, so a module with the capability must keep those
ranges for the session for `keep_ms` and hold them across a restart of the
server, until the same client reclaims them or the session ends.  A cache record is
kept the same way: a delegation claim of a claim session is dropped from the
process at a clean shutdown and the module is not told.  A cache record for a
client that is reclaiming is asked for with the reclaim flag, before the token,
and the module answers granted, refused or waiting at once.  The token is asked
for after the record was answered.  The server never sends a reclaim for a
record it holds.  Claims released for
any other reason, such as `LOCKU`, a close or the lease
expiring, still arrive as `CLAIM_RELEASE`.  The
version also adds the result `CHIMERA_VFS_ERETRY`, which a range acquire may
return to say that no decision can be made yet: the claim is denied with the
retry flag set on the conflict, a blocking acquire is not requeued, and the
protocol layer decides when to ask again.  `claim_acquire` also carries
`open_hint`, the open handle of the protocol request that took the lock
(NFSv4 LOCK, including a reclaim), so a module that locks through an open
need not open the file again.  It is NULL when the caller has none, such as a
lock test, a re-claim of the remainder of a partly unlocked range, or a
protocol without an open, and a module must then open the file itself for the
call.  It is valid only until the request completes, and a module must not
keep it.  Registration refuses a module
built against any other SDK version, so all modules must be rebuilt.

Version 9 adds the optional `chimera_vfs_module.get_epoch`, through which a
module supplies the epoch of the NFSv4 Type 2 client ID allocator (see
`docs/design/nfs4_clientid_allocator.md`).  The hook is synchronous and does
no I/O, its epoch must never repeat or go backwards across restarts of the
server, and at most one loaded module may provide it.  It returns `EAGAIN`
while it is not ready (the client is told to retry); any other error, or
success with epoch 0, is treated as a broken source and fails the client's
registration for good.  The server also refuses a module whose `init()` failed
as the source.  A module that does not supply an epoch leaves it NULL.  The module struct layout changes, so
modules built against earlier SDK versions must be rebuilt.

Version 10 adds the optional `chimera_vfs_module.max_inflight_closes`: the most
requests the close thread keeps outstanding to the module.  The close thread
closes the open handles that have gone idle in the open cache, and it sends the
claim core's backend requests: the acquires and releases of tokens, records and
ranges, and the claim session notices.  Either can come thousands at a time.  A
module whose requests wait in a bounded queue, such as a submission ring, sets
the field to a number that fits the queue, and the close thread sends the rest
as earlier requests complete.  A handle that has to wait stays in the open cache,
where an open can still find it; a claim request stays queued.  The count is per
module.  A module that leaves it 0 gets chimera's default of 1024, or the value
of the `CHIMERA_CLOSE_SWEEP_MAX_INFLIGHT` environment variable (a number from 1
to 1000000; any other value is logged and ignored) when that is set; a non-zero
value in the module takes precedence over both.  Closes of handles that never
had a backend open are not counted.  The module struct layout changes, so
modules built against earlier SDK versions must be rebuilt.

The requests are of three kinds: closes (of idle handles and of unlinked files),
acquires, and releases (with the session notices and the range confirms that
wait in the same queue).  Each kind has an eighth of the limit kept for it, and
the rest goes to whichever comes first.  One kind alone can therefore have about
three quarters of a limit of 16 or more outstanding, and a kind that is below its
eighth can send, however long the others take.  That matters because an acquire
can stay outstanding until another node gives something back, and that node may
be waiting for a release of ours.  Nothing is kept for acquires by a module with
none of `CHIMERA_VFS_CAP_CLAIM_AGGREGATE`, `CHIMERA_VFS_CAP_CLAIM_RECORD` and
`CHIMERA_VFS_CAP_CLAIM_SHARE`, since it is never sent one, and closes alone can then have about seven eighths of
the limit.

A module without a claim capability has the whole limit for closes.  One with a
claim capability gets a limit of at least 4.  Below a limit of 16 an eighth is
less than 2, and at least two places are kept for releases then, since one can be
taken for long by a range confirm.  The steps
by which an unlinked file is purged (a lookup, a remove on the data server) are
not counted apart from its close, and when the data server's files are in
another module, they are not held to that module's limit.

The limit is for the close thread alone.  The closes an umount issues for its
mount's handles, the close of a handle evicted from a full open cache, and the
claims that a client's request asks for directly are sent by other threads and
are not counted.  A module that shares one queue between threads should leave
room for those.  Releases that must reach the backend before another request for
the same file go out with it, even above the limit, and a module may send
requests of its own, so a module must handle a full queue whatever it sets.

Version 11 adds the optional `chimera_vfs_module.reclaim_retry_window_s`, for
modules with `CHIMERA_VFS_CAP_CLAIM_SESSION`: how long, in seconds, the module
may answer a reclaim range acquire `CHIMERA_VFS_ERETRY` for a legitimate
reason, a holder that belongs to a server which is gone but not yet evicted.
The window counts from the moment the NFSv4 server took the client into its
recovery set.  Past it, the server answers a retry to the client's reclaim
LOCK `NFS4ERR_RECLAIM_CONFLICT` rather than `NFS4ERR_DELAY`.  0, the default,
sets no bound.  Independently of the window, a reclaim LOCK the module refuses
is answered `NFS4ERR_RECLAIM_CONFLICT`.  It also exports
`chimera_vfs_claims_maybe_lost()` (`vfs_utils.h`), which such a module calls,
from any thread, when claims it kept for claim sessions may have been dropped
before their clients reclaimed them.  The NFSv4 server then answers every
non-reclaim NFSv4 LOCK and LOCKT `NFS4ERR_GRACE`, on every export whatever its
module, for one grace period from the call, in grace or not; a later call
extends the period and never shortens it.  NLM (NFSv3) lock requests are not
held back.  The module struct layout changes, so modules built against
earlier SDK versions must be rebuilt.

## Windows-identity ACLs (`CHIMERA_VFS_CAP_ACL_WINDOWS`)

A module that stores ACLs natively (`CHIMERA_VFS_CAP_ACL_NATIVE`) may also
declare `CHIMERA_VFS_CAP_ACL_WINDOWS`, or the operator may enable the same
behaviour per mount with the `windows_acl` mount option.  The capability
requires `ACL_NATIVE`: declaring it without, or giving `windows_acl` to a
module without `ACL_NATIVE`, fails the mount with `EINVAL`.  As of SDK
version 6 no in-tree module declares the capability; it is reached through
the mount option on memfs, diskfs and cairn.

The contract:

* **SID-only storage.**  On writes the module receives principals that are
  `CHIMERA_PRINCIPAL_SID` or SPECIAL only; any uid/gid mapping is not part
  of what it stores.  On reads it returns the stored principals as written.
* **Core owns identity.**  The core strips POSIX-form principals to SIDs
  before dispatch on writes, and enriches SIDs to uid/gid in the reply
  before any protocol server sees the ACL.  The module still returns
  `va_uid`, `va_gid` and `va_mode` whenever `va_req_mask` asks.
* **In-place rewrite obligation.**  Enrichment rewrites the reply ACL in
  place, so a module on such a mount must return its reply ACL in private,
  writable storage.  Request-owned memory (`chimera_vfs_request_alloc_memory`)
  always qualifies.  Module thread-local scratch qualifies only for an op the
  module completes on the thread that dispatched it, never for one the core
  runs on a delegation thread -- a blocking op, or any op when async
  delegation threads are configured.  Such an op's reply is rewritten after
  its completion has crossed back to the dispatching thread, when the
  delegation thread may be reusing its scratch, so it needs request memory,
  as any pointer-valued reply of a delegated op does.  Memory shared with a
  cache or other replies never qualifies.

Behaviour operators and protocol authors can rely on:

* **Fail closed without a SID-capable identity handler.**  A flagged mount
  with no SID-capable identity handler (winbind absent) fails fetches of
  ACLs bearing native SIDs.  This is by design: guessing an identity would
  grant or deny wrongly.  Each such failure is logged at error level,
  rate-limited, naming the cause.
* **A failed fetch can follow a completed change.**  When an op that
  creates an object or sets its attributes asks for the ACL in its reply
  (an SMB CREATE does), the EIO comes after the module has made the change:
  the object exists although the caller saw the op fail, and the op's
  change notification and cache updates are skipped.
* **Unknown SIDs.**  A SID the authority positively reports as unknown
  stays in the ACL as an opaque principal that matches no caller.
* **What winbind can report as an outage.**  For a SID of the domain
  winbind is joined to, or of the host's own passdb, reads fail closed when
  the lookup does not run: a controller or LDAP server winbind cannot reach
  is UNAVAILABLE, never "unknown", so a DENY naming the SID fails the op
  rather than matching nobody.  That needs Samba 4.7 or later, an ldapsam
  passdb set to `ldapsam:trusted = yes`, and RID 513 named by the passdb
  (for ldapsam, a group mapping in the directory).  A SID of any other
  domain that winbind cannot name, including while that domain's
  controller is unreachable, is answered from the uid or gid the idmap
  maps it to, and stays unknown only when the idmap does not map it
  either; under `idmap_rid` or `idmap_autorid` a trusted group then reads
  as a user.  An idmap backend winbind cannot reach also reads as
  unknown.  Writes still store an algorithmic SID for a domain uid or gid
  whose SID cannot be looked up.  `src/server/smb/smb_wbclient_status.h`
  states the limit and its consequences in full.
* **Readdir is cache-only.**  Directory listings never block on the
  resolver; entries whose ACL needs a cold resolution are queued for
  warming and their ACL is withheld (`CHIMERA_VFS_ATTR_ACL_WITHHELD`).
  For an NFSv4 READDIR that asks for the ACL attribute, a withheld ACL is
  reported through `FATTR4_RDATTR_ERROR` with `NFS4ERR_DELAY`, or fails
  the READDIR with `NFS4ERR_DELAY` when `rdattr_error` was not requested.
  SMB access-based enumeration hides entries whose ACLs are cold until the
  cache warms.

Open parent gate.  The engine evaluates open_at parent access, both
traverse and create, itself and sets `CHIMERA_VFS_OPEN_PARENT_CHECKED` on
every open it checked.  It gates all creating opens on engine-DAC mounts
(every credential flavor: AUTH_UNIX needs parent EXECUTE then WRITE_DATA,
AUTH_ATTR needs WRITE_DATA only) and non-creating AUTH_UNIX opens on
windows-identity mounts (EXECUTE).  Root (uid 0), AUTH_NONE and
DELEGATES_DAC modules are exempt, and AUTH_ATTR non-creating opens are not
engine-checked (Windows traverse-bypass semantics).  On a windows-identity
mount the engine's check sees the resolved ACL, so named-ACE grants and
DENYs are enforced at create and traverse.

A module that sees `CHIMERA_VFS_OPEN_PARENT_CHECKED` should skip its own
parent-directory checks for that open, for all credential flavors.
Honoring the flag is what lets a named-ACE grant admit a caller on a
windows-identity mount; a module that ignores it stays safe but can only
refuse, never admit: its own checks double-check or fail closed, and on a
windows-identity mount they evaluate the stored SID-only ACL, where opaque
principals match no caller.  The engine's decision is made on a parent
attribute snapshot, not under the module's parent lock, so a concurrent
permission change can order either way against the open.  Modules must
ignore `CHIMERA_VFS_OPEN_CREATE_REFUSED`, which is engine-internal.  A
refused create is dispatched without the create right and answers EACCES
if the name is missing; a refused exclusive create answers EEXIST or
EACCES from an engine existence check of the literal name in the gated
parent, without a create ever being dispatched.

On a mount whose module takes whole paths (`CAP_FS_PATH_OP` -- in-tree
the only such module the gate runs on is the path-only smb proxy,
`CAP_FS_PATH_OP` without `CAP_FS_RELATIVE_OP`) the gate evaluates the
final parent component only: the prefix resolves in a single lookup, so
an AUTH_UNIX caller's missing search permission on an intermediate prefix
component is enforced by neither the engine nor the module.  This is a
known limit of the path-only leg, pinned by its test.  On every other
mount the parent the gate evaluates is the handle itself, and a slash is
a byte in the name, to the gate and to its existence probe alike.

The `struct chimera_vfs_request` layout is exposed in full and is
therefore ABI-stable only within an SDK version.  A public-head /
private-tail split of the request is possible future work if a stable
cross-version ABI is ever wanted.

## Writing a module

See `examples/vfs_module/vfs_example.c` for the skeleton.  In short:

1. Reserve a magic value: in-tree modules take the next low value in
   `vfs_fh_magic.h`; proprietary out-of-tree modules use one of
   `CHIMERA_VFS_FH_MAGIC_VENDOR0..15`.
2. Define `struct chimera_vfs_module vfs_<name>` with default symbol
   visibility, `.sdk_version = CHIMERA_VFS_SDK_VERSION`, the magic,
   capability flags, and the five callbacks (`init`, `destroy`,
   `thread_init`, `thread_destroy`, `dispatch`).  If `dispatch` blocks,
   say which ops do in `.blocking_ops`, a mask of `CHIMERA_VFS_OP_BIT(op)`:
   the ops listed go to a sync delegation thread and the rest are
   dispatched inline.  Build the mask up by OR-ing in the ops that block,
   or down from `CHIMERA_VFS_BLOCKING_ALL` (every op) by clearing the ones
   that do not.
3. `dispatch` receives a `struct chimera_vfs_request`; switch on
   `request->opcode`, use the per-op payload union, set
   `request->status`, and call `request->complete(request)` exactly once
   (synchronously or later from an async completion).
4. Build as a shared object and either install it in the VFS module
   directory as `libchimera_vfs_<name>.so` (the directory holding
   `libchimera_vfs`, or `$CHIMERA_VFS_MODULE_DIR`) or give its path
   explicitly as `"module_path": "/path/to/vfs_<name>.so"` (`"path"` under
   `server.vfs` in the daemon config).  The loader dlopens the object,
   resolves `vfs_<name>`, and validates `sdk_version` -- the same path
   every in-tree backend takes, since none is linked into chimera.
   On Windows the module is `chimera_vfs_<name>.dll`, loaded the same way
   with `LoadLibraryEx`.  A DLL cannot leave its imports for the host to
   supply, so a Windows module links the import libraries of
   `chimera_vfs` and `chimera_common` (see `examples/vfs_module`).

Pointer-valued result attributes must remain valid until the consumer callback
finishes. For deferred replies or blocking modules, `request->complete()` can
queue that callback on another thread. Use `chimera_vfs_request_alloc_memory()`
for result data that would otherwise refer to reusable scratch; the core frees
these allocations when it recycles the request. Check its return value for
allocation failure, and do not free the returned storage yourself.

## Running the model-based NFS tests against an out-of-tree module

The NFS trace replayers (`nfs3_mbt_replay`, `nfs4_mbt_replay`) take a built-in
backend with `--backend memfs|diskfs|cairn|linux|io_uring`.  `--backend ext`
runs the same traces against a module loaded from a shared object, so an
out-of-tree module can be held to the same model as the in-tree backends.  The
module is configured through the environment:

| Variable | Meaning |
|---|---|
| `CHIMERA_MBT_EXT_NAME` | Module name (required), as for `server.vfs`. |
| `CHIMERA_MBT_EXT_PATH` | Shared object to load, if it is not in the module directory. |
| `CHIMERA_MBT_EXT_CONFIG` | Module configuration JSON; unset means the empty string, i.e. the module defaults. |
| `CHIMERA_MBT_EXT_MOUNT` | Path passed to the module's mount (default `/`).  The first `%s` is replaced by the name of the per-trace filesystem. |

The module has no `mkfs`, so every trace is a fresh mount of that path.  The
module therefore has to give each mount an empty tree of its own, for example
by mounting a new subdirectory per trace; mounting the same tree again would
carry one trace's files into the next.  Replay one process per trace if the
module keeps state that outlives a mount.

```sh
CHIMERA_MBT_EXT_NAME=mymod \
CHIMERA_MBT_EXT_PATH=/path/to/vfs_mymod.so \
CHIMERA_MBT_EXT_CONFIG='{"root": "/scratch"}' \
CHIMERA_MBT_EXT_MOUNT='/scratch/run1-%s' \
    nfs4_mbt_replay --backend ext --trace-dir <corpus>/nfs4/memfs41
```
