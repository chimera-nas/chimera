# NFSv4 Client ID Allocator

This document describes how the NFS server mints NFSv4 client IDs
(`clientid4`): the 64-bit layout, the allocator API and its contract, how
SETCLIENTID and EXCHANGE_ID use it, and the guarantees each allocation scheme
gives. It is the Phase 1 design: it fixes the layout rule and the public API
so that later allocators (for example one backed by a shared store) plug in
without changing either.

**Status.** Two Types are implemented. Type 1, the supervisor grant, is a
**proof of concept, not for production use**: its restart and fleet
uniqueness holds only if the supervisor that starts Chimera honours the
contract below, which Chimera cannot check. Type 2, node + externally
supplied monotonic epoch, is the design's **production Type**: the node
identity comes from the configuration and a loaded VFS module supplies a
monotonic epoch from its own clock, so uniqueness no longer depends on an
unverifiable supervisor contract for Generation.  It does depend on the epoch
source never repeating across restarts; see "Epoch source".

## Why

A client ID used to be `node_id << 48 | counter`, with a `node_id` that is the
same on every boot and a counter that restarted at 1 (issue #1377). The first
clients after a restart were handed exactly the IDs of the first clients
before it, so an NFSv4.0 client that missed the restart resolved its old ID
to another client and never learned it had to reclaim. RFC 7530 §9.1.1 and
§16.33.5 require client IDs (and `setclientid_confirm` values) not to be
regenerated across restarts.

Minting is now a separate module with a stated contract, so the uniqueness
guarantee is a property of the allocator, not of the registry.

## Layout

A client ID is opaque to clients and to every server layer except the
allocator and the diagnostic decoder. The only globally defined field is
**Type**, bits 63..60 of the host `uint64_t` (and so the first nibble on the
wire, since XDR encodes it big-endian). Type names the allocation scheme; the
remaining 60 bits belong to the Type, which may define its own Version.

| Type | Scheme | Status |
|---:|---|---|
| 0 | — | Reserved, never emitted |
| 1 | Supervisor grant | Proof of concept, not for production |
| 2 | Node + externally supplied epoch | The design's production Type |
| 3–14 | — | Unassigned; assigned by a change to this document |
| 15 | — | Reserved (possible future extension marker) |

A Type number is **never reused**, even after its Type is retired: a client
keeps its ID for as long as it keeps renewing, across failovers.

### Type 1 / Version 0 (supervisor grant)

```text
 63..60   59..58    57..48       47..44        43..24         23..0
+--------+--------+-------------+------------+--------------+------------+
| Type 1 | Ver 0  | Node ID(10) | Instance(4)| Generation(20)| Sequence(24)|
+--------+--------+-------------+------------+--------------+------------+
```

Node ID 1–1023, Instance 0–15, Generation **1**–1,048,575 (0 is reserved),
Sequence 1–16,777,215. Example: node 42, instance 3, generation 105,
sequence 100 is `0x102a300069000064`.

The supervisor that starts Chimera owns these values. Its obligations
(Chimera checks ranges only):

1. a unique `(Node ID, Instance)` per running Chimera process, fleet-wide;
2. a strictly increasing Generation per `(Node ID, Instance)`, from 1;
3. the Generation recorded durably before Chimera starts with it;
4. continuation from the fleet's high-water mark when a host is replaced and
   reuses its Node ID;
5. a crash-loop budget: each start uses one generation (about 24 days at one
   restart every 2 seconds), so back off between restarts;
6. when generations run out, a new Node ID or Instance from the operator.

Every Chimera process that offers NFSv4 needs its own grant. A pNFS data
server is a separate Chimera process from its metadata server, and it mints
client IDs of its own (the metadata server mounts it over NFSv4 and so
registers with it as a client), so it needs its own `(Node ID, Instance)` and
Generation, never a copy of the metadata server's.

The allocator never advances Generation itself.

### Type 2 (node + epoch)

```text
 63..60   59..48      47..8                   7..0
+--------+-----------+----------------------+---------+
| Type 2 | Node (12) | Epoch (40)           | Seq (8) |
+--------+-----------+----------------------+---------+
```

Node 1–4095, Epoch 1–(2^40-1), Seq 1–255. Example: node 1, epoch 1, sequence 1
is `0x2001000000000101`.

Node, Epoch and Sequence are each 1-based; 0 in any field is reserved and
never minted. Node is the `node_id` of the configuration, assigned by whoever
starts the server and unique among the servers that share a client ID space.
Epoch comes from the epoch source, a monotonic clock supplied by a VFS
module; the allocator itself only holds the in-process Sequence counter.
Epoch is 40 bits so that it holds, unshifted in meaning, the major tick of a
64-bit logical clock whose low 24 bits count operations within a tick; the ID
layer then carries no wraparound claim of its own beyond the source's.

The allocator never mints an ID with epoch 0 (a source that reports one fails
the mint, see "Epoch source" below), and refuses to start without a nonzero
Node. Sequence counts 1..255 within an
epoch; when it is exhausted the allocator re-reads the epoch source and
takes a new epoch, Sequence back to 1. The new epoch must be strictly
greater than the last epoch used in this run: if the epoch source has not
advanced, the allocator returns `EAGAIN` rather than reuse or roll back an
epoch.

Uniqueness holds because Node separates minting hosts, Epoch separates runs
of one host (the epoch source never repeats or goes backwards within a
process lifetime), and Sequence separates allocations within one
(Node, Epoch).

#### Epoch source

The NFS server finds the epoch source when the configured Type is 2: the one
loaded VFS module that sets `get_epoch` (`chimera_vfs_find_epoch_source`),
and passes it to the allocator as `epoch_source` in
`struct clientid_allocator_config`.  At startup, if no module supplies one or
more than one does, the server refuses to start rather than run without
NFSv4.  The callback is called synchronously and inline, must not block and
must do no I/O: it is a local read of a value the module already has.

- returns 0 and sets `*epoch` (1..2^40-1): an epoch is available.  It may
  lag the source's clock, for example after a long idle; it only has to be
  greater than the last one used.
- returns `EAGAIN`: not ready yet; the allocator reports this mint as
  `EAGAIN` (`NFS4ERR_DELAY`) and does not mint an ID with epoch 0.  An
  informational line is logged once, until the source answers again.
- any other return, or success with `*epoch` 0: the source is broken; the
  allocator reports `EIO` (`NFS4ERR_SERVERFAULT`), so the mount fails instead
  of retrying for ever, and logs an error once until the source answers
  again.  A source that never becomes ready should therefore keep returning
  `EAGAIN` only while it is genuinely starting up.

What the allocator enforces, and what it cannot:

- Each epoch it reads must be greater than the last one it used in this run.
  Equal is the ordinary case of asking again within one tick and gets
  `EAGAIN`.  Smaller means the source went backwards: also `EAGAIN`, and an
  error is logged, once until the source moves forward again.
- An epoch above 2^40-1 is refused (`ENOSPC`) and an error is logged; it is
  never truncated into the Node field.
- Once Sequence 255 has been issued in epoch 2^40-1 no newer epoch fits, so the
  allocator answers `ENOSPC` for good without asking the source again.
- It cannot know what epochs earlier runs of the server used.  Uniqueness
  across restarts therefore rests on the source: the first epoch of a run
  must be greater than every epoch any earlier run could have used.  A source
  that follows a clock that can be set back, or that is reseeded below its
  old value, breaks that without the allocator being able to tell.

With no `epoch_source` configured, the `local` backend instead accepts a
fixed `epoch` in `kwargs` (test-only): it supplies one fixed epoch for the
whole run (never re-read), the same shape as Type 1's fixed Generation, and
Sequence exhaustion is then permanent (`ENOSPC`), because there is nothing to
roll to. Exactly one of `epoch_source` or kwargs `epoch` must be given.

### Older-format IDs

IDs minted before the allocator (`node_id << 48 | counter`) can start with any
nibble, so their Type bits mean nothing. Type 1 never issues Generation 0, and
an old ID whose top nibble happens to be 1, such as `0x102a000000000005`,
decodes as Generation 0 while its counter is below 2^24 (Generation is bits
43..24). An old ID with a `node_id` in 0x1000..0x13FF and a counter of 2^24 or
more does decode as a valid Type 1 ID. That is very unlikely and matters only
when such records survive an upgrade (a persistent `kv_module`); the
commit-time collision check below discards a new ID equal to any client in the
table. Compatibility with pre-allocator IDs beyond that is not a goal of this
version. Any future Type must state its own rule.

## Opacity and the shared decoder

A client ID is an opaque 64-bit identity at ordinary call sites. Registry,
session, state, recovery and reply-cache code store, compare, hash, persist and
restore the full value and never mask or shift it:

- persisted IDs are stored and restored verbatim, including IDs in older or
  unknown formats; a decode failure never gates a lookup or a hydration;
- hydration never advances the allocator: a decoded Sequence describes the
  namespace that minted the ID (another node, instance or generation);
- ownership comes from recovery records (`owner_node`) and heartbeats, never
  from the ID;
- collision checks compare whole IDs and owners: a newly allocated ID that is
  already in the client table is discarded and another requested (3
  allocations in all, so at most 2 re-requests, then `NFS4ERR_SERVERFAULT`); a persisted session naming an ID held by
  a different owner is not attached (the client sees `NFS4ERR_BADSESSION`);
- stateid identity is independent of the client ID (see "Layout stateids").

When metadata is genuinely wanted, code may call the shared, pure decoder in
`clientid_format.h`:

```c
struct clientid_type1_v0_info { uint16_t node_id; uint8_t instance;
                                uint32_t generation; uint32_t sequence; };
struct clientid_type2_info { uint16_t node; uint64_t epoch; uint16_t sequence; };
struct clientid_decoded { uint8_t type;
                          union { struct clientid_type1_v0_info type1_v0;
                                  struct clientid_type2_info    type2; } payload;
                          uint8_t version; };
int clientid_decode(uint64_t clientid, struct clientid_decoded *out);
/* 0 = decoded; ENOTSUP = Type 0, an unknown Type, or Type 1 Version 1-3;
 * EINVAL = Node ID/Node 0, Generation/Epoch 0, or Sequence 0, or a NULL out. */
```

It dispatches on the Type bits only and is independent of the active
allocator, so it decodes IDs minted by any Type 1 or Type 2 allocator
instance. Permitted
uses: logs, diagnostics, the `chimera-clientid` tool, and observing recovery.
A successful decode does not authenticate an ID or prove its provenance (an
older ID can look like Type 1), and a decoded Node ID is where the ID was
minted, not who owns the client now. Its result must never drive routing,
ownership, restore or expire decisions, allocator counters or stateid
identity. Only allocator backends encode.

## API

`src/server/nfs/clientid_allocator.h`:

```c
int  clientid_allocator_supported(const struct clientid_allocator_config *config);
int  clientid_allocator_create(const struct clientid_allocator_config *config,
                               struct clientid_allocator **out);
int  clientid_allocator_allocate_async(struct clientid_allocator *allocator,
                                       struct evpl *home,
                                       clientid_alloc_cb done, void *arg);
void clientid_allocator_shutdown(struct clientid_allocator *allocator);
void clientid_allocator_detach(struct clientid_allocator *allocator,
                               struct evpl *home);
void clientid_allocator_destroy(struct clientid_allocator *allocator);
void clientid_allocator_get_stats(struct clientid_allocator *allocator,
                                  struct clientid_allocator_stats *stats);
int  clientid_allocator_status_is_transient(int status);   /* inline */
```

Completion contract: an accepted allocation (return 0) calls `done` exactly
once, never inline, on the `home` event loop, with no allocator lock held; a
rejected one (return errno) never calls it. Callers submit from the thread
that owns `home`; a call for a known `home` from another thread is `EINVAL`.
A backend may finish on any thread; the common wrapper hands the result back.
There is no cancellation; the caller keeps `arg` alive. Abandoned IDs are
never reused.

Shutdown runs in three steps, so that every admitted request is completed
before the loop it is owed to goes away:

1. `shutdown()` stops admissions: every later `allocate_async()` returns
   `ESHUTDOWN` (answered `NFS4ERR_DELAY`). The NFS server calls it when it
   stops listening.
2. `detach(home)`, on each home loop's own thread before that loop is
   destroyed, runs the loop until every request accepted on it has been called
   back, then retires the loop's delivery state. Each NFS thread calls it
   after draining its in-flight requests.
3. `destroy()` tears down the backend first (so no backend thread can still be
   handing a result back) and then the delivery state. If anything is still
   pending it logs and leaks rather than free memory a callback could reach.

### Configuration

One JSON object, `server.protocols.nfs.versions.4.clientid_allocator` in the
Chimera config:

```json
{
  "schema": 1,
  "backend": "local",
  "type": 1,
  "kwargs": { "version": 0 },
  "common": { "max_pending": 4096, "defer_retry_limit": 5, "defer_retry_backoff_ms": 10 }
}
```

- Unknown keys are rejected at every level (`EINVAL`); `ENOTSUP` means valid
  but not runnable by this build. A typo must never be ignored.
- `kwargs` belongs to the backend and Type; `common` to the wrapper.
- Type 1 kwargs: `version`, `node_id`, `instance`, `generation`.
- Type 2 kwargs: `node_id` (1..4095) and, with no `epoch_source` configured,
  a fixed `epoch` (1..2^40-1, test-only; see "Epoch source" above).
  `node_id` and `epoch` are not interchangeable with Type 1's keys of the
  same shape: `type` selects which schema a given key belongs to.
- Secrets are referenced, never inlined, and redacted in the startup log.
- The configuration is fixed after `create()` and logged once at startup.

Resolution at startup: the configured object if present; otherwise, if any of
`CHIMERA_NODE_ID`, `CHIMERA_INSTANCE`, `CHIMERA_GENERATION` is set, local
Type 1 from all three (they must all be decimal).

- **Both configured** is a startup error. The file holds a fixed Generation,
  so with the file winning a supervisor's fresh Generation would be dropped
  and every restart would reissue the same IDs (#1377 again). The configured
  object is meant for tests, or for a supervisor that rewrites the file on
  every start.
- **Configured but rejected**, either way (a partial or non-decimal set of
  variables, a key the schema does not know, Node ID 0), stops startup with
  the reason logged: a typo is never ignored.
- **Nothing configured**: **NFSv4 is not offered** (fail closed). The NFSv4
  program is not registered, so clients get an RPC `PROG_MISMATCH` (versions
  3..3) and fall back to NFSv3 instead of mounting and failing every
  registration. The log says so and `chimera_nfs4_offered` is 0. With NFSv3
  also disabled (`server.protocols.nfs.versions.3.enabled` false) there is
  nothing to serve and startup fails.

An existing deployment that upgrades without a grant therefore serves NFSv3
only until one is supplied (`docs/configuration.md`).

Tests stand in for the supervisor: every harness that starts an NFS server,
the KVM wrappers included, sets the three variables before each start, with a
Generation from the millisecond clock so each restart gets a fresh one
(`scripts/chimera_clientid_test_env.sh` for shell wrappers,
`src/common/test_clientid_env.h` for in-process servers, and an equivalent
helper in the Python daemon tests). Both helpers take a Node ID and an
Instance, and every Chimera process a test runs at the same time (a pNFS data
server, a proxy) gets its own Instance.

Backends: `local` (Type 1) and, in builds with tests, `test` (Type 1 with a
configurable completion delay from a worker thread). A daemon accepts `test`
only with `CHIMERA_CLIENTID_TEST_BACKEND=1` in its environment, so
configuration alone cannot select it.

### Status codes and NFS mapping

| Status | Meaning | Class | SETCLIENTID / EXCHANGE_ID reply |
|---|---|---|---|
| `EAGAIN` | `max_pending` reached, backend not ready, refill, store timeout, queueing failed before acceptance | transient | `NFS4ERR_DELAY` |
| `ENOMEM` | No memory for the request | transient | `NFS4ERR_DELAY` |
| `ESHUTDOWN` | Allocator shutting down (from `shutdown()` on) | transient | `NFS4ERR_DELAY` |
| `ENOSPC` | Namespace exhausted | permanent | `NFS4ERR_SERVERFAULT` |
| `EIO` | Operator needed, any backend error outside this set, or a success without a valid ID of the configured Type | permanent | `NFS4ERR_SERVERFAULT` |
| `EINVAL` | Caller bug (NULL argument; a call for a known `home` from a thread other than the one it is bound to: the first call for a `home` binds it, so a wrong-thread first call is not detected) | permanent | `NFS4ERR_SERVERFAULT` |

A permanent condition is never answered `NFS4ERR_DELAY`: the Linux client
retries `NFS4ERR_DELAY` without limit while establishing its lease
(`nfs4_handle_reclaim_lease_error()`), and fails the mount on any other error.
Both errors are valid for both operations (RFC 7530 §13.2, RFC 8881 §15.2);
`NFS4ERR_RESOURCE` is not used because NFSv4.1 does not define it for
EXCHANGE_ID.

Exhaustion is logged at 90% and 99% of a run's sequence space, and once when
it runs out; new registrations then fail until restart, existing clients are
unaffected.

### The common wrapper

Every backend sits under a wrapper (`clientid_allocator.c`) that enforces the
contract once: the schema, the closed status set (anything else becomes `EIO`
and is logged), `max_pending` back-pressure, `ESHUTDOWN`, and delivery.
Delivery uses **one** evpl deferral per home loop and a per-loop list of
completed requests — never one deferral or timer per request, because libevpl
keeps armed deferrals and timers in fixed 256-entry arrays (fixed separately
to grow). A backend completing on another thread queues the result on the
home loop's list and signals a per-loop doorbell. Once queued, the request
belongs to the home loop, which may deliver and free it at any time, so the
backend thread never touches it again. If the signal fails it is retried
`defer_retry_limit` times with backoff, but only while the list still holds
undelivered results (a doorbell rung for another request may already have
delivered this one); after that Chimera aborts with a detailed log, because
the callback is owed exactly once, must not run inline, and losing it would
leak the registration.

The wrapper also checks what a backend hands back. A success must carry an ID
of the configured Type: 0 (the registry's "no candidate") or another Type's ID
is reported as `EIO` and counted, because registration would otherwise answer
`NFS4ERR_DELAY` for ever. A second completion of a request whose first result
is still queued aborts (one already delivered cannot be detected). There is no
timeout: shutdown waits for every accepted request, logging every 5 s while it
does, so a backend bounds its own completion latency and fails a request with
`EAGAIN` or `EIO` rather than holding it.

### Metrics

The NFS server exports:

- `chimera_nfs4_offered`: 1 when NFSv4 is offered, 0 when no usable client ID
  allocator was configured, so a supervisor can see a rejected grant without
  reading the log;
- `chimera_nfs4_clientid_allocator{stat=...}`: `issued`, `remaining` (IDs left
  in the current Sequence space), `pending`, `failed`, `unknown_status`, and
  per status the cumulative `rejected_<status>` (refused by `allocate_async`,
  no callback) and `failed_<status>` (accepted, then called back with that
  status), for `eagain`, `enomem`, `eshutdown`, `enospc`, `eio` and `einval`.

When NFSv4 is not offered the built-in portmapper does not advertise NFS
version 4 either.

## Registration

`nfs4_registration.c` drives SETCLIENTID and EXCHANGE_ID:

1. Classify the request under the client-table lock. The classifiers take a
   candidate ID; without one, a case that needs a fresh ID creates or replaces
   no record and reports `need_id`. The one change made even then is fencing a
   confirmed record whose lease was cancelled (RFC 7530 §9.6.3.2), which any
   later classification would do anyway. Cases that need no new ID (RFC 8881 Case 2, the
   confirmed-record update, a v4.0 callback update) are answered at once.
2. Otherwise reserve the owner (keyed by the exact owner bytes; never the XID
   or the verifier) and ask the allocator.
3. While reserved, a request for the same owner that is **identical** (same
   verifier, principal, minor version, and callback arguments for v4.0 or
   flags and state-protection mode for v4.1) is **coalesced**: it waits and
   gets the same reply, on its own connection. Without an XID it cannot be
   told from a retransmission, and answering both alike is what a reply cache
   would do. At most `NFS4_REG_MAX_WAITERS` (4) identical requests wait
   besides the original; one more gets `NFS4ERR_DELAY`, as does any other
   request for the owner.
4. When the allocator answers, classify again first, without the new ID (the
   client may have been confirmed, fenced or superseded meanwhile). If the
   request no longer needs a fresh ID it is answered from that classification
   and the allocator's answer, ID or error, is discarded. Otherwise an
   allocator error is answered as mapped above, and a new ID goes through the
   collision check and is then committed by classifying with it. Finally the
   reservation is removed and the original and every coalesced request get
   their reply, each on the thread that received it.

The reservation is gone before the first reply, so Linux's second
EXCHANGE_ID (sent only after the first reply) is classified normally and gets
RFC 8881 Case 4 (C1 then C2). A retransmission arriving after completion also
follows the RFC cases; the client uses the reply to the request it actually
received an answer for.

`setclientid_confirm` verifiers stay in the NFS layer (a per-boot high half
and a random-start counter): `(client ID, confirm)` is unique because client
IDs are, and a confirm value never repeats for one client ID within a run.

## Changing authority

Exactly one authority owns a `(Type, Node ID, Instance)` namespace at a time.
A later backend that takes over a Type 1 namespace (for example a durable
local record) must start above the previous authority's high-water mark,
supplied as `kwargs.generation_floor`, or the node must take a new Node ID or
Instance.

## Future store-backed Types

A Type whose numbers come from a shared store must use an atomic conditional
write with exactly one winner, a strongly consistent store, durability before
acknowledgement, claims that never expire (no TTL leases, no lifecycle
rules), refills off the request path (block leases, not a write per ID), and a
stated response to a store restore or rollback. Chimera's current KV backends
are per-node stores (memkv in process, sqlite and cairn on local disk), so
their put-if-absent is atomic only within one node's store.

## Layout stateids

pNFS layout stateids carry the state table's epoch, like OPEN, LOCK and
delegation stateids, fixed in the layout state when it is created
(`stateid_epoch`) and reused by every re-encoding: a LAYOUTGET seqid bump and
CB_LAYOUTRECALL. They used to carry the low 32 bits of the client ID, which
made generic validation (TEST_STATEID) reject live layouts. Acquiring a layout
state from the state table now takes a reference, matching the reference
`nfs_state_table_release()` drops, so FREE_STATEID on a layout and teardown
racing it cannot underflow or free early.

Because generic lookup now resolves layout stateids, every operation that
accepts "any" stateid must handle the layout type. READ, WRITE, READ_PLUS and
WRITE_SAME answer `NFS4ERR_BAD_STATEID` for a layout stateid: it names layout
state, not an open, and the metadata server gives data servers the anonymous
stateid, never the layout stateid. (Treating it as a lock state would read the
layout object as one.) FREE_STATEID answers `NFS4ERR_LOCKS_HELD`; the other
generic consumers check access through the file handle or only release the
reference.

## Diagnostics

`chimera-clientid decode [--json] <id>...` prints the fields of a Type 1 /
Version 0 or a Type 2 ID, or reports an unsupported or invalid encoding. With
`--json` each ID is one object whose fields depend on the Type: Type 1 has
`version`, `node_id`, `instance`, `generation` and `sequence`; Type 2 has
`node_id`, `epoch` and `sequence`. It does not infer the backend and knows
nothing about live ownership.

## Tests

- `test_clientid_allocator`: the decoder (golden vector, `ENOTSUP` for Type 0,
  unknown Types and Versions 1–3, `EINVAL` for Node ID, Generation or Sequence
  0), configuration rejection, the status set and per-status counters,
  deferred exactly-once delivery, `max_pending`, exhaustion, 2,000 completions
  on one loop, cross-thread hand-back, two home loops on two threads sharing
  one allocator (unique IDs, each callback on its own thread), a call from the
  wrong thread (`EINVAL`), injected hand-back failures within the retry limit
  (delivered once) and past it (the process aborts, checked in a child),
  shutdown with slow allocations in flight (`ESHUTDOWN` for new ones, `detach`
  drains the rest), that restarting with the same Type 1 grant repeats IDs
  while a fresh Generation does not, a backend success carrying ID 0
  reported as `EIO`, the sequence hook's range check, and encoder masking.
  Type 2 coverage: encode/decode round-trip at the layout extremes, all-zero
  field rejection, out-of-range kwargs rejection, Sequence roll to a fresh
  epoch, `EAGAIN` when the epoch source does not advance across a roll, an
  epoch source that is not ready (`EAGAIN`), fails (`EIO`), returns 0, goes
  backwards or returns a value above 2^40-1, exhaustion at the largest epoch,
  the sequence hook's per-Type range, and the module lookup, including a source
  whose `init()` failed (`vfs_epoch_source_test`).
- `test_nfs_persist` (`test_clientid_registration`): `need_id`, coalescing of
  SETCLIENTID and EXCHANGE_ID, `NFS4ERR_DELAY` for differing requests,
  collision retry and give-up, error mapping, re-classification before the
  allocator's answer is used, a zero-length owner, an `r_netid`/`r_addr`
  longer than the kept prefix, Case 4 and Case 2, hydration with a
  pre-allocator ID and with a foreign owner.
- `clientid_allocator_e2e` (netns, pynfs): NFSv4 not offered without a grant
  (an RPC `PROG_MISMATCH` offering versions 3..3, the portmapper and the
  metric agree), Type 1 from the environment, a SETCLIENTID retransmitted on
  another connection while a delayed allocation is pending, a client that
  disconnects and a daemon that shuts down while allocations are pending, and
  startup refused for every configured-but-unusable grant (partial or
  non-decimal variables, Node ID 0, an unknown key, file and variables
  together, the `test` backend without its opt-in).
- `mbt4/clientid_restart_probe_memfs` (quick tier): #1377 with an in-process
  server restarted under a fresh Generation: the new boot's first client ID
  differs from the old boot's, and the old one gets
  `NFS4ERR_STALE_CLIENTID`.
- `test_state_table` (quick tier, `test_layout_stateid_epoch_and_refcount`): layout
  stateids carry the table epoch whatever the client ID, TEST_STATEID accepts
  them, a seqid bump keeps the identity, and acquire/release balance across a
  concurrent teardown.
- `v40_stale_clientid`: the #1377 regression across a server crash.
- `nfs4_pnfs_layout_stateid_io` (netns, pynfs, pNFS metadata and data
  server): the layout stateid passes TEST_STATEID (so it reaches the I/O
  handlers through the generic lookup), READ, WRITE, READ_PLUS and
  WRITE_SAME with it answer `NFS4ERR_BAD_STATEID`, and the server keeps
  serving the open.
